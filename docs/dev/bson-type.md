# The bson type

This document describes the design of the `bson` CQL type: what it is for,
how its values are represented, how the pieces fit together, and what is
still open. The user-facing description is in
[the data types documentation](../cql/types.rst#working-with-bson).

## Goal

The type exists so that data can be migrated from MongoDB. It is not meant
to make ScyllaDB compatible with the MongoDB API or query language.

That goal sets the requirements:

- **Every BSON type survives a round trip.** A migrated application reads
  its documents back and depends on what it gets: an int32 is not an int64
  or a double, and ObjectId, datetime, decimal128 and binary data keep
  their types.
- **Field order is kept.** MongoDB preserves the order of a document's
  fields, and its equality of embedded documents depends on it.
- **Ingest is BSON.** `mongodump`, change streams and the MongoDB drivers
  that migration tools are built on all produce BSON, so a client should
  not have to convert it to something else.

The type is named for its data model, and for the encoding its values have
on the wire. A value is written and printed in CQL in a JSON-like syntax,
but the type is not called `json`: CQL already uses JSON to mean JSON text
(`SELECT JSON`, `toJson()`), a `json` type in other databases takes JSON
text, and JSON cannot express what a value of this type can hold.

## Data model

A `bson` value is a BSON document, as in MongoDB: an ordered list of named
members, each a scalar of one of the types in `bson::type`
(`utils/bson.hh`), an array, or another document. A column cannot hold a
lone scalar or array; those only exist inside a document. The deprecated
BSON types (undefined, DBPointer, symbol, code with scope) are not
supported and are rejected by validation.

The CQL type is `bson_type` (`bson_type_impl` in `types/`), of kind
`abstract_type::kind::bson`. Its native type is `bson::document`, which owns
the encoded bytes in a `managed_bytes`.

## Encoding

A value is encoded as the BSON document that it is, with nothing added.
The bytes that a BSON library produces for a document, or that are found
in a `mongodump` file, can be bound as they are, and what a client reads
decodes with the same library.

The same encoding is used on the wire and on disk.

- **On the wire** the type has no native protocol type code. It is sent as
  a `CUSTOM` type with the class name `com.scylladb.db.marshal.BsonType`
  (see [protocol extensions](protocol-extensions.md#the-bson-type)). A
  driver that does not know the class sees opaque bytes, which any BSON
  library decodes.
- **On disk** the cell value is the encoding (see
  [Storage format](#storage-format)).

A zero-length value is the CQL "empty" value, as for most types. It is not
a BSON document, and it is distinct from both NULL and the empty document.

## Validation

Every value that enters the system is validated in full
(`bson::validate()`), whichever way it arrives: a bound value,
a literal, a cast, JSON text, or the return value of a UDF. Code that reads
a value (`bson::reader`) relies on this, and does not check bounds itself.

Validation checks the structure (length prefixes, terminators, known type
codes, payload sizes), and the content rules of the BSON specification:

- Keys, strings, and regular expression patterns and options are valid
  UTF-8.
- Regular expression options are drawn from `ilmsux`, in alphabetical
  order.
- An array's keys are `"0"`, `"1"`, `"2"`, ... in order. Positional access
  to an array depends on this: `reader::find_nth()` counts elements without
  looking at their keys.
- Documents and arrays are nested at most `bson::max_nesting_depth` (100)
  levels deep, which is MongoDB's limit too. The code that walks a value
  recurses on its nesting, so the limit bounds stack use.
- A value is at most `bson::max_document_size` (16 MiB) long. This is
  MongoDB's limit on a document, so anything that
  comes from MongoDB fits.

## Concurrent modification

A `bson` value is a single cell, not a CRDT. Unlike a non-frozen collection
or user-defined type, whose members are separate cells that are merged
independently, two writes to a `bson` column are reconciled as whole values:
the one with the later timestamp wins, and nothing of the other survives.
There is no merging of documents member by member.

So changing a document from more than one client at a time, including
changing different members of it, is safe only where the read-modify-write
is serialized: with a lightweight transaction (`UPDATE ... IF`, typically
on a member that holds a version, or on the members being changed), or in
a strongly consistent table. A plain write is suitable for replacing a
document, or where one writer owns it.

Most applications that come from MongoDB are in this position. There,
every write to a document goes through one primary and is atomic, and the
usual way to change a document is an update operator on some of its
members (`$set`, `$inc`, `$push`), so two clients that change different
members both succeed. Here the same change is a read, a change in the
client and a write of the whole document. So most applications need
lightweight transactions or strongly consistent tables, and their
performance is what should be expected of the type:

- Changing part of a document needs `UPDATE ... IF` on a version member or
  on the members being changed, or a strongly consistent table.
- Inserting with a unique `_id` needs `INSERT ... IF NOT EXISTS`, or a
  strongly consistent table.
- Plain writes to an eventually consistent table are enough for documents
  that are written once (events, logs), for documents with a single
  writer, where replacing the whole document with last-write-wins is what
  is wanted (caches), and for the bulk copy of a migration.

A client that keeps the MongoDB pattern with plain writes loses updates
and gets no error.

This is also the reason that there is no statement that updates a member in
place: without one of those two mechanisms it would be a read-modify-write
that silently loses concurrent updates.

## Large values

A value can be up to 16 MiB, and documents of hundreds of kilobytes are
ordinary in MongoDB. That is far larger than the largest allocation that
is safe to make in one piece (128 KiB): under memory fragmentation a
larger one can fail, or stall the shard while memory is reclaimed. The
requirement is that no operation on a `bson` value makes a contiguous
allocation larger than 128 KiB, whatever the size of the value or of any
member of it. So the code works on the fragments of a
`managed_bytes_view` in place, and builds its results fragmented:
validation, the reader and its lookups, the writer, comparison and hashing,
binding and selecting a value, selecting a member with or without a type
(including a large string, blob or sub-document), filtering on a member,
and the casts to and from `blob`. The `bson_large_value_*` tests in
`test/boost/bson_type_test.cc` check this by counting large allocations.
A new operation on the type needs such a test.

The exceptions are the conversions to and from JSON text (`toJson()`,
`fromJson()`, `SELECT JSON`, `INSERT JSON` and the casts to and from
`text`), which pass the text as one contiguous string, as they do for every
type, and the conversion to and from Lua values.

## Round trip of whole values

A value that a client binds in its encoding is stored exactly as supplied,
and selecting the whole column returns the same bytes. Casting between
`bson` and `blob` does not change them either. Validation accepts or
rejects a value; it never changes one, and nothing normalizes a value on
the way in or out.

A migrated application can therefore depend on more than the data model.
Everything the encoding allows, and validation accepts, comes back as it
went in:

- the order of fields, and a key that appears more than once in a
  document;
- the type of each number, even where a narrower one would hold it, such
  as an int64 holding 5;
- the bits of a double, including negative zero and the payload of a NaN;
- the representation of a decimal128, whose values have several (1.0 and
  1.00);
- the subtype of binary data, and the bytes of a string.

Tools that compare a migrated document with its source by hash or by
bytes rely on this.

The guarantee has limits:

- It is about values supplied in their encoding. A value written as a
  literal or as JSON text is encoded by the server.
- It is about the whole column. A selected member is returned in a new
  document, or converted to a CQL type, although `(bson)doc.sub` is the
  bytes of the sub-document as they were stored.
- What validation rejects cannot be stored at all, and that includes the
  deprecated BSON types (see [Others](#others)).

Storing the wire encoding unchanged (see
[Storage format](#storage-format)) is what provides it.

## CQL surface

### Writing a value

- **A literal.** A map literal is a document, and a list literal inside it
  is an array: `{'name': 'Alice', 'tags': ['a', 'b']}`. Only constants are
  allowed inside. The conversion is in `cql3/expr/prepare_expr.cc`
  (`map_literal_to_bson()` and friends).
- **A bound value**: a BSON document.
- **A blob** holding the encoding: `CAST(b AS bson)`.
- **JSON text**: `INSERT JSON`, `fromJson()` and `CAST(t AS bson)`.

### JSON text

`SELECT JSON`, `toJson()` and `CAST(j AS text)` write a value as JSON text,
and `INSERT JSON`, `fromJson()` and `CAST(t AS bson)` read it. The text is
[MongoDB Extended JSON](https://www.mongodb.com/docs/manual/reference/mongodb-extended-json/),
which is what `mongoexport` produces. The code is in `types/json_utils.cc`.

Values that JSON can express are written plainly, in Extended JSON's
"relaxed" style. The BSON types that JSON lacks are written as wrapper
objects with a single `$` key, such as
`{"$date": {"$numberLong": "1700000000000"}}`.

Reading accepts both the relaxed style and the "canonical" style, where
numbers too are written as wrappers that name their type
(`{"$numberLong": "5"}`). What is written reads back as the same value,
with one exception that the relaxed style implies: an int64 that fits in 32
bits is written like an int32, and so reads back as one.

An object that starts with a wrapper key but is not a well-formed wrapper
is rejected. Storing it as an ordinary document would silently turn what
was meant to be, say, a date into a document.

### Reading a member

A member of a document or array is selected with a path of field
selections and subscripts: `doc.address.city`, `doc.scores[0]`,
`doc['first name']`.

**Steps.** `.name` and `['name']` select the member of a document that has
that key; if the key appears more than once, the first. `[n]` selects the
element of an array at position `n`, counting from 0. Applied to a
document, `[n]` selects the member whose key is the number written in
decimal, so `doc[3]` is `doc['3']`. A subscript that is not a literal, such
as a bind marker, must be given a type hint that says which kind it is:
`[(text)?]` or `[(int)?]`.

**The type of a path.** A member can be of any BSON type, and differs from
one row to the next, so a path has no type of its own. Like a bind marker,
it takes its type from where it is used:

- from a type hint, `(int)doc.age`, which is the syntax CQL already has for
  giving a bind marker a type;
- from the parameter of a function it is an argument of: `fn(doc.a.b.c)`,
  where `fn` takes an `int`. A function that accepts any type, such as
  `toJson()`, does not give it one, and neither does a parameter of type
  `bson`: such a function gets the path as it is with no type (see below).
  To pass it a sub-document itself, add the hint: `fn((bson)doc.sub)`.

The member is then converted to that type (`bson_element_to_cql()` in
`cql3/expr/expression.cc`). The types a path can be given are `int`,
`bigint`, `float`, `double`, `text`, `ascii`, `boolean`, `blob`,
`timestamp` and `bson`:

- A member of the corresponding BSON type converts as it is: a string to
  `text`, a boolean to `boolean`, a datetime to `timestamp`, binary data to
  `blob`, and so on.
- Numbers convert between the numeric types. A double converted to an
  integer type loses its fraction, as with `CAST`. A number that does not
  fit gives NULL.
- `(bson)doc.sub` gives the member itself, if it is a document.
- Anything else gives NULL: a path that leads nowhere, a member of another
  type, a BSON `null`, and for `(bson)` a member that is not a document.

A mismatch is NULL and not an error because the documents of a column need
not have the same shape. This is unlike a cast of a value that has a type.

**A path with no type.** Where nothing gives a path a type, as in
`SELECT doc.a` or `toJson(doc.a)`, it gets a default one, as an untyped
constant does. Its type is `bson`, and its value is a
document holding the one member that was selected, under the key it has in
the document or array it was found in:

| Selection           | Result                         |
|---------------------|--------------------------------|
| `doc.a`             | `{"a": 5}`                     |
| `doc['first name']` | `{"first name": "Ann"}`        |
| `doc.a.b`           | `{"b": 5}`                     |
| `doc.scores[3]`     | `{"3": 90}`                    |
| `doc.sub`           | `{"sub": {"x": 1}}`            |
| a missing member    | NULL                           |

This is the form MongoDB returns a projected field in, a document holding
it, and it lets any member be returned whatever its type, with no encoding
other than BSON. Unlike MongoDB, the document does not reproduce the path:
`doc.a.b` gives `{"b": 5}`, not `{"a": {"b": 5}}`.

A client reads such a result by decoding the document and taking its only
member. It should not look the member up by name. The key is there to make
the result readable, and when the path ends in a bind marker the client
does not have it at hand.

Note the difference between `doc.sub`, which is `{"sub": {"x": 1}}`, and
`(bson)doc.sub`, which is `{"x": 1}`. Both follow from the rules above.

**Evaluation.** A whole path is evaluated in one walk over the value
(`evaluate_bson_member_path()`). Evaluating it step by step would copy each
intermediate document. A typed path copies nothing but the converted
scalar; an untyped one copies the selected member's bytes into the new
document.

### WHERE and IF

Paths can be used on the left-hand side of a relation in a WHERE clause
and in an LWT IF condition. There a path needs a type hint, `(int)doc.a =
5`: the left-hand side of a relation gives the right-hand side its type,
and not the other way around, and the default of a document that holds the
member would compare with nothing useful. Both are parsed by
the same grammar rule (`relation` in `Cql.g`).

In a WHERE clause such a relation is always a filter: it is attributed to
the column at the root of the path and evaluated for each row, so it needs
`ALLOW FILTERING`. No index can serve it.

### Lua

A `bson` value passed to a Lua UDF becomes a Lua table, and a table
returned from one becomes a document. See
[the Lua type mapping](lua-type-mapping.md#bson).

## Comparison

Values are compared as MongoDB compares them, not by their bytes. This was
checked against a MongoDB server: it sorts the values of the unit test
`bson_compare_in_mongodb_order` in the order the test expects.

Values of different kinds are ordered by the class of their type:

1. min key
2. null
3. numbers (int32, int64, double, decimal128)
4. strings
5. documents
6. arrays
7. binary data
8. ObjectIds
9. booleans
10. dates
11. timestamps
12. regular expressions
13. JavaScript code
14. max key

Within a class:

- **Numbers** compare by value, whatever their type: the int32 `5`, the
  int64 `5`, the double `5.0` and the decimal128 `5.00` are equal. The
  comparison is exact, so 2^53 + 1 as an int64 is greater than the double
  2^53, and the decimal128 `0.1` is less than the double nearest to 0.1.
  NaN is the smallest number and equals itself, then come -Infinity, the
  finite numbers and +Infinity. `-0.0` equals `0`.
- **Strings** and JavaScript code compare by their bytes.
- **Documents** compare member by member, in order. Two members compare by
  the class of their type, then by their names, then by their values. If
  one document is a prefix of the other, it is the smaller one. So equality
  is sensitive to field order: `{a: 1, b: 2}` and `{b: 2, a: 1}` differ, as
  they do in MongoDB.
- **Arrays** compare element by element, in the same way, without names.
- **Binary data** compares by length, then by subtype, then by its bytes.
- **Booleans**: false, then true. **Dates** as signed numbers,
  **timestamps** as unsigned ones.
- **Regular expressions** compare by pattern, then by options.

Equal values need not be the same bytes, so `bson` is not
`is_byte_order_equal`, and the stored value keeps the types it was written
with (see [Round trip of whole values](#round-trip-of-whole-values)).

### Byte-comparable encoding

The order is implemented once, as a translation to `comparable_bytes`
(`encode_bson_document()` in `types/comparable_bytes.cc`): two values
compare as the bytes of their translations do. `abstract_type::compare()`
and `equal()` translate both sides and compare the results, after a check
for identical bytes, and `hash()` hashes the translation.

A value is translated to a byte for its class, followed by:

| Class | Translation |
|---|---|
| number | `0x01` for NaN, `0x02` for -Infinity, `0x04` for +Infinity, or `0x03` and the value as a normalized decimal, in the encoding of the `decimal` type |
| string, JavaScript code | the bytes, with zeros escaped, as for `text` |
| document | for each member: its class byte, its name, `0x00`, the rest of its translation; then `0x00` |
| array | the translations of the elements, then `0x00` |
| binary data | length (4 bytes, big-endian), subtype, bytes |
| ObjectId | its 12 bytes |
| boolean | `0x00` or `0x01` |
| date | 8 bytes, big-endian, sign bit flipped |
| timestamp | 8 bytes, big-endian |
| regular expression | pattern, `0x00`, options, `0x00` |
| null, min key, max key | nothing |

Numbers are normalized during the translation, which is what makes `1`,
`1L` and `1.0` translate to the same bytes: each is converted, exactly, to
a decimal number, and the `decimal` encoding does not depend on how many
trailing zeros the number was written with. A double is a mantissa times a
power of two, which is always an exact decimal.

The `0x00` that ends a document or an array is smaller than every class
byte, so the shorter of two sequences is the smaller.

The translation cannot be inverted, because equal values of different
types translate alike. Nothing needs the inverse today: it is used for
keys, and `bson` is not allowed in them (see [Primary keys](#primary-keys)).

Translating both values is slower than comparing them in place. A
comparator that walks the two documents is a possible optimization; it
must agree with the translation exactly.

## Performance characteristics

- **Member lookup is a linear scan.** BSON has no index of a document's
  fields, so finding a field reads the elements before it, and finding
  element *i* of an array skips *i* elements. Keys are compared in place
  and values are skipped by their length, without parsing them, but the
  cost is still proportional to the size of what precedes the member.
  Since paths can be used for filtering, this is paid per row scanned.
- **Reading a whole value costs nothing extra**: the stored bytes are what
  the client gets.
- **Writing validates the whole value**, once.

## Storage format

A value is stored as the BSON it was written as, unchanged. This is
decided. It makes reads and writes of whole values free of any conversion,
gives the [round trip](#round-trip-of-whole-values) guarantee for free, and
means that tools that read sstables see standard BSON.

Its costs are the linear member lookup described above, and that nothing in
the stored bytes identifies the format, so it cannot be changed later
without rewriting data.

An internal format was considered: the elements in their original order,
with a table of their offsets sorted by key beside them for O(log n) lookup
(the approach of Oracle's OSON), and a format version byte. It was rejected
for the conversion it needs whenever a whole value is written or returned,
which is the common operation in a migration.

Formats that are not BSON on the wire were considered and rejected for the
migration goal. Plain JSON text cannot express BSON's types. CBOR could,
with tags, but every migration tool would have to convert to it, and a
conversion that loses a type distinction is easy to write and hard to
notice.

## Deficiencies of BSON

BSON was chosen because it is what MongoDB and its tools produce, not on
its merits as a storage format. Its deficiencies shape the rest of the
design.

**Objects are order-dependent.**

- The order of a document's members is part of its value: `{a: 1, b: 2}`
  and `{b: 2, a: 1}` are different documents and compare as unequal. JSON
  objects are unordered, and most languages build documents from unordered
  maps, so two clients can write what they consider the same document and
  get values that are not equal.
- A key can appear more than once in a document. `reader::find()` returns
  the first occurrence; the others are kept and returned with the whole
  value.
- There is no canonical form. With the numbers below, this is why `bson`
  cannot be a partition key, and why equality, order and hashing go
  through a [translation](#byte-comparable-encoding) instead of comparing
  bytes.

**The type system is irregular.**

- There are four number types (int32, int64, double, decimal128) that
  compare by value, so `5`, `5L`, `5.0` and the decimal128 `5.00` are
  equal but are different bytes. A decimal128 value has several
  representations, and a double has negative zero and NaN payloads.
- Binary data carries a subtype byte: generic, function, an old binary
  form with a redundant inner length, two UUID subtypes (the byte order of
  the old one depends on the driver that wrote it), MD5, encrypted value,
  compressed column, sensitive, vector, and a user-defined range. The
  subtype takes part in comparison.
- There are two time types: datetime (milliseconds since the epoch), and
  timestamp, which is MongoDB's internal replication type.
- Some types serve MongoDB's internals or its query language rather than
  data: min key, max key, regular expression, JavaScript code.
- Deprecated types (undefined, symbol, DBPointer, code with scope) are
  still found in old data.
- None of these maps exactly to a CQL type, so a typed read of a member is
  a conversion that can fail or lose information.

**Access is O(N).**

- A document is a sequence of elements with no index. Finding a member
  reads every element before it, at each level of a path.
- An array is a document whose keys are `"0"`, `"1"`, `"2"`, ... Reaching
  element *i* skips *i* elements, the number of elements is known only
  after scanning them all, and the keys are overhead.
- A key is a NUL-terminated string with no length, so skipping it means
  scanning it.
- Every document and array is prefixed with its length in bytes. Changing
  the size of one member changes the prefix of every enclosing document,
  so there is no update in place, and a writer must know the size of a
  document before it writes its first byte.
- The encoding is not compact: with the array keys and fixed-width
  numbers, a document is often larger than its JSON text.

### Comparison with other binary JSON formats

| Format | Member order | Duplicate keys | Member lookup | Array element lookup | Types beyond JSON | Update in place |
|---|---|---|---|---|---|---|
| BSON (MongoDB) | kept, and significant | allowed | linear scan | linear scan | many | no, unless the size is unchanged |
| PostgreSQL `jsonb` | not kept; keys are sorted | removed; the last one wins | binary search | direct, through a table of lengths and offsets | none; numbers are arbitrary-precision decimals | no |
| MySQL `JSON` | not kept; keys are sorted | removed | binary search | direct, through a table of offsets | integers of several widths, double, MySQL's decimal and date and time types as opaque values | yes, where the new value fits |
| Oracle OSON | not kept | removed | binary search over field ids, with a dictionary of field names per document | direct, through a table of offsets | dates, timestamps, intervals, binary, float and double | yes, piecewise |
| SQLite JSONB | kept | kept | linear scan | linear scan | none; numbers are kept as text | no |
| CBOR, MessagePack | kept in the encoding | not excluded by the encoding | linear scan | linear scan | extensible (tags, extension types) | no |

The formats that server databases designed for storage (`jsonb`, MySQL
`JSON`, OSON) made the same choices: sort or index the keys, and drop
member order and duplicate keys. That gives them lookup in logarithmic
time, and a canonical form in which equal values are equal bytes. BSON
made none of these choices. In structure it belongs with the interchange
formats, which are designed to be written and read once, front to back.

Its advantages are its types, without which MongoDB data cannot be held
without loss, and that every MongoDB tool and driver produces it. Those
decided the [storage format](#storage-format). What can be recovered later
without changing the format is an index on a member, computed on write,
and the promotion of a frequently used member to a regular column.

## Upgrades

A node that does not know the type cannot read a schema that uses it. The
`BSON_TYPE` cluster feature guards this: until every node supports the
type, a statement that would put it into the schema (`CREATE TABLE`,
`ALTER TABLE`, `CREATE TYPE`, `ALTER TYPE`, including the type nested in a
collection, tuple or user-defined type) is rejected. The check is in
`cql3_type::raw::prepare()`, which every such statement goes through.

Once a table uses the type, the cluster cannot be downgraded to a version
without it, short of dropping those tables.

## Open issues

### Primary keys

A `bson` column is rejected in a primary key, of a table or of a
materialized view, and it cannot be indexed. This also holds for a type
that contains `bson`, such as a frozen tuple.

Partition keys are not planned. MongoDB allows a document as `_id`, but a
migration does not derive the partition key from it as a document: the key
is a column of a native type (an ObjectId `_id` is a 12-byte `blob`), and
the document is a regular column. That avoids the hard part of `bson`
keys. A partition key's identity is its bytes: the token is a hash of
them, and drivers hash them to route requests, so values that MongoDB
treats as equal (`5`, `5L` and `5.0`) would need one canonical encoding
that the server and every driver agree on.

Clustering keys remain possible. They need only an order, and nothing
outside the server is involved. The order and its
[byte-comparable encoding](#byte-comparable-encoding) exist. What is
missing is the rest: the encoding cannot be inverted, which has to be shown
harmless for keys or fixed (MongoDB's KeyString appends the types for
this), comparing keys by translating them is too slow for a clustering
order, and nothing tests `bson` in a key.

### Others

- **Comparing a path with a value.** In `WHERE doc.a = 5` nothing gives the
  path a type, and the relation is rejected; it has to be written
  `(int)doc.a = 5`. The other side of a relation could give
  the path its type. For numbers that needs a conversion that is exact
  (5.5 must not equal 5), unlike the one a type hint asks for.
- **Collections as the type of a path.** `(list<int>)doc.tags` could
  convert an array to a CQL list. Until then an array can only be read
  inside a document, as `doc.tags` gives it.
- **Unquoted keys.** `{a: 5}` parses as a user-defined type literal, not as
  a document.
- **Implicit array matching.** In MongoDB `{tags: 2}` matches a document
  whose `tags` array contains 2. `(int)doc.tags = 2` does not.
- **cqlsh and drivers** show a value as raw bytes. They need a formatter
  that decodes BSON.
- **Deprecated BSON types.** Validation rejects undefined, symbol,
  DBPointer and code with scope, so a document that holds one cannot be
  migrated as it is. Old MongoDB data does contain them. Accepting them
  only needs validation and the reader to know their layout; converting
  them to and from JSON text is more work.
- **Indexing** a member of a `bson` column is not supported.
