# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

#############################################################################
# Tests for the bson CQL data type (BSON-backed document storage).
#
# A bson value is a BSON document. Drivers don't know the type, so they send
# and receive its encoding as-is.
#############################################################################

import struct

import pytest
from cassandra.protocol import InvalidRequest, FunctionFailure, SyntaxException
from .util import unique_key_int, new_test_table, new_function


# Encode a Python dict as a BSON document. Dicts become documents and lists
# become arrays; ints are encoded as int32 when they fit, int64 otherwise,
# matching how the server converts bson literals.
def bson_encode(doc):
    def cstring(s):
        return s.encode('utf-8') + b'\x00'
    def element(key, value):
        if isinstance(value, bool):
            return b'\x08' + cstring(key) + (b'\x01' if value else b'\x00')
        if isinstance(value, int):
            if -2**31 <= value < 2**31:
                return b'\x10' + cstring(key) + struct.pack('<i', value)
            return b'\x12' + cstring(key) + struct.pack('<q', value)
        if isinstance(value, float):
            return b'\x01' + cstring(key) + struct.pack('<d', value)
        if isinstance(value, str):
            encoded = cstring(value)
            return b'\x02' + cstring(key) + struct.pack('<i', len(encoded)) + encoded
        if value is None:
            return b'\x0a' + cstring(key)
        if isinstance(value, dict):
            return b'\x03' + cstring(key) + bson_encode(value)
        if isinstance(value, list):
            return b'\x04' + cstring(key) + bson_encode({str(i): v for i, v in enumerate(value)})
        raise TypeError(f'cannot BSON-encode {value!r}')
    body = b''.join(element(k, v) for k, v in doc.items()) + b'\x00'
    return struct.pack('<i', len(body) + 4) + body

# Encode a Python value as a bson value: a BSON document wrapping the value
# under an empty key.


# --- The type's name ---

# BSON is not a reserved word, and JSON stays unreserved too: both can still
# name a column.
def test_bson_and_json_as_identifiers(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, bson bson, json int") as table:
        p = unique_key_int()
        cql.execute(cql.prepare(f"INSERT INTO {table}(p, bson, json) VALUES (?, ?, ?)"), [p, bson_encode({'a': 1}), 7])
        assert list(cql.execute(f"SELECT bson, json FROM {table} WHERE p={p}")) == [(bson_encode({'a': 1}), 7)]

# --- Primary keys ---

# A bson column can't be part of a primary key: bson values are compared by
# their bytes, which is not the order, or the equality, that a key of
# documents should have. That goes for a type containing bson too.
def test_bson_rejected_in_primary_key(cql, test_keyspace):
    for schema in ["p bson PRIMARY KEY, v int",
                   "p bson, v int, PRIMARY KEY (p)",
                   "p int, c bson, v int, PRIMARY KEY (p, c)",
                   "p int, q bson, v int, PRIMARY KEY ((p, q))",
                   "p frozen<tuple<int, bson>> PRIMARY KEY, v int",
                   "p int, c frozen<list<bson>>, PRIMARY KEY (p, c)"]:
        with pytest.raises(InvalidRequest, match="bson type is not supported for PRIMARY KEY"):
            with new_test_table(cql, test_keyspace, schema):
                pass


# For the same reason, a bson column can't be a key of a materialized view,
# and can't be indexed, since an index is a view whose key is the column.
def test_bson_rejected_in_view_key_and_index(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        with pytest.raises(InvalidRequest, match="bson column 'doc' in PRIMARY KEY of materialized view"):
            cql.execute(f"CREATE MATERIALIZED VIEW {test_keyspace}.bson_view AS SELECT * FROM {table}"
                        " WHERE doc IS NOT NULL AND p IS NOT NULL PRIMARY KEY (doc, p)")
        with pytest.raises(InvalidRequest, match="Secondary indexes are not supported on bson columns"):
            cql.execute(f"CREATE INDEX ON {table} (doc)")


# --- Binding bson values ---

# A document can be bound as a BSON library encodes it, and read back unchanged.
@pytest.mark.parametrize("value", [{'a': 1}, {}, {'a': [1, 'two'], 'b': {'c': 2.5}}, {'': 5}, {'0': 'x', '1': 'y'},
                                   {'big': 3000000000, 'flag': True, 'nothing': None}],
                         ids=['document', 'empty_document', 'nested', 'empty_key', 'numeric_keys', 'scalars'])
def test_bson_bind_document(cql, test_keyspace, scylla_only, value):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        insert = cql.prepare(f"INSERT INTO {table}(p, doc) VALUES (?, ?)")
        cql.execute(insert, [p, bson_encode(value)])
        assert list(cql.execute(f"SELECT doc FROM {table} WHERE p={p}")) == [(bson_encode(value),)]

# A value that is bound in its encoding is stored as it is, and selecting the
# whole column returns the same bytes: nothing normalizes it. The document
# here is valid, but has what an encoder would not write, or would write
# differently: fields that aren't sorted, a key that appears twice, an int64
# that fits in an int32, a negative zero, a NaN with a payload, and two
# representations of the same decimal128 (1.0 and 1.00).
def test_bson_bind_returns_the_same_bytes(cql, test_keyspace, scylla_only):
    elements = b''.join([
        b'\x10' + b'z\x00' + struct.pack('<i', 1),
        b'\x10' + b'a\x00' + struct.pack('<i', 2),
        b'\x10' + b'z\x00' + struct.pack('<i', 3),
        b'\x12' + b'small\x00' + struct.pack('<q', 5),
        b'\x01' + b'negative_zero\x00' + struct.pack('<d', -0.0),
        b'\x01' + b'nan\x00' + bytes.fromhex('010000000000f87f'),
        b'\x13' + b'one_point_zero\x00' + struct.pack('<QQ', 10, 0x303e000000000000),
        b'\x13' + b'one_point_zero_zero\x00' + struct.pack('<QQ', 100, 0x303c000000000000),
    ])
    value = struct.pack('<i', len(elements) + 5) + elements + b'\x00'
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson, b blob") as table:
        p = unique_key_int()
        cql.execute(cql.prepare(f"INSERT INTO {table}(p, doc, b) VALUES (?, ?, ?)"), [p, value, value])
        assert list(cql.execute(f"SELECT doc FROM {table} WHERE p={p}")) == [(value,)]
        # Casting to and from a blob doesn't change the bytes either.
        assert list(cql.execute(f"SELECT CAST(doc AS blob), CAST(b AS bson) FROM {table} WHERE p={p}")) == [(value, value)]

# The helper's encoding of {'a': 5} is the 12 bytes the BSON specification gives.
def test_bson_encoding_of_document(cql, test_keyspace, scylla_only):
    assert bson_encode({'a': 5}) == bytes.fromhex('0c000000 10 6100 05000000 00')

# Bound values that aren't valid BSON documents are rejected.
@pytest.mark.parametrize("value", [
        b'\x01\x02\x03',                                # not BSON at all
        bytes.fromhex('0e000000 02 6100 02000000 c300 00'),  # a string that isn't UTF-8
        bson_encode({'1': 'x'})[:-1],                   # truncated
        bson_encode({'a': 1}) + b'\x00',                # trailing bytes
        bytes.fromhex('08000000 06 6100 00'),           # a deprecated type (undefined)
    ], ids=['garbage', 'bad_utf8', 'truncated', 'trailing_bytes', 'deprecated_type'])
def test_bson_bind_rejects_invalid_value(cql, test_keyspace, scylla_only, value):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        insert = cql.prepare(f"INSERT INTO {table}(p, doc) VALUES (?, ?)")
        with pytest.raises(InvalidRequest):
            cql.execute(insert, [unique_key_int(), value])

# An array must use the keys "0", "1", ... in order.
def test_bson_bind_rejects_bad_array_keys(cql, test_keyspace, scylla_only):
    array = bson_encode({'0': 1, '2': 2})
    value = struct.pack('<i', 4 + 1 + 2 + len(array) + 1) + b'\x04a\x00' + array + b'\x00'
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        insert = cql.prepare(f"INSERT INTO {table}(p, doc) VALUES (?, ?)")
        with pytest.raises(InvalidRequest):
            cql.execute(insert, [unique_key_int(), value])

# CAST(bson AS blob) returns the encoding.
def test_bson_cast_to_blob(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        insert = cql.prepare(f"INSERT INTO {table}(p, doc) VALUES (?, ?)")
        cql.execute(insert, [p, bson_encode({'a': [1, 2]})])
        assert list(cql.execute(f"SELECT CAST(doc AS blob) FROM {table} WHERE p={p}")) == [(bson_encode({'a': [1, 2]}),)]

# CAST(text AS bson) parses JSON text, and CAST(bson AS text) writes it.
def test_bson_cast_text(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, t text, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, t) VALUES ({p}, '{{\"a\": [1, 2.5, \"x\"]}}')")
        assert list(cql.execute(f"SELECT CAST(t AS bson) FROM {table} WHERE p={p}")) == [(bson_encode({'a': [1, 2.5, 'x']}),)]
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{'a': [1, 2.5, 'x']}})")
        assert list(cql.execute(f"SELECT CAST(doc AS text) FROM {table} WHERE p={p}")) == [('{"a": [1, 2.5, "x"]}',)]

# CAST(text AS bson) rejects text that is not JSON.
def test_bson_cast_text_invalid(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, t text") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, t) VALUES ({p}, '{{a')")
        with pytest.raises(InvalidRequest, match='Cannot cast text to bson'):
            cql.execute(f"SELECT CAST(t AS bson) FROM {table} WHERE p={p}")

# INSERT JSON and fromJson() take a bson column's value as JSON, so the
# output of SELECT JSON and toJson() can be written back.
def test_bson_insert_json_round_trip(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p1 = unique_key_int()
        p2 = unique_key_int()
        p3 = unique_key_int()
        value = {'name': 'Alice', 'tags': ['a', 'b'], 'address': {'zip': 12345}, 'score': 2.5, 'big': 3000000000}
        cql.execute(cql.prepare(f"INSERT INTO {table}(p, doc) VALUES (?, ?)"), [p1, bson_encode(value)])
        [(row_json,)] = cql.execute(f"SELECT JSON p, doc FROM {table} WHERE p={p1}")
        cql.execute(cql.prepare(f"INSERT INTO {table} JSON ?"), [row_json.replace(str(p1), str(p2), 1)])
        [(doc_json,)] = cql.execute(f"SELECT toJson(doc) FROM {table} WHERE p={p1}")
        cql.execute(cql.prepare(f"INSERT INTO {table}(p, doc) VALUES (?, fromJson(?))"), [p3, doc_json])
        assert list(cql.execute(f"SELECT doc FROM {table} WHERE p IN ({p2}, {p3})")) == [(bson_encode(value),)] * 2

# JSON input takes MongoDB Extended JSON: the types that JSON lacks are
# written as "$"-keyed objects, which toJson() writes too.
@pytest.mark.parametrize("extended_json", [
        '{"v": {"$oid": "507f1f77bcf86cd799439011"}}',
        '{"v": {"$date": {"$numberLong": "1700000000000"}}}',
        '{"v": {"$numberDecimal": "1.50"}}',
        '{"v": {"$binary": {"base64": "AQID", "subType": "00"}}}',
        '{"a": {"when": {"$date": {"$numberLong": "0"}}}}',
    ], ids=['object_id', 'date', 'decimal128', 'binary', 'nested'])
def test_bson_from_extended_json(cql, test_keyspace, scylla_only, extended_json):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(cql.prepare(f"INSERT INTO {table}(p, doc) VALUES (?, fromJson(?))"), [p, extended_json])
        assert list(cql.execute(f"SELECT toJson(doc) FROM {table} WHERE p={p}")) == [(extended_json,)]

# A malformed extended JSON wrapper is rejected, not stored as a document.
def test_bson_from_extended_json_malformed(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        insert = cql.prepare(f"INSERT INTO {table}(p, doc) VALUES (?, fromJson(?))")
        with pytest.raises(FunctionFailure, match=r'\$oid'):
            cql.execute(insert, [unique_key_int(), '{"id": {"$oid": "xyz"}}'])

# toJson() writes a double with all its digits.
def test_bson_to_json_double_precision(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{'pi': 3.141592653589793, 'whole': 2.0}})")
        assert list(cql.execute(f"SELECT toJson(doc) FROM {table} WHERE p={p}")) == [('{"pi": 3.141592653589793, "whole": 2.0}',)]


# --- bson literal tests: map and list literals inserted into bson columns ---

# Insert a bson literal into a bson column, and check that reading it back
# yields the BSON encoding of expected.
def check_json_literal(cql, test_keyspace, literal, expected):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {literal})")
        assert list(cql.execute(f"SELECT doc FROM {table} WHERE p={p}")) == [(bson_encode(expected),)]

# A simple map literal becomes a BSON document.
def test_bson_literal_simple_map(cql, test_keyspace, scylla_only):
    check_json_literal(cql, test_keyspace, "{'hello': 'world'}", {'hello': 'world'})

# Integers are stored as int32 when they fit, and as int64 otherwise.
def test_bson_literal_integers(cql, test_keyspace, scylla_only):
    check_json_literal(cql, test_keyspace, "{'small': 42, 'big': 3000000000}", {'small': 42, 'big': 3000000000})

# Negative integers.
def test_bson_literal_negative_int(cql, test_keyspace, scylla_only):
    check_json_literal(cql, test_keyspace, "{'v': -42}", {'v': -42})

# Float, boolean, and null values.
def test_bson_literal_mixed_scalars(cql, test_keyspace, scylla_only):
    check_json_literal(cql, test_keyspace, "{'pi': 3.14, 'flag': true, 'nothing': null}",
                       {'pi': 3.14, 'flag': True, 'nothing': None})

# A nested map literal becomes an embedded document.
def test_bson_literal_nested_document(cql, test_keyspace, scylla_only):
    check_json_literal(cql, test_keyspace, "{'outer': {'inner': 1}}", {'outer': {'inner': 1}})

# A list literal becomes a BSON array.
def test_bson_literal_array_value(cql, test_keyspace, scylla_only):
    check_json_literal(cql, test_keyspace, "{'tags': [1, 2, 3]}", {'tags': [1, 2, 3]})

# The empty map literal becomes an empty document.
def test_bson_literal_empty_document(cql, test_keyspace, scylla_only):
    check_json_literal(cql, test_keyspace, "{}", {})

# A complex nested structure with mixed types.
def test_bson_literal_complex(cql, test_keyspace, scylla_only):
    check_json_literal(cql, test_keyspace, "{'name': 'Alice', 'age': 30, 'scores': [95, 87], 'addr': {'city': 'NYC'}}",
                       {'name': 'Alice', 'age': 30, 'scores': [95, 87], 'addr': {'city': 'NYC'}})

# Inserting NULL into a bson column works.
def test_bson_literal_null_column(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, null)")
        assert list(cql.execute(f"SELECT doc FROM {table} WHERE p={p}")) == [(None,)]

# A bson value is a document, so a list literal is not one; it can only be a
# member of a document.
def test_bson_literal_top_level_array(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        with pytest.raises(InvalidRequest):
            cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({unique_key_int()}, [1, 'two', [3]])")

# Document keys can't contain a NUL character (BSON keys are c-strings).
def test_bson_literal_rejects_nul_in_key(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        with pytest.raises(InvalidRequest, match='NUL'):
            cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({unique_key_int()}, {{'a\0b': 1}})")


# --- Converting bson values to JSON text ---

# toJson() renders a document as a JSON object.
@pytest.mark.parametrize("literal,expected", [
        ("{'a': 1, 'b': ['x', true, null]}", '{"a": 1, "b": ["x", true, null]}'),
        ("{}", '{}'),
    ], ids=['document', 'empty_document'])
def test_bson_to_json(cql, test_keyspace, scylla_only, literal, expected):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {literal})")
        assert list(cql.execute(f"SELECT toJson(doc) FROM {table} WHERE p={p}")) == [(expected,)]

# SELECT JSON embeds a document as a JSON object.
def test_bson_select_json(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{'a': 'hi'}})")
        assert list(cql.execute(f"SELECT JSON doc FROM {table} WHERE p={p}")) == [('{"doc": {"a": "hi"}}',)]

# A bson value is a document, so JSON text that is not an object is not one.
# That includes the objects that extended JSON writes a scalar as.
@pytest.mark.parametrize("json_text", ['5', '"hi"', '[1, 2]', 'true', '{"$numberLong": "5"}'],
                         ids=['number', 'string', 'array', 'boolean', 'extended_scalar'])
def test_bson_from_json_rejects_non_document(cql, test_keyspace, scylla_only, json_text):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        insert = cql.prepare(f"INSERT INTO {table}(p, doc) VALUES (?, fromJson(?))")
        with pytest.raises(FunctionFailure, match='document'):
            cql.execute(insert, [unique_key_int(), json_text])


# --- Lua UDFs ---

# A Lua UDF sees a bson document as a table and can return a new document.
def test_bson_lua_document(cql, test_keyspace, scylla_only):
    body = "(doc bson) RETURNS NULL ON NULL INPUT RETURNS bson LANGUAGE lua AS 'return {n = doc.n + 1, tags = doc.tags}'"
    with new_function(cql, test_keyspace, body) as fun, \
            new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{'n': 1, 'tags': ['a']}})")
        [(result,)] = cql.execute(f"SELECT toJson({test_keyspace}.{fun}(doc)) FROM {table} WHERE p={p}")
        # Lua table iteration order is unspecified.
        assert result in ['{"n": 2, "tags": ["a"]}', '{"tags": ["a"], "n": 2}']

# A bson value is a document, so a Lua UDF can't return a scalar or an array as one.
@pytest.mark.parametrize("returned", ['42', '"hi"', '{1, 2, 3}'], ids=['number', 'string', 'array'])
def test_bson_lua_rejects_non_document(cql, test_keyspace, scylla_only, returned):
    body = f"(doc bson) RETURNS NULL ON NULL INPUT RETURNS bson LANGUAGE lua AS 'return {returned}'"
    with new_function(cql, test_keyspace, body) as fun, \
            new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{}})")
        with pytest.raises(InvalidRequest, match='document'):
            cql.execute(f"SELECT {test_keyspace}.{fun}(doc) FROM {table} WHERE p={p}")

# A Lua UDF can't return a bson value with a string that isn't valid UTF-8.
def test_bson_lua_rejects_invalid_value(cql, test_keyspace, scylla_only):
    body = "(doc bson) RETURNS NULL ON NULL INPUT RETURNS bson LANGUAGE lua AS 'return {s = \"\\255\"}'"
    with new_function(cql, test_keyspace, body) as fun, \
            new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{}})")
        with pytest.raises(InvalidRequest, match='UTF-8'):
            cql.execute(f"SELECT {test_keyspace}.{fun}(doc) FROM {table} WHERE p={p}")


# --- SELECT tests: (type)doc.field and (type)doc.arr[idx] in selectors ---

# Extract an integer field from a JSON document.
def test_bson_select_field_int(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{'x': 42, 'y': 'hello'}})")
        assert list(cql.execute(f"SELECT (int)doc.x FROM {table} WHERE p={p}")) == [(42,)]

# Extract a text field from a JSON document.
def test_bson_select_field_text(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{'name': 'Alice'}})")
        assert list(cql.execute(f"SELECT (text)doc.name FROM {table} WHERE p={p}")) == [('Alice',)]

# Missing field returns NULL.
def test_bson_select_field_missing(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{'a': 1}})")
        assert list(cql.execute(f"SELECT (int)doc.nonexistent FROM {table} WHERE p={p}")) == [(None,)]

# Nested field access: (text)doc.outer.inner
def test_bson_select_field_nested(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{'outer': {{'inner': 'deep'}}}})")
        assert list(cql.execute(f"SELECT (text)doc.outer.inner FROM {table} WHERE p={p}")) == [('deep',)]

# Array subscript: (int)doc.arr[1]
def test_bson_select_array_subscript(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{'arr': [10, 20, 30]}})")
        assert list(cql.execute(f"SELECT (int)doc.arr[1] FROM {table} WHERE p={p}")) == [(20,)]

# Array subscript out of range returns NULL.
def test_bson_select_array_oob(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{'arr': [10]}})")
        assert list(cql.execute(f"SELECT (int)doc.arr[99] FROM {table} WHERE p={p}")) == [(None,)]

# Mixed path: (bigint)doc.users[1].age
def test_bson_select_mixed_path(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, "
                    f"{{'users': [{{'name': 'Bob', 'age': 25}}, {{'name': 'Eve', 'age': 30}}]}})")
        assert list(cql.execute(f"SELECT (bigint)doc.users[1].age FROM {table} WHERE p={p}")) == [(30,)]

# Type mismatch returns NULL (asking for int but field is a string).
def test_bson_select_type_mismatch(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{'name': 'Alice'}})")
        assert list(cql.execute(f"SELECT (int)doc.name FROM {table} WHERE p={p}")) == [(None,)]

# Boolean extraction: (boolean)doc.flag
def test_bson_select_boolean(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{'flag': true}})")
        assert list(cql.execute(f"SELECT (boolean)doc.flag FROM {table} WHERE p={p}")) == [(True,)]

# Sub-document extraction as bson: (bson)doc.sub
def test_bson_select_subdoc(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{'sub': {{'a': 1}}}})")
        assert list(cql.execute(f"SELECT (bson)doc.sub FROM {table} WHERE p={p}")) == [(bson_encode({'a': 1}),)]

# Double extraction: (double)doc.val
def test_bson_select_double(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{'val': 3.14}})")
        assert list(cql.execute(f"SELECT (double)doc.val FROM {table} WHERE p={p}")) == [(3.14,)]

# A number is converted to an integer type only if it fits: a fraction is
# truncated, like CAST does, but a value out of range gives NULL.
def test_bson_select_integer_range(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{'fraction': -3.7, 'big': 3000000000, 'huge': 1e300, 'edge': 2147483648.0}})")
        assert list(cql.execute(f"SELECT (int)doc.fraction, (bigint)doc.fraction FROM {table} WHERE p={p}")) == [(-3, -3)]
        assert list(cql.execute(f"SELECT (int)doc.big, (bigint)doc.big FROM {table} WHERE p={p}")) == [(None, 3000000000)]
        assert list(cql.execute(f"SELECT (int)doc.huge, (bigint)doc.huge FROM {table} WHERE p={p}")) == [(None, None)]
        assert list(cql.execute(f"SELECT (int)doc.edge, (bigint)doc.edge FROM {table} WHERE p={p}")) == [(None, 2147483648)]

# A path is followed through nested documents and arrays in one go; a step
# that does not apply gives NULL.
def test_bson_select_deep_path(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{'a': [{{'b': {{'c': [10, 20, 30]}}}}, 'x'], '7': 'seven'}})")
        select = f"SELECT (int)doc.a[0].b.c[2], (int)doc.a[0].b['c'][1], (text)doc.a[1], (text)doc[7] FROM {table} WHERE p={p}"
        assert list(cql.execute(select)) == [(30, 20, 'x', 'seven')]
        select = f"SELECT (int)doc.a[0].b.c[3], (int)doc.a[1].b, (int)doc.a[-1], (int)doc.a.b FROM {table} WHERE p={p}"
        assert list(cql.execute(select)) == [(None, None, None, None)]

# NULL column: (int)doc.x on a NULL doc returns NULL.
def test_bson_select_null_column(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p) VALUES ({p})")
        assert list(cql.execute(f"SELECT (int)doc.x FROM {table} WHERE p={p}")) == [(None,)]

# A path that nothing gives a type to evaluates to a document that holds the
# one member it selects, of whatever type, under the key the member has in
# the document or array it was found in. A client takes the document's only
# member.
@pytest.mark.parametrize("path,expected", [
        ("doc.a", {'a': 5}),
        ("doc.b", {'b': {'j': [1, 2, 'aa']}}),
        ("doc.b.j", {'j': [1, 2, 'aa']}),
        ("doc.b.j[2]", {'2': 'aa'}),
        ("doc.c", {'c': None}),
        ("doc[7]", {'7': 'seven'}),
    ], ids=['int', 'document', 'array', 'array_element', 'null', 'number_as_key'])
def test_bson_select_field_uncast(cql, test_keyspace, scylla_only, path, expected):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{'a': 5, 'b': {{'j': [1, 2, 'aa']}}, 'c': null, '7': 'seven'}})")
        assert list(cql.execute(f"SELECT {path} FROM {table} WHERE p={p}")) == [(bson_encode(expected),)]

# A string subscript selects a field by name, which allows any key, even
# one that isn't a valid identifier. An integer subscript selects an array
# element. They mix freely with dot notation.
@pytest.mark.parametrize("path,expected", [
        ("doc['a']", {'a': 5}),
        ("doc['key with spaces']", {'key with spaces': 'x'}),
        ("doc['b']['j'][2]", {'2': 'aa'}),
        ("doc.b['j'][0]", {'0': 1}),
        ("(int)doc['a']", 5),
        ("doc['missing']", None),
    ], ids=['field', 'non_identifier_key', 'chained', 'mixed_with_dot', 'cast', 'missing'])
def test_bson_select_string_subscript(cql, test_keyspace, scylla_only, path, expected):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{'a': 5, 'key with spaces': 'x', 'b': {{'j': [1, 2, 'aa']}}}})")
        [(result,)] = cql.execute(f"SELECT {path} FROM {table} WHERE p={p}")
        if path.startswith('(int)') or expected is None:
            assert result == expected
        else:
            assert result == bson_encode(expected)

# A bind marker subscript needs a type hint: (text) selects a field and (int)
# selects an array element. Without one, the query is rejected.
def test_bson_select_bind_marker_subscript(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{'a': [10, 20]}})")
        select_field = cql.prepare(f"SELECT (int)doc[(text)?][(int)?] FROM {table} WHERE p=?")
        assert list(cql.execute(select_field, ['a', 1, p])) == [(20,)]
        # With no type, the result is keyed by what the last marker was bound to.
        select_untyped = cql.prepare(f"SELECT doc[(text)?][(int)?] FROM {table} WHERE p=?")
        assert list(cql.execute(select_untyped, ['a', 1, p])) == [(bson_encode({'1': 20}),)]
        with pytest.raises(InvalidRequest, match='type hint'):
            cql.prepare(f"SELECT doc[?] FROM {table} WHERE p=?")

# A subscript that is neither text nor int is rejected.
@pytest.mark.parametrize("key", ["1.5", "true", "(bigint)?"])
def test_bson_select_bad_subscript_type(cql, test_keyspace, scylla_only, key):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        with pytest.raises(InvalidRequest, match='bson'):
            cql.prepare(f"SELECT doc[{key}] FROM {table} WHERE p=1")

# A missing field is NULL (a CQL NULL, unlike the BSON null above).
def test_bson_select_field_uncast_missing(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{'a': 5}})")
        assert list(cql.execute(f"SELECT doc.x FROM {table} WHERE p={p}")) == [(None,)]

# Selecting a member of a scalar yields NULL.
def test_bson_select_field_of_scalar(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{'a': 5}})")
        assert list(cql.execute(f"SELECT doc.a.x, doc.a[0], (int)doc.a.x FROM {table} WHERE p={p}")) == [(None, None, None)]

# (bson)doc.sub is the member itself if it is a document, and NULL if it is
# anything else. This differs from doc.sub, which holds the member.
def test_bson_select_member_as_bson(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{'sub': {{'x': 1}}, 'arr': [1], 'n': 5}})")
        assert list(cql.execute(f"SELECT (bson)doc.sub, doc.sub, (bson)doc.arr, (bson)doc.n FROM {table} WHERE p={p}")) == [
                (bson_encode({'x': 1}), bson_encode({'sub': {'x': 1}}), None, None)]

# A function that takes a bson value gets what a path with no type gives, a
# document that holds the member; a type hint makes it the member itself.
def test_bson_select_path_as_bson_function_argument(cql, test_keyspace, scylla_only):
    body = "(d bson) RETURNS NULL ON NULL INPUT RETURNS text LANGUAGE lua AS 'for k, v in pairs(d) do return k end'"
    with new_function(cql, test_keyspace, body) as fun, \
            new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{'sub': {{'x': 1}}}})")
        assert list(cql.execute(f"SELECT {test_keyspace}.{fun}(doc.sub), {test_keyspace}.{fun}((bson)doc.sub) FROM {table} WHERE p={p}")) == [('sub', 'x')]

# A path takes the type of the function parameter it is an argument of.
def test_bson_select_path_as_function_argument(cql, test_keyspace, scylla_only):
    body = "(n bigint) RETURNS NULL ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return n * 2'"
    with new_function(cql, test_keyspace, body) as fun, \
            new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{'a': {{'b': [20, 21]}}, 's': 'x'}})")
        assert list(cql.execute(f"SELECT {test_keyspace}.{fun}(doc.a.b[1]), {test_keyspace}.{fun}(doc.s) FROM {table} WHERE p={p}")) == [(42, None)]

# A path can't be given a type that no BSON type converts to.
def test_bson_select_unsupported_type(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        with pytest.raises(InvalidRequest, match='uuid'):
            cql.execute(f"SELECT (uuid)doc.a FROM {table} WHERE p=1")

# An uncast field can be converted to JSON text with toJson().
def test_bson_select_field_uncast_to_json(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{'a': {{'b': 'x'}}}})")
        assert list(cql.execute(f"SELECT toJson(doc.a), toJson(doc.a.b) FROM {table} WHERE p={p}")) == [('{"a": {"b": "x"}}', '{"b": "x"}')]


# --- IF condition (LWT) tests: (type)doc.field in UPDATE ... IF ---

# IF (int)doc.field = value — condition matches, update applied.
def test_bson_if_field_int_match(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson, v int") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc, v) VALUES ({p}, {{'age': 42}}, 0)")
        cql.execute(f"UPDATE {table} SET v = 1 WHERE p = {p} IF (int)doc.age = 42")
        assert list(cql.execute(f"SELECT v FROM {table} WHERE p={p}")) == [(1,)]

# IF (int)doc.field = value — condition does not match, update not applied.
def test_bson_if_field_int_no_match(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson, v int") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc, v) VALUES ({p}, {{'age': 42}}, 0)")
        cql.execute(f"UPDATE {table} SET v = 1 WHERE p = {p} IF (int)doc.age = 99")
        assert list(cql.execute(f"SELECT v FROM {table} WHERE p={p}")) == [(0,)]

# IF (text)doc.name = 'Alice' — text field comparison.
def test_bson_if_field_text(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson, v int") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc, v) VALUES ({p}, {{'name': 'Alice'}}, 0)")
        cql.execute(f"UPDATE {table} SET v = 1 WHERE p = {p} IF (text)doc.name = 'Alice'")
        assert list(cql.execute(f"SELECT v FROM {table} WHERE p={p}")) == [(1,)]

# IF (int)doc.nested.val = 7 — nested field access.
def test_bson_if_field_nested(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson, v int") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc, v) VALUES ({p}, {{'nested': {{'val': 7}}}}, 0)")
        cql.execute(f"UPDATE {table} SET v = 1 WHERE p = {p} IF (int)doc.nested.val = 7")
        assert list(cql.execute(f"SELECT v FROM {table} WHERE p={p}")) == [(1,)]

# IF (int)doc.arr[1] = 20 — array subscript in condition.
def test_bson_if_field_array(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson, v int") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc, v) VALUES ({p}, {{'arr': [10, 20, 30]}}, 0)")
        cql.execute(f"UPDATE {table} SET v = 1 WHERE p = {p} IF (int)doc.arr[1] = 20")
        assert list(cql.execute(f"SELECT v FROM {table} WHERE p={p}")) == [(1,)]

# IF (int)doc.missing = null — missing field yields NULL, NULL = NULL is true in LWT.
def test_bson_if_field_missing_null(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson, v int") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc, v) VALUES ({p}, {{'a': 1}}, 0)")
        cql.execute(f"UPDATE {table} SET v = 1 WHERE p = {p} IF (int)doc.missing = null")
        assert list(cql.execute(f"SELECT v FROM {table} WHERE p={p}")) == [(1,)]

# IF (int)doc.field != value — not-equal operator.
def test_bson_if_field_neq(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson, v int") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc, v) VALUES ({p}, {{'x': 5}}, 0)")
        cql.execute(f"UPDATE {table} SET v = 1 WHERE p = {p} IF (int)doc.x != 99")
        assert list(cql.execute(f"SELECT v FROM {table} WHERE p={p}")) == [(1,)]

# IF (text)doc[0] = 'zero' — plain subscript on BSON column.
def test_bson_if_subscript_only(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson, v int") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc, v) VALUES ({p}, {{'0': 'zero', '1': 'one'}}, 0)")
        cql.execute(f"UPDATE {table} SET v = 1 WHERE p = {p} IF (text)doc[0] = 'zero'")
        assert list(cql.execute(f"SELECT v FROM {table} WHERE p={p}")) == [(1,)]

# IF (bson)doc.sub = {...} — a sub-document compares equal to a bson literal.
def test_bson_if_uncast_subdocument(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson, v int") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc, v) VALUES ({p}, {{'sub': {{'a': 1}}}}, 0)")
        cql.execute(f"UPDATE {table} SET v = 1 WHERE p = {p} IF (bson)doc.sub = {{'a': 2}}")
        assert list(cql.execute(f"SELECT v FROM {table} WHERE p={p}")) == [(0,)]
        cql.execute(f"UPDATE {table} SET v = 1 WHERE p = {p} IF (bson)doc.sub = {{'a': 1}}")
        assert list(cql.execute(f"SELECT v FROM {table} WHERE p={p}")) == [(1,)]


# --- WHERE clause tests: (type)doc.field in WHERE ... ALLOW FILTERING ---

# WHERE (int)doc.field = value — match returns the row.
def test_bson_where_field_int_match(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson, v int") as table:
        p1 = unique_key_int()
        p2 = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc, v) VALUES ({p1}, {{'age': 42}}, 10)")
        cql.execute(f"INSERT INTO {table}(p, doc, v) VALUES ({p2}, {{'age': 99}}, 20)")
        rows = list(cql.execute(f"SELECT v FROM {table} WHERE p IN ({p1},{p2}) AND (int)doc.age = 42 ALLOW FILTERING"))
        assert len(rows) == 1 and rows[0].v == 10

# WHERE (int)doc.field = value — no match returns no rows.
def test_bson_where_field_int_no_match(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{'age': 42}})")
        rows = list(cql.execute(f"SELECT p FROM {table} WHERE p = {p} AND (int)doc.age = 99 ALLOW FILTERING"))
        assert len(rows) == 0

# WHERE (text)doc.name = 'Alice' — text field filtering.
def test_bson_where_field_text(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p1 = unique_key_int()
        p2 = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p1}, {{'name': 'Alice'}})")
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p2}, {{'name': 'Bob'}})")
        rows = list(cql.execute(f"SELECT p FROM {table} WHERE p IN ({p1},{p2}) AND (text)doc.name = 'Alice' ALLOW FILTERING"))
        assert len(rows) == 1

# WHERE (int)doc.nested.val = 7 — nested field access.
def test_bson_where_field_nested(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p1 = unique_key_int()
        p2 = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p1}, {{'nested': {{'val': 7}}}})")
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p2}, {{'nested': {{'val': 8}}}})")
        rows = list(cql.execute(f"SELECT p FROM {table} WHERE p IN ({p1},{p2}) AND (int)doc.nested.val = 7 ALLOW FILTERING"))
        assert len(rows) == 1

# WHERE (int)doc.arr[1] = 20 — array subscript in WHERE.
def test_bson_where_field_array(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p1 = unique_key_int()
        p2 = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p1}, {{'arr': [10, 20, 30]}})")
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p2}, {{'arr': [40, 50, 60]}})")
        rows = list(cql.execute(f"SELECT p FROM {table} WHERE p IN ({p1},{p2}) AND (int)doc.arr[1] = 20 ALLOW FILTERING"))
        assert len(rows) == 1

# WHERE (int)doc.missing = 42 — missing field yields NULL, no match.
def test_bson_where_field_missing(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{'a': 1}})")
        rows = list(cql.execute(f"SELECT p FROM {table} WHERE p = {p} AND (int)doc.missing = 42 ALLOW FILTERING"))
        assert len(rows) == 0

# WHERE (text)doc[0] = 'zero' — plain subscript on BSON column.
def test_bson_where_subscript_only(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p1 = unique_key_int()
        p2 = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p1}, {{'0': 'zero', '1': 'one'}})")
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p2}, {{'0': 'nope'}})")
        rows = list(cql.execute(f"SELECT p FROM {table} WHERE p IN ({p1},{p2}) AND (text)doc[0] = 'zero' ALLOW FILTERING"))
        assert len(rows) == 1

# WHERE with combined PK restriction and BSON field filter.
def test_bson_where_with_pk_restriction(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p1 = unique_key_int()
        p2 = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p1}, {{'x': 10}})")
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p2}, {{'x': 20}})")
        # PK restriction + BSON field filter — match
        rows = list(cql.execute(f"SELECT p FROM {table} WHERE p = {p1} AND (int)doc.x = 10 ALLOW FILTERING"))
        assert len(rows) == 1
        # PK matches but BSON field doesn't
        rows = list(cql.execute(f"SELECT p FROM {table} WHERE p = {p1} AND (int)doc.x = 99 ALLOW FILTERING"))
        assert len(rows) == 0

# WHERE (bson)doc.sub = {...} — a sub-document compares equal to a bson literal.
def test_bson_where_uncast_subdocument(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p1 = unique_key_int()
        p2 = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p1}, {{'sub': {{'a': 1}}}})")
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p2}, {{'sub': {{'a': 2}}}})")
        rows = list(cql.execute(f"SELECT p FROM {table} WHERE p IN ({p1},{p2}) AND (bson)doc.sub = {{'a': 1}} ALLOW FILTERING"))
        assert rows == [(p1,)]

# String subscripts and hinted bind marker subscripts work in WHERE and IF.
def test_bson_where_and_if_string_subscript(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson, v int") as table:
        p1 = unique_key_int()
        p2 = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc, v) VALUES ({p1}, {{'first name': 'Ann', 'tags': ['a', 'b']}}, 0)")
        cql.execute(f"INSERT INTO {table}(p, doc, v) VALUES ({p2}, {{'first name': 'Bob', 'tags': ['c']}}, 0)")
        rows = list(cql.execute(f"SELECT p FROM {table} WHERE p IN ({p1},{p2}) AND (text)doc['first name'] = 'Ann' ALLOW FILTERING"))
        assert rows == [(p1,)]
        select = cql.prepare(f"SELECT p FROM {table} WHERE p IN ({p1},{p2}) AND (text)doc[(text)?][(int)?] = ? ALLOW FILTERING")
        assert list(cql.execute(select, ['tags', 1, 'b'])) == [(p1,)]
        cql.execute(f"UPDATE {table} SET v = 1 WHERE p = {p2} IF (text)doc['first name'] = 'Bob'")
        assert list(cql.execute(f"SELECT v FROM {table} WHERE p={p2}")) == [(1,)]
        with pytest.raises(InvalidRequest, match='type hint'):
            cql.prepare(f"SELECT p FROM {table} WHERE (text)doc[?] = 'Ann' ALLOW FILTERING")


# A path on the left-hand side of a relation needs a type hint: nothing else
# there gives it a type.
def test_bson_relation_needs_type_hint(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, v int, doc bson") as table:
        with pytest.raises(InvalidRequest, match='type hint'):
            cql.execute(f"SELECT p FROM {table} WHERE doc.a = 5 ALLOW FILTERING")
        with pytest.raises(InvalidRequest, match='type hint'):
            cql.execute(f"UPDATE {table} SET v = 1 WHERE p = 1 IF doc.a[0] = 5")


# --- A type hint on something that is not a path into a bson value ---

# On the left-hand side of a relation, in WHERE and in IF, a type hint is only
# for a path into a bson value.
def test_bson_type_hint_of_non_bson(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, v int, m map<int, int>, doc bson") as table:
        p = unique_key_int()
        with pytest.raises(InvalidRequest, match='Cannot cast'):
            cql.execute(f"SELECT p FROM {table} WHERE (bigint)m[1] = 0 ALLOW FILTERING")
        with pytest.raises(InvalidRequest, match='Cannot cast'):
            cql.execute(f"UPDATE {table} SET v = 1 WHERE p = {p} IF (bigint)m[1] = 0")
        for operand in ['v', 'doc']:
            with pytest.raises(SyntaxException):
                cql.execute(f"SELECT p FROM {table} WHERE (bigint){operand} = 0 ALLOW FILTERING")
            with pytest.raises(SyntaxException):
                cql.execute(f"UPDATE {table} SET v = 1 WHERE p = {p} IF (bigint){operand} = 0")

# A whole bson value has a type, so a type hint can't give it another.
def test_bson_type_hint_of_whole_value(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson") as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc) VALUES ({p}, {{'x': 5}})")
        assert list(cql.execute(f"SELECT (bson)doc FROM {table} WHERE p = {p}")) == [(bson_encode({'x': 5}),)]
        with pytest.raises(InvalidRequest, match='Cannot cast'):
            cql.execute(f"SELECT (int)doc FROM {table} WHERE p = {p}")



# Values are compared as MongoDB compares them: numbers by their value,
# whatever their type, and values of different kinds by the kind.
def test_bson_compared_by_value(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, doc bson, v int") as table:
        p1 = unique_key_int()
        p2 = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, doc, v) VALUES ({p1}, {{'n': 1, 'sub': {{'x': 2}}}}, 0)")
        cql.execute(f"INSERT INTO {table}(p, doc, v) VALUES ({p2}, {{'n': 'one', 'sub': {{'x': 3}}}}, 0)")
        in_both = f"p IN ({p1},{p2})"
        # An int32 equals the double of the same value, at any depth.
        rows = list(cql.execute(f"SELECT p FROM {table} WHERE {in_both} AND doc = {{'n': 1.0, 'sub': {{'x': 2.0}}}} ALLOW FILTERING"))
        assert rows == [(p1,)]
        rows = list(cql.execute(f"SELECT p FROM {table} WHERE {in_both} AND (bson)doc.sub = {{'x': 3.0}} ALLOW FILTERING"))
        assert rows == [(p2,)]
        # A number sorts before a string, and 2 before 2.5 before 3.
        rows = list(cql.execute(f"SELECT p FROM {table} WHERE {in_both} AND doc < {{'n': ''}} ALLOW FILTERING"))
        assert rows == [(p1,)]
        rows = list(cql.execute(f"SELECT p FROM {table} WHERE {in_both} AND (bson)doc.sub > {{'x': 2.5}} ALLOW FILTERING"))
        assert rows == [(p2,)]
        # The same holds for an IF condition.
        cql.execute(f"UPDATE {table} SET v = 1 WHERE p = {p1} IF doc = {{'n': 1.0, 'sub': {{'x': 2.0}}}}")
        assert list(cql.execute(f"SELECT v FROM {table} WHERE p = {p1}")) == [(1,)]
        # The stored value keeps its types.
        assert list(cql.execute(f"SELECT toJson(doc) FROM {table} WHERE p = {p1}")) == [('{"n": 1, "sub": {"x": 2}}',)]
