#!/usr/bin/env python3
#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
# An example of migrating a MongoDB collection to a ScyllaDB table, using the
# bson CQL type. It also serves as an end-to-end test of that type.
#
# WARNING: This is an example, not a supported migration tool.
#
# A collection becomes a table with two columns:
#
#   CREATE TABLE ks.collection (id blob PRIMARY KEY, doc bson)
#
# `doc` holds a document exactly as MongoDB sent it: the bson type is a BSON
# document, so the bytes are bound as they are, and nothing is converted.
# `id` holds the 12 bytes of the document's _id, which must be an ObjectId. A
# collection with another kind of _id needs a key of its own choosing.
#
# The script has three steps, which run in this order unless some are named:
#
#   fill     insert generated documents, of all the BSON types, into MongoDB
#   migrate  copy the collection to ScyllaDB
#   verify   read the table back and compare it with the collection
#
# Usage:
#
#   mongodb_to_scylla.py [fill] [migrate] [verify] [--count N]
#       [--mongodb-uri mongodb://localhost:27017] [--scylla-host localhost]
#
# It needs the pymongo package and the ScyllaDB (or Cassandra) Python driver.

import argparse
import datetime
import decimal
import random
import sys

import bson
import bson.json_util
import bson.raw_bson
import pymongo
from bson.codec_options import CodecOptions
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args


def generate_document(rng, number):
    """Returns a document that uses every BSON type the bson type supports."""
    city = rng.choice(['Tel Aviv', 'Paris', 'Kraków', '東京', 'São Paulo'])
    return {
        # No _id: MongoDB's driver adds an ObjectId.
        'number': number,                                           # int32
        'name': f'user-{number}',                                   # string
        'age': rng.randrange(18, 90),                               # int32
        'visits': bson.Int64(rng.randrange(2**40)),                 # int64, even when it would fit an int32
        'small_long': bson.Int64(number),
        'score': rng.random() * 100,                                # double
        'whole_double': float(rng.randrange(10)),                   # a double that holds an integer
        'balance': bson.Decimal128(decimal.Decimal(rng.randrange(10**6)) / 100),
        'trailing_zeros': bson.Decimal128('1.50'),                  # not the same encoding as 1.5
        'active': rng.random() < 0.5,                               # boolean
        'nothing': None,                                            # null
        'joined': datetime.datetime(2020, 1, 1) + datetime.timedelta(seconds=rng.randrange(10**8)),
        'avatar': bson.Binary(rng.randbytes(rng.randrange(64))),    # binary
        'uuid': bson.Binary(rng.randbytes(16), subtype=4),          # binary, with a subtype
        'friend': bson.ObjectId(rng.randbytes(12)),                 # ObjectId
        'pattern': bson.Regex('^user-[0-9]+$', 'i'),                # regular expression
        'script': bson.Code('function() { return 1; }'),            # JavaScript
        'version': bson.Timestamp(rng.randrange(2**31), number),    # timestamp
        'lowest': bson.MinKey(),
        'highest': bson.MaxKey(),
        'address': {                                                # embedded document
            'city': city,
            'zip': rng.randrange(10000, 99999),
            'geo': {'lat': rng.uniform(-90, 90), 'lon': rng.uniform(-180, 180)},
        },
        'tags': rng.sample(['a', 'b', 'c', 'd', 'e'], rng.randrange(6)),    # array, possibly empty
        'history': [{'at': number + i, 'what': rng.choice(['login', 'logout'])} for i in range(rng.randrange(4))],
        'mixed': [1, 'two', 3.0, None, [4, 5], {'six': 6}],         # an array of different types
        'key with spaces': 'x',
        '': 'empty key',
        # Keys in an order that sorting would change.
        'zebra': 1,
        'apple': 2,
    }


def fill(collection, count, seed):
    rng = random.Random(seed)
    collection.drop()
    documents = [generate_document(rng, number) for number in range(count)]
    for start in range(0, count, 1000):
        collection.insert_many(documents[start:start + 1000])
    print(f'fill: inserted {count} documents into MongoDB collection {collection.full_name}')


def raw_documents(collection):
    """Yields the collection's documents as MongoDB sent them, undecoded."""
    raw = collection.with_options(codec_options=CodecOptions(document_class=bson.raw_bson.RawBSONDocument))
    for document in raw.find():
        yield document


def object_id_of(raw_document):
    object_id = raw_document['_id']
    if not isinstance(object_id, bson.ObjectId):
        raise SystemExit(f'_id {object_id!r} is not an ObjectId; this example only keys a table by ObjectId')
    return object_id.binary


def migrate(collection, session, table, replication_factor):
    keyspace = table.split('.')[0]
    session.execute(f"CREATE KEYSPACE IF NOT EXISTS {keyspace} WITH replication = "
                    f"{{'class': 'NetworkTopologyStrategy', 'replication_factor': {replication_factor}}}")
    session.execute(f'DROP TABLE IF EXISTS {table}')
    session.execute(f'CREATE TABLE {table} (id blob PRIMARY KEY, doc bson)')
    insert = session.prepare(f'INSERT INTO {table} (id, doc) VALUES (?, ?)')
    count = 0
    batch = []

    def flush():
        nonlocal count
        for success, result in execute_concurrent_with_args(session, insert, batch, concurrency=32):
            if not success:
                raise result
        count += len(batch)
        batch.clear()

    for document in raw_documents(collection):
        # document.raw is the document's BSON encoding, which is the bson
        # column's value.
        batch.append((object_id_of(document), document.raw))
        if len(batch) == 1000:
            flush()
    flush()
    print(f'migrate: copied {count} documents to ScyllaDB table {table}')


class Mismatch(Exception):
    pass


def check(condition, message):
    if not condition:
        raise Mismatch(message)


def only_member(encoded):
    """The value of the only member of a document: how a member that was selected with no type is returned."""
    if encoded is None:
        return None
    (value,) = bson.decode(encoded).values()
    return value


def verify(collection, session, table):
    expected = {object_id_of(document): document.raw for document in raw_documents(collection)}

    # Every document comes back, byte for byte.
    found = 0
    for row in session.execute(f'SELECT id, doc FROM {table}'):
        check(row.id in expected, f'{row.id.hex()} is in ScyllaDB but not in MongoDB')
        check(row.doc == expected[row.id], f'{row.id.hex()}: the document read from ScyllaDB differs from MongoDB\'s')
        found += 1
    check(found == len(expected), f'ScyllaDB has {found} documents, MongoDB has {len(expected)}')
    print(f'verify: {found} documents are identical, byte for byte')

    # Members can be selected from a document on the server, and converted to
    # CQL types. Compare what ScyllaDB selects with what MongoDB's driver
    # decodes.
    select = session.prepare(
        f'''SELECT (text)doc.name AS name, (int)doc.age AS age, (bigint)doc.visits AS visits, (double)doc.score AS score,
                   (boolean)doc.active AS active, (timestamp)doc.joined AS joined, (blob)doc.avatar AS avatar,
                   (text)doc.address.city AS city, (int)doc.address.zip AS zip, (double)doc.address.geo.lat AS lat,
                   (text)doc.tags[0] AS first_tag, (text)doc.history[1].what AS second_event,
                   (text)doc['key with spaces'] AS spaced, (text)doc[''] AS empty_key,
                   (int)doc.name AS name_as_int, (int)doc.missing AS missing, (int)doc.nothing AS nothing,
                   (bson)doc.address AS address,
                   doc.balance AS balance, doc.tags AS tags, doc.friend AS friend, doc.mixed[4] AS nested_array
            FROM {table} WHERE id = ?''')
    checked = 0
    for object_id, raw in expected.items():
        document = bson.decode(raw)
        row = session.execute(select, [object_id]).one()
        history = document['history']
        selected = {
            'name': (row.name, document['name']),
            'age': (row.age, document['age']),
            'visits': (row.visits, document['visits']),
            'score': (row.score, document['score']),
            'active': (row.active, document['active']),
            'joined': (row.joined, document['joined']),
            'avatar': (row.avatar, bytes(document['avatar'])),
            'address.city': (row.city, document['address']['city']),
            'address.zip': (row.zip, document['address']['zip']),
            'address.geo.lat': (row.lat, document['address']['geo']['lat']),
            'tags[0]': (row.first_tag, document['tags'][0] if document['tags'] else None),
            'history[1].what': (row.second_event, history[1]['what'] if len(history) > 1 else None),
            "['key with spaces']": (row.spaced, document['key with spaces']),
            "['']": (row.empty_key, document['']),
            # A member of another type, a missing member and a BSON null all convert to NULL.
            '(int)name': (row.name_as_int, None),
            'missing': (row.missing, None),
            'nothing': (row.nothing, None),
            # (bson) gives a sub-document as it is.
            '(bson)address': (bson.decode(row.address), document['address']),
            # A member selected with no type comes in a document of its own,
            # whatever its type is.
            'balance': (only_member(row.balance), document['balance']),
            'tags': (only_member(row.tags), document['tags']),
            'friend': (only_member(row.friend), document['friend']),
            'mixed[4]': (only_member(row.nested_array), document['mixed'][4]),
        }
        for path, (from_scylla, from_mongodb) in selected.items():
            check(from_scylla == from_mongodb, f'{object_id.hex()}: {path} is {from_scylla!r} in ScyllaDB and {from_mongodb!r} in MongoDB')
        checked += 1
    print(f'verify: {len(selected)} selected members agree in each of {checked} documents')

    # Filtering on a member gives the rows that the equivalent MongoDB query does.
    queries = [
        ('(int)doc.age >= 50', {'age': {'$gte': 50}}),
        ("(text)doc.address.city = 'Paris'", {'address.city': 'Paris'}),
        ('(boolean)doc.active = true AND (int)doc.address.zip < 50000', {'active': True, 'address.zip': {'$lt': 50000}}),
        ("(text)doc.tags[0] = 'a'", {'tags.0': 'a'}),
    ]
    for where, mongodb_filter in queries:
        from_scylla = {row.id for row in session.execute(f'SELECT id FROM {table} WHERE {where} ALLOW FILTERING')}
        from_mongodb = {document['_id'].binary for document in collection.find(mongodb_filter, {'_id': 1})}
        check(from_scylla == from_mongodb,
              f'WHERE {where} finds {len(from_scylla)} documents in ScyllaDB; {mongodb_filter} finds {len(from_mongodb)} in MongoDB')
        print(f'verify: WHERE {where} finds the same {len(from_scylla)} documents as MongoDB')

    # toJson() writes a document as MongoDB Extended JSON, which MongoDB's
    # driver reads back as the same document.
    checked = 0
    for row in session.execute(f'SELECT id, toJson(doc) AS json FROM {table} LIMIT 100'):
        from_json = bson.json_util.loads(row.json)
        document = as_relaxed_extended_json_reads(bson.decode(expected[row.id]))
        check(bson.encode(from_json) == bson.encode(document),
              f'{row.id.hex()}: toJson() gives {row.json}, which does not read back as the document')
        checked += 1
    print(f'verify: toJson() reads back as the same document for {checked} documents')

    # fromJson() reads the canonical extended JSON that MongoDB's tools write
    # (mongoexport --jsonFormat=canonical), which names every type, and gives
    # the document that MongoDB has, byte for byte.
    from_json_table = f'{table}_from_json'
    session.execute(f'DROP TABLE IF EXISTS {from_json_table}')
    session.execute(f'CREATE TABLE {from_json_table} (id blob PRIMARY KEY, doc bson)')
    insert = session.prepare(f'INSERT INTO {from_json_table} (id, doc) VALUES (?, fromJson(?))')
    sample = list(expected.items())[:100]
    for object_id, raw in sample:
        canonical_json = bson.json_util.dumps(bson.decode(raw), json_options=bson.json_util.CANONICAL_JSON_OPTIONS)
        session.execute(insert, [object_id, canonical_json])
    for row in session.execute(f'SELECT id, doc FROM {from_json_table}'):
        check(row.doc == expected[row.id], f'{row.id.hex()}: fromJson() of canonical extended JSON does not give the document')
    session.execute(f'DROP TABLE {from_json_table}')
    print(f'verify: fromJson() of canonical extended JSON gives the same bytes for {len(sample)} documents')


def as_relaxed_extended_json_reads(value):
    """Returns a value as it is after a round trip through relaxed extended JSON.

    Relaxed extended JSON writes an int64 as a plain number. One that fits in
    32 bits therefore reads back as an int32. Nothing else changes.
    """
    if isinstance(value, dict):
        return {key: as_relaxed_extended_json_reads(member) for key, member in value.items()}
    if isinstance(value, list):
        return [as_relaxed_extended_json_reads(element) for element in value]
    if isinstance(value, bson.Int64):
        return int(value)   # encoded as an int32 if it fits, and as an int64 otherwise
    return value


def main():
    parser = argparse.ArgumentParser(description='Fill a MongoDB collection, migrate it to a ScyllaDB table with a bson column, and verify the result.')
    parser.add_argument('steps', nargs='*', choices=['fill', 'migrate', 'verify'], help='the steps to run (default: all)')
    parser.add_argument('--mongodb-uri', default='mongodb://localhost:27017')
    parser.add_argument('--database', default='example', help='the MongoDB database, and the ScyllaDB keyspace')
    parser.add_argument('--collection', default='users', help='the MongoDB collection, and the ScyllaDB table')
    parser.add_argument('--scylla-host', default='localhost')
    parser.add_argument('--scylla-port', type=int, default=9042)
    parser.add_argument('--replication-factor', type=int, default=1)
    parser.add_argument('--count', type=int, default=1000, help='the number of documents to generate')
    parser.add_argument('--seed', type=int, default=1, help='the seed of the generated documents')
    args = parser.parse_args()
    steps = args.steps or ['fill', 'migrate', 'verify']

    mongodb = pymongo.MongoClient(args.mongodb_uri)
    collection = mongodb[args.database][args.collection]
    table = f'{args.database}.{args.collection}'

    if 'fill' in steps:
        fill(collection, args.count, args.seed)
    if steps != ['fill']:
        cluster = Cluster([args.scylla_host], port=args.scylla_port)
        session = cluster.connect()
        try:
            if 'migrate' in steps:
                migrate(collection, session, table, args.replication_factor)
            if 'verify' in steps:
                try:
                    verify(collection, session, table)
                except Mismatch as mismatch:
                    print(f'verify: FAILED: {mismatch}', file=sys.stderr)
                    return 1
        finally:
            cluster.shutdown()
    return 0


if __name__ == '__main__':
    sys.exit(main())
