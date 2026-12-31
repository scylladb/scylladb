# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# Tests for DynamoDB's multi-attribute (composite) keys in Global Secondary
# Indexes (GSI). DynamoDB added support (Nov 2025) for GSI hash keys
# composed of up to 4 attributes and range keys composed of up to 4 attributes
# (8 total). This is GSI-only - base tables and LSIs remain limited to
# 1 HASH + optional 1 RANGE.
#
# These tests focus exclusively on composite-key-specific behavior. Single-key
# GSI behavior is already thoroughly tested in test_gsi.py.
#
# AWS DynamoDB rules for composite GSI keys:
#   - KeySchema: all HASH entries before all RANGE entries
#   - Limits: up to 4 HASH + up to 4 RANGE = max 8 total
#   - Query hash key: ALL hash key attrs must have equality (=) conditions
#   - Query range key: left-to-right in KeySchema order; no skipping; inequality
#     (>, <, >=, <=, BETWEEN, begins_with) must be the LAST condition
#   - FilterExpression cannot reference ANY key attribute of the queried index
#   - Sparse index: items missing ANY GSI key attribute are NOT indexed
#   - Each composite key attr can have its own type (S, N, B)
#
# Alternator-specific deviations from AWS DynamoDB behavior:
#   - Legacy KeyConditions (as opposed to KeyConditionExpression) is not
#     supported for composite key GSIs in Alternator, even though
#     DynamoDB appears to allow it. Alternator rejects it with a specific
#     error instead.

import operator
from contextlib import contextmanager
from decimal import Decimal

import pytest
from botocore.exceptions import ClientError

from .test_gsi import assert_index_query, assert_index_scan
from .util import (
    create_test_table,
    full_query,
    full_scan,
    multiset,
    new_test_table,
    random_string,
    unique_table_name,
    wait_for_gsi,
    wait_for_gsi_gone,
)

###############################################################################


# Build the kwargs dict for creating a table with a single composite GSI.
# hash_keys/range_keys: list of (name, type) tuples, e.g. [('h1', 'S')].
# base_keys - first entry is HASH, second (if any) is RANGE.
#
# Kept separate from new_composite_gsi_table() below (rather than folded
# into it) because a few tests need the raw kwargs without the
# context-manager's automatic teardown - e.g. to manage table creation and
# deletion manually while testing deletion behavior itself.
def composite_gsi_table_kwargs(
    index_name, hash_keys, range_keys, base_keys=None, projection="ALL"
):
    if base_keys is None:
        base_keys = [("p", "S")]
    key_types = ["HASH"] + ["RANGE"] * (len(base_keys) - 1)
    key_schema = [
        {"AttributeName": n, "KeyType": t} for (n, _), t in zip(base_keys, key_types)
    ]
    attr_defs = [
        {"AttributeName": n, "AttributeType": t}
        for n, t in base_keys + hash_keys + range_keys
    ]
    gsi_ks = [{"AttributeName": n, "KeyType": "HASH"} for n, _ in hash_keys] + [
        {"AttributeName": n, "KeyType": "RANGE"} for n, _ in range_keys
    ]
    return dict(
        KeySchema=key_schema,
        AttributeDefinitions=attr_defs,
        GlobalSecondaryIndexes=[
            {
                "IndexName": index_name,
                "KeySchema": gsi_ks,
                "Projection": {"ProjectionType": projection},
            }
        ],
    )


# Create a table with a composite GSI.
@contextmanager
def new_composite_gsi_table(
    dynamodb,
    index_name,
    hash_keys,
    range_keys,
    base_keys=None,
    projection="ALL",
):
    with new_test_table(
        dynamodb,
        **composite_gsi_table_kwargs(
            index_name, hash_keys, range_keys, base_keys, projection
        ),
    ) as table:
        yield table


# Fixture 1: Small composite - 2 HASH + 2 RANGE, all String type.
@pytest.fixture(scope="module")
def test_table_gsi_2h2r(dynamodb):
    with new_composite_gsi_table(
        dynamodb,
        "idx_2h2r",
        hash_keys=[("h1", "S"), ("h2", "S")],
        range_keys=[("r1", "S"), ("r2", "S")],
    ) as table:
        yield table


# Fixture 2: Maximum composite - 4 HASH + 4 RANGE, mixed types.
@pytest.fixture(scope="module")
def test_table_gsi_4h4r(dynamodb):
    with new_composite_gsi_table(
        dynamodb,
        "idx_4h4r",
        hash_keys=[("h1", "S"), ("h2", "S"), ("h3", "S"), ("h4", "S")],
        range_keys=[("r1", "N"), ("r2", "S"), ("r3", "B"), ("r4", "S")],
    ) as table:
        yield table


# Fixture 3: Mixed types - 2 HASH (S, N) + 2 RANGE (N, B), base table with range key.
@pytest.fixture(scope="module")
def test_table_gsi_mixed_types(dynamodb):
    with new_composite_gsi_table(
        dynamodb,
        "idx_mixed",
        hash_keys=[("mh1", "S"), ("mh2", "N")],
        range_keys=[("mr1", "N"), ("mr2", "B")],
        base_keys=[("p", "S"), ("c", "S")],
    ) as table:
        yield table


# Fixture 4: Single HASH + composite 2-attribute RANGE. This mirrors the AWS
# doc's PlayerMatchHistoryIndex pattern: a single hash key attribute
# combined with a multi-attribute range key.
@pytest.fixture(scope="module")
def test_table_gsi_1h2r(dynamodb):
    with new_composite_gsi_table(
        dynamodb,
        "idx_1h2r",
        hash_keys=[("h", "S")],
        range_keys=[("r1", "S"), ("r2", "S")],
    ) as table:
        yield table


###############################################################################


# Test that creating a GSI with 2 HASH keys and no RANGE keys succeeds.
def test_gsi_composite_create_2h(dynamodb):
    with new_composite_gsi_table(
        dynamodb, "gsi", hash_keys=[("a", "S"), ("b", "S")], range_keys=[]
    ) as table:
        desc = table.meta.client.describe_table(TableName=table.name)
        gsi = desc["Table"]["GlobalSecondaryIndexes"][0]
        assert gsi["KeySchema"] == [
            {"AttributeName": "a", "KeyType": "HASH"},
            {"AttributeName": "b", "KeyType": "HASH"},
        ]


# Test that creating a GSI with max 4 HASH + 4 RANGE succeeds.
def test_gsi_composite_create_4h4r(test_table_gsi_4h4r):
    desc = test_table_gsi_4h4r.meta.client.describe_table(
        TableName=test_table_gsi_4h4r.name
    )
    gsi = [
        g for g in desc["Table"]["GlobalSecondaryIndexes"] if g["IndexName"] == "idx_4h4r"
    ][0]
    assert len(gsi["KeySchema"]) == 8


# Test that a single HASH attr + composite 2-attribute RANGE key succeeds.
# This is the AWS doc's PlayerMatchHistoryIndex pattern: single hash
# key + multi-attribute range key.
def test_gsi_composite_create_1h2r(test_table_gsi_1h2r):
    desc = test_table_gsi_1h2r.meta.client.describe_table(
        TableName=test_table_gsi_1h2r.name
    )
    gsi = [
        g for g in desc["Table"]["GlobalSecondaryIndexes"] if g["IndexName"] == "idx_1h2r"
    ][0]
    assert gsi["KeySchema"] == [
        {"AttributeName": "h", "KeyType": "HASH"},
        {"AttributeName": "r1", "KeyType": "RANGE"},
        {"AttributeName": "r2", "KeyType": "RANGE"},
    ]


# 5 HASH attributes exceeds the limit of 4.
def test_gsi_composite_create_5h_rejected(dynamodb):
    with pytest.raises(ClientError, match="ValidationException.*HASH"):
        with new_composite_gsi_table(
            dynamodb, "gsi", hash_keys=[(f"a{i}", "S") for i in range(5)], range_keys=[]
        ) as table:
            pass


# 1 HASH + 5 RANGE exceeds the limit of 4 RANGE.
def test_gsi_composite_create_5r_rejected(dynamodb):
    with pytest.raises(ClientError, match="ValidationException.*RANGE"):
        with new_composite_gsi_table(
            dynamodb,
            "gsi",
            hash_keys=[("h", "S")],
            range_keys=[(f"r{i}", "S") for i in range(5)],
        ) as table:
            pass


# Interleaved HASH, RANGE, HASH is not allowed.
def test_gsi_composite_interleaved_rejected(dynamodb):
    with pytest.raises(ClientError, match="ValidationException.*HASH.*precede.*RANGE"):
        with new_test_table(
            dynamodb,
            KeySchema=[{"AttributeName": "p", "KeyType": "HASH"}],
            AttributeDefinitions=[
                {"AttributeName": "p", "AttributeType": "S"},
                {"AttributeName": "a", "AttributeType": "S"},
                {"AttributeName": "b", "AttributeType": "S"},
                {"AttributeName": "c", "AttributeType": "S"},
            ],
            GlobalSecondaryIndexes=[
                {
                    "IndexName": "gsi",
                    "KeySchema": [
                        {"AttributeName": "a", "KeyType": "HASH"},
                        {"AttributeName": "b", "KeyType": "RANGE"},
                        {"AttributeName": "c", "KeyType": "HASH"},
                    ],
                    "Projection": {"ProjectionType": "ALL"},
                }
            ],
        ) as table:
            pass


# The same attribute name must not appear twice in a GSI's KeySchema,
# whether duplicated within the same role (HASH+HASH) or reused across
# roles (HASH and RANGE). Both shapes exercise the same "same name"
# validation rule, so they are parametrized into a single test.
@pytest.mark.parametrize(
    "key_schema",
    [
        pytest.param(
            [
                {"AttributeName": "a", "KeyType": "HASH"},
                {"AttributeName": "a", "KeyType": "HASH"},
            ],
            id="duplicate_hash",
        ),
        pytest.param(
            [
                {"AttributeName": "a", "KeyType": "HASH"},
                {"AttributeName": "b", "KeyType": "HASH"},
                {"AttributeName": "a", "KeyType": "RANGE"},
            ],
            id="hash_and_range",
        ),
    ],
)
def test_gsi_composite_duplicate_attr_rejected(dynamodb, key_schema):
    with pytest.raises(ClientError, match="ValidationException.*same name"):
        with new_test_table(
            dynamodb,
            KeySchema=[{"AttributeName": "p", "KeyType": "HASH"}],
            AttributeDefinitions=[
                {"AttributeName": "p", "AttributeType": "S"},
                {"AttributeName": "a", "AttributeType": "S"},
                {"AttributeName": "b", "AttributeType": "S"},
            ],
            GlobalSecondaryIndexes=[
                {
                    "IndexName": "gsi",
                    "KeySchema": key_schema,
                    "Projection": {"ProjectionType": "ALL"},
                }
            ],
        ) as table:
            pass


# GSI key attribute referenced but not in AttributeDefinitions.
def test_gsi_composite_missing_attribute_definition(dynamodb):
    with pytest.raises(ClientError, match="ValidationException.*AttributeDefinitions"):
        with new_test_table(
            dynamodb,
            KeySchema=[{"AttributeName": "p", "KeyType": "HASH"}],
            AttributeDefinitions=[
                {"AttributeName": "p", "AttributeType": "S"},
                {"AttributeName": "a", "AttributeType": "S"},
                # 'b' intentionally missing
            ],
            GlobalSecondaryIndexes=[
                {
                    "IndexName": "gsi",
                    "KeySchema": [
                        {"AttributeName": "a", "KeyType": "HASH"},
                        {"AttributeName": "b", "KeyType": "HASH"},
                    ],
                    "Projection": {"ProjectionType": "ALL"},
                }
            ],
        ) as table:
            pass


###############################################################################


# Verify DescribeTable returns the correct KeySchema and AttributeDefinitions
# for a 2H+2R composite GSI.
def test_gsi_composite_describe_2h2r(test_table_gsi_2h2r):
    desc = test_table_gsi_2h2r.meta.client.describe_table(
        TableName=test_table_gsi_2h2r.name
    )
    gsis = desc["Table"]["GlobalSecondaryIndexes"]
    gsi = [g for g in gsis if g["IndexName"] == "idx_2h2r"][0]
    assert gsi["KeySchema"] == [
        {"AttributeName": "h1", "KeyType": "HASH"},
        {"AttributeName": "h2", "KeyType": "HASH"},
        {"AttributeName": "r1", "KeyType": "RANGE"},
        {"AttributeName": "r2", "KeyType": "RANGE"},
    ]
    # AttributeDefinitions is shared (and merged) across the base table and
    # all its indexes, and its order isn't guaranteed - compare as a multiset.
    assert multiset(desc["Table"]["AttributeDefinitions"]) == multiset([
        {"AttributeName": "p", "AttributeType": "S"},
        {"AttributeName": "h1", "AttributeType": "S"},
        {"AttributeName": "h2", "AttributeType": "S"},
        {"AttributeName": "r1", "AttributeType": "S"},
        {"AttributeName": "r2", "AttributeType": "S"},
    ])


# Verify DescribeTable returns the correct KeySchema and AttributeDefinitions
# for max 4H+4R.
def test_gsi_composite_describe_4h4r(test_table_gsi_4h4r):
    desc = test_table_gsi_4h4r.meta.client.describe_table(
        TableName=test_table_gsi_4h4r.name
    )
    gsis = desc["Table"]["GlobalSecondaryIndexes"]
    gsi = [g for g in gsis if g["IndexName"] == "idx_4h4r"][0]
    expected = [
        {"AttributeName": "h1", "KeyType": "HASH"},
        {"AttributeName": "h2", "KeyType": "HASH"},
        {"AttributeName": "h3", "KeyType": "HASH"},
        {"AttributeName": "h4", "KeyType": "HASH"},
        {"AttributeName": "r1", "KeyType": "RANGE"},
        {"AttributeName": "r2", "KeyType": "RANGE"},
        {"AttributeName": "r3", "KeyType": "RANGE"},
        {"AttributeName": "r4", "KeyType": "RANGE"},
    ]
    assert gsi["KeySchema"] == expected
    # AttributeDefinitions is shared (and merged) across the base table and
    # all its indexes, and its order isn't guaranteed - compare as a multiset.
    assert multiset(desc["Table"]["AttributeDefinitions"]) == multiset([
        {"AttributeName": "p", "AttributeType": "S"},
        {"AttributeName": "h1", "AttributeType": "S"},
        {"AttributeName": "h2", "AttributeType": "S"},
        {"AttributeName": "h3", "AttributeType": "S"},
        {"AttributeName": "h4", "AttributeType": "S"},
        {"AttributeName": "r1", "AttributeType": "N"},
        {"AttributeName": "r2", "AttributeType": "S"},
        {"AttributeName": "r3", "AttributeType": "B"},
        {"AttributeName": "r4", "AttributeType": "S"},
    ])


# Test that projection=KEYS_ONLY works for a GSI with composite keys.
@pytest.mark.xfail(reason="GSI projection not supported - issue #5036")
def test_gsi_composite_describe_projection_keys_only(dynamodb):
    with new_composite_gsi_table(
        dynamodb,
        "gsi",
        hash_keys=[("a", "S"), ("b", "S")],
        range_keys=[],
        projection="KEYS_ONLY",
    ) as table:
        desc = table.meta.client.describe_table(TableName=table.name)
        gsi = desc["Table"]["GlobalSecondaryIndexes"][0]
        assert gsi["Projection"] == {"ProjectionType": "KEYS_ONLY"}
        # Write an item with extra attrs; query GSI; only key attrs returned.
        p = random_string()
        a_val, b_val = random_string(), random_string()
        table.put_item(
            Item={"p": p, "a": a_val, "b": b_val, "extra": "should_not_appear"}
        )
        # With KEYS_ONLY, the returned item should only have the base table
        # key ('p') and the GSI key attrs ('a', 'b'). Not 'extra'.
        expected = [{"p": p, "a": a_val, "b": b_val}]
        assert_index_scan(table, "gsi", expected)


# Verify a table with 2 distinct composite GSIs described correctly. This
# is a different scenario from test_gsi_composite_create_4h4r (one GSI with
# 4 HASH + 4 RANGE components): here two separate composite GSIs coexist on
# the same base table and share an attribute ('b') across their key schemas.
def test_gsi_composite_describe_multiple_gsi(dynamodb):
    with new_test_table(
        dynamodb,
        KeySchema=[{"AttributeName": "p", "KeyType": "HASH"}],
        AttributeDefinitions=[
            {"AttributeName": "p", "AttributeType": "S"},
            {"AttributeName": "a", "AttributeType": "S"},
            {"AttributeName": "b", "AttributeType": "S"},
            {"AttributeName": "c", "AttributeType": "S"},
            {"AttributeName": "d", "AttributeType": "S"},
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "gsi1",
                "KeySchema": [
                    {"AttributeName": "a", "KeyType": "HASH"},
                    {"AttributeName": "b", "KeyType": "HASH"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            },
            {
                "IndexName": "gsi2",
                "KeySchema": [
                    {"AttributeName": "b", "KeyType": "HASH"},
                    {"AttributeName": "c", "KeyType": "HASH"},
                    {"AttributeName": "d", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            },
        ],
    ) as table:
        desc = table.meta.client.describe_table(TableName=table.name)
        gsis = {g["IndexName"]: g for g in desc["Table"]["GlobalSecondaryIndexes"]}
        assert gsis["gsi1"]["KeySchema"] == [
            {"AttributeName": "a", "KeyType": "HASH"},
            {"AttributeName": "b", "KeyType": "HASH"},
        ]
        assert gsis["gsi2"]["KeySchema"] == [
            {"AttributeName": "b", "KeyType": "HASH"},
            {"AttributeName": "c", "KeyType": "HASH"},
            {"AttributeName": "d", "KeyType": "RANGE"},
        ]


# Verify that the same set of attributes can play HASH role in one GSI and
# RANGE role in another GSI on the same table - key-attribute roles are
# per-index, not a global property of the attribute.
def test_gsi_composite_swapped_hash_range_keys(dynamodb):
    with new_test_table(
        dynamodb,
        KeySchema=[{"AttributeName": "p", "KeyType": "HASH"}],
        AttributeDefinitions=[
            {"AttributeName": "p", "AttributeType": "S"},
            {"AttributeName": "h1", "AttributeType": "S"},
            {"AttributeName": "h2", "AttributeType": "S"},
            {"AttributeName": "r1", "AttributeType": "S"},
            {"AttributeName": "r2", "AttributeType": "S"},
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "gsi_normal",
                "KeySchema": [
                    {"AttributeName": "h1", "KeyType": "HASH"},
                    {"AttributeName": "h2", "KeyType": "HASH"},
                    {"AttributeName": "r1", "KeyType": "RANGE"},
                    {"AttributeName": "r2", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            },
            {
                "IndexName": "gsi_swapped",
                "KeySchema": [
                    {"AttributeName": "r1", "KeyType": "HASH"},
                    {"AttributeName": "r2", "KeyType": "HASH"},
                    {"AttributeName": "h1", "KeyType": "RANGE"},
                    {"AttributeName": "h2", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            },
        ],
    ) as table:
        desc = table.meta.client.describe_table(TableName=table.name)
        gsis = {g["IndexName"]: g for g in desc["Table"]["GlobalSecondaryIndexes"]}
        assert gsis["gsi_normal"]["KeySchema"] == [
            {"AttributeName": "h1", "KeyType": "HASH"},
            {"AttributeName": "h2", "KeyType": "HASH"},
            {"AttributeName": "r1", "KeyType": "RANGE"},
            {"AttributeName": "r2", "KeyType": "RANGE"},
        ]
        assert gsis["gsi_swapped"]["KeySchema"] == [
            {"AttributeName": "r1", "KeyType": "HASH"},
            {"AttributeName": "r2", "KeyType": "HASH"},
            {"AttributeName": "h1", "KeyType": "RANGE"},
            {"AttributeName": "h2", "KeyType": "RANGE"},
        ]

        h1_val, h2_val = random_string(), random_string()
        r1_val, r2_val = random_string(), random_string()
        item = {
            "p": random_string(),
            "h1": h1_val,
            "h2": h2_val,
            "r1": r1_val,
            "r2": r2_val,
        }
        table.put_item(Item=item)

        # gsi_normal: h1,h2 are HASH (equality required).
        assert_index_query(
            table,
            "gsi_normal",
            [item],
            KeyConditionExpression="h1 = :h1 AND h2 = :h2",
            ExpressionAttributeValues={
                ":h1": h1_val,
                ":h2": h2_val,
            },
        )

        # gsi_normal: h1,h2 are HASH (equality required), r1,r2 are RANGE.
        assert_index_query(
            table,
            "gsi_normal",
            [item],
            KeyConditionExpression="h1 = :h1 AND h2 = :h2 AND r1 = :r1 AND r2 = :r2",
            ExpressionAttributeValues={
                ":h1": h1_val,
                ":h2": h2_val,
                ":r1": r1_val,
                ":r2": r2_val,
            },
        )

        # gsi_swapped: the very same attributes, but now r1,r2 are HASH and
        # h1,h2 are RANGE. The same item must be found via the reversed
        # roles, and left-to-right range key rules apply to h1,h2 here.

        # On gsi_swapped, r1 and r2 are the HASH key (not h1, h2 as on
        # gsi_normal). This query only supplies conditions on h1, h2 (the
        # RANGE key here) and gives no equality condition on the actual
        # HASH key attributes r1, r2, so it must be rejected for missing
        # the mandatory HASH key equality condition.
        with pytest.raises(ClientError, match="ValidationException.*HASH.*r1.*equality"):
            full_query(
                table,
                IndexName="gsi_swapped",
                ConsistentRead=False,
                KeyConditionExpression="h1 = :h1 AND h2 = :h2",
                ExpressionAttributeValues={
                    ":h1": h1_val,
                    ":h2": h2_val,
                },
            )
        assert_index_query(
            table,
            "gsi_swapped",
            [item],
            KeyConditionExpression="r1 = :r1 AND r2 = :r2 AND h1 = :h1 AND h2 = :h2",
            ExpressionAttributeValues={
                ":h1": h1_val,
                ":h2": h2_val,
                ":r1": r1_val,
                ":r2": r2_val,
            },
        )
        # Querying gsi_swapped with only the HASH attrs (r1, r2) - no RANGE
        # condition - must also succeed, returning every item under that
        # partition.
        assert_index_query(
            table,
            "gsi_swapped",
            [item],
            KeyConditionExpression="r1 = :r1 AND r2 = :r2",
            ExpressionAttributeValues={":r1": r1_val, ":r2": r2_val},
        )


        # Skipping the first RANGE attr (h1) on gsi_swapped is still rejected,
        with pytest.raises(ClientError, match="ValidationException.*RANGE.*h1.*equality.*h2"):
            full_query(
                table,
                IndexName="gsi_swapped",
                ConsistentRead=False,
                KeyConditionExpression="r1 = :r1 AND r2 = :r2 AND h2 = :h2",
                ExpressionAttributeValues={":r1": r1_val, ":r2": r2_val, ":h2": h2_val},
            )


###############################################################################


# Add a composite GSI via UpdateTable and verify it becomes queryable.
def test_gsi_composite_updatetable_create_2h2r(dynamodb):
    with new_test_table(
        dynamodb,
        KeySchema=[{"AttributeName": "p", "KeyType": "HASH"}],
        AttributeDefinitions=[
            {"AttributeName": "p", "AttributeType": "S"},
        ],
    ) as table:
        dynamodb.meta.client.update_table(
            TableName=table.name,
            AttributeDefinitions=[
                {"AttributeName": "a", "AttributeType": "S"},
                {"AttributeName": "b", "AttributeType": "S"},
                {"AttributeName": "c", "AttributeType": "S"},
            ],
            GlobalSecondaryIndexUpdates=[
                {
                    "Create": {
                        "IndexName": "gsi",
                        "KeySchema": [
                            {"AttributeName": "a", "KeyType": "HASH"},
                            {"AttributeName": "b", "KeyType": "HASH"},
                            {"AttributeName": "c", "KeyType": "RANGE"},
                        ],
                        "Projection": {"ProjectionType": "ALL"},
                    }
                }
            ],
        )
        wait_for_gsi(table, "gsi")
        # Write an item and verify it appears in the new GSI
        p = random_string()
        a_val, b_val, c_val = random_string(), random_string(), random_string()
        table.put_item(Item={"p": p, "a": a_val, "b": b_val, "c": c_val})
        assert_index_scan(table, "gsi", [{"p": p, "a": a_val, "b": b_val, "c": c_val}])


# Add a composite GSI to a table with existing data; verify backfill.
def test_gsi_composite_updatetable_backfill(dynamodb):
    with new_test_table(
        dynamodb,
        KeySchema=[{"AttributeName": "p", "KeyType": "HASH"}],
        AttributeDefinitions=[
            {"AttributeName": "p", "AttributeType": "S"},
        ],
    ) as table:
        # Write data BEFORE creating the GSI
        items = []
        for i in range(5):
            item = {"p": random_string(), "a": "common", "b": "shared", "c": f"val{i}"}
            table.put_item(Item=item)
            items.append(item)
        # An item with an empty value in one of the GSI's key attributes is
        # not added to the GSI, like an item without this attribute (#9424).
        table.put_item(Item={"p": random_string(), "a": "", "b": "shared", "c": "val5"})
        table.put_item(Item={"p": random_string(), "a": "common", "b": "shared", "c": ""})
        # Now create the composite GSI
        dynamodb.meta.client.update_table(
            TableName=table.name,
            AttributeDefinitions=[
                {"AttributeName": "a", "AttributeType": "S"},
                {"AttributeName": "b", "AttributeType": "S"},
                {"AttributeName": "c", "AttributeType": "S"},
            ],
            GlobalSecondaryIndexUpdates=[
                {
                    "Create": {
                        "IndexName": "gsi",
                        "KeySchema": [
                            {"AttributeName": "a", "KeyType": "HASH"},
                            {"AttributeName": "b", "KeyType": "HASH"},
                            {"AttributeName": "c", "KeyType": "RANGE"},
                        ],
                        "Projection": {"ProjectionType": "ALL"},
                    }
                }
            ],
        )
        wait_for_gsi(table, "gsi")
        # Verify all pre-existing items are backfilled into the GSI
        assert_index_scan(table, "gsi", items)


# UpdateTable with 5 HASH attrs should be rejected.
def test_gsi_composite_updatetable_5h_rejected(dynamodb):
    with new_test_table(
        dynamodb,
        KeySchema=[{"AttributeName": "p", "KeyType": "HASH"}],
        AttributeDefinitions=[
            {"AttributeName": "p", "AttributeType": "S"},
        ],
    ) as table:
        attrs = [{"AttributeName": f"a{i}", "AttributeType": "S"} for i in range(5)]
        ks = [{"AttributeName": f"a{i}", "KeyType": "HASH"} for i in range(5)]
        with pytest.raises(ClientError, match="ValidationException.*HASH"):
            dynamodb.meta.client.update_table(
                TableName=table.name,
                AttributeDefinitions=attrs,
                GlobalSecondaryIndexUpdates=[
                    {
                        "Create": {
                            "IndexName": "gsi",
                            "KeySchema": ks,
                            "Projection": {"ProjectionType": "ALL"},
                        }
                    }
                ],
            )


# UpdateTable with HASH after RANGE should be rejected.
def test_gsi_composite_updatetable_hash_after_range_rejected(dynamodb):
    with new_test_table(
        dynamodb,
        KeySchema=[{"AttributeName": "p", "KeyType": "HASH"}],
        AttributeDefinitions=[
            {"AttributeName": "p", "AttributeType": "S"},
        ],
    ) as table:
        with pytest.raises(ClientError, match="ValidationException.*HASH.*precede.*RANGE"):
            dynamodb.meta.client.update_table(
                TableName=table.name,
                AttributeDefinitions=[
                    {"AttributeName": "a", "AttributeType": "S"},
                    {"AttributeName": "b", "AttributeType": "S"},
                    {"AttributeName": "c", "AttributeType": "S"},
                ],
                GlobalSecondaryIndexUpdates=[
                    {
                        "Create": {
                            "IndexName": "gsi",
                            "KeySchema": [
                                {"AttributeName": "a", "KeyType": "HASH"},
                                {"AttributeName": "c", "KeyType": "RANGE"},
                                {"AttributeName": "b", "KeyType": "HASH"},
                            ],
                            "Projection": {"ProjectionType": "ALL"},
                        }
                    }
                ],
            )


###############################################################################


# Item missing any single GSI key attr (HASH or RANGE) is NOT indexed.
def test_gsi_composite_sparse_missing_one_key_attr(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    h1_val, h2_val = random_string(), random_string()
    # Missing a HASH attr (h2) - not indexed. Can't share a GSI partition
    # with a sibling since it has no complete HASH key at all, so its
    # absence check below is inherently weaker than p2's.
    p1 = random_string()
    table.put_item(Item={"p": p1, "h1": h1_val, "r1": "a", "r2": "b"})
    # Missing a RANGE attr (r2) - not indexed. Shares h1/h2 with the
    # fully-keyed sibling below, so waiting for that sibling to converge
    # via assert_index_query is a strong signal this same GSI partition
    # finished processing - not just some unrelated partition (makes a
    # false-negative pass from eventual-consistency lag rather than
    # correct exclusion less likely).
    p2 = random_string()
    table.put_item(Item={"p": p2, "h1": h1_val, "h2": h2_val, "r1": "a"})
    ok_item = {"p": random_string(), "h1": h1_val, "h2": h2_val, "r1": "a", "r2": "b"}
    table.put_item(Item=ok_item)
    # assert_index_query retries until exactly {ok_item} appears for this
    # partition and fails immediately if p2 (or anything else) shows up.
    assert_index_query(
        table,
        "idx_2h2r",
        [ok_item],
        KeyConditionExpression="h1 = :h1 AND h2 = :h2",
        ExpressionAttributeValues={":h1": h1_val, ":h2": h2_val},
    )
    # p1 has no complete HASH key so it can't get its own strong check;
    # rely on the above convergence proof as the best available signal.
    results = full_scan(table, IndexName="idx_2h2r", ConsistentRead=False)
    assert not any(i.get("p") == p1 for i in results)
    assert not any(i.get("p") == p2 for i in results)


# UpdateItem that adds/removes composite key components causes an item
# to disappear/reappear from the GSI. This is particularly difficult for
# Alternator to get right (it's also why CQL's own materialized views
# don't even allow this case). Loop over several cases sharing the same
# table: removing the first vs. the last HASH component, the first vs.
# the last RANGE component, both HASH components at once, both RANGE
# components at once, and a mixed HASH+RANGE pair at once - there may be
# differences in how each of these is handled internally.
@pytest.mark.parametrize(
    "removed_attrs",
    [
        ["h1"],          # first HASH component only
        ["h2"],          # last HASH component only
        ["r1"],          # first RANGE component only
        ["r2"],          # last RANGE component only
        ["h1", "h2"],    # both HASH components at once
        ["r1", "r2"],    # both RANGE components at once
        ["h1", "r1"],    # one HASH and one RANGE component at once
        ["h1", "r2"],    # first HASH and last RANGE component at once
    ],
    ids=lambda attrs: "+".join(attrs),
)
def test_gsi_composite_sparse_update_attr(test_table_gsi_2h2r, removed_attrs):
    table = test_table_gsi_2h2r
    p = random_string()
    h1_val, h2_val = random_string(), random_string()
    full_item = {"p": p, "h1": h1_val, "h2": h2_val, "r1": "a", "r2": "b"}
    table.put_item(Item=full_item)
    # A fully-keyed marker sharing the same HASH values, used as a
    # strong convergence signal below (makes a false-negative pass
    # caused by eventual-consistency lag rather than correct
    # exclusion less likely).
    marker = {"p": random_string(), "h1": h1_val, "h2": h2_val, "r1": "c", "r2": "d"}
    table.put_item(Item=marker)
    assert_index_query(
        table,
        "idx_2h2r",
        [full_item, marker],
        KeyConditionExpression="h1 = :h1 AND h2 = :h2",
        ExpressionAttributeValues={":h1": h1_val, ":h2": h2_val},
    )
    # Remove the key component(s) under test - the item should
    # disappear from the GSI. Querying by the item's *original*
    # h1/h2 values still works fine here: those are just query
    # parameters, not read back from the (now sparse) item.
    table.update_item(
        Key={"p": p},
        UpdateExpression="REMOVE " + ", ".join(removed_attrs),
    )
    assert_index_query(
        table,
        "idx_2h2r",
        [marker],
        KeyConditionExpression="h1 = :h1 AND h2 = :h2",
        ExpressionAttributeValues={":h1": h1_val, ":h2": h2_val},
    )
    # Add the removed key component(s) back - the item should
    # reappear in the GSI.
    table.update_item(
        Key={"p": p},
        UpdateExpression="SET " + ", ".join(f"{a} = :{a}" for a in removed_attrs),
        ExpressionAttributeValues={f":{a}": full_item[a] for a in removed_attrs},
    )
    assert_index_query(
        table,
        "idx_2h2r",
        [full_item, marker],
        KeyConditionExpression="h1 = :h1 AND h2 = :h2",
        ExpressionAttributeValues={":h1": h1_val, ":h2": h2_val},
    )


# UpdateItem that changes a fully-indexed composite key tuple to a
# *different* fully-indexed tuple must remove the old GSI entry and add a
# new one - not just add the new entry while leaving the old one behind.
def test_gsi_composite_update_key_tuple_change(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    p = random_string()
    old_h1, old_h2 = random_string(), random_string()
    new_h1, new_h2 = random_string(), random_string()
    table.put_item(Item={"p": p, "h1": old_h1, "h2": old_h2, "r1": "a", "r2": "b"})
    old_marker = {"p": random_string(), "h1": old_h1, "h2": old_h2, "r1": "a", "r2": "z"}
    table.put_item(Item=old_marker)
    # Confirm the item is indexed under its original key tuple, alongside
    # a marker sharing the same HASH values (strong convergence signal).
    assert_index_query(
        table,
        "idx_2h2r",
        [{"p": p, "h1": old_h1, "h2": old_h2, "r1": "a", "r2": "b"}, old_marker],
        KeyConditionExpression="h1 = :h1 AND h2 = :h2",
        ExpressionAttributeValues={":h1": old_h1, ":h2": old_h2},
    )
    # Change the entire key tuple (both HASH and RANGE attrs) to a new,
    # different, fully-indexed value.
    table.update_item(
        Key={"p": p},
        UpdateExpression="SET h1 = :h1, h2 = :h2, r1 = :r1, r2 = :r2",
        ExpressionAttributeValues={":h1": new_h1, ":h2": new_h2, ":r1": "c", ":r2": "d"},
    )
    new_marker = {"p": random_string(), "h1": new_h1, "h2": new_h2, "r1": "c", "r2": "e"}
    table.put_item(Item=new_marker)
    # The item must appear under its new key tuple ...
    assert_index_query(
        table,
        "idx_2h2r",
        [{"p": p, "h1": new_h1, "h2": new_h2, "r1": "c", "r2": "d"}, new_marker],
        KeyConditionExpression="h1 = :h1 AND h2 = :h2",
        ExpressionAttributeValues={":h1": new_h1, ":h2": new_h2},
    )
    # ... and disappear under its old key tuple. assert_index_query retries
    # until only old_marker remains, and fails immediately if the item is
    # still (incorrectly) present.
    assert_index_query(
        table,
        "idx_2h2r",
        [old_marker],
        KeyConditionExpression="h1 = :h1 AND h2 = :h2",
        ExpressionAttributeValues={":h1": old_h1, ":h2": old_h2},
    )


# DeleteItem removes an item from a composite GSI, not just the base table.
def test_gsi_composite_delete_item_removes_from_gsi(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    p = random_string()
    h1_val, h2_val = random_string(), random_string()
    table.put_item(Item={"p": p, "h1": h1_val, "h2": h2_val, "r1": "a", "r2": "b"})
    marker = {"p": random_string(), "h1": h1_val, "h2": h2_val, "r1": "a", "r2": "z"}
    table.put_item(Item=marker)
    assert_index_query(
        table,
        "idx_2h2r",
        [{"p": p, "h1": h1_val, "h2": h2_val, "r1": "a", "r2": "b"}, marker],
        KeyConditionExpression="h1 = :h1 AND h2 = :h2",
        ExpressionAttributeValues={":h1": h1_val, ":h2": h2_val},
    )
    table.delete_item(Key={"p": p})
    assert "Item" not in table.get_item(Key={"p": p}, ConsistentRead=True)
    # assert_index_query retries until the deleted item is gone from the
    # GSI, and fails immediately if it's still (incorrectly) present.
    assert_index_query(
        table,
        "idx_2h2r",
        [marker],
        KeyConditionExpression="h1 = :h1 AND h2 = :h2",
        ExpressionAttributeValues={":h1": h1_val, ":h2": h2_val},
    )


###############################################################################


# PutItem with wrong type for a composite key attr, at every position
# within the composite key (both HASH components and both RANGE
# components). This is specifically about composite (multi-attribute)
# keys: type validation must be enforced for every attribute that
# participates in a HASH or RANGE key, not just a single key attribute
# as already covered for single-key GSIs in test_gsi.py.
@pytest.mark.parametrize("wrong_type_attr", ["h1", "h2", "r1", "r2"])
def test_gsi_composite_wrong_type_key_attr(test_table_gsi_2h2r, wrong_type_attr):
    table = test_table_gsi_2h2r
    p = random_string()
    # All composite key attrs are defined as S, but we provide a number
    # for the one under test.
    item = {"p": p, "h1": "ok", "h2": "ok", "r1": "ok", "r2": "ok"}
    item[wrong_type_attr] = 123
    with pytest.raises(ClientError, match="ValidationException.*[Tt]ype"):
        table.put_item(Item=item)
    assert "Item" not in table.get_item(Key={"p": p}, ConsistentRead=True)


# PutItem with correct mixed types (S, N, B) in composite key.
def test_gsi_composite_mixed_types_correct(test_table_gsi_mixed_types):
    table = test_table_gsi_mixed_types
    p, c = random_string(), random_string()
    mh1_val = random_string()
    mh2_val = 42
    mr1_val = 100
    mr2_val = b"\x01\x02\x03"
    item = {
        "p": p,
        "c": c,
        "mh1": mh1_val,
        "mh2": mh2_val,
        "mr1": mr1_val,
        "mr2": mr2_val,
    }
    table.put_item(Item=item)
    # Verify it's indexed by querying
    # Note: boto3 returns Decimal for N and Bytes for B, so the item
    # we get back may differ slightly. Use assert_index_query.
    assert_index_query(
        table,
        "idx_mixed",
        [item],
        KeyConditionExpression="mh1 = :mh1 AND mh2 = :mh2",
        ExpressionAttributeValues={":mh1": mh1_val, ":mh2": mh2_val},
    )


# PutItem with empty string for a composite GSI key attr should fail.
def test_gsi_composite_empty_string_key_attr(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    p = random_string()
    with pytest.raises(ClientError, match="ValidationException.*empty"):
        table.put_item(Item={"p": p, "h1": "ok", "h2": "", "r1": "a", "r2": "b"})
    assert "Item" not in table.get_item(Key={"p": p}, ConsistentRead=True)


###############################################################################


# Query with equality on all hash key attrs succeeds and returns correct items.
def test_gsi_composite_query_all_hk_eq(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    h1_val, h2_val = random_string(), random_string()
    items = []
    for i in range(3):
        item = {
            "p": random_string(),
            "h1": h1_val,
            "h2": h2_val,
            "r1": f"r1_{i}",
            "r2": f"r2_{i}",
        }
        table.put_item(Item=item)
        items.append(item)
    assert_index_query(
        table,
        "idx_2h2r",
        items,
        KeyConditionExpression="h1 = :h1 AND h2 = :h2",
        ExpressionAttributeValues={":h1": h1_val, ":h2": h2_val},
    )


# Query specifying only one of two hash key attrs - should fail.
def test_gsi_composite_query_missing_one_hk(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    with pytest.raises(ClientError, match="ValidationException.*HASH.*h2.*equality"):
        full_query(
            table,
            IndexName="idx_2h2r",
            ConsistentRead=False,
            KeyConditionExpression="h1 = :h1",
            ExpressionAttributeValues={":h1": "val"},
        )


# Inequality on a hash key attr - should fail.
def test_gsi_composite_query_hk_inequality(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    with pytest.raises(ClientError, match="ValidationException.*HASH.*h2.*equality"):
        full_query(
            table,
            IndexName="idx_2h2r",
            ConsistentRead=False,
            KeyConditionExpression="h1 = :h1 AND h2 > :h2",
            ExpressionAttributeValues={":h1": "val", ":h2": "val"},
        )


# Query with all 4 HASH attrs equality on max composite - succeeds.
def test_gsi_composite_query_4h_all_eq(test_table_gsi_4h4r):
    table = test_table_gsi_4h4r
    h_vals = [random_string() for _ in range(4)]
    item = {
        "p": random_string(),
        "h1": h_vals[0],
        "h2": h_vals[1],
        "h3": h_vals[2],
        "h4": h_vals[3],
        "r1": 1,
        "r2": "x",
        "r3": b"\x00",
        "r4": "y",
    }
    table.put_item(Item=item)
    assert_index_query(
        table,
        "idx_4h4r",
        [item],
        KeyConditionExpression="h1 = :h1 AND h2 = :h2 AND h3 = :h3 AND h4 = :h4",
        ExpressionAttributeValues={
            ":h1": h_vals[0],
            ":h2": h_vals[1],
            ":h3": h_vals[2],
            ":h4": h_vals[3],
        },
    )


# Query with wrong type for a hash key attr value. h1 is defined as type S, but
# we pass a Number literal (boto3 serializes it as N).
def test_gsi_composite_query_hk_wrong_type(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    with pytest.raises(ClientError, match="ValidationException.*[Tt]ype"):
        full_query(
            table,
            IndexName="idx_2h2r",
            ConsistentRead=False,
            KeyConditionExpression="h1 = :h1 AND h2 = :h2",
            ExpressionAttributeValues={":h1": 123, ":h2": "val"},
        )


# BETWEEN on a hash key attr - should fail.
def test_gsi_composite_query_hk_between_rejected(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    with pytest.raises(ClientError, match="ValidationException.*HASH.*h2.*equality"):
        full_query(
            table,
            IndexName="idx_2h2r",
            ConsistentRead=False,
            KeyConditionExpression="h1 = :h1 AND h2 BETWEEN :a AND :b",
            ExpressionAttributeValues={":h1": "v", ":a": "a", ":b": "z"},
        )


# begins_with() on a hash key attr - should fail.
def test_gsi_composite_query_hk_begins_with_rejected(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    with pytest.raises(ClientError, match="ValidationException.*HASH.*h2.*equality"):
        full_query(
            table,
            IndexName="idx_2h2r",
            ConsistentRead=False,
            KeyConditionExpression="h1 = :h1 AND begins_with(h2, :p)",
            ExpressionAttributeValues={":h1": "v", ":p": "pre"},
        )


###############################################################################


# Query with just the first range key attr (equality) as well as required hash key equality.
def test_gsi_composite_query_rk_first_only_eq(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    h1_val, h2_val = random_string(), random_string()
    items = []
    for r2_val in ["aaa", "bbb", "ccc"]:
        item = {
            "p": random_string(),
            "h1": h1_val,
            "h2": h2_val,
            "r1": "same",
            "r2": r2_val,
        }
        table.put_item(Item=item)
        items.append(item)
    # Also one item with different r1
    other = {
        "p": random_string(),
        "h1": h1_val,
        "h2": h2_val,
        "r1": "different",
        "r2": "xxx",
    }
    table.put_item(Item=other)
    # Query with r1 = 'same' should return only the 3 items
    assert_index_query(
        table,
        "idx_2h2r",
        items,
        KeyConditionExpression="h1 = :h1 AND h2 = :h2 AND r1 = :r1",
        ExpressionAttributeValues={":h1": h1_val, ":h2": h2_val, ":r1": "same"},
    )


# Query with all 2 range key attrs (r1 AND r2).
def test_gsi_composite_query_rk_all_two_eq(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    h1_val, h2_val = random_string(), random_string()
    target = {"p": random_string(), "h1": h1_val, "h2": h2_val, "r1": "A", "r2": "B"}
    other = {"p": random_string(), "h1": h1_val, "h2": h2_val, "r1": "A", "r2": "C"}
    table.put_item(Item=target)
    table.put_item(Item=other)
    assert_index_query(
        table,
        "idx_2h2r",
        [target],
        KeyConditionExpression="h1 = :h1 AND h2 = :h2 AND r1 = :r1 AND r2 = :r2",
        ExpressionAttributeValues={
            ":h1": h1_val,
            ":h2": h2_val,
            ":r1": "A",
            ":r2": "B",
        },
    )


# Query with all 4 range key attrs on max composite (equality on all).
def test_gsi_composite_query_rk_all_eq(test_table_gsi_4h4r):
    table = test_table_gsi_4h4r
    h_vals = [random_string() for _ in range(4)]
    r3_val = b"\x01\x02"
    item = {
        "p": random_string(),
        "h1": h_vals[0],
        "h2": h_vals[1],
        "h3": h_vals[2],
        "h4": h_vals[3],
        "r1": 10,
        "r2": "hello",
        "r3": r3_val,
        "r4": "world",
    }
    table.put_item(Item=item)
    assert_index_query(
        table,
        "idx_4h4r",
        [item],
        KeyConditionExpression=(
            "h1 = :h1 AND h2 = :h2 AND h3 = :h3 AND h4 = :h4"
            " AND r1 = :r1 AND r2 = :r2 AND r3 = :r3 AND r4 = :r4"
        ),
        ExpressionAttributeValues={
            ":h1": h_vals[0],
            ":h2": h_vals[1],
            ":h3": h_vals[2],
            ":h4": h_vals[3],
            ":r1": 10,
            ":r2": "hello",
            ":r3": r3_val,
            ":r4": "world",
        },
    )


# Skipping the first range key attr (querying r2 without r1) - should fail.
def test_gsi_composite_query_rk_skip_first_rejected(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    with pytest.raises(ClientError, match="ValidationException.*RANGE.*r1.*equality.*r2"):
        full_query(
            table,
            IndexName="idx_2h2r",
            ConsistentRead=False,
            KeyConditionExpression="h1 = :h1 AND h2 = :h2 AND r2 = :r2",
            ExpressionAttributeValues={":h1": "v", ":h2": "v", ":r2": "v"},
        )


# Gap in range key attrs (r1 and r3 but not r2) - should fail.
def test_gsi_composite_query_rk_gap_rejected(test_table_gsi_4h4r):
    table = test_table_gsi_4h4r
    with pytest.raises(ClientError, match="ValidationException.*RANGE.*r2.*equality.*r3"):
        full_query(
            table,
            IndexName="idx_4h4r",
            ConsistentRead=False,
            KeyConditionExpression=(
                "h1 = :h1 AND h2 = :h2 AND h3 = :h3 "
                "AND h4 = :h4 AND r1 = :r1 AND r3 = :r3"
            ),
            ExpressionAttributeValues={
                ":h1": "v",
                ":h2": "v",
                ":h3": "v",
                ":h4": "v",
                ":r1": 1,
                ":r3": b"\x00",
            },
        )


# The "left-to-right" rule governs which range key attribute *positions* are used
# (no skipping/gaps) - it is not about the textual order of clauses within
# the KeyConditionExpression. Since both r1 and r2 are here specified with
# equality (no gap), writing r2's clause before r1's clause in the
# expression text is just a different way to write the same condition set,
# and must succeed like test_gsi_composite_query_rk_all_two_eq does.
def test_gsi_composite_query_rk_out_of_order(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    h1_val, h2_val = random_string(), random_string()
    item = {"p": random_string(), "h1": h1_val, "h2": h2_val, "r1": "A", "r2": "B"}
    table.put_item(Item=item)
    # Specify r2 before r1 in the expression text.
    assert_index_query(
        table,
        "idx_2h2r",
        [item],
        KeyConditionExpression="h1 = :h1 AND h2 = :h2 AND r2 = :r2 AND r1 = :r1",
        ExpressionAttributeValues={
            ":h1": h1_val,
            ":h2": h2_val,
            ":r1": "A",
            ":r2": "B",
        },
    )


def test_gsi_composite_query_rk_inequality_not_last(test_table_gsi_4h4r):
    table = test_table_gsi_4h4r
    h1_val, h2_val, h3_val, h4_val = random_string(), random_string(), random_string(), random_string()
    items = []
    for r1_val in [1, 2, 3]:
        for r2_val in ["aaa", "bbb", "ccc"]:
            item = {
                "p": random_string(),
                "h1": h1_val,
                "h2": h2_val,
                "h3": h3_val,
                "h4": h4_val,
                "r1": r1_val,
                "r2": r2_val,
                "r3": bytes(random_string(), "utf-8"),
                "r4": random_string(),
            }
            table.put_item(Item=item)
            items.append(item)
    # Query h1 = h1_val AND h2 = h2_val AND r1 > 2 (mangled condition order,
    # inequality on the first range key attr) -> only items with r1 == 3 match.
    expected = [i for i in items if i["r1"] > 2]
    assert_index_query(
        table,
        "idx_4h4r",
        expected,
        # Mangle the order of conditions
        KeyConditionExpression="h1 = :h1 AND h2 = :h2 AND r1 > :r1 AND h3 = :h3 AND h4 = :h4",
        ExpressionAttributeValues={
            ":h1": h1_val,
            ":h2": h2_val,
            ":r1": 2,
            ":h3": h3_val,
            ":h4": h4_val,
        },
    )


# Inequality on the last queried range key attr.
def test_gsi_composite_query_rk_inequality_last(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    h1_val, h2_val = random_string(), random_string()
    items = []
    for r2_val in ["aaa", "bbb", "ccc", "ddd"]:
        item = {
            "p": random_string(),
            "h1": h1_val,
            "h2": h2_val,
            "r1": "same",
            "r2": r2_val,
        }
        table.put_item(Item=item)
        items.append(item)
    # Query r1 = 'same' AND r2 > 'bbb' -> should get 'ccc' and 'ddd'
    expected = [i for i in items if i["r2"] > "bbb"]
    assert_index_query(
        table,
        "idx_2h2r",
        expected,
        KeyConditionExpression="h1 = :h1 AND h2 = :h2 AND r1 = :r1 AND r2 > :r2",
        ExpressionAttributeValues={
            ":h1": h1_val,
            ":h2": h2_val,
            ":r1": "same",
            ":r2": "bbb",
        },
    )


# Inequality on a non-last range key attr followed by equality - should fail.
def test_gsi_composite_query_rk_inequality_not_last_rejected(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    with pytest.raises(ClientError, match="ValidationException.*RANGE.*r1.*equality.*r2"):
        full_query(
            table,
            IndexName="idx_2h2r",
            ConsistentRead=False,
            KeyConditionExpression="h1 = :h1 AND h2 = :h2 AND r1 > :r1 AND r2 = :r2",
            ExpressionAttributeValues={":h1": "v", ":h2": "v", ":r1": "v", ":r2": "v"},
        )


# Using inequality operators on more than one range key attr at once - should fail
def test_gsi_composite_query_rk_multiple_inequalities_rejected(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    # Unlike the neighbouring tests, Alternator rejects this shape while
    # parsing the conditions, with a message that names no attribute, so the
    # match here has to stay wording-agnostic.
    with pytest.raises(ClientError, match="ValidationException.*RANGE.*equality"):
        full_query(
            table,
            IndexName="idx_2h2r",
            ConsistentRead=False,
            KeyConditionExpression="h1 = :h1 AND h2 = :h2 AND r1 > :r1 AND r2 > :r2",
            ExpressionAttributeValues={":h1": "v", ":h2": "v", ":r1": "a", ":r2": "b"},
        )


# BETWEEN on the last queried range key attr.
def test_gsi_composite_query_rk_between(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    h1_val, h2_val = random_string(), random_string()
    items = []
    for r2_val in ["aaa", "bbb", "ccc", "ddd", "eee"]:
        item = {
            "p": random_string(),
            "h1": h1_val,
            "h2": h2_val,
            "r1": "same",
            "r2": r2_val,
        }
        table.put_item(Item=item)
        items.append(item)
    expected = [i for i in items if "bbb" <= i["r2"] <= "ddd"]
    assert_index_query(
        table,
        "idx_2h2r",
        expected,
        KeyConditionExpression=(
            "h1 = :h1 AND h2 = :h2 AND r1 = :r1 AND r2 BETWEEN :lo AND :hi"
        ),
        ExpressionAttributeValues={
            ":h1": h1_val,
            ":h2": h2_val,
            ":r1": "same",
            ":lo": "bbb",
            ":hi": "ddd",
        },
    )


# Query with only the hash key attr - every item under that partition, across
# all range key combinations, is returned.
def test_gsi_composite_query_1h_hash_only(test_table_gsi_1h2r):
    table = test_table_gsi_1h2r
    h_val = random_string()
    items = []
    for i in range(3):
        item = {"p": random_string(), "h": h_val, "r1": f"d{i}", "r2": f"k{i}"}
        table.put_item(Item=item)
        items.append(item)
    # An item under a different HASH value must not be returned.
    other = {"p": random_string(), "h": random_string(), "r1": "d0", "r2": "k0"}
    table.put_item(Item=other)
    assert_index_query(
        table,
        "idx_1h2r",
        items,
        KeyConditionExpression="h = :h",
        ExpressionAttributeValues={":h": h_val},
    )


###############################################################################


# begins_with() on the last queried range key attr.
def test_gsi_composite_query_rk_begins_with_last(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    h1_val, h2_val = random_string(), random_string()
    items = []
    for r2_val in ["prefix_A", "prefix_B", "other_C"]:
        item = {
            "p": random_string(),
            "h1": h1_val,
            "h2": h2_val,
            "r1": "same",
            "r2": r2_val,
        }
        table.put_item(Item=item)
        items.append(item)
    expected = [i for i in items if i["r2"].startswith("prefix")]
    assert_index_query(
        table,
        "idx_2h2r",
        expected,
        KeyConditionExpression=(
            "h1 = :h1 AND h2 = :h2 AND r1 = :r1 AND begins_with(r2, :prefix)"
        ),
        ExpressionAttributeValues={
            ":h1": h1_val,
            ":h2": h2_val,
            ":r1": "same",
            ":prefix": "prefix",
        },
    )


# begins_with() on a non-last range key attr followed by another condition - fail.
def test_gsi_composite_query_rk_begins_with_not_last_rejected(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    with pytest.raises(ClientError, match="ValidationException.*RANGE.*r1.*equality.*r2"):
        full_query(
            table,
            IndexName="idx_2h2r",
            ConsistentRead=False,
            KeyConditionExpression=(
                "h1 = :h1 AND h2 = :h2 AND begins_with(r1, :p) AND r2 = :r2"
            ),
            ExpressionAttributeValues={":h1": "v", ":h2": "v", ":p": "pre", ":r2": "v"},
        )


# begins_with() on a Number type range key attr - should fail.
def test_gsi_composite_query_rk_begins_with_number_rejected(test_table_gsi_4h4r):
    table = test_table_gsi_4h4r
    # r1 is type N in the 4h4r fixture
    with pytest.raises(ClientError, match="ValidationException.*[Tt]ype"):
        full_query(
            table,
            IndexName="idx_4h4r",
            ConsistentRead=False,
            KeyConditionExpression=(
                "h1 = :h1 AND h2 = :h2 AND h3 = :h3 "
                "AND h4 = :h4 AND begins_with(r1, :p)"
            ),
            ExpressionAttributeValues={
                ":h1": "v",
                ":h2": "v",
                ":h3": "v",
                ":h4": "v",
                ":p": "1",
            },
        )


# Less-than on the last queried range key attr.
def test_gsi_composite_query_rk_lt(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    h1_val, h2_val = random_string(), random_string()
    items = []
    for r2_val in ["aaa", "bbb", "ccc"]:
        item = {
            "p": random_string(),
            "h1": h1_val,
            "h2": h2_val,
            "r1": "same",
            "r2": r2_val,
        }
        table.put_item(Item=item)
        items.append(item)
    expected = [i for i in items if i["r2"] < "bbb"]
    assert_index_query(
        table,
        "idx_2h2r",
        expected,
        KeyConditionExpression="h1 = :h1 AND h2 = :h2 AND r1 = :r1 AND r2 < :r2",
        ExpressionAttributeValues={
            ":h1": h1_val,
            ":h2": h2_val,
            ":r1": "same",
            ":r2": "bbb",
        },
    )


# Greater-or-equal on the last queried range key attr.
def test_gsi_composite_query_rk_ge(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    h1_val, h2_val = random_string(), random_string()
    items = []
    for r2_val in ["aaa", "bbb", "ccc"]:
        item = {
            "p": random_string(),
            "h1": h1_val,
            "h2": h2_val,
            "r1": "same",
            "r2": r2_val,
        }
        table.put_item(Item=item)
        items.append(item)
    expected = [i for i in items if i["r2"] >= "bbb"]
    assert_index_query(
        table,
        "idx_2h2r",
        expected,
        KeyConditionExpression="h1 = :h1 AND h2 = :h2 AND r1 = :r1 AND r2 >= :r2",
        ExpressionAttributeValues={
            ":h1": h1_val,
            ":h2": h2_val,
            ":r1": "same",
            ":r2": "bbb",
        },
    )


# Less-or-equal on the last queried range key attr.
def test_gsi_composite_query_rk_le(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    h1_val, h2_val = random_string(), random_string()
    items = []
    for r2_val in ["aaa", "bbb", "ccc"]:
        item = {
            "p": random_string(),
            "h1": h1_val,
            "h2": h2_val,
            "r1": "same",
            "r2": r2_val,
        }
        table.put_item(Item=item)
        items.append(item)
    expected = [i for i in items if i["r2"] <= "bbb"]
    assert_index_query(
        table,
        "idx_2h2r",
        expected,
        KeyConditionExpression="h1 = :h1 AND h2 = :h2 AND r1 = :r1 AND r2 <= :r2",
        ExpressionAttributeValues={
            ":h1": h1_val,
            ":h2": h2_val,
            ":r1": "same",
            ":r2": "bbb",
        },
    )


# Greater-than on the last queried range key attr.
def test_gsi_composite_query_rk_gt(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    h1_val, h2_val = random_string(), random_string()
    items = []
    for r2_val in ["aaa", "bbb", "ccc"]:
        item = {
            "p": random_string(),
            "h1": h1_val,
            "h2": h2_val,
            "r1": "same",
            "r2": r2_val,
        }
        table.put_item(Item=item)
        items.append(item)
    expected = [i for i in items if i["r2"] > "bbb"]
    assert_index_query(
        table,
        "idx_2h2r",
        expected,
        KeyConditionExpression="h1 = :h1 AND h2 = :h2 AND r1 = :r1 AND r2 > :r2",
        ExpressionAttributeValues={
            ":h1": h1_val,
            ":h2": h2_val,
            ":r1": "same",
            ":r2": "bbb",
        },
    )


# Inequality directly on the first range key attr (r1), with the second range key attr
# (r2) completely unmentioned. Existing inequality tests all apply
# equality on r1 and inequality on r2 (the last/second attr); this covers
# an inequality as the very first (and only-constrained) range key condition,
# which the "no gaps" rule permits since r2 is simply never referenced.
def test_gsi_composite_query_rk_inequality_on_first_only(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    h1_val, h2_val = random_string(), random_string()
    items = []
    for r1_val in ["aaa", "bbb", "ccc"]:
        item = {
            "p": random_string(),
            "h1": h1_val,
            "h2": h2_val,
            "r1": r1_val,
            "r2": "same",
        }
        table.put_item(Item=item)
        items.append(item)
    expected = [i for i in items if i["r1"] >= "bbb"]
    assert_index_query(
        table,
        "idx_2h2r",
        expected,
        KeyConditionExpression="h1 = :h1 AND h2 = :h2 AND r1 >= :r1",
        ExpressionAttributeValues={":h1": h1_val, ":h2": h2_val, ":r1": "bbb"},
    )


# Equality on r1 plus an inequality on r2 must return only rows with exactly
# the chosen r1 - the equality pins r1, so rows with any other r1 are out
# whether they sort before it or after it. Pinning the first r1 block ("aaa")
# catches a range left open above it, pinning the last ("bbb") catches one
# left open below it.
@pytest.mark.parametrize(
    "pinned_r1,op,bound",
    [
        ("aaa", ">", "mmm"),
        ("aaa", ">=", "zzz"),
        ("bbb", "<", "mmm"),
        ("bbb", "<=", "aaa"),
    ],
)
def test_gsi_composite_query_rk_eq_r1_and_inequality_r2(
    test_table_gsi_2h2r, pinned_r1, op, bound
):
    table = test_table_gsi_2h2r
    h1_val, h2_val = random_string(), random_string()
    # Two r1 blocks in one index partition. Ordered by (r1, r2), every "bbb"
    # row sorts after every "aaa" row.
    items = []
    for r1_val, r2_val in [
        ("aaa", "aaa"),
        ("aaa", "zzz"),
        ("bbb", "aaa"),
        ("bbb", "zzz"),
    ]:
        item = {
            "p": random_string(),
            "h1": h1_val,
            "h2": h2_val,
            "r1": r1_val,
            "r2": r2_val,
        }
        table.put_item(Item=item)
        items.append(item)
    assert_index_query(
        table,
        "idx_2h2r",
        items,
        KeyConditionExpression="h1 = :h1 AND h2 = :h2",
        ExpressionAttributeValues={":h1": h1_val, ":h2": h2_val},
    )
    # Rows from the other r1 block also satisfy the r2 comparison, so getting
    # any of them back would mean the range ran past the end of the pinned
    # r1 block instead of stopping there.
    compare = {">": operator.gt, ">=": operator.ge,
               "<": operator.lt, "<=": operator.le}[op]
    expected = [
        i for i in items if i["r1"] == pinned_r1 and compare(i["r2"], bound)
    ]
    assert_index_query(
        table,
        "idx_2h2r",
        expected,
        KeyConditionExpression=f"h1 = :h1 AND h2 = :h2 AND r1 = :r1 AND r2 {op} :r2",
        ExpressionAttributeValues={
            ":h1": h1_val,
            ":h2": h2_val,
            ":r1": pinned_r1,
            ":r2": bound,
        },
    )


# begins_with() on a Binary attr whose prefix is all 0xFF bytes.
def test_gsi_composite_query_rk_begins_with_all_ff_does_not_leak_past_eq_prefix(
    test_table_gsi_4h4r,
):
    table = test_table_gsi_4h4r
    h_vals = [random_string() for _ in range(4)]
    items = []
    # (r1, r3) pairs. r1 is type N, so r1=2 rows sort after every r1=1 row.
    for r1_val, r3_val in [(1, b"\xff\x01"), (1, b"\x00"), (2, b"\xff\x01")]:
        item = {
            "p": random_string(),
            "h1": h_vals[0],
            "h2": h_vals[1],
            "h3": h_vals[2],
            "h4": h_vals[3],
            "r1": r1_val,
            "r2": "same",
            "r3": r3_val,
            "r4": random_string(),
        }
        table.put_item(Item=item)
        items.append(item)
    key_vals = {
        ":h1": h_vals[0],
        ":h2": h_vals[1],
        ":h3": h_vals[2],
        ":h4": h_vals[3],
    }
    assert_index_query(
        table,
        "idx_4h4r",
        items,
        KeyConditionExpression="h1 = :h1 AND h2 = :h2 AND h3 = :h3 AND h4 = :h4",
        ExpressionAttributeValues=key_vals,
    )
    # Only the r1=1 row whose r3 starts with 0xFF matches. The r1=2 row sorts
    # after (1, "same", b"\xff") too, so an upper-unbounded range returns it.
    expected = [
        i for i in items if i["r1"] == 1 and bytes(i["r3"]).startswith(b"\xff")
    ]
    assert_index_query(
        table,
        "idx_4h4r",
        expected,
        KeyConditionExpression=(
            "h1 = :h1 AND h2 = :h2 AND h3 = :h3 AND h4 = :h4 "
            "AND r1 = :r1 AND r2 = :r2 AND begins_with(r3, :prefix)"
        ),
        ExpressionAttributeValues={
            **key_vals,
            ":r1": 1,
            ":r2": "same",
            ":prefix": b"\xff",
        },
    )



###############################################################################


# FilterExpression referencing a composite HASH attr - should fail.
def test_gsi_composite_filter_on_hash_attr_rejected(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    with pytest.raises(ClientError, match="ValidationException.*Filter [Ee]xpression can only contain"):
        full_query(
            table,
            IndexName="idx_2h2r",
            ConsistentRead=False,
            KeyConditionExpression="h1 = :h1 AND h2 = :h2",
            FilterExpression="h2 = :fv",
            ExpressionAttributeValues={":h1": "v", ":h2": "v", ":fv": "v"},
        )


# FilterExpression referencing a composite RANGE attr - should fail.
def test_gsi_composite_filter_on_range_attr_rejected(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    with pytest.raises(ClientError, match="ValidationException.*Filter [Ee]xpression can only contain"):
        full_query(
            table,
            IndexName="idx_2h2r",
            ConsistentRead=False,
            KeyConditionExpression="h1 = :h1 AND h2 = :h2",
            FilterExpression="r1 = :fv",
            ExpressionAttributeValues={":h1": "v", ":h2": "v", ":fv": "v"},
        )


# FilterExpression on a non-key attr - allowed.
def test_gsi_composite_filter_on_nonkey_attr_allowed(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    h1_val, h2_val = random_string(), random_string()
    item1 = {
        "p": random_string(),
        "h1": h1_val,
        "h2": h2_val,
        "r1": "a",
        "r2": "b",
        "color": "red",
    }
    item2 = {
        "p": random_string(),
        "h1": h1_val,
        "h2": h2_val,
        "r1": "c",
        "r2": "d",
        "color": "blue",
    }
    table.put_item(Item=item1)
    table.put_item(Item=item2)
    assert_index_query(
        table,
        "idx_2h2r",
        [item1],
        KeyConditionExpression="h1 = :h1 AND h2 = :h2",
        FilterExpression="color = :c",
        ExpressionAttributeValues={":h1": h1_val, ":h2": h2_val, ":c": "red"},
    )


# FilterExpression on base table key attr 'p' (not a GSI key) - allowed.
def test_gsi_composite_filter_on_base_table_key_allowed(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    h1_val, h2_val = random_string(), random_string()
    p1, p2 = random_string(), random_string()
    item1 = {"p": p1, "h1": h1_val, "h2": h2_val, "r1": "a", "r2": "b"}
    item2 = {"p": p2, "h1": h1_val, "h2": h2_val, "r1": "c", "r2": "d"}
    table.put_item(Item=item1)
    table.put_item(Item=item2)
    assert_index_query(
        table,
        "idx_2h2r",
        [item1],
        KeyConditionExpression="h1 = :h1 AND h2 = :h2",
        FilterExpression="p = :p",
        ExpressionAttributeValues={":h1": h1_val, ":h2": h2_val, ":p": p1},
    )


# ExpressionAttributeNames aliases for composite key attrs in
# KeyConditionExpression - the parser must still recognize aliased
# attribute names as the HASH/RANGE key attrs of the index (AWS examples
# commonly alias reserved words such as #region).
def test_gsi_composite_query_key_condition_with_aliases(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    h1_val, h2_val = random_string(), random_string()
    item = {"p": random_string(), "h1": h1_val, "h2": h2_val, "r1": "a", "r2": "b"}
    other = {"p": random_string(), "h1": h1_val, "h2": h2_val, "r1": "a", "r2": "z"}
    table.put_item(Item=item)
    table.put_item(Item=other)
    assert_index_query(
        table,
        "idx_2h2r",
        [item],
        KeyConditionExpression="#h1 = :h1 AND #h2 = :h2 AND #r1 = :r1 AND #r2 = :r2",
        ExpressionAttributeNames={
            "#h1": "h1",
            "#h2": "h2",
            "#r1": "r1",
            "#r2": "r2",
        },
        ExpressionAttributeValues={
            ":h1": h1_val,
            ":h2": h2_val,
            ":r1": "a",
            ":r2": "b",
        },
    )


# FilterExpression referencing a composite key attr via an alias must
# still be rejected, just like the unaliased case above - the parser
# needs to resolve the alias before checking whether it targets a key
# attribute of the queried index.
def test_gsi_composite_filter_on_key_attr_with_alias_rejected(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    with pytest.raises(ClientError, match="ValidationException.*Filter [Ee]xpression can only contain"):
        full_query(
            table,
            IndexName="idx_2h2r",
            ConsistentRead=False,
            KeyConditionExpression="h1 = :h1 AND h2 = :h2",
            FilterExpression="#r1 = :fv",
            ExpressionAttributeNames={"#r1": "r1"},
            ExpressionAttributeValues={":h1": "v", ":h2": "v", ":fv": "v"},
        )


###############################################################################


# Ascending/descending sort order on a composite range key, both with and
# without an equality condition on the first range key column (r1). In the
# constrained case the r1="bbb" items are decoys: they must not appear in the
# result, nor disturb the order of the r1="aaa" items.
@pytest.mark.parametrize("scan_index_forward", [True, False])
@pytest.mark.parametrize("constrain_r1", [False, True])
def test_gsi_composite_sort_order(test_table_gsi_2h2r, scan_index_forward, constrain_r1):
    table = test_table_gsi_2h2r
    h1_val, h2_val = random_string(), random_string()
    keys = [
        ("bbb", "ccc"),
        ("aaa", "aaa"),
        ("bbb", "aaa"),
        ("aaa", "ccc"),
        ("bbb", "bbb"),
        ("aaa", "bbb"),
    ]
    items = []
    for r1_val, r2_val in keys:
        item = {
            "p": random_string(),
            "h1": h1_val,
            "h2": h2_val,
            "r1": r1_val,
            "r2": r2_val,
        }
        table.put_item(Item=item)
        items.append(item)
    key_condition = "h1 = :h1 AND h2 = :h2"
    values = {":h1": h1_val, ":h2": h2_val}
    expected_keys = keys
    if constrain_r1:
        key_condition += " AND r1 = :r1"
        values[":r1"] = "aaa"
        expected_keys = [key for key in keys if key[0] == "aaa"]
    expected_items = [
        item for item in items if (item["r1"], item["r2"]) in expected_keys
    ]
    # Wait for all items to converge in the index before checking order.
    # assert_index_query's exact-multiset comparison also catches a decoy
    # leaking into the constrained query's result.
    assert_index_query(
        table,
        "idx_2h2r",
        expected_items,
        KeyConditionExpression=key_condition,
        ExpressionAttributeValues=values,
    )
    result = full_query(
        table,
        IndexName="idx_2h2r",
        ConsistentRead=False,
        KeyConditionExpression=key_condition,
        ExpressionAttributeValues=values,
        ScanIndexForward=scan_index_forward,
    )
    got = [(item["r1"], item["r2"]) for item in result]
    assert got == sorted(expected_keys, reverse=not scan_index_forward), (
        f"Expected {'ascending' if scan_index_forward else 'descending'} "
        f"(r1, r2) order, got {got}"
    )

# Sort order with mixed-type range key (N then B). Numbers sort numerically.
def test_gsi_composite_sort_order_mixed_types(test_table_gsi_mixed_types):
    table = test_table_gsi_mixed_types
    mh1_val = random_string()
    mh2_val = 1
    items = []
    # mr1 is N, mr2 is B - insert with varying mr1 to test numeric sort
    values = [100, 5, 50, 1000]
    for mr1_val in values:
        mr2_val = b"\x01"
        item = {
            "p": random_string(),
            "c": random_string(),
            "mh1": mh1_val,
            "mh2": mh2_val,
            "mr1": mr1_val,
            "mr2": mr2_val,
        }
        table.put_item(Item=item)
        items.append(item)
    # Wait for all items to converge in the index before checking order.
    assert_index_query(
        table,
        "idx_mixed",
        items,
        KeyConditionExpression="mh1 = :mh1 AND mh2 = :mh2",
        ExpressionAttributeValues={
            ":mh1": mh1_val,
            ":mh2": mh2_val,
        },
    )
    result = full_query(
        table,
        IndexName="idx_mixed",
        ConsistentRead=False,
        KeyConditionExpression="mh1 = :mh1 AND mh2 = :mh2",
        ExpressionAttributeValues={
            ":mh1": mh1_val,
            ":mh2": mh2_val,
        },
        ScanIndexForward=True,
    )
    mr1_values = [item["mr1"] for item in result]
    assert mr1_values == sorted([Decimal(x) for x in values]), (
        f"Expected numeric ascending order, got {mr1_values}"
    )


###############################################################################


# Verify LastEvaluatedKey contains all composite key attrs.
def test_gsi_composite_query_pagination(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    h1_val, h2_val = random_string(), random_string()
    items = []
    for i in range(5):
        item = {
            "p": random_string(),
            "h1": h1_val,
            "h2": h2_val,
            "r1": f"r1_{i:03d}",
            "r2": f"r2_{i:03d}",
        }
        table.put_item(Item=item)
        items.append(item)
    # First wait until all 5 items are query-visible, so that a
    # Limit=2 request below reliably observes a full page rather than
    # racing with GSI propagation (exactly 2 visible rows could just be
    # a partial-propagation state, not proof more rows already exist).
    assert_index_query(
        table,
        "idx_2h2r",
        items,
        KeyConditionExpression="h1 = :h1 AND h2 = :h2",
        ExpressionAttributeValues={":h1": h1_val, ":h2": h2_val},
    )
    # Now that everything has converged, a single Limit=2 request is
    # enough - no need to retry.
    response = table.query(
        IndexName="idx_2h2r",
        ConsistentRead=False,
        KeyConditionExpression="h1 = :h1 AND h2 = :h2",
        ExpressionAttributeValues={":h1": h1_val, ":h2": h2_val},
        Limit=2,
    )
    assert response["Count"] == 2
    lek = response.get("LastEvaluatedKey")
    assert lek is not None, "Expected LastEvaluatedKey for paginated result"
    # LEK must contain all GSI key attrs plus base table key
    assert "h1" in lek
    assert "h2" in lek
    assert "r1" in lek
    assert "r2" in lek
    assert "p" in lek


# Full pagination roundtrip - all items eventually returned without loss.
@pytest.mark.parametrize("limit", [1, 2, 3, 8, 10, 15])
def test_gsi_composite_query_pagination_roundtrip(test_table_gsi_2h2r, limit):
    table = test_table_gsi_2h2r
    h1_val, h2_val = random_string(), random_string()
    items = []
    for i in range(10):
        item = {
            "p": random_string(),
            "h1": h1_val,
            "h2": h2_val,
            "r1": f"r1_{i:03d}",
            "r2": f"r2_{i:03d}",
        }
        table.put_item(Item=item)
        items.append(item)
    # Use full_query which handles pagination internally
    assert_index_query(
        table,
        "idx_2h2r",
        items,
        KeyConditionExpression="h1 = :h1 AND h2 = :h2",
        ExpressionAttributeValues={":h1": h1_val, ":h2": h2_val},
        Limit=limit,
    )


# Full pagination roundtrip with ScanIndexForward=False. Unlike
# test_gsi_composite_query_pagination_roundtrip above, which only checks
# that a paginated Query loses no items, this test also verifies the
# descending (r1, r2) order across pages - with r1 blocks spanning several
# r2 values, inserted out of order. test_gsi_composite_scan_pagination
# below is different again: it covers Scan, whose order between index
# partitions is unspecified - within one partition items do come back in
# sort-key order - so it checks only completeness.
@pytest.mark.parametrize("limit", [1, 3, 10])
def test_gsi_composite_query_pagination_roundtrip_reverse(test_table_gsi_2h2r, limit):
    table = test_table_gsi_2h2r
    h1_val, h2_val = random_string(), random_string()
    range_keys = [
        ("a", "a"),
        ("c", "x"),
        ("b", "b"),
        ("a", "q"),
        ("c", "c"),
        ("b", "z"),
        ("d", "d"),
        ("c", "m"),
        ("e", "e"),
        ("d", "n"),
    ]
    items = []
    for r1, r2 in range_keys:
        item = {
            "p": random_string(),
            "h1": h1_val,
            "h2": h2_val,
            "r1": r1,
            "r2": r2,
        }
        table.put_item(Item=item)
        items.append(item)
    # Wait for the index to converge before checking order.
    assert_index_query(
        table,
        "idx_2h2r",
        items,
        KeyConditionExpression="h1 = :h1 AND h2 = :h2",
        ExpressionAttributeValues={":h1": h1_val, ":h2": h2_val},
    )
    got = full_query(
        table,
        IndexName="idx_2h2r",
        ConsistentRead=False,
        Limit=limit,
        ScanIndexForward=False,
        KeyConditionExpression="h1 = :h1 AND h2 = :h2",
        ExpressionAttributeValues={":h1": h1_val, ":h2": h2_val},
    )
    assert got == sorted(items, key=lambda i: (i["r1"], i["r2"]), reverse=True)


# Select=COUNT on a composite GSI query returns just the item count.
def test_gsi_composite_query_select_count(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    h1_val, h2_val = random_string(), random_string()
    items = []
    for i in range(3):
        item = {
            "p": random_string(),
            "h1": h1_val,
            "h2": h2_val,
            "r1": f"r1_{i}",
            "r2": f"r2_{i}",
        }
        table.put_item(Item=item)
        items.append(item)
    # Wait for the index to converge before counting.
    assert_index_query(
        table,
        "idx_2h2r",
        items,
        KeyConditionExpression="h1 = :h1 AND h2 = :h2",
        ExpressionAttributeValues={":h1": h1_val, ":h2": h2_val},
    )
    got = table.query(
        IndexName="idx_2h2r",
        ConsistentRead=False,
        Select="COUNT",
        KeyConditionExpression="h1 = :h1 AND h2 = :h2",
        ExpressionAttributeValues={":h1": h1_val, ":h2": h2_val},
    )
    assert got["Count"] == len(items)
    assert "Items" not in got


# ProjectionExpression on a composite GSI query returns only the requested
# attributes.
def test_gsi_composite_query_projection_expression(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    h1_val, h2_val = random_string(), random_string()
    items = []
    for i in range(2):
        item = {
            "p": random_string(),
            "h1": h1_val,
            "h2": h2_val,
            "r1": f"r1_{i}",
            "r2": f"r2_{i}",
            "z": random_string(),
        }
        table.put_item(Item=item)
        items.append(item)
    # Wait for the index to converge.
    assert_index_query(
        table,
        "idx_2h2r",
        items,
        KeyConditionExpression="h1 = :h1 AND h2 = :h2",
        ExpressionAttributeValues={":h1": h1_val, ":h2": h2_val},
    )
    got = full_query(
        table,
        IndexName="idx_2h2r",
        ConsistentRead=False,
        ProjectionExpression="r2, z",
        KeyConditionExpression="h1 = :h1 AND h2 = :h2",
        ExpressionAttributeValues={":h1": h1_val, ":h2": h2_val},
    )
    expected = [{"r2": item["r2"], "z": item["z"]} for item in items]
    assert sorted(got, key=lambda i: i["r2"]) == expected

# Pagination of a Query with a condition on the composite range key - on a
# prefix of its attributes, or on all of them. Each LastEvaluatedKey has all
# the GSI's key attributes and the base table's key, and must be accepted as
# the next page's ExclusiveStartKey. Several items have the same range key,
# so pages also end in the middle, and at the end, of the items matching the
# condition. The test also checks reversed queries.
def test_gsi_composite_query_pagination_range_condition(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    h1_val, h2_val = random_string(), random_string()
    items = [{"p": random_string(), "h1": h1_val, "h2": h2_val,
              "r1": r1, "r2": r2} for r1 in ["a", "b", "c"] for r2 in ["x", "y", "z"] for _ in range(2)]
    with table.batch_writer() as batch:
        for item in items:
            batch.put_item(item)
    for condition, values, match in [
            ("r1 = :r1", {":r1": "b"}, lambda i: i["r1"] == "b"),
            ("r1 > :r1", {":r1": "a"}, lambda i: i["r1"] > "a"),
            ("r1 = :r1 AND r2 = :r2", {":r1": "b", ":r2": "y"}, lambda i: i["r1"] == "b" and i["r2"] == "y"),
            ("r1 = :r1 AND r2 BETWEEN :lo AND :hi", {":r1": "b", ":lo": "x", ":hi": "y"},
                lambda i: i["r1"] == "b" and "x" <= i["r2"] <= "y")]:
        expected_items = [item for item in items if match(item)]
        for forward in [True, False]:
            for limit in [1, 2, 3]:
                assert_index_query(
                    table,
                    "idx_2h2r",
                    expected_items,
                    KeyConditionExpression=f"h1 = :h1 AND h2 = :h2 AND {condition}",
                    ExpressionAttributeValues={":h1": h1_val, ":h2": h2_val, **values},
                    ScanIndexForward=forward,
                    Limit=limit,
                )


# Scan pagination on composite GSI.
@pytest.mark.parametrize("limit", [1, 2, 5, 8])
def test_gsi_composite_scan_pagination(dynamodb, limit):
    with new_test_table(
        dynamodb,
        KeySchema=[
            {"AttributeName": "p", "KeyType": "HASH"},
        ],
        AttributeDefinitions=[
            {"AttributeName": "p", "AttributeType": "S"},
            {"AttributeName": "h1", "AttributeType": "S"},
            {"AttributeName": "h2", "AttributeType": "S"},
            {"AttributeName": "r1", "AttributeType": "S"},
            {"AttributeName": "r2", "AttributeType": "S"},
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "scan_pagination_idx_2h2r",
                "KeySchema": [
                    {"AttributeName": "h1", "KeyType": "HASH"},
                    {"AttributeName": "h2", "KeyType": "HASH"},
                    {"AttributeName": "r1", "KeyType": "RANGE"},
                    {"AttributeName": "r2", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
    ) as table:
        h1_val, h2_val = random_string(), random_string()
        items = []
        # 6 items: one more than the largest limit that should still yield a
        # LastEvaluatedKey (5), and fewer than the largest tested limit (8),
        # so limit=8 exercises the "no more pages" (LastEvaluatedKey is None)
        # case in a single scan.
        for i in range(6):
            item = {
                "p": random_string(),
                "h1": h1_val,
                "h2": h2_val,
                "r1": f"r1_{i:03d}",
                "r2": f"r2_{i:03d}",
            }
            table.put_item(Item=item)
            items.append(item)
        # Scan with Limit= to force multiple pages.
        assert_index_scan(table, "scan_pagination_idx_2h2r", items, Limit=limit)
        # Now that all items are known to have converged, check the shape
        # of LastEvaluatedKey itself (the Query-side pagination test checks
        # this; the Scan side previously didn't).
        response = table.scan(
            IndexName="scan_pagination_idx_2h2r", ConsistentRead=False, Limit=limit
        )
        assert response["Count"] == min(limit, len(items))
        lek = response.get("LastEvaluatedKey")
        if limit < len(items):
            assert lek is not None, "Expected LastEvaluatedKey for paginated scan result"
            # LEK must contain all GSI key attrs plus the base table key.
            assert "h1" in lek
            assert "h2" in lek
            assert "r1" in lek
            assert "r2" in lek
            assert "p" in lek
        else:
            # Limit covers (or exceeds) all items: there are no more pages.
            assert lek is None, "Did not expect LastEvaluatedKey when Limit >= item count"


# ExclusiveStartKey missing a composite key attr - should fail.
def test_gsi_composite_exclusivestartkey_missing_column_rejected(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    # Construct an incomplete ExclusiveStartKey (missing h2). h1 matches the
    # query's :h1 value so the only problem is the missing column, not also
    # an out-of-bounds/wrong-partition key.
    # The error DynamoDB reports for a key column missing from
    # ExclusiveStartKey is "The provided starting key is invalid". In
    # Alternator, the error is "Key column h2 not found" - same as in
    # test_query.py::test_query_exclusivestartkey_missing_sortkey.
    with pytest.raises(ClientError, match="ValidationException.*[kK]ey"):
        table.query(
            IndexName="idx_2h2r",
            ConsistentRead=False,
            KeyConditionExpression="h1 = :h1 AND h2 = :h2",
            ExpressionAttributeValues={":h1": "v", ":h2": "v"},
            ExclusiveStartKey={"p": "x", "h1": "v", "r1": "x", "r2": "x"},
            # Missing h2
        )


# ExclusiveStartKey with a spurious extra attr beyond the base table key and
# composite GSI key attrs - should fail.
def test_gsi_composite_exclusivestartkey_spurious_column_rejected(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    query_args = {
        "IndexName": "idx_2h2r",
        "ConsistentRead": False,
        "KeyConditionExpression": "h1 = :h1 AND h2 = :h2",
        "ExpressionAttributeValues": {":h1": "v", ":h2": "v"},
    }
    exclusive_start_key = {"p": "x", "h1": "v", "h2": "v", "r1": "x", "r2": "x"}
    table.query(ExclusiveStartKey=exclusive_start_key, **query_args)
    exclusive_start_key["extra"] = "y"
    with pytest.raises(ClientError, match="ValidationException.*start.*key"):
        table.query(ExclusiveStartKey=exclusive_start_key, **query_args)


###############################################################################


# DynamoDB accepts the legacy KeyConditions parameter on a composite-key GSI,
# just as it does on a single-key one. Alternator deliberately does not - there
# we support only the newer KeyConditionExpression, and reject KeyConditions
# with a ValidationException. This is a deliberate compatibility hole rather
# than an oversight, so the test stays xfailing (see issue #31393) instead of
# asserting Alternator's error message.
@pytest.mark.xfail(reason="Issue #31393")
def test_gsi_composite_keyconditions(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    h1_val, h2_val = random_string(), random_string()
    item = {
        "p": random_string(),
        "h1": h1_val,
        "h2": h2_val,
        "r1": "aaa",
        "r2": "bbb",
    }
    table.put_item(Item=item)
    assert_index_query(
        table,
        "idx_2h2r",
        [item],
        KeyConditions={
            "h1": {"AttributeValueList": [h1_val], "ComparisonOperator": "EQ"},
            "h2": {"AttributeValueList": [h2_val], "ComparisonOperator": "EQ"},
            "r1": {"AttributeValueList": ["aaa"], "ComparisonOperator": "EQ"},
            "r2": {"AttributeValueList": ["bbb"], "ComparisonOperator": "LE"},
        },
    )


###############################################################################


# Scan composite GSI returns all indexed items. Uses its own table (rather
# than a shared fixture) so the item count can be checked exactly, without
# leftover items from other tests sharing the same fixture/index.
def test_gsi_composite_scan_returns_all(dynamodb):
    with new_test_table(
        dynamodb,
        KeySchema=[
            {"AttributeName": "p", "KeyType": "HASH"},
        ],
        AttributeDefinitions=[
            {"AttributeName": "p", "AttributeType": "S"},
            {"AttributeName": "h1", "AttributeType": "S"},
            {"AttributeName": "h2", "AttributeType": "S"},
            {"AttributeName": "r1", "AttributeType": "S"},
            {"AttributeName": "r2", "AttributeType": "S"},
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "full_scan_idx_2h2r",
                "KeySchema": [
                    {"AttributeName": "h1", "KeyType": "HASH"},
                    {"AttributeName": "h2", "KeyType": "HASH"},
                    {"AttributeName": "r1", "KeyType": "RANGE"},
                    {"AttributeName": "r2", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
    ) as table:
        h1_val, h2_val = random_string(), random_string()
        items = []
        for i in range(3):
            item = {
                "p": random_string(),
                "h1": h1_val,
                "h2": h2_val,
                "r1": f"r1_{i}",
                "r2": f"r2_{i}",
            }
            table.put_item(Item=item)
            items.append(item)
        # Compare full items (not just base-table "p" values), so wrong
        # projected attributes, missing composite key attributes, wrong
        # values, or malformed duplicate rows are caught too.
        assert_index_scan(table, "full_scan_idx_2h2r", items)


# Scan with FilterExpression on non-key attr.
def test_gsi_composite_scan_with_filter(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    marker = random_string()
    item1 = {
        "p": random_string(),
        "h1": marker,
        "h2": marker,
        "r1": "a",
        "r2": "b",
        "tag": "yes",
    }
    item2 = {
        "p": random_string(),
        "h1": marker,
        "h2": marker,
        "r1": "c",
        "r2": "d",
        "tag": "no",
    }
    table.put_item(Item=item1)
    table.put_item(Item=item2)
    # Scan with filter. "tag" is a plain non-key attribute used only by this
    # test, so filtering on it server-side already scopes the scan to just
    # item1 - no other item in the (shared) index can have tag == "yes".
    assert_index_scan(
        table,
        "idx_2h2r",
        [item1],
        FilterExpression="tag = :t",
        ExpressionAttributeValues={":t": "yes"},
    )


###############################################################################


# Table with both a composite-key GSI and a single-key GSI.
def test_gsi_composite_and_single_key_gsi_coexist(dynamodb):
    with new_test_table(
        dynamodb,
        KeySchema=[{"AttributeName": "p", "KeyType": "HASH"}],
        AttributeDefinitions=[
            {"AttributeName": "p", "AttributeType": "S"},
            {"AttributeName": "a", "AttributeType": "S"},
            {"AttributeName": "b", "AttributeType": "S"},
            {"AttributeName": "x", "AttributeType": "S"},
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "composite_gsi",
                "KeySchema": [
                    {"AttributeName": "a", "KeyType": "HASH"},
                    {"AttributeName": "b", "KeyType": "HASH"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            },
            {
                "IndexName": "simple_gsi",
                "KeySchema": [
                    {"AttributeName": "x", "KeyType": "HASH"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            },
        ],
    ) as table:
        a_val, b_val, x_val = random_string(), random_string(), random_string()
        item = {"p": random_string(), "a": a_val, "b": b_val, "x": x_val}
        table.put_item(Item=item)
        # Query composite GSI
        assert_index_query(
            table,
            "composite_gsi",
            [item],
            KeyConditionExpression="a = :a AND b = :b",
            ExpressionAttributeValues={":a": a_val, ":b": b_val},
        )
        # Query simple GSI
        assert_index_query(
            table,
            "simple_gsi",
            [item],
            KeyConditionExpression="x = :x",
            ExpressionAttributeValues={":x": x_val},
        )

# Table with both a composite-key GSI and a single-key GSI sharing 1 hash key.
def test_gsi_composite_and_single_key_gsi_with_shared_hash_key_coexist(dynamodb):
    with new_test_table(
        dynamodb,
        KeySchema=[{"AttributeName": "p", "KeyType": "HASH"}],
        AttributeDefinitions=[
            {"AttributeName": "p", "AttributeType": "S"},
            {"AttributeName": "a", "AttributeType": "S"},
            {"AttributeName": "b", "AttributeType": "S"},
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "composite_gsi",
                "KeySchema": [
                    {"AttributeName": "a", "KeyType": "HASH"},
                    {"AttributeName": "b", "KeyType": "HASH"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            },
            {
                "IndexName": "simple_gsi",
                "KeySchema": [
                    {"AttributeName": "a", "KeyType": "HASH"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            },
        ],
    ) as table:
        a_val, b_val = random_string(), random_string()
        item = {"p": random_string(), "a": a_val, "b": b_val}
        table.put_item(Item=item)
        # Query composite GSI
        assert_index_query(
            table,
            "composite_gsi",
            [item],
            KeyConditionExpression="a = :a AND b = :b",
            ExpressionAttributeValues={":a": a_val, ":b": b_val},
        )
        # Query simple GSI
        assert_index_query(
            table,
            "simple_gsi",
            [item],
            KeyConditionExpression="a = :a",
            ExpressionAttributeValues={":a": a_val},
        )

# ConsistentRead=True on a composite GSI query - should fail.
def test_gsi_composite_consistent_read_rejected(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    with pytest.raises(ClientError, match="ValidationException.*[cC]onsistent"):
        full_query(
            table,
            IndexName="idx_2h2r",
            ConsistentRead=True,
            KeyConditionExpression="h1 = :h1 AND h2 = :h2",
            ExpressionAttributeValues={":h1": "v", ":h2": "v"},
        )


###############################################################################


# Deleting a composite-key GSI via UpdateTable should cleanly remove it:
# queries against the deleted index are rejected, base-table data remains
# untouched, and the type constraint the GSI key imposed on its attributes
# is no longer enforced - mirroring test_gsi_delete() in
# test_gsi_updatetable.py for a single-key GSI.
def test_gsi_composite_updatetable_delete_gsi(dynamodb):
    with new_test_table(
        dynamodb,
        KeySchema=[{"AttributeName": "p", "KeyType": "HASH"}],
        AttributeDefinitions=[
            {"AttributeName": "p", "AttributeType": "S"},
            {"AttributeName": "a", "AttributeType": "S"},
            {"AttributeName": "b", "AttributeType": "S"},
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "gsi",
                "KeySchema": [
                    {"AttributeName": "a", "KeyType": "HASH"},
                    {"AttributeName": "b", "KeyType": "HASH"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
    ) as table:
        p = random_string()
        a_val, b_val = random_string(), random_string()
        table.put_item(Item={"p": p, "a": a_val, "b": b_val})
        assert_index_query(
            table,
            "gsi",
            [{"p": p, "a": a_val, "b": b_val}],
            KeyConditionExpression="a = :a AND b = :b",
            ExpressionAttributeValues={":a": a_val, ":b": b_val},
        )
        # Check that type constraint is enforced when the GSI exists
        # Possible bug or at least an inconsistency in DynamoDB:
        # When this put_item is executed against DynamoDB, it correctly raises
        # ValidationException here but later in this test full_query
        # on the deleted GSI can fail with InternalServerError.
        with pytest.raises(ClientError, match="ValidationException.*[Tt]ype"):
            table.put_item(Item={"p": p, "a": 12, "b": b_val})

        dynamodb.meta.client.update_table(
            TableName=table.name,
            GlobalSecondaryIndexUpdates=[{"Delete": {"IndexName": "gsi"}}],
        )
        wait_for_gsi_gone(table, "gsi")
        # The index is gone. Querying it should fail with ValidationException.
        # Note: DynamoDB can fail here with InternalServerError if there is an
        # invalid put_item.
        # There is no reason for Alternator to fail with InternalServerError
        # regardless of earlier invalid put_item being executed.
        with pytest.raises(ClientError, match="ValidationException.*gsi"):
            full_query(
                table,
                ConsistentRead=False,
                IndexName="gsi",
                KeyConditionExpression="a = :a AND b = :b",
                ExpressionAttributeValues={":a": a_val, ":b": b_val},
            )
        # Base-table data is untouched by the GSI deletion.
        assert table.get_item(Key={"p": p}, ConsistentRead=True)["Item"] == {
            "p": p,
            "a": a_val,
            "b": b_val,
        }
        # The type constraint the (now-deleted) composite GSI imposed on
        # "a"/"b" (both required to be type S) is no longer enforced.
        p2 = random_string()
        table.put_item(Item={"p": p2, "a": 7, "b": 8})
        assert table.get_item(Key={"p": p2}, ConsistentRead=True)["Item"] == {
            "p": p2,
            "a": 7,
            "b": 8,
        }


# Deleting a table that has a composite-key GSI should clean up entirely:
# the table and its composite GSI disappear, and a new table can immediately
# be created under the same name with the same composite-key GSI schema
# without any leftover state from the deleted table's GSI.
def test_gsi_composite_table_deletion_cleanup(dynamodb):
    name = unique_table_name()
    kwargs = composite_gsi_table_kwargs(
        "gsi", hash_keys=[("a", "S"), ("b", "S")], range_keys=[]
    )
    table = create_test_table(dynamodb, name=name, **kwargs)
    wait_for_gsi(table, "gsi")
    p, a_val, b_val = random_string(), random_string(), random_string()
    table.put_item(Item={"p": p, "a": a_val, "b": b_val})
    assert_index_query(
        table,
        "gsi",
        [{"p": p, "a": a_val, "b": b_val}],
        KeyConditionExpression="a = :a AND b = :b",
        ExpressionAttributeValues={":a": a_val, ":b": b_val},
    )
    table.delete()
    dynamodb.meta.client.get_waiter("table_not_exists").wait(TableName=name)
    with pytest.raises(ClientError, match="ResourceNotFoundException"):
        dynamodb.meta.client.describe_table(TableName=name)
    # Recreating a table with the same name and the same composite-key GSI
    # schema should work cleanly, with no leftover data or state from the
    # deleted table's GSI.
    table2 = create_test_table(dynamodb, name=name, **kwargs)
    try:
        wait_for_gsi(table2, "gsi")
        assert_index_query(
            table2,
            "gsi",
            [],
            KeyConditionExpression="a = :a AND b = :b",
            ExpressionAttributeValues={":a": a_val, ":b": b_val},
        )
    finally:
        table2.delete()


###############################################################################


# BatchWriteItem with correctly-typed composite GSI key attributes indexes
# all items, just like individual PutItem calls do.
def test_gsi_composite_batchwrite_correct(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    items = []
    with table.batch_writer() as batch:
        for i in range(5):
            item = {
                "p": random_string(),
                "h1": "common",
                "h2": "shared",
                "r1": f"r1_{i}",
                "r2": f"r2_{i}",
            }
            batch.put_item(Item=item)
            items.append(item)
    assert_index_query(
        table,
        "idx_2h2r",
        items,
        KeyConditionExpression="h1 = :h1 AND h2 = :h2",
        ExpressionAttributeValues={":h1": "common", ":h2": "shared"},
    )


# BatchWriteItem where one item has a wrong-type composite GSI key attribute
# rejects the whole batch - none of the items get written, even to the base
# table.
def test_gsi_composite_batchwrite_wrong_type_rejected(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    p1, p2 = random_string(), random_string()
    with pytest.raises(ClientError, match="ValidationException.*[Tt]ype"):
        with table.batch_writer() as batch:
            batch.put_item(Item={"p": p1, "h1": "ok", "h2": "ok", "r1": "a", "r2": "b"})
            # h2 is defined as S but we provide a number here.
            batch.put_item(
                Item={"p": p2, "h1": "ok", "h2": 123, "r1": "a", "r2": "b"}
            )
    assert "Item" not in table.get_item(Key={"p": p1}, ConsistentRead=True)
    assert "Item" not in table.get_item(Key={"p": p2}, ConsistentRead=True)


# BatchWriteItem with items missing one composite GSI key attribute writes
# them to the base table, but they remain unindexed. The sparse-index rule
# applies to BatchWriteItem just like it does to PutItem/UpdateItem.
def test_gsi_composite_batchwrite_sparse(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    p1, p2 = random_string(), random_string()
    h1_val, h2_val = random_string(), random_string()
    with table.batch_writer() as batch:
        # p1: full composite key - should be indexed.
        batch.put_item(
            Item={"p": p1, "h1": h1_val, "h2": h2_val, "r1": "a", "r2": "b"}
        )
        # p2: missing r2, same h1/h2 as p1 - should NOT be indexed.
        batch.put_item(Item={"p": p2, "h1": h1_val, "h2": h2_val, "r1": "a"})
    assert table.get_item(Key={"p": p1}, ConsistentRead=True)["Item"]["p"] == p1
    assert table.get_item(Key={"p": p2}, ConsistentRead=True)["Item"]["p"] == p2
    # Wait for p1 (written in the same batch as p2, sharing h1/h2) to appear
    # in the index before checking p2's absence.
    assert_index_query(
        table,
        "idx_2h2r",
        [{"p": p1, "h1": h1_val, "h2": h2_val, "r1": "a", "r2": "b"}],
        KeyConditionExpression="h1 = :h1 AND h2 = :h2",
        ExpressionAttributeValues={":h1": h1_val, ":h2": h2_val},
    )
    results = full_scan(table, IndexName="idx_2h2r", ConsistentRead=False)
    assert not any(i.get("p") == p2 for i in results)


# BatchWriteItem delete requests remove items from a composite GSI, just
# like individual DeleteItem calls do.
def test_gsi_composite_batchwrite_delete(test_table_gsi_2h2r):
    table = test_table_gsi_2h2r
    h1_val, h2_val = random_string(), random_string()
    items = []
    for i in range(3):
        item = {
            "p": random_string(),
            "h1": h1_val,
            "h2": h2_val,
            "r1": f"r1_{i}",
            "r2": f"r2_{i}",
        }
        table.put_item(Item=item)
        items.append(item)
    assert_index_query(
        table,
        "idx_2h2r",
        items,
        KeyConditionExpression="h1 = :h1 AND h2 = :h2",
        ExpressionAttributeValues={":h1": h1_val, ":h2": h2_val},
    )
    to_keep, to_delete  = items[0], items[1:]
    with table.batch_writer() as batch:
        for i in to_delete:
            batch.delete_item(Key={"p": i["p"]})
    for i in to_delete:
        assert "Item" not in table.get_item(Key={"p": i["p"]}, ConsistentRead=True)
    assert_index_query(
        table,
        "idx_2h2r",
        [to_keep],
        KeyConditionExpression="h1 = :h1 AND h2 = :h2",
        ExpressionAttributeValues={":h1": h1_val, ":h2": h2_val},
    )

##############################################################################



# Test specifically Alternator for correct key reporting when base table keys
# are appended (or not) by the user as range keys.
@pytest.mark.parametrize("base_table_key_used", ["both", "hash_only", "range_only", "none"])
def test_gsi_composite_base_pk_ck_as_range(dynamodb, base_table_key_used):
    key_schema = []
    if base_table_key_used == "both":
        key_schema = [
            {"AttributeName": "p", "KeyType": "RANGE"},
            {"AttributeName": "c", "KeyType": "RANGE"},
        ]
    elif base_table_key_used == "hash_only":
        key_schema = [
            {"AttributeName": "p", "KeyType": "RANGE"},
        ]
    elif base_table_key_used == "range_only":
        key_schema = [
            {"AttributeName": "c", "KeyType": "RANGE"},
        ]
    elif base_table_key_used == "none":
        key_schema = []


    with new_test_table(
        dynamodb,
        KeySchema=[
            {"AttributeName": "p", "KeyType": "HASH"},
            {"AttributeName": "c", "KeyType": "RANGE"},
        ],
        AttributeDefinitions=[
            {"AttributeName": "p", "AttributeType": "S"},
            {"AttributeName": "c", "AttributeType": "S"},
            {"AttributeName": "a1", "AttributeType": "S"},
            {"AttributeName": "a2", "AttributeType": "S"},
            {"AttributeName": "a3", "AttributeType": "S"},
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "gsi",
                "KeySchema": [
                    {"AttributeName": "a1", "KeyType": "HASH"},
                    {"AttributeName": "a2", "KeyType": "RANGE"},
                    {"AttributeName": "a3", "KeyType": "RANGE"},
                    *key_schema
                ],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
    ) as table:
        desc = table.meta.client.describe_table(
            TableName=table.name
        )
        gsis = desc["Table"]["GlobalSecondaryIndexes"]
        gsi = [g for g in gsis if g["IndexName"] == "gsi"][0]
        assert gsi["KeySchema"] == [
            {"AttributeName": "a1", "KeyType": "HASH"},
            {"AttributeName": "a2", "KeyType": "RANGE"},
            {"AttributeName": "a3", "KeyType": "RANGE"},
            *key_schema
        ]
