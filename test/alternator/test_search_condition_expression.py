# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# Tests for the operators allowed in SearchVectors' SearchConditionExpression,
# compared with DynamoDB, which extended them on 2026-11-20 ("Advanced inline
# filtering for vector search"), see
# https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/VectorSearchFilterReference.html
#
# On Alternator most of these tests enable
# alternator_vector_search_extra_operators. The cases where Alternator
# differs from DynamoDB (SCYLLADB-6702) are either marked xfail, or, where a
# test checks Alternator's current behavior until it changes, scylla_only.

import re
import pytest
from contextlib import contextmanager
from decimal import Decimal
from botocore.exceptions import ClientError

from .util import random_string, new_test_table, scylla_config_temporary, is_aws
from test.pylib.skip_types import skip_env
from .test_vector import (need_vector_search_in_botocore, all_tests_need_vector_search_in_botocore,
    needs_vector_store, table_vs, vector_store_configured, wait_for_vector_index_active,
    wait_for_search_vectors, Vector)

# Items in the shared table, by label. All share the HASH value, and 'none'
# has none of the INLINE_FILTER attributes.
ITEMS = {
    'n1':   {'n': Decimal('1'),   's': 'a', 'b': b'\x01'},
    'n2':   {'n': Decimal('2'),   's': 'b', 'b': b'\x02'},
    'n3':   {'n': Decimal('3'),   's': 'c'},
    'n0.3': {'n': Decimal('0.3')},
    'none': {},
}

# Enable alternator_vector_search_extra_operators (on Alternator only) for
# the tests which use the search fixture. It is module-scoped like that
# fixture, so the option stays enabled until the end of this module: a test
# which needs it disabled must disable it itself, as
# test_searchconditionexpression_only_eq does.
@pytest.fixture(scope='module')
def extra_operators(dynamodb):
    with scylla_config_temporary(dynamodb, 'alternator_vector_search_extra_operators', 'true', nop=is_aws(dynamodb)):
        yield

# A table whose vector index has HASH h and INLINE_FILTER attributes n (N),
# s (S) and b (B), filled with ITEMS. Yields a function
# search(expression, values, whole=False) returning the set of labels of the
# items matching the given SearchConditionExpression. Unless whole=True, the
# expression is ANDed with the condition on the HASH attribute, "h = :h".
@pytest.fixture(scope='module')
def search(dynamodb, need_vector_search_in_botocore, extra_operators):
    with new_test_table(dynamodb,
            KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
            AttributeDefinitions=[
                {'AttributeName': 'p', 'AttributeType': 'S'},
                {'AttributeName': 'h', 'AttributeType': 'S'},
                {'AttributeName': 'n', 'AttributeType': 'N'},
                {'AttributeName': 's', 'AttributeType': 'S'},
                {'AttributeName': 'b', 'AttributeType': 'B'},
            ],
            VectorIndexes=[{
                'IndexName': 'vind',
                'VectorAttribute': {'AttributeName': 'v'},
                'Dimensions': 3,
                'DistanceFunction': 'COSINE',
                'Projection': {'ProjectionType': 'KEYS_ONLY'},
                'SearchSchema': [
                    {'AttributeName': 'h', 'SearchSchemaElementType': 'HASH'},
                    {'AttributeName': 'n', 'SearchSchemaElementType': 'INLINE_FILTER'},
                    {'AttributeName': 's', 'SearchSchemaElementType': 'INLINE_FILTER'},
                    {'AttributeName': 'b', 'SearchSchemaElementType': 'INLINE_FILTER'},
                ],
            }]) as table:
        if not vector_store_configured(table):
            skip_env('Vector Store is not configured (run with --vs)')
        wait_for_vector_index_active(table, 'vind')
        client = table.meta.client
        h = random_string()
        label_of = {}
        for i, (label, attrs) in enumerate(ITEMS.items()):
            p = random_string()
            label_of[p] = label
            v = [Decimal(1), Decimal(i) / 10, Decimal(0)]
            table.put_item(Item={'p': p, 'h': h, 'v': v} | attrs)
        labels = lambda result: {label_of[r['Item']['p']] for r in result.get('SearchResults', [])}
        query = dict(TableName=table.name, IndexName='vind',
                     SearchVector=[Decimal(1), Decimal(0), Decimal(0)], TopK=len(ITEMS) + 5)
        wait_for_search_vectors(client,
            condition=lambda result: labels(result) == set(ITEMS),
            message='Timed out waiting for items to be indexed',
            SearchConditionExpression='h = :h', ExpressionAttributeValues={':h': h}, **query)

        def do_search(expression, values={}, whole=False):
            # Unless whole=True, the expression is ANDed with the HASH condition.
            # The value of :h is passed only if the expression uses it, and
            # ExpressionAttributeValues only if not empty, because DynamoDB
            # rejects unused or empty ExpressionAttributeValues.
            expr = expression if whole else f'h = :h AND ({expression})'
            values = ({':h': h} if re.search(r':h\b', expr) else {}) | values
            if values:
                query_values = dict(ExpressionAttributeValues=values)
            else:
                query_values = {}
            result = client.search_vectors(SearchConditionExpression=expr,
                **query_values, **query)
            return labels(result)
        yield do_search

def assert_rejected(search, expression, values={}, whole=False, match='ValidationException'):
    with pytest.raises(ClientError, match=match):
        search(expression, values, whole)

# A table with a vector index whose SearchSchema has a HASH attribute h and
# an INLINE_FILTER attribute x, both of type S. Used by the tests below that
# check which SearchConditionExpression operators are rejected, so that the
# attributes they filter on are valid and only the operator is wrong. These
# tests are scylla_only, so this fixture is too, to avoid creating the table
# on DynamoDB.
@pytest.fixture(scope="module")
def table_vs_filter(dynamodb, need_vector_search_in_botocore, scylla_only):
    with new_test_table(dynamodb,
            KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
            AttributeDefinitions=[
                {'AttributeName': 'p', 'AttributeType': 'S'},
                {'AttributeName': 'h', 'AttributeType': 'S'},
                {'AttributeName': 'x', 'AttributeType': 'S'},
            ],
            VectorIndexes=[{
                'IndexName': 'vind',
                'VectorAttribute': {'AttributeName': 'v'},
                'Dimensions': 3,
                'DistanceFunction': 'COSINE',
                'Projection': {'ProjectionType': 'KEYS_ONLY'},
                'SearchSchema': [
                    {'AttributeName': 'h', 'SearchSchemaElementType': 'HASH'},
                    {'AttributeName': 'x', 'SearchSchemaElementType': 'INLINE_FILTER'},
                ],
            }]) as table:
        if vector_store_configured(table):
            wait_for_vector_index_active(table, 'vind')
        yield table

# Since 2026-11-20 DynamoDB supports NOT, OR, <> and attribute_exists() on
# INLINE_FILTER attributes in a SearchConditionExpression, but Alternator
# doesn't implement them yet (SCYLLADB-6702). Until it does, this test checks
# that Alternator rejects them with a ValidationException, so that a change
# in this behavior - for example an operator being silently ignored, or
# causing an internal error - doesn't go unnoticed. Different code rejects
# <> and attribute_exists() with alternator_vector_search_extra_operators
# disabled and enabled, so we check both settings. The test is scylla_only
# because DynamoDB accepts these expressions, and should be removed when
# Alternator implements these operators.
@pytest.mark.parametrize('expression,values,error', [
    ('h = :h AND NOT x = :x', {':h': 'a', ':x': 'b'}, r'\bNOT\b'),
    ('h = :h AND (x = :x1 OR x = :x2)', {':h': 'a', ':x1': 'b', ':x2': 'c'}, r'\bOR\b'),
    ('h = :h AND x <> :x', {':h': 'a', ':x': 'b'}, '(?i:operator|comparator)'),
    ('h = :h AND attribute_exists(x)', {':h': 'a'}, '(?i:operator|comparator)'),
    ], ids=['NOT', 'OR', '<>', 'attribute_exists'])
@pytest.mark.parametrize('extra_operators_option', ['false', 'true'])
def test_searchconditionexpression_rejects_unsupported(dynamodb, table_vs_filter, scylla_only, extra_operators_option, expression, values, error):
    with scylla_config_temporary(dynamodb, 'alternator_vector_search_extra_operators', extra_operators_option):
        with pytest.raises(ClientError, match=f'ValidationException.*{error}'):
            table_vs_filter.meta.client.search_vectors(
                TableName=table_vs_filter.name, IndexName='vind',
                SearchVector=[0, 0, 1], TopK=1,
                SearchConditionExpression=expression,
                ExpressionAttributeValues=values,
            )

# Test that using a nested attribute path (e.g. "m.a", referring to nested
# attribute "a" of a top-level Map attribute "m") in a SearchConditionExpression
# pre-filter is rejected with a ValidationException. Only top-level attribute
# names are supported, and in any case a SearchSchema attribute m can't be a map.
# The nested path "m.a" in SearchConditionExpression is rejected outright,
# before even checking whether "m" is declared in SearchSchema - so it's
# rejected with a complaint about nested path, though table_vs's index has no
# SearchSchema at all.
def test_searchconditionexpression_rejects_nested_path(table_vs):
    with pytest.raises(ClientError, match='(?i)ValidationException.*nested'):
        table_vs.meta.client.search_vectors(
            TableName=table_vs.name, IndexName='vind',
            SearchVector=[0, 0, 1], TopK=1,
            SearchConditionExpression='m.a = :val',
            ExpressionAttributeValues={':val': 'foo'})

# A comparison in a SearchConditionExpression must have an attribute on one
# side and a constant on the other: neither two attributes nor two constants
# are allowed. This has nothing to do with which operator is used, so we check
# it here with "=", which both DynamoDB and Alternator allow by default.
def test_searchconditionexpression_comparison_exactly_one_attribute(table_vs):
    with pytest.raises(ClientError, match='ValidationException.*SearchConditionExpression'):
        table_vs.meta.client.search_vectors(
            TableName=table_vs.name, IndexName='vind',
            SearchVector=[0, 0, 1], TopK=1,
            SearchConditionExpression='p = c')
    with pytest.raises(ClientError, match='ValidationException.*SearchConditionExpression'):
        table_vs.meta.client.search_vectors(
            TableName=table_vs.name, IndexName='vind',
            SearchVector=[0, 0, 1], TopK=1,
            SearchConditionExpression=':a = :b',
            ExpressionAttributeValues={':a': 'x', ':b': 'y'})

# Our vector store can support the operators =, <, <=, >, >=, IN and BETWEEN
# for INLINE_FILTER, but only = for HASH filtering. Until 2026-11-20 the
# DynamoDB API allowed only = for both HASH and INLINE_FILTER, so Alternator
# enforces the same unless alternator_vector_search_extra_operators is
# enabled. This test checks that with this option disabled, Alternator
# accepts only =. It is scylla_only because DynamoDB now allows the other
# operators on INLINE_FILTER attributes.
def test_searchconditionexpression_only_eq(dynamodb, needs_vector_store, scylla_only):
    with scylla_config_temporary(dynamodb, 'alternator_vector_search_extra_operators', 'false'), \
            new_test_table(dynamodb,
            KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
            AttributeDefinitions=[
                {'AttributeName': 'p', 'AttributeType': 'S'},
                {'AttributeName': 'x', 'AttributeType': 'S'},
                {'AttributeName': 'y', 'AttributeType': 'N'},
            ],
            VectorIndexes=[{
                'IndexName': 'vind',
                'VectorAttribute': {'AttributeName': 'v'},
                'Dimensions': 3,
                'DistanceFunction': 'COSINE',
                'Projection': {'ProjectionType': 'ALL'},
                'SearchSchema': [
                    {'AttributeName': 'x', 'SearchSchemaElementType': 'HASH'},
                    {'AttributeName': 'y', 'SearchSchemaElementType': 'INLINE_FILTER'},
                ],
            }]) as table:
        wait_for_vector_index_active(table, 'vind')
        client = table.meta.client
        p = random_string()
        x = random_string()
        y = Decimal('5')
        table.put_item(Item={'p': p, 'v': [1, 0, 0], 'x': x, 'y': y})
        # Wait until the item is indexed, using an equality-only
        # SearchConditionExpression - proving that '=' works before we try the
        # disallowed comparison operators below.
        wait_for_search_vectors(client,
            condition=lambda result: result.get('SearchResults'),
            message='Timed out waiting for item to be indexed',
            TableName=table.name, IndexName='vind', SearchVector=[1, 0, 0], TopK=1,
            SearchConditionExpression='x = :x AND y = :y',
            ExpressionAttributeValues={':x': x, ':y': y})
        # 'x' is the HASH element. The DynamoDB API only allows "=" for it,
        # so "<" must be rejected with a ValidationException:
        with pytest.raises(ClientError, match='ValidationException.*comparator'):
            client.search_vectors(
                TableName=table.name, IndexName='vind',
                SearchVector=[1, 0, 0], TopK=1,
                SearchConditionExpression='x < :x',
                ExpressionAttributeValues={':x': x})
        for op in ['<', '<=', '>', '>=']:
            # 'y' is an INLINE_FILTER element. Alternator's vector store
            # engine could evaluate op for it, but with
            # alternator_vector_search_extra_operators disabled, Alternator
            # still rejects it.
            with pytest.raises(ClientError, match='ValidationException.*comparator'):
                client.search_vectors(
                    TableName=table.name, IndexName='vind',
                    SearchVector=[1, 0, 0], TopK=1,
                    SearchConditionExpression=f'x = :x AND y {op} :y',
                    ExpressionAttributeValues={':x': x, ':y': y})
        # Check that IN and BETWEEN are also rejected:
        with pytest.raises(ClientError, match='ValidationException.*(operator|comparator)'):
            client.search_vectors(
                TableName=table.name, IndexName='vind',
                SearchVector=[1, 0, 0], TopK=1,
                SearchConditionExpression='x = :x AND y IN (:y)',
                ExpressionAttributeValues={':x': x, ':y': y})
        with pytest.raises(ClientError, match='ValidationException.*(operator|comparator)'):
            client.search_vectors(
                TableName=table.name, IndexName='vind',
                SearchVector=[1, 0, 0], TopK=1,
                SearchConditionExpression='x = :x AND y BETWEEN :y1 AND :y2',
                ExpressionAttributeValues={':x': x, ':y1': Decimal('0'), ':y2': Decimal('10')})

# Alternator's alternator_vector_search_extra_operators configuration option
# lifts the equality-only restriction checked by the test above, and lets
# SearchConditionExpression use <, <=, >, >=, IN and BETWEEN on the vector
# index's INLINE_FILTER attributes.
# new_extra_operators_table() enables that option (on Alternator only) and
# creates a table whose vector index has a HASH attribute h and two
# INLINE_FILTER attributes: x (S) and n (N). It yields the table and a
# search(expression, values) function which runs the given
# SearchConditionExpression and returns the set of n values found.
@contextmanager
def new_extra_operators_table(dynamodb):
    with scylla_config_temporary(dynamodb, 'alternator_vector_search_extra_operators', 'true', nop=is_aws(dynamodb)), \
            new_test_table(dynamodb,
            KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
            AttributeDefinitions=[
                {'AttributeName': 'p', 'AttributeType': 'S'},
                {'AttributeName': 'h', 'AttributeType': 'S'},
                {'AttributeName': 'x', 'AttributeType': 'S'},
                {'AttributeName': 'n', 'AttributeType': 'N'}],
            VectorIndexes=[{
                'IndexName': 'vind',
                'VectorAttribute': {'AttributeName': 'v'},
                'Dimensions': 3,
                'DistanceFunction': 'COSINE',
                'Projection': {'ProjectionType': 'KEYS_ONLY'},
                'SearchSchema': [
                    {'AttributeName': 'h', 'SearchSchemaElementType': 'HASH'},
                    {'AttributeName': 'x', 'SearchSchemaElementType': 'INLINE_FILTER'},
                    {'AttributeName': 'n', 'SearchSchemaElementType': 'INLINE_FILTER'},
                ],
            }]) as table:
        wait_for_vector_index_active(table, 'vind')
        client = table.meta.client
        h = random_string()
        # The n=3 and n=4 items are the nearest to the query vector [0, 0, 1],
        # so a filter keeping only n=1 and n=2 can return them with TopK=2 only
        # if it is applied *before* the ANN search - which is what these
        # operators ask the vector store to do.
        for n, x, vec in [(1, 'a', [1, 0, 0]), (2, 'b', [0.9, 0, 0]),
                          (3, 'c', [0, 0, 1]), (4, 'd', [0, 0.1, 1])]:
            table.put_item(Item={'p': random_string(), 'h': h, 'x': x, 'n': n,
                                 'v': [Decimal(str(e)) for e in vec]})
        query_vector = [Decimal(0), Decimal(0), Decimal(1)]
        got_n = lambda result: {int(r['Item']['n']) for r in result.get('SearchResults', [])}
        # Wait for the items to be indexed, using an equality-only filter
        # which works regardless of this option.
        wait_for_search_vectors(client,
            condition=lambda result: got_n(result) == {1, 2, 3, 4},
            message='Timed out waiting for items to be indexed',
            TableName=table.name, IndexName='vind', SearchVector=query_vector, TopK=4,
            SearchConditionExpression='h = :h',
            ExpressionAttributeValues={':h': h})
        def search(expression, values):
            return got_n(client.search_vectors(TableName=table.name, IndexName='vind',
                SearchVector=query_vector, TopK=2,
                SearchConditionExpression=expression,
                ExpressionAttributeValues={':h': h} | values))
        yield table, search

# The operators DynamoDB supports on INLINE_FILTER attributes since
# 2026-11-20: range operators and BETWEEN on Number attributes, and IN on
# any type. See
# https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/VectorSearchFilterReference.html
# This test passes on both DynamoDB and Alternator with
# alternator_vector_search_extra_operators enabled, so enabling this option
# doesn't break DynamoDB-compatible requests.
# The SearchSchema's HASH attribute stays equality-only, because it
# partitions the vector index.
def test_searchconditionexpression_extra_operators(dynamodb, needs_vector_store):
    with new_extra_operators_table(dynamodb) as (table, search):
        for expression, values, expected in [
                ('h = :h AND n BETWEEN :lo AND :hi', {':lo': 1, ':hi': 2}, {1, 2}),
                ('h = :h AND x IN (:x1, :x2)', {':x1': 'a', ':x2': 'b'}, {1, 2}),
                ('h = :h AND n <= :n', {':n': 2}, {1, 2}),
                # n=3 and n=4 are the two items nearest to the query vector,
                # so a search with TopK=2 returns them even without a filter.
                # So these ranges keep just n=4, to check that they are
                # applied:
                ('h = :h AND n >= :n', {':n': 4}, {4}),
                ('h = :h AND n > :n', {':n': 3}, {4}),
                # the same, with the constant on the left-hand side. DynamoDB
                # accepts this too, although its documentation only shows
                # comparisons with the attribute on the left:
                ('h = :h AND :n < n', {':n': 3}, {4}),
                ]:
            assert search(expression, values) == expected, expression
        with pytest.raises(ClientError, match='ValidationException.*HASH'):
            search('h < :h', {})

# The operator use which remains an Alternator-only extension: DynamoDB
# allows range operators only on Number attributes, while Alternator also
# allows them on String attributes. This test also checks Alternator's own
# error messages for malformed comparisons.
def test_searchconditionexpression_extra_operators_scylla_only(dynamodb, needs_vector_store, scylla_only):
    with new_extra_operators_table(dynamodb) as (table, search):
        for expression, values, expected in [
                ('h = :h AND x < :x', {':x': 'c'}, {1, 2}),
                # the same, with the constant on the left-hand side:
                ('h = :h AND :x > x', {':x': 'c'}, {1, 2}),
                ]:
            assert search(expression, values) == expected, expression
        # A comparison must have an attribute on one side and a constant
        # on the other, IN's first operand must be the attribute rather
        # than a value, and BETWEEN's two bounds must both be constants:
        for expression, values, expected_error in [
                ('h = :h AND x < n', {}, 'must compare an attribute to a constant'),
                ('h = :h AND :x1 < :x2', {':x1': 'a', ':x2': 'b'},
                 'must compare an attribute to a constant'),
                ('h = :h AND :x IN (:x1, :x2)', {':x': 'a', ':x1': 'a', ':x2': 'b'},
                 'IN must have an attribute'),
                ('h = :h AND n BETWEEN :lo AND n', {':lo': 1},
                 'BETWEEN must have an attribute'),
                ('h = :h AND :lo BETWEEN n AND :hi', {':lo': 1, ':hi': 2},
                 'BETWEEN must have an attribute'),
                ]:
            with pytest.raises(ClientError, match=f'ValidationException.*{expected_error}'):
                search(expression, values)

# Test SearchConditionExpression pre-filter with a numeric sort key value that
# cannot be represented exactly as a 64-bit double.
# 2^53 + 1 = 9007199254740993 is the classic example: as a double it rounds to
# 9007199254740992 (= 2^53). If the pre-filter RHS were converted through double,
# the equality condition 'c = 9007199254740993' would silently become
# 'c = 9007199254740992', which matches the wrong item (c_drop) and the ANN
# search would return c_drop (the nearest vector) rather than c_keep.
# By keeping the value as a decimal string the comparison is exact.
# This test is scylla_only because DynamoDB now compares Number values in
# SearchConditionExpression as 64-bit doubles (documented since 2026-11-20),
# and returns c_drop here (see test_number_compared_as_double). Whether
# Alternator should do the same is open, see SCYLLADB-6702.
def test_inline_filter_number_big_decimal(dynamodb, needs_vector_store, scylla_only):
    with new_test_table(dynamodb,
            KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'},
                       {'AttributeName': 'c', 'KeyType': 'RANGE'}],
            AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'},
                                   {'AttributeName': 'c', 'AttributeType': 'N'}],
            VectorIndexes=[{
                'IndexName': 'vind',
                'VectorAttribute': {'AttributeName': 'v'},
                'Dimensions': 3,
                'DistanceFunction': 'COSINE',
                'Projection': {'ProjectionType': 'KEYS_ONLY'},
                'SearchSchema': [
                    {'AttributeName': 'p', 'SearchSchemaElementType': 'INLINE_FILTER'},
                    {'AttributeName': 'c', 'SearchSchemaElementType': 'INLINE_FILTER'},
                ],
            }]) as table:
        p = random_string()
        c_drop = Decimal('9007199254740992')  # 2^53, representable as double, nearest to query
        c_keep = Decimal('9007199254740993')  # 2^53+1, NOT representable as double (rounds to c_drop)
        table.put_item(Item={'p': p, 'c': c_drop, 'v': Vector([0, 0, 1])})  # nearest to query
        table.put_item(Item={'p': p, 'c': c_keep, 'v': Vector([1, 0, 0])})  # farther from query
        wait_for_vector_index_active(table, 'vind')
        client = table.meta.client
        # Pre-filter c = c_keep. If the value were converted through double it
        # would become c_drop's value (9007199254740992), and ANN would return
        # c_drop (the nearest item) instead of c_keep.
        result = wait_for_search_vectors(client,
            condition=lambda result: len(result.get('SearchResults', [])) == 1,
            message='Timed out waiting for exactly one result',
            TableName=table.name, IndexName='vind', SearchVector=[0, 0, 1], TopK=1,
            SearchConditionExpression='p = :p AND c = :c',
            ExpressionAttributeValues={':p': p, ':c': c_keep})
        assert result['SearchResults'][0]['Item']['c'] == c_keep

# IN can be used on an INLINE_FILTER attribute of any of the three types
# allowed in a SearchSchema - S, N or B. Here we check B; IN on S and N
# attributes is checked by test_searchconditionexpression_extra_operators and
# test_in_100_values.
def test_in_on_binary(search):
    assert search('b IN (:a, :b)', {':a': b'\x01', ':b': b'\x02'}) == {'n1', 'n2'}

# DynamoDB's documentation says that the list of IN may contain only values
# (":value" placeholders), not attribute names, so that a condition always
# compares an attribute with constants.
def test_in_attribute_in_list_rejected(search):
    assert_rejected(search, 'n IN (:a, n)', {':a': Decimal(1)})

# DynamoDB documents that "=", range operators, BETWEEN and IN never match
# an item which doesn't have the attribute at all - only "<>" and NOT do.
# Here we check the range operators and BETWEEN with a range that covers all
# the values in the table, so only the item without the attribute ('none')
# may be missing from the result.
def test_range_does_not_match_missing_attribute(search):
    all_n = {'n1', 'n2', 'n3', 'n0.3'}
    assert search('n > :v', {':v': Decimal(-100)}) == all_n
    assert search('n >= :v', {':v': Decimal(-100)}) == all_n
    assert search('n < :v', {':v': Decimal(100)}) == all_n
    assert search('n <= :v', {':v': Decimal(100)}) == all_n
    assert search('n BETWEEN :lo AND :hi', {':lo': Decimal(-100), ':hi': Decimal(100)}) == all_n

# BETWEEN includes both of its bounds, so with equal bounds it matches
# exactly one value, like "=". DynamoDB documents that such a BETWEEN is
# accepted.
def test_between_equal_bounds(search):
    assert search('n BETWEEN :v AND :v', {':v': Decimal(2)}) == {'n2'}

# DynamoDB rejects a BETWEEN whose lower bound is greater than its upper
# bound, instead of returning no results. Alternator currently accepts it.
@pytest.mark.xfail(reason='SCYLLADB-6702: Alternator accepts BETWEEN with reversed bounds')
def test_between_reversed_bounds_rejected(search):
    assert_rejected(search, 'n BETWEEN :lo AND :hi', {':lo': Decimal(3), ':hi': Decimal(1)})

# Both bounds of BETWEEN must have the type which the SearchSchema declares
# for the attribute (here N), like the value in any other comparison. A bound
# of a different type is rejected.
def test_between_mismatched_types_rejected(search):
    assert_rejected(search, 'n BETWEEN :lo AND :hi', {':lo': Decimal(1), ':hi': 'x'})

# DynamoDB limits the list of IN to 100 values. Here we check that 100
# values are accepted, and in the next test that 101 values are rejected.
# Alternator currently has no such limit.
def test_in_100_values(search):
    values = {f':v{i}': Decimal(i) for i in range(100)}
    assert search(f'n IN ({", ".join(values)})', values) == {'n1', 'n2', 'n3'}

@pytest.mark.xfail(reason='SCYLLADB-6702: Alternator has no limit on IN values')
def test_in_101_values_rejected(search):
    values = {f':v{i}': Decimal(i) for i in range(101)}
    assert_rejected(search, f'n IN ({", ".join(values)})', values)

# DynamoDB allows range operators and BETWEEN only on Number attributes, and
# rejects them on String and Binary attributes - even though such attributes
# do have an order, which Query's KeyConditionExpression uses, for example.
# Alternator currently accepts them.
@pytest.mark.xfail(reason='SCYLLADB-6702: Alternator accepts range operators on S and B')
def test_range_on_string_and_binary_rejected(search):
    for op in ['<', '<=', '>', '>=']:
        assert_rejected(search, f's {op} :v', {':v': 'b'})
        assert_rejected(search, f'b {op} :v', {':v': b'\x01'})
    assert_rejected(search, 's BETWEEN :lo AND :hi', {':lo': 'a', ':hi': 'b'})
    assert_rejected(search, 'b BETWEEN :lo AND :hi', {':lo': b'\x01', ':hi': b'\x02'})

# Of the functions allowed in other DynamoDB expressions, DynamoDB allows
# only attribute_exists() and attribute_not_exists() in a
# SearchConditionExpression. Others, such as begins_with(), contains(),
# size() and attribute_type(), remain rejected.
def test_other_functions_rejected(search):
    assert_rejected(search, 'begins_with(s, :v)', {':v': 'a'})
    assert_rejected(search, 'contains(s, :v)', {':v': 'a'})
    assert_rejected(search, 'size(s) > :v', {':v': Decimal(0)})
    assert_rejected(search, 'attribute_type(s, :t)', {':t': 'S'})

# The error expected when a request breaks one of the rules for the HASH
# attribute. DynamoDB's error message says that the HASH attribute must use
# "=", so on DynamoDB we check it, to be sure that the request is rejected
# because of the rule being tested, and not, say, because the "=" condition
# on the HASH attribute is missing (see test_hash_condition_required).
# Alternator's error messages for these rules differ, so on Alternator we
# only check that the request is rejected.
def hash_error(dynamodb):
    if is_aws(dynamodb):
        return 'ValidationException.*must use = on the HASH attribute'
    return 'ValidationException'

# The SearchSchema's HASH attribute partitions the vector index, so - like
# the partition key in a Query - a search must specify exactly one value for
# it. So the only condition allowed on it is "=" at the top level of the
# expression: not "<", "<>", IN (even with one value), BETWEEN, a function,
# or a condition inside NOT or OR.
def test_hash_only_equality(dynamodb, search):
    for expression, values in [
            ('h < :x', {':x': 'a'}),
            ('h <> :x', {':x': 'a'}),
            ('h IN (:h)', {}),
            ('h BETWEEN :x AND :y', {':x': 'a', ':y': 'z'}),
            ('attribute_exists(h)', {}),
            ('NOT h = :h', {}),
            ('h = :h OR n = :v', {':v': Decimal(1)}),
            ]:
        assert_rejected(search, expression, values, whole=True, match=hash_error(dynamodb))

# A SearchConditionExpression on an index with a HASH attribute must have a
# condition on it - a condition on an INLINE_FILTER attribute alone is
# rejected, just like a search without any SearchConditionExpression (see
# test_searchvectors_hash_filter in test_vector.py).
def test_hash_condition_required(search):
    assert_rejected(search, 'n = :v', {':v': Decimal(1)}, whole=True)

# DynamoDB requires exactly one condition on the HASH attribute, so even two
# "=" conditions on it are rejected. Alternator currently accepts them.
@pytest.mark.xfail(reason='SCYLLADB-6702: Alternator accepts several conditions on the HASH attribute')
def test_hash_exactly_one_condition(search):
    assert_rejected(search, 'h = :h AND h = :h2', {':h2': 'other'}, whole=True)

# The HASH condition must be at the top level of the expression, but
# parentheses around it, or around an AND group which contains it, don't
# change that, so DynamoDB accepts them.
def test_hash_in_parentheses(search):
    assert search('(h = :h AND n = :v)', {':v': Decimal(1)}, whole=True) == {'n1'}
    assert search('(h = :h) AND n = :v', {':v': Decimal(1)}, whole=True) == {'n1'}

# The rules for the HASH attribute, which test_hash_only_equality checks for
# a String HASH attribute, apply to Number and Binary HASH attributes too.
@pytest.mark.parametrize('attribute_type', ['N', 'B'])
def test_hash_only_equality_number_and_binary(dynamodb, need_vector_search_in_botocore, extra_operators, attribute_type):
    h1, h2 = (Decimal(1), Decimal(2)) if attribute_type == 'N' else (b'\x01', b'\x02')
    with new_test_table(dynamodb,
            KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
            AttributeDefinitions=[
                {'AttributeName': 'p', 'AttributeType': 'S'},
                {'AttributeName': 'h', 'AttributeType': attribute_type},
            ],
            VectorIndexes=[{
                'IndexName': 'vind',
                'VectorAttribute': {'AttributeName': 'v'},
                'Dimensions': 3,
                'DistanceFunction': 'COSINE',
                'Projection': {'ProjectionType': 'KEYS_ONLY'},
                'SearchSchema': [{'AttributeName': 'h', 'SearchSchemaElementType': 'HASH'}],
            }]) as table:
        if not vector_store_configured(table):
            skip_env('Vector Store is not configured (run with --vs)')
        wait_for_vector_index_active(table, 'vind')
        client = table.meta.client
        def search(expression, values):
            return client.search_vectors(TableName=table.name, IndexName='vind',
                SearchVector=[1, 0, 0], TopK=1, SearchConditionExpression=expression,
                ExpressionAttributeValues=values)
        # "=" is allowed. On DynamoDB, searches may still fail for a short
        # while after the index became ACTIVE, so retry this first one:
        wait_for_search_vectors(client, condition=lambda result: True,
            message='Timed out waiting for a search with "=" to succeed',
            TableName=table.name, IndexName='vind', SearchVector=[1, 0, 0], TopK=1,
            SearchConditionExpression='h = :h1', ExpressionAttributeValues={':h1': h1})
        for expression in ['h < :h1', 'h <> :h1', 'h IN (:h1, :h2)',
                           'h BETWEEN :h1 AND :h2', 'NOT h = :h1']:
            values = {':h1': h1, ':h2': h2} if ':h2' in expression else {':h1': h1}
            with pytest.raises(ClientError, match=hash_error(dynamodb)):
                search(expression, values)

# DynamoDB documents that Number values in a SearchConditionExpression are
# compared as 64-bit floats. 0.29999999999999999 and 0.3 are the same
# double, so a strict ">" does not match n=0.3, while an exact decimal
# comparison would. Alternator compares exactly (see
# test_inline_filter_number_big_decimal).
@pytest.mark.xfail(reason='SCYLLADB-6702: Alternator compares Number values exactly')
def test_number_compared_as_double(search):
    assert 'n0.3' not in search('n > :v', {':v': Decimal('0.29999999999999999')})
    assert 'n0.3' in search('n >= :v', {':v': Decimal('0.30000000000000001')})

# The tests below are for operators which DynamoDB supports on INLINE_FILTER
# attributes since 2026-11-20, but Alternator doesn't implement yet.

# "<>" can be used on an INLINE_FILTER attribute of any type. Unlike "=",
# it also matches an item which doesn't have the attribute at all ('none').
@pytest.mark.xfail(reason='SCYLLADB-6702: Alternator does not support <>')
def test_not_equal(search):
    assert search('n <> :v', {':v': Decimal(1)}) == {'n2', 'n3', 'n0.3', 'none'}
    assert search('s <> :v', {':v': 'a'}) == {'n2', 'n3', 'n0.3', 'none'}
    assert search('b <> :v', {':v': b'\x01'}) == {'n2', 'n3', 'n0.3', 'none'}

# OR can combine conditions on INLINE_FILTER attributes (but not a condition
# on the HASH attribute, see test_hash_only_equality). The HASH condition is
# ANDed with the OR group, as search() puts it in parentheses.
@pytest.mark.xfail(reason='SCYLLADB-6702: Alternator does not support OR')
def test_or(search):
    assert search('n = :a OR s = :b', {':a': Decimal(1), ':b': 'c'}) == {'n1', 'n3'}

# NOT negates a condition on an INLINE_FILTER attribute. Since "=" doesn't
# match an item without the attribute, its negation does match it ('none').
@pytest.mark.xfail(reason='SCYLLADB-6702: Alternator does not support NOT')
def test_not(search):
    assert search('NOT n = :v', {':v': Decimal(1)}) == {'n2', 'n3', 'n0.3', 'none'}

# attribute_exists() and attribute_not_exists() are the only functions
# allowed in a SearchConditionExpression, and check whether an item has the
# given INLINE_FILTER attribute.
@pytest.mark.xfail(reason='SCYLLADB-6702: Alternator does not support attribute_exists')
def test_attribute_exists(search):
    assert search('attribute_exists(n)') == {'n1', 'n2', 'n3', 'n0.3'}
    assert search('attribute_not_exists(s)') == {'n0.3', 'none'}
