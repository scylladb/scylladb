# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# Tests for the operators allowed in SearchVectors' SearchConditionExpression,
# compared with DynamoDB, which extended them on 2026-11-20 ("Advanced inline
# filtering for vector search"), see
# https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/VectorSearchFilterReference.html
#
# Range operators and BETWEEN on Number attributes, and IN, are also tested in
# test_vector.py (test_searchconditionexpression_extra_operators). On
# Alternator these tests enable alternator_vector_search_extra_operators, and
# the cases where Alternator differs from DynamoDB are marked xfail
# (SCYLLADB-6702).

import re
import pytest
from decimal import Decimal
from botocore.exceptions import ClientError

from .util import random_string, new_test_table, scylla_config_temporary, is_aws
from test.pylib.skip_types import skip_env
from .test_vector import (need_vector_search_in_botocore, vector_store_configured,
    wait_for_vector_index_active, wait_for_search_vectors)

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

# IN can be used on an INLINE_FILTER attribute of any of the three types
# allowed in a SearchSchema - S, N or B. Here we check B; IN on S and N
# attributes is checked in test_vector.py and in test_in_100_values below.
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
# test_inline_filter_number_big_decimal in test_vector.py).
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
