# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

#############################################################################
# Tests for flushing memtables into sstables, for finding the sstables which
# contain a key, and for the information about sstables which nodetool prints,
# with Scylla's REST API (which "nodetool flush", "nodetool getsstables",
# "nodetool sstableinfo" and "nodetool tablehistograms" use). So these tests
# are scylla_only.
#############################################################################

import random

import pytest
import requests
from test.pylib.sstable_files import is_data_file

from . import nodetool, rest_api
from .util import new_test_table

# Test that flushing - of all tables, of a keyspace, or of one table - writes
# the table's memtable into a new sstable.
# Translated from scylla-dtest's nodetool_additional_test.py::TestNodetool
# tests test_general_flush, test_keyspace_flush and test_keyspace_column_family_flush.
@pytest.mark.parametrize('scope', ['all', 'keyspace', 'table'])
def test_flush_writes_sstable(cql, test_keyspace, scylla_only, scope):
    with new_test_table(cql, test_keyspace, 'key int PRIMARY KEY, val text') as table:
        cql.execute(f"INSERT INTO {table} (key, val) VALUES (1, 'asdf')")
        assert rest_api.get_column_family_metric(cql, 'live_ss_table_count', table) == 0
        if scope == 'all':
            nodetool.flush_all(cql)
        elif scope == 'keyspace':
            nodetool.flush_keyspace(cql, test_keyspace)
        else:
            nodetool.flush(cql, table)
        assert rest_api.get_column_family_metric(cql, 'live_ss_table_count', table) == 1

# Test finding the sstables which contain a key, for keys of the types int,
# blob and text: The sstable which the key was flushed to is found, and no
# sstable is found for a key which wasn't written.
# Translated from scylla-dtest's nodetool_additional_test.py::TestNodetool::test_get_sstable.
@pytest.mark.parametrize('key_type,cql_key,key,missing_key', [
    ('int', '4', '4', '5'),
    ('blob', '0x39303138374b4d343830', '39303138374b4d343830', '39303138374b4d343831'),
    ('text', "'keytest'", 'keytest', 'keytest1')],
    ids=['int', 'blob', 'text'])
def test_sstables_by_key(cql, test_keyspace, scylla_only, key_type, cql_key, key, missing_key):
    with new_test_table(cql, test_keyspace, f'key {key_type} PRIMARY KEY, val text') as table:
        cql.execute(f"INSERT INTO {table} (key, val) VALUES ({cql_key}, 'abc')")
        nodetool.flush(cql, table)
        ks, cf = table.split('.')
        def sstables_by_key(key):
            response = requests.get(f'{nodetool.rest_api_url(cql)}/column_family/sstables/by_key/{ks}:{cf}', params={'key': key})
            response.raise_for_status()
            return response.json()
        [sstable] = sstables_by_key(key)
        assert f'/{ks}/{cf}-' in sstable and is_data_file(sstable)
        assert sstables_by_key(missing_key) == []

# Test the information about a flushed table's sstables (which "nodetool
# sstableinfo" prints): it names the keyspace and the table, and has the
# sstables' data size.
# Translated from scylla-dtest's nodetool_additional_test.py::TestNodetool::test_sstable_info,
# which, like this test, flushed all tables and only checked these.
def test_sstable_info(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'col1 int PRIMARY KEY, col2 text') as table:
        cql.execute(f"INSERT INTO {table} (col1, col2) VALUES (4, 'abc')")
        nodetool.flush_all(cql)
        ks, cf = table.split('.')
        response = requests.get(f'{nodetool.rest_api_url(cql)}/storage_service/sstable_info', params={'keyspace': ks, 'cf': cf})
        response.raise_for_status()
        [info] = response.json()
        assert info['keyspace'] == ks and info['table'] == cf
        assert info['sstables'] and all(sstable['data_size'] > 0 for sstable in info['sstables'])

# Test the histogram of the number of sstables read per read (the SSTables
# column of "nodetool tablehistograms"): With autocompaction disabled, rows
# written and rewritten in ten flushes (of all tables, as in the dtest) are
# in several sstables, which reads of many partitions, bypassing the cache,
# read. The histogram doesn't overflow, and some reads read more than one
# sstable.
# Translated from scylla-dtest's nodetool_additional_test.py::TestNodetool::test_sstables_in_tablehistograms,
# which checked that nodetool printed the histogram's minimum and maximum.
def test_sstables_per_read_histogram(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'key text PRIMARY KEY, c1 text, c2 text') as table, \
         nodetool.no_autocompaction_context(cql, table):
        ks, cf = table.split('.')
        insert = cql.prepare(f"INSERT INTO {table} (key, c1, c2) VALUES (?, 'value1', 'value2')")
        flushes, times, reads = 5, 100, 1000
        def write(keys):
            for k in keys:
                cql.execute(insert, [f'k{k}'])
            nodetool.flush_all(cql)
        for i in range(flushes):
            write(range(times * i + 1, times * (i + 1)))
        for _ in range(flushes):
            beg = random.randint(1, times * flushes)
            write(range(beg, beg + random.randint(1, times)))
        for _ in range(reads):
            keys = ', '.join(f"'k{random.randint(1, flushes * times)}'" for _ in range(100))
            cql.execute(f'SELECT * FROM {table} WHERE key IN ({keys}) BYPASS CACHE')
        histogram = rest_api.get_request(cql, f'column_family/metrics/sstables_per_read_histogram/{ks}:{cf}')
        offsets, buckets = histogram['bucket_offsets'], histogram['buckets']
        assert buckets[-1] == 0, 'Histogram overflows'
        nonzero = [i for i, b in enumerate(buckets) if b > 0]
        assert nonzero and offsets[nonzero[-1]] >= 2
