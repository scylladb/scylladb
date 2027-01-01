# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

#############################################################################
# Tests for loading sstables which were copied into a table's "upload"
# directory, with the REST API request which "nodetool refresh" uses. These
# tests are scylla_only, because they use Scylla's REST API and write files
# in Scylla's data directory.
#############################################################################

import os
import re
import shutil
from contextlib import nullcontext

import pytest
import requests
from cassandra import ReadFailure

from test.pylib.skip_types import skip_env
from test.pylib.sstable_files import is_data_file

from . import nodetool
from .test_snapshot import restore_with_refresh, save_snapshot, snapshot_tables, table_dir
from .util import config_value_context, new_test_keyspace, new_test_table, new_type, unique_name

# Test that loading sstables from the upload directory fails, with an error
# message which explains why, when the directory isn't writable, when the
# sstables in it aren't readable, and when it has a symbolic link.
# Translated from scylla-dtest's nodetool_additional_test.py::TestNodetool::test_nodetool_refresh_with_wrong_upload_modes.
def test_refresh_bad_upload_directory(cql, test_keyspace, scylla_data_dir, scylla_only):
    if os.geteuid() == 0:
        skip_env('File permissions do not apply to root')
    with new_test_table(cql, test_keyspace, 'key int PRIMARY KEY, val text') as table:
        cql.execute(f"INSERT INTO {table} (key, val) VALUES (1, 'asdf')")
        nodetool.flush(cql, table)
        # Copy the table's sstables into its upload directory
        directory = table_dir(cql, scylla_data_dir, table)
        upload_dir = os.path.join(directory, 'upload')
        for f in os.listdir(directory):
            if os.path.isfile(os.path.join(directory, f)):
                shutil.copy(os.path.join(directory, f), upload_dir)
        ks, cf = table.split('.')
        def refresh_error():
            response = requests.post(f'{nodetool.rest_api_url(cql)}/storage_service/sstables/{ks}', params={'cf': cf})
            assert not response.ok
            return response.json()['message']
        # Check loading from an upload directory which isn't writable
        os.chmod(upload_dir, 0o555)
        try:
            assert re.search(r'Directory cannot be accessed .* write', refresh_error())
        finally:
            os.chmod(upload_dir, 0o755)
        # Check loading sstables which aren't readable
        files = [os.path.join(upload_dir, f) for f in os.listdir(upload_dir)]
        for f in files:
            os.chmod(f, 0o044)
        try:
            assert re.search(r'File cannot be accessed for read|open failed: Permission denied', refresh_error())
        finally:
            for f in files:
                os.chmod(f, 0o644)
        # Check loading from an upload directory which has a symbolic link
        symlink = os.path.join(upload_dir, 'test_symlink')
        os.symlink('broken', symlink)
        try:
            assert 'Must be either a regular file or a directory' in refresh_error()
        finally:
            os.remove(symlink)

# Write rows 0-3 to a table with the given compaction strategy, each in its
# own sstable, take a snapshot, write rows 4-7, change the table's compaction
# strategy to IncrementalCompactionStrategy, and load the snapshot's sstables
# back into the table: The table should have both the snapshot's rows and
# the newer rows. If truncate is true, the table is truncated after the
# snapshot, so the snapshot's rows can only come back by loading its
# sstables. If it is false, the table's autocompaction is disabled, so the
# table still has the snapshot's sstables - with the same names - when they
# are loaded back.
def check_refresh_snapshot_into_ics_table(cql, keyspace, scylla_data_dir, temp_workdir, strategy, truncate):
    with new_test_table(cql, keyspace, 'key int PRIMARY KEY, val text', f"WITH compaction = {{'class': '{strategy}'}}") as table, \
         (nullcontext() if truncate else nodetool.no_autocompaction_context(cql, table)):
        def write(keys):
            for key in keys:
                cql.execute(f"INSERT INTO {table} (key, val) VALUES ({key}, 'value{key}')")
                nodetool.flush(cql, table)
        write(range(4))
        tag = unique_name()
        snapshot_tables(cql, [table], tag)
        try:
            saved = save_snapshot(cql, scylla_data_dir, table, tag, temp_workdir)
        finally:
            nodetool.del_snapshot(cql, tag)
        if truncate:
            cql.execute(f'TRUNCATE {table}')
        write(range(4, 8))
        cql.execute(f"ALTER TABLE {table} WITH compaction = {{'class': 'IncrementalCompactionStrategy'}}")
        if not truncate:
            # Check that the snapshot's sstables have the same names as some
            # of the table's sstables
            def data_files(directory):
                return {f for f in os.listdir(directory) if is_data_file(f)}
            assert data_files(saved) and data_files(saved) <= data_files(table_dir(cql, scylla_data_dir, table))
        restore_with_refresh(cql, scylla_data_dir, saved, table)
        assert sorted(cql.execute(f'SELECT * FROM {table}')) == [(key, f'value{key}') for key in range(8)]

# Test loading the sstables of a snapshot back into the same table, after
# it was truncated, more data was written to it and its compaction strategy
# was changed to IncrementalCompactionStrategy. The tests of refresh into an
# ICS table run both with and without tablets, as the dtests did (in
# different CI jobs): with tablets, refresh streams the sstables into the
# table (load-and-stream), and without tablets, it loads them as they are.
# Translated from scylla-dtest's ics_compaction_test.py::TestIcsCompaction::test_strategy_to_ics_snapshot_refresh,
# which wrote the data with cassandra-stress, in sstables of 1 to 4 MB.
@pytest.mark.parametrize('test_keyspace', ['tablets', 'vnodes'], indirect=True)
@pytest.mark.parametrize('strategy', ['SizeTieredCompactionStrategy', 'LeveledCompactionStrategy',
                                      'TimeWindowCompactionStrategy', 'IncrementalCompactionStrategy'])
def test_refresh_snapshot_into_ics_table(cql, test_keyspace, scylla_data_dir, temp_workdir, scylla_only, strategy):
    check_refresh_snapshot_into_ics_table(cql, test_keyspace, scylla_data_dir, temp_workdir, strategy, truncate=True)

# Like test_refresh_snapshot_into_ics_table, for an ICS table, without
# truncating it after the snapshot, so the snapshot's sstables are loaded
# while the table still has the same sstables, with the same names. As the
# table still has the snapshot's rows too, this test checks that loading
# sstables whose names collide with the table's own works and loses
# nothing - not that the loaded sstables are used.
# Translated from scylla-dtest's ics_compaction_test.py::TestIcsCompaction::test_ics_sstables_refresh_with_collisions,
# which wrote the data with cassandra-stress, in sstables of 2 MB.
@pytest.mark.parametrize('test_keyspace', ['tablets', 'vnodes'], indirect=True)
def test_refresh_snapshot_into_ics_table_without_truncate(cql, test_keyspace, scylla_data_dir, temp_workdir, scylla_only):
    check_refresh_snapshot_into_ics_table(cql, test_keyspace, scylla_data_dir, temp_workdir, 'IncrementalCompactionStrategy', truncate=False)

# Reproduces SCYLLADB-7967.
# Test loading sstables into a table of another keyspace, when the table uses
# user-defined types. Each keyspace has its own types, with the same names and
# fields, and the sstables have the types' full names, including the name of
# the first keyspace. This should not matter. The types are used in many ways:
# not frozen, frozen, inside collections, tuples, vectors and other types, in a
# static column and in a clustering key.
@pytest.mark.parametrize('tablets', ['true', 'false'])
def test_refresh_user_defined_types_from_another_keyspace(cql, this_dc, scylla_data_dir, temp_workdir, scylla_only, tablets):
    opts = f"WITH replication = {{'class': 'NetworkTopologyStrategy', '{this_dc}': 1}} AND tablets = {{'enabled': {tablets}}}"
    inner, outer = unique_name(), unique_name()
    def new_types_and_table(keyspace):
        schema = f"""p int, c frozen<{inner}>, s {inner} static, u {outer}, f frozen<{outer}>, l list<frozen<{inner}>>,
                     m map<frozen<{inner}>, int>, t tuple<int, frozen<{inner}>>, v vector<frozen<{inner}>, 1>,
                     PRIMARY KEY (p, c)"""
        return new_type(cql, keyspace, '(a int, b text)', inner), \
            new_type(cql, keyspace, f'(x int, y frozen<{inner}>, z frozen<set<frozen<{inner}>>>)', outer), \
            new_test_table(cql, keyspace, schema)
    with new_test_keyspace(cql, opts) as ks1, new_test_keyspace(cql, opts) as ks2:
        type1, type2, table1 = new_types_and_table(ks1)
        type3, type4, table2 = new_types_and_table(ks2)
        with type1, type2, table1 as source, type3, type4, table2 as target:
            i = "{a: 1, b: 'x'}"
            o = f'{{x: 2, y: {i}, z: {{{i}}}}}'
            cql.execute(f'INSERT INTO {source} (p, c, s, u, f, l, m, t, v) VALUES (1, {i}, {i}, {o}, {o}, [{i}], {{{i}: 3}}, (4, {i}), [{i}])')
            nodetool.flush(cql, source)
            tag = unique_name()
            snapshot_tables(cql, [source], tag)
            try:
                saved = save_snapshot(cql, scylla_data_dir, source, tag, temp_workdir)
            finally:
                nodetool.del_snapshot(cql, tag)
            restore_with_refresh(cql, scylla_data_dir, saved, target)
            def read(table):
                # The driver has a different Python class for each type.
                return [str(row).replace(table.split('.')[0], '') for row in cql.execute(f'SELECT * FROM {table}')]
            assert read(target) == read(source) != []

# In the previous test the type had the same fields in both keyspaces. Check
# that if the fields are of different types, the values are not read as if they
# were of the new type. With vnodes, the sstables are loaded and then reading
# them fails. With tablets, loading them already needs to read them, so it fails.
@pytest.mark.parametrize('tablets', ['true', 'false'])
def test_refresh_incompatible_user_defined_type_from_another_keyspace(cql, this_dc, scylla_data_dir, temp_workdir, scylla_only, tablets):
    opts = f"WITH replication = {{'class': 'NetworkTopologyStrategy', '{this_dc}': 1}} AND tablets = {{'enabled': {tablets}}}"
    name = unique_name()
    with new_test_keyspace(cql, opts) as ks1, new_test_keyspace(cql, opts) as ks2:
        with new_type(cql, ks1, '(a int)', name), new_type(cql, ks2, '(a text)', name), \
                new_test_table(cql, ks1, f'p int PRIMARY KEY, u frozen<{name}>') as source, \
                new_test_table(cql, ks2, f'p int PRIMARY KEY, u frozen<{name}>') as target:
            cql.execute(f'INSERT INTO {source} (p, u) VALUES (1, {{a: 2}})')
            nodetool.flush(cql, source)
            tag = unique_name()
            snapshot_tables(cql, [source], tag)
            try:
                saved = save_snapshot(cql, scylla_data_dir, source, tag, temp_workdir)
            finally:
                nodetool.del_snapshot(cql, tag)
            # In debug and dev builds, the default is to crash on this error.
            with config_value_context(cql, 'abort_on_malformed_sstable_error', 'false'):
                if tablets == 'true':
                    with pytest.raises(AssertionError, match='does not match schema'):
                        restore_with_refresh(cql, scylla_data_dir, saved, target)
                else:
                    restore_with_refresh(cql, scylla_data_dir, saved, target)
                    with pytest.raises(ReadFailure):
                        cql.execute(f'SELECT * FROM {target}')
