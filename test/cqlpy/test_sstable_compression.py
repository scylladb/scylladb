# -*- coding: utf-8 -*-
# Copyright 2023-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

#############################################################################
# Tests for configuration of compressed sstables
#############################################################################

import glob
import os
import random
import pytest
from . import nodetool
from .util import new_test_table, new_materialized_view, is_scylla, config_value_context
from cassandra.protocol import ConfigurationException, SyntaxException

# In older Cassandra and Scylla, the name of the compression algorithm was
# given as a "sstable_compression" attribute, but newer Cassandra switched
# to "class". Check that we support this new name class.
# Reproduces #8948.
@pytest.mark.xfail(reason="#8948")
def test_compression_class(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int primary key, v int", "with compression = { 'class': 'LZ4Compressor' }") as table:
        pass

# In the following tests, we use the older "sstable_compression" option name
# on Scylla (instead of the new "class") so we can have passing tests despite
# #8948. Current Cassandra no longer supports the old name, so we use "class"
# on Cassandra. When Scylla supports "class", we should always use it.
def sstable_compression(cql):
    return 'sstable_compression' if is_scylla(cql) else 'class'

@pytest.fixture(scope="module")
def table_lz4(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int primary key, v int", "with compression = { '" + sstable_compression(cql) + "': 'LZ4Compressor' }") as table:
        yield table

# Test that if we have a table with lz4 compression, it has the expected
# compression "class" in its schema table. Note that even if the older
# "sstable_compression" attribute was used to set the compression class,
# when reading the schema we should see "class".
# Reproduces #8948.
@pytest.mark.xfail(reason="#8948")
def test_read_compression_class(cql, table_lz4):
    [ks, cf] = table_lz4.split('.')
    opts = cql.execute(f"SELECT compression FROM system_schema.tables WHERE keyspace_name='{ks}' AND table_name='{cf}'").one().compression
    assert 'class' in opts
    assert opts['class'] == 'org.apache.cassandra.io.compress.LZ4Compressor'

# When creating a compressed table without specifying chunk_length_in_kb
# explicitly, some default value is nevertheless used, and its value should
# be readable from the schema.
# Reproduces #6442.
@pytest.mark.xfail(reason="#6442")
def test_read_chunk_length(cql, table_lz4):
    [ks, cf] = table_lz4.split('.')
    opts = cql.execute(f"SELECT compression FROM system_schema.tables WHERE keyspace_name='{ks}' AND table_name='{cf}'").one().compression
    assert 'chunk_length_in_kb' in opts

# Both Cassandra and Scylla only allow chunk_length_in_kb to be set a power
# of two.
def test_chunk_length_must_be_power_of_two(cql, test_keyspace):
    with pytest.raises(ConfigurationException, match='power of 2'):
        with new_test_table(cql, test_keyspace, "p int primary key, v int", "with compression = { '" + sstable_compression(cql) + "': 'LZ4Compressor', 'chunk_length_in_kb': 100 }") as table:
            pass

# chunk_length_in_kb cannot be zero, negative, null, or non-integer.
# Surprisingly, Scylla allows floating-point numbers (and truncates them).
# It shouldn't, and Cassandra doesn't, so this case is "xfail" below.
@pytest.mark.parametrize("garbage", ["0", "-1", "null", "'dog'",
        pytest.param("1.1", marks=pytest.mark.xfail(reason='Scylla truncates float chunk length'))])
def test_chunk_length_invalid(cql, test_keyspace, garbage):
    # The error should usually be ConfigurationException, but strangely
    # Cassandra throws a SyntaxException in the "null" case.
    with pytest.raises((ConfigurationException, SyntaxException), match='chunk_length_in_kb'):
        with new_test_table(cql, test_keyspace, "p int primary key, v int", "with compression = { '" + sstable_compression(cql) + "': 'LZ4Compressor', 'chunk_length_in_kb': " + garbage + " }") as table:
            pass

# If a user is allowed to specify a huge number for chunk_length_in_kb, it can
# result in unbounded allocations and potentially crashing Scylla. Therefore,
# there ought to be some limit for the configured chunk length. Let's check it
# by trying a ridiculously large value, which shouldn't be legal.
# This test fails on Cassandra, which doesn't have protection against huge
# chunk sizes, so the test is marked a "cassandra_bug".
# Reproduces #9933.
def test_huge_chunk_length(cql, test_keyspace, cassandra_bug):
    with pytest.raises(ConfigurationException, match='chunk_length_in_kb'):
        with new_test_table(cql, test_keyspace, "p int primary key, v int", "with compression = { '" + sstable_compression(cql) + "': 'LZ4Compressor', 'chunk_length_in_kb': 1048576 }") as table:
            # At this point, the test already failed, as we expected the table
            # creation to have failed with ConfigurationException. But if we
            # reached here, let's really demonstrate the bug - write
            # something and flush it, to have sstable compression actually
            # be used.
            cql.execute(f'INSERT INTO {table} (p, v) VALUES (1, 2)')
            nodetool.flush(cql, table)
    # Also check the same for ALTER TABLE
    with new_test_table(cql, test_keyspace, "p int primary key, v int") as table:
        with pytest.raises(ConfigurationException, match='chunk_length_in_kb'):
            cql.execute("ALTER TABLE " + table + " with compression = { '" + sstable_compression(cql) + "': 'LZ4Compressor', 'chunk_length_in_kb': 1048576 }")

# Check that whatever is currently the default sstable compression algorithm
# (for a long time it was LZ4Compressor but issue #26610 changed it to
# LZ4WithDictsCompressor), the base table and all its auxiliary tables -
# materialized view, secondary index and CDC log table - should use the same
# compression. We don't care if this happens because all these tables use
# the same default - or alternatively because the auxiliary tables "inherit"
# the configuration of the base table (#20388). Both are fine for this test.
#
# If the test runs on Cassandra, only the materialized view part of the test
# is done - the CDC and secondary index implementation on Cassandra is
# different and does not have an ordinary table backing it.
# Reproduces issue #26914
def test_aux_tables_compression_parity(cql, test_keyspace):
    extra = "with cdc = {'enabled': true}" if is_scylla(cql) else ""
    with new_test_table(cql, test_keyspace, "p int primary key, v int", extra) as table:
        with new_materialized_view(cql, table, '*', 'v, p', 'v is not null and p is not null') as mv:
            cql.execute(f'CREATE INDEX ON {table}(v)')
            # base table's compression setting:
            ks, cf = table.split('.')
            r = list(cql.execute(f"SELECT compression FROM system_schema.tables WHERE  keyspace_name='{ks}' and table_name='{cf}'"))
            assert len(r) == 1
            base_compression = r[0].compression
            # view table's compression setting:
            _, view = mv.split('.')
            r = list(cql.execute(f"SELECT compression FROM system_schema.views WHERE  keyspace_name='{ks}' and view_name='{view}'"))
            assert len(r) == 1
            view_compression = r[0].compression
            if extra: # Scylla-only part
                # secondary index's backing view's compression setting:
                r = list(cql.execute(f"SELECT compression FROM system_schema.views WHERE  keyspace_name='{ks}' and view_name='{cf}_v_idx_index'"))
                assert len(r) == 1
                index_compression = r[0].compression
                assert view_compression == index_compression
                # CDC log table's compression setting:
                r = list(cql.execute(f"SELECT compression FROM system_schema.tables WHERE  keyspace_name='{ks}' and table_name='{cf}_scylla_cdc_log'"))
                assert len(r) == 1
                cdc_compression = r[0].compression
                assert view_compression == cdc_compression
            assert base_compression == view_compression

# Return whether the schema of the given table says its sstables are
# compressed. Cassandra and Scylla describe an uncompressed table differently:
# Cassandra stores {'enabled': 'false'}, while Scylla stores no compressor
# class. A compressed table names its compressor class, as "class" in
# Cassandra and as "sstable_compression" in Scylla (#8948).
def is_compressed(cql, table):
    ks, cf = table.split('.')
    opts = cql.execute(f"SELECT compression FROM system_schema.tables WHERE keyspace_name='{ks}' AND table_name='{cf}'").one().compression
    if opts.get('enabled', 'true') == 'false':
        return False
    return bool(opts.get('class') or opts.get('sstable_compression'))

# Test that "WITH compression = {}" disables compression - it doesn't mean
# "use the default compression" - in both CREATE TABLE and ALTER TABLE.
# Scylla documents this as the way to disable compression, and Cassandra
# treats it like its documented {'enabled': 'false'}. cassandra-stress, for
# example, creates its tables with "compression = {}", so they are not
# compressed. So that the check that {} isn't compressed can't pass just
# because is_compressed() fails to recognize compression, the test first
# checks that is_compressed() is true for a table with the default
# compression and for one with explicit LZ4 compression.
def test_empty_compression_disables_compression(cql, test_keyspace, table_lz4):
    # Check that a table with explicit LZ4 compression is compressed.
    assert is_compressed(cql, table_lz4)
    with new_test_table(cql, test_keyspace, "p int primary key, v int") as table:
        # Check that a table with the default compression is compressed.
        assert is_compressed(cql, table)
        # Check that ALTER TABLE with compression = {} disables compression.
        cql.execute(f"ALTER TABLE {table} WITH compression = {{}}")
        assert not is_compressed(cql, table)
    with new_test_table(cql, test_keyspace, "p int primary key, v int", "with compression = {}") as table:
        # Check that a table created with compression = {} isn't compressed.
        assert not is_compressed(cql, table)

# A chunk that doesn't compress to at most 1/min_compress_ratio of its size is stored raw.
# Only `mu` sstables have raw chunks; bit 0 of Scylla.db's incompatible features marks them.
def test_min_compress_ratio(cql, test_keyspace, scylla_only, scylla_data_dir):
    with config_value_context(cql, 'sstable_format', 'mu'), \
            new_test_table(cql, test_keyspace, "p int primary key, v blob",
                           f"with compression = {{ '{sstable_compression(cql)}': 'LZ4Compressor', 'min_compress_ratio': 1.1 }}") as table:
        assert "'min_compress_ratio': '1.1'" in cql.execute(f"DESC TABLE {table}").one().create_statement
        blob = random.Random(0).randbytes(64 * 1024)
        cql.execute(f"INSERT INTO {table} (p, v) VALUES (1, 0x{blob.hex()})")
        nodetool.flush(cql, table)
        ks, cf = table.split('.')
        assert glob.glob(os.path.join(scylla_data_dir, ks, f"{cf}-*", "mu-*-Data.db"))
        assert cql.execute(f"SELECT v FROM {table} WHERE p = 1 BYPASS CACHE").one().v == blob
        # 0 is off and leaves the schema, so nodes that don't know the option can still load it.
        cql.execute(f"ALTER TABLE {table} WITH compression = {{ '{sstable_compression(cql)}': 'LZ4Compressor', 'min_compress_ratio': 0 }}")
        assert 'min_compress_ratio' not in cql.execute(f"DESC TABLE {table}").one().create_statement

# Like Cassandra: 0 (off) or at least 1.0, and only with a compressor.
@pytest.mark.parametrize("bad", ["0.5", "-1", "'abc'"])
def test_min_compress_ratio_invalid(cql, test_keyspace, scylla_only, bad):
    with pytest.raises((ConfigurationException, SyntaxException), match='min_compress_ratio'):
        with new_test_table(cql, test_keyspace, "p int primary key",
                            f"with compression = {{ '{sstable_compression(cql)}': 'LZ4Compressor', 'min_compress_ratio': {bad} }}"):
            pass

def test_min_compress_ratio_needs_compression(cql, test_keyspace, scylla_only):
    with pytest.raises(ConfigurationException, match='min_compress_ratio'):
        with new_test_table(cql, test_keyspace, "p int primary key",
                            f"with compression = {{ '{sstable_compression(cql)}': '', 'min_compress_ratio': 1.1 }}"):
            pass
