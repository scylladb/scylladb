# Copyright 2021-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

import re
import uuid
from contextlib import ExitStack
from cassandra.cluster import ConsistencyLevel
from cassandra.query import SimpleStatement
from cassandra.protocol import InvalidRequest, ConfigurationException

from .util import new_test_table, unique_name, keyspace_has_tablets
from .nodetool import flush
from .rest_api import scylla_inject_error
import pytest
import time

# Waits until at least one CDC generation is published to system_distributed.cdc_generation_timestamps
# and system_distributed.cdc_streams_descriptions_v2. It may happen after the first node bootstraps.
def wait_for_first_cdc_generation(cql, timeout):
    query = SimpleStatement(
            "select time from system_distributed.cdc_generation_timestamps where key = 'timestamps'",
            consistency_level=ConsistencyLevel.ONE)
    deadline = time.time() + timeout
    while len(list(cql.execute(query))) == 0:
        assert time.time() < deadline, "Timed out waiting for the first CDC generation"
        time.sleep(1)

@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_cdc_log_entries_use_cdc_streams(scylla_only, cql, test_keyspace):
    '''Test that the stream IDs chosen for CDC log entries come from the CDC generation
    whose streams are listed in the streams description table. Since this test is executed
    on a single-node cluster, there is only one generation.'''

    has_tablets = keyspace_has_tablets(cql, test_keyspace)

    if not has_tablets:
        wait_for_first_cdc_generation(cql, 60)

    stream_ids = set()

    schema = "pk int primary key"
    extra = " with cdc = {'enabled': true}"
    with new_test_table(cql, test_keyspace, schema, extra) as table:
        stmt = cql.prepare(f"insert into {table} (pk) values (?) using timeout 5m")
        for i in range(100):
            cql.execute(stmt, [i])

        log_stream_ids = set(r[0] for r in cql.execute(f'select "cdc$stream_id" from {table}_scylla_cdc_log'))

        if has_tablets:
            streams_desc = cql.execute(SimpleStatement(
                    'select stream_id from system.cdc_streams',
                    consistency_level=ConsistencyLevel.ONE))
            for entry in streams_desc:
                stream_ids.add(entry.stream_id)

    # There should be exactly one generation, so we just select the streams
    if not has_tablets:
        streams_desc = cql.execute(SimpleStatement(
                'select streams from system_distributed.cdc_streams_descriptions_v2',
                consistency_level=ConsistencyLevel.ONE))
        for entry in streams_desc:
            stream_ids.update(entry.streams)

    assert(log_stream_ids.issubset(stream_ids))


# Test for #10473 - reading logs (from sstable) after dropping
# column in base.
def test_cdc_alter_table_drop_column(scylla_only, cql, test_keyspace):
    schema = "pk int primary key, v int"
    extra = " with cdc = {'enabled': true}"
    with new_test_table(cql, test_keyspace, schema, extra) as table:
        cql.execute(f"insert into {table} (pk, v) values (0, 0)")
        cql.execute(f"insert into {table} (pk, v) values (1, null)")
        flush(cql, table)
        flush(cql, table + "_scylla_cdc_log")
        cql.execute(f"alter table {table} drop v")
        cql.execute(f"select * from {table}_scylla_cdc_log")

# Regression test for #12098 - check that LWT inserts don't observe
# themselves inside preimages
def test_cdc_with_lwt_preimage(scylla_only, cql, test_keyspace):
    schema = "pk int primary key"
    extra = " with cdc = {'enabled': true, 'preimage':true}"
    with new_test_table(cql, test_keyspace, schema, extra) as table:
        stmt = cql.prepare(f"insert into {table} (pk) values (?) if not exists")
        for pk in range(500):
            cql.execute(stmt, (pk,))
        rs = cql.execute(f"select \"cdc$operation\" from {table}_scylla_cdc_log")
        # There should be no preimages because no keys were overwritten;
        # `cdc$operation` should only be `2` in all CDC log rows (denoting INSERT)
        assert all(r[0] == 2 for r in rs)

# For a table named "xyz", the CDC table is always named "xyz_scylla_cdc_log".
# Check what happens if a table called "xyz_scylla_cdc_log" already exists
# (as a normal table), and we then try to create "xyz" with CDC enabled,
# or create "xyz" without CDC and then try to enable it.
# Unlike the secondary-index code which tries to find a different name to
# use for its backing view, the CDC code doesn't do that, but creating the
# table with CDC (or enabling CDC) should fail gracefully with a clear
# error message, and this test verifies that.
def test_cdc_taken_log_name(scylla_only, cql, test_keyspace):
    name = test_keyspace + "." + unique_name()
    cql.execute(f"CREATE TABLE {name}_scylla_cdc_log (p int PRIMARY KEY)")
    try:
        schema = "pk int primary key, v int"
        extra = " with cdc = {'enabled': true}"
        # We can't create a table {name} with CDC enabled:
        with pytest.raises(InvalidRequest, match=f"{name}_scylla_cdc_log already exists"):
            cql.execute(f"CREATE TABLE {name} ({schema}) {extra}")
            cql.execute(f"DROP TABLE {name}")
        # We can create a table {name} *without* CDC enabled, but then we
        # can't enable CDC:
        try:
            cql.execute(f"CREATE TABLE {name} ({schema})")
            with pytest.raises(InvalidRequest, match=f"{name}_scylla_cdc_log already exists"):
                cql.execute(f"ALTER TABLE {name} {extra}")
        finally:
            cql.execute(f"DROP TABLE {name}")
    finally:
        cql.execute(f"DROP TABLE {name}_scylla_cdc_log")

# The CDC log table has columns of its own, next to those copied from the base
# table. The log can't have two columns of one name, so enabling CDC on a table
# which needs that must fail with a clear error. Reproduces SCYLLADB-7753.
CDC_LOG_FIXED_COLUMNS = ['cdc$stream_id', 'cdc$time', 'cdc$batch_seq_no', 'cdc$operation', 'cdc$ttl', 'cdc$end_of_batch']
CDC_ON = "WITH cdc = {'enabled': true}"
def duplicate_log_column(name):
    return re.escape(f'more than one column named {name}')

# "{}" is where each schema has the column with the conflicting name.
@pytest.mark.parametrize("schema", [
    '"{}" int PRIMARY KEY, v int, m map<int, int>',
    'p int, "{}" int, v int, m map<int, int>, PRIMARY KEY (p, "{}")',
    'p int, c int, "{}" int static, v int, m map<int, int>, PRIMARY KEY (p, c)',
    'p int PRIMARY KEY, "{}" int, v int, m map<int, int>',
], ids=["partition_key", "clustering_key", "static", "regular"])
def test_cdc_log_column_name_conflict(scylla_only, cql, test_keyspace, schema):
    for name in CDC_LOG_FIXED_COLUMNS + ['cdc$deleted_v', 'cdc$deleted_m', 'cdc$deleted_elements_m']:
        with pytest.raises(InvalidRequest, match=duplicate_log_column(name)):
            with new_test_table(cql, test_keyspace, schema.replace('{}', name), CDC_ON):
                pass
        # The same name is fine without CDC, until CDC is enabled.
        with new_test_table(cql, test_keyspace, schema.replace('{}', name)) as table:
            with pytest.raises(InvalidRequest, match=duplicate_log_column(name)):
                cql.execute(f"ALTER TABLE {table} {CDC_ON}")
            cql.execute(f"ALTER TABLE {table} ADD other int")

# Similar names which conflict with nothing in the log are allowed.
def test_cdc_log_column_name_no_conflict(scylla_only, cql, test_keyspace):
    # "cdc$deleted_p" and "cdc$deleted_elements_v" are not in the log, because
    # p is a key and v is not a collection.
    names = ['cdc$', 'cdc$x', 'cdc$Time', 'cdc_time', 'time', 'cdc$deleted_', 'cdc$deleted_p', 'cdc$deleted_w', 'cdc$deleted_elements_v']
    columns = ', '.join(f'"{name}" int' for name in names)
    with new_test_table(cql, test_keyspace, f"p int PRIMARY KEY, v int, {columns}", CDC_ON) as table:
        cql.execute(f"INSERT INTO {table} (p, v, {', '.join(f'"{name}"' for name in names)}) VALUES (1, 2, {', '.join(str(i) for i in range(len(names)))})")
        [row] = cql.execute(f"SELECT {', '.join(f'"{name}" AS n{i}' for i, name in enumerate(names))} FROM {table}_scylla_cdc_log")
        assert list(row) == list(range(len(names)))

# A conflict can also appear when a table which already has CDC is altered.
def test_cdc_log_column_name_conflict_alter(scylla_only, cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int, c int, v int, PRIMARY KEY (p, c)", CDC_ON) as table:
        for name in CDC_LOG_FIXED_COLUMNS + ['cdc$deleted_v']:
            with pytest.raises(InvalidRequest, match=duplicate_log_column(name)):
                cql.execute(f'ALTER TABLE {table} ADD "{name}" int')
            with pytest.raises(InvalidRequest, match=duplicate_log_column(name)):
                cql.execute(f'ALTER TABLE {table} RENAME c TO "{name}"')
        cql.execute(f'ALTER TABLE {table} ADD "cdc$x" int')
        cql.execute(f'INSERT INTO {table} (p, c, v, "cdc$x") VALUES (1, 2, 3, 4)')
        assert list(cql.execute(f'SELECT p, c, v, "cdc$x" FROM {table}_scylla_cdc_log')) == [(1, 2, 3, 4)]

# Two log columns can get the same name even if the base table has no "cdc$" in
# its names: the log has "cdc$deleted_elements_m" both for the elements deleted
# from the collection m, and for the deletion of the column elements_m.
def test_cdc_log_column_name_conflict_elements(scylla_only, cql, test_keyspace):
    match = duplicate_log_column('cdc$deleted_elements_m')
    with pytest.raises(InvalidRequest, match=match):
        with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, m map<int, int>, elements_m int", CDC_ON):
            pass
    # No conflict if m is frozen, so it has no separate elements.
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, m frozen<map<int, int>>, elements_m int", CDC_ON) as table:
        cql.execute(f"UPDATE {table} SET elements_m = null WHERE p = 1")
        assert list(cql.execute(f'SELECT p, "cdc$deleted_elements_m" FROM {table}_scylla_cdc_log')) == [(1, True)]

# With the CDC option "enable_requested", which Alternator uses with tablets,
# the topology coordinator creates the log later. It can't report an error to
# the user, so a conflict must be found when the option is set.
@pytest.mark.parametrize("test_keyspace", ["tablets"], indirect=True)
def test_cdc_log_column_name_conflict_enable_requested(scylla_only, cql, test_keyspace):
    schema = 'p int PRIMARY KEY, "cdc$time" int'
    requested = "WITH cdc = {'enable_requested': 'true'}"
    match = duplicate_log_column('cdc$time')
    with pytest.raises(InvalidRequest, match=match):
        with new_test_table(cql, test_keyspace, schema, requested):
            pass
    with new_test_table(cql, test_keyspace, schema) as table:
        with pytest.raises(InvalidRequest, match=match):
            cql.execute(f"ALTER TABLE {table} WITH cdc = {{'enabled': 'false', 'enable_requested': 'true'}}")

# Versions without the check could create a table whose log has two columns of
# one name. Such a table must remain alterable, but not get more conflicts.
@pytest.mark.parametrize("option", ["enabled", "enable_requested"])
def test_cdc_log_column_name_conflict_of_older_version(scylla_only, cql, test_keyspace, option):
    # The first injection keeps a requested log from being created meanwhile.
    with scylla_inject_error(cql, "delay_cdc_stream_finalization"), ExitStack() as stack:
        with scylla_inject_error(cql, "cdc_allow_duplicate_log_columns"):
            table = stack.enter_context(new_test_table(cql, test_keyspace, 'p int PRIMARY KEY, v int, "cdc$deleted_v" int',
                                                       f"WITH cdc = {{'{option}': 'true'}}"))
        cql.execute(f"ALTER TABLE {table} ADD other int")
        with pytest.raises(InvalidRequest, match=duplicate_log_column('cdc$ttl')):
            cql.execute(f'ALTER TABLE {table} ADD "cdc$ttl" int')

# If the topology coordinator can't create the log of one table, here because
# CDC doesn't support counters, it must still create the logs of other tables.
# It used to fail and retry forever, which also blocked all tablet operations.
# Related to SCYLLADB-7753.
@pytest.mark.parametrize("test_keyspace", ["tablets"], indirect=True)
def test_cdc_enable_requested_failure_affects_one_table(scylla_only, cql, test_keyspace):
    requested = "WITH cdc = {'enable_requested': 'true'}"
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, c counter", requested) as bad:
        with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, v int", requested) as good:
            def has_log(table):
                ks, cf = table.split('.')
                return bool(list(cql.execute(f"SELECT id FROM system_schema.tables WHERE keyspace_name = '{ks}' AND table_name = '{cf}_scylla_cdc_log'")))
            deadline = time.time() + 60
            while not has_log(good):
                assert time.time() < deadline, "Timed out waiting for the CDC log"
                time.sleep(0.1)
            assert not has_log(bad)

# Secondary indexes are implemented as materialized views, and materialized
# views cannot be created on CDC log tables, so creating a secondary index
# - global or local - on a CDC log table must fail too.
# Reproduces SCYLLADB-5773.
def test_cdc_log_secondary_index_forbidden(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, v int", "with cdc = {'enabled': true}") as table:
        cdc_log_table_name = f"{table}_scylla_cdc_log"
        global_index_name = unique_name()
        local_index_name = unique_name()
        # If an index is wrongly created, drop it before the base table: dropping
        # the base table would drop the CDC log but leave the index's view behind,
        # crashing the node shared with other tests.
        try:
            with pytest.raises(InvalidRequest, match="not supported on CDC log tables"):
                cql.execute(f"CREATE INDEX {global_index_name} ON {cdc_log_table_name}(v)")
            with pytest.raises(InvalidRequest, match="not supported on CDC log tables"):
                cql.execute(f'CREATE INDEX {local_index_name} ON {cdc_log_table_name}(("cdc$stream_id"), v)')
        finally:
            cql.execute(f"DROP INDEX IF EXISTS {test_keyspace}.{global_index_name}")
            cql.execute(f"DROP INDEX IF EXISTS {test_keyspace}.{local_index_name}")

# Disabling CDC keeps the log table, and dropping the base table still drops
# the log, so a secondary index on the log must remain forbidden.
def test_cdc_disabled_log_secondary_index_forbidden(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, v int", "with cdc = {'enabled': true}") as table:
        cql.execute(f"ALTER TABLE {table} WITH cdc = {{'enabled': false}}")
        cdc_log_table_name = f"{table}_scylla_cdc_log"
        index_name = unique_name()
        try:
            with pytest.raises(InvalidRequest, match="not supported on CDC log tables"):
                cql.execute(f"CREATE INDEX {index_name} ON {cdc_log_table_name}(v)")
        finally:
            cql.execute(f"DROP INDEX IF EXISTS {test_keyspace}.{index_name}")

def test_alter_column_of_cdc_log_table(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, v int, u int", "with cdc = {'enabled': true}") as table:
        cdc_log_table_name = f"{table}_scylla_cdc_log"
        errmsg = "You cannot modify the set of columns of a CDC log table directly. " \
                 "Modify the base table instead."

        with pytest.raises(InvalidRequest, match=errmsg):
            cql.execute(f"ALTER TABLE {cdc_log_table_name} ADD c int")
        with pytest.raises(InvalidRequest, match=errmsg):
            cql.execute(f"ALTER TABLE {cdc_log_table_name} DROP u")
        with pytest.raises(InvalidRequest, match=errmsg):
            cql.execute(f'ALTER TABLE {cdc_log_table_name} DROP "cdc$stream_id"')
        with pytest.raises(InvalidRequest, match=errmsg):
            cql.execute(f"ALTER TABLE {cdc_log_table_name} ALTER u TYPE float")
        with pytest.raises(InvalidRequest, match=errmsg):
            cql.execute(f'ALTER TABLE {cdc_log_table_name} ALTER "cdc$stream_id" TYPE float')

        cql.execute(f"ALTER TABLE {table} DROP u")
        with pytest.raises(InvalidRequest, match=errmsg):
            cql.execute(f'ALTER TABLE {cdc_log_table_name} DROP "cdc$deleted_u"')

def test_rename_column_of_cdc_log_table(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, v int, u int", "with cdc = {'enabled': true}") as table:
        cdc_log_table_name = f"{table}_scylla_cdc_log"
        errmsg = "Cannot rename a column of a CDC log table."
        with pytest.raises(InvalidRequest, match=errmsg):
            cql.execute(f"ALTER TABLE {cdc_log_table_name} RENAME u TO c")
        with pytest.raises(InvalidRequest, match=errmsg):
            cql.execute(f'ALTER TABLE {cdc_log_table_name} RENAME "cdc$stream_id" TO c')
        with pytest.raises(InvalidRequest, match=errmsg):
            cql.execute(f'ALTER TABLE {cdc_log_table_name} RENAME "cdc$stream_id" TO "cdc$c"')

        cql.execute(f"ALTER TABLE {table} DROP u")
        with pytest.raises(InvalidRequest, match=errmsg):
            cql.execute(f'ALTER TABLE {cdc_log_table_name} RENAME "cdc$deleted_u" TO c')

# Verify that you cannot modify the set of columns on a CDC log table, even when it stops being active.
def test_alter_column_of_inactive_cdc_log_table(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, v int, u int", "with cdc = {'enabled': true}") as table:
        cdc_log_table_name = f"{table}_scylla_cdc_log"

        # Insert some data just so we don't work an empty table. This shouldn't
        # have ANY impact on how the test should behave, but let's make do it anyway.
        cql.execute(f"INSERT INTO {table}(p, v, u) VALUES (1, 2, 3)")
        # Detach the log table.
        cql.execute(f"ALTER TABLE {table} WITH cdc = {{'enabled': false}}")

        errmsg = "You cannot modify the set of columns of a CDC log table directly. " \
                 "Although the base table has deactivated CDC, this table will continue being " \
                 "a CDC log table until it is dropped. If you want to modify the columns in it, " \
                 "you can only do that by reenabling CDC on the base table, which will reattach " \
                 "this log table. Then you will be able to modify the columns in the base table, " \
                 "and that will have effect on the log table too. Modifying the columns of a CDC " \
                 "log table directly is never allowed."

        with pytest.raises(InvalidRequest, match=errmsg):
            cql.execute(f"ALTER TABLE {cdc_log_table_name} ADD c int")
        with pytest.raises(InvalidRequest, match=errmsg):
            cql.execute(f"ALTER TABLE {cdc_log_table_name} DROP u")
        with pytest.raises(InvalidRequest, match=errmsg):
            cql.execute(f'ALTER TABLE {cdc_log_table_name} DROP "cdc$stream_id"')
        with pytest.raises(InvalidRequest, match=errmsg):
            cql.execute(f"ALTER TABLE {cdc_log_table_name} ALTER u TYPE float")
        with pytest.raises(InvalidRequest, match=errmsg):
            cql.execute(f'ALTER TABLE {cdc_log_table_name} ALTER "cdc$stream_id" TYPE float')

# Verify that the set of columnfs of a table whose name resembles that of a CDC log table is possible.
def test_alter_column_of_fake_cdc_log_table(cql, test_keyspace, scylla_only):
    name = unique_name()
    fake_cdc_log_table_name = f"{name}_scylla_cdc_log"

    try:
        cql.execute(f"CREATE TABLE {test_keyspace}.{fake_cdc_log_table_name} (p int PRIMARY KEY, v int)")
        cql.execute(f"ALTER TABLE {test_keyspace}.{fake_cdc_log_table_name} DROP v")
    finally:
        cql.execute(f"DROP TABLE IF EXISTS {test_keyspace}.{fake_cdc_log_table_name}")

# Verify that you cannot rename a column of a CDC log table, even when it stops being active.
def test_rename_column_of_inactive_cdc_log_table(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, v int, u int", "with cdc = {'enabled': true}") as table:
        cdc_log_table_name = f"{table}_scylla_cdc_log"

        # Insert some data just so we don't work an empty table. This shouldn't
        # have ANY impact on how the test should behave, but let's make do it anyway.
        cql.execute(f"INSERT INTO {table}(p, v, u) VALUES (1, 2, 3)")
        # Detach the log table.
        cql.execute(f"ALTER TABLE {table} WITH cdc = {{'enabled': false}}")

        errmsg = "You cannot rename a column of a CDC log table. Although the base table " \
                 "has deactivated CDC, this table will continue being a CDC log table until it " \
                 "is dropped."

        with pytest.raises(InvalidRequest, match=errmsg):
            cql.execute(f"ALTER TABLE {cdc_log_table_name} RENAME u TO c")
        with pytest.raises(InvalidRequest, match=errmsg):
            cql.execute(f'ALTER TABLE {cdc_log_table_name} RENAME "cdc$stream_id" TO c')
        with pytest.raises(InvalidRequest, match=errmsg):
            cql.execute(f'ALTER TABLE {cdc_log_table_name} RENAME "cdc$stream_id" TO "cdc$c"')

# Verify that you can rename a column in a table whose name resembles that of a CDC log table
# but that is NOT a CDC log table.
def test_rename_column_of_fake_cdc_log_table(cql, test_keyspace, scylla_only):
    name = unique_name()
    fake_cdc_log_table_name = f"{name}_scylla_cdc_log"

    try:
        cql.execute(f"CREATE TABLE {test_keyspace}.{fake_cdc_log_table_name} (p int PRIMARY KEY, v int)")
        cql.execute(f"ALTER TABLE {test_keyspace}.{fake_cdc_log_table_name} RENAME p TO q")
    finally:
        cql.execute(f"DROP TABLE IF EXISTS {test_keyspace}.{fake_cdc_log_table_name}")

# When the user disables CDC on a table, the CDC log table is not removed. Instead, it's detached from the base table,
# and it functions as a normal table (with some differences). If that log table lives up to the point when the user
# re-enabled CDC on the base table, instead of creating a new log table, the old one is re-attached to the base.
#
# Verify that changes in the base table after disabling CDC are reflected on the log table after re-enabling CDC.
# Verify that we can perform basic operations on the log table without running into problems.
@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_reattach_cdc_log_table_after_altering_base(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int, v int, u int, a int, PRIMARY KEY (p, v)", "WITH cdc = {'enabled': true}") as table:
        cdc_log_table = f"{table}_scylla_cdc_log"

        # Prefill the table with some data. It shouldn't matter, but let's do it anyway.
        cql.execute(f"INSERT INTO {table} (p, v, u, a) VALUES (1, 2, 3, 4)")
        # Detach the log table.
        cql.execute(f"ALTER TABLE {table} WITH cdc = {{'enabled': false}}")

        # Change the base table.
        cql.execute(f"ALTER TABLE {table} DROP a")
        cql.execute(f"ALTER TABLE {table} ADD b double")
        cql.execute(f"ALTER TABLE {table} RENAME v TO v2")

        # Make sure that the detached log table still exists and is not affected by any changes in the base table.
        cql.execute(f"INSERT INTO {table} (p, v2, u, b) VALUES (5, 6, 7, 9.2)")
        result = cql.execute(f"SELECT * FROM {cdc_log_table} WHERE p = 5 ALLOW FILTERING").all()
        assert len(result) == 0

        # Reattach the log table.
        cql.execute(f"ALTER TABLE {table} WITH cdc = {{'enabled': true}}")

        # Confirm the definition of the log table has been updated.
        expected_definition = f'CREATE TABLE {cdc_log_table} (\n' \
                               '    "cdc$stream_id" blob,\n' \
                               '    "cdc$time" timeuuid,\n' \
                               '    "cdc$batch_seq_no" int,\n' \
                               '    b double,\n' \
                               '    "cdc$deleted_b" boolean,\n' \
                               '    "cdc$deleted_u" boolean,\n' \
                               '    "cdc$end_of_batch" boolean,\n' \
                               '    "cdc$operation" tinyint,\n' \
                               '    "cdc$ttl" bigint,\n' \
                               '    p int,\n' \
                               '    u int,\n' \
                               '    v2 int,\n' \
                               '    v int,\n' \
                               '    "cdc$deleted_a" boolean,\n' \
                               '    a int,\n' \
                               '    PRIMARY KEY ("cdc$stream_id", "cdc$time", "cdc$batch_seq_no")\n' \
                               ')'
        describe_result = cql.execute(f"DESC TABLE {cdc_log_table} WITH INTERNALS").one()
        assert hasattr(describe_result, "create_statement")

        assert expected_definition in describe_result.create_statement
        assert f"ALTER TABLE {cdc_log_table} DROP v" in describe_result.create_statement
        assert f'ALTER TABLE {cdc_log_table} DROP "cdc$deleted_a"' in describe_result.create_statement
        assert f"ALTER TABLE {cdc_log_table} DROP a" in describe_result.create_statement

        # Changes on the base table should be reflected on the log table again.
        cql.execute(f"INSERT INTO {table} (p, v2, u, b) VALUES (10, 11, 12, 13.3)")
        result = cql.execute(f"SELECT * FROM {cdc_log_table} WHERE p = 10 ALLOW FILTERING").all()
        assert len(result) > 0

# When the user disables CDC on a table, the CDC log table is not removed. Instead, it's detached from the base table,
# and it functions as a normal table (with some differences). If that log table lives up to the point when the user
# re-enabled CDC on the base table, instead of creating a new log table, the old one is re-attached to the base.
#
# Verify that changes in the base table after disabling CDC are reflected on the log table after re-enabling CDC,
# and that the log table ends up with the same definition as if it had never been detached.
@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_reattach_cdc_log_table_after_altering_base_schema(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int, v int, u int, a int, PRIMARY KEY (p, v)", "WITH cdc = {'enabled': true}") as t1, \
          new_test_table(cql, test_keyspace, "p int, v int, u int, a int, PRIMARY KEY (p, v)", "WITH cdc = {'enabled': true}") as t2:
        # We'll be performing the same operations on the tables: one with disabled CDC, the other with enabled CDC.
        cql.execute(f"ALTER TABLE {t2} WITH cdc = {{'enabled': false}}")

        for table in [t1, t2]:
            cql.execute(f"ALTER TABLE {table} DROP a")
            cql.execute(f"ALTER TABLE {table} ADD b double")
            cql.execute(f"ALTER TABLE {table} RENAME v TO v2")

        cql.execute(f"ALTER TABLE {t2} WITH cdc = {{'enabled': true}}")

        cdc_log_t1 = f"{t1}_scylla_cdc_log"
        cdc_log_t2 = f"{t2}_scylla_cdc_log"

        # Note that we cannot use `WITH INTERNALS` here because it'll also include the UUIDs
        # of the tables, which will obviously be different.
        desc_t1 = cql.execute(f"DESC TABLE {cdc_log_t1}").one()
        assert hasattr(desc_t1, "create_statement")
        create_stmt_t1 = desc_t1.create_statement

        desc_t2 = cql.execute(f"DESC TABLE {cdc_log_t2}").one()
        assert hasattr(desc_t2, "create_statement")
        create_stmt_t2 = desc_t2.create_statement

        # We need to change the name of one of the tables.
        create_stmt_t2 = create_stmt_t2.replace(t2, t1)

        assert create_stmt_t1 == create_stmt_t2

# Verify that the `tombstone_gc` property is present after creating a CDC log table.
# Reproducer of scylladb/scylladb#25187.
def test_log_table_tombstone_gc_present(cql, test_keyspace, scylla_only):
    def get_log_alter_stmt(log_table_name: str):
        descs_it = cql.execute(f"DESCRIBE KEYSPACE {test_keyspace} WITH INTERNALS")
        [log_desc] = filter(lambda desc: desc.name == log_table_name, descs_it)
        assert hasattr(log_desc, "create_statement")
        return log_desc.create_statement

    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY", "WITH cdc = {'enabled': true}") as table:
        _, table_name = table.split(".")
        cdc_log_table = f"{table_name}_scylla_cdc_log"

        log_stmt = get_log_alter_stmt(cdc_log_table)
        # Doesn't matter what the value is. Just check the property is present.
        assert "tombstone_gc = {" in log_stmt

# Verify that performing a no-op ALTER TABLE statement (changing a property to the same value)
# on the log table doesn't change anything.
# Reproducer of scylladb/scylladb#25187.
def test_desc_log_table_properties_preserved_after_noop_alter(cql, test_keyspace, scylla_only):
    def get_log_alter_stmt(log_table_name: str):
        descs_it = cql.execute(f"DESCRIBE KEYSPACE {test_keyspace} WITH INTERNALS")
        [log_desc] = filter(lambda desc: desc.name == log_table_name, descs_it)
        assert hasattr(log_desc, "create_statement")
        return log_desc.create_statement

    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY", "WITH cdc = {'enabled': true}") as table:
        _, table_name = table.split(".")
        cdc_log_table = f"{table_name}_scylla_cdc_log"

        old_log_stmt = get_log_alter_stmt(cdc_log_table)
        # No-op.
        cql.execute(old_log_stmt)
        new_log_stmt = get_log_alter_stmt(cdc_log_table)

        assert old_log_stmt == new_log_stmt

# Verify that after detaching or reattaching a CDC log table, its properties
# are preserved.
#
# Reproduces scylladb/scylladb#25523.
def test_log_table_preserves_properties_after_reattachment(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY", "WITH cdc = {'enabled': true}") as table:
        cdc_log_table = f"{table}_scylla_cdc_log"

        # Every property here should have a non-custom value.
        properties = [
            ("bloom_filter_fp_chance", "0.13"),
            ("caching", "{'keys': 'ALL', 'rows_per_partition': 'NONE'}"),
            ("comment", "'some not very interesting custom comment'"),
            ("compaction", "{'class': 'TimeWindowCompactionStrategy', 'compaction_window_size': '37', 'compaction_window_unit': 'MINUTES', 'expired_sstable_check_frequency_seconds': '1351'}"),
            ("compression", "{'sstable_compression': 'org.apache.cassandra.io.compress.SnappyCompressor'}"),

            # FIXME: Due to scylladb/scylladb#2431, we cannot change this property.
            # ("crc_check_chance", "1"),

            ("default_time_to_live", "2"),
            ("gc_grace_seconds", "3"),
            ("max_index_interval", "2371"),
            ("memtable_flush_period_in_ms", "60013"),
            ("min_index_interval", "137"),
            ("speculative_retry", "'95.0PERCENTILE'"),
            ("tombstone_gc", "{'mode': 'timeout', 'propagation_delay_in_seconds': '3719'}"),
        ]

        def validate_properties():
            desc_row = cql.execute(f"DESC TABLE {cdc_log_table} WITH INTERNALS").one()
            create_statement = desc_row.create_statement

            for property, value in properties:
                assert f"{property} = {value}" in create_statement

        for property, value in properties:
            cql.execute(f"ALTER TABLE {cdc_log_table} WITH {property} = {value}")

        # Step 1. Make sure that we really altered the CDC log table.
        validate_properties()

        # Step 2. Make sure that after detaching the log table, the properties are preserved.
        cql.execute(f"ALTER TABLE {table} WITH cdc = {{'enabled': false}}")
        validate_properties()

        # Step 3. Make sure that after reattaching the log table, the properties are preserved.
        cql.execute(f"ALTER TABLE {table} WITH cdc = {{'enabled': true}}")
        validate_properties()

# Verify that the ID of the log table doesn't change due to detaching or reattaching
# it via executing `ALTER TABLE <base_table> WITH cdc = {'enabled': <enabled>}`.
def test_log_table_preserves_id_after_reattachment(cql, test_keyspace, scylla_only):
    def get_definition(table_name: str):
        desc_row = cql.execute(f"DESC TABLE {table_name} WITH INTERNALS").one()
        return desc_row.create_statement

    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int", "WITH cdc = {'enabled': true}") as table:
        cdc_log_table = f"{table}_scylla_cdc_log"
        desc = get_definition(cdc_log_table)

        # String of form `ID = <ID>`
        match = re.search(r"(ID = \S+)", desc)
        id = match[1]

        # The ID should not change after detaching the log table.
        cql.execute(f"ALTER TABLE {table} WITH cdc = {{'enabled': false}}")
        assert id in get_definition(cdc_log_table)

        # The ID shouldn't change after reattaching the log table either.
        cql.execute(f"ALTER TABLE {table} WITH cdc = {{'enabled': true}}")
        assert id in get_definition(cdc_log_table)

def test_create_if_not_exists_with_cdc(scylla_only, cql, test_keyspace):
    table_name = f"{test_keyspace}.{unique_name()}"
    create_table_query = f"CREATE TABLE IF NOT EXISTS {table_name} (p int PRIMARY KEY) WITH cdc = {{ 'enabled': true }}"
    cql.execute(create_table_query)
    try:
        # Creating again should be a no-op and not fail.
        cql.execute(create_table_query)
    finally:
        cql.execute(f"DROP TABLE IF EXISTS {table_name}")

# CDC cannot accept a write with a timestamp far in the past (#24430). It
# should refuse it with a clear InvalidRequest error, which
# explains the problem. With vnodes, it did. But with tablets, the write
# failed with a generic server error, saying only that no CDC streams were
# found for the timestamp. Reproduces SCYLLADB-5228.
# We check different kinds of writes: INSERT, UPDATE, DELETE and BATCH.
@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_cdc_write_with_old_timestamp(scylla_only, cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, v int", "WITH cdc = {'enabled': true}") as table:
        for stmt in [f"INSERT INTO {table} (p, v) VALUES (1, 1) USING TIMESTAMP 1",
                     f"UPDATE {table} USING TIMESTAMP 1 SET v = 1 WHERE p = 1",
                     f"DELETE FROM {table} USING TIMESTAMP 1 WHERE p = 1",
                     f"BEGIN BATCH USING TIMESTAMP 1 INSERT INTO {table} (p, v) VALUES (1, 1); APPLY BATCH"]:
            # With tablets, the error also says which timestamps are accepted.
            match = 'from the past.*The oldest timestamp CDC accepts' if keyspace_has_tablets(cql, test_keyspace) else 'from the past'
            with pytest.raises(InvalidRequest, match=match):
                cql.execute(stmt)

# The CDC ttl option ends up as the TTL of the log rows, so it must respect
# the same maximum as USING TTL (20 years), otherwise the sstable reader
# rejects the log sstables ("Too big ttl"). Reproduces SCYLLADB-6065.
def test_cdc_ttl_option_limit(scylla_only, cql, test_keyspace):
    max_ttl = 20 * 365 * 24 * 60 * 60
    with pytest.raises(ConfigurationException, match=f"ttl must be less than or equal to {max_ttl}"):
        with new_test_table(cql, test_keyspace, "p int PRIMARY KEY", f"WITH cdc = {{'enabled': true, 'ttl': '{max_ttl + 1}'}}"):
            pass
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY", f"WITH cdc = {{'enabled': true, 'ttl': '{max_ttl}'}}") as table:
        with pytest.raises(ConfigurationException, match=f"ttl must be less than or equal to {max_ttl}"):
            cql.execute(f"ALTER TABLE {table} WITH cdc = {{'enabled': true, 'ttl': '{max_ttl + 1}'}}")

# The following test checks the CDC messages in the tracing session of
# writes to a table with CDC enabled: for each partition written, whether
# CDC selected a preimage (needed for preimages and postimages), whether
# it split the write into several log mutations (needed, for example, when
# a write both deletes a collection and sets it, as an INSERT of a
# collection does), and that it generated at least one log mutation (the
# dtest accepted any number, even zero). The test covers INSERT, UPDATE,
# partition, row and row-range DELETE, alone and in batches, of a text
# column and of a list column, with and without preimages and postimages.
# Translated from scylla-dtest's cdc_tracing_info_test.py::TestCDCTraceInfo,
# where each case was a separate test. That test ran the writes in cqlsh
# with "TRACING ON" and read the tracing events from cqlsh's output; here
# the writes run through the driver, and the test reads the tracing
# events from system_traces.events.

# Each case: the name of the dtest it was translated from (without the
# "test_" prefix), the write, the column type, preimage, postimage, whether
# the writes are in a batch, and whether CDC is expected to split them.
CDC_TRACING_CASES = [
    ('tracing_insert_native_type', 'insert', 'text', False, False, False, False),
    ('tracing_insert_native_type_preimage', 'insert', 'text', True, False, False, False),
    ('tracing_insert_native_type_postimage', 'insert', 'text', False, True, False, False),
    ('tracing_insert_native_type_preimage_postimage', 'insert', 'text', True, True, False, False),
    ('tracing_update_native_type', 'update', 'text', False, False, False, False),
    ('tracing_update_native_type_preimage_postimage', 'update', 'text', True, True, False, False),
    ('tracing_delete_partition_native_type', 'delete_partition', 'text', False, False, False, True),
    ('tracing_delete_partition_native_type_preimage_postimage', 'delete_partition', 'text', True, True, False, True),
    ('tracing_delete_row_native_type', 'delete_row', 'text', False, False, False, False),
    ('tracing_insert_collection', 'insert', 'list<text>', False, False, False, True),
    ('tracing_insert_collection_preimage_postimage', 'insert', 'list<text>', True, True, False, True),
    ('tracing_update_collection', 'update', 'list<text>', False, False, False, False),
    ('tracing_update_collection_preimage_postimage', 'update', 'list<text>', True, True, False, False),
    ('tracing_delete_partition_collection', 'delete_partition', 'list<text>', False, False, False, True),
    ('tracing_delete_partition_collection_preimage_postimage', 'delete_partition', 'list<text>', True, True, False, True),
    ('tracing_delete_row_collection', 'delete_row', 'list<text>', False, False, False, False),
    ('tracing_delete_row_collection_preimage_postimage', 'delete_row', 'list<text>', True, True, False, False),
    ('tracing_delete_row_range_collection', 'delete_range_exclusive', 'list<text>', False, False, False, False),
    ('tracing_delete_row_range_collection_preimage_postimage', 'delete_range_exclusive', 'list<text>', True, True, False, False),
    ('tracing_info_for_batch_insert_native_type', 'insert', 'text', False, False, True, False),
    ('tracing_info_for_batch_insert_native_type_preimage_postimage', 'insert', 'text', True, True, True, False),
    ('tracing_info_for_batch_insert_collection', 'insert', 'list<text>', False, False, True, True),
    ('tracing_info_for_batch_insert_collection_preimage_postimage', 'insert', 'list<text>', True, True, True, True),
    ('tracing_info_for_native_type_batch_update_preimage_postimage', 'update', 'text', True, True, True, False),
    ('tracing_info_for_batch_update_collection_preimage_postimage', 'update', 'list<text>', True, True, True, False),
    ('tracing_info_for_native_type_batch_delete_partition_preimage_postimage', 'delete_partition', 'text', True, True, True, True),
    ('tracing_info_for_batch_delete_partition_collection_preimage_postimage', 'delete_partition', 'list<text>', True, True, True, True),
    ('tracing_info_for_batch_delete_row_native_type_preimage_postimage', 'delete_row', 'text', True, True, True, False),
    ('tracing_info_for_batch_delete_row_collection_preimage_postimage', 'delete_row', 'list<text>', True, True, True, False),
    ('tracing_info_for_native_type_batch_delete_row_range_bound_exclusive_preimage_postimage', 'delete_range_exclusive', 'text', True, True, True, False),
    ('tracing_info_for_native_type_batch_delete_row_range_bound_exclusive_collection_preimage_postimage', 'delete_range_exclusive', 'list<text>', True, True, True, False),
    ('tracing_info_for_native_type_batch_delete_row_range_bound_inclusive_preimage_postimage', 'delete_range_inclusive', 'text', True, True, True, False),
    ('tracing_info_for_native_type_batch_delete_row_range_bound_inclusive_collection_preimage_postimage', 'delete_range_inclusive', 'list<text>', True, True, True, False),
]

def cdc_tracing_value(value_type):
    if value_type == 'text':
        return f"'{uuid.uuid4()}'"
    return str([str(uuid.uuid4()), str(uuid.uuid4())])

# The write to run with tracing, for each kind of write. The deletes
# delete from partitions 0 and (in a batch) 1, which the test fills first
# with five rows each.
def cdc_tracing_write(table, operation, value, batch):
    if operation == 'insert':
        ops = [f'INSERT INTO {table} (pkey, ckey, value) VALUES ({i}, 1, {value})' for i in (range(5) if batch else [1])]
    elif operation == 'update':
        ops = [f'UPDATE {table} SET value = {value} WHERE pkey = {i} AND ckey = 1' for i in (range(5) if batch else [1])]
    elif operation == 'delete_partition':
        ops = [f'DELETE FROM {table} WHERE pkey = {i}' for i in (range(2) if batch else [0])]
    elif operation == 'delete_row':
        ops = [f'DELETE FROM {table} WHERE pkey = {i % 2} AND ckey = {i % 5}' for i in range(10)] if batch else \
              [f'DELETE FROM {table} WHERE pkey = 0 AND ckey = 1']
    elif operation == 'delete_range_exclusive':
        ops = [f'DELETE FROM {table} WHERE pkey = {i} AND ckey > 1 AND ckey < 4' for i in ([1, 0] if batch else [0])]
    elif operation == 'delete_range_inclusive':
        ops = [f'DELETE FROM {table} WHERE pkey = {i} AND ckey >= 1 AND ckey <= 4' for i in ([1, 0] if batch else [0])]
    if batch:
        return 'BEGIN BATCH ' + '; '.join(ops) + '; APPLY BATCH'
    return ops[0]

# Check the CDC messages in a tracing session: they begin with a "Started"
# message and end with a "Finished" message, and between them, for each of
# the given tokens of partitions written, there are exactly these messages
# in this order, and there are no other CDC messages.
def check_cdc_trace_messages(messages, tokens, preimage, postimage, splitting):
    assert re.match('CDC: Started generating mutations for log rows.*$', messages.pop(0))
    assert re.match('CDC: Finished generating all log mutations.*$', messages.pop(-1))
    for token in tokens:
        key = rf'{{key:\s*pk{{.*?}},\s*token:\s*{token}}}'
        patterns = [
            f'CDC: Selecting preimage for {key}.*$' if preimage or postimage else
            f'CDC: Preimage not enabled for the table, not querying current value of {key}.*$',
            f'CDC: Generating log mutations for {key}.*$',
            f'CDC: Splitting {key}.*$' if splitting else f'CDC: No need to split {key}.*$',
            rf'CDC: Generated [1-9]\d* log mutations from {key}.*$',
        ]
        token_messages = [m for m in messages if str(token) in m]
        assert len(token_messages) == len(patterns), token_messages
        for pattern, message in zip(patterns, token_messages):
            assert re.match(pattern, message), message
        for message in token_messages:
            messages.remove(message)
    assert messages == []

@pytest.mark.parametrize('name,operation,value_type,preimage,postimage,batch,splitting', CDC_TRACING_CASES,
                         ids=[case[0] for case in CDC_TRACING_CASES])
def test_cdc_tracing(scylla_only, cql, test_keyspace, name, operation, value_type, preimage, postimage, batch, splitting):
    options = "{'enabled': true" + (", 'preimage': true" if preimage else '') + (", 'postimage': true" if postimage else '') + '}'
    with new_test_table(cql, test_keyspace, f'pkey int, ckey int, value {value_type}, PRIMARY KEY (pkey, ckey)', f'WITH cdc = {options}') as table:
        value = cdc_tracing_value(value_type)
        if operation.startswith('delete'):
            for i in range(10 if batch else 5):
                cql.execute(f'INSERT INTO {table} (pkey, ckey, value) VALUES ({i % 2 if batch else 0}, {i % 5}, {value})')
        # The partitions written are those deleted from, or for inserts and
        # updates, those inserted into the empty table.
        def tokens():
            return {row.tkn for row in cql.execute(f'SELECT token(pkey) AS tkn FROM {table}')}
        tokens_before = tokens()
        result = cql.execute(cdc_tracing_write(table, operation, value, batch), trace=True)
        written_tokens = tokens_before or tokens()
        [trace_id] = result.response_future.get_query_trace_ids()
        # Tracing events are written asynchronously, so wait until the last
        # CDC message appears. system_traces has replication factor 2, so
        # read it with consistency level ONE.
        query = SimpleStatement(f'SELECT activity FROM system_traces.events WHERE session_id = {trace_id}',
                                consistency_level=ConsistencyLevel.ONE)
        deadline = time.time() + 30
        while True:
            messages = [row.activity for row in cql.execute(query) if 'CDC:' in row.activity]
            if any('CDC: Finished generating all log mutations' in m for m in messages) or time.time() > deadline:
                break
            time.sleep(0.01)
        check_cdc_trace_messages(messages, written_tokens, preimage, postimage, splitting)
