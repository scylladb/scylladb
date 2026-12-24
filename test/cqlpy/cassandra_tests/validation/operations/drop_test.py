# This file was translated from the original Java test from the Apache
# Cassandra source repository, as of commit 4ab8bac4a51f8aef0d55b2497699e1291baeda4b
#
# The original Apache Cassandra license:
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Modifications: Copyright 2022-present ScyllaDB
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

from test.cqlpy.cassandra_tests.porting import *

# Reproduces SCYLLADB-5200 (Scylla's CQL lexer reads the unquoted
# identifier P as a duration literal, so it can't be used as a name).
@pytest.mark.xfail(reason="SCYLLADB-5200")
def testDropTableWithNameCapitalPAndColumnDuration(cql, test_keyspace):
    # CASSANDRA-17919
    # The Java test creates the table with the fixed name P, so this name
    # (unquoted, so really "p") is what we use too. The Java test then
    # checks system_schema.dropped_columns for table_name = 'P', which never
    # matches anything because the table's name is "p", so we check 'p'.
    try:
        cql.execute("CREATE TABLE " + test_keyspace + ".P (a INT PRIMARY KEY, b DURATION);")
        cql.execute("DROP TABLE " + test_keyspace + ".P")
    finally:
        cql.execute("DROP TABLE IF EXISTS " + test_keyspace + ".P")
    assertRowsIgnoringOrder(cql.execute(f"SELECT * FROM system_schema.dropped_columns WHERE keyspace_name = '{test_keyspace}' AND table_name = 'p'"))

def testNonExistingOnes(cql, test_keyspace):
    # The specific error message that Scylla and Cassandra print in these
    # error cases are different. But they both list the non-existent table
    # or keyspace.
    assert_invalid_message(cql, test_keyspace, "table_does_not_exist",  "DROP TABLE " + test_keyspace + ".table_does_not_exist")
    assert_invalid_message(cql, test_keyspace, "keyspace_does_not_exist", "DROP TABLE keyspace_does_not_exist.table_does_not_exist")
    execute(cql, test_keyspace, "DROP TABLE IF EXISTS " + test_keyspace + ".table_does_not_exist")
    execute(cql, test_keyspace, "DROP TABLE IF EXISTS keyspace_does_not_exist.table_does_not_exist")

def testDropTableWithDroppedColumns(cql, test_keyspace):
    # CASSANDRA-13730: entry should be removed from dropped_columns table when table is dropped
    with create_table(cql, test_keyspace, "(k1 int, c1 int, v1 int, v2 int, PRIMARY KEY(k1, c1))") as table:
        execute(cql, table, "ALTER TABLE %s DROP v2")
        cf = table.split('.')[1]
    assertRowsIgnoringOrder(execute(cql, table, "select * from system_schema.dropped_columns where keyspace_name = '"
                + test_keyspace
                + "' and table_name = '" + cf + "'"))
