/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <boost/test/unit_test.hpp>
#undef SEASTAR_TESTING_MAIN
#include <seastar/testing/test_case.hh>

#include "data_dictionary/data_dictionary.hh"
#include "data_dictionary/user_types_metadata.hh"
#include "schema/schema.hh"
#include "test/lib/cql_test_env.hh"

BOOST_AUTO_TEST_SUITE(data_dictionary_snapshot_test)

using data_dictionary::schema_changed_since_snapshot;

static void create_tables(cql_test_env& e) {
    e.execute_cql("CREATE KEYSPACE ks1 WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
    e.execute_cql("CREATE TABLE ks1.t1 (pk int PRIMARY KEY, v int)").get();
    e.execute_cql("CREATE TABLE ks1.t2 (pk int PRIMARY KEY, v int)").get();
}

// Changes to tables the snapshot didn't read, in the same keyspace or another one,
// leave it valid.
SEASTAR_TEST_CASE(test_snapshot_ignores_changes_to_tables_it_did_not_read) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        create_tables(e);
        auto snapshot = e.data_dictionary().take_snapshot();
        auto db = snapshot.get();
        auto t1_schema = db.find_schema("ks1", "t1");

        e.execute_cql("ALTER TABLE ks1.t2 ADD w int").get();
        e.execute_cql("CREATE TABLE ks1.t3 (pk int PRIMARY KEY)").get();
        e.execute_cql("DROP TABLE ks1.t2").get();
        e.execute_cql("CREATE KEYSPACE ks2 WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        e.execute_cql("CREATE TABLE ks2.t (pk int PRIMARY KEY)").get();

        BOOST_REQUIRE_EQUAL(db.find_schema("ks1", "t1"), t1_schema);
        BOOST_REQUIRE(db.find_keyspace("ks1").user_types().get_all_types().empty());
        snapshot.validate();
    });
}

SEASTAR_TEST_CASE(test_snapshot_throws_on_altered_table) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        create_tables(e);
        auto snapshot = e.data_dictionary().take_snapshot();
        auto db = snapshot.get();
        db.find_schema("ks1", "t1");

        e.execute_cql("ALTER TABLE ks1.t1 WITH comment = 'changed'").get();

        // Even a change that doesn't touch the columns counts.
        BOOST_REQUIRE_THROW(db.find_schema("ks1", "t1"), schema_changed_since_snapshot);
        BOOST_REQUIRE_THROW(snapshot.validate(), schema_changed_since_snapshot);
        // The table that wasn't changed is still readable.
        db.find_schema("ks1", "t2");

        // A new snapshot sees the new schema.
        auto new_snapshot = e.data_dictionary().take_snapshot();
        BOOST_REQUIRE_EQUAL(new_snapshot.get().find_schema("ks1", "t1")->comment(), "changed");
        new_snapshot.validate();
    });
}

// validate() catches a change to a table read earlier even if it isn't read again.
SEASTAR_TEST_CASE(test_snapshot_validate_rechecks_tables_read_earlier) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        create_tables(e);
        auto snapshot = e.data_dictionary().take_snapshot();
        auto db = snapshot.get();
        auto id = db.find_schema("ks1", "t1")->id();
        // Read by id too, to check both lookups record the table.
        db.find_schema(id);
        snapshot.validate();

        e.execute_cql("ALTER TABLE ks1.t1 ADD w int").get();

        BOOST_REQUIRE_THROW(snapshot.validate(), schema_changed_since_snapshot);
        BOOST_REQUIRE_THROW(db.find_schema(id), schema_changed_since_snapshot);
    });
}

// A dropped table existed when the snapshot was taken, so looking it up must not
// report it missing.
SEASTAR_TEST_CASE(test_snapshot_throws_on_dropped_table) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        create_tables(e);
        auto snapshot = e.data_dictionary().take_snapshot();
        auto db = snapshot.get();
        auto id = db.find_schema("ks1", "t1")->id();

        e.execute_cql("DROP TABLE ks1.t1").get();

        BOOST_REQUIRE_THROW(db.try_find_table("ks1", "t1"), schema_changed_since_snapshot);
        BOOST_REQUIRE_THROW(db.try_find_table(id), schema_changed_since_snapshot);
        BOOST_REQUIRE_THROW(snapshot.validate(), schema_changed_since_snapshot);
    });
}

// A table created after the snapshot didn't exist when it was taken.
SEASTAR_TEST_CASE(test_snapshot_throws_on_created_table) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        create_tables(e);
        auto snapshot = e.data_dictionary().take_snapshot();
        auto db = snapshot.get();
        BOOST_REQUIRE(!db.try_find_table("ks1", "t3"));
        snapshot.validate();

        e.execute_cql("CREATE TABLE ks1.t3 (pk int PRIMARY KEY)").get();

        BOOST_REQUIRE_THROW(db.try_find_table("ks1", "t3"), schema_changed_since_snapshot);
        // The failed lookup made the snapshot depend on the keyspace's tables.
        BOOST_REQUIRE_THROW(snapshot.validate(), schema_changed_since_snapshot);
    });
}

SEASTAR_TEST_CASE(test_snapshot_throws_on_dropped_and_recreated_table) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        create_tables(e);
        auto snapshot = e.data_dictionary().take_snapshot();
        auto db = snapshot.get();
        db.find_schema("ks1", "t1");

        e.execute_cql("DROP TABLE ks1.t1").get();
        e.execute_cql("CREATE TABLE ks1.t1 (pk int PRIMARY KEY, v int)").get();

        BOOST_REQUIRE_THROW(db.find_schema("ks1", "t1"), schema_changed_since_snapshot);
        BOOST_REQUIRE_THROW(snapshot.validate(), schema_changed_since_snapshot);
    });
}

// An index changes the base table's schema and views.
SEASTAR_TEST_CASE(test_snapshot_throws_on_index_created_on_table) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        create_tables(e);
        auto snapshot = e.data_dictionary().take_snapshot();
        auto db = snapshot.get();
        db.find_table("ks1", "t1").get_index_manager();

        e.execute_cql("CREATE INDEX ON ks1.t1 (v)").get();

        BOOST_REQUIRE_THROW(db.find_table("ks1", "t1").get_index_manager(), schema_changed_since_snapshot);
        BOOST_REQUIRE_THROW(snapshot.validate(), schema_changed_since_snapshot);
    });
}

SEASTAR_TEST_CASE(test_snapshot_throws_on_view_created_on_table) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        create_tables(e);
        auto snapshot = e.data_dictionary().take_snapshot();
        auto db = snapshot.get();
        BOOST_REQUIRE(db.find_table("ks1", "t1").views().empty());

        e.execute_cql("CREATE MATERIALIZED VIEW ks1.mv AS SELECT * FROM ks1.t1 WHERE v IS NOT NULL AND pk IS NOT NULL PRIMARY KEY (v, pk)").get();

        BOOST_REQUIRE_THROW(db.find_table("ks1", "t1").views(), schema_changed_since_snapshot);
        BOOST_REQUIRE_THROW(snapshot.validate(), schema_changed_since_snapshot);
    });
}

// Altering a user type alters the tables that use it, so reading such a table's
// schema throws, as does reading the keyspace's types; tables that don't use the
// type stay readable.
SEASTAR_TEST_CASE(test_snapshot_throws_on_table_using_altered_type) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        create_tables(e);
        e.execute_cql("CREATE TYPE ks1.ut (a int)").get();
        e.execute_cql("CREATE TABLE ks1.tu (pk int PRIMARY KEY, u frozen<ut>)").get();
        auto snapshot = e.data_dictionary().take_snapshot();
        auto db = snapshot.get();
        db.find_schema("ks1", "tu");
        db.find_schema("ks1", "t1");

        e.execute_cql("ALTER TYPE ks1.ut ADD b int").get();

        BOOST_REQUIRE_THROW(db.find_schema("ks1", "tu"), schema_changed_since_snapshot);
        BOOST_REQUIRE_THROW(db.find_keyspace("ks1").user_types(), schema_changed_since_snapshot);
        BOOST_REQUIRE_THROW(snapshot.validate(), schema_changed_since_snapshot);
        db.find_schema("ks1", "t1");
    });
}

// Only the keyspace's own definition depends on the keyspace being altered; its
// tables are unaffected.
SEASTAR_TEST_CASE(test_snapshot_throws_on_altered_keyspace) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        create_tables(e);
        auto snapshot = e.data_dictionary().take_snapshot();
        auto db = snapshot.get();
        db.find_keyspace("ks1").get_replication_strategy();
        db.find_schema("ks1", "t1");

        e.execute_cql("ALTER KEYSPACE ks1 WITH durable_writes = false").get();

        BOOST_REQUIRE_THROW(db.find_keyspace("ks1"), schema_changed_since_snapshot);
        BOOST_REQUIRE_THROW(snapshot.validate(), schema_changed_since_snapshot);
    });
}

SEASTAR_TEST_CASE(test_snapshot_throws_on_created_keyspace) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto snapshot = e.data_dictionary().take_snapshot();
        auto db = snapshot.get();
        BOOST_REQUIRE(!db.try_find_keyspace("ks2"));
        BOOST_REQUIRE(!db.try_find_table("ks2", "t"));

        e.execute_cql("CREATE KEYSPACE ks2 WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();

        BOOST_REQUIRE_THROW(db.try_find_keyspace("ks2"), schema_changed_since_snapshot);
        BOOST_REQUIRE_THROW(snapshot.validate(), schema_changed_since_snapshot);
    });
}

SEASTAR_TEST_CASE(test_snapshot_exception_names_changed_table) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        create_tables(e);
        auto snapshot = e.data_dictionary().take_snapshot();
        auto db = snapshot.get();
        db.find_schema("ks1", "t1");

        e.execute_cql("ALTER TABLE ks1.t1 ADD w int").get();

        BOOST_REQUIRE_EXCEPTION(db.find_schema("ks1", "t1"), schema_changed_since_snapshot, [] (const schema_changed_since_snapshot& ex) {
            return std::string_view(ex.what()).find("table ks1.t1") != std::string_view::npos;
        });
    });
}

BOOST_AUTO_TEST_SUITE_END()
