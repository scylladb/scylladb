/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <boost/test/unit_test.hpp>
#undef SEASTAR_TESTING_MAIN
#include <seastar/testing/test_case.hh>

#include "cql3/query_processor.hh"
#include "cql3/statements/prepared_statement.hh"
#include "cql3/statements/raw/parsed_statement.hh"
#include "data_dictionary/data_dictionary.hh"
#include "data_dictionary/keyspace_metadata.hh"
#include "db/config.hh"
#include "data_dictionary/user_types_metadata.hh"
#include "index/secondary_index_manager.hh"
#include "replica/database.hh"
#include "schema/schema.hh"
#include "schema/schema_builder.hh"
#include "service/migration_manager.hh"
#include "service/raft/raft_group0_client.hh"
#include "test/lib/cql_test_env.hh"
#include "test/lib/eventually.hh"
#include "utils/UUID_gen.hh"
#include "utils/error_injection.hh"

BOOST_AUTO_TEST_SUITE(data_dictionary_snapshot_test)

using data_dictionary::schema_changed_since_snapshot;

static void create_tables(cql_test_env& e) {
    e.execute_cql("CREATE KEYSPACE ks1 WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
    e.execute_cql("CREATE TABLE ks1.t1 (pk int PRIMARY KEY, v int)").get();
    e.execute_cql("CREATE TABLE ks1.t2 (pk int PRIMARY KEY, v int)").get();
}

static void prepare_with(cql_test_env& e, data_dictionary::database db, std::string_view query) {
    auto& qp = e.local_qp();
    cql3::query_processor::parse_statement(query, cql3::dialect{})->prepare(db, qp.get_cql_stats(), qp.get_cql_config());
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

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
// A table created together with an index (as Alternator does) is visible for a
// while before its indexes are loaded. A snapshot that read it without them must
// not then read it with them.
SEASTAR_TEST_CASE(test_snapshot_throws_on_indexes_loaded_after_table_is_created) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        create_tables(e);
        auto s = schema_builder(this_smp_shard_count(), "ks1", "indexed")
                .with_column("pk", int32_type, column_kind::partition_key)
                .with_column("v", int32_type)
                .with_index(index_metadata("v_idx", {{"target", "v"}}, index_metadata_kind::composites, index_metadata::is_local_index::no))
                .build();

        // Create the table, pausing after this shard has added it.
        constexpr auto pause = "schema_applier_pause_before_commit_on_other_shards";
        utils::get_local_injector().enable(pause);
        auto create = seastar::async([&] {
            auto& mm = e.migration_manager().local();
            auto group0_guard = mm.start_group0_operation().get();
            auto ts = group0_guard.write_timestamp();
            mm.announce(service::prepare_new_column_family_announcement(mm.get_storage_proxy(), s, ts).get(), std::move(group0_guard), "").get();
        });
        bool table_added = eventually_true([&] { return e.local_db().has_schema("ks1", "indexed"); });
        auto snapshot = e.data_dictionary().take_snapshot();
        auto db = snapshot.get();
        std::optional<size_t> indexes_while_paused;
        if (auto t = db.try_find_table("ks1", "indexed")) {
            indexes_while_paused = t->get_index_manager().list_indexes().size();
        }
        utils::get_local_injector().receive_message(pause);
        utils::get_local_injector().disable(pause);
        create.get();

        BOOST_REQUIRE(table_added);
        BOOST_REQUIRE(indexes_while_paused == 0);
        BOOST_REQUIRE_EQUAL(e.data_dictionary().find_table("ks1", "indexed").get_index_manager().list_indexes().size(), 1);
        BOOST_REQUIRE_THROW(db.find_table("ks1", "indexed"), schema_changed_since_snapshot);
        BOOST_REQUIRE_THROW(snapshot.validate(), schema_changed_since_snapshot);
    });
}
#endif // SCYLLA_ENABLE_ERROR_INJECTION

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

// Preparing any statement reads the keyspace, but only one that uses user types
// depends on the keyspace's types.
SEASTAR_TEST_CASE(test_snapshot_ignores_changes_to_types_it_did_not_read) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        create_tables(e);
        auto snapshot = e.data_dictionary().take_snapshot();
        auto db = snapshot.get();
        prepare_with(e, db, "INSERT INTO ks1.t1 (pk, v) VALUES (0, 0)");

        e.execute_cql("CREATE TYPE ks1.ut (a int)").get();
        e.execute_cql("ALTER TYPE ks1.ut ADD b int").get();
        prepare_with(e, db, "INSERT INTO ks1.t1 (pk, v) VALUES (1, 1)");
        e.execute_cql("DROP TYPE ks1.ut").get();
        prepare_with(e, db, "INSERT INTO ks1.t1 (pk, v) VALUES (2, 2)");
        snapshot.validate();

        // The keyspace's metadata lists its types.
        BOOST_REQUIRE_THROW(db.find_keyspace("ks1").metadata(), schema_changed_since_snapshot);
        BOOST_REQUIRE_THROW(db.find_keyspace("ks1").user_types(), schema_changed_since_snapshot);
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

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
// CREATE KEYSPACE builds the keyspace on every shard before adding it to any. A
// snapshot taken in between must not find the keyspace once it is added.
SEASTAR_TEST_CASE(test_snapshot_throws_on_keyspace_built_before_snapshot_and_added_after_it) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        BOOST_REQUIRE_GE(this_smp_shard_count(), 2);
        constexpr auto pause = "schema_applier_pause_before_commit_on_other_shards";
        utils::get_local_injector().enable(pause);
        auto create = e.execute_cql("CREATE KEYSPACE ks2 WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}");
        bool added_on_this_shard = eventually_true([&] { return e.local_db().has_keyspace("ks2"); });

        // Shard 1 has built ks2, but hasn't added it yet.
        bool added_on_shard_1 = false;
        auto snapshot = e.db().invoke_on(1, [&] (replica::database& db) {
            added_on_shard_1 = db.has_keyspace("ks2");
            return make_foreign(std::make_unique<data_dictionary::snapshot>(db.as_data_dictionary().take_snapshot()));
        }).get();
        utils::get_local_injector().receive_message(pause);
        utils::get_local_injector().disable(pause);
        create.get();

        BOOST_REQUIRE(added_on_this_shard);
        BOOST_REQUIRE(!added_on_shard_1);
        auto lookup = e.db().invoke_on(1, [&] (replica::database&) {
            return snapshot->get().try_find_keyspace("ks2").has_value();
        });
        BOOST_REQUIRE_THROW(lookup.get(), schema_changed_since_snapshot);
    });
}
#endif // SCYLLA_ENABLE_ERROR_INJECTION

// A schema change updates the schema version some time after it changes the schema
// itself, so the version is tracked separately.
SEASTAR_TEST_CASE(test_snapshot_throws_on_updated_version) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto snapshot = e.data_dictionary().take_snapshot();
        auto db = snapshot.get();
        auto version = db.get_version();

        e.local_db().update_version(version);
        BOOST_REQUIRE_EQUAL(db.get_version(), version);
        snapshot.validate();

        e.local_db().update_version(table_schema_version(utils::UUID_gen::get_time_UUID()));
        BOOST_REQUIRE_THROW(db.get_version(), schema_changed_since_snapshot);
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

static future<> with_udf_enabled(std::function<void(cql_test_env&)> func) {
    auto db_cfg_ptr = make_shared<db::config>();
    auto& db_cfg = *db_cfg_ptr;
    db_cfg.enable_user_defined_functions({true}, db::config::config_source::CommandLine);
    db_cfg.experimental_features({db::experimental_features_t::feature::UDF}, db::config::config_source::CommandLine);
    return do_with_cql_env_thread(std::move(func), db_cfg_ptr);
}

static void create_function(cql_test_env& e, std::string_view name, std::string_view body) {
    e.execute_cql(fmt::format("CREATE OR REPLACE FUNCTION {}(i int) RETURNS NULL ON NULL INPUT RETURNS int LANGUAGE lua AS '{}'", name, body)).get();
}

// Replacing a user function invalidates a snapshot that resolved it, but not one
// that resolved only other functions.
SEASTAR_TEST_CASE(test_snapshot_throws_on_replaced_function) {
    return with_udf_enabled([] (cql_test_env& e) {
        create_tables(e);
        create_function(e, "ks1.f", "return i");
        create_function(e, "ks1.g", "return i");
        auto snapshot = e.data_dictionary().take_snapshot();
        auto db = snapshot.get();
        prepare_with(e, db, "SELECT ks1.f(v) FROM ks1.t1");
        prepare_with(e, db, "SELECT ks1.g(v) FROM ks1.t1");

        create_function(e, "ks1.f", "return i + 1");

        BOOST_REQUIRE_EXCEPTION(prepare_with(e, db, "SELECT ks1.f(v) FROM ks1.t1"), schema_changed_since_snapshot,
                [] (const schema_changed_since_snapshot& ex) {
            return std::string_view(ex.what()).find("functions named ks1.f") != std::string_view::npos;
        });
        BOOST_REQUIRE_THROW(snapshot.validate(), schema_changed_since_snapshot);
        prepare_with(e, db, "SELECT ks1.g(v) FROM ks1.t1");

        auto new_snapshot = e.data_dictionary().take_snapshot();
        prepare_with(e, new_snapshot.get(), "SELECT ks1.f(v) FROM ks1.t1");
        new_snapshot.validate();
    });
}

SEASTAR_TEST_CASE(test_snapshot_throws_on_dropped_function) {
    return with_udf_enabled([] (cql_test_env& e) {
        create_tables(e);
        create_function(e, "ks1.f", "return i");
        auto snapshot = e.data_dictionary().take_snapshot();
        auto db = snapshot.get();
        prepare_with(e, db, "SELECT ks1.f(v) FROM ks1.t1");

        e.execute_cql("DROP FUNCTION ks1.f").get();

        BOOST_REQUIRE_THROW(prepare_with(e, db, "SELECT ks1.f(v) FROM ks1.t1"), schema_changed_since_snapshot);
        BOOST_REQUIRE_THROW(snapshot.validate(), schema_changed_since_snapshot);
    });
}

// A function created after a snapshot failed to find it didn't exist when the
// snapshot was taken.
SEASTAR_TEST_CASE(test_snapshot_throws_on_created_function) {
    return with_udf_enabled([] (cql_test_env& e) {
        create_tables(e);
        auto snapshot = e.data_dictionary().take_snapshot();
        auto db = snapshot.get();
        BOOST_REQUIRE_THROW(prepare_with(e, db, "SELECT ks1.f(v) FROM ks1.t1"), exceptions::invalid_request_exception);
        snapshot.validate();

        create_function(e, "ks1.f", "return i");

        BOOST_REQUIRE_THROW(prepare_with(e, db, "SELECT ks1.f(v) FROM ks1.t1"), schema_changed_since_snapshot);
        BOOST_REQUIRE_THROW(snapshot.validate(), schema_changed_since_snapshot);
    });
}

// Replacing a function an aggregate uses rewrites the aggregate, so a snapshot
// that resolved the aggregate is invalidated even though it never looked up the
// function by name.
SEASTAR_TEST_CASE(test_snapshot_throws_on_aggregate_whose_function_was_replaced) {
    return with_udf_enabled([] (cql_test_env& e) {
        create_tables(e);
        e.execute_cql("CREATE FUNCTION ks1.sf(state int, v int) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return state + v'").get();
        e.execute_cql("CREATE AGGREGATE ks1.agg(int) SFUNC sf STYPE int INITCOND 0").get();
        auto snapshot = e.data_dictionary().take_snapshot();
        auto db = snapshot.get();
        prepare_with(e, db, "SELECT ks1.agg(v) FROM ks1.t1");

        e.execute_cql("CREATE OR REPLACE FUNCTION ks1.sf(state int, v int) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return state + v + 1'").get();

        BOOST_REQUIRE_THROW(prepare_with(e, db, "SELECT ks1.agg(v) FROM ks1.t1"), schema_changed_since_snapshot);
        BOOST_REQUIRE_THROW(snapshot.validate(), schema_changed_since_snapshot);
    });
}

BOOST_AUTO_TEST_SUITE_END()
