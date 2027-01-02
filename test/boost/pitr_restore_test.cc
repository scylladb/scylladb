/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

// Tests for parts of a point-in-time restore that can't be tested well from
// outside of the node. The others are in test/cluster/test_pitr_restore.py and
// test/cqlpy/test_pitr_restore.py.

#undef SEASTAR_TESTING_MAIN
#include <boost/test/unit_test.hpp>
#include <seastar/testing/thread_test_case.hh>

#include "alternator/restore.hh"
#include "cql3/query_processor.hh"
#include "data_dictionary/keyspace_metadata.hh"
#include "db/commitlog/commitlog.hh"
#include "db/pitr/restore_mark.hh"
#include "db/pitr/schema_history.hh"
#include "db/pitr/schema_text.hh"
#include "db/tags/extension.hh"
#include "db/tags/utils.hh"
#include "mutation/mutation.hh"
#include "replica/database.hh"
#include "schema/schema_builder.hh"
#include "schema/schema_registry.hh"
#include "test/lib/cql_assertions.hh"
#include "test/lib/cql_test_env.hh"
#include "test/lib/exception_utils.hh"
#include "test/lib/log.hh"
#include "types/map.hh"

BOOST_AUTO_TEST_SUITE(pitr_restore_test)

static schema_ptr with_restore_mark(const schema_ptr& s) {
    return schema_builder(s).add_extension(db::tags_extension::NAME,
            ::make_shared<db::tags_extension>(std::map<sstring, sstring>{{db::pitr::RESTORING_TAG_KEY, "{}"}})).build();
}

static frozen_mutation make_write(const schema_ptr& s, int p) {
    mutation m(s, partition_key::from_single_value(*s, int32_type->decompose(p)));
    m.set_clustered_cell(clustering_key::make_empty(), to_bytes("v"), data_value(p), 1);
    return freeze(m);
}

// A node that can't talk with the group0 leader doesn't know that a restore
// ended, and may still send writes of the restore to the other nodes. Check
// that they refuse such writes, which have the schema of a table that is being
// restored. But not writes with an older schema of a table that isn't.
SEASTAR_THREAD_TEST_CASE(test_late_write_of_restore) {
    do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE TABLE ks.t (p int PRIMARY KEY, v int)").get();
        auto apply = [&] (const schema_ptr& s, int p) {
            const auto m = make_write(s, p);
            const auto shard = e.local_db().find_column_family(s->id()).shard_for_reads(m.token(*s));
            e.db().invoke_on(shard, [&m, gs = global_schema_ptr(s)] (replica::database& db) {
                return gs.get(db::no_timeout).then([&] (schema_ptr s) {
                    return db.apply(std::move(s), m, {}, db::commitlog::force_sync::no, db::no_timeout).discard_result();
                });
            }).get();
        };
        const auto before = e.local_db().find_schema("ks", "t");
        e.execute_cql("ALTER TABLE ks.t WITH comment = 'x'").get();
        const auto restoring = local_schema_registry().learn(with_restore_mark(e.local_db().find_schema("ks", "t")));
        restoring->registry_entry()->mark_synced();
        BOOST_REQUIRE(db::pitr::is_being_restored(*restoring));
        BOOST_REQUIRE_EXCEPTION(apply(restoring, 1), std::runtime_error, exception_predicate::message_contains("late write of a restore"));
        apply(before, 2);
        assert_that(e.execute_cql("SELECT p, v FROM ks.t").get()).is_rows().with_rows({{int32_type->decompose(2), int32_type->decompose(2)}});
    }).get();
}

// Check that the CQL statements that describe a table in the object storage
// have all of its definition: when they are executed, the new table, its
// indexes, views and types are the same as the original ones.
SEASTAR_THREAD_TEST_CASE(test_definition_statements) {
    // Creating an index in a keyspace with tablets reads a distributed table.
    cql_test_config cfg;
    cfg.need_remote_proxy = true;
    do_with_cql_env_thread([] (cql_test_env& e) {
        for (const auto* statement : {
                "CREATE KEYSPACE ks2 WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': true}",
                "CREATE TYPE ks2.a (x int, \"Y z\" text)",
                "CREATE TYPE ks2.b (a frozen<a>, l frozen<list<int>>)",
                "CREATE TYPE ks2.unused (x int)",
                "CREATE TABLE ks2.t (p int, \"Q\" text, c int, d frozen<a>, s int STATIC, v int, w int, m map<text, int>, u b, fl frozen<list<int>>, x int, y int, "
                        "PRIMARY KEY ((p, \"Q\"), c, d)) WITH CLUSTERING ORDER BY (c DESC, d ASC) AND comment = 'it''s' AND gc_grace_seconds = 123 "
                        "AND default_time_to_live = 1000 AND compaction = {'class': 'LeveledCompactionStrategy', 'sstable_size_in_mb': '12'} "
                        "AND compression = {'sstable_compression': 'ZstdCompressor'} AND caching = {'keys': 'NONE', 'rows_per_partition': 'NONE'} "
                        "AND tombstone_gc = {'mode': 'repair', 'propagation_delay_in_seconds': '7'} AND speculative_retry = '10ms' AND tablets = {'min_tablet_count': '4'}",
                "ALTER TABLE ks2.t DROP x",
                "ALTER TABLE ks2.t DROP y",
                "ALTER TABLE ks2.t ADD y int",
                "CREATE INDEX ON ks2.t (v)",
                "CREATE INDEX \"Ind\" ON ks2.t (w) WITH comment = 'hello'",
                "CREATE INDEX ON ks2.t ((p, \"Q\"), v)",
                "CREATE INDEX i_keys ON ks2.t (KEYS(m))",
                "CREATE INDEX i_entries ON ks2.t (ENTRIES(m))",
                "CREATE INDEX i_full ON ks2.t (FULL(fl))",
                "CREATE MATERIALIZED VIEW ks2.mv AS SELECT p, \"Q\", c, d, v FROM ks2.t WHERE p IS NOT NULL AND \"Q\" IS NOT NULL AND c > 3 AND d IS NOT NULL AND v IS NOT NULL "
                        "PRIMARY KEY (v, c, p, \"Q\", d) WITH comment = 'view' AND synchronous_updates = true",
                "CREATE MATERIALIZED VIEW ks2.\"MV2\" AS SELECT p, \"Q\", c, d, u FROM ks2.t WHERE p IS NOT NULL AND \"Q\" IS NOT NULL AND c IS NOT NULL AND d IS NOT NULL "
                        "PRIMARY KEY (c, p, \"Q\", d)"}) {
            e.execute_cql(statement).get();
        }
        const auto db = e.local_qp().db();
        const auto get = [&] {
            const auto t = e.local_db().find_column_family("ks2", "t").schema();
            const auto saved = db::pitr::current_table_definition(db, *t).get();
            const auto types = db::pitr::build_types("ks2", saved.types).get();
            const auto definition = db::pitr::load_table_definition(db, saved, db.find_keyspace("ks2").metadata()->user_types()).get();
            return std::pair(definition, db::pitr::to_statements(definition, types));
        };
        const auto [before, statements] = get();
        BOOST_REQUIRE_EQUAL(statements.types.size(), 2);
        BOOST_REQUIRE_EQUAL(statements.indexes.size(), 6);
        BOOST_REQUIRE_EQUAL(statements.views.size(), 2);
        for (const auto* statement : {"DROP MATERIALIZED VIEW ks2.mv", "DROP MATERIALIZED VIEW ks2.\"MV2\"", "DROP TABLE ks2.t", "DROP TYPE ks2.b", "DROP TYPE ks2.a"}) {
            e.execute_cql(statement).get();
        }
        // The statement of the table is several statements.
        std::vector<sstring> all = statements.types;
        for (const auto part : statements.table | std::views::split(std::string_view(";\n"))) {
            all.emplace_back(std::string_view(part));
        }
        std::ranges::copy(statements.indexes, std::back_inserter(all));
        std::ranges::copy(statements.views, std::back_inserter(all));
        for (const auto& statement : all) {
            if (std::ranges::any_of(statement, [] (char c) { return !std::isspace(c); })) {
                testlog.info("{}", statement);
                e.execute_cql(statement).get();
            }
        }
        const auto [after, again] = get();
        BOOST_REQUIRE_EQUAL(after.schema->id(), before.schema->id());
        BOOST_REQUIRE(*after.schema == *before.schema);
        BOOST_REQUIRE_EQUAL(after.views.size(), before.views.size());
        BOOST_REQUIRE(again.types == statements.types);
        BOOST_REQUIRE_EQUAL(again.table, statements.table);
        BOOST_REQUIRE(std::ranges::is_permutation(again.indexes, statements.indexes));
        BOOST_REQUIRE(std::ranges::is_permutation(again.views, statements.views));
    }, std::move(cfg)).get();
}

// The same for indexes that don't have a view, such as a vector index, for the
// options of CDC and for tags, which aren't a part of the statements.
SEASTAR_THREAD_TEST_CASE(test_definition_statements_without_views) {
    cql_test_config cfg;
    cfg.need_remote_proxy = true;
    do_with_cql_env_thread([] (cql_test_env& e) {
        for (const auto* statement : {
                "CREATE KEYSPACE ks2 WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': true}",
                "CREATE TABLE ks2.t (p int PRIMARY KEY, v vector<float, 3>, w vector<float, 4>, x int) "
                        "WITH cdc = {'enabled': true, 'preimage': 'full', 'postimage': true, 'ttl': 100000, 'delta': 'keys'}",
                "CREATE CUSTOM INDEX ON ks2.t (v) USING 'vector_index'",
                "CREATE CUSTOM INDEX \"Vec\" ON ks2.t (w) USING 'vector_index' WITH OPTIONS = {'similarity_function': 'DOT_PRODUCT'}"}) {
            e.execute_cql(statement).get();
        }
        const auto db = e.local_qp().db();
        const auto get = [&] {
            const auto saved = db::pitr::current_table_definition(db, *e.local_db().find_column_family("ks2", "t").schema()).get();
            return db::pitr::load_table_definition(db, saved, db.find_keyspace("ks2").metadata()->user_types()).get();
        };
        const auto before = get();
        const auto statements = db::pitr::to_statements(before, {});
        BOOST_REQUIRE_EQUAL(statements.indexes.size(), 2);
        BOOST_REQUIRE(statements.views.empty());
        BOOST_REQUIRE(statements.tags.empty());

        auto tagged = before;
        const std::map<sstring, sstring> tags{{"system:x", "it's"}, {"y", ""}};
        tagged.schema = schema_builder(before.schema).add_extension(db::tags_extension::NAME, ::make_shared<db::tags_extension>(tags)).build();
        const auto with_tags = db::pitr::to_statements(tagged, {});
        BOOST_REQUIRE(with_tags.tags == tags);
        BOOST_REQUIRE_EQUAL(with_tags.table, statements.table);

        e.execute_cql("DROP TABLE ks2.t").get();
        testlog.info("{}", statements.table);
        e.execute_cql(statements.table).get();
        for (const auto& statement : statements.indexes) {
            testlog.info("{}", statement);
            e.execute_cql(statement).get();
        }
        const auto after = get();
        // The schemas aren't equal because each vector index that is created
        // gets a new version, which isn't a part of its definition.
        BOOST_REQUIRE_EQUAL(after.schema->id(), before.schema->id());
        BOOST_REQUIRE(std::ranges::equal(after.schema->all_columns(), before.schema->all_columns()));
        const auto again = db::pitr::to_statements(after, {});
        BOOST_REQUIRE_EQUAL(again.table, statements.table);
        BOOST_REQUIRE(std::ranges::is_permutation(again.indexes, statements.indexes));
    }, std::move(cfg)).get();
}

// An Alternator table may have a name that CQL refuses, and CQL can't create its
// indexes: their keys are computed from the map with the attributes. Check that
// Alternator can create the same indexes from what is saved about them.
SEASTAR_THREAD_TEST_CASE(test_definition_of_alternator_table) {
    do_with_cql_env_thread([] (cql_test_env& e) {
        const auto& features = e.local_db().features();
        const sstring ks = "alternator_a.b-c";
        const auto base = schema_builder(this_smp_shard_count(), ks, "a.b-c")
                .with_column("p", utf8_type, column_kind::partition_key)
                .with_column("c", utf8_type, column_kind::clustering_key)
                .with_column(":attrs", map_type_impl::get_instance(utf8_type, bytes_type, true))
                .build();
        const auto indexes = rjson::parse(R"({
            "AttributeDefinitions": [{"AttributeName": "p", "AttributeType": "S"}, {"AttributeName": "c", "AttributeType": "S"},
                {"AttributeName": "x", "AttributeType": "N"}, {"AttributeName": "y", "AttributeType": "B"}],
            "GlobalSecondaryIndexes": [
                {"IndexName": "g.1", "KeySchema": [{"AttributeName": "x", "KeyType": "HASH"}], "Projection": {"ProjectionType": "ALL"},
                    "ProvisionedThroughput": {"ReadCapacityUnits": 3, "WriteCapacityUnits": 4}},
                {"IndexName": "g-2", "KeySchema": [{"AttributeName": "c", "KeyType": "HASH"}, {"AttributeName": "y", "KeyType": "RANGE"}], "Projection": {"ProjectionType": "ALL"}}],
            "LocalSecondaryIndexes": [
                {"IndexName": "lsi", "KeySchema": [{"AttributeName": "p", "KeyType": "HASH"}, {"AttributeName": "y", "KeyType": "RANGE"}], "Projection": {"ProjectionType": "ALL"}}]
        })");
        db::pitr::table_definition definition{.schema = base, .views = alternator::make_index_views(base, indexes, features)};
        BOOST_REQUIRE_EQUAL(definition.views.size(), 3);
        const auto index_views = definition.views;
        // A view that was created with CQL.
        schema_builder view(this_smp_shard_count(), ks, "by_c");
        view.with_column("c", utf8_type, column_kind::partition_key).with_column("p", utf8_type, column_kind::clustering_key);
        view.with_view_info(base, false, "c IS NOT NULL AND p IS NOT NULL");
        definition.views.push_back(view_ptr(view.build()));

        const auto statements = db::pitr::to_statements(definition, {});
        testlog.info("{}", statements.table);
        BOOST_REQUIRE(statements.table.starts_with("CREATE TABLE \"alternator_a.b-c\".\"a.b-c\" ("));
        BOOST_REQUIRE(statements.indexes.empty());
        BOOST_REQUIRE_EQUAL(statements.views.size(), 1);
        BOOST_REQUIRE(statements.views[0].starts_with("CREATE MATERIALIZED VIEW \"alternator_a.b-c\".by_c AS"));
        BOOST_REQUIRE(statements.alternator_indexes);
        const auto text = rjson::print(*statements.alternator_indexes);
        testlog.info("{}", text);
        const auto again = alternator::make_index_views(base, rjson::parse(text), features);
        BOOST_REQUIRE_EQUAL(again.size(), index_views.size());
        for (const auto& before : index_views) {
            const auto after = std::ranges::find(again, before->cf_name(), [] (const view_ptr& v) { return v->cf_name(); });
            BOOST_REQUIRE(after != again.end());
            BOOST_REQUIRE(std::ranges::equal((*after)->all_columns(), before->all_columns()));
            for (const auto& column : before->all_columns()) {
                BOOST_REQUIRE_EQUAL((*after)->get_column_definition(column.name())->is_computed(), column.is_computed());
            }
            BOOST_REQUIRE(*db::get_tags_of_table(*after) == *db::get_tags_of_table(before));
        }
    }).get();
}

BOOST_AUTO_TEST_SUITE_END()
