/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

// Tests of the choice of the format of new sstables: the
// `sstable_data_format` cluster config option, its
// resolution through the table, keyspace, and cluster scopes, the tables
// that ignore it, the test-only default, and the paths that convert a
// table: flush, compaction, and `upgradesstables`. Also tests of the
// cluster config options of the tunables of the Parquet writer and of
// `parquet_max_streamed_row_group_size_in_kb`.

#include <array>
#include <set>

#include <seastar/testing/test_case.hh>
#include <seastar/testing/thread_test_case.hh>

#include "compaction/compaction_manager.hh"
#include "db/cluster_config_manager.hh"
#include "db/config.hh"
#include "replica/database.hh"
#include "schema/schema_builder.hh"
#include "sstables/parquet/file_summary.hh"
#include "sstables/parquet/schema.hh"
#include "sstables/parquet/stats.hh"
#include "sstables/sstables.hh"
#include "sstables/sstables_manager.hh"
#include "sstables/version.hh"
#include "test/lib/cql_assertions.hh"
#include "test/lib/cql_test_env.hh"
#include "test/lib/eventually.hh"
#include "test/lib/exception_utils.hh"

namespace {

// The tests set the test-only default explicitly, so that they also pass
// when the suite runs with Parquet as the default.
cql_test_config make_config(sstring test_default = "native") {
    cql_test_config cfg;
    cfg.test_sstable_data_format_default = std::move(test_default);
    cfg.db_config->enable_create_table_with_compact_storage.set(true);
    return cfg;
}

// Runs a statement that changes cluster config, and waits until every shard
// sees the change. The cluster config manager refreshes its caches in the
// background.
void alter(cql_test_env& e, std::string_view statement) {
    e.execute_cql(statement).get();
    e.cluster_config_manager().local().refresh().get();
}

// The data format of a version: "parquet" for a Parquet Data file, and
// "native" otherwise, as in the `sstable_data_format` option.
sstring data_format_of(sstables::sstable_version_types v) {
    return sstables::has_parquet_data_file(v) ? "parquet" : "native";
}

sstring chosen_format(cql_test_env& e, std::string_view ks, std::string_view cf) {
    auto& t = e.local_db().find_column_family(ks, cf);
    return data_format_of(t.get_sstables_manager().choose_sstable_version(*t.schema()));
}

void flush(cql_test_env& e, std::string_view ks, std::string_view cf) {
    e.db().invoke_on_all([ks = sstring(ks), cf = sstring(cf)] (replica::database& db) {
        return db.flush(ks, cf);
    }).get();
}

// The data formats of the live sstables of a table, on all shards: "native",
// "parquet", or both.
std::set<sstring> formats_on_disk(cql_test_env& e, std::string_view ks, std::string_view cf) {
    return e.db().map_reduce0([ks = sstring(ks), cf = sstring(cf)] (replica::database& db) {
        std::set<sstring> formats;
        for (const auto& sst : *db.find_column_family(ks, cf).get_sstables()) {
            formats.insert(data_format_of(sst->get_version()));
        }
        return formats;
    }, std::set<sstring>{}, [] (auto a, const auto& b) {
        a.insert(b.begin(), b.end());
        return a;
    }).get();
}

const std::set<sstring> native_only{"native"};
const std::set<sstring> parquet_only{"parquet"};
const std::set<sstring> native_and_parquet{"native", "parquet"};

// The generations of the live sstables of a table, on all shards. A rewrite
// changes them.
std::set<sstables::generation_type> generations_on_disk(cql_test_env& e, std::string_view ks, std::string_view cf) {
    return e.db().map_reduce0([ks = sstring(ks), cf = sstring(cf)] (replica::database& db) {
        std::set<sstables::generation_type> generations;
        for (const auto& sst : *db.find_column_family(ks, cf).get_sstables()) {
            generations.insert(sst->generation());
        }
        return generations;
    }, std::set<sstables::generation_type>{}, [] (auto a, const auto& b) {
        a.insert(b.begin(), b.end());
        return a;
    }).get();
}

// What `nodetool upgradesstables` does for a table, without and with
// `--include-all-sstables`.
void upgrade_sstables(cql_test_env& e, std::string_view ks, std::string_view cf, bool include_all) {
    e.db().invoke_on_all([ks = sstring(ks), cf = sstring(cf), include_all] (replica::database& db) -> future<> {
        auto& t = db.find_column_family(ks, cf);
        co_await t.parallel_foreach_compaction_group_view([&] (compaction::compaction_group_view& ts) {
            return db.get_compaction_manager().perform_sstable_upgrade(nullptr, ts, !include_all, tasks::make_empty_task_info());
        });
    }).get();
}

void insert_rows(cql_test_env& e, std::string_view table, int from, int to) {
    for (int pk = from; pk < to; ++pk) {
        e.execute_cql(seastar::format("INSERT INTO {} (pk, v) VALUES ({}, {})", table, pk, pk * 10)).get();
    }
}

void require_rows(cql_test_env& e, std::string_view table, int count) {
    std::vector<std::vector<bytes_opt>> expected;
    for (int pk = 0; pk < count; ++pk) {
        expected.push_back({int32_type->decompose(pk), int32_type->decompose(pk * 10)});
    }
    assert_that(e.execute_cql(seastar::format("SELECT pk, v FROM {}", table)).get())
            .is_rows().with_rows_ignore_order(expected);
}

void create_keyspace_and_table(cql_test_env& e) {
    e.execute_cql("CREATE KEYSPACE tks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
    e.execute_cql("CREATE TABLE tks.t (pk int PRIMARY KEY, v int)").get();
}

}

SEASTAR_TEST_CASE(test_sstable_data_format_resolution) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        create_keyspace_and_table(e);
        e.execute_cql("CREATE TABLE tks.other (pk int PRIMARY KEY, v int)").get();
        e.execute_cql("CREATE KEYSPACE tks2 WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        e.execute_cql("CREATE TABLE tks2.t (pk int PRIMARY KEY, v int)").get();

        BOOST_REQUIRE(chosen_format(e, "tks", "t") == "native");

        alter(e, "ALTER CLUSTER WITH sstable_data_format = 'parquet'");
        BOOST_REQUIRE(chosen_format(e, "tks", "t") == "parquet");
        BOOST_REQUIRE(chosen_format(e, "tks2", "t") == "parquet");

        // The keyspace scope wins over the cluster scope.
        alter(e, "ALTER KEYSPACE tks WITH sstable_data_format = 'native'");
        BOOST_REQUIRE(chosen_format(e, "tks", "t") == "native");
        BOOST_REQUIRE(chosen_format(e, "tks", "other") == "native");
        BOOST_REQUIRE(chosen_format(e, "tks2", "t") == "parquet");

        // The table scope wins over the keyspace scope.
        alter(e, "ALTER TABLE tks.t WITH sstable_data_format = 'parquet'");
        BOOST_REQUIRE(chosen_format(e, "tks", "t") == "parquet");
        BOOST_REQUIRE(chosen_format(e, "tks", "other") == "native");

        // Removing an override falls back to the next scope.
        alter(e, "ALTER TABLE tks.t WITH sstable_data_format = NULL");
        BOOST_REQUIRE(chosen_format(e, "tks", "t") == "native");
        alter(e, "ALTER KEYSPACE tks WITH sstable_data_format = NULL");
        BOOST_REQUIRE(chosen_format(e, "tks", "t") == "parquet");
        alter(e, "ALTER CLUSTER WITH sstable_data_format = NULL");
        BOOST_REQUIRE(chosen_format(e, "tks", "t") == "native");
        BOOST_REQUIRE(chosen_format(e, "tks2", "t") == "native");

        // The table scope alone, and in CREATE TABLE.
        alter(e, "ALTER TABLE tks.t WITH sstable_data_format = 'parquet'");
        BOOST_REQUIRE(chosen_format(e, "tks", "t") == "parquet");
        BOOST_REQUIRE(chosen_format(e, "tks", "other") == "native");
        alter(e, "CREATE TABLE tks.created (pk int PRIMARY KEY, v int) WITH sstable_data_format = 'parquet'");
        BOOST_REQUIRE(chosen_format(e, "tks", "created") == "parquet");
    }, make_config());
}

SEASTAR_TEST_CASE(test_sstable_data_format_rejects_invalid_values) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        create_keyspace_and_table(e);
        const auto invalid = exception_predicate::message_contains("'native' or 'parquet'");
        for (const auto& value : {"'orc'", "'Parquet'", "''", "1", "true"}) {
            BOOST_REQUIRE_EXCEPTION(e.execute_cql(seastar::format("ALTER CLUSTER WITH sstable_data_format = {}", value)).get(), std::exception, invalid);
            BOOST_REQUIRE_EXCEPTION(e.execute_cql(seastar::format("ALTER KEYSPACE tks WITH sstable_data_format = {}", value)).get(), std::exception, invalid);
            BOOST_REQUIRE_EXCEPTION(e.execute_cql(seastar::format("ALTER TABLE tks.t WITH sstable_data_format = {}", value)).get(), std::exception, invalid);
        }
        e.cluster_config_manager().local().refresh().get();
        BOOST_REQUIRE(chosen_format(e, "tks", "t") == "native");
    }, make_config());
}

// The option's cluster feature gates it: until every node knows the option,
// it cannot be set, and the test-only default has no effect either.
SEASTAR_TEST_CASE(test_sstable_data_format_waits_for_its_feature) {
    auto cfg = make_config("parquet");
    cfg.disabled_features.emplace("CLUSTER_CONFIG_SSTABLE_DATA_FORMAT");
    return do_with_cql_env_thread([] (cql_test_env& e) {
        create_keyspace_and_table(e);
        const auto unsupported = exception_predicate::message_contains("is not yet supported by this cluster");
        BOOST_REQUIRE_EXCEPTION(e.execute_cql("ALTER CLUSTER WITH sstable_data_format = 'parquet'").get(), std::exception, unsupported);
        BOOST_REQUIRE_EXCEPTION(e.execute_cql("ALTER KEYSPACE tks WITH sstable_data_format = 'parquet'").get(), std::exception, unsupported);
        BOOST_REQUIRE_EXCEPTION(e.execute_cql("ALTER TABLE tks.t WITH sstable_data_format = 'parquet'").get(), std::exception, unsupported);
        BOOST_REQUIRE(chosen_format(e, "tks", "t") == "native");
    }, std::move(cfg));
}

SEASTAR_TEST_CASE(test_sstable_data_format_ignored_by_system_and_compact_storage_tables) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        create_keyspace_and_table(e);
        e.execute_cql("CREATE TABLE tks.compact (pk int PRIMARY KEY, v int) WITH COMPACT STORAGE").get();
        e.execute_cql("CREATE TABLE tks.dense (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH COMPACT STORAGE").get();
        alter(e, "ALTER CLUSTER WITH sstable_data_format = 'parquet'");
        alter(e, "ALTER TABLE tks.compact WITH sstable_data_format = 'parquet'");

        BOOST_REQUIRE(chosen_format(e, "tks", "t") == "parquet");
        BOOST_REQUIRE(chosen_format(e, "tks", "compact") == "native");
        BOOST_REQUIRE(chosen_format(e, "tks", "dense") == "native");
        for (const auto& [ks, cf] : {std::pair{"system", "local"}, {"system_schema", "tables"}, {"system_distributed", "cdc_streams_descriptions_v2"}, {"system_auth", "roles"}}) {
            if (!e.local_db().has_schema(ks, cf)) {
                continue;
            }
            BOOST_TEST_MESSAGE(seastar::format("checking {}.{}", ks, cf));
            BOOST_REQUIRE(chosen_format(e, ks, cf) == "native");
        }

        insert_rows(e, "tks.compact", 0, 10);
        flush(e, "tks", "compact");
        BOOST_REQUIRE(formats_on_disk(e, "tks", "compact") == native_only);
        require_rows(e, "tks.compact", 10);

        flush(e, "system", "local");
        BOOST_REQUIRE(formats_on_disk(e, "system", "local") == native_only);

        // A column name whose metadata field names are longer than a reader
        // accepts. The longest prefix of a metadata field name is
        // `_scylla_tomb_deletion_time_`.
        auto with_column = [] (std::string name) {
            return schema_builder(this_smp_shard_count(), "tks", "long")
                    .with_column("pk", int32_type, column_kind::partition_key)
                    .with_column(to_bytes(name), int32_type)
                    .build();
        };
        const size_t max = sstables::parquet::max_name_size - std::string_view("_scylla_tomb_deletion_time_").size();
        BOOST_REQUIRE(sstables::sstables_manager::may_use_parquet(*with_column(std::string(max, 'a'))));
        BOOST_REQUIRE(!sstables::sstables_manager::may_use_parquet(*with_column(std::string(max + 1, 'a'))));
    }, make_config());
}

// Flush, compaction, and reads follow the option, and a table may hold
// sstables of both formats at once.
SEASTAR_TEST_CASE(test_sstable_data_format_takes_effect_on_the_next_sstable) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        create_keyspace_and_table(e);

        insert_rows(e, "tks.t", 0, 10);
        flush(e, "tks", "t");
        BOOST_REQUIRE(formats_on_disk(e, "tks", "t") == native_only);

        alter(e, "ALTER TABLE tks.t WITH sstable_data_format = 'parquet'");
        // Existing sstables stay as they are.
        BOOST_REQUIRE(formats_on_disk(e, "tks", "t") == native_only);
        insert_rows(e, "tks.t", 10, 20);
        flush(e, "tks", "t");
        BOOST_REQUIRE(formats_on_disk(e, "tks", "t") == native_and_parquet);
        require_rows(e, "tks.t", 20);

        // Switching back gives the native format again.
        alter(e, "ALTER TABLE tks.t WITH sstable_data_format = 'native'");
        insert_rows(e, "tks.t", 20, 30);
        flush(e, "tks", "t");
        BOOST_REQUIRE(formats_on_disk(e, "tks", "t") == native_and_parquet);
        require_rows(e, "tks.t", 30);

        // A compaction writes the format of the table's choice.
        alter(e, "ALTER TABLE tks.t WITH sstable_data_format = 'parquet'");
        e.db().invoke_on_all([] (replica::database& db) {
            return db.find_column_family("tks", "t").compact_all_sstables(tasks::make_empty_task_info());
        }).get();
        BOOST_REQUIRE(formats_on_disk(e, "tks", "t") == parquet_only);
        require_rows(e, "tks.t", 30);
    }, make_config());
}

SEASTAR_TEST_CASE(test_upgradesstables_converts_both_ways) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        create_keyspace_and_table(e);
        for (int i = 0; i < 3; ++i) {
            insert_rows(e, "tks.t", i * 10, i * 10 + 10);
            flush(e, "tks", "t");
        }
        BOOST_REQUIRE(formats_on_disk(e, "tks", "t") == native_only);

        alter(e, "ALTER TABLE tks.t WITH sstable_data_format = 'parquet'");
        upgrade_sstables(e, "tks", "t", false);
        BOOST_REQUIRE(formats_on_disk(e, "tks", "t") == parquet_only);
        require_rows(e, "tks.t", 30);

        // Nothing is left to convert, so a plain upgrade rewrites nothing.
        auto generations = generations_on_disk(e, "tks", "t");
        upgrade_sstables(e, "tks", "t", false);
        BOOST_REQUIRE(generations_on_disk(e, "tks", "t") == generations);

        // --include-all-sstables rewrites every sstable, in the same format.
        upgrade_sstables(e, "tks", "t", true);
        auto rewritten = generations_on_disk(e, "tks", "t");
        BOOST_REQUIRE(!rewritten.empty());
        for (const auto& g : rewritten) {
            BOOST_REQUIRE(!generations.contains(g));
        }
        BOOST_REQUIRE(formats_on_disk(e, "tks", "t") == parquet_only);

        alter(e, "ALTER TABLE tks.t WITH sstable_data_format = NULL");
        upgrade_sstables(e, "tks", "t", false);
        BOOST_REQUIRE(formats_on_disk(e, "tks", "t") == native_only);
        require_rows(e, "tks.t", 30);
    }, make_config());
}

// Scrub in a mode that rewrites sstables follows the table's choice of
// format, as every compaction does: it scrubs a Parquet sstable into a
// Parquet sstable, and converts a native one. The validate mode rewrites
// nothing.
SEASTAR_TEST_CASE(test_scrub_follows_the_table_choice) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        create_keyspace_and_table(e);
        // A regular compaction would replace the sstables that the test
        // compares before and after the validation.
        e.db().invoke_on_all([] (replica::database& db) {
            return db.find_column_family("tks", "t").disable_auto_compaction();
        }).get();
        alter(e, "ALTER TABLE tks.t WITH sstable_data_format = 'parquet'");
        insert_rows(e, "tks.t", 0, 10);
        flush(e, "tks", "t");
        alter(e, "ALTER TABLE tks.t WITH sstable_data_format = 'native'");
        insert_rows(e, "tks.t", 10, 20);
        flush(e, "tks", "t");
        BOOST_REQUIRE(formats_on_disk(e, "tks", "t") == native_and_parquet);

        auto scrub = [&] (compaction::compaction_type_options::scrub::mode mode) {
            e.db().invoke_on_all([mode] (replica::database& db) -> future<> {
                auto& t = db.find_column_family("tks", "t");
                co_await t.parallel_foreach_compaction_group_view([&] (compaction::compaction_group_view& ts) -> future<> {
                    compaction::compaction_type_options::scrub opts = {.operation_mode = mode};
                    auto stats = co_await db.get_compaction_manager().perform_sstable_scrub(ts, opts, tasks::make_empty_task_info());
                    if (stats && stats->validation_errors) {
                        throw std::runtime_error(seastar::format("{} validation errors", stats->validation_errors));
                    }
                });
            }).get();
        };

        const auto generations = generations_on_disk(e, "tks", "t");
        scrub(compaction::compaction_type_options::scrub::mode::validate);
        BOOST_REQUIRE(generations_on_disk(e, "tks", "t") == generations);
        BOOST_REQUIRE(formats_on_disk(e, "tks", "t") == native_and_parquet);

        alter(e, "ALTER TABLE tks.t WITH sstable_data_format = 'parquet'");
        scrub(compaction::compaction_type_options::scrub::mode::skip);
        BOOST_REQUIRE(formats_on_disk(e, "tks", "t") == parquet_only);
        require_rows(e, "tks.t", 20);

        scrub(compaction::compaction_type_options::scrub::mode::abort);
        BOOST_REQUIRE(formats_on_disk(e, "tks", "t") == parquet_only);
        require_rows(e, "tks.t", 20);
    }, make_config());
}

// A materialized view or a secondary index has no table scope of its own,
// and follows the table scope of its base table.
SEASTAR_TEST_CASE(test_views_and_indexes_of_a_parquet_table) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        create_keyspace_and_table(e);
        e.execute_cql("CREATE MATERIALIZED VIEW tks.mv AS SELECT pk, v FROM tks.t WHERE v IS NOT NULL AND pk IS NOT NULL PRIMARY KEY (v, pk)").get();
        e.execute_cql("CREATE INDEX t_v ON tks.t (v)").get();

        BOOST_REQUIRE_EXCEPTION(e.execute_cql("ALTER MATERIALIZED VIEW tks.mv WITH sstable_data_format = 'parquet'").get(), std::exception,
                exception_predicate::message_contains("not supported on materialized views"));

        alter(e, "ALTER TABLE tks.t WITH sstable_data_format = 'parquet'");
        BOOST_REQUIRE(chosen_format(e, "tks", "mv") == "parquet");
        BOOST_REQUIRE(chosen_format(e, "tks", "t_v_index") == "parquet");

        insert_rows(e, "tks.t", 0, 20);
        eventually([&] {
            auto rows = e.execute_cql("SELECT pk FROM tks.mv").get();
            assert_that(rows).is_rows().with_size(20);
        });
        eventually([&] {
            assert_that(e.execute_cql("SELECT pk, v FROM tks.t WHERE v = 70").get())
                    .is_rows().with_rows({{int32_type->decompose(7), int32_type->decompose(70)}});
        });
        for (const auto& cf : {"t", "mv", "t_v_index"}) {
            flush(e, "tks", cf);
            BOOST_REQUIRE(formats_on_disk(e, "tks", cf) == parquet_only);
        }

        assert_that(e.execute_cql("SELECT pk FROM tks.mv WHERE v = 130").get())
                .is_rows().with_rows({{int32_type->decompose(13)}});
        assert_that(e.execute_cql("SELECT pk, v FROM tks.t WHERE v = 70").get())
                .is_rows().with_rows({{int32_type->decompose(7), int32_type->decompose(70)}});
        require_rows(e, "tks.t", 20);
    }, make_config());
}

// The test-only default makes Parquet the default for the tables that do not
// choose a format, and a stored override wins over it.
SEASTAR_TEST_CASE(test_test_only_default) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        create_keyspace_and_table(e);
        BOOST_REQUIRE(chosen_format(e, "tks", "t") == "parquet");
        BOOST_REQUIRE(chosen_format(e, "system", "local") == "native");

        insert_rows(e, "tks.t", 0, 10);
        flush(e, "tks", "t");
        BOOST_REQUIRE(formats_on_disk(e, "tks", "t") == parquet_only);
        require_rows(e, "tks.t", 10);

        alter(e, "ALTER TABLE tks.t WITH sstable_data_format = 'native'");
        BOOST_REQUIRE(chosen_format(e, "tks", "t") == "native");

        // The override of one table leaves the default of the others.
        e.execute_cql("CREATE TABLE tks.other (pk int PRIMARY KEY, v int)").get();
        BOOST_REQUIRE(chosen_format(e, "tks", "other") == "parquet");
    }, make_config("parquet"));
}

namespace {

// The tunables of the Parquet writer of a new sstable of a table, in KiB, as
// the sstables manager resolves them: row group, page set, minimum page, and
// dictionary page limit.
std::array<uint64_t, 4> tunables_in_kb(cql_test_env& e, std::string_view ks, std::string_view cf) {
    auto& t = e.local_db().find_column_family(ks, cf);
    auto cfg = t.get_sstables_manager().configure_writer("test");
    t.get_sstables_manager().resolve_parquet_writer_tunables(*t.schema(), cfg);
    return {*cfg.parquet_row_group_size >> 10, *cfg.parquet_page_set_size >> 10,
            *cfg.parquet_min_page_size >> 10, *cfg.parquet_dictionary_page_limit >> 10};
}

using kb = std::array<uint64_t, 4>;

}

// The tunables of the Parquet writer resolve through the table, its keyspace,
// and the cluster, like the format, and a view follows its base table.
SEASTAR_TEST_CASE(test_parquet_writer_tunables_resolution) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        create_keyspace_and_table(e);
        e.execute_cql("CREATE MATERIALIZED VIEW tks.mv AS SELECT pk, v FROM tks.t WHERE v IS NOT NULL AND pk IS NOT NULL PRIMARY KEY (v, pk)").get();
        e.execute_cql("CREATE TABLE tks.other (pk int PRIMARY KEY, v int)").get();
        BOOST_REQUIRE(tunables_in_kb(e, "tks", "t") == (kb{1024, 128, 8, 4}));

        alter(e, "ALTER CLUSTER WITH parquet_row_group_size_in_kb = 4096");
        alter(e, "ALTER CLUSTER WITH parquet_page_set_size_in_kb = 64");
        alter(e, "ALTER KEYSPACE tks WITH parquet_page_set_size_in_kb = 32 AND parquet_min_page_size_in_kb = 2");
        alter(e, "ALTER TABLE tks.t WITH parquet_min_page_size_in_kb = 1 AND parquet_dictionary_page_size_limit_in_kb = 0");
        BOOST_REQUIRE(tunables_in_kb(e, "tks", "t") == (kb{4096, 32, 1, 0}));
        BOOST_REQUIRE(tunables_in_kb(e, "tks", "mv") == (kb{4096, 32, 1, 0}));
        BOOST_REQUIRE(tunables_in_kb(e, "tks", "other") == (kb{4096, 32, 2, 4}));

        // A value that a writer config sets wins over the table's.
        auto& t = e.local_db().find_column_family("tks", "t");
        auto cfg = t.get_sstables_manager().configure_writer("test");
        cfg.parquet_page_set_size = 1;
        t.get_sstables_manager().resolve_parquet_writer_tunables(*t.schema(), cfg);
        BOOST_REQUIRE_EQUAL(*cfg.parquet_page_set_size, 1u);
        BOOST_REQUIRE_EQUAL(*cfg.parquet_min_page_size, 1u << 10);

        alter(e, "ALTER TABLE tks.t WITH parquet_min_page_size_in_kb = NULL AND parquet_dictionary_page_size_limit_in_kb = NULL");
        alter(e, "ALTER KEYSPACE tks WITH parquet_page_set_size_in_kb = NULL AND parquet_min_page_size_in_kb = NULL");
        alter(e, "ALTER CLUSTER WITH parquet_row_group_size_in_kb = NULL");
        alter(e, "ALTER CLUSTER WITH parquet_page_set_size_in_kb = NULL");
        BOOST_REQUIRE(tunables_in_kb(e, "tks", "t") == (kb{1024, 128, 8, 4}));
    }, make_config());
}

SEASTAR_TEST_CASE(test_parquet_writer_tunables_reject_values_out_of_range) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        create_keyspace_and_table(e);
        const auto out_of_range = exception_predicate::message_contains("expected an integer between");
        for (const auto& [option, max] : {std::pair{"parquet_row_group_size_in_kb", 1048576}, {"parquet_page_set_size_in_kb", 1024},
                {"parquet_min_page_size_in_kb", 1024}, {"parquet_dictionary_page_size_limit_in_kb", 1024},
                {"parquet_max_streamed_row_group_size_in_kb", 1048576}}) {
            for (const auto value : {-1, max + 1}) {
                BOOST_REQUIRE_EXCEPTION(e.execute_cql(seastar::format("ALTER TABLE tks.t WITH {} = {}", option, value)).get(), std::exception, out_of_range);
            }
            e.execute_cql(seastar::format("ALTER TABLE tks.t WITH {} = {}", option, max)).get();
        }
        // A row group or a page set of 0 would make every row a row group.
        const auto below_one = exception_predicate::message_contains("expected an integer between 1 and");
        for (const auto* option : {"parquet_row_group_size_in_kb", "parquet_page_set_size_in_kb"}) {
            BOOST_REQUIRE_EXCEPTION(e.execute_cql(seastar::format("ALTER TABLE tks.t WITH {} = 0", option)).get(), std::exception, below_one);
        }
        alter(e, "ALTER TABLE tks.t WITH parquet_row_group_size_in_kb = 1");
        BOOST_REQUIRE(tunables_in_kb(e, "tks", "t") == (kb{1, 1024, 1024, 1024}));
    }, make_config());
}

namespace {

uint64_t max_streamed_row_group_size_in_kb(cql_test_env& e, std::string_view ks, std::string_view cf) {
    auto& t = e.local_db().find_column_family(ks, cf);
    return t.get_sstables_manager().parquet_max_streamed_row_group_size(*t.schema()) >> 10;
}

// The row groups of the live Parquet sstables of a table, on all shards.
uint64_t row_groups_on_disk(cql_test_env& e, std::string_view ks, std::string_view cf) {
    return e.db().map_reduce0([ks = sstring(ks), cf = sstring(cf)] (replica::database& db) {
        uint64_t row_groups = 0;
        for (const auto& sst : *db.find_column_family(ks, cf).get_sstables()) {
            row_groups += sst->get_parquet_file_summary().row_groups();
        }
        return row_groups;
    }, uint64_t(0), std::plus<>()).get();
}

// The row groups that sequential reads have streamed, on all shards.
uint64_t streamed_row_groups(cql_test_env& e) {
    return e.db().map_reduce0([] (replica::database&) {
        return sstables::parquet::local_shard_stats.streamed_row_groups;
    }, uint64_t(0), std::plus<>()).get();
}

void compact(cql_test_env& e, std::string_view ks, std::string_view cf) {
    e.db().invoke_on_all([ks = sstring(ks), cf = sstring(cf)] (replica::database& db) {
        return db.find_column_family(ks, cf).compact_all_sstables(tasks::make_empty_task_info());
    }).get();
}

}

// `parquet_max_streamed_row_group_size_in_kb` resolves like the tunables of
// the writer, and sets the largest row group that a compaction streams.
SEASTAR_TEST_CASE(test_parquet_max_streamed_row_group_size) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        create_keyspace_and_table(e);
        e.execute_cql("CREATE MATERIALIZED VIEW tks.mv AS SELECT pk, v FROM tks.t WHERE v IS NOT NULL AND pk IS NOT NULL PRIMARY KEY (v, pk)").get();
        e.execute_cql("CREATE TABLE tks.other (pk int PRIMARY KEY, v int)").get();
        BOOST_REQUIRE_EQUAL(max_streamed_row_group_size_in_kb(e, "tks", "t"), 2048u);

        alter(e, "ALTER CLUSTER WITH parquet_max_streamed_row_group_size_in_kb = 8192");
        alter(e, "ALTER KEYSPACE tks WITH parquet_max_streamed_row_group_size_in_kb = 4096");
        BOOST_REQUIRE_EQUAL(max_streamed_row_group_size_in_kb(e, "tks", "t"), 4096u);
        alter(e, "ALTER TABLE tks.t WITH parquet_max_streamed_row_group_size_in_kb = 0");
        BOOST_REQUIRE_EQUAL(max_streamed_row_group_size_in_kb(e, "tks", "t"), 0u);
        BOOST_REQUIRE_EQUAL(max_streamed_row_group_size_in_kb(e, "tks", "mv"), 0u);
        BOOST_REQUIRE_EQUAL(max_streamed_row_group_size_in_kb(e, "tks", "other"), 4096u);
        alter(e, "ALTER TABLE tks.t WITH parquet_max_streamed_row_group_size_in_kb = NULL");
        alter(e, "ALTER KEYSPACE tks WITH parquet_max_streamed_row_group_size_in_kb = NULL");
        alter(e, "ALTER CLUSTER WITH parquet_max_streamed_row_group_size_in_kb = NULL");
        BOOST_REQUIRE_EQUAL(max_streamed_row_group_size_in_kb(e, "tks", "t"), 2048u);

        // Row groups of about 1 KiB, so that each sstable has several.
        alter(e, "ALTER TABLE tks.t WITH sstable_data_format = 'parquet' AND parquet_row_group_size_in_kb = 1 "
                "AND parquet_page_set_size_in_kb = 1");
        insert_rows(e, "tks.t", 0, 1000);
        flush(e, "tks", "t");
        BOOST_REQUIRE(formats_on_disk(e, "tks", "t") == parquet_only);

        // With the default, a compaction streams every row group.
        auto row_groups = row_groups_on_disk(e, "tks", "t");
        BOOST_REQUIRE_GT(row_groups, smp::count);
        auto before = streamed_row_groups(e);
        compact(e, "tks", "t");
        BOOST_REQUIRE_EQUAL(streamed_row_groups(e) - before, row_groups);

        // With 0, it streams none, and reads them page by page.
        alter(e, "ALTER TABLE tks.t WITH parquet_max_streamed_row_group_size_in_kb = 0");
        const auto generations = generations_on_disk(e, "tks", "t");
        before = streamed_row_groups(e);
        compact(e, "tks", "t");
        BOOST_REQUIRE(generations_on_disk(e, "tks", "t") != generations);
        BOOST_REQUIRE_EQUAL(streamed_row_groups(e), before);
        require_rows(e, "tks.t", 1000);
    }, make_config());
}
