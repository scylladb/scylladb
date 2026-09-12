/*
 * Copyright (C) 2015-present-2020 ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */


#include "locator/abstract_replication_strategy.hh"
#include "locator/tablets.hh"
#include "replica/tablets.hh"
#include "service/storage_service.hh"
#include <boost/test/unit_test.hpp>
#include <boost/multiprecision/cpp_int.hpp>

#include <fmt/ranges.h>
#include <fmt/std.h>

#include <seastar/net/inet_address.hh>

#undef SEASTAR_TESTING_MAIN
#include <seastar/testing/test_case.hh>
#include <seastar/testing/thread_test_case.hh>
#include "test/lib/cql_test_env.hh"
#include "test/lib/cql_assertions.hh"
#include "test/lib/eventually.hh"
#include "test/lib/log.hh"
#include "test/lib/test_utils.hh"
#include "test/lib/eventually.hh"
#include "utils/error_injection.hh"
#include "service/cas_shard.hh"

#include <seastar/core/future-util.hh>
#include <seastar/core/sleep.hh>
#include "transport/messages/result_message.hh"
#include "transport/messages/result_message_base.hh"
#include "types/types.hh"
#include "utils/assert.hh"
#include "utils/big_decimal.hh"
#include "types/map.hh"
#include "types/list.hh"
#include "types/set.hh"
#include "types/vector.hh"
#include "db/config.hh"
#include "db/extensions.hh"
#include "auth/authenticated_user.hh"
#include "service/client_state.hh"
#include "cql3/cql_config.hh"
#include "test/lib/exception_utils.hh"
#include "service/qos/qos_common.hh"
#include "utils/rjson.hh"
#include "schema/schema_builder.hh"
#include "service/migration_manager.hh"
#include <boost/regex.hpp>
#include "service/qos/qos_common.hh"
#include "utils/UUID_gen.hh"
#include "tombstone_gc_extension.hh"
#include "db/tags/extension.hh"
#include "cdc/cdc_extension.hh"
#include "db/paxos_grace_seconds_extension.hh"
#include "db/per_partition_rate_limit_extension.hh"
#include "replica/schema_describe_helper.hh"
#include "sstables/sstables.hh"
#include "replica/distributed_loader.hh"
#include "compaction/compaction_manager.hh"
#include "service/query_state.hh"
#include "service_permit.hh"
#include "db/cluster_config_registry.hh"
#include "locator/token_metadata.hh"
#include "locator/topology.hh"
#include <seastar/core/smp.hh>
#include "replica/database.hh"
#include "service/raft/raft_group0_client.hh"
#include "cql3/query_processor.hh"


BOOST_AUTO_TEST_SUITE(cql_query_test)

using namespace std::literals::chrono_literals;
using namespace tests;

// All create_statement cells of a multi-row describe (e.g. DESC SCHEMA), in row order.
static std::vector<sstring> describe_create_statements(cql_test_env& e, std::string_view query) {
    auto msg = e.execute_cql(query).get();
    auto rows = dynamic_pointer_cast<cql_transport::messages::result_message::rows>(msg);
    BOOST_REQUIRE(rows);

    std::vector<sstring> result;
    for (const auto& row : rows->rs().result_set().rows()) {
        BOOST_REQUIRE_EQUAL(row.size(), 4);
        if (row[3]) {
            result.push_back(value_cast<sstring>(utf8_type->deserialize(*row[3])));
        }
    }
    return result;
}

SEASTAR_TEST_CASE(test_alter_cluster_without_auth_enabled_is_allowed) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        BOOST_REQUIRE_NO_THROW(e.execute_cql("ALTER CLUSTER WITH auto_repair_enabled = true").get());
    });
}

SEASTAR_TEST_CASE(test_registry_backed_cluster_config_statements_reject_when_feature_is_disabled) {
    cql_test_config cfg;
    cfg.disabled_features.emplace("CLUSTER_CONFIG");

    return do_with_cql_env_thread([](cql_test_env& e) {
        auto feature_disabled = [] (const exceptions::invalid_request_exception& ex) {
            return std::string_view(ex.what()).find("Cluster config option 'auto_repair_enabled' is not yet supported by this cluster") != std::string_view::npos;
        };

        BOOST_REQUIRE_EXCEPTION(
            e.execute_cql("ALTER CLUSTER WITH auto_repair_enabled = true").get(),
            exceptions::invalid_request_exception,
            feature_disabled);

        e.execute_cql("CREATE KEYSPACE ks_cfg_disabled WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();

        BOOST_REQUIRE_EXCEPTION(
            e.execute_cql("CREATE TABLE ks_cfg_disabled.tbl (pk int PRIMARY KEY) WITH auto_repair_enabled = true").get(),
            exceptions::invalid_request_exception,
            feature_disabled);

        e.execute_cql("CREATE TABLE ks_cfg_disabled.tbl (pk int PRIMARY KEY)").get();

        BOOST_REQUIRE_EXCEPTION(
            e.execute_cql("ALTER KEYSPACE ks_cfg_disabled WITH auto_repair_enabled = true").get(),
            exceptions::invalid_request_exception,
            feature_disabled);

        BOOST_REQUIRE_EXCEPTION(
            e.execute_cql("ALTER TABLE ks_cfg_disabled.tbl WITH auto_repair_enabled = true").get(),
            exceptions::invalid_request_exception,
            feature_disabled);

        // DESCRIBE mirrors the write side: with the feature disabled, no registry option
        // is described at any scope, not even as a commented-out default.
        for (const auto& query : {"DESCRIBE KEYSPACE ks_cfg_disabled", "DESCRIBE TABLE ks_cfg_disabled.tbl", "DESCRIBE SCHEMA"}) {
            for (const auto& stmt : describe_create_statements(e, query)) {
                BOOST_REQUIRE_MESSAGE(stmt.find("auto_repair_enabled") == sstring::npos,
                        seastar::format("{} described a registry option while the feature is disabled: {}", query, stmt));
            }
        }
    }, cfg);
}

// No shipping option supports the node-oriented scopes yet, so we inject a test-only option
// to exercise the ALTER DATACENTER/RACK/NODE paths. Verifies that each node-oriented write is
// schema-backed (bumps the global schema version), persists its value out-of-band in the
// matching scylla_datacenters/scylla_racks/scylla_nodes config table, and - because it never
// raises a per-table schema-change notification - leaves an unrelated table's prepared
// statement valid.
SEASTAR_TEST_CASE(test_alter_node_oriented_scopes_persist_and_bump_version_without_invalidation) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        static constexpr auto node_oriented_scopes = db::cluster_config_registry::scope_set::of<
                db::cluster_config_registry::scope::cluster,
                db::cluster_config_registry::scope::datacenter,
                db::cluster_config_registry::scope::rack,
                db::cluster_config_registry::scope::node>();
        db::cluster_config_registry::add_test_only_option_on_all_shards(e.get_feature_service(), db::cluster_config_registry::option{
            .name = "test_node_only_option",
            .scopes = node_oriented_scopes,
            .default_value = int64_t(0),
        }).get();
        auto clear_test_options = defer([] noexcept {
            db::cluster_config_registry::clear_test_only_options_on_all_shards().get();
        });

        const auto& topo = e.shared_token_metadata().local().get()->get_topology();
        const sstring dc = topo.get_datacenter();
        const sstring rack = topo.get_rack();
        const auto node_uuid = topo.my_host_id().uuid();

        auto configs_type = map_type_impl::get_instance(utf8_type, utf8_type, false);
        auto global_version = [&] { return e.db().local().get_version(); };
        auto expect_configs = [&] (sstring query, sstring value) {
            assert_that(e.execute_cql(query).get())
                .is_rows().with_rows({{
                    {configs_type->decompose(make_map_value(configs_type, map_type_impl::native_type({
                        {sstring("test_node_only_option"), value},
                    })))}
                }});
        };

        e.execute_cql("CREATE KEYSPACE ks_node WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        e.execute_cql("CREATE TABLE ks_node.tbl (pk int PRIMARY KEY, v int)").get();
        auto prepared = e.prepare("SELECT * FROM ks_node.tbl WHERE pk = 0").get();

        // Datacenter scope.
        auto before = global_version();
        e.execute_cql(seastar::format("ALTER DATACENTER \"{}\" WITH test_node_only_option = 7", dc)).get();
        BOOST_REQUIRE_NE(global_version(), before);
        expect_configs(seastar::format("SELECT configs FROM system_schema.scylla_datacenters WHERE dc_name = '{}'", dc), "7");

        // Rack scope.
        before = global_version();
        e.execute_cql(seastar::format("ALTER RACK \"{}\" \"{}\" WITH test_node_only_option = 8", dc, rack)).get();
        BOOST_REQUIRE_NE(global_version(), before);
        expect_configs(seastar::format("SELECT configs FROM system_schema.scylla_racks WHERE dc_name = '{}' AND rack_name = '{}'", dc, rack), "8");

        // Node scope.
        before = global_version();
        e.execute_cql(seastar::format("ALTER NODE {} WITH test_node_only_option = 9", node_uuid)).get();
        BOOST_REQUIRE_NE(global_version(), before);
        expect_configs(seastar::format("SELECT configs FROM system_schema.scylla_nodes WHERE host_id = {}", node_uuid), "9");

        // None of the node-oriented writes raise a per-table notification, so the prepared
        // statement on an unrelated table is still valid.
        BOOST_REQUIRE_NO_THROW(e.execute_prepared(prepared, {}).get());
    });
}

// Verifies that the node-oriented ALTER statements validate the scope target against the live
// topology and reject datacenters/racks/nodes that do not exist.
SEASTAR_TEST_CASE(test_alter_node_oriented_scopes_reject_unknown_targets) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        static constexpr auto node_oriented_scopes = db::cluster_config_registry::scope_set::of<
                db::cluster_config_registry::scope::cluster,
                db::cluster_config_registry::scope::datacenter,
                db::cluster_config_registry::scope::rack,
                db::cluster_config_registry::scope::node>();
        db::cluster_config_registry::add_test_only_option_on_all_shards(e.get_feature_service(), db::cluster_config_registry::option{
            .name = "test_node_only_option",
            .scopes = node_oriented_scopes,
            .default_value = int64_t(0),
        }).get();
        auto clear_test_options = defer([] noexcept {
            db::cluster_config_registry::clear_test_only_options_on_all_shards().get();
        });

        const auto& topo = e.shared_token_metadata().local().get()->get_topology();
        const sstring dc = topo.get_datacenter();

        auto missing_target = [] (std::string_view fragment) {
            return [fragment] (const exceptions::invalid_request_exception& ex) {
                return std::string_view(ex.what()).find(fragment) != std::string_view::npos;
            };
        };

        BOOST_REQUIRE_EXCEPTION(
            e.execute_cql("ALTER DATACENTER no_such_dc WITH test_node_only_option = 1").get(),
            exceptions::invalid_request_exception,
            missing_target("does not exist"));

        BOOST_REQUIRE_EXCEPTION(
            e.execute_cql(seastar::format("ALTER RACK \"{}\" no_such_rack WITH test_node_only_option = 1", dc)).get(),
            exceptions::invalid_request_exception,
            missing_target("does not exist"));

        BOOST_REQUIRE_EXCEPTION(
            e.execute_cql(seastar::format("ALTER NODE {} WITH test_node_only_option = 1", utils::make_random_uuid())).get(),
            exceptions::invalid_request_exception,
            missing_target("does not exist"));
    });
}

SEASTAR_TEST_CASE(test_ttl) {
    return do_with_cql_env([] (cql_test_env& e) {
        auto make_my_list_type = [] { return list_type_impl::get_instance(utf8_type, true); };
        auto my_list_type = make_my_list_type();
        return e.create_table([make_my_list_type] (std::string_view ks_name) {
            return *schema_builder(this_smp_shard_count(), ks_name, "cf")
                    .with_column("p1", utf8_type, column_kind::partition_key)
                    .with_column("r1", utf8_type)
                    .with_column("r2", utf8_type)
                    .with_column("r3", make_my_list_type())
                    .build();
        }).then([&e] {
            return e.execute_cql(
                "update cf using ttl 100000 set r1 = 'value1_1', r3 = ['a', 'b', 'c'] where p1 = 'key1';").discard_result();
        }).then([&e] {
            return e.execute_cql(
                "update cf using ttl 100 set r1 = 'value1_3', r3 = ['a', 'b', 'c'] where p1 = 'key3';").discard_result();
        }).then([&e] {
            return e.execute_cql("update cf using ttl 100 set r3[1] = 'b' where p1 = 'key1';").discard_result();
        }).then([&e] {
            return e.execute_cql("update cf using ttl 100 set r1 = 'value1_2' where p1 = 'key2';").discard_result();
        }).then([&e] {
            return e.execute_cql("insert into cf (p1, r2) values ('key2', 'value2_2');").discard_result();
        }).then([&e, my_list_type] {
            return e.execute_cql("select r1 from cf;").then([](shared_ptr<cql_transport::messages::result_message> msg) {
                assert_that(msg).is_rows().with_size(3)
                    .with_row({utf8_type->decompose(sstring("value1_1"))})
                    .with_row({utf8_type->decompose(sstring("value1_2"))})
                    .with_row({utf8_type->decompose(sstring("value1_3"))});
            });
        }).then([&e, my_list_type] {
            return e.execute_cql("select r3 from cf where p1 = 'key1';").then([my_list_type] (shared_ptr<cql_transport::messages::result_message> msg) {
                auto my_list_type = list_type_impl::get_instance(utf8_type, true);
                assert_that(msg).is_rows().with_rows({
                    {my_list_type->decompose(make_list_value(my_list_type, list_type_impl::native_type{{sstring("a"), sstring("b"), sstring("c")}}))}
                });
            });
        }).then([&e] {
            forward_jump_clocks(200s);
            return e.execute_cql("select r1, r2 from cf;").then([](shared_ptr<cql_transport::messages::result_message> msg) {
                assert_that(msg).is_rows().with_size(2)
                    .with_row({{}, utf8_type->decompose(sstring("value2_2"))})
                    .with_row({utf8_type->decompose(sstring("value1_1")), {}});
            });
        }).then([&e] {
            return e.execute_cql("select r2 from cf;").then([] (shared_ptr<cql_transport::messages::result_message> msg) {
                assert_that(msg).is_rows().with_size(2)
                    .with_row({ utf8_type->decompose(sstring("value2_2")) })
                    .with_row({ {} });
            });
        }).then([&e] {
            return e.execute_cql("select r1 from cf;").then([] (shared_ptr<cql_transport::messages::result_message> msg) {
                assert_that(msg).is_rows().with_size(2)
                    .with_row({ {} })
                    .with_row({ utf8_type->decompose(sstring("value1_1")) });
            });
        }).then([&e, my_list_type] {
            return e.execute_cql("select r3 from cf where p1 = 'key1';").then([] (shared_ptr<cql_transport::messages::result_message> msg) {
                auto my_list_type = list_type_impl::get_instance(utf8_type, true);
                assert_that(msg).is_rows().with_rows({
                    {my_list_type->decompose(make_list_value(my_list_type, list_type_impl::native_type{{sstring("a"), sstring("c")}}))}
                });
            });
        }).then([&e] {
            return e.execute_cql("create table cf2 (p1 text PRIMARY KEY, r1 text, r2 text);").discard_result();
        }).then([&e] {
            return e.execute_cql("insert into cf2 (p1, r1) values ('foo', 'bar') using ttl 500;").discard_result();
        }).then([&e] {
            return e.execute_cql("select p1, r1 from cf2 where p1 = 'foo';").then([] (shared_ptr<cql_transport::messages::result_message> msg) {
                assert_that(msg).is_rows().with_rows({
                    {utf8_type->decompose(sstring("foo")), utf8_type->decompose(sstring("bar"))}
                });
            });
        }).then([&e] {
            forward_jump_clocks(600s);
            return e.execute_cql("select p1, r1 from cf2 where p1 = 'foo';").then([] (shared_ptr<cql_transport::messages::result_message> msg) {
                assert_that(msg).is_rows().with_rows({ });
            });
        }).then([&e] {
            return e.execute_cql("select p1, r1 from cf2;").then([] (shared_ptr<cql_transport::messages::result_message> msg) {
                assert_that(msg).is_rows().with_rows({ });
            });
        }).then([&e] {
            return e.execute_cql("select count(*) from cf2;").then([] (shared_ptr<cql_transport::messages::result_message> msg) {
                assert_that(msg).is_rows().with_rows({
                    {long_type->decompose(int64_t(0))}
                });
            });
        }).then([&e] {
            return e.execute_cql("insert into cf2 (p1, r1) values ('foo', 'bar') using ttl 500;").discard_result();
        }).then([&e] {
            return e.execute_cql("update cf2 set r1 = null where p1 = 'foo';").discard_result();
        }).then([&e] {
            return e.execute_cql("select p1, r1 from cf2 where p1 = 'foo';").then([] (shared_ptr<cql_transport::messages::result_message> msg) {
                assert_that(msg).is_rows().with_rows({
                    {utf8_type->decompose(sstring("foo")), { }}
                });
            });
        }).then([&e] {
            forward_jump_clocks(600s);
            return e.execute_cql("select p1, r1 from cf2 where p1 = 'foo';").then([] (shared_ptr<cql_transport::messages::result_message> msg) {
                assert_that(msg).is_rows().with_rows({ });
            });
        }).then([&e] {
            return e.execute_cql("insert into cf2 (p1, r1) values ('foo', 'bar') using ttl 500;").discard_result();
        }).then([&e] {
            return e.execute_cql("insert into cf2 (p1, r2) values ('foo', null);").discard_result();
        }).then([&e] {
            forward_jump_clocks(600s);
            return e.execute_cql("select p1, r1 from cf2 where p1 = 'foo';").then([] (shared_ptr<cql_transport::messages::result_message> msg) {
                assert_that(msg).is_rows().with_rows({
                    {utf8_type->decompose(sstring("foo")), { }}
                });
            });
        });
    });
}

uint64_t
run_and_examine_cache_read_stats_change(cql_test_env& e, std::string_view cf_name, std::function<void (cql_test_env& e)> func) {
    auto read_stat = [&] {
        return e.db().map_reduce0([&cf_name] (const replica::database& db) {
            auto& t = db.find_column_family("ks", cf_name);
            auto& stats = t.get_row_cache().stats();
            return stats.reads_with_misses.count() + stats.reads_with_no_misses.count();
        }, uint64_t(0), std::plus<uint64_t>()).get();
    };
    auto before = read_stat();
    func(e);
    auto after = read_stat();
    return after - before;
}

SEASTAR_TEST_CASE(test_cache_bypass) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE TABLE t (k int PRIMARY KEY)").get();
        auto with_cache = run_and_examine_cache_read_stats_change(e, "t", [] (cql_test_env& e) {
            e.execute_cql("SELECT * FROM t").get();
        });
        BOOST_REQUIRE(with_cache >= this_smp_shard_count());  // scan may make multiple passes per shard
        auto without_cache = run_and_examine_cache_read_stats_change(e, "t", [] (cql_test_env& e) {
            e.execute_cql("SELECT * FROM t BYPASS CACHE").get();
        });
        BOOST_REQUIRE_EQUAL(without_cache, 0);
    });
}

SEASTAR_TEST_CASE(test_view_with_two_regular_base_columns_in_key) {
    return do_with_cql_env_thread([] (auto& e) {
        cquery_nofail(e, "CREATE TABLE t (p int, c int, v1 int, v2 int, primary key(p,c))");
        auto schema = e.local_db().find_schema("ks", "t");

        // Create a CQL-illegal view with two regular base columns in the view key
        schema_builder view_builder(this_smp_shard_count(), "ks", "tv");
        view_builder.with_column(to_bytes("v1"), int32_type, column_kind::partition_key)
                .with_column(to_bytes("v2"), int32_type, column_kind::clustering_key)
                .with_column(to_bytes("p"), int32_type, column_kind::clustering_key)
                .with_column(to_bytes("c"), int32_type, column_kind::clustering_key)
                .with_view_info(schema, false, "v1 IS NOT NULL AND v2 IS NOT NULL AND p IS NOT NULL AND c IS NOT NULL");

        schema_ptr view_schema = view_builder.build();
        auto& mm = e.migration_manager().local();
        auto group0_guard = mm.start_group0_operation().get();
        auto ts = group0_guard.write_timestamp();
        mm.announce(service::prepare_new_view_announcement(mm.get_storage_proxy(), view_ptr(view_schema), ts).get(), std::move(group0_guard), "").get();

        // Verify that deleting and restoring columns behaves as expected - i.e. the row is deleted and regenerated
        cquery_nofail(e, "INSERT INTO t (p, c, v1, v2) VALUES (1, 2, 3, 4)");
        auto msg = cquery_nofail(e, "SELECT * FROM tv");
        assert_that(msg).is_rows().with_rows({
            {{int32_type->decompose(3), int32_type->decompose(4), int32_type->decompose(1), int32_type->decompose(2)}},
        });

        cquery_nofail(e, "UPDATE t SET v2 = NULL WHERE p = 1 AND c = 2");
        msg = cquery_nofail(e, "SELECT * FROM tv");
        assert_that(msg).is_rows().with_size(0);

        cquery_nofail(e, "UPDATE t SET v2 = 7 WHERE p = 1 AND c = 2");
        msg = cquery_nofail(e, "SELECT * FROM tv");
        assert_that(msg).is_rows().with_rows({
            {{int32_type->decompose(3), int32_type->decompose(7), int32_type->decompose(1), int32_type->decompose(2)}},
        });

        cquery_nofail(e, "UPDATE t SET v1 = NULL WHERE p = 1 AND c = 2");
        msg = cquery_nofail(e, "SELECT * FROM tv");
        assert_that(msg).is_rows().with_size(0);


        cquery_nofail(e, "UPDATE t SET v1 = 9 WHERE p = 1 AND c = 2");
        msg = cquery_nofail(e, "SELECT * FROM tv");
        assert_that(msg).is_rows().with_rows({
            {{int32_type->decompose(9), int32_type->decompose(7), int32_type->decompose(1), int32_type->decompose(2)}},
        });

        cquery_nofail(e, "UPDATE t SET v1 = NULL, v2 = NULL WHERE p = 1 AND c = 2");
        msg = cquery_nofail(e, "SELECT * FROM tv");
        assert_that(msg).is_rows().with_size(0);

        cquery_nofail(e, "UPDATE t SET v1 = 11, v2 = 13 WHERE p = 1 AND c = 2");
        msg = cquery_nofail(e, "SELECT * FROM tv");
        assert_that(msg).is_rows().with_rows({
            {{int32_type->decompose(11), int32_type->decompose(13), int32_type->decompose(1), int32_type->decompose(2)}},
        });

        // Reproduce issue #6008 - updates with not-previously-existing row,
        // not setting both v1 and v2 - should not create a view row, and
        // definitely not cause a crash as they did in #6008. Same for
        // deletes when no previous row exists.
        cquery_nofail(e, "DELETE FROM t WHERE p = 1 AND c = 2");
        msg = cquery_nofail(e, "SELECT * FROM tv");
        assert_that(msg).is_rows().with_size(0);
        cquery_nofail(e, "UPDATE t SET v1 = 17 WHERE p = 1 AND c = 2");
        msg = cquery_nofail(e, "SELECT * FROM tv");
        assert_that(msg).is_rows().with_size(0);

        cquery_nofail(e, "DELETE FROM t WHERE p = 1 AND c = 2");
        msg = cquery_nofail(e, "SELECT * FROM tv");
        assert_that(msg).is_rows().with_size(0);
        cquery_nofail(e, "UPDATE t SET v2 = 7 WHERE p = 1 AND c = 2");
        msg = cquery_nofail(e, "SELECT * FROM tv");
        assert_that(msg).is_rows().with_size(0);
        // Same tests as above, but with a row marker left behind, so there
        // is an existing base row - it's just empty.
        cquery_nofail(e, "INSERT INTO t (p, c, v1, v2) VALUES (1, 2, 3, 4)");
        msg = cquery_nofail(e, "SELECT * FROM tv");
        assert_that(msg).is_rows().with_rows({
            {{int32_type->decompose(3), int32_type->decompose(4), int32_type->decompose(1), int32_type->decompose(2)}},
        });
        cquery_nofail(e, "UPDATE t SET v1 = NULL, v2 = NULL WHERE p = 1 AND c = 2");
        msg = cquery_nofail(e, "SELECT * FROM tv");
        assert_that(msg).is_rows().with_size(0);
        cquery_nofail(e, "UPDATE t SET v1 = 17 WHERE p = 1 AND c = 2");
        msg = cquery_nofail(e, "SELECT * FROM tv");
        assert_that(msg).is_rows().with_size(0);

        cquery_nofail(e, "UPDATE t SET v1 = NULL, v2 = NULL WHERE p = 1 AND c = 2");
        msg = cquery_nofail(e, "SELECT * FROM tv");
        assert_that(msg).is_rows().with_size(0);
        cquery_nofail(e, "UPDATE t SET v2 = 7 WHERE p = 1 AND c = 2");
        msg = cquery_nofail(e, "SELECT * FROM tv");
        assert_that(msg).is_rows().with_size(0);
    });
}

SEASTAR_TEST_CASE(test_internal_schema_changes_on_a_distributed_table) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table t (p int primary key, v int)");
        const auto local_err = exception_predicate::message_contains("internal query");
        BOOST_REQUIRE_EXCEPTION(e.local_qp().execute_internal("alter table ks.t add col abcd", cql3::query_processor::cache_internal::yes).get(), std::logic_error, local_err);
        BOOST_REQUIRE_EXCEPTION(e.local_qp().execute_internal("create table ks.t2 (id int primary key)", cql3::query_processor::cache_internal::yes).get(), std::logic_error, local_err);
        BOOST_REQUIRE_EXCEPTION(e.local_qp().execute_internal("create index on ks.t(v)", cql3::query_processor::cache_internal::yes).get(), std::logic_error, local_err);
        BOOST_REQUIRE_EXCEPTION(e.local_qp().execute_internal("drop table ks.t", cql3::query_processor::cache_internal::yes).get(), std::logic_error, local_err);
        BOOST_REQUIRE_EXCEPTION(e.local_qp().execute_internal("drop keyspace ks", cql3::query_processor::cache_internal::yes).get(), std::logic_error, local_err);
    });
}

static
cql_test_config tablet_cql_test_config() {
    cql_test_config c;
    c.db_config->tablets_mode_for_new_keyspaces.set(db::tablets_mode_t::mode::enabled);
    return c;
}

static
bool has_tablet_routing(::shared_ptr<cql_transport::messages::result_message> result) {
    auto custom_payload = result->custom_payload();
    if (!custom_payload.has_value() || custom_payload->find("tablets-routing-v1") == custom_payload->end()) {
        return false;
    }
    return true;
}

SEASTAR_TEST_CASE(test_sending_tablet_info_unprepared_insert) {
    BOOST_REQUIRE_GE(this_smp_shard_count(), 2u);
    return do_with_cql_env_thread([](cql_test_env& e) {
        e.execute_cql("create keyspace ks_tablet with replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1 } and tablets = {'initial': 8};").get();
        e.execute_cql("create table ks_tablet.test_tablet (pk int, ck int, v int, PRIMARY KEY (pk, ck));").get();

        smp::submit_to(0, [&] {
            return seastar::async([&] {
                auto result = e.execute_cql("insert into ks_tablet.test_tablet (pk, ck, v) VALUES (1, 2, 3);").get();
                BOOST_REQUIRE(!has_tablet_routing(result));
            });
        }).get();

        smp::submit_to(1, [&] {
            return seastar::async([&] {
                auto result = e.execute_cql("insert into ks_tablet.test_tablet (pk, ck, v) VALUES (1, 2, 3);").get();
                BOOST_REQUIRE(!has_tablet_routing(result));
            });
        }).get();
    }, tablet_cql_test_config());
}

SEASTAR_TEST_CASE(test_sending_tablet_info_unprepared_select) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        e.execute_cql("create keyspace ks_tablet with replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1 } and tablets = {'initial': 8};").get();
        e.execute_cql("create table ks_tablet.test_tablet (pk int, ck int, v int, PRIMARY KEY (pk, ck));").get();
        e.execute_cql("insert into ks_tablet.test_tablet (pk, ck, v) VALUES (1, 2, 3);").get();

        smp::submit_to(0, [&] {
            return seastar::async([&] {
                auto result = e.execute_cql("select pk, ck, v FROM ks_tablet.test_tablet WHERE pk = 1;").get();
                BOOST_REQUIRE(!has_tablet_routing(result));
            });
        }).get();

        smp::submit_to(1, [&] {
            return seastar::async([&] {
                auto result = e.execute_cql("select pk, ck, v FROM ks_tablet.test_tablet WHERE pk = 1;").get();
                BOOST_REQUIRE(!has_tablet_routing(result));
            });
        }).get();
    }, tablet_cql_test_config());
}

SEASTAR_TEST_CASE(test_sending_tablet_info_insert) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        e.execute_cql("create keyspace ks_tablet with replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1 } and tablets = {'initial': 8};").get();
        e.execute_cql("create table ks_tablet.test_tablet (pk int, ck int, v int, PRIMARY KEY (pk, ck));").get();
        auto insert = e.prepare("insert into ks_tablet.test_tablet (pk, ck, v) VALUES (?, ?, ?);").get();
        
        std::vector<cql3::raw_value> raw_values;
        raw_values.emplace_back(cql3::raw_value::make_value(int32_type->decompose(int32_t{1})));
        raw_values.emplace_back(cql3::raw_value::make_value(int32_type->decompose(int32_t{2})));
        raw_values.emplace_back(cql3::raw_value::make_value(int32_type->decompose(int32_t{3})));

        const auto sptr = e.local_db().find_schema("ks_tablet", "test_tablet");

        auto pk = partition_key::from_singular(*sptr, int32_t(1));

        unsigned local_shard = sptr->table().shard_for_reads(dht::get_token(*sptr, pk.view()));

        smp::submit_to(local_shard, [&] {
            return seastar::async([&] { 
                auto result = e.execute_prepared(insert, raw_values).get();
                BOOST_REQUIRE(!has_tablet_routing(result));
            });
        }).get();

        std::vector<cql3::raw_value> raw_values2;
        raw_values2.emplace_back(cql3::raw_value::make_value(int32_type->decompose(int32_t{2})));
        raw_values2.emplace_back(cql3::raw_value::make_value(int32_type->decompose(int32_t{3})));
        raw_values2.emplace_back(cql3::raw_value::make_value(int32_type->decompose(int32_t{4})));

        auto pk2 = partition_key::from_singular(*sptr, int32_t(2));

        unsigned local_shard2 = sptr->table().shard_for_reads(dht::get_token(*sptr, pk2.view()));
        unsigned foreign_shard = (local_shard2 + 1) % this_smp_shard_count();

        smp::submit_to(foreign_shard, [&] { 
            return seastar::async([&] {
                auto result = e.execute_prepared(insert, raw_values2).get();
                BOOST_REQUIRE(has_tablet_routing(result));
            });
        }).get();
    }, tablet_cql_test_config());
}

SEASTAR_TEST_CASE(test_sending_tablet_info_select) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        e.execute_cql("create keyspace ks_tablet with replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} and tablets = {'initial': 8};").get();
        e.execute_cql("create table ks_tablet.test_tablet (pk int, ck int, v int, PRIMARY KEY (pk, ck));").get();
        e.execute_cql("insert into ks_tablet.test_tablet (pk, ck, v) VALUES (1, 2, 3);").get();
        
        auto select = e.prepare("select pk, ck, v FROM ks_tablet.test_tablet WHERE pk = ?;").get();
        std::vector<cql3::raw_value> raw_values;
        raw_values.emplace_back(cql3::raw_value::make_value(int32_type->decompose(int32_t{1})));

        const auto sptr = e.local_db().find_schema("ks_tablet", "test_tablet");

        auto pk = partition_key::from_singular(*sptr, int32_t(1));

        unsigned local_shard = sptr->table().shard_for_reads(dht::get_token(*sptr, pk.view()));
        unsigned foreign_shard = (local_shard + 1) % this_smp_shard_count();

        smp::submit_to(local_shard, [&] { 
            return seastar::async([&] {
                auto result = e.execute_prepared(select, raw_values).get();
                BOOST_REQUIRE(!has_tablet_routing(result));
            });
        }).get();

        smp::submit_to(foreign_shard, [&] { 
            return seastar::async([&] {
                auto result = e.execute_prepared(select, raw_values).get();
                BOOST_REQUIRE(has_tablet_routing(result));
            });
        }).get();
    }, tablet_cql_test_config());
}

// Regression test for scylladb/scylladb#29874:
// After an internal CAS shard bounce, TABLETS_ROUTING_V1 payload must still
// be returned when the client originally routed to the wrong shard.
//
// The test simulates what the transport layer does during a CAS shard bounce:
// 1. The request arrives on shard X (the "foreign" shard, not owning the tablet).
// 2. The LWT statement detects the wrong shard and returns a bounce to shard Y
//    (the tablet shard).
// 3. The transport layer transfers client_state from X to Y via
//    client_state_for_another_shard, preserving _original_shard = X.
// 4. The statement re-executes on shard Y. check_locality() compares against
//    _original_shard (X, wrong) rather than this_shard_id() (Y, correct),
//    so it returns tablet routing info.
//
// We arrange the test so that the test thread's shard is the "foreign" shard
// (not the tablet shard). This way local_client_state() belongs to the current
// shard, and move_to_other_shard() is called on the owning shard.
SEASTAR_TEST_CASE(test_tablet_routing_info_after_cas_shard_bounce) {
    BOOST_REQUIRE_GT(this_smp_shard_count(), 1u);
    return do_with_cql_env_thread([](cql_test_env& e) {
        e.execute_cql("create keyspace ks_tablet with replication = "
            "{'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
            "and tablets = {'initial': 1};").get();

        // Create dummy tables until the next table's single tablet lands on
        // a shard other than ours. Each dummy table occupies one shard in the
        // load balancer, so after at most this_smp_shard_count() dummies shard 0 (or
        // whichever shard we're on) is no longer the least loaded.
        schema_ptr schema;
        unsigned tablet_shard;
        for (unsigned i = 0; ; ++i) {
            BOOST_REQUIRE_MESSAGE(i <= this_smp_shard_count(), "Could not place tablet on a foreign shard");
            auto tbl = format("tbl_{}", i);
            e.execute_cql(format("create table ks_tablet.{} (pk int PRIMARY KEY, v int);", tbl)).get();
            schema = e.local_db().find_schema("ks_tablet", tbl);
            auto pk = partition_key::from_singular(*schema, int32_t(1));
            tablet_shard = schema->table().shard_for_reads(dht::get_token(*schema, pk.view()));
            if (tablet_shard != this_shard_id()) {
                break;
            }
        }

        e.execute_cql(format("insert into ks_tablet.{} (pk, v) VALUES (1, 1);", schema->cf_name())).get();
        const auto lwt_id = e.prepare(format("update ks_tablet.{} set v = ? where pk = ? if v = ?;", schema->cf_name())).get();

        // Execute LWT on this shard (the foreign shard). Expect a bounce.
        {
            auto raw_val = [] (int32_t v) { return cql3::raw_value::make_value(int32_type->decompose(v)); };
            const auto result = e.execute_prepared(lwt_id, {raw_val(2), raw_val(1), raw_val(1)}).get();
            BOOST_REQUIRE(result->as_bounce());
            BOOST_REQUIRE_EQUAL(result->as_bounce()->target_shard(), tablet_shard);
        }

        // Simulate the transport-layer bounce: transfer client_state from
        // this shard (foreign, owning the client_state) to the tablet shard.
        // client_state_for_another_shard preserves _original_shard = this shard.
        const auto gcs = e.local_client_state().move_to_other_shard();

        smp::submit_to(tablet_shard, [&] {
            return seastar::async([&] {
                auto cs = gcs.get();
                auto qs = ::make_shared<service::query_state>(cs, empty_service_permit());
                const auto prepared = e.local_qp().get_prepared(lwt_id);
                BOOST_REQUIRE(prepared);

                const auto options = e.local_qp().make_internal_options(prepared, 
                    {data_value(2), data_value(1), data_value(1)},
                    db::consistency_level::ONE);

                auto res = e.local_qp().execute_prepared_without_checking_exception_message(
                    *qs, prepared->statement, options,
                    std::move(prepared), lwt_id, false).get();
                res = cql_transport::messages::propagate_exception_as_future(
                    std::move(res)).get();

                BOOST_REQUIRE(has_tablet_routing(res));
            });
        }).get();
    }, [] {
        auto cfg = tablet_cql_test_config();
        cfg.need_remote_proxy = true;
        // The test observes the raw bounce, so cql_test_env must not follow it.
        cfg.follow_shard_bounces = false;
        return cfg;
    }());
}

// check that we can load sstable with mixed numerical and uuid generation types
SEASTAR_TEST_CASE(test_sstable_load_mixed_generation_type) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        // Create table
        e.execute_cql("create table ks.test (k int PRIMARY KEY, v int);").get();

        auto& tbl = e.local_db().find_column_family("ks", "test");
        auto upload_dir = table_dir(tbl) / sstables::upload_dir;

        // Load sstables with mixed generation types
        copy_directory("test/resource/sstables/mixed_generation_type", upload_dir);
        replica::distributed_loader::process_upload_dir(e.db(), e.view_builder(), e.view_building_worker(), tbl.schema()->id(), false, false).get();

        // Verify the expected data is present
        assert_that(e.execute_cql("SELECT * FROM ks.test").get()).is_rows()
            .with_size(3)
            .with_rows_ignore_order({
                {int32_type->decompose(0), int32_type->decompose(0)},
                {int32_type->decompose(1), int32_type->decompose(1)},
                {int32_type->decompose(2), int32_type->decompose(2)}
            });

        // Run major compaction to ensure that the mixed generation types are handled correctly
        auto& compaction_module = e.local_db().get_compaction_manager().get_task_manager_module();
        std::vector<table_info> table_infos({{"test", tbl.schema()->id()}});
        auto task = compaction_module.start_major_keyspace_compaction(e.db(), "ks", table_infos, compaction::flush_mode::skip, false).get();
        task->done().get();

        // Verify the expected data again
        assert_that(e.execute_cql("SELECT * FROM ks.test").get()).is_rows()
            .with_size(3)
            .with_rows_ignore_order({
                {int32_type->decompose(0), int32_type->decompose(0)},
                {int32_type->decompose(1), int32_type->decompose(1)},
                {int32_type->decompose(2), int32_type->decompose(2)}
            });
    });
}

static
cql_test_config tablet_v2_cql_test_config() {
    auto c = tablet_cql_test_config();
    c.db_config->experimental_features(
        {db::experimental_features_t::feature::STRONGLY_CONSISTENT_TABLES},
        db::config::config_source::CommandLine
    );
    return c;
}

static
bool has_tablets_routing_v2(::shared_ptr<cql_transport::messages::result_message> result) {
    auto custom_payload = result->custom_payload();
    return custom_payload.has_value() && custom_payload->contains("tablets-routing-v2");
}

static
locator::tablet_version_block extract_tablet_version_block(locator::tablet_version hash, uint8_t block_idx) {
    uint64_t hash_value = hash.value();
    hash_value >>= (block_idx * 4);
    uint8_t block_index = block_idx << 4;
    uint8_t block_value = static_cast<uint8_t>(hash_value & 0x0F);
    return locator::tablet_version_block{block_index | block_value};
}

static
locator::tablet_version get_eventually_consistent_tablet_version(
        const locator::effective_replication_map& erm,
        const dht::token& token)
{
    const locator::tablet_version_block blocks[2] = {
        locator::tablet_version_block{0x00}, locator::tablet_version_block{0x01}
    };
    for (auto block : blocks) {
        auto result = erm.check_tablet_version(token, block);
        if (result) {
            return result->hash;
        }
    }
    throw std::runtime_error("Couldn't obtain tablet version");
}

// Verify that when a TABLETS_ROUTING_V2 connection sends:
// (A) a matching tablet version block, the response doesn't contain
//     "tablets-routing-v2" payload;
// (B) a mismatching tablet version block, the response does contain
//     "tablets-routing-v2" payload with the correct format and contents.
SEASTAR_TEST_CASE(test_tablets_routing_v2_match_and_mismatch) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_tablet WITH replication = "
            "{'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
            "AND tablets = {'initial': 1}").get();
        e.execute_cql("CREATE TABLE ks_tablet.tbl (pk int PRIMARY KEY, v int)").get();

        const auto schema = e.local_db().find_schema("ks_tablet", "tbl");
        const auto erm = schema->table().get_effective_replication_map();

        // Get the actual tablet version for the partition token.
        const auto pk = partition_key::from_singular(*schema, int32_t{1});
        const auto token = dht::get_token(*schema, pk.view());
        const auto tv = get_eventually_consistent_tablet_version(*erm, token);

        const auto correct_tvb = extract_tablet_version_block(tv, 0);
        // Keep the same index of the block, but change its value.
        const auto wrong_tvb = locator::tablet_version_block{correct_tvb.value() ^ 0x0F};

        const auto local_shard = schema->table().shard_for_reads(token);

        smp::submit_to(local_shard, [&e, correct_tvb, wrong_tvb] {
            return seastar::async([=, &e] {
                // Set up V2 protocol extension on client state.
                cql_transport::cql_protocol_extension_enum_set exts = e.local_client_state().get_protocol_extensions();
                exts.remove(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V1);
                exts.set(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V2_EXPERIMENTAL);
                e.local_client_state().set_protocol_extensions(std::move(exts));

                e.execute_cql("INSERT INTO ks_tablet.tbl (pk, v) VALUES (1, 100)").get();

                const auto insert_id = e.prepare("INSERT INTO ks_tablet.tbl (pk, v) VALUES (?, ?)").get();
                const auto select_id = e.prepare("SELECT v FROM ks_tablet.tbl WHERE pk = ?").get();

                /* INSERT */ {
                    const auto make_insert_options = [] {
                        return std::make_unique<cql3::query_options>(
                            db::consistency_level::ONE,
                            cql3::raw_value_vector_with_unset({
                                cql3::raw_value::make_value(int32_type->decompose(int32_t{1})),
                                cql3::raw_value::make_value(int32_type->decompose(int32_t{42})),
                            }),
                            cql3::query_options::specific_options::DEFAULT);
                    };

                    // Case 1. Pass a correct tablet version block. Tablets-routing-v2 information
                    //         should NOT be returned.
                    auto correct_insert_options = make_insert_options();
                    correct_insert_options->set_tablet_version_block(correct_tvb);

                    const auto ok_result = e.execute_prepared_with_qo(insert_id, std::move(correct_insert_options)).get();
                    BOOST_REQUIRE_MESSAGE(!has_tablets_routing_v2(ok_result),
                        "Tablets-routing-v2 payload was not expected to be returned (INSERT)");

                    // Case 2. Pass the wrong tablet version block. Tablets-routing-v2 information
                    //         SHOULD be returned.
                    auto wrong_insert_options = make_insert_options();
                    wrong_insert_options->set_tablet_version_block(wrong_tvb);

                    const auto bad_result = e.execute_prepared_with_qo(insert_id, std::move(wrong_insert_options)).get();
                    BOOST_REQUIRE_MESSAGE(has_tablets_routing_v2(bad_result),
                        "Expected tablets-routing-v2 payload on version mismatch (INSERT)");

                    // Verify the payload can be deserialized.
                    const auto& payload = bad_result->custom_payload().value().at("tablets-routing-v2");
                    const auto type = replica::get_tablet_info_v2_type();
                    // Deserialize the tuple: (u64, u64, List<Tuple<UUID, u32>>, u64).
                    const auto val = type->deserialize(payload);
                    BOOST_REQUIRE(!val.is_null());
                }

                /* SELECT */ {
                    // Case 1. Pass a correct tablet version block. Tablets-routing-v2 information
                    //         should NOT be returned.
                    const auto make_select_options = [] {
                        return std::make_unique<cql3::query_options>(
                            db::consistency_level::ONE,
                            cql3::raw_value_vector_with_unset({
                                cql3::raw_value::make_value(int32_type->decompose(int32_t{1})),
                            }),
                            cql3::query_options::specific_options::DEFAULT);
                    };

                    auto correct_select_options = make_select_options();
                    correct_select_options->set_tablet_version_block(correct_tvb);

                    const auto ok_result = e.execute_prepared_with_qo(select_id, std::move(correct_select_options)).get();
                    BOOST_REQUIRE_MESSAGE(!has_tablets_routing_v2(ok_result),
                        "Tablets-routing-v2 payload was not expected to be returned (SELECT)");

                    // Case 2. Pass the wrong tablet version block. Tablets-routing-v2 information
                    //         SHOULD be returned.
                    auto wrong_select_options = make_select_options();
                    wrong_select_options->set_tablet_version_block(wrong_tvb);

                    const auto bad_result = e.execute_prepared_with_qo(select_id, std::move(wrong_select_options)).get();
                    BOOST_REQUIRE_MESSAGE(has_tablets_routing_v2(bad_result),
                        "Expected tablets-routing-v2 payload on version mismatch (SELECT)");

                    // Verify the payload can be deserialized.
                    const auto& payload = bad_result->custom_payload().value().at("tablets-routing-v2");
                    const auto type = replica::get_tablet_info_v2_type();
                    // Deserialize the tuple: (u64, u64, List<Tuple<UUID, u32>>, u64).
                    const auto val = type->deserialize(payload);
                    BOOST_REQUIRE(!val.is_null());
                }
            });
        }).get();
    }, tablet_v2_cql_test_config());
}

// Test the interaction between tablets-routing versions.
//
// (A) (V1, V2) = (enabled, disabled):
//     We should fall back to the old protocol for tablet awareness.
// (B) (V1, V2) = (disabled, enabled):
//     We should ONLY use the new protocol. Even when hitting
//     the wrong shard, tablets-routing-v1 payload should NOT be returned.
//
// We also test the pathological situation when both V1 and V2 are enabled.
// In that case, the server should behave as if V1 were disabled.
SEASTAR_TEST_CASE(test_tablets_routing_v1_v2_interaction) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_tablet WITH replication = "
            "{'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
            "AND tablets = {'initial': 1}").get();
        e.execute_cql("CREATE TABLE ks_tablet.tbl (pk int PRIMARY KEY, v int)").get();

        const auto schema = e.local_db().find_schema("ks_tablet", "tbl");
        const auto erm = schema->table().get_effective_replication_map();

        // Get the actual tablet version for the partition token.
        const auto pk = partition_key::from_singular(*schema, int32_t{1});
        const auto token = dht::get_token(*schema, pk.view());
        const auto tv = get_eventually_consistent_tablet_version(*erm, token);

        const auto correct_tvb = extract_tablet_version_block(tv, 0);
        // Keep the same index of the block, but change its value.
        const auto wrong_tvb = locator::tablet_version_block{correct_tvb.value() ^ 0x0F};

        const auto local_shard = schema->table().shard_for_reads(token);
        const auto foreign_shard = (local_shard + 1) % this_smp_shard_count();
        BOOST_REQUIRE(local_shard != foreign_shard);

        smp::submit_to(foreign_shard, [&e, correct_tvb, wrong_tvb] {
            return seastar::async([=, &e] {
                const auto insert_id = e.prepare("INSERT INTO ks_tablet.tbl (pk, v) VALUES (?, ?)").get();

                /* (V1, V2) = (enabled, disabled) */ {
                    cql_transport::cql_protocol_extension_enum_set exts = e.local_client_state().get_protocol_extensions();
                    exts.set(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V1);
                    exts.remove(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V2_EXPERIMENTAL);
                    e.local_client_state().set_protocol_extensions(std::move(exts));

                    std::vector<cql3::raw_value> raw_values;
                    raw_values.emplace_back(cql3::raw_value::make_value(int32_type->decompose(int32_t{2})));
                    raw_values.emplace_back(cql3::raw_value::make_value(int32_type->decompose(int32_t{99})));


                    const auto result = e.execute_prepared(insert_id, std::move(raw_values)).get();
                    // V1 should fire (cross-shard).
                    BOOST_REQUIRE_MESSAGE(has_tablet_routing(result),
                        "Expected tablets-routing-v1 payload on cross-shard request");
                    // V2 should NOT be present.
                    BOOST_REQUIRE_MESSAGE(!has_tablets_routing_v2(result),
                        "V1-only connection must not receive tablets-routing-v2 payload");
                }

                /* (V1, V2) = (enabled, enabled) */ {
                    // Both tablets-routing versions should NOT be enabled
                    // simultaneously, but let's test it! V1 should be ignored.
                    cql_transport::cql_protocol_extension_enum_set exts = e.local_client_state().get_protocol_extensions();
                    exts.set(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V1);
                    exts.set(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V2_EXPERIMENTAL);
                    e.local_client_state().set_protocol_extensions(std::move(exts));

                    const auto options = std::make_unique<cql3::query_options>(
                        db::consistency_level::ONE,
                        cql3::raw_value_vector_with_unset({
                            cql3::raw_value::make_value(int32_type->decompose(int32_t{1})),
                            cql3::raw_value::make_value(int32_type->decompose(int32_t{42})),
                        }),
                        cql3::query_options::specific_options::DEFAULT);

                    auto bad_options = std::make_unique<cql3::query_options>(*options);
                    bad_options->set_tablet_version_block(wrong_tvb);

                    auto bad_result = e.execute_prepared_with_qo(insert_id, std::move(bad_options)).get();
                    BOOST_REQUIRE_MESSAGE(!has_tablet_routing(bad_result),
                        "Expected tablets-routing-v2 payload only");
                    BOOST_REQUIRE_MESSAGE(has_tablets_routing_v2(bad_result),
                        "Expected tablets-routing-v2 payload");

                    // With a match, no payload should be returned.
                    auto ok_options = std::make_unique<cql3::query_options>(*options);
                    ok_options->set_tablet_version_block(correct_tvb);

                    auto ok_result = e.execute_prepared_with_qo(insert_id, std::move(ok_options)).get();
                    BOOST_REQUIRE_MESSAGE(!has_tablet_routing(ok_result),
                        "Didn't expect tablets-routing-v1 payload");
                    BOOST_REQUIRE_MESSAGE(!has_tablets_routing_v2(ok_result),
                        "Didn't expect tablets-routing-v2 payload");
                }

                /* (V1, V2) = (disabled, enabled) */ {
                    // Even though we target the wrong shard (foreign shard),
                    // tablets-routing-v1 information should NOT be returned.
                    cql_transport::cql_protocol_extension_enum_set exts = e.local_client_state().get_protocol_extensions();
                    exts.remove(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V1);
                    exts.set(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V2_EXPERIMENTAL);
                    e.local_client_state().set_protocol_extensions(std::move(exts));

                    const auto make_options = [] {
                        return std::make_unique<cql3::query_options>(
                            db::consistency_level::ONE,
                            cql3::raw_value_vector_with_unset({
                                cql3::raw_value::make_value(int32_type->decompose(int32_t{1})),
                                cql3::raw_value::make_value(int32_type->decompose(int32_t{42})),
                            }),
                            cql3::query_options::specific_options::DEFAULT);
                    };

                    auto bad_options = make_options();
                    bad_options->set_tablet_version_block(wrong_tvb);

                    auto bad_result = e.execute_prepared_with_qo(insert_id, std::move(bad_options)).get();
                    BOOST_REQUIRE_MESSAGE(!has_tablet_routing(bad_result),
                        "Expected tablets-routing-v2 payload only");
                    BOOST_REQUIRE_MESSAGE(has_tablets_routing_v2(bad_result),
                        "Expected tablets-routing-v2 payload");

                    // With a match, no payload should be returned.
                    auto ok_options = make_options();
                    ok_options->set_tablet_version_block(correct_tvb);

                    auto ok_result = e.execute_prepared_with_qo(insert_id, std::move(ok_options)).get();
                    BOOST_REQUIRE_MESSAGE(!has_tablet_routing(ok_result),
                        "Didn't expect tablets-routing-v1 payload");
                    BOOST_REQUIRE_MESSAGE(!has_tablets_routing_v2(ok_result),
                        "Didn't expect tablets-routing-v2 payload");
                }
            });
        }).get();
    }, tablet_v2_cql_test_config());
}

// Verifies the format of the "tablets-routing-v2" payload:
// TupleType(u64, u64, List<Tuple<UUID, u32>>, u64)
// containing (first_token, last_token, replicas, tablet_version).
SEASTAR_TEST_CASE(test_tablets_routing_v2_payload_format) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_tablet WITH replication = "
            "{'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
            "AND tablets = {'initial': 1}").get();
        e.execute_cql("CREATE TABLE ks_tablet.tbl (pk int PRIMARY KEY, v int)").get();

        const auto schema = e.local_db().find_schema("ks_tablet", "tbl");
        const auto erm = schema->table().get_effective_replication_map();
        const auto& tablet_map = erm->get_token_metadata().tablets().get_tablet_map(schema->id());

        // Get the actual tablet version for the partition token.
        const auto pk = partition_key::from_singular(*schema, int32_t{1});
        const auto token = dht::get_token(*schema, pk.view());
        const auto tid = tablet_map.get_tablet_id(token);
        const auto tv = get_eventually_consistent_tablet_version(*erm, token);

        const auto correct_tvb = extract_tablet_version_block(tv, 0);
        // Keep the same index of the block, but change its value.
        const auto wrong_tvb = locator::tablet_version_block{correct_tvb.value() ^ 0x0F};

        // Get expected values from the tablet_map.
        const auto& info = tablet_map.get_tablet_info(tid);
        const auto last_token = tablet_map.get_last_token(tid);
        const auto first_token = (tid == tablet_map.first_tablet())
            ? dht::minimum_token()
            : tablet_map.get_last_token(locator::tablet_id(size_t(tid) - 1));

        const auto local_shard = schema->table().shard_for_reads(token);

        smp::submit_to(local_shard, [&] {
            return seastar::async([&] {
                // Set up V2 protocol extension on client state.
                cql_transport::cql_protocol_extension_enum_set exts = e.local_client_state().get_protocol_extensions();
                exts.remove(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V1);
                exts.set(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V2_EXPERIMENTAL);
                e.local_client_state().set_protocol_extensions(std::move(exts));

                const auto insert_id = e.prepare("INSERT INTO ks_tablet.tbl (pk, v) VALUES (?, ?)").get();

                // Send a mismatching block to trigger V2 payload.
                auto options = std::make_unique<cql3::query_options>(
                    db::consistency_level::ONE,
                    cql3::raw_value_vector_with_unset({
                        cql3::raw_value::make_value(int32_type->decompose(int32_t{1})),
                        cql3::raw_value::make_value(int32_type->decompose(int32_t{1})),
                    }),
                    cql3::query_options::specific_options::DEFAULT);
                options->set_tablet_version_block(wrong_tvb);

                auto result = e.execute_prepared_with_qo(insert_id, std::move(options)).get();
                BOOST_REQUIRE(has_tablets_routing_v2(result));

                // Deserialize the payload.
                auto& payload_bytes = result->custom_payload().value().at("tablets-routing-v2");
                auto type = replica::get_tablet_info_v2_type();
                auto val = type->deserialize(payload_bytes);
                BOOST_REQUIRE(!val.is_null());

                // Extract tuple elements: (first_token, last_token, replicas, version).
                auto tuple_val = value_cast<tuple_type_impl::native_type>(val);
                BOOST_REQUIRE_EQUAL(tuple_val.size(), 4u);

                // Element 0: first_token.
                auto returned_first = value_cast<int64_t>(tuple_val[0]);
                BOOST_REQUIRE_EQUAL(returned_first, dht::token::to_int64(first_token));

                // Element 1: last_token.
                auto returned_last = value_cast<int64_t>(tuple_val[1]);
                BOOST_REQUIRE_EQUAL(returned_last, dht::token::to_int64(last_token));

                // Element 2: replicas list.
                auto replicas_list = value_cast<list_type_impl::native_type>(tuple_val[2]);
                BOOST_REQUIRE_EQUAL(replicas_list.size(), info.replicas.size());

                // Element 3: tablet_version (int64 serialized).
                auto returned_version = static_cast<locator::tablet_version>(
                    value_cast<int64_t>(tuple_val[3]));
                BOOST_REQUIRE_EQUAL(returned_version, tv);
            });
        }).get();
    }, tablet_v2_cql_test_config());
}

// Test the basic interaction between a strongly consistent table
// and tablets-routing protocols.
// We verify that the table is "immune" to tablets-routing-v1, i.e.
// we will never get the corresponding payload, even if a request targets
// the wrong shard.
// We also verify tablets-routing-v2: a request carrying a mismatching tablet
// version block must receive the "tablets-routing-v2" payload, and a matching
// one must not.
SEASTAR_TEST_CASE(test_tablets_routing_strong_consistency) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_tablet WITH replication = "
            "{'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
            "AND tablets = {'initial': 1} "
            "AND consistency = 'global'").get();
        e.execute_cql("CREATE TABLE ks_tablet.tbl (pk int PRIMARY KEY, v int)").get();

        const auto schema = e.local_db().find_schema("ks_tablet", "tbl");
        const auto pk = partition_key::from_singular(*schema, int32_t{1});
        const auto token = dht::get_token(*schema, pk.view());

        const auto local_shard = schema->table().shard_for_reads(token);
        const auto foreign_shard = (local_shard + 1) % this_smp_shard_count();
        BOOST_REQUIRE(local_shard != foreign_shard);

        // Part 1 (cross-shard): a strongly consistent table must be immune to
        // tablets-routing-v1 even when the request hits the wrong shard.
        smp::submit_to(foreign_shard, [&e] {
            return seastar::async([&e] {
                cql_transport::cql_protocol_extension_enum_set exts = e.local_client_state().get_protocol_extensions();
                exts.set(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V1);
                exts.remove(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V2_EXPERIMENTAL);
                e.local_client_state().set_protocol_extensions(std::move(exts));

                const auto insert_id = e.prepare("INSERT INTO ks_tablet.tbl (pk, v) VALUES (?, ?)").get();
                auto options = std::make_unique<cql3::query_options>(
                    db::consistency_level::QUORUM,
                    cql3::raw_value_vector_with_unset({
                        cql3::raw_value::make_value(int32_type->decompose(int32_t{1})),
                        cql3::raw_value::make_value(int32_type->decompose(int32_t{42})),
                    }),
                    cql3::query_options::specific_options::DEFAULT);

                const auto result = e.execute_prepared_with_qo(insert_id, std::move(options)).get();
                // Even though we target the wrong shard (foreign shard),
                // tablets-routing-v1 information should NOT be returned.
                BOOST_REQUIRE_MESSAGE(!has_tablet_routing(result),
                    "Did not expect tablets-routing-v1 payload on cross-shard request for strongly consistent table");
                BOOST_REQUIRE_MESSAGE(!has_tablets_routing_v2(result),
                    "V1-only connection must not receive tablets-routing-v2 payload");
            });
        }).get();

        // Part 2 (replica shard): with V2 enabled, a mismatching tablet version
        // block must yield a tablets-routing-v2 payload, and a matching one must
        // not. The check only runs on the shard that hosts the tablet replica;
        // a request to any other shard is redirected before the version check.
        smp::submit_to(local_shard, [&e] {
            return seastar::async([&e] {
                cql_transport::cql_protocol_extension_enum_set exts = e.local_client_state().get_protocol_extensions();
                exts.remove(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V1);
                exts.set(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V2_EXPERIMENTAL);
                e.local_client_state().set_protocol_extensions(std::move(exts));

                const auto insert_id = e.prepare("INSERT INTO ks_tablet.tbl (pk, v) VALUES (?, ?)").get();
                const auto make_options = [] {
                    return std::make_unique<cql3::query_options>(
                        db::consistency_level::QUORUM,
                        cql3::raw_value_vector_with_unset({
                            cql3::raw_value::make_value(int32_type->decompose(int32_t{1})),
                            cql3::raw_value::make_value(int32_type->decompose(int32_t{42})),
                        }),
                        cql3::query_options::specific_options::DEFAULT);
                };
                const auto tablet_version_of = [&] (::shared_ptr<cql_transport::messages::result_message> result) {
                    const auto& payload = result->custom_payload().value().at("tablets-routing-v2");
                    // The tuple is (first token: u64, last token: u64, replicas: List<Tuple<UUID, u32>>, version: u64).
                    const auto fields = value_cast<tuple_type_impl::native_type>(replica::get_tablet_info_v2_type()->deserialize(payload));
                    return locator::tablet_version{std::bit_cast<uint64_t>(value_cast<int64_t>(fields[3]))};
                };

                // The version is only known through the routing information a mismatching
                // block brings back. Two blocks that differ in the value nibble can't both
                // match, so one of these two writes returns it. The write itself waits for
                // the raft group's leader, so there is nothing to poll for here.
                const auto get_tablet_version = [&] {
                    for (const auto block : {locator::tablet_version_block{0x00}, locator::tablet_version_block{0x01}}) {
                        auto options = make_options();
                        options->set_tablet_version_block(block);
                        const auto result = e.execute_prepared_with_qo(insert_id, std::move(options)).get();
                        if (has_tablets_routing_v2(result)) {
                            return tablet_version_of(result);
                        }
                    }
                    throw std::runtime_error("Couldn't obtain strongly consistent tablet version");
                };
                const auto version = get_tablet_version();

                const auto correct_tvb = extract_tablet_version_block(version, 0);
                // Keep the same block index, but change its value to force a mismatch.
                const auto wrong_tvb = locator::tablet_version_block{correct_tvb.value() ^ 0x0F};

                // Mismatching block: tablets-routing-v2 payload SHOULD be returned.
                auto wrong_options = make_options();
                wrong_options->set_tablet_version_block(wrong_tvb);

                const auto bad_result = e.execute_prepared_with_qo(insert_id, std::move(wrong_options)).get();
                BOOST_REQUIRE_MESSAGE(!has_tablet_routing(bad_result),
                    "Did not expect tablets-routing-v1 payload");
                BOOST_REQUIRE_MESSAGE(has_tablets_routing_v2(bad_result),
                    "Expected tablets-routing-v2 payload on version mismatch");

                // Verify the payload can be deserialized.
                const auto& payload = bad_result->custom_payload().value().at("tablets-routing-v2");
                const auto type = replica::get_tablet_info_v2_type();
                // Deserialize the tuple: (u64, u64, List<Tuple<UUID, u32>>, u64).
                const auto val = type->deserialize(payload);
                BOOST_REQUIRE(!val.is_null());

                // Matching block: no payload should be returned.
                auto ok_options = make_options();
                ok_options->set_tablet_version_block(correct_tvb);

                const auto ok_result = e.execute_prepared_with_qo(insert_id, std::move(ok_options)).get();
                BOOST_REQUIRE_MESSAGE(!has_tablet_routing(ok_result),
                    "Did not expect tablets-routing-v1 payload");
                BOOST_REQUIRE_MESSAGE(!has_tablets_routing_v2(ok_result),
                    "Did not expect tablets-routing-v2 payload on version match");
            });
        }).get();
    }, [] {
        auto cfg = tablet_v2_cql_test_config();
        // Part 1 deliberately targets the wrong shard; following the bounce
        // would answer from the right one and defeat the check.
        cfg.follow_shard_bounces = false;
        return cfg;
    }());
}

// A prepared statement whose partition key isn't fully bound by markers has no
// partition-key bind indices, so the driver can't compute its token and can't
// use routing information returned for it. Don't return it.
//
// Covers eventually and strongly consistent tables, INSERT, UPDATE and SELECT,
// a simple and a composite partition key, and every way of giving the primary
// key columns: as bind markers or as literals. A statement must get routing
// information exactly when its partition key is fully bound by markers.
//
// Reproduces SCYLLADB-5184.
SEASTAR_TEST_CASE(test_tablets_routing_v2_partition_key_bind_markers) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        struct bind_marker_case {
            std::string_view pk;
            std::string_view ck;
            std::string_view v;
            // Whether routing information is expected.
            bool routing_information_for_tbl;
            bool routing_information_for_tbl_composite;
        };
        static constexpr std::array<bind_marker_case, 8> bind_marker_cases = {{
            // pk   ck   v    tbl    tbl_composite
            {"?", "?", "?", true,  true},
            {"?", "?", "1", true,  true},
            {"?", "1", "?", true,  false},
            {"?", "1", "1", true,  false},
            {"1", "?", "?", false, false},
            {"1", "?", "1", false, false},
            {"1", "1", "?", false, false},
            {"1", "1", "1", false, false},
        }};
        struct keyspace_case {
            sstring name;
            bool strongly_consistent;
        };
        std::array<keyspace_case, 2> keyspaces = {{
            {"ks_ec", false},
            {"ks_sc", true}
        }};
        struct table_case {
            sstring name;
            bool composite_pk;
        };
        std::array<table_case, 2> tables = {{
            {"tbl", false},
            {"tbl_composite", true}
        }};

        for (const auto& ks : keyspaces) {
            e.execute_cql(seastar::format(
                "CREATE KEYSPACE {} WITH replication = "
                "{{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} "
                "AND tablets = {{'initial': 1}} "
                "{}",
                ks.name,
                ks.strongly_consistent ? "AND consistency = 'global'" : "")).get();
            e.execute_cql(seastar::format("CREATE TABLE {}.tbl (pk int, ck int, v int, PRIMARY KEY (pk, ck))", ks.name)).get();
            e.execute_cql(seastar::format("CREATE TABLE {}.tbl_composite (pk int, ck int, v int, PRIMARY KEY ((pk, ck)))", ks.name)).get();
        }

        for (const auto& schema_case : std::views::cartesian_product(keyspaces, tables)) {
            const auto& [ks, table] = schema_case;
            const auto schema = e.local_db().find_schema(ks.name, table.name);
            // Every statement below targets pk = 1 and ck = 1.
            const auto one = int32_type->decompose(int32_t{1});
            const auto pk = table.composite_pk
                    ? partition_key::from_exploded(*schema, {one, one})
                    : partition_key::from_singular(*schema, int32_t{1});
            // The table has a single tablet, so this is the shard hosting its replica.
            const auto shard = schema->table().shard_for_reads(dht::get_token(*schema, pk.view()));

            smp::submit_to(shard, [&e, ks, table] {
                return seastar::async([&e, ks, table] {
                    cql_transport::cql_protocol_extension_enum_set exts = e.local_client_state().get_protocol_extensions();
                    exts.remove(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V1);
                    exts.set(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V2_EXPERIMENTAL);
                    e.local_client_state().set_protocol_extensions(std::move(exts));

                    // Executes the statement once with each of two blocks that differ only in
                    // their value nibble. They can't both match the tablet's version, so if the
                    // version is checked, at least one of the responses carries routing information.
                    const auto returns_routing_information = [&e] (const sstring& cql, const bind_marker_case& bm_case, const bool select) {
                        const auto id = e.prepare(cql).get();
                        // SELECT doesn't use v.
                        const auto fields = select
                                ? std::vector{bm_case.pk, bm_case.ck}
                                : std::vector{bm_case.pk, bm_case.ck, bm_case.v};
                        const size_t marker_count = std::ranges::count(fields, "?");
                        const cql3::raw_value value = cql3::raw_value::make_value(int32_type->decompose(int32_t{1}));
                        const auto values = std::vector<cql3::raw_value>(marker_count, value);

                        bool routing_information = false;
                        for (const auto block : {locator::tablet_version_block{0x00}, locator::tablet_version_block{0x01}}) {
                            auto options = std::make_unique<cql3::query_options>(
                                db::consistency_level::QUORUM,
                                cql3::raw_value_vector_with_unset(values),
                                cql3::query_options::specific_options::DEFAULT);
                            options->set_tablet_version_block(block);
                            const auto result = e.execute_prepared_with_qo(id, std::move(options)).get();
                            routing_information |= has_tablets_routing_v2(result);
                        }

                        return routing_information;
                    };

                    const auto check = [&] (const sstring& cql, const bind_marker_case& bm_case, const bool select) {
                        const bool expected = table.composite_pk
                                ? bm_case.routing_information_for_tbl_composite
                                : bm_case.routing_information_for_tbl;
                        const bool returned = returns_routing_information(cql, bm_case, select);
                        const auto message = seastar::format("{}: tablets-routing-v2 payload was{}expected",
                                cql, expected ? " " : " not ");
                        BOOST_REQUIRE_MESSAGE(returned == expected, message);
                    };

                    for (const bind_marker_case& bm_case : bind_marker_cases) {
                        const auto insert = seastar::format("INSERT INTO {}.{} (pk, ck, v) VALUES ({}, {}, {})",
                                ks.name, table.name, bm_case.pk, bm_case.ck, bm_case.v);
                        check(insert, bm_case, false);
                        const auto update = seastar::format("UPDATE {}.{} SET v = {} WHERE pk = {} AND ck = {}",
                                ks.name, table.name, bm_case.v, bm_case.pk, bm_case.ck);
                        check(update, bm_case, false);
                        const auto select = seastar::format("SELECT v FROM {}.{} WHERE pk = {} AND ck = {}",
                                ks.name, table.name, bm_case.pk, bm_case.ck);
                        check(select, bm_case, true);
                    }
                });
            }).get();
        }
    }, tablet_v2_cql_test_config());
}

// Conditional (LWT) statements used to return only tablets-routing-v1
// information. A driver that negotiated TABLETS_ROUTING_V2 doesn't negotiate
// V1, so it got no routing information at all for them.
//
// Conditional statements exist only for eventually consistent tables; strongly
// consistent keyspaces reject them. As for any other statement, routing
// information must be returned exactly when the partition key is fully bound
// by markers.
//
// Reproduces SCYLLADB-5096.
SEASTAR_TEST_CASE(test_tablets_routing_v2_conditional_statements) {
    auto cfg = tablet_v2_cql_test_config();
    // Paxos needs storage_proxy::remote.
    cfg.need_remote_proxy = true;

    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_tablet WITH replication = "
            "{'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
            "AND tablets = {'initial': 1}").get();
        e.execute_cql("CREATE TABLE ks_tablet.tbl (pk int, ck int, v int, PRIMARY KEY (pk, ck))").get();

        const auto schema = e.local_db().find_schema("ks_tablet", "tbl");
        const auto pk = partition_key::from_singular(*schema, int32_t{1});
        // The table has a single tablet, so this is the shard hosting its replica.
        const auto shard = schema->table().shard_for_reads(dht::get_token(*schema, pk.view()));

        smp::submit_to(shard, [&e] {
            return seastar::async([&e] {
                cql_transport::cql_protocol_extension_enum_set exts = e.local_client_state().get_protocol_extensions();
                exts.remove(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V1);
                exts.set(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V2_EXPERIMENTAL);
                e.local_client_state().set_protocol_extensions(std::move(exts));

                struct conditional_case {
                    std::string_view cql;
                    size_t marker_count;
                    bool routing_information;
                };
                static constexpr std::array<conditional_case, 6> conditional_cases = {{
                    {"INSERT INTO {} (pk, ck, v) VALUES (?, ?, ?) IF NOT EXISTS", 3, true},
                    {"UPDATE {} SET v = ? WHERE pk = ? AND ck = ? IF v = ?",      4, true},
                    {"DELETE FROM {} WHERE pk = ? AND ck = ? IF EXISTS",          2, true},
                    {"INSERT INTO {} (pk, ck, v) VALUES (1, ?, ?) IF NOT EXISTS", 2, false},
                    {"UPDATE {} SET v = ? WHERE pk = 1 AND ck = ? IF v = ?",      3, false},
                    {"DELETE FROM {} WHERE pk = 1 AND ck = ? IF EXISTS",          1, false},
                }};

                for (const auto& c : conditional_cases) {
                    const auto stmt = seastar::format(fmt::runtime(c.cql), "ks_tablet.tbl");
                    const auto id = e.prepare(stmt).get();
                    const cql3::raw_value value = cql3::raw_value::make_value(int32_type->decompose(int32_t{1}));
                    const std::vector<cql3::raw_value> values(c.marker_count, value);

                    // Execute the statement once with each of two blocks that differ only in their
                    // value nibble. They can't both match the tablet's version, so if the version
                    // is checked, at least one of the responses carries routing information.
                    bool routing_information = false;
                    for (const auto block : {locator::tablet_version_block{0x00}, locator::tablet_version_block{0x01}}) {
                        auto options = std::make_unique<cql3::query_options>(
                            db::consistency_level::QUORUM,
                            cql3::raw_value_vector_with_unset(values),
                            cql3::query_options::specific_options::DEFAULT);
                        options->set_tablet_version_block(block);
                        const auto result = e.execute_prepared_with_qo(id, std::move(options)).get();
                        const auto msg = seastar::format("{}: did not expect a tablets-routing-v1 payload on a V2 connection", stmt);
                        BOOST_REQUIRE_MESSAGE(!has_tablet_routing(result), msg);
                        routing_information |= has_tablets_routing_v2(result);
                    }

                    const auto msg = seastar::format("{}: tablets-routing-v2 payload was{}expected",
                            stmt, c.routing_information ? " " : " not ");
                    BOOST_REQUIRE_MESSAGE(routing_information == c.routing_information, msg);
                }
            });
        }).get();
    }, std::move(cfg));
}

// Executes a statement, given as query text or as the ID of a prepared
// statement, and tells whether the response carries tablets-routing-v1
// information. A statement that has to run on another shard, like LWT, bounces
// there. It's then executed there the way the transport does: with the client
// state moved there, which remembers the shard the request came to.
static bool returns_tablets_routing_v1(cql_test_env& e,
        const std::variant<sstring, cql3::prepared_cache_key_type>& statement,
        const std::vector<cql3::raw_value>& values,
        db::consistency_level cl) {
    const auto make_options = [&] {
        return std::make_unique<cql3::query_options>(cl,
                cql3::raw_value_vector_with_unset(values),
                cql3::query_options::specific_options::DEFAULT);
    };
    const auto* query = std::get_if<sstring>(&statement);
    const auto* id = std::get_if<cql3::prepared_cache_key_type>(&statement);

    const auto result = query
            ? e.execute_cql(*query, make_options()).get()
            : e.execute_prepared_with_qo(*id, make_options()).get();
    if (!result->as_bounce()) {
        return has_tablet_routing(result);
    }

    const auto moved_client_state = e.local_client_state().move_to_other_shard();
    return smp::submit_to(result->as_bounce()->target_shard(), [&] {
        return seastar::async([&] {
            auto client_state = moved_client_state.get();
            service::query_state query_state(client_state, empty_service_permit());
            auto& qp = e.local_qp();
            const auto options = make_options();
            ::shared_ptr<cql_transport::messages::result_message> result;

            if (query) {
                result = qp.execute_direct_without_checking_exception_message(
                        std::string_view(*query), query_state,
                        e.test_dialect(), *options).get();
            } else {
                auto prepared = qp.get_prepared(*id);
                BOOST_REQUIRE(prepared);
                options->prepare(prepared->bound_names);
                auto stmt = prepared->statement;
                result = qp.execute_prepared_without_checking_exception_message(
                        query_state, std::move(stmt),
                        *options, std::move(prepared),
                        *id, false).get();
            }

            return has_tablet_routing(cql_transport::messages::propagate_exception_as_future(
                    std::move(result)).get());
        });
    }).get();
}

// Executes a statement, given as query text or as the ID of a prepared
// statement, on this shard with tablets-routing-v2 negotiated, once with each
// of two blocks that differ only in their value nibble. They can't both match
// the tablet's version, so if the server checks the version, at least one of
// the responses carries routing information. Tells whether one does. The client
// state of the shard negotiates what it did before afterwards.
//
// Only an EXECUTE request carries a tablet version block, so the server never
// gets one with query text.
static bool returns_tablets_routing_v2(cql_test_env& e,
        const std::variant<sstring, cql3::prepared_cache_key_type>& statement,
        const std::vector<cql3::raw_value>& values,
        db::consistency_level cl) {
    const auto* query = std::get_if<sstring>(&statement);
    const auto* id = std::get_if<cql3::prepared_cache_key_type>(&statement);

    const auto original_exts = e.local_client_state().get_protocol_extensions();
    auto exts = original_exts;
    exts.remove(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V1);
    exts.set(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V2_EXPERIMENTAL);
    e.local_client_state().set_protocol_extensions(std::move(exts));

    bool routing_information = false;
    for (const auto block : {locator::tablet_version_block{0x00}, locator::tablet_version_block{0x01}}) {
        ::shared_ptr<cql_transport::messages::result_message> result;
        auto options = std::make_unique<cql3::query_options>(cl,
                cql3::raw_value_vector_with_unset(values),
                cql3::query_options::specific_options::DEFAULT);

        if (query) {
            result = e.execute_cql(*query, std::move(options)).get();
        } else {
            options->set_tablet_version_block(block);
            result = e.execute_prepared_with_qo(*id, std::move(options)).get();
        }

        routing_information |= has_tablets_routing_v2(result);
    }

    e.local_client_state().set_protocol_extensions(original_exts);
    return routing_information;
}

// On an eventually consistent table, the query text of a statement gets no
// routing information. Once prepared, the statement gets tablets-routing-v1
// information on the wrong shard, and tablets-routing-v2 information if its
// tablet version block doesn't match. `shard` is the shard of the partition the
// statement accesses.
static void check_eventually_consistent_routing(cql_test_env& e,
        const sstring& stmt,
        const std::vector<cql3::raw_value>& values,
        db::consistency_level cl,
        unsigned shard) {
    const auto id = e.prepare(stmt).get();

    smp::submit_to((shard + 1) % this_smp_shard_count(), [&] {
        return seastar::async([&] {
            BOOST_REQUIRE_MESSAGE(!returns_tablets_routing_v1(e, stmt, values, cl),
                    seastar::format("{} at {}: unexpected tablets-routing-v1 payload for query text", stmt, cl));
            BOOST_REQUIRE_MESSAGE(returns_tablets_routing_v1(e, id, values, cl),
                    seastar::format("{} at {}: expected tablets-routing-v1 payload", stmt, cl));
        });
    }).get();

    // On the shard of the partition, so that the statement doesn't bounce.
    smp::submit_to(shard, [&] {
        return seastar::async([&] {
            BOOST_REQUIRE_MESSAGE(!returns_tablets_routing_v2(e, stmt, values, cl), seastar::format(
                    "{} at {}: unexpected tablets-routing-v2 payload for query text", stmt, cl));
            BOOST_REQUIRE_MESSAGE(returns_tablets_routing_v2(e, id, values, cl), seastar::format(
                    "{} at {}: expected tablets-routing-v2 payload", stmt, cl));
        });
    }).get();
}

// On a strongly consistent table, the query text of a statement gets no
// routing information. Once prepared, the statement gets tablets-routing-v2
// information if its tablet version block doesn't match. `shard` is the
// shard of the partition the statement accesses.
static void check_strongly_consistent_routing(cql_test_env& e,
        const sstring& stmt,
        const std::vector<cql3::raw_value>& values,
        db::consistency_level cl,
        unsigned shard) {
    const auto id = e.prepare(stmt).get();

    smp::submit_to(shard, [&] {
        return seastar::async([&] {
            BOOST_REQUIRE_MESSAGE(!returns_tablets_routing_v2(e, stmt, values, cl), seastar::format(
                    "{} at {}: unexpected tablets-routing-v2 payload for query text", stmt, cl));
            BOOST_REQUIRE_MESSAGE(returns_tablets_routing_v2(e, id, values, cl), seastar::format(
                    "{} at {}: expected tablets-routing-v2 payload", stmt, cl));
        });
    }).get();
}

// Reproducer of SCYLLADB-5658.
//
// The driver computes the token of a statement from the partition key bind
// indices it got in the PREPARED metadata of the statement. Query text has no
// such metadata, even if it binds the partition key, so it must not get routing
// information of either extension. Prepared statements of every kind must still
// get it.
SEASTAR_TEST_CASE(test_sending_tablet_info_only_for_prepared_statements) {
    // The statements have to hit the wrong shard.
    if (this_smp_shard_count() < 2) {
        std::cerr << "Cannot run test " << get_name() << " with this_smp_shard_count() < 2" << std::endl;
        return make_ready_future<>();
    }

    auto cfg = tablet_v2_cql_test_config();
    // Paxos needs storage_proxy::remote.
    cfg.need_remote_proxy = true;
    // The test follows the bounces itself; cql_test_env would drop the payload.
    cfg.follow_shard_bounces = false;

    // A statement of each kind the server returns routing information for, binding
    // the partition key. The statements are on a table (pk int, ck int, v int,
    // PRIMARY KEY (pk, ck)), which {} stands for, and all their bind markers are
    // ints.
    struct routable_statement {
        std::string_view cql;
        db::consistency_level cl;
        // Whether strongly consistent tables support the statement.
        bool strongly_consistent;
    };
    static constexpr std::array<routable_statement, 8> routable_statements = {{
        {"INSERT INTO {} (pk, ck, v) VALUES (?, ?, ?)",               db::consistency_level::QUORUM, true},
        {"UPDATE {} SET v = ? WHERE pk = ? AND ck = ?",               db::consistency_level::QUORUM, true},
        {"DELETE FROM {} WHERE pk = ? AND ck = ?",                    db::consistency_level::QUORUM, true},
        {"SELECT v FROM {} WHERE pk = ?",                             db::consistency_level::QUORUM, true},
        {"INSERT INTO {} (pk, ck, v) VALUES (?, ?, ?) IF NOT EXISTS", db::consistency_level::QUORUM, false},
        {"UPDATE {} SET v = ? WHERE pk = ? AND ck = ? IF v = ?",      db::consistency_level::QUORUM, false},
        {"DELETE FROM {} WHERE pk = ? AND ck = ? IF EXISTS",          db::consistency_level::QUORUM, false},
        {"SELECT v FROM {} WHERE pk = ?",                             db::consistency_level::SERIAL, false},
    }};

    return do_with_cql_env_thread([] (cql_test_env& e) {
        // The shard of a partition mustn't change once the test has picked it.
        e.get_storage_service().local().set_tablet_balancing_enabled(false).get();
        constexpr static int32_t pk_value = 1;

        // Creates a table in a new keyspace, and returns the shard of the
        // partition pk = 1.
        const auto create_table = [&e] (std::string_view ks, bool strongly_consistent) {
            e.execute_cql(seastar::format(
                "CREATE KEYSPACE {} WITH replication = "
                "{{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} "
                "AND tablets = {{'initial': 1}} "
                "AND consistency = '{}'",
                ks, strongly_consistent ? "global" : "eventual")).get();
            e.execute_cql(seastar::format(
                "CREATE TABLE {}.tbl (pk int, ck int, v int, PRIMARY KEY (pk, ck))", ks)).get();

            const auto schema = e.local_db().find_schema(sstring(ks), "tbl");
            const auto pk = partition_key::from_singular(*schema, pk_value);
            return schema->table().shard_for_reads(dht::get_token(*schema, pk.view()));
        };
        const unsigned ec_shard = create_table("ks_ec", false);
        const unsigned sc_shard = create_table("ks_sc", true);

        const auto value = cql3::raw_value::make_value(int32_type->decompose(pk_value));
        for (const auto& s : routable_statements) {
            const size_t marker_count = std::ranges::count(s.cql, '?');
            const std::vector<cql3::raw_value> values(marker_count, value);
            const auto ec_stmt = seastar::format(fmt::runtime(s.cql), "ks_ec.tbl");
            const auto sc_stmt = seastar::format(fmt::runtime(s.cql), "ks_sc.tbl");

            check_eventually_consistent_routing(e, ec_stmt, values, s.cl, ec_shard);
            if (s.strongly_consistent) {
                check_strongly_consistent_routing(e, sc_stmt, values, s.cl, sc_shard);
            }
        }
    }, std::move(cfg));
}

// A prepared batch is sent as an EXECUTE request, which carries a tablet
// version block like for any other prepared statement. The driver computes the
// token from the partition key bind indices of the batch, so a strongly
// consistent batch must get routing information exactly when it has them.
// Eventually consistent batches never get routing information.
SEASTAR_TEST_CASE(test_tablets_routing_v2_prepared_batches) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        struct keyspace_case {
            sstring name;
            bool strongly_consistent;
        };
        const std::array<keyspace_case, 2> keyspaces = {{
            {"ks_ec", false},
            {"ks_sc", true}
        }};
        struct batch_case {
            // The statements of the batch. {} stands for the table.
            std::vector<std::string_view> statements;
            bool composite_pk;
            // Whether the batch has partition key bind indices.
            bool routing_information;
        };
        // Every literal and every bound value is 1, so all statements of a batch
        // target the same partition, as a strongly consistent batch must.
        const std::vector<batch_case> batch_cases = {{
            {{"INSERT INTO {} (pk, ck, v) VALUES (?, 1, ?)",
              "UPDATE {} SET v = ? WHERE pk = 1 AND ck = 2"}, false, true},
            {{"INSERT INTO {} (pk, ck, v) VALUES (1, 1, ?)",
              "INSERT INTO {} (pk, ck, v) VALUES (1, 2, ?)"}, false, false},
            {{"UPDATE {} SET v = 1 WHERE pk = ? AND ck = 1",
              "DELETE FROM {} WHERE pk = ? AND ck = 2"}, false, true},
            // The partition key is bound across statements.
            {{"INSERT INTO {} (pk1, pk2, v) VALUES (?, 1, ?)",
              "INSERT INTO {} (pk1, pk2, v) VALUES (1, ?, 1)"}, true, true},
            // No statement binds pk2.
            {{"INSERT INTO {} (pk1, pk2, v) VALUES (?, 1, ?)",
              "INSERT INTO {} (pk1, pk2, v) VALUES (?, 1, 1)"}, true, false},
            {{"INSERT INTO {} (pk1, pk2, v) VALUES (1, 1, ?)"}, true, false},
        }};

        for (const auto& ks : keyspaces) {
            e.execute_cql(seastar::format(
                "CREATE KEYSPACE {} WITH replication = "
                "{{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} "
                "AND tablets = {{'initial': 1}} "
                "AND consistency = '{}'",
                ks.name,
                ks.strongly_consistent ? "global" : "eventual")).get();
            e.execute_cql(seastar::format("CREATE TABLE {}.tbl (pk int, ck int, v int, "
                    "PRIMARY KEY (pk, ck))", ks.name)).get();
            e.execute_cql(seastar::format("CREATE TABLE {}.tbl_composite (pk1 int, pk2 int, "
                    "v int, PRIMARY KEY ((pk1, pk2)))", ks.name)).get();
        }
        // If the tablet migrates between attempts, we may technically fail.
        // Virtually impossible, but let's be solid.
        e.get_storage_service().local().set_tablet_balancing_enabled(false).get();

        for (const auto& [ks, bcase] : std::views::cartesian_product(keyspaces, batch_cases)) {
            const sstring table_name = bcase.composite_pk ? "tbl_composite" : "tbl";
            const sstring table = seastar::format("{}.{}", ks.name, table_name);
            const auto schema = e.local_db().find_schema(ks.name, table_name);
            const auto one = int32_type->decompose(int32_t{1});
            const auto pk = bcase.composite_pk
                    ? partition_key::from_exploded(*schema, {one, one})
                    : partition_key::from_singular(*schema, int32_t{1});
            // The table has a single tablet, so this is the shard hosting its replica.
            const auto shard = schema->table().shard_for_reads(dht::get_token(*schema, pk.view()));

            const std::string statements = bcase.statements
                    | std::views::transform([&table] (const auto& statement) {
                        return fmt::format(fmt::runtime(statement), table);
                    })
                    | std::views::transform([] (const auto& statement) {
                        return fmt::format("{}; ", statement);
                    })
                    | std::views::join_with('\n')
                    | std::ranges::to<std::string>();

            const sstring batch = seastar::format("BEGIN BATCH {} APPLY BATCH", statements);
            const bool expected = ks.strongly_consistent && bcase.routing_information;

            smp::submit_to(shard, [&e, batch, expected] {
                return seastar::async([&e, batch, expected] {
                    cql_transport::cql_protocol_extension_enum_set exts = e.local_client_state().get_protocol_extensions();
                    exts.remove(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V1);
                    exts.set(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V2_EXPERIMENTAL);
                    e.local_client_state().set_protocol_extensions(std::move(exts));

                    const auto id = e.prepare(batch).get();
                    const size_t marker_count = std::ranges::count(batch, '?');
                    const cql3::raw_value value = cql3::raw_value::make_value(int32_type->decompose(int32_t{1}));
                    const auto values = std::vector<cql3::raw_value>(marker_count, value);

                    // The two blocks differ only in their value nibble. They can't both match
                    // the tablet's version, so if the version is checked, at least one of the
                    // responses carries routing information.
                    bool routing_information = false;
                    for (const auto block : {locator::tablet_version_block{0x00}, locator::tablet_version_block{0x01}}) {
                        auto options = std::make_unique<cql3::query_options>(
                            db::consistency_level::QUORUM,
                            cql3::raw_value_vector_with_unset(values),
                            cql3::query_options::specific_options::DEFAULT);
                        options->set_tablet_version_block(block);
                        const auto result = e.execute_prepared_with_qo(id, std::move(options)).get();
                        routing_information |= has_tablets_routing_v2(result);
                    }
                    const auto message = seastar::format("{}: tablets-routing-v2 payload was{}expected",
                            batch, expected ? " " : " not ");
                    BOOST_REQUIRE_MESSAGE(routing_information == expected, message);
                });
            }).get();
        }
    }, tablet_v2_cql_test_config());
}

// The parser counts markers for one statement at a time, but used to hand
// every statement of a multi-statement parse all the markers it had seen so
// far, so a later statement inherited the markers of the ones before it.
SEASTAR_TEST_CASE(test_a_parsed_statement_gets_only_the_markers_of_its_text) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE TABLE ks.tbl (pk int PRIMARY KEY)").get();

        auto& qp = e.local_qp();
        auto stmts = cql3::query_processor::parse_statements(
                "INSERT INTO ks.tbl (pk) VALUES (?); SELECT * FROM ks.tbl;", cql3::internal_dialect());
        BOOST_REQUIRE_EQUAL(stmts.size(), 2);
        auto insert = stmts[0]->prepare(qp.db(), qp.get_cql_stats(), qp.get_cql_config());
        BOOST_REQUIRE_EQUAL(insert->bound_names.size(), 1);
        auto select = stmts[1]->prepare(qp.db(), qp.get_cql_stats(), qp.get_cql_config());
        BOOST_REQUIRE_EQUAL(select->bound_names.size(), 0);

        // A marker name is only a name within its own statement: reused in a
        // later one, it is that statement's own marker, not a reference to
        // the marker the name stood for before.
        auto named = cql3::query_processor::parse_statements(
                "INSERT INTO ks.tbl (pk) VALUES (:a); INSERT INTO ks.tbl (pk) VALUES (:a);", cql3::internal_dialect());
        BOOST_REQUIRE_EQUAL(named.size(), 2);
        for (auto& stmt : named) {
            BOOST_REQUIRE_EQUAL(stmt->prepare(qp.db(), qp.get_cql_stats(), qp.get_cql_config())->bound_names.size(), 1);
        }
    });
}

// Text with no statement is rejected by parse_statements() unless allow_empty::yes is passed.
SEASTAR_THREAD_TEST_CASE(test_parse_statements_with_no_statement) {
    for (std::string_view text : {"", " \n\t", "-- SELECT * FROM ks.tbl;\n", "/* SELECT * FROM ks.tbl; */", ";", " ; ;; "}) {
        BOOST_TEST_INFO("text: '" << text << "'");
        BOOST_REQUIRE_EXCEPTION(cql3::query_processor::parse_statements(text, cql3::internal_dialect()),
                exceptions::syntax_exception, [] (const exceptions::syntax_exception& e) {
            return std::string_view(e.what()).find("no statement found") != std::string_view::npos;
        });
        BOOST_REQUIRE(cql3::query_processor::parse_statements(text, cql3::internal_dialect(), cql3::query_processor::allow_empty::yes).empty());
    }
    // Empty statements before, between and after statements add nothing.
    for (auto [text, count] : std::initializer_list<std::pair<std::string_view, size_t>>{
            {";SELECT * FROM ks.tbl", 1}, {"SELECT * FROM ks.tbl;;", 1}, {";;SELECT * FROM ks.tbl;;\n-- c\n;SELECT * FROM ks.tbl;", 2}}) {
        BOOST_TEST_INFO("text: '" << text << "'");
        BOOST_REQUIRE_EQUAL(cql3::query_processor::parse_statements(text, cql3::internal_dialect()).size(), count);
    }
    // Two statements need a semicolon between them.
    BOOST_REQUIRE_THROW(cql3::query_processor::parse_statements("SELECT * FROM ks.tbl SELECT * FROM ks.tbl", cql3::internal_dialect()),
            exceptions::syntax_exception);
    // Text that is not a statement is a syntax error either way.
    BOOST_REQUIRE_THROW(cql3::query_processor::parse_statements("SELECT", cql3::internal_dialect(), cql3::query_processor::allow_empty::yes), exceptions::syntax_exception);
}

// The test environment computes the id of a prepared statement itself, and
// it has to use the same keyspace the query processor keyed the cache with,
// which is the one selected with USE, not the default one.
SEASTAR_TEST_CASE(test_prepared_statement_after_use) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE other_ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        e.execute_cql("CREATE TABLE other_ks.tbl (pk int PRIMARY KEY, v int)").get();
        e.execute_cql("USE other_ks").get();

        auto id = e.prepare("INSERT INTO tbl (pk, v) VALUES (?, ?)").get();
        e.execute_prepared(id, {
                cql3::raw_value::make_value(int32_type->decompose(1)),
                cql3::raw_value::make_value(int32_type->decompose(2))}).get();

        assert_that(e.execute_cql("SELECT v FROM other_ks.tbl WHERE pk = 1").get())
            .is_rows().with_rows({{int32_type->decompose(2)}});
    });
}

// Regression tests for shard-bounced LWT statements (query_processor::bounce_to_shard).
// forced_bounce_to_shard_counter makes the bounce deterministic regardless of --smp.
#ifdef SCYLLA_ENABLE_ERROR_INJECTION

// LWT/CAS needs storage_proxy's RPC verbs (paxos prepare/accept go through
// storage_proxy::remote() even for a single-node CAS).
static cql_test_config bounce_test_config() {
    cql_test_config cfg;
    cfg.need_remote_proxy = true;
    return cfg;
}

// cql_test_env's bounce cap (10) + 1: the countdown ends exactly as the guard trips,
// so process_forced_rebounce's static counter isn't left mid-countdown for later tests.
static constexpr int64_t max_forced_bounces = 11;

static void force_bounces(int64_t count) {
    utils::error_injection_parameters params;
    params["value"] = std::to_string(count);
    // enable_on_all: the retry can land on any shard, and the injection must be
    // live there too, or the counter it drives gets stuck mid-countdown.
    utils::get_local_injector().enable_on_all("forced_bounce_to_shard_counter", false, std::move(params)).get();
}

// process_forced_rebounce() disables the injection once its countdown completes,
// so a still-enabled injection means the bounce never fired.
static void require_forced_bounces_done() {
    BOOST_REQUIRE(!utils::get_local_injector().is_enabled("forced_bounce_to_shard_counter"));
}

SEASTAR_TEST_CASE(test_lwt_insert_survives_forced_shard_bounce) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        cquery_nofail(e, "CREATE TABLE t (pk int PRIMARY KEY, v int)");

        force_bounces(1);
        auto msg = e.execute_cql("INSERT INTO t (pk, v) VALUES (1, 1) IF NOT EXISTS").get();
        require_forced_bounces_done();
        // Must survive as the CAS result set, not a void message. pk/v null: no prior row.
        assert_that(msg).is_rows().with_size(1).with_row({boolean_type->decompose(true), {}, {}});

        assert_that(e.execute_cql("SELECT v FROM t WHERE pk = 1").get())
            .is_rows().with_size(1).with_row({int32_type->decompose(1)});
    }, bounce_test_config());
}

// A bounced CAS that does not apply must report [applied]=false plus the
// current row - the case a void message could not express at all.
SEASTAR_TEST_CASE(test_lwt_not_applied_result_survives_forced_shard_bounce) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        cquery_nofail(e, "CREATE TABLE t (pk int PRIMARY KEY, v int)");
        cquery_nofail(e, "INSERT INTO t (pk, v) VALUES (1, 7)");

        force_bounces(1);
        auto msg = e.execute_cql("INSERT INTO t (pk, v) VALUES (1, 1) IF NOT EXISTS").get();
        require_forced_bounces_done();
        assert_that(msg).is_rows().with_size(1)
            .with_row({boolean_type->decompose(false), int32_type->decompose(1), int32_type->decompose(7)});

        // The failed CAS must not have overwritten the existing value.
        assert_that(e.execute_cql("SELECT v FROM t WHERE pk = 1").get())
            .is_rows().with_size(1).with_row({int32_type->decompose(7)});
    }, bounce_test_config());
}

// Repeated re-bounces: the injection walks the statement across several shards
// before landing on the right one, exercising the recursive retry path.
SEASTAR_TEST_CASE(test_lwt_survives_repeated_shard_bounces) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        if (this_smp_shard_count() < 2) {
            testlog.info("Skipping test_lwt_survives_repeated_shard_bounces, smp == 1");
            return;
        }
        cquery_nofail(e, "CREATE TABLE t (pk int PRIMARY KEY, v int)");

        force_bounces(3);
        auto msg = e.execute_cql("INSERT INTO t (pk, v) VALUES (1, 1) IF NOT EXISTS").get();
        require_forced_bounces_done();
        assert_that(msg).is_rows().with_size(1).with_row({boolean_type->decompose(true), {}, {}});

        assert_that(e.execute_cql("SELECT v FROM t WHERE pk = 1").get())
            .is_rows().with_size(1).with_row({int32_type->decompose(1)});
    }, bounce_test_config());
}

// The prepared path has its own retry (do_execute_prepared), including the
// re-prepare of bind variables on each attempt.
SEASTAR_TEST_CASE(test_lwt_prepared_survives_forced_shard_bounce) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        cquery_nofail(e, "CREATE TABLE t (pk int PRIMARY KEY, v int)");
        auto id = e.prepare("INSERT INTO t (pk, v) VALUES (?, ?) IF NOT EXISTS").get();

        force_bounces(1);
        auto msg = e.execute_prepared(id, {cql3::raw_value::make_value(int32_type->decompose(1)),
                                           cql3::raw_value::make_value(int32_type->decompose(1))}).get();
        require_forced_bounces_done();
        assert_that(msg).is_rows().with_size(1).with_row({boolean_type->decompose(true), {}, {}});

        assert_that(e.execute_cql("SELECT v FROM t WHERE pk = 1").get())
            .is_rows().with_size(1).with_row({int32_type->decompose(1)});
    }, bounce_test_config());
}

// USE only changes the origin shard's client state; the retry must carry the
// keyspace to the target shard or the unqualified table name fails to resolve.
// Two bounces so that the statement leaves shard 0 even at -c2.
SEASTAR_TEST_CASE(test_lwt_keeps_used_keyspace_across_forced_shard_bounce) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        cquery_nofail(e, "CREATE KEYSPACE ks2 WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}");
        cquery_nofail(e, "USE ks2");
        cquery_nofail(e, "CREATE TABLE t (pk int PRIMARY KEY, v int)");

        force_bounces(2);
        auto msg = e.execute_cql("INSERT INTO t (pk, v) VALUES (1, 1) IF NOT EXISTS").get();
        require_forced_bounces_done();
        assert_that(msg).is_rows().with_size(1).with_row({boolean_type->decompose(true), {}, {}});

        assert_that(e.execute_cql("SELECT v FROM t WHERE pk = 1").get())
            .is_rows().with_size(1).with_row({int32_type->decompose(1)});
    }, bounce_test_config());
}

// Batches bounce via a separate path (batch_statement.cc) the injection above
// doesn't hook; drive a real bounce via tablets instead.
SEASTAR_TEST_CASE(test_lwt_batch_survives_forced_shard_bounce) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        if (this_smp_shard_count() < 2) {
            testlog.info("Skipping test_lwt_batch_survives_forced_shard_bounce, smp == 1");
            return;
        }
        e.execute_cql("create keyspace ks_batch_bounce with replication = "
            "{'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
            "and tablets = {'initial': 1};").get();

        // Create dummy tables until the next table's tablet lands on a foreign
        // shard (see test_tablet_routing_info_after_cas_shard_bounce above).
        schema_ptr schema;
        for (unsigned i = 0; ; ++i) {
            BOOST_REQUIRE_MESSAGE(i <= this_smp_shard_count(), "Could not place tablet on a foreign shard");
            auto tbl = format("tbl_{}", i);
            e.execute_cql(format("create table ks_batch_bounce.{} (pk int, ck int, v int, PRIMARY KEY (pk, ck));", tbl)).get();
            schema = e.local_db().find_schema("ks_batch_bounce", tbl);
            auto pk = partition_key::from_singular(*schema, int32_t(1));
            if (schema->table().shard_for_reads(dht::get_token(*schema, pk.view())) != this_shard_id()) {
                break;
            }
        }

        e.execute_batch({format("INSERT INTO ks_batch_bounce.{} (pk, ck, v) VALUES (1, 1, 1) IF NOT EXISTS", schema->cf_name()),
                         format("INSERT INTO ks_batch_bounce.{} (pk, ck, v) VALUES (1, 2, 2)", schema->cf_name())},
                        cql3::statements::batch_statement::type::LOGGED,
                        std::make_unique<cql3::query_options>(cql3::query_options::DEFAULT)).get();

        assert_that(e.execute_cql(format("SELECT ck, v FROM ks_batch_bounce.{} WHERE pk = 1", schema->cf_name())).get())
            .is_rows().with_size(2)
            .with_row({int32_type->decompose(1), int32_type->decompose(1)})
            .with_row({int32_type->decompose(2), int32_type->decompose(2)});
    }, [] {
        auto cfg = tablet_cql_test_config();
        cfg.need_remote_proxy = true;
        return cfg;
    }());
}

// A bounce loop must fail loudly instead of recursing until the stack dies.
SEASTAR_TEST_CASE(test_shard_bounce_loop_is_bounded) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        if (this_smp_shard_count() < 2) {
            testlog.info("Skipping test_shard_bounce_loop_is_bounded, smp == 1");
            return;
        }
        cquery_nofail(e, "CREATE TABLE t (pk int PRIMARY KEY, v int)");

        force_bounces(max_forced_bounces);
        BOOST_REQUIRE_THROW(e.execute_cql("INSERT INTO t (pk, v) VALUES (1, 1) IF NOT EXISTS").get(),
                            std::runtime_error);
        require_forced_bounces_done();
    }, bounce_test_config());
}

#endif // SCYLLA_ENABLE_ERROR_INJECTION

// A bounced paged SELECT must keep its paging state, or the caller silently
// stops after the first page.
SEASTAR_TEST_CASE(test_paged_serial_select_survives_shard_bounce) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        if (this_smp_shard_count() < 2) {
            testlog.info("Skipping test_paged_serial_select_survives_shard_bounce, smp == 1");
            return;
        }
        cquery_nofail(e, "CREATE TABLE t (pk int, ck int, PRIMARY KEY (pk, ck))");
        auto schema = e.local_db().find_schema("ks", "t");
        int32_t pk = 0;
        while (service::cas_shard(*schema, dht::get_token(*schema, partition_key::from_singular(*schema, pk).view())).this_shard()) {
            ++pk;
        }
        for (int ck = 0; ck < 10; ++ck) {
            cquery_nofail(e, format("INSERT INTO t (pk, ck) VALUES ({}, {})", pk, ck));
        }

        const auto query = format("SELECT ck FROM t WHERE pk = {}", pk);
        lw_shared_ptr<service::pager::paging_state> paging_state;
        size_t rows = 0;
        for (;;) {
            auto qo = std::make_unique<cql3::query_options>(db::consistency_level::SERIAL, std::vector<cql3::raw_value>{},
                    cql3::query_options::specific_options{3, paging_state, {}, api::new_timestamp()});
            auto msg = dynamic_pointer_cast<cql_transport::messages::result_message::rows>(e.execute_cql(query, std::move(qo)).get());
            BOOST_REQUIRE(msg);
            rows += msg->rs().result_set().size();
            // Fails instead of looping forever if the retry loses the paging state.
            BOOST_REQUIRE_LE(rows, 10);
            auto ps = msg->rs().get_metadata().paging_state();
            if (!ps) {
                break;
            }
            paging_state = make_lw_shared<service::pager::paging_state>(*ps);
        }
        BOOST_REQUIRE_EQUAL(rows, 10);
    }, [] {
        cql_test_config cfg;
        cfg.need_remote_proxy = true;
        return cfg;
    }());
}

BOOST_AUTO_TEST_SUITE_END()
