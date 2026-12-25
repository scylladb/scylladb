/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <boost/test/unit_test.hpp>

#include <filesystem>
#include <stdexcept>

#undef SEASTAR_TESTING_MAIN
#include <seastar/testing/test_case.hh>
#include <seastar/util/defer.hh>

#include "cql3/query_processor.hh"
#include "db/cluster_config_manager.hh"
#include "db/cluster_config_registry.hh"
#include "db/config.hh"
#include "db/initial_cluster_config.hh"
#include "service/storage_proxy.hh"
#include "test/lib/cql_test_env.hh"
#include "test/lib/tmpdir.hh"
#include "utils/UUID_gen.hh"

BOOST_AUTO_TEST_SUITE(initial_cluster_config_test)

namespace {

auto inject_node_oriented_test_option(cql_test_env& e) {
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
    return seastar::defer([] noexcept {
        db::cluster_config_registry::clear_test_only_options_on_all_shards().get();
    });
}

void require_rejected(std::string_view text, std::string_view expected_reason) {
    BOOST_TEST_INFO("statements: " << text);
    BOOST_REQUIRE_EXCEPTION(db::initial_cluster_config::parse(text), std::invalid_argument, [&] (const std::invalid_argument& e) {
        return std::string_view(e.what()).find(expected_reason) != std::string_view::npos;
    });
}

}

// The statements of an initial config become the rows ALTER would have written, for
// every accepted scope, including a datacenter and a rack no node belongs to.
SEASTAR_TEST_CASE(test_initial_cluster_config_statements_become_config_rows) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto clear_test_options = inject_node_oriented_test_option(e);

        auto config = db::initial_cluster_config::parse(R"(
            -- a comment
            ALTER CLUSTER WITH auto_repair_enabled = TRUE;
            ALTER CLUSTER WITH test_node_only_option = 1;
            ALTER DATACENTER dc_future WITH test_node_only_option = 2;
            ALTER RACK dc_future rack_future WITH test_node_only_option = 3;
            ALTER DATACENTER "DC East" WITH test_node_only_option = 4;
            ALTER RACK "DC East" "Rack 1" WITH test_node_only_option = 5;
        )");
        BOOST_REQUIRE_EQUAL(config.size(), 6u);
        BOOST_REQUIRE_EQUAL(config.describe()[3], "RACK dc_future rack_future: test_node_only_option = 3");

        auto mutations = config.make_mutations(e.local_qp(), api::new_timestamp()).get();
        e.get_storage_proxy().local().mutate_locally(std::move(mutations), nullptr).get();

        auto& mgr = e.cluster_config_manager();
        mgr.local().refresh().get();

        using context = db::cluster_config_manager::lookup_context;
        // Stored in its canonical form.
        BOOST_REQUIRE(mgr.local().resolve_config("auto_repair_enabled", context{}) == std::optional<sstring>("true"));
        BOOST_REQUIRE(mgr.local().resolve_config("test_node_only_option", context{.dc_name = "dc_other"}) == std::optional<sstring>("1"));
        BOOST_REQUIRE(mgr.local().resolve_config("test_node_only_option", context{.dc_name = "dc_future", .rack_name = "rack_other"}) == std::optional<sstring>("2"));
        BOOST_REQUIRE(mgr.local().resolve_config("test_node_only_option", context{.dc_name = "dc_future", .rack_name = "rack_future"}) == std::optional<sstring>("3"));
        // Quoted names keep their case and spaces.
        BOOST_REQUIRE(mgr.local().resolve_config("test_node_only_option", context{.dc_name = "DC East", .rack_name = "Rack 2"}) == std::optional<sstring>("4"));
        BOOST_REQUIRE(mgr.local().resolve_config("test_node_only_option", context{.dc_name = "DC East", .rack_name = "Rack 1"}) == std::optional<sstring>("5"));
        BOOST_REQUIRE(mgr.local().resolve_config("test_node_only_option", context{.dc_name = "dc east", .rack_name = "rack 1"}) == std::optional<sstring>("1"));
    });
}

// The fingerprint identifies the settings, not how they were written.
SEASTAR_TEST_CASE(test_initial_cluster_config_fingerprint) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto clear_test_options = inject_node_oriented_test_option(e);

        auto fingerprint = [] (std::string_view text) {
            return db::initial_cluster_config::parse(text).fingerprint();
        };
        const auto expected = "CLUSTER: auto_repair_enabled = true\nDATACENTER dc1: test_node_only_option = 2";
        BOOST_REQUIRE_EQUAL(fingerprint("ALTER CLUSTER WITH auto_repair_enabled = true; ALTER DATACENTER dc1 WITH test_node_only_option = 2"), expected);
        BOOST_REQUIRE_EQUAL(fingerprint("ALTER DATACENTER dc1 WITH test_node_only_option = 2;\n-- comment\nALTER CLUSTER WITH auto_repair_enabled = TRUE;"), expected);
        BOOST_REQUIRE_NE(fingerprint("ALTER CLUSTER WITH auto_repair_enabled = false; ALTER DATACENTER dc1 WITH test_node_only_option = 2"), expected);
        BOOST_REQUIRE_EQUAL(fingerprint(""), "");
        // Quoting keeps targets apart that would read the same without it.
        BOOST_REQUIRE_NE(fingerprint("ALTER RACK \"a b\" c WITH test_node_only_option = 1"), fingerprint("ALTER RACK a \"b c\" WITH test_node_only_option = 1"));
        BOOST_REQUIRE_EQUAL(db::initial_cluster_config::parse(
                "ALTER RACK \"a b\" c WITH test_node_only_option = 1; ALTER RACK a \"b c\" WITH test_node_only_option = 2").size(), 2u);
    });
}

SEASTAR_TEST_CASE(test_empty_initial_cluster_config) {
    return do_with_cql_env_thread([] (cql_test_env&) {
        BOOST_REQUIRE(db::initial_cluster_config::parse("").empty());
        BOOST_REQUIRE(db::initial_cluster_config::parse(" \n\t").empty());
        // Only comments, as in a template file with every statement commented out.
        BOOST_REQUIRE(db::initial_cluster_config::parse("-- ALTER CLUSTER WITH auto_repair_enabled = true;\n").empty());
    });
}

// Anything that is not a valid override for a new cluster is rejected as a whole.
SEASTAR_TEST_CASE(test_initial_cluster_config_rejects_invalid_statements) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto clear_test_options = inject_node_oriented_test_option(e);

        require_rejected("ALTER CLUSTER WITH auto_repair_enabled = true; CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}",
                "only ALTER CLUSTER, ALTER DATACENTER and ALTER RACK statements are accepted");
        require_rejected("ALTER CLUSTER WITH auto_repair_enabled = ", "Invalid initial cluster config");
        // Parsed with the limits of client CQL, before the statement type is checked.
        sstring nested = "int";
        for (int i = 0; i < 40; ++i) {
            nested = format("frozen<list<{}>>", nested);
        }
        require_rejected(format("CREATE TABLE ks.t (pk int PRIMARY KEY, v {})", nested), "type nested too deeply");
        require_rejected("ALTER CLUSTER WITH no_such_option = 1", "Unknown cluster config option 'no_such_option'");
        require_rejected("ALTER CLUSTER WITH auto_repair_enabled = 5", "Invalid value for cluster config 'auto_repair_enabled'");
        require_rejected("ALTER CLUSTER WITH auto_repair_enabled = null", "set to null");
        require_rejected("ALTER DATACENTER dc1 WITH auto_repair_enabled = true", "Cluster config 'auto_repair_enabled' does not support this scope");
        require_rejected(format("ALTER NODE {} WITH test_node_only_option = 1", utils::UUID_gen::get_time_UUID()), "ALTER NODE is not accepted");
        require_rejected("ALTER CLUSTER WITH auto_repair_enabled = true; ALTER CLUSTER WITH auto_repair_enabled = false", "set more than once at CLUSTER scope");
        // The same option at two scopes is not a duplicate.
        BOOST_REQUIRE_EQUAL(db::initial_cluster_config::parse(
                "ALTER DATACENTER dc1 WITH test_node_only_option = 1; ALTER DATACENTER dc2 WITH test_node_only_option = 2").size(), 2u);
    });
}

// cql_test_env creates its cluster with conf/initial-cluster-config.cql and the test's overrides,
// also when several envs use the same db::config.
SEASTAR_TEST_CASE(test_cql_test_env_initial_cluster_config) {
    using context = db::cluster_config_manager::lookup_context;
    cql_test_config cfg;
    co_await do_with_cql_env_thread([] (cql_test_env& e) {
        auto& mgr = e.cluster_config_manager().local();
        // Set by conf/initial-cluster-config.cql.
        BOOST_REQUIRE(mgr.resolve_config("compaction_controller", context{}) == std::optional<sstring>("rate_matching"));
        BOOST_REQUIRE(mgr.resolve_config("auto_repair_enabled", context{}) == std::nullopt);
    }, cfg);
    cfg.initial_cluster_config = {{"auto_repair_enabled", "true"}, {"compaction_controller", std::nullopt}};
    co_await do_with_cql_env_thread([] (cql_test_env& e) {
        auto& mgr = e.cluster_config_manager().local();
        BOOST_REQUIRE(mgr.resolve_config("compaction_controller", context{}) == std::nullopt);
        BOOST_REQUIRE(mgr.resolve_config("auto_repair_enabled", context{}) == std::optional<sstring>("true"));
    }, cfg);
    // No statement is left, so the env gets no file.
    cfg.initial_cluster_config.clear();
    co_await do_with_cql_env_thread([] (cql_test_env& e) {
        BOOST_REQUIRE(e.db_config().initial_cluster_config_file().empty());
        auto& mgr = e.cluster_config_manager().local();
        BOOST_REQUIRE(mgr.resolve_config("compaction_controller", context{}) == std::nullopt);
        BOOST_REQUIRE(mgr.resolve_config("auto_repair_enabled", context{}) == std::nullopt);
    }, without_conf_initial_cluster_config(cfg));
}

// The env creates the data directory a test names, and applies the config from there.
SEASTAR_TEST_CASE(test_cql_test_env_initial_cluster_config_in_new_data_directory) {
    tmpdir dir;
    cql_test_config cfg;
    cfg.db_config->data_file_directories({(dir.path() / "new").string()}, db::config::config_source::CommandLine);
    co_await do_with_cql_env_thread([] (cql_test_env& e) {
        auto& mgr = e.cluster_config_manager().local();
        BOOST_REQUIRE_EQUAL(std::filesystem::path(e.db_config().data_file_directories()[0]).filename().string(), "new");
        BOOST_REQUIRE(mgr.resolve_config("compaction_controller", {}) == std::optional<sstring>("rate_matching"));
    }, cfg);
}

BOOST_AUTO_TEST_SUITE_END()
