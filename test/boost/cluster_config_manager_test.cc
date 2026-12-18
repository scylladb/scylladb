/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <boost/test/unit_test.hpp>

#include <memory>
#include <optional>
#include <tuple>
#include <variant>
#include <vector>

#undef SEASTAR_TESTING_MAIN
#include <limits>
#include <seastar/testing/test_case.hh>
#include <seastar/testing/thread_test_case.hh>
#include <seastar/util/closeable.hh>
#include <seastar/util/defer.hh>
#include <seastar/core/smp.hh>
#include <seastar/core/sharded.hh>
#include <seastar/json/json_elements.hh>

#include "db/cluster_config_manager.hh"
#include "db/cluster_config_registry.hh"
#include "db/config.hh"
#include "db/object_storage_endpoint_param.hh"
#include "cql3/query_processor.hh"
#include "exceptions/exceptions.hh"
#include "backlog_controller.hh"
#include "compaction/compaction_manager.hh"
#include "replica/database.hh"
#include "types/types.hh"
#include "test/lib/cql_assertions.hh"
#include "test/lib/cql_test_env.hh"
#include "test/lib/eventually.hh"
#include "utils/logalloc.hh"

BOOST_AUTO_TEST_SUITE(cluster_config_manager_test)

namespace {

// Runs fn against the environment's manager (started by cql_test_env the way main() does)
// after a refresh, so the caches reflect every statement issued so far.
void with_config_manager(cql_test_env& e, std::function<void(sharded<db::cluster_config_manager>&)> fn) {
    auto& mgr = e.cluster_config_manager();
    mgr.local().refresh().get();
    fn(mgr);
}

// Records the values passed by the manager for a table-oriented option, so tests can
// assert which tables received an effective value and which resolved to absence.
struct callback_recorder {
    std::vector<std::tuple<sstring, sstring, sstring>> applies; // (keyspace, table, value)
    std::vector<std::pair<sstring, sstring>> clears;            // (keyspace, table)

    size_t apply_count(const sstring& ks, const sstring& tbl) const {
        size_t n = 0;
        for (const auto& a : applies) {
            if (std::get<0>(a) == ks && std::get<1>(a) == tbl) {
                ++n;
            }
        }
        return n;
    }

    std::optional<sstring> last_apply(const sstring& ks, const sstring& tbl) const {
        std::optional<sstring> v;
        for (const auto& a : applies) {
            if (std::get<0>(a) == ks && std::get<1>(a) == tbl) {
                v = std::get<2>(a);
            }
        }
        return v;
    }

    size_t clear_count(const sstring& ks, const sstring& tbl) const {
        size_t n = 0;
        for (const auto& c : clears) {
            if (c.first == ks && c.second == tbl) {
                ++n;
            }
        }
        return n;
    }
};

// Registers an "auto_repair_enabled" callback that records into rec on the environment's
// manager, refreshes so the callback gets its first delivery, then invokes fn. The callback
// is registered on shard 0 only (via local()), and the manager invokes a callback only on
// the shard it was registered on, so the shared recorder stays single-threaded and the
// per-table assertions are deterministic. The per-shard register=invoke contract itself is
// covered by test_callback_registered_on_all_shards_fires_on_all_shards and
// test_callback_registered_on_shard0_fires_only_on_shard0.
void with_config_callback(cql_test_env& e, std::shared_ptr<callback_recorder> rec,
    std::function<void(sharded<db::cluster_config_manager>&)> fn) {
    auto& mgr = e.cluster_config_manager();
    auto registration = mgr.local().register_config_callback(
        "auto_repair_enabled",
        [rec] (const db::cluster_config_registry::option&, const db::cluster_config_manager::lookup_context& ctx, std::optional<sstring> value) {
            if (value) {
                rec->applies.emplace_back(ctx.keyspace_name.value_or(""), ctx.table_name.value_or(""), *value);
            } else {
                rec->clears.emplace_back(ctx.keyspace_name.value_or(""), ctx.table_name.value_or(""));
            }
            return make_ready_future<>();
        });
    mgr.local().refresh().get();
    fn(mgr);
}

}

SEASTAR_TEST_CASE(test_cluster_config_manager_resolves_schema_waterfall) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_cfg WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        e.execute_cql("CREATE TABLE ks_cfg.tbl (pk int PRIMARY KEY, v int)").get();
        e.execute_cql("ALTER CLUSTER WITH auto_repair_enabled = true").get();
        e.execute_cql("ALTER KEYSPACE ks_cfg WITH auto_repair_enabled = false").get();
        e.execute_cql("ALTER TABLE ks_cfg.tbl WITH auto_repair_enabled = true").get();

        with_config_manager(e, [&] (sharded<db::cluster_config_manager>& mgr) {
            auto& manager = mgr.local();
            db::cluster_config_manager::lookup_context ctx;
            ctx.keyspace_name = "ks_cfg";
            ctx.table_name = "tbl";
            BOOST_REQUIRE_EQUAL(manager.resolve_config("auto_repair_enabled", ctx).value_or(""), "true");

            ctx.table_name = std::nullopt;
            BOOST_REQUIRE_EQUAL(manager.resolve_config("auto_repair_enabled", ctx).value_or(""), "false");

            ctx.keyspace_name = std::nullopt;
            BOOST_REQUIRE_EQUAL(manager.resolve_config("auto_repair_enabled", ctx).value_or(""), "true");
        });
    });
}

// The typed accessors resolve the same chain as resolve_config(), but return a usable value
// instead of absence: with no override stored anywhere they yield the default declared on the
// registry entry, and once an override exists they yield it in the option's native type.
SEASTAR_TEST_CASE(test_cluster_config_manager_typed_accessor_falls_back_to_registered_default) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_cfg WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        e.execute_cql("CREATE TABLE ks_cfg.tbl (pk int PRIMARY KEY, v int)").get();

        const auto* opt = db::cluster_config_registry::find("auto_repair_enabled");
        BOOST_REQUIRE(opt != nullptr);
        const bool registered_default = std::get<bool>(opt->default_value);

        with_config_manager(e, [&] (sharded<db::cluster_config_manager>& mgr) {
            auto& manager = mgr.local();
            db::cluster_config_manager::lookup_context ctx;
            ctx.keyspace_name = "ks_cfg";
            ctx.table_name = "tbl";

            // No scope stores an override: resolve_config() reports absence, while the typed
            // accessor turns that absence into the registered default.
            BOOST_REQUIRE(!manager.resolve_config("auto_repair_enabled", ctx));
            BOOST_REQUIRE_EQUAL(manager.resolve_boolean_config(*opt, ctx), registered_default);
        });

        e.execute_cql("ALTER TABLE ks_cfg.tbl WITH auto_repair_enabled = true").get();

        with_config_manager(e, [&] (sharded<db::cluster_config_manager>& mgr) {
            auto& manager = mgr.local();
            db::cluster_config_manager::lookup_context ctx;
            ctx.keyspace_name = "ks_cfg";
            ctx.table_name = "tbl";
            BOOST_REQUIRE_EQUAL(manager.resolve_boolean_config(*opt, ctx), true);

            // The override is on the table, so the keyspace-only context still falls back to
            // the default rather than inheriting the table's value.
            ctx.table_name = std::nullopt;
            BOOST_REQUIRE_EQUAL(manager.resolve_boolean_config(*opt, ctx), registered_default);
        });
    });
}

namespace {

// No shipped option is node-oriented yet, so the node-oriented tests inject a test-only
// one (mirroring the ALTER DATACENTER/RACK/NODE tests in cql_query_test). Returns the
// deferred cleanup that removes the injected option from every shard.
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

// No shipped option is text-typed yet either, so the text-value tests inject one.
auto inject_text_test_option(cql_test_env& e) {
    db::cluster_config_registry::add_test_only_option_on_all_shards(e.get_feature_service(), db::cluster_config_registry::option{
        .name = "test_text_option",
        .scopes = db::cluster_config_registry::scope_set::of<db::cluster_config_registry::scope::cluster>(),
        .default_value = std::string_view(""),
    }).get();
    return seastar::defer([] noexcept {
        db::cluster_config_registry::clear_test_only_options_on_all_shards().get();
    });
}

}

// An integer option may declare a valid_range: values outside it are rejected before anything
// is stored, at every scope, while the bounds themselves are accepted.
SEASTAR_TEST_CASE(test_cluster_config_registry_rejects_integer_value_out_of_range) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        db::cluster_config_registry::add_test_only_option_on_all_shards(e.get_feature_service(), db::cluster_config_registry::option{
            .name = "test_ranged_option",
            .scopes = db::cluster_config_registry::scope_set::of<db::cluster_config_registry::scope::cluster>(),
            .default_value = int64_t(0),
            .valid_range = db::cluster_config_registry::integer_range{.min = 0, .max = 100},
        }).get();
        auto clear_test_options = seastar::defer([] noexcept {
            db::cluster_config_registry::clear_test_only_options_on_all_shards().get();
        });

        const auto* opt = db::cluster_config_registry::find("test_ranged_option");
        BOOST_REQUIRE(opt != nullptr);
        BOOST_REQUIRE(!db::cluster_config_registry::validate_value(*opt, "0"));
        BOOST_REQUIRE(!db::cluster_config_registry::validate_value(*opt, "100"));
        BOOST_REQUIRE(db::cluster_config_registry::validate_value(*opt, "-1"));
        BOOST_REQUIRE(db::cluster_config_registry::validate_value(*opt, "101"));
        // A value that does not parse is still reported as such, not as out of range.
        BOOST_REQUIRE(db::cluster_config_registry::validate_value(*opt, "abc"));

        BOOST_REQUIRE_NO_THROW(e.execute_cql("ALTER CLUSTER WITH test_ranged_option = 100").get());
        BOOST_REQUIRE_THROW(
            e.execute_cql("ALTER CLUSTER WITH test_ranged_option = -1").get(),
            exceptions::invalid_request_exception);
        BOOST_REQUIRE_THROW(
            e.execute_cql("ALTER CLUSTER WITH test_ranged_option = 101").get(),
            exceptions::invalid_request_exception);
    });
}

// A floating-point option may declare a valid_range too. NaN is rejected with or without
// one: it compares false against both bounds, so a range test written the obvious way would
// let it through. The infinities are ordinary values: accepted without a range, and with one
// only where a bound is that infinity or is absent.
SEASTAR_TEST_CASE(test_cluster_config_registry_rejects_floating_point_value_out_of_range) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        namespace registry = db::cluster_config_registry;
        registry::add_test_only_option_on_all_shards(e.get_feature_service(), registry::option{
            .name = "test_ranged_fraction",
            .scopes = registry::scope_set::of<registry::scope::cluster>(),
            .default_value = 0.5,
            .valid_range = registry::floating_point_range::make({0}, {1}),
        }).get();
        registry::add_test_only_option_on_all_shards(e.get_feature_service(), registry::option{
            .name = "test_unranged_double",
            .scopes = registry::scope_set::of<registry::scope::cluster>(),
            .default_value = 0.0,
        }).get();
        registry::add_test_only_option_on_all_shards(e.get_feature_service(), registry::option{
            .name = "test_non_negative_double",
            .scopes = registry::scope_set::of<registry::scope::cluster>(),
            .default_value = 0.0,
            .valid_range = registry::floating_point_range::make_starting_with({0}),
        }).get();
        registry::add_test_only_option_on_all_shards(e.get_feature_service(), registry::option{
            .name = "test_positive_fraction",
            .scopes = registry::scope_set::of<registry::scope::cluster>(),
            .default_value = 0.5,
            .valid_range = registry::floating_point_range::make({0, false}, {1}),
        }).get();
        auto clear_test_options = seastar::defer([] noexcept {
            db::cluster_config_registry::clear_test_only_options_on_all_shards().get();
        });

        const auto* ranged = registry::find("test_ranged_fraction");
        BOOST_REQUIRE(ranged != nullptr);
        for (const auto& ok : {"0", "0.5", "1", "1e-3"}) {
            BOOST_REQUIRE(!registry::validate_value(*ranged, ok));
        }
        for (const auto& bad : {"-0.1", "1.5", "2", "NaN", "Infinity", "-Infinity", "abc", ""}) {
            BOOST_REQUIRE(registry::validate_value(*ranged, bad));
        }
        auto error = registry::validate_value(*ranged, "1.5");
        BOOST_REQUIRE(std::string_view(*error).find("expected a number in the range [0,1]") != std::string_view::npos);

        const auto* unranged = registry::find("test_unranged_double");
        BOOST_REQUIRE(unranged != nullptr);
        for (const auto& ok : {"-1e300", "0", "42.5", "1e300", "Infinity", "-Infinity"}) {
            BOOST_REQUIRE(!registry::validate_value(*unranged, ok));
        }
        BOOST_REQUIRE(registry::validate_value(*unranged, "NaN"));

        const auto* non_negative = registry::find("test_non_negative_double");
        BOOST_REQUIRE(non_negative != nullptr);
        for (const auto& ok : {"0", "1e300", "Infinity"}) {
            BOOST_REQUIRE(!registry::validate_value(*non_negative, ok));
        }
        for (const auto& bad : {"-1e-9", "-Infinity", "NaN"}) {
            BOOST_REQUIRE(registry::validate_value(*non_negative, bad));
        }

        // An exclusive bound is itself outside the range, and the message says so.
        const auto* positive = registry::find("test_positive_fraction");
        BOOST_REQUIRE(positive != nullptr);
        for (const auto& ok : {"1e-300", "0.5", "1"}) {
            BOOST_REQUIRE(!registry::validate_value(*positive, ok));
        }
        for (const auto& bad : {"0", "-0.0", "-1", "1.5", "NaN"}) {
            BOOST_REQUIRE(registry::validate_value(*positive, bad));
        }
        error = registry::validate_value(*positive, "0");
        BOOST_REQUIRE(std::string_view(*error).find("expected a number in the range (0,1]") != std::string_view::npos);

        BOOST_REQUIRE_NO_THROW(e.execute_cql("ALTER CLUSTER WITH test_ranged_fraction = 1").get());
        BOOST_REQUIRE_THROW(
            e.execute_cql("ALTER CLUSTER WITH test_ranged_fraction = 1.5").get(),
            exceptions::invalid_request_exception);
        BOOST_REQUIRE_THROW(
            e.execute_cql("ALTER CLUSTER WITH test_unranged_double = NaN").get(),
            exceptions::invalid_request_exception);
    });
}

// The size-based auto repair trigger compares auto_repair_threshold_size_fraction against an
// unrepaired-to-total ratio that cannot exceed 1, so a larger threshold could never fire;
// rejecting it at the door beats storing a value that silently does nothing.
SEASTAR_TEST_CASE(test_cluster_config_registry_bounds_auto_repair_size_thresholds) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        const auto* fraction = db::cluster_config_registry::find(
                db::cluster_config_registry::option_name::auto_repair_threshold_size_fraction);
        BOOST_REQUIRE(fraction != nullptr);
        for (const auto& ok : {"0", "0.5", "1"}) {
            BOOST_REQUIRE(!db::cluster_config_registry::validate_value(*fraction, ok));
        }
        for (const auto& bad : {"-0.1", "1.5", "2", "NaN", "Infinity", "-Infinity"}) {
            BOOST_REQUIRE(db::cluster_config_registry::validate_value(*fraction, bad));
        }

        const auto* min_size = db::cluster_config_registry::find(
                db::cluster_config_registry::option_name::auto_repair_threshold_min_size_in_bytes);
        BOOST_REQUIRE(min_size != nullptr);
        BOOST_REQUIRE(!db::cluster_config_registry::validate_value(*min_size, "0"));
        BOOST_REQUIRE(db::cluster_config_registry::validate_value(*min_size, "-1"));

        // An out-of-range value is refused on the write path, with the expectation in the message.
        // NaN is refused for not being a number, before the range is consulted.
        for (const auto& [bad, expected] : {std::pair{"1.5", "expected a number in the range [0,1]"}, std::pair{"NaN", "expected a number, got 'NaN'"}}) {
            BOOST_REQUIRE_EXCEPTION(
                e.execute_cql(seastar::format("ALTER CLUSTER WITH auto_repair_threshold_size_fraction = {}", bad)).get(),
                exceptions::invalid_request_exception, [expected] (const exceptions::invalid_request_exception& ex) {
                return std::string_view(ex.what()).find(fmt::format(
                        "Invalid value for cluster config 'auto_repair_threshold_size_fraction': {}", expected)) != std::string_view::npos;
            });
        }
        BOOST_REQUIRE_NO_THROW(e.execute_cql("ALTER CLUSTER WITH auto_repair_threshold_size_fraction = 0.3").get());
    });
}

// DESCRIBE echoes every effective value back both as a property right-hand side and inside
// a "-- from <scope> (...)" provenance comment, and it wraps a described CDC log or paxos
// table in a /* ... */ block. A CQL string literal has no escape for a line break or for
// "*/", so a text value containing either would turn the rest of the dump into something
// that no longer parses (or no longer means the same thing). The registry rejects them at
// the door, which is what makes the "the trailer is always one valid inline comment"
// contract in describe_statement.cc true.
SEASTAR_TEST_CASE(test_cluster_config_registry_rejects_text_value_that_would_break_a_comment) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto clear_test_options = inject_text_test_option(e);

        const auto* opt = db::cluster_config_registry::find("test_text_option");
        BOOST_REQUIRE(opt != nullptr);
        BOOST_REQUIRE(!db::cluster_config_registry::validate_value(*opt, "a plain value"));
        BOOST_REQUIRE(!db::cluster_config_registry::validate_value(*opt, "a lone * and / are fine"));
        BOOST_REQUIRE(db::cluster_config_registry::validate_value(*opt, "two\nlines"));
        BOOST_REQUIRE(db::cluster_config_registry::validate_value(*opt, "a\rreturn"));
        BOOST_REQUIRE(db::cluster_config_registry::validate_value(*opt, "ends the block */ here"));
        BOOST_REQUIRE(!db::cluster_config_registry::validate_value(*opt, std::string(4096, 'a')));
        BOOST_REQUIRE(db::cluster_config_registry::validate_value(*opt, std::string(4097, 'a')));

        BOOST_REQUIRE_NO_THROW(e.execute_cql("ALTER CLUSTER WITH test_text_option = 'a plain value'").get());
        // Match on the message: it is formatted from a std::string_view and an sstring, and
        // the wrong format() overload renders the sstring as a list of characters.
        BOOST_REQUIRE_EXCEPTION(
            e.execute_cql("ALTER CLUSTER WITH test_text_option = 'two\nlines'").get(),
            exceptions::invalid_request_exception, [] (const exceptions::invalid_request_exception& ex) {
            return std::string_view(ex.what()).find("Invalid value for cluster config 'test_text_option': must not contain a line break") != std::string_view::npos;
        });
        BOOST_REQUIRE_THROW(
            e.execute_cql("ALTER CLUSTER WITH test_text_option = 'ends the block */ here'").get(),
            exceptions::invalid_request_exception);
    });
}

// The node-oriented resolution domain: an override on the node shadows the rack's, the
// rack's shadows the datacenter's, and the datacenter's shadows the cluster's. Verified
// by stacking overrides on every scope and peeling them off one at a time.
SEASTAR_TEST_CASE(test_cluster_config_manager_resolves_node_oriented_waterfall) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto clear_test_options = inject_node_oriented_test_option(e);

        const auto& topo = e.shared_token_metadata().local().get()->get_topology();
        const sstring dc = topo.get_datacenter();
        const sstring rack = topo.get_rack();
        const auto node_uuid = topo.my_host_id().uuid();

        e.execute_cql("ALTER CLUSTER WITH test_node_only_option = 1").get();
        e.execute_cql(seastar::format("ALTER DATACENTER \"{}\" WITH test_node_only_option = 2", dc)).get();
        e.execute_cql(seastar::format("ALTER RACK \"{}\" \"{}\" WITH test_node_only_option = 3", dc, rack)).get();
        e.execute_cql(seastar::format("ALTER NODE {} WITH test_node_only_option = 4", node_uuid)).get();

        with_config_manager(e, [&] (sharded<db::cluster_config_manager>& mgr) {
            auto& manager = mgr.local();
            const auto& opt = *db::cluster_config_registry::find("test_node_only_option");
            db::cluster_config_manager::lookup_context ctx;
            ctx.dc_name = dc;
            ctx.rack_name = rack;
            ctx.node_uuid = node_uuid;

            // Every scope stores an override: the node's wins, in text and typed form.
            BOOST_REQUIRE_EQUAL(manager.resolve_config("test_node_only_option", ctx).value_or(""), "4");
            BOOST_REQUIRE_EQUAL(manager.resolve_integer_config(opt, ctx), 4);

            // Peeling the overrides off one scope at a time falls through the chain in order.
            e.execute_cql(seastar::format("ALTER NODE {} WITH test_node_only_option = null", node_uuid)).get();
            mgr.local().refresh().get();
            BOOST_REQUIRE_EQUAL(manager.resolve_config("test_node_only_option", ctx).value_or(""), "3");

            e.execute_cql(seastar::format("ALTER RACK \"{}\" \"{}\" WITH test_node_only_option = null", dc, rack)).get();
            mgr.local().refresh().get();
            BOOST_REQUIRE_EQUAL(manager.resolve_config("test_node_only_option", ctx).value_or(""), "2");

            e.execute_cql(seastar::format("ALTER DATACENTER \"{}\" WITH test_node_only_option = null", dc)).get();
            mgr.local().refresh().get();
            BOOST_REQUIRE_EQUAL(manager.resolve_config("test_node_only_option", ctx).value_or(""), "1");

            // With no override anywhere, resolution reports absence and the typed accessor
            // falls back to the registered default.
            e.execute_cql("ALTER CLUSTER WITH test_node_only_option = null").get();
            mgr.local().refresh().get();
            BOOST_REQUIRE(!manager.resolve_config("test_node_only_option", ctx).has_value());
            BOOST_REQUIRE_EQUAL(manager.resolve_integer_config(opt, ctx), 0);
        });
    });
}

// lsa_background_reclaim_goal_in_mb resolves through the node-oriented chain and is not
// a keyspace or table property.
SEASTAR_TEST_CASE(test_lsa_background_reclaim_goal_is_node_oriented) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        const auto* opt = db::cluster_config_registry::find(db::cluster_config_registry::option_name::lsa_background_reclaim_goal_in_mb);
        BOOST_REQUIRE(opt != nullptr);
        BOOST_REQUIRE(!db::cluster_config_registry::is_table_oriented(*opt));
        BOOST_REQUIRE_EQUAL(std::get<int64_t>(opt->default_value), int64_t(logalloc::default_background_reclaim_goal >> 20));

        e.execute_cql("CREATE KEYSPACE ks_cfg WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        BOOST_REQUIRE_THROW(
            e.execute_cql("ALTER KEYSPACE ks_cfg WITH lsa_background_reclaim_goal_in_mb = 10").get(),
            exceptions::syntax_exception);
        BOOST_REQUIRE_THROW(
            e.execute_cql("ALTER CLUSTER WITH lsa_background_reclaim_goal_in_mb = -1").get(),
            exceptions::invalid_request_exception);

        const auto& topo = e.shared_token_metadata().local().get()->get_topology();
        db::cluster_config_manager::lookup_context ctx;
        ctx.dc_name = topo.get_datacenter();
        ctx.rack_name = topo.get_rack();
        ctx.node_uuid = topo.my_host_id().uuid();

        with_config_manager(e, [&] (sharded<db::cluster_config_manager>& mgr) {
            BOOST_REQUIRE_EQUAL(mgr.local().resolve_integer_config(*opt, ctx), std::get<int64_t>(opt->default_value));
        });

        e.execute_cql("ALTER CLUSTER WITH lsa_background_reclaim_goal_in_mb = 10").get();
        e.execute_cql(seastar::format("ALTER NODE {} WITH lsa_background_reclaim_goal_in_mb = 0", *ctx.node_uuid)).get();

        with_config_manager(e, [&] (sharded<db::cluster_config_manager>& mgr) {
            BOOST_REQUIRE_EQUAL(mgr.local().resolve_integer_config(*opt, ctx), 0);
        });
    });
}

// A node-oriented option has a single callback target: the local node's context, filled
// in from the local topology. The callback is invoked exactly once per change with the
// effective value, and an unchanged refresh does not re-invoke it.
SEASTAR_TEST_CASE(test_callback_node_oriented_option_fires_for_local_node) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto clear_test_options = inject_node_oriented_test_option(e);

        const auto& topo = e.shared_token_metadata().local().get()->get_topology();
        const sstring dc = topo.get_datacenter();
        const sstring rack = topo.get_rack();
        const auto node_uuid = topo.my_host_id().uuid();

        e.execute_cql(seastar::format("ALTER DATACENTER \"{}\" WITH test_node_only_option = 7", dc)).get();

        auto& mgr = e.cluster_config_manager();

        unsigned invocations = 0;
        std::optional<sstring> last_value;
        bool ctx_is_local_node = false;
        auto registration = mgr.local().register_config_callback(
            "test_node_only_option",
            [&] (const db::cluster_config_registry::option&, const db::cluster_config_manager::lookup_context& ctx, std::optional<sstring> value) {
                ++invocations;
                last_value = std::move(value);
                ctx_is_local_node = ctx.dc_name == dc && ctx.rack_name == rack && ctx.node_uuid == node_uuid
                        && !ctx.keyspace_name && !ctx.table_name;
                return make_ready_future<>();
            });

        // The first pass fires once, for the local node, with the value inherited from the
        // datacenter scope through the node-oriented chain.
        mgr.local().refresh().get();
        BOOST_REQUIRE_EQUAL(invocations, 1u);
        BOOST_REQUIRE(ctx_is_local_node);
        BOOST_REQUIRE_EQUAL(last_value.value_or(""), "7");

        // Unchanged refresh: change detection also applies to the node target.
        mgr.local().refresh().get();
        BOOST_REQUIRE_EQUAL(invocations, 1u);

        // A node-scope override shadows the datacenter's and is delivered exactly once,
        // however many passes the write itself triggered.
        e.execute_cql(seastar::format("ALTER NODE {} WITH test_node_only_option = 9", node_uuid)).get();
        mgr.local().refresh().get();
        BOOST_REQUIRE_EQUAL(invocations, 2u);
        BOOST_REQUIRE_EQUAL(last_value.value_or(""), "9");
    });
}

// The registered defaults of the two auto repair options and the defaults of the deprecated
// yaml options they replace must agree, since the scheduler uses the yaml value when no
// scope stores an override.
SEASTAR_THREAD_TEST_CASE(test_auto_repair_registry_defaults_match_yaml_defaults) {
    db::config cfg;
    const auto* enabled = db::cluster_config_registry::find("auto_repair_enabled");
    const auto* threshold = db::cluster_config_registry::find("auto_repair_threshold_in_seconds");
    BOOST_REQUIRE(enabled != nullptr);
    BOOST_REQUIRE(threshold != nullptr);
    BOOST_REQUIRE_EQUAL(std::get<bool>(enabled->default_value), cfg.auto_repair_enabled_default());
    BOOST_REQUIRE_EQUAL(std::get<int64_t>(threshold->default_value), cfg.auto_repair_threshold_default_in_seconds());
}

// auto_repair_threshold_in_seconds is an integer option on the same table -> keyspace -> cluster chain
// as auto_repair_enabled: each scope's override is stored and resolved in the option's native
// type, the registered default applies when nothing is stored, and a non-integer value is
// rejected before anything is written.
SEASTAR_TEST_CASE(test_cluster_config_manager_resolves_auto_repair_threshold_in_seconds) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_cfg WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        e.execute_cql("CREATE TABLE ks_cfg.tbl (pk int PRIMARY KEY, v int)").get();

        const auto* opt = db::cluster_config_registry::find("auto_repair_threshold_in_seconds");
        BOOST_REQUIRE(opt != nullptr);
        BOOST_REQUIRE(opt->type() == db::cluster_config_registry::value_type::integer);
        BOOST_REQUIRE_EQUAL(std::get<int64_t>(opt->default_value), 24 * 3600);

        db::cluster_config_manager::lookup_context ctx;
        ctx.keyspace_name = "ks_cfg";
        ctx.table_name = "tbl";

        with_config_manager(e, [&] (sharded<db::cluster_config_manager>& mgr) {
            BOOST_REQUIRE(!mgr.local().resolve_config("auto_repair_threshold_in_seconds", ctx));
            BOOST_REQUIRE_EQUAL(mgr.local().resolve_integer_config(*opt, ctx), 24 * 3600);
        });

        e.execute_cql("ALTER CLUSTER WITH auto_repair_threshold_in_seconds = 3600").get();
        with_config_manager(e, [&] (sharded<db::cluster_config_manager>& mgr) {
            BOOST_REQUIRE_EQUAL(mgr.local().resolve_integer_config(*opt, ctx), 3600);
        });

        e.execute_cql("ALTER KEYSPACE ks_cfg WITH auto_repair_threshold_in_seconds = 7200").get();
        with_config_manager(e, [&] (sharded<db::cluster_config_manager>& mgr) {
            BOOST_REQUIRE_EQUAL(mgr.local().resolve_integer_config(*opt, ctx), 7200);
        });

        e.execute_cql("ALTER TABLE ks_cfg.tbl WITH auto_repair_threshold_in_seconds = 60").get();
        with_config_manager(e, [&] (sharded<db::cluster_config_manager>& mgr) {
            BOOST_REQUIRE_EQUAL(mgr.local().resolve_integer_config(*opt, ctx), 60);
            ctx.table_name = std::nullopt;
            BOOST_REQUIRE_EQUAL(mgr.local().resolve_integer_config(*opt, ctx), 7200);
            ctx.table_name = "tbl";
        });

        // The cluster-scope statement and the table-scope property path report an invalid
        // value through different exception types.
        BOOST_REQUIRE_EXCEPTION(e.execute_cql("ALTER CLUSTER WITH auto_repair_threshold_in_seconds = 'abc'").get(),
                exceptions::invalid_request_exception, [] (const exceptions::invalid_request_exception& ex) {
            return std::string_view(ex.what()).find("Invalid value for cluster config 'auto_repair_threshold_in_seconds': expected 64-bit integer, got 'abc'") != std::string_view::npos;
        });
        BOOST_REQUIRE_EXCEPTION(e.execute_cql("ALTER TABLE ks_cfg.tbl WITH auto_repair_threshold_in_seconds = ''").get(),
                exceptions::configuration_exception, [] (const exceptions::configuration_exception& ex) {
            return std::string_view(ex.what()).find("Invalid value for property 'auto_repair_threshold_in_seconds': expected 64-bit integer, got ''") != std::string_view::npos;
        });
        with_config_manager(e, [&] (sharded<db::cluster_config_manager>& mgr) {
            BOOST_REQUIRE_EQUAL(mgr.local().resolve_integer_config(*opt, ctx), 60);
        });

        e.execute_cql("ALTER TABLE ks_cfg.tbl WITH auto_repair_threshold_in_seconds = null").get();
        e.execute_cql("ALTER KEYSPACE ks_cfg WITH auto_repair_threshold_in_seconds = null").get();
        e.execute_cql("ALTER CLUSTER WITH auto_repair_threshold_in_seconds = null").get();
        with_config_manager(e, [&] (sharded<db::cluster_config_manager>& mgr) {
            BOOST_REQUIRE(!mgr.local().resolve_config("auto_repair_threshold_in_seconds", ctx));
        });
    });
}

// ALTER TABLE has no restriction on mixing registry-backed config properties (e.g.
// auto_repair_enabled) with legacy schema properties (e.g. gc_grace_seconds) in the
// same statement: the config write and the legacy schema rebuild target disjoint
// columns of the same system_schema.scylla_tables row (see
// db::schema_tables::make_scylla_table_configs_mutation vs make_scylla_tables_mutation),
// so both are generated and applied together. See
// alter_table_statement::prepare_schema_mutations.
SEASTAR_TEST_CASE(test_alter_table_mixing_config_and_legacy_properties_succeeds) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_cfg WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        e.execute_cql("CREATE TABLE ks_cfg.tbl (pk int PRIMARY KEY, v int)").get();

        e.execute_cql("ALTER TABLE ks_cfg.tbl WITH gc_grace_seconds = 12345 AND auto_repair_enabled = true").get();

        // The legacy property was applied to the table's own schema...
        BOOST_REQUIRE_EQUAL(e.local_db().find_schema("ks_cfg", "tbl")->gc_grace_seconds().count(), 12345);

        // ...and the config property was applied too, not silently dropped.
        with_config_manager(e, [&] (sharded<db::cluster_config_manager>& mgr) {
            db::cluster_config_manager::lookup_context ctx;
            ctx.keyspace_name = "ks_cfg";
            ctx.table_name = "tbl";
            BOOST_REQUIRE_EQUAL(mgr.local().resolve_config("auto_repair_enabled", ctx).value_or(""), "true");
        });
    });
}

// A materialized view has no cluster-config write path yet: neither create_view_statement nor
// alter_view_statement writes the out-of-band `configs` column of
// system_schema.scylla_tables. But view_prop_defs::validate_raw delegates keyword validation
// to cf_prop_defs::validate(), which accepts registry-backed scope::table property names, so
// without an explicit check the view paths would report success and silently discard the
// setting. view_prop_defs::validate_raw rejects them as unsupported instead, matching the error
// ALTER TABLE already raises when it is pointed at a view. If per-view config overrides are
// added later, this test is expected to change along with that check.
SEASTAR_TEST_CASE(test_config_properties_are_rejected_on_materialized_views) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_cfg WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        e.execute_cql("CREATE TABLE ks_cfg.tbl (pk int PRIMARY KEY, v int)").get();

        // Match on the message, not just the exception type: invalid_request_exception is what
        // almost every other CQL rejection throws too, so a type-only assertion would still pass
        // if the statement failed for an unrelated reason and the silent-drop hole were open.
        auto rejected_as_config_property = [] (const exceptions::invalid_request_exception& ex) {
            return sstring(ex.what()).find("Cluster-config properties are not supported on materialized views") != sstring::npos
                && sstring(ex.what()).find("auto_repair_enabled") != sstring::npos;
        };

        BOOST_REQUIRE_EXCEPTION(
            e.execute_cql("CREATE MATERIALIZED VIEW ks_cfg.mv AS SELECT * FROM ks_cfg.tbl "
                          "WHERE v IS NOT NULL PRIMARY KEY (v, pk) WITH auto_repair_enabled = true").get(),
            exceptions::invalid_request_exception, rejected_as_config_property);

        e.execute_cql("CREATE MATERIALIZED VIEW ks_cfg.mv AS SELECT * FROM ks_cfg.tbl "
                      "WHERE v IS NOT NULL PRIMARY KEY (v, pk)").get();

        BOOST_REQUIRE_EXCEPTION(
            e.execute_cql("ALTER MATERIALIZED VIEW ks_cfg.mv WITH auto_repair_enabled = true").get(),
            exceptions::invalid_request_exception, rejected_as_config_property);

        // Pointing ALTER TABLE at the view keeps failing as it did before (the config branch of
        // alter_table_statement::prepare_schema_mutations checks is_view()).
        BOOST_REQUIRE_THROW(
            e.execute_cql("ALTER TABLE ks_cfg.mv WITH auto_repair_enabled = true").get(),
            exceptions::invalid_request_exception);

        // A legacy-only ALTER MATERIALIZED VIEW is unaffected by the new check.
        e.execute_cql("ALTER MATERIALIZED VIEW ks_cfg.mv WITH gc_grace_seconds = 12345").get();
        BOOST_REQUIRE_EQUAL(e.local_db().find_schema("ks_cfg", "mv")->gc_grace_seconds().count(), 12345);

        // Rejecting the write must not affect reads: with nothing stored at the view's own table
        // scope, a lookup for it still resolves through the keyspace/cluster scopes.
        e.execute_cql("ALTER KEYSPACE ks_cfg WITH auto_repair_enabled = true").get();
        with_config_manager(e, [&] (sharded<db::cluster_config_manager>& mgr) {
            db::cluster_config_manager::lookup_context ctx;
            ctx.keyspace_name = "ks_cfg";
            ctx.table_name = "mv";
            BOOST_REQUIRE_EQUAL(mgr.local().resolve_config("auto_repair_enabled", ctx).value_or(""), "true");
        });
    });
}

// A non-tablets-affecting legacy keyspace property (durable_writes) can be freely mixed
// with a registry-backed config property in a single ALTER KEYSPACE: the general
// keyspace-metadata-update path (ks_prop_defs::as_ks_metadata_update) already folds
// config option updates into the resulting keyspace_metadata alongside the legacy
// property change. See alter_keyspace_statement::prepare_schema_mutations.
SEASTAR_TEST_CASE(test_alter_keyspace_mixing_config_and_non_tablets_legacy_properties_succeeds) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_cfg WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                      "AND tablets = {'enabled': 'false'}").get();

        e.execute_cql("ALTER KEYSPACE ks_cfg WITH durable_writes = false AND auto_repair_enabled = true").get();

        BOOST_REQUIRE(!e.local_db().find_keyspace("ks_cfg").metadata()->durable_writes());

        with_config_manager(e, [&] (sharded<db::cluster_config_manager>& mgr) {
            db::cluster_config_manager::lookup_context ctx;
            ctx.keyspace_name = "ks_cfg";
            BOOST_REQUIRE_EQUAL(mgr.local().resolve_config("auto_repair_enabled", ctx).value_or(""), "true");
        });
    });
}

// The one combination that remains rejected: a registry-backed config property combined
// with a tablets replication-factor change in the same ALTER KEYSPACE statement. Such a
// change is completed asynchronously through the global topology-request machinery (see
// alter_keyspace_statement::changes_tablets), and the request payload
// (ks_prop_defs::flattened()) does not carry registry-backed config keys, so they would
// be silently lost by the time the deferred completion runs.
SEASTAR_TEST_CASE(test_alter_keyspace_mixing_config_and_tablets_rf_change_is_rejected) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_tablets WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1} "
                      "AND tablets = {'enabled': 'true'}").get();

        BOOST_REQUIRE_THROW(
            e.execute_cql("ALTER KEYSPACE ks_tablets WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1} "
                          "AND auto_repair_enabled = true").get(),
            exceptions::invalid_request_exception);

        // A config-only ALTER on the same tablets-enabled keyspace still succeeds (no
        // replication-options change means changes_tablets(qp) is false).
        e.execute_cql("ALTER KEYSPACE ks_tablets WITH auto_repair_enabled = true").get();

        // A replication-only ALTER (no config properties) still succeeds too, taking the
        // deferred tablets/RF-change path unaffected by this restriction.
        e.execute_cql("ALTER KEYSPACE ks_tablets WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1}").get();
    });
}


// The two wait_until_ready tests need a manager that has not refreshed yet, so they start
// their own instance instead of using the one cql_test_env runs.
SEASTAR_TEST_CASE(test_cluster_config_manager_wait_until_ready_observes_first_runtime_apply) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        sharded<db::cluster_config_manager> mgr;
        mgr.start(std::ref(mgr), std::ref(e.db()), std::ref(e.qp())).get();
        auto stop_mgr = seastar::defer([&mgr] noexcept {
            mgr.stop().get();
        });

        auto ready_future = mgr.local().wait_until_ready();
        BOOST_REQUIRE(!ready_future.available());

        e.execute_cql("ALTER CLUSTER WITH auto_repair_enabled = true").get();
        mgr.local().refresh().get();
        ready_future.get();

        db::cluster_config_manager::lookup_context ctx;
        BOOST_REQUIRE_EQUAL(mgr.local().resolve_config("auto_repair_enabled", ctx).value_or(""), "true");
    });
}

// stop() must wake any wait_until_ready() waiter that is still parked because no successful
// refresh has opened the barrier yet. Without this, the parked promise is destroyed
// unsatisfied at shutdown and the waiter sees an implicit broken_promise; instead it should
// observe a clean gate_closed_exception. The barrier is never opened by stop() itself.
SEASTAR_TEST_CASE(test_cluster_config_manager_wait_until_ready_aborts_on_stop) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        sharded<db::cluster_config_manager> mgr;
        mgr.start(std::ref(mgr), std::ref(e.db()), std::ref(e.qp())).get();
        // Deferred so a failing BOOST_REQUIRE below still stops the sharded service
        // instead of aborting in ~sharded() with live instances.
        auto stop_mgr = deferred_stop(mgr);

        // Never call refresh(), so the barrier stays closed and the waiter parks.
        auto ready_future = mgr.local().wait_until_ready();
        BOOST_REQUIRE(!ready_future.available());

        // The test needs the stop to happen before the assertion; stop_now() also
        // disarms the deferred stop, since stop() must not run twice.
        stop_mgr.stop_now();

        BOOST_REQUIRE_THROW(ready_future.get(), seastar::gate_closed_exception);
    });
}

SEASTAR_TEST_CASE(test_cluster_config_manager_refreshes_after_config_table_write) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        with_config_manager(e, [&] (sharded<db::cluster_config_manager>& mgr) {
            db::cluster_config_manager::lookup_context ctx;
            BOOST_REQUIRE(!mgr.local().resolve_config("auto_repair_enabled", ctx).has_value());

            e.execute_cql("ALTER CLUSTER WITH auto_repair_enabled = true").get();

            CHECK_EVENTUALLY_EQUAL(std::function<sstring()>([&] {
                db::cluster_config_manager::lookup_context local_ctx;
                return mgr.local().resolve_config("auto_repair_enabled", local_ctx).value_or("");
            }), sstring("true"));
        });
    });
}

// A table-oriented callback applies a value only to tables for which the option resolves
// to an effective value. A table with no override is never applied a value (it is only
// ever cleared).
SEASTAR_TEST_CASE(test_callback_applies_only_to_affected_table) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_cb WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        e.execute_cql("CREATE TABLE ks_cb.t1 (pk int PRIMARY KEY)").get();
        e.execute_cql("CREATE TABLE ks_cb.t2 (pk int PRIMARY KEY)").get();

        auto rec = std::make_shared<callback_recorder>();
        with_config_callback(e, rec, [&] (sharded<db::cluster_config_manager>& mgr) {
            // No overrides yet: no value is applied for our user tables.
            BOOST_REQUIRE_EQUAL(rec->apply_count("ks_cb", "t1"), 0u);
            BOOST_REQUIRE_EQUAL(rec->apply_count("ks_cb", "t2"), 0u);

            // A table-scope override gives only that table an effective value.
            e.execute_cql("ALTER TABLE ks_cb.t1 WITH auto_repair_enabled = true").get();
            eventually([&] {
                BOOST_REQUIRE_EQUAL(rec->last_apply("ks_cb", "t1").value_or(""), "true");
            });
            // t2 has no override, so it is never applied a value (it resolves to absent).
            BOOST_REQUIRE_EQUAL(rec->apply_count("ks_cb", "t2"), 0u);

            // A refresh that observes no change does not re-invoke the callback: the manager
            // remembers the value it last delivered per target and skips unchanged ones.
            const auto t1_applies = rec->apply_count("ks_cb", "t1");
            mgr.local().refresh().get();
            mgr.local().refresh().get();
            BOOST_REQUIRE_EQUAL(rec->apply_count("ks_cb", "t1"), t1_applies);
            BOOST_REQUIRE_EQUAL(rec->last_apply("ks_cb", "t1").value_or(""), "true");
            BOOST_REQUIRE_EQUAL(rec->apply_count("ks_cb", "t2"), 0u);
        });
    });
}

// A keyspace-scope value is inherited only by tables that do not have their own
// table-scope override; a table with its own override is shadowed.
SEASTAR_TEST_CASE(test_callback_keyspace_change_respects_table_override) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_sh WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        e.execute_cql("CREATE TABLE ks_sh.t1 (pk int PRIMARY KEY)").get();
        e.execute_cql("CREATE TABLE ks_sh.t2 (pk int PRIMARY KEY)").get();
        e.execute_cql("ALTER TABLE ks_sh.t1 WITH auto_repair_enabled = false").get();
        e.execute_cql("ALTER KEYSPACE ks_sh WITH auto_repair_enabled = true").get();

        auto rec = std::make_shared<callback_recorder>();
        with_config_callback(e, rec, [&] (sharded<db::cluster_config_manager>& mgr) {
            // Each table is applied its effective value: t1 from its own override (false),
            // t2 inherited from the keyspace (true).
            BOOST_REQUIRE_EQUAL(rec->last_apply("ks_sh", "t1").value_or(""), "false");
            BOOST_REQUIRE_EQUAL(rec->last_apply("ks_sh", "t2").value_or(""), "true");

            // Changing the keyspace value flows to t2; t1 keeps resolving to its own override.
            e.execute_cql("ALTER KEYSPACE ks_sh WITH auto_repair_enabled = false").get();
            eventually([&] {
                BOOST_REQUIRE_EQUAL(rec->last_apply("ks_sh", "t2").value_or(""), "false");
            });
            BOOST_REQUIRE_EQUAL(rec->last_apply("ks_sh", "t1").value_or(""), "false");
        });
    });
}

// Removing the only override for a table leaves no effective value, so the callback is
// invoked with std::nullopt for that table.
SEASTAR_TEST_CASE(test_callback_clears_on_override_removal) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_clr WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        e.execute_cql("CREATE TABLE ks_clr.t1 (pk int PRIMARY KEY)").get();
        e.execute_cql("ALTER TABLE ks_clr.t1 WITH auto_repair_enabled = true").get();

        auto rec = std::make_shared<callback_recorder>();
        with_config_callback(e, rec, [&] (sharded<db::cluster_config_manager>& mgr) {
            BOOST_REQUIRE_EQUAL(rec->last_apply("ks_clr", "t1").value_or(""), "true");

            e.execute_cql("ALTER TABLE ks_clr.t1 WITH auto_repair_enabled = null").get();
            // Once the override is gone the table resolves to absent, so std::nullopt is passed.
            eventually([&] {
                BOOST_REQUIRE_GE(rec->clear_count("ks_clr", "t1"), 1u);
            });
        });
    });
}

// A table created after an inherited override already exists receives the resolved value
// on the next refresh (the per-table scan picks up newly created tables).
SEASTAR_TEST_CASE(test_callback_applies_to_table_created_after_override) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_new WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        e.execute_cql("ALTER KEYSPACE ks_new WITH auto_repair_enabled = true").get();

        auto rec = std::make_shared<callback_recorder>();
        with_config_callback(e, rec, [&] (sharded<db::cluster_config_manager>& mgr) {
            e.execute_cql("CREATE TABLE ks_new.t1 (pk int PRIMARY KEY)").get();
            // Refresh inside the retry loop so the per-table scan is re-run until it observes
            // the newly created table (table creation and the config refresh race otherwise).
            eventually([&] {
                mgr.local().refresh().get();
                BOOST_REQUIRE_EQUAL(rec->last_apply("ks_new", "t1").value_or(""), "true");
            });
        });
    });
}

// Dropping a table simply removes it from the per-table scan: the callback stops being
// invoked for it and the refresh that observes the drop does not crash.
SEASTAR_TEST_CASE(test_callback_handles_table_drop) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_drop WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        e.execute_cql("CREATE TABLE ks_drop.t1 (pk int PRIMARY KEY)").get();
        e.execute_cql("ALTER TABLE ks_drop.t1 WITH auto_repair_enabled = true").get();

        auto rec = std::make_shared<callback_recorder>();
        with_config_callback(e, rec, [&] (sharded<db::cluster_config_manager>& mgr) {
            BOOST_REQUIRE_EQUAL(rec->last_apply("ks_drop", "t1").value_or(""), "true");

            e.execute_cql("DROP TABLE ks_drop.t1").get();
            mgr.local().refresh().get();
            auto applies_after_drop = rec->apply_count("ks_drop", "t1");

            // Further refreshes do not apply a value to the dropped table.
            mgr.local().refresh().get();
            BOOST_REQUIRE_EQUAL(rec->apply_count("ks_drop", "t1"), applies_after_drop);
        });
    });
}

// The manager invokes a callback only on the shard it was registered on. Registering on
// every shard (via invoke_on_all) therefore fires the callback on every shard.
SEASTAR_TEST_CASE(test_callback_registered_on_all_shards_fires_on_all_shards) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_ms WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        e.execute_cql("CREATE TABLE ks_ms.t1 (pk int PRIMARY KEY)").get();
        e.execute_cql("ALTER TABLE ks_ms.t1 WITH auto_repair_enabled = true").get();

        auto& mgr = e.cluster_config_manager();

        // Each shard counts its own applies for ks_ms.t1 in its own instance, so there is no
        // cross-shard write race. The callback's lambda captures only &applies (a sharded<>,
        // safe to access on any shard via local()), and is registered separately on each shard.
        sharded<unsigned> applies;
        applies.start(0u).get();
        auto stop_applies = seastar::defer([&applies] noexcept {
            applies.stop().get();
        });

        sharded<std::optional<db::cluster_config_manager::config_callback_registration>> registrations;
        registrations.start(std::nullopt).get();
        auto stop_registrations = seastar::defer([&registrations] noexcept {
            registrations.stop().get();
        });

        mgr.invoke_on_all([&applies, &registrations] (db::cluster_config_manager& manager) {
            registrations.local() = manager.register_config_callback(
                "auto_repair_enabled",
                [&applies] (const db::cluster_config_registry::option&, const db::cluster_config_manager::lookup_context& ctx, std::optional<sstring> value) {
                    if (ctx.keyspace_name == "ks_ms" && ctx.table_name == "t1" && value && *value == "true") {
                        applies.local()++;
                    }
                    return make_ready_future<>();
                });
        }).get();

        mgr.local().refresh().get();

        // Every shard must have observed the apply for ks_ms.t1 at least once.
        auto shards_that_applied = applies.map_reduce0(
            [] (unsigned count) -> unsigned { return count >= 1 ? 1u : 0u; },
            0u,
            std::plus<unsigned>()).get();
        BOOST_REQUIRE_EQUAL(shards_that_applied, this_smp_shard_count());
    });
}

// A callback registered on a single shard (here shard 0, via local()) is invoked only on
// that shard, never on the others.
SEASTAR_TEST_CASE(test_callback_registered_on_shard0_fires_only_on_shard0) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_s0 WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        e.execute_cql("CREATE TABLE ks_s0.t1 (pk int PRIMARY KEY)").get();
        e.execute_cql("ALTER TABLE ks_s0.t1 WITH auto_repair_enabled = true").get();

        auto& mgr = e.cluster_config_manager();

        sharded<unsigned> applies;
        applies.start(0u).get();
        auto stop_applies = seastar::defer([&applies] noexcept {
            applies.stop().get();
        });

        // Register on shard 0 only.
        auto registration = mgr.local().register_config_callback(
            "auto_repair_enabled",
            [&applies] (const db::cluster_config_registry::option&, const db::cluster_config_manager::lookup_context& ctx, std::optional<sstring> value) {
                if (ctx.keyspace_name == "ks_s0" && ctx.table_name == "t1" && value && *value == "true") {
                    applies.local()++;
                }
                return make_ready_future<>();
            });

        mgr.local().refresh().get();

        // Shard 0 fired at least once; no other shard fired, so the total equals shard 0's count.
        auto shard0_applies = applies.invoke_on(0, [] (unsigned& c) { return c; }).get();
        auto total_applies = applies.map_reduce0(
            [] (unsigned count) { return count; },
            0u,
            std::plus<unsigned>()).get();
        BOOST_REQUIRE_GE(shard0_applies, 1u);
        BOOST_REQUIRE_EQUAL(total_applies, shard0_applies);
    });
}

SEASTAR_TEST_CASE(test_callback_is_unregistered_when_registration_is_destroyed) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_rg WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        e.execute_cql("CREATE TABLE ks_rg.t1 (pk int PRIMARY KEY)").get();
        e.execute_cql("ALTER TABLE ks_rg.t1 WITH auto_repair_enabled = true").get();

        auto& mgr = e.cluster_config_manager();

        unsigned applies = 0;
        {
            auto registration = mgr.local().register_config_callback(
                "auto_repair_enabled",
                [&applies] (const db::cluster_config_registry::option&, const db::cluster_config_manager::lookup_context& ctx, std::optional<sstring> value) {
                    if (ctx.keyspace_name == "ks_rg" && ctx.table_name == "t1" && value) {
                        applies++;
                    }
                    return make_ready_future<>();
                });
            mgr.local().refresh().get();
            BOOST_REQUIRE_GE(applies, 1u);
        }

        // The registration was destroyed, so the callback must not fire again. Change the
        // value first: a refresh over an unchanged value is skipped by change detection and
        // would leave the counter alone whether or not the callback is still registered.
        const auto applies_after_unregistration = applies;
        e.execute_cql("ALTER TABLE ks_rg.t1 WITH auto_repair_enabled = false").get();
        mgr.local().refresh().get();
        BOOST_REQUIRE_EQUAL(applies, applies_after_unregistration);
    });
}

// The registration handle is movable: moving it (construction and assignment) transfers
// ownership of the unregistration, so destroying a moved-from husk must not unregister
// the callback, and destroying the final owner must.
SEASTAR_TEST_CASE(test_callback_registration_move_transfers_unregistration) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_mvreg WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        e.execute_cql("CREATE TABLE ks_mvreg.t1 (pk int PRIMARY KEY)").get();
        e.execute_cql("ALTER TABLE ks_mvreg.t1 WITH auto_repair_enabled = true").get();

        auto& mgr = e.cluster_config_manager();

        unsigned applies = 0;
        {
            db::cluster_config_manager::config_callback_registration owner;
            {
                auto registration = mgr.local().register_config_callback(
                    "auto_repair_enabled",
                    [&applies] (const db::cluster_config_registry::option&, const db::cluster_config_manager::lookup_context& ctx, std::optional<sstring> value) {
                        if (ctx.keyspace_name == "ks_mvreg" && ctx.table_name == "t1" && value) {
                            ++applies;
                        }
                        return make_ready_future<>();
                    });
                auto moved = std::move(registration); // move-construct
                owner = std::move(moved);             // move-assign
            }
            // The moved-from husks were destroyed above; the callback must still be
            // registered and fire.
            mgr.local().refresh().get();
            BOOST_REQUIRE_GE(applies, 1u);
        }
        // `owner` was the last holder, so its destruction unregistered the callback. Change
        // the value so the callback would fire again if it were still registered (an
        // unchanged value would be skipped by change detection and prove nothing).
        const auto applies_after_unregistration = applies;
        e.execute_cql("ALTER TABLE ks_mvreg.t1 WITH auto_repair_enabled = false").get();
        mgr.local().refresh().get();
        BOOST_REQUIRE_EQUAL(applies, applies_after_unregistration);
    });
}

// Unregistering a callback from inside another callback, while a refresh pass is still
// running, must not corrupt the manager's index-based iteration or fire the unregistered
// callback afterwards. The manager marks the callback unregistered immediately but defers
// erasing it (sweep_unregistered_callbacks) until the pass completes; an immediate erase
// would shrink the vector under the captured callback_count and read out of bounds.
SEASTAR_TEST_CASE(test_callback_unregistered_during_invocation_is_swept_safely) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_sweep WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        // Several tables so the table-oriented callback A fires multiple times in one pass.
        e.execute_cql("CREATE TABLE ks_sweep.t1 (pk int PRIMARY KEY)").get();
        e.execute_cql("CREATE TABLE ks_sweep.t2 (pk int PRIMARY KEY)").get();
        e.execute_cql("CREATE TABLE ks_sweep.t3 (pk int PRIMARY KEY)").get();
        e.execute_cql("ALTER CLUSTER WITH auto_repair_enabled = true").get();

        auto& mgr = e.cluster_config_manager();

        auto b_registration = std::make_shared<std::optional<db::cluster_config_manager::config_callback_registration>>();
        unsigned a_invocations = 0;
        unsigned b_invocations = 0;

        // A is registered first, so it runs before B within a pass. On its first invocation it
        // destroys B's registration while the pass is still in progress.
        auto a_registration = mgr.local().register_config_callback(
            "auto_repair_enabled",
            [&] (const db::cluster_config_registry::option&, const db::cluster_config_manager::lookup_context&, std::optional<sstring>) {
                ++a_invocations;
                b_registration->reset();
                return make_ready_future<>();
            });
        *b_registration = mgr.local().register_config_callback(
            "auto_repair_enabled",
            [&] (const db::cluster_config_registry::option&, const db::cluster_config_manager::lookup_context&, std::optional<sstring>) {
                ++b_invocations;
                return make_ready_future<>();
            });

        mgr.local().refresh().get();

        // A ran; B never fired because it was unregistered before the pass reached it, and the
        // deferred sweep avoided any out-of-bounds access.
        BOOST_REQUIRE_GE(a_invocations, 1u);
        BOOST_REQUIRE_EQUAL(b_invocations, 0u);

        // A subsequent pass still works and still never invokes the swept-away B. The value
        // is changed first so that A actually fires again: an unchanged value would be
        // skipped by the manager's per-target change detection.
        a_invocations = 0;
        e.execute_cql("ALTER CLUSTER WITH auto_repair_enabled = false").get();
        mgr.local().refresh().get();
        BOOST_REQUIRE_GE(a_invocations, 1u);
        BOOST_REQUIRE_EQUAL(b_invocations, 0u);
    });
}


// A db::config-backed option (registry option_kind::db_config): an override is applied to
// db::config on every shard with source ClusterConfig, a node-local API write is rejected
// and a yaml reload is a no-op while it is in effect, a stored value outside the option's
// rules is ignored, and removing the override restores the pre-cluster value and source.
// tablets_per_shard_goal is consumed on the group0 leader for the whole cluster, so it is
// registered at the CLUSTER scope only and the node-oriented forms are rejected.
SEASTAR_TEST_CASE(test_db_config_backed_option_applies_to_db_config_and_restores_baseline) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        using config_source = utils::config_file::config_source;
        auto& entry = e.db_config().tablets_per_shard_goal;
        auto& mgr = e.cluster_config_manager();
        const auto& topo = e.shared_token_metadata().local().get()->get_topology();
        const sstring dc = topo.get_datacenter();
        const sstring rack = topo.get_rack();
        const auto node_uuid = topo.my_host_id().uuid();

        auto value_on_every_shard = [&] (unsigned expected) {
            for (unsigned shard = 0; shard < this_smp_shard_count(); ++shard) {
                BOOST_REQUIRE_EQUAL(smp::submit_to(shard, [&] { return entry(); }).get(), expected);
            }
        };

        // A distinguishable baseline, as if it came from scylla.yaml.
        smp::invoke_on_all([&] { entry.restore(50, config_source::SettingsFile); }).get();

        e.execute_cql("ALTER CLUSTER WITH tablets_per_shard_goal = 200").get();
        mgr.local().refresh().get();
        value_on_every_shard(200);
        BOOST_REQUIRE(entry.source() == config_source::ClusterConfig);

        // A node-local write (the REST API or UPDATE system.config) is refused while the override owns the value.
        BOOST_REQUIRE_THROW(entry(7, config_source::API), std::invalid_argument);
        value_on_every_shard(200);

        // Only the CLUSTER scope is registered for this option.
        for (auto stmt : {
                seastar::format("ALTER DATACENTER \"{}\" WITH tablets_per_shard_goal = 300", dc),
                seastar::format("ALTER RACK \"{}\" \"{}\" WITH tablets_per_shard_goal = 300", dc, rack),
                seastar::format("ALTER NODE {} WITH tablets_per_shard_goal = 300", node_uuid)}) {
            BOOST_REQUIRE_THROW(e.execute_cql(stmt).get(), exceptions::invalid_request_exception);
        }

        // The registry range matches the unsigned entry and excludes 0, so an accepted value always applies.
        for (auto bad : {"0", "-1", "4294967296", "'fast'"}) {
            BOOST_REQUIRE_THROW(e.execute_cql(seastar::format("ALTER CLUSTER WITH tablets_per_shard_goal = {}", bad)).get(),
                    exceptions::invalid_request_exception);
        }
        value_on_every_shard(200);

        // A later override does not re-capture the baseline.
        e.execute_cql("ALTER CLUSTER WITH tablets_per_shard_goal = 300").get();
        mgr.local().refresh().get();
        value_on_every_shard(300);

        // A stored value this node does not accept, as written by a binary with other rules
        // during an upgrade, is ignored and the current override stays in effect.
        for (auto bad : {"0", "4294967296", "fast"}) {
            e.local_qp().execute_internal(seastar::format("UPDATE system_schema.scylla_clusters SET configs['tablets_per_shard_goal'] = '{}' "
                    "WHERE cluster_name = 'cluster'", bad), cql3::query_processor::cache_internal::no).get();
            mgr.local().refresh().get();
            value_on_every_shard(300);
            BOOST_REQUIRE(entry.source() == config_source::ClusterConfig);
        }

        // A yaml reload leaves an overridden entry alone and does not refresh the baseline:
        // `= null` below restores 50, not 60.
        e.db_config().read_from_yaml("tablets_per_shard_goal: 60\n",
                [] (const sstring& opt, const sstring& msg, std::optional<utils::config_file::value_status>) {
                    BOOST_FAIL(seastar::format("{}: {}", opt, msg));
                });
        value_on_every_shard(300);
        BOOST_REQUIRE(entry.source() == config_source::ClusterConfig);

        e.execute_cql("ALTER CLUSTER WITH tablets_per_shard_goal = null").get();
        mgr.local().refresh().get();
        value_on_every_shard(50);
        BOOST_REQUIRE(entry.source() == config_source::SettingsFile);

        // The node-local write works again once the override is gone.
        entry(7, config_source::API);
        BOOST_REQUIRE_EQUAL(entry(), 7u);
    });
}

// object_storage_endpoints is a db::config-backed option whose value is a list, registered at
// the CLUSTER scope: an override replaces the node's own list on every shard, the
// node-oriented forms, a value that is not a list of valid endpoints and a change of the address
// of an existing entry are rejected, a change of its credentials is applied, and removing the
// override restores the list the node started with.
SEASTAR_TEST_CASE(test_object_storage_endpoints_option_replaces_the_node_list) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        using config_source = utils::config_file::config_source;
        using endpoints = std::vector<db::object_storage_endpoint_param>;
        auto& entry = e.db_config().object_storage_endpoints;
        auto& mgr = e.cluster_config_manager();
        const auto& topo = e.shared_token_metadata().local().get()->get_topology();
        const sstring dc = topo.get_datacenter();
        const sstring rack = topo.get_rack();
        const auto node_uuid = topo.my_host_id().uuid();

        auto list_with = [] (std::string_view name, std::string_view uri) {
            return seastar::format(R"([{{"name": "{}", "type": "gs", "uri": "{}"}}])", name, uri);
        };
        auto uri_on_every_shard = [&] (std::string_view name, std::string_view expected) {
            for (unsigned shard = 0; shard < smp::count; ++shard) {
                auto value = smp::submit_to(shard, [&] { return entry(); }).get();
                BOOST_REQUIRE_EQUAL(value.size(), 1);
                BOOST_REQUIRE_EQUAL(value[0].key(), name);
                BOOST_REQUIRE_EQUAL(value[0].get_gs_storage().endpoint, expected);
            }
        };
        auto alter = [&] (sstring target, std::string_view name, std::string_view uri) {
            e.execute_cql(seastar::format("ALTER {} WITH object_storage_endpoints = '{}'", target, list_with(name, uri))).get();
            mgr.local().refresh().get();
        };
        auto remove = [&] (sstring target) {
            e.execute_cql(seastar::format("ALTER {} WITH object_storage_endpoints = null", target)).get();
            mgr.local().refresh().get();
        };

        // A distinguishable baseline, as if it came from scylla.yaml.
        const auto baseline = db::object_storage_endpoint_param::parse_list(list_with("local", "http://yaml"));
        smp::invoke_on_all([&] { entry.restore(endpoints(baseline), config_source::SettingsFile); }).get();

        const sstring cluster = "CLUSTER";

        alter(cluster, "store", "http://cluster");
        uri_on_every_shard("store", "http://cluster");
        BOOST_REQUIRE(entry.source() == config_source::ClusterConfig);

        for (auto target : {
                seastar::format("DATACENTER \"{}\"", dc),
                seastar::format("RACK \"{}\" \"{}\"", dc, rack),
                seastar::format("NODE {}", node_uuid)}) {
            BOOST_REQUIRE_THROW(e.execute_cql(seastar::format("ALTER {} WITH object_storage_endpoints = '{}'", target, list_with("store", "http://narrower"))).get(),
                    exceptions::invalid_request_exception);
        }

        for (auto bad : {"'store'", "'{\"name\": \"store\", \"type\": \"gs\"}'", "'[{\"type\": \"gs\"}]'", "7"}) {
            BOOST_REQUIRE_THROW(e.execute_cql(seastar::format("ALTER CLUSTER WITH object_storage_endpoints = {}", bad)).get(),
                    exceptions::invalid_request_exception);
        }
        uri_on_every_shard("store", "http://cluster");

        BOOST_REQUIRE_THROW(alter(cluster, "store", "http://changed"), exceptions::invalid_request_exception);
        uri_on_every_shard("store", "http://cluster");

        e.execute_cql(R"(ALTER CLUSTER WITH object_storage_endpoints = '[{"name": "store", "type": "gs", "uri": "http://cluster", "credentials_file": "none"}]')").get();
        mgr.local().refresh().get();
        uri_on_every_shard("store", "http://cluster");
        BOOST_REQUIRE_EQUAL(entry()[0].get_gs_storage().credentials_file, "none");

        remove(cluster);
        uri_on_every_shard("local", "http://yaml");
        BOOST_REQUIRE(entry.source() == config_source::SettingsFile);
    });
}

// A callback registered after the manager is ready gets its initial delivery without a
// further config write or an explicit refresh: the registration requests the pass itself.
SEASTAR_TEST_CASE(test_callback_registered_after_ready_gets_initial_delivery) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_late WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        e.execute_cql("CREATE TABLE ks_late.t1 (pk int PRIMARY KEY)").get();
        e.execute_cql("ALTER TABLE ks_late.t1 WITH auto_repair_enabled = true").get();

        auto& mgr = e.cluster_config_manager();
        // Settle the pass the write triggered, so the delivery below can only come from the
        // pass the registration requests.
        mgr.local().refresh().get();
        BOOST_REQUIRE(mgr.local().is_ready());

        auto rec = std::make_shared<callback_recorder>();
        auto registration = mgr.local().register_config_callback(
            "auto_repair_enabled",
            [rec] (const db::cluster_config_registry::option&, const db::cluster_config_manager::lookup_context& ctx, std::optional<sstring> value) {
                if (value) {
                    rec->applies.emplace_back(ctx.keyspace_name.value_or(""), ctx.table_name.value_or(""), *value);
                }
                return make_ready_future<>();
            });

        REQUIRE_EVENTUALLY_EQUAL(std::function<sstring()>([&] {
            return rec->last_apply("ks_late", "t1").value_or("");
        }), sstring("true"));
    });
}

// Same as above for a registration on a shard other than 0, which has to ask shard 0 for
// the pass. The callback is registered and invoked on the last shard only.
SEASTAR_TEST_CASE(test_callback_registered_after_ready_on_other_shard_gets_initial_delivery) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_late_shard WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        e.execute_cql("CREATE TABLE ks_late_shard.t1 (pk int PRIMARY KEY)").get();
        e.execute_cql("ALTER TABLE ks_late_shard.t1 WITH auto_repair_enabled = true").get();

        auto& mgr = e.cluster_config_manager();
        mgr.local().refresh().get();

        const unsigned shard = this_smp_shard_count() - 1;

        sharded<unsigned> applies;
        applies.start(0u).get();
        auto stop_applies = seastar::defer([&applies] noexcept {
            applies.stop().get();
        });
        sharded<std::optional<db::cluster_config_manager::config_callback_registration>> registrations;
        registrations.start(std::nullopt).get();
        auto stop_registrations = seastar::defer([&registrations] noexcept {
            registrations.stop().get();
        });

        mgr.invoke_on(shard, [&applies, &registrations] (db::cluster_config_manager& manager) {
            registrations.local() = manager.register_config_callback(
                "auto_repair_enabled",
                [&applies] (const db::cluster_config_registry::option&, const db::cluster_config_manager::lookup_context& ctx, std::optional<sstring> value) {
                    if (ctx.keyspace_name == "ks_late_shard" && ctx.table_name == "t1" && value && *value == "true") {
                        applies.local()++;
                    }
                    return make_ready_future<>();
                });
        }).get();

        REQUIRE_EVENTUALLY_EQUAL(std::function<bool()>([&] {
            return applies.invoke_on(shard, [] (unsigned& c) { return c; }).get() >= 1u;
        }), true);
    });
}

// A callback registered from inside another callback, while a pass is running on this
// shard, gets its initial delivery from that same pass.
SEASTAR_TEST_CASE(test_callback_registered_during_pass_gets_initial_delivery) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_mid WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        e.execute_cql("CREATE TABLE ks_mid.t1 (pk int PRIMARY KEY)").get();
        e.execute_cql("ALTER TABLE ks_mid.t1 WITH auto_repair_enabled = true").get();

        auto& mgr = e.cluster_config_manager();

        auto b_registration = std::make_shared<std::optional<db::cluster_config_manager::config_callback_registration>>();
        auto b_values = std::make_shared<std::vector<std::optional<sstring>>>();

        // A's initial delivery comes from the pass its own registration requests; A registers
        // B from inside that pass.
        auto a_registration = mgr.local().register_config_callback(
            "auto_repair_enabled",
            [&mgr, b_registration, b_values] (const db::cluster_config_registry::option&, const db::cluster_config_manager::lookup_context& ctx, std::optional<sstring>) {
                if (ctx.keyspace_name == "ks_mid" && ctx.table_name == "t1" && !*b_registration) {
                    *b_registration = mgr.local().register_config_callback(
                        "auto_repair_enabled",
                        [b_values] (const db::cluster_config_registry::option&, const db::cluster_config_manager::lookup_context& ctx, std::optional<sstring> value) {
                            if (ctx.keyspace_name == "ks_mid" && ctx.table_name == "t1") {
                                b_values->push_back(std::move(value));
                            }
                            return make_ready_future<>();
                        });
                }
                return make_ready_future<>();
            });

        // No config write or explicit refresh follows, so B's delivery can only come from the
        // pass that registered it.
        REQUIRE_EVENTUALLY_EQUAL(std::function<bool()>([&] { return b_registration->has_value(); }), true);
        REQUIRE_EVENTUALLY_EQUAL(std::function<sstring()>([&] {
            return b_values->empty() ? sstring("") : b_values->back().value_or("");
        }), sstring("true"));
    });
}

// A callback closure can own another callback's registration. Unregistering the owner
// destroys the owned registration from inside the sweep that removes the owner, which
// must leave the manager consistent: the owned callback is removed too, and a later
// registration still gets its delivery.
SEASTAR_TEST_CASE(test_callback_owning_another_registration_is_swept_safely) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_own WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        e.execute_cql("CREATE TABLE ks_own.t1 (pk int PRIMARY KEY)").get();
        e.execute_cql("ALTER TABLE ks_own.t1 WITH auto_repair_enabled = true").get();

        auto& mgr = e.cluster_config_manager();
        auto noop = [] (const db::cluster_config_registry::option&, const db::cluster_config_manager::lookup_context&, std::optional<sstring>) {
            return make_ready_future<>();
        };

        auto b_token = std::make_shared<int>(0);
        auto b_registration = std::make_shared<db::cluster_config_manager::config_callback_registration>(
            mgr.local().register_config_callback("auto_repair_enabled", [b_token, noop] (const auto& opt, const auto& ctx, auto value) {
                return noop(opt, ctx, std::move(value));
            }));
        auto a_registration = mgr.local().register_config_callback("auto_repair_enabled",
            [b_registration = std::exchange(b_registration, nullptr), noop] (const auto& opt, const auto& ctx, auto value) {
                return noop(opt, ctx, std::move(value));
            });
        // No pass is running after refresh() returns, so the unregistration below sweeps at once.
        mgr.local().refresh().get();
        a_registration.unregister();
        BOOST_REQUIRE_EQUAL(b_token.use_count(), 1);

        std::optional<sstring> c_value;
        auto c_registration = mgr.local().register_config_callback("auto_repair_enabled",
            [&c_value] (const db::cluster_config_registry::option&, const db::cluster_config_manager::lookup_context& ctx, std::optional<sstring> value) {
                if (ctx.keyspace_name == "ks_own" && ctx.table_name == "t1") {
                    c_value = std::move(value);
                }
                return make_ready_future<>();
            });
        mgr.local().refresh().get();
        BOOST_REQUIRE(c_value);
        BOOST_REQUIRE_EQUAL(*c_value, "true");
    });
}

// A callback whose closure owns its own registration and another one stays registered
// until the manager stops. stop() destroys it, and the owned registrations unregister
// from their destructors.
SEASTAR_TEST_CASE(test_callback_owning_registrations_is_destroyed_on_stop) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto& mgr = e.cluster_config_manager();
        auto noop = [] (const db::cluster_config_registry::option&, const db::cluster_config_manager::lookup_context&, std::optional<sstring>) {
            return make_ready_future<>();
        };

        auto owned = std::make_shared<std::vector<db::cluster_config_manager::config_callback_registration>>();
        owned->push_back(mgr.local().register_config_callback("auto_repair_enabled", noop));
        owned->push_back(mgr.local().register_config_callback("auto_repair_enabled",
            [owned, noop] (const auto& opt, const auto& ctx, auto value) {
                return noop(opt, ctx, std::move(value));
            }));
        mgr.local().refresh().get();
    });
}

namespace {

// A callback for ks.t1 that reports when it is entered and then waits to be released.
struct blocking_callback {
    promise<> entered;
    promise<> release;
    unsigned calls = 0;
    bool returned = false;

    db::cluster_config_manager::config_callback_function make(sstring ks) {
        return [this, ks = std::move(ks)] (const db::cluster_config_registry::option&, const db::cluster_config_manager::lookup_context& ctx, std::optional<sstring>) -> future<> {
            if (ctx.keyspace_name != ks || ctx.table_name != "t1") {
                return make_ready_future<>();
            }
            ++calls;
            entered.set_value();
            return release.get_future().then([this] {
                returned = true;
            });
        };
    }
};

}

// SCYLLADB-6139: stop() on a registration resolves only after the invocation in flight
// returned, and the callback is not invoked afterwards.
SEASTAR_TEST_CASE(test_registration_stop_waits_for_in_flight_callback) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_stop WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        e.execute_cql("CREATE TABLE ks_stop.t1 (pk int PRIMARY KEY)").get();
        e.execute_cql("ALTER TABLE ks_stop.t1 WITH auto_repair_enabled = true").get();

        auto& mgr = e.cluster_config_manager();
        mgr.local().refresh().get();

        blocking_callback cb;
        // Registered after the first pass, so the registration requests a pass of its own.
        auto registration = mgr.local().register_config_callback("auto_repair_enabled", cb.make("ks_stop"));
        cb.entered.get_future().get();

        auto stopped = registration.stop();
        for (int i = 0; i < 10; ++i) {
            seastar::yield().get();
        }
        BOOST_REQUIRE(!stopped.available());
        BOOST_REQUIRE(!cb.returned);

        cb.release.set_value();
        stopped.get();
        BOOST_REQUIRE(cb.returned);

        e.execute_cql("ALTER TABLE ks_stop.t1 WITH auto_repair_enabled = false").get();
        mgr.local().refresh().get();
        BOOST_REQUIRE_EQUAL(cb.calls, 1u);
    });
}

// compaction_controller is a cluster config option at the CLUSTER scope, the backlog-based
// controller by default: a node switches controllers as soon as the option is set, and back
// once it is removed.
SEASTAR_TEST_CASE(test_compaction_controller_switches_by_cluster_config) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto& mgr = e.cluster_config_manager();
        auto uses = [&] <typename Controller> () {
            return e.db().map_reduce0([] (replica::database& db) {
                return bool(dynamic_cast<const Controller*>(&db.get_compaction_manager().get_compaction_controller()));
            }, true, std::logical_and<bool>()).get();
        };
        BOOST_REQUIRE(uses.template operator()<backlog_proportional_compaction_controller>());

        e.execute_cql("ALTER CLUSTER WITH compaction_controller = 'rate_matching'").get();
        mgr.local().refresh().get();
        BOOST_REQUIRE(uses.template operator()<rate_matching_compaction_controller>());

        BOOST_REQUIRE_THROW(e.execute_cql("ALTER CLUSTER WITH compaction_controller = 'v2'").get(), exceptions::invalid_request_exception);

        e.execute_cql("ALTER CLUSTER WITH compaction_controller = NULL").get();
        mgr.local().refresh().get();
        BOOST_REQUIRE(uses.template operator()<backlog_proportional_compaction_controller>());
    });
}

// compaction_rate_matching_controller_shadow_mode runs the rate-matching controller in a dry
// run alongside the backlog-based one, which keeps setting the shares, and stops it once
// turned off. With the rate-matching controller setting the shares, there is no dry run.
SEASTAR_TEST_CASE(test_compaction_shadow_mode_by_cluster_config) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto& mgr = e.cluster_config_manager();
        auto alter = [&] (sstring setting) {
            e.execute_cql(seastar::format("ALTER CLUSTER WITH {}", setting)).get();
            mgr.local().refresh().get();
        };
        auto shadow_runs = [&] {
            return e.db().map_reduce0([] (replica::database& db) {
                return bool(dynamic_cast<const rate_matching_compaction_controller*>(db.get_compaction_manager().get_shadow_compaction_controller()));
            }, true, std::logical_and<bool>()).get();
        };
        auto no_shadow = [&] {
            return e.db().map_reduce0([] (replica::database& db) {
                return db.get_compaction_manager().get_shadow_compaction_controller() == nullptr;
            }, true, std::logical_and<bool>()).get();
        };
        BOOST_REQUIRE(no_shadow());
        alter("compaction_rate_matching_controller_shadow_mode = true");
        BOOST_REQUIRE(shadow_runs());
        alter("compaction_controller = 'rate_matching'");
        BOOST_REQUIRE(no_shadow());
        // Back to the backlog-based controller, in shadow mode still.
        alter("compaction_controller = NULL");
        BOOST_REQUIRE(shadow_runs());
        alter("compaction_rate_matching_controller_shadow_mode = NULL");
        BOOST_REQUIRE(no_shadow());
    });
}

// The tuning options of the rate-matching compaction controller are cluster config options at the
// CLUSTER scope: a value reaches the compaction manager on every shard, a value out of range is
// rejected, and removing the value restores the default.
SEASTAR_TEST_CASE(test_compaction_controller_tuning_by_cluster_config) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto& mgr = e.cluster_config_manager();
        struct settings {
            double responsiveness;
            double max_step;
            int64_t rate_window;
            int64_t achieved_window;
            bool operator==(const settings&) const = default;
        };
        auto on_every_shard = [&] (settings expected) {
            e.db().invoke_on_all([expected] (replica::database& db) {
                auto& cm = db.get_compaction_manager();
                const auto& cfg = cm.rate_matching_controller_config();
                auto actual = settings{cfg.gain(), cfg.max_step(), cfg.rate_window.count(), cfg.achieved_window.count()};
                BOOST_REQUIRE(actual == expected);
            }).get();
        };
        on_every_shard({0.3, 2, 1800, 300});

        for (auto setting : {"compaction_rate_matching_controller_responsiveness = 0.5", "compaction_rate_matching_controller_max_step = 1.5",
                "compaction_rate_matching_controller_rate_window_in_seconds = 600",
                "compaction_rate_matching_controller_achieved_window_in_seconds = 120"}) {
            e.execute_cql(seastar::format("ALTER CLUSTER WITH {}", setting)).get();
        }
        mgr.local().refresh().get();
        on_every_shard({0.5, 1.5, 600, 120});

        for (auto bad : {"compaction_rate_matching_controller_responsiveness = 0", "compaction_rate_matching_controller_responsiveness = 1.5",
                "compaction_rate_matching_controller_max_step = 1",
                "compaction_rate_matching_controller_rate_window_in_seconds = 59", "compaction_rate_matching_controller_achieved_window_in_seconds = 0"}) {
            BOOST_REQUIRE_THROW(e.execute_cql(seastar::format("ALTER CLUSTER WITH {}", bad)).get(), exceptions::invalid_request_exception);
        }

        for (auto name : {"compaction_rate_matching_controller_responsiveness", "compaction_rate_matching_controller_max_step",
                "compaction_rate_matching_controller_rate_window_in_seconds", "compaction_rate_matching_controller_achieved_window_in_seconds"}) {
            e.execute_cql(seastar::format("ALTER CLUSTER WITH {} = NULL", name)).get();
        }
        mgr.local().refresh().get();
        on_every_shard({0.3, 2, 1800, 300});
    });
}

// stop() waits only for its own callback: it resolves at once when no invocation of it is
// in flight, also while the pass is awaiting another callback.
SEASTAR_TEST_CASE(test_registration_stop_does_not_wait_for_other_callbacks) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_stop2 WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        e.execute_cql("CREATE TABLE ks_stop2.t1 (pk int PRIMARY KEY)").get();
        e.execute_cql("ALTER TABLE ks_stop2.t1 WITH auto_repair_enabled = true").get();

        auto& mgr = e.cluster_config_manager();
        auto noop = [] (const db::cluster_config_registry::option&, const db::cluster_config_manager::lookup_context&, std::optional<sstring>) {
            return make_ready_future<>();
        };
        auto idle_registration = mgr.local().register_config_callback("auto_repair_enabled", noop);
        auto other_registration = mgr.local().register_config_callback("auto_repair_enabled", noop);
        mgr.local().refresh().get();

        BOOST_REQUIRE(idle_registration.stop().available());
        // A second stop(), on the now empty handle, is a no-op.
        BOOST_REQUIRE(idle_registration.stop().available());

        blocking_callback cb;
        auto registration = mgr.local().register_config_callback("auto_repair_enabled", cb.make("ks_stop2"));
        cb.entered.get_future().get();
        BOOST_REQUIRE(other_registration.stop().available());

        cb.release.set_value();
        registration.stop().get();
    });
}

// stop() resolves, without an error, when the invocation it waits for fails.
SEASTAR_TEST_CASE(test_registration_stop_resolves_when_callback_fails) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE ks_stop3 WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        e.execute_cql("CREATE TABLE ks_stop3.t1 (pk int PRIMARY KEY)").get();
        e.execute_cql("ALTER TABLE ks_stop3.t1 WITH auto_repair_enabled = true").get();

        auto& mgr = e.cluster_config_manager();
        mgr.local().refresh().get();

        blocking_callback cb;
        auto registration = mgr.local().register_config_callback("auto_repair_enabled", cb.make("ks_stop3"));
        cb.entered.get_future().get();

        auto stopped = registration.stop();
        BOOST_REQUIRE(!stopped.available());
        cb.release.set_exception(std::runtime_error("injected callback failure"));
        stopped.get();
        BOOST_REQUIRE(!cb.returned);
    });
}

namespace {

bytes_opt text_cell(const std::optional<sstring>& v) {
    return v ? bytes_opt(utf8_type->decompose(*v)) : bytes_opt();
}

// Checks the value and source system.cluster_config shows for one object.
void require_effective(cql_test_env& e, std::string_view name, std::string_view scope, std::string_view parent_scope_name,
        std::string_view scope_name, std::optional<sstring> value, std::optional<sstring> source) {
    auto msg = e.execute_cql(fmt::format("SELECT value, source FROM system.cluster_config"
            " WHERE name = '{}' AND scope = '{}' AND parent_scope_name = '{}' AND scope_name = '{}'", name, scope, parent_scope_name, scope_name)).get();
    assert_that(msg).is_rows().with_rows({{text_cell(value), text_cell(source)}});
}

void require_no_row(cql_test_env& e, std::string_view name, std::string_view scope, std::string_view parent_scope_name,
        std::string_view scope_name) {
    auto msg = e.execute_cql(fmt::format("SELECT value FROM system.cluster_config"
            " WHERE name = '{}' AND scope = '{}' AND parent_scope_name = '{}' AND scope_name = '{}'", name, scope, parent_scope_name, scope_name)).get();
    assert_that(msg).is_rows().is_empty();
}

}

// system.cluster_config lists every registered option with its type, and the registered
// default at cluster scope while nothing is stored.
SEASTAR_TEST_CASE(test_cluster_config_table_lists_every_option) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto clear_test_options = inject_text_test_option(e);
        size_t options = 0;
        for (const auto& opt : db::cluster_config_registry::options()) {
            ++options;
            sstring type;
            switch (opt.type()) {
            case db::cluster_config_registry::value_type::text: type = "text"; break;
            case db::cluster_config_registry::value_type::integer: type = "integer"; break;
            case db::cluster_config_registry::value_type::floating_point: type = "floating_point"; break;
            case db::cluster_config_registry::value_type::boolean: type = "boolean"; break;
            }
            auto msg = e.execute_cql(fmt::format("SELECT type, source FROM system.cluster_config"
                    " WHERE name = '{}' AND scope = 'cluster'", opt.name)).get();
            assert_that(msg).is_rows().with_rows({{text_cell(type), text_cell("default")}});
        }
        auto msg = e.execute_cql("SELECT name FROM system.cluster_config WHERE scope = 'cluster' ALLOW FILTERING").get();
        assert_that(msg).is_rows().with_size(options);
        require_effective(e, "test_text_option", "cluster", "", "", "", "default");
        require_effective(e, "max_type_nesting", "cluster", "", "", "32", "default");
    });
}

// The table-oriented chain as system.cluster_config shows it. Each SELECT follows its ALTER
// directly, without an explicit refresh of the manager.
SEASTAR_TEST_CASE(test_cluster_config_table_shows_table_oriented_chain) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        const std::string_view opt = "auto_repair_enabled";
        e.execute_cql("CREATE KEYSPACE ks_vt WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        e.execute_cql("CREATE TABLE ks_vt.tbl (pk int PRIMARY KEY, v int)").get();
        e.execute_cql("CREATE MATERIALIZED VIEW ks_vt.mv AS SELECT * FROM ks_vt.tbl WHERE v IS NOT NULL PRIMARY KEY (v, pk)").get();

        require_effective(e, opt, "cluster", "", "", "false", "default");
        require_effective(e, opt, "keyspace", "", "ks_vt", "false", "default");
        require_effective(e, opt, "table", "ks_vt", "tbl", "false", "default");

        e.execute_cql("ALTER CLUSTER WITH auto_repair_enabled = true").get();
        require_effective(e, opt, "cluster", "", "", "true", "cluster");
        require_effective(e, opt, "keyspace", "", "ks_vt", "true", "cluster");
        require_effective(e, opt, "table", "ks_vt", "tbl", "true", "cluster");

        e.execute_cql("ALTER KEYSPACE ks_vt WITH auto_repair_enabled = false").get();
        require_effective(e, opt, "cluster", "", "", "true", "cluster");
        require_effective(e, opt, "keyspace", "", "ks_vt", "false", "keyspace");
        require_effective(e, opt, "table", "ks_vt", "tbl", "false", "keyspace");
        // A view cannot store the option but inherits it.
        require_effective(e, opt, "table", "ks_vt", "mv", "false", "keyspace");

        e.execute_cql("ALTER TABLE ks_vt.tbl WITH auto_repair_enabled = true").get();
        require_effective(e, opt, "table", "ks_vt", "tbl", "true", "table");
        require_effective(e, opt, "table", "ks_vt", "mv", "false", "keyspace");

        e.execute_cql("ALTER TABLE ks_vt.tbl WITH auto_repair_enabled = null").get();
        require_effective(e, opt, "table", "ks_vt", "tbl", "false", "keyspace");
        e.execute_cql("ALTER KEYSPACE ks_vt WITH auto_repair_enabled = null").get();
        require_effective(e, opt, "table", "ks_vt", "tbl", "true", "cluster");
        e.execute_cql("ALTER CLUSTER WITH auto_repair_enabled = null").get();
        require_effective(e, opt, "table", "ks_vt", "tbl", "false", "default");

        // No rows for scopes the option does not support, nor for a dropped table.
        const auto& topo = e.shared_token_metadata().local().get()->get_topology();
        require_no_row(e, opt, "datacenter", "", topo.get_datacenter());
        e.execute_cql("DROP MATERIALIZED VIEW ks_vt.mv").get();
        e.execute_cql("DROP TABLE ks_vt.tbl").get();
        require_no_row(e, opt, "table", "ks_vt", "tbl");
    });
}

// The node-oriented chain as system.cluster_config shows it.
SEASTAR_TEST_CASE(test_cluster_config_table_shows_node_oriented_chain) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto clear_test_options = inject_node_oriented_test_option(e);
        const std::string_view opt = "test_node_only_option";

        const auto& topo = e.shared_token_metadata().local().get()->get_topology();
        const sstring dc = topo.get_datacenter();
        const sstring rack = topo.get_rack();
        const sstring node = fmt::to_string(topo.my_host_id());

        auto require_chain = [&] (sstring cluster, sstring cluster_source, sstring dc_value, sstring dc_source,
                sstring rack_value, sstring rack_source, sstring node_value, sstring node_source) {
            require_effective(e, opt, "cluster", "", "", cluster, cluster_source);
            require_effective(e, opt, "datacenter", "", dc, dc_value, dc_source);
            require_effective(e, opt, "rack", dc, rack, rack_value, rack_source);
            require_effective(e, opt, "node", "", node, node_value, node_source);
        };

        require_chain("0", "default", "0", "default", "0", "default", "0", "default");
        e.execute_cql("ALTER CLUSTER WITH test_node_only_option = 1").get();
        require_chain("1", "cluster", "1", "cluster", "1", "cluster", "1", "cluster");
        e.execute_cql(seastar::format("ALTER DATACENTER \"{}\" WITH test_node_only_option = 2", dc)).get();
        require_chain("1", "cluster", "2", "datacenter", "2", "datacenter", "2", "datacenter");
        e.execute_cql(seastar::format("ALTER RACK \"{}\" \"{}\" WITH test_node_only_option = 3", dc, rack)).get();
        require_chain("1", "cluster", "2", "datacenter", "3", "rack", "3", "rack");
        e.execute_cql(seastar::format("ALTER NODE {} WITH test_node_only_option = 4", node)).get();
        require_chain("1", "cluster", "2", "datacenter", "3", "rack", "4", "node");
        e.execute_cql(seastar::format("ALTER RACK \"{}\" \"{}\" WITH test_node_only_option = null", dc, rack)).get();
        require_chain("1", "cluster", "2", "datacenter", "2", "datacenter", "4", "node");

        require_no_row(e, opt, "keyspace", "", "system");
    });
}

// With no stored override, an option whose fallback is a db::config entry shows this
// node's value of that entry.
SEASTAR_TEST_CASE(test_cluster_config_table_shows_node_configuration_fallback) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        using config_source = utils::config_file::config_source;
        auto& cfg = e.db_config();
        e.execute_cql("CREATE KEYSPACE ks_vt WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}").get();
        e.execute_cql("CREATE TABLE ks_vt.tbl (pk int PRIMARY KEY)").get();

        smp::invoke_on_all([&] {
            cfg.tablets_per_shard_goal.restore(50, config_source::SettingsFile);
            cfg.auto_repair_enabled_default(true, config_source::SettingsFile);
            cfg.auto_repair_threshold_default_in_seconds(1234, config_source::CommandLine);
        }).get();

        require_effective(e, "tablets_per_shard_goal", "cluster", "", "", "50", "local_config");
        e.execute_cql("ALTER CLUSTER WITH tablets_per_shard_goal = 200").get();
        require_effective(e, "tablets_per_shard_goal", "cluster", "", "", "200", "cluster");
        e.execute_cql("ALTER CLUSTER WITH tablets_per_shard_goal = null").get();
        require_effective(e, "tablets_per_shard_goal", "cluster", "", "", "50", "local_config");

        require_effective(e, "auto_repair_enabled", "table", "ks_vt", "tbl", "true", "local_config");
        require_effective(e, "auto_repair_threshold_in_seconds", "table", "ks_vt", "tbl", "1234", "local_config");
        e.execute_cql("ALTER KEYSPACE ks_vt WITH auto_repair_enabled = false").get();
        require_effective(e, "auto_repair_enabled", "table", "ks_vt", "tbl", "false", "keyspace");
        require_effective(e, "auto_repair_enabled", "cluster", "", "", "true", "local_config");

        // A text option whose db::config entry is a list shows the JSON of system.config.
        auto& endpoints = cfg.object_storage_endpoints;
        const sstring list = R"([{"name": "store", "type": "gs", "uri": "http://yaml"}])";
        smp::invoke_on_all([&] {
            endpoints.restore(db::object_storage_endpoint_param::parse_list(list), config_source::SettingsFile);
        }).get();
        require_effective(e, "object_storage_endpoints", "cluster", "", "", endpoints.value_as_json()._res, "local_config");
        // The address of an existing endpoint cannot change, so the override adds one.
        const sstring override_list = R"([{"name":"store","type":"gs","uri":"http://yaml"},{"name":"store2","type":"gs","uri":"http://cluster"}])";
        e.execute_cql(seastar::format("ALTER CLUSTER WITH object_storage_endpoints = '{}'", override_list)).get();
        require_effective(e, "object_storage_endpoints", "cluster", "", "", override_list, "cluster");
    });
}

BOOST_AUTO_TEST_SUITE_END()
