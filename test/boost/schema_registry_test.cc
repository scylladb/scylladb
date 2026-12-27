/*
 * Copyright (C) 2016-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */


#include <seastar/core/thread.hh>

#include <string_view>
#include <variant>

#undef SEASTAR_TESTING_MAIN
#include <seastar/testing/test_case.hh>
#include <seastar/testing/thread_test_case.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/lowres_clock.hh>
#include "init.hh"
#include "data_dictionary/user_types_metadata.hh"
#include "schema/schema_registry.hh"
#include "schema/schema_builder.hh"
#include "test/lib/mutation_source_test.hh"
#include "db/config.hh"
#include "db/cluster_config_registry.hh"
#include "db/schema_applier.hh"
#include "db/schema_tables.hh"
#include "types/list.hh"
#include "utils/throttle.hh"
#include "test/lib/cql_test_env.hh"
#include "gms/feature_service.hh"
#include "view_info.hh"
#include "mutation/async_utils.hh"

BOOST_AUTO_TEST_SUITE(schema_registry_test)

static bytes random_column_name() {
    return to_bytes(to_hex(make_blob(32)));
}

static schema_ptr random_schema() {
    return schema_builder(this_smp_shard_count(), "ks", "cf")
           .with_column("pk", bytes_type, column_kind::partition_key)
           .with_column(random_column_name(), bytes_type)
           .build();
}

struct dummy_init {
    std::unique_ptr<db::config> config;
    gms::feature_service fs;
    dummy_init()
            : config(std::make_unique<db::config>())
            , fs({get_disabled_features_from_db_config(*config)}) {
        local_schema_registry().init(db::schema_ctxt(config->extensions(), config->murmur3_partitioner_ignore_msb_bits(),
                                                     std::make_shared<data_dictionary::dummy_user_types_storage>(), fs),
                                     std::chrono::seconds(config->schema_registry_grace_period()));
    }
};

SEASTAR_THREAD_TEST_CASE(test_load_with_non_nantive_type) {
    dummy_init dummy;
    auto my_list_type = list_type_impl::get_instance(utf8_type, true);

    auto s = schema_builder(this_smp_shard_count(), "ks", "cf")
           .with_column("pk", bytes_type, column_kind::partition_key)
           .with_column("val", my_list_type)
           .build();

    local_schema_registry().get_or_load(s->version(), [s] (table_schema_version) {
        return make_ready_future<extended_frozen_schema>(s);
    }).get();
}

SEASTAR_THREAD_TEST_CASE(test_load_with_cdc_schema) {
    dummy_init dummy;
    auto s_cdc = schema_builder(this_smp_shard_count(), "ks", "cdc_cf")
           .with_column("pk", bytes_type, column_kind::partition_key)
           .with_column("val", bytes_type)
           .build();
    auto s = schema_builder(this_smp_shard_count(), "ks", "cf")
           .with_column("pk", bytes_type, column_kind::partition_key)
           .with_column("val", bytes_type)
           .with_cdc_schema(s_cdc)
           .build();

    auto s_loaded = local_schema_registry().get_or_load(s->version(), [s] (table_schema_version) {
        return make_ready_future<extended_frozen_schema>(s);
    }).get();

    BOOST_REQUIRE(s_loaded->cdc_schema()->version() == s_cdc->version());
}

SEASTAR_THREAD_TEST_CASE(test_cluster_config_feature_is_supported) {
    dummy_init dummy;
    auto features = dummy.fs.supported_feature_set();
    BOOST_REQUIRE(features.contains("CLUSTER_CONFIG"));
}

SEASTAR_THREAD_TEST_CASE(test_cluster_config_registry_enabled_follows_feature_gate) {
    dummy_init dummy;

    dummy.fs.cluster_config.enable();

    BOOST_REQUIRE(db::cluster_config_registry::enabled(dummy.fs));

    gms::feature_config cfg;
    cfg.disabled_features.emplace("CLUSTER_CONFIG");
    gms::feature_service fs(cfg);

    BOOST_REQUIRE(!db::cluster_config_registry::enabled(fs));
}

// Each registry option is advertised as a cluster feature of its own, named after the
// option, so that a node accepts the option only once every node knows it.
SEASTAR_THREAD_TEST_CASE(test_cluster_config_registry_options_are_advertised_as_features) {
    namespace ccr = db::cluster_config_registry;
    dummy_init dummy;

    const auto* auto_repair_enabled = ccr::find("auto_repair_enabled");
    BOOST_REQUIRE(auto_repair_enabled != nullptr);
    const auto name = ccr::feature_name(auto_repair_enabled->name);
    BOOST_REQUIRE_EQUAL(name, "CLUSTER_CONFIG_AUTO_REPAIR_ENABLED");
    BOOST_REQUIRE(dummy.fs.supported_feature_set().contains(name));
    BOOST_REQUIRE(dummy.fs.registered_features().contains(name));
    // The option's feature is found by option name, without building the feature name.
    BOOST_REQUIRE(dummy.fs.cluster_config_option_feature("auto_repair_enabled") == &dummy.fs.registered_features().at(name).get());
    BOOST_REQUIRE(dummy.fs.cluster_config_option_feature("no_such_option") == nullptr);

    // add_feature() hands out the existing feature for a name already registered,
    // declared or created.
    BOOST_REQUIRE(&dummy.fs.add_feature(name) == &dummy.fs.registered_features().at(name).get());
    BOOST_REQUIRE(&dummy.fs.add_feature("CLUSTER_CONFIG") == &dummy.fs.cluster_config);
    auto& created = dummy.fs.add_feature("TEST_CREATED_FEATURE");
    BOOST_REQUIRE(&dummy.fs.add_feature("TEST_CREATED_FEATURE") == &created);
    BOOST_REQUIRE(dummy.fs.supported_feature_set().contains("TEST_CREATED_FEATURE"));
}

SEASTAR_THREAD_TEST_CASE(test_cluster_config_registry_declares_option_scope_and_type_rules) {
    const auto* auto_repair_enabled = db::cluster_config_registry::find("auto_repair_enabled");
    BOOST_REQUIRE(auto_repair_enabled != nullptr);
    BOOST_REQUIRE(auto_repair_enabled->type() == db::cluster_config_registry::value_type::boolean);
    BOOST_REQUIRE(db::cluster_config_registry::supports_scope(*auto_repair_enabled, db::cluster_config_registry::scope::cluster));
    BOOST_REQUIRE(db::cluster_config_registry::supports_scope(*auto_repair_enabled, db::cluster_config_registry::scope::keyspace));
    BOOST_REQUIRE(db::cluster_config_registry::supports_scope(*auto_repair_enabled, db::cluster_config_registry::scope::table));
    BOOST_REQUIRE(!db::cluster_config_registry::supports_scope(*auto_repair_enabled, db::cluster_config_registry::scope::node));

    BOOST_REQUIRE(!db::cluster_config_registry::validate_value(*auto_repair_enabled, "true"));
    BOOST_REQUIRE(db::cluster_config_registry::validate_value(*auto_repair_enabled, "1"));

    // Only auto_repair_enabled is part of this feature; other options must not be registered.
    BOOST_REQUIRE(db::cluster_config_registry::find("gc_grace_seconds") == nullptr);
    BOOST_REQUIRE(db::cluster_config_registry::find("compaction_static_shares") == nullptr);
}

// The to_* converters are the single place where a resolved value (or its absence) becomes a
// value in the option's native type, so they are what decides that a missing override yields
// the default declared on the registry entry.
SEASTAR_THREAD_TEST_CASE(test_cluster_config_registry_converts_values_and_applies_declared_defaults) {
    namespace ccr = db::cluster_config_registry;

    const auto* auto_repair_enabled = ccr::find("auto_repair_enabled");
    BOOST_REQUIRE(auto_repair_enabled != nullptr);
    // The shipped default. Changing it should require changing this test.
    BOOST_REQUIRE(std::get<bool>(auto_repair_enabled->default_value) == false);

    BOOST_REQUIRE(ccr::to_boolean(*auto_repair_enabled, std::nullopt) == false);
    BOOST_REQUIRE(ccr::to_boolean(*auto_repair_enabled, sstring("true")) == true);
    BOOST_REQUIRE(ccr::to_boolean(*auto_repair_enabled, sstring("false")) == false);
    // Text that validate_value() would have rejected can only come from a corrupt or
    // out-of-band write; it degrades to the default rather than failing the read.
    BOOST_REQUIRE(ccr::to_boolean(*auto_repair_enabled, sstring("yes")) == false);

    // No shipped option uses the remaining types yet, so exercise them through locally
    // constructed entries, shaped exactly as a future option's registration would be.
    const auto integer_option = ccr::option{
        .name = "test_integer_option",
        .scopes = ccr::scope_set::of<ccr::scope::cluster>(),
        .default_value = int64_t(7),
    };
    BOOST_REQUIRE_EQUAL(ccr::to_integer(integer_option, std::nullopt), 7);
    BOOST_REQUIRE_EQUAL(ccr::to_integer(integer_option, sstring("42")), 42);
    BOOST_REQUIRE_EQUAL(ccr::to_integer(integer_option, sstring("-42")), -42);
    BOOST_REQUIRE_EQUAL(ccr::to_integer(integer_option, sstring("42x")), 7);

    // validate_value() must agree with the converter: it accepts what to_integer() parses
    // and rejects what to_integer() would degrade to the default. Both use the CQL bigint
    // parser, so the accepted range is that of a signed 64-bit integer.
    BOOST_REQUIRE(!ccr::validate_value(integer_option, "42"));
    BOOST_REQUIRE(!ccr::validate_value(integer_option, "-1"));
    BOOST_REQUIRE(!ccr::validate_value(integer_option, "9223372036854775807"));
    BOOST_REQUIRE(ccr::validate_value(integer_option, "9223372036854775808").has_value());
    BOOST_REQUIRE(ccr::validate_value(integer_option, "4.2").has_value());
    BOOST_REQUIRE(ccr::validate_value(integer_option, "42x").has_value());
    BOOST_REQUIRE(ccr::validate_value(integer_option, "").has_value());

    const auto floating_point_option = ccr::option{
        .name = "test_floating_point_option",
        .scopes = ccr::scope_set::of<ccr::scope::cluster>(),
        .default_value = 0.25,
    };
    BOOST_REQUIRE_EQUAL(ccr::to_floating_point(floating_point_option, std::nullopt), 0.25);
    BOOST_REQUIRE_EQUAL(ccr::to_floating_point(floating_point_option, sstring("1.5")), 1.5);
    BOOST_REQUIRE_EQUAL(ccr::to_floating_point(floating_point_option, sstring("not-a-number")), 0.25);

    // As above: validation delegates to the same CQL double parser the converter uses,
    // so it accepts everything a CQL `double` accepts, the infinities included, except NaN.
    BOOST_REQUIRE(!ccr::validate_value(floating_point_option, "1.5"));
    BOOST_REQUIRE(!ccr::validate_value(floating_point_option, "inf"));
    BOOST_REQUIRE(ccr::validate_value(floating_point_option, "nan").has_value());
    BOOST_REQUIRE(ccr::validate_value(floating_point_option, "not-a-number").has_value());

    const auto text_option = ccr::option{
        .name = "test_text_option",
        .scopes = ccr::scope_set::of<ccr::scope::cluster>(),
        .default_value = std::string_view("fallback"),
    };
    BOOST_REQUIRE_EQUAL(ccr::to_text(text_option, std::nullopt), sstring("fallback"));
    BOOST_REQUIRE_EQUAL(ccr::to_text(text_option, sstring("stored")), sstring("stored"));

    // Text has no invalid spellings: any value validates.
    BOOST_REQUIRE(!ccr::validate_value(text_option, "anything at all"));
}

// find() looks the option up by name regardless of features; is_supported() is the gate,
// and it needs both the registry's base feature and the option's own feature.
SEASTAR_THREAD_TEST_CASE(test_cluster_config_registry_is_supported_needs_base_and_option_feature) {
    namespace ccr = db::cluster_config_registry;
    dummy_init dummy;

    const auto* auto_repair_enabled = ccr::find("auto_repair_enabled");
    BOOST_REQUIRE(auto_repair_enabled != nullptr);
    auto& option_feature = dummy.fs.registered_features().at(ccr::feature_name(auto_repair_enabled->name)).get();

    BOOST_REQUIRE(!ccr::is_supported(*auto_repair_enabled, dummy.fs));
    dummy.fs.cluster_config.enable();
    BOOST_REQUIRE(!ccr::is_supported(*auto_repair_enabled, dummy.fs));
    option_feature.enable();
    BOOST_REQUIRE(ccr::is_supported(*auto_repair_enabled, dummy.fs));

    // The option's feature alone is not enough without the base feature.
    gms::feature_config cfg;
    cfg.disabled_features.emplace("CLUSTER_CONFIG");
    gms::feature_service fs(cfg);
    fs.registered_features().at(ccr::feature_name(auto_repair_enabled->name)).get().enable();
    BOOST_REQUIRE(!ccr::is_supported(*auto_repair_enabled, fs));
}

// An option that names a declared feature in option::feature is gated by that feature, as
// every other option of the same larger feature is, and gets no CLUSTER_CONFIG_<NAME>
// feature of its own.
SEASTAR_THREAD_TEST_CASE(test_cluster_config_registry_option_gated_by_declared_feature) {
    namespace ccr = db::cluster_config_registry;
    dummy_init dummy;

    // A feature created by add_feature() stands in for a declared one.
    auto& shared = dummy.fs.add_feature("TEST_SHARED_FEATURE");
    const auto first = ccr::option{
        .name = "test_shared_feature_first",
        .scopes = ccr::scope_set::of<ccr::scope::cluster>(),
        .default_value = false,
        .feature = "TEST_SHARED_FEATURE",
    };
    const auto second = ccr::option{
        .name = "test_shared_feature_second",
        .scopes = ccr::scope_set::of<ccr::scope::cluster>(),
        .default_value = int64_t(1),
        .feature = "TEST_SHARED_FEATURE",
    };

    // Check that both options get the declared feature, and that no feature is created
    // for them.
    BOOST_REQUIRE(&dummy.fs.add_cluster_config_option_feature(first) == &shared);
    BOOST_REQUIRE(&dummy.fs.add_cluster_config_option_feature(second) == &shared);
    BOOST_REQUIRE(dummy.fs.cluster_config_option_feature(first.name) == &shared);
    BOOST_REQUIRE(dummy.fs.cluster_config_option_feature(second.name) == &shared);
    for (const auto& opt : {first, second}) {
        BOOST_REQUIRE(!dummy.fs.registered_features().contains(ccr::feature_name(opt.name)));
        BOOST_REQUIRE(!dummy.fs.supported_feature_set().contains(ccr::feature_name(opt.name)));
    }

    // Check that the declared feature gates both options, together with the base feature.
    dummy.fs.cluster_config.enable();
    BOOST_REQUIRE(!ccr::is_supported(first, dummy.fs));
    BOOST_REQUIRE(!ccr::is_supported(second, dummy.fs));
    shared.enable();
    BOOST_REQUIRE(ccr::is_supported(first, dummy.fs));
    BOOST_REQUIRE(ccr::is_supported(second, dummy.fs));

    // Check that the declared feature alone is not enough without the base feature.
    gms::feature_config cfg;
    cfg.disabled_features.emplace("CLUSTER_CONFIG");
    gms::feature_service fs(cfg);
    auto& shared_without_base = fs.add_feature("TEST_SHARED_FEATURE");
    fs.add_cluster_config_option_feature(first);
    shared_without_base.enable();
    BOOST_REQUIRE(!ccr::is_supported(first, fs));
}

SEASTAR_THREAD_TEST_CASE(test_learn_schema_with_cdc) {
    dummy_init dummy;
    auto s_cdc = schema_builder(this_smp_shard_count(), "ks", "cdc_cf")
        .with_column("pk", bytes_type, column_kind::partition_key)
        .with_column("val", bytes_type)
        .build();
    auto s = schema_builder(this_smp_shard_count(), "ks", "cf")
        .with_column("pk", bytes_type, column_kind::partition_key)
        .with_column("val", bytes_type)
        .with_cdc_schema(s_cdc)
        .build();

    s = local_schema_registry().learn(s);

    BOOST_REQUIRE(s->registry_entry());
    BOOST_REQUIRE(s->cdc_schema()->registry_entry());
}

SEASTAR_THREAD_TEST_CASE(test_learn_loaded_schema_with_cdc) {
    dummy_init dummy;
    auto s_cdc = schema_builder(this_smp_shard_count(), "ks", "cdc_cf")
        .with_column("pk", bytes_type, column_kind::partition_key)
        .with_column("val", bytes_type)
        .build();
    auto s = schema_builder(this_smp_shard_count(), "ks", "cf")
        .with_column("pk", bytes_type, column_kind::partition_key)
        .with_column("val", bytes_type)
        .with_cdc_schema(s_cdc)
        .build();

    local_schema_registry().get_or_load(s->version(), [s] (table_schema_version) {
        return make_ready_future<extended_frozen_schema>(s);
    }).get();

    s = local_schema_registry().learn(s);

    BOOST_REQUIRE(s->registry_entry());
    BOOST_REQUIRE(s->cdc_schema()->registry_entry());
}

SEASTAR_TEST_CASE(test_async_loading) {
    return seastar::async([] {
        dummy_init dummy;
        auto s1 = random_schema();
        auto s2 = random_schema();

        auto s1_loaded = local_schema_registry().get_or_load(s1->version(), [s1] (table_schema_version) {
            return make_ready_future<extended_frozen_schema>(s1);
        }).get();

        BOOST_REQUIRE(s1_loaded);
        BOOST_REQUIRE(s1_loaded->version() == s1->version());
        auto s1_later = local_schema_registry().get_or_null(s1->version());
        BOOST_REQUIRE(s1_later);

        auto s2_loaded = local_schema_registry().get_or_load(s2->version(), [s2] (table_schema_version) {
            return yield().then([s2] -> extended_frozen_schema { return s2; });
        }).get();

        BOOST_REQUIRE(s2_loaded);
        BOOST_REQUIRE(s2_loaded->version() == s2->version());
        auto s2_later = local_schema_registry().get_or_null(s2_loaded->version());
        BOOST_REQUIRE(s2_later);
    });
}

SEASTAR_THREAD_TEST_CASE(test_table_is_attached) {
    do_with_cql_env_thread([] (cql_test_env& e) {
        auto s0 = schema_builder(this_smp_shard_count(), "ks", "cf")
                .with_column("pk", bytes_type, column_kind::partition_key)
                .with_column("v1", bytes_type)
                .build();

        auto s0_wild = schema_builder(s0)
                .with_column(random_column_name(), bytes_type)
                .build();

        // Simulate fetching schema version before the table is created.
        local_schema_registry().learn(s0);

        // Use schema mutations so that table id is the same as in s0.
        {
            auto sm0 = db::schema_tables::make_schema_mutations(s0, api::new_timestamp(), true);
            utils::chunked_vector<mutation> muts;
            sm0.copy_to(muts);
            db::schema_tables::merge_schema(e.get_system_keyspace(), e.get_storage_proxy(), e.get_storage_service(),
                                            muts).get();
        }

        // This should attach the table
        s0->registry_entry()->mark_synced();
        BOOST_REQUIRE(s0->maybe_table());

        // mark_synced() should attach the table
        local_schema_registry().learn(s0_wild);
        s0_wild->registry_entry()->mark_synced();
        BOOST_REQUIRE(s0_wild->maybe_table());

        auto s1 = schema_builder(s0)
                .with_column(random_column_name(), bytes_type)
                .build();
        BOOST_REQUIRE(!s1->maybe_table());

        e.execute_cql("ALTER TABLE ks.cf ADD dummy int").get();

        s1 = local_schema_registry().learn(s1);
        s1->registry_entry()->mark_synced();
        BOOST_REQUIRE(&s1->table() == s0->maybe_table());

        auto learned_s1 = local_schema_registry().learn(s1);
        BOOST_REQUIRE(learned_s1->maybe_table() == s0->maybe_table());
        BOOST_REQUIRE(&learned_s1->table() == s0->maybe_table());

        auto s2 = schema_builder(s0)
                .with_column(random_column_name(), bytes_type)
                .build();

        auto learned_s2 = local_schema_registry().get_or_load(s2->version(), [&] (table_schema_version) -> extended_frozen_schema {
            return s2;
        });
        BOOST_REQUIRE(learned_s2->maybe_table() == s0->maybe_table());

        if (this_smp_shard_count() > 1) {
            smp::submit_to(1, [&e, gs = global_schema_ptr(learned_s2)] () -> future<> {
                schema_ptr s0 = e.local_db().find_column_family("ks", "cf").schema();
                auto s = co_await gs.get(db::no_timeout);
                BOOST_REQUIRE(s->maybe_table());
                BOOST_REQUIRE(s->maybe_table() == s0->maybe_table());
            }).get();
        }

        // Simulate concurrent schema version fetch and learn() from schema merge which cuts the race.
        auto s3 = schema_builder(s2)
                .with_column(random_column_name(), bytes_type)
                .build();
        utils::throttle s3_thr;
        auto s3_entered = s3_thr.block();
        auto learned_s3 = local_schema_registry().get_or_load(s3->version(), [&, s3] (table_schema_version) -> future<extended_frozen_schema> {
            co_await s3_thr.enter();
            co_return s3;
        });
        s3_entered.get();
        local_schema_registry().learn(s3);
        s3_thr.unblock();
        auto s3_s = learned_s3.get();
        BOOST_REQUIRE(s3_s->maybe_table() == s0->maybe_table());
        BOOST_REQUIRE(s3->maybe_table() == s0->maybe_table());

        // Simulate concurrent schema version fetch and get_or_load() from global_schema_ptr which cuts the race.
        auto s4 = schema_builder(s3)
                .with_column(random_column_name(), bytes_type)
                .build();
        utils::throttle s4_thr;
        auto s4_entered = s4_thr.block();
        auto learned_s4 = local_schema_registry().get_or_load(s4->version(), [&, s4] (table_schema_version) -> future<extended_frozen_schema> {
            co_await s4_thr.enter();
            co_return s4;
        });
        s4_entered.get();
        s4 = local_schema_registry().get_or_load(s4->version(), [&, s4] (table_schema_version) -> extended_frozen_schema { return s4; });
        s4_thr.unblock();
        auto s4_s = learned_s4.get();
        BOOST_REQUIRE(s4_s->maybe_table() == s0->maybe_table());
        BOOST_REQUIRE(s4->maybe_table() == s0->maybe_table());

        e.execute_cql("DROP TABLE ks.cf;").get();

        BOOST_REQUIRE(!s0->maybe_table());
        BOOST_REQUIRE(!learned_s1->maybe_table());
        BOOST_REQUIRE(!learned_s2->maybe_table());
        BOOST_REQUIRE_THROW(learned_s1->table(), replica::no_such_column_family);
    }).get();
}

SEASTAR_THREAD_TEST_CASE(test_schema_is_recovered_after_dying) {
    dummy_init dummy;
    auto base_schema = schema_builder(this_smp_shard_count(), "ks", "cf")
        .with_column("pk", int32_type, column_kind::partition_key)
        .with_column("v", int32_type)
        .build();
    auto base_registry_schema = local_schema_registry().get_or_load(base_schema->version(),
        [base_schema] (table_schema_version) -> extended_frozen_schema { return base_schema; });
    base_registry_schema = nullptr;
    auto recovered_registry_schema = local_schema_registry().get_or_null(base_schema->version());
    BOOST_REQUIRE(recovered_registry_schema->version() == base_schema->version());
}

SEASTAR_THREAD_TEST_CASE(test_view_info_is_recovered_after_dying) {
    dummy_init dummy;
    auto base_schema = schema_builder(this_smp_shard_count(), "ks", "cf")
        .with_column("pk", int32_type, column_kind::partition_key)
        .with_column("v", int32_type)
        .build();
    schema_builder view_builder(this_smp_shard_count(), "ks", "cf_view");
    auto view_schema = schema_builder(this_smp_shard_count(), "ks", "cf_view")
            .with_column("v", int32_type, column_kind::partition_key)
            .with_column("pk", int32_type)
            .with_view_info(base_schema, false, "pk IS NOT NULL AND v IS NOT NULL")
            .build();
    local_schema_registry().get_or_load(view_schema->version(),
        [view_schema] (table_schema_version) -> extended_frozen_schema { return view_schema; });
    auto view_registry_schema = local_schema_registry().get_or_null(view_schema->version());
    BOOST_REQUIRE(view_registry_schema);
}

SEASTAR_THREAD_TEST_CASE(test_merge_schema_with_large_collection_of_mutations) {
    do_with_cql_env_thread([] (cql_test_env& e) {
        utils::chunked_vector<mutation> mutations;
        for (auto i : std::views::iota(0, 1000)) {
            auto s0 = schema_builder(this_smp_shard_count(), "ks", fmt::format("cf_{}", i))
                    .with_column("pk", bytes_type, column_kind::partition_key)
                    .with_column("v1", bytes_type)
                    .build();

            db::schema_tables::make_schema_mutations(s0, api::new_timestamp(), true).copy_to(mutations);
        }

        BOOST_REQUIRE(seastar::memory::stats().large_allocations() == 0);
        seastar::memory::scoped_large_allocation_warning_threshold guard((size_t(128) << 10)+1); // 128 KiB + 1 byte
        db::schema_tables::merge_schema(e.get_system_keyspace(), e.get_storage_proxy(), e.get_storage_service(),
                                        mutations).get();
        BOOST_REQUIRE(seastar::memory::stats().large_allocations() == 0);

    }).get();
}

SEASTAR_THREAD_TEST_CASE(test_wait_for_commit_gen) {
    auto& registry = local_schema_registry();
    // The registry is per process, so earlier test cases may have committed schema changes.
    const auto gen = registry.commit_gen();
    const auto waits_before = registry.commit_gen_waits();

    BOOST_REQUIRE(registry.wait_for_commit_gen(gen, db::no_timeout).available());
    BOOST_REQUIRE_EQUAL(registry.commit_gen_waits(), waits_before);

    auto waiter = registry.wait_for_commit_gen(gen + 1, db::no_timeout);
    BOOST_REQUIRE(!waiter.available());
    BOOST_REQUIRE_EQUAL(registry.commit_gen_waits(), waits_before + 1);
    registry.advance_commit_gen(gen + 1);
    waiter.get();

    auto timeout = db::timeout_clock::now() + std::chrono::milliseconds(10);
    BOOST_REQUIRE_THROW(registry.wait_for_commit_gen(gen + 2, timeout).get(), seastar::timed_out_error);
    BOOST_REQUIRE_EQUAL(registry.commit_gen(), gen + 1);

    // Leave all shards at the same generation, as a schema change commit would, for the test
    // cases which follow in this process.
    smp::invoke_on_others([gen] {
        local_schema_registry().advance_commit_gen(gen + 1);
    }).get();
}

BOOST_AUTO_TEST_SUITE_END()
