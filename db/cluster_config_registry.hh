/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <cstdint>
#include <optional>
#include <span>
#include <string_view>
#include <variant>

#include <seastar/core/future.hh>
#include <seastar/core/sstring.hh>

#include "enum_set.hh"
#include "utils/interval.hh"

namespace seastar {
template <typename T> class sharded;
}

namespace gms {
class feature_service;
}

namespace db::cluster_config_registry {

enum class scope : uint8_t {
    cluster,
    datacenter,
    rack,
    node,
    keyspace,
    table,
};

using scope_set = enum_set<super_enum<scope,
        scope::cluster,
        scope::datacenter,
        scope::rack,
        scope::node,
        scope::keyspace,
        scope::table>>;

enum class value_type {
    text,
    integer,
    floating_point,
    boolean,
};

// A config value in its native type. One alternative per value_type, in the same order;
// option::type() is the index of the active alternative.
using config_value = std::variant<std::string_view, int64_t, double, bool>;

// The names of the registered options, for the subsystems that consume them. A consumer
// looks its option up by one of these rather than by a bare literal, so that the registry
// entry and its reader cannot drift apart without the compiler noticing.
namespace option_name {

inline constexpr std::string_view auto_repair_enabled = "auto_repair_enabled";
inline constexpr std::string_view auto_repair_threshold_in_seconds = "auto_repair_threshold_in_seconds";
inline constexpr std::string_view repair_hints_batchlog_flush_discard_unreplayed_hints = "repair_hints_batchlog_flush_discard_unreplayed_hints";
inline constexpr std::string_view auto_scrub_period_seconds = "auto_scrub_period_seconds";
inline constexpr std::string_view repair_hints_batchlog_flush_timeout_in_seconds = "repair_hints_batchlog_flush_timeout_in_seconds";
inline constexpr std::string_view max_type_nesting = "max_type_nesting";
inline constexpr std::string_view lsa_background_reclaim_goal_in_mb = "lsa_background_reclaim_goal_in_mb";
inline constexpr std::string_view parquet_writer_memory_fraction = "parquet_writer_memory_fraction";
inline constexpr std::string_view tablet_repair_max_shards_percent = "tablet_repair_max_shards_percent";
inline constexpr std::string_view compaction_controller = "compaction_controller";
inline constexpr std::string_view compaction_rate_matching_controller_shadow_mode = "compaction_rate_matching_controller_shadow_mode";
inline constexpr std::string_view compaction_rate_matching_controller_rate_window_in_seconds = "compaction_rate_matching_controller_rate_window_in_seconds";
inline constexpr std::string_view compaction_rate_matching_controller_achieved_window_in_seconds = "compaction_rate_matching_controller_achieved_window_in_seconds";
inline constexpr std::string_view compaction_rate_matching_controller_responsiveness = "compaction_rate_matching_controller_responsiveness";
inline constexpr std::string_view compaction_rate_matching_controller_max_step = "compaction_rate_matching_controller_max_step";
inline constexpr std::string_view auto_repair_threshold_size_fraction = "auto_repair_threshold_size_fraction";
inline constexpr std::string_view auto_repair_threshold_min_size_in_bytes = "auto_repair_threshold_min_size_in_bytes";
inline constexpr std::string_view logstor_critical_disk_utilization_level = "logstor_critical_disk_utilization_level";
inline constexpr std::string_view logstor_critical_memory_utilization_level = "logstor_critical_memory_utilization_level";
inline constexpr std::string_view sstable_data_format = "sstable_data_format";
inline constexpr std::string_view parquet_row_group_size_in_kb = "parquet_row_group_size_in_kb";
inline constexpr std::string_view parquet_page_set_size_in_kb = "parquet_page_set_size_in_kb";
inline constexpr std::string_view parquet_min_page_size_in_kb = "parquet_min_page_size_in_kb";
inline constexpr std::string_view parquet_dictionary_page_size_limit_in_kb = "parquet_dictionary_page_size_limit_in_kb";
inline constexpr std::string_view parquet_max_streamed_row_group_size_in_kb = "parquet_max_streamed_row_group_size_in_kb";
inline constexpr std::string_view continuous_backup_enabled = "continuous_backup_enabled";
inline constexpr std::string_view continuous_backup_retention_seconds = "continuous_backup_retention_seconds";
inline constexpr std::string_view continuous_backup_location = "continuous_backup_location";
inline constexpr std::string_view continuous_backup_directory = "continuous_backup_directory";
inline constexpr std::string_view continuous_backup_sealing_seconds = "continuous_backup_sealing_seconds";
inline constexpr std::string_view continuous_backup_snapshot_interval_seconds = "continuous_backup_snapshot_interval_seconds";
inline constexpr std::string_view continuous_backup_max_pending_mb = "continuous_backup_max_pending_mb";

}

// Who owns the effective value.
//   native: cluster config is the only source; consumers read it through the manager.
//   db_config: the option is an existing db::config entry. Cluster config stores overrides
//   in front of it and db::cluster_config_db_config_bridge applies the effective value to
//   db::config; consumers keep reading db::config. The fallback when no scope stores an
//   override is the node's own pre-cluster db::config value, so the manager's typed
//   accessors must not be used for such an option (they report an internal error).
enum class option_kind : uint8_t {
    native,
    db_config,
};

// Inclusive bounds on the value of an integer option.
struct integer_range {
    int64_t min;
    int64_t max;
};

// The values a floating-point option accepts, as an interval: each bound may be inclusive,
// exclusive or absent, e.g.
//   floating_point_range::make({0}, {1})            [0, 1]
//   floating_point_range::make({0, false}, {1})     (0, 1]
//   floating_point_range::make_starting_with({0})   [0, +Inf], see below about the infinities
using floating_point_range = interval<double>;

// The bounds an option declares on its value, if any, of the kind that matches its type.
using value_range = std::variant<std::monostate, integer_range, floating_point_range>;

struct option {
    std::string_view name;
    std::string_view description;
    scope_set scopes;
    // The value a consumer gets when no scope stores an override. Its alternative also
    // defines the option's type. Read it through the to_* converters, not directly.
    // For a db_config option it only declares the type.
    config_value default_value;
    // Optional per-option custom parser.
    // When defined, it is used instead of the type-specific parser and validator.
    // The parser must return the declared type.
    //
    // If set, the custom_excpected_description will be used in validation errors.
    config_value (*custom_parser)(std::string_view) = nullptr;
    std::string_view custom_expected_description = "";
    // Optional, for a text option: the form canonicalize_value() stores for a value that
    // custom_parser accepted.
    seastar::sstring (*custom_canonicalizer)(std::string_view) = nullptr;
    option_kind kind = option_kind::native;
    // When set, validate_value() rejects a value outside this range. An integer option
    // declares an integer_range and a floating-point option a floating_point_range; no other
    // type can have one, and the default must fall within it. A db_config option bound to an
    // integral db::config entry narrower than int64_t must declare one that fits the entry's type.
    //
    // A floating-point option rejects NaN whether or not it declares a range, and accepts an
    // infinity unless its range excludes it (an absent bound doesn't): see
    // validate_floating_point().
    value_range valid_range = std::monostate{};

    constexpr const integer_range* valid_integer_range() const {
        return std::get_if<integer_range>(&valid_range);
    }
    constexpr const floating_point_range* valid_floating_point_range() const {
        return std::get_if<floating_point_range>(&valid_range);
    }
    // A schema statement can fail without the stored value, so DESCRIBE SCHEMA WITH INTERNALS
    // emits the option ahead of the schema and not with the config rows, which a restore may
    // apply late or skip.
    bool schema_prerequisite = false;
    // When set, the name of a feature declared in gms::feature_service that gates this option
    // in place of its own CLUSTER_CONFIG_<NAME> feature: for the options of a larger feature,
    // which are useful only together with it and are never backported alone. An option may
    // name a feature only if it ships in the same release, and in the same backport, as the
    // feature, so that every node that advertises the feature knows the option. An option
    // added later to a feature that has already shipped must leave this empty. The named
    // feature cannot be deprecated while an option names it.
    std::string_view feature = "";
    // Scylla sets this option by itself, for its own use. ALTER CLUSTER refuses it, as if it
    // isn't registered, and DESCRIBE doesn't show it, so it isn't copied to another cluster
    // with the rest of the schema.
    bool internal = false;

    constexpr value_type type() const {
        return static_cast<value_type>(default_value.index());
    }
};

// The registered options, in registration order. DESCRIBE SCHEMA describes the options stored
// at a scope in this order, one statement for each, and its output must be replayable. So if
// setting an option requires another one to be set, the other one must be registered first.
std::span<const option> options();
// The registered option called `name`, or nullptr. Whether the cluster supports it is the
// caller's check (is_supported()), not this function's.
const option* find(std::string_view name);
bool supports_scope(const option& opt, scope s);
// True for an option resolved per table (KEYSPACE and/or TABLE scope), false for one
// resolved per node (DATACENTER/RACK/NODE) or at CLUSTER scope only.
bool is_table_oriented(const option& opt);
// The cluster feature that says every node knows the option called `option_name`:
// CLUSTER_CONFIG_<NAME>. gms::feature_service advertises one for each registered option
// that doesn't name a declared feature in option::feature.
seastar::sstring feature_name(std::string_view option_name);
// Feature names of options removed from the registry. A feature once enabled on a cluster
// must stay supported, or a node without it cannot join, so these are advertised forever.
std::span<const std::string_view> retired_feature_names();
// True once every node has cluster config at all: the base feature that creates the
// config tables and the CQL surface.
bool enabled(const gms::feature_service& features);
// True once every node has cluster config and knows `opt`, i.e. the base feature and the
// option's feature (its own, or the one option::feature names) are both enabled.
bool is_supported(const option& opt, const gms::feature_service& features);

// Defaults of auto_repair_enabled and auto_repair_threshold_in_seconds. Also the defaults of the
// deprecated yaml options auto_repair_enabled_default and
// auto_repair_threshold_default_in_seconds in db/config.cc, which the tablet repair
// scheduler falls back to when no scope stores an override, so the two cannot drift apart.
constexpr bool auto_repair_enabled_default = false;
constexpr int64_t auto_repair_threshold_default_seconds = 24 * 3600;

// Returns nullopt on success. On failure, returns a human-readable reason.
std::optional<seastar::sstring> validate_value(const option& opt, std::string_view value);

// Converts a resolved value to the option's native type, applying the option's registered
// default when no scope stored an override (`value` is nullopt). Consumers should read an
// option through these rather than reaching for `default_value` directly, so that the stored
// text and the default are turned into a value in exactly one place and no call site can
// substitute a default of its own. Defaults take no part in scope resolution and are never
// written to a `configs` map: resolve_config() reports absence, and these fill it in.
//
// Each helper reports an internal error (utils::on_internal_error) when the option's type
// does not match, so a mismatched call is a programming error rather than a silent conversion.
// A present `value` is expected to have passed validate_value() (every override written
// through the CQL path has); text that fails to parse anyway - a row corrupted or written
// out-of-band - is logged and treated as absent, so a bad row degrades to the default
// instead of failing the read.
bool to_boolean(const option& opt, const std::optional<seastar::sstring>& value);
int64_t to_integer(const option& opt, const std::optional<seastar::sstring>& value);
double to_floating_point(const option& opt, const std::optional<seastar::sstring>& value);
seastar::sstring to_text(const option& opt, const std::optional<seastar::sstring>& value);

// Returns the canonical text to persist for a value that has already passed
// validate_value(). CQL literals are case-preserving but case-insensitive (the BOOLEAN
// token matches TRUE as readily as true), so the accepted spellings are folded to a single
// stored form here. Consumers can then compare the stored text without re-normalizing it.
seastar::sstring canonicalize_value(const option& opt, std::string_view value);

// Test-only hooks for injecting additional registry options at runtime, on every shard.
// Production code never calls these; they exist so tests can exercise scopes/types that no
// shipping option covers yet (e.g. node-oriented DATACENTER/RACK/NODE scopes). The injected
// option's `name` must have static storage duration (e.g. a string literal), since the
// registry stores it as a view. The option's feature is created and enabled on every shard,
// so the injected option counts as supported; for an option with option::feature, that
// enables the named feature. Clear the injected options when the test is
// done; the features stay, which is harmless.
seastar::future<> add_test_only_option_on_all_shards(seastar::sharded<gms::feature_service>& features, option opt);
seastar::future<> clear_test_only_options_on_all_shards();

}
