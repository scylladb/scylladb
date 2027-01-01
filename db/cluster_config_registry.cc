/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/cluster_config_registry.hh"
#include "db/cluster_config_cql_response_compression.hh"

#include <algorithm>
#include <array>
#include <cctype>
#include <cmath>
#include <limits>
#include <string>
#include <string_view>
#include <type_traits>
#include <variant>
#include <vector>

#include <fmt/format.h>

#include <seastar/core/sharded.hh>
#include <seastar/core/smp.hh>
#include <seastar/core/thread.hh>

#include "db/object_storage_endpoint_param.hh"
#include "db/pitr/pitr.hh"
#include "gms/feature_service.hh"
#include "replica/logstor/logstor_fwd.hh"
#include "types/types.hh"
#include "utils/chunked_string.hh"
#include "utils/log.hh"
#include "utils/logalloc.hh"
#include "utils/on_internal_error.hh"
#include "utils/overloaded_functor.hh"

namespace db::cluster_config_registry {

namespace {

logging::logger cluster_config_registry_logger("cluster_config_registry");

// option::type() is the index of the default's alternative, so the two must line up.
static_assert(std::is_same_v<std::variant_alternative_t<size_t(value_type::text), config_value>, std::string_view>);
static_assert(std::is_same_v<std::variant_alternative_t<size_t(value_type::integer), config_value>, int64_t>);
static_assert(std::is_same_v<std::variant_alternative_t<size_t(value_type::floating_point), config_value>, double>);
static_assert(std::is_same_v<std::variant_alternative_t<size_t(value_type::boolean), config_value>, bool>);
static_assert(std::variant_size_v<config_value> == 4);

// The two resolution domains. CLUSTER is the shared last step of both chains, so it belongs
// to both sets; an option that wants only part of a chain spells its scopes out.
constexpr scope_set table_oriented_scopes = scope_set::of<scope::cluster, scope::keyspace, scope::table>();
constexpr scope_set node_oriented_scopes = scope_set::of<scope::cluster, scope::datacenter, scope::rack, scope::node>();

// The scopes that place an option in one domain or the other, i.e. each set without CLUSTER.
constexpr scope_set table_only_scopes = scope_set::of<scope::keyspace, scope::table>();
constexpr scope_set node_only_scopes = scope_set::of<scope::datacenter, scope::rack, scope::node>();

// An option's scopes must belong to a single resolution domain: CLUSTER may combine with
// either, but KEYSPACE/TABLE must never be mixed with DATACENTER/RACK/NODE.
constexpr bool is_single_domain(scope_set scopes) {
    return !(scopes.intersects(table_only_scopes) && scopes.intersects(node_only_scopes));
}

// Defined below, with the other parsers and validators.
// Declared here so that the options below may take their address.
config_value parse_auto_scrub_period_seconds(std::string_view value);
config_value parse_compaction_controller(std::string_view value);
config_value parse_object_storage_endpoints(std::string_view value);
seastar::sstring canonicalize_object_storage_endpoints(std::string_view value);
config_value parse_sstable_data_format(std::string_view value);
config_value parse_continuous_backup_location(std::string_view value);
seastar::sstring canonicalize_continuous_backup_location(std::string_view value);

// The feature that gates all the options of point-in-time recovery (continuous_backup_*):
// gms::feature_service::point_in_time_recovery.
constexpr std::string_view point_in_time_recovery_feature = "POINT_IN_TIME_RECOVERY";

// The tablet repair scheduler reads auto_repair_enabled and auto_repair_threshold_in_seconds on demand.
// When no scope stores an override it falls back to the deprecated yaml options
// auto_repair_enabled_default and auto_repair_threshold_default_in_seconds instead of the
// registered default, until those options are removed.
constexpr std::array registry_options = {
    option{
        .name = option_name::auto_repair_enabled,
        .description = "Enable automatic repair for tablet-based tables",
        .scopes = table_oriented_scopes,
        .default_value = auto_repair_enabled_default,
    },
    option{
        .name = option_name::auto_repair_threshold_in_seconds,
        .description = "Time in seconds since the start of the last successful repair of a tablet after which it is eligible for automatic repair. A repair restricted to some hosts or datacenters does not count, and a tablet that was never repaired is eligible immediately. 0 disables time-based automatic repair",
        .scopes = table_oriented_scopes,
        .default_value = auto_repair_threshold_default_seconds,
        .valid_range = integer_range{.min = 0, .max = std::numeric_limits<int64_t>::max()},
    },
    option{
        .name = option_name::repair_hints_batchlog_flush_discard_unreplayed_hints,
        .description = "Discard the regular hints a repair gave up waiting for, so that the next repair does not wait for them again. This covers every hint on the node, for all tables and destinations; a write acknowledged at consistency level ANY that only hints hold is lost. View hints are never discarded",
        .scopes = scope_set::of<scope::cluster>(),
        .default_value = true,

    },
    option{
        .name = option_name::auto_scrub_period_seconds,
        .description = "If set to a positive value, every sstable which was written or validated more than this "
                "many seconds ago will be scheduled for automatic scrub. Set to 0 to disable automatic scrub",
        .scopes = table_oriented_scopes,
        .default_value = int64_t(0),
        .custom_parser = parse_auto_scrub_period_seconds,
        .custom_expected_description = "0 or an integer from 3600 to 4294967295",
    },
    // The tablet repair scheduler resolves it for each replica host of a candidate repair.
    option{
        .name = option_name::tablet_repair_max_shards_percent,
        .description = "The maximum number of tablet repairs a node takes part in at the same time, as the repair master or "
                "a follower, as a percentage of the node's shard count. At least one tablet repair per node is allowed. "
                "100 means no per-node limit: each shard can take part in one tablet repair",
        .scopes = node_oriented_scopes,
        .default_value = int64_t(100),
        .valid_range = integer_range{.min = 1, .max = 100},
    },
    // Migrated from the db::config option of the same name. The tablet load balancer reads
    // it on the group0 leader and applies it to the whole cluster, so only the CLUSTER scope
    // makes sense. The range matches the unsigned entry; 0 would scale every table's tablet
    // count down to nothing.
    option{
        .name = "tablets_per_shard_goal",
        .description = "The goal for the maximum number of tablet replicas per shard that the tablet load balancer tries to keep",
        .scopes = scope_set::of<scope::cluster>(),
        .default_value = int64_t(100),
        .kind = option_kind::db_config,
        .valid_range = integer_range{.min = 1, .max = std::numeric_limits<uint32_t>::max()},
    },
    // Selects the controller of the shares of regular compaction, for the whole cluster.
    option{
        .name = option_name::compaction_controller,
        .description = "Which controller sets the shares of regular compaction: 'backlog_proportional' sets them from the compaction backlog, "
                "'rate_matching' so that compaction keeps up with the work ingestion creates",
        .scopes = scope_set::of<scope::cluster>(),
        .default_value = std::string_view("backlog_proportional"),
        .custom_parser = parse_compaction_controller,
        .custom_expected_description = "'backlog_proportional' or 'rate_matching'",
    },
    // For testing the rate-matching compaction controller against the current one.
    option{
        .name = option_name::compaction_rate_matching_controller_shadow_mode,
        .description = "While the backlog_proportional controller sets the shares of regular compaction, also run the rate_matching "
                "controller, without setting them, and log the shares it would set and what led to them. For testing the "
                "rate_matching controller only",
        .scopes = scope_set::of<scope::cluster>(),
        .default_value = false,
    },
    // Tune the rate-matching compaction controller. The windows apply to the compaction
    // groups created after they change.
    option{
        .name = option_name::compaction_rate_matching_controller_rate_window_in_seconds,
        .description = "The window, in seconds, over which the rate-matching compaction controller averages the flushes and "
                "compactions its target is based on. A longer window smooths out bursts of flushes, but follows a change in the "
                "workload more slowly",
        .scopes = scope_set::of<scope::cluster>(),
        .default_value = int64_t(1800),
        .valid_range = integer_range{.min = 60, .max = std::numeric_limits<uint32_t>::max()},
    },
    option{
        .name = option_name::compaction_rate_matching_controller_achieved_window_in_seconds,
        .description = "The window, in seconds, over which the rate-matching compaction controller averages the rate regular "
                "compaction runs at, which it compares with its target",
        .scopes = scope_set::of<scope::cluster>(),
        .default_value = int64_t(300),
        .valid_range = integer_range{.min = 60, .max = std::numeric_limits<uint32_t>::max()},
    },
    option{
        .name = option_name::compaction_rate_matching_controller_responsiveness,
        .description = "How strongly each update of the rate-matching compaction controller moves the shares of regular "
                "compaction toward its target: it scales them by (target rate / achieved rate)^responsiveness. Lower values "
                "move the shares more gradually",
        .scopes = scope_set::of<scope::cluster>(),
        .default_value = 0.3,
        .valid_range = floating_point_range::make({0, false}, {1}),
    },
    option{
        .name = option_name::compaction_rate_matching_controller_max_step,
        .description = "The most the rate-matching compaction controller can change the shares of regular compaction by in one update, "
                "as a factor, either way",
        .scopes = scope_set::of<scope::cluster>(),
        .default_value = 2.0,
        .valid_range = floating_point_range::make({1, false}, {std::numeric_limits<double>::max()}),
    },
    // Migrated from the db::config option of the same name. The value is the whole endpoint
    // list as one line of JSON, and an override replaces the node's own list: entries are not
    // merged with scylla.yaml. CLUSTER scope only, until the node-oriented scopes ship.
    option{
        .name = "object_storage_endpoints",
        .description = "The object storage endpoints the node can use, as a JSON list of the entries that scylla.yaml takes. Replaces the list from scylla.yaml",
        .scopes = scope_set::of<scope::cluster>(),
        .default_value = std::string_view("[]"),
        .custom_parser = parse_object_storage_endpoints,
        .custom_expected_description = "a JSON list of object storage endpoints",
        .custom_canonicalizer = canonicalize_object_storage_endpoints,
        .kind = option_kind::db_config,
        // CREATE KEYSPACE with storage options is rejected for an endpoint that is not in the list.
        .schema_prerequisite = true,
    },
    option{
        .name = option_name::repair_hints_batchlog_flush_timeout_in_seconds,
        .description = "How long the hints and batchlog flush that precedes a repair of a table whose tombstone_gc is set to repair mode waits for each node to flush its hints and replay its batchlog before giving up. Raise it when nodes accumulate hints faster than they can replay them within the default, for example after a node stayed down for a long time",
        .scopes = scope_set::of<scope::cluster>(),
        .default_value = int64_t(300),
        // The replica adds it to a clock. Ten years is as good as never and far from the
        // overflow.
        .valid_range = integer_range{.min = 1, .max = 10 * 365 * 24 * 3600},
    },
    option{
        .name = option_name::max_type_nesting,
        .description = "Maximum nesting depth of a type in a client statement",
        .scopes = scope_set::of<scope::cluster>(),
        .default_value = int64_t{32},
        // 0 would reject every collection, tuple, vector and user type.
        .valid_range = integer_range{.min = 1, .max = std::numeric_limits<unsigned>::max()},
    },
    option{
        .name = option_name::lsa_background_reclaim_goal_in_mb,
        .description = "Amount of free memory per shard, in MiB, which the background reclaimer tries to maintain. 0 disables background reclaiming",
        .scopes = node_oriented_scopes,
        .default_value = int64_t(logalloc::default_background_reclaim_goal >> 20),
        .valid_range = integer_range{.min = 0, .max = std::numeric_limits<int64_t>::max()},
    },
    option{
        .name = option_name::auto_repair_threshold_size_fraction,
        .description = "Trigger automatic repair for a tablet once the average unrepaired size of its "
                       "replicas reaches this fraction of their average SSTable size. 0 disables the "
                       "size-based trigger, leaving only the time-based one",
        .scopes = table_oriented_scopes,
        .default_value = 0.1,
        // The trigger compares this against the ratio of a tablet's unrepaired data to its
        // total, which cannot exceed 1. A larger threshold would be stored and then never
        // fire, and a table that also sets auto_repair_threshold_in_seconds to 0 would be left
        // never repaired at all, with nothing to say why.
        .valid_range = floating_point_range::make({0}, {1}),
    },
    option{
        .name = option_name::auto_repair_threshold_min_size_in_bytes,
        .description = "Floor for the size-based automatic repair trigger: a tablet is not repaired on "
                       "the size threshold until the average unrepaired size of its replicas reaches "
                       "this many bytes, even if its unrepaired fraction has reached "
                       "auto_repair_threshold_size_fraction",
        .scopes = table_oriented_scopes,
        .default_value = int64_t(10 * 1024 * 1024),
        .valid_range = integer_range{.min = 0, .max = std::numeric_limits<int64_t>::max()},
    },
    option{
        .name = option_name::cql_response_compression_threshold_in_bytes,
        .description = "CQL responses with a body smaller than this are sent uncompressed, even on connections that negotiated compression; compressing small bodies costs CPU and saves few or no bytes. CQL response bodies under 32 bytes grow under lz4, so the minimum, 32, compresses every response large enough to shrink",
        .scopes = scope_set::of<scope::cluster>(),
        .default_value = int64_t(64),
        .valid_range = integer_range{.min = 32, .max = 1024 * 1024},
    },
    // The two logstor levels are settings of a node, so that a datacenter, a rack or a node with other
    // hardware can have a level of its own.
    option{
        .name = option_name::logstor_critical_disk_utilization_level,
        .description = "The fraction of a shard's usable logstor disk space above which the shard rejects writes that add live data to logstor "
                "tables. Deletes, and overwrites that do not grow the record, are still accepted. 1 disables the check",
        .scopes = node_oriented_scopes,
        .default_value = replica::logstor::default_critical_disk_utilization_level,
        .valid_range = floating_point_range::make({0, false}, {1}),
    },
    option{
        .name = option_name::logstor_critical_memory_utilization_level,
        .description = "The fraction of a shard's memory that logstor, mostly its index, can use before the shard rejects writes that add keys to "
                "logstor tables. Deletes and overwrites of existing keys are still accepted. 1 disables the check",
        .scopes = node_oriented_scopes,
        .default_value = replica::logstor::default_critical_memory_utilization_level,
        .valid_range = floating_point_range::make({0, false}, {1}),
    },
    // A callback sets it in the sstables managers of each shard. A writer of a Parquet Data
    // file reads the budget at each page set boundary.
    option{
        .name = option_name::parquet_writer_memory_fraction,
        .description = "The fraction of a shard's memory that the writers of sstables whose Data file is a Parquet file share "
                "for their row group buffers. Each writer's row group target is this budget divided by the number of such "
                "writers on the shard, capped above by the row group size of the writer's table and below by its page set size. "
                "Nothing waits for the budget. 0 makes every row group one page set long",
        .scopes = node_oriented_scopes,
        .default_value = 0.05,
        .valid_range = floating_point_range::make({0}, {1}),
    },
    // sstables_manager::choose_sstable_version() reads it on demand for every new sstable.
    // Its feature also gates the Parquet format: see that function.
    option{
        .name = option_name::sstable_data_format,
        .description = "The format of the Data file of new sstables of a table: 'native' or 'parquet'. "
                "It affects only sstables written after the change. System tables and compact storage tables ignore it",
        .scopes = table_oriented_scopes,
        .default_value = std::string_view("native"),
        .custom_parser = parse_sstable_data_format,
        .custom_expected_description = "'native' or 'parquet'",
    },
    // The tunables of the Parquet writer. sstables_manager::resolve_parquet_writer_tunables()
    // reads them for every new sstable with a Parquet Data file. The upper bounds are the
    // largest sizes that the writer accepts (see parquet::writer_config). The row group and
    // page set sizes are at least 1 KiB: with 0, every row would be a row group, and the
    // writer keeps the footer records of every row group until the file ends.
    option{
        .name = option_name::parquet_row_group_size_in_kb,
        .description = "The largest row group of a new sstable of a table whose Data file is a Parquet file, in KiB of buffered data. "
                "The writer buffers a whole row group in memory, so the memory budget of the writers may make row groups smaller "
                "(see parquet_writer_memory_fraction). It affects only sstables written after the change",
        .scopes = table_oriented_scopes,
        .default_value = int64_t(1024),
        .valid_range = integer_range{.min = 1, .max = 1024 * 1024},
    },
    option{
        .name = option_name::parquet_page_set_size_in_kb,
        .description = "The size of a page set of a new sstable of a table whose Data file is a Parquet file, in KiB of raw data. "
                "A page set is the group of pages of all columns that cover the same rows. "
                "It bounds the work of a point read, and the row index has an entry at each page set boundary inside a partition. "
                "It affects only sstables written after the change",
        .scopes = table_oriented_scopes,
        .default_value = int64_t(128),
        .valid_range = integer_range{.min = 1, .max = 1024},
    },
    option{
        .name = option_name::parquet_min_page_size_in_kb,
        .description = "The smallest page of a column of a new sstable of a table whose Data file is a Parquet file, in KiB. "
                "A column skips a page set boundary while its pending page is smaller than this. "
                "It affects only sstables written after the change",
        .scopes = table_oriented_scopes,
        .default_value = int64_t(8),
        .valid_range = integer_range{.min = 0, .max = 1024},
    },
    option{
        .name = option_name::parquet_dictionary_page_size_limit_in_kb,
        .description = "The size limit of a dictionary page of a new sstable of a table whose Data file is a Parquet file, in KiB. "
                "A column chunk whose dictionary would grow beyond it uses another encoding. 0 disables dictionaries. "
                "It affects only sstables written after the change",
        .scopes = table_oriented_scopes,
        .default_value = int64_t(4),
        .valid_range = integer_range{.min = 0, .max = 1024},
    },
    // The sstable reader reads it for every sequential read of an sstable with a Parquet Data
    // file, through sstables_manager::parquet_max_streamed_row_group_size().
    option{
        .name = option_name::parquet_max_streamed_row_group_size_in_kb,
        .description = "The largest row group of a Parquet Data file that compaction, repair, streaming, view building, and scrub "
                "read whole, through one input stream, in KiB of the file: the pages, the dictionary pages, and the OffsetIndexes "
                "of the row group. They read larger row groups page by page. Such a read holds two or three whole row groups, "
                "so a larger value takes more memory for each sstable that a compaction reads. "
                "0 makes them read every row group page by page, which takes less memory and more read requests. "
                "It affects only reads that start after the change",
        .scopes = table_oriented_scopes,
        .default_value = int64_t(2048),
        .valid_range = integer_range{.min = 0, .max = 1024 * 1024},
    },
    // Point-in-time recovery (continuous backup), see docs/dev/point-in-time-recovery.md.
    // Setting continuous_backup_enabled to true at TABLE scope is refused for a table that
    // can't have it; at KEYSPACE or CLUSTER scope such tables are skipped.
    // Needs an entry of object_storage_endpoints, and continuous_backup_enabled needs it, so
    // it is registered between them (see options()).
    option{
        .name = option_name::continuous_backup_location,
        .description = "Where continuous backups are stored, as a JSON object: {\"endpoint\": <the name of an entry of "
                "object_storage_endpoints>, \"bucket\": <bucket>, \"prefix\": <optional key prefix>}",
        .scopes = scope_set::of<scope::cluster>(),
        .default_value = std::string_view(""),
        .custom_parser = parse_continuous_backup_location,
        .custom_expected_description = "a JSON object with the members endpoint, bucket and, optionally, prefix",
        .custom_canonicalizer = canonicalize_continuous_backup_location,
        .feature = point_in_time_recovery_feature,
    },
    // Set when continuous_backup_location is set for the first time. See db::pitr::location.
    option{
        .name = option_name::continuous_backup_directory,
        .description = "The directory of this cluster in continuous_backup_location",
        .scopes = scope_set::of<scope::cluster>(),
        .default_value = std::string_view(""),
        .feature = point_in_time_recovery_feature,
        .internal = true,
    },
    option{
        .name = option_name::continuous_backup_enabled,
        .description = "Back up every write of the table continuously, so that it can be restored to any point in time "
                "within continuous_backup_retention_seconds. Needs continuous_backup_location",
        .scopes = table_oriented_scopes,
        .default_value = false,
        .feature = point_in_time_recovery_feature,
    },
    option{
        .name = option_name::continuous_backup_retention_seconds,
        .description = "How far back, in seconds, a table with continuous_backup_enabled can be restored. "
                "The value of a keyspace or a table can't be higher than the cluster's, because all the tables share the same archived commitlog",
        .scopes = table_oriented_scopes,
        .default_value = int64_t(35 * 24 * 3600),
        // Ten years is as good as forever, and far from any overflow when added to a clock.
        .valid_range = integer_range{.min = 1, .max = 10 * 365 * 24 * 3600},
        .feature = point_in_time_recovery_feature,
    },
    option{
        .name = option_name::continuous_backup_sealing_seconds,
        .description = "How often, in seconds, each node uploads the new writes of the tables with continuous_backup_enabled. "
                "A table can't be restored to a more recent time than the last upload. Each upload is a paid request to the object "
                "storage, so a shorter interval costs more. The last changes of the schemas of these tables are also saved there this often",
        .scopes = scope_set::of<scope::cluster>(),
        .default_value = int64_t(120),
        .valid_range = integer_range{.min = 5, .max = 3600},
        .feature = point_in_time_recovery_feature,
    },
    option{
        .name = option_name::continuous_backup_snapshot_interval_seconds,
        .description = "How often, in seconds, a snapshot is taken of the tables with continuous_backup_enabled, and uploaded. A restore starts "
                "from a snapshot, and then writes again what was written after it. So with a longer interval restores take longer, but "
                "continuous backup may need less storage. It doesn't change the times that a table can be restored to",
        .scopes = scope_set::of<scope::cluster>(),
        .default_value = int64_t(30 * 60),
        .valid_range = integer_range{.min = 60, .max = 7 * 24 * 3600},
        .feature = point_in_time_recovery_feature,
    },
    option{
        .name = option_name::continuous_backup_max_pending_mb,
        .description = "How much disk space, in MB, each node may use for old commitlog files that wait to be uploaded, for example "
                "because the object storage is unreachable. It is divided equally between the node's shards. When a shard's part "
                "is full, its writes stop as soon as its commitlog is full too. "
                "0 means a tenth of the disk",
        .scopes = scope_set::of<scope::cluster>(),
        .default_value = int64_t(0),
        .valid_range = integer_range{.min = 0, .max = int64_t(1) << 40},
        .feature = point_in_time_recovery_feature,
    },
};

constexpr bool all_registry_options_are_single_domain() {
    for (const auto& opt : registry_options) {
        if (!is_single_domain(opt.scopes)) {
            return false;
        }
    }
    return true;
}

static_assert(all_registry_options_are_single_domain(),
        "A cluster config option must not mix table-oriented (KEYSPACE/TABLE) and "
        "node-oriented (DATACENTER/RACK/NODE) scopes");

// The feature names of options removed from the registry; see retired_feature_names(). An
// option gated by a declared feature (option::feature) adds nothing here: its feature stays
// declared in gms::feature_service.
constexpr std::array<std::string_view, 0> retired_option_features = {};

// The order of the floating-point numbers, for the interval a floating_point_range is. It is
// total only without NaN, which in_range() therefore excludes before comparing.
constexpr std::strong_ordering compare_floating_point(double a, double b) {
    return a < b ? std::strong_ordering::less : a > b ? std::strong_ordering::greater : std::strong_ordering::equal;
}

// Whether a floating-point option with this range accepts `value`. NaN is in no range.
constexpr bool in_range(const floating_point_range& range, double value) {
    return !std::isnan(value) && range.contains(value, compare_floating_point);
}

// A valid_range must be of the kind that matches the option's type, and the default the
// option falls back to must itself be a value validate_value() would accept, which a NaN
// default never is. An option's type is the alternative
// its default holds, so get_if() returning null means the range is not of the option's type.
constexpr bool has_consistent_range(const option& opt) {
    return std::visit(overloaded_functor{
        [] (std::monostate) {
            return true;
        },
        [&] (const integer_range& range) {
            const auto* def = std::get_if<int64_t>(&opt.default_value);
            return def && range.min <= *def && *def <= range.max;
        },
        [&] (const floating_point_range& range) {
            const auto* def = std::get_if<double>(&opt.default_value);
            return def && in_range(range, *def);
        },
    }, opt.valid_range);
}

constexpr bool all_registry_options_have_consistent_ranges() {
    for (const auto& opt : registry_options) {
        if (!has_consistent_range(opt)) {
            return false;
        }
    }
    return true;
}

static_assert(all_registry_options_have_consistent_ranges(),
        "A cluster config option's valid_range must match the option's type and contain its default");

// Empty in production. When a test injects options via add_test_only_option(), this holds
// registry_options followed by the injected ones, and options()/find() consult it instead of
// registry_options. Per-shard state, mirroring how the registry is otherwise stateless.
//
// find() hands out pointers into this vector, so it must never reallocate while those
// pointers are live. Capacity is therefore reserved once, up front, and add_test_only_option()
// refuses to grow past it rather than silently invalidating outstanding pointers.
thread_local std::vector<option> g_options_with_test_overrides;

constexpr size_t max_test_only_options = 16;


// The validators and the to_* converters must agree on what parses, so both go through these:
// validate_value() rejects what they reject, and the converters accept exactly what a stored
// override could have been validated as.
//
// Values delegate to the CQL type system (abstract_type::from_string) - bigint, double and
// boolean - so a cluster-config value accepts exactly what the corresponding CQL column
// type accepts and there is a single definition of what parses.
//
// Parse `value` with a CQL type. Throws marshal_exception, with the CQL type's own reason,
// when the value does not parse. The empty string is rejected up front: from_string("")
// means a null (or false) value in the CQL type system, but an empty override is never a
// valid stored form here - removing an override is spelled `= NULL` and never reaches
// value validation.
data_value parse_with_cql_type(const data_type& type, std::string_view value) {
    if (value.empty()) {
        throw marshal_exception("empty value");
    }
    return type->deserialize(type->from_string(value));
}

int64_t parse_integer(std::string_view value) {
    return value_cast<int64_t>(parse_with_cql_type(long_type, value));
}

double parse_floating_point(std::string_view value) {
    return value_cast<double>(parse_with_cql_type(double_type, value));
}

// The CQL BOOLEAN token is case-insensitive but case-preserving (Cql.g: `T R U E | F A L S E`),
// so `WITH opt = TRUE` reaches us as "TRUE". boolean_type accepts any spelling;
// canonicalize_value() folds it to the stored form.
bool parse_boolean(std::string_view value) {
    return value_cast<bool>(parse_with_cql_type(boolean_type, value));
}

// Runs a parser on behalf of validate_value(): nullopt when the value parses, otherwise the
// expected form together with the parser's own reason.
template <typename T>
std::optional<seastar::sstring> validate_with(T (*parse)(std::string_view), std::string_view expected, std::string_view value) {
    try {
        parse(value);
        return std::nullopt;
    } catch (const marshal_exception& e) {
        return fmt::format("expected {}, got '{}': {}", expected, value, e.what());
    }
}

std::optional<seastar::sstring> validate_integer(const option& opt, std::string_view value) {
    if (auto error = validate_with(parse_integer, "64-bit integer", value)) {
        return error;
    }
    if (const auto* range = opt.valid_integer_range()) {
        const auto v = parse_integer(value);
        if (v < range->min || v > range->max) {
            return fmt::format("expected an integer between {} and {}, got {}", range->min, range->max, v);
        }
    }
    return std::nullopt;
}

// NaN parses as a CQL double but is rejected for every option, ranged or not: it is not a
// setting a consumer can act on. It compares false against everything, so it would pass a
// range test written as "below min or above max", and then make every comparison the consumer
// writes false as well, leaving a threshold that looks set and never fires.
//
// The infinities compare normally, so they are the range's business like any other value: an
// option without a range accepts them, and a ranged one accepts an infinity only if a bound
// is that infinity or is absent. An option that wants any non-negative number including +Inf
// declares make_starting_with({0}); one that wants it unbounded but finite declares
// make({0}, {numeric_limits<double>::max()}).
std::optional<seastar::sstring> validate_floating_point(const option& opt, std::string_view value) {
    if (auto error = validate_with(parse_floating_point, "floating-point number", value)) {
        return error;
    }
    const auto v = parse_floating_point(value);
    if (std::isnan(v)) {
        return fmt::format("expected a number, got '{}'", value);
    }
    if (const auto* range = opt.valid_floating_point_range()) {
        if (!in_range(*range, v)) {
            return fmt::format("expected a number in the range {}, got '{}'", *range, value);
        }
    }
    return std::nullopt;
}

std::optional<seastar::sstring> validate_boolean(std::string_view value) {
    return validate_with(parse_boolean, "'true' or 'false'", value);
}

// Not expressed as a valid_range: the option accepts 0, which disables it, or a period of at
// least an hour, and a value plus an interval is not the one inclusive interval a range holds.
config_value parse_auto_scrub_period_seconds(std::string_view value) {
    constexpr int64_t min_auto_scrub_period_seconds = 3600;
    constexpr int64_t max_auto_scrub_period_seconds = std::numeric_limits<uint32_t>::max();

    auto parsed = parse_integer(value);
    if (parsed != 0 && (parsed < min_auto_scrub_period_seconds || parsed > max_auto_scrub_period_seconds)) {
        throw marshal_exception("expected 0 or an integer between 3600 and 4294967295");
    }
    return parsed;
}

config_value parse_compaction_controller(std::string_view value) {
    if (value != "backlog_proportional" && value != "rate_matching") {
        throw marshal_exception("expected 'backlog_proportional' or 'rate_matching'");
    }
    return value;
}

config_value parse_sstable_data_format(std::string_view value) {
    if (value != "native" && value != "parquet") {
        throw marshal_exception("unknown sstable data format");
    }
    return value;
}

static std::optional<seastar::sstring> validate_with_custom_parser(const option& opt, std::string_view value) {
    return validate_with(opt.custom_parser, opt.custom_expected_description, value);
}

// Nothing above the registry bounds a text value (it is a map cell in a schema table), and it
// is echoed by DESCRIBE, so cap it here.
constexpr size_t max_text_value_length = 4096;

// A text value is otherwise unconstrained, but it has to survive being echoed back as CQL.
// DESCRIBE renders every effective value both as a property right-hand side and inside a
// `-- ...` provenance comment, and a described CDC log or paxos table wraps the whole
// statement in a `/* ... */` block. A newline would end the line comment and turn the rest
// of the value into CQL; a `*/` would end the block comment. Neither can be escaped inside
// a CQL string literal, so they are rejected at the door instead - the alternative is a
// dump that silently stops being replayable.
std::optional<seastar::sstring> validate_text(std::string_view value) {
    if (value.size() > max_text_value_length) {
        return fmt::format("must not exceed {} bytes", max_text_value_length);
    }
    if (value.find('\n') != std::string_view::npos || value.find('\r') != std::string_view::npos) {
        return seastar::sstring("must not contain a line break");
    }
    if (value.find("*/") != std::string_view::npos) {
        return seastar::sstring("must not contain '*/'");
    }
    return std::nullopt;
}

// A custom parser replaces validate_text(), so the limits a text value has to keep are
// checked here as well, on the canonical text: that is what is stored and what DESCRIBE echoes.
config_value parse_object_storage_endpoints(std::string_view value) {
    try {
        if (auto error = validate_text(db::object_storage_endpoint_param::canonical_list_json(value))) {
            throw marshal_exception(*error);
        }
        db::object_storage_endpoint_param::parse_list(value);
    } catch (const std::invalid_argument& e) {
        throw marshal_exception(e.what());
    }
    return value;
}

seastar::sstring canonicalize_object_storage_endpoints(std::string_view value) {
    return seastar::sstring(db::object_storage_endpoint_param::canonical_list_json(value));
}

config_value parse_continuous_backup_location(std::string_view value) {
    try {
        if (auto error = validate_text(db::pitr::canonical_location_json(value))) {
            throw marshal_exception(*error);
        }
    } catch (const std::invalid_argument& e) {
        throw marshal_exception(e.what());
    }
    return value;
}

seastar::sstring canonicalize_continuous_backup_location(std::string_view value) {
    return seastar::sstring(db::pitr::canonical_location_json(value));
}

template <typename T>
static T custom_parse_as(const option& opt, std::string_view value) {
    auto parsed = opt.custom_parser(value);
    try {
        return std::get<T>(parsed);
    } catch (const std::bad_variant_access&) {
        utils::on_internal_error(fmt::format(
                   "cluster config '{}' has a custom parser returning a type other than the one it declares",
                   opt.name));
    }
}

// Shared implementation of the typed to_*() accessors: checks that the option was registered
// with the type the accessor reads, applies the registered default when no override is stored,
// and degrades an unparsable stored value (a row corrupted or written out-of-band) to the
// default with a warning. One definition, so the per-type accessors cannot drift apart in how
// they report a mismatched call or a bad row.
template <typename T>
T to_native(const option& opt, value_type expected_type, std::string_view type_name,
        const std::optional<seastar::sstring>& value,
        T (*parse)(std::string_view)) {
    if (opt.type() != expected_type) {
        utils::on_internal_error(fmt::format(
                "cluster config '{}' read through the {} accessor but registered with a different type",
                opt.name, type_name));
    }
    if (!value) {
        return std::get<T>(opt.default_value);
    }
    try {
        if (opt.custom_parser) {
            return custom_parse_as<T>(opt, *value);
        }
        return parse(*value);
    } catch (const marshal_exception& e) {
        cluster_config_registry_logger.warn(
                "Ignoring unparsable stored value '{}' for {} config '{}', using default: {}",
                *value, type_name, opt.name, e.what());
        return std::get<T>(opt.default_value);
    }
}

}

std::span<const option> options() {
    if (!g_options_with_test_overrides.empty()) {
        return g_options_with_test_overrides;
    }
    return registry_options;
}

const option* find(std::string_view name) {
    for (const auto& opt : options()) {
        if (opt.name == name) {
            return &opt;
        }
    }
    return nullptr;
}

bool supports_scope(const option& opt, scope s) {
    return opt.scopes.contains(s);
}

bool is_table_oriented(const option& opt) {
    return opt.scopes.intersects(table_only_scopes);
}

seastar::sstring feature_name(std::string_view option_name) {
    static constexpr std::string_view prefix = "CLUSTER_CONFIG_";
    seastar::sstring name(seastar::sstring::initialized_later(), prefix.size() + option_name.size());
    const auto out = std::ranges::copy(prefix, name.begin()).out;
    std::ranges::transform(option_name, out, [] (const unsigned char c) { return static_cast<char>(std::toupper(c)); });
    return name;
}

std::span<const std::string_view> retired_feature_names() {
    return retired_option_features;
}

bool enabled(const gms::feature_service& features) {
    return features.cluster_config;
}

bool is_supported(const option& opt, const gms::feature_service& features) {
    if (!enabled(features)) {
        return false;
    }
    const auto* feature = features.cluster_config_option_feature(opt.name);
    return feature && *feature;
}

std::optional<seastar::sstring> validate_value(const option& opt, std::string_view value) {
    if (opt.custom_parser) {
        return validate_with_custom_parser(opt, value);
    }

    switch (opt.type()) {
    case value_type::text:
        return validate_text(value);
    case value_type::integer:
        return validate_integer(opt, value);
    case value_type::floating_point:
        return validate_floating_point(opt, value);
    case value_type::boolean:
        return validate_boolean(value);
    }

    __builtin_unreachable();
}

bool to_boolean(const option& opt, const std::optional<seastar::sstring>& value) {
    return to_native<bool>(opt, value_type::boolean, "boolean", value, parse_boolean);
}

int64_t to_integer(const option& opt, const std::optional<seastar::sstring>& value) {
    return to_native<int64_t>(opt, value_type::integer, "integer", value, parse_integer);
}

double to_floating_point(const option& opt, const std::optional<seastar::sstring>& value) {
    return to_native<double>(opt, value_type::floating_point, "floating-point", value, parse_floating_point);
}

seastar::sstring to_text(const option& opt, const std::optional<seastar::sstring>& value) {
    // Not routed through to_native(): any text parses, so there is no failure path, and the
    // default is held as std::string_view rather than the returned sstring.
    if (opt.type() != value_type::text) {
        utils::on_internal_error(fmt::format(
                "cluster config '{}' read through the text accessor but registered with a different type",
                opt.name));
    }
    return value ? *value : seastar::sstring(std::get<std::string_view>(opt.default_value));
}

seastar::sstring canonicalize_value(const option& opt, std::string_view value) {
    switch (opt.type()) {
    case value_type::text:
        return opt.custom_canonicalizer ? opt.custom_canonicalizer(value) : seastar::sstring(value);
    case value_type::integer:
    case value_type::floating_point:
        return seastar::sstring(value);
    case value_type::boolean:
        // Only reached after validate_value() accepted the input, so the parse cannot fail.
        try {
            bool parsed;
            if (opt.custom_parser) {
                parsed = custom_parse_as<bool>(opt, value);
            } else {
                parsed = parse_boolean(value);
            }
            return parsed ? "true" : "false";
        } catch (const marshal_exception& e) {
            utils::on_internal_error(fmt::format(
                    "canonicalize_value() called for boolean config '{}' with a value that did not pass validation: '{}': {}",
                    opt.name, value, e.what()));
        }
    }

    __builtin_unreachable();
}

namespace {

// Per-shard half of add_test_only_option_on_all_shards().
void add_test_only_option(option opt) {
    // Same invariant registry_options is static_asserted against. An injected option that
    // mixed the two domains would resolve through a precedence chain that does not exist,
    // so reject it here rather than let a test build a nonsensical registry.
    if (!is_single_domain(opt.scopes)) {
        utils::on_internal_error(fmt::format(
                "test-only cluster config option '{}' mixes table-oriented and node-oriented scopes", opt.name));
    }
    if (!has_consistent_range(opt)) {
        utils::on_internal_error(fmt::format(
                "test-only cluster config option '{}' has a valid_range that does not fit its type or default", opt.name));
    }
    if (g_options_with_test_overrides.empty()) {
        g_options_with_test_overrides.reserve(registry_options.size() + max_test_only_options);
        g_options_with_test_overrides.assign(registry_options.begin(), registry_options.end());
    }
    // Growing would reallocate and dangle every pointer previously returned by find().
    if (g_options_with_test_overrides.size() >= g_options_with_test_overrides.capacity()) {
        utils::on_internal_error(fmt::format(
                "too many test-only cluster config options (max {}); growing would dangle pointers handed out by find()",
                max_test_only_options));
    }
    g_options_with_test_overrides.push_back(opt);
}

}

seastar::future<> add_test_only_option_on_all_shards(seastar::sharded<gms::feature_service>& features, option opt) {
    return features.invoke_on_all([opt] (gms::feature_service& fs) {
        add_test_only_option(opt);
        // feature::enable() runs the feature's listeners, which expect a seastar thread.
        return seastar::async([&fs, opt] {
            fs.add_cluster_config_option_feature(opt).enable();
        });
    });
}

seastar::future<> clear_test_only_options_on_all_shards() {
    return seastar::smp::invoke_on_all([] {
        // Frees the buffer, so any pointer from a previous find() is invalid past this point.
        // Tests must not cache option pointers across a clear.
        g_options_with_test_overrides.clear();
        g_options_with_test_overrides.shrink_to_fit();
    });
}

}
