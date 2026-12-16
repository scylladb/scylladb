/*
 * Modified by ScyllaDB
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

#pragma once

#include <cstdint>
#include <optional>
#include <unordered_map>
#include <utility>
#include <vector>
#include "db/view/view_build_status.hh"
#include "gms/inet_address.hh"
#include "gms/generation-number.hh"
#include "gms/loaded_endpoint_state.hh"
#include "schema/schema_fwd.hh"
#include "utils/UUID.hh"
#include "query/query-result-set.hh"
#include "db_clock.hh"
#include "mutation_query.hh"
#include "system_keyspace_view_types.hh"
#include <seastar/core/gate.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/sharded.hh>
#include <seastar/util/noncopyable_function.hh>
#include "cdc/generation_id.hh"
#include "locator/host_id.hh"
#include "virtual_tables.hh"
#include "auth_version.hh"
#include "db/view/view_building_state.hh"
#include "service/topology_state_machine_fwd.hh"
#include "utils/chunked_vector.hh"
#include "alternator/export_types.hh"

class canonical_mutation;

namespace netw {
    class shared_dict;
};

namespace sstables {
    struct entry_descriptor;
    class generation_type;
    enum class sstable_state;
}

namespace service {

class storage_service;
class raft_group_registry;
struct topology;
struct topology_features;

namespace paxos {
    class paxos_state;
    class proposal;
} // namespace service::paxos

struct topology_request_state;

class group0_guard;

class raft_group0_client;
}

namespace netw {
    class messaging_service;
}

namespace cql3 {
    class query_processor;
    class untyped_result_set;
}

namespace gms {
    class inet_address;
    class feature;
    class feature_service;
}

namespace locator {
    class effective_replication_map_factory;
    class endpoint_dc_rack;
} // namespace locator

namespace gms {
    class gossiper;
}

namespace cdc {
    class stream_id;
    class streams_version;
    class topology_description;
    struct cdc_stream_diff;
}

namespace cql3 {
    class untyped_result_set_row;
}

bool is_system_keyspace(std::string_view ks_name);

namespace db {

sstring system_keyspace_name();

class system_keyspace;
namespace schema_tables {
future<column_mapping> get_column_mapping(db::system_keyspace& sys_ks, ::table_id table_id, table_schema_version version);
future<bool> column_mapping_exists(db::system_keyspace& sys_ks, table_id table_id, table_schema_version version);
future<> drop_column_mapping(db::system_keyspace& sys_ks, table_id table_id, table_schema_version version);
}

class config;
struct local_cache;

using system_keyspace_view_name = std::pair<sstring, sstring>;
class system_keyspace_view_build_progress;

struct replay_position;
typedef std::vector<db::replay_position> replay_positions;

struct compaction_history_entry;

class system_keyspace : public seastar::peering_sharded_service<system_keyspace>, public seastar::async_sharded_service<system_keyspace> {
    cql3::query_processor& _qp;
    replica::database& _db;
    std::unique_ptr<local_cache> _cache;
    virtual_tables_registry _virtual_tables_registry;
    bool _peers_table_read_fixup_done = false;
    bool _shutdown = false;
    seastar::gate _async_gate;
    std::optional<seastar::shared_future<>> _async_gate_closed;

    static schema_ptr raft_snapshot_config();
    static schema_ptr truncated();
    static schema_ptr commitlog_cleanups();
    static schema_ptr peers();
    static schema_ptr peer_events();
    static schema_ptr range_xfers();
    static schema_ptr compactions_in_progress();
    static schema_ptr compaction_history();
    static schema_ptr sstable_activity();
    static schema_ptr large_partitions();
    static schema_ptr large_rows();
    static schema_ptr large_cells();
    static schema_ptr corrupt_data();
    static schema_ptr batches();
    static schema_ptr available_ranges();
    static schema_ptr built_views();
    static schema_ptr cdc_local();
    future<> force_blocking_flush(sstring cfname);
    // This function is called when the system.peers table is read,
    // and it fixes some types of inconsistencies that can occur
    // due to node crashes:
    //  * missing host_id. This is possible in the old versions of the code. Such records
    //  are removed and the warning is written to the log.
    //  * duplicate IPs for a given host_id. This is possible when some node changes its IP
    //  and this node crashes after adding a new IP but before removing the old one. The
    //  record with older timestamp is removed, the warning is written to the log.
    future<> peers_table_read_fixup();

    struct peers_cache: public enable_lw_shared_from_this<peers_cache> {
        std::unordered_map<gms::inet_address, locator::host_id> inet_ip_to_host_id;
        std::unordered_map<locator::host_id, gms::inet_address> host_id_to_inet_ip;
        lowres_clock::time_point expiration_time;
    };
    lw_shared_ptr<peers_cache> _peers_cache;
    semaphore _peers_cache_lock{1};
    peers_cache* get_peers_cache();
    future<lw_shared_ptr<const peers_cache>> get_or_load_peers_cache();

public:
    static schema_ptr size_estimates();
public:
    static constexpr auto NAME = "system";
    static constexpr auto HINTS = "hints";
    static constexpr auto BATCHLOG = "batchlog";
    static constexpr auto BATCHLOG_V2 = "batchlog_v2";
    static constexpr auto PAXOS = "paxos";
    static constexpr auto BUILT_INDEXES = "IndexInfo";
    static constexpr auto LOCAL = "local";
    static constexpr auto TRUNCATED = "truncated";
    static constexpr auto COMMITLOG_CLEANUPS = "commitlog_cleanups";
    static constexpr auto PEERS = "peers";
    static constexpr auto PEER_EVENTS = "peer_events";
    static constexpr auto RANGE_XFERS = "range_xfers";
    static constexpr auto COMPACTIONS_IN_PROGRESS = "compactions_in_progress";
    static constexpr auto COMPACTION_HISTORY = "compaction_history";
    static constexpr auto SSTABLE_ACTIVITY = "sstable_activity";
    static constexpr auto SIZE_ESTIMATES = "size_estimates";
    static constexpr auto LARGE_PARTITIONS = "large_partitions";
    static constexpr auto LARGE_ROWS = "large_rows";
    static constexpr auto LARGE_CELLS = "large_cells";
    static constexpr auto CORRUPT_DATA = "corrupt_data";
    static constexpr auto SCYLLA_LOCAL = "scylla_local";
    static constexpr auto RAFT = "raft";
    static constexpr auto RAFT_SNAPSHOTS = "raft_snapshots";
    static constexpr auto RAFT_SNAPSHOT_CONFIG = "raft_snapshot_config";
    static constexpr auto RAFT_GROUPS = "raft_groups";
    static constexpr auto REPAIR_HISTORY = "repair_history";
    static constexpr auto REPAIR_TASKS = "repair_tasks";
    static constexpr auto GROUP0_HISTORY = "group0_history";
    static constexpr auto DISCOVERY = "discovery";
    static constexpr auto TOPOLOGY = "topology";
    static constexpr auto TOPOLOGY_REQUESTS = "topology_requests";
    static constexpr auto SSTABLES_REGISTRY = "sstables";
    static constexpr auto CDC_GENERATIONS_V3 = "cdc_generations_v3";
    static constexpr auto CDC_STREAMS_STATE = "cdc_streams_state";
    static constexpr auto CDC_STREAMS_HISTORY = "cdc_streams_history";
    static constexpr auto TABLETS = "tablets";
    static constexpr auto SERVICE_LEVELS_V2 = "service_levels_v2";
    static constexpr auto VIEW_BUILD_STATUS_V2 = "view_build_status_v2";
    static constexpr auto DICTS = "dicts";
    static constexpr auto VIEW_BUILDING_TASKS = "view_building_tasks";
    static constexpr auto CLIENT_ROUTES = "client_routes";
    static constexpr auto ALTERNATOR_EXPORTS = "alternator_exports";
    static constexpr auto ALTERNATOR_EXPORT_CLIENT_TOKENS = "alternator_export_client_tokens";
    static constexpr auto VERSIONS = "versions";
    static constexpr auto ONE_ROW = "one_row";
    static constexpr auto BATCHES = "batches";
    static constexpr auto AVAILABLE_RANGES = "available_ranges";
    static constexpr auto VIEWS_BUILDS_IN_PROGRESS = "views_builds_in_progress";
    static constexpr auto BUILT_VIEWS = "built_views";
    static constexpr auto SCYLLA_VIEWS_BUILDS_IN_PROGRESS = "scylla_views_builds_in_progress";
    static constexpr auto CDC_LOCAL = "cdc_local";
    static constexpr auto CDC_TIMESTAMPS = "cdc_timestamps";
    static constexpr auto CDC_STREAMS = "cdc_streams";

    // auth
    static constexpr auto ROLES = "roles";
    static constexpr auto ROLE_MEMBERS = "role_members";
    static constexpr auto ROLE_ATTRIBUTES = "role_attributes";
    static constexpr auto ROLE_PERMISSIONS = "role_permissions";

    // Partition estimates for a given range of tokens.
    struct range_estimates {
        schema_ptr schema;
        bytes range_start_token;
        bytes range_end_token;
        int64_t partitions_count;
        int64_t mean_partition_size;
    };

    using view_name = system_keyspace_view_name;
    using view_build_progress = system_keyspace_view_build_progress;

    static schema_ptr hints();
    static schema_ptr batchlog();
    static schema_ptr batchlog_v2();
    static schema_ptr paxos();
    static schema_ptr built_indexes(); // TODO (from Cassandra): make private
    static schema_ptr scylla_local();
    static schema_ptr raft();
    static schema_ptr raft_snapshots();
    static schema_ptr raft_groups();
    static schema_ptr repair_history();
    static schema_ptr repair_tasks();
    static schema_ptr group0_history();
    static schema_ptr discovery();
    static schema_ptr topology();
    static schema_ptr topology_requests();
    static schema_ptr sstables_registry();
    static schema_ptr cdc_generations_v3();
    static schema_ptr cdc_streams_state();
    static schema_ptr cdc_streams_history();
    static schema_ptr tablets();
    static schema_ptr local();
    // The cached schema depends on the strongly-consistent-tables flag, which tests vary per env.
    static void reset_tablets_schema_for_testing();
    static schema_ptr service_levels_v2();
    static schema_ptr view_build_status_v2();
    static schema_ptr dicts();
    static schema_ptr view_building_tasks();
    static schema_ptr client_routes();
    static schema_ptr alternator_exports();
    static schema_ptr alternator_export_client_tokens();
    static schema_ptr views_builds_in_progress();
    static schema_ptr scylla_views_builds_in_progress();

    // auth
    static schema_ptr roles();
    static schema_ptr role_members();
    static schema_ptr role_attributes();
    static schema_ptr role_permissions();

    future<> build_bootstrap_info();
    future<std::unordered_map<table_id, db_clock::time_point>> load_truncation_times();
    future<> update_schema_version(table_schema_version version);

    /*
    * Save tokens used by this node in the LOCAL table.
    */
    future<> update_tokens(const std::unordered_set<dht::token>& tokens);

    future<std::unordered_map<gms::inet_address, gms::inet_address>> get_preferred_ips();

public:
    struct peer_info {
        std::optional<sstring> data_center;
        std::optional<net::inet_address> preferred_ip;
        std::optional<sstring> rack;
        std::optional<sstring> release_version;
        std::optional<net::inet_address> rpc_address;
        std::optional<utils::UUID> schema_version;
        std::optional<std::unordered_set<dht::token>> tokens;
        std::optional<sstring> supported_features;
    };

    future<> update_peer_info(gms::inet_address ep, locator::host_id hid, const peer_info& info);

    // Return ip of the peers table entry with given host id
    future<std::optional<gms::inet_address>> get_ip_from_peers_table(locator::host_id id);

    using host_id_to_ip_map_t = std::unordered_map<locator::host_id, gms::inet_address>;
    future<host_id_to_ip_map_t> get_host_id_to_ip_map();

    future<> remove_endpoint(gms::inet_address ep);

    // Saves the key-value pair into system.scylla_local table.
    // Pass visible_before_cl_replay = true iff the data should be available before
    // schema commitlog replay. We do table.flush in this case, so it's rather slow and heavyweight.
    future<> set_scylla_local_param(const sstring& key, const sstring& value, bool visible_before_cl_replay);
    future<std::optional<sstring>> get_scylla_local_param(const sstring& key);

    // Saves the key-value pair into system.scylla_local table.
    // Pass visible_before_cl_replay = true iff the data should be available before
    // schema commitlog replay. We do table.flush in this case, so it's rather slow and heavyweight.
    template <typename T>
    future<> set_scylla_local_param_as(const sstring& key, const T& value, bool visible_before_cl_replay);
    template <typename T>
    future<std::optional<T>> get_scylla_local_param_as(const sstring& key);

    static std::vector<schema_ptr> auth_tables();
    static std::vector<schema_ptr> all_tables(const db::config& cfg);

    future<> make(
            locator::effective_replication_map_factory&,
            replica::database&);

    void mark_writable();


    /// overloads

    future<foreign_ptr<lw_shared_ptr<reconcilable_result>>>
    static query_mutations(sharded<replica::database>& db,
                    schema_ptr schema);

    future<foreign_ptr<lw_shared_ptr<reconcilable_result>>>
    static query_mutations(sharded<replica::database>& db,
                    const sstring& ks_name,
                    const sstring& cf_name);

    future<foreign_ptr<lw_shared_ptr<reconcilable_result>>>
    static query_mutations(sharded<replica::database>& db,
                    const sstring& ks_name,
                    const sstring& cf_name,
                    const dht::partition_range& partition_range,
                    query::clustering_range row_ranges = query::clustering_range::make_open_ended_both_sides());

    // Returns all data from given system table.
    // Intended to be used by code which is not performance critical.
    static future<lw_shared_ptr<query::result_set>> query(sharded<replica::database>& db,
                    const sstring& ks_name,
                    const sstring& cf_name);

    // Returns a slice of given system table.
    // Intended to be used by code which is not performance critical.
    static future<lw_shared_ptr<query::result_set>> query(
        sharded<replica::database>& db,
        const sstring& ks_name,
        const sstring& cf_name,
        const dht::decorated_key& key,
        query::clustering_range row_ranges = query::clustering_range::make_open_ended_both_sides());


    /**
     * Return a map of nodes and their loaded_endpoint_state
     */
    future<std::unordered_map<locator::host_id, gms::loaded_endpoint_state>> load_endpoint_state();

    enum class bootstrap_state {
        NEEDS_BOOTSTRAP,
        COMPLETED,
        IN_PROGRESS,
        DECOMMISSIONED
    };

    future<> update_compaction_history(compaction_history_entry);
    using compaction_history_consumer = noncopyable_function<future<>(const compaction_history_entry&)>;
    future<> get_compaction_history(compaction_history_consumer f);

    struct repair_history_entry {
        tasks::task_id id;
        table_id table_uuid;
        db_clock::time_point ts;
        sstring ks;
        sstring cf;
        int64_t range_start;
        int64_t range_end;
    };

    enum class repair_task_operation {
        requested,
        finished,
    };
    static sstring repair_task_operation_to_string(repair_task_operation op);
    static repair_task_operation repair_task_operation_from_string(const sstring& name);

    struct repair_task_entry {
        tasks::task_id task_uuid;
        repair_task_operation operation;
        int64_t first_token;
        int64_t last_token;
        db_clock::time_point timestamp;
        table_id table_uuid;
    };

    struct topology_requests_entry {
        utils::UUID id;
        utils::UUID initiating_host;
        std::optional<utils::UUID> target_host;
        std::variant<std::monostate, service::topology_request, service::global_topology_request> request_type;
        db_clock::time_point start_time;
        bool done;
        sstring error;
        db_clock::time_point end_time;
        db_clock::time_point ts;
        table_id truncate_table_id;
        // The name of the KS that is being the target of the scheduled ALTER KS statement
        std::optional<sstring> new_keyspace_rf_change_ks_name;
        // The KS options to be used when executing the scheduled ALTER KS statement
        std::optional<std::unordered_map<sstring, sstring>> new_keyspace_rf_change_data;
        std::optional<std::unordered_set<table_id>> snapshot_table_ids;
        std::optional<sstring> snapshot_tag;
        std::optional<db_clock::time_point> snapshot_expiry;
        bool snapshot_skip_flush;
        // The attempt whose RPCs the coordinator sent last; see db/snapshot_types.hh.
        std::optional<utils::UUID> snapshot_attempt;
        // The datacenter of the snapshot, see db::snapshot_options::dc.
        std::optional<sstring> snapshot_dc;
        // See db::snapshot_options::check_disk_space.
        bool snapshot_check_disk_space = false;
        std::optional<sstring> finalize_migration_ks_name;
        std::optional<sstring> prepare_migration_ks_name;
        // The tables which had no tablet map when the request was made, each with the
        // tablet count target it was given then, 0 for none.
        std::optional<std::unordered_map<table_id, int64_t>> prepare_migration_tables;
        std::optional<table_id> restore_table_id;
        std::optional<sstring> restore_snapshot_name;
        bool restore_repair = false;
    };
    using topology_requests_entries = std::unordered_map<utils::UUID, system_keyspace::topology_requests_entry>;

    future<> update_repair_history(repair_history_entry);
    using repair_history_consumer = noncopyable_function<future<>(const repair_history_entry&)>;
    future<> get_repair_history(table_id, repair_history_consumer f);

    future<mutation> get_update_repair_task_mutation(const repair_task_entry& entry, api::timestamp_type ts);
    using repair_task_consumer = noncopyable_function<future<>(const repair_task_entry&)>;
    future<> get_repair_task(tasks::task_id task_uuid, repair_task_consumer f);

    // The values of alternator_export_entry::export_status. IN_PROGRESS, COMPLETED and FAILED are
    // the ExportStatus values of DynamoDB. ABORTING is internal: the export fails, and its
    // coordinator deletes its backup before it sets FAILED. DescribeExport shows it as IN_PROGRESS.
    struct alternator_export_status {
        static constexpr std::string_view in_progress = "IN_PROGRESS";
        static constexpr std::string_view aborting = "ABORTING";
        static constexpr std::string_view completed = "COMPLETED";
        static constexpr std::string_view failed = "FAILED";
    };
    // The values of alternator_export_entry::phase: the phase of an export in progress. An ended export
    // is in the phase CLEANUP while its cleanup in S3 did not complete: the deletion of its backup, and
    // for a FAILED export also of its manifests. An ended export without a cleanup keeps its last phase,
    // and the phase becomes empty when a cleanup completes.
    struct alternator_export_phase {
        static constexpr std::string_view backup = "BACKUP";
        static constexpr std::string_view conversion = "CONVERSION";
        static constexpr std::string_view finalization = "FINALIZATION";
        static constexpr std::string_view cleanup = "CLEANUP";
    };

    // An Alternator export to S3 (ExportTableToPointInTime), as a row of system.alternator_exports.
    // The members that are not optional are set when the export is accepted.
    struct alternator_export_entry {
        // IN_PROGRESS or ABORTING: the export runs, or it cleans up after a failure.
        bool is_active() const {
            return export_status == alternator_export_status::in_progress || export_status == alternator_export_status::aborting;
        }
        // COMPLETED or FAILED.
        bool has_ended() const {
            return export_status == alternator_export_status::completed || export_status == alternator_export_status::failed;
        }
        // Ended, with a cleanup in S3 that did not complete yet.
        bool cleanup_pending() const {
            return has_ended() && phase == alternator_export_phase::cleanup;
        }

        // Also the id of the task of the export in the task manager.
        alternator::export_id export_id;
        sstring export_arn;
        sstring client_token;
        // The parameters of the request, as JSON.
        sstring request;
        ::table_id table_id;
        // The request DC: the datacenter of the node that accepted the request. Only the nodes of
        // this datacenter take part in the export.
        sstring dc;
        // One of alternator_export_status.
        sstring export_status;
        // One of alternator_export_phase.
        sstring phase;
        // The node that coordinates the export. Unset after the watchdog removed an absent one.
        std::optional<locator::host_id> coordinator;
        // 1 when the export is accepted. Each takeover of the export increments it.
        int32_t coordinator_generation = 1;
        // The location of the backup: the values of the configuration options
        // alternator_export_backup_bucket and alternator_export_backup_prefix when the export was
        // accepted. For a table in object storage, the backup stays in place: backup_endpoint is the
        // endpoint of the table, and backup_bucket and backup_prefix are its bucket and prefix.
        sstring backup_bucket;
        sstring backup_prefix;
        // Empty unless the backup stays in place.
        sstring backup_endpoint;
        // The number of tablets of the snapshot. Set when the backup ends.
        std::optional<int32_t> tablet_count;
        // The ExportTime of the export.
        db_clock::time_point export_time;
        // The StartTime of the export.
        db_clock::time_point accepted_at;
        // The EndTime of the export: set when the finalization starts, or when the export fails.
        std::optional<db_clock::time_point> completed_at;
        // Set when the export completes.
        std::optional<sstring> export_manifest;
        std::optional<int64_t> item_count;
        std::optional<int64_t> billed_size_bytes;
        // Set when the export fails.
        std::optional<sstring> failure_code;
        std::optional<sstring> failure_message;
    };

    // The export that a ClientToken started, as a row of system.alternator_export_client_tokens.
    struct alternator_export_client_token_entry {
        sstring client_token;
        alternator::export_id export_id;
        // The parameters of the request that used the token, as JSON. A request with the same
        // token and other parameters is an error.
        sstring request;
    };

    // The rows of the Alternator export tables are group0 state: the mutations below are applied
    // through group0, and the reads return what this node applied.
    // An export row expires 90 days after the export ended. The row of an export that did not end does
    // not expire.
    future<mutation> make_alternator_export_mutation(const alternator_export_entry& entry, api::timestamp_type ts);
    future<std::optional<alternator_export_entry>> get_alternator_export(alternator::export_id export_id);
    future<utils::chunked_vector<alternator_export_entry>> get_alternator_exports();
    // The token row of the export `entry`. It expires at `expiry`. Then a new request can use the token
    // again.
    future<mutation> make_alternator_export_client_token_mutation(const alternator_export_entry& entry,
            db_clock::time_point expiry, api::timestamp_type ts);
    future<std::optional<alternator_export_client_token_entry>> get_alternator_export_client_token(const sstring& client_token);

    future<> save_truncation_record(const replica::column_family&, db_clock::time_point truncated_at, db::replay_position);
    future<replay_positions> get_truncated_positions(table_id);
    future<> drop_truncation_rp_records();
    future<> remove_truncation_records(table_id);

    // Converts a `dht::token_range` object to the left-open integer range (x,y] form.
    //
    // Note: perhaps this should be extracted to `dht/`, or somewhere.
    static std::pair<int64_t, int64_t> canonical_token_range(dht::token_range tr);

    // When a commitlog replay happens after a successful cleanup operation,
    // we have to filter out the mutations affected by the cleanup,
    // to avoid data resurrection.
    //
    // For this purpose, records of cleanup operations (the affected token ranges
    // and commitlog ranges) are kept in a system table.
    //
    // The below functions manipulate these records.

    // Saves a record of a token range affected by cleanup.
    // After reboot, tokens from this range will be replayed only if they are on replay positions
    // strictly greater than the given one.
    // Does nothing if the replay position is invalid, such a record wouldn't filter anything.
    // Also drops the records made obsolete by the commitlog: those which apply only to
    // positions older than its minimum position, i.e. to segments which are already deleted.
    // The record and the dropping are written as a single mutation.
    future<> save_commitlog_cleanup_record(table_id, dht::token_range, db::replay_position);
    struct commitlog_cleanup_map_hash {
        size_t operator()(const std::pair<table_id, int32_t>& p) const;
    };
    // For a given token, this map returns the maximum replay position affected by cleanups.
    // A mutation in commitlog should only be replayed if it lies on a replay position
    // greater than that maximum for its token.
    struct commitlog_cleanup_local_map {
        // pimpl to avoid transitive #include of boost/icl.
        class impl;
        std::unique_ptr<impl> _pimpl;
        ~commitlog_cleanup_local_map();
        commitlog_cleanup_local_map();
        std::optional<db::replay_position> get(int64_t token) const;
    };
    using commitlog_cleanup_map = std::unordered_map<
        std::pair<table_id, int32_t>,
        commitlog_cleanup_local_map,
        commitlog_cleanup_map_hash
        >;
    future<commitlog_cleanup_map> get_commitlog_cleanup_records();
    // Cleans all records. Used after a successful replay, since the records only
    // apply to the commitlog of the last boot cycle, and can be wrong in this cycle.
    future<> drop_all_commitlog_cleanup_records();

    /**
     * Return a map of stored tokens to IP addresses
     *
     */
    future<std::unordered_map<gms::inet_address, std::unordered_set<dht::token>>> load_tokens();

    /**
     * Return a map of store host_ids to IP addresses
     *
     */
    future<std::unordered_map<gms::inet_address, locator::host_id>> load_host_ids();

    future<std::vector<gms::inet_address>> load_peers();
    future<std::vector<locator::host_id>> load_peers_ids();

    /*
     * Read this node's tokens stored in the LOCAL table.
     * Used to initialize a restarting node.
     */
    future<std::unordered_set<dht::token>> get_saved_tokens();

    /*
     * Gets this node's non-empty set of tokens.
     * TODO: maybe get this data from token_metadata instance?
     */
    future<std::unordered_set<dht::token>> get_local_tokens();

    future<std::unordered_map<locator::host_id, sstring>> load_peer_features();
    future<std::set<sstring>> load_local_enabled_features();
    // This function stores the features in the system.scylla_local table.
    // We pass visible_before_cl_replay=true iff the features should be available before
    // schema commitlog replay. We do table.flush in this case, so it's rather slow and heavyweight.
    // Features over RAFT are migrated to system.topology table, but
    // we still call this function in that case with visible_before_cl_replay=false
    // for backward compatibility, since some client applications
    // may depend on it.
    future<> save_local_enabled_features(std::set<sstring> features, bool visible_before_cl_replay);

    future<gms::generation_type> increment_and_get_generation();
    bool bootstrap_needed() const;
    bool bootstrap_complete() const;
    bool bootstrap_in_progress() const;
    bootstrap_state get_bootstrap_state() const;
    bool was_decommissioned() const;
    future<> set_bootstrap_state(bootstrap_state state);

    struct local_info {
        locator::host_id host_id;
        sstring cluster_name;
        sstring dc;
        sstring rack;
        gms::inet_address listen_address;
    };

    future<local_info> load_local_info();
    future<> save_local_info(local_info, gms::inet_address broadcast_address, gms::inet_address broadcast_rpc_address);
public:
    static api::timestamp_type schema_creation_timestamp();

    /**
     * Builds a mutation for SIZE_ESTIMATES_CF containing the specified estimates.
     */
    static mutation make_size_estimates_mutation(const sstring& ks, std::vector<range_estimates> estimates);

    future<> register_view_for_building(sstring ks_name, sstring view_name, const dht::token& token);
    future<> register_view_for_building_for_all_shards(sstring ks_name, sstring view_name, const dht::token& token);
    future<> update_view_build_progress(sstring ks_name, sstring view_name, const dht::token& token);
    future<> remove_view_build_progress(sstring ks_name, sstring view_name);
    future<> remove_view_build_progress_across_all_shards(sstring ks_name, sstring view_name);
    future<> mark_view_as_built(sstring ks_name, sstring view_name);
    future<> remove_built_view(sstring ks_name, sstring view_name);
    future<std::vector<view_name>> load_built_views();
    future<std::vector<view_build_progress>> load_view_build_progress();

    // system.view_build_status_v2
    using view_build_status_map = std::map<system_keyspace_view_name, std::map<locator::host_id, view::build_status>>;
    future<view_build_status_map> get_view_build_status_map();
    future<mutation> make_view_build_status_mutation(api::timestamp_type ts, system_keyspace_view_name view_name, locator::host_id host_id, view::build_status status);
    future<mutation> make_view_build_status_update_mutation(api::timestamp_type ts, system_keyspace_view_name view_name, locator::host_id host_id, view::build_status status);
    future<mutation> make_remove_view_build_status_mutation(api::timestamp_type ts, system_keyspace_view_name view_name);
    future<mutation> make_remove_view_build_status_on_host_mutation(api::timestamp_type ts, system_keyspace_view_name view_name, locator::host_id host_id);

    // system.view_building_tasks
    future<std::pair<db::view::building_tasks, std::optional<utils::UUID>>> get_view_building_tasks();

    // system.scylla_local, view_building_processing_base key
    future<std::optional<table_id>> get_view_building_processing_base_id();
    future<std::optional<mutation>> get_view_building_processing_base_id_mutation();
    future<mutation> make_view_building_processing_base_id_mutation(api::timestamp_type ts, table_id base_id);
    future<mutation> make_remove_view_building_processing_base_id_mutation(api::timestamp_type ts);

    // CDC related functions

    future<> read_cdc_streams_state(std::optional<table_id> table, noncopyable_function<future<>(table_id, db_clock::time_point, utils::chunked_vector<cdc::stream_id>)> f);
    future<> read_cdc_streams_history(table_id table, std::optional<db_clock::time_point> from, noncopyable_function<future<>(table_id, db_clock::time_point, cdc::cdc_stream_diff)> f);

    // Reads current generation timestamp for the given table. Throws runtime_error (see `cql3::untyped_result_set::one()`) if table not found.
    // NOTE: there's a sibling `cdc_current_generation_timestamp` in `system_distributed_keyspace`, that does the same for tables backed up by vnodes.
    // NOTE: currently used only by alternator
    future<db_clock::time_point> read_cdc_for_tablets_current_generation_timestamp(std::string_view ks_name, std::string_view table_name);

    // Reads and builds generation map for a given table - a map from generation timestamps to vector of all stream ids for that generation.
    // Generations with timestamp >= `not_older_than` are returned, plus the one just before it (the straddling generation).
    // If `not_older_than` is not provided (defaults to min), all generations will be returned.
    // Returns empty map if table is not found or if there are no generations.
    // NOTE: there's a sibling `cdc_get_versioned_streams`, that reads the same data for tables backed by legacy vnodes. The data returned is the same.
    // NOTE: currently used only by alternator
    future<std::map<db_clock::time_point, cdc::streams_version>> read_cdc_for_tablets_versioned_streams(std::string_view ks_name, std::string_view table_name, db_clock::time_point not_older_than = db_clock::time_point::min());

    // Load Raft Group 0 id from scylla.local
    future<utils::UUID> get_raft_group0_id();

    // Persist Raft Group 0 id. Should be a TIMEUUID.
    future<> set_raft_group0_id(utils::UUID id);

    // Save advertised gossip feature set to system.local
    future<> save_local_supported_features(const std::set<std::string_view>& feats);

    // Get the last (the greatest in timeuuid order) state ID in the group 0 history table.
    // Assumes that the history table exists, i.e. Raft experimental feature is enabled.
    future<utils::UUID> get_last_group0_state_id();

    // Checks whether the group 0 history table contains the given state ID.
    // Assumes that the history table exists, i.e. Raft experimental feature is enabled.
    future<bool> group0_history_contains(utils::UUID state_id);

    // force_load_hosts is a set of hosts which must be loaded even if they are in the left state.
    future<service::topology> load_topology_state(const std::unordered_set<locator::host_id>& force_load_hosts);

    future<std::optional<service::topology_features>> load_topology_features_state();

    future<sstring> load_topology_upgrade_state();

    // Read CDC generation data with the given UUID as key.
    // Precondition: the data is known to be present in the table (because it was committed earlier through group 0).
    future<cdc::topology_description> read_cdc_generation(utils::UUID id);

    // Read CDC generation data with the given UUID as key.
    // Unlike `read_cdc_generation`, does not require the data to be present.
    // This method is meant to be used after switching back to legacy mode due to raft recovery,
    // as the node will need to fetch definition of a CDC generation that was
    // previously created in raft topology mode.
    future<std::optional<cdc::topology_description>> read_cdc_generation_opt(utils::UUID id);

    // The mutation appends the given state ID to the group 0 history table, with the given description if non-empty.
    //
    // If `gc_older_than` is provided, the mutation will also contain a tombstone that clears all entries whose
    // timestamps (contained in the state IDs) are older than `timestamp(state_id) - gc_older_than`.
    // The duration must be non-negative and smaller than `timestamp(state_id)`.
    //
    // The mutation's timestamp is extracted from the state ID.
    static mutation make_group0_history_state_id_mutation(
            utils::UUID state_id, std::optional<gc_clock::duration> gc_older_than, std::string_view description);

    // Obtain the contents of the group 0 history table in mutation form.
    // Assumes that the history table exists, i.e. Raft feature is enabled.
    static future<mutation> get_group0_history(sharded<replica::database>&);

    // If the `group0_schema_version` key in `system.scylla_local` is present (either live or tombstone),
    // returns the corresponding mutation. Otherwise returns nullopt.
    future<std::optional<mutation>> get_group0_schema_version();

    using auth_version_t = db::auth_version_t;

    // If the `auth_version` key in `system.scylla_local` is present (either live or tombstone),
    // returns the corresponding mutation. Otherwise returns nullopt.
    future<std::optional<mutation>> get_auth_version_mutation();
    future<mutation> make_auth_version_mutation(api::timestamp_type ts, auth_version_t version);
    future<auth_version_t> get_auth_version();

    enum class view_builder_version_t: int64_t {
        v1 = 10,
        v1_5 = 15,
        v2 = 20,
    };

    // The `initial_cluster_config` key of `system.scylla_local`: the initial cluster config
    // the cluster was created with, as initial_cluster_config::fingerprint() renders it.
    // Written by the node that creates the cluster and part of the group 0 snapshot.
    future<std::optional<mutation>> get_initial_cluster_config_mutation();
    future<mutation> make_initial_cluster_config_mutation(api::timestamp_type ts, const sstring& fingerprint);
    future<std::optional<sstring>> get_initial_cluster_config();

    future<std::optional<mutation>> get_view_builder_version_mutation();
    future<mutation> make_view_builder_version_mutation(api::timestamp_type ts, view_builder_version_t version);
    future<view_builder_version_t> get_view_builder_version();

    future<> sstables_registry_create_entry(table_id tid, locator::host_id node_owner, sstring status, sstables::sstable_state state, sstables::entry_descriptor desc);
    future<> sstables_registry_update_entry_status(table_id tid, locator::host_id node_owner, sstables::generation_type gen, sstring status);
    future<> sstables_registry_batch_update_entry_status(table_id tid, locator::host_id node_owner, const std::vector<sstables::generation_type>& gens, sstring status);
    future<> sstables_registry_update_entry_state(table_id tid, locator::host_id node_owner, sstables::generation_type gen, sstables::sstable_state state);
    future<> sstables_registry_delete_entry(table_id tid, locator::host_id node_owner, sstables::generation_type gen);
    using sstable_registry_entry_consumer = noncopyable_function<future<>(sstring status, sstables::sstable_state state, sstables::entry_descriptor desc)>;
    future<> sstables_registry_list(table_id tid, locator::host_id node_owner, sstable_registry_entry_consumer consumer);

    future<std::optional<sstring>> load_group0_upgrade_state();
    future<> save_group0_upgrade_state(sstring);

    future<bool> get_must_synchronize_topology();
    future<> set_must_synchronize_topology(bool);

    future<service::topology_request_state> get_topology_request_state(utils::UUID id, bool require_entry);
    topology_requests_entry topology_request_row_to_entry(utils::UUID id, const cql3::untyped_result_set_row& row);
    future<topology_requests_entry> get_topology_request_entry(utils::UUID id);
    future<std::optional<topology_requests_entry>> get_topology_request_entry_opt(utils::UUID id);
    future<system_keyspace::topology_requests_entries> get_topology_request_entries(std::vector<std::variant<service::topology_request, service::global_topology_request>> request_types, db_clock::time_point end_time_limit);
    future<topology_requests_entries> get_node_ops_request_entries(db_clock::time_point end_time_limit);

public:
    future<std::optional<bool>> get_service_level_driver_created();
    future<mutation> make_service_level_driver_created_mutation(bool is_created, api::timestamp_type timestamp);
    future<std::optional<mutation>> get_service_level_driver_created_mutation();

    future<std::optional<int8_t>> get_service_levels_version();
    future<mutation> make_service_levels_version_mutation(int8_t version, api::timestamp_type timestamp);
    future<std::optional<mutation>> get_service_levels_version_mutation();

    // Publishes a new compression dictionary to `dicts`,
    // with the current timestamp.
    future<mutation> get_insert_dict_mutation(
            std::string_view name, bytes dict, locator::host_id self, db_clock::time_point dict_ts, api::timestamp_type write_ts) const;
    static mutation get_delete_dict_mutation(std::string_view name, api::timestamp_type write_ts);
    // Queries `dicts` for the most recent compression dictionary.
    future<netw::shared_dict> query_dict(std::string_view name) const;
    future<std::optional<db_clock::time_point>> query_dict_timestamp(std::string_view name) const;
    future<std::vector<sstring>> query_all_dict_names() const;

private:
    static std::optional<service::topology_features> decode_topology_features_state(::shared_ptr<cql3::untyped_result_set> rs);

public:

    system_keyspace(cql3::query_processor& qp, replica::database& db) noexcept;
    ~system_keyspace();
    future<> drain();
    future<> shutdown();
    future<> stop();

    virtual_tables_registry& get_virtual_tables_registry() { return _virtual_tables_registry; }
    seastar::gate& async_gate() noexcept { return _async_gate; }
private:
    future<::shared_ptr<cql3::untyped_result_set>> execute_cql(const sstring& query_string, const query_data_params& values);
    template <typename... Args>
    future<::shared_ptr<cql3::untyped_result_set>> execute_cql_with_timeout(sstring req, db::timeout_clock::time_point timeout, Args&&... args);

public:
    template <typename... Args>
    future<::shared_ptr<cql3::untyped_result_set>> execute_cql(sstring req, Args&&... args) {
        return execute_cql(req, { data_value(std::forward<Args>(args))... });
    }

    // Apply write as mutation to the system keyspace.
    // Mutation has to belong to a table int he system keyspace.
    future<> apply_mutation(mutation m);

    friend future<column_mapping> db::schema_tables::get_column_mapping(db::system_keyspace& sys_ks, ::table_id table_id, table_schema_version version);
    friend future<bool> db::schema_tables::column_mapping_exists(db::system_keyspace& sys_ks, table_id table_id, table_schema_version version);
    friend future<> db::schema_tables::drop_column_mapping(db::system_keyspace& sys_ks, table_id table_id, table_schema_version version);

    const replica::database& local_db() const noexcept {
        return _db;
    }
    cql3::query_processor& query_processor() const noexcept {
        return _qp;
    }
}; // class system_keyspace

// Classifies how much of system.topology the mutations change; see service::topology_change_hint::scope.
future<service::topology_change_hint> get_topology_change_hint(const utils::chunked_vector<canonical_mutation>& mutations);

} // namespace db

template <>
struct fmt::formatter<db::system_keyspace::repair_task_operation> : fmt::formatter<string_view> {
    auto format(const db::system_keyspace::repair_task_operation&, fmt::format_context& ctx) const -> decltype(ctx.out());
};
