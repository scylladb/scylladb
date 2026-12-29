/*
 * Copyright (C) 2018-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "snapshot_types.hh"
#include "db_clock.hh"
#include "schema/schema_fwd.hh"
#include "utils/chunked_vector.hh"
#include "db/consistency_level_type.hh"
#include "locator/host_id.hh"
#include "dht/token.hh"
#include "sstables/types.hh"

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <chrono>
#include <functional>
#include <seastar/core/sstring.hh>
#include <seastar/util/bool_class.hh>

#include <optional>
#include <unordered_map>

namespace cql3 {
class query_processor;
}

namespace cdc {
    class topology_description;
    class streams_version;
} // namespace cdc

namespace service {
    class storage_proxy;
    class migration_manager;
}

namespace data_dictionary {
struct storage_options;
}

namespace replica {
    class table;
}

namespace db {

class system_distributed_keyspace {
public:
    static constexpr auto NAME = "system_distributed";

    static constexpr auto VIEW_BUILD_STATUS = "view_build_status";

    /* This table is used by CDC clients to learn about available CDC streams. */
    static constexpr auto CDC_DESC_V2 = "cdc_streams_descriptions_v2";

    /* Used by CDC clients to learn CDC generation timestamps. */
    static constexpr auto CDC_TIMESTAMPS = "cdc_generation_timestamps";

    /* Previous version of the "cdc_streams_descriptions_v2" table.
     * We use it in the upgrade procedure to ensure that CDC generations appearing
     * in the old table also appear in the new table, if necessary. */
    static constexpr auto CDC_DESC_V1 = "cdc_streams_descriptions";

    /* This table is used by the backup and restore code to store snapshot metadata. */
    static constexpr auto SNAPSHOTS = "snapshots";

    /* This table is used by the backup and restore code to store snapshot keyspaces. */
    static constexpr auto SNAPSHOT_KEYSPACES = "snapshot_keyspaces";

    /* This table is used by the backup and restore code to store snapshot tables. */
    static constexpr auto SNAPSHOT_TABLES = "snapshot_tables";

    /* This table is used by the backup and restore code to store snapshot tablets. */
    static constexpr auto SNAPSHOT_TABLETS = "snapshot_tablets";

    /* This table is used by the backup and restore code to store snapshot nodes. */
    static constexpr auto SNAPSHOT_NODES = "snapshot_nodes";

    /* This table is used by the backup and restore code to store per-sstable metadata.
     * The data the coordinator node puts in this table comes from the snapshot manifests. */
    static constexpr auto SNAPSHOT_SSTABLES = "snapshot_sstables";

    /* This table is used by the backup and restore code to store snapshot
     * remote location metadata per datacenter. */
    static constexpr auto SNAPSHOT_REMOTE_LOCATIONS = "snapshot_remote_locations";

    /* This table lists the attempts of each cluster snapshot tag. An attempt's
     * catalog rows and bucket references live under "{tag}/{attempt}".
     * There can only be a single committed=true row, and if there is one, all the other attempts are
     * considered garbage which will get cleaned up. */
    static constexpr auto SNAPSHOT_ATTEMPTS = "snapshot_attempts";

    /* This table is used by the Alternator export to S3 code to store the metadata of each
     * export, keyed by its ARN. The node driving an export writes its progress here, and
     * DescribeExport/ListExports read from it. */
    static constexpr auto ALTERNATOR_EXPORT_TO_S3_EXPORTS = "alternator_export_to_s3_exports";

    /* This table is used by the Alternator export to S3 code to make ExportTableToPointInTime
     * idempotent: it maps the client token of a request to the export which that request
     * created. The node accepting a request writes the token here and later looks it up to
     * detect a repeated request. */
    static constexpr auto ALTERNATOR_EXPORT_TO_S3_CLIENT_TOKENS = "alternator_export_to_s3_client_tokens";

    /* This table is used by the Alternator import from S3 code to store the metadata of each
     * import, keyed by its ARN. The node driving an import writes its progress here, and
     * DescribeImport/ListImports read from it. */
    static constexpr auto ALTERNATOR_IMPORT_FROM_S3_IMPORTS = "alternator_import_from_s3_imports";

    /* This table is used by the Alternator import from S3 code to make ImportTable
     * idempotent: it maps the client token of a request to the import which that request
     * created. The node accepting a request writes the token here and later looks it up to
     * detect a repeated request. */
    static constexpr auto ALTERNATOR_IMPORT_FROM_S3_CLIENT_TOKENS = "alternator_import_from_s3_client_tokens";

    static constexpr uint64_t SNAPSHOT_SSTABLES_TTL_SECONDS = std::chrono::seconds(std::chrono::days(3)).count();

    /* Information required to modify/query some system_distributed tables, passed from the caller. */
    struct context {
        /* How many different token owners (endpoints) are there in the token ring? */
        size_t num_token_owners;
    };

    cql3::query_processor& qp() const {
        return _qp;
    }
private:
    cql3::query_processor& _qp;
    service::migration_manager& _mm;
    service::storage_proxy& _sp;

    bool _started = false;
    bool _forced_cdc_timestamps_schema_sync = false;

public:
    static std::vector<schema_ptr> all_distributed_tables();

    system_distributed_keyspace(cql3::query_processor&, service::migration_manager&, service::storage_proxy&);

    future<> start();
    future<> stop();

    bool started() const { return _started; }

    future<> create_cdc_desc(db_clock::time_point, const cdc::topology_description&, context);
    future<bool> cdc_desc_exists(db_clock::time_point, context);

    // Reads and builds generation map - a map from generation timestamps to vector of all stream ids for that generation.
    // Generations with timestamp >= `not_older_than` are returned, plus the one just before it (the straddling generation).
    // Returns empty map if there are no generations with timestamp >= `not_older_than`.
    // NOTE: there's a sibling `read_cdc_for_tablets_versioned_streams`, that reads the same data for tables backed by tablets. The data returned is the same.
    // NOTE: currently used only by alternator
    future<std::map<db_clock::time_point, cdc::streams_version>> cdc_get_versioned_streams(db_clock::time_point not_older_than, context);

    // Read current generation timestamp for the given table. Throws runtime_error (see `cql3::untyped_result_set::one()`) if table not found.
    // NOTE: there's a sibling `read_cdc_for_tablets_current_generation_timestamp` in `system_keyspace`, that does the same for tables backed up by tablets.
    // NOTE: currently used only by alternator
    future<db_clock::time_point> cdc_current_generation_timestamp(context);

private:
    future<> create_tables(std::vector<schema_ptr> tables);
};

/* A row of alternator_import_from_s3_imports. Its schema, with a comment on each column, is in
 * system_distributed_keyspace.cc. processed_size_bytes is null until the import writes its
 * progress; the other counters are read back as 0 if null. For the format of `node_id`, see the comment
 * of its column.
 * This row is not a member of alternator_import_table_helper below, so that alternator/ can forward
 * declare it. */
struct alternator_import_row {
    sstring import_arn;
    sstring client_token;
    sstring request;
    sstring requester_role;
    ::table_id table_id;
    bool target_table_existed = false;
    sstring import_status;
    std::optional<sstring> failure_code;
    std::optional<sstring> failure_message;
    int64_t processed_item_count = 0;
    int64_t imported_item_count = 0;
    int64_t error_count = 0;
    std::optional<int64_t> processed_size_bytes;
    sstring import_id_token;
    db_clock::time_point accepted_at;
    std::optional<db_clock::time_point> completed_at;
    sstring node_id;
};

/* Reads and writes the two Alternator import from S3 tables with CQL statements. It lives here
 * rather than in alternator/, because Alternator has no query_processor of its own, and follows
 * snapshot_table_helper below. The conditional writes use LWT, at QUORUM (ONE with a single token
 * owner). */
class alternator_import_table_helper {
    cql3::query_processor& _qp;
public:
    using import_row = alternator_import_row;

    /* A row of alternator_import_from_s3_client_tokens. */
    struct client_token_row {
        sstring client_token;
        sstring import_arn;
        sstring request;
        sstring node_id;
    };

    /* The columns of an import row that the garbage collector needs to decide whether to collect
     * it. An optional member is unset if the row does not have the column. */
    struct import_summary_row {
        sstring import_arn;
        std::optional<sstring> import_status;
        std::optional<sstring> node_id;
    };

    explicit alternator_import_table_helper(cql3::query_processor&);

    /* Inserts an import row if no row with the same ARN exists. Returns nullopt if it inserted the
     * row, and the existing row if it did not. The table has no default TTL, so the insert sets
     * `ttl`: an UPDATE cannot set the TTL of the row marker. */
    future<std::optional<import_row>> insert_import(const import_row&, std::chrono::seconds ttl);

    /* Writes all non-key columns of an import row, if the row has the status `expected_status` and
     * the node `expected_node_id`. Returns true if it wrote the row. Each write sets `ttl`, because
     * a write without a TTL clears the TTL of the columns it writes. */
    future<bool> update_import(const import_row&, const sstring& expected_status, const sstring& expected_node_id,
            std::chrono::seconds ttl);

    /* Like update_import(), but writes the row only if it still has the status, the node and the
     * progress of `expected`: the three item counters and processed_size_bytes (which may be null;
     * null equals null in an LWT condition). A progress write changes only these, so a running
     * import which wrote its progress since `expected` was read keeps its row. For a garbage
     * collector which takes the row of an import. Returns true if it wrote the row. */
    future<bool> take_import(const import_row&, const import_row& expected, std::chrono::seconds ttl);

    /* Inserts a client token row if no row with the same token exists. Returns nullopt if it
     * inserted the row, and the existing row if it did not. The default TTL of the table (the
     * 8 hours of ClientToken idempotency) applies. */
    future<std::optional<client_token_row>> insert_client_token(const client_token_row&);

    /* Returns the import row of `import_arn`, or nullopt if there is no such row. With `serial`, the
     * read is at SERIAL consistency, on the shard which owns the row: it completes or fences a
     * conditional write of the row which was accepted but not committed (e.g. a progress write of a
     * node which died), so that a conditional write which expects the values read applies. */
    future<std::optional<import_row>> get_import(const sstring& import_arn, bool serial = false) const;

    /* Returns the client token row of `client_token`, or nullopt if there is no such row. With
     * `serial`, the read is at SERIAL consistency, on the shard which owns the row: it decides an
     * insert of the row whose outcome is unknown - it either completes it (always if a quorum
     * accepted it) or fences it, so that it never applies later. */
    future<std::optional<client_token_row>> get_client_token(const sstring& client_token, bool serial = false) const;

    /* Read the whole respective table, with paging, and return the rows for which `keep` returns
     * true, in no specified order. Only those rows are kept in memory, so that a caller which needs
     * a few rows does not hold the whole table. If set, `as` aborts the scan. */
    future<utils::chunked_vector<import_summary_row>> scan_imports(std::function<bool(const import_summary_row&)> keep,
            const seastar::abort_source* as = nullptr) const;
    future<utils::chunked_vector<client_token_row>> scan_client_tokens(std::function<bool(const client_token_row&)> keep,
            const seastar::abort_source* as = nullptr) const;
};

// Restore uses a TTL to expire rows, cluster snapshots/backups don't anymore, they rely on specific
// cleanup mechanisms and/or the operator issued cluster clearsnapshot operation, they pass a TTL of 0.
inline constexpr int32_t snapshot_table_ttl_seconds = std::chrono::duration_cast<std::chrono::seconds>(std::chrono::days(3)).count();

class snapshot_table_helper {
    cql3::query_processor& _qp;
    // The system_distributed keyspace has RF=3, so a cluster with one token owner cannot reach QUORUM
    // there. In such a cluster, QUORUM becomes ONE, as for the CDC tables. Other levels do not change.
    db::consistency_level effective_cl(db::consistency_level cl) const;
public:
    snapshot_table_helper(cql3::query_processor&);

    /* Inserts a single SSTable entry for a given snapshot, keyspace, table, datacenter,
     * and rack. The row is written with the specified TTL (in seconds). Uses consistency
     * level `QUORUM` by default.*/
    future<> insert_snapshot_sstable(sstring snapshot_name, sstring ks, sstring table, sstring dc, sstring rack
        , sstables::sstable_id sstable_id, dht::token first_token, dht::token last_token, sstring toc_name, sstring prefix
        , locator::host_id node, size_t tablet_id, snapshot_state, int64_t repaired_at = {}
        , int64_t data_size = 0, int64_t index_size = 0
        , db::consistency_level cl = db::consistency_level::QUORUM);

    /* Retrieves all SSTable entries for a given snapshot, keyspace, table, datacenter, and rack.
     * If `start_token` and `end_token` are provided, only entries whose `first_token` is in the range [`start_token`, `end_token`] will be returned.
     * Returns a vector of `snapshot_sstable_entry` structs containing `sstable_id`, `first_token`, `last_token`,
     * `toc_name`, and `prefix`. Uses consistency level `QUORUM` by default. */
    future<utils::chunked_vector<snapshot_sstable_entry>> get_snapshot_sstables(sstring snapshot_name, sstring ks, sstring table, sstring dc, sstring rack, db::consistency_level cl = db::consistency_level::QUORUM, std::optional<dht::token> start_token = std::nullopt, std::optional<dht::token> end_token = std::nullopt) const;

    /* Retrieves download progress for a given snapshot, keyspace, table, datacenter, and rack */
    future<snapshot_sstables_progress> get_snapshot_sstables_progress(sstring snapshot_name, sstring ks, sstring table, sstring dc, sstring rack, db::consistency_level cl = db::consistency_level::QUORUM) const;

    /* Retrieves, for one (snapshot, keyspace, table, datacenter, rack) partition, the
     * information needed to clean up the residue of a crashed or failed snapshot
     * attempt. */
    future<utils::chunked_vector<snapshot_sstable_cleanup_entry>> get_snapshot_sstables_for_cleanup(
            std::string_view snapshot_name, std::string_view ks, std::string_view table,
            std::string_view dc, std::string_view rack,
            db::consistency_level cl = db::consistency_level::QUORUM) const;

    /* Retrieves, for one (snapshot, keyspace, table, datacenter) partition,
     * each snapshot_tablets row's clustering key and write timestamp, for
     * collecting a failed attempt's rows. */
    future<utils::chunked_vector<snapshot_tablet_cleanup_entry>> get_snapshot_tablets_for_cleanup(
            std::string_view snapshot_name, std::string_view ks, std::string_view table, std::string_view dc,
            db::consistency_level cl = db::consistency_level::QUORUM) const;

    /* Deletes a single snapshot_tablets row, tombstone pinned at the row's
     * observed write timestamp */
    future<> delete_snapshot_tablet_entry(std::string_view snapshot_name, std::string_view ks, std::string_view table,
            std::string_view dc, dht::token first_token, int64_t write_timestamp,
            db::consistency_level cl = db::consistency_level::QUORUM);

    /* Returns the (keyspace, table) names on the snapshot_tables rows of one
     * name, for finding the tables of a failed attempt, dropped ones included. */
    future<utils::chunked_vector<std::pair<sstring, sstring>>> get_snapshot_schema_rows_for_cleanup(std::string_view snapshot_name,
            db::consistency_level cl = db::consistency_level::QUORUM) const;

    /* Deletes one name's snapshot_keyspaces and snapshot_tables partitions
     * with a tombstone at the given timestamp. */
    future<> delete_snapshot_schema_rows(std::string_view snapshot_name, int64_t write_timestamp,
            db::consistency_level cl = db::consistency_level::QUORUM);

    /* Deletes one name's snapshot_nodes partition with a tombstone at the
     * given timestamp. The rows have no regular column to read a write
     * timestamp from, so the caller picks it; nothing writes under a failed
     * attempt's name again, so a fresh timestamp is safe. */
    future<> delete_snapshot_nodes_rows(std::string_view snapshot_name, int64_t write_timestamp,
            db::consistency_level cl = db::consistency_level::QUORUM);

    /* Deletes a single snapshot_sstables row, tombstone pinned at the row's
     * observed write timestamp, so exactly the observed write dies. */
    future<> delete_snapshot_sstable_entry(std::string_view snapshot_name, std::string_view ks, std::string_view table,
            std::string_view dc, std::string_view rack,
            dht::token first_token, sstables::sstable_id sstable_id, int64_t write_timestamp,
            db::consistency_level cl = db::consistency_level::QUORUM);

    future<> update_sstable_download_status(sstring snapshot_name,
                                            sstring ks,
                                            sstring table,
                                            sstring dc,
                                            sstring rack,
                                            sstables::sstable_id sstable_id,
                                            dht::token start_token,
                                            is_downloaded downloaded) const;

    future<snapshot_remote_location_entry> get_snapshot_remote_location(sstring snapshot_name, sstring datacenter, db::consistency_level cl = db::consistency_level::QUORUM) const;

    /* Inserts multiple SSTable entries for a given snapshot, keyspace, table, datacenter,
     * and rack. 
     */
    future<> insert_snapshot_sstables(std::string_view snapshot_name, std::string_view ks, std::string_view table, std::string_view dc, std::string_view rack
        , std::span<const snapshot_sstable_entry> sstables
        , db::consistency_level cl = db::consistency_level::QUORUM
        , int32_t ttl = snapshot_table_ttl_seconds
    );

    future<> insert_snapshot_sstables(std::string_view snapshot_name, std::string_view ks, std::string_view table, std::string_view dc, std::string_view rack
        , const utils::chunked_vector<snapshot_sstable_entry>& sstables
        , db::consistency_level cl = db::consistency_level::QUORUM
        , int32_t ttl = snapshot_table_ttl_seconds
    );

    /**
     * Inserts a snapshot into system.dist table
     */
    future<> insert_snapshot(const snapshot_entry&, db::consistency_level cl = db::consistency_level::QUORUM);
    /**
     * Find a snapshot entry. 
     */
    future<std::optional<snapshot_entry>> get_snapshot(std::string_view snapshot_name, db::consistency_level cl = db::consistency_level::QUORUM);
    /* Deletes the snapshots row. It is the commit marker of a cluster snapshot,
     * so a clear deletes it last, after everything else of the tag is gone. */
    future<> delete_snapshot_entry(std::string_view snapshot_name, db::consistency_level cl = db::consistency_level::QUORUM);

    /* The row is written before the attempt's RPCs and committed by the coordinator's
     * commit step, which writes it with committed = true.*/
    future<> insert_snapshot_attempt(std::string_view tag, utils::UUID attempt,
            snapshot_attempt_committed committed = snapshot_attempt_committed::no,
            db::consistency_level cl = db::consistency_level::QUORUM);
    future<std::vector<snapshot_attempt_entry>> get_snapshot_attempts(std::string_view tag,
            db::consistency_level cl = db::consistency_level::QUORUM);
    future<> delete_snapshot_attempt(std::string_view tag, utils::UUID attempt,
            db::consistency_level cl = db::consistency_level::QUORUM);
    /* Returns the name of the snapshot attempt as written in the catalog tables, i.e. "{tag}/{attempt}"
       or nullopt when none is committed.*/
    future<std::optional<sstring>> find_committed_snapshot_name(std::string_view tag,
            db::consistency_level cl = db::consistency_level::QUORUM);

    /**
     * Add backup locations to a snapshot
     */
    future<> insert_snapshot_remote_locations(std::span<const snapshot_remote_location_entry> keyspaces, db::consistency_level cl = db::consistency_level::QUORUM, int32_t ttl = snapshot_table_ttl_seconds);

    /**
     * Get all remote locations for snapshot
     */
    future<utils::chunked_vector<snapshot_remote_location_entry>> get_snapshot_remote_locations(std::string_view snapshot_name, db::consistency_level cl = db::consistency_level::QUORUM);

    /**
     * Add keyspaces to a snapshot
     */
    future<> insert_snapshot_keyspaces(std::span<const snapshot_keyspace_entry> keyspaces, db::consistency_level cl = db::consistency_level::QUORUM);

    /**
     * Get all keyspaces in snapshot
     */
    future<utils::chunked_vector<snapshot_keyspace_entry>> get_snapshot_keyspaces(std::string_view snapshot_name, db::consistency_level cl = db::consistency_level::QUORUM);

    /**
     * The storage options the keyspaces of a snapshot had when it was taken, by keyspace name.
     * They are parsed from the CREATE KEYSPACE statements of the snapshot, so they are known
     * after the keyspace or table is dropped.
     */
    future<std::unordered_map<sstring, data_dictionary::storage_options>> get_snapshot_storage_options(std::string_view snapshot_name, db::consistency_level cl = db::consistency_level::QUORUM);

    /**
     * Add tables to a snapshot
     */
    future<> insert_snapshot_tables(std::span<const snapshot_table_entry> tables, db::consistency_level cl = db::consistency_level::QUORUM, int32_t ttl = snapshot_table_ttl_seconds);

    /**
     * Helper to build a snapshot_table_entry describing the current schema of the given table
     */
    snapshot_table_entry make_snapshot_table_entry(std::string_view snapshot_name, const replica::table& table) const;

    /**
     * Get all tables in snapshot, optionally restricted by keyspace
     */
    future<utils::chunked_vector<snapshot_table_entry>> get_snapshot_tables(std::string_view snapshot_name, std::string_view keyspace = {}, std::string_view table = {}, db::consistency_level cl = db::consistency_level::QUORUM);

    /**
     * Add tablets to a snapshot
     */
    future<> insert_snapshot_tablets(std::string_view snapshot_name
        , std::string_view keyspace, std::string_view table, std::string_view datacenter
        , std::span<const snapshot_tablet_entry> tables
        , db::consistency_level cl = db::consistency_level::QUORUM
    );

    /**
     * Get all tablets in snapshot for a given keyspace + table in datacenter
     * TODO: query by range?
     */
    future<utils::chunked_vector<snapshot_tablet_entry>> get_snapshot_tablets(std::string_view snapshot_name
        , std::string_view keyspace, std::string_view table, std::string_view datacenter
        , db::consistency_level cl = db::consistency_level::QUORUM
    );

    future<> insert_snapshot_nodes(std::string_view snapshot_name
        , std::span<const snapshot_node_entry> nodes
        , db::consistency_level cl = db::consistency_level::QUORUM
    );

    /**
     * Get all nodes in snapshot for a given datacenter and optionally rack
     */
    future<utils::chunked_vector<snapshot_node_entry>> get_snapshot_nodes(std::string_view snapshot_name
        , std::string_view datacenter = {}
        , std::string_view rack = {}
        , db::consistency_level cl = db::consistency_level::QUORUM
    );

    /**
     * Helper to write a full snapshot_entries
     */
    future<> insert_snapshot_entries(std::string_view snapshot_name, std::string_view keyspace
        , std::string_view table, std::string_view datacenter, std::string_view rack, locator::host_id
        , const snapshot_entries& entries
        , db::consistency_level cl = db::consistency_level::QUORUM
    );

    /**
     * Helper to write a snapshot's keyspace and table schema rows.
     */
    future<> insert_snapshot_schema_rows(std::string_view snapshot_name
        , std::span<const lw_shared_ptr<replica::table>> tables
        , db::consistency_level cl = db::consistency_level::QUORUM
    );

};

}
