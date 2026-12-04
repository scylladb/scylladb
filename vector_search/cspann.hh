/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "db/data_listeners.hh"
#include "schema/schema_fwd.hh"
#include "service/migration_listener.hh"
#include "vector_search/cspann_quantizer.hh"
#include "vector_search/vector_store_client.hh"
#include <seastar/core/gate.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/sharded.hh>
#include <unordered_map>

namespace cql3 {
class query_processor;
}

namespace replica {
class database;
}

namespace vector_search {

namespace cspann {

/// Whether the table is the C-SPANN tree of a vector index.
bool is_tree_table(const schema& s);

} // namespace cspann

/// Vector indexes served from tables of the base keyspace instead of the vector store:
/// a tree of k-means partitions with RaBitQ codes, as in CockroachDB's C-SPANN.
///
/// The tree of an index lives in the `<index>_cspann` table, created and dropped with the index.
/// It is built by a scan of the base table and then fed by the writes to the base table.
/// Deletes and updates of indexed rows are not applied to the tree.
class cspann_service final : public seastar::peering_sharded_service<cspann_service>,
                             public service::migration_listener::empty_listener,
                             public db::data_listener {
public:
    struct index_info;
    struct writer;

private:
    cql3::query_processor& _qp;
    replica::database& _db;
    service::migration_notifier& _mn;
    std::unordered_map<table_id, std::vector<lw_shared_ptr<index_info>>> _indexes;
    // Only on shard 0, which applies every change of every tree.
    std::unordered_map<sstring, lw_shared_ptr<writer>> _writers;
    gate _gate;
    semaphore _ann_semaphore;
    vector_store_client& _vsc;
    semaphore _write_semaphore;

public:
    cspann_service(cql3::query_processor& qp, replica::database& db, service::migration_notifier& mn, vector_store_client& vsc);
    ~cspann_service();

    future<> start();
    future<> stop();

    future<std::expected<vector_store_client::primary_keys, vector_store_client::ann_error>> ann(
            schema_ptr schema, sstring index_name, std::vector<float> query, size_t limit, rjson::value filter, abort_source& as);

    void on_before_update_column_family(
            const schema& new_schema, const schema& old_schema, utils::chunked_vector<mutation>& mutations, api::timestamp_type ts) override;
    void on_before_drop_column_family(const schema& s, utils::chunked_vector<mutation>& mutations, api::timestamp_type ts) override;
    void on_update_column_family(const sstring& ks_name, const sstring& cf_name, bool columns_changed) override;
    void on_drop_column_family(const sstring& ks_name, const sstring& cf_name) override;

    void on_write(const schema_ptr& s, const frozen_mutation& m) override;

    bool serves(const schema& s, const sstring& index_name) const;

private:
    lw_shared_ptr<index_info> find_index(const sstring& key) const;
    void refresh_indexes(const schema& s, bool start_builds);
    future<> build(lw_shared_ptr<index_info> idx);
    future<> insert_from_write(sstring writer_key, bytes child, cspann::vector v);
    future<> insert_from_mutation(schema_ptr s, frozen_mutation fm, std::vector<lw_shared_ptr<index_info>> indexes, semaphore_units<> units);
};

} // namespace vector_search
