/*
 * Copyright (C) 2015-present ScyllaDB
 *
 * Modified by ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

#pragma once

#include <seastar/core/shared_ptr.hh>

#include "schema/schema_fwd.hh"
#include "query/query-request.hh"
#include "service/query_state.hh"
#include "cql3/selection/selection.hh"
#include "cql3/query_options.hh"
#include "query_pager.hh"
#include "service/cas_shard.hh"

namespace service {

class storage_proxy;

namespace pager {

class query_pagers {
public:
    static bool may_need_paging(const schema& s, uint32_t page_size, const query::read_command&,
            const dht::partition_range_vector&);
    // Whether the keys in a paging state, which a client can set to anything, can be keys of the table.
    // has_clustering_keys: whether the query returns clustering rows.
    static bool keys_match(const schema&, const paging_state&, bool has_clustering_keys);
    static std::unique_ptr<query_pager> pager(service::storage_proxy& p, schema_ptr,
            shared_ptr<const cql3::selection::selection>,
            service::query_state&,
            const cql3::query_options&,
            lw_shared_ptr<query::read_command>,
            dht::partition_range_vector,
            ::shared_ptr<const cql3::restrictions::select_restrictions> filtering_restrictions = nullptr,
            std::optional<service::cas_shard> cas_shard = {},
            query_function query_function_override = {});
    static ::shared_ptr<query_pager> ghost_row_deleting_pager(schema_ptr,
            shared_ptr<const cql3::selection::selection>,
            service::query_state&,
            const cql3::query_options&,
            lw_shared_ptr<query::read_command>,
            dht::partition_range_vector,
            cql3::cql_stats& stats,
            storage_proxy& proxy,
            db::timeout_clock::duration timeout_duration,
            size_t concurrency);
};

}
}
