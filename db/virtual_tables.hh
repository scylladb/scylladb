/*
 * Modified by ScyllaDB
 * Copyright (C) 2023-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

#pragma once

#include <seastar/core/sharded.hh>
#include <map>
#include "schema/schema_fwd.hh"

namespace replica {
class database;
}

namespace service {
class storage_service;
class raft_group_registry;
class tablet_allocator;
}

namespace gms {
class feature_service;
class gossiper;
}

namespace netw {
class messaging_service;
}

namespace vector_search {
class vector_store_client;
}

namespace db {

class config;
class system_keyspace;
class cluster_config_manager;

future<> initialize_virtual_tables(
    sharded<replica::database>&,
    sharded<service::storage_service>&,
    sharded<gms::gossiper>&,
    sharded<service::raft_group_registry>&,
    sharded<db::system_keyspace>&,
    sharded<service::tablet_allocator>&,
    sharded<netw::messaging_service>&,
    sharded<vector_search::vector_store_client>&,
    db::config&,
    gms::feature_service&,
    sharded<db::cluster_config_manager>&);


class virtual_table;

using virtual_tables_registry_impl = std::map<table_id, std::unique_ptr<virtual_table>>;

// Pimpl to hide virtual_table from the rest of the code
class virtual_tables_registry : public std::unique_ptr<virtual_tables_registry_impl> {
public:
    virtual_tables_registry();
    ~virtual_tables_registry();
};

} // namespace db
