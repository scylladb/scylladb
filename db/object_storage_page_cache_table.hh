/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "schema/schema_fwd.hh"
#include "sstables/component_type.hh"

namespace db {

// The object storage page cache, which is stored in the system_cache.pagecache
// table.
class object_storage_page_cache_table {
public:
    // A node-local keyspace for caches. Unlike the system keyspace, writes
    // to it skip the commitlog, and it may grow very large.
    //
    // Unlike system and system_schema, the other node-local system keyspaces,
    // it isn't listed in system_schema.keyspaces. This matters to management
    // tools which read that table, and expect every keyspace which they don't
    // know to be a user's keyspace - for example, to use
    // NetworkTopologyStrategy: they don't see this one. DESCRIBE KEYSPACES and
    // the REST API do list it.
    static constexpr auto SYSTEM_CACHE = "system_cache";
    static constexpr auto PAGECACHE = "pagecache";

    static schema_ptr schema();
    // The code of an sstable component in the component column of the
    // cache's tables. The codes are stored, so they are fixed, rather than
    // follow the order of sstables::component_type.
    static int8_t encode_component(sstables::component_type component);
};

} // namespace db
