/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

export module scylla:replica.database_fwd;

import std.compat;

export {

namespace replica {

// replica/database.hh
extern "C++" class database;
extern "C++" class keyspace;
extern "C++" class table;
using column_family = table;
extern "C++" class memtable_list;
extern "C++" class keyspace_change;
}

// mutation.hh
extern "C++" class mutation;
extern "C++" class mutation_partition;

// schema/schema.hh
extern "C++" class schema;
extern "C++" class column_definition;
extern "C++" class column_mapping;

// schema_mutations.hh
extern "C++" class schema_mutations;

// keys.hh
extern "C++" class exploded_clustering_prefix;
extern "C++" class partition_key;
extern "C++" class partition_key_view;
extern "C++" class clustering_key_prefix;
extern "C++" class clustering_key_prefix_view;
using clustering_key = clustering_key_prefix;
using clustering_key_view = clustering_key_prefix_view;

// memtable.hh
namespace replica {
extern "C++" class memtable;
}

} // export
