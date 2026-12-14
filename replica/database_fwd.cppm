/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

export module replica.fwd;

import std.compat;

// Attached to the global module: what this declares is defined in
// ordinary headers and translation units.
export extern "C++" {

namespace replica {

// replica/database.hh
class database;
class keyspace;
class table;
using column_family = table;
class memtable_list;
class keyspace_change;
}

// mutation.hh
class mutation;
class mutation_partition;

// schema/schema.hh
class schema;
class column_definition;
class column_mapping;

// schema_mutations.hh
class schema_mutations;

// keys.hh
class exploded_clustering_prefix;
class partition_key;
class partition_key_view;
class clustering_key_prefix;
class clustering_key_prefix_view;
using clustering_key = clustering_key_prefix;
using clustering_key_view = clustering_key_prefix_view;

// memtable.hh
namespace replica {
class memtable;
}

} // export
