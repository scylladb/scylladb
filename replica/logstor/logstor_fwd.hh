/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#pragma once

// Forward declarations of the logstor types that replica::database, replica::table and
// replica::compaction_group refer to. Those headers are included nearly everywhere, so they
// declare logstor rather than include it, and only the files that use logstor include it.
// The header also holds the defaults of the logstor options in cluster config.

namespace replica::logstor {

class logstor;
class primary_index;
class logstor_group;
class segment_manager;
class compaction_manager;
class segment_set;
class table_catalog;
struct write_target;
class record_stream_source;
class record_stream_sink;
struct cluster_options;

// The default of the logstor_critical_disk_utilization_level option. A shard uses this level until
// cluster config gives it the level of its node.
inline constexpr double default_critical_disk_utilization_level = 0.9;

// The default of the logstor_critical_memory_utilization_level option. A shard uses this level
// until cluster config gives it the level of its node.
// The level counts the memory of the segment manager and the write buffer, and the space that the
// nodes and entries of the indexes use. It does not count the free space inside the memory segments
// of the index regions, so logstor can take more of the shard memory than the level.
inline constexpr double default_critical_memory_utilization_level = 0.6;

} // namespace replica::logstor
