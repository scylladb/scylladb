/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include <seastar/core/shared_ptr.hh>

#include "db/pitr/pitr.hh"
#include "locator/host_id.hh"
#include "mutation/timestamp.hh"
#include "seastarx.hh"

namespace db {
class cluster_config_manager;
}

namespace sstables {
class object_storage_client;
class storage_manager;
}

/// Where the archive objects are in the object storage, and what they are called.
namespace db::pitr {

/// Where the backup of this cluster, or of another one, is.
struct archive_storage {
    // Inside the directory of the cluster.
    location loc;
    // The client of the endpoint.
    shared_ptr<sstables::object_storage_client> client;
};

/// Where this cluster is backed up, if continuous_backup_location is set. The
/// prefix includes the directory of the cluster.
std::optional<location> current_location(const cluster_config_manager& ccm);
/// Throws if continuous_backup_location isn't set.
archive_storage current_archive_storage(const cluster_config_manager& ccm, sstables::storage_manager& sstm);

/// The key of an object, or of a prefix of objects: adds the location's prefix.
std::string archive_key(const location& loc, std::string_view name);

/// The prefix of all the archive objects. After it, there is a directory for
/// each node that wrote a commitlog.
std::string archive_prefix(const location& loc);
/// The prefix of the archive objects with what this node wrote, those that are
/// late() or the others.
std::string archive_prefix(const location& loc, locator::host_id host, bool late);

/// The version of the format of the small JSON objects: each of them has it as its
/// member `version`. It must be increased only by a change that an old reader
/// can't ignore. New members alone are not such a change. Old backups remain, so
/// a reader must support all the older versions. (The archive objects, which
/// aren't JSON, have archive_format_version.)
inline constexpr int json_format_version = 1;

/// What the name of an archive object, after archive_prefix(), says about it.
/// With this, listing the objects is enough to know which of them a restore
/// needs, and a small object can be read with one request.
struct archive_object_name {
    // See archive_object_id. It is usually the time when the node began to write
    // the object, in milliseconds, but always more than the previous one. The
    // name begins with it, so names sort by it, and it is easy to list only the
    // later objects: see archive_objects_from().
    uint64_t number;
    // The earliest write timestamp in the object, in any table.
    api::timestamp_type min_timestamp;
    // The size of the object in bytes.
    uint64_t size;

    /// Whether the object has a write that is much older than the object, for
    /// example because it was a hint. These objects are in a directory of their
    /// own. So in a list of the others, a restore to an old time can stop soon
    /// after this time, and doesn't read the names of everything that was written
    /// since then.
    bool late() const;
    /// If this is false for an object that isn't late(), then this object and
    /// those after it, except for the late ones, have no writes until this time.
    bool may_have_writes_until(api::timestamp_type until) const;

    std::string to_string() const;
    /// Returns nullopt if this isn't the name of an archive object.
    static std::optional<archive_object_name> parse(std::string_view name);

    bool operator==(const archive_object_name&) const = default;
};

/// The names of the objects with this number or a higher one, and no others, are
/// after this string.
std::string archive_objects_from(uint64_t number);

}
