/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <string>
#include <optional>
#include <filesystem>
#include <unordered_map>
#include <span>

#include <seastar/core/future.hh>
#include <seastar/core/semaphore.hh>
#include <fmt/core.h>

#include "utils/lister.hh"
#include "utils/s3/creds.hh"
#include "sstables/storage.hh"
#include "sstables/types.hh"

namespace seastar {
class abort_source;
class data_sink;
class data_source;
class file;

}

namespace db {
class object_storage_endpoint_param;
}

namespace utils {
class upload_progress;
}

using namespace seastar;

class memory_data_sink_buffers;
class abstract_lister;

namespace sstables {

using object_storage_attributes = std::unordered_map<sstring, sstring>;

inline constexpr std::string_view object_storage_sstable_version_attribute = "version";
inline constexpr std::string_view object_storage_sstable_format_attribute = "format";

class object_name {
    std::string _name;
public:
    object_name(const object_name&);
    object_name(object_name&&);
    // Designed for consumers that already hold a full "/bucket/object" location and
    // therefore have nothing to format, e.g. sstables::storage::exists(const std::string&).
    explicit object_name(std::string object_location);
    // Used by native backup/restore with externally supplied prefixes
    // following the foreign Scylla Manager bucket layout.
    object_name(std::string_view bucket, std::string_view prefix, std::string_view type);
    object_name(std::string_view bucket, std::string_view prefix, const sstable_id&, std::string_view type);
    object_name(std::string_view bucket, std::string_view object);

    std::string_view bucket() const;
    std::string_view object() const;

    const std::string& str() const {
        return _name;
    }
    operator const std::string&() const {
        return str();
    }
    operator std::string() && {
        return std::move(_name);
    }
};

class object_storage_client {
public:
    virtual ~object_storage_client() = default;

    // The attributes are not defaulted: an object written without them cannot
    // describe itself later, so every caller states whether it has any.  They
    // come directly after the object being written, ahead of the remaining
    // parameters, matching the order the backend clients use.
    virtual future<> put_object(object_name, ::memory_data_sink_buffers bufs, object_storage_attributes, abort_source* = nullptr) = 0;
    virtual future<> copy_object(object_name src, object_name dst, object_storage_attributes, abort_source* = nullptr) = 0;
    virtual future<> delete_object(object_name, abort_source* = nullptr) = 0;
    // Deletes the objects (named relative to the bucket) with as few requests as the backend
    // allows. Not atomic: all objects are attempted, and if some fail, so does the call.
    virtual future<> delete_objects(sstring bucket, std::span<const sstring> objects, abort_source* = nullptr) = 0;
    virtual file make_readable_file(object_name, abort_source* = nullptr) = 0;
    virtual data_sink make_data_upload_sink(object_name, object_storage_attributes, std::optional<unsigned> max_parts_per_piece, abort_source* = nullptr) = 0;
    virtual data_sink make_upload_sink(object_name, object_storage_attributes, abort_source* = nullptr) = 0;
    virtual data_source make_download_source(object_name, abort_source* = nullptr) = 0;
    // Reads only a part of the object, which must not change while it is read.
    // It sends a single GET request, however long the part is, and reads the
    // response only as the caller consumes it. So the source holds a connection
    // until everything was read or it is closed. To avoid a deadlock, a caller
    // that stops reading it must not wait for other requests of the same
    // scheduling group.
    virtual data_source make_ranged_download_source(object_name, uint64_t offset, uint64_t length, abort_source* = nullptr) = 0;
    virtual future<bool> object_exists(object_name name, abort_source* as = nullptr) = 0;
    // Fails with a storage_io_error of ENOENT if the object doesn't exist.
    virtual future<uint64_t> get_object_size(object_name name, abort_source* as = nullptr) = 0;
    virtual future<object_storage_attributes> get_object_metadata(object_name name, abort_source* as = nullptr) = 0;

    // Unlike the other operations, the lister keeps the abort source: it must outlive the lister, until close() resolves.
    // The names are listed in their alphabetical order. If start_after is given, only those after it are listed. Like the prefix, it
    // is relative to the bucket. The object storage finds the first one without going over those before it.
    virtual abstract_lister make_object_lister(std::string bucket, std::string prefix, lister::filter_type, abort_source* = nullptr, std::string start_after = "") = 0;

    virtual future<> upload_file(std::filesystem::path path, object_name, utils::upload_progress& up, seastar::abort_source* = nullptr) = 0;

    virtual void update_config_sync(const db::object_storage_endpoint_param&) = 0;
    virtual void update_group_connections(const s3::group_connections&) = 0;

    virtual future<> close() = 0;
};

using shard_client_factory = std::function<shared_ptr<object_storage_client>()>;

shared_ptr<object_storage_client> make_object_storage_client(const db::object_storage_endpoint_param&, semaphore&, shard_client_factory, s3::group_connections connections = {});

}

template <>
struct fmt::formatter<sstables::object_name> : fmt::formatter<std::string_view> {
    auto format(const sstables::object_name&, fmt::format_context& ctx) const -> decltype(ctx.out());
};
