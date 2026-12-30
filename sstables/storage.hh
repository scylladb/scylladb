/*
 * Copyright (C) 2015-present ScyllaDB
 *
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "utils/assert.hh"
#include <filesystem>
#include <fmt/format.h>

#include <seastar/core/file.hh>
#include <seastar/core/fstream.hh>
#include <seastar/core/future.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/sstring.hh>

#include "data_dictionary/storage_options.hh"
#include "schema/schema_fwd.hh"
#include "seastarx.hh"
#include "sstables/shared_sstable.hh"
#include "sstables/table_storage_handle.hh"
#include "sstables/component_type.hh"
#include "sstables/generation_type.hh"
#include "sstables/types.hh"
#include "locator/host_id.hh"
#include "utils/disk-error-handler.hh"
#include "utils/small_vector.hh"

namespace data_dictionary {
class storage_options;
}

namespace db { class config; }

namespace sstables {

enum class sstable_state;
class delayed_commit_changes;
class object_storage_client;
class object_name;
class sstable;
class sstables_manager;
class sstables_registry;
class atomic_deletion;
class entry_descriptor;

class atomic_deletion_impl {
public:
    virtual ~atomic_deletion_impl() = default;
    // Commit the atomic deletion intent to stable storage. On success, all
    // SSTables in the deletion are guaranteed to be eventually deleted. On
    // failure, either all or none of them will be deleted, but never only some
    // of them.
    virtual future<> commit(const std::vector<shared_sstable>&) = 0;
    // Clean up any pending state created by commit() after the physical
    // SSTable deletion has completed.
    virtual future<> finalize() = 0;
};

using object_storage_reference_names = utils::small_vector<sstring, 3>;

// Prefix shared by all native object-storage tables of a bucket. Foreign
// locations carry their own prefix.
inline constexpr std::string_view object_storage_default_prefix = "sstables";

class opened_directory final {
    std::filesystem::path _pathname;
    file _file;

public:
    explicit opened_directory(std::filesystem::path pathname) : _pathname(std::move(pathname)) {};
    explicit opened_directory(const sstring &dir) : _pathname(std::string_view(dir)) {};
    opened_directory(const opened_directory&) = delete;
    opened_directory& operator=(const opened_directory&) = delete;
    opened_directory(opened_directory&&) = default;
    opened_directory& operator=(opened_directory&&) = default;
    ~opened_directory() = default;

    const std::filesystem::path::string_type& native() const noexcept {
        return _pathname.native();
    }

    const std::filesystem::path& path() const noexcept {
        return _pathname;
    }

    future<> sync(io_error_handler error_handler) {
        if (!_file) {
            _file = co_await do_io_check(error_handler, open_directory, _pathname.native());
        }
        co_await do_io_check(error_handler, std::mem_fn(&file::flush), _file);
    };

    future<> close() {
        return _file ? _file.close() : make_ready_future<>();
    }
};

// Distinguishes the two snapshot callers at the type level: a user snapshot
// carries the tag that names it, an incremental backup carries no tag.
using incremental_backup = bool_class<class incremental_backup_tag>;

// The parameters of storage::clone_from(). Not every backend uses all of them,
// see the per-member comments.
struct clone_from_cfg {
    // Tells only if the cluster allows reference sharing. The implementation decides
    // if the components of the source can be shared. Object storage only.
    bool may_use_reference_sharing = false;
    // The id of the backup which holds the source sstable. Object storage only.
    std::string_view backup_id = {};
    // The schema of the destination table. Filesystem storage only: it creates the
    // sstable it streams the components into. Object storage has the schema already.
    schema_ptr schema = {};
    // The handle to the storage of the destination table. Filesystem storage only:
    // the sstable it streams the components into holds it.
    table_storage_handle_ptr table_storage_handle = {};
};

// The parameters of storage::clone().
struct clone_cfg {
    // Leave the clone unsealed, the caller seals it.
    bool leave_unsealed = false;
    // Tells only if the cluster allows reference sharing. The implementation decides
    // if the components of the source can be shared.
    bool may_use_reference_sharing = false;
    // The components which the caller writes itself, they are not cloned. The clone
    // misses them, so the caller must leave it unsealed. Not compatible with sharing.
    std::unordered_set<component_type> excluded_components = {};
    // The sstable_id of the clone, object storage only. If not set, a copied clone
    // gets a new one. Not compatible with sharing: a shared clone keeps the sstable_id
    // of the source.
    std::optional<sstable_id> sid = {};
};

struct clone_data_range_result {
    // See data_subrange_type::data_file_base.
    uint64_t data_file_base;
    std::optional<uint32_t> digest;
};

class storage {
    friend class test;

    // Internal, but can also be used by tests
    virtual future<> change_dir_for_test(sstring nd) {
        SCYLLA_ASSERT(false && "Changing directory not implemented");
    }
    virtual future<> create_links(const sstable& sst, const std::filesystem::path& dir) const {
        SCYLLA_ASSERT(false && "Direct links creation not implemented");
    }
    virtual future<> move(const sstable& sst, sstring new_dir, generation_type generation, delayed_commit_changes* delay) {
        SCYLLA_ASSERT(false && "Direct move not implemented");
    }

public:
    virtual ~storage() {}

    using sync_dir = bool_class<struct sync_dir_tag>; // meaningful only to filesystem storage

    virtual future<> seal(const sstable& sst) = 0;
    virtual future<> snapshot(const sstable& sst, sstring tag, incremental_backup incremental) const = 0;
    virtual future<> finalize_snapshot(const sstable& sst, sstring tag) const = 0;
    // Clones `sst` to a new generation in this storage, which is the storage of `sst`,
    // by linking, copying or sharing its components.
    // `cfg.may_use_reference_sharing` is a hint: storage backends may ignore it
    // and use their natural clone method.
    virtual future<entry_descriptor> clone(sstable& sst, generation_type gen, clone_cfg cfg) const = 0;
    // Clones the backup sstable `src` into this storage. clone() works inside one
    // storage, clone_from() takes the components of `src` from the storage of `src`,
    // so `src` can live in another bucket and use another layout.
    // Object storage copies the components inside the storage, or shares them with
    // `src`, and creates the registry entry and the node reference. Filesystem storage
    // has nothing to copy inside itself, so it streams the components through this node.
    // The clone is not sealed, so the next boot removes the clone of an interrupted
    // restore. The caller seals the clone.
    virtual future<entry_descriptor> clone_from(sstable& src, generation_type gen, clone_from_cfg cfg) const = 0;
    // Creates the Data.db of `dst` from the part of the Data.db of `src` that holds
    // the positions [start, end) of `src`. Both sstables are in this storage. Shares
    // the data with `src` if the storage can, otherwise copies it through this node.
    // The part may be extended to suit the storage. Returns the position of `src`
    // where the Data.db of `dst` begins (see data_subrange_type::data_file_base): at
    // most `start`, at least src.data_file_base(), and a multiple of 4096 and of
    // `alignment` away from src.data_file_base(). `alignment` must be a multiple of
    // 4096.
    //
    // `start` and `end` are file positions of `src` (see sstable::data_file_base()),
    // not sstable_positions.
    //
    // The bytes are those in the storage, below the layers of the file_io_extensions
    // (e.g. encryption), and `dst` reads them at the positions of `src`.
    //
    // Also returns the digest of the data of `dst` at [start, end), if it's
    // available without reading the data again (when it's copied through this node,
    // and isn't transformed by extensions).
    // Replaces the TOC of the unsealed sstable `sst` (see clone_cfg::leave_unsealed)
    // with one listing its _recognized_components. The sstable stays unsealed.
    // Runs in a seastar thread.
    virtual void rewrite_unsealed_toc(sstable& sst) = 0;
    virtual future<clone_data_range_result> clone_data_range(const sstable& src, sstable& dst, uint64_t start, uint64_t end, uint64_t alignment,
            seastar::abort_source& as) const = 0;
    virtual future<> change_state(const sstable& sst, sstable_state to, generation_type generation, delayed_commit_changes* delay) = 0;
    // runs in async context
    virtual void open(sstable& sst) = 0;
    // Records durably that the sstable is deleted. sstable::unlink() marks the
    // sstable for deletion before it calls wipe(). If wipe() leaves all the
    // files on storage, it keeps the mark, and destroy() deletes them.
    // Otherwise, it clears the mark.
    // With `deletion` set, the files must survive until destroy(), because
    // readers may still hold the sstable.
    // Must never return an exceptional future when `deletion` is null:
    // implementations are expected to catch and log any errors internally.
    // With `deletion` set, a failure that may leave the sstable on storage is
    // returned, so the atomic deletion keeps its record of the batch.
    virtual future<> wipe(sstable& sst, const atomic_deletion* deletion = nullptr) noexcept = 0;
    virtual future<file> open_component(const sstable& sst, component_type type, open_flags flags, file_open_options options, bool check_integrity) = 0;
    virtual future<data_sink> make_data_or_index_sink(sstable& sst, component_type type) = 0;
    virtual future<data_source> make_data_or_index_source(sstable& sst, component_type type, file f, uint64_t offset, uint64_t len, file_input_stream_options opt) const = 0;
    virtual future<data_source> make_source(sstable& sst, component_type type, file f, uint64_t offset, uint64_t len, file_input_stream_options opt) const = 0;
    virtual future<data_sink> make_component_sink(sstable& sst, component_type type, open_flags oflags, file_output_stream_options options) = 0;
    // Called when the last reference to the sstable is dropped. Deletes the
    // files of an sstable that is marked for deletion.
    virtual future<> destroy(const sstable& sst) = 0;
    virtual std::unique_ptr<atomic_deletion_impl> make_atomic_deletion_impl() const = 0;
    virtual bool operator==(const storage&) const noexcept = 0;
    // Removes this node's reference to the sstable described by the registry
    // entry, and the component objects if no references remain.
    virtual future<> remove_by_registry_entry(entry_descriptor desc, locator::host_id node_owner) const = 0;
    // Free space available in the underlying storage.
    virtual future<uint64_t> free_space() const = 0;
    virtual future<> unlink_component(const sstable& sst, component_type) noexcept = 0;

    virtual std::string_view prefix() const  = 0;
    virtual sstring component_fqn(const sstable& sst, component_type type) const  = 0;
    virtual future<bool> exists(const sstable& sst, component_type type) const = 0;
    virtual future<bool> exists(const std::string& component_location) const = 0;

    // Returns true if this storage backend uses object storage (S3/GCS).
    // Used to decide per-SSTable whether to clone or byte-stream during tablet migration.
    virtual bool is_object_storage() const = 0;
    // Whether an open file can still be read after its component is deleted.
    virtual bool open_files_survive_deletion() const = 0;
};

std::unique_ptr<sstables::storage> make_storage(sstables_manager& manager, schema_ptr schema, const data_dictionary::storage_options& s_opts, sstable_state state);
future<object_storage_reference_names> list_object_storage_references(object_storage_client& client, sstring bucket, std::string_view prefix, sstable_id sid,
        seastar::abort_source* as = nullptr);

// The bucket prefix the given location resolves to.
sstring object_storage_prefix(const std::optional<sstring>& location);
// The bucket prefix the given storage options resolve to.
sstring object_storage_prefix(const data_dictionary::storage_options::object_storage& os);

// Snapshot reference name, relative to "{prefix}/{sid}/". Single source
// of the format for storage::snapshot() and the helpers below.
sstring object_storage_snapshot_ref_name(std::string_view tag, generation_type gen);

// Backup reference name, relative to "{prefix}/{sid}/". The backup's own
// claim on an sstable, independent of the snapshot references.
sstring object_storage_backup_ref_name(std::string_view backup_id, generation_type gen);

// Deletes one snapshot reference object by its full object name. A missing
// reference is not an error. Only for references on sstables known to be
// alive. A reference that may be the sstable's last claim must go
// through release_object_storage_snapshot_ref() instead.
future<> delete_object_storage_snapshot_ref(object_storage_client& client, object_name ref_name);

// Releases a tag's snapshot references of one sstable by listing
// {prefix}/{sid}/. This function is useful to cover an edge case
// where toc_name got corrupted and we cannot name the
// reference to clean it up, so we use this more expensive method (on a rare error path)
// to make sure we don't leak refs permanently. When no references remain, the
// component objects from the same listing go too.
future<> release_object_storage_snapshot_refs_by_listing(object_storage_client& client,
        const data_dictionary::storage_options::object_storage& os,
        sstable_id sid, std::string_view tag);

// Releases one snapshot reference of an sstable that may no longer be alive.
// Deletes the reference object (missing is not an error), and the component
// objects when no references remain at all.
// `desc` must carry sid, generation, version and format.
future<> release_object_storage_snapshot_ref(object_storage_client& client,
        const data_dictionary::storage_options::object_storage& os,
        std::string_view tag, const entry_descriptor& desc);

// Deletes the component objects of one sstable, forgiving missing objects.
// TOC goes last, so a crash mid-way leaves the sstable discoverable.
// `components` must not contain the TOC.
future<> delete_object_storage_components(object_storage_client& client, sstring bucket,
        sstring prefix, sstable_id sid, std::vector<sstring> components,
        seastar::abort_source* as = nullptr, bool log_errors = false);

// Deletes the component objects of one sstable, forgiving missing objects.
// TOC goes last, so a crash mid-way leaves the sstable discoverable.
future<> delete_object_storage_components(object_storage_client& client, sstring bucket,
        sstring prefix, sstable_id sid, sstable_version_types version,
        seastar::abort_source* as = nullptr, bool log_errors = false);

// Returns the storage options of a table, given the storage options of its
// keyspace. For local storage, they name the directory of the table.
lw_shared_ptr<const data_dictionary::storage_options> make_table_storage_options(const sstables_manager&, const schema&, const data_dictionary::storage_options& keyspace_so);
// Creates the directory of a table in every data directory, see
// get_local_directories().
future<> init_table_directories(const std::vector<std::filesystem::path>& dirs);
future<> init_keyspace_storage(const sstables_manager&, const data_dictionary::storage_options& so, sstring ks_name);

std::vector<std::filesystem::path> get_local_directories(const std::vector<sstring>& data_file_directories, const data_dictionary::storage_options::local& so);

} // namespace sstables
