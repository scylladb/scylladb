/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "storage.hh"

#include <cerrno>
#include <algorithm>
#include <cctype>
#include <boost/algorithm/string.hpp>
#include <boost/algorithm/string/erase.hpp>

#include <exception>
#include <stdexcept>
#include <fmt/std.h>
#include <seastar/core/when_all.hh>
#include <seastar/coroutine/exception.hh>
#include <seastar/coroutine/parallel_for_each.hh>
#include <seastar/coroutine/switch_to.hh>
#include <seastar/util/file.hh>
#include <seastar/util/closeable.hh>

#include "db/config.hh"
#include "db/extensions.hh"
#include "sstables/exceptions.hh"
#include "sstables/object_storage_client.hh"
#include "sstables/object_storage_page_cache_compaction.hh"
#include "sstables/object_storage_page_cache_file.hh"
#include "sstables/object_storage_page_cache_geometry.hh"
#include "sstables/object_storage_page_cache_source.hh"
#include "sstables/sstable_directory.hh"
#include "sstables/sstables_manager.hh"
#include "sstables/sstable_version.hh"
#include "sstables/integrity_checked_file_impl.hh"
#include "sstables/writer.hh"
#include "utils/assert.hh"
#include "utils/error_injection.hh"
#include "utils/lister.hh"
#include "utils/overloaded_functor.hh"
#include "utils/memory_data_sink.hh"
#include "utils/s3/client.hh"
#include "utils/exceptions.hh"
#include "utils/to_string.hh"
#include "utils/checked-file-impl.hh"
#include "utils/io-wrappers.hh"

namespace sstables {

// cannot define these classes in an anonymous namespace, as we need to
// declare these storage classes as "friend" of class sstable
class filesystem_storage final : public sstables::storage {
    mutable opened_directory _base_dir;
    mutable opened_directory _dir;
    std::optional<std::filesystem::path> _temp_dir; // Valid while the sstable is being created, until sealed

private:
    enum class link_mode {
        default_mode,
        mark_for_removal,
        leave_unsealed,
    };

    template <typename Comp>
    requires std::is_same_v<Comp, component_type> || std::is_same_v<Comp, sstring>
    static auto filename(const sstable& sst, sstring dir, generation_type gen, Comp comp) {
        return sstable::filename(dir, sst._schema->ks_name(), sst._schema->cf_name(), sst._version, gen, sst._format, comp);
    }

    future<> check_create_links_replay(const sstable& sst, const sstring& dst_dir, generation_type dst_gen, const std::vector<std::pair<sstables::component_type, sstring>>& comps) const;
    future<> remove_temp_dir();
    // Removes the files of an sstable whose TOC is renamed to `new_toc_name`.
    future<> remove_files(const sstable& sst, const sstring& new_toc_name, sync_dir sync);
    future<> remove_temp_dir_of_unsealed() noexcept;
    virtual future<> create_links(const sstable& sst, const std::filesystem::path& dir) const override;
    future<> create_links_common(const sstable& sst, sstring dst_dir, generation_type dst_gen, link_mode mode,
            const std::unordered_set<component_type>& excluded_components = {}) const;
    future<> touch_temp_dir(const sstable& sst);
    future<> move(const sstable& sst, sstring new_dir, generation_type generation, delayed_commit_changes* delay) override;
    future<> rename_new_file(const sstable& sst, sstring from_name, sstring to_name) const;

    future<> change_dir(sstring new_dir) {
        auto old_dir = std::exchange(_dir, opened_directory(new_dir));
        return old_dir.close();
    }

    virtual future<> change_dir_for_test(sstring nd) override {
        return change_dir(nd);
    }

public:
    explicit filesystem_storage(sstring dir, sstable_state state)
        : _base_dir(dir)
        , _dir(make_path(dir, state))
    {}

    virtual future<> seal(const sstable& sst) override;
    virtual future<> snapshot(const sstable& sst, sstring tag, incremental_backup incremental) const override;
    virtual future<> finalize_snapshot(const sstable& sst, sstring tag) const override;
    virtual future<entry_descriptor> clone(sstable& sst, generation_type gen, clone_cfg cfg) const override;
    virtual future<entry_descriptor> clone_from(sstable& remote, generation_type gen, clone_from_cfg cfg) const override;
    virtual future<> change_state(const sstable& sst, sstable_state state, generation_type generation, delayed_commit_changes* delay) override;
    // runs in async context
    virtual void open(sstable& sst) override;
    virtual future<> wipe(sstable& sst, const atomic_deletion* deletion = nullptr) noexcept override;
    virtual future<file> open_component(const sstable& sst, component_type type, open_flags flags, file_open_options options, bool check_integrity) override;
    virtual future<data_sink> make_data_or_index_sink(sstable& sst, component_type type) override;
    future<data_source> make_data_or_index_source(sstable& sst, component_type type, file f, uint64_t offset, uint64_t len, file_input_stream_options opt,
            populate_disk_cache populate, reader_permit permit) const override;
    future<data_source> make_source(sstable& sst, component_type type, file f, uint64_t offset, uint64_t len, file_input_stream_options opt) const override;
    virtual future<data_sink> make_component_sink(sstable& sst, component_type type, open_flags oflags, file_output_stream_options options) override;
    virtual future<> destroy(const sstable& sst) override;
    virtual std::unique_ptr<atomic_deletion_impl> make_atomic_deletion_impl() const override;
    virtual bool operator==(const storage&) const noexcept override;
    virtual future<> remove_by_registry_entry(entry_descriptor desc, locator::host_id node_owner) const override;
    virtual future<uint64_t> free_space() const override {
        return seastar::fs_avail(prefix());
    }
    virtual future<> unlink_component(const sstable& sst, component_type) noexcept override;
    future<size_t> num_references(const sstable& sst) const override;

    virtual std::string_view prefix() const override { return _dir.native(); }
    sstring component_fqn(const sstable& sst, component_type type) const override {
        return sst.get_filename(type).format();
    }
    bool is_object_storage() const override { return false; }
    future<bool> exists(const sstable& sst, component_type type) const override {
        return exists(sst.get_filename(type).format());
    }
    future<bool> exists(const std::string& component_location) const override {
        return file_exists(component_location);
    }
};

future<data_sink> filesystem_storage::make_data_or_index_sink(sstable& sst, component_type type) {
    file_output_stream_options options;
    options.buffer_size = sst.sstable_buffer_size;
    options.write_behind = 10;

    SCYLLA_ASSERT(
        type == component_type::Data
        || type == component_type::Index
        || type == component_type::Rows
        || type == component_type::Partitions);
    switch (type) {
        case component_type::Data:
            return make_file_data_sink(std::move(sst._data_file), options);
        case component_type::Index:
            return make_file_data_sink(std::move(sst._index_file), options);
        case component_type::Rows:
            return make_file_data_sink(std::move(sst._rows_file), options);
        case component_type::Partitions:
            return make_file_data_sink(std::move(sst._partitions_file), options);
        default:
            abort();
    }
}

future<data_source> filesystem_storage::make_data_or_index_source(sstable& sst, component_type type, file f, uint64_t offset, uint64_t len, file_input_stream_options opt,
        populate_disk_cache, reader_permit) const {
    SCYLLA_ASSERT(type == component_type::Data || type == component_type::Index);
    co_return co_await make_source(sst, type, std::move(f), offset, len, std::move(opt));
}

future<data_source> filesystem_storage::make_source(sstable&, component_type type, file f, uint64_t offset, uint64_t len, file_input_stream_options opt) const {
    co_return make_file_data_source(std::move(f), offset, len, std::move(opt));
}

future<data_sink> filesystem_storage::make_component_sink(sstable& sst, component_type type, open_flags oflags, file_output_stream_options options) {
    return sst.new_sstable_component_file(sst._write_error_handler, type, oflags).then([options = std::move(options)] (file f) mutable {
        return make_file_data_sink(std::move(f), std::move(options));
    });
}

static future<file> open_sstable_component_file_non_checked(std::string_view name, open_flags flags, file_open_options options,
        bool check_integrity) noexcept {
    if (flags != open_flags::ro && check_integrity) {
        return open_integrity_checked_file_dma(name, flags, options);
    }
    return open_file_dma(name, flags, options);
}

future<> filesystem_storage::rename_new_file(const sstable& sst, sstring from_name, sstring to_name) const {
    return sst.sstable_write_io_check(rename_file, from_name, to_name, rename_flags::none).handle_exception([from_name, to_name] (std::exception_ptr ep) {
        sstlog.error("Could not rename SSTable component {} to {}. Found exception: {}", from_name, to_name, ep);
        return make_exception_future<>(ep);
    });
}

static future<file> maybe_wrap_file(const sstable& sst, component_type type, open_flags flags, future<file> f) {
    if (type != component_type::TOC && type != component_type::TemporaryTOC) {
        for (auto * ext : sst.manager().file_io_extensions()) {
            f = with_file_close_on_failure(std::move(f), [ext, &sst, type, flags] (file f) {
               return ext->wrap_file(sst, type, f, flags).then([f](file nf) mutable {
                   return nf ? nf : std::move(f);
               });
            });
        }
    }
    return f;
}

static future<file> maybe_wrap_file(const sstable& sst, component_type type, open_flags flags, file f) {
    return maybe_wrap_file(sst, type, flags, make_ready_future<file>(std::move(f)));
}

future<file> filesystem_storage::open_component(const sstable& sst, component_type type, open_flags flags, file_open_options options, bool check_integrity) {
    auto create_flags = open_flags::create | open_flags::exclusive;
    auto readonly = (flags & create_flags) != create_flags;
    auto tgt_dir = !readonly && _temp_dir ? *_temp_dir : _dir.path();
    auto name = tgt_dir / sst.component_basename(type);

    co_await utils::get_local_injector().inject("sstable_open_component/pause_after_path", utils::wait_for_message(std::chrono::seconds(5)));

    auto f = open_sstable_component_file_non_checked(name.native(), flags, options, check_integrity);

    if (!readonly) {
        f = with_file_close_on_failure(std::move(f), [this, &sst, type, name = std::move(name)] (file fd) mutable {
            return rename_new_file(sst, name.native(), fmt::to_string(sst.filename(type))).then([fd = std::move(fd)] () mutable {
                return make_ready_future<file>(std::move(fd));
            });
        });
    }

    co_return co_await maybe_wrap_file(sst, type, flags, std::move(f));
}

void filesystem_storage::open(sstable& sst) {
    touch_temp_dir(sst).get();

    // Writing TOC content to temporary file.
    // If creation of temporary TOC failed, it implies that that boot failed to
    // delete a sstable with temporary for this column family, or there is a
    // sstable being created in parallel with the same generation.
    file_output_stream_options options;
    options.buffer_size = 4096;
    auto sink = make_component_sink(sst, component_type::TemporaryTOC,
                                    open_flags::wo |
                                    open_flags::create |
                                    open_flags::exclusive,
                                    options).get();
    auto w = std::make_unique<crc32_digest_file_writer>(std::move(sink), sst.sstable_buffer_size, component_name(sst, component_type::TemporaryTOC));

    bool toc_exists = file_exists(fmt::to_string(sst.filename(component_type::TOC))).get();
    if (toc_exists) {
        // TOC will exist at this point if write_components() was called with
        // the generation of a sstable that exists.
        w->close();
        remove_file(fmt::to_string(sst.filename(component_type::TemporaryTOC))).get();
        throw std::runtime_error(format("SSTable write failed due to existence of TOC file for generation {} of {}.{}", sst._generation, sst._schema->ks_name(), sst._schema->cf_name()));
    }

    sst.write_toc(std::move(w));

    // Flushing parent directory to guarantee that temporary TOC file reached
    // the disk.
    _dir.sync(sst._write_error_handler).get();
}

future<> filesystem_storage::seal(const sstable& sst) {
    // SSTable sealing is about renaming temporary TOC file after guaranteeing
    // that each component reached the disk safely.
    co_await remove_temp_dir();
    // Guarantee that every component of this sstable reached the disk.
    co_await _dir.sync(sst._write_error_handler);
    // Rename TOC because it's no longer temporary.
    co_await sst.sstable_write_io_check(rename_file, fmt::to_string(sst.filename(component_type::TemporaryTOC)), fmt::to_string(sst.filename(component_type::TOC)), rename_flags::none);
    co_await _dir.sync(sst._write_error_handler);
    // If this point was reached, sstable should be safe in disk.
    sstlog.debug("SSTable with generation {} of {}.{} was sealed successfully.", sst._generation, sst._schema->ks_name(), sst._schema->cf_name());
}

future<> filesystem_storage::touch_temp_dir(const sstable& sst) {
    if (_temp_dir) {
        co_return;
    }
    auto tmp = _dir.path() / fmt::format("{}{}", sst._generation, tempdir_extension);
    sstlog.trace("Touching temp_dir={}", tmp);
    co_await sst.sstable_touch_directory_io_check(tmp);
    _temp_dir = std::move(tmp);
}

future<> filesystem_storage::remove_temp_dir() {
    if (!_temp_dir) {
        co_return;
    }
    sstlog.trace("Removing temp_dir={}", _temp_dir);
    try {
        co_await remove_file(_temp_dir->native());
    } catch (...) {
        sstlog.error("Could not remove temporary directory: {:t}", std::current_exception());
        throw;
    }

    _temp_dir.reset();
}

static bool is_same_file(const seastar::stat_data& sd1, const seastar::stat_data& sd2) noexcept {
    return sd1.device_id == sd2.device_id && sd1.inode_number == sd2.inode_number;
}

static future<bool> same_file(sstring path1, sstring path2) noexcept {
    return when_all_succeed(file_stat(std::move(path1)), file_stat(std::move(path2))).then_unpack([] (seastar::stat_data sd1, seastar::stat_data sd2) {
        return is_same_file(sd1, sd2);
    });
}

// support replay of link by considering link_file EEXIST error as successful when the newpath is hard linked to oldpath.
future<> idempotent_link_file(sstring oldpath, sstring newpath) noexcept {
    bool exists = false;
    std::exception_ptr ex;
    try {
        co_await link_file(oldpath, newpath);
    } catch (const std::system_error& e) {
        ex = std::current_exception();
        exists = (e.code().value() == EEXIST);
    } catch (...) {
        ex = std::current_exception();
    }
    if (!ex) {
        co_return;
    }
    if (exists && (co_await same_file(oldpath, newpath))) {
        co_return;
    }
    co_await coroutine::return_exception_ptr(std::move(ex));
}

// Check is the operation is replayed, possibly when moving sstables
// from staging to the base dir, for example, right after create_links completes,
// and right before deleting the source links.
// We end up in two valid sstables in this case, so make create_links idempotent.
future<> filesystem_storage::check_create_links_replay(const sstable& sst, const sstring& dst_dir, generation_type dst_gen,
        const std::vector<std::pair<sstables::component_type, sstring>>& comps) const {
    return parallel_for_each(comps, [this, &sst, &dst_dir, dst_gen] (const auto& p) mutable -> future<> {
        auto comp = p.second;
        auto src = filename(sst, _dir.native(), sst._generation, comp);
        auto dst = filename(sst, dst_dir, dst_gen, comp);
        if (co_await file_exists(dst)) {
            future<bool> fut = co_await coroutine::as_future(same_file(src, dst));
            if (fut.failed()) {
                auto eptr = fut.get_exception();
                sstlog.error("Error while linking SSTable: {} to {}: {}", src, dst, eptr);
                co_await coroutine::return_exception_ptr(std::move(eptr));
            }
            auto same = fut.get();
            if (!same) {
                auto msg = format("Error while linking SSTable: {} to {}: File exists", src, dst);
                sstlog.error("{}", msg);
                co_await coroutine::return_exception(malformed_sstable_exception(msg));
            }
        }
    });
}

/// create_links_common links all component files from the sstable directory to
/// the given destination directory, using the provided generation.
///
/// It first checks if this is a replay of a previous
/// create_links call, by testing if the destination names already
/// exist, and if so, if they point to the same inodes as the
/// source names.  Otherwise, we return an error.
/// This is an indication that something went wrong.
///
/// Creating the links is done by:
/// First, linking the source TOC component to the destination TemporaryTOC,
/// to mark the destination for rollback, in case we crash mid-way.
/// Then, all components are linked.
///
/// Note that if scylla crashes at this point, the destination SSTable
/// will have both a TemporaryTOC file and a regular TOC file.
/// It should be deleted on restart, thus rolling the operation backwards.
///
/// Eventually, if \c mark_for_removal is unset, the destination
/// TemporaryTOC is removed, to "commit" the destination sstable;
///
/// Otherwise, if \c mark_for_removal is set, the TemporaryTOC at the destination
/// is moved to the source directory to mark the source sstable for removal,
/// thus atomically toggling crash recovery from roll-back to roll-forward.
///
/// Similar to the scenario described above, crashing at this point
/// would leave the source sstable marked for removal, possibly
/// having both a TemporaryTOC file and a regular TOC file, and
/// then the source sstable should be deleted on restart, rolling the
/// operation forward.
///
/// Note that idempotent versions of link_file and rename_file
/// are used.  These versions handle EEXIST errors that may happen
/// when the respective operations are replayed.
///
/// \param sst - the sstable to work on
/// \param dst_dir - the destination directory.
/// \param generation - the generation of the destination sstable
/// \param mode - what will be done after all components were linked
///     mark_for_removal - mark the sstable for removal after linking it to the destination dst_dir
///     leave_unsealed - leaves the destination sstable unsealed
/// \param excluded_components - the components which are not linked
future<> filesystem_storage::create_links_common(const sstable& sst, sstring dst_dir, generation_type generation, link_mode mode,
        const std::unordered_set<component_type>& excluded_components) const {
    // They're mutually exclusive, so we can assume only one is set.
    bool mark_for_removal = mode == link_mode::mark_for_removal;
    bool leave_unsealed = mode == link_mode::leave_unsealed;
    sstlog.trace("create_links: {} -> {} generation={} mark_for_removal={} excluded={}", sst.get_filename(), dst_dir, generation, mark_for_removal, excluded_components);
    auto comps = sst.all_components();
    std::erase_if(comps, [&excluded_components] (const auto& p) { return excluded_components.contains(p.first); });
    co_await check_create_links_replay(sst, dst_dir, generation, comps);
    // TemporaryTOC is always first, TOC is always last
    auto dst = filename(sst, dst_dir, generation, component_type::TemporaryTOC);
    co_await sst.sstable_write_io_check(idempotent_link_file, fmt::to_string(sst.filename(component_type::TOC)), std::move(dst));
    auto dir = opened_directory(dst_dir);
    co_await dir.sync(sst._write_error_handler);
    co_await parallel_for_each(comps, [this, &sst, &dst_dir, generation, leave_unsealed] (auto p) {
        // Skips the linking of TOC file if the destination will be left unsealed.
        if (leave_unsealed && p.first == component_type::TOC) {
            return make_ready_future<>();
        }
        auto src = filename(sst, _dir.native(), sst._generation, p.second);
        auto dst = filename(sst, dst_dir, generation, p.second);
        return sst.sstable_write_io_check(idempotent_link_file, std::move(src), std::move(dst));
    });
    co_await dir.sync(sst._write_error_handler);
    auto dst_temp_toc = filename(sst, dst_dir, generation, component_type::TemporaryTOC);
    if (mark_for_removal) {
        // Now that the source sstable is linked to new_dir, mark the source links for
        // deletion by leaving a TemporaryTOC file in the source directory.
        auto src_temp_toc = filename(sst, _dir.native(), sst._generation, component_type::TemporaryTOC);
        co_await sst.sstable_write_io_check(rename_file, std::move(dst_temp_toc), std::move(src_temp_toc), rename_flags::none);
        co_await _dir.sync(sst._write_error_handler);
    } else if (!leave_unsealed) {
        // Now that the source sstable is linked to dir, remove
        // the TemporaryTOC file at the destination.
        // This is bypassed if destination will be left unsealed.
        co_await sst.sstable_write_io_check(remove_file, std::move(dst_temp_toc));
    }
    co_await dir.sync(sst._write_error_handler);
    co_await dir.close();
    sstlog.trace("create_links: {} -> {} generation={}: done", sst.get_filename(), dst_dir, generation);
}

future<> filesystem_storage::create_links(const sstable& sst, const std::filesystem::path& dir) const {
    return create_links_common(sst, dir.native(), sst._generation, link_mode::default_mode);
}

future<> filesystem_storage::snapshot(const sstable& sst, sstring tag, incremental_backup incremental) const {
    auto name = incremental ? sstring("backups") : seastar::format("{}/{}", sstables::snapshots_dir, tag);
    std::filesystem::path snapshot_dir = _base_dir.path() / name;
    co_await sst.sstable_touch_directory_io_check(snapshot_dir);
    co_await create_links_common(sst, snapshot_dir.native(), sst._generation, link_mode::default_mode);
}

future<> filesystem_storage::finalize_snapshot(const sstable& sst, sstring tag) const {
    return make_ready_future<>();
}

future<entry_descriptor> filesystem_storage::clone(sstable& sst, generation_type gen, clone_cfg cfg) const {
    sstlog.debug("Cloning {} dir={} generation={} leave_unsealed={} excluded={}", sst.get_filename(), _dir.path().native(), gen, cfg.leave_unsealed, cfg.excluded_components);
    co_await create_links_common(sst, _dir.path().native(), gen, cfg.leave_unsealed ? link_mode::leave_unsealed : link_mode::default_mode, cfg.excluded_components);
    auto desc = sst.get_descriptor(component_type::TOC);
    desc.generation = gen;
    desc.state = sst.state();
    co_return desc;
}

future<entry_descriptor> filesystem_storage::clone_from(sstable& remote, generation_type gen, clone_from_cfg cfg) const {
    // A backup sstable is never on the filesystem of the restored table, so there is
    // nothing to clone inside this storage. Stream the components down instead.
    constexpr auto foptions = file_open_options{.extent_allocation_size_hint = 32_MiB, .sloppy_size = true};
    constexpr auto stream_options = file_output_stream_options{.buffer_size = 128_KiB, .write_behind = 10};
    auto components = remote.all_components();

    utils::get_local_injector().inject("fail_download_sstable", [] { throw std::runtime_error("Failing sstable download"); });
    co_await utils::get_local_injector().inject("pause_download_sstable", utils::wait_for_message(std::chrono::seconds(60)));

    // Move the TOC to the front to be processed first since `sstables::create_stream_sink` takes care
    // of creating behind the scene TemporaryTOC instead of usual one. This assures that in case of failure
    // this partially created SSTable will be cleaned up properly at some point.
    auto toc_it = std::ranges::find_if(components, [](const auto& component) { return component.first == component_type::TOC; });
    if (toc_it != components.begin()) {
        swap(*toc_it, components.front());
    }

    // Ensure the Scylla component is processed second.
    //
    // The sstable_sink->output() call for each component may invoke load_metadata()
    // and save_metadata(), but these functions only operate correctly if the Scylla
    // component file already exists on disk. If the Scylla component is written first,
    // load_metadata()/save_metadata() become no-ops, leaving the original Scylla
    // component (with outdated metadata) untouched.
    //
    // By placing the Scylla component second, we guarantee that:
    //   1) The first component (TOC) is written and the Scylla component file already
    //      exists on disk when subsequent output() calls happen.
    //   2) Later output() calls will overwrite the Scylla component with the correct,
    //      updated metadata.
    //
    // In short: Scylla must be written second so that all following output() calls
    // can properly update its metadata instead of silently skipping it.
    auto scylla_it = std::ranges::find_if(components, [](const auto& component) { return component.first == component_type::Scylla; });
    if (scylla_it != std::next(components.begin())) {
        swap(*scylla_it, *std::next(components.begin()));
    }

    auto files = co_await remote.readable_file_for_all_components();
    for (auto it = components.cbegin(); it != components.cend(); ++it) {
        try {
            auto descriptor = remote.get_descriptor(it->first);
            descriptor.generation = gen;
            auto sstable_sink =
                sstables::create_stream_sink(cfg.schema,
                                             remote.manager(),
                                             cfg.table_storage_handle,
                                             sstables::sstable_state::normal,
                                             descriptor,
                                             sstables::sstable_stream_sink_cfg{.last_component = std::next(it) == components.cend(), .leave_unsealed = true});
            auto out = co_await sstable_sink->output(foptions, stream_options);

            // The components are copied as-is, including the Data component: a
            // compressed Data.db must stay compressed, so no decompressing or
            // checksumming stream is wanted, and make_source() gives the raw bytes.
            const auto fis_options = file_input_stream_options{.buffer_size = 128_KiB, .read_ahead = 2};
            input_stream<char> src(co_await remote.get_storage().make_source(remote, it->first, files.at(it->first), 0, std::numeric_limits<size_t>::max(), fis_options));

            std::exception_ptr eptr;
            try {
                co_await seastar::copy(src, out);
            } catch (...) {
                eptr = std::current_exception();
                sstlog.info("Error downloading SSTable component {}. Reason: {}", it->first, eptr);
            }
            co_await src.close();
            co_await out.close();
            if (eptr) {
                co_await sstable_sink->abort();
                std::rethrow_exception(eptr);
            }
            if (co_await sstable_sink->close()) {
                // The new sstable takes its sstable_id from the streamed Scylla.db, so
                // leave the descriptor's one unset.
                co_return sstables::entry_descriptor(gen, {}, descriptor.version, descriptor.format,
                        sstables::component_type::TOC, sstables::sstable_state::normal);
            }
        } catch (...) {
            sstlog.info("Error downloading SSTable component {}. Reason: {:t}", it->first, std::current_exception());
            throw;
        }
    }
    throw std::logic_error("SSTable must have at least one component");
}

future<> filesystem_storage::move(const sstable& sst, sstring new_dir, generation_type new_generation, delayed_commit_changes* delay_commit) {
    utils::get_local_injector().inject("filesystem_storage_move/entered", [] {});
    co_await touch_directory(new_dir);
    sstring old_dir = _dir.native();
    sstlog.debug("Moving {} old_generation={} to {} new_generation={} do_sync_dirs={}",
            sst.get_filename(), sst._generation, new_dir, new_generation, delay_commit == nullptr);
    co_await create_links_common(sst, new_dir, new_generation, link_mode::mark_for_removal);
    co_await change_dir(new_dir);
    generation_type old_generation = sst._generation;
    co_await coroutine::parallel_for_each(sst.all_components(), [&sst, old_generation, old_dir] (auto p) {
        return sst.sstable_write_io_check(remove_file, filename(sst, old_dir, old_generation, p.second));
    });
    auto temp_toc = sstable_version_constants::get_component_map(sst._version).at(component_type::TemporaryTOC);
    co_await sst.sstable_write_io_check(remove_file, filename(sst, old_dir, old_generation, temp_toc));
    if (delay_commit == nullptr) {
        co_await when_all(sst.sstable_write_io_check(sync_directory, old_dir), _dir.sync(sst._write_error_handler)).discard_result();
    } else {
        delay_commit->_dirs.insert(old_dir);
        delay_commit->_dirs.insert(new_dir);
    }
}

future<> filesystem_storage::change_state(const sstable& sst, sstable_state state, generation_type new_generation, delayed_commit_changes* delay_commit) {
    auto to = state_to_dir(state);
    auto path = _dir.path();
    auto current = path.filename().native();

    // Moving between states means moving between basedir/state subdirectories.
    // However, normal state maps to the basedir itself and thus there's no way
    // to check if current is normal_dir. The best that can be done here is to
    // check that it's not anything else
    if (current == staging_dir || current == upload_dir || current == quarantine_dir) {
        if (to == quarantine_dir && current != staging_dir) {
            // Legacy exception -- quarantine from anything but staging
            // moves to the current directory quarantine subdir
            path = path / to;
        } else {
            path = path.parent_path() / to;
        }
    } else {
        current = normal_dir;
        path = path / to;
    }

    if (current == to) {
        co_return; // Already there
    }

    sstlog.info("Moving sstable {} to {}", sst.get_filename(), path);
    co_await move(sst, path.native(), std::move(new_generation), delay_commit);
}

static inline fs::path parent_path(const sstring& fname) {
    return fs::canonical(fs::path(fname)).parent_path();
}

future<> filesystem_storage::remove_files(const sstable& sst, const sstring& new_toc_name, sync_dir sync) {
    auto dir_name = parent_path(new_toc_name);

    co_await coroutine::parallel_for_each(sst.all_components(), [&sst, &dir_name] (auto component) -> future<> {
        if (component.first == component_type::TOC) {
            // already renamed
            co_return;
        }

        auto fname = filename(sst, dir_name.native(), sst._generation, component.second);
        try {
            co_await sst.sstable_write_io_check(remove_file, fname);
        } catch (...) {
            if (!is_system_error_errno(ENOENT)) {
                throw;
            }
            sstlog.debug("Forgiving ENOENT when deleting file {}", fname);
        }
    });
    // TemporaryHashes is not tracked in recognized_components (and thus
    // not in all_components()), because it is a transient file created
    // during SSTable writing and removed before sealing.  If the write
    // failed before sealing, the file may still be on disk and must be
    // cleaned up explicitly.
    // The component is only defined for the `ms` sstable format; for
    // older formats it is absent from the component map and looking up
    // its filename would throw std::out_of_range.
    // Use file_exists() to avoid a C++ exception on the common path
    // where the file was already removed before sealing.
    if (sstable_version_constants::get_component_map(sst.get_version()).contains(component_type::TemporaryHashes)) {
        auto temp_hashes = filename(sst, dir_name.native(), sst._generation, component_type::TemporaryHashes);
        if (co_await file_exists(temp_hashes)) {
            co_await sst.sstable_write_io_check(remove_file, std::move(temp_hashes));
        }
    }
    if (sync) {
        co_await sst.sstable_write_io_check(sync_directory, dir_name.native());
    }
    co_await sst.sstable_write_io_check(remove_file, new_toc_name);
}

future<> filesystem_storage::remove_temp_dir_of_unsealed() noexcept {
    if (_temp_dir) {
        try {
            co_await recursive_remove_directory(*_temp_dir);
            _temp_dir.reset();
        } catch (...) {
            sstlog.warn("Exception when deleting temporary sstable directory {}: {:t}", *_temp_dir, std::current_exception());
        }
    }
}

future<> filesystem_storage::wipe(sstable& sst, const atomic_deletion* deletion) noexcept {
    auto sync = deletion ? sync_dir::no : sync_dir::yes;
    // We must be able to generate toc_filename()
    // in order to delete the sstable.
    // Running out of memory here will terminate.
    auto name = [&sst] () noexcept {
        memory::scoped_critical_alloc_section _;
        return fmt::to_string(sst.toc_filename());
    }();

    // unlink() set the mark. It stays only if the TOC is renamed to a
    // temporary TOC and all the other files are left for destroy() to remove.
    std::exception_ptr ex;
    try {
        auto new_toc_name = co_await make_toc_temporary(name, sync);
        if (new_toc_name.empty()) {
            // There is nothing to delete.
            sst.unmark_for_deletion();
        } else {
            // An atomic deletion removes sstables from a table, but readers that
            // hold an sstable can still open its components by name. So their
            // files are removed only by destroy(), when the last reference is
            // dropped. The temporary TOC records the intent: the startup scan
            // removes an sstable with a temporary TOC, so a crash before
            // destroy() can't bring the sstable back.
            //
            // Other callers own the sstable, and may rely on its files being gone
            // when unlink() returns, e.g. before a rescan of the upload directory.
            if (!deletion) {
                // Clear the mark before the first file is removed, so that it
                // never stays on an sstable with some of its files gone. If the
                // removal fails partway, the temporary TOC makes the next
                // startup remove the rest.
                sst.unmark_for_deletion();
                co_await remove_files(sst, new_toc_name, sync);
            }
        }
    } catch (...) {
        ex = std::current_exception();
        // Either the TOC wasn't renamed, so the sstable is still valid, or
        // remove_files() failed after the mark was cleared. Clear the mark,
        // including one set by a caller before unlink(), so that destroy()
        // leaves the files alone.
        sst.unmark_for_deletion();
        // Log and ignore the failure since there is nothing much we can do about it at this point.
        // a. Compaction will retry deleting the sstable in the next pass, and
        // b. in the future sstables_manager is planned to handle sstables deletion.
        // c. Eventually we may want to record these failures in a system table
        //    and notify the administrator about that for manual handling (rather than aborting).
        sstlog.warn("Failed to delete {}: {:t}. Ignoring.", name, std::current_exception());
    }

    if (!deletion) {
        co_await remove_temp_dir_of_unsealed();
    }

    // The sstable may survive while others in the batch are gone, so the
    // atomic deletion must keep its pending-delete log for the replay.
    if (ex && deletion) {
        co_await coroutine::return_exception_ptr(std::move(ex));
    }
}

future<> filesystem_storage::destroy(const sstable& sst) {
    if (!_temp_dir && !sst.marked_for_deletion()) {
        co_return;
    }

    // The last reference can be dropped in any scheduling group.
    co_await coroutine::switch_to(sst.manager().maintenance_sg());

    // An sstable that is destroyed before it is sealed can't be sealed anymore.
    co_await remove_temp_dir_of_unsealed();

    // wipe() keeps the mark only if it renamed the TOC to a temporary TOC and
    // left all the other files to destroy(). Without the mark, the sstable must
    // survive, for example on shutdown.
    if (!sst.marked_for_deletion()) {
        co_return;
    }

    auto new_toc_name = fmt::to_string(sst.filename(component_type::TemporaryTOC));
    try {
        // Not synced, so that an atomic deletion doesn't cost a directory sync
        // per sstable (see 6f037549ac). If a crash loses the unlinks, the
        // startup scan removes the sstable by its temporary TOC. The temporary
        // TOC is unlinked last, and unlinks in a directory persist in the order
        // they are issued on a journaling filesystem, so a crash can't keep
        // components without it.
        co_await remove_files(sst, new_toc_name, sync_dir::no);
    } catch (...) {
        // destroy() is called fire-and-forget from the shared_sstable deleter,
        // so the error is not propagated. The temporary TOC makes the next
        // startup remove what is left.
        sstlog.warn("Failed to delete {}: {:t}. Ignoring.", new_toc_name, std::current_exception());
    }
}

class filesystem_atomic_deletion_impl : public atomic_deletion_impl {
    opened_directory& _base_dir;
    sstring _pending_delete_log;
    std::unordered_set<sstring> _prefixes;

public:
    filesystem_atomic_deletion_impl(opened_directory& base_dir)
        : _base_dir(base_dir)
    {
    }

    future<> commit(const std::vector<shared_sstable>& ssts) override {
        for (const auto& sst : ssts) {
            auto prefix = sst->get_storage().prefix();
            _prefixes.emplace(prefix);
        }

        _pending_delete_log = co_await sstable_directory::create_pending_deletion_log(_base_dir, ssts);
    }

    future<> finalize() override {
        co_await coroutine::parallel_for_each(_prefixes, [] (const auto& dir) -> future<> {
            co_await sync_directory(dir);
        });

        // Once the TOCs of all sstables are renamed to temporary TOCs, and the
        // renames are on disk, the log file can be removed: the next startup
        // removes any sstable with a temporary TOC.
        try {
            co_await remove_file(_pending_delete_log);
            sstlog.debug("{} removed.", _pending_delete_log);
        } catch (...) {
            sstlog.warn("Error removing {}: {:t}. Ignoring.", _pending_delete_log, std::current_exception());
        }
    }
};

std::unique_ptr<atomic_deletion_impl> filesystem_storage::make_atomic_deletion_impl() const {
    return std::make_unique<filesystem_atomic_deletion_impl>(_base_dir);
}

bool filesystem_storage::operator==(const storage& other) const noexcept {
    auto* other_fs = dynamic_cast<const filesystem_storage*>(&other);
    return other_fs && sstable_directory::compare_sstable_storage_prefix(_base_dir.native(), other_fs->_base_dir.native());
}

future<> filesystem_storage::remove_by_registry_entry(entry_descriptor desc, locator::host_id node_owner) const {
    on_internal_error(sstlog, "Filesystem storage doesn't keep its entries in registry");
}

future<size_t> filesystem_storage::num_references(const sstable& sst) const {
    auto has_toc = co_await exists(sst, component_type::TOC);
    co_return has_toc ? 1 : 0;
}

future<> filesystem_storage::unlink_component(const sstable& sst, component_type type) noexcept {
    std::string name;
    try {
        name = fmt::to_string(sst.filename(type));
        co_await sst.sstable_write_io_check(remove_file, name);
    } catch (...) {
        // Log and ignore the failure since there is nothing much we can do about it at this point.
        // a. Compaction will retry deleting the sstable in the next pass, and
        // b. in the future sstables_manager is planned to handle sstables deletion.
        // c. Eventually we may want to record these failures in a system table
        //    and notify the administrator about that for manual handling (rather than aborting).
        sstlog.warn("Failed to delete {}: {:t}. Ignoring.", name, std::current_exception());
    }
}

// The name of a node reference relative to "{prefix}/{sid}/refs/". Single
// source of the format for make_ref_object_name() and the release helper.
static sstring object_storage_node_ref_name(locator::host_id host, generation_type gen) {
    return seastar::format("nodes/{}/{}", host, gen);
}

class object_storage_base : public sstables::storage {
protected:
    sstring _type;
    schema_ptr _schema;
    shared_ptr<sstables::object_storage_client> _client;
    sstring _bucket;
    // Fixed at construction: the layout decides how component objects are
    // named, so it cannot change once anything has been written under it.
    const data_dictionary::storage_options::object_storage_layout _layout;
    sstring _prefix;
    seastar::abort_source* _as;

    static constexpr auto status_creating = "creating";
    static constexpr auto status_sealed = "sealed";
    static constexpr auto status_removing = "removing";

    object_name make_object_name(const sstable& sst, component_type type) const;
    object_name make_object_name(const sstable& sst, sstring comp, generation_type gen) const;

    // Construct the object name for a reference: {prefix}/{sstable_id}/refs/nodes/{host_id}/{gen}
    object_name make_ref_object_name(sstable_id sid, generation_type gen, locator::host_id host_id) const {
        return object_name(_bucket, prefix(), sid, "refs/" + object_storage_node_ref_name(host_id, gen));
    }
    object_name make_snapshot_ref_object_name(sstable_id sid, generation_type gen, std::string_view tag) const {
        return object_name(_bucket, prefix(), sid, object_storage_snapshot_ref_name(tag, gen));
    }

    bool uses_foreign_layout() const noexcept {
        return _layout == data_dictionary::storage_options::object_storage_layout::foreign;
    }

    table_id owner() const {
        if (uses_foreign_layout()) {
            on_internal_error(sstlog, format("Storage holds '{}' prefix, but registry owner is expected", prefix()));
        }
        return _schema->id();
    }
    seastar::abort_source* abort_source() const {
        return _as;
    }
    // The object storage page cache through which open_component() opens the
    // given component, or nullptr if it opens it without the cache. The file
    // which it opens through the cache reads through it only while the
    // sstable caches pages (see caches_pages()): the component is opened
    // through the cache even when it doesn't, in case ALTER KEYSPACE adds the
    // 'disk_cache' option while the sstable is open.
    object_storage_page_cache* file_page_cache(const sstable& sst, component_type type) const;
    // The object storage page cache of the sstable's pages, or nullptr if its
    // keyspace doesn't have the 'disk_cache' option, or the cache isn't
    // plugged.
    object_storage_page_cache* page_cache(const sstable& sst) const;
    // A file which reads the sstable's component through the cache, as
    // open_component() opens it (see file_page_cache()).
    file make_page_cached_component_file(object_storage_page_cache& cache, const sstable& sst, component_type type,
            file underlying, populate_disk_cache populate) const;
    // Drops the pages of a deleted sstable from the object storage page cache.
    future<> evict_from_page_cache(const sstable& sst) const noexcept;
    // A source of the given range of the sstable's component, which reads it
    // through the object storage page cache - or nothing, if it should not be
    // read through the cache. With refresh::yes, the source doesn't look up
    // the cache: it reads the whole range from the object store, and - with
    // populate_disk_cache::yes - caches it, replacing the pages which were
    // cached (see reread_data()).
    using refresh = bool_class<struct refresh_tag>;
    future<std::optional<data_source>> maybe_make_page_cached_source(const sstable& sst, component_type type, uint64_t offset, uint64_t len,
            populate_disk_cache populate, reader_permit permit, refresh refresh_pages = refresh::no) const;
    object_storage_page_cache* chunk_page_cache(const sstable& sst) const override;
    future<std::optional<temporary_buffer<char>>> reread_data(sstable& sst, uint64_t offset, uint64_t len,
            reader_permit permit, populate_disk_cache populate) const override;
public:
    object_storage_base(sstring type, schema_ptr schema, shared_ptr<sstables::object_storage_client> client, sstring bucket, std::optional<sstring> loc, data_dictionary::storage_options::object_storage_layout layout, seastar::abort_source* as)
        : _type(type) 
        , _schema(std::move(schema))
        , _client(std::move(client))
        , _bucket(std::move(bucket))
        , _layout(layout)
        , _prefix(object_storage_prefix(loc))
        , _as(as)
    {
        sstlog.debug("Object storage type={} keyspace={} table={} table_id={} bucket={} prefix={} layout={}", _type, _schema->ks_name(), _schema->cf_name(), _schema->id(), _bucket, _prefix, uses_foreign_layout() ? "foreign" : "unified");
    }

    future<> seal(const sstable& sst) override;
    future<> snapshot(const sstable& sst, sstring tag, incremental_backup incremental) const override;
    future<> finalize_snapshot(const sstable& sst, sstring tag) const override;
    future<entry_descriptor> clone(sstable& sst, generation_type gen, clone_cfg cfg) const override;
    future<entry_descriptor> clone_from(sstable& src, generation_type gen, clone_from_cfg cfg) const override;
    future<> change_state(const sstable& sst, sstable_state state, generation_type generation, delayed_commit_changes* delay) override;
    // runs in async context
    void open(sstable& sst) override;
    future<> wipe(sstable& sst, const atomic_deletion* deletion = nullptr) noexcept override;
    future<file> open_component(const sstable& sst, component_type type, open_flags flags, file_open_options options, bool check_integrity) override;
    future<std::optional<file>> open_non_populating_component(const sstable& sst, component_type type) override;
    future<std::optional<file>> open_uncached_component(const sstable& sst, component_type type) override;
    future<data_sink> make_data_or_index_sink(sstable& sst, component_type type) override;
    future<data_source> make_data_or_index_source(sstable& sst, component_type type, file f, uint64_t offset, uint64_t len, file_input_stream_options opt,
            populate_disk_cache populate, reader_permit permit) const override;
    future<data_source> make_source(sstable& sst, component_type type, file, uint64_t offset, uint64_t len, file_input_stream_options) const override;

    future<data_sink> make_component_sink(sstable& sst, component_type type, open_flags oflags, file_output_stream_options options) override;
    future<> destroy(const sstable& sst) override;
    std::unique_ptr<atomic_deletion_impl> make_atomic_deletion_impl() const override;
    bool operator==(const storage&) const noexcept override;
    future<> remove_by_registry_entry(entry_descriptor desc, locator::host_id node_owner) const override;
    future<uint64_t> free_space() const override {
        // assumes infinite space on s3/gs (https://aws.amazon.com/s3/faqs/#How_much_data_can_I_store).
        return make_ready_future<uint64_t>(std::numeric_limits<uint64_t>::max());
    }
    future<> copy_components(const sstable& sst, sstable_id sid, const std::unordered_set<component_type>& excluded_components) const;
    future<> unlink_component(const sstable& sst, component_type) noexcept override;
    future<size_t> num_references(const sstable& sst) const override;

    sstable_id get_sstable_identifier(const sstable& sst) const {
        auto sid = sst.sstable_identifier();
        if (!sid) {
            on_internal_error(sstlog, fmt::format("SSTable on object storage with generation={} has no sstable_id", sst.generation()));
        }
        return *sid;
    }

    std::string_view prefix() const override {
        return _prefix;
    }

    sstring component_fqn(const sstable& sst, component_type type) const override {
        return make_object_name(sst, type).str();
    }

    future<bool> exists(const sstable& sst, component_type type) const override {
        return exists(make_object_name(sst, type));
    }

    future<bool> exists(const std::string& component_location) const override {
        return _client->object_exists(object_name(component_location), abort_source());
    }

    future<size_t> num_references(sstable_id sid) const;
    // components excludes the TOC, which is deleted last.
    future<> delete_components(std::vector<sstring> components, sstable_id sid, bool log_errors) const;
    future<> create_reference(sstable_id sid, generation_type gen, locator::host_id node_owner) const;

    bool is_object_storage() const override { return true; }
    bool caches_pages(const sstable& sst) const noexcept override {
        // The cache keys pages by the sstable's identifier, so an sstable which
        // doesn't have one - such as one which restore loads from a backup in
        // the foreign layout - can't cache them.
        return sst.sstable_identifier() && sst.get_table_storage_handle()->caches_pages();
    }

    // The attributes are deliberately not defaulted: every object this class
    // writes either carries the sstable descriptor or knowingly carries nothing,
    // and a component path that silently forgot them would produce an sstable
    // that no reader can describe.  Saying object_storage_attributes{} is cheap;
    // finding out later that a component lost its descriptor is not.
    future<> put_object(object_name name, ::memory_data_sink_buffers bufs, object_storage_attributes attributes) const {
        return _client->put_object(std::move(name), std::move(bufs), std::move(attributes), abort_source());
    }
    future<> copy_object(object_name src, object_name dst, object_storage_attributes attributes) const {
        return _client->copy_object(std::move(src), std::move(dst), std::move(attributes), abort_source());
    }
    future<> delete_object(object_name name) const {
        return _client->delete_object(std::move(name), abort_source());
    }
    file make_readable_file(object_name name) {
        return _client->make_readable_file(std::move(name), abort_source());
    }
    data_sink make_data_upload_sink(object_name name, object_storage_attributes attributes, std::optional<unsigned> max_parts_per_piece) {
        return _client->make_data_upload_sink(std::move(name), std::move(attributes), max_parts_per_piece, abort_source());
    }
    data_sink make_upload_sink(object_name name, object_storage_attributes attributes) {
        return _client->make_upload_sink(std::move(name), std::move(attributes), abort_source());
    }
};

// The descriptor rides on the TOC object, which is the one a reader looks for
// and the one that is written first.  Every other component gets no attributes.
static object_storage_attributes make_sstable_object_attributes(component_type type, const sstable& sst) {
    if (type != component_type::TOC) {
        return {};
    }
    return {
        {sstring(object_storage_sstable_version_attribute), fmt::format("{}", sst.get_version())},
        {sstring(object_storage_sstable_format_attribute), fmt::format("{}", sst.get_format())},
    };
}

class s3_storage : public object_storage_base {
public:
    s3_storage(schema_ptr schema, shared_ptr<sstables::object_storage_client> client, sstring bucket, std::optional<sstring> loc, data_dictionary::storage_options::object_storage_layout layout, seastar::abort_source* as)
        : object_storage_base("S3", std::move(schema), std::move(client), std::move(bucket), std::move(loc), layout, as)
    {}
};

object_name object_storage_base::make_object_name(const sstable& sst, component_type type) const {
    auto comp = sstable_version_constants::get_component_map(sst.get_version()).at(type);
    return make_object_name(sst, std::move(comp), sst.generation());
}

object_name object_storage_base::make_object_name(const sstable& sst, sstring comp, generation_type gen) const {
    if (!gen.is_uuid_based()) {
        throw std::runtime_error(fmt::format("'{}' STORAGE only works with uuid_sstable_identifier enabled", _type));
    }

    auto ret = uses_foreign_layout()
            ? object_name(_bucket, prefix(), sstable::component_basename(sst.get_schema()->ks_name(), sst.get_schema()->cf_name(), sst.get_version(), gen, sst.get_format(), comp))
            : object_name(_bucket, prefix(), get_sstable_identifier(sst), comp);
    sstlog.trace("make_object_name: sstable_id={} generation={} comp={}: {}", sst.sstable_identifier(), gen, comp, ret.str());
    return ret;
}

template <typename Container>
static future<> collect_lister_entries(abstract_lister& lister, Container& entries) {
    while (auto entry = co_await lister.get()) {
        entries.push_back(entry->name);
    }
}

future<object_storage_reference_names> list_object_storage_references(object_storage_client& client, sstring bucket, std::string_view prefix, sstable_id sid) {
    object_storage_reference_names refs;
    try {
        auto refs_prefix = fmt::format("{}/{}/refs/", prefix, sid);
        auto lister = client.make_object_lister(std::move(bucket), refs_prefix, [] (const std::filesystem::path&, const directory_entry&) { return true; });
        co_await with_closeable(std::move(lister), [&refs] (abstract_lister& lister) {
            return collect_lister_entries(lister, refs);
        });
    } catch (...) {
        throw std::runtime_error(fmt::format("Failed to list references: prefix={} sstable_id={}: {:t}", prefix, sid, std::current_exception()));
    }
    co_return refs;
}

// Every object under "{prefix}/{sid}/", by name relative to it.
static future<std::vector<sstring>> list_object_storage_sstable_objects(object_storage_client& client, sstring bucket, std::string_view prefix, sstable_id sid) {
    std::vector<sstring> names;
    try {
        auto sid_prefix = fmt::format("{}/{}/", prefix, sid);
        auto lister = client.make_object_lister(std::move(bucket), sid_prefix, [] (const std::filesystem::path&, const directory_entry&) { return true; });
        co_await with_closeable(std::move(lister), [&names] (abstract_lister& lister) {
            return collect_lister_entries(lister, names);
        });
    } catch (...) {
        throw std::runtime_error(fmt::format("Failed to list objects: prefix={} sstable_id={}: {:t}", prefix, sid, std::current_exception()));
    }
    co_return names;
}

sstring object_storage_prefix(const std::optional<sstring>& location) {
    return location ? *location : sstring(object_storage_default_prefix);
}

sstring object_storage_prefix(const data_dictionary::storage_options::object_storage& os) {
    return object_storage_prefix(os.location);
}

future<size_t> object_storage_base::num_references(sstable_id sid) const {
    auto refs = co_await list_object_storage_references(*_client, _bucket, prefix(), sid);
    co_return refs.size();
}

future<> object_storage_base::create_reference(sstable_id sid, generation_type gen, locator::host_id node_owner) const {
    auto ref_name = make_ref_object_name(sid, gen, node_owner);
    co_await put_object(ref_name, memory_data_sink_buffers(), object_storage_attributes{});
}

future<size_t> object_storage_base::num_references(const sstable& sst) const {
    return num_references(get_sstable_identifier(sst));
}

future<> object_storage_base::delete_components(std::vector<sstring> components, sstable_id sid, bool log_errors) const {
    return delete_object_storage_components(*_client, _bucket, sstring(prefix()), sid, std::move(components), abort_source(), log_errors);
}

// For when the sstable's TOC is not at hand: every non-TOC component its version can have.
static std::vector<sstring> all_possible_components(sstable_version_types version) {
    std::vector<sstring> components;
    for (const auto& [type, name] : sstable_version_constants::get_component_map(version)) {
        if (type != component_type::TOC) {
            components.push_back(name);
        }
    }
    return components;
}

sstring object_storage_snapshot_ref_name(std::string_view tag, generation_type gen) {
    return fmt::format("refs/snapshot-{}/{}", tag, gen);
}

sstring object_storage_backup_ref_name(std::string_view backup_id, generation_type gen) {
    return fmt::format("refs/backups/{}/{}", backup_id, gen);
}

future<> delete_object_storage_snapshot_ref(object_storage_client& client, object_name ref_name) {
    co_await client.delete_object(ref_name);
    sstlog.debug("Deleted snapshot reference {}", ref_name.str());
}

future<> release_object_storage_snapshot_refs_by_listing(object_storage_client& client,
        const data_dictionary::storage_options::object_storage& os,
        sstable_id sid, std::string_view tag) {
    auto bucket = sstring(os.bucket);
    auto prefix = object_storage_prefix(os);
    // One listing of everything under the sstable gives us the tag's references and the
    // components
    auto objects = co_await list_object_storage_sstable_objects(client, bucket, prefix, sid);
    const auto tag_prefix = fmt::format("refs/snapshot-{}/", tag);
    std::vector<sstring> tag_refs;
    std::vector<sstring> components;
    for (auto& name : objects) {
        std::string_view sv(name);
        if (sv.starts_with(std::string_view(tag_prefix))) {
            tag_refs.push_back(sstring(object_name(bucket, prefix, sid, name).object()));
        } else if (!sv.starts_with("refs/") && name != sstable_version_constants::TOC_SUFFIX) {
            components.push_back(std::move(name));
        }
    }
    co_await client.delete_objects(bucket, tag_refs);
    sstlog.debug("Deleted {} snapshot references of sstable_id={} tag={}", tag_refs.size(), sid, tag);
    // Listing after the deletes helps us avoid a race with restore which can put a node ref
    // concurrently. It's a path we take on exceptional scenarios so definitely not hot.
    auto refs = co_await list_object_storage_references(client, bucket, prefix, sid);
    if (!refs.empty()) {
        co_return;
    }
    co_await delete_object_storage_components(client, bucket, prefix, sid, std::move(components));
}

future<> delete_object_storage_components(object_storage_client& client, sstring bucket,
        sstring prefix, sstable_id sid, std::vector<sstring> components,
        seastar::abort_source* as, bool log_errors) {
    auto delete_component = [&] (std::string_view component) -> future<> {
        try {
            co_await client.delete_object(object_name(bucket, prefix, sid, component), as);
        } catch (...) {
            if (!log_errors) {
                throw;
            }
            sstlog.warn("Failed to delete object {} for sstable_id={}: {:t}", component, sid, std::current_exception());
        }
    };
    auto objects = components | std::views::transform([&] (const sstring& component) {
        return sstring(object_name(bucket, prefix, sid, component).object());
    }) | std::ranges::to<std::vector<sstring>>();
    try {
        co_await client.delete_objects(bucket, objects, as);
    } catch (...) {
        if (!log_errors) {
            throw;
        }
        sstlog.warn("Failed to delete objects for sstable_id={}: {:t}", sid, std::current_exception());
    }
    // The TOC goes last: while it exists the sstable is still discoverable,
    // so a crash mid-way leaves a deletable sstable, not blind orphans.
    co_await delete_component(sstable_version_constants::TOC_SUFFIX);
}

future<> delete_object_storage_components(object_storage_client& client, sstring bucket,
        sstring prefix, sstable_id sid, sstable_version_types version,
        seastar::abort_source* as, bool log_errors) {
    return delete_object_storage_components(client, std::move(bucket), std::move(prefix), sid,
            all_possible_components(version), as, log_errors);
}

future<> release_object_storage_snapshot_ref(object_storage_client& client,
        const data_dictionary::storage_options::object_storage& os,
        std::string_view tag, const entry_descriptor& desc) {
    if (!desc.sid) {
        on_internal_error(sstlog, fmt::format("Cannot release snapshot reference of generation={}: no sstable_id", desc.generation));
    }
    auto sid = *desc.sid;
    auto prefix = object_storage_prefix(os);
    co_await delete_object_storage_snapshot_ref(client,
            object_name(sstring(os.bucket), prefix, sid, object_storage_snapshot_ref_name(tag, desc.generation)));

    auto refs = co_await list_object_storage_references(client, sstring(os.bucket), prefix, sid);
    if (refs.empty()) {
        co_await delete_object_storage_components(client, sstring(os.bucket), sstring(prefix), sid, desc.version);
    }
}

void object_storage_base::open(sstable& sst) {
    auto sid = get_sstable_identifier(sst);
    entry_descriptor desc(sst._generation, sid, sst._version, sst._format, component_type::TOC);
    auto host_id = sst.manager().get_local_host_id();
    sst.manager().sstables_registry().create_entry(owner(), host_id, status_creating, sst._state, std::move(desc)).get();

    create_reference(sid, sst.generation(), host_id).get();

    memory_data_sink_buffers bufs;
    auto out = data_sink(std::make_unique<memory_data_sink>(bufs));
    auto w = std::make_unique<crc32_digest_file_writer>(std::move(out), sst.sstable_buffer_size, component_name(sst, component_type::TOC));

    sst.write_toc(std::move(w));
    put_object(make_object_name(sst, component_type::TOC), std::move(bufs), make_sstable_object_attributes(component_type::TOC, sst)).get();
    sstlog.debug("Created reference {}: sstable_id={}", sst.get_filename(), sid);
}

// Whether a file I/O extension (namely, encryption) transformed the sstable,
// which it reports with get_attributes(): then the cache holds the
// transformed bytes, as they are stored in the object store.
static bool transformed(const sstable& sst) {
    return std::ranges::any_of(sst.manager().file_io_extensions(), [&] (file_io_extension* ext) {
        return !ext->get_attributes(sst).empty();
    });
}

future<file> object_storage_base::open_component(const sstable& sst, component_type type, open_flags flags, file_open_options options, bool check_integrity) {
    // Object-storage SSTables never have a TemporaryTOC object — the
    // sealed/unsealed distinction is tracked via the SSTable registry
    // (creating vs sealed), not via a separate TOC file.  Transparently
    // redirect TemporaryTOC requests to the regular TOC.
    if (type == component_type::TemporaryTOC) {
        type = component_type::TOC;
    }
    auto f = make_readable_file(make_object_name(sst, type));
    // The sstable index readers read the index components through this file -
    // and reversed reads of a compressed sstable of the `mu` format which
    // encryption transformed read its Data through it (see file_page_cache())
    // - so read them through the object storage page cache. The cache is
    // below any file I/O extension (such as encryption), so it holds the bytes
    // as they are stored in the object store.
    if (auto* cache = file_page_cache(sst, type)) {
        f = make_page_cached_component_file(*cache, sst, type, std::move(f), populate_disk_cache::yes);
    }
    return maybe_wrap_file(sst, type, flags, std::move(f));
}

object_storage_page_cache* object_storage_base::file_page_cache(const sstable& sst, component_type type) const {
    // The Data component of a compressed `mu` sstable which encryption
    // transformed is cached in 4 KiB pages of the encrypted bytes, as its file
    // reads it (see maybe_make_page_cached_source()) - while that of an
    // untransformed one is cached in its chunks, which its reversed reads read
    // through the cache themselves (see chunk_page_cache()). The Data
    // component of other sstables is only read through data_sources.
    if (type != component_type::Index && type != component_type::Partitions && type != component_type::Rows
            && !(type == component_type::Data && sst.uses_physical_positions() && transformed(sst))) {
        return nullptr;
    }
    // The cache keys pages by the sstable's identifier, so an sstable which
    // doesn't have one - such as one which restore loads from a backup in the
    // foreign layout - can't cache them.
    if (!sst.sstable_identifier()) {
        return nullptr;
    }
    // The cache is plugged only while the database runs: not before its
    // system keyspace is plugged (as in the sstable tools), nor after
    // its shutdown starts.
    return sst.manager().get_object_storage_page_cache();
}

file object_storage_base::make_page_cached_component_file(object_storage_page_cache& cache, const sstable& sst, component_type type,
        file underlying, populate_disk_cache populate) const {
    return make_page_cached_file(cache, get_sstable_identifier(sst), type, std::move(underlying), populate,
            sst.manager().get_page_cache_table_stats(sst.get_schema()->id()),
            [handle = sst.get_table_storage_handle()] { return handle->caches_pages(); });
}

object_storage_page_cache* object_storage_base::page_cache(const sstable& sst) const {
    if (!caches_pages(sst)) {
        return nullptr;
    }
    // The cache is plugged only while the database runs: not before its
    // system keyspace is plugged (as in the sstable tools), nor after
    // its shutdown starts.
    return sst.manager().get_object_storage_page_cache();
}

future<> object_storage_base::evict_from_page_cache(const sstable& sst) const noexcept {
    auto* cache = page_cache(sst);
    if (!cache) {
        // If the cache was unplugged on shutdown before the sstable was
        // destroyed, its pages stay in the cache until the next startup (see
        // sstables_manager::evict_orphans_from_page_cache()).
        co_return;
    }
    try {
        // Each shard caches the pages which it reads, so the pages of this
        // sstable are on the shard which owns it - this one.
        co_await cache->evict_sstable(get_sstable_identifier(sst));
    } catch (...) {
        cache->get_stats().eviction_errors++;
        sstlog.warn("Failed to evict {} from the object storage page cache: {}", sst.toc_filename(), std::current_exception());
    }
}

future<std::optional<file>> object_storage_base::open_non_populating_component(const sstable& sst, component_type type) {
    auto* cache = file_page_cache(sst, type);
    if (!cache) {
        co_return std::nullopt;
    }
    auto f = make_page_cached_component_file(*cache, sst, type, make_readable_file(make_object_name(sst, type)),
            populate_disk_cache::no);
    co_return co_await maybe_wrap_file(sst, type, open_flags::ro, std::move(f));
}

future<std::optional<file>> object_storage_base::open_uncached_component(const sstable& sst, component_type type) {
    if (!file_page_cache(sst, type)) {
        co_return std::nullopt;
    }
    co_return co_await maybe_wrap_file(sst, type, open_flags::ro, make_readable_file(make_object_name(sst, type)));
}

static future<data_sink> maybe_wrap_sink(const sstable& sst, component_type type, data_sink sink) {
    if (type != component_type::TOC && type != component_type::TemporaryTOC) {
        for (auto* ext : sst.manager().file_io_extensions()) {
            std::exception_ptr p;
            try {
                sink = co_await ext->wrap_sink(sst, type, std::move(sink));
            } catch (...) {
                p = std::current_exception();
            }
            if (p) {
                co_await sink.close();
                std::rethrow_exception(std::move(p));
            }
        }
    }
    co_return sink;
}

static future<data_source> maybe_wrap_source(const sstable& sst, component_type type, data_source src, uint64_t offset, uint64_t len) {
    if (type != component_type::TOC && type != component_type::TemporaryTOC) {
        for (auto* ext : sst.manager().file_io_extensions()) {
            std::exception_ptr p;
            try {
                src = co_await ext->wrap_source(sst, type, std::move(src));
            } catch (...) {
                p = std::current_exception();
            }
            if (p) {
                std::rethrow_exception(std::move(p));
            }
        }
    }
    co_return create_ranged_source(std::move(src), offset, len);
}

future<data_sink> object_storage_base::make_data_or_index_sink(sstable& sst, component_type type) {
    SCYLLA_ASSERT(
        type == component_type::Data
        || type == component_type::Index
        || type == component_type::Rows
        || type == component_type::Partitions);
    // FIXME: if we have file size upper bound upfront, it's better to use make_upload_sink() instead
    auto sink = make_data_upload_sink(make_object_name(sst, type), object_storage_attributes{}, std::nullopt);
    if (caches_pages(sst)) {
        // A compaction's output may copy pages to the cache, as they are
        // stored - so below the file I/O extensions.
        sink = maybe_make_page_cache_compaction_sink(sst, type, std::move(sink));
    }
    return maybe_wrap_sink(sst, type, std::move(sink));
}

// A source of the byte range [offset, offset + len) of an sstable component's
// object, which reads it through the object storage page cache, in pages of the
// given geometry, and reads any pages which are not cached from the object
// store - or, with refresh_pages, reads all of them from the object store, and
// caches them if "populate", replacing the cached ones (see
// make_page_refreshing_source()).
static data_source make_cached_object_source(object_storage_page_cache& cache, sstable_id sid, component_type type,
        shared_ptr<const page_geometry> geometry, uint64_t offset, uint64_t len,
        shared_ptr<object_storage_client> client, object_name name, seastar::abort_source* as, populate_disk_cache populate,
        lw_shared_ptr<object_storage_page_cache_table_stats> table_stats, reader_permit permit, bool refresh_pages) {
    auto read_range = [client = std::move(client), name = std::move(name), as] (uint64_t offset, uint64_t length) {
        return make_ready_future<data_source>(client->make_ranged_download_source(name, offset, length, as));
    };
    if (refresh_pages) {
        return make_page_refreshing_source(cache, sid, type, std::move(geometry), offset, len, std::move(read_range),
                populate, std::move(table_stats), std::move(permit));
    }
    return make_page_cached_source(cache, sid, type, std::move(geometry), offset, len, std::move(read_range),
            populate, std::move(table_stats), std::move(permit));
}

future<std::optional<data_source>>
object_storage_base::maybe_make_page_cached_source(const sstable& sst, component_type type, uint64_t offset, uint64_t len,
        populate_disk_cache populate, reader_permit permit, refresh refresh_pages) const {
    // Besides Data, the Index component (of the formats before BTI) is read
    // through a data_source (by index_reader::make_context()). Like
    // make_source(), which reads from the object store directly at offset 0
    // and through the component's file elsewhere, only a read from offset 0
    // - a scan of the index from its start - is read here through the cache.
    // A read from elsewhere is read through the file, which open_component()
    // opened through the cache (see file_page_cache()), and which is usually
    // the sstable's cached_file - so it also uses the pages which that keeps
    // in memory.
    if (!caches_pages(sst) || (type != component_type::Data && !(type == component_type::Index && offset == 0))) {
        co_return std::nullopt;
    }
    // The cache is plugged only while the database runs: not before its
    // system keyspace is plugged (as in the sstable tools), nor after
    // its shutdown starts.
    auto* cache = sst.manager().get_object_storage_page_cache();
    if (!cache) {
        co_return std::nullopt;
    }
    auto sid = get_sstable_identifier(sst);
    auto table_stats = sst.manager().get_page_cache_table_stats(sst.get_schema()->id());
    // The cache holds the component's bytes as they are stored in the object
    // store. If a file I/O extension (namely, encryption) transformed the
    // sstable, which it reports with get_attributes(), the stored bytes need
    // to be transformed back, by the extension.
    file_io_extension* transformer = nullptr;
    for (auto* ext : sst.manager().file_io_extensions()) {
        if (!ext->get_attributes(sst).empty()) {
            if (transformer) {
                // Two transformations of the same sstable are not supported.
                cache->get_stats().transform_bypasses++;
                co_return std::nullopt;
            }
            transformer = ext;
        }
    }
    if (transformer) {
        // The size of the component as it is read, after the transformation
        // is undone.
        uint64_t size = type == component_type::Index ? sst.index_size()
                : sst.get_compression() ? sst.get_compression().compressed_file_length()
                : sst.ondisk_data_size();
        // The extension reads the stored bytes it needs (for encryption,
        // whole 4 KiB blocks, and to the end of the object if it needs the
        // last block) in 4 KiB pages. The stored object's size is not known
        // here, but every read of an encrypted component ends either at a
        // page boundary or at the end of the object, which may be after
        // "size" - so the geometry of each read can end where it does, or at
        // "size", if that is later. A component which the extension doesn't
        // transform (not encrypted) is read as requested, and stored as it is
        // read, so its geometry ends at "size", like that of the file which
        // reads its index (see open_component()).
        auto src = co_await transformer->wrap_ranged_source(sst, type, offset, len, size,
                [cache, sid, type, client = _client, name = make_object_name(sst, type), as = abort_source(), populate, table_stats, size, permit,
                        refresh_pages]
                (uint64_t offset, uint64_t length) {
            return make_ready_future<data_source>(make_cached_object_source(*cache, sid, type,
                    make_shared<fixed_size_page_geometry>(std::max(offset + length, size)), offset, length, client, name, as, populate,
                    table_stats, permit, bool(refresh_pages)));
        });
        if (!src) {
            // The extension can't read a range of the component through the
            // cache, so the component is read without it.
            cache->get_stats().transform_bypasses++;
            co_return std::nullopt;
        }
        co_return make_permit_tracked_source(std::move(*src), std::move(permit));
    }
    shared_ptr<const page_geometry> geometry;
    if (type == component_type::Index) {
        // The same pages as those in which make_page_cached_file() caches the
        // Index component (see open_component()).
        geometry = make_shared<fixed_size_page_geometry>(sst.index_size());
    } else if (sst.uses_physical_positions()) {
        // A compressed Data component of the `mu` format, whose CompressionInfo
        // keeps only a sample of the offsets of its chunks, so its chunks are
        // found in its bytes. Its readers read it by its stored offsets, which
        // its index holds - those of its chunks.
        geometry = make_shared<framed_chunk_page_geometry>(sst.ondisk_data_size(), sst.get_chunk_codec());
    } else if (sst.get_compression()) {
        geometry = make_shared<compressed_page_geometry>(sst.get_compression());
    } else {
        geometry = make_shared<fixed_size_page_geometry>(sst.ondisk_data_size());
    }
    auto src = make_cached_object_source(*cache, sid, type, std::move(geometry), offset, len,
            _client, make_object_name(sst, type), abort_source(), populate, std::move(table_stats), permit, bool(refresh_pages));
    co_return make_permit_tracked_source(std::move(src), std::move(permit));
}

object_storage_page_cache* object_storage_base::chunk_page_cache(const sstable& sst) const {
    if (!sst.uses_physical_positions() || transformed(sst)) {
        return nullptr;
    }
    return page_cache(sst);
}

// A corrupt page of the cache - for example, on a failing disk - may fail
// every read of it, so the rereads are logged at most once a minute.
static thread_local logging::logger::rate_limit reread_rate_limit{std::chrono::minutes(1)};

future<std::optional<temporary_buffer<char>>>
object_storage_base::reread_data(sstable& sst, uint64_t offset, uint64_t len, reader_permit permit,
        populate_disk_cache populate) const {
    // Only a read which may populate the cache replaces the cached pages (see
    // storage::reread_data()).
    auto src = co_await maybe_make_page_cached_source(sst, component_type::Data, offset, len, populate,
            std::move(permit), refresh::yes);
    if (!src) {
        co_return std::nullopt;
    }
    if (auto* cache = page_cache(sst)) {
        cache->get_stats().checksum_errors++;
    }
    sstlog.log(log_level::warn, reread_rate_limit,
            "Bytes [{}, {}) of the Data component of sstable {}, read through the object storage page cache, failed their checksum: "
            "reading them again from the object store{}",
            offset, offset + len, sst.get_filename(), populate ? ", and replacing the cached pages which hold them" : "");
    input_stream<char> in(std::move(*src));
    std::exception_ptr ex;
    temporary_buffer<char> data;
    try {
        data = co_await in.read_exactly(len);
    } catch (...) {
        ex = std::current_exception();
    }
    co_await in.close();
    if (ex) {
        co_return coroutine::exception(std::move(ex));
    }
    co_return std::move(data);
}

future<std::optional<temporary_buffer<char>>> storage::reread_data(sstable& sst, uint64_t offset, uint64_t len, reader_permit permit,
        populate_disk_cache populate) const {
    return make_ready_future<std::optional<temporary_buffer<char>>>();
}

data_rereader make_data_rereader(shared_sstable sst, reader_permit permit, populate_disk_cache populate) {
    if (!sst->get_storage().caches_pages(*sst)) {
        return {};
    }
    return [sst = std::move(sst), permit = std::move(permit), populate] (uint64_t offset, uint64_t length) {
        return sst->get_storage().reread_data(*sst, offset, length, permit, populate);
    };
}

future<data_source>
object_storage_base::make_data_or_index_source(sstable& sst, component_type type, file f, uint64_t offset, uint64_t len, file_input_stream_options options,
        populate_disk_cache populate, reader_permit permit) const {
    if (auto src = co_await maybe_make_page_cached_source(sst, type, offset, len, populate, std::move(permit))) {
        co_return std::move(*src);
    }
    co_return co_await make_source(sst, type, f, offset, len, options);
}

future<data_source>
object_storage_base::make_source(sstable& sst, component_type type, file f, uint64_t offset, uint64_t len, file_input_stream_options options) const {
    if (offset == 0) {
        co_return co_await maybe_wrap_source(sst, type, _client->make_download_source(make_object_name(sst, type), abort_source()), offset, len);
    }
    // Reuse the file passed in by the caller.The file is already wrapped with
    // the configured file_io_extensions (applied at open_component time), so
    // no further wrapping is needed.
    co_return make_file_data_source(std::move(f), offset, len, std::move(options));
}

future<data_sink> object_storage_base::make_component_sink(sstable& sst, component_type type, open_flags oflags, file_output_stream_options options) {
    return maybe_wrap_sink(sst, type, make_upload_sink(make_object_name(sst, type), make_sstable_object_attributes(type, sst)));
}

future<> object_storage_base::seal(const sstable& sst) {
    // Lets a test hold an sstable that is complete in the bucket while its
    // registry entry still says creating.
    co_await utils::get_local_injector().inject("object_storage_seal_before_sealed_status",
            utils::wait_for_message(std::chrono::minutes{5}));
    co_await sst.manager().sstables_registry().update_entry_status(owner(), sst.manager().get_local_host_id(), sst.generation(), status_sealed);
}

future<> object_storage_base::change_state(const sstable& sst, sstable_state state, generation_type generation, delayed_commit_changes* delay) {
    if (generation != sst._generation) {
        // The 'generation' field is clustering key in system.sstables and cannot be
        // changed. However, that's fine, state AND generation change means the sstable
        // is moved from upload directory and this is another issue for S3 (#13018)
        co_await coroutine::return_exception(std::runtime_error("Cannot change state and generation of an S3 object"));
    }
    co_await sst.manager().sstables_registry().update_entry_state(owner(), sst.manager().get_local_host_id(), sst.generation(), state);
}

future<> object_storage_base::wipe(sstable& sst, const atomic_deletion* deletion) noexcept {
    // Record the intent to delete in the registry before any object is removed,
    // so the sstable is never left with its entry pointing at objects that are
    // gone. The entry survives the crash window: garbage_collect() on restart
    // removes every entry that is not "sealed", together with its objects.
    //
    // The atomic deletion path already recorded the intent for the whole batch
    // in atomic_deletion::commit(), so here it only needs the mark.
    if (!deletion) {
        try {
            co_await sst.manager().sstables_registry().update_entry_status(owner(), sst.manager().get_local_host_id(), sst.generation(), status_removing);
        } catch (...) {
            // storage::wipe must not return an exceptional future, so the error
            // is not propagated. It cannot be ignored either: destroy() deletes
            // the objects of every sstable marked for deletion, and with the
            // intent unrecorded that would leave a sealed entry pointing at
            // objects that are gone. garbage_collect() reaps only entries that
            // are not "sealed", so startup would then fail to load it. Clear the
            // mark instead, including one set by a caller before unlink(), so
            // destroy() leaves the objects and the entry alone: a sealed sstable
            // stays valid until a later compaction reclaims it, an unsealed one
            // is reaped by garbage_collect() on the next startup.
            sst.unmark_for_deletion();
            sstlog.error("Failed to mark {} as {} in the sstables registry: {}. Not deleting it.", sst.toc_filename(), status_removing, std::current_exception());
            co_return;
        }
    }

    // destroy(), called when the last shared_sstable reference is dropped,
    // deletes the objects only for sstables marked for deletion.
    sst.mark_for_deletion();
}

future<> object_storage_base::destroy(const sstable& sst) {
    // Only delete cloud objects if the SSTable was explicitly marked
    // for deletion (by compaction or unlink).  Two cases are skipped:
    //  - Normal shutdown: the last shared_sstable ref is dropped but
    //    the SSTable is NOT marked for deletion — it must survive on
    //    S3 so the node can reload it on restart.
    //  - SSTables never sealed: not marked for deletion, also skipped.
    if (!sst.marked_for_deletion()) {
        co_return;
    }

    // The last reference can be dropped in any scheduling group, and the S3
    // requests would then use that group's connection pool.
    co_await coroutine::switch_to(sst.manager().maintenance_sg());

    // The cached pages of a deleted sstable will never be read again. Drop
    // them before deleting the sstable's objects, so that a crash in between
    // leaves no pages of an sstable whose objects are gone. A clone of this
    // sstable on another shard, by a tablet's migration between shards, has
    // these pages copied to its shard before this sstable may be deleted (see
    // storage_service::clone_locally_tablet_storage()). If other references
    // to the objects remain, such as a snapshot's, only a clone of this
    // sstable on this shard could have used these pages: it loses them, which
    // costs only performance.
    co_await evict_from_page_cache(sst);

    auto node_owner = sst.manager().get_local_host_id();
    auto sid = get_sstable_identifier(sst);

    // Remove this node's reference to the sstable
    auto ref_name = make_ref_object_name(sid, sst.generation(), node_owner);
    co_await delete_object(ref_name);

    // Delete components only if no references remain. Snapshot references
    // count like any other, so a snapshotted sstable's data survives the
    // removal of the live sstable.
    auto refs = co_await list_object_storage_references(*_client, _bucket, prefix(), sid);
    if (refs.empty()) {
        // Delete the S3 objects. Errors are logged but not propagated because
        // destroy() is called fire-and-forget from the shared_ptr deleter.
        // Any objects that could not be deleted here will be retried on the
        // next startup via garbage_collect() which handles "removing" entries.
        std::vector<sstring> components;
        for (const auto& [type, name] : sst.all_components()) {
            if (type != component_type::TOC) {
                components.push_back(name);
            }
        }
        // Not in the TOC, and left behind by a write that failed before build_delayed_filter() removed it.
        auto& component_map = sstable_version_constants::get_component_map(sst.get_version());
        if (auto it = component_map.find(component_type::TemporaryHashes); it != component_map.end()) {
            components.push_back(it->second);
        }
        co_await delete_components(std::move(components), sid, true);
    }

    // Remove the registry entry only after S3 objects are cleaned up.
    // If this fails, the "removing" entry survives and garbage_collect()
    // will delete the (already gone) objects tolerantly and retry deletion.
    //
    // This destroy() is fire-and-forget from the shared_sstable deleter and can
    // race with shutdown: unplug_system_keyspace() may have already unplugged the
    // sstables_registry by the time we get here. Accessing it then would trip the
    // SCYLLA_ASSERT in sstables_manager::sstables_registry(). Skip the entry
    // deletion in that case: the "removing" entry survives and garbage_collect()
    // on the next startup deletes the (already gone) objects tolerantly and
    // removes the entry.
    try {
        if (!sst.manager().has_sstables_registry()) {
            sstlog.warn("Skipping registry entry deletion for {}: sstables registry already unplugged (shutdown in progress)", sst.toc_filename());
            co_return;
        }
        co_await sst.manager().sstables_registry().delete_entry(owner(), node_owner, sst.generation());
    } catch (...) {
        sstlog.warn("Failed to delete registry entry for {}: {:t}", sst.toc_filename(), std::current_exception());
    }
    sstlog.debug("Deleted reference {} remaining_refs={}", ref_name.str(), refs.size());
}

class object_storage_atomic_deletion_impl : public atomic_deletion_impl {
    table_id _owner;
    const char* _status_removing;
    std::vector<generation_type> _generations;

public:
    object_storage_atomic_deletion_impl(table_id owner, const char* status_removing)
        : _owner(owner)
        , _status_removing(status_removing)
    {
    }

    future<> commit(const std::vector<shared_sstable>& ssts) override {
        _generations.reserve(ssts.size());
        for (auto& sst : ssts) {
            _generations.push_back(sst->generation());
        }
        co_await ssts.front()->manager().sstables_registry().batch_update_entry_status(_owner, ssts.front()->manager().get_local_host_id(), _generations, _status_removing);
    }

    future<> finalize() override {
        // commit() marks all SSTables as removing in the registry. During
        // atomic_deletion::execute(), each sstable::unlink() calls wipe(),
        // which deletes the object-storage components and removes the registry
        // entry for that SSTable. There is no batch-level state left to clean up.
        return make_ready_future<>();
    }
};

std::unique_ptr<atomic_deletion_impl> object_storage_base::make_atomic_deletion_impl() const {
    return std::make_unique<object_storage_atomic_deletion_impl>(owner(), status_removing);
}

bool object_storage_base::operator==(const storage& other) const noexcept {
    auto* other_object = dynamic_cast<const object_storage_base*>(&other);
    return other_object
            && _type == other_object->_type
            && _schema->id() == other_object->_schema->id()
            && _client.get() == other_object->_client.get()
            && _layout == other_object->_layout
            && _prefix == other_object->_prefix;
}

future<> object_storage_base::remove_by_registry_entry(entry_descriptor desc, locator::host_id node_owner) const {
    if (!desc.sid) {
        on_internal_error(sstlog, fmt::format("Cannot remove SSTable on object storage with generation={} from registry: has no sstable_id", desc.generation));
    }
    auto sid = *desc.sid;

    auto ref_name = make_ref_object_name(sid, desc.generation, node_owner);
    co_await delete_object(ref_name);
    sstlog.debug("Deleted reference {}", ref_name.str());

    auto refs = co_await list_object_storage_references(*_client, _bucket, prefix(), sid);
    if (!refs.empty()) {
        sstlog.debug("Reference {}: remaining_refs={}", ref_name.str(), refs.size());
        co_return;
    }

    co_await delete_components(all_possible_components(desc.version), sid, false);
    sstlog.debug("Reference {}: remaining_refs=0", ref_name.str());
}

future<> object_storage_base::unlink_component(const sstable& sst, component_type type) noexcept {
    auto name = make_object_name(sst, type);
    try {
        co_await _client->delete_object(name);
    } catch (...) {
        sstlog.warn("Failed to delete {}: {:t}. Ignoring.", name, std::current_exception());
    }
}

future<> object_storage_base::snapshot(const sstable& sst, sstring tag, incremental_backup incremental) const {
    if (incremental) {
        // Disabled for object-storage keyspaces in make_keyspace_config()
        // and in the incremental_backups API toggle.
        on_internal_error(sstlog, fmt::format("Incremental backup request for {} sstable {}: incremental backups are not supported on object storage",
                _type, sst.get_filename()));
    }
    return make_ready_future<>();
}

future<> object_storage_base::finalize_snapshot(const sstable& sst, sstring tag) const {
    // The snapshot is just one empty reference object: {prefix}/{sid}/refs/snapshot-<tag>/<generation>
    // Components are deleted only once the refs/ listing is empty, so this
    // marker pins the sstable's data for as long as it exists.
    auto sid = get_sstable_identifier(sst);
    auto ref_name = make_snapshot_ref_object_name(sid, sst.generation(), tag);
    co_await put_object(ref_name, ::memory_data_sink_buffers{}, object_storage_attributes{});
    sstlog.debug("Created snapshot reference {}", ref_name.str());
}

future<> object_storage_base::copy_components(const sstable& sst, sstable_id sid, const std::unordered_set<component_type>& excluded_components) const {
    auto prefix = this->prefix();
    co_await coroutine::parallel_for_each(sst.all_components(), [this, &sst, sid, &excluded_components, &prefix] (const std::pair<component_type, sstring>& p) -> future<> {
        if (excluded_components.contains(p.first)) {
            co_return;
        }
        co_await copy_object(make_object_name(sst, p.second, sst.generation()), object_name(_bucket, prefix, sid, p.second),
                make_sstable_object_attributes(p.first, sst));
    });
}

future<entry_descriptor> object_storage_base::clone(sstable& sst, generation_type gen, clone_cfg cfg) const {
    sstlog.debug("Cloning {} sstable_id={} generation={}: new_generation={} leave_unsealed={} may_use_reference_sharing={} excluded={} new_sstable_id={}",
            sst.get_filename(), sst.sstable_identifier(), sst.generation(),
            gen, cfg.leave_unsealed, cfg.may_use_reference_sharing, cfg.excluded_components, cfg.sid);

    if (cfg.may_use_reference_sharing && (!cfg.excluded_components.empty() || cfg.sid)) {
        on_internal_error(sstlog, "Object-storage clone cannot share components with excluded components or a new sstable id");
    }

    auto sid = cfg.may_use_reference_sharing ? get_sstable_identifier(sst) : cfg.sid.value_or(sstable_id(gen.as_uuid()));
    entry_descriptor desc(gen, sid, sst.get_version(), sst.get_format(), component_type::TOC);
    desc.state = sst.state();
    auto node_owner = sst.manager().get_local_host_id();
    co_await sst.manager().sstables_registry().create_entry(owner(), node_owner, status_creating, sst.state(), desc);

    co_await create_reference(sid, gen, node_owner);

    if (!cfg.may_use_reference_sharing) {
        // Scylla.db carries the sstable_id, so it is not copied, but rewritten with
        // the new one, unless the caller writes it itself.
        bool rewrite_scylla = cfg.excluded_components.insert(component_type::Scylla).second;
        co_await copy_components(sst, sid, cfg.excluded_components);
        if (rewrite_scylla) {
            auto scylla_metadata = co_await sst.copy_scylla_metadata();
            scylla_metadata->set_sstable_identifier(sid);
            auto scylla_metadata_bufs = co_await sst.serialize_scylla_metadata(std::move(*scylla_metadata));
            co_await put_object(object_name(_bucket, prefix(), sid, sstable_version_constants::get_component_map(sst.get_version()).at(component_type::Scylla)), std::move(*scylla_metadata_bufs), object_storage_attributes{});
        }
    }

    if (!cfg.leave_unsealed) {
        // Mark the cloned sstable as sealed in the registry
        co_await sst.manager().sstables_registry().update_entry_status(owner(), node_owner, gen, status_sealed);
    }

    sstlog.debug("clone sst: {} generation={}: done", sst.get_filename(), gen);
    co_return desc;
}

future<entry_descriptor> object_storage_base::clone_from(sstable& src, generation_type gen, clone_from_cfg cfg) const {
    auto* src_storage = dynamic_cast<const object_storage_base*>(&src.get_storage());
    if (!src_storage) {
        on_internal_error(sstlog, fmt::format("Cannot clone {} into {} storage: the source is not on object storage", src.get_filename(), _type));
    }
    // An object storage can copy an object only inside one endpoint. Each endpoint
    // has its own client, so another client means another endpoint.
    if (src_storage->_client.get() != _client.get()) {
        co_await coroutine::return_exception(std::invalid_argument(fmt::format("Cannot clone {} into {} storage: the source uses another endpoint", src.get_filename(), _type)));
    }
    // A copy can take a long time, so the copy must be abortable. The storage options
    // of a table have no abort source. So use the abort source which `src` was opened
    // with, which is the abort source of the restore.
    auto* as = src_storage->abort_source();

    auto src_sid = src_storage->get_sstable_identifier(src);
    // Share the components only if the TOC of `src` already has the object name which
    // this storage uses for `src_sid`, in the same bucket. This is true only for a
    // backup in the unified layout, in the location of this table.
    const auto& toc = sstable_version_constants::TOC_SUFFIX;
    auto share_components = cfg.may_use_reference_sharing
            && src_storage->_bucket == _bucket
            && src_storage->make_object_name(src, toc, src.generation()).str()
                    == object_name(_bucket, prefix(), src_sid, toc).str();
    // A shared clone keeps `src_sid`, so the clone uses the objects which are already
    // in place. A copied clone needs a new sstable_id, because the sstable_id is the
    // prefix of the object names. If the copy kept `src_sid`, two replicas which
    // restore the same backup sstable would write the same objects. The copy would
    // also overwrite the objects of the table which the backup was taken from, if
    // that table keeps its sstables in the same location.
    auto sid = share_components ? src_sid : sstable_id(gen.as_uuid());
    sstlog.debug("Cloning {} sstable_id={} generation={} into {}/{}: new_generation={} new_sstable_id={} share_components={}",
            src.get_filename(), src_sid, src.generation(), _bucket, prefix(), gen, sid, share_components);

    entry_descriptor desc(gen, sid, src.get_version(), src.get_format(), component_type::TOC);
    // `src` is opened in the upload state. The clone belongs to the restored table,
    // so the clone must be in the normal state, or the next boot does not find it.
    desc.state = sstable_state::normal;
    // `src` and this storage use the same sstables manager, because the node which
    // runs the restore opens both.
    auto node_owner = src.manager().get_local_host_id();
    co_await src.manager().sstables_registry().create_entry(owner(), node_owner, status_creating, *desc.state, desc);
    co_await create_reference(sid, gen, node_owner);

    if (share_components) {
        // The backup can be dropped before this node reference is created. Then the
        // drop can delete the components, and the clone would point to missing objects.
        // So check that the backup still has its reference. If not, undo the clone:
        // remove the node reference with remove_by_registry_entry(), which deletes the
        // components when no reference is left, remove the registry entry, and fail.
        auto backup_ref = object_name(_bucket, prefix(), sid, object_storage_backup_ref_name(cfg.backup_id, src.generation()));
        if (!co_await _client->object_exists(std::move(backup_ref), as)) {
            co_await remove_by_registry_entry(desc, node_owner);
            co_await src.manager().sstables_registry().delete_entry(owner(), node_owner, gen);
            co_await coroutine::return_exception(std::runtime_error(fmt::format("Cannot restore {}: backup {} does not hold the components of sstable_id={}",
                    src.get_filename(), cfg.backup_id, sid)));
        }
    } else {
        utils::get_local_injector().inject("fail_clone_from_before_copy", [] { throw std::runtime_error("Failing sstable clone"); });
        co_await coroutine::parallel_for_each(src.all_components(), [this, &src, src_storage, sid, as] (const std::pair<component_type, sstring>& p) -> future<> {
            auto dst = object_name(_bucket, prefix(), sid, p.second);
            if (p.first == component_type::Scylla) {
                // Scylla.db stores the sstable_id. A copy of Scylla.db would keep `src_sid`, and
                // loading the clone would fail, because `sid` is different. So write Scylla.db
                // again with `sid`.
                auto scylla_metadata = co_await src.copy_scylla_metadata();
                scylla_metadata->set_sstable_identifier(sid);
                auto scylla_metadata_bufs = co_await src.serialize_scylla_metadata(std::move(*scylla_metadata));
                co_await _client->put_object(std::move(dst), std::move(*scylla_metadata_bufs), make_sstable_object_attributes(p.first, src), as);
                co_return;
            }
            co_await _client->copy_object(src_storage->make_object_name(src, p.second, src.generation()),
                    std::move(dst), make_sstable_object_attributes(p.first, src), as);
        });
    }

    sstlog.debug("clone_from sst: {} new_generation={}: done", src.get_filename(), gen);
    co_return desc;
}

std::unique_ptr<sstables::storage> make_storage(sstables_manager& manager, schema_ptr schema, const data_dictionary::storage_options& s_opts, sstable_state state) {
    return std::visit(overloaded_functor {
        [state] (const data_dictionary::storage_options::local& loc) mutable -> std::unique_ptr<sstables::storage> {
            if (loc.dir.empty()) {
                on_internal_error(sstlog, "Local storage options is missing 'dir'");
            }
            return std::make_unique<sstables::filesystem_storage>(loc.dir.native(), state);
        },
        [&] (const data_dictionary::storage_options::object_storage& os) mutable -> std::unique_ptr<sstables::storage> {
            if (s_opts.is_s3_type()) {
                return std::make_unique<sstables::s3_storage>(schema, manager.get_endpoint_client(os.endpoint), os.bucket, os.location, os.layout, os.abort_source);
            }
            if (s_opts.is_gs_type()) {
                return std::make_unique<sstables::object_storage_base>("GS", schema, manager.get_endpoint_client(os.endpoint), os.bucket, os.location, os.layout, os.abort_source);
            }
            throw std::runtime_error(fmt::format("Not implemented: '{}'", os.type));
        }
    }, s_opts.value);
}

static lw_shared_ptr<const data_dictionary::storage_options> make_table_storage_options(const sstables_manager& mgr, const schema& s, const data_dictionary::storage_options::local&) {
    data_dictionary::storage_options nopts;
    const auto& data_dirs = mgr.get_config().data_file_directories;
    if (!data_dirs.empty()) {
        auto uuid_sstring = s.id().to_sstring();
        boost::erase_all(uuid_sstring, "-");
        nopts.value = data_dictionary::storage_options::local {
            .dir = fs::path(format("{}/{}/{}-{}", data_dirs[0], s.ks_name(), s.cf_name(), uuid_sstring)),
        };
    }
    return make_lw_shared<const data_dictionary::storage_options>(std::move(nopts));
}

std::vector<std::filesystem::path> get_local_directories(const std::vector<sstring>& data_file_directories, const data_dictionary::storage_options::local& so) {
    // see how this path is formatted by make_table_storage_options() above
    auto table_dir = so.dir.parent_path().filename() / so.dir.filename();
    return data_file_directories
            | std::views::transform([&table_dir] (const auto& datadir) {
                return std::filesystem::path(datadir) / table_dir;
            })
            | std::ranges::to<std::vector<std::filesystem::path>>();
}

static lw_shared_ptr<const data_dictionary::storage_options> make_table_storage_options(const sstables_manager& mgr, const schema& s, const data_dictionary::storage_options::object_storage& so) {
    data_dictionary::storage_options nopts;
    nopts.value = data_dictionary::storage_options::object_storage {
        .bucket = so.bucket,
        .endpoint = so.endpoint,
        .type = so.type,
        .disk_cache = so.disk_cache,
    };
    return make_lw_shared<const data_dictionary::storage_options>(std::move(nopts));
}

lw_shared_ptr<const data_dictionary::storage_options> make_table_storage_options(const sstables_manager& mgr, const schema& s, const data_dictionary::storage_options& so) {
    return std::visit([&mgr, &s] (const auto& so) { return make_table_storage_options(mgr, s, so); }, so.value);
}

future<> init_table_directories(const std::vector<std::filesystem::path>& dirs) {
    co_await coroutine::parallel_for_each(dirs, [] (const fs::path& path) -> future<> {
        auto dir = path.native();
        co_await io_check([&dir] { return recursive_touch_directory(dir); });
        co_await io_check([&dir] { return touch_directory(dir + "/upload"); });
        co_await io_check([&dir] { return touch_directory(dir + "/staging"); });
    });
}

future<> init_keyspace_storage(const sstables_manager& mgr, const data_dictionary::storage_options& so, sstring ks_name) {
    co_await std::visit(overloaded_functor {
        [&mgr, &ks_name] (const data_dictionary::storage_options::local&) -> future<> {
            const auto& data_dirs = mgr.get_config().data_file_directories;
            if (data_dirs.size() > 0) {
                auto dir = format("{}/{}", data_dirs[0], ks_name);
                co_await io_check([&dir] { return touch_directory(dir); });
            }
        },
        [] (const data_dictionary::storage_options::object_storage&) -> future<> {
            co_return;
        }
    }, so.value);
}

} // namespace sstables
