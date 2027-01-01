/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/archiver.hh"

#include <filesystem>
#include <functional>
#include <seastar/core/metrics.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/core/with_timeout.hh>
#include <seastar/coroutine/all.hh>
#include <seastar/util/closeable.hh>
#include "data_dictionary/keyspace_metadata.hh"
#include "db/cluster_config_registry.hh"
#include "db/commitlog/commitlog_extensions.hh"
#include "db/data_key_provider.hh"
#include "db/pitr/archive_reader.hh"
#include "db/extensions.hh"
#include "db/pitr/backup_period.hh"
#include "db/pitr/node_object.hh"
#include "db/pitr/restore.hh"
#include "db/pitr/schema_history.hh"
#include "db/system_keyspace.hh"
#include "locator/token_metadata.hh"
#include "replica/database.hh"
#include "sstables/object_storage_client.hh"
#include "sstables/sstables_manager.hh"
#include "utils/error_injection.hh"
#include "utils/exceptions.hh"
#include "utils/lister.hh"
#include "utils/log.hh"
#include "utils/memory_data_sink.hh"

namespace db::pitr {

static logging::logger archiver_log("pitr_archiver");

namespace reg = db::cluster_config_registry;

// A round starts before its time when this much of a shard's commitlog waits.
// An object with so much data costs much more to keep than to upload, so there
// is no reason to wait, and meanwhile the commitlog's files take disk space.
static constexpr uint64_t early_round_bytes = 128 << 20;

// A shard that has this much to upload does it by itself. The price of the
// request is then small, compared to the price of keeping the object.
static constexpr uint64_t min_own_object_bytes = 1 << 20;
// Shard 0 doesn't put more than about this much in one object.
static constexpr uint64_t max_object_bytes = 16 << 20;

// How long to wait before trying again after a round failed, if it isn't yet the
// time of the next one.
static constexpr std::chrono::seconds retry_delay{30};

// How long a snapshot waits to know the number of the last object.
static constexpr std::chrono::seconds listing_timeout{10};

namespace {

// Keeps the segments that are released after the archiver stopped, for its next
// start.
class move_always final : public commitlog::segment_archiver {
    action on_segment_released(segment_id_type, uint64_t) noexcept override {
        return action::move;
    }
    void on_segment_moved(segment_id_type, const sstring&, uint64_t) noexcept override {}
    void on_segment_move_failed(segment_id_type) noexcept override {}
};

// There are no tables to archive any more, after an operation failed.
class nothing_to_archive : public std::exception {
public:
    const char* what() const noexcept override {
        return "no table has continuous backup";
    }
};

// The encryption key of a table isn't available, so its writes can't be
// uploaded.
class missing_encryption_key : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

}

static commitlog::segment_archiver& get_move_always() {
    static thread_local move_always instance;
    return instance;
}

archiver::archiver(config cfg, replica::database& db, db::system_keyspace& sys_ks, sstables::storage_manager& sstm, cluster_config_manager& ccm,
        const locator::shared_token_metadata& stm)
    : _cfg(cfg), _db(db), _sys_ks(sys_ks), _sstm(sstm), _ccm(ccm), _stm(stm)
    , _changed_periods{db::system_keyspace::continuous_backup_periods()}
    , _find_ended_backups([this] { return find_ended_backups(); })
{}

future<> archiver::attach() {
    _log = _db.commitlog();
    if (!_log) {
        co_return;
    }
    _filesystem_size = (co_await engine().file_system_space(std::filesystem::path(std::string_view(_log->archive_directory())).parent_path().native())).capacity;
    for (auto& path : co_await _log->get_segments_to_replay()) {
        _old_segments.insert(commitlog::descriptor(std::filesystem::path(path).filename().string()).id);
    }
    co_await scan_archive_directory();
    _enabled_callback = _ccm.register_config_callback(sstring(reg::option_name::continuous_backup_enabled),
            [this] (const reg::option& opt, const cluster_config_manager::lookup_context&, std::optional<sstring> value) {
        if (reg::to_boolean(opt, value)) {
            _enabled_now = true;
            if (!std::exchange(_active, true)) {
                _wake_up.signal();
            }
        }
        return make_ready_future<>();
    });
    co_await update_tables();
    _log->set_archiver(this);
    register_metrics();
}

future<> archiver::start_archiving(service::raft_group0_client& group0_client) {
    if (_log) {
        // There may have been changes since attach().
        _changed_periods.forget();
        _changed_periods.start(group0_client);
        _archiving_fiber = with_scheduling_group(_cfg.sched_group, [this] { return archiving_fiber(); });
    }
    return make_ready_future<>();
}

future<> archiver::stop_archiving() {
    _changed_periods.stop();
    _as.request_abort();
    _wake_up.broadcast();
    _segment_moved.broadcast();
    _round_done.broadcast();
    co_await std::exchange(_archiving_fiber, make_ready_future<>());
    _round_done.broadcast();
}

future<> archiver::stop() {
    co_await _gate.close();
    co_await _enabled_callback.stop();
    co_await _find_ended_backups.join();
    if (_log) {
        _log->set_archiver(_active ? &get_move_always() : nullptr);
    }
    _metrics.clear();
}

future<> archiver::scan_archive_directory() {
    const auto dir = _log->archive_directory();
    if (!co_await file_exists(dir)) {
        co_return;
    }
    std::vector<sstring> paths;
    auto lister = directory_lister(std::filesystem::path(std::string_view(dir)), lister::dir_entry_types::of<directory_entry_type::regular>());
    co_await with_closeable(std::move(lister), coroutine::lambda([&] (directory_lister& lister) -> future<> {
        while (auto entry = co_await lister.get()) {
            // The extensions keep files of their own, whose names begin with
            // a dot.
            if (entry->name.starts_with(commitlog::descriptor::FILENAME_PREFIX)) {
                paths.push_back(dir + "/" + entry->name);
            }
        }
    }));
    // Each file is of one shard, as in delete_segments().
    auto groups = commitlog::split_segments_for_delete(std::move(paths), this_smp_shard_count());
    for (auto& path : groups[this_shard_id()]) {
        const commitlog::descriptor d(std::filesystem::path(std::string_view(path)).filename().string());
        const auto size = co_await file_size(path);
        _segments.insert_or_assign(d.id, tracked_segment{.size = size, .moved_path = path, .unknown_end = true});
    }
}

commitlog::segment_archiver::action archiver::on_segment_released(segment_id_type id, uint64_t synced_size) noexcept {
    try {
        if (!_active) {
            _segments.erase(id);
            return action::release;
        }
        auto& s = _segments[id];
        s.size = std::max(s.size, synced_size);
        s.unknown_end = _old_segments.contains(id);
        if (s.archived >= s.size) {
            _segments.erase(id);
            return action::release;
        }
        // A segment from before start is moved anyway.
        if (!s.unknown_end && moved_bytes() + s.size > max_moved_bytes()) {
            _segments_waiting = true;
            return action::wait;
        }
        s.moving = true;
        return action::move;
    } catch (...) {
        archiver_log.error("Failed to handle the release of commitlog segment {}: {:t}", id, std::current_exception());
        _segments_waiting = true;
        return action::wait;
    }
}

void archiver::on_segment_moved(segment_id_type id, const sstring& path, uint64_t size) noexcept {
    auto it = _segments.find(id);
    if (it == _segments.end()) {
        // Moved because the release failed. It is found on the next start.
        return;
    }
    it->second.moved_path = path;
    it->second.moving = false;
    _segment_moved.broadcast();
}

void archiver::on_segment_move_failed(segment_id_type id) noexcept {
    // Until the commitlog tries again, the file can be read where it is. If it
    // isn't there, reading it fails, and so does the round.
    if (auto it = _segments.find(id); it != _segments.end()) {
        it->second.moving = false;
        _segment_moved.broadcast();
    }
}

void archiver::update_segments() {
    for (auto& synced : _log->synced_segments()) {
        auto& s = _segments[synced.id];
        s.size = std::max(s.size, synced.synced_size);
        s.unknown_end = _old_segments.contains(synced.id);
    }
}

future<> archiver::find_ended_backups() {
    auto changes = _changed_periods.take();
    auto known_until = _ended_known_until;
    std::exception_ptr ex;
    try {
        co_await for_each_changed_history(_sys_ks.query_processor(), changes, [&] (backup_history h) {
            if (h.dropped() || (h.disabled() && !disabling_gives_up_backup(h.keyspace_name))) {
                const auto ended = *h.periods.back().end;
                // Other changes in the same keyspace, such as new snapshots,
                // bring also the old ones here.
                if (ended > _ended_archived_until) {
                    // The last one of the tables that had this ID, one after the other.
                    auto& end = _ended_backups.try_emplace(h.table, api::min_timestamp).first->second;
                    end = std::max(end, ended);
                    known_until = std::max(known_until, ended);
                }
            }
        });
        // One command can end the backups of many tables, with the same
        // timestamp, and maybe only some of them were there.
        if (!_changed_periods.changed()) {
            _ended_known_until = known_until;
        }
    } catch (...) {
        ex = std::current_exception();
        _changed_periods.put_back(std::move(changes));
    }
    if (ex) {
        co_await coroutine::return_exception_ptr(std::move(ex));
    }
}

future<archiver::ended_backups_map> archiver::ended_backups() {
    auto ret = co_await container().invoke_on(0, [] (archiver& a) -> future<ended_backups_map> {
        co_await a._find_ended_backups.trigger();
        co_return a._ended_backups;
    });
    co_return ret;
}

// How long after the continuous backup of an existing table ended this node can
// still get writes from before that.
static api::timestamp_type last_writes_delay() {
    // For tests, that should not wait so long.
    const auto ms = utils::get_local_injector().inject_parameter<int64_t>("pitr_last_writes_delay_ms");
    return std::chrono::microseconds(ms ? std::chrono::milliseconds(*ms) : max_write_delay).count();
}

future<> archiver::update_tables() {
    static const auto& opt = *reg::find(reg::option_name::continuous_backup_enabled);
    static const auto& location_opt = *reg::find(reg::option_name::continuous_backup_location);
    std::unordered_map<table_id, api::timestamp_type> tables;
    // The option is also true for tables that can't have continuous backup, for
    // example because of durable_writes = false. This may change without a
    // change of the option, so the archiver remains active.
    bool enabled = false;
    // A table may get continuous backup after it was checked.
    _enabled_now = false;
    co_await _db.get_tables_metadata().for_each_table_gently([&] (table_id id, lw_shared_ptr<replica::table> t) {
        const auto s = t->schema();
        if (!_ccm.resolve_boolean_config(opt, {.keyspace_name = s->ks_name(), .table_name = s->cf_name()})) {
            return make_ready_future<>();
        }
        enabled = true;
        if (!unsupported_reason(*_db.find_keyspace(s->ks_name()).metadata(), *s)) {
            tables.emplace(id, api::max_timestamp);
        }
        return make_ready_future<>();
    });
    // When no table has continuous backup, the location can be removed. Then
    // there is nowhere to archive the last writes of the tables that had it.
    ended_backups_map ended;
    if (!_ccm.resolve_text_config(location_opt, {}).empty()) {
        ended = co_await ended_backups();
        for (const auto& [id, end] : ended) {
            tables.emplace(id, end);
        }
    }
    // A restore needs all the writes that were made before it started. When it
    // starts its source has continuous backup, but then the source may be
    // dropped, or its continuous backup disabled, before these writes are
    // archived, and maybe before any round saw it.
    for (auto id : co_await restore_sources(_sys_ks.query_processor())) {
        const auto it = ended.find(id);
        tables.emplace(id, it == ended.end() ? api::max_timestamp : it->second);
    }
    _tables = std::move(tables);
    _active = enabled || !_tables.empty() || _enabled_now;
}

future<> archiver::report_failure(uint64_t sync_calls, std::exception_ptr error) {
    ++_stats.errors;
    return container().invoke_on(0, [sync_calls, error = std::move(error)] (archiver& a) {
        a._last_failed_sync_call = std::max(a._last_failed_sync_call, sync_calls);
        a._last_error = error;
        a._last_error_time = db_clock::now();
        a._round_done.broadcast();
    });
}

std::map<shard_id, std::vector<commitlog_range>> archiver::pending_ranges() const {
    std::map<shard_id, std::vector<commitlog_range>> ret;
    for (auto& [id, s] : _segments) {
        if (s.archived < s.size) {
            ret[replay_position(id).shard_id()].push_back({.segment = id, .begin = s.archived, .end = s.size, .unknown_end = s.unknown_end, .archived_until = s.archived_until});
        }
    }
    return ret;
}

future<sstring> archiver::segment_path(segment_id_type id) {
    co_await _segment_moved.when([&] { return _as.abort_requested() || !_segments.at(id).moving; });
    _as.check();
    if (const auto& path = _segments.at(id).moved_path; !path.empty()) {
        co_return path;
    }
    for (auto& s : _log->synced_segments()) {
        if (s.id == id) {
            co_return std::move(s.path);
        }
    }
    throw std::runtime_error(fmt::format("the file of commitlog segment {} is missing", id));
}

future<std::optional<section_key>> archiver::find_key(table_id id) {
    const auto t = _db.get_tables_metadata().get_table_if_exists(id);
    const auto s = t ? t->schema() : co_await read_dropped_schema(_sys_ks.query_processor(), id);
    if (!s) {
        // The table can't be restored without its schema anyway.
        archiver_log.warn("The last writes of the dropped table {} are not backed up, because its schema is not known any more", id);
        co_return std::nullopt;
    }
    section_key ret;
    if (auto* keys = _db.extensions().get_data_key_provider()) {
        try {
            if (auto key = co_await keys->key_for_write(*s)) {
                ret.key = make_lw_shared<const data_key>(std::move(*key));
            }
        } catch (const data_key_unusable&) {
            if (!t) {
                // This will never be solved, and the other tables should not
                // wait for it. Writing the backup in plain text is worse.
                archiver_log.error("The last writes of the dropped table {}.{} are not backed up, because its encryption key can't be used: {:t}",
                        s->ks_name(), s->cf_name(), std::current_exception());
                co_return std::nullopt;
            }
            std::throw_with_nested(missing_encryption_key(fmt::format("cannot use the encryption key of table {}.{}", s->ks_name(), s->cf_name())));
        } catch (...) {
            std::throw_with_nested(missing_encryption_key(fmt::format("cannot get the encryption key of table {}.{}", s->ks_name(), s->cf_name())));
        }
    }
    co_return ret;
}

void archiver::mark_archived(std::span<const commitlog_range> ranges) {
    for (auto& r : ranges) {
        if (auto it = _segments.find(r.segment); it != _segments.end()) {
            it->second.archived = r.end;
        }
    }
}

future<> archiver::delete_archived_files() {
    std::vector<std::pair<segment_id_type, sstring>> files;
    for (auto& [id, s] : _segments) {
        if (!s.moved_path.empty() && s.archived >= s.size) {
            files.emplace_back(id, s.moved_path);
        }
    }
    for (auto& [id, path] : files) {
        for (auto* ext : _db.extensions().commitlog_file_extensions()) {
            co_await ext->before_delete(path);
        }
        co_await remove_file(path);
        _segments.erase(id);
        archiver_log.debug("Deleted {}, which is archived", path);
    }
    if (std::exchange(_segments_waiting, false)) {
        co_await _log->wait_for_pending_deletes();
    }
}

locator::host_id archiver::my_id() const {
    return _stm.get()->get_my_id();
}

future<> archiver::retry_storage(std::string_view what, noncopyable_function<future<>(const archive_storage&)> op) {
    for (auto delay = std::chrono::seconds(1);; delay = std::min(delay * 2, std::chrono::seconds(30))) {
        _as.check();
        const auto sync_calls = _sync_calls;
        std::exception_ptr ex;
        try {
            // The endpoint's credentials may be changed because of the failure.
            const auto dest = current_archive_storage(_ccm, _sstm);
            co_await op(dest);
            co_return;
        } catch (...) {
            ex = std::current_exception();
        }
        _as.check();
        co_await report_failure(sync_calls, ex);
        archiver_log.warn("Failed to {}, will retry: {:t}", what, ex);
        try {
            // sync_node() and stop_archiving() don't wait for the delay, also if
            // they were called during the failed attempt.
            co_await _wake_up.wait(delay, [&] { return _as.abort_requested() || _sync_calls != sync_calls; });
        } catch (const condition_variable_timed_out&) {
        }
        co_await update_tables();
        if (_tables.empty()) {
            throw nothing_to_archive();
        }
    }
}

future<> archiver::find_last_object(const archive_storage& dest) {
    const auto units = co_await get_units(_listing, 1, _as);
    const auto location = fmt::format("{}/{}/{}", dest.loc.endpoint, dest.loc.bucket, dest.loc.prefix);
    if (_last_object && _listed_location == location) {
        co_return;
    }
    std::optional<archive_object_name> last;
    // There may be very many objects, and it isn't possible to list them from
    // the end. But usually the node was not down for long.
    const uint64_t yesterday = (db_clock::now() - std::chrono::days(1)).time_since_epoch().count();
    for (const uint64_t from : {yesterday, uint64_t(0)}) {
        for (const bool late : {false, true}) {
            const auto prefix = archive_prefix(dest.loc, my_id(), late);
            auto lister = dest.client->make_object_lister(dest.loc.bucket, prefix, [] (const std::filesystem::path&, const directory_entry&) { return true; },
                    &_as, prefix + archive_objects_from(from));
            co_await with_closeable(std::move(lister), coroutine::lambda([&] (abstract_lister& lister) -> future<> {
                while (auto entry = co_await lister.get()) {
                    if (auto name = archive_object_name::parse(entry->name); name && (!last || name->number > last->number)) {
                        last = *name;
                    }
                }
            }));
        }
        if (last) {
            break;
        }
    }
    if (last) {
        try {
            archive_reader reader(dest, archive_prefix(dest.loc, my_id(), last->late()) + last->to_string(), last->size, _as);
            for (const auto& position : (co_await reader.footer()).archived_until) {
                auto& until = _archived_until_position[position.shard_id()];
                until = std::max(until, position);
            }
        } catch (const malformed_archive_error& e) {
            // Archiving something twice is harmless.
            archiver_log.warn("Cannot read from {} what this node already archived, so everything that is still on its disk is archived again: {}",
                    last->to_string(), e.what());
        }
    }
    _last_stored_object = last ? last->number : 0;
    _last_object = std::max(_last_object.value_or(0), _last_stored_object);
    _listed_location = location;
}

future<std::optional<uint64_t>> archiver::first_object_of_new_entries() {
    const auto holder = _gate.hold();
    try {
        // After a timeout, it continues in the background.
        co_await with_timeout(lowres_clock::now() + listing_timeout, [] (archiver& a) -> future<> {
            const auto holder = a._gate.hold();
            const auto dest = current_archive_storage(a._ccm, a._sstm);
            co_await a.find_last_object(dest);
        } (*this));
    } catch (...) {
        archiver_log.info("Cannot list the archived commitlog: {:t}", std::current_exception());
        co_return std::nullopt;
    }
    // An object gets its number only when its contents are ready. So those that
    // are being stored now have only earlier entries, whatever their numbers are.
    // Not *_last_object + 1: if that object wasn't stored yet, and the node
    // crashes before it is, its number may be used again. But never a number
    // before that of an object that was stored, also if the clock goes back.
    co_return _last_stored_object + 1;
}

future<archiver::new_object> archiver::begin_object(std::map<uint32_t, replay_position> archived_until) {
    if (!_last_object) {
        // The first table got continuous backup after this round began.
        co_await retry_storage("list the archived commitlog", [this] (const archive_storage& dest) { return find_last_object(dest); });
    }
    const uint64_t now = db_clock::now().time_since_epoch().count();
    _last_object = std::max(*_last_object + 1, now);
    for (const auto& [shard, position] : _archived_until_position) {
        archived_until.try_emplace(shard, position);
    }
    co_return new_object{.number = *_last_object, .archived_until = std::move(archived_until)};
}

void archiver::end_object(uint64_t number, const std::map<uint32_t, replay_position>& archived_until) {
    _last_stored_object = std::max(_last_stored_object, number);
    for (const auto& [shard, position] : archived_until) {
        auto& until = _archived_until_position[shard];
        until = std::max(until, position);
    }
}

void archiver::skip_archived(const std::map<uint32_t, replay_position>& archived_until) {
    // The commitlog is archived in order, so everything before these positions
    // was archived, or has no writes that should be. The segment of this
    // position is still read from its beginning, for the schemas that are there.
    for (auto& [id, s] : _segments) {
        const auto it = archived_until.find(replay_position(id).shard_id());
        if (!s.unknown_end || it == archived_until.end()) {
            continue;
        }
        if (id < it->second.id || (id == it->second.id && it->second.pos >= s.size)) {
            s.archived = s.size;
        } else if (id == it->second.id) {
            s.archived_until = it->second.pos;
        }
    }
}

future<> archiver::store(const std::vector<const archive_part*>& parts) {
    std::map<uint32_t, replay_position> archived_until;
    auto min_timestamp = api::max_timestamp;
    for (const auto* part : parts) {
        archived_until[part->archived_until.shard_id()] = part->archived_until;
        for (const auto& s : part->sections) {
            min_timestamp = std::min(min_timestamp, s.info.min_timestamp);
        }
    }
    const auto object = co_await container().invoke_on(0, [&] (archiver& a) { return a.begin_object(archived_until); });
    ::memory_data_sink_buffers data;
    auto out = output_stream<char>(data_sink(std::make_unique<memory_data_sink>(data)));
    std::exception_ptr ex;
    try {
        co_await write_archive_object(out, parts, {.host = my_id(), .number = object.number}, object.archived_until);
    } catch (...) {
        ex = std::current_exception();
    }
    co_await out.close();
    if (ex) {
        co_await coroutine::return_exception_ptr(std::move(ex));
    }
    const auto name = archive_object_name{.number = object.number, .min_timestamp = min_timestamp, .size = data.size()};
    co_await retry_storage("upload the commitlog", [&] (const archive_storage& dest) {
        // The client consumes the buffers, and we may need them again.
        ::memory_data_sink_buffers copy;
        for (auto& buf : data.buffers()) {
            copy.push_back(buf.share());
        }
        return dest.client->put_object(sstables::object_name(dest.loc.bucket, archive_prefix(dest.loc, my_id(), name.late()) + name.to_string()), std::move(copy), {}, &_as);
    });
    ++_stats.objects;
    _stats.bytes += data.size();
    archiver_log.debug("Uploaded {} ({} bytes, of {} shards)", name.to_string(), data.size(), parts.size());
    co_await container().invoke_on(0, [&] (archiver& a) { a.end_object(object.number, archived_until); });
}

future<> archiver::store_one(archive_part part) {
    if (!part.sections.empty()) {
        co_await store({&part});
    }
}

future<archiver::shard_writes> archiver::read_new_writes() {
    shard_writes ret;
    const auto sync_calls = _sync_calls;
    _round_ranges.clear();
    std::exception_ptr ex;
    try {
        // All the writes of these from before their backup ended are in this round,
        // so later rounds don't need them. As long as the table exists, it can still
        // get such writes for a short time. It may exist also after it was dropped:
        // this shard may not know it yet, or a new table has the same ID.
        const auto now = api::new_timestamp();
        for (const auto& [id, end] : co_await ended_backups()) {
            if (_db.get_tables_metadata().contains(id) && now < end + last_writes_delay()) {
                ret.still_written.push_back(id);
            }
        }
        co_await _log->sync_all_segments();
        update_segments();
        auto pending = pending_ranges();

        // The settings must be at least as new as the writes: a table may have been
        // created with continuous backup, and written to, just now. The other way
        // around is harmless.
        co_await _ccm.refresh();
        _as.check();
        co_await update_tables();
        const auto archived_tables = _tables;
        if (_active) {
            // The archive knows the writes by their positions, also after the
            // segments are deleted from the disk.
            try {
                co_await _log->never_reuse_ids();
            } catch (...) {
                // Uploading what the disk still has is more important.
                archiver_log.error("Failed to reserve ids of commitlog segments, will retry: {:t}", std::current_exception());
            }
        }

        archive_builder_config cfg;
        cfg.archive_before = [&] (table_id id) {
            const auto it = archived_tables.find(id);
            return it == archived_tables.end() ? std::nullopt : std::make_optional(it->second);
        };
        // The commitlog was synced before this, so a write that was made after
        // encryption was enabled for its table is never archived unencrypted.
        cfg.find_key = [this] (table_id id) { return find_key(id); };
        cfg.segment_path = [this] (segment_id_type id) { return segment_path(id); };
        cfg.extensions = &_db.extensions();
        cfg.store = [&] (archive_part part) { return store_one(std::move(part)); };
        for (auto& [writer, ranges] : pending) {
            if (archived_tables.empty()) {
                mark_archived(ranges);
                continue;
            }
            std::span<const commitlog_range> left(ranges);
            while (!left.empty()) {
                auto [n, rest] = co_await build_archive_parts(cfg, left);
                const auto done = left.first(n);
                left = left.subspan(n);
                // Only the last part can wait for shard 0. Otherwise, later writes
                // would be archived before it.
                if (left.empty() && !rest.sections.empty() && rest.size < min_own_object_bytes) {
                    ret.parts.push_back(std::move(rest));
                    std::ranges::copy(done, std::back_inserter(_round_ranges));
                    continue;
                }
                co_await store_one(std::move(rest));
                mark_archived(done);
                co_await delete_archived_files();
            }
        }
        _missing_encryption_key = false;
        co_return ret;
    } catch (const nothing_to_archive&) {
        // The next round deletes what waits to be archived.
        _missing_encryption_key = false;
    } catch (...) {
        ex = std::current_exception();
    }
    _round_ranges.clear();
    ret.parts.clear();
    ret.failed = true;
    if (ex) {
        _as.check();
        _missing_encryption_key = try_catch<missing_encryption_key>(ex) != nullptr;
        archiver_log.error("Failed to archive the commitlog, will retry: {:t}", ex);
        co_await report_failure(sync_calls, std::move(ex));
    }
    co_return ret;
}

future<> archiver::finish_round() {
    mark_archived(std::exchange(_round_ranges, {}));
    co_await delete_archived_files();
    if (!_active) {
        std::erase_if(_segments, [] (auto& e) { return !e.second.moving && e.second.moved_path.empty(); });
    }
}

future<> archiver::store_together(const std::vector<foreign_ptr<std::unique_ptr<shard_writes>>>& writes) {
    std::vector<const archive_part*> parts;
    size_t size = 0;
    size_t footer_size = 0;
    for (const auto& w : writes) {
        for (const auto& part : w->parts) {
            parts.push_back(&part);
            size += part.size;
            footer_size += part.footer_size;
            if (size >= max_object_bytes || footer_size >= enough_footer_bytes) {
                co_await store(std::exchange(parts, {}));
                size = footer_size = 0;
            }
        }
    }
    if (!parts.empty()) {
        co_await store(parts);
    }
}

future<bool> archiver::archive_round() {
    const auto now = db_clock::now();
    co_await _ccm.refresh();
    co_await update_tables();
    if (!_tables.empty()) {
        co_await retry_storage("list the archived commitlog", [this] (const archive_storage& dest) { return find_last_object(dest); });
        if (!std::exchange(_skipped_archived, true)) {
            co_await container().invoke_on_all(&archiver::skip_archived, _archived_until_position);
        }
    }
    // Without a location nothing is archived, but it may be set again.
    const bool has_location = !_ccm.resolve_text_config(*reg::find(reg::option_name::continuous_backup_location), {}).empty();
    auto ended = has_location ? co_await ended_backups() : ended_backups_map();
    auto ended_until = has_location ? _ended_known_until : api::min_timestamp;
    std::vector<foreign_ptr<std::unique_ptr<shard_writes>>> writes(this_smp_shard_count());
    co_await container().invoke_on_all([&] (archiver& a) -> future<> {
        writes[this_shard_id()] = make_foreign(std::make_unique<shard_writes>(co_await a.read_new_writes()));
    });
    co_await store_together(writes);
    co_await container().invoke_on_all([&] (archiver& a) -> future<> {
        auto& w = *writes[this_shard_id()];
        if (!w.failed) {
            co_await a.finish_round();
        }
        w.active = a._active || !a._segments.empty();
    });
    _needs_rounds = std::ranges::any_of(writes, [] (const auto& w) { return w->active; });
    bool failed = std::ranges::any_of(writes, [] (const auto& w) { return w->failed; });
    if (!failed && has_location) {
        _archived_until = now;
        for (const auto& w : writes) {
            for (auto id : w->still_written) {
                if (const auto it = ended.find(id); it != ended.end()) {
                    ended_until = std::min(ended_until, it->second - 1);
                    ended.erase(it);
                }
            }
        }
        _ended_archived_until = std::max(_ended_archived_until, ended_until);
        std::erase_if(_ended_backups, [&] (const auto& e) {
            const auto it = ended.find(e.first);
            return it != ended.end() && it->second == e.second;
        });
    }
    const auto sync_calls = _sync_calls;
    std::exception_ptr ex;
    try {
        co_await store_node_object();
    } catch (...) {
        ex = std::current_exception();
    }
    if (ex) {
        _as.check();
        failed = true;
        archiver_log.warn("Failed to update the node's object, will retry: {:t}", ex);
        co_await report_failure(sync_calls, std::move(ex));
    }
    co_return !failed;
}

future<> archiver::archiving_fiber() {
    auto next = lowres_clock::now() + interval();
    bool failed = false;
    while (true) {
        const auto must_start = [&] { return _as.abort_requested() || _rounds_requested > _rounds_started; };
        while (!must_start() && lowres_clock::now() < next) {
            if (!_needs_rounds) {
                co_await _wake_up.wait([&] { return must_start() || _active; });
                _needs_rounds = true;
                next = std::min(next, lowres_clock::now() + interval());
                continue;
            }
            try {
                // Often enough to notice in time that a lot is waiting.
                co_await _wake_up.wait(std::min<lowres_clock::duration>(std::chrono::seconds(1), next - lowres_clock::now()));
            } catch (const condition_variable_timed_out&) {
            }
            // The option may have been changed.
            next = std::min(next, lowres_clock::now() + interval());
            if (!failed && !must_start() && co_await container().map_reduce0([] (archiver& a) { return a.pending_bytes() >= early_round_bytes; },
                    false, std::logical_or<bool>())) {
                break;
            }
        }
        if (_as.abort_requested()) {
            co_return;
        }
        const auto round = ++_rounds_started;
        const auto sync_calls = _sync_calls;
        next = lowres_clock::now() + interval();
        failed = true;
        std::exception_ptr ex;
        try {
            failed = !co_await archive_round();
            if (!failed) {
                _rounds_done = round;
            }
        } catch (const nothing_to_archive&) {
            // The next round deletes what waits to be archived.
            _rounds_requested = std::max(_rounds_requested, _rounds_started + 1);
        } catch (const abort_requested_exception&) {
            co_return;
        } catch (...) {
            if (_as.abort_requested()) {
                co_return;
            }
            archiver_log.error("Failed to archive the commitlog, will retry: {:t}", std::current_exception());
            ex = std::current_exception();
        }
        if (ex) {
            co_await report_failure(sync_calls, std::move(ex));
        }
        if (failed) {
            next = std::min<lowres_clock::time_point>(next, lowres_clock::now() + retry_delay);
        }
        _round_done.broadcast();
    }
}

future<> archiver::sync_node() {
    const auto holder = _gate.hold();
    // An ALTER CLUSTER that was just done, for example to correct a wrong
    // location, may not be in the cache yet.
    co_await _ccm.refresh();
    co_await container().invoke_on(0, [] (archiver& a) -> future<> {
        if (!a._log) {
            co_return;
        }
        // The round that runs now, if any, may have started before the last
        // writes.
        const auto target = a._rounds_requested = a._rounds_started + 1;
        const auto call = ++a._sync_calls;
        co_await a.container().invoke_on_all([call] (archiver& a) {
            a._sync_calls = std::max(a._sync_calls, call);
            a._wake_up.broadcast();
        });
        co_await a._round_done.when([&] {
            return a._as.abort_requested() || a._rounds_done >= target || a._last_failed_sync_call >= call;
        });
        a._as.check();
        if (a._rounds_done < target) {
            std::rethrow_exception(a._last_error);
        }
    });
}

future<> archiver::archive_before_leaving() {
    try {
        co_await container().invoke_on(0, [] (archiver& a) { a._left_since = db_clock::now(); });
        if (!(co_await node_status()).active) {
            co_return;
        }
        archiver_log.info("Archiving the last writes of this node");
        // After a timeout, the round continues in the background.
        co_await with_timeout(lowres_clock::now() + std::chrono::minutes(1), sync_node());
        archiver_log.info("Archived the last writes of this node");
    } catch (...) {
        archiver_log.warn("The last writes of this node were not archived, and may be missing from the continuous backup if its disk "
                "is deleted now. Archiving continues as long as Scylla runs, and is complete when the metric "
                "scylla_pitr_pending_bytes is 0 in all the shards. The reason: {:t}", std::current_exception());
    }
}

uint64_t archiver::pending_bytes() const {
    uint64_t ret = 0;
    for (auto& [id, s] : _segments) {
        ret += s.size - s.archived;
    }
    if (_log) {
        for (auto& synced : _log->synced_segments()) {
            auto it = _segments.find(synced.id);
            const auto known = it != _segments.end() ? it->second.size : 0;
            ret += synced.synced_size > known ? synced.synced_size - known : 0;
        }
    }
    return ret;
}

uint64_t archiver::moved_bytes() const {
    uint64_t ret = 0;
    for (auto& [id, s] : _segments) {
        if (s.moving || !s.moved_path.empty()) {
            ret += s.size;
        }
    }
    return ret;
}

uint64_t archiver::max_moved_bytes() const {
    static const auto& opt = *reg::find(reg::option_name::continuous_backup_max_pending_mb);
    const uint64_t mb = _ccm.resolve_integer_config(opt, {});
    return (mb ? mb << 20 : _filesystem_size / 10) / this_smp_shard_count();
}

std::chrono::seconds archiver::interval() const {
    static const auto& opt = *reg::find(reg::option_name::continuous_backup_sealing_seconds);
    return std::chrono::seconds(_ccm.resolve_integer_config(opt, {}));
}

future<archive_status> archiver::node_status() {
    const auto holder = _gate.hold();
    auto ret = co_await container().invoke_on(0, [] (archiver& a) {
        return archive_status{
            .archived_until = a._archived_until,
            .last_error = a._last_error ? sstring(fmt::to_string(a._last_error)) : sstring(),
            .last_error_time = a._last_error_time,
        };
    });
    std::tie(ret.active, ret.pending_bytes) = co_await container().map_reduce0([] (archiver& a) {
        return std::pair(a._active, a._active ? a.pending_bytes() : 0);
    }, std::pair(false, uint64_t(0)), [] (auto a, auto b) { return std::pair(a.first || b.first, a.second + b.second); });
    co_return ret;
}

future<> archiver::store_node_object() {
    const auto s = co_await node_status();
    // Once more after there is nothing to back up: what was written until the
    // continuous backup of the last table ended was archived.
    if (!s.archived_until || (!std::exchange(_was_active, s.active) && !s.active)) {
        co_return;
    }
    if (!s.active && _ccm.resolve_text_config(*reg::find(reg::option_name::continuous_backup_location), {}).empty()) {
        // It was allowed to remove the location, because no table needs it.
        co_return;
    }
    const auto dest = current_archive_storage(_ccm, _sstm);
    const bool knows_history = _history_until && _history_until->loc == dest.loc;
    const auto& topology = _stm.get()->get_topology();
    const auto text = to_json({
        .archived_until = *s.archived_until,
        .dc = topology.get_datacenter(),
        .rack = topology.get_rack(),
        // It will never have more writes to archive.
        .complete = _left_since && *s.archived_until >= *_left_since,
        .history_until = knows_history ? std::make_optional(_history_until->until) : std::nullopt,
    }, this_smp_shard_count());
    ::memory_data_sink_buffers data;
    data.push_back(temporary_buffer<char>::copy_of(text));
    co_await dest.client->put_object(sstables::object_name(dest.loc.bucket, node_object_key(dest.loc, topology.my_host_id())),
            std::move(data), {}, &_as);
}

void archiver::register_metrics() {
    namespace sm = seastar::metrics;
    _metrics.add_group("pitr", {
        sm::make_counter("uploaded_objects", _stats.objects,
                sm::description("Number of archive objects that continuous backup uploaded to the object storage")),
        sm::make_counter("uploaded_bytes", _stats.bytes,
                sm::description("Bytes of archive objects that continuous backup uploaded to the object storage")),
        sm::make_counter("errors", _stats.errors,
                sm::description("Number of failed attempts of continuous backup to archive the commitlog. They are retried")),
        sm::make_gauge("missing_encryption_key", [this] { return int(_missing_encryption_key); },
                sm::description("1 if continuous backup can't upload anything now, because the encryption key of some table isn't available, otherwise 0. "
                        "The log says which table. Archiving continues when the key is available")),
        sm::make_gauge("pending_bytes", [this] { return _active ? pending_bytes() : 0; },
                sm::description("Bytes of the commitlog that continuous backup didn't archive yet")),
        sm::make_gauge("archive_directory_bytes", [this] { return moved_bytes(); },
                sm::description("Size of the files in the commitlog's archive directory. They are kept only because continuous backup didn't archive them "
                        "yet. When it reaches archive_directory_max_bytes, writes to the node eventually stop")),
        sm::make_gauge("archive_directory_max_bytes", [this] { return max_moved_bytes(); },
                sm::description("The limit of archive_directory_bytes, this shard's part of continuous_backup_max_pending_mb")),
        sm::make_gauge("active", [this] { return int(_active); },
                sm::description("1 if any table has continuous backup, or was dropped before its last writes were archived, otherwise 0")),
    });
    if (this_shard_id() == 0) {
        _metrics.add_group("pitr", {
            sm::make_gauge("lag_seconds", [this] {
                return _active && _archived_until ? std::chrono::duration<double>(db_clock::now() - *_archived_until).count() : 0;
            }, sm::description("How long ago the last write was made that continuous backup certainly archived, with all those before it, "
                    "in all the shards of this node")),
        });
    }
}

}
