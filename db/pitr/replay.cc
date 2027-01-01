/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/replay.hh"

#include <algorithm>
#include <map>
#include <ranges>
#include <set>
#include <unordered_set>

#include <fmt/format.h>
#include <fmt/ranges.h>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/loop.hh>
#include <seastar/core/metrics.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/coroutine/exception.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/coroutine/parallel_for_each.hh>
#include <seastar/util/closeable.hh>
#include <seastar/util/defer.hh>

#include "cql3/cql3_type.hh"
#include "db/cluster_config_manager.hh"
#include "db/pitr/archive_format.hh"
#include "db/pitr/archive_reader.hh"
#include "db/extensions.hh"
#include "db/pitr/local_keys.hh"
#include "db/pitr/node_object.hh"
#include "db/pitr/schema_history.hh"
#include "db/pitr/archiver.hh"
#include "db/pitr/history_uploader.hh"
#include "db/pitr/restore_mark.hh"
#include "db/pitr/saved_progress.hh"
#include "db/pitr/trim.hh"
#include "gms/feature_service.hh"
#include "gms/gossiper.hh"
#include "idl/pitr_replay.dist.hh"
#include "idl/pitr_saved_progress.dist.hh"
#include "idl/pitr_saved_progress.dist.impl.hh"
#include "locator/token_metadata.hh"
#include "marshal_exception.hh"
#include "message/messaging_service.hh"
#include "replica/database.hh"
#include "service/storage_proxy.hh"
#include "sstables/object_storage_client.hh"
#include "types/user.hh"
#include "utils/error_injection.hh"
#include "utils/exceptions.hh"
#include "utils/lister.hh"
#include "utils/log.hh"
#include "utils/small_vector.hh"

namespace db::pitr {

static logging::logger rlogger("pitr_replay");

// How much to write at once. A shard doesn't read more until it is written.
static constexpr size_t max_batch_bytes = 1 << 20;
static constexpr size_t max_batch_writes = 256;

// A larger write is split before it is written, to avoid stalls. A restore
// doesn't need to write it atomically, because nobody can read the table yet.
static constexpr size_t max_write_bytes = 256 << 10;

static constexpr std::chrono::seconds write_timeout{30};

static constexpr std::chrono::seconds status_timeout{10};

// How often to flush and save what was restored until now, so that if the leader
// changes or a node restarts, only what was done since then is done again. A
// flush makes small sstables, so it shouldn't be often. This is also how long a
// request works before it returns, and then the next one continues.
static constexpr std::chrono::minutes save_interval{5};

// The same, if the users see that the restore is waiting, and it just continued.
static constexpr std::chrono::seconds save_interval_after_waiting{10};

// The clocks of different leaders may be different by this much.
static constexpr std::chrono::seconds max_clock_difference{5};

// How often to check if any node restarted.
static constexpr std::chrono::seconds check_nodes_interval{1};

// How many archive objects one request reads at the same time. Usually they have
// very little of one table, and most of the time of reading it is waiting for
// the object storage.
static constexpr size_t max_parallel_objects = 8;

// The archive of each node is divided to parts only so that all the shards of the
// cluster have something to do.
static constexpr uint32_t max_parts = 32;

// See replayer::writer.
static uint32_t part_index(const replay_request& r) {
    return r.late ? r.parts + r.part : r.part;
}

std::string printable_error(const std::exception& e) {
    constexpr size_t max_size = 1000;
    std::string ret(std::string_view(e.what()).substr(0, max_size));
    std::ranges::replace_if(ret, [] (char c) { return c < 0x20 || c > 0x7e; }, '?');
    return ret;
}

std::string printable_error(const std::exception_ptr& error) {
    try {
        std::rethrow_exception(error);
    } catch (const std::exception& e) {
        return printable_error(e);
    } catch (...) {
        return "unknown error";
    }
}

lowres_clock::duration restore_patience() {
    const auto ms = utils::get_local_injector().inject_parameter<int64_t>("pitr_restore_patience_ms");
    return ms ? std::chrono::milliseconds(*ms) : std::chrono::minutes(10);
}

// How many problems progress::warnings can have. The log has all of them.
static constexpr size_t max_warnings = 100;

// A table may have writes of a node only if it existed before the node left the
// cluster. We don't know when that was, only until when the node archived its
// writes, which is normally about the same. This is how long before the table
// was created it may be for the table to still get a warning.
static constexpr std::chrono::hours max_archiving_delay{1};

replayer::replayer(config cfg, replica::database& db, service::storage_proxy& proxy, sstables::storage_manager& sstm, cluster_config_manager& ccm,
        const locator::shared_token_metadata& stm, gms::gossiper& gossiper, archiver& archiver, sharded<history_uploader>& history_uploader, netw::messaging_service& ms,
        cql3::query_processor& qp)
    : _cfg(cfg), _db(db), _proxy(proxy), _sstm(sstm), _ccm(ccm), _stm(stm), _gossiper(gossiper), _archiver(archiver), _history_uploader(history_uploader), _ms(ms), _qp(qp)
{
    namespace sm = seastar::metrics;
    _metrics.add_group("pitr", {
        sm::make_counter("restored_writes", _stats.writes,
                sm::description("Number of writes that this shard read from the archived commitlog and wrote again, to restore a table")),
        sm::make_counter("restored_bytes", _stats.bytes,
                sm::description("Size of the writes that restored_writes counts")),
        sm::make_counter("restore_errors", _stats.errors,
                sm::description("Number of requests to restore a part of a table that failed on this shard. Except for corrupt objects, they are retried")),
    });
    ser::pitr_replay_rpc_verbs::register_pitr_archive_commitlog(&_ms, [this] () -> future<> {
        const auto holder = _gate.hold();
        co_await _history_uploader.local().sync_node();
    });
    ser::pitr_replay_rpc_verbs::register_pitr_archive_status(&_ms, [this] {
        return _archiver.node_status();
    });
    ser::pitr_replay_rpc_verbs::register_pitr_replay(&_ms, [this] (replay_request request) {
        return container().invoke_on(request.shard % this_smp_shard_count(), &replayer::replay, request);
    });
    ser::pitr_replay_rpc_verbs::register_pitr_flush(&_ms, [this] (table_id table) -> future<int32_t> {
        const auto holder = _gate.hold();
        co_await replica::database::flush_table_on_all_shards(_db.container(), table);
        co_await utils::get_local_injector().inject("pitr_flush_pause", utils::wait_for_message(std::chrono::minutes(5), &_as));
        co_return (co_await _gossiper.get_current_generation_number(_stm.get()->get_topology().my_host_id())).value();
    });
    ser::pitr_replay_rpc_verbs::register_pitr_stop_replay(&_ms, [this] (table_id table) {
        return container().invoke_on_all(&replayer::stop_replay, table);
    });
    ser::pitr_replay_rpc_verbs::register_pitr_key_challenge(&_ms, [this] (bytes challenge, std::vector<std::map<sstring, sstring>> keys) {
        return answer_key_challenge(_db.extensions(), std::move(challenge), std::move(keys));
    });
}

future<> replayer::stop() {
    // First, because unregistering waits for the handlers that are running.
    _as.request_abort();
    for (auto& [table, replays] : _replays) {
        replays->as.request_abort();
    }
    co_await ser::pitr_replay_rpc_verbs::unregister(&_ms);
    co_await _gate.close();
}

std::vector<locator::host_id> replayer::live_nodes() const {
    std::vector<locator::host_id> ret;
    _stm.get()->get_topology().for_each_node([&] (const locator::node& node) {
        if (node.is_member() && _gossiper.is_alive(node.host_id())) {
            ret.push_back(node.host_id());
        }
    });
    return ret;
}

bool replayer::has_no_data(const progress& progress, locator::host_id host) const {
    if (!progress.down.contains(host) || _gossiper.is_alive(host)) {
        return false;
    }
    // It may have been alive for a short time between two checks, and a tablet
    // may have moved to it then.
    const auto downtime = std::chrono::microseconds(_gossiper.get_endpoint_downtime(host));
    if (downtime.count() == 0) {
        // It was never alive since this node started. If another leader began
        // the replay before that, we don't know.
        return _started <= progress.began;
    }
    return lowres_system_clock::now() - downtime <= progress.began;
}

void replayer::check_nodes(progress& progress) const {
    const bool first = progress.up.empty();
    if (first) {
        progress.began = lowres_system_clock::now();
    }
    _stm.get()->get_topology().for_each_node([&] (const locator::node& node) {
        const auto host = node.host_id();
        if (!node.is_member()) {
            return;
        }
        if (!_gossiper.is_alive(host)) {
            if (first) {
                progress.down.insert(host);
            }
            // The nodes that are already in `up` are checked when it matters,
            // in flush_and_save(): the node may just be slow to respond. A
            // node that was alive since the last check should be there too.
            if (!progress.down.contains(host) || has_no_data(progress, host)) {
                return;
            }
        }
        const auto state = _gossiper.get_endpoint_state_ptr(host);
        if (!state) {
            return;
        }
        const auto generation = state->get_heart_beat_state().get_generation().value();
        progress.down.erase(host);
        if (progress.base) {
            // Also a node that joined after the base was loaded: a tablet may
            // have moved to it. We need to remember it even if it is removed.
            progress.base_nodes.insert(host);
        }
        auto [it, added] = progress.up.try_emplace(host, generation);
        // The generation only grows. This one may be old, if we got a newer one
        // from the node itself.
        if (generation > it->second) {
            if (!progress.flushed) {
                progress.lost = std::max(progress.lost, progress::loss::unflushed);
            }
            it->second = generation;
        }
    });
}

bytes replayer::save(table_id table, const progress& progress) const {
    saved_progress saved{
        .table = table,
        .parts = progress.parts,
        .base_loaded = progress.base.has_value(),
        .base_nodes = progress.base_nodes,
        .archived = progress.archived,
        .up = progress.up,
        .down = progress.down,
        .began = db_clock::time_point(std::chrono::duration_cast<db_clock::duration>(progress.began.time_since_epoch())),
        .writes = progress.writes,
    };
    for (const auto& [w, flushed] : progress.flushed_until) {
        saved.writers[w.first].emplace(w.second, saved_progress::writer{.from = flushed.from, .done = flushed.done});
    }
    if (const auto& r = progress.repair) {
        saved.repair.emplace(r->id, r->left_out | std::ranges::to<std::unordered_set>());
    }
    return ser::serialize_to_buffer<bytes>(saved);
}

replayer::progress replayer::resume(table_id table, bytes_view serialized) const {
    saved_progress saved;
    try {
        saved = ser::deserialize_from_buffer(serialized, std::type_identity<saved_progress>());
    } catch (...) {
        rlogger.warn("Restoring table {} from the beginning, because the progress that the previous leader saved can't be read: {}",
                table, std::current_exception());
        return {};
    }
    if (saved.table != table) {
        return {};
    }
    progress ret{
        .base_loaded = saved.base_loaded,
        .base_nodes = std::move(saved.base_nodes),
        .archived = std::move(saved.archived),
        .parts = saved.parts,
        .writes = saved.writes,
        .up = std::move(saved.up),
        .down = std::move(saved.down),
        .began = lowres_system_clock::time_point(std::chrono::duration_cast<lowres_system_clock::duration>(saved.began.time_since_epoch()))
                - max_clock_difference,
    };
    for (const auto& [host, parts] : saved.writers) {
        for (const auto& [part, w] : parts) {
            ret.flushed_until.emplace(writer(host, part), progress::flushed_writer{.from = w.from, .done = w.done});
        }
    }
    if (const auto& r = saved.repair) {
        ret.repair.emplace(r->id, r->left_out | std::ranges::to<std::set>());
    }
    for (auto host : ret.down) {
        // If it was up for a short time, it may have got the only copy of some
        // data, and only the previous leader could have noticed.
        const auto* node = _stm.get()->get_topology().find_node(host);
        if (!node || !node->is_member() || (!_gossiper.is_alive(host) && !has_no_data(ret, host))) {
            rlogger.info("Restoring table {} from the beginning and not from where the previous leader was, because node {} may have been up since then",
                    table, host);
            return {.archived = std::move(ret.archived)};
        }
    }
    rlogger.info("Continuing to restore table {} from where the previous leader was: {} writes were restored", table, ret.writes);
    return ret;
}

// What the base has of the commitlog of this node.
static const commitlog_cut& cut_in_base(const replayer::progress& progress, locator::host_id host) {
    static const commitlog_cut nothing;
    if (!progress.base) {
        return nothing;
    }
    const auto it = progress.base->nodes.find(host);
    return it == progress.base->nodes.end() ? nothing : it->second;
}

void replayer::forget_lost(table_id table, progress& progress) const {
    const bool all = progress.lost == progress::loss::everything;
    rlogger.info("A node {} while table {} was being restored, replaying the archived commitlog again{}",
            all ? "went down" : "restarted", table, all ? "" : " from where it was last flushed");
    if (all) {
        progress.flushed_until.clear();
        progress.up.clear();
        progress.down.clear();
    }
    for (auto& [w, archive] : progress.archives) {
        const auto it = progress.flushed_until.find(w);
        const bool flushed = it != progress.flushed_until.end();
        archive.from = flushed ? it->second.from : cut_in_base(progress, w.first).first_object.value_or(0);
        if (!flushed || !it->second.done) {
            progress.left.add(archive);
        }
    }
    progress.repair.reset();
    progress.lost = progress::loss::nothing;
    progress.flushed = true;
    progress.changed = true;
    check_nodes(progress);
}

future<std::vector<locator::host_id>> replayer::archive_in_cluster(const progress& progress, api::timestamp_type until, abort_source& as) {
    std::vector<locator::host_id> hosts;
    std::vector<locator::host_id> down;
    const auto live = live_nodes();
    _stm.get()->get_topology().for_each_node([&] (const locator::node& node) {
        const auto host = node.host_id();
        if (node.is_member() && !progress.archived.contains(host)) {
            (std::ranges::contains(live, host) ? hosts : down).push_back(host);
        }
    });
    co_await coroutine::parallel_for_each(hosts, [&] (locator::host_id host) {
        return ser::pitr_replay_rpc_verbs::send_pitr_archive_commitlog(&_ms, host, as);
    });
    if (!down.empty()) {
        co_await _ccm.refresh();
        const auto storage = current_archive_storage(_ccm, _sstm);
        for (auto host : down) {
            const auto archived_until = (co_await read_node_object(storage, host, as)).archived_until;
            if (std::chrono::duration_cast<std::chrono::microseconds>((archived_until - max_write_delay).time_since_epoch()).count() >= until) {
                hosts.push_back(host);
            }
        }
    }
    co_return hosts;
}

future<replayer::cluster_status> replayer::archive_status_in_cluster() {
    const auto holder = _gate.hold();
    cluster_status ret;
    if (!_db.features().point_in_time_recovery) {
        // Older nodes don't know this verb, and nothing is archived.
        co_return ret;
    }
    ret.backup_location = current_location(_ccm);
    abort_on_expiry<lowres_clock> timeout(lowres_clock::now() + status_timeout);
    co_await coroutine::parallel_for_each(live_nodes(), [&] (locator::host_id host) -> future<> {
        ret.nodes[host] = co_await ser::pitr_replay_rpc_verbs::send_pitr_archive_status(&_ms, host, timeout.abort_source());
    });
    auto until = db_clock::time_point::max();
    bool active = false;
    for (const auto& [host, status] : ret.nodes) {
        if (!status.active) {
            continue;
        }
        if (!status.archived_until) {
            co_return ret;
        }
        active = true;
        until = std::min(until, *status.archived_until);
    }
    if (active) {
        ret.latest_restorable_time = until - max_write_delay;
    }
    co_return ret;
}

void replayer::check_all_archived(const progress& progress) const {
    _stm.get()->get_topology().for_each_node([&] (const locator::node& node) {
        // An excluded node will never come back.
        if (node.is_member() && !node.is_excluded() && !progress.archived.contains(node.host_id())) {
            throw std::runtime_error(fmt::format("node {} did not upload its last writes, probably because it is down. The restore will "
                    "continue when this node is up, removed from the cluster, or excluded", node.host_id()));
        }
    });
}

future<bool> replayer::add_lost_writes(progress& progress, api::timestamp_type since, api::timestamp_type until, abort_source& as) {
    const auto storage = current_archive_storage(_ccm, _sstm);
    bool added = false;
    const auto to_writetime = [] (db_clock::time_point t) -> api::timestamp_type {
        return std::chrono::duration_cast<std::chrono::microseconds>(t.time_since_epoch()).count();
    };
    co_await max_concurrent_for_each(co_await list_nodes(storage, as), 16, [&] (locator::host_id host) -> future<> {
        if (progress.archived.contains(host) || (progress.base && progress.base->left_nodes.contains(host))) {
            co_return;
        }
        const auto object = co_await read_node_object(storage, host, as);
        if (object.complete || to_writetime(object.archived_until - max_write_delay) >= until || to_writetime(object.archived_until + max_archiving_delay) < since) {
            co_return;
        }
        const sstring warning = fmt::format("Node {}, which was removed from the cluster or excluded, backed up only what it wrote until {:%Y-%m-%dT%H:%M:%S}Z. "
                "If it was a replica of the table, what it wrote after that, until the requested time, is missing from the restored table, unless another "
                "replica backed it up too",
                host, fmt::gmtime(db_clock::to_time_t(object.archived_until)));
        if (!progress.warnings.contains(warning)) {
            rlogger.warn("The restore may be incomplete: {}", warning);
            if (progress.warnings.size() < max_warnings) {
                progress.warnings.insert(warning);
                added = true;
            }
        }
    });
    co_return added;
}

// The names of the directories in this one, which ends with a slash. Doesn't
// list what is in them: it needs one request for each directory.
static future<std::vector<std::string>> list_directories(const archive_storage& storage, const std::string& parent, abort_source& as) {
    std::vector<std::string> ret;
    std::string after;
    while (true) {
        auto lister = storage.client->make_object_lister(storage.loc.bucket, parent, [] (const std::filesystem::path&, const directory_entry&) { return true; },
                &as, after);
        const auto entry = co_await with_closeable(std::move(lister), [] (abstract_lister& lister) { return lister.get(); });
        if (!entry) {
            co_return ret;
        }
        const std::string_view name = entry->name;
        const auto end = name.find('/');
        if (end == name.npos) {
            // An object, which isn't ours.
            after = parent + std::string(name);
            continue;
        }
        ret.emplace_back(name.substr(0, end));
        // No name that we use has a character after '~'.
        after = fmt::format("{}{}/~", parent, ret.back());
    }
}

// The nodes that wrote anything to the archive.
static future<std::vector<locator::host_id>> list_writers(const archive_storage& storage, abort_source& as) {
    std::vector<locator::host_id> ret;
    for (const auto& name : co_await list_directories(storage, archive_prefix(storage.loc), as)) {
        try {
            ret.emplace_back(utils::UUID(std::string_view(name)));
        } catch (const marshal_exception&) {
            // This isn't ours.
        }
    }
    co_return ret;
}

future<utils::chunked_vector<replay_request>> replayer::find_writers(table_id table, table_id source_table, api::timestamp_type after, api::timestamp_type until,
        progress& progress, abort_source& as) {
    co_await _ccm.refresh();
    const auto storage = current_archive_storage(_ccm, _sstm);
    auto hosts = co_await list_writers(storage, as);
    if (progress.base) {
        // The base has everything that these nodes wrote.
        std::erase_if(hosts, [&] (locator::host_id host) { return progress.base->left_nodes.contains(host); });
    }
    if (!progress.parts) {
        size_t shards = 0;
        const auto live = live_nodes();
        const auto tm = _stm.get();
        for (auto host : live) {
            if (const auto* node = tm->get_topology().find_node(host)) {
                shards += node->get_shard_count();
            }
        }
        progress.parts = std::clamp<size_t>(shards / std::max<size_t>(hosts.size(), 1), 1, max_parts);
    }
    utils::chunked_vector<replay_request> requests;
    for (const auto& host : hosts) {
        locator::endpoint_dc_rack location;
        if (const auto tm = _stm.get(); const auto* node = tm->get_topology().find_node(host)) {
            location = node->dc_rack();
        } else {
            const auto object = co_await read_node_object(storage, host, as);
            location = {object.dc, object.rack};
        }
        for (uint32_t part = 0; part < 2 * progress.parts; ++part) {
            requests.push_back({
                .table = table,
                .source_table = source_table,
                .after = after,
                .until = until,
                .writer_host = host,
                .part = part % progress.parts,
                .parts = progress.parts,
                .late = part >= progress.parts,
                .writer_dc = location.dc,
                .writer_rack = location.rack,
                .from = cut_in_base(progress, host).first_object.value_or(0),
            });
        }
    }
    co_return requests;
}

void replayer::writer_queue::add(const replay_request& r) {
    if (_racks[{r.writer_dc, r.writer_rack}][r.writer_host].insert(part_index(r)).second) {
        ++_size;
    }
}

bool replayer::writer_queue::contains(const replay_request& r) const {
    const auto rack = _racks.find({r.writer_dc, r.writer_rack});
    if (rack == _racks.end()) {
        return false;
    }
    const auto host = rack->second.find(r.writer_host);
    return host != rack->second.end() && host->second.contains(part_index(r));
}

replayer::writer replayer::writer_queue::take(const sstring& dc, const sstring& rack, locator::host_id host) {
    auto r = _racks.lower_bound({dc, rack});
    if (r == _racks.end() || r->first != std::pair(dc, rack)) {
        r = _racks.lower_bound({dc, sstring()});
        if (r == _racks.end() || r->first.first != dc) {
            r = _racks.begin();
        }
    }
    auto& hosts = r->second;
    auto h = hosts.find(host);
    if (h == hosts.end()) {
        h = hosts.begin();
    }
    auto& parts = h->second;
    const writer ret(h->first, *parts.begin());
    parts.erase(parts.begin());
    if (parts.empty()) {
        hosts.erase(h);
        if (hosts.empty()) {
            _racks.erase(r);
        }
    }
    --_size;
    return ret;
}

future<> replayer::replay_in_cluster(table_id table, table_id source_table, api::timestamp_type since, api::timestamp_type after, api::timestamp_type until, progress& progress,
        noncopyable_function<future<>()> save_progress, abort_source& as) {
    const auto holder = _gate.hold();
    // If this node became the leader during the restore, the requests of the
    // previous leader may still be running, and then both would do the same work.
    co_await stop_in_cluster(table, as);
    // Saves what was replayed in the previous rounds, while the next one runs.
    auto saving = make_ready_future<>();
    std::exception_ptr error;
    try {
        co_await replay_in_rounds(table, source_table, since, after, until, progress, save_progress, saving, as);
    } catch (...) {
        error = std::current_exception();
    }
    try {
        co_await std::move(saving);
    } catch (...) {
        if (!error) {
            error = std::current_exception();
        }
    }
    if (error) {
        std::rethrow_exception(std::move(error));
    }
    rlogger.info("Restored {} writes to table {}", progress.writes, table);
}

future<> replayer::replay_in_rounds(table_id table, table_id source_table, api::timestamp_type since, api::timestamp_type after, api::timestamp_type until, progress& progress,
        noncopyable_function<future<>()>& save_progress, future<>& saving, abort_source& as) {
    while (true) {
        check_nodes(progress);
        // A node that was down may have come back, also while the others were
        // replaying, and may have writes that no other node has.
        const auto hosts = co_await archive_in_cluster(progress, until, as);
        // If a previous leader saved its progress, we know these nodes but not
        // their archives.
        if (!hosts.empty() || progress.archives.empty()) {
            // It changes progress.flushed_until, and doesn't know what we add.
            co_await std::exchange(saving, make_ready_future<>());
            const bool first = progress.archives.empty();
            for (auto& request : co_await find_writers(table, source_table, after, until, progress, as)) {
                const writer w(request.writer_host, part_index(request));
                const auto begin = request.from;
                const auto [it, added] = progress.archives.try_emplace(w, std::move(request));
                bool done = !added;
                if (added) {
                    if (const auto flushed = progress.flushed_until.find(w); flushed != progress.flushed_until.end()) {
                        it->second.from = flushed->second.from;
                        done = flushed->second.done;
                    }
                }
                if (std::ranges::contains(hosts, w.first)) {
                    // If it was already replayed, there may be more in it now.
                    // Also before what was replayed: the node may have been
                    // uploading several objects at the same time.
                    done = false;
                    it->second.from = begin;
                    if (const auto flushed = progress.flushed_until.find(w); flushed != progress.flushed_until.end()) {
                        flushed->second = {.from = begin, .done = false};
                    }
                }
                if (!done) {
                    progress.left.add(it->second);
                }
            }
            if (!hosts.empty()) {
                // If any of these nodes goes down now and the leader changes,
                // the new one needs to know that it isn't needed.
                progress.archived.insert(hosts.begin(), hosts.end());
                co_await save_progress();
            }
            rlogger.info("Restoring table {} from {} {}parts of the archived commitlog", table, progress.left.size(), first ? "" : "more ");
        }
        if (!progress.left.empty()) {
            co_await replay_left(table, progress, as);
        }
        co_await std::exchange(saving, make_ready_future<>());
        if (progress.lost == progress::loss::nothing) {
            const bool pause = utils::get_local_injector().is_enabled("pitr_restore_pause_after_save");
            saving = flush_and_save(table, progress, save_progress, as);
            if (!progress.left.empty() && !pause) {
                // Nobody needs to wait for it.
                continue;
            }
            // Also if we need to wait now for a node that is down, so that a
            // node that restarts while we wait doesn't lose anything.
            co_await std::exchange(saving, make_ready_future<>());
        }
        if (progress.lost != progress::loss::nothing) {
            forget_lost(table, progress);
            continue;
        }
        progress.flushed = true;
        if (progress.left.empty()) {
            check_all_archived(progress);
            if (co_await add_lost_writes(progress, since, until, as)) {
                co_await save_progress();
            }
            break;
        }
    }
}

future<> replayer::replay_left(table_id table, progress& progress, abort_source& as) {
    struct worker {
        locator::host_id host;
        shard_id shard;
    };
    utils::chunked_vector<worker> workers;
    // The first shard of every node, and then the second of every node, so that
    // a few requests are spread between the nodes.
    const auto live = live_nodes();
    bool more = true;
    for (shard_id shard = 0; more; ++shard) {
        more = false;
        for (auto host : live) {
            if (const auto* node = _stm.get()->get_topology().find_node(host); node && shard < node->get_shard_count()) {
                workers.push_back({host, shard});
                more = true;
            }
        }
    }
    progress.flushed = false;
    // It didn't repair what is written now.
    progress.repair.reset();
    const auto started = lowres_clock::now();
    const bool save_often = utils::get_local_injector().is_enabled("pitr_restore_save_often");
    const auto time_left = [&] {
        return (progress.waiting ? save_interval_after_waiting : save_interval) - (lowres_clock::now() - started);
    };
    bool stopped = false;

    // A request can be long, so if what was already written may be lost, don't
    // wait until it ends. Again and again, because a worker may have sent
    // another one just before it noticed.
    bool ended = false;
    condition_variable end;
    auto stop_if_lost = [&] () -> future<> {
        while (!ended) {
            try {
                co_await end.when(check_nodes_interval);
            } catch (const condition_variable_timed_out&) {
            }
            check_nodes(progress);
            if (!ended && progress.lost != progress::loss::nothing) {
                try {
                    co_await stop_in_cluster(table, as);
                } catch (...) {
                    rlogger.debug("Failed to stop the requests to restore table {}: {}", table, std::current_exception());
                }
            }
        }
    };
    auto stopping = stop_if_lost();

    std::exception_ptr error;
    // The writers that can't continue in this round because of a key, and whether
    // all the nodes were asked. And one of the errors.
    std::map<writer, bool> without_key;
    sstring key_problem;
    bool advanced = false;
    const auto any_node_down = [&] {
        bool down = false;
        _stm.get()->get_topology().for_each_node([&] (const locator::node& node) {
            down |= node.is_member() && !node.is_excluded() && !_gossiper.is_alive(node.host_id());
        });
        return down;
    };
    auto work = [&] (worker w) -> future<> {
        co_await coroutine::maybe_yield();
        while (!progress.left.empty() && progress.lost == progress::loss::nothing && !as.abort_requested()) {
            // Don't keep the token metadata during the request. A change of the
            // topology, such as a tablet migration, waits until nobody uses the
            // old version.
            const auto* node = _stm.get()->get_topology().find_node(w.host);
            if (!node) {
                co_return;
            }
            const auto writer = progress.left.take(node->dc_rack().dc, node->dc_rack().rack, w.host);
            auto& archive = progress.archives.at(writer);
            // There may be a request for each shard of the cluster at the same
            // time. So don't keep here what is the same in many of them.
            const auto send = [&] (locator::host_id host, bool skip_unusable_key = false) {
                auto request = archive;
                request.in_base = cut_in_base(progress, writer.first);
                request.shard = w.shard;
                request.targets = progress.up | std::views::keys | std::ranges::to<std::unordered_set>();
                request.max_seconds = std::max<int64_t>(std::chrono::duration_cast<std::chrono::seconds>(time_left()).count(), 1);
                request.skip_unusable_key = skip_unusable_key;
                return ser::pitr_replay_rpc_verbs::send_pitr_replay(&_ms, host, as, request);
            };
            try {
                auto result = co_await send(w.host);
                if (!result.key_problem.empty()) {
                    // The key may be in a file that only some of the nodes have.
                    bool asked_all = !any_node_down();
                    for (auto host : live) {
                        if (host != w.host && !result.key_problem.empty() && progress.lost == progress::loss::nothing) {
                            try {
                                result = co_await send(host);
                            } catch (...) {
                                asked_all = false;
                                rlogger.debug("Node {} failed to replay part {} of the commitlog of {}: {}", host, writer.second, writer.first, std::current_exception());
                            }
                        }
                    }
                    if (!result.key_problem.empty()) {
                        auto it = progress.without_key.find(writer);
                        if (!asked_all || it == progress.without_key.end()
                                || (!it->second.gave_up && lowres_clock::now() - it->second.since < restore_patience())) {
                            // Try again in the next round. Until then, continue
                            // with the others.
                            if (it == progress.without_key.end()) {
                                rlogger.warn("The restore of table {} waits for an encryption key for what node {} wrote: {}", table, writer.first, result.key_problem);
                            }
                            key_problem = result.key_problem;
                            without_key.emplace(writer, asked_all);
                            continue;
                        }
                        it->second.gave_up = true;
                        result = co_await send(w.host, true);
                    }
                }
                if (auto it = progress.without_key.find(writer); it != progress.without_key.end() && !it->second.gave_up) {
                    progress.without_key.erase(it);
                }
                advanced = true;
                progress.writes += result.writes;
                for (const auto& problem : result.unreadable) {
                    rlogger.warn("Restoring table {} without a part of the archive: {}", table, problem);
                    if (progress.warnings.size() < max_warnings) {
                        progress.warnings.insert(problem);
                    }
                }
                archive.from = result.done_until;
                if (!result.done) {
                    progress.left.add(archive);
                }
                if (save_often || time_left() <= lowres_clock::duration(0)) {
                    stopped = true;
                    co_return;
                }
            } catch (...) {
                error = std::current_exception();
                progress.left.add(archive);
                rlogger.debug("Node {} failed to replay part {} of the commitlog of {}: {}", w.host, writer.second, writer.first, error);
                // Another worker may succeed, for example if this node is down.
                co_return;
            }
        }
    };
    auto working = co_await coroutine::as_future(parallel_for_each(workers, work));
    ended = true;
    end.signal();
    co_await std::move(stopping);
    working.get();
    as.check();
    for (const auto& [w, asked_all] : without_key) {
        progress.left.add(progress.archives.at(w));
        // The users see the problem only from now on, so this is when we begin
        // to wait for them to solve it. Not if a node that may have the key
        // didn't answer.
        auto [it, added] = progress.without_key.try_emplace(w, progress::waiting_for_key{.since = lowres_clock::now()});
        if (!asked_all) {
            it->second.since = lowres_clock::now();
        }
    }
    if (key_problem.empty()) {
        progress.key_problem = {};
    } else {
        if (progress.key_problem.empty()) {
            progress.key_problem_since = db_clock::now();
        }
        progress.key_problem = fmt::format("{}. If this isn't solved, the restore will continue later without this data", key_problem);
        if (advanced) {
            // Save what was done, which also shows the problem. If all the
            // others are done, the next round fails.
            co_return;
        }
        if (!error) {
            error = std::make_exception_ptr(std::runtime_error(progress.key_problem));
        }
    }
    if (!progress.left.empty() && progress.lost == progress::loss::nothing && !stopped) {
        std::rethrow_exception(error ? error : std::make_exception_ptr(std::runtime_error("no live nodes")));
    }
}

future<> replayer::flush_and_save(table_id table, progress& progress, noncopyable_function<future<>()>& save_progress, abort_source& as) {
    std::map<writer, progress::flushed_writer> positions;
    for (const auto& [w, archive] : progress.archives) {
        positions.emplace(w, progress::flushed_writer{.from = archive.from, .done = !progress.left.contains(archive)});
    }
    if (!progress.flushed) {
        progress.changed = true;
    }
    // Not only the nodes that writes were sent to. A tablet may have moved since
    // then, and while it was moving, its writes were sent to both nodes.
    check_nodes(progress);
    auto not_flushed = progress.up | std::views::keys | std::ranges::to<std::unordered_set>();
    co_await coroutine::parallel_for_each(live_nodes(), [&] (locator::host_id host) -> future<> {
        const auto generation = co_await ser::pitr_replay_rpc_verbs::send_pitr_flush(&_ms, host, as, table);
        not_flushed.erase(host);
        const auto it = progress.up.find(host);
        // The gossiper may not know yet that the node restarted.
        if (it != progress.up.end() && generation > it->second) {
            if (!progress.flushed) {
                progress.lost = std::max(progress.lost, progress::loss::unflushed);
            }
            it->second = generation;
        }
    });
    // If a node is down, what it had is lost even if it was flushed. This is also
    // so for a node that was removed: we don't know if it was down before that.
    // If a node is up but was down for a moment when we asked it to flush, we
    // could ask it again, but this is rare.
    check_nodes(progress);
    if (!not_flushed.empty()) {
        progress.lost = progress::loss::everything;
    }
    {
        // Not kept any longer, because topology changes wait for this.
        const auto tm = _stm.get();
        for (const auto& [host, generation] : progress.up) {
            if (!tm->get_topology().find_node(host) || !_gossiper.is_alive(host)) {
                progress.lost = progress::loss::everything;
            }
        }
        tm->get_topology().for_each_node([&] (const locator::node& node) {
            if (node.is_member() && !progress.up.contains(node.host_id()) && !progress.down.contains(node.host_id())) {
                progress.lost = progress::loss::everything;
            }
        });
    }
    if (progress.lost != progress::loss::nothing) {
        co_return;
    }
    progress.flushed_until = std::move(positions);
    if (progress.changed) {
        co_await save_progress();
        co_await utils::get_local_injector().inject("pitr_restore_pause_after_save", utils::wait_for_message(std::chrono::minutes(5), &as));
    }
}

future<> replayer::stop_in_cluster(table_id table, abort_source& as) {
    const auto holder = _gate.hold();
    co_await coroutine::parallel_for_each(live_nodes(), [&] (locator::host_id host) {
        return ser::pitr_replay_rpc_verbs::send_pitr_stop_replay(&_ms, host, as, table);
    });
}

future<replay_result> replayer::replay(replay_request request) {
    const auto holder = _gate.hold();
    _as.check();
    auto& replays = _replays[request.table];
    if (!replays) {
        replays = make_lw_shared<table_replays>();
    }
    const auto r = replays;
    // Fails if stop_replay() is waiting for the others to stop.
    const auto running = r->running.hold();
    const auto forget = defer([&] () noexcept {
        // This is the last one.
        if (auto it = _replays.find(request.table); r->running.get_count() == 1 && it != _replays.end() && it->second == r) {
            _replays.erase(it);
        }
    });
    auto f = co_await coroutine::as_future(with_scheduling_group(_cfg.sched_group, [&] { return do_replay(request, r->as); }));
    if (f.failed()) {
        if (!r->as.abort_requested()) {
            ++_stats.errors;
        }
        co_return coroutine::exception(f.get_exception());
    }
    co_return f.get();
}

future<> replayer::stop_replay(table_id table) {
    const auto holder = _gate.hold();
    auto it = _replays.find(table);
    if (it == _replays.end()) {
        co_return;
    }
    const auto r = it->second;
    if (!r->stopped) {
        rlogger.info("Stopping {} requests to restore table {}", r->running.get_count(), table);
        r->as.request_abort();
        r->stopped.emplace(r->running.close());
    }
    // The previous leader, or a request that failed in the middle, may already
    // have begun to stop it. Then this one also has to wait.
    co_await r->stopped->get_future();
}

future<replay_result> replayer::do_replay(const replay_request& request, abort_source& as) {
    const auto start = lowres_clock::now();
    const bool stop_early = utils::get_local_injector().is_enabled("pitr_replay_short_requests");
    const auto storage = current_archive_storage(_ccm, _sstm);
    replay_result result{.done_until = request.from, .done = false, .writes = 0, .unreadable = {}, .key_problem = {}};
    const auto time_passed = [&] {
        return lowres_clock::now() - start >= std::chrono::seconds(request.max_seconds) || (stop_early && result.done_until != request.from);
    };

    struct object {
        archive_object_name name;
        uint64_t writes = 0;
        std::exception_ptr error;
    };
    const auto prefix = archive_prefix(storage.loc, request.writer_host, request.late);
    // The list is read only as far as this request gets.
    auto lister = storage.client->make_object_lister(storage.loc.bucket, prefix, [] (const std::filesystem::path&, const directory_entry&) { return true; },
            &as, prefix + archive_objects_from(request.from));
    co_await with_closeable(std::move(lister), coroutine::lambda([&] (abstract_lister& lister) -> future<> {
        while (!result.done && !time_passed()) {
            std::vector<object> objects;
            // What will be done after these objects.
            auto done_until = result.done_until;
            while (objects.size() < (stop_early ? 1 : max_parallel_objects) && !time_passed()) {
                const auto entry = co_await lister.get();
                if (!entry) {
                    result.done = true;
                    break;
                }
                const auto name = archive_object_name::parse(entry->name);
                if (!name || name->number < request.from) {
                    continue;
                }
                if (!request.late && !name->may_have_writes_until(request.until)) {
                    // And neither do all the later ones.
                    result.done = true;
                    break;
                }
                if (name->number % request.parts != request.part) {
                    continue;
                }
                done_until = name->number + 1;
                // Later objects may still have earlier writes, for example from
                // hints, so this isn't the end.
                if (name->min_timestamp <= request.until) {
                    objects.push_back({.name = *name});
                }
            }
            // If an object has a lot of the table, this is not kept in memory
            // while it is replayed, so only one such object is read at a time.
            semaphore large(1);
            co_await coroutine::parallel_for_each(objects, [&] (object& o) -> future<> {
                // If it can't be read, try once more, to be sure that the
                // object itself is damaged.
                for (int attempt = 1; attempt <= 2; ++attempt) {
                    try {
                        o.error = {};
                        o.writes = co_await replay_object(storage, prefix + o.name.to_string(), o.name, request, large, as);
                        break;
                    } catch (const section_key_error&) {
                        o.error = std::current_exception();
                        break;
                    } catch (const malformed_archive_error&) {
                        o.error = std::current_exception();
                    } catch (...) {
                        o.error = std::current_exception();
                        break;
                    }
                }
            });
            for (const auto& o : objects) {
                const auto key = prefix + o.name.to_string();
                if (o.error) {
                    try {
                        std::rethrow_exception(o.error);
                    } catch (const malformed_archive_error& e) {
                        const auto problem = fmt::format("cannot read the archive object {}: {}", key, printable_error(e));
                        ++_stats.errors;
                        if (dynamic_cast<const section_key_error*>(&e)) {
                            const bool first = result.done_until == request.from;
                            if (!first || !request.skip_unusable_key) {
                                // Don't lose what was done. The next request
                                // will report it.
                                if (first) {
                                    result.key_problem = problem;
                                }
                                result.done = false;
                                co_return;
                            }
                        }
                        // It is better to restore the rest than nothing at all.
                        result.unreadable.push_back(problem);
                        result.done_until = o.name.number + 1;
                        continue;
                    } catch (...) {
                        as.check();
                        rlogger.debug("Failed to replay the archive object {}: {}", key, o.error);
                        if (result.done_until == request.from) {
                            throw;
                        }
                        // Don't lose what was done. If this isn't a temporary
                        // error, the next request will report it.
                    }
                    result.done = false;
                    co_return;
                }
                result.writes += o.writes;
                result.done_until = o.name.number + 1;
            }
            result.done_until = done_until;
        }
    }));
    co_return result;
}

// The writes name the user-defined types of the source's keyspace. The new table
// may be in another one, with its own types.
static column_mapping with_user_types_in_keyspace(const column_mapping& mapping, const sstring& keyspace) {
    utils::chunked_vector<column_mapping_entry> columns;
    columns.reserve(mapping.columns().size());
    for (const auto& c : mapping.columns()) {
        columns.emplace_back(c.name(), with_user_types_in_keyspace(c.type(), keyspace));
    }
    return column_mapping(std::move(columns), mapping.n_static());
}

// An administrator who allowed deeper types than usual in CQL also needs to
// restore them. In CQL's way of counting, frozen<> doesn't count.
static uint64_t max_type_depth(const cluster_config_manager& ccm) {
    return std::max(default_max_type_depth, 2 * uint64_t(cql3::cql3_type::max_nesting(ccm)) + 1);
}

static section_key_error unusable_key(table_id table, std::exception_ptr reason) {
    return section_key_error(fmt::format("the encryption key of the section of table {} can't be used: {:t}", table, reason));
}

future<uint64_t> replayer::replay_object(const archive_storage& storage, sstring key, const archive_object_name& name, const replay_request& request,
        semaphore& large, abort_source& as) {
    archive_reader object(storage, std::move(key), name.size, as);
    const auto footer = co_await object.footer();
    const auto sections = footer.find(request.source_table);
    if (std::ranges::all_of(sections, [&] (const table_section& s) { return s.min_timestamp > request.until; })) {
        co_return 0;
    }
    if (const auto writer = utils::get_local_injector().inject_parameter<std::string_view>("pitr_replay_key_problem", "writer");
            writer && (*writer == "all" || *writer == fmt::to_string(request.writer_host))) {
        throw section_key_error("injected problem with a key");
    }
    const auto get_cipher = [&] (const table_section& section) -> future<std::optional<section_cipher>> {
        const auto& e = section.encryption;
        if (!e) {
            co_return std::nullopt;
        }
        auto* keys = _db.extensions().get_data_key_provider();
        if (!keys) {
            throw std::runtime_error("this node has no encryption at rest");
        }
        bytes table_key;
        try {
            table_key = co_await keys->key_for_read(e->options, e->key_id, [&] { return read_all_schemas(_qp, request.source_table); });
        } catch (const data_key_unusable&) {
            throw unusable_key(request.source_table, std::current_exception());
        } catch (const extension_storage_permission_error&) {
            throw unusable_key(request.source_table, std::current_exception());
        } catch (const extension_storage_misconfigured&) {
            throw unusable_key(request.source_table, std::current_exception());
        }
        co_return make_section_cipher(section, table_key, {.host = request.writer_host, .number = name.number});
    };
    const auto& first = sections.front();
    const auto& last = sections.back();
    if (last.offset < first.offset) {
        throw malformed_archive_error(fmt::format("the sections of table {} in an archive object are not in order", request.source_table));
    }
    semaphore_units<> units;
    if (!co_await object.prepare(first.offset, last.offset + last.size - first.offset)) {
        units = co_await get_units(large, 1, as);
    }

    uint64_t writes = 0;
    const auto replay_section = [&] (section_reader& reader) -> future<> {
        lw_shared_ptr<const column_mapping> last_mapping;
        column_mapping mapping;
        utils::chunked_vector<mutation> batch;
        size_t batch_bytes = 0;
        auto write_batch = [&] () -> future<> {
            as.check();
            co_await write(request, std::exchange(batch, {}));
            batch_bytes = 0;
            co_await utils::get_local_injector().inject("pitr_replay_pause", utils::wait_for_message(std::chrono::minutes(5), &as));
        };
        while (auto w = co_await reader.next()) {
            if (request.in_base.has(w->position)) {
                continue;
            }
            const auto size = w->mutation.representation().size();
            const auto schema = _db.find_column_family(request.table).schema();
            // Usually, consecutive writes have the same mapping.
            if (w->mapping != last_mapping) {
                mapping = with_user_types_in_keyspace(*w->mapping, schema->ks_name());
                last_mapping = w->mapping;
            }
            auto m = co_await unfreeze_until(w->mutation, mapping, schema, request.until, request.after);
            if (!m) {
                continue;
            }
            if (size > max_write_bytes) {
                // Half, as split_mutation() recommends.
                co_await split_mutation(std::move(*m), batch, max_write_bytes / 2);
            } else {
                batch.push_back(std::move(*m));
            }
            ++writes;
            ++_stats.writes;
            _stats.bytes += size;
            batch_bytes += size;
            if (batch_bytes >= max_batch_bytes || batch.size() >= max_batch_writes) {
                co_await write_batch();
            }
        }
        if (!batch.empty()) {
            co_await write_batch();
        }
    };
    for (const auto& section : sections) {
        if (section.min_timestamp <= request.until) {
            co_await with_closeable(object.section(section, co_await get_cipher(section), max_type_depth(_ccm)), replay_section);
        }
    }
    co_return writes;
}

locator::host_id replayer::choose_target(const replay_request& request, const locator::effective_replication_map& erm, dht::token token) const {
    // The replica in the writer's rack, if there is one. This replica should
    // have what the writer had, as in the source table. Then the traffic stays
    // inside the rack, and if the writes reached all the replicas of the source
    // the new replicas are the same, and repairing them is fast.
    const auto& topology = erm.get_topology();
    int best_score = -1;
    utils::small_vector<locator::host_id, 3> best;
    for (auto host : erm.get_natural_replicas(token)) {
        if (!_gossiper.is_alive(host) || !request.targets.contains(host)) {
            continue;
        }
        const auto& location = topology.get_location(host);
        const int score = location.dc != request.writer_dc ? 0 : location.rack != request.writer_rack ? 1 : 2;
        if (score > best_score) {
            best_score = score;
            best.clear();
        }
        if (score == best_score) {
            best.push_back(host);
        }
    }
    if (best.empty()) {
        throw std::runtime_error(fmt::format("all the replicas of token {} are down, or were when the request was sent", token));
    }
    // If there are several, writers of different nodes should prefer different
    // ones, to have more than one copy of a write before the repair.
    return best[std::hash<locator::host_id>()(request.writer_host) % best.size()];
}

future<> replayer::write(const replay_request& request, utils::chunked_vector<mutation> mutations) {
    const auto& table = _db.find_column_family(request.table);
    // Users may already write to the table. Then these writes must not be mixed
    // with theirs, also because its old tombstones may be purged from now on.
    if (!is_being_restored(*table.schema())) {
        throw std::runtime_error(fmt::format("the table {} is not being restored any more", request.table));
    }
    const auto erm = table.get_effective_replication_map();
    std::vector<locator::host_id> chosen;
    chosen.reserve(mutations.size());
    for (const auto& m : mutations) {
        chosen.push_back(choose_target(request, *erm, m.token()));
        for (auto host : erm->get_pending_replicas(m.token())) {
            if (!request.targets.contains(host)) {
                throw std::runtime_error(fmt::format("node {}, which a tablet is moving to, was down when the request was sent", host));
            }
        }
        co_await coroutine::maybe_yield();
    }
    co_await max_concurrent_for_each(std::views::iota(size_t(0), mutations.size()), max_batch_writes, [&] (size_t i) {
        auto& m = mutations[i];
        auto s = m.schema();
        // A replica that a tablet is moving to also needs the write.
        return _proxy.send_to_endpoint(frozen_mutation_and_schema{freeze(m), std::move(s)}, erm, chosen[i], erm->get_pending_replicas(m.token()),
                db::write_type::SIMPLE, nullptr, service::allow_hints::no, service::is_cancellable::yes,
                service::storage_proxy::clock_type::now() + write_timeout);
    });
}

}
