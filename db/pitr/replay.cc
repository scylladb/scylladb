/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/replay.hh"

#include <algorithm>
#include <ranges>
#include <set>

#include <fmt/format.h>
#include <fmt/ranges.h>
#include <seastar/core/coroutine.hh>
#include <seastar/core/loop.hh>
#include <seastar/core/metrics.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/coroutine/exception.hh>
#include <seastar/coroutine/parallel_for_each.hh>
#include <seastar/util/closeable.hh>
#include <seastar/util/defer.hh>

#include "db/cluster_config_manager.hh"
#include "db/pitr/archive_format.hh"
#include "db/pitr/archive_reader.hh"
#include "db/pitr/node_object.hh"
#include "db/pitr/archiver.hh"
#include "db/pitr/restore_mark.hh"
#include "db/pitr/trim.hh"
#include "gms/gossiper.hh"
#include "idl/pitr_replay.dist.hh"
#include "locator/token_metadata.hh"
#include "marshal_exception.hh"
#include "message/messaging_service.hh"
#include "replica/database.hh"
#include "service/storage_proxy.hh"
#include "sstables/object_storage_client.hh"
#include "utils/error_injection.hh"
#include "utils/exceptions.hh"
#include "utils/lister.hh"
#include "utils/log.hh"

namespace db::pitr {

static logging::logger rlogger("pitr_replay");

// How much to write at once. A shard doesn't read more until it is written.
static constexpr size_t max_batch_bytes = 1 << 20;
static constexpr size_t max_batch_writes = 256;

// A larger write is split before it is written, to avoid stalls. A restore
// doesn't need to write it atomically, because nobody can read the table yet.
static constexpr size_t max_write_bytes = 256 << 10;

// A request returns when this time has passed, after the object that it is
// working on.
static constexpr std::chrono::seconds request_duration{10};

static constexpr std::chrono::seconds write_timeout{30};

// A write may reach a replica this long after its write timestamp, because it
// was slow or because of a difference between clocks.
static constexpr std::chrono::seconds max_write_delay{5};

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

replayer::replayer(config cfg, replica::database& db, service::storage_proxy& proxy, sstables::storage_manager& sstm, cluster_config_manager& ccm,
        const locator::shared_token_metadata& stm, gms::gossiper& gossiper, archiver& archiver, netw::messaging_service& ms)
    : _cfg(cfg), _db(db), _proxy(proxy), _sstm(sstm), _ccm(ccm), _stm(stm), _gossiper(gossiper), _archiver(archiver), _ms(ms)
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
        co_await _archiver.sync_node();
    });
    ser::pitr_replay_rpc_verbs::register_pitr_replay(&_ms, [this] (replay_request request) {
        return container().invoke_on(request.shard % this_smp_shard_count(), &replayer::replay, request);
    });
    ser::pitr_replay_rpc_verbs::register_pitr_stop_replay(&_ms, [this] (table_id table) {
        return container().invoke_on_all(&replayer::stop_replay, table);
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

void replayer::check_all_archived(const progress& progress) const {
    _stm.get()->get_topology().for_each_node([&] (const locator::node& node) {
        // An excluded node will never come back.
        if (node.is_member() && !node.is_excluded() && !progress.archived.contains(node.host_id())) {
            throw std::runtime_error(fmt::format("node {} may have writes from before the time to restore to that it did not archive. "
                    "If it is down, the restore waits until it is up, removed from the cluster, or excluded", node.host_id()));
        }
    });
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

future<utils::chunked_vector<replay_request>> replayer::find_writers(table_id table, table_id source_table, api::timestamp_type until, progress& progress,
        abort_source& as) {
    co_await _ccm.refresh();
    const auto storage = current_archive_storage(_ccm, _sstm);
    const auto hosts = co_await list_writers(storage, as);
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
        for (uint32_t part = 0; part < 2 * progress.parts; ++part) {
            requests.push_back({
                .table = table,
                .source_table = source_table,
                .until = until,
                .writer_host = host,
                .part = part % progress.parts,
                .parts = progress.parts,
                .late = part >= progress.parts,
                .from = 0,
            });
        }
    }
    co_return requests;
}

future<> replayer::replay_in_cluster(table_id table, table_id source_table, api::timestamp_type until, progress& progress, abort_source& as) {
    const auto holder = _gate.hold();
    while (true) {
        // A node that was down may have come back, also while the others were
        // replaying, and may have writes that no other node has.
        const auto hosts = co_await archive_in_cluster(progress, until, as);
        if (!hosts.empty()) {
            const bool first = progress.archived.empty();
            for (auto& request : co_await find_writers(table, source_table, until, progress, as)) {
                const writer w(request.writer_host, part_index(request));
                if (std::ranges::contains(hosts, w.first)) {
                    // If it was already replayed, there may be more in it now.
                    // Also before what was replayed: the node may have been
                    // uploading several objects at the same time.
                    progress.replayed.erase(w);
                    std::erase_if(progress.left, [&] (const replay_request& r) { return writer(r.writer_host, part_index(r)) == w; });
                } else if (progress.replayed.contains(w)
                        || std::ranges::any_of(progress.left, [&] (const replay_request& r) { return writer(r.writer_host, part_index(r)) == w; })) {
                    continue;
                }
                progress.left.push_back(request);
            }
            progress.archived.insert(hosts.begin(), hosts.end());
            rlogger.info("Restoring table {} from {} {}parts of the archived commitlog", table, progress.left.size(), first ? "" : "more ");
        }
        if (progress.left.empty()) {
            break;
        }
        co_await replay_left(progress, as);
    }
    check_all_archived(progress);
    rlogger.info("Restored {} writes to table {}", progress.writes, table);
}

future<> replayer::replay_left(progress& progress, abort_source& as) {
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
            if (shard < _stm.get()->get_topology().get_node(host).get_shard_count()) {
                workers.push_back({host, shard});
                more = true;
            }
        }
    }

    sstring permanent_error;
    std::exception_ptr error;
    co_await coroutine::parallel_for_each(workers, [&] (worker w) -> future<> {
        while (!progress.left.empty() && permanent_error.empty() && !as.abort_requested()) {
            auto request = progress.left.back();
            progress.left.pop_back();
            request.shard = w.shard;
            try {
                const auto result = co_await ser::pitr_replay_rpc_verbs::send_pitr_replay(&_ms, w.host, as, request);
                progress.writes += result.writes;
                if (!result.error.empty()) {
                    permanent_error = result.error;
                }
                request.from = result.done_until;
                if (result.done) {
                    progress.replayed.emplace(request.writer_host, part_index(request));
                } else {
                    progress.left.push_back(request);
                }
            } catch (...) {
                error = std::current_exception();
                progress.left.push_back(request);
                rlogger.debug("Node {} failed to replay part {} of the commitlog of {}: {}", w.host, part_index(request), request.writer_host, error);
                // Another worker may succeed, for example if this node is down.
                co_return;
            }
        }
    });
    as.check();
    if (!permanent_error.empty()) {
        throw restore_error(permanent_error);
    }
    if (!progress.left.empty()) {
        std::rethrow_exception(error ? error : std::make_exception_ptr(std::runtime_error("no live nodes")));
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
    replay_result result{.done_until = request.from, .done = false, .writes = 0, .error = {}};
    const auto time_passed = [&] {
        return lowres_clock::now() - start >= request_duration || (stop_early && result.done_until != request.from);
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
            while (objects.size() < max_parallel_objects && !time_passed()) {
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
                        ++_stats.errors;
                        result.error = fmt::format("cannot read the archive object {}: {}", key, e.what());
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

future<uint64_t> replayer::replay_object(const archive_storage& storage, sstring key, const archive_object_name& name, const replay_request& request,
        semaphore& large, abort_source& as) {
    archive_reader object(storage, std::move(key), name.size, as);
    const auto footer = co_await object.footer();
    const auto sections = footer.find(request.source_table);
    if (std::ranges::all_of(sections, [&] (const table_section& s) { return s.min_timestamp > request.until; })) {
        co_return 0;
    }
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
        utils::chunked_vector<mutation> batch;
        size_t batch_bytes = 0;
        auto write_batch = [&] () -> future<> {
            as.check();
            co_await write(request, std::exchange(batch, {}));
            batch_bytes = 0;
            co_await utils::get_local_injector().inject("pitr_replay_pause", utils::wait_for_message(std::chrono::minutes(5), &as));
        };
        while (auto w = co_await reader.next()) {
            const auto size = w->mutation.representation().size();
            auto m = co_await unfreeze_until(w->mutation, *w->mapping, _db.find_column_family(request.table).schema(), request.until);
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
            co_await with_closeable(object.section(section), replay_section);
        }
    }
    co_return writes;
}

future<> replayer::write(const replay_request& request, utils::chunked_vector<mutation> mutations) {
    // Users may already write to the table. Then these writes must not be mixed
    // with theirs, also because its old tombstones may be purged from now on.
    if (!is_being_restored(*_db.find_column_family(request.table).schema())) {
        throw std::runtime_error(fmt::format("the table {} is not being restored any more", request.table));
    }
    // To all the replicas, because nothing repairs the table after the restore.
    // Not in one call, which handles all the mutations it gets without yielding.
    co_await max_concurrent_for_each(mutations, max_batch_writes, [this] (mutation& m) {
        utils::chunked_vector<mutation> one;
        one.push_back(std::move(m));
        return _proxy.mutate(std::move(one), db::consistency_level::ALL, service::storage_proxy::clock_type::now() + write_timeout,
                nullptr, empty_service_permit(), db::allow_per_partition_rate_limit::no);
    });
}

}
