/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/base_loader.hh"

#include <algorithm>
#include <iterator>
#include <map>
#include <ranges>

#include <fmt/format.h>
#include <seastar/core/coroutine.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/sleep.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/util/closeable.hh>
#include <seastar/util/short_streams.hh>

#include "bytes.hh"
#include "cql3/query_processor.hh"
#include "data_dictionary/storage_options.hh"
#include "db/config.hh"
#include "db/data_key_provider.hh"
#include "db/extensions.hh"
#include "db/snapshot_types.hh"
#include "db/system_distributed_keyspace.hh"
#include "gms/gossiper.hh"
#include "locator/tablets.hh"
#include "locator/token_metadata.hh"
#include "replica/database.hh"
#include "replica/distributed_loader.hh"
#include "schema/schema.hh"
#include "service/storage_service.hh"
#include "sstables/object_storage_client.hh"
#include "sstables/sstables_manager.hh"
#include "utils/UUID_gen.hh"
#include "utils/hashers.hh"
#include "utils/log.hh"
#include "utils/small_vector.hh"

namespace db::pitr {

static logging::logger blogger("pitr_base_loader");

using dc_rack = std::pair<sstring, sstring>;
using sstables_by_rack = std::map<dc_rack, utils::chunked_vector<snapshot_sstable_entry>>;

// How long the nodes remember what they already downloaded.
static constexpr int32_t load_ttl_seconds = std::chrono::seconds(std::chrono::days(10)).count();

namespace {

struct assignment {
    sstables_by_rack sstables;
    // The code that downloads the sstables finds them in a system table, by the
    // name of a snapshot. Not by the name of the base: base_scheduler deletes
    // what it finds there with such a name. While the base and the replicas are
    // the same it is the same name, so that if load_base() is called again, also
    // in a new leader, only what wasn't downloaded yet is downloaded.
    sstring name;
    // As in loaded_sstables.
    sstring replicas_hash;
};

}

// Decides which racks download each sstable.
static future<assignment> assign_racks(const service::storage_service& ss, const base& b, table_id table) {
    assignment ret;
    const auto tm = ss.get_token_metadata_ptr();
    const auto& topology = tm->get_topology();
    const auto& tmap = tm->tablets().get_tablet_map(table);

    // The racks of the replicas of each tablet, as indexes in `racks`.
    std::vector<dc_rack> racks;
    utils::chunked_vector<utils::small_vector<uint32_t, 4>> tablet_racks;
    tablet_racks.reserve(tmap.tablet_count());
    md5_hasher hasher;
    co_await tmap.for_each_tablet([&] (locator::tablet_id tablet, const locator::tablet_info& info) -> future<> {
        auto& indexes = tablet_racks.emplace_back();
        for (const auto& replica : info.replicas) {
            const auto* node = topology.find_node(replica.host);
            if (!node || node->is_excluded()) {
                continue;
            }
            if (!ss.gossiper().is_alive(replica.host)) {
                throw std::runtime_error(fmt::format("node {}, which should download a part of the table, is down", replica.host));
            }
            dc_rack rack(node->dc_rack().dc, node->dc_rack().rack);
            auto it = std::ranges::find(racks, rack);
            if (it == racks.end()) {
                it = racks.insert(it, std::move(rack));
            }
            indexes.push_back(it - racks.begin());
            feed_hash(hasher, tablet.value());
            feed_hash(hasher, replica.host.uuid());
        }
        if (indexes.empty()) {
            throw std::runtime_error(fmt::format("all the replicas of tablet {} of table {} are permanently down", tablet, table));
        }
        co_await coroutine::maybe_yield();
    });
    ret.replicas_hash = to_hex(hasher.finalize());
    ret.name = fmt::format("point_in_time_restore-{}-{}-{}", table, ret.replicas_hash, b.summary.name);

    for (const auto& sst : b.sstables) {
        co_await coroutine::maybe_yield();
        const auto tablet = tmap.get_tablet_id(sst.first_token);
        if (tmap.get_tablet_id(sst.last_token) != tablet) {
            throw std::runtime_error(fmt::format("the sstable {} is in more than one of the {} tablets of table {}", sst.id, tmap.tablet_count(), table));
        }
        const auto& replicas = tablet_racks[tablet.value()];
        utils::small_vector<uint32_t, 4> chosen;
        for (const auto i : sst.racks) {
            const auto is_same = [&] (uint32_t r) { return racks[r].first == b.racks[i].dc && racks[r].second == b.racks[i].rack; };
            auto it = std::ranges::find_if(replicas, is_same);
            if (it == replicas.end()) {
                // Prefer the same datacenter. If several racks are missing,
                // spread them between the replicas.
                utils::small_vector<uint32_t, 4> candidates;
                std::ranges::copy_if(replicas, std::back_inserter(candidates), [&] (uint32_t r) { return racks[r].first == b.racks[i].dc; });
                it = std::ranges::find(replicas, candidates.empty() ? replicas[i % replicas.size()] : candidates[i % candidates.size()]);
            }
            if (!std::ranges::contains(chosen, *it)) {
                chosen.push_back(*it);
            }
        }
        for (const auto r : chosen) {
            ret.sstables[racks[r]].push_back(snapshot_sstable_entry{
                .sstable_id = sst.id,
                .first_token = sst.first_token,
                .last_token = sst.last_token,
                .toc_name = sst.toc_name,
                .prefix = base_sstable_prefix(sst.id),
                .downloaded = is_downloaded::no,
                .node = locator::host_id::create_null_id(),
                .tablet_id = tablet.value(),
                .state = snapshot_state::remote,
                .repaired_at = sst.repaired_at,
                .data_size = sst.data_size,
                .index_size = sst.index_size,
            });
        }
    }
    co_return ret;
}

// Whether all the sstables were already downloaded. This may return false by
// mistake.
static future<bool> is_downloaded_already(cql3::query_processor& qp, const sstring& name, const schema& s, const sstables_by_rack& sstables) {
    snapshot_table_helper sth(qp);
    try {
        for (const auto& [rack, entries] : sstables) {
            const auto progress = co_await sth.get_snapshot_sstables_progress(name, s.ks_name(), s.cf_name(), rack.first, rack.second);
            if (progress.nr_downloaded_sstables < entries.size()) {
                co_return false;
            }
        }
    } catch (...) {
        blogger.debug("Failed to check what was downloaded for {}: {}", name, std::current_exception());
        co_return false;
    }
    co_return true;
}

// Throws if any of the sstables was not downloaded. This can happen if a tablet
// moved to another rack after assign_racks().
static future<> check_downloaded(cql3::query_processor& qp, const sstring& name, const schema& s, const sstables_by_rack& sstables, abort_source& as) {
    snapshot_table_helper sth(qp);
    for (const auto& [rack, entries] : sstables) {
        // The nodes write this with CL=ONE, so it may not be visible yet. If it
        // can't be read, also try again, because the alternative is to begin
        // the load again.
        for (int attempt = 1; ; ++attempt) {
            snapshot_sstables_progress progress;
            std::exception_ptr error;
            try {
                progress = co_await sth.get_snapshot_sstables_progress(name, s.ks_name(), s.cf_name(), rack.first, rack.second);
            } catch (...) {
                error = std::current_exception();
            }
            if (!error && progress.nr_downloaded_sstables >= entries.size()) {
                break;
            }
            if (attempt == (error ? 8 : 5)) {
                if (error) {
                    std::rethrow_exception(std::move(error));
                }
                throw std::runtime_error(fmt::format("only {} of the {} sstables of rack {} of {} were downloaded", progress.nr_downloaded_sstables,
                        entries.size(), rack.second, rack.first));
            }
            co_await sleep_abortable(std::chrono::milliseconds(100) * (1 << attempt), as);
        }
    }
}

// Downloads these sstables, which are in the system table by this name or are
// written there now. What was already downloaded isn't downloaded again. Returns
// false if everything was.
static future<bool> download(service::storage_service& ss, cql3::query_processor& qp, const archive_storage& storage, const sstring& name,
        const schema& s, const sstables_by_rack& sstables, abort_source& as) {
    std::vector<snapshot_remote_location_entry> locations;
    for (const auto& rack : sstables | std::views::keys) {
        if (locations.empty() || locations.back().datacenter != std::string_view(rack.first)) {
            locations.push_back({
                .snapshot_name = name,
                .datacenter = rack.first,
                .location = {.endpoint = storage.loc.endpoint, .bucket = storage.loc.bucket, .prefix = storage.loc.prefix},
                .state = snapshot_state::remote,
            });
        }
    }
    snapshot_table_helper sth(qp);
    // These are written last, so if they exist so do the rest.
    if ((co_await sth.get_snapshot_remote_locations(name)).size() < locations.size()) {
        for (const auto& [rack, entries] : sstables) {
            as.check();
            co_await sth.insert_snapshot_sstables(name, s.ks_name(), s.cf_name(), rack.first, rack.second, entries, consistency_level::QUORUM, load_ttl_seconds);
            co_await max_concurrent_for_each(entries, 16, [&] (const snapshot_sstable_entry& sst) {
                return sst.downloaded ? sth.update_sstable_download_status(name, s.ks_name(), s.cf_name(), rack.first, rack.second, sst.sstable_id,
                        sst.first_token, is_downloaded::yes) : make_ready_future<>();
            });
        }
        co_await sth.insert_snapshot_remote_locations(locations, consistency_level::QUORUM, load_ttl_seconds);
    } else if (co_await is_downloaded_already(qp, name, s, sstables)) {
        co_return false;
    }
    as.check();

    // storage_service waits for these when it stops, so there is no need to
    // wait for them here if we are aborted. If we are aborted because another
    // node is now the leader, it will join this load instead of starting
    // another.
    std::exception_ptr error;
    try {
        co_await shared_future<>(ss.restore_tablets(s.id(), name, service::restore_repair::no)).get_future(as);
    } catch (...) {
        error = std::current_exception();
    }
    as.check();
    if (error) {
        // It may have failed because this table is still being loaded by an
        // earlier request, for other replicas.
        co_await shared_future<>(ss.abort_restore_tablets(s.id())).get_future(as);
        std::rethrow_exception(std::move(error));
    }
    co_await check_downloaded(qp, name, s, sstables, as);
    co_return true;
}

future<> load_base(service::storage_service& ss, cql3::query_processor& qp, const archive_storage& storage, const base& b,
        schema_ptr s, const loaded_sstables& loaded, abort_source& as) {
    if (b.sstables.empty()) {
        co_return;
    }
    auto [sstables, name, replicas_hash] = co_await assign_racks(ss, b, s->id());
    if (replicas_hash == loaded.replicas_hash) {
        size_t count = 0;
        for (const auto& [rack, ids] : loaded.by_rack) {
            if (const auto it = sstables.find(rack); it != sstables.end()) {
                for (auto& sst : it->second) {
                    sst.downloaded = is_downloaded(ids.contains(sst.sstable_id));
                    count += bool(sst.downloaded);
                    co_await coroutine::maybe_yield();
                }
            }
        }
        blogger.info("{} replicas of sstables of the base {} were already loaded with another base", count, b.summary.name);
    }
    blogger.info("Loading {} sstables of the base {} into table {}", b.sstables.size(), b.summary.name, s->id());
    bool downloaded;
    try {
        downloaded = co_await download(ss, qp, storage, name, *s, sstables, as);
    } catch (...) {
        blogger.info("Failed to load the base {} into table {}: {}", b.summary.name, s->id(), std::current_exception());
        throw;
    }
    if (downloaded) {
        blogger.info("Loaded {} sstables of the base {} into table {}", b.sstables.size(), b.summary.name, s->id());
    } else {
        blogger.info("The base {} was already loaded into table {}", b.summary.name, s->id());
    }
}

// Whether all the files of the sstable exist.
static future<bool> exists(const archive_storage& storage, const snapshot_sstable_entry& sst, abort_source& as) {
    constexpr std::string_view toc = "TOC.txt";
    const auto path = [&] (std::string_view file) {
        return sstables::object_name(storage.loc.bucket, fmt::format("{}{}{}/{}", storage.loc.prefix, storage.loc.prefix.empty() ? "" : "/", sst.prefix, file));
    };
    if (!co_await storage.client->object_exists(path(sst.toc_name), &as)) {
        co_return false;
    }
    auto in = input_stream<char>(storage.client->make_download_source(path(sst.toc_name), &as));
    const auto content = co_await with_closeable(std::move(in), [] (input_stream<char>& in) { return util::read_entire_stream_contiguous(in); });
    const auto base_name = std::string_view(sst.toc_name).substr(0, sst.toc_name.size() - toc.size());
    for (const auto line : std::views::split(std::string_view(content), '\n')) {
        const auto component = std::string_view(line);
        if (!component.empty() && component != toc && !co_await storage.client->object_exists(path(fmt::format("{}{}", base_name, component)), &as)) {
            co_return false;
        }
    }
    co_return true;
}

future<std::unordered_set<sstables::sstable_id>> find_bad_sstables(service::storage_service& ss, cql3::query_processor& qp, const archive_storage& storage,
        const base& b, schema_ptr s, bool also_damaged, loaded_sstables& loaded_before, abort_source& as) {
    // This also fails if a node is down.
    const auto [sstables, name, replicas_hash] = co_await assign_racks(ss, b, s->id());
    if (loaded_before.replicas_hash != replicas_hash) {
        loaded_before = {.replicas_hash = replicas_hash};
    }
    snapshot_table_helper sth(qp);
    // In any rack.
    std::unordered_set<sstables::sstable_id> loaded;
    std::map<dc_rack, utils::chunked_vector<snapshot_sstable_entry>> left;
    std::unordered_map<sstables::sstable_id, const snapshot_sstable_entry*> to_check;
    for (const auto& [rack, entries] : sstables) {
        std::unordered_set<sstables::sstable_id> loaded_in_rack;
        for (const auto& sst : co_await sth.get_snapshot_sstables(name, s->ks_name(), s->cf_name(), rack.first, rack.second)) {
            if (sst.downloaded) {
                loaded_in_rack.insert(sst.sstable_id);
            }
        }
        for (const auto& sst : entries) {
            if (!loaded_in_rack.contains(sst.sstable_id)) {
                left[rack].push_back(sst);
                to_check.emplace(sst.sstable_id, &sst);
            }
            co_await coroutine::maybe_yield();
        }
        loaded.insert(loaded_in_rack.begin(), loaded_in_rack.end());
        loaded_before.by_rack[rack].merge(loaded_in_rack);
    }

    std::unordered_set<sstables::sstable_id> bad;
    co_await max_concurrent_for_each(to_check, 16, [&] (const auto& sst) -> future<> {
        if (!co_await exists(storage, *sst.second, as)) {
            bad.insert(sst.first);
        }
    });
    if (!also_damaged || to_check.empty()) {
        co_return bad;
    }

    // Each download includes one sstable for each rack of each tablet, because
    // if one fails, so do the others of the same tablet.
    const auto id = utils::UUID_gen::get_time_UUID();
    for (size_t i = 0; ; ++i) {
        sstables_by_rack next;
        for (const auto& [rack, entries] : left) {
            std::unordered_map<size_t, size_t> counts;
            for (const auto& sst : entries) {
                if (!bad.contains(sst.sstable_id) && counts[sst.tablet_id]++ == i) {
                    next[rack].push_back(sst);
                }
                co_await coroutine::maybe_yield();
            }
        }
        if (next.empty()) {
            break;
        }
        const auto round_name = sstring(fmt::format("{}-{}-{}", name, id, i));
        std::exception_ptr error;
        try {
            co_await download(ss, qp, storage, round_name, *s, next, as);
        } catch (...) {
            error = std::current_exception();
        }
        as.check();
        if (error) {
            blogger.info("Failed to load some of {} sstables of the base {} into table {}: {}", next.size(), b.summary.name, s->id(), error);
            // Maybe it failed because of something else.
            co_await assign_racks(ss, b, s->id());
            co_await exists(storage, next.begin()->second.front(), as);
            // The nodes write what they downloaded with CL=ONE, so it may not
            // be visible yet.
            co_await sleep_abortable(std::chrono::milliseconds(500), as);
        }
        for (const auto& [rack, entries] : next) {
            std::unordered_set<sstables::sstable_id> loaded_now;
            for (const auto& sst : co_await sth.get_snapshot_sstables(round_name, s->ks_name(), s->cf_name(), rack.first, rack.second)) {
                if (sst.downloaded) {
                    loaded_now.insert(sst.sstable_id);
                }
            }
            for (const auto& sst : entries) {
                if (loaded_now.contains(sst.sstable_id)) {
                    co_await sth.update_sstable_download_status(name, s->ks_name(), s->cf_name(), rack.first, rack.second, sst.sstable_id, sst.first_token,
                            is_downloaded::yes);
                }
            }
            loaded.insert(loaded_now.begin(), loaded_now.end());
            loaded_before.by_rack[rack].merge(loaded_now);
        }
    }
    // One that only some of the replicas could load isn't damaged.
    for (const auto id : to_check | std::views::keys) {
        if (!loaded.contains(id)) {
            bad.insert(id);
        }
    }
    co_return bad;
}

future<> check_key_server(sharded<replica::database>& db, const archive_storage& storage, const base& b, table_id table,
        const std::unordered_set<sstables::sstable_id>& sstables) {
    const auto* keys = db.local().extensions().get_data_key_provider();
    if (!keys) {
        co_return;
    }
    const auto endpoints = db.local().get_config().object_storage_endpoints();
    const auto endpoint = std::ranges::find(endpoints, storage.loc.endpoint, [] (const auto& e) { return e.key(); });
    if (endpoint == endpoints.end()) {
        throw std::runtime_error(fmt::format("the endpoint {} isn't in object_storage_endpoints any more", storage.loc.endpoint));
    }
    const auto type = endpoint->type();
    const sstables::sstable_open_config config{.load_bloom_filter = false};
    // If there are many, there is probably one reason for all.
    constexpr size_t max_checked = 100;
    size_t checked = 0;
    co_await max_concurrent_for_each(b.sstables, 16, [&] (const auto& sst) -> future<> {
        if (!sstables.contains(sst.id) || ++checked > max_checked) {
            co_return;
        }
        std::exception_ptr error;
        try {
            // Opening it needs the key.
            co_await replica::distributed_loader::get_sstables_from_object_store(db, table, {sst.toc_name}, [&] {
                return data_dictionary::make_object_storage_options(storage.loc.endpoint, type, storage.loc.bucket,
                        fmt::format("{}{}{}", storage.loc.prefix, storage.loc.prefix.empty() ? "" : "/", base_sstable_prefix(sst.id)), nullptr,
                        data_dictionary::storage_options::object_storage_layout::foreign);
            }, config);
        } catch (...) {
            error = std::current_exception();
        }
        if (error && keys->is_key_server_error(error)) {
            throw std::runtime_error(fmt::format("the encryption key of the sstable {} can't be read now: {:t}", sst.id, error));
        }
    });
}

}
