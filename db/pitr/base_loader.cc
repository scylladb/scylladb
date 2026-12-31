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

#include "bytes.hh"
#include "cql3/query_processor.hh"
#include "db/snapshot_types.hh"
#include "db/system_distributed_keyspace.hh"
#include "gms/gossiper.hh"
#include "locator/tablets.hh"
#include "locator/token_metadata.hh"
#include "replica/database.hh"
#include "schema/schema.hh"
#include "service/storage_service.hh"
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
    // Different if any replica of the table is in another node.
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

future<> load_base(service::storage_service& ss, cql3::query_processor& qp, const archive_storage& storage, const base& b,
        schema_ptr s, abort_source& as) {
    if (b.sstables.empty()) {
        co_return;
    }
    const auto table = s->id();
    auto [sstables, replicas_hash] = co_await assign_racks(ss, b, table);

    // The code that downloads the sstables finds them in a system table, by the
    // name of a snapshot. Not by the name of the base: base_scheduler deletes
    // what it finds there with such a name. While the replicas are the same it
    // is the same name, so that if this is called again, also in a new leader,
    // only what wasn't downloaded yet is downloaded.
    const auto name = sstring(fmt::format("point_in_time_restore-{}-{}", table, replicas_hash));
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
    // These are written last, so if they exist so do the rest. Writing the rest
    // again would forget what was already downloaded.
    if ((co_await sth.get_snapshot_remote_locations(name)).size() < locations.size()) {
        for (const auto& [rack, entries] : sstables) {
            as.check();
            co_await sth.insert_snapshot_sstables(name, s->ks_name(), s->cf_name(), rack.first, rack.second, entries, consistency_level::QUORUM, load_ttl_seconds);
        }
        co_await sth.insert_snapshot_remote_locations(locations, consistency_level::QUORUM, load_ttl_seconds);
    } else if (co_await is_downloaded_already(qp, name, *s, sstables)) {
        blogger.info("The base {} was already loaded into table {}", b.summary.name, table);
        co_return;
    }
    as.check();

    blogger.info("Loading {} sstables of the base {} into table {}", b.sstables.size(), b.summary.name, table);
    // storage_service waits for these when it stops, so there is no need to
    // wait for them here if we are aborted. If we are aborted because another
    // node is now the leader, it will join this load instead of starting
    // another.
    std::exception_ptr error;
    try {
        co_await shared_future<>(ss.restore_tablets(table, name, service::restore_repair::no)).get_future(as);
    } catch (...) {
        error = std::current_exception();
    }
    as.check();
    if (error) {
        // It may have failed because this table is still being loaded by an
        // earlier request, for other replicas.
        blogger.info("Failed to load the base {} into table {}: {}", b.summary.name, table, error);
        co_await shared_future<>(ss.abort_restore_tablets(table)).get_future(as);
        std::rethrow_exception(std::move(error));
    }
    co_await check_downloaded(qp, name, *s, sstables, as);
    blogger.info("Loaded {} sstables of the base {} into table {}", b.sstables.size(), b.summary.name, table);
}

}
