/*
 * Copyright (C) 2026-present ScyllaDB
 *
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <array>
#include <filesystem>
#include <set>
#include <unordered_set>

#include <seastar/core/abort_source.hh>
#include <seastar/core/loop.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/thread.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/util/short_streams.hh>

#include "cluster_backup.hh"
#include "manifest.hh"
#include "utils/lister.hh"
#include "replica/database.hh"
#include "replica/global_table_ptr.hh"
#include "data_dictionary/storage_options.hh"
#include "db/config.hh"
#include "db/snapshot-ctl.hh"
#include "db/system_distributed_keyspace.hh"
#include "gms/feature_service.hh"
#include "locator/token_metadata.hh"
#include "mutation/timestamp.hh"
#include "repair/incremental.hh"
#include "service/storage_proxy.hh"
#include "sstables/exceptions.hh"
#include "sstables/open_info.hh"
#include "sstables/sstables.hh"
#include "sstables/sstable_directory.hh"
#include "sstables/sstables_manager.hh"
#include "sstables/storage.hh"
#include "sstables/object_storage_client.hh"
#include "sstables/component_type.hh"
#include "utils/error_injection.hh"
#include "utils/upload_progress.hh"
#include "utils/memory_data_sink.hh"
#include "utils/rjson.hh"
#include "idl/snapshot_backup.dist.hh"
#include "utils/assert.hh"

extern logging::logger snap_log;

static constexpr auto cluster_backup_task_type = "cluster backup";
static constexpr auto cluster_clear_snapshot_task_type = "cluster clear snapshot";

template<> 
struct std::hash<db::snapshot_dc_location> {
    size_t operator()(const db::snapshot_dc_location& a) const {
        return utils::tuple_hash{}(std::tie(a.endpoint, a.bucket, a.prefix));
    }
};

std::string db::snapshot::sstables_location(std::string_view prefix) {
    auto pp = prefix.empty() ? "" : "/";
    return fmt::format("{}{}{}",  prefix, pp, "sstables");
}

static std::string snapshot_meta_location(std::string_view prefix) {
    auto pp = prefix.empty() ? "" : "/";
    return fmt::format("{}{}{}",  prefix, pp, "snapshots");
}

std::string db::snapshot::snapshot_meta_location(std::string_view prefix, const replica::table& t, std::string_view snapshot_name) {
    return snapshot_meta_location(prefix, t.schema()->ks_name(), t.schema()->cf_name(), snapshot_name);
}

std::string db::snapshot::snapshot_meta_location(std::string_view prefix, std::string_view ks_name, std::string_view cf_name, std::string_view snapshot_name) {
    auto pp = prefix.empty() ? "" : "/";
    return fmt::format("{}{}{}/{}/{}/{}",  prefix, pp, "snapshots", ks_name, cf_name, snapshot_name);
}

std::string db::snapshot::snapshot_prefix_from_manifest(std::string_view manifest_path) {
    // manifest_path = <prefix>/snapshots/<ks>/<cf>/<snapshot>/manifest.json
    return std::filesystem::path(manifest_path)
        .parent_path() // <prefix>/snapshots/<ks>/<cf>/<snapshot>
        .parent_path() // <prefix>/snapshots/<ks>/<cf>
        .parent_path() // <prefix>/snapshots/<ks>
        .parent_path() // <prefix>/snapshots/
        .parent_path() // <prefix>
        .string();
}

future<> db::snapshot::check_snapshot_has_tables(db::snapshot_table_helper& sth, std::string_view tag, std::string_view committed_name, const std::set<std::pair<sstring, sstring>>& tables) {
    std::set<std::pair<sstring, sstring>> in_snapshot;
    for (const auto& t : co_await sth.get_snapshot_tables(committed_name)) {
        in_snapshot.emplace(t.keyspace_name, t.table_name);
    }
    std::vector<sstring> missing;
    for (const auto& [ks_name, table] : tables) {
        if (!in_snapshot.contains({ks_name, table})) {
            missing.push_back(format("{}.{}", ks_name, table));
        }
    }
    if (!missing.empty()) {
        throw std::invalid_argument(fmt::format("Snapshot {} does not contain {}", tag, fmt::join(missing, ", ")));
    }
}

// The storage options a table of the snapshot had when the snapshot was taken, from the schema
// row of its keyspace. If the row is missing, those of the live table, if it still exists.
static std::optional<data_dictionary::storage_options> snapshot_storage_options(replica::database& db,
        const std::unordered_map<sstring, data_dictionary::storage_options>& recorded, const sstring& ks_name, const sstring& cf_name) {
    if (auto it = recorded.find(ks_name); it != recorded.end()) {
        return it->second;
    }
    if (auto tp = db.get_tables_metadata().get_table_if_exists(
            db.get_tables_metadata().get_table_id_if_exists({std::string_view(ks_name), std::string_view(cf_name)}))) {
        return tp->get_storage_options();
    }
    return std::nullopt;
}

future<> db::snapshot::collect_snapshot_residue(replica::database& db, const std::unordered_set<sstring>& datacenters, const sstring& name,
        const utils::chunked_vector<std::pair<sstring, sstring>>& tables, db::snapshot_table_helper& sth) {
    auto nodes = co_await sth.get_snapshot_nodes(name, {}, {}, db::consistency_level::QUORUM);
    std::set<std::pair<std::string, std::string>> partitions;
    for (const auto& n : nodes) {
        partitions.emplace(n.datacenter, n.rack);
    }
    // A replica writes its nodes row first, so no partitions means no
    // rows of any other kind either.
    if (partitions.empty()) {
        co_return;
    }
    // The table can be dropped by now, so its location comes from the snapshot's schema rows.
    const auto storage = co_await sth.get_snapshot_storage_options(name);
    for (const auto& [ks_name, cf_name] : tables) {
        const auto so = snapshot_storage_options(db, storage, ks_name, cf_name);
        if (!so) {
            snap_log.warn("Snapshot '{}': table {}.{} no longer exists and its keyspace has no schema row, deleting its catalog rows,"
                    " its leftover references can only be reclaimed by bucket healing", name, ks_name, cf_name);
        }
        const bool remote_table = so && so->is_object_storage_type();
        std::optional<data_dictionary::storage_options::s3> os;
        shared_ptr<sstables::object_storage_client> client;
        if (remote_table) {
            os = std::get<data_dictionary::storage_options::s3>(so->value);
            try {
                client = db.get_user_sstables_manager().get_endpoint_client(os->endpoint);
            } catch (const std::invalid_argument&) {
                throw std::runtime_error(fmt::format("Snapshot '{}' of {}.{}: object-storage endpoint '{}' is not configured on this node,"
                        " cannot release the attempt's references", name, ks_name, cf_name, os->endpoint));
            }
        }
        for (const auto& [dc, rack] : partitions) {
            auto residue = co_await sth.get_snapshot_sstables_for_cleanup(name, ks_name, cf_name, dc, rack);
            if (residue.empty()) {
                continue;
            }
            snap_log.info("Snapshot '{}' of {}.{}: collecting {} catalog rows in ({}, {})", name, ks_name, cf_name, residue.size(), dc, rack);
            co_await max_concurrent_for_each(residue, 16, [&] (const db::snapshot_sstable_cleanup_entry& e) -> future<> {
                if (remote_table) {
                    // The reference goes first
                    bool released = false;
                    if (!e.toc_name.empty()) {
                        auto desc = sstables::parse_path(std::filesystem::path(std::string_view(e.toc_name)), ks_name, cf_name);
                        if (desc) {
                            desc->sid = e.sstable_id;
                            co_await sstables::release_object_storage_snapshot_ref(*client, *os, name, *desc);
                            released = true;
                        } else {
                            snap_log.warn("Snapshot '{}' of {}.{}: cannot derive the snapshot reference of {} from toc_name '{}': {}",
                                    name, ks_name, cf_name, e.sstable_id, e.toc_name, desc.error());
                        }
                    }
                    if (!released) {
                        // The row cannot name its reference, but we can do it with the
                        // sstable_id and a list op. Every reference of `name` is residue.
                        // The components go with the last reference.
                        co_await sstables::release_object_storage_snapshot_refs_by_listing(*client, *os, e.sstable_id, name);
                    }
                }

                auto ts = e.write_timestamp ? e.write_timestamp : api::new_timestamp();
                co_await sth.delete_snapshot_sstable_entry(name, ks_name, cf_name, dc, rack,
                        e.first_token, e.sstable_id, ts);
            });
        }
    }

    for (const auto& [ks_name, table_name] : tables) {
        for (const auto& dc : datacenters) {
            auto rows = co_await sth.get_snapshot_tablets_for_cleanup(name, ks_name, table_name, dc);
            for (const auto& row : rows) {
                co_await sth.delete_snapshot_tablet_entry(name, ks_name, table_name, dc, row.first_token, row.write_timestamp);
            }
        }
    }
    // The nodes rows name the partitions, they go last.
    co_await sth.delete_snapshot_nodes_rows(name, api::new_timestamp());
}

// The attempt of the tag a backup took, if committed_name, "{tag}/{attempt}", is still its
// committed attempt. A snapshot the user retook under the tag in the meantime is not the backup's.
static future<std::optional<utils::UUID>> attempt_taken_by_backup(db::snapshot_table_helper& sth, const std::string& tag,
        std::string_view committed_name) {
    for (const auto& a : co_await sth.get_snapshot_attempts(tag)) {
        if (a.committed && a.taken_by_backup && db::make_snapshot_attempt_name(tag, a.attempt) == committed_name) {
            co_return a.attempt;
        }
    }
    co_return std::nullopt;
}

// Whether the request names every table of the snapshot under committed_name.
static future<bool> names_every_table(db::snapshot_table_helper& sth, std::string_view committed_name,
        const std::unordered_multimap<sstring, sstring>& ks_tables) {
    for (const auto& [ks, cf] : co_await sth.get_snapshot_schema_rows_for_cleanup(committed_name)) {
        const auto [first, last] = ks_tables.equal_range(ks);
        if (std::none_of(first, last, [&] (const auto& p) { return p.second == cf; })) {
            co_return false;
        }
    }
    co_return true;
}

// Whether every datacenter that holds the snapshot under committed_name is backed up to a location.
static future<bool> backed_up_in_every_datacenter(db::snapshot_table_helper& sth, std::string_view committed_name) {
    const auto locations = co_await sth.get_snapshot_remote_locations(committed_name);
    for (const auto& node : co_await sth.get_snapshot_nodes(committed_name)) {
        if (std::ranges::none_of(locations, [&] (const auto& loc) {
                return loc.datacenter == node.datacenter && loc.state >= db::snapshot_state::remote_and_local; })) {
            co_return false;
        }
    }
    co_return true;
}

// Whether a backup of the tag already wrote its manifest to one of the locations. A backup that took
// its snapshot clears it once it succeeds, so a repeated request would take a new snapshot under the
// tag and replace the manifest of the backup that is there.
static future<bool> manifest_exists(replica::database& db, const std::string& snapshot_name,
        const std::unordered_multimap<sstring, sstring>& ks_tables, const std::unordered_map<sstring, db::snapshot_dc_location>& dc_locations,
        abort_source& as) {
    for (const auto& [ks, cf] : ks_tables) {
        auto& t = db.find_column_family(ks, cf);
        auto& manager = db.get_sstables_manager(*t.schema());
        for (const auto& dst : dc_locations | std::views::values) {
            auto client = manager.get_endpoint_client(dst.endpoint);
            auto prefix = db::snapshot::snapshot_meta_location(dst.prefix, t, snapshot_name);
            if (co_await client->object_exists(sstables::object_name(dst.bucket, prefix, "manifest.json"), &as)) {
                co_return true;
            }
        }
    }
    co_return false;
}

// Returns the committed attempt it backed up, "{tag}/{attempt}".
static future<std::optional<sstring>> back_up_cluster_snapshot(db::snapshot_ctl& snap_ctl, const std::string& snapshot_name, const std::unordered_multimap<sstring, sstring>& ks_tables, const std::set<std::pair<sstring, sstring>>& named_tables, std::unordered_map<sstring, db::snapshot_dc_location>& dc_locations, bool remove_on_uploaded, tasks::task_manager::task::progress& total_progress, abort_source& as) {
    using namespace db::snapshot;

    snap_log.info("Begin processing {} {}", snapshot_name, ks_tables);

    db::snapshot_table_helper sth(snap_ctl.qp().local());
    auto snapshot = co_await sth.get_snapshot(snapshot_name);
    if (!snapshot) {
        if (co_await manifest_exists(snap_ctl.db().local(), snapshot_name, ks_tables, dc_locations, as)) {
            throw std::invalid_argument(fmt::format("Snapshot '{}' is already backed up to a requested location", snapshot_name));
        }
        snap_log.info("No snapshot named {} in snapshot table. Creating...", snapshot_name);
        co_await snap_ctl.sp().local().snapshot_keyspace(ks_tables, snapshot_name, {.taken_by_backup = true});
        snapshot = co_await sth.get_snapshot(snapshot_name);
        if (!snapshot) {
            snap_log.error("Could not create snapshot {}.", snapshot_name);
            co_return std::nullopt; // throw?
        }
    }
    // The catalog rows of a cluster snapshot live under the committed
    // attempt's name, "{tag}/{attempt}", and so do the backup's location
    // rows. A restore of the tag writes its own location row under the plain tag, with a
    // TTL, and must not replace them.
    const auto committed_name = co_await sth.find_committed_snapshot_name(snapshot_name);
    if (!committed_name) {
        throw std::runtime_error(fmt::format("Snapshot '{}' has no committed attempt", snapshot_name));
    }
    // The request checked these tables before the snapshot existed, so another backup of
    // the same tag may have taken it without them since.
    if (!named_tables.empty()) {
        co_await check_snapshot_has_tables(sth, snapshot_name, *committed_name, named_tables);
    }

    auto locations = co_await sth.get_snapshot_remote_locations(*committed_name);
    std::unordered_map<std::string, db::snapshot_state> state_filter;

    for (auto& dc : dc_locations | std::views::keys) {
        state_filter[dc] = db::snapshot_state::remote_and_local;
    }

    for (auto& loc : locations) {
        auto i = dc_locations.find(loc.datacenter);
        if (i == dc_locations.end()) {
            continue;
        }

        auto filter = db::snapshot_state::remote_and_local;

        // check if we are writing to a different destination. If so, we reset state
        if (loc.location != i->second) {
            loc.state = db::snapshot_state::local;
            filter = db::snapshot_state::remote;
        }
        if (loc.state >= db::snapshot_state::remote_and_local) {
            snap_log.warn("Snapshot {} for {} is already backed up: {}", snapshot_name, loc.datacenter, loc.location);
            dc_locations.erase(loc.datacenter);
        }

        state_filter[loc.datacenter] = filter;
    }

    if (dc_locations.empty()) {
        // A backup that took the snapshot and finished, but did not clear it, is retried:
        // there is nothing left to upload, the clear is all that is left to do.
        // A backup that did not back up every table hands the snapshot over to the user, so the
        // locations of a snapshot still taken by a backup hold every table.
        if (co_await attempt_taken_by_backup(sth, snapshot_name, *committed_name)
                && co_await names_every_table(sth, *committed_name, ks_tables)
                && co_await backed_up_in_every_datacenter(sth, *committed_name)) {
            snap_log.info("Snapshot {} was taken by a backup and is already backed up to every requested location", snapshot_name);
            co_return *committed_name;
        }
        // The location rows are per tag, not per table, so a request for other
        // tables of the tag would report success without backing them up.
        throw std::invalid_argument(fmt::format("Snapshot '{}' is already backed up to every requested location", snapshot_name));
    }

    auto new_locations = dc_locations | std::views::transform([&](auto& p) {
        return db::snapshot_remote_location_entry {
            .snapshot_name = *committed_name,
            .datacenter = p.first,
            .location = p.second,
            .state = db::snapshot_state::being_backed_up,
        };
    }) | std::ranges::to<std::vector<db::snapshot_remote_location_entry>>();

    // We are already on shard 0. Can use all objects fine. Just need to acquire snap locks.
    // Mainly for semantic consistency. Maybe all this should be a raft op.
    co_await snap_ctl.run_snapshot_modify_operation([&]() -> future<> {
        co_await sth.insert_snapshot_remote_locations(new_locations, db::consistency_level::QUORUM, 0); // update status
    });

    auto nodes = co_await sth.get_snapshot_nodes(*committed_name);
    auto nodes_for_location = nodes | std::views::filter([&](auto& n) { return dc_locations.count(n.datacenter); });
    auto& db = snap_ctl.db().local();

    total_progress.total = (std::distance(nodes_for_location.begin(), nodes_for_location.end()) + dc_locations.size() /* manifests */) * ks_tables.size();

    co_await coroutine::parallel_for_each(ks_tables, [&](const std::pair<sstring, sstring>& pair) -> future<>{
        auto [keyspace, table] = pair;
        snap_log.info("Processing {}, {}:{}", snapshot_name, keyspace, table);

        auto& t = db.find_column_family(keyspace, table);
        auto schema = t.schema();
        auto tid = schema->id();

        // The destination of an object-storage table is the table's own location, see
        // check_in_place_backup_destinations(). Its prefix is the unified layout prefix, so the manifest
        // lands at {prefix}/snapshots/{ks}/{cf}/{tag}/manifest.json, which is where restore reads it from.
        const bool remote_table = t.get_storage_options().is_object_storage_type();

        struct dst_data {
            utils::chunked_vector<db::snapshot_sstable_entry> sstables;
            std::unordered_set<std::string> datacenters;
        };

        std::unordered_map<db::snapshot_dc_location, dst_data> dst_mapping;
        // redundant since we don't support per-dc tablets, but why not complicate things
        std::unordered_map<std::string, std::unordered_map<size_t, db::snapshot_tablet_entry>> dc_tablets;
        for (auto& dc : dc_locations | std::views::keys) {
            dc_tablets.emplace(dc, 
                (co_await sth.get_snapshot_tablets(*committed_name, keyspace, table, dc))
                | std::views::transform([](auto& e) {
                    return std::make_pair(e.tablet_id, e);
                })
                | std::ranges::to<std::unordered_map>()
            );
        }

        struct dedup_state {
            locator::host_id owner;
            std::unordered_set<locator::host_id> others;
        };

        std::unordered_map<db::snapshot_dc_location, std::unordered_map<dht::token, dedup_state>> repair_masters;
        std::unordered_map<locator::host_id, std::tuple<size_t, size_t, std::string>> node_sstables_dc;

        for (const db::snapshot_node_entry& node : nodes_for_location) {
            if (auto e = as.abort_requested_exception_ptr(); e) {
                snap_log.warn("Abort {} requested when processing {}, {}:{}", snapshot_name, node.node, keyspace, table);
                std::rethrow_exception(e);
            }
            snap_log.info("Calculating sstable set for {} node {}, {}:{}", snapshot_name, node.node, keyspace, table);

            SCYLLA_ASSERT(state_filter.count(node.datacenter));
            SCYLLA_ASSERT(dc_locations.count(node.datacenter));

            auto& dst = dc_locations.at(node.datacenter);
            auto& repair_master = repair_masters[dst];
            auto sstables = co_await sth.get_snapshot_sstables(*committed_name, keyspace, table, node.datacenter, node.rack);
            auto& tablets = dc_tablets.at(node.datacenter);

            // eliminate all but one of the completed repair set.
            // for each tablet/dc, we include sstables that are either 
            // not repaired, or if they are, if we are the first node
            // to process the tablet.
            sstables = sstables | std::views::filter([&](auto& e) {
                if (e.node != node.node) {
                    return false; // cannot claim sstable not on my node.
                }
                auto& ti = tablets.at(e.tablet_id);

                // SCYLLADB-6079. Ensure we use repair::is_repaired condition
                if (!repair::is_repaired(ti.repaired_at, e.repaired_at)) {
                    return true; // must include
                }
                auto i = repair_master.find(ti.first_token);
                if (i == repair_master.end()) {
                    i = repair_master.emplace(ti.first_token, dedup_state{ .owner = node.node }).first;
                }
                auto include = i->second.owner == node.node;
                if (!include) {
                    snap_log.debug("De-duplicating sstable {} from {}:{} for {}", e.sstable_id, node.datacenter, node.rack, node.node);
                    i->second.others.emplace(node.node);
                }
                return include; // we claimed the token range
            }) | std::ranges::to<utils::chunked_vector<db::snapshot_sstable_entry>>();

            auto& dst_info = dst_mapping[dst];
            auto off = dst_info.sstables.size(), n = sstables.size();
            dst_info.sstables.insert(dst_info.sstables.end(), sstables.begin(), sstables.end());
            dst_info.datacenters.emplace(node.datacenter);

            node_sstables_dc.emplace(node.node, std::make_tuple(off, n, node.datacenter));
        }

        co_await coroutine::parallel_for_each(nodes_for_location, [&](const db::snapshot_node_entry& node) -> future<>{
            if (auto e = as.abort_requested_exception_ptr(); e) {
                // note the point at which we aborted
                snap_log.warn("Abort {} requested when processing {}, {}:{}", snapshot_name, node.node, keyspace, table);
                std::rethrow_exception(e);
            }

            snap_log.info("Processing {} node {}, {}:{}", snapshot_name, node.node, keyspace, table);

            SCYLLA_ASSERT(state_filter.count(node.datacenter));
            SCYLLA_ASSERT(dc_locations.count(node.datacenter));

            auto [off, n, _]= node_sstables_dc.at(node.node);
            auto filter = state_filter.at(node.datacenter);
            auto& dst = dc_locations.at(node.datacenter);
            auto& dst_info = dst_mapping[dst];

            // filter out sstables already backed up
            auto sstables = std::ranges::subrange(dst_info.sstables.begin() + off, dst_info.sstables.begin() + off + n) | std::views::filter([&node, filter](auto& e) { 
                return e.node == node.node && e.state < filter;
            }) | std::ranges::to<utils::chunked_vector<db::snapshot_sstable_entry>>();

            if (sstables.empty()) {
                snap_log.info("All sstables for {} node {}, {}:{} already backed up", snapshot_name, node.node, keyspace, table);
                total_progress.completed += 1;
                co_return;
            }
            if (filter > db::snapshot_state::remote_and_local) {
                // changed location. rewrite states
                for (auto& sst : sstables) {
                    sst.state = db::snapshot_state::local;
                }
                co_await sth.insert_snapshot_sstables(*committed_name, keyspace, table, node.datacenter, node.rack, sstables, db::consistency_level::QUORUM, 0);
            }

            // we don't really need/use this atm, but...
            auto first_token = std::accumulate(sstables.begin(), sstables.end(), dht::token::maximum(), [](dht::token t1, const db::snapshot_sstable_entry& e) {
                return std::min(t1, e.first_token);
            });
            auto last_token = std::accumulate(sstables.begin(), sstables.end(), dht::token::minimum(), [](dht::token t1, const db::snapshot_sstable_entry& e) {
                return std::max(t1, e.last_token);
            });

            auto sstable_ids = sstables | std::views::transform([](auto& e) { return e.sstable_id; }) | std::ranges::to<utils::chunked_vector<sstables::sstable_id>>();

            snap_log.info("Requesting backup of {}: {}", node.node, sstable_ids);

            try {
                // For an object-storage table dst.prefix already names the
                // data location
                auto prefix = remote_table ? dst.prefix : db::snapshot::sstables_location(dst.prefix);
                co_await ser::snapshot_backup_rpc_verbs::send_backup_snapshot_sstables(&snap_ctl.ms(), node.node, tid, *committed_name, dst.endpoint, dst.bucket, prefix, first_token, last_token, std::move(sstable_ids), remove_on_uploaded);
                total_progress.completed += 1;
            } catch (...) {
                snap_log.error("Exception requesting backup of {}:{} from {}", snapshot_name, sstable_ids, node.node);
                throw; // fail the whole process already
            }
        });

        snap_log.info("Generate manifests for {} {}:{}", snapshot_name, keyspace, table);

        auto tables = co_await sth.get_snapshot_tables(*committed_name, keyspace, table);

        auto& manager = db.get_sstables_manager(*schema);

        // Now generate a manifest
        co_await coroutine::parallel_for_each(dst_mapping, [&](const auto& pair) -> future<> {
            auto& [dst, info] = pair;
            auto& repair_master = repair_masters[dst];

            snap_log.info("Generate manifest for {} {}:{} ({})", snapshot_name, keyspace, table, dst);

            // Note: atm, tablet mapping is same across all dcs. If this changes, we need to get this per dc,
            // each of which can shared dest with others. Thus we also need to change manifest grammar to allow
            // tablet info per dc.
            // Only the nodes of a dc record its tablets, so read them from a dc this destination has nodes in.
            auto tablets = co_await sth.get_snapshot_tablets(*committed_name, keyspace, table, *info.datacenters.begin());

            manifest_json manifest;

            manifest_json::info minfo;
            minfo.version = "1.0";
            minfo.scope = "dc";
            manifest.manifest = std::move(minfo);

            manifest_json::snapshot_info snapshot_info;
            snapshot_info.name = snapshot_name;
            snapshot_info.created_at = decltype(snapshot->created_at)::clock::to_time_t(snapshot->created_at);
            snapshot_info.expires_at = decltype(snapshot->expires_at)::clock::to_time_t(snapshot->expires_at);
            manifest.snapshot = std::move(snapshot_info);

            manifest_json::table_info table_info;
            table_info.keyspace_name = keyspace;
            table_info.table_name = table;
            table_info.table_id = tid.to_sstring();
            table_info.tablets_type = tables.empty() ? "none" : tables.front().tablet_layout;
            table_info.tablet_count = tablets.size();
            manifest.table = std::move(table_info);

            for (auto& t : tablets) {
                manifest.tablets.push(t);
            }

            for (auto& s : info.sstables) {
                manifest_json::sstable_info sst(s);
                auto& tablet_map = dc_tablets.at(std::get<2>(node_sstables_dc.at(s.node)));
                auto& ti = tablet_map.at(s.tablet_id);
                // was this a de-duplicated sstable? If so, with mark additional nodes
                if (repair::is_repaired(ti.repaired_at, s.repaired_at)) {
                    auto i = repair_master.find(ti.first_token);
                    if (i != repair_master.end()) {
                        for (auto& n : i->second.others) {
                            snap_log.debug("Adding additional (deduplicated) node  {} for sstable {}", n, s.sstable_id);
                            sst.additional_nodes.push(n.to_sstring());
                        }
                    }
                }
                manifest.sstables.push(sst);
            }
            for (auto& n : nodes_for_location) {
                if (info.datacenters.contains(n.datacenter)) {
                    manifest.nodes.push(n);
                }
            }

            auto client = manager.get_endpoint_client(dst.endpoint);
            auto prefix = db::snapshot::snapshot_meta_location(dst.prefix, t, snapshot_name);
            output_stream<char> out(client->make_upload_sink(sstables::object_name(dst.bucket, prefix, "manifest.json"), sstables::object_storage_attributes{}, &as));
            auto streamer = json::stream_object(std::move(manifest));
            co_await streamer(std::move(out));
            total_progress.completed += 1;
        });

    });

    for (auto& loc : new_locations) {
        loc.state = remove_on_uploaded ? db::snapshot_state::remote : db::snapshot_state::remote_and_local;
    }

    // The location rows below are per tag and datacenter, not per table, so no later backup to
    // these locations uploads the tables this one did not: a snapshot a backup took is the
    // user's from now on. Before the rows, so that a crash in between leaves the snapshot to
    // the user, never to the clear.
    if (!co_await names_every_table(sth, *committed_name, ks_tables)) {
        if (const auto attempt = co_await attempt_taken_by_backup(sth, snapshot_name, *committed_name)) {
            snap_log.warn("Backup of '{}' does not back up every table of the snapshot a backup took, the snapshot stays,"
                    " clear it with `nodetool cluster clearsnapshot -t {}`", snapshot_name, snapshot_name);
            co_await sth.delete_snapshot_attempt_taken_by_backup(snapshot_name, *attempt);
        }
    }

    // See above.
    co_await snap_ctl.run_snapshot_modify_operation([&]() -> future<> {
        co_await sth.insert_snapshot_remote_locations(new_locations, db::consistency_level::QUORUM, 0); // update status
    });
    co_return *committed_name;
}

// The only destination of a backup we currently support is the table's own location, so this function checks against that.
static void check_in_place_backup_destinations(replica::database& db, const std::unordered_multimap<sstring, sstring>& ks_tables,
        const std::unordered_map<sstring, db::snapshot_dc_location>& locations) {
    for (const auto& [ks, cf] : ks_tables) {
        const auto& storage = db.find_column_family(ks, cf).get_storage_options();
        const auto* os = std::get_if<data_dictionary::storage_options::object_storage>(&storage.value);
        // local table
        if (!os) {
            continue;
        }
        const db::snapshot_dc_location own {
            .endpoint = os->endpoint,
            .bucket = os->bucket,
            .prefix = std::string(sstables::object_storage_prefix(*os)),
        };
        for (const auto& [dc, requested] : locations) {
            if (requested != own) {
                throw std::invalid_argument(fmt::format("Table {}.{} is on object storage and is backed up in place at {}:{}/{}, "
                        "the destination requested for datacenter {} ({}:{}/{}) must match it",
                        ks, cf, own.endpoint, own.bucket, own.prefix, dc, requested.endpoint, requested.bucket, requested.prefix));
            }
        }
    }
}

// The backup that clears the snapshot a backup took. Its task does not block the clear, and the
// clear runs only while committed_name is still the committed attempt and taken by a backup.
struct backup_clear {
    tasks::task_id task;
    sstring committed_name;
};

static future<> do_cluster_clear_snapshot(db::snapshot_ctl& snap_ctl, const tasks::task_manager::module& module, const std::string& tag,
        tasks::task_manager::task::progress& total_progress, abort_source& as, std::optional<backup_clear> backup = std::nullopt);

static future<> do_cluster_backup(db::snapshot_ctl& snap_ctl, const tasks::task_manager::module& module, tasks::task_id self,
        const std::string& snapshot_name, const std::unordered_multimap<sstring, sstring>& ks_tables, const std::set<std::pair<sstring, sstring>>& named_tables,
        std::unordered_map<sstring, db::snapshot_dc_location>& dc_locations, bool remove_on_uploaded, tasks::task_manager::task::progress& total_progress,
        abort_source& as) {
    const auto backed_up = co_await back_up_cluster_snapshot(snap_ctl, snapshot_name, ks_tables, named_tables, dc_locations, remove_on_uploaded, total_progress, as);
    if (!backed_up) {
        co_return;
    }
    // A backup took the snapshot, this one or a failed one before it, so nobody else owns it: clear it.
    // The flag is read again here, so a snapshot the user retook under the tag meanwhile stays.
    db::snapshot_table_helper sth(snap_ctl.qp().local());
    // Not flagged any more if this backup did not back up every table, see back_up_cluster_snapshot().
    if (!co_await attempt_taken_by_backup(sth, snapshot_name, *backed_up)) {
        co_return;
    }
    // A backup of the remaining datacenters clears it.
    if (!co_await backed_up_in_every_datacenter(sth, *backed_up)) {
        snap_log.info("Backup of '{}' leaves the snapshot a backup took to the backup of its other datacenters", snapshot_name);
        co_return;
    }
    // Nodes that do not know the clear cannot remove their snapshot directories.
    if (!snap_ctl.sp().local().features().cluster_clear_snapshot) {
        snap_log.info("Backup of '{}' leaves the snapshot a backup took: not every node supports the cluster clear yet", snapshot_name);
        co_return;
    }
    // Leaves a backup that uploaded everything and did not clear, for a retry to clear.
    if (utils::get_local_injector().enter("cluster_backup_skip_clear")) {
        snap_log.info("Backup of '{}' skips the clear of the snapshot a backup took: injected", snapshot_name);
        co_return;
    }
    // The backup is done by now, so a failed clear leaves the snapshot for the user to clear
    // and does not fail the backup.
    if (as.abort_requested()) {
        snap_log.warn("Backup of '{}' was aborted after it finished, the snapshot it took stays, clear it with `nodetool cluster clearsnapshot -t {}`",
                snapshot_name, snapshot_name);
        co_return;
    }
    try {
        // Not the task's abort source: the backup is done, and an abort after the clear
        // uncommitted the tag would leave it half cleared, with no committed attempt.
        // An abort during the clear still fails the task once the clear is done.
        abort_source clear_as;
        tasks::task_manager::task::progress clear_progress;
        co_await do_cluster_clear_snapshot(snap_ctl, module, snapshot_name, clear_progress, clear_as, backup_clear{self, *backed_up});
    } catch (...) {
        snap_log.warn("Backup of '{}' could not clear the snapshot it took, clear it with `nodetool cluster clearsnapshot -t {}`: {}",
                snapshot_name, snapshot_name, std::current_exception());
    }
}

future<tasks::task_id> 
db::snapshot::start_global_backup(db::snapshot_ctl& ctl, tasks::task_manager::module_ptr tm, std::string snapshot_name, std::unordered_multimap<sstring, sstring> ks_tables, std::set<std::pair<sstring, sstring>> named_tables, std::unordered_map<sstring, snapshot_dc_location> locations, bool move_files) {
    if (ks_tables.empty()) {
        throw std::invalid_argument("No tables provided for backup");
    }
    check_in_place_backup_destinations(ctl.db().local(), ks_tables, locations);
    auto progress = make_lw_shared<tasks::task_manager::task::progress>();
    tasks::task_manager::task_builder task_builder{tm, cluster_backup_task_type};
    task_builder.set_scope("datacenter")
                .set_keyspace(ks_tables.begin()->first)
                .set_table(ks_tables.begin()->second)
                .set_entity(snapshot_name)
                .set_is_abortable(tasks::is_abortable::yes)
                .set_is_internal(tasks::is_internal::no)
                .set_is_user_task(tasks::is_user_task::yes)
                .set_progress_fn([progress] (const tasks::task_manager::task::impl&) {
                    return make_ready_future<tasks::task_manager::task::progress>(*progress);
                });
    auto task = co_await std::move(task_builder).build([&ctl, tm = std::move(tm), snapshot_name = std::move(snapshot_name), ks_tables = std::move(ks_tables), named_tables = std::move(named_tables), locations = std::move(locations), move_files, progress] (tasks::task_manager::task::impl& self) mutable {
        // this is mainly to prevent a drain from stopping us while we are running.
        // however, it will not prevent the nodes doing actual sending from being
        // unalived, but...
        return ctl.run_snapshot_gate_operation([&ctl, &tm, &snapshot_name, &ks_tables, &named_tables, &locations, move_files, progress, &self] {
            return do_cluster_backup(ctl, *tm, self.id(), snapshot_name, ks_tables, named_tables, locations, move_files, *progress, self.get_abort_source());
        });
    });
    co_return task->id();
}

namespace {

// State required by the clear snapshot task to operate.
struct clear_snapshot_state {
    // The catalog rows of one attempt of the tag, written under "{tag}/{attempt}".
    struct catalog_name {
        sstring name;
        utils::UUID attempt;
        bool committed;
        bool taken_by_backup;
        utils::chunked_vector<std::pair<sstring, sstring>> tables;
    };
    std::optional<db::snapshot_entry> marker;
    std::vector<catalog_name> names;

    bool empty() const {
        return !marker && names.empty();
    }
};

}

static future<clear_snapshot_state> read_clear_snapshot_state(db::snapshot_table_helper& sth, const std::string& tag) {
    clear_snapshot_state state;
    state.marker = co_await sth.get_snapshot(tag);
    for (const auto& a : co_await sth.get_snapshot_attempts(tag)) {
        auto name = db::make_snapshot_attempt_name(tag, a.attempt);
        auto tables = co_await sth.get_snapshot_schema_rows_for_cleanup(name);
        state.names.push_back({std::move(name), a.attempt, a.committed, a.taken_by_backup, std::move(tables)});
    }
    co_return state;
}

// Throws std::invalid_argument when the clear must not run. The task of a backup
// that clears the snapshot a backup took does not block the clear.
static void check_clear_snapshot_preconditions(const tasks::task_manager::module& module,
        const clear_snapshot_state& state, const std::string& tag, std::optional<tasks::task_id> backup_task = std::nullopt) {
    if (state.empty()) {
        throw std::invalid_argument(fmt::format("No snapshot named '{}' in the snapshot catalog", tag));
    }
    // Don't allow a clear operation whilst the backup is still ongoing.
    // FIXME: this check will go away once we move clear to be a topology operation (SCYLLADB-7150),
    // also when backup becomes one (SCYLLADB-3428)
    for (const auto& [id, task] : module.get_local_tasks()) {
        const auto& status = task->get_status();
        if (task->type() == cluster_backup_task_type && status.entity == tag && id != backup_task
                && (status.state == tasks::task_manager::task_state::created || status.state == tasks::task_manager::task_state::running)) {
            throw std::invalid_argument(fmt::format("Snapshot '{}' is being backed up by task {}", tag, id));
        }
    }
}

// Throws std::invalid_argument while a snapshot of the tag is being taken. Its attempt
// has rows and no marker yet, so in the catalog it looks like the residue of a failed one.
// FIXME: this check will go away once we move clear to be a topology operation (SCYLLADB-7150)
static future<> check_snapshot_not_in_progress(db::snapshot_ctl& snap_ctl, const std::string& tag) {
    if (co_await snap_ctl.sp().local().snapshot_in_progress(sstring(tag))) {
        throw std::invalid_argument(fmt::format("Snapshot '{}' is being taken", tag));
    }
}

static future<> do_cluster_clear_snapshot(db::snapshot_ctl& snap_ctl, const tasks::task_manager::module& module, const std::string& tag,
        tasks::task_manager::task::progress& total_progress, abort_source& as, std::optional<backup_clear> backup) {
    using namespace db::snapshot;

    snap_log.info("Begin clearing snapshot '{}'", tag);

    db::snapshot_table_helper sth(snap_ctl.qp().local());

    co_await check_snapshot_not_in_progress(snap_ctl, tag);
    auto state = co_await read_clear_snapshot_state(sth, tag);
    check_clear_snapshot_preconditions(module, state, tag, backup ? std::optional(backup->task) : std::nullopt);
    if (backup) {
        // The tag may have been cleared and taken again since the backup read it.
        const auto committed = std::ranges::find_if(state.names, &clear_snapshot_state::catalog_name::committed);
        if (committed == state.names.end() || committed->name != backup->committed_name || !committed->taken_by_backup) {
            snap_log.info("Snapshot '{}' is no longer the one a backup took, the backup does not clear it", tag);
            co_return;
        }
    }
    if (state.marker && state.names.empty()) {
        // A version without snapshot attempts wrote the catalog rows under the plain tag, with a TTL.
        snap_log.info("Snapshot '{}' has a marker and no attempts: removing its directories and its marker."
                " If an older version took it, the rest of its catalog rows are left to expire", tag);
    }

    auto& db = snap_ctl.db().local();
    auto& stm = snap_ctl.sp().local().shared_token_metadata();

    // Uncommit the tag, remove the snapshot directories, then delete the snapshot itself: for each
    // attempt name delete the snapshot attempt (catalog rows, refs, components
    // if last ref), then delete the commit row from snapshots table.
    total_progress.total = 2 + state.names.size() + 1;

    // Uncommit the tag, blocks backups from being taken
    // FIXME: not necessary once backup and clearsnapshot become topology operations (SCYLLADB-3428, SCYLLADB-7150)
    for (const auto& n : state.names) {
        if (n.committed) {
            co_await sth.insert_snapshot_attempt(tag, n.attempt, db::snapshot_attempt_committed::no);
        }
    }
    total_progress.completed += 1;

    // Clean up the snapshot directories of the tag on every member of the cluster.
    // The catalog does not name every node that has them: a node can fail after it
    // created its directories and before it wrote its nodes row.
    {
        std::vector<locator::host_id> hosts;
        stm.get()->get_topology().for_each_node([&] (const locator::node& node) {
            if (!node.is_member()) {
                return;
            }
            if (node.is_excluded()) {
                snap_log.warn("Snapshot '{}': node {} is excluded, its snapshot directories cannot be removed", tag, node.host_id());
                return;
            }
            hosts.push_back(node.host_id());
        });
        as.check();
        co_await coroutine::parallel_for_each(hosts, [&] (locator::host_id host) -> future<> {
            snap_log.info("Snapshot '{}': removing the snapshot directories on {}", tag, host);
            co_await ser::snapshot_backup_rpc_verbs::send_clear_snapshot_directory(&snap_ctl.ms(), host, as, sstring(tag));
        });
    }
    total_progress.completed += 1;

    // Clean up the references and rows of every attempt through the
    // collector function, then its schema rows and its attempt row.
    for (const auto& n : state.names) {
        as.check();

        utils::get_local_injector().inject("cluster_clear_snapshot_collect", [] {
            throw std::runtime_error("cluster_clear_snapshot_collect: injected error");
        });
        const auto datacenters = stm.get()->get_topology().get_datacenters();
        co_await collect_snapshot_residue(db, datacenters, n.name, n.tables, sth);
        co_await sth.delete_snapshot_schema_rows(n.name, api::new_timestamp());
        co_await sth.delete_snapshot_attempt(tag, n.attempt);
        total_progress.completed += 1;
    }

    // Delete the snapshots row marker last
    co_await sth.delete_snapshot_entry(tag);
    total_progress.completed += 1;
    snap_log.info("Cleared snapshot '{}'", tag);
}

future<tasks::task_id>
db::snapshot::start_cluster_clear_snapshot(db::snapshot_ctl& ctl, tasks::task_manager::module_ptr tm, std::string snapshot_name) {
    {
        db::snapshot_table_helper sth(ctl.qp().local());
        co_await check_snapshot_not_in_progress(ctl, snapshot_name);
        auto state = co_await read_clear_snapshot_state(sth, snapshot_name);
        check_clear_snapshot_preconditions(*tm, state, snapshot_name);
    }
    auto progress = make_lw_shared<tasks::task_manager::task::progress>();
    tasks::task_manager::task_builder task_builder{tm, cluster_clear_snapshot_task_type};
    task_builder.set_scope("cluster")
                .set_entity(snapshot_name)
                .set_is_abortable(tasks::is_abortable::yes)
                .set_is_internal(tasks::is_internal::no)
                .set_is_user_task(tasks::is_user_task::yes)
                .set_progress_fn([progress] (const tasks::task_manager::task::impl&) {
                    return make_ready_future<tasks::task_manager::task::progress>(*progress);
                });
    auto task = co_await std::move(task_builder).build(
            [&ctl, tm = std::move(tm), snapshot_name = std::move(snapshot_name), progress] (tasks::task_manager::task::impl& self) mutable {
        return ctl.run_snapshot_gate_operation([&ctl, &tm, &snapshot_name, progress, &as = self.get_abort_source()] {
            return do_cluster_clear_snapshot(ctl, *tm, snapshot_name, *progress, as);
        });
    });
    co_return task->id();
}

// Marks an sstable as backedup in the snapshot_sstables catalog table.
static future<> mark_sstable_backed_up(db::snapshot_ctl& snap, const std::string& tag, const sstring& ksname, const sstring& cfname,
        const locator::endpoint_dc_rack& local, db::snapshot_sstable_entry& e, bool use_move) {
    db::snapshot_table_helper sth(snap.qp().local());
    e.state = use_move ? db::snapshot_state::remote : db::snapshot_state::remote_and_local;
    // Spell out the single-element array instead of passing a braced list,
    // which would be ambiguous between the two insert_snapshot_sstables()
    // overloads.
    std::array entry{e};
    co_await sth.insert_snapshot_sstables(tag, ksname, cfname, local.dc, local.rack, entry, db::consistency_level::QUORUM, 0);
}

future<>
db::snapshot::backup_sstables(db::snapshot_ctl& snap, table_id table_id, std::string tag, snapshot_dc_location location, dht::token first_token, dht::token last_token, utils::chunked_vector<sstables::sstable_id> sstable_ids, bool use_move) {
    snap_log.info("Got backup request for snapshot {}, table {}, sstables {} ({}:{}) -> {}", tag, table_id, sstable_ids, first_token, last_token, location);

    auto& db = snap.db().local();
    // This is not super efficient. We need to match files on disk, but we do want to use 
    // "proper" ids like sstable_id for designating tables to backup. We could open files
    // on scan to match ID:s, but it might be easier/faster to just re-use the meta table
    auto& cf = db.find_column_family(table_id);
    auto local = snap.sp().local().shared_token_metadata().get()->get_topology().get_location();
    auto ksname = cf.schema()->ks_name();
    auto cfname = cf.schema()->cf_name();
    db::snapshot_table_helper sth(snap.qp().local());
    // The rows are written at QUORUM, so a read at ONE can miss a row, and then its SSTable.
    auto sstables = co_await sth.get_snapshot_sstables(tag, ksname, cfname 
        , local.dc
        , local.rack
        , db::consistency_level::QUORUM
        , first_token
        , last_token
    );
    // Tests make the read miss the SSTables of the request.
    utils::get_local_injector().inject("cluster_backup_sstables_not_found", [&] {
        sstables.clear();
    });
    std::sort(sstable_ids.begin(), sstable_ids.end());
    std::ranges::sort(sstables, {}, &db::snapshot_sstable_entry::sstable_id);
    auto i = sstable_ids.begin(); 
    auto j = std::remove_if(sstables.begin(), sstables.end(), [&](const db::snapshot_sstable_entry& e) {
        while (i != sstable_ids.end() && e.sstable_id > *i) {
            ++i;
        }
        if (i == sstable_ids.end()) {
            return true;
        }
        if (e.sstable_id < *i) {
            return true;
        }
        return false;
    });
    sstables.erase(j, sstables.end());
    // The upload marks the SSTables that it finds. An SSTable of the request that the read does
    // not find would stay unmarked, and the backup would complete without it.
    if (sstables.size() < sstable_ids.size()) {
        throw std::runtime_error(fmt::format("Backup of snapshot {}: the snapshot catalog has {} of the {} requested SSTables",
                tag, sstables.size(), sstable_ids.size()));
    }

    snap_log.debug("Found {} sstables not yet backed up", sstables.size());

    auto global_table = co_await get_table_on_all_shards(snap.db(), ksname, cfname);
    auto& storage_options = global_table->get_storage_options();
    if (storage_options.is_object_storage_type()) {
        const auto& os = std::get<data_dictionary::storage_options::object_storage>(storage_options.value);
        auto client = snap.sstm().container().local().get_endpoint_client(os.endpoint);
        const auto table_prefix = sstables::object_storage_prefix(os);
        const sstring backup_id(db::snapshot_user_tag(tag));
        co_await seastar::max_concurrent_for_each(sstables, 16, [&] (db::snapshot_sstable_entry& e) -> future<> {
            auto desc = sstables::parse_path(std::filesystem::path(std::string_view(e.toc_name)), ksname, cfname);
            if (!desc) {
                throw std::runtime_error(fmt::format("Could not parse sstable generation for {}: {}", e.sstable_id, desc.error()));
            }
            auto ref_name = sstables::object_name(os.bucket, table_prefix, e.sstable_id,
                    sstables::object_storage_backup_ref_name(backup_id, desc->generation));
            co_await client->put_object(std::move(ref_name), memory_data_sink_buffers{}, sstables::object_storage_attributes{});
            // The snapshot can be cleared before this backup reference is created, and the
            // clear can then delete the components. The clear deletes the snapshot reference
            // before it looks for other references, so if the snapshot reference still exists,
            // the clear sees the backup reference and keeps the components.
            auto snapshot_ref = sstables::object_name(os.bucket, table_prefix, e.sstable_id,
                    sstables::object_storage_snapshot_ref_name(tag, desc->generation));
            if (!co_await client->object_exists(std::move(snapshot_ref))) {
                throw std::runtime_error(fmt::format("Cannot back up sstable_id={}: snapshot {} does not hold its components", e.sstable_id, backup_id));
            }
            snap_log.debug("Marking {} as backed up in place", e.sstable_id);
            // the state change doesnt say anything meaningful for remote tables
            // we're just emulation the state change for consistency with local backups, but
            // there is nothing functional about it really.
            co_await mark_sstable_backed_up(snap, tag, ksname, cfname, local, e, use_move);
            utils::get_local_injector().inject("cluster_backup_object_storage_flip", [] {
                throw std::runtime_error("cluster_backup_object_storage_flip: injected error");
            });
        });
        co_return;
    }

    auto& local_storage_options = std::get<data_dictionary::storage_options::local>(storage_options.value);
    // `tag` names the catalog rows, "{tag}/{attempt}" for a cluster snapshot.
    // The snapshot directory and the uploaded references use the user tag for local tables.
    const sstring user_tag(db::snapshot_user_tag(tag));
    auto dir = (local_storage_options.dir / sstables::snapshots_dir / std::string_view(user_tag));

    struct gen_info {
        db::snapshot_sstable_entry& sstable;
        std::vector<std::string> filenames;
    };

    size_t num_components = 0;
    auto base_names = sstables | std::views::transform([&](auto& ss) {
        auto& toc_name = ss.toc_name;
        auto i = toc_name.find_last_of('-');
        return std::make_pair(std::string_view(toc_name).substr(0, i), gen_info{ ss });
    }) | std::ranges::to<std::unordered_map>();

    {
        auto directory = co_await io_check(open_directory, dir.native());
        auto snapshot_dir_lister = directory_lister(directory
            , dir
            , lister::dir_entry_types::of<directory_entry_type::regular>()
            , [&](const fs::path& path, const directory_entry& e) {
                if (auto i = e.name.find_last_of('-'); i != sstring::npos) {
                    std::string_view tmp(e.name.data(), i);
                    if (auto j = base_names.find(tmp); j != base_names.end()) {
                        j->second.filenames.emplace_back(e.name);
                        ++num_components;
                        return true;
                    }
                }
                return false;
            });

        while (co_await snapshot_dir_lister.get()) {
            // just iterate through
        }
        co_await snapshot_dir_lister.close();
    }

    // A requested SSTable without files in the snapshot, for example after a concurrent clear of the
    // snapshot, would stay unmarked, and the backup would complete without it.
    if (auto i = std::ranges::find_if(base_names, [] (const auto& p) { return p.second.filenames.empty(); }); i != base_names.end()) {
        throw std::runtime_error(fmt::format("Backup of snapshot {}: SSTable {} has no files in {}",
                tag, i->second.sstable.sstable_id, dir.native()));
    }

    snap_log.debug("backup_sstables: found {} SSTables consisting of {} component files", base_names.size(), num_components);

    auto chunks = base_names 
            | std::views::chunk(size_t(std::ceil(double(base_names.size())/this_smp_shard_count())))
            | std::ranges::to<std::vector>()
            ;
    co_await snap.db().invoke_on_all([&](auto& db) -> future<> {
        if (this_shard_id() >= chunks.size()) {
            co_return;
        }
        std::exception_ptr p;

        auto chunk = chunks[this_shard_id()];
        auto client = snap.sstm().container().local().get_endpoint_client(location.endpoint);
        auto& t = db.find_column_family(table_id);
        auto& manager = db.get_sstables_manager(*t.schema());

        co_await coroutine::parallel_for_each(chunk | std::views::values, [&](const gen_info& info) -> future<>{
            auto& id = info.sstable.sstable_id;
            auto table_prefix = fmt::format("{}/{}", location.prefix, id);

            auto gen_info = sstables::parse_path(std::filesystem::path(info.sstable.toc_name), ksname, cfname);
            if (!gen_info) {
                throw std::runtime_error(fmt::format("Could not parse sstable generation for {}", id));
            }

            auto gen = (*gen_info).generation;
            auto ref_name = sstables::object_name(location.bucket, table_prefix, sstables::object_storage_backup_ref_name(user_tag, gen));
            co_await client->put_object(ref_name, memory_data_sink_buffers{}, sstables::object_storage_attributes{}); // any exception here can just propagate

            bool any_failed = false;
            co_await coroutine::parallel_for_each(info.filenames, [&](std::string_view name) -> future<> {
                auto units = co_await manager.dir_semaphore().get_units(1);

                // Pre-upload break point. For testing abort in actual s3 client usage.
                co_await utils::get_local_injector().inject("backup_task_pre_upload", utils::wait_for_message(std::chrono::minutes(2)));

                auto component_name = dir / name;
                auto destination = sstables::object_name(location.bucket, table_prefix, name);

                snap_log.trace("Upload {} to {}", component_name.native(), destination);

                bool error = false;

                try {
                    auto exists = co_await client->object_exists(destination);

                    if (exists) {
                        snap_log.trace("Object {} already exists. Skipping...", destination);
                    } else {
                        utils::upload_progress dummy;
                        co_await client->upload_file(component_name, std::move(destination), dummy);
                    }
                } catch (...) {
                    error = true; // we might have written parts
                    snap_log.error("Error uploading {}: {:t}", component_name.native(), std::current_exception());
                    if (!p) {
                        p = std::current_exception();
                    }
                }
                if (error) {
                    any_failed = true;
                    co_return;
                }
                co_await utils::get_local_injector().inject("backup_task_pause", utils::wait_for_message(std::chrono::minutes(2)));
            });

            if (any_failed) {
                try {
                    co_await client->delete_object(ref_name);
                } catch (...) {
                    // nothing to do here...
                }
                co_return; // don't update status.
            }

            // The mark records the upload in the snapshot catalog. Thus a failed mark fails the backup,
            // and the files stay until the mark: a backup that runs again finds the files, skips their
            // upload, and marks the SSTable.
            try {
                snap_log.info("Marking {} as uploaded", id);
                utils::get_local_injector().inject("cluster_backup_mark_failure", [] {
                    throw std::runtime_error("cluster_backup_mark_failure: injected error");
                });
                co_await mark_sstable_backed_up(snap, tag, ksname, cfname, local, info.sstable, use_move);
            } catch (...) {
                snap_log.error("Error marking {} as uploaded: {:t}", id, std::current_exception());
                if (!p) {
                    p = std::current_exception();
                }
                co_return;
            }
            if (use_move) {
                co_await manager.dir_semaphore().parallel_for_each(info.filenames, [&] (std::string_view name) -> future<> {
                    auto path = (dir / name).native();
                    try {
                        co_await remove_file(path);
                    } catch (...) {
                        snap_log.warn("Failed to remove {}: {:t}", path, std::current_exception());
                    }
                });
            }
        });

        if (p) {
            co_await coroutine::return_exception_ptr(std::move(p));
        }
    });
}

// The bound restore uses for reading manifests (sstables_loader.cc), applied to locations and, within each, to prefixes.
static constexpr size_t max_concurrent_listings = 16;

static future<std::vector<sstables::object_name>> 
list_manifests(sstables::object_storage_client& client, const std::string& snapshot_name, const std::unordered_multimap<sstring, sstring>& ks_tables, const db::snapshot_dc_location& loc, abort_source* as) {
    std::vector<sstables::object_name> result;

    std::vector<std::string> prefixes;
    {
        auto prefix = ::snapshot_meta_location(loc.prefix);

        for (auto& [ks, cf] : ks_tables) {
            // A table of a keyspace that is listed whole is found under the keyspace's prefix.
            auto r = ks_tables.equal_range(ks);
            if (!cf.empty() && std::any_of(r.first, r.second, [] (auto& p) { return p.second.empty(); })) {
                continue;
            }
            // note: object_name adds slashes, so ensure prefix does not end with one
            if (cf.empty()) {
                prefixes.emplace_back(fmt::format("{}/{}", prefix, ks));
            } else {
                // ok if snapshot name is empty here
                prefixes.emplace_back(fmt::format("{}/{}/{}{}{}", prefix, ks, cf, snapshot_name.empty() ? "" : "/", snapshot_name));
            }
        }
        if (ks_tables.empty()) {
            prefixes.emplace_back(prefix);
        }
        std::ranges::sort(prefixes);
        prefixes.erase(std::ranges::unique(prefixes).begin(), prefixes.end());
    }

    // The key is <prefix>/snapshots/<ks>/<cf>/<snapshot>/manifest.json, so a snapshot filter needs no download.
    auto manifest_suffix = snapshot_name.empty() ? std::string("/manifest.json") : fmt::format("/{}/manifest.json", snapshot_name);

    co_await max_concurrent_for_each(prefixes, max_concurrent_listings, [&](this auto, const std::string& prefix) -> future<> {
        // make sure we don't include partial matches -> add /
        auto l = client.make_object_lister(loc.bucket, prefix + "/", [&](const fs::path& path, const directory_entry& entry) {
            return fmt::format("{}/{}", prefix, entry.name).ends_with(manifest_suffix);
        });

        co_await with_closeable(std::move(l), [&] (this auto, abstract_lister& lister) -> future<> {
            while (auto entry = co_await lister.get()) {
                std::string_view ename = entry->name;
                while (!ename.empty() && ename.starts_with("/")) {
                    ename.remove_prefix(1);
                }
                result.emplace_back(loc.bucket, prefix, ename);
            }
        });
    });

    snap_log.debug("Found manifests {}.", result);

    co_return result;
}

using manifest_func = std::function<future<>(const rjson::value&, const sstables::object_name&, std::string, std::string, std::string)>;

static future<> process_manifests(sstables::object_storage_client& client, std::span<const sstables::object_name> manifests, const std::string& snapshot_name, const std::unordered_multimap<sstring, sstring>& ks_tables, manifest_func f, abort_source* as) {
    // while we can do this in parallel for list, remove should be serialized
    for (auto& manifest : manifests) {
        co_await seastar::with_closeable(input_stream<char>(client.make_download_source(manifest, as)), [&] (this auto, input_stream<char>& is) -> future<> {
            rjson::chunked_content content = co_await rjson::read_entire_stream(is);
            rjson::value parsed;
            std::string name, ks, cf;
            try {
                // A manifest lists every sstable of the table, so parse it where it can yield.
                parsed = co_await seastar::async([content = std::move(content)] () mutable {
                    return rjson::parse_yieldable(std::move(content));
                });
                auto& snapshot_obj = rjson::get(parsed, "snapshot");
                auto& table_obj = rjson::get(parsed, "table");
                name = rjson::get<std::string>(snapshot_obj, "name");
                ks = rjson::get<std::string>(table_obj, "keyspace_name");
                cf = rjson::get<std::string>(table_obj, "table_name");
            } catch (...) {
                throw std::runtime_error(fmt::format("Malformed manifest {}: {}", manifest, std::current_exception()));
            }

            if (!snapshot_name.empty() && snapshot_name != name) {
                co_return; // not our snap
            }


            if (!ks_tables.empty()) {
                auto r = ks_tables.equal_range(ks);
                if (!std::any_of(r.first, r.second, [&](auto& p) { return p.second == cf || p.second.empty(); })) {
                    co_return;
                }
            }

            snap_log.debug("Processing {}", name);
            co_await f(parsed, manifest, name, ks, cf);
        });
    }
}

static auto ensure_array(const rjson::value& v, std::string_view elem) {
    if (auto arr = rjson::find(v, elem)) {
        if (!arr->IsArray()) {
            throw std::invalid_argument(fmt::format("Malformed manifest, '{}' is not array", elem));
        }
        return arr->GetArray();
    }
    throw std::out_of_range(fmt::format("Malformed manifest, no '{}' array", elem));
};

future<std::vector<db::snapshot::backup_location_info>>
db::snapshot::list_backups(sstables::storage_manager& sstm, std::string snapshot_name, std::unordered_multimap<sstring, sstring> ks_tables, std::vector<snapshot_dc_location> locations, abort_source* as) {
    std::vector<backup_location_info> result;

    co_await max_concurrent_for_each(locations, max_concurrent_listings, [&](this auto, const snapshot_dc_location& loc) -> future<> {
        auto client = sstm.get_endpoint_client(loc.endpoint);
        auto manifests = co_await list_manifests(*client, snapshot_name, ks_tables, loc, as);

        backup_location_info blinfo = {
            .location = loc
        };

        co_await process_manifests(*client, manifests, snapshot_name, ks_tables, [&](this auto, const rjson::value& parsed, const sstables::object_name& manifest, const std::string& name, const std::string& ks, const std::string& cf) -> future<> {
            backup_manifest_info minfo = {
                .size = 0,
                .num_sstables = 0,
                .num_nodes = 0,
            };

            try {
                auto& table_obj = rjson::get(parsed, "table");

                minfo.table_info.snapshot_name = name;
                minfo.table_info.keyspace_name = ks;
                minfo.table_info.table_name = cf;
                minfo.table_info.table_id = table_id(utils::UUID{std::string_view(rjson::get<std::string>(table_obj, "table_id"))});
                minfo.table_info.tablet_layout = rjson::get<std::string>(table_obj, "tablets_type");
                // TODO: type and schema not recorded atm. Do we need?
                minfo.table_info.type = snapshot_table_type::cql_table;

                auto nodes = ensure_array(parsed, "nodes");
                minfo.num_nodes = nodes.Size();

                for (auto& n : nodes) {
                    minfo.datacenters.emplace(rjson::get<std::string>(n, "datacenter"));
                }

                // The manifest of a table with no sstables has no 'sstables' member.
                if (rjson::find(parsed, "sstables")) {
                    auto sstables = ensure_array(parsed, "sstables");
                    minfo.num_sstables = sstables.Size();
                    for (auto& sstable : sstables) {
                        auto data_size = rjson::get_opt<int64_t>(sstable, "data_size").value_or(0);
                        auto index_size = rjson::get_opt<int64_t>(sstable, "index_size").value_or(0);

                        minfo.size += (data_size + index_size); // not quite accurate, but close enough
                        co_await seastar::coroutine::maybe_yield();
                    }
                }
            } catch (...) {
                throw std::runtime_error(fmt::format("Malformed manifest {}: {}", manifest, std::current_exception()));
            }

            blinfo.manifests.emplace_back(std::move(minfo));
        }, as);

        result.emplace_back(std::move(blinfo));
    });

    co_return result;
}

