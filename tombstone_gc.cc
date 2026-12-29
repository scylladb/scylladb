/*
 * Copyright (C) 2021-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <chrono>
#include <boost/icl/interval.hpp>
#include <boost/icl/interval_set.hpp>
#include "schema/schema.hh"
#include "gc_clock.hh"
#include "tombstone_gc.hh"
#include "tombstone_gc-internals.hh"
#include "locator/token_metadata.hh"
#include "exceptions/exceptions.hh"
#include "db/system_keyspace.hh"
#include "locator/abstract_replication_strategy.hh"
#include "replica/database.hh"
#include "data_dictionary/data_dictionary.hh"
#include "gms/feature_service.hh"
#include "compaction/compaction_manager.hh"
#include <seastar/coroutine/maybe_yield.hh>

extern logging::logger dblog;

repair_history_map_ptr tombstone_gc_state::get_repair_history_for_table(const table_id& id) const {
    if (!_shared_state) {
        return {};
    }
    auto& reconcile_history_maps = _shared_state->get_reconcile_history_maps();
    auto it = reconcile_history_maps.find(id);
    if (it != reconcile_history_maps.end()) {
        return it->second;
    }
    return {};
}

gc_clock::time_point tombstone_gc_state::get_gc_before_for_group0(schema_ptr s) const {
    // use the reconcile mode for group0 tables with 0 propagation delay
    if (!_shared_state) {
        return gc_clock::time_point::min();
    }
    return check_min(s, _shared_state->get_group0_gc_time());
}

void shared_tombstone_gc_state::drop_repair_history_for_table(const table_id& id) {
    if (!_reconcile_history_maps->contains(id)) {
        return;
    }
    mutate_repair_history([id] (per_table_history_maps& maps) {
        maps.erase(id);
    });
}

// This is useful for a sstable to query a gc_before for a range. The range is
// defined by the first and last key in the sstable.
//
// The min_gc_before and max_gc_before returned are the min and max gc_before for all the keys in the range.
//
// The knows_entire_range is set to true:
// 1) if the tombstone_gc_mode is not repair, since we have the same value for all the keys in the ranges.
// 2) if the tombstone_gc_mode is repair, and the range is a sub range of a range in the repair history map.
tombstone_gc_state::get_gc_before_for_range_result tombstone_gc_state::get_gc_before_for_range(schema_ptr s, const dht::token_range& range, const gc_clock::time_point& requested_query_time) const {
    const auto query_time = effective_query_time(requested_query_time);
    switch (_mode) {
        case mode::no_gc: return get_gc_before_for_range_result{gc_clock::time_point::min(), gc_clock::time_point::min(), true};
        case mode::gc_all: return get_gc_before_for_range_result{gc_clock::time_point::max(), gc_clock::time_point::max(), true};
        case mode::gc_expired: break;
    }

    bool knows_entire_range = true;

    if (s->static_props().is_group0_table) {
        const auto gc_before = get_gc_before_for_group0(s);
        dblog.trace("Get gc_before for ks={}, table={}, range={}, mode=reconcile, gc_before={}", s->ks_name(), s->cf_name(), range, gc_before);
        return {gc_before, gc_before, knows_entire_range};
    }

    if (s->is_view() && _shared_state && _shared_state->is_view_being_built(s->id())) {
        dblog.trace("Get gc_before for ks={}, table={}, range={}: view is being built, no gc", s->ks_name(), s->cf_name(), range);
        return {gc_clock::time_point::min(), gc_clock::time_point::min(), knows_entire_range};
    }

    const auto& options = s->tombstone_gc_options();
    switch (options.mode()) {
    case tombstone_gc_mode::timeout: {
        dblog.trace("Get gc_before for ks={}, table={}, range={}, mode=timeout", s->ks_name(), s->cf_name(), range);
        auto gc_before = check_min(s, saturating_subtract(query_time, s->gc_grace_seconds()));
        return {gc_before, gc_before, knows_entire_range};
    }
    case tombstone_gc_mode::disabled: {
        dblog.trace("Get gc_before for ks={}, table={}, range={}, mode=disabled", s->ks_name(), s->cf_name(), range);
        return {gc_clock::time_point::min(), gc_clock::time_point::min(), knows_entire_range};
    }
    case tombstone_gc_mode::immediate: {
        dblog.trace("Get gc_before for ks={}, table={}, range={}, mode=immediate", s->ks_name(), s->cf_name(), range);
        auto t = check_min(s, query_time);
        return {t, t, knows_entire_range};
    }
    case tombstone_gc_mode::repair: {
        const std::chrono::seconds& propagation_delay = options.propagation_delay_in_seconds();
        auto min_gc_before = gc_clock::time_point::min();
        auto max_gc_before = gc_clock::time_point::min();
        auto min_repair_timestamp = gc_clock::time_point::min();
        auto max_repair_timestamp = gc_clock::time_point::min();
        int hits = 0;
        knows_entire_range = false;
        // The lowest replay position of the history entries intersecting the
        // range. An entry without one has the invalid (lowest) position, so the
        // commitlog check then filters out no segments, as it must.
        db::replay_position min_rp;

        if (_shared_state && _shared_state->is_table_rf_one(s->id())) {
            // We don't have repair history, but the table is RF=1 so we return the same as tombstone_gc_mode::immediate would.
            auto t = check_min(s, query_time);
            min_gc_before = t;
            max_gc_before = t;
            knows_entire_range = true;
        } else if (auto m = get_repair_history_for_table(s->id()); m) {
            auto interval = locator::token_metadata::range_to_interval(range);
            auto min = gc_clock::time_point::max();
            auto max = gc_clock::time_point::min();
            bool contains_all = false;
            for (const auto& [i, s] = m->equal_range(interval); auto& x : std::ranges::subrange(i, s)) {
                auto r = locator::token_metadata::interval_to_range(x.first);
                min = std::min(x.second.timestamp, min);
                max = std::max(x.second.timestamp, max);
                min_rp = hits ? std::min(min_rp, x.second.replay_position) : x.second.replay_position;
                if (++hits == 1 && r.contains(range, dht::token_comparator{})) {
                    contains_all = true;
                }
            }
            if (hits == 0) {
                min_repair_timestamp = gc_clock::time_point::min();
                max_repair_timestamp = gc_clock::time_point::min();
            } else {
                knows_entire_range = hits == 1 && contains_all;
                min_repair_timestamp = min;
                max_repair_timestamp = max;
            }
            min_gc_before = check_min(s, saturating_subtract(min_repair_timestamp, propagation_delay), min_rp);
            max_gc_before = check_min(s, saturating_subtract(max_repair_timestamp, propagation_delay), min_rp);
        };
        dblog.trace("Get gc_before for ks={}, table={}, range={}, mode=repair, min_repair_timestamp={}, max_repair_timestamp={}, propagation_delay={}, min_gc_before={}, max_gc_before={}, hits={}, knows_entire_range={}",
                s->ks_name(), s->cf_name(), range, min_repair_timestamp, max_repair_timestamp, propagation_delay.count(), min_gc_before, max_gc_before, hits, knows_entire_range);
        return {min_gc_before, max_gc_before, knows_entire_range};
    }
    }
    std::abort();
}

bool tombstone_gc_state::cheap_to_get_gc_before(const schema& s) const noexcept {
    if (_mode != mode::gc_expired) {
        return true;
    }
    return s.tombstone_gc_options().mode() != tombstone_gc_mode::repair;
}

gc_clock::time_point tombstone_gc_state::check_min(schema_ptr s, gc_clock::time_point t, const db::replay_position& rp) const {
    if (_check_commitlog && _shared_state && t != gc_clock::time_point::min()) {
        return std::min(t, _shared_state->get_gc_min_time(s->id(), rp));
    }
    return t;
}

gc_clock::time_point tombstone_gc_state::get_gc_before_for_key(schema_ptr s, const dht::decorated_key& dk, const gc_clock::time_point& requested_query_time) const {
    const auto query_time = effective_query_time(requested_query_time);
    switch (_mode) {
        case mode::no_gc: return gc_clock::time_point::min();
        case mode::gc_all: return gc_clock::time_point::max();
        case mode::gc_expired: break;
    }

    if (s->static_props().is_group0_table) {
        const auto gc_before = get_gc_before_for_group0(s);
        dblog.trace("Get gc_before for ks={}, table={}, dk={}, mode=reconcile, gc_before={}", s->ks_name(), s->cf_name(), dk, gc_before);
        return gc_before;
    }

    if (s->is_view() && _shared_state && _shared_state->is_view_being_built(s->id())) {
        dblog.trace("Get gc_before for ks={}, table={}, dk={}: view is being built, no gc", s->ks_name(), s->cf_name(), dk);
        return gc_clock::time_point::min();
    }

    // if mode = timeout    // default option, if user does not specify tombstone_gc options
    // if mode = disabled   // never gc tombstone
    // if mode = immediate  // can gc tombstone immediately
    // if mode = repair     // gc after repair
    const auto& options = s->tombstone_gc_options();
    switch (options.mode()) {
    case tombstone_gc_mode::timeout:
        dblog.trace("Get gc_before for ks={}, table={}, dk={}, mode=timeout", s->ks_name(), s->cf_name(), dk);
        return check_min(s, saturating_subtract(query_time, s->gc_grace_seconds()));
    case tombstone_gc_mode::disabled:
        dblog.trace("Get gc_before for ks={}, table={}, dk={}, mode=disabled", s->ks_name(), s->cf_name(), dk);
        return gc_clock::time_point::min();
    case tombstone_gc_mode::immediate:
        dblog.trace("Get gc_before for ks={}, table={}, dk={}, mode=immediate", s->ks_name(), s->cf_name(), dk);
        return check_min(s, query_time);
    case tombstone_gc_mode::repair:
        const std::chrono::seconds& propagation_delay = options.propagation_delay_in_seconds();
        auto gc_before = gc_clock::time_point::min();
        auto repair_timestamp = gc_clock::time_point::min();
        db::replay_position rp;
        if (_shared_state && _shared_state->is_table_rf_one(s->id())) {
            gc_before = query_time;
        } else if (auto m = get_repair_history_for_table(s->id()); m) {
            const auto it = m->find(dk.token());
            if (it == m->end()) {
                gc_before = gc_clock::time_point::min();
            } else {
                repair_timestamp = it->second.timestamp;
                rp = it->second.replay_position;
                gc_before = saturating_subtract(repair_timestamp, propagation_delay);
            }
        }
        gc_before = check_min(s, gc_before, rp);
        dblog.trace("Get gc_before for ks={}, table={}, dk={}, mode=repair, repair_timestamp={}, propagation_delay={}, gc_before={}",
                s->ks_name(), s->cf_name(), dk, repair_timestamp, propagation_delay.count(), gc_before);
        return gc_before;
    }
    std::abort();
}

bool tombstone_gc_state::is_gc_before_repair_based(const schema& s) const noexcept {
    return _mode == mode::gc_expired
            && !s.static_props().is_group0_table
            && s.tombstone_gc_options().mode() == tombstone_gc_mode::repair
            && !(_shared_state && _shared_state->is_table_rf_one(s.id()));
}

void shared_tombstone_gc_state::mutate_repair_history(std::function<void(per_table_history_maps&)> mutator) {
    auto new_maps = make_lw_shared<per_table_history_maps>(*_reconcile_history_maps);
    mutator(*new_maps);
    _reconcile_history_maps = std::move(new_maps);
}

shared_tombstone_gc_state::shared_tombstone_gc_state()
    : _reconcile_history_maps(make_lw_shared<const per_table_history_maps>())
    , _built_views(make_lw_shared<const std::unordered_set<table_id>>())
 { }

shared_tombstone_gc_state::shared_tombstone_gc_state(gc_time_min_source gc_min_source, lw_shared_ptr<const per_table_history_maps> reconcile_history_maps,
        gc_clock::time_point group0_gc_time, std::unordered_set<table_id> rf_one_tables, lw_shared_ptr<const std::unordered_set<table_id>> built_views)
    : _gc_min_source(std::move(gc_min_source))
    , _reconcile_history_maps(std::move(reconcile_history_maps))
    , _group0_gc_time(group0_gc_time)
    , _rf_one_tables(std::move(rf_one_tables))
    , _built_views(std::move(built_views))
{ }

shared_tombstone_gc_state::shared_tombstone_gc_state(shared_tombstone_gc_state&&) = default;

shared_tombstone_gc_state::~shared_tombstone_gc_state() { }

const per_table_history_maps& shared_tombstone_gc_state::get_reconcile_history_maps() const noexcept {
    return *_reconcile_history_maps;
}

static void do_update_repair_time(per_table_history_maps& reconcile_history_maps, table_id id, const dht::token_range& range, gc_clock::time_point repair_time, db::replay_position rp) {
    auto [it, inserted] = reconcile_history_maps.try_emplace(id, lw_shared_ptr<repair_history_map>(nullptr));
    if (inserted || !it->second) { // check for failed past update, leaving behind nullptr
        it->second = seastar::make_lw_shared<repair_history_map>();
    } else {
        it->second = seastar::make_lw_shared<repair_history_map>(*it->second);
    }
    *it->second += std::make_pair(locator::token_metadata::range_to_interval(range), repair_history_entry{ repair_time, rp });
}

void shared_tombstone_gc_state::update_repair_time(table_id id, const dht::token_range& range, gc_clock::time_point repair_time, opt_rp rp) {
    mutate_repair_history([id, &range, repair_time, rp] (per_table_history_maps& maps) {
        do_update_repair_time(maps, id, range, repair_time, rp.value_or({}));
    });
}

void shared_tombstone_gc_state::batch_update_repair_time(table_id id, std::span<const repair_time_update> updates) {
    if (updates.empty()) {
        return;
    }
    mutate_repair_history([id, updates] (per_table_history_maps& maps) {
        auto [it, inserted] = maps.try_emplace(id, lw_shared_ptr<repair_history_map>(nullptr));
        if (inserted || !it->second) {
            it->second = seastar::make_lw_shared<repair_history_map>();
        } else {
            // Single COW copy of the per-table interval map for all updates.
            it->second = seastar::make_lw_shared<repair_history_map>(*it->second);
        }
        for (const auto& [range, repair_time] : updates) {
            *it->second += std::make_pair(locator::token_metadata::range_to_interval(range), repair_history_entry{repair_time, db::replay_position{}});
        }
    });
}

void shared_tombstone_gc_state::insert_pending_repair_time_update(table_id id,
        const dht::token_range& range, gc_clock::time_point repair_time, shard_id shard) {
    _pending_updates[id].push_back(range_repair_time{range, repair_time, shard});
}

struct known_repair_time {
    // The history covers the whole range with repair times not older than the given one,
    // so adding the given one for the range would not change them.
    bool known = false;
    // Each of its entries with the given repair time has a replay position.
    bool has_position = false;
};

static known_repair_time find_repair_time(const repair_history_map& history, const dht::token_range& range, gc_clock::time_point repair_time) {
    const auto interval = locator::token_metadata::range_to_interval(range);
    boost::icl::interval_set<dht::token> missing;
    missing += interval;
    bool has_position = true;
    for (const auto& [i, e] = history.equal_range(interval); const auto& x : std::ranges::subrange(i, e)) {
        if (x.second.timestamp < repair_time) {
            return {};
        }
        if (x.second.timestamp == repair_time && !x.second.replay_position.valid()) {
            has_position = false;
        }
        missing -= x.first;
    }
    return {missing.empty(), has_position};
}

void shared_tombstone_gc_state::insert_pending_repair_history_drop(table_id id) {
    _pending_history_drops.insert(id);
}

future<> shared_tombstone_gc_state::flush_pending_repair_time_update(sharded<replica::database>& db, sharded<db::system_keyspace>& sys_ks) {
    auto pending_updates = std::exchange(_pending_updates, {});
    auto pending_history_drops = std::exchange(_pending_history_drops, {});

    co_await sys_ks.invoke_on_all([&pending_updates, &pending_history_drops, &db] (db::system_keyspace& local_sys_ks) -> future<> {
        auto& localdb = db.local();
        auto& shared_gc_state = localdb.get_compaction_manager().get_shared_tombstone_gc_state();
        for (const auto& table : pending_history_drops) {
            shared_gc_state.drop_repair_history_for_table(table);
        }
        struct history_update {
            table_id table;
            const range_repair_time* update;
            db::replay_position rp;
        };
        // The updates of this shard, those of a table next to each other.
        utils::chunked_vector<history_update> updates;
        utils::chunked_vector<db::system_keyspace::commitlog_cleanup_record> records;
        for (auto& x : pending_updates) {
            auto& table = x.first;
            auto t = localdb.get_tables_metadata().get_table_if_exists(table);
            repair_history_map_ptr history;
            if (auto it = shared_gc_state.get_reconcile_history_maps().find(table); it != shared_gc_state.get_reconcile_history_maps().end()) {
                history = it->second;
            }
            for (auto& update : x.second) {
                co_await coroutine::maybe_yield();
                if (update.shard == this_shard_id()) {
                    // The position must cover the repaired range only: a table-wide
                    // position can be past unflushed writes of this range, when another
                    // range of the table flushed on this shard, and the record would
                    // lose them on commitlog replay.
                    db::replay_position high_rp;
                    // A strongly consistent table gets no cleanup record and no position.
                    //
                    // Replay does not need the record. It applies a raft group's entries
                    // above the group's persisted snapshot index, in log order and without
                    // gaps, and the leader assigns write timestamps in log order. So if
                    // replay applies a write, it also applies every tombstone covering it.
                    //
                    // The record would break replay. The commands of a raft batch enter
                    // the memtable with the position of the start of the batch's commitlog
                    // segment, so the flushed position only tells which segments have
                    // commands in sstables. Replay would drop the group's batches below
                    // it, and fail on the gap if the persisted snapshot index is lower.
                    //
                    // With no position, commitlog::min_gc_time() exempts no segment when
                    // tombstones of this range are purged.
                    if (t && !t->uses_strong_consistency()) {
                        high_rp = t->highest_flushed_replay_position(update.range);
                    }
                    // A reload of the tablet metadata queues an update for each local
                    // tablet which has a repair time, repaired since the last reload or
                    // not. Only a repair time the history does not have yet needs a
                    // record and an update. The entry of a known repair time keeps its
                    // older position, which is safe: gc ignores fewer commitlog segments.
                    // An entry without a position gets one once the range has it, e.g.
                    // after the first flush of the range since boot.
                    if (history) {
                        const auto found = find_repair_time(*history, update.range, update.time);
                        if (found.known && (found.has_position || !high_rp.valid())) {
                            continue;
                        }
                    }
                    if (high_rp.valid()) {
                        records.push_back({table, update.range, high_rp});
                    }
                    updates.push_back({table, &update, high_rp});
                }
            }
        }
        if (updates.empty()) {
            co_return;
        }
        // The records are saved before the history gets their positions: gc ignores
        // the commitlog segments below a position only because replay skips them.
        // They go into one write per max_commitlog_cleanup_records_per_mutation records.
        co_await local_sys_ks.save_commitlog_cleanup_records(std::move(records));
        // A batch of updates is applied to the history current at that time, with no
        // suspension in between, so a change made to it during a suspension is kept.
        static constexpr size_t max_batch_size = 1000;
        for (size_t begin = 0; begin < updates.size(); ) {
            size_t end = begin + 1;
            while (end < updates.size() && end - begin < max_batch_size && updates[end].table == updates[begin].table) {
                ++end;
            }
            shared_gc_state.mutate_repair_history([&updates, begin, end] (per_table_history_maps& maps) {
                const auto table = updates[begin].table;
                // One copy of the table's map for the batch.
                auto [it, inserted] = maps.try_emplace(table, lw_shared_ptr<repair_history_map>(nullptr));
                if (inserted || !it->second) { // check for failed past update, leaving behind nullptr
                    it->second = seastar::make_lw_shared<repair_history_map>();
                } else {
                    it->second = seastar::make_lw_shared<repair_history_map>(*it->second);
                }
                for (size_t i = begin; i < end; ++i) {
                    const auto& u = updates[i];
                    *it->second += std::make_pair(locator::token_metadata::range_to_interval(u.update->range), repair_history_entry{u.update->time, u.rp});
                    dblog.debug("Flush pending repair time for tombstone gc: table={} range={} repair_time={}",
                            u.table, u.update->range, u.update->time);
                }
            });
            begin = end;
            co_await coroutine::maybe_yield();
        }
    });
};

void shared_tombstone_gc_state::update_group0_refresh_time(gc_clock::time_point refresh_time) {
    _group0_gc_time = refresh_time;
}

shared_tombstone_gc_state shared_tombstone_gc_state::clone() const {
    return shared_tombstone_gc_state(_gc_min_source, _reconcile_history_maps, _group0_gc_time, _rf_one_tables,
            _built_views);
}

tombstone_gc_state tombstone_gc_state::snapshot(gc_clock::time_point snapshot_time) const {
    if (_snapshot_time) {
        return *this;
    }
    auto ret = *this;
    if (_shared_state) {
        ret._frozen_shared_state = make_lw_shared<const shared_tombstone_gc_state>(_shared_state->clone());
        ret._shared_state = ret._frozen_shared_state.get();
    }
    ret._snapshot_time = snapshot_time;
    return ret;
}

static bool is_local_replication_table(const locator::abstract_replication_strategy& rs) {
    // If a table uses local replication strategy, there is no
    // need to run repair even if tombstone_gc mode = repair.
    return rs.get_type() == locator::replication_strategy_type::local;
}

std::map<sstring, sstring> get_default_tombstone_gc_mode(const locator::abstract_replication_strategy& rs, bool supports_repair) {
    return {{"mode", !supports_repair || is_local_replication_table(rs) ? "timeout" : "repair"}};
}

std::map<sstring, sstring> get_default_tombstone_gc_mode(data_dictionary::database db, sstring ks_name, bool supports_repair) {
    if (!supports_repair) {
        return {{"mode", "timeout"}};
    }

    const auto ks = db.find_keyspace(ks_name);

    return get_default_tombstone_gc_mode(ks.get_replication_strategy(), supports_repair);
}

void validate_tombstone_gc_options(const tombstone_gc_options* options, data_dictionary::database db, sstring ks_name) {
    if (!options) {
        return;
    }
    if (!db.features().tombstone_gc_options) {
        throw exceptions::configuration_exception("tombstone_gc option not supported by the cluster");
    }

    const auto ks = db.find_keyspace(ks_name);
    if (options->mode() == tombstone_gc_mode::repair && is_local_replication_table(ks.get_replication_strategy())) {
        throw exceptions::configuration_exception("tombstone_gc option with mode = repair not supported for table with local replication strategy");
    }
}
