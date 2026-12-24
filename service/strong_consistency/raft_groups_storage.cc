/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#include "service/strong_consistency/raft_groups_storage.hh"

#include "cql3/untyped_result_set.hh"
#include "cql3/untyped_result_set_idl_utils.hh"
#include "db/system_keyspace.hh"
#include "types/map.hh"
#include "types/tuple.hh"
#include "raft/raft.hh"
#include "replica/database.hh"
#include "mutation/mutation.hh"
#include "utils/UUID.hh"
#include "utils/UUID_gen.hh"
#include "utils/error_injection.hh"
#include "utils/exponential_backoff_retry.hh"
#include "utils/log.hh"

#include "serializer.hh"
#include "idl/raft_storage.dist.hh"
#include "serializer_impl.hh"
#include "idl/raft_storage.dist.impl.hh"

#include "cql3/query_processor.hh"

#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/core/on_internal_error.hh>
#include <seastar/util/defer.hh>

#include <ranges>

namespace service::strong_consistency {

logging::logger rgslog("raft_groups_storage");

static thread_local api::timestamp_type last_raft_groups_row_timestamp = api::min_timestamp;

api::timestamp_type next_raft_groups_row_timestamp() {
    last_raft_groups_row_timestamp = std::max(api::new_timestamp(), last_raft_groups_row_timestamp + 1);
    return last_raft_groups_row_timestamp;
}

void seed_raft_groups_row_timestamp(const replica::database& db) {
    const auto& table = db.find_column_family(db::system_keyspace::raft_groups()->id());
    last_raft_groups_row_timestamp = std::max(last_raft_groups_row_timestamp, table.get_max_timestamp());
}

namespace {

// Serialize a raft::configuration for the system.raft_groups snapshot_config
// cell, using the IDL serializer the log entries' data variant already uses
// (idl/raft_storage.idl.hh).
bytes serialize_config(const raft::configuration& config) {
    bytes_ostream out;
    ser::serialize(out, config);
    return bytes(out.linearize());
}

partition_key make_row_key(raft::group_id gid, shard_id shard) {
    return partition_key::from_exploded(*db::system_keyspace::raft_groups(),
            {short_type->decompose(int16_t(shard)), timeuuid_type->decompose(gid.id)});
}

} // namespace

namespace {

std::vector<raft_seal> read_seals(const cql3::untyped_result_set_row& row) {
    if (!row.has("seals")) {
        return {};
    }
    // The map is ordered by the index, so the seals come oldest first.
    std::vector<std::pair<int64_t, int64_t>> seals;
    row.get_map_data<int64_t, int64_t>("seals", std::back_inserter(seals));
    return seals | std::views::transform([] (const auto& seal) {
        return raft_seal{.idx = raft::index_t(seal.first), .ts = api::timestamp_type(seal.second)};
    }) | std::ranges::to<std::vector>();
}

std::optional<raft_seal> read_promoted_seal(const cql3::untyped_result_set_row& row) {
    if (!row.has("promoted_seal")) {
        return std::nullopt;
    }
    const auto type = db::system_keyspace::raft_groups()->get_column_definition("promoted_seal")->type;
    const auto fields = value_cast<tuple_type_impl::native_type>(type->deserialize(row.get_view("promoted_seal")));
    return raft_seal{.idx = raft::index_t(value_cast<int64_t>(fields[0])),
            .ts = api::timestamp_type(value_cast<int64_t>(fields[1]))};
}

std::unordered_set<sstables::generation_type> read_sstables_to_delete(const cql3::untyped_result_set_row& row) {
    if (!row.has("sstables_to_delete")) {
        return {};
    }
    return row.get_set<utils::UUID>("sstables_to_delete") | std::views::transform([] (utils::UUID id) {
        return sstables::generation_type(id);
    }) | std::ranges::to<std::unordered_set>();
}

} // namespace

mutation make_seals_mutation(raft::group_id gid, shard_id shard, std::span<const raft_seal> seals) {
    auto s = db::system_keyspace::raft_groups();
    auto pk = partition_key::from_exploded(*s, {
        short_type->decompose(int16_t(shard)),
        timeuuid_type->decompose(gid.id),
    });
    mutation m(s, std::move(pk));
    const auto& def = *s->get_column_definition("seals");
    map_type_impl::native_type values;
    values.reserve(seals.size());
    for (const auto& seal : seals) {
        values.emplace_back(data_value(int64_t(seal.idx.value())), data_value(int64_t(seal.ts)));
    }
    m.set_clustered_cell(clustering_key::make_empty(), def,
            atomic_cell::make_live(*def.type, next_raft_groups_row_timestamp(),
                    def.type->decompose(make_map_value(def.type, std::move(values)))));
    return m;
}

mutation make_promote_seal_mutation(raft::group_id gid, shard_id shard, const raft_seal& seal,
        std::span<const raft_seal> seals) {
    // The seals are ordered by index.
    const auto newer = std::ranges::upper_bound(seals, seal.idx, {}, &raft_seal::idx);
    auto m = make_seals_mutation(gid, shard, std::span(newer, seals.end()));
    const auto& def = *m.schema()->get_column_definition("promoted_seal");
    const auto value = make_tuple_value(def.type, tuple_type_impl::native_type{
            data_value(int64_t(seal.idx.value())), data_value(int64_t(seal.ts))});
    m.set_clustered_cell(clustering_key::make_empty(), def,
            atomic_cell::make_live(*def.type, next_raft_groups_row_timestamp(), def.type->decompose(value)));
    return m;
}

mutation make_replace_seals_mutation(raft::group_id gid, shard_id shard, std::span<const raft_seal> seals,
        const std::optional<raft_seal>& promoted) {
    auto m = make_seals_mutation(gid, shard, seals);
    const auto& def = *m.schema()->get_column_definition("promoted_seal");
    const auto ts = next_raft_groups_row_timestamp();
    if (promoted) {
        const auto value = make_tuple_value(def.type, tuple_type_impl::native_type{
                data_value(int64_t(promoted->idx.value())), data_value(int64_t(promoted->ts))});
        m.set_clustered_cell(clustering_key::make_empty(), def,
                atomic_cell::make_live(*def.type, ts, def.type->decompose(value)));
    } else {
        m.set_clustered_cell(clustering_key::make_empty(), def, atomic_cell::make_dead(ts, gc_clock::now()));
    }
    return m;
}

void seal_ledger::seed_seals(const cql3::untyped_result_set_row& row) {
    _promoted_seal = read_promoted_seal(row);
    _seals = read_seals(row);
}

std::optional<mutation> seal_ledger::seal_mutation(raft::group_id gid, shard_id shard, const raft_seal& seal) {
    if ((_promoted_seal && seal.idx <= _promoted_seal->idx) || (!_seals.empty() && seal.idx <= _seals.back().idx)) {
        return std::nullopt;
    }
    auto seals = _seals;
    seals.push_back(seal);
    return make_seals_mutation(gid, shard, seals);
}

std::optional<mutation> seal_ledger::promote_mutation(raft::group_id gid, shard_id shard, raft::index_t idx) {
    const auto it = std::ranges::find(_seals, idx, &raft_seal::idx);
    if (it == _seals.end()) {
        return std::nullopt;
    }
    return make_promote_seal_mutation(gid, shard, *it, _seals);
}

void seal_ledger::add_seal(raft_seal seal) {
    if (_promoted_seal && seal.idx <= _promoted_seal->idx) {
        return;
    }
    if (_seals.empty() || seal.idx > _seals.back().idx) {
        _seals.push_back(seal);
    }
}

raft::index_t seal_ledger::newest_seal_before(raft::index_t idx) const {
    raft::index_t newest{0};
    if (const auto it = std::ranges::lower_bound(_seals, idx, {}, &raft_seal::idx); it != _seals.begin()) {
        newest = std::prev(it)->idx;
    }
    if (_promoted_seal && _promoted_seal->idx < idx) {
        newest = std::max(newest, _promoted_seal->idx);
    }
    return newest;
}

void seal_ledger::replace_seals(std::vector<raft_seal> seals, std::optional<raft_seal> promoted) noexcept {
    _seals = std::move(seals);
    _promoted_seal = std::move(promoted);
}

void seal_ledger::promote_seal(raft::index_t idx) {
    const auto it = std::ranges::find(_seals, idx, &raft_seal::idx);
    if (it == _seals.end()) {
        return;
    }
    _promoted_seal = *it;
    _seals.erase(_seals.begin(), std::next(it));
}

mutation make_sstables_to_delete_mutation(raft::group_id gid, shard_id shard,
        std::span<const sstables::generation_type> added, std::span<const sstables::generation_type> removed,
        api::timestamp_type ts) {
    auto s = db::system_keyspace::raft_groups();
    mutation m(s, make_row_key(gid, shard));
    std::vector<std::pair<bytes, bool>> elements;
    for (const auto& gen : added) {
        elements.emplace_back(uuid_type->decompose(gen.as_uuid()), true);
    }
    for (const auto& gen : removed) {
        elements.emplace_back(uuid_type->decompose(gen.as_uuid()), false);
    }
    // The elements of a collection mutation are ordered.
    std::ranges::sort(elements, [] (const auto& a, const auto& b) { return uuid_type->less(a.first, b.first); });
    collection_mutation_writer writer(tombstone{});
    const auto deleted_at = gc_clock::now();
    for (const auto& [id, add] : elements) {
        writer.push_back(managed_bytes_view(bytes_view(id)), add
                ? atomic_cell::make_live(*empty_type, ts, bytes_view(), atomic_cell::collection_member::yes)
                : atomic_cell::make_dead(ts, deleted_at));
    }
    m.set_clustered_cell(clustering_key::make_empty(), *s->get_column_definition("sstables_to_delete"), std::move(writer).finish());
    return m;
}

future<> apply_to_raft_groups_without_commitlog(replica::database& db, mutation m, bool flush) {
    auto& cf = db.find_column_family(m.schema()->id());
    // A table which is being stopped skips a flush.
    const auto holder = cf.async_gate().hold();
    cf.apply(m);
    if (flush) {
        co_await cf.flush();
    }
}

namespace {

// Of the groups hosted on this shard.
future<std::vector<std::pair<raft::group_id, std::vector<sstables::generation_type>>>> load_shard_sstables_to_delete(cql3::query_processor& qp) {
    std::vector<std::pair<raft::group_id, std::vector<sstables::generation_type>>> ret;
    // The table is there only if strongly consistent tables are enabled.
    if (!qp.db().has_schema(db::system_keyspace::NAME, db::system_keyspace::RAFT_GROUPS)) {
        co_return ret;
    }
    static const auto load_cql = format("SELECT group_id, sstables_to_delete FROM system.{} WHERE shard = ? ALLOW FILTERING",
            db::system_keyspace::RAFT_GROUPS);
    const auto rows = co_await qp.execute_internal(load_cql, {int16_t(this_shard_id())}, cql3::query_processor::cache_internal::yes);
    for (const auto& row : *rows) {
        auto sstables = read_sstables_to_delete(row);
        if (!sstables.empty()) {
            ret.emplace_back(raft::group_id{row.get_as<utils::UUID>("group_id")}, sstables | std::ranges::to<std::vector>());
        }
    }
    co_return ret;
}

} // anonymous namespace

future<std::unordered_set<sstables::generation_type>> load_sstables_to_delete(sharded<cql3::query_processor>& qp) {
    return qp.map_reduce0([] (cql3::query_processor& qp) -> future<std::vector<sstables::generation_type>> {
        std::vector<sstables::generation_type> ret;
        for (const auto& [gid, sstables] : co_await load_shard_sstables_to_delete(qp)) {
            ret.insert(ret.end(), sstables.begin(), sstables.end());
        }
        co_return ret;
    }, std::unordered_set<sstables::generation_type>(), [] (std::unordered_set<sstables::generation_type> all, const std::vector<sstables::generation_type>& of_shard) {
        all.insert(of_shard.begin(), of_shard.end());
        return all;
    });
}

future<> forget_sstables_to_delete(sharded<cql3::query_processor>& qp, sharded<replica::database>& db) {
    return qp.invoke_on_all([&db] (cql3::query_processor& qp) -> future<> {
        for (const auto& [gid, sstables] : co_await load_shard_sstables_to_delete(qp)) {
            // Not flushed: a list which comes back after a crash names sstables which are gone.
            co_await apply_to_raft_groups_without_commitlog(db.local(),
                    make_sstables_to_delete_mutation(gid, this_shard_id(), {}, sstables, next_raft_groups_row_timestamp()), false);
        }
    });
}

raft_groups_storage::raft_groups_storage(cql3::query_processor& qp, replica::database& db, raft::group_id gid,
        raft::server_id server_id, shard_id shard, db::commitlog& commit_log, table_id target_table_id,
        recovered_raft_log recovered, std::function<void()> request_seal)
    : _group_id(std::move(gid))
    , _server_id(std::move(server_id))
    , _row_key(make_row_key(_group_id, shard))
    , _qp(qp)
    , _db(db)
    , _raft_groups_table_id(db::system_keyspace::raft_groups()->id())
    , _request_seal(std::move(request_seal))
    , _raft_commitlog(_group_id, commit_log, target_table_id, _raft_groups_table_id, std::move(recovered))
{
    rgslog.trace("Creating raft_groups_storage for group_id={}, server_id={}, shard={}", _group_id, _server_id, shard);
    if (shard > std::numeric_limits<int16_t>::max()) {
        // The shard should fit in int16_t since that's the column type (smallint) we use in the Raft tables
        on_internal_error(rgslog, fmt::format("Shard value {} exceeds maximum allowed {}", shard, std::numeric_limits<int16_t>::max()));
    }
    _shard = static_cast<uint16_t>(shard);
}

std::optional<mutation> raft_groups_storage::seal_mutation(const raft_seal& seal) {
    return _ledger.seal_mutation(_group_id, _shard, seal);
}

std::optional<mutation> raft_groups_storage::promote_mutation(raft::index_t idx) {
    return _ledger.promote_mutation(_group_id, _shard, idx);
}

future<> raft_groups_storage::store_term_and_vote(raft::term_t term, raft::server_id vote) {
    rgslog.debug("Raft group {} on shard {} stores term {} and vote {}.", _group_id, _shard, term, vote);
    static const auto store_cql = format("INSERT INTO system.{} (shard, group_id, vote_term, vote) VALUES (?, ?, ?, ?) "
            "USING TIMESTAMP ?", db::system_keyspace::RAFT_GROUPS);
    return _qp.execute_internal(
        store_cql,
        {int16_t(_shard), _group_id.id, int64_t(term.value()), vote.id, next_raft_groups_row_timestamp()},
        cql3::query_processor::cache_internal::yes).discard_result();
}

future<std::pair<raft::term_t, raft::server_id>> raft_groups_storage::load_term_and_vote() {
    static const auto load_cql = format("SELECT vote_term, vote FROM system.{} WHERE shard = ? AND group_id = ? LIMIT 1", db::system_keyspace::RAFT_GROUPS);
    ::shared_ptr<cql3::untyped_result_set> rs = co_await _qp.execute_internal(load_cql, {int16_t(_shard), _group_id.id}, cql3::query_processor::cache_internal::yes);
    if (rs->empty()) {
        rgslog.debug("Raft group {} on shard {} has no persisted term and vote.", _group_id, _shard);
        co_return std::pair(raft::term_t(), raft::server_id());
    }
    const auto& static_row = rs->one();
    raft::term_t vote_term = raft::term_t(static_row.get_or<int64_t>("vote_term", raft::term_t{}.value()));
    raft::server_id vote{static_row.get_or<utils::UUID>("vote", raft::server_id{}.id)};
    rgslog.debug("Raft group {} on shard {} loaded term {} and vote {}.", _group_id, _shard, vote_term, vote);
    co_return std::pair(vote_term, vote);
}

future<> raft_groups_storage::store_commit_idx(raft::index_t idx) {
    // No IO: the commit index reaches the row through the record releases, and
    // after a crash through the commit_idx in the batch headers.
    _commit_index = idx;
    maybe_release();
    return make_ready_future<>();
}

future<raft::index_t> raft_groups_storage::load_commit_idx() {
    // snapshot_idx is a safe commit index: a record is released only once every index it
    // covers is committed. snapshot_idx is usually behind what the group had committed
    // when it stopped.
    const auto row = co_await load_descriptor(_qp, _group_id, _shard);
    co_return row ? row->idx : raft::index_t{0};
}

future<> raft_groups_storage::erase_persisted_state(cql3::query_processor& qp, raft::group_id gid, shard_id shard) {
    // One row holds everything this shard persists about the group, so the erase is one
    // statement and cannot be left half done. Afterwards the group reads as never
    // bootstrapped, so start_raft_group() bootstraps it afresh if this shard ever hosts
    // it again. The tombstone takes the timestamp every other write to the row takes
    // (see next_raft_groups_row_timestamp()), so it is above all of the row's cells and
    // below whatever a later bootstrap writes.
    static const auto delete_group_cql = format("DELETE FROM system.{} USING TIMESTAMP ? WHERE shard = ? AND group_id = ?",
        db::system_keyspace::RAFT_GROUPS);
    co_await qp.execute_internal(delete_group_cql, {next_raft_groups_row_timestamp(), int16_t(shard), gid.id},
            cql3::query_processor::cache_internal::yes);

    rgslog.info("erase_persisted_state: erased the persisted raft state of group {} on shard {}", gid, shard);
}

future<utils::chunked_vector<raft_groups_storage::group_boot_state>> raft_groups_storage::load_group_boot_states(
        cql3::query_processor& qp, shard_id shard) {
    static const auto load_cql = format("SELECT group_id, start_resize, end_resize FROM system.{} WHERE shard = ? ALLOW FILTERING",
            db::system_keyspace::RAFT_GROUPS);
    const auto rows = co_await qp.execute_internal(load_cql, {int16_t(shard)}, cql3::query_processor::cache_internal::yes);
    utils::chunked_vector<group_boot_state> ret;
    ret.reserve(rows->size());
    for (const auto& row : *rows) {
        ret.push_back(group_boot_state{
            .group_id = raft::group_id{row.get_as<utils::UUID>("group_id")},
            .start_resize = row.has("start_resize"),
            .end_resize_timestamp = row.get_opt<api::timestamp_type>("end_resize"),
        });
    }
    co_return ret;
}

future<truncate_record> raft_groups_storage::load_truncate_record(cql3::query_processor& qp, raft::group_id gid, shard_id shard) {
    const auto row = co_await load_descriptor(qp, gid, shard);
    co_return row ? row->truncate : truncate_record{};
}

mutation raft_groups_storage::make_truncate_record_mutation(raft::group_id gid, shard_id shard, const truncate_record& record) {
    mutation m(db::system_keyspace::raft_groups(), make_row_key(gid, shard));
    // No clustering key: the whole row is one clustered row at the empty key.
    const auto ckey = clustering_key::make_empty();
    const auto ts = next_raft_groups_row_timestamp();
    m.set_clustered_cell(ckey, "truncated_at", data_value(int64_t(record.truncated_at)), ts);
    m.set_clustered_cell(ckey, "last_truncate_request_id", data_value(record.last_truncate_request_id), ts);
    m.set_clustered_cell(ckey, "truncate_index", data_value(int64_t(record.truncate_index.value())), ts);
    return m;
}

future<raft::log_entries> raft_groups_storage::load_log() {
    return make_ready_future<raft::log_entries>(_raft_commitlog.load_log());
}

future<raft::snapshot_descriptor> raft_groups_storage::load_snapshot_descriptor() {
    auto row = co_await load_descriptor(_qp, _group_id, _shard);
    if (!row) {
        // No descriptor yet; groups_manager will bootstrap() the group.
        rgslog.debug("Raft group {} on shard {} has no snapshot.", _group_id, _shard);
        co_return raft::snapshot_descriptor();
    }
    raft::snapshot_descriptor snap{
        .idx = row->idx,
        .term = row->term,
        .config = std::move(row->config),
        // Synthesized, not persisted: raft only checks that an id is set before
        // calling the state machine's load_snapshot(), a no-op here.
        .id = raft::snapshot_id(utils::make_random_uuid()),
    };

    // Called twice before the group starts: groups_manager reads the descriptor
    // to decide whether to bootstrap, raft::server reads it again as it starts.
    // The seeding below must stay idempotent.
    _snapshot_config = snap.config;
    _ledger = std::move(row->ledger);
    _truncate = row->truncate;
    _commit_index = std::max(_commit_index, snap.idx);
    _apply_index = std::max(_apply_index, snap.idx);
    rgslog.debug("loaded descriptor for group_id={}: idx={}, term={}", _group_id, snap.idx, snap.term);
    co_return snap;
}

future<> raft_groups_storage::store_snapshot_descriptor(const raft::snapshot_descriptor& snap, size_t preserve_log_entries) {
    return _on_snapshot_stored ? _on_snapshot_stored(snap) : make_ready_future<>();
}

future<> raft_groups_storage::update_snapshot_on_disk(raft::snapshot_descriptor snap,
        noncopyable_function<void (mutation&)> add_to_row) {
    _updating_snapshot = true;
    auto updated = defer([this] () noexcept { _updating_snapshot = false; });

    auto schema = db::system_keyspace::raft_groups();
    mutation m(schema, _row_key);
    const auto ckey = clustering_key::make_empty();
    const api::timestamp_type ts = next_raft_groups_row_timestamp();
    m.set_clustered_cell(ckey, "snapshot_idx", data_value(int64_t(snap.idx.value())), ts);
    m.set_clustered_cell(ckey, "snapshot_term", data_value(int64_t(snap.term.value())), ts);
    m.set_clustered_cell(ckey, "snapshot_config", data_value(serialize_config(snap.config)), ts);
    // The group's entries at or below the snapshot may still be in the commitlog. Replay
    // must not apply them over the received data.
    m.set_clustered_cell(ckey, "received_snapshot_idx", data_value(int64_t(snap.idx.value())), ts);
    m.partition().clustered_row(*schema, ckey).apply(row_marker(ts));
    add_to_row(m);
    auto& cf = _db.find_column_family(_raft_groups_table_id);
    // Fails here, with nothing written, if the table is being stopped.
    const auto holder = cf.async_gate().hold();
    cf.apply(m);
    // The row is in the memtable, and any flush of the table may put it on disk. Failing here
    // would leave the tablet with the old data under a row which may say the new. So flush
    // again until it is done.
    exponential_backoff_retry backoff(std::chrono::seconds(1), std::chrono::seconds(10));
    while (true) {
        std::exception_ptr ex;
        try {
            utils::get_local_injector().inject("sc_snapshot_transfer_fail_row_flush", [] {
                throw std::runtime_error("sc_snapshot_transfer_fail_row_flush");
            });
            co_await cf.flush();
        } catch (...) {
            ex = std::current_exception();
        }
        // The groups are stopped before the tables. A table which is being stopped may report
        // a flush which wrote nothing.
        if (cf.async_gate().is_closed()) {
            on_fatal_internal_error(rgslog, "system.raft_groups was stopped while a group was writing the row of a received snapshot");
        }
        if (!ex) {
            break;
        }
        rgslog.warn("group_id={}: failed to flush the row for the snapshot at {}, retrying: {}", _group_id, snap.idx, ex);
        try {
            co_await backoff.retry();
        } catch (...) {
            // No memory for the timer either.
        }
        co_await coroutine::maybe_yield();
    }

    _snapshot_config = std::move(snap.config);
    _commit_index = std::max(_commit_index, snap.idx);
    _apply_index = std::max(_apply_index, snap.idx);
    _raft_commitlog.forget_up_to(snap.idx);
    rgslog.debug("installed snapshot for group_id={}: idx={}, term={}", _group_id, snap.idx, snap.term);
    // Nothing may fail here: the caller would take the row as not written.
}

future<> raft_groups_storage::store_log_entries(const std::vector<raft::log_entry_ptr>& entries) {
    return _raft_commitlog.store_log_entries(entries, _commit_index);
}

future<> raft_groups_storage::truncate_log(raft::index_t idx) {
    // Nothing to do: see the declaration.
    return make_ready_future<>();
}

future<> raft_groups_storage::abort() {
    return make_ready_future<>();
}

db::rp_handle raft_groups_storage::pin_target_table_for_apply(raft::index_t idx) {
    return _raft_commitlog.pin_target_table_for_apply(idx);
}

db::rp_handle raft_groups_storage::pin_raft_groups_for_apply(raft::index_t idx) {
    return _raft_commitlog.pin_raft_groups_for_apply(idx);
}

void raft_groups_storage::note_applied(raft::index_t idx) {
    _apply_index = std::max(_apply_index, idx);
    maybe_release();
}

void raft_groups_storage::release_all() {
    _raft_commitlog.release_all();
}

api::timestamp_type raft_groups_storage::newest_applied_seal() const noexcept {
    const auto& promoted = _ledger.promoted_seal();
    for (const auto& seal : _ledger.seals() | std::views::reverse) {
        if (seal.idx <= _apply_index) {
            return seal.ts;
        }
    }
    return promoted ? promoted->ts : api::min_timestamp;
}

void raft_groups_storage::note_write(uint64_t bytes) {
    const bool was_due = _unsealed.bytes >= seal_bytes;
    _unsealed.bytes += bytes;
    if (_request_seal && !was_due && _unsealed.bytes >= seal_bytes) {
        _request_seal();
    }
    if (!_unsealed.first_applied_at) {
        _unsealed.first_applied_at = lowres_clock::now();
    }
}

void raft_groups_storage::mark_segment_closed(db::replay_position pos) noexcept {
    _raft_commitlog.mark_segment_closed(pos);
    maybe_release();
}

void raft_groups_storage::maybe_release() noexcept {
    if (_updating_snapshot) {
        return;
    }
    while (auto* record = _raft_commitlog.front_releasable(_commit_index, _apply_index)) {
        write_snapshot_descriptor(*record);
        _raft_commitlog.pop_released();
    }
}

void raft_groups_storage::write_snapshot_descriptor(segment_record& record) noexcept {
    // A record carrying no configuration of its own re-persists the current one:
    // the descriptor is written whole, and a group's membership stays known even
    // when the last segment held no configuration entry.
    if (const auto* last_configuration = record.last_conf()) {
        _snapshot_config = *last_configuration;
    }

    auto schema = db::system_keyspace::raft_groups();
    mutation m(schema, _row_key);
    // No clustering key: the whole row is one clustered row at the empty key.
    const auto ckey = clustering_key::make_empty();
    const api::timestamp_type ts = next_raft_groups_row_timestamp();
    m.set_clustered_cell(ckey, "snapshot_idx", data_value(int64_t(record.max_index.value())), ts);
    m.set_clustered_cell(ckey, "snapshot_term", data_value(int64_t(record.max_term().value())), ts);
    m.set_clustered_cell(ckey, "snapshot_config", data_value(serialize_config(_snapshot_config)), ts);
    m.partition().clustered_row(*schema, ckey).apply(row_marker(ts));

    // Read before the apply below, which empties record.ref.
    const auto segment = record.segment();
    // Synchronous and IO-free, straight into the raft_groups memtable, whose flush
    // frees the reference.
    _db.find_column_family(_raft_groups_table_id).apply(m, std::move(record.ref));
    rgslog.debug("released record for group_id={}: segment={}, snapshot=({}, {})",
            _group_id, segment, record.max_index, record.max_term());
}

future<std::optional<raft_groups_storage::persisted_descriptor>> raft_groups_storage::load_descriptor(
        cql3::query_processor& qp, raft::group_id gid, shard_id shard) {
    static const auto load_cql = format(
            "SELECT snapshot_idx, snapshot_term, snapshot_config, seals, promoted_seal, "
            "truncated_at, last_truncate_request_id, truncate_index, sstables_to_delete, received_snapshot_idx FROM system.{} "
            "WHERE shard = ? AND group_id = ? LIMIT 1",
            db::system_keyspace::RAFT_GROUPS);
    auto result = co_await qp.execute_internal(load_cql, {int16_t(shard), gid.id},
            cql3::query_processor::cache_internal::yes);
    // snapshot_idx being present is what marks the group as bootstrapped.
    if (result->empty() || !result->one().has("snapshot_idx")) {
        co_return std::nullopt;
    }
    const auto& row = result->one();
    persisted_descriptor ret;
    ret.idx = raft::index_t(row.get_as<int64_t>("snapshot_idx"));
    ret.term = raft::term_t(row.get_or<int64_t>("snapshot_term", 0));
    if (row.has("snapshot_config")) {
        ret.config = cql3::ser::deserialize_blob_as<raft::configuration>(row, "snapshot_config");
    }
    ret.truncate.truncated_at = row.get_or<int64_t>("truncated_at", ret.truncate.truncated_at);
    ret.truncate.last_truncate_request_id = row.get_or<utils::UUID>("last_truncate_request_id", ret.truncate.last_truncate_request_id);
    ret.truncate.truncate_index = raft::index_t(row.get_or<int64_t>("truncate_index", ret.truncate.truncate_index.value()));
    ret.ledger.seed_seals(row);
    ret.sstables_to_delete = read_sstables_to_delete(row);
    ret.received_snapshot_idx = raft::index_t(row.get_or<int64_t>("received_snapshot_idx", 0));
    co_return ret;
}

future<> raft_groups_storage::store_descriptor(cql3::query_processor& qp, raft::group_id gid, shard_id shard,
        raft::index_t idx, raft::term_t term, const raft::configuration& config) {
    static const auto store_cql = format(
            "INSERT INTO system.{} (shard, group_id, snapshot_idx, snapshot_term, snapshot_config) "
            "VALUES (?, ?, ?, ?, ?) USING TIMESTAMP ?",
            db::system_keyspace::RAFT_GROUPS);
    co_await qp.execute_internal(store_cql,
            {int16_t(shard), gid.id, int64_t(idx.value()), int64_t(term.value()),
             data_value(serialize_config(config)), next_raft_groups_row_timestamp()},
            cql3::query_processor::cache_internal::yes);
}

future<> raft_groups_storage::bootstrap(raft::configuration initial_configuation, bool nontrivial_snapshot) {
    // Written by CQL: there is no record to release yet, and no group running
    // whose memtable mutation could carry the descriptor.
    const auto init_index = nontrivial_snapshot ? raft::index_t{1} : raft::index_t{0};
    _snapshot_config = std::move(initial_configuation);
    _commit_index = std::max(_commit_index, init_index);
    _apply_index = std::max(_apply_index, init_index);
    co_await store_descriptor(_qp, _group_id, _shard, init_index, raft::term_t{0}, _snapshot_config);
}

} // namespace service::strong_consistency
