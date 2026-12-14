/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#include "service/strong_consistency/raft_groups_storage.hh"

#include "cql3/untyped_result_set.hh"
#include "db/system_keyspace.hh"
#include "types/list.hh"
#include "types/map.hh"
#include "types/tuple.hh"
#include "raft/raft.hh"
#include "replica/database.hh"
#include "mutation/collection_mutation.hh"
#include "mutation/mutation.hh"
#include "mutation_query.hh"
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
#include "service/storage_proxy.hh"

#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/core/on_internal_error.hh>
#include <seastar/util/defer.hh>

#include <ranges>

namespace service::strong_consistency {

logging::logger rgslog("raft_groups_storage");

namespace {

// Serialize a raft::configuration for the system.raft_groups snapshot_config
// cell, using the IDL serializer the log entries' data variant already uses
// (idl/raft_storage.idl.hh).
bytes serialize_config(const raft::configuration& config) {
    bytes_ostream out;
    ser::serialize(out, config);
    return bytes(out.linearize());
}

raft::configuration deserialize_config(const bytes& blob) {
    auto in = ser::as_input_stream(blob);
    return ser::deserialize(in, std::type_identity<raft::configuration>());
}

// The element type of truncations_type(); make_tablet_raft_groups_schema() spells
// the same triple for the column, and a mismatch shows up on the first row read.
// thread_local: data_type is a seastar::shared_ptr with a non-atomic reference
// count, so shards must not share one instance.
data_type truncation_tuple_type() {
    static thread_local const data_type type =
            tuple_type_impl::get_instance({long_type, long_type, long_type});
    return type;
}

// Frozen list of (segment_id, from, to) tuples: a frozen collection is one
// cell, and a mutation sets one cell directly.
data_type truncations_type() {
    static thread_local const data_type type =
            list_type_impl::get_instance(truncation_tuple_type(), false);
    return type;
}

data_value serialize_truncations(const std::vector<truncation_record>& truncations) {
    const auto element = truncation_tuple_type();
    std::vector<data_value> values;
    values.reserve(truncations.size());
    for (const auto& truncation : truncations) {
        values.push_back(make_tuple_value(element, tuple_type_impl::native_type{
                data_value(int64_t(truncation.segment)),
                data_value(int64_t(truncation.from.value())),
                data_value(int64_t(truncation.to.value()))}));
    }
    return make_list_value(truncations_type(), std::move(values));
}

std::vector<truncation_record> deserialize_truncations(const managed_bytes_view& blob) {
    std::vector<truncation_record> ret;
    const auto truncation_list = value_cast<list_type_impl::native_type>(
            truncations_type()->deserialize(blob));
    ret.reserve(truncation_list.size());
    for (const auto& element : truncation_list) {
        const auto& fields = value_cast<tuple_type_impl::native_type>(element);
        ret.push_back(truncation_record{
                .segment = db::segment_id_type(value_cast<int64_t>(fields[0])),
                .from = raft::index_t(value_cast<int64_t>(fields[1])),
                .to = raft::index_t(value_cast<int64_t>(fields[2]))});
    }
    return ret;
}

} // namespace

namespace {

std::vector<raft_seal> read_seals(const cql3::untyped_result_set_row& row, const std::optional<raft_seal>& promoted) {
    if (!row.has("seals")) {
        return {};
    }
    // The map is ordered by the index, so the seals come oldest first.
    std::vector<std::pair<int64_t, int64_t>> seals;
    row.get_map_data<int64_t, int64_t>("seals", std::back_inserter(seals));
    // After a backwards clock step across a restart, a promotion's tombstones can lose
    // to the cells of the seals it promoted.
    return seals | std::views::transform([] (const auto& seal) {
        return raft_seal{.idx = raft::index_t(seal.first), .ts = api::timestamp_type(seal.second)};
    }) | std::views::filter([&] (const raft_seal& seal) {
        return !promoted || seal.idx > promoted->idx;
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

truncate_record read_truncate_record(const cql3::untyped_result_set_row& row, api::timestamp_type written_at) {
    truncate_record ret{.written_at = written_at};
    ret.truncated_at = row.get_or<int64_t>("truncated_at", ret.truncated_at);
    ret.last_truncate_request_id = row.get_or<utils::UUID>("last_truncate_request_id", ret.last_truncate_request_id);
    ret.truncate_index = raft::index_t(row.get_or<int64_t>("truncate_index", ret.truncate_index.value()));
    return ret;
}

std::unordered_set<sstables::generation_type> read_sstables_to_delete(const cql3::untyped_result_set_row& row) {
    if (!row.has("sstables_to_delete")) {
        return {};
    }
    return row.get_set<utils::UUID>("sstables_to_delete") | std::views::transform([] (utils::UUID id) {
        return sstables::generation_type(id);
    }) | std::ranges::to<std::unordered_set>();
}

mutation make_seals_mutation(raft::group_id gid, shard_id shard, collection_mutation seals) {
    auto s = db::system_keyspace::raft_groups();
    auto pk = partition_key::from_exploded(*s, {
        short_type->decompose(int16_t(shard)),
        timeuuid_type->decompose(gid.id),
    });
    mutation m(s, std::move(pk));
    m.set_clustered_cell(clustering_key::make_empty(), *s->get_column_definition("seals"), std::move(seals));
    return m;
}

// The newest write to the row, or its newest erase, all at this node's clock, so that a
// write after a restart with the clock stepped back still beats them.
// Read as a mutation, since CQL cannot tell the write time of the seals' elements.
future<api::timestamp_type> load_row_timestamp(cql3::query_processor& qp, raft::group_id gid, shard_id shard) {
    auto s = db::system_keyspace::raft_groups();
    const auto range = dht::partition_range::make_singular(dht::decorate_key(*s, partition_key::from_exploded(*s, {
        short_type->decompose(int16_t(shard)),
        timeuuid_type->decompose(gid.id),
    })));
    auto result = co_await db::system_keyspace::query_mutations(qp.proxy().get_db(),
            db::system_keyspace::NAME, db::system_keyspace::RAFT_GROUPS, range);
    auto ret = api::min_timestamp;
    for (const auto& p : result->partitions()) {
        const auto m = p.mut().unfreeze(s);
        ret = std::max(ret, m.partition().partition_tombstone().timestamp);
        const auto* row = m.partition().find_row(*s, clustering_key::make_empty());
        if (!row) {
            continue;
        }
        row->for_each_cell([&] (column_id id, const atomic_cell_or_collection& cell) {
            const auto& def = s->regular_column_at(id);
            ret = std::max(ret, def.is_atomic()
                    ? cell.as_atomic_cell(def).timestamp()
                    : cell.as_collection_mutation().last_update(*def.type));
        });
    }
    co_return ret;
}

} // namespace

mutation make_seal_mutation(raft::group_id gid, shard_id shard, const raft_seal& seal, api::timestamp_type ts) {
    collection_mutation_writer seals(tombstone{});
    seals.push_back(managed_bytes_view(long_type->decompose(int64_t(seal.idx.value()))),
            atomic_cell::make_live(*long_type, ts, long_type->decompose(int64_t(seal.ts)),
                    atomic_cell::collection_member::yes));
    return make_seals_mutation(gid, shard, std::move(seals).finish());
}

mutation make_remove_seals_mutation(raft::group_id gid, shard_id shard, std::span<const raft_seal> seals, api::timestamp_type ts) {
    collection_mutation_writer writer(tombstone{});
    const auto deleted_at = gc_clock::now();
    for (const auto& seal : seals) {
        writer.push_back(managed_bytes_view(long_type->decompose(int64_t(seal.idx.value()))),
                atomic_cell::make_dead(ts, deleted_at));
    }
    return make_seals_mutation(gid, shard, std::move(writer).finish());
}

mutation make_promote_seal_mutation(raft::group_id gid, shard_id shard, const raft_seal& seal,
        std::span<const raft_seal> seals, api::timestamp_type ts) {
    // The seals are ordered by index.
    const auto newer = std::ranges::upper_bound(seals, seal.idx, {}, &raft_seal::idx);
    auto m = make_remove_seals_mutation(gid, shard, std::span(seals.begin(), newer), ts);
    const auto& def = *m.schema()->get_column_definition("promoted_seal");
    const auto value = make_tuple_value(def.type, tuple_type_impl::native_type{
            data_value(int64_t(seal.idx.value())), data_value(int64_t(seal.ts))});
    m.set_clustered_cell(clustering_key::make_empty(), def,
            atomic_cell::make_live(*def.type, ts, def.type->decompose(value)));
    return m;
}

mutation make_replace_seals_mutation(raft::group_id gid, shard_id shard, std::span<const raft_seal> seals,
        const std::optional<raft_seal>& promoted, api::timestamp_type ts) {
    // Like a CQL assignment to a map: the old elements go with a tombstone just below the new ones.
    collection_mutation_writer writer(tombstone{ts - 1, gc_clock::now()});
    for (const auto& seal : seals) {
        writer.push_back(managed_bytes_view(long_type->decompose(int64_t(seal.idx.value()))),
                atomic_cell::make_live(*long_type, ts, long_type->decompose(int64_t(seal.ts)),
                        atomic_cell::collection_member::yes));
    }
    auto m = make_seals_mutation(gid, shard, std::move(writer).finish());
    const auto& def = *m.schema()->get_column_definition("promoted_seal");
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

void seal_ledger::seed_row_timestamp(api::timestamp_type ts) {
    _last_row_timestamp = std::max(_last_row_timestamp, ts);
}

void seal_ledger::seed_seals(const cql3::untyped_result_set_row& row) {
    _promoted_seal = read_promoted_seal(row);
    _seals = read_seals(row, _promoted_seal);
}

api::timestamp_type seal_ledger::next_row_timestamp() {
    _last_row_timestamp = std::max(api::new_timestamp(), _last_row_timestamp + 1);
    return _last_row_timestamp;
}

std::optional<mutation> seal_ledger::seal_mutation(raft::group_id gid, shard_id shard, const raft_seal& seal) {
    if (_promoted_seal && seal.idx <= _promoted_seal->idx) {
        return std::nullopt;
    }
    return make_seal_mutation(gid, shard, seal, next_row_timestamp());
}

std::optional<mutation> seal_ledger::promote_mutation(raft::group_id gid, shard_id shard, raft::index_t idx) {
    const auto it = std::ranges::find(_seals, idx, &raft_seal::idx);
    if (it == _seals.end()) {
        return std::nullopt;
    }
    return make_promote_seal_mutation(gid, shard, *it, _seals, next_row_timestamp());
}

void seal_ledger::add_seal(raft_seal seal) {
    if (_promoted_seal && seal.idx <= _promoted_seal->idx) {
        return;
    }
    if (_seals.empty() || seal.idx > _seals.back().idx) {
        _seals.push_back(seal);
    }
}

void seal_ledger::remove_seals(const raft_seal& seal) {
    std::erase_if(_seals, [&] (const raft_seal& s) { return s.idx <= seal.idx; });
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
    mutation m(s, partition_key::from_exploded(*s, {short_type->decompose(int16_t(shard)), timeuuid_type->decompose(gid.id)}));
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
            const auto ts = std::max(api::new_timestamp(), co_await load_row_timestamp(qp, gid, this_shard_id()) + 1);
            // Not flushed: a list which comes back after a crash names sstables which are gone.
            co_await apply_to_raft_groups_without_commitlog(db.local(), make_sstables_to_delete_mutation(gid, this_shard_id(), {}, sstables, ts), false);
        }
    });
}

raft_groups_storage::raft_groups_storage(cql3::query_processor& qp, replica::database& db, raft::group_id gid,
        raft::server_id server_id, shard_id shard, db::commitlog& commit_log, table_id target_table_id,
        replayed_data_per_group replayed_data, flush_request_fn request_flush)
    : _group_id(std::move(gid))
    , _server_id(std::move(server_id))
    , _qp(qp)
    , _db(db)
    , _raft_groups_table_id(db::system_keyspace::raft_groups()->id())
    , _target_table_id(target_table_id)
    , _request_flush(std::move(request_flush))
    , _raft_commitlog(_group_id, commit_log, target_table_id, _raft_groups_table_id, std::move(replayed_data))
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
    static const auto store_cql = format("INSERT INTO system.{} (shard, group_id, vote_term, vote) VALUES (?, ?, ?, ?) USING TIMESTAMP ?",
        db::system_keyspace::RAFT_GROUPS);
    return _qp.execute_internal(
        store_cql,
        {int16_t(_shard), _group_id.id, int64_t(term.value()), vote.id, next_row_timestamp()},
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
    return load_commit_idx(_qp, _group_id, _shard);
}

future<raft::index_t> raft_groups_storage::load_commit_idx(cql3::query_processor& qp, raft::group_id gid, shard_id shard) {
    co_return (co_await load_commit_idx_if_persisted(qp, gid, shard)).value_or(raft::index_t(0));
}

future<std::optional<raft::index_t>> raft_groups_storage::load_commit_idx_if_persisted(cql3::query_processor& qp,
        raft::group_id gid, shard_id shard) {
    // An empty result means the partition isn't there at all. A partition that exists but
    // has no index yet still comes back as one row, with the column unset, which is what
    // separates "nothing persisted" from "persisted, nothing committed yet".
    //
    // snapshot_idx is a safe commit index: a record is released only once every index it
    // covers is committed. snapshot_idx is usually behind what the group had committed
    // when it stopped.
    static const auto load_cql = format("SELECT snapshot_idx FROM system.{} WHERE shard = ? AND group_id = ? LIMIT 1", db::system_keyspace::RAFT_GROUPS);
    ::shared_ptr<cql3::untyped_result_set> rs = co_await qp.execute_internal(load_cql, {int16_t(shard), gid.id}, cql3::query_processor::cache_internal::yes);
    if (rs->empty()) {
        co_return std::nullopt;
    }
    co_return raft::index_t(rs->one().get_or<int64_t>("snapshot_idx", raft::index_t{}.value()));
}

future<> raft_groups_storage::erase_persisted_state(cql3::query_processor& qp, raft::group_id gid, shard_id shard) {
    // One row holds everything this shard persists about the group, so the erase is one
    // statement and cannot be left half done. Afterwards the group reads as never
    // bootstrapped, so start_raft_group() bootstraps it afresh if this shard ever hosts
    // it again.
    static const auto delete_group_cql = format("DELETE FROM system.{} USING TIMESTAMP ? WHERE shard = ? AND group_id = ?",
        db::system_keyspace::RAFT_GROUPS);
    const auto row_timestamp = co_await load_row_timestamp(qp, gid, shard);
    const auto group_timestamp = std::max(api::new_timestamp(), row_timestamp + 1);
    co_await qp.execute_internal(delete_group_cql, {group_timestamp, int16_t(shard), gid.id}, cql3::query_processor::cache_internal::yes);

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
            .start_resize_timestamp = row.get_opt<api::timestamp_type>("start_resize"),
            .end_resize_timestamp = row.get_opt<api::timestamp_type>("end_resize"),
        });
    }
    co_return ret;
}

future<truncate_record> raft_groups_storage::load_truncate_record(cql3::query_processor& qp, raft::group_id gid, shard_id shard) {
    co_return (co_await load_descriptor(qp, gid, shard)).truncate;
}

mutation make_truncate_record_mutation(raft::group_id gid, shard_id shard, const truncate_record& record, api::timestamp_type ts) {
    auto s = db::system_keyspace::raft_groups();
    mutation m(s, partition_key::from_exploded(*s, {short_type->decompose(int16_t(shard)), timeuuid_type->decompose(gid.id)}));
    // No clustering key: the whole row is one clustered row at the empty key.
    const auto ckey = clustering_key::make_empty();
    m.set_clustered_cell(ckey, "truncated_at", data_value(int64_t(record.truncated_at)), ts);
    m.set_clustered_cell(ckey, "last_truncate_request_id", data_value(record.last_truncate_request_id), ts);
    m.set_clustered_cell(ckey, "truncate_index", data_value(int64_t(record.truncate_index.value())), ts);
    return m;
}

future<> raft_groups_storage::store_truncate_record(replica::database& db, raft::group_id gid, shard_id shard,
        truncate_record& record) {
    const auto ts = std::max(api::new_timestamp(), record.written_at + 1);
    record.written_at = ts;
    const auto m = make_truncate_record_mutation(gid, shard, record, ts);
    co_await db.apply(m.schema(), freeze(m), tracing::trace_state_ptr(), db::commitlog_force_sync::yes, db::no_timeout);
}

future<raft::log_entries> raft_groups_storage::load_log() {
    return make_ready_future<raft::log_entries>(_raft_commitlog.load_log());
}

future<raft::snapshot_descriptor> raft_groups_storage::load_snapshot_descriptor() {
    // The whole descriptor is in the group's own row: one read, and the index,
    // the term and the configuration were always written together.
    static const auto load_cql = format(
            "SELECT snapshot_idx, snapshot_term, snapshot_config, truncations, seals, promoted_seal, "
            "truncated_at, last_truncate_request_id, truncate_index FROM system.{} "
            "WHERE shard = ? AND group_id = ? LIMIT 1",
            db::system_keyspace::RAFT_GROUPS);
    ::shared_ptr<cql3::untyped_result_set> result = co_await _qp.execute_internal(load_cql,
            {int16_t(_shard), _group_id.id}, cql3::query_processor::cache_internal::yes);
    // Also before a bootstrap, which must beat the erase of an earlier incarnation.
    const auto row_timestamp = co_await load_row_timestamp(_qp, _group_id, _shard);
    _ledger.seed_row_timestamp(row_timestamp);
    _truncate = truncate_record{.written_at = row_timestamp};
    if (result->empty() || !result->one().has("snapshot_idx")) {
        // No descriptor yet; groups_manager will bootstrap() the group.
        rgslog.debug("Raft group {} on shard {} has no snapshot.", _group_id, _shard);
        co_return raft::snapshot_descriptor();
    }
    const auto& row = result->one();
    raft::snapshot_descriptor snap{
        .idx = raft::index_t(row.get_or<int64_t>("snapshot_idx", 0)),
        .term = raft::term_t(row.get_or<int64_t>("snapshot_term", 0)),
        // Synthesized, not persisted: raft only checks that an id is set before
        // calling the state machine's load_snapshot(), a no-op here.
        .id = raft::snapshot_id(utils::make_random_uuid()),
    };
    if (row.has("snapshot_config")) {
        snap.config = deserialize_config(row.get_blob_unfragmented("snapshot_config"));
    }

    // Called twice before the group starts: groups_manager reads the descriptor
    // to decide whether to bootstrap, raft::server reads it again as it starts.
    // The seeding below must stay idempotent.
    _snapshot_config = snap.config;
    if (row.has("truncations")) {
        // The row already holds this, so the first release need not rewrite it.
        _persisted_truncations = deserialize_truncations(row.get_view("truncations"));
        _raft_commitlog.seed_truncations(_persisted_truncations);
    }
    _ledger.seed_seals(row);
    _truncate = read_truncate_record(row, row_timestamp);
    _commit_index = std::max(_commit_index, snap.idx);
    _apply_index = std::max(_apply_index, snap.idx);
    rgslog.debug("loaded descriptor for group_id={}: idx={}, term={}, truncations={}",
            _group_id, snap.idx, snap.term, _raft_commitlog.truncations().size());
    co_return snap;
}

future<> raft_groups_storage::store_snapshot_descriptor(const raft::snapshot_descriptor& snap, size_t preserve_log_entries) {
    return _on_snapshot_stored ? _on_snapshot_stored(snap) : make_ready_future<>();
}

future<> raft_groups_storage::update_snapshot_on_disk(raft::snapshot_descriptor snap,
        noncopyable_function<void (mutation&, api::timestamp_type)> add_to_row) {
    _updating_snapshot = true;
    auto updated = defer([this] () noexcept { _updating_snapshot = false; });

    auto truncations = _raft_commitlog.truncations();
    std::ranges::copy(_raft_commitlog.truncations_up_to(snap.idx), std::back_inserter(truncations));

    auto schema = db::system_keyspace::raft_groups();
    mutation m(schema, partition_key::from_exploded(*schema, {
        short_type->decompose(int16_t(_shard)),
        timeuuid_type->decompose(_group_id.id),
    }));
    const auto ckey = clustering_key::make_empty();
    // The truncate record has timestamps of its own.
    const api::timestamp_type ts = std::max(next_row_timestamp(), _truncate.written_at + 1);
    _ledger.seed_row_timestamp(ts);
    m.set_clustered_cell(ckey, "snapshot_idx", data_value(int64_t(snap.idx.value())), ts);
    m.set_clustered_cell(ckey, "snapshot_term", data_value(int64_t(snap.term.value())), ts);
    m.set_clustered_cell(ckey, "snapshot_config", data_value(serialize_config(snap.config)), ts);
    // The group's copies of the writes at or below the snapshot may sit in segments it
    // no longer holds, which no truncation covers. Replay must not apply them over the
    // received data.
    m.set_clustered_cell(ckey, "received_snapshot_idx", data_value(int64_t(snap.idx.value())), ts);
    if (truncations != _persisted_truncations) {
        m.set_clustered_cell(ckey, "truncations", serialize_truncations(truncations), ts);
    }
    m.partition().clustered_row(*schema, ckey).apply(row_marker(ts));
    add_to_row(m, ts);
    // Copied here: nothing may fail once the row is written.
    auto persisted_truncations = truncations;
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

    _persisted_truncations = std::move(persisted_truncations);
    _snapshot_config = std::move(snap.config);
    _commit_index = std::max(_commit_index, snap.idx);
    _apply_index = std::max(_apply_index, snap.idx);
    const auto segment_to_flush = _raft_commitlog.forget_up_to(snap.idx, std::move(truncations));
    rgslog.debug("installed snapshot for group_id={}: idx={}, term={}", _group_id, snap.idx, snap.term);
    if (segment_to_flush && _request_flush) {
        // As in maybe_release().
        try {
            _request_flush(_raft_groups_table_id, db::replay_position(*segment_to_flush + 1, 0));
        } catch (...) {
            rgslog.warn("group_id={}: flush request for segment {} failed, it stays on disk: {}",
                    _group_id, *segment_to_flush, std::current_exception());
        }
    }
    // Nothing may fail here: the caller would take the row as not written.
}

future<> raft_groups_storage::store_log_entries(const std::vector<raft::log_entry_ptr>& entries) {
    return _raft_commitlog.store_log_entries(entries, _commit_index);
}

future<> raft_groups_storage::truncate_log(raft::index_t idx) {
    _raft_commitlog.truncate_log(idx);
    return make_ready_future<>();
}

future<> raft_groups_storage::abort() {
    return make_ready_future<>();
}

db::rp_handle raft_groups_storage::pin_target_table_for_apply(raft::index_t idx) {
    // An earlier release may have failed on memtable pressure, leaving a record at the
    // front that should be gone. Retry here so a transient failure holds the segment
    // for as little time as possible. The pin below succeeds whether or not the retry
    // frees the record, because raft_commitlog::pin_target_table_for_apply() searches the queue.
    maybe_release();
    return _raft_commitlog.pin_target_table_for_apply(idx);
}

db::rp_handle raft_groups_storage::pin_raft_groups_for_apply(raft::index_t idx) {
    // Retried for the same reason as in pin_target_table_for_apply().
    maybe_release();
    return _raft_commitlog.pin_raft_groups_for_apply(idx);
}

void raft_groups_storage::note_applied(raft::index_t idx) {
    _apply_index = std::max(_apply_index, idx);
    maybe_release();
}

void raft_groups_storage::release_all() {
    // Compute before dropping the references: the queue says which
    // segments need the flush. Request after, so the references are gone when
    // the flush completes and the segment can go clean.
    const std::optional<db::replay_position> pos = _raft_commitlog.flush_position_for_release_all();
    _raft_commitlog.release_all();
    if (!pos || !_request_flush) {
        return;
    }
    try {
        _request_flush(_target_table_id, *pos);
    } catch (...) {
        rgslog.warn("group_id={}: flush request while giving up the segments failed, "
                "they stay on disk: {}", _group_id, std::current_exception());
    }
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
    _unsealed.bytes += bytes;
    if (!_unsealed.first_applied_at) {
        _unsealed.first_applied_at = lowres_clock::now();
    }
}

void raft_groups_storage::mark_segment_closed(db::replay_position pos) {
    _raft_commitlog.mark_segment_closed(pos);
    maybe_release();
}

void raft_groups_storage::maybe_release() {
    if (_updating_snapshot) {
        return;
    }
    while (auto* record = _raft_commitlog.front_releasable(_commit_index, _apply_index)) {
        // Read before the write and the pop, both of which invalidate `record`.
        // The commitlog asks a closed segment's dirty tables to flush once, in a round
        // run on disk pressure or data lifetime (see raft_commitlog::closed_up_to).
        const bool flush_round_already_ran = record->pin_table.rp() <= _raft_commitlog.closed_up_to();
        const db::segment_id_type segment = record->segment();
        // No command means apply() got no reference into this segment, so after
        // the pop the tablet table holds nothing of this group's.
        const bool has_commands = record->last_cmd().has_value();

        try {
            write_descriptor_and_purge_stale_truncations(*record);
        } catch (...) {
            // The write logged the failure and left the record in place for a retry.
            // Raft is not told: the entries are already in the commitlog, so a
            // descriptor that did not land is not a failed log write, and raft treats
            // a throw on the persistence path as fatal. Return: the front record has
            // not moved, so the loop cannot advance.
            return;
        }
        _raft_commitlog.pop_released();

        if (!flush_round_already_ran) {
            // The round is still ahead, and both tables are dirty in this
            // segment, so that one round covers every insertion the segment will get.
            continue;
        }
        if (!_request_flush) {
            // Empty only in the tests that do not check the requests; groups_manager
            // always passes a callback. This segment's round has passed and a segment
            // gets a single round, so skipping the request leaves the segment dirty
            // until something else flushes the tablet table and system.raft_groups.
            continue;
        }
        // The start of the next segment: a replay position above everything written in
        // this one, so the table cannot skip the request (see flush_request_fn).
        const auto pos = db::replay_position(segment + 1, 0);
        try {
            if (has_commands) {
                _request_flush(_target_table_id, pos);
            }
            _request_flush(_raft_groups_table_id, pos);
        } catch (...) {
            // Swallowed: a throw abandons the loop, leaving the records behind this
            // record unreleased, and raft treats an exception on the persistence path as
            // fatal. A lost request only leaves the segment on disk.
            rgslog.warn("group_id={}: flush request for segment {} failed, it stays on disk: {}",
                    _group_id, segment, std::current_exception());
        }
    }
}

void raft_groups_storage::write_descriptor_and_purge_stale_truncations(segment_record& record) {
    // Remove truncation records for segments that no longer exist, so replay does not
    // need them. Pruned here because the write below persists the truncation history.
    _raft_commitlog.purge_stale_truncations();
    // A record carrying no configuration of its own re-persists the current one:
    // the descriptor is written whole, and a group's membership stays known even
    // when the last segment held no configuration entry.
    if (auto last_configuration = record.last_conf()) {
        _snapshot_config = std::move(last_configuration->second);
    }

    auto schema = db::system_keyspace::raft_groups();
    auto pk = partition_key::from_exploded(*schema, {
        short_type->decompose(int16_t(_shard)),
        timeuuid_type->decompose(_group_id.id),
    });
    mutation m(schema, std::move(pk));
    // No clustering key: the whole row is one clustered row at the empty key.
    const auto ckey = clustering_key::make_empty();
    // Strictly increasing per group; see seal_ledger::_last_row_timestamp.
    const api::timestamp_type ts = next_row_timestamp();
    m.set_clustered_cell(ckey, "snapshot_idx", data_value(int64_t(record.max_index.value())), ts);
    m.set_clustered_cell(ckey, "snapshot_term", data_value(int64_t(record.max_term().value())), ts);
    m.set_clustered_cell(ckey, "snapshot_config", data_value(serialize_config(_snapshot_config)), ts);
    // Only when the history changed: see _persisted_truncations.
    const auto& truncations = _raft_commitlog.truncations();
    const bool rewrite_truncations = truncations != _persisted_truncations;
    if (rewrite_truncations) {
        m.set_clustered_cell(ckey, "truncations", serialize_truncations(truncations), ts);
    }

    m.partition().clustered_row(*schema, ckey).apply(row_marker(ts));

    auto& cf = _db.find_column_family(_raft_groups_table_id);
    // Cloned before the apply: apply() fails under memory pressure, and a clone in the
    // catch handler below allocates under the same pressure and loses the reference
    // for good. On the way out the spare is destroyed, undoing the clone.
    auto spare_pin = record.pin_table.clone(_raft_groups_table_id);
    try {
        // Synchronous and IO-free, straight into the raft_groups memtable.
        cf.apply(m, std::move(record.pin_raft_groups));
    } catch (...) {
        // Put the spare back so the segment stays held, and leave the record for a
        // retry. cf.apply() takes the reference in memtable::update(), past the work
        // that throws, so the move-assign usually destroys a pin_raft_groups still held.
        record.pin_raft_groups = std::move(spare_pin);
        // Rate limited per group: pin_target_table_for_apply() and note_applied() both retry the
        // write, so sustained pressure reaches this line twice per applied command.
        rgslog.log(log_level::warn, _descriptor_write_rate_limit,
                "group_id={}: writing the descriptor for segment {} failed, the record "
                "stays for a retry: {}", _group_id, record.segment(), std::current_exception());
        throw;
    }
    // Only once the mutation has landed, so a failed release cannot record a
    // history the row never received.
    if (rewrite_truncations) {
        _persisted_truncations = truncations;
    }
    rgslog.debug("released record for group_id={}: segment={}, snapshot=({}, {}), truncations={}{}",
            _group_id, record.segment(), record.max_index, record.max_term(), truncations.size(),
            rewrite_truncations ? "" : " (unchanged, not rewritten)");
}

future<raft_groups_storage::persisted_descriptor> raft_groups_storage::load_descriptor(
        cql3::query_processor& qp, raft::group_id gid, shard_id shard) {
    static const auto load_cql = format(
            "SELECT snapshot_idx, snapshot_term, snapshot_config, truncations, seals, promoted_seal, "
            "truncated_at, last_truncate_request_id, truncate_index, sstables_to_delete, received_snapshot_idx FROM system.{} "
            "WHERE shard = ? AND group_id = ? LIMIT 1",
            db::system_keyspace::RAFT_GROUPS);
    auto result = co_await qp.execute_internal(load_cql, {int16_t(shard), gid.id},
            cql3::query_processor::cache_internal::yes);
    persisted_descriptor ret;
    const auto row_timestamp = co_await load_row_timestamp(qp, gid, shard);
    ret.ledger.seed_row_timestamp(row_timestamp);
    // The next record must also beat an erase of an earlier incarnation of the row.
    ret.truncate.written_at = row_timestamp;
    if (result->empty()) {
        co_return ret;
    }
    const auto& row = result->one();
    ret.exists = true;
    ret.idx = raft::index_t(row.get_or<int64_t>("snapshot_idx", 0));
    ret.term = raft::term_t(row.get_or<int64_t>("snapshot_term", 0));
    if (row.has("snapshot_config")) {
        ret.config = deserialize_config(row.get_blob_unfragmented("snapshot_config"));
    }
    if (row.has("truncations")) {
        ret.truncations = deserialize_truncations(row.get_view("truncations"));
    }
    ret.truncate = read_truncate_record(row, row_timestamp);
    ret.ledger.seed_seals(row);
    ret.sstables_to_delete = read_sstables_to_delete(row);
    ret.received_snapshot_idx = raft::index_t(row.get_or<int64_t>("received_snapshot_idx", 0));
    co_return ret;
}

future<> raft_groups_storage::store_descriptor(cql3::query_processor& qp, raft::group_id gid, shard_id shard,
        raft::index_t idx, raft::term_t term, const raft::configuration& config,
        const std::vector<truncation_record>& truncations) {
    // Only advance: an earlier run or replay may have persisted a value at or beyond
    // this index. An equal index is a no-op even when replay computed truncation
    // records of its own. Replay derives those records from the segments it reads: a
    // crash before delete_segments() leaves the same segments to replay again, which
    // derives the same records. The boot deletes the segments before
    // groups_manager::start() starts any group. A crash during the deletion, or a
    // failed unlink, leaves a subset of them, which can derive fewer records
    // (SCYLLADB-5133). Index 0 is written anyway, so that a bootstrapped group's first
    // descriptor lands.
    auto persisted = co_await load_descriptor(qp, gid, shard);
    if (persisted.exists
            && (persisted.idx > idx || (persisted.idx == idx && idx != raft::index_t{0}))) {
        co_return;
    }
    static const auto store_cql = format(
            "INSERT INTO system.{} (shard, group_id, snapshot_idx, snapshot_term, snapshot_config, truncations) "
            "VALUES (?, ?, ?, ?, ?, ?) USING TIMESTAMP ?",
            db::system_keyspace::RAFT_GROUPS);
    co_await qp.execute_internal(store_cql,
            {int16_t(shard), gid.id, int64_t(idx.value()), int64_t(term.value()),
             data_value(serialize_config(config)), serialize_truncations(truncations),
             persisted.ledger.next_row_timestamp()},
            cql3::query_processor::cache_internal::yes);
}

future<> raft_groups_storage::bootstrap(raft::configuration initial_configuation, bool nontrivial_snapshot) {
    // The one descriptor written by CQL: there is no record to release yet, and
    // no group running whose memtable mutation could carry it.
    const auto init_index = nontrivial_snapshot ? raft::index_t{1} : raft::index_t{0};
    _snapshot_config = std::move(initial_configuation);
    _commit_index = std::max(_commit_index, init_index);
    _apply_index = std::max(_apply_index, init_index);
    static const auto store_cql = format(
            "INSERT INTO system.{} (shard, group_id, snapshot_idx, snapshot_term, snapshot_config, truncations) "
            "VALUES (?, ?, ?, ?, ?, ?) USING TIMESTAMP ?",
            db::system_keyspace::RAFT_GROUPS);
    // snapshot_idx being present is what marks the group as bootstrapped.
    co_await _qp.execute_internal(store_cql,
            {int16_t(_shard), _group_id.id, int64_t(init_index.value()), int64_t(0),
             data_value(serialize_config(_snapshot_config)),
             serialize_truncations({}), next_row_timestamp()},
            cql3::query_processor::cache_internal::yes);
}

} // namespace service::strong_consistency
