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
#include "raft/raft.hh"
#include "replica/database.hh"
#include "types/list.hh"
#include "types/tuple.hh"
#include "utils/UUID.hh"
#include "utils/UUID_gen.hh"
#include "utils/log.hh"

#include "serializer.hh"
#include "idl/raft_storage.dist.hh"
#include "idl/mutation.dist.hh"
#include "serializer_impl.hh"
#include "idl/raft_storage.dist.impl.hh"
#include "idl/mutation.dist.impl.hh"

#include "cql3/query_processor.hh"

#include <seastar/core/coroutine.hh>

namespace service::strong_consistency {

logging::logger rgslog("raft_groups_storage");

static thread_local api::timestamp_type last_raft_groups_row_timestamp = api::min_timestamp;

api::timestamp_type next_raft_groups_row_timestamp() {
    last_raft_groups_row_timestamp = std::max(api::new_timestamp(), last_raft_groups_row_timestamp + 1);
    return last_raft_groups_row_timestamp;
}

void seed_raft_groups_row_timestamp(const replica::database& db) {
    const auto& table = db.find_column_family(db::system_keyspace::raft_groups()->id());
    const auto stored = table.get_max_timestamp_for_token_range(dht::token_range::make_open_ended_both_sides());
    if (stored) {
        last_raft_groups_row_timestamp = std::max(last_raft_groups_row_timestamp, *stored);
    }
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

// The type of the schema_changes column: a frozen list of (version, column_mapping,
// group0_schema_version, segment), so a release sets it as one cell. The mapping is
// serialized as in a schema_changed log entry (idl/mutation.idl.hh).
data_type schema_changes_type() {
    return db::system_keyspace::raft_groups()->get_column_definition("schema_changes")->type;
}

data_value serialize_schema_changes(const std::vector<schema_changed_record>& records) {
    const auto list = schema_changes_type();
    const auto element = static_pointer_cast<const list_type_impl>(list)->get_elements_type();
    std::vector<data_value> values;
    values.reserve(records.size());
    for (const auto& record : records) {
        bytes_ostream mapping;
        ser::serialize(mapping, record.change.mapping);
        values.push_back(make_tuple_value(element, tuple_type_impl::native_type{
                data_value(record.change.version.uuid()),
                data_value(bytes(mapping.linearize())),
                data_value(record.change.group0_schema_version.uuid()),
                data_value(int64_t(record.segment))}));
    }
    return make_list_value(list, std::move(values));
}

std::vector<schema_changed_record> deserialize_schema_changes(const managed_bytes_view& blob) {
    std::vector<schema_changed_record> ret;
    const auto list = value_cast<list_type_impl::native_type>(schema_changes_type()->deserialize(blob));
    ret.reserve(list.size());
    for (const auto& element : list) {
        const auto& fields = value_cast<tuple_type_impl::native_type>(element);
        auto mapping = ser::as_input_stream(value_cast<bytes>(fields[1]));
        ret.push_back(schema_changed_record{
                .change = schema_changed{
                        .version = table_schema_version(value_cast<utils::UUID>(fields[0])),
                        .mapping = ser::deserialize(mapping, std::type_identity<column_mapping>()),
                        .group0_schema_version = table_schema_version(value_cast<utils::UUID>(fields[2]))},
                .segment = db::segment_id_type(value_cast<int64_t>(fields[3]))});
    }
    return ret;
}

// How many records at the front of `records` have no write left in a segment file.
// `oldest_segment` is the oldest file a crash would replay. The version in effect is
// never counted.
size_t count_stale_schema_changes(const std::vector<schema_changed_record>& records,
        db::segment_id_type oldest_segment) {
    // The writes of records[i]'s version are in segments up to records[i + 1].segment.
    size_t stale = 0;
    while (stale + 1 < records.size() && records[stale + 1].segment < oldest_segment) {
        ++stale;
    }
    return stale;
}

} // namespace

void apply_schema_changed(std::vector<schema_changed_record>& records, schema_changed_record record) {
    if (!records.empty() && records.back().change.version == record.change.version) {
        return;
    }
    // Versions interleave while writes built before an ALTER TABLE are in flight, so a
    // version announced again moves to the end, as the one in effect.
    std::erase_if(records, [&] (const schema_changed_record& r) { return r.change.version == record.change.version; });
    records.push_back(std::move(record));
}

raft_groups_storage::raft_groups_storage(cql3::query_processor& qp, replica::database& db, raft::group_id gid,
        raft::server_id server_id, shard_id shard, db::commitlog& commit_log, table_id target_table_id,
        recovered_raft_log recovered)
    : _group_id(std::move(gid))
    , _server_id(std::move(server_id))
    , _row_key(make_row_key(_group_id, shard))
    , _qp(qp)
    , _db(db)
    , _raft_groups_table_id(db::system_keyspace::raft_groups()->id())
    , _raft_commitlog(_group_id, commit_log, target_table_id, _raft_groups_table_id, std::move(recovered))
{
    rgslog.trace("Creating raft_groups_storage for group_id={}, server_id={}, shard={}", _group_id, _server_id, shard);
    if (shard > std::numeric_limits<int16_t>::max()) {
        // The shard should fit in int16_t since that's the column type (smallint) we use in the Raft tables
        on_internal_error(rgslog, fmt::format("Shard value {} exceeds maximum allowed {}", shard, std::numeric_limits<int16_t>::max()));
    }
    _shard = static_cast<uint16_t>(shard);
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
    _persisted_schema_changes = std::move(row->schema_changes);
    _commit_index = std::max(_commit_index, snap.idx);
    _apply_index = std::max(_apply_index, snap.idx);
    rgslog.debug("loaded descriptor for group_id={}: idx={}, term={}", _group_id, snap.idx, snap.term);
    co_return snap;
}

future<> raft_groups_storage::store_snapshot_descriptor(const raft::snapshot_descriptor& snap, size_t preserve_log_entries) {
    // Nothing to do: see the declaration.
    return make_ready_future<>();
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

void raft_groups_storage::note_schema_changed(raft::index_t idx, const schema_changed& change) {
    // The record holding `idx` is in the queue until note_applied(idx) releases it.
    _applied_schema_changes.push_back({idx, {.change = change, .segment = _raft_commitlog.newest_segment()}});
}

void raft_groups_storage::release_all() {
    _raft_commitlog.release_all();
}

void raft_groups_storage::mark_segment_closed(db::replay_position pos) noexcept {
    _raft_commitlog.mark_segment_closed(pos);
    maybe_release();
}

void raft_groups_storage::maybe_release() noexcept {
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
    // The schema_changed entries at or below the new snapshot_idx join the list. Those
    // above it are applied again after a restart, starting from the list's last version,
    // so they wait for a later release.
    bool announced = false;
    for (; !_applied_schema_changes.empty() && _applied_schema_changes.front().idx <= record.max_index;
            _applied_schema_changes.pop_front()) {
        apply_schema_changed(_persisted_schema_changes, std::move(_applied_schema_changes.front().record));
        announced = true;
    }
    const auto stale = count_stale_schema_changes(_persisted_schema_changes, _raft_commitlog.oldest_segment());
    _persisted_schema_changes.erase(_persisted_schema_changes.begin(), _persisted_schema_changes.begin() + stale);
    if (announced || stale > 0) {
        m.set_clustered_cell(ckey, "schema_changes", serialize_schema_changes(_persisted_schema_changes), ts);
    }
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
            "SELECT snapshot_idx, snapshot_term, snapshot_config, "
            "truncated_at, last_truncate_request_id, truncate_index, schema_changes FROM system.{} "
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
    if (row.has("schema_changes")) {
        ret.schema_changes = deserialize_schema_changes(row.get_view("schema_changes"));
    }
    co_return ret;
}

future<> raft_groups_storage::store_descriptor(cql3::query_processor& qp, raft::group_id gid, shard_id shard,
        raft::index_t idx, raft::term_t term, const raft::configuration& config,
        const std::vector<schema_changed_record>& schema_changes) {
    static const auto store_cql = format(
            "INSERT INTO system.{} (shard, group_id, snapshot_idx, snapshot_term, snapshot_config, schema_changes) "
            "VALUES (?, ?, ?, ?, ?, ?) USING TIMESTAMP ?",
            db::system_keyspace::RAFT_GROUPS);
    co_await qp.execute_internal(store_cql,
            {int16_t(shard), gid.id, int64_t(idx.value()), int64_t(term.value()),
             data_value(serialize_config(config)),
             // Null stands for an empty list.
             schema_changes.empty() ? data_value::make_null(schema_changes_type()) : serialize_schema_changes(schema_changes),
             next_raft_groups_row_timestamp()},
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
