/*
 * Copyright 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <algorithm>
#include <functional>
#include <iterator>
#include <unordered_map>
#include <seastar/core/coroutine.hh>
#include <seastar/core/on_internal_error.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include "db/commitlog/commitlog.hh"
#include "db/commitlog/commitlog_entry.hh"
#include "db/config.hh"
#include "db/schema_tables.hh"
#include "db/system_keyspace.hh"
#include "db/timeout_clock.hh"
#include "mutation/frozen_mutation.hh"
#include "raft/raft.hh"
#include "replica/database.hh"
#include "schema/schema_registry.hh"
#include "serializer_impl.hh"
#include "service/strong_consistency/groups_manager.hh"
#include "service/strong_consistency/raft_groups_storage.hh"
#include "service/strong_consistency/state_machine.hh"

#include "raft_commitlog.hh"

#include "idl/commitlog.dist.hh"
#include "idl/commitlog.dist.impl.hh"
#include "idl/raft_storage.dist.hh"
#include "idl/raft_storage.dist.impl.hh"
#include "idl/strong_consistency/state_machine.dist.hh"
#include "idl/strong_consistency/state_machine.dist.impl.hh"

namespace service::strong_consistency {
namespace {
seastar::logger logger("raft_commitlog");
} // namespace

std::optional<raft::index_t> segment_record::last_cmd() const {
    // noncmd_indexes ascends, so the entries after the last command are a run
    // ending at max_index. Walk that run back: the first index not in it is the
    // last command.
    raft::index_t idx = max_index;
    for (auto it = noncmd_indexes.rbegin(); it != noncmd_indexes.rend() && *it == idx; ++it) {
        if (idx == first_index) {
            return std::nullopt;
        }
        --idx;
    }
    return idx;
}

void segment_record::trim_from(const raft::index_t idx) {
    max_index = idx - raft::index_t{1};
    // The first term run survives: a record is only clamped when first_index < idx.
    while (terms.size() > 1 && terms.back().idx >= idx) {
        terms.pop_back();
    }
    while (!configs.empty() && configs.back().first >= idx) {
        configs.pop_back();
    }
    while (!noncmd_indexes.empty() && noncmd_indexes.back() >= idx) {
        noncmd_indexes.pop_back();
    }
}

future<db::rp_handle> write_raft_batch(db::commitlog& cl, table_id raft_groups_table,
        raft::group_id group_id, raft::index_t commit_idx, const raft::log_entry_ptr_list& entries) {
    SCYLLA_ASSERT(!entries.empty());
    const commitlog_raft_batch_writer writer(group_id, commit_idx, entries);
    const auto batch_size = writer.size();
    auto handle = co_await cl.add(raft_groups_table, batch_size, db::no_timeout, db::commitlog_force_sync::yes,
            std::bind_front(&commitlog_raft_batch_writer::write, &writer));
    logger.trace("wrote raft batch: group_id={}, entries=[{}, {}], size={}, rp={}",
            group_id, entries.front()->idx, entries.back()->idx, batch_size, handle.rp());
    co_return handle;
}

void account_batch(std::deque<segment_record>& segment_queue, db::rp_handle&& handle,
        std::span<const raft::log_entry_ptr> entries) {
    if (entries.empty()) {
        return;
    }
    const raft::index_t first = entries.front()->idx;
    while (!segment_queue.empty() && segment_queue.back().max_index >= first) {
        auto& newest = segment_queue.back();
        if (newest.first_index >= first) {
            segment_queue.pop_back();
        } else {
            newest.trim_from(first);
        }
    }
    // Segment ids strictly increase, so a batch either extends the newest record
    // or starts a new one. Asserted rather than assumed: the "extend" branch below
    // would otherwise stretch the newest record over a range its segment never held.
    if (!segment_queue.empty() && handle.rp().id < segment_queue.back().segment()) {
        on_internal_error(logger, fmt::format(
                "raft batch landed in segment {}, below the newest record's segment {}",
                handle.rp().id, segment_queue.back().segment()));
    }
    if (segment_queue.empty() || handle.rp().id > segment_queue.back().segment()) {
        // Built whole before it joins the queue. A throw partway through would
        // otherwise leave a record with no reference and no terms at the front, and
        // that record passes every release gate: the next flush round would
        // persist index 0 over the group's real descriptor.
        segment_record fresh;
        fresh.ref = std::move(handle);
        fresh.first_index = first;
        fresh.terms.push_back(raft_term_and_index{.idx = first, .term = entries.front()->term});
        segment_queue.push_back(std::move(fresh));
    }
    // If the batch landed in the same segment, the record already holds the
    // segment and this batch's own handle is dropped.
    auto& record = segment_queue.back();
    record.max_index = entries.back()->idx;
    for (const auto& entry : entries) {
        if (record.terms.back().term != entry->term) {
            record.terms.push_back(raft_term_and_index{.idx = entry->idx, .term = entry->term});
        }
        if (const auto* config = std::get_if<raft::configuration>(&entry->data)) {
            record.configs.emplace_back(entry->idx, *config);
        }
        if (!std::holds_alternative<raft::command>(entry->data)) {
            record.noncmd_indexes.push_back(entry->idx);
        }
    }
}

raft_commitlog::raft_commitlog(raft::group_id group_id, db::commitlog& commit_log, table_id target_table_id,
        db::cf_id_type raft_groups_table_id, recovered_raft_log recovered)
    : _group_id(group_id)
    , _table_id(target_table_id)
    , _raft_groups_table_id(raft_groups_table_id)
    , _commit_log(commit_log)
    , _replayed_entries(std::move(recovered.entries)) {
    account_batch(_segment_queue, std::move(recovered.ref).take(), _replayed_entries);
    logger.debug("raft_commitlog group_id={}: replayed_entries={}", _group_id, _replayed_entries.size());
}

raft_commitlog::~raft_commitlog() {
    for (auto& record : _segment_queue) {
        record.detach();
    }
    logger.debug("detached the references of {} records for group_id={}",
            _segment_queue.size(), _group_id);
}

future<> raft_commitlog::store_log_entries(const std::vector<raft::log_entry_ptr>& entries,
        raft::index_t commit_idx) {
    if (entries.empty()) {
        co_return;
    }
    auto handle = co_await write_raft_batch(_commit_log, _raft_groups_table_id, _group_id, commit_idx, entries);
    // No preemption from here on: a release between the write and the accounting
    // would see a queue that does not hold the batch yet.
    account_batch(_segment_queue, std::move(handle), entries);
    logger.trace("store_log_entries: group_id={}, entries=[{}, {}], segments={}",
            _group_id, entries.front()->idx, entries.back()->idx,
            _segment_queue.size());
}

const db::rp_handle& raft_commitlog::front_ref(raft::index_t idx) const {
    if (_segment_queue.empty()) {
        on_internal_error(logger, fmt::format("no record holds idx={} for group_id={}: the queue is empty",
                idx, _group_id));
    }
    const auto& front = _segment_queue.front();
    if (idx < front.first_index || idx > front.max_index) {
        on_internal_error(logger, fmt::format(
                "idx={} is outside the front record [{}, {}] for group_id={} (segments={})",
                idx, front.first_index, front.max_index, _group_id, _segment_queue.size()));
    }
    return front.ref;
}

db::rp_handle raft_commitlog::pin_target_table_for_apply(raft::index_t idx) const {
    return front_ref(idx).clone(_table_id);
}

db::rp_handle raft_commitlog::pin_raft_groups_for_apply(raft::index_t idx) const {
    return front_ref(idx).clone(_raft_groups_table_id);
}

void raft_commitlog::mark_segment_closed(db::replay_position pos) {
    _closed_up_to = std::max(_closed_up_to, pos);
}

segment_record* raft_commitlog::front_releasable(raft::index_t commit_idx, raft::index_t apply_idx) {
    if (_segment_queue.empty()) {
        return nullptr;
    }
    auto& record = _segment_queue.front();
    // A segment is closed once no more entries can land in it. A later record in
    // the queue means a newer segment was allocated, and segments never reopen.
    // The last record has no successor and relies on the flush rounds, which name
    // only closed segments.
    const bool is_closed = _segment_queue.size() > 1
            || record.segment() <= _closed_up_to.id;
    if (!is_closed || record.max_index > commit_idx) {
        return nullptr;
    }
    if (const auto last_cmd = record.last_cmd(); last_cmd && *last_cmd > apply_idx) {
        return nullptr;
    }
    return &record;
}

void raft_commitlog::pop_released() {
    _segment_queue.pop_front();
}

db::segment_id_type raft_commitlog::newest_segment() const {
    if (_segment_queue.empty()) {
        on_internal_error(logger, fmt::format("group_id={}: no record to take the newest segment from", _group_id));
    }
    return _segment_queue.back().segment();
}

void raft_commitlog::release_all() {
    // Destroying the handles decrements the segments' use counts, and the emptied
    // queue leaves the destructor nothing to detach.
    const auto released = _segment_queue.size();
    _segment_queue.clear();
    logger.debug("released the references of {} records for group_id={}", released, _group_id);
}

raft::log_entries raft_commitlog::load_log() {
    auto entries = std::exchange(_replayed_entries, {});
    return raft::log_entries(std::make_move_iterator(entries.begin()), std::make_move_iterator(entries.end()));
}

static seastar::logger replay_logger("raft_commitlog_replay");

namespace {
// Build a mapping from group_id to the raft groups this shard hosts.
//
// The ownership test is what keeps replay from applying a group's entries into a tablet
// that has moved away: the group still exists in tablet metadata - it lives on its other
// replicas - so its presence there says nothing about whether this shard should be
// replaying it. hosts_raft_group() is the same rule the running group is torn down by,
// which is what matters: a replica that has stopped hosting the group has already given
// up its segment references, so a wider test here would try to recover a log whose
// segments are being reclaimed. A replica in the middle of joining still answers yes, so
// it replays what it received before the restart.
//
// Tablet metadata is not older here than it was at the crash: it is kept in the schema
// commitlog, which is replayed before this one.
std::unordered_map<raft::group_id, raft_replay_consumer::hosted_group> build_hosted_groups_map(replica::database& db) {
    const auto token_metadata = db.get_shared_token_metadata().get();
    const auto& tm = *token_metadata;
    if (!tm.get_my_id()) {
        // Every answer below is "this shard holds no replica" without our own host id, so
        // replay would silently discard committed entries that were never flushed. The id
        // reaches the topology config early in boot, long before replay, so an absent one
        // means the boot sequence changed under us. Fail loudly instead.
        on_internal_error(replay_logger, "building the raft replay consumer before the local host id is known");
    }
    const auto this_replica = locator::tablet_replica {
        .host = tm.get_my_id(),
        .shard = this_shard_id()
    };

    std::unordered_map<raft::group_id, raft_replay_consumer::hosted_group> result;
    const auto& tablets = tm.tablets();
    for (const auto& [tid, _] : tablets.all_table_groups()) {
        const auto& tablet_map = tablets.get_tablet_map(tid);
        if (!tablet_map.has_raft_info()) {
            continue;
        }
        for (const auto& tablet_id : tablet_map.tablet_ids()) {
            if (!service::strong_consistency::hosts_raft_group(
                        tablet_map.get_tablet_info(tablet_id),
                        tablet_map.get_tablet_transition_info(tablet_id), this_replica)) {
                continue;
            }
            const auto gid = tablet_map.get_tablet_raft_info(tablet_id).group_id;
            result.emplace(gid, raft_replay_consumer::hosted_group{
                    .tablet = locator::global_tablet_id{.table = tid, .tablet = tablet_id},
                    .last_token = tablet_map.get_last_token(tablet_id)});
        }
    }
    return result;
}

// Refuses the boot: the indexes `from` to `to` of the group's log are in no segment.
// The commitlog deletes a shard's segments oldest first, so only a segment file lost
// outside of it leaves such a hole.
[[noreturn]] void on_missing_entries(raft::group_id group_id, raft::index_t from, raft::index_t to) {
    on_internal_error(replay_logger, fmt::format(
            "cannot replay the raft log: group {} is missing indexes {} to {}. They were in a "
            "segment file that is no longer there, and starting would hand raft a holed log. "
            "Recovering means restoring the segment files that held them, or rebuilding this "
            "replica once they are gone for good", group_id, from, to));
}
} // anonymous namespace

struct raft_replay_consumer::group_state {
    // `row` is the group's row as read at the group's first batch.
    group_state(const hosted_group& hosted,
            const raft_groups_storage::persisted_descriptor& row);

    const locator::global_tablet_id tablet;

    // snapshot_idx of the group's row.
    const raft::index_t row_idx;
    // The latest commit index read from a batch header.
    raft::index_t commit_idx{0};
    // The last index of the latest batch: where the log read so far ends. 0
    // until the first batch is read.
    raft::index_t top{0};

    // The last entry applied in this pass.
    raft::index_t applied_idx{0};
    raft::term_t applied_term{0};
    // Set at the first committed entry that cannot be applied yet. Nothing of the
    // group is applied from then on, see raft_replay_consumer.
    bool apply_stopped = false;
    // The newest configuration applied in this pass, or the row's if there was
    // none above the row's index; and the index it belongs to.
    raft::configuration config;
    raft::index_t config_idx{0};

    // The entries above commit_idx, ascending and without gaps. Applied entries
    // leave at the front, replaced ones at the back.
    raft::log_entries buf;

    // The last truncate the group applied: the row's record, advanced by the
    // truncates applied in this pass.
    truncate_record truncate;
    // The row's schema_changes list, plus the schema_changed entries applied above
    // the row's index in this pass.
    std::vector<schema_changed_record> schema_changes;
    // The segment of the latest batch. No entry read is in a later one.
    db::segment_id_type segment{0};

    uint64_t applied = 0;
    uint64_t replaced = 0;
};

raft_replay_consumer::group_state::group_state(const hosted_group& hosted,
        const raft_groups_storage::persisted_descriptor& row)
    : tablet(hosted.tablet)
    , row_idx(row.idx)
    , applied_term(row.term)
    , config(row.config)
    , config_idx(row.idx)
    , truncate(row.truncate)
    , schema_changes(row.schema_changes)
{}

raft_replay_consumer::raft_replay_consumer(replica::database& db, cql3::query_processor& qp,
        db::system_keyspace& sys_ks)
    : _db(db)
    , _qp(qp)
    , _hosted_groups(build_hosted_groups_map(db))
    , _sys_ks(sys_ks)
{}

raft_replay_consumer::~raft_replay_consumer() = default;

const raft_replay_consumer::hosted_group* raft_replay_consumer::find_hosted_group(raft::group_id group_id) const {
    const auto it = _hosted_groups.find(group_id);
    return it == _hosted_groups.end() ? nullptr : &it->second;
}

future<bool> raft_replay_consumer::apply_committed(raft::group_id group_id, group_state& group,
        const raft::log_entry_ptr& entry) {
    // An entry is applied right after what is accounted for: the row's index, or
    // the last entry applied. The indexes in between are committed, and a later
    // batch may still bring them: the tail that a replay which stopped applying
    // rewrote, read after old segments that a crash during their deletion left
    // behind. finalize() refuses the boot if no batch does.
    const auto accounted = std::max(group.row_idx, group.applied_idx);
    if (entry->idx > accounted + raft::index_t{1}) {
        replay_logger.info("group {}: entry {} does not follow entry {}, the last one accounted for",
                group_id, entry->idx, accounted);
        co_return false;
    }
    if (std::holds_alternative<raft::configuration>(entry->data)) {
        // The row's configuration belongs to the row's index, so only a configuration
        // entry at or above that index replaces it.
        if (entry->idx >= group.config_idx) {
            group.config = std::get<raft::configuration>(entry->data);
            group.config_idx = entry->idx;
        }
        co_return true;
    }
    if (!std::holds_alternative<raft::command>(entry->data)) {
        co_return true;
    }
    // No write below carries a segment reference: every memtable is flushed before
    // the replayed segments are deleted.
    auto cmd = detail::deserialize_raft_command(entry);
    if (auto* marker = std::get_if<resize_marker>(&cmd.change)) {
        replay_logger.debug("group {}: replaying the {} marker", group_id, marker->kind);
        auto m = make_resize_marker_mutation(group_id, this_shard_id(), *marker);
        co_await _db.apply_in_memory(m, m.schema()->table(), db::rp_handle(), db::no_timeout);
    } else if (auto* changed = std::get_if<schema_changed>(&cmd.change)) {
        // The row already lists the versions announced at or below its index.
        if (entry->idx > group.row_idx) {
            replay_logger.debug("group {}: replaying the announcement of schema version {} at {}",
                    group_id, changed->version, entry->idx);
            // finalize() sets the segment.
            apply_schema_changed(group.schema_changes, {.change = std::move(*changed)});
        }
    } else if (auto* write = std::get_if<write_mutation>(&cmd.change)) {
        // The write is looked up by its version, not applied under the last schema_changed:
        // the writes at or below the row's index come without the entries before them.
        const auto version = write->mutation.schema_version();
        const auto announced = std::ranges::find(group.schema_changes, version,
                [] (const schema_changed_record& r) { return r.change.version; });
        if (announced == group.schema_changes.end()) {
            // The state machine skips such a write under the override too.
            if (_db.get_config().strongly_consistent_tables_start_on_damaged_commitlog()) {
                replay_logger.warn("group {}: skipping the write at index {}, of schema version {} which no "
                        "schema_changed before it announced, because "
                        "strongly_consistent_tables_start_on_damaged_commitlog is set",
                        group_id, entry->idx, version);
                co_return true;
            }
            on_internal_error(replay_logger, fmt::format("group {}: the write at index {} has schema version {}, "
                    "which no schema_changed before it announced. Setting "
                    "strongly_consistent_tables_start_on_damaged_commitlog starts the node without the write",
                    group_id, entry->idx, version));
        }
        // Only an entry above the row's index can wait for the state machine: raft
        // starts its log after the row's index. The state machine applied the entries
        // at or below it, so the node had reached their group0 schema version.
        if (entry->idx > group.row_idx) {
            if (!_group0_schema_version) {
                _group0_schema_version = co_await db::schema_tables::get_group0_schema_version(_sys_ks);
            }
            if (!group0_schema_version_reached(*_group0_schema_version, announced->change)) {
                replay_logger.info("group {}: entry {} writes in schema version {}, announced at group0 schema version {}, "
                        "which this node has not reached", group_id, entry->idx, version, announced->change.group0_schema_version);
                co_return false;
            }
        }
        auto schema = upgrade_to_table_schema(_db, announced->change, write->mutation);
        co_await _db.apply_in_memory(write->mutation, std::move(schema), db::rp_handle(), db::no_timeout,
                db::noop_large_data_guardrail::instance());
    } else {
        // The same code the state machine runs, against this pass's copy of the
        // truncate record. It drops the writes applied above, like the truncate did
        // before the crash, and every later entry is applied again after it.
        co_await apply_truncate_command(_db, group.tablet, group_id, entry->idx,
                std::get<truncate_command>(cmd.change), group.truncate, db::rp_handle());
    }
    co_return true;
}

future<> raft_replay_consumer::apply_buffered(raft::group_id group_id, group_state& group, raft::index_t up_to) {
    while (!group.apply_stopped && !group.buf.empty() && group.buf.front()->idx <= up_to) {
        const auto& entry = group.buf.front();
        if (!co_await apply_committed(group_id, group, entry)) {
            group.apply_stopped = true;
            co_return;
        }
        group.applied_idx = entry->idx;
        group.applied_term = entry->term;
        ++group.applied;
        group.buf.pop_front();
        co_await seastar::coroutine::maybe_yield();
    }
}

future<> raft_replay_consumer::add_batch(::raft_commitlog_batch batch, const hosted_group& hosted,
        db::segment_id_type segment) {
    const auto group_id = batch.group_id;
    const auto commit_idx = batch.commit_idx;
    auto& entries = batch.entries;
    // Raft stores entries only when an output has some, and write_raft_batch()
    // never writes an empty batch.
    if (entries.empty()) {
        on_internal_error(replay_logger, fmt::format("group {}: a raft batch with no entries", group_id));
    }
    auto group_it = _groups.find(group_id);
    if (group_it == _groups.end()) {
        // Read once, here. The read sees the sstables and every write to the row that
        // precedes this batch in the commitlog, because replay applies each mutation
        // before it reads the next entry. Nothing read here can be later in the
        // commitlog than a batch that needs it: the row is created before the group's
        // first batch is written, and afterwards releases write the descriptor and
        // applies write the truncate record straight to the memtable, so the commitlog
        // holds no copy of those. The one descriptor that does go through the
        // commitlog is finalize()'s own. A replay that meets it only later in the
        // log computes the same index from the same batches.
        auto row = co_await raft_groups_storage::load_descriptor(_qp, group_id, this_shard_id());
        if (!row) {
            on_internal_error(replay_logger, fmt::format(
                    "group {} is hosted by this shard and has a raft batch in the commitlog, but no row in "
                    "system.raft_groups: the row is written before the group's first batch", group_id));
        }
        replay_logger.debug("group {}: row at ({}, {}), truncate_index={}",
                group_id, row->idx, row->term, row->truncate.truncate_index);
        group_it = _groups.try_emplace(group_id, hosted, *row).first;
    }
    auto& group = group_it->second;
    group.segment = segment;
    _total_entries += entries.size();

    const raft::index_t first = entries.front()->idx;
    // A header carries the commit index this node had stored when it wrote the
    // batch, not the leader's. Raft stores the entries of an output before its
    // commit index, and never replaces a committed entry, so the header is below
    // the batch's first index. The commit index never goes back while the group
    // runs, and the group restarts only through a replay, which leaves the row at
    // or above every header it read, unless it stopped applying the group. Then it
    // rewrites the log from right after the last entry applied, with that entry's
    // index as the header, and the next replay may read the rewrite after higher
    // headers. Every rewrite's header is right below its first index.
    const bool rewritten_tail = commit_idx + raft::index_t{1} == first;
    if ((commit_idx < group.commit_idx && !rewritten_tail) || commit_idx >= first) {
        on_internal_error(replay_logger, fmt::format(
                "group {}: a raft batch of indexes {} to {} carries commit index {}, after one that carried {}",
                group_id, first, entries.back()->idx, commit_idx, group.commit_idx));
    }
    // Every batch after the first one read continues the previous one or replaces
    // its end: the commitlog deletes a shard's segments oldest first, so once one
    // batch of the group is read, every later one is on disk too.
    //
    // The first batch read is not judged here. The entries before it were in
    // segments that are deleted, and two kinds of entries can be there: those at or
    // below the row's index, and the start of a tail that an earlier replay rewrote
    // before the node crashed while deleting the old segments. That tail is
    // uncommitted, unless the replay stopped applying the group. The rewritten
    // copy comes later in the commitlog. Whether anything is missing in
    // front of the first batch shows at the end, see finalize().
    if (group.top != raft::index_t{0} && first > group.top + raft::index_t{1}) {
        on_missing_entries(group_id, group.top + raft::index_t{1}, first - raft::index_t{1});
    }

    group.commit_idx = std::max(group.commit_idx, commit_idx);
    // Raft never replaces a committed entry, so every index at or below this
    // header's commit index had its current copy written before the batch and
    // already read by replay. The entries the buffer holds there are final.
    co_await apply_buffered(group_id, group, group.commit_idx);

    // What is still buffered at the batch's first index or above is replaced by it.
    // A buffered entry with the term of the batch's entry at the same index is that
    // same entry: the batch is a tail that an earlier replay rewrote before the node
    // crashed again. Only an entry raft replaced or cut off is counted.
    while (!group.buf.empty() && group.buf.back()->idx >= first) {
        const auto& old = group.buf.back();
        const auto pos = (old->idx - first).value();
        if (pos >= entries.size() || entries[pos]->term != old->term) {
            ++group.replaced;
        }
        group.buf.pop_back();
    }
    group.top = entries.back()->idx;
    group.buf.insert(group.buf.end(), std::make_move_iterator(entries.begin()), std::make_move_iterator(entries.end()));
}

future<recovered_raft_logs> raft_replay_consumer::finalize() {
    recovered_raft_logs logs;
    if (_groups.empty()) {
        co_return logs;
    }
    auto* new_commitlog_ptr = _db.commitlog();
    SCYLLA_ASSERT(new_commitlog_ptr);

    replay_logger.info("processing {} raft groups with {} total entries from commitlog replay",
            _groups.size(), _total_entries);

    const auto raft_groups_id = db::system_keyspace::raft_groups()->id();
    for (auto& [group_id, group] : _groups) {
        // Apply what is committed. Everything at or below the row's index is committed
        // too, and by now every replacement of a stale copy has been read, so what the
        // buffer still holds there is current.
        co_await apply_buffered(group_id, group, std::max(group.commit_idx, group.row_idx));

        // Raft gets what is left as its log, which must continue right after what
        // is accounted for: the row's index, or the last entry applied. A gap there
        // means a header committed entries that are in no segment. A log read that
        // ends at or below the row's index means a segment that held the rest is
        // gone: once one batch of the group is read, every later segment is on disk.
        // Checked before the row is written, so that a refused boot leaves the row
        // as the next replay needs it.
        const raft::index_t accounted = std::max(group.row_idx, group.applied_idx);
        const raft::index_t next = group.buf.empty() ? group.top + raft::index_t{1} : group.buf.front()->idx;
        if (next != accounted + raft::index_t{1}) {
            on_missing_entries(group_id, std::min(next, accounted + raft::index_t{1}),
                    std::max(next - raft::index_t{1}, accounted));
        }
        // Where raft's log starts after this replay. Passing the check means it is
        // the commit index read, unless applying stopped below it: raft hands the
        // state machine only the entries above the row's index. Above the row's
        // index the floor is the last entry applied, whose term the row takes.
        const raft::index_t floor = accounted;

        if (floor > group.row_idx) {
            // A write of a listed version, or a copy of one, may be in any segment read.
            for (auto& listed : group.schema_changes) {
                listed.segment = std::max(listed.segment, group.segment);
            }
            co_await raft_groups_storage::store_descriptor(
                    _qp, group_id, this_shard_id(), floor, group.applied_term, group.config, group.schema_changes);
        }

        replay_logger.info("group {}: floor={}, row={}, applied={}, replaced={}, in_log={}",
                group_id, floor, group.row_idx, group.applied, group.replaced, group.buf.size());
        if (group.buf.empty()) {
            continue;
        }
        // One batch in the format store_log_entries() writes, so that a reference
        // holds its record and a descriptor releases it, as after startup. Until
        // the replayed segments are deleted, a second replay reads this batch after
        // the entries it copies, and it only replaces them with themselves.
        raft::log_entry_ptr_list tail(std::make_move_iterator(group.buf.begin()),
                std::make_move_iterator(group.buf.end()));
        auto ref = co_await write_raft_batch(*new_commitlog_ptr, raft_groups_id, group_id, floor, tail);
        logs.emplace(group_id, recovered_raft_log{
            .ref = rp_holder(std::move(ref)),
            .entries = std::move(tail),
        });
    }
    _groups.clear();
    replay_logger.info("Raft groups commit log replayed data processing complete");
    co_return logs;
}

void raft_replay_consumer::on_unreadable_segment(db::segment_id_type segment) const {
    if (_hosted_groups.empty()) {
        return;
    }
    // The unread bytes may have held raft batches. A lost end of a group's log leaves
    // no evidence: the batch that would have carried the higher commit index is among
    // the unread bytes, so no index check sees a log short of entries the node
    // acknowledged.
    if (_db.get_config().strongly_consistent_tables_start_on_damaged_commitlog()) {
        replay_logger.warn("segment {} could not be read in full while this shard hosts {} "
                "strongly consistent raft group(s), and the unread bytes may have held "
                "raft batches this node acknowledged. Starting because "
                "strongly_consistent_tables_start_on_damaged_commitlog is set",
                segment, _hosted_groups.size());
        return;
    }
    throw std::runtime_error(fmt::format(
            "cannot replay the raft log: segment {} could not be read in full, and "
            "this shard hosts {} strongly consistent raft group(s). The unread bytes "
            "may have held raft batches this node acknowledged, and nothing left on "
            "disk says whether they did. Starting would hand raft a log short of "
            "committed entries. Recovering means restoring the segment file, or "
            "rebuilding this replica once it is gone for good. Setting "
            "strongly_consistent_tables_start_on_damaged_commitlog starts the node "
            "on what replay could read", segment, _hosted_groups.size()));
}

} // namespace service::strong_consistency
