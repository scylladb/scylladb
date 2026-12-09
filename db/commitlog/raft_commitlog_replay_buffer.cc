/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "replica/database.hh"
#include "db/commitlog/raft_commitlog_replay_buffer.hh"
#include "db/commitlog/commitlog.hh"
#include "db/commitlog/commitlog_entry.hh"
#include "db/config.hh"
#include "db/timeout_clock.hh"
#include "service/strong_consistency/raft_groups_storage.hh"
#include "mutation/frozen_mutation.hh"
#include "schema/schema_registry.hh"
#include "db/system_keyspace.hh"
#include "service/strong_consistency/state_machine.hh"
#include "service/strong_consistency/groups_manager.hh"
#include "serializer_impl.hh"
#include "idl/strong_consistency/state_machine.dist.hh"
#include "idl/strong_consistency/state_machine.dist.impl.hh"
#include "idl/commitlog.dist.hh"
#include "idl/commitlog.dist.impl.hh"
#include "idl/raft_storage.dist.hh"
#include "idl/raft_storage.dist.impl.hh"

#include <algorithm>
#include <iterator>
#include <unordered_map>
#include <seastar/core/coroutine.hh>
#include <seastar/core/on_internal_error.hh>
#include <seastar/coroutine/maybe_yield.hh>

namespace db {

namespace sc = service::strong_consistency;

static seastar::logger logger("raft_commitlog_replay");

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
std::unordered_map<raft::group_id, raft_commitlog_replay_buffer::hosted_group> build_hosted_groups_map(replica::database& db) {
    const auto token_metadata = db.get_shared_token_metadata().get();
    const auto& tm = *token_metadata;
    if (!tm.get_my_id()) {
        // Every answer below is "this shard holds no replica" without our own host id, so
        // replay would silently discard committed entries that were never flushed. The id
        // reaches the topology config early in boot, long before replay, so an absent one
        // means the boot sequence changed under us. Fail loudly instead.
        on_internal_error(logger, "processing the raft replay buffer before the local host id is known");
    }
    const auto this_replica = locator::tablet_replica {
        .host = tm.get_my_id(),
        .shard = this_shard_id()
    };

    std::unordered_map<raft::group_id, raft_commitlog_replay_buffer::hosted_group> result;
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
            result.emplace(gid, raft_commitlog_replay_buffer::hosted_group{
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
    on_internal_error(logger, fmt::format(
            "cannot replay the raft log: group {} is missing indexes {} to {}. They were in a "
            "segment file that is no longer there, and starting would hand raft a holed log. "
            "Recovering means restoring the segment files that held them, or rebuilding this "
            "replica once they are gone for good", group_id, from, to));
}
} // anonymous namespace

raft_commitlog_replay_buffer::group_state::group_state(const hosted_group& hosted,
        const sc::raft_groups_storage::persisted_descriptor& row)
    : tablet(hosted.tablet)
    , row_idx(row.idx)
    , applied_term(row.term)
    , config(row.config)
    , config_idx(row.idx)
    , truncate(row.truncate)
{}

raft_commitlog_replay_buffer::raft_commitlog_replay_buffer(replica::database& db, cql3::query_processor& qp,
        db::system_keyspace& sys_ks)
    : _db(db)
    , _qp(qp)
    , _schemas(db, sys_ks)
{}

const raft_commitlog_replay_buffer::hosted_group* raft_commitlog_replay_buffer::find_hosted_group(raft::group_id group_id) {
    if (!_hosted_groups) {
        _hosted_groups = build_hosted_groups_map(_db);
    }
    const auto it = _hosted_groups->find(group_id);
    return it == _hosted_groups->end() ? nullptr : &it->second;
}

future<> raft_commitlog_replay_buffer::apply_committed(raft::group_id group_id, group_state& group,
        const raft::log_entry_ptr& entry) {
    // An entry is applied right after what is accounted for: the row's index, or
    // the last entry applied. Everything up to the row's index is committed, and so
    // is this entry, so the indexes in between are committed entries in no segment.
    const auto accounted = std::max(group.row_idx, group.applied_idx);
    if (entry->idx > accounted + raft::index_t{1}) {
        on_missing_entries(group_id, accounted + raft::index_t{1}, entry->idx - raft::index_t{1});
    }
    group.applied_idx = entry->idx;
    group.applied_term = entry->term;
    ++group.applied;
    if (std::holds_alternative<raft::configuration>(entry->data)) {
        // The row's configuration belongs to the row's index, so only a configuration
        // entry at or above that index replaces it.
        if (entry->idx >= group.config_idx) {
            group.config = std::get<raft::configuration>(entry->data);
            group.config_idx = entry->idx;
        }
        co_return;
    }
    if (!std::holds_alternative<raft::command>(entry->data)) {
        co_return;
    }
    // No write below carries a segment reference: every memtable is flushed before
    // the replayed segments are deleted.
    auto cmd = sc::detail::deserialize_raft_command(entry);
    if (auto* marker = std::get_if<sc::resize_marker>(&cmd.change)) {
        logger.debug("group {}: replaying the {} marker", group_id, marker->kind);
        auto m = sc::make_resize_marker_mutation(group_id, this_shard_id(), *marker);
        co_await _db.apply_in_memory(m, m.schema()->table(), db::rp_handle(), db::no_timeout);
    } else if (auto* write = std::get_if<sc::write_mutation>(&cmd.change)) {
        auto schema = co_await _schemas.resolve_and_upgrade(write->mutation);
        co_await _db.apply_in_memory(write->mutation, std::move(schema), db::rp_handle(), db::no_timeout,
                db::noop_large_data_guardrail::instance());
    } else {
        // The same code the state machine runs, against this pass's copy of the
        // truncate record. It drops the writes applied above, like the truncate did
        // before the crash, and every later entry is applied again after it.
        co_await sc::apply_truncate_command(_db, group.tablet, group_id, entry->idx,
                std::get<sc::truncate_command>(cmd.change), group.truncate, db::rp_handle());
    }
}

future<> raft_commitlog_replay_buffer::apply_buffered(raft::group_id group_id, group_state& group, raft::index_t up_to) {
    while (!group.buf.empty() && group.buf.front()->idx <= up_to) {
        co_await apply_committed(group_id, group, group.buf.front());
        group.buf.pop_front();
        co_await seastar::coroutine::maybe_yield();
    }
}

future<> raft_commitlog_replay_buffer::add_batch(raft_commitlog_batch batch, const hosted_group& hosted) {
    const auto group_id = batch.group_id;
    const auto commit_idx = batch.commit_idx;
    auto& entries = batch.entries;
    // Raft stores entries only when an output has some, and write_raft_batch()
    // never writes an empty batch.
    if (entries.empty()) {
        on_internal_error(logger, fmt::format("group {}: a raft batch with no entries", group_id));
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
        // commitlog is finish_replay()'s own. A replay that meets it only later in the
        // log computes the same index from the same batches.
        auto row = co_await sc::raft_groups_storage::load_descriptor(_qp, group_id, this_shard_id());
        if (!row) {
            on_internal_error(logger, fmt::format(
                    "group {} is hosted by this shard and has a raft batch in the commitlog, but no row in "
                    "system.raft_groups: the row is written before the group's first batch", group_id));
        }
        logger.debug("group {}: row at ({}, {}), truncate_index={}",
                group_id, row->idx, row->term, row->truncate.truncate_index);
        group_it = _groups.try_emplace(group_id, hosted, *row).first;
    }
    auto& group = group_it->second;
    _total_entries += entries.size();

    const raft::index_t first = entries.front()->idx;
    // A header carries the commit index this node had stored when it wrote the
    // batch, not the leader's. Raft stores the entries of an output before its
    // commit index, and never replaces a committed entry, so the header is below
    // the batch's first index. The commit index never goes back while the group
    // runs, and the group restarts only through a replay, which leaves the row at
    // or above every header it read.
    if (commit_idx < group.commit_idx || commit_idx >= first) {
        on_internal_error(logger, fmt::format(
                "group {}: a raft batch of indexes {} to {} carries commit index {}, after one that carried {}",
                group_id, first, entries.back()->idx, commit_idx, group.commit_idx));
    }
    // Every batch after the first one read continues the previous one or replaces
    // its end: the commitlog deletes a shard's segments oldest first, so once one
    // batch of the group is read, every later one is on disk too.
    //
    // The first batch read is not judged here. The entries before it were in
    // segments that are deleted, and two kinds of entries can be there: those at or
    // below the row's index, and the start of an uncommitted tail that an earlier
    // replay rewrote before the node crashed while deleting the old segments. The
    // rewritten copy comes later in the commitlog. Whether anything is missing in
    // front of the first batch shows when an entry is applied, see
    // apply_committed(), and at the end, see finish_replay().
    if (group.top != raft::index_t{0} && first > group.top + raft::index_t{1}) {
        on_missing_entries(group_id, group.top + raft::index_t{1}, first - raft::index_t{1});
    }

    group.commit_idx = commit_idx;
    // Raft never replaces a committed entry, so every index at or below this
    // header's commit index had its current copy written before the batch and
    // already read by replay. The entries the buffer holds there are final.
    co_await apply_buffered(group_id, group, commit_idx);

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

future<> raft_commitlog_replay_buffer::finish_replay() {
    if (_groups.empty()) {
        co_return;
    }
    auto* new_commitlog_ptr = _db.commitlog();
    SCYLLA_ASSERT(new_commitlog_ptr);

    logger.info("processing {} raft groups with {} total entries from commitlog replay",
            _groups.size(), _total_entries);

    const auto raft_groups_id = db::system_keyspace::raft_groups()->id();
    for (auto& [group_id, group] : _groups) {
        // Where raft's log starts after this replay. Everything at or below the row's
        // index is committed too, and by now every replacement of a stale copy has
        // been read, so what the buffer still holds there is current.
        const raft::index_t floor = std::max(group.commit_idx, group.row_idx);
        co_await apply_buffered(group_id, group, floor);

        // Raft gets what is left as its log, which must continue right after what
        // is accounted for: the row's index, or the last entry applied. A gap there
        // means a header committed entries that are in no segment. A log read that
        // ends at or below the row's index means a segment that held the rest is
        // gone: once one batch of the group is read, every later segment is on disk.
        // Passing also means that what is accounted for reaches the floor, so the
        // last entry applied is the floor's when the floor is above the row's index.
        // Checked before the row is written, so that a refused boot leaves the row
        // as the next replay needs it.
        const raft::index_t accounted = std::max(group.row_idx, group.applied_idx);
        const raft::index_t next = group.buf.empty() ? group.top + raft::index_t{1} : group.buf.front()->idx;
        if (next != accounted + raft::index_t{1}) {
            on_missing_entries(group_id, std::min(next, accounted + raft::index_t{1}),
                    std::max(next - raft::index_t{1}, accounted));
        }

        if (floor > group.row_idx) {
            co_await sc::raft_groups_storage::store_descriptor(
                    _qp, group_id, this_shard_id(), floor, group.applied_term, group.config);
        }

        logger.info("group {}: floor={}, row={}, applied={}, replaced={}, in_log={}",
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
        auto ref = co_await sc::write_raft_batch(*new_commitlog_ptr, raft_groups_id, group_id, floor, tail);
        _per_group_data.emplace(group_id, sc::replayed_data_per_group {
            .ref = std::move(ref),
            .entries = std::move(tail)
        });
    }
    _groups.clear();
    logger.info("Raft groups commit log replayed data processing complete");
}

void raft_commitlog_replay_buffer::on_unreadable_segment(db::segment_id_type segment) {
    if (!_hosted_groups) {
        _hosted_groups = build_hosted_groups_map(_db);
    }
    if (_hosted_groups->empty()) {
        return;
    }
    // The unread bytes may have held raft batches. A lost end of a group's log leaves
    // no evidence: the batch that would have carried the higher commit index is among
    // the unread bytes, so no index check sees a log short of entries the node
    // acknowledged.
    if (_db.get_config().strongly_consistent_tables_start_on_damaged_commitlog()) {
        logger.warn("segment {} could not be read in full while this shard hosts {} "
                "strongly consistent raft group(s), and the unread bytes may have held "
                "raft batches this node acknowledged. Starting because "
                "strongly_consistent_tables_start_on_damaged_commitlog is set",
                segment, _hosted_groups->size());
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
            "on what replay could read", segment, _hosted_groups->size()));
}

size_t raft_commitlog_replay_buffer::detach_unclaimed() {
    const auto groups = _per_group_data.size();
    for (auto& [group_id, data] : _per_group_data) {
        data.ref.release();
    }
    _per_group_data.clear();
    return groups;
}

raft_commitlog_replay_buffer::~raft_commitlog_replay_buffer() {
    if (const auto groups = detach_unclaimed()) {
        logger.error("destroyed with the replayed entries of {} groups unclaimed: stop() did not run. "
                "Their references are detached, so the segments survive for the next replay, "
                "but this should not happen.", groups);
    }
}

future<> raft_commitlog_replay_buffer::stop() {
    if (const auto groups = detach_unclaimed()) {
        logger.info("{} groups never started; detached the references of their replayed entries "
                "so the entries can be recovered again", groups);
    }
    return make_ready_future<>();
}

} // namespace db
