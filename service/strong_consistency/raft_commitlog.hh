/*
 * Copyright 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once
#include "raft/raft.hh"
#include "db/commitlog/commitlog.hh"
#include "utils/chunked_vector.hh"
#include <deque>
#include <optional>
#include <span>

namespace service::strong_consistency {

struct raft_term_and_index {
    raft::index_t idx{0};
    raft::term_t term{0};
};

// One record per commitlog segment holding this group's entries.
struct segment_record {
    // The reference the record's first batch was written with, accounted to
    // system.raft_groups. It alone keeps the segment for this group. The references
    // handed to applied commands are clones of it, and the release moves it into
    // the descriptor mutation.
    db::rp_handle ref;
    // Index range of this group's entries in the segment, both ends inclusive.
    raft::index_t first_index{0};
    raft::index_t max_index{0};
    // (index, term) runs, ascending: the term of the entry at any index in
    // [first_index, max_index] is the term of the last run at or below it.
    utils::chunked_vector<raft_term_and_index> terms;
    // Configurations this record's entries carried, in index order.
    utils::chunked_vector<std::pair<raft::index_t, raft::configuration>> configs;
    // Indexes of the dummy and configuration entries.
    utils::chunked_vector<raft::index_t> noncmd_indexes;

    db::segment_id_type segment() const {
        return ref.rp().id;
    }

    // Term of the entry at `max_index`, the term persisted with that index.
    raft::term_t max_term() const {
        return terms.empty() ? raft::term_t{0} : terms.back().term;
    }

    // Highest command index in [first_index, max_index]; disengaged for a
    // record holding only dummies and configurations.
    std::optional<raft::index_t> last_cmd() const;

    // The newest configuration the record's entries carried, nullptr if none did.
    const raft::configuration* last_conf() const {
        return configs.empty() ? nullptr : &configs.back().second;
    }

    // Drop everything at or above `idx` after a truncation, and clamp `max_index`.
    void trim_from(raft::index_t idx);

    // Give up the reference without decrementing, so the segment outlives this
    // record and the next replay reads it. Shutdown paths only.
    void detach() {
        ref.release();
    }
};

// What commitlog replay hands a starting group: its uncommitted entries, and the
// reference of the one batch replay rewrote them as. No entries, no reference.
struct replayed_data_per_group {
    db::rp_handle ref;
    raft::log_entry_ptr_list entries;
};

// Bounds on a group's log. raft's add_entry() rejects a command over
// raft_max_command_size, fsm's log_limiter_semaphore holds a leader's accounted log
// at raft_max_log_size, and a follower's log may exceed that by
// raft_snapshot_trailing_size. A batch is a part of a log.
inline constexpr size_t raft_max_log_size = 20 * 1024 * 1024;
inline constexpr size_t raft_max_command_size = 100 * 1024;
inline constexpr size_t raft_snapshot_trailing_size = 1 * 1024 * 1024;

// Write `entries` to `cl` under `raft_groups_table` as one raft batch carrying
// `commit_idx`, and return the reference that write produced. `entries` must not
// be empty. The batch is one commitlog entry whatever its size: the commitlog
// spreads an entry too large for one segment over several, and the returned
// reference is on the first of them. The later ones are newer, and the commitlog
// deletes a segment only after every older one, so the first one keeps them all.
future<db::rp_handle> write_raft_batch(db::commitlog& cl, table_id raft_groups_table,
        raft::group_id group_id, raft::index_t commit_idx, const raft::log_entry_ptr_list& entries);

// Fold a written batch into `segment_queue`.
//
// A batch that starts at or below the newest index held replaces everything from
// its first index on: raft truncated its log there before writing the batch. The
// records holding only replaced entries are dropped with their references, and the
// one straddling the batch's first index is clamped. This happens here, after the
// batch is durable, and not when raft announces the truncation: until then the
// replaced entries are the only copy of that part of the log on disk.
//
// The batch then extends the newest record, or starts a new one when it landed in
// a segment new to the group.
void account_batch(std::deque<segment_record>& segment_queue, db::rp_handle&& handle,
        std::span<const raft::log_entry_ptr> entries);

// One group's raft log in the commitlog: which segments hold it, what index range
// each holds, and which references keep them. raft_groups_storage owns the group's
// row and the raft::persistence interface, and asks raft_commitlog what may be
// released.
//
// A lifetime of a segment containing a SC record:
//
//  WRITE        store_log_entries(entries, commit_idx)
//    |            `- write_raft_batch --> commitlog.add(force_sync=yes)
//    |                 one batch = one commitlog entry = ONE position
//    v            `- account_batch --> new record, or extend the newest
//  +------------------------------------------------------------------+
//  | segment held by: the record's ref (under system.raft_groups)     |
//  +------------------------------------------------------------------+
//    |
//    +- COMMIT  store_commit_idx(i) --> _commit_index --> maybe_release()
//    |            no IO at all
//    |
//    +- APPLY   state_machine::apply()
//    |            a write:    ref.clone(tablet table) --> the TABLET TABLE's
//    |                        memtable
//    |            a marker or a truncate: ref.clone(raft_groups) --> the
//    |                        raft_groups memtable, with the cells it writes
//    |            note_applied(idx) --> _apply_index --> maybe_release()
//    |
//    +- CLOSE   commitlog round --> groups_manager handler
//    |            --> mark_segment_closed(pos) --> maybe_release()
//    v
//  RELEASE GATE  front_releasable(commit_idx, apply_idx)
//  +------------------------------------------------------------------+
//  | closed     size()>1  OR  segment <= the last reported round      |
//  | committed  max_index <= commit_idx                               |
//  | applied    !last_cmd()  OR  *last_cmd() <= apply_idx             |
//  +------------------------------------------------------------------+
//    | all three
//    v
//  WRITE DESCRIPTOR  mutation --> system.raft_groups memtable
//    |                 snapshot_idx  = max_index
//    |                 snapshot_term = max_term()
//    |                 snapshot_config
//    |                 carrying ref  <== MOVED IN
//    v
//  pop_released()    record destroyed
//  +------------------------------------------------------------------+
//  | segment now held ONLY by memtable contents:                      |
//  |   tablet table  <- the per-command clones                        |
//  |   raft_groups   <- the descriptor's ref, the marker and truncate |
//  |                    clones                                        |
//  +------------------------------------------------------------------+
//    |
//    v
//  THE MEMTABLES FLUSH --> refcount 0 --> the segment is deleted once every
//                                         older segment of the shard is
class raft_commitlog {
    const raft::group_id _group_id;
    // The tablet's own table, which the per-command references handed to apply()
    // are accounted to.
    const db::cf_id_type _table_id;
    // system.raft_groups: batches are written under it, so every record's
    // reference is accounted to it.
    const db::cf_id_type _raft_groups_table_id;
    db::commitlog& _commit_log;

    // One record per segment this group has entries in, oldest first.
    std::deque<segment_record> _commitlog_segment_queue;
    // Furthest flush-round position reported through mark_segment_closed(). A
    // round is the commitlog asking the dirty tables of its closed segments to
    // flush, so every segment at or below this position's is closed. Empty until
    // the first round; until then only a newer record tells that a segment closed.
    db::replay_position _closed_up_to;
    raft::log_entry_ptr_list _replayed_entries;

    // The reference of the record holding `idx`, which must be the front one.
    const db::rp_handle& front_ref(raft::index_t idx) const;

public:
    raft_commitlog(raft::group_id group_id, db::commitlog& commit_log, table_id target_table_id,
        db::cf_id_type raft_groups_table_id, replayed_data_per_group replayed_data);
    ~raft_commitlog();

    // Write the entries as one batch (see write_raft_batch) and account it.
    future<> store_log_entries(const std::vector<raft::log_entry_ptr>& entries, raft::index_t commit_idx);

    // Another reference to the segment holding `idx`, accounted to the tablet's
    // table, for the memtable the applied mutation goes into. The reference sits at
    // the segment start; retention counts per segment, so the count is exact.
    //
    // `idx` must be in the front record. Commands apply in index order and
    // raft_groups_storage releases a record as soon as its last command is
    // applied, so the command being applied is always there.
    db::rp_handle pin_target_table_for_apply(raft::index_t idx) const;
    // Like pin_target_table_for_apply(), but accounted to system.raft_groups, for
    // an entry whose apply writes to the group's row there: a resize marker or a
    // truncate.
    db::rp_handle pin_raft_groups_for_apply(raft::index_t idx) const;

    // Report a flush round's position: every segment at or below its segment is
    // closed.
    void mark_segment_closed(db::replay_position pos);

    // The oldest record that may now be released, or nullptr. Ownership stays
    // here: the caller persists the descriptor, moving the record's ref out, then
    // calls pop_released().
    segment_record* front_releasable(raft::index_t commit_idx, raft::index_t apply_idx);
    void pop_released();

    // Give up every reference this group holds, for good: for a group destroyed
    // deliberately, whose log nothing will ever replay. Call only after the raft
    // server has been aborted.
    void release_all();

    // The entries commitlog replay recovered, handed over once.
    raft::log_entries load_log();
};

} // namespace service::strong_consistency
