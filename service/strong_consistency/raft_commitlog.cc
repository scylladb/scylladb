/*
 * Copyright 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <algorithm>
#include <functional>
#include <iterator>
#include <seastar/core/on_internal_error.hh>
#include "db/commitlog/commitlog.hh"
#include "db/commitlog/commitlog_entry.hh"
#include "raft/raft.hh"

#include "raft_commitlog.hh"

#include "idl/commitlog.dist.hh"
#include "idl/commitlog.dist.impl.hh"
#include "idl/raft_storage.dist.hh"
#include "idl/raft_storage.dist.impl.hh"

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
        db::cf_id_type raft_groups_table_id, replayed_data_per_group replayed_data)
    : _group_id(group_id)
    , _table_id(target_table_id)
    , _raft_groups_table_id(raft_groups_table_id)
    , _commit_log(commit_log)
    , _replayed_entries(std::move(replayed_data.entries)) {
    account_batch(_commitlog_segment_queue, std::move(replayed_data.ref), _replayed_entries);
    logger.debug("raft_commitlog group_id={}: replayed_entries={}", _group_id, _replayed_entries.size());
}

raft_commitlog::~raft_commitlog() {
    for (auto& record : _commitlog_segment_queue) {
        record.detach();
    }
    logger.debug("detached the references of {} records for group_id={}",
            _commitlog_segment_queue.size(), _group_id);
}

future<> raft_commitlog::store_log_entries(const std::vector<raft::log_entry_ptr>& entries,
        raft::index_t commit_idx) {
    if (entries.empty()) {
        co_return;
    }
    auto handle = co_await write_raft_batch(_commit_log, _raft_groups_table_id, _group_id, commit_idx, entries);
    // No preemption from here on: a release between the write and the accounting
    // would see a queue that does not hold the batch yet.
    account_batch(_commitlog_segment_queue, std::move(handle), entries);
    logger.trace("store_log_entries: group_id={}, entries=[{}, {}], segments={}",
            _group_id, entries.front()->idx, entries.back()->idx,
            _commitlog_segment_queue.size());
}

const db::rp_handle& raft_commitlog::front_ref(raft::index_t idx) const {
    if (_commitlog_segment_queue.empty()) {
        on_internal_error(logger, fmt::format("no record holds idx={} for group_id={}: the queue is empty",
                idx, _group_id));
    }
    const auto& front = _commitlog_segment_queue.front();
    if (idx < front.first_index || idx > front.max_index) {
        on_internal_error(logger, fmt::format(
                "idx={} is outside the front record [{}, {}] for group_id={} (segments={})",
                idx, front.first_index, front.max_index, _group_id, _commitlog_segment_queue.size()));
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

const segment_record* raft_commitlog::front_releasable(raft::index_t commit_idx, raft::index_t apply_idx) const {
    if (_commitlog_segment_queue.empty()) {
        return nullptr;
    }
    const auto& record = _commitlog_segment_queue.front();
    // A segment is closed once no more entries can land in it. A later record in
    // the queue means a newer segment was allocated, and segments never reopen.
    // The last record has no successor and relies on the flush rounds, which name
    // only closed segments.
    const bool is_closed = _commitlog_segment_queue.size() > 1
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
    _commitlog_segment_queue.pop_front();
}

void raft_commitlog::release_all() {
    // Destroying the handles decrements the segments' use counts, and the emptied
    // queue leaves the destructor nothing to detach.
    const auto released = _commitlog_segment_queue.size();
    _commitlog_segment_queue.clear();
    logger.debug("released the references of {} records for group_id={}", released, _group_id);
}

raft::log_entries raft_commitlog::load_log() {
    auto entries = std::exchange(_replayed_entries, {});
    return raft::log_entries(std::make_move_iterator(entries.begin()), std::make_move_iterator(entries.end()));
}

} // namespace service::strong_consistency
