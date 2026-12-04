/*
 * Copyright (C) 2017-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <unordered_set>
#include <limits>
#include <memory>
#include "sstables/shared_sstable.hh"
#include "sstables/types_fwd.hh"
#include "mutation/timestamp.hh"
#include "schema/schema_fwd.hh"
#include "utils/log.hh"
#include "utils/rate.hh"

namespace sstables {
class sstable_set;
}

namespace compaction {

class compaction_backlog_manager;

// Logs what the compaction controller matches compaction to, per compaction group
// and per shard, at debug level.
extern logging::logger compaction_rates_logger;

// Rates measured by a compaction group, for the compaction controller. Each covers
// its window, or the time since the group was created if it is younger. The flushed
// rates and compacted_bytes_long share a window; compacted_bytes has a shorter one.
struct rate_stats {
    utils::rate<utils::units::bytes> flushed_bytes;
    // Average size of the flushed sstables, weighted by size: sum(size^2) / sum(size),
    // or 0 if nothing was flushed. A burst of small flushes barely moves it.
    double mean_flush_size = 0;
    // Input bytes of regular compaction, the one the compaction controller drives.
    utils::rate<utils::units::bytes> compacted_bytes;
    // The same, over the window of the flushed rates.
    utils::rate<utils::units::bytes> compacted_bytes_long;
    // The data read and written by the regular compactions that ended in the last two
    // hours, counted when each ends. Written divided by read is the survival ratio: the
    // part of the data a compaction reads that it writes back out. Overwritten and deleted
    // data doesn't survive, so it is 1 when all the data is unique, and lower the more of
    // it is overwritten or deleted.
    utils::rate<utils::units::bytes> completed_input_bytes;
    utils::rate<utils::units::bytes> completed_output_bytes;
};

// How many sstables the single-partition reads of a compaction group read, for the
// compaction controller. Covers the same period as compacted_bytes.
struct read_amplification_stats {
    utils::rate<sstables::units::reads> point_reads;
    // The sstables the point reads actually read, after bloom filters.
    utils::rate<sstables::units::sstables> sstables_read;

    // Average number of sstables a point read read, or 0 if there were no reads.
    double mean_sstables_read() const {
        return sstables_read.per(point_reads);
    }
};

// The reads and writes of a table, for the compaction controller. Shared by the table's
// compaction groups, and covering the same period as compacted_bytes.
struct table_operation_stats {
    utils::rate<utils::units::reads> reads;
    utils::rate<utils::units::writes> writes;
};

// What a compaction group measures for the compaction controller.
struct compaction_group_stats {
    rate_stats rates;
    read_amplification_stats read_amplification;
    table_operation_stats table_operations;
    // The used part of the disk's capacity, between 0 and 1, or -1 if unknown.
    float disk_utilization = -1;
};

// What a backlog tracker needs to know about the data it accounts for: the sstables
// of a compaction group -- all of them, across every repair state -- and the schema
// they belong to.
//
// Deliberately not a compaction_group_view: a view is scoped to one repair state and
// is the target a compaction runs against, while a backlog is a property of the whole
// group, which has a single tracker.
//
// FIXME: make the backlog tracker aware of the repair sets. Compaction never compacts
// sstables of different repair states together, but the group's single tracker counts
// them together, so a tier mixing them looks ready although no compaction can take it.
// Each compaction group view should have its own tracker, for its own sstables.
// See https://scylladb.atlassian.net/browse/SCYLLADB-6565. Waiting for
// https://github.com/scylladb/scylladb/pull/32224, which makes it much simpler: the
// trackers will no longer need updating on every sstable move between repair sets.
class compaction_backlog_source {
public:
    virtual ~compaction_backlog_source() = default;
    virtual const schema_ptr& schema() const noexcept = 0;
    virtual lw_shared_ptr<const sstables::sstable_set> sstables_for_backlog() const = 0;
    // What the group measures, for the compaction controller.
    virtual compaction_group_stats stats() const = 0;
    // The number of runs a tier needs for regular compaction to compact it.
    virtual unsigned effective_compaction_min_threshold() const noexcept = 0;
};

// Compaction rates of a compaction group, which the compaction controller compares
// to set the shares of compaction.
struct compaction_rates {
    // How fast the group's data must be compacted, so that each pending compaction ends
    // before the next one is due, as the group's strategy computes it. 0 when nothing is
    // pending.
    utils::rate<utils::units::bytes> target;
    // The bytes regular compaction compacted, from the group's stats.
    utils::rate<utils::units::bytes> achieved;
    // The same, over the window of the flush rate the target is based on.
    utils::rate<utils::units::bytes> achieved_long;

    // The rates of two groups together, e.g. of all the groups of a shard.
    friend compaction_rates operator+(const compaction_rates& a, const compaction_rates& b) noexcept {
        return compaction_rates{.target = a.target + b.target, .achieved = a.achieved + b.achieved,
                .achieved_long = a.achieved_long + b.achieved_long};
    }
};

// The rates of a group whose strategy has no model for the target: the target is the
// rate the group flushes at, the least compaction has to keep up with.
inline compaction_rates achieved_compaction_rates(const compaction_backlog_source& src) {
    auto rates = src.stats().rates;
    return compaction_rates{.target = rates.flushed_bytes, .achieved = rates.compacted_bytes, .achieved_long = rates.compacted_bytes_long};
}

// The rates of a group whose tracker failed: the target is unknown, i.e. infinite, so
// the controller gives compaction its maximum shares, as the backlog controller does
// when the backlog is unknown.
// FIXME: a failed tracker stays disabled, so compaction keeps its maximum shares until
// the group's tracker is replaced. The backlog controller is affected the same way. Both
// should recover, by having the tracker's state reset. See https://github.com/scylladb/scylla/issues/10297.
inline compaction_rates unknown_compaction_rates() noexcept {
    return compaction_rates{.target = utils::rate<utils::units::bytes>(std::numeric_limits<double>::infinity(), std::chrono::seconds(1))};
}

// Fixed cost, in bytes, that each sstable adds to the backlog on top of its own size.
//
// The backlog of an sstable is (Si - Ci) * log4(T / Si), so tiny sstables barely move
// the needle, even though log4(T / Si) is large for them. That worked well until
// tablets, where commitlog driven flush can produce a tiny sstable per replica in a
// shard. Read amplification suffers badly, as each sstable being read has a fixed
// memory overhead, but the controller sees almost no backlog and won't apply pressure
// to compact them away.
//
// The tax reflects the cost we pay per sstable regardless of its size. It's applied to
// Si where it weighs the work, but not inside log4(T / Si), which estimates write
// amplification and should be left alone. Taxing the log too would shrink the estimate
// for exactly the sstables we want to make visible.
//
// 1M is a conservative starting point, well below the size of a full memtable flush.
static constexpr uint64_t sstable_backlog_fixed_cost = 1UL * 1024 * 1024;

// Size used to weigh the backlog of an sstable, or of a run of sstables, whose data
// size is data_size. Empty objects contribute nothing.
static inline uint64_t effective_backlog_size(uint64_t data_size, size_t sstables = 1) {
    return data_size == 0 ? 0 : data_size + sstables * sstable_backlog_fixed_cost;
}

// Read and write progress are provided by structures present in progress_manager.hh
// However, we don't want to be tied to their lifetimes and for that reason we will not
// manipulate them directly in the backlog manager.
//
// The structure that register those progress structures - the monitors - will let us know when does
// the sstable-side tracking structures go out of scope. And in that case we can do something about
// it.
//
// These objects lifetime are tied to the SSTable shared object lifetime and are expected to be kept
// alive until the SSTable is no longer being written/compacted. In other words, they are expected
// to be kept alive until one of compaction_backlog_tracker's add_sstable, remove_sstable or
// revert_charges are called.
//
// The reason for us to bundle this into the add_sstable/remove_sstable lifetime, instead of dealing
// with them separately and removing when the data transfer is done is that if we unregister a
// progrees manager and only later on add/remove the corresponding SSTable we can see large valley
// or peaks in the backlog.
//
// Those valleys/peaks originate from the fact that we may be removing/adding a fair chunk of
// backlog that will only be corrected much later, when we call add_sstable / remove_sstable.
// Because of that, we want to keep the backlog originating from the progress manager around for as
// long as possible, up to the moment the sstable list is fixed. The compaction object hosting this
// will certainly be gone by then.
struct backlog_write_progress_manager {
    virtual uint64_t written() const = 0;
    virtual api::timestamp_type maximum_timestamp() const = 0;
    virtual unsigned level() const = 0;
    virtual ~backlog_write_progress_manager() {}
};

struct backlog_read_progress_manager {
    virtual uint64_t compacted() const = 0;
    virtual ~backlog_read_progress_manager() {}
};

// Manages one individual source of compaction backlog, usually a column family.
class compaction_backlog_tracker {
public:
    using ongoing_writes = std::unordered_map<sstables::shared_sstable, backlog_write_progress_manager*>;
    using ongoing_compactions = std::unordered_map<sstables::shared_sstable, backlog_read_progress_manager*>;

    struct impl {
        // FIXME: Should provide strong exception safety guarantees
        virtual void replace_sstables(const std::vector<sstables::shared_sstable>& old_ssts, const std::vector<sstables::shared_sstable>& new_ssts) = 0;
        virtual double backlog(const compaction_backlog_source& src, const ongoing_writes& ow, const ongoing_compactions& oc) const = 0;
        // The compaction rates of the group, computed from the strategy's model of the work
        // ingestion creates.
        virtual compaction_rates rates(const compaction_backlog_source& src) const = 0;
        virtual ~impl() { }
    };

    compaction_backlog_tracker(std::unique_ptr<impl> impl) : _impl(std::move(impl)) {}
    compaction_backlog_tracker(compaction_backlog_tracker&&);
    compaction_backlog_tracker& operator=(compaction_backlog_tracker&&) = delete;
    compaction_backlog_tracker(const compaction_backlog_tracker&) = delete;
    ~compaction_backlog_tracker();

    double backlog(const compaction_backlog_source& src);
    // When the rates can't be computed, the tracker is disabled and they are unknown:
    // unknown_compaction_rates().
    compaction_rates rates(const compaction_backlog_source& src);
    // FIXME: Should provide strong exception safety guarantees
    void replace_sstables(const std::vector<sstables::shared_sstable>& old_ssts, const std::vector<sstables::shared_sstable>& new_ssts);
    void register_partially_written_sstable(sstables::shared_sstable sst, backlog_write_progress_manager& wp);
    void register_compacting_sstable(sstables::shared_sstable sst, backlog_read_progress_manager& rp);
    void copy_ongoing_charges(compaction_backlog_tracker& new_bt, bool move_read_charges = true) const;
    void revert_charges(sstables::shared_sstable sst);

    // Stops tracking. A disabled tracker reports the "backlog unknown" sentinel, which
    // makes the controller fall back to maximum shares. Used when the tracker failed
    // and its state can no longer be trusted.
    void disable() {
        _impl = {};
        _ongoing_writes = {};
        _ongoing_compactions = {};
    }

    // The tracked compaction group is gone. Stops tracking and stops contributing to
    // the manager's backlog altogether, as there is no work left to account for.
    void retire();
private:
    // Returns true if this SSTable can be added or removed from the tracker.
    bool sstable_belongs_to_tracker(const sstables::shared_sstable& sst);
    bool disabled() const noexcept { return !_impl; }
    std::unique_ptr<impl> _impl;
    // We keep track of this so that we can transfer to a new tracker if the compaction strategy is
    // changed in the middle of a compaction.
    ongoing_writes _ongoing_writes;
    ongoing_compactions _ongoing_compactions;
    compaction_backlog_manager* _manager = nullptr;
    friend class compaction_backlog_manager;
};

// System-wide manager for compaction backlog.
//
// The number of backlogs is the same as the number of column families, which can be very high.
// As an optimization we could keep column families that are not undergoing any change in a special
// list and only iterate over the ones that are changing.
//
// However, the calculation of the backlog is not that expensive: I have benchmarked the cost of
// computing the backlog of 3500 column families to less than 200 microseconds, and that is only
// requested periodically, for relatively large periods of hundreds of milliseconds.
//
// Keeping a static part for the backlog complicates the code significantly, though, so this will
// be left for a future optimization.
class compaction_backlog_manager {
    std::unordered_map<compaction_backlog_tracker*, const compaction_backlog_source*> _backlog_trackers;
    void remove_backlog_tracker(compaction_backlog_tracker* tracker);
    friend class compaction_backlog_tracker;
public:
    ~compaction_backlog_manager();
    double backlog() const;
    // The compaction rates of all the registered trackers' groups together.
    compaction_rates rates() const;
    // The tracker's backlog is calculated on the sstables the source it is registered
    // with provides.
    void register_backlog_tracker(compaction_backlog_tracker& tracker, const compaction_backlog_source& src);
};

}
