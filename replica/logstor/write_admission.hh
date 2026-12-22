/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#pragma once

#include <cstdint>
#include <exception>
#include <expected>
#include <limits>
#include "mutation/timestamp.hh"
#include "utils/updateable_value.hh"
#include "replica/logstor/logstor_fwd.hh"

namespace replica::logstor {

struct primary_index_key;

// Keeps the padded live record bytes of a shard under the space level, the fraction of the usable
// capacity that logstor_critical_disk_utilization_level gives. It admits or rejects each write
// before the write takes room in a buffer, and counts the frames of the admitted writes until
// their index insert. A logstor holds one write admission, which refers to its segment manager.
class write_admission {
public:
    // Counts the padded frame of an admitted write in the pending bytes until it is destroyed.
    // The caller must destroy it after the index insert of the write, in the same continuation, so
    // that the check never counts a frame two times and never misses one.
    class pending_frame {
        write_admission* _check;
        size_t _padded_size;

    public:
        pending_frame(write_admission& check, size_t padded_size) noexcept;
        pending_frame(pending_frame&& other) noexcept;
        pending_frame& operator=(pending_frame&&) = delete;
        ~pending_frame();
    };

    write_admission(const segment_manager& segment_manager, utils::updateable_value<double> level);

    write_admission(const write_admission&) = delete;
    write_admission& operator=(const write_admission&) = delete;

    // Starts to reject the writes that add live records, with a warning, when the records that
    // recovery added take the live records over the limit.
    void after_recovery() noexcept;

    // Returns the pending frame of a write to `key` at `ts` whose padded frame size is
    // `padded_size`, or a critical_disk_utilization_exception when the write would take the live
    // records over the limit and its index insert adds to the padded live record bytes.
    // Under the limit the check does not look up the key, so the write path pays for the lookup
    // only on a shard at its space level.
    std::expected<pending_frame, std::exception_ptr> admit(const primary_index& index, const primary_index_key& key,
            api::timestamp_type ts, size_t padded_size);

    uint64_t writes_rejected() const noexcept {
        return _writes_rejected;
    }
    uint64_t writes_admitted_over_level() const noexcept {
        return _writes_admitted_over_level;
    }

private:
    const segment_manager& _segment_manager;
    // The padded live record bytes that the space level allows. A write that adds to the live
    // records fails when its frame would take the live records and the pending frames above this
    // limit.
    uint64_t _limit{std::numeric_limits<uint64_t>::max()};
    // The padded frame sizes of the writes that passed the check and are not in the index yet, the
    // writes over the limit that add nothing to the live records included. The padded live record
    // bytes do not count these frames, so without them many writes in flight could pass the check
    // together and take the live records above the limit.
    uint64_t _pending_bytes{0};
    // Set when the shard rejects a write for space, and cleared when the live records are under the
    // limit by 1% of the usable capacity, or by a tenth of the limit when that is less, so that a
    // shard at the limit logs one warning, not one for each write.
    bool _over_level{false};
    uint64_t _writes_rejected{0};
    uint64_t _writes_admitted_over_level{0};
    // The level that `_limit` comes from. It stays at the default level when the configured level
    // is not in (0, 1] at start.
    double _level_in_effect{default_critical_disk_utilization_level};
    utils::updateable_value<double> _level;
    utils::observer<double> _level_observer;

    // Sets the limit to `level` of the usable capacity, and returns true.
    // Logs a warning, changes nothing and returns false when `level` is not in (0, 1].
    bool set_level(double level) noexcept;

    // Returns true when the index insert of a write to `key` at `ts`, whose padded frame size is
    // `padded_size`, would add to the padded live record bytes: the write of a key that `index`
    // does not have, or a write that replaces a record with a smaller padded frame.
    // A write older than the record in the index adds nothing, because the index keeps the newer
    // record.
    static bool adds_live_records(const primary_index& index, const primary_index_key& key, api::timestamp_type ts, size_t padded_size);

    // Counts a write that the space level rejects, and logs a warning when the shard starts to
    // reject writes.
    void note_rejected() noexcept;

    // Logs that the shard accepts writes again when the live records are under the limit by 1% of
    // the usable capacity, or by a tenth of the limit when that is less, so that a shard at the
    // limit does not log for each write.
    // The caller must call it only when the shard rejected a write for space before.
    void check_under_level() noexcept;
};

} // namespace replica::logstor
