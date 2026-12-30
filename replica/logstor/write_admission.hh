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
#include <string_view>
#include <seastar/util/noncopyable_function.hh>
#include "mutation/timestamp.hh"
#include "utils/updateable_value.hh"
#include "replica/logstor/logstor_fwd.hh"

namespace replica::logstor {

struct primary_index_key;

// Holds one critical level of a shard, which gives a limit as a fraction of a capacity, and the
// state of the warning that the shard logs when it rejects writes for the level. The owner of the
// level compares a usage of its own with the limit.
class utilization_level {
public:
    // `name` names the level in the log lines, as in "the critical disk utilization level".
    // `capacity` is the size that the level is a fraction of.
    // A `level` that is not in (0, 1] at start leaves `default_level` in effect, as a live update
    // to such a level leaves the level before it in effect.
    // `on_update` runs after each live update that changes the level.
    utilization_level(std::string_view name, uint64_t capacity, double default_level, utils::updateable_value<double> level,
            seastar::noncopyable_function<void()> on_update = {});

    utilization_level(const utilization_level&) = delete;
    utilization_level& operator=(const utilization_level&) = delete;

    bool above(uint64_t used) const noexcept {
        return used > _limit;
    }

    // Returns true when the shard logged the warning of the level, and did not log after it that
    // it accepts writes again. The decision on a write comes from above(), not from this state.
    bool warned() const noexcept {
        return _warned;
    }

    // Sets the warning state, and returns true when the state was not set. The caller then logs
    // the warning.
    bool set_warned() noexcept;

    // Clears the warning state and returns true, when the state is set and `used` is under the
    // limit by 1% of the capacity, or by a tenth of the limit when that is less. The caller then
    // logs that the shard accepts writes again.
    bool clear_warned(uint64_t used) noexcept;

    uint64_t capacity() const noexcept {
        return _capacity;
    }
    uint64_t limit() const noexcept {
        return _limit;
    }
    // Returns the level that the limit comes from.
    double level() const noexcept {
        return _level_in_effect;
    }

private:
    const std::string_view _name;
    const uint64_t _capacity;
    uint64_t _limit{std::numeric_limits<uint64_t>::max()};
    // The level that `_limit` comes from.
    double _level_in_effect;
    // Set from set_warned() to the clear_warned() that returns true, so that a shard at the limit
    // logs one warning, not one for each write.
    bool _warned{false};
    seastar::noncopyable_function<void()> _on_update;
    utils::updateable_value<double> _level;
    utils::observer<double> _level_observer;

    // Sets the limit to `level` of the capacity, and returns true.
    // Logs a warning, changes nothing and returns false when `level` is not in (0, 1].
    bool set_level(double level) noexcept;
};

// Admits or rejects each write of a shard before the write takes room in a buffer, for two critical
// levels. A logstor holds one write admission, which refers to its segment manager.
// The two levels limit these usages:
// - The space level keeps the padded live record bytes under the fraction of the usable capacity
//   that logstor_critical_disk_utilization_level gives. Above it, the shard rejects each write
//   whose index insert adds to the live records.
// - The memory level keeps the logstor memory, most of which is the primary indexes, under the
//   fraction of the shard memory that logstor_critical_memory_utilization_level gives. Above it,
//   the shard rejects each write that adds an index entry, because nothing evicts the index
//   entries.
// The space level counts the frames of the admitted writes until their index insert. The memory
// level compares the usage that update_memory_usage() gave last with its limit, so the logstor
// memory can pass the limit by the index entries that the writes add between two updates.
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

    // `available_memory` is the memory of the shard, which `memory_level` is a fraction of.
    write_admission(const segment_manager& segment_manager, utils::updateable_value<double> space_level,
            size_t available_memory, utils::updateable_value<double> memory_level);

    write_admission(const write_admission&) = delete;
    write_admission& operator=(const write_admission&) = delete;

    // Starts to reject the writes that add live records, with a warning, when the records that
    // recovery added take the live records over the limit of the space level.
    void after_recovery() noexcept;

    // Sets the logstor memory of the shard that the memory level compares with its limit. Logs a
    // warning when the shard starts to reject the writes of new keys, and an info line when it
    // accepts them again.
    void update_memory_usage(size_t usage) noexcept;

    // Returns the pending frame of a write to `key` at `ts` whose padded frame size is
    // `padded_size`, or a critical_disk_utilization_exception when a level rejects the write.
    // Under both limits the check does not look up the key, so the write path pays for the lookup
    // only on a shard above a level.
    std::expected<pending_frame, std::exception_ptr> admit(const primary_index& index, const primary_index_key& key,
            api::timestamp_type ts, size_t padded_size);

    uint64_t writes_rejected_space() const noexcept {
        return _writes_rejected_space;
    }
    uint64_t writes_admitted_over_space_level() const noexcept {
        return _writes_admitted_over_space_level;
    }
    uint64_t writes_rejected_memory() const noexcept {
        return _writes_rejected_memory;
    }

private:
    const segment_manager& _segment_manager;
    // The space level, a fraction of the usable capacity. A write that adds to the live records
    // fails when its frame would take the live records and the pending frames above its limit.
    utilization_level _disk_space;
    // The memory level, a fraction of the shard memory.
    utilization_level _memory;
    // The padded frame sizes of the writes that passed the check and are not in the index yet, the
    // writes over the limit that add nothing to the live records included. The padded live record
    // bytes do not count these frames, so without them many writes in flight could pass the check
    // together and take the live records above the limit.
    uint64_t _pending_bytes{0};
    // The logstor memory of the shard at the last update_memory_usage().
    size_t _memory_usage{0};
    uint64_t _writes_rejected_space{0};
    uint64_t _writes_admitted_over_space_level{0};
    uint64_t _writes_rejected_memory{0};

    // Counts a write that the space level rejects, and logs a warning when the shard starts to
    // reject writes.
    void note_space_rejected() noexcept;

    // Logs a warning when the memory usage goes above the limit, and an info line when the memory
    // usage comes back under the limit.
    void log_memory_level_crossing() noexcept;
};

} // namespace replica::logstor
