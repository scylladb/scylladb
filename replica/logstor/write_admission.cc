/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#include "replica/logstor/write_admission.hh"
#include <algorithm>
#include <optional>
#include <utility>
#include <fmt/format.h>
#include <seastar/util/log.hh>
#include "replica/exceptions.hh"
#include "replica/logstor/index.hh"
#include "replica/logstor/ondisk.hh"
#include "replica/logstor/segment_manager.hh"
#include "replica/logstor/types.hh"

namespace replica::logstor {

extern seastar::logger logstor_logger;

utilization_level::utilization_level(std::string_view name, uint64_t capacity, double default_level, utils::updateable_value<double> level,
        seastar::noncopyable_function<void()> on_update)
        : _name(name)
        , _capacity(capacity)
        , _level_in_effect(default_level)
        , _on_update(std::move(on_update))
        , _level(std::move(level))
        , _level_observer(_level.observe([this] (double level) {
            if (set_level(level)) {
                logstor_logger.info("Updating the critical {} utilization level to {}", _name, level);
                if (_on_update) {
                    _on_update();
                }
            }
        })) {
    if (!set_level(_level())) {
        set_level(_level_in_effect);
    }
}

bool utilization_level::set_warned() noexcept {
    return !std::exchange(_warned, true);
}

bool utilization_level::clear_warned(uint64_t used) noexcept {
    // A margin of 1% of the capacity is the whole limit at a level of 0.01, so the margin is at
    // most a tenth of the limit.
    const uint64_t margin = std::min(_capacity / 100, _limit / 10);
    if (_warned && used + margin < _limit) {
        _warned = false;
        return true;
    }
    return false;
}

bool utilization_level::set_level(double level) noexcept {
    if (!(level > 0 && level <= 1)) {
        logstor_logger.warn("Ignoring the critical {} utilization level {}, because it is not in (0, 1]. The level {} stays in effect",
                _name, level, _level_in_effect);
        return false;
    }
    _level_in_effect = level;
    _limit = level < 1
            ? static_cast<uint64_t>(level * _capacity)
            : std::numeric_limits<uint64_t>::max();
    return true;
}

write_admission::pending_frame::pending_frame(write_admission& check, size_t padded_size) noexcept
        : _check(&check)
        , _padded_size(padded_size) {
    _check->_pending_bytes += _padded_size;
}

write_admission::pending_frame::pending_frame(pending_frame&& other) noexcept
        : _check(std::exchange(other._check, nullptr))
        , _padded_size(other._padded_size) {
}

write_admission::pending_frame::~pending_frame() {
    if (_check) {
        _check->_pending_bytes -= _padded_size;
    }
}

write_admission::write_admission(const segment_manager& segment_manager, utils::updateable_value<double> space_level,
        size_t available_memory, utils::updateable_value<double> memory_level)
        : _segment_manager(segment_manager)
        , _disk_space("disk", segment_manager.usable_capacity(), default_critical_disk_utilization_level, std::move(space_level))
        , _memory("memory", available_memory, default_critical_memory_utilization_level, std::move(memory_level),
                [this] { log_memory_level_crossing(); }) {
}

void write_admission::after_recovery() noexcept {
    // Recovery adds the records on disk without the check, for example after a restart with a lower
    // level, and the shard then rejects the writes that add to the live records from the first one.
    if (_disk_space.above(_segment_manager.live_padded_record_bytes())) {
        _disk_space.set_warned();
        logstor_logger.warn("Live records take {} bytes after recovery, which is above the {} bytes that the critical disk utilization level allows. "
                "The shard rejects the writes that add live records until the live records take less",
                _segment_manager.live_padded_record_bytes(), _disk_space.limit());
    }
}

void write_admission::update_memory_usage(size_t usage) noexcept {
    _memory_usage = usage;
    log_memory_level_crossing();
}

// Returns true when the index insert of a write at `ts`, whose padded frame size is `padded_size`,
// would add to the padded live record bytes, where `old` is the index value of the key of the write.
// This is the write of a key that the index does not have, or a write that replaces a record with a
// smaller padded frame.
// A write older than the record in the index adds nothing, because the index keeps the newer record.
static bool adds_live_records(const std::optional<index_entry>& old, api::timestamp_type ts, size_t padded_size) {
    return !old || (old->timestamp <= ts && padded_size > ondisk::padded_frame_size(old->location.size));
}

std::expected<write_admission::pending_frame, std::exception_ptr> write_admission::admit(const primary_index& index, const primary_index_key& key,
        api::timestamp_type ts, size_t padded_size) {
    const uint64_t space_used = _segment_manager.live_padded_record_bytes() + _pending_bytes;
    const bool over_space = _disk_space.above(space_used + padded_size);
    const bool over_memory = _memory.above(_memory_usage);
    if (over_space || over_memory) [[unlikely]] {
        // The check looks up the key once for both levels. The memory level decides first, so that
        // a write of a new key above both levels counts as a rejection of the memory level.
        const auto old = index.find(key);
        if (over_memory && !old) {
            ++_writes_rejected_memory;
            return std::unexpected(std::make_exception_ptr(replica::critical_disk_utilization_exception(fmt::format(
                    "rejected write mutation: logstor memory at {:.0f}% of the shard memory", 100.0 * _memory_usage / _memory.capacity()))));
        }
        if (over_space) {
            if (adds_live_records(old, ts, padded_size)) {
                note_space_rejected();
                return std::unexpected(std::make_exception_ptr(replica::critical_disk_utilization_exception(fmt::format(
                        "rejected write mutation: logstor store at {:.0f}% of its space", _segment_manager.space_utilization() * 100))));
            }
            ++_writes_admitted_over_space_level;
        }
    }
    if (!over_space && _disk_space.warned() && _disk_space.clear_warned(space_used)) [[unlikely]] {
        logstor_logger.info("Accepting writes again, because live records and writes in flight take {} bytes, under the {} bytes "
                "that the critical disk utilization level allows", space_used, _disk_space.limit());
    }
    return pending_frame(*this, padded_size);
}

void write_admission::note_space_rejected() noexcept {
    ++_writes_rejected_space;
    if (_disk_space.set_warned()) {
        logstor_logger.warn("Rejecting writes, because live records and writes in flight take {} bytes, and a write would take them above the {} bytes "
                "that the critical disk utilization level allows. The usable capacity is {} bytes",
                _segment_manager.live_padded_record_bytes() + _pending_bytes, _disk_space.limit(), _disk_space.capacity());
    }
}

void write_admission::log_memory_level_crossing() noexcept {
    if (_memory.above(_memory_usage)) {
        if (_memory.set_warned()) {
            logstor_logger.warn("Rejecting writes of new keys, because the logstor memory takes {} bytes, above the critical memory utilization level {} "
                    "of the {} bytes of shard memory", _memory_usage, _memory.level(), _memory.capacity());
        }
    } else if (_memory.clear_warned(_memory_usage)) {
        logstor_logger.info("Accepting writes of new keys again, because the logstor memory takes {} bytes, under the critical memory utilization level {} "
                "of the {} bytes of shard memory", _memory_usage, _memory.level(), _memory.capacity());
    }
}

} // namespace replica::logstor
