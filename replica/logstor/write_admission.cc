/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#include "replica/logstor/write_admission.hh"
#include <algorithm>
#include <fmt/format.h>
#include <seastar/util/log.hh>
#include "replica/exceptions.hh"
#include "replica/logstor/index.hh"
#include "replica/logstor/ondisk.hh"
#include "replica/logstor/segment_manager.hh"
#include "replica/logstor/types.hh"

namespace replica::logstor {

extern seastar::logger logstor_logger;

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

write_admission::write_admission(const segment_manager& segment_manager, utils::updateable_value<double> level)
        : _segment_manager(segment_manager)
        , _level(std::move(level))
        , _level_observer(_level.observe([this] (double level) {
            if (set_level(level)) {
                logstor_logger.info("Updating the critical disk utilization level to {}", level);
            }
        })) {
    // A level outside the range leaves the default level in effect, as a live update to such a
    // level leaves the level before it.
    if (!set_level(_level())) {
        set_level(_level_in_effect);
    }
}

void write_admission::after_recovery() noexcept {
    // Recovery adds the records on disk without the check, for example after a restart with a lower
    // level, and the shard then rejects the writes that add to the live records from the first one.
    if (_segment_manager.live_padded_record_bytes() > _limit) {
        _over_level = true;
        logstor_logger.warn("Live records take {} bytes after recovery, which is above the {} bytes that the critical disk utilization level allows. "
                "The shard rejects the writes that add live records until the live records take less",
                _segment_manager.live_padded_record_bytes(), _limit);
    }
}

std::expected<write_admission::pending_frame, std::exception_ptr> write_admission::admit(const primary_index& index, const primary_index_key& key,
        api::timestamp_type ts, size_t padded_size) {
    if (_segment_manager.live_padded_record_bytes() + _pending_bytes + padded_size > _limit) [[unlikely]] {
        if (adds_live_records(index, key, ts, padded_size)) {
            note_rejected();
            return std::unexpected(std::make_exception_ptr(replica::critical_disk_utilization_exception(fmt::format(
                    "rejected write mutation: logstor store at {:.0f}% of its space", _segment_manager.space_utilization() * 100))));
        }
        ++_writes_admitted_over_level;
    } else if (_over_level) [[unlikely]] {
        check_under_level();
    }
    return pending_frame(*this, padded_size);
}

bool write_admission::set_level(double level) noexcept {
    if (!(level > 0 && level <= 1)) {
        logstor_logger.warn("Ignoring the critical disk utilization level {}, because it is not in (0, 1]. The level {} stays in effect",
                level, _level_in_effect);
        return false;
    }
    _level_in_effect = level;
    _limit = level < 1
            ? static_cast<uint64_t>(level * _segment_manager.usable_capacity())
            : std::numeric_limits<uint64_t>::max();
    return true;
}

bool write_admission::adds_live_records(const primary_index& index, const primary_index_key& key, api::timestamp_type ts, size_t padded_size) {
    const auto old = index.find(key);
    return !old || (old->timestamp <= ts && padded_size > ondisk::padded_frame_size(old->location.size));
}

void write_admission::note_rejected() noexcept {
    ++_writes_rejected;
    if (!_over_level) {
        _over_level = true;
        logstor_logger.warn("Rejecting writes, because live records and writes in flight take {} bytes, and a write would take them above the {} bytes "
                "that the critical disk utilization level allows. The usable capacity is {} bytes",
                _segment_manager.live_padded_record_bytes() + _pending_bytes, _limit, _segment_manager.usable_capacity());
    }
}

void write_admission::check_under_level() noexcept {
    // A margin of 1% of the usable capacity is the whole limit at a level of 0.01, so the margin
    // is at most a tenth of the limit.
    const uint64_t margin = std::min(_segment_manager.usable_capacity() / 100, _limit / 10);
    const uint64_t used = _segment_manager.live_padded_record_bytes() + _pending_bytes;
    if (used + margin < _limit) {
        _over_level = false;
        logstor_logger.info("Accepting writes again, because live records and writes in flight take {} bytes, under the {} bytes "
                "that the critical disk utilization level allows", used, _limit);
    }
}

} // namespace replica::logstor
