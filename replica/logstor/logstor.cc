/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#include "replica/logstor/logstor.hh"
#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/try_future.hh>
#include <seastar/util/defer.hh>
#include <seastar/util/log.hh>
#include <seastar/core/future.hh>
#include <seastar/core/metrics.hh>
#include "keys/keys.hh"
#include "mutation/frozen_mutation.hh"
#include "replica/logstor/key_utils.hh"
#include "replica/logstor/record_value.hh"
#include "replica/logstor/segment_manager.hh"
#include "replica/logstor/types.hh"
#include "replica/exceptions.hh"
#include "utils/managed_bytes.hh"
#include <random>

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Warray-bounds"
#include <xxhash.h>
#pragma GCC diagnostic pop

namespace replica::logstor {

seastar::logger logstor_logger("logstor");

const uint64_t key_hash_seed = [] {
    std::random_device rd;
    return (uint64_t(rd()) << 32) | uint64_t(rd());
}();

key_hash compute_key_hash(managed_bytes_view key) {
    XXH128_hash_t digest;
    if (!key.is_linearized()) [[unlikely]] {
        XXH3_state_t state;
        XXH3_128bits_reset_withSeed(&state, key_hash_seed);
        for (bytes_view frag : fragment_range(key)) {
            XXH3_128bits_update(&state, frag.data(), frag.size());
        }
        digest = XXH3_128bits_digest(&state);
    } else {
        auto frag = key.current_fragment();
        digest = XXH3_128bits_withSeed(frag.data(), frag.size(), key_hash_seed);
    }
    return key_hash{.low64 = digest.low64, .high64 = digest.high64};
}

primary_index_key::primary_index_key(const dht::decorated_key& dk)
    : primary_index_key(dht::raw_token(dk.token()), compute_key_hash(dk.key())) {
}

space_check::pending_frame::pending_frame(space_check& check, size_t padded_size) noexcept
        : _check(&check)
        , _padded_size(padded_size) {
    _check->_pending_bytes += _padded_size;
}

space_check::pending_frame::pending_frame(pending_frame&& other) noexcept
        : _check(std::exchange(other._check, nullptr))
        , _padded_size(other._padded_size) {
}

space_check::pending_frame::~pending_frame() {
    if (_check) {
        _check->_pending_bytes -= _padded_size;
    }
}

space_check::space_check(const segment_manager& segment_manager, utils::updateable_value<double> level)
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

void space_check::after_recovery() noexcept {
    // Recovery adds the records on disk without the check, for example after a restart with a lower
    // level, and the shard then rejects the writes that add to the live records from the first one.
    if (_segment_manager.live_padded_record_bytes() > _limit) {
        _over_level = true;
        logstor_logger.warn("Live records take {} bytes after recovery, which is above the {} bytes that the critical disk utilization level allows. "
                "The shard rejects the writes that add live records until the live records take less",
                _segment_manager.live_padded_record_bytes(), _limit);
    }
}

std::expected<space_check::pending_frame, std::exception_ptr> space_check::admit(const primary_index& index, const primary_index_key& key,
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

uint64_t space_check::writes_rejected() const noexcept {
    return _writes_rejected;
}

uint64_t space_check::writes_admitted_over_level() const noexcept {
    return _writes_admitted_over_level;
}

bool space_check::set_level(double level) noexcept {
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

bool space_check::adds_live_records(const primary_index& index, const primary_index_key& key, api::timestamp_type ts, size_t padded_size) {
    const auto old = index.find(key);
    return !old || (old->timestamp <= ts && padded_size > ondisk::padded_frame_size(old->location.size));
}

void space_check::note_rejected() noexcept {
    ++_writes_rejected;
    if (!_over_level) {
        _over_level = true;
        logstor_logger.warn("Rejecting writes, because live records and writes in flight take {} bytes, and a write would take them above the {} bytes "
                "that the critical disk utilization level allows. The usable capacity is {} bytes",
                _segment_manager.live_padded_record_bytes() + _pending_bytes, _limit, _segment_manager.usable_capacity());
    }
}

void space_check::check_under_level() noexcept {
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

logstor::logstor(logstor_config config, ::cache_tracker& shared_cache_tracker)
    : _segment_manager(config.segment_manager_cfg)
    , _write_buffer(write_buffer_ring_config{
            .buffer_size = _segment_manager.get_segment_size(),
            .flush_sg = config.flush_sg,
        }, [&sm = _segment_manager] (mixed_write_buffer& buf) { return sm.write(buf); })
    , _cache_tracker(shared_cache_tracker)
    , _space_check(_segment_manager, std::move(config.critical_disk_utilization_level)) {

    namespace sm = seastar::metrics;

    _metrics.add_group("logstor", {
        sm::make_gauge("queued_write_count", [this] { return _write_buffer.queued_write_count(); },
                       sm::description("Number of writes currently queued in the write buffer ring.")),
        sm::make_gauge("queued_write_bytes", [this] { return _write_buffer.queued_write_bytes(); },
                       sm::description("Bytes of the records that wait in the write buffer queue for room in a buffer.")),
        sm::make_counter("total_queued_writes", [this] { return _write_buffer.total_queued_writes(); },
                       sm::description("Counts the writes that waited in the write buffer queue for room in a buffer.")),
        sm::make_counter("write_failures", [this] { return _stats.write_failures; },
                       sm::description("Number of writes that failed to be persisted.")),
        sm::make_counter("writes_rejected_space", [this] { return _space_check.writes_rejected(); },
                       sm::description("Counts the writes that the shard rejected because the live records would take more of the usable logstor store "
                               "than logstor_critical_disk_utilization_level allows. write_failures does not count them.")),
        sm::make_counter("writes_admitted_over_space_level", [this] { return _space_check.writes_admitted_over_level(); },
                       sm::description("Counts the writes that the shard accepted over logstor_critical_disk_utilization_level, because they do not add "
                               "to the live records: deletes and overwrites of existing keys whose record is not larger than the old one.")),
    });
}

future<recovery_summary> logstor::do_recovery(recovery_catalog& catalog) {
    auto summary = co_await _segment_manager.do_recovery(catalog);
    _space_check.after_recovery();
    co_return summary;
}

future<> logstor::start() {
    logstor_logger.info("Starting logstor");

    co_await _segment_manager.start();
    co_await _write_buffer.start();

    logstor_logger.info("logstor started");
}

future<> logstor::stop() {
    if (_async_gate.is_closed()) {
        co_return;
    }
    logstor_logger.info("Stopping logstor");

    co_await _async_gate.close();
    co_await _flush_to_separator_action.join();
    co_await _write_buffer.stop();
    co_await _segment_manager.stop();

    logstor_logger.info("logstor stopped");
}

size_t logstor::get_memory_usage() const {
    return _segment_manager.get_usage().memory_usage + _write_buffer.memory_usage();
}

segment_manager& logstor::get_segment_manager() noexcept {
    return _segment_manager;
}

const segment_manager& logstor::get_segment_manager() const noexcept {
    return _segment_manager;
}

compaction_manager& logstor::get_compaction_manager() noexcept {
    return _segment_manager.get_compaction_manager();
}

const compaction_manager& logstor::get_compaction_manager() const noexcept {
    return _segment_manager.get_compaction_manager();
}

std::unique_ptr<primary_index> logstor::make_primary_index(bool with_cache_tracker, bool cache_enabled) {
    return std::make_unique<primary_index>(_segment_manager, with_cache_tracker ? &_cache_tracker : nullptr, cache_enabled);
}

future<> logstor::flush_to_separator() {
    auto gate_holder = _async_gate.hold();
    co_await _flush_to_separator_action.trigger();
}

void logstor::drop_table_state(table_id table) noexcept {
    _segment_manager.drop_table_state(table);
}

future<> logstor::do_flush_to_separator() {
    co_await _write_buffer.flush();
    co_await _segment_manager.await_pending_writes();
}

future<> logstor::erase(table_id table, primary_index& index, dht::token_range range, std::vector<logstor_group*> groups,
        logstor_group* stopped_group) {
    auto gate_holder = _async_gate.hold();
    if (!raw_token_bounds::of(range)) {
        // The range holds no token, so the erase has nothing to do. The early return also skips the
        // flush below, which seals the mixed buffer of the shard.
        co_return;
    }
    // The flush puts every write that came before the erase into a separator buffer.
    // The flush seals the mixed buffer of the whole shard, so the erase skips it when a stopped
    // group covers the range, because the gate of a stopped group closed only after each write to
    // the group and its separator task were done.
    if (!stopped_group || !stopped_group->token_range().contains(range, dht::token_comparator())) {
        co_await flush_to_separator();
    }
    co_await _segment_manager.erase(table, index, std::move(range), std::move(groups), stopped_group);
}

future<> logstor::write(const mutation& m, write_target target, db::timeout_clock::time_point timeout) noexcept {
    try {
        return do_write(*m.schema(), m.decorated_key(), record_timestamp(m), encode_record_value(m),
                std::move(target), timeout);
    } catch (...) {
        return current_exception_as_future();
    }
}

future<> logstor::write(const frozen_mutation& m, const schema& s, write_target target, db::timeout_clock::time_point timeout) noexcept {
    try {
        check_schema_version(m.schema_version(), s);
        return do_write(s, m.decorated_key(s), record_timestamp(m), encode_record_value(m),
                std::move(target), timeout);
    } catch (...) {
        return current_exception_as_future();
    }
}

future<> logstor::do_write(const schema& s, dht::decorated_key dk, api::timestamp_type ts, record_value value,
        write_target target, db::timeout_clock::time_point timeout) {
    auto gate_holder = _async_gate.hold();

    auto& cg = *target.cg;
    primary_index_key key(dk);
    auto writer = log_record_writer(log_record{
        .header = {
            .key = std::move(dk),
            .timestamp = ts,
            .table = s.id(),
            .schema_version = s.version(),
        },
        .value = std::move(value),
    }, _segment_manager.column_mappings().add(s));

    auto pending = _space_check.admit(cg.logstor_index(), key, ts, ondisk::padded_frame_size(record_frame_size(writer)));
    if (!pending) [[unlikely]] {
        co_await coroutine::return_exception_ptr(std::move(pending.error()));
    }
    auto count_failure = defer([this] noexcept { ++_stats.write_failures; });

    auto [location, op] = co_await coroutine::try_future(
            _write_buffer.write(std::move(writer), timeout, std::move(target)));

    cg.logstor_index().insert(key, index_entry{
        .location = location,
        .timestamp = ts,
    });
    count_failure.cancel();
}

}
