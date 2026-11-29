/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#include "replica/logstor/record_stream.hh"

#include <algorithm>
#include <array>

#include <seastar/core/on_internal_error.hh>
#include <seastar/core/simple-stream.hh>
#include <seastar/core/when_all.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/util/defer.hh>

#include <fmt/format.h>

#include "replica/logstor/column_mapping_registry.hh"
#include "replica/logstor/index.hh"
#include "replica/logstor/table_catalog.hh"
#include "serializer.hh"

namespace replica::logstor {

void stream_chunk_assembler::push(temporary_buffer<char> buf) {
    if (buf.empty()) {
        return;
    }
    _size += buf.size();
    _buffers.push_back(std::move(buf));
}

std::optional<temporary_buffer<char>> stream_chunk_assembler::next_chunk() {
    if (!_chunk_size && _size >= ondisk::chunk_header_common_size) {
        _chunk_size = read_chunk_size();
    }
    if (!_chunk_size || _size < *_chunk_size) {
        return std::nullopt;
    }
    auto chunk = take_front(*_chunk_size);
    _chunk_size.reset();
    return chunk;
}

size_t stream_chunk_assembler::read_chunk_size() const {
    std::array<char, ondisk::chunk_header_common_size> bytes;
    copy_front(bytes.data(), bytes.size());
    seastar::simple_memory_input_stream in(bytes.data(), bytes.size());
    const auto common = ser::deserialize(in, std::type_identity<ondisk::chunk_header_common>{});
    if (common.magic == ondisk::chunk_header_magic && !ondisk::can_read_version(common.version)) {
        throw record_stream_error(fmt::format("Record stream has a chunk of format version {}, and this release reads versions {} to {}",
                common.version, ondisk::min_read_version, ondisk::current_version));
    }
    if (!ondisk::validate_chunk_header_fields(common) || common.kind != segment_kind::full) {
        throw record_stream_error("Record stream has a chunk header that is not valid");
    }
    if (const uint16_t unknown = common.flags & ~ondisk::known_chunk_flags) {
        throw record_stream_error(fmt::format("Record stream has a chunk with flags {:#x} that this release does not define", unknown));
    }
    const size_t chunk_size = ondisk::unpadded_chunk_size(common);
    if (chunk_size > max_stream_chunk_size) {
        throw record_stream_error(fmt::format("Record stream has a chunk of {} bytes, more than the limit of {} bytes",
                chunk_size, max_stream_chunk_size));
    }
    return chunk_size;
}

void stream_chunk_assembler::copy_front(char* out, size_t n) const {
    for (auto it = _buffers.begin(); n > 0; ++it) {
        const size_t len = std::min(n, it->size());
        out = std::copy_n(it->get(), len, out);
        n -= len;
    }
}

temporary_buffer<char> stream_chunk_assembler::take_front(size_t n) {
    _size -= n;
    auto& front = _buffers.front();
    // A chunk that is in one buffer is shared, not copied.
    if (front.size() >= n) {
        auto chunk = front.share(0, n);
        front.trim_front(n);
        if (front.empty()) {
            _buffers.pop_front();
        }
        return chunk;
    }
    temporary_buffer<char> chunk(n);
    copy_front(chunk.get_write(), n);
    while (n > 0) {
        auto& buf = _buffers.front();
        const size_t len = std::min(n, buf.size());
        buf.trim_front(len);
        n -= len;
        if (buf.empty()) {
            _buffers.pop_front();
        }
    }
    return chunk;
}

record_stream_sink::record_stream_sink(table_id table, table_catalog& catalog, column_mapping_registry& mappings,
        segment_writer write_segment, seastar::gate::holder segment_manager_holder,
        utils::phased_barrier::operation table_stream)
    : _table(table)
    , _catalog(catalog)
    , _mappings(mappings)
    , _write_segment(std::move(write_segment))
    , _segment_manager_holder(std::move(segment_manager_holder))
    , _table_stream(std::move(table_stream))
{
}

record_stream_sink::~record_stream_sink() {
    // close() and abort() give the buffers back to the pool, so a sink that still has a buffer
    // was not closed or aborted, which is a bug of the caller. The pool drops such a buffer, so
    // the error is not fatal.
    if (std::ranges::none_of(_buffers, [] (const group_buffer& gb) { return bool(gb.buffer); })) {
        return;
    }
    on_internal_error_noexcept(logstor_logger, fmt::format("Record stream sink of table {} was destroyed before close() or abort()", _table));
    // The index updates can fail when the buffers are dropped. Consume them, so that they are not
    // reported as ignored.
    for (auto& gb : _buffers) {
        for (auto& update : gb.index_updates) {
            (void)std::move(update).handle_exception([] (std::exception_ptr) {});
        }
    }
}

void record_stream_sink::set_buffers(std::vector<owned_write_buffer> buffers) noexcept {
    if (buffers.size() != _buffers.size()) {
        on_fatal_internal_error(logstor_logger, fmt::format("A record stream sink takes {} buffers, not {}", _buffers.size(), buffers.size()));
    }
    for (size_t i = 0; i < _buffers.size(); ++i) {
        _buffers[i].buffer = std::move(buffers[i]);
    }
}

future<> record_stream_sink::put(std::span<temporary_buffer<char>> data) {
    check_not_released();
    throw_if_failed();
    auto mark_failed = defer([this] () noexcept { _failed = true; });
    // The caller can release the storage of `data` when put() returns, which is before the chunks
    // are written, so put() moves all the buffers before the first suspension.
    for (auto& buf : data) {
        _assembler.push(std::move(buf));
    }
    while (auto chunk = _assembler.next_chunk()) {
        co_await write_chunk(std::move(*chunk));
    }
    mark_failed.cancel();
}

future<> record_stream_sink::close() {
    check_not_released();
    auto f = co_await coroutine::as_future(write_buffered_records());
    if (f.failed()) {
        co_await abort();
        co_await std::move(f);
    }
    co_await release();
}

future<> record_stream_sink::abort() {
    if (_released) {
        co_return;
    }
    for (auto& gb : _buffers) {
        if (gb.buffer) {
            co_await gb.buffer->abort_writes(std::make_exception_ptr(std::runtime_error(fmt::format(
                    "Record stream of table {} was aborted before its records were written", _table))));
        }
        for (auto& update : std::exchange(gb.index_updates, {})) {
            co_await std::move(update).handle_exception([] (std::exception_ptr) {});
        }
    }
    co_await release();
}

void record_stream_sink::throw_if_failed() const {
    if (_failed) {
        throw record_stream_error(fmt::format("Record stream of table {} takes no more data after a failure", _table));
    }
}

void record_stream_sink::check_not_released() const {
    if (_released) {
        on_internal_error(logstor_logger, fmt::format("Record stream sink of table {} was used after close() or abort()", _table));
    }
}

future<> record_stream_sink::write_chunk(temporary_buffer<char> bytes) {
    auto chunk = co_await parse_chunk(std::move(bytes));
    if (!chunk) {
        throw record_stream_error(fmt::format("Record stream of table {} has a chunk that is not valid", _table));
    }
    register_column_mappings(*chunk);
    for (const auto& record : chunk->records()) {
        co_await write_record(record);
    }
}

void record_stream_sink::register_column_mappings(const scanned_chunk& chunk) {
    for (const auto& e : chunk.schema_table()) {
        if (e.table != _table) {
            throw record_stream_error(fmt::format("Record stream of table {} has a chunk that lists schema version {} of table {}",
                    _table, e.schema_version, e.table));
        }
        try {
            _mappings.add(e.table, e.schema_version, e.mapping);
        } catch (const std::runtime_error&) {
            std::throw_with_nested(record_stream_error(fmt::format("Record stream of table {} cannot register the column mapping of schema version {}",
                    _table, e.schema_version)));
        }
    }
}

future<> record_stream_sink::write_record(const chunk_record& record) {
    const auto& header = record.header;
    if (header.table != _table) {
        throw record_stream_error(fmt::format("Record stream of table {} has a record of table {}", _table, header.table));
    }
    // The scan of a chunk fails at a record whose schema version the schema table does not list,
    // and the sink registered the schema table before the records.
    const auto* mapping = _mappings.find(header.table, header.schema_version);
    if (!mapping) [[unlikely]] {
        on_internal_error(logstor_logger, fmt::format("Record stream of table {} has a record of schema version {}, which has no column mapping",
                _table, header.schema_version));
    }
    auto writer = log_record_bytes_writer(header, record.bytes, *mapping);
    // The buffers of a sink have the same size.
    const auto max_record_size = chunk_layout::max_record_size(_buffers[0].buffer->buffer_size(), segment_kind::full, *mapping);
    if (writer.record_size() > max_record_size) {
        throw record_stream_error(fmt::format("Record stream of table {} has a record of {} bytes, more than the limit of {} bytes",
                _table, writer.record_size(), max_record_size));
    }

    auto key = header.index_key();
    auto* gb = co_await buffer_for(find_target(key.token()));
    if (!gb->buffer->fits(writer)) {
        co_await flush(*gb);
    }

    auto* index = &gb->target.cg->logstor_index();
    gb->index_updates.push_back(gb->buffer->write(writer).then_unpack(
            [index, key = std::move(key), timestamp = header.timestamp] (record_location location, seastar::gate::holder) {
        index->insert(key, index_entry{.location = location, .timestamp = timestamp});
    }));
}

write_target record_stream_sink::find_target(dht::token token) {
    auto target = _catalog.find_for_write(_table, token);
    if (target.cg) {
        return target;
    }
    // The catalog gives no group in three cases. A lookup with no holders shows which case applies.
    const auto [index, group] = _catalog.find(_table, token);
    if (!index) {
        throw std::runtime_error(fmt::format("Record stream of table {} cannot continue, because the table does not exist", _table));
    }
    if (!group) {
        throw record_stream_error(fmt::format("Record stream of table {} has a record with token {} that no compaction group of this shard owns",
                _table, token));
    }
    throw std::runtime_error(fmt::format("Record stream of table {} cannot write a record with token {}, because its compaction group stops",
            _table, token));
}

// Returns the buffer of the group of `target`.
// A group without a buffer takes a buffer without a group, or else the buffer that the last record
// did not use, after its records are written. So when a storage group enters split mode during the
// stream, the buffer of its main group goes to a new group as soon as records of both new groups
// arrive, and the holders of the main group do not keep the storage group from becoming ready for
// the split.
future<record_stream_sink::group_buffer*> record_stream_sink::buffer_for(write_target target) {
    static_assert(record_stream_sink_buffers == 2, "the choice of the buffer to write out assumes two buffers");
    for (size_t i = 0; i < _buffers.size(); ++i) {
        if (_buffers[i].target.cg == target.cg) {
            _last_used = i;
            co_return &_buffers[i];
        }
    }
    auto unused = std::ranges::find_if(_buffers, [] (const group_buffer& gb) { return !gb.target.cg; });
    const size_t i = unused != _buffers.end() ? size_t(unused - _buffers.begin()) : 1 - _last_used;
    auto& gb = _buffers[i];
    if (gb.target.cg) {
        co_await flush(gb);
    }
    gb.target = std::move(target);
    _last_used = i;
    co_return &gb;
}

future<> record_stream_sink::write_buffered_records() {
    throw_if_failed();
    if (_assembler.has_partial_chunk()) {
        throw record_stream_error(fmt::format("Record stream of table {} ended inside a chunk", _table));
    }
    for (auto& gb : _buffers) {
        co_await flush(gb);
    }
}

// Writes the records of the buffer to a segment of its group and waits for their index updates.
// The buffer keeps its group.
future<> record_stream_sink::flush(group_buffer& gb) {
    if (gb.buffer->has_data()) {
        co_await _write_segment(*gb.buffer, *gb.target.cg);
    }
    auto updates = std::exchange(gb.index_updates, {});
    co_await when_all_succeed(updates.begin(), updates.end());
    co_await gb.buffer->close();
    gb.buffer->reset();
}

future<> record_stream_sink::release() noexcept {
    _released = true;
    for (auto& gb : _buffers) {
        if (gb.buffer) {
            // The pool takes back only a closed buffer.
            co_await gb.buffer->close();
            gb.buffer.reset();
        }
        gb.target = {};
    }
    _table_stream = {};
    _segment_manager_holder.release();
}

}
