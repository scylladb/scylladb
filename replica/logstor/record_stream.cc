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
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/util/defer.hh>

#include <fmt/format.h>

#include "replica/logstor/column_mapping_registry.hh"
#include "replica/logstor/index.hh"
#include "replica/logstor/table_catalog.hh"
#include "serializer.hh"
#include "utils/error_injection.hh"

namespace replica::logstor {

record_stream_source::record_stream_source(table_id table, const primary_index& index, const column_mapping_registry& mappings,
        utils::chunked_vector<listed_segment> segments, chunk_reader read_chunks, size_t max_chunk_size, record_stream_stats& stats)
    : _table(table)
    , _index(index)
    , _mappings(mappings)
    , _segments(std::move(segments))
    , _read_chunks(std::move(read_chunks))
    , _stats(stats)
    , _buffer(max_chunk_size, segment_kind::full)
{
    _listed_uses.reserve(_segments.size());
    for (const auto& segment : _segments) {
        _listed_uses.push_back(segment.use);
    }
    std::ranges::sort(_listed_uses, {}, &segment_use::id);
}

future<temporary_buffer<char>> record_stream_source::get() {
    co_await utils::get_local_injector().inject("logstor_record_source_wait", utils::wait_for_message(std::chrono::minutes(5)));
    while (_chunks.empty() && _next_segment < _segments.size()) {
        const auto i = _next_segment++;
        co_await collect_records(_segments[i].use.id());
        // The records to send are in the buffer or in sealed chunks, so the segment can be freed
        // and used again from now on. Its use stays in `_listed_uses`, so in_list() can see that
        // the segment was used again.
        _segments[i].ref = {};
    }
    if (_chunks.empty() && _buffer.has_data()) {
        seal_chunk();
    }
    // An empty buffer ends the stream, so the source gives only a chunk with records.
    if (_chunks.empty()) {
        co_return temporary_buffer<char>();
    }
    auto chunk = std::move(_chunks.front());
    _chunks.pop_front();
    co_return chunk;
}

future<> record_stream_source::collect_records(log_segment_id segment_id) {
    bool found_chunk = false;
    co_await _read_chunks(segment_id, [this, segment_id, &found_chunk] (const scanned_chunk& chunk) -> future<> {
        found_chunk = true;
        const auto& info = chunk.info();
        // The reference of the source keeps a listed segment from another use until the read, so
        // apart from a corruption on disk, a segment that fails this check is a bug.
        if (!chunk.body_valid() || info.kind() != segment_kind::full || std::get<segment_info::full>(info.v).table != _table) {
            throw record_stream_error(fmt::format("Record stream of table {} cannot send {}: it is not a valid full segment of the table",
                    _table, segment_id));
        }
        for (const auto& record : chunk.records()) {
            co_await coroutine::maybe_yield();
            if (should_send(record)) {
                add_record(segment_id, record);
            }
        }
    });
    if (!found_chunk) {
        throw record_stream_error(fmt::format("Record stream of table {} cannot send {}: it has no valid chunk", _table, segment_id));
    }
}

bool record_stream_source::should_send(const chunk_record& record) const {
    // The index entry of the key tells which record of the key is live now:
    // - At a key that has no index entry, an erase removed the key, so the source drops the record.
    // - At an entry that points at the record, the record is live, so the source sends it.
    // - At an entry that points at another record in the list, the stream carries that other
    //   record, so the source drops this one. A listed segment gets no new records, so the entry
    //   already pointed at that other record when the list was made.
    // - At an entry that points at a record outside the list, a write or compaction made that
    //   record after the list, and the stream does not carry it. The source sends this record,
    //   because the write-both stage can fail to apply the new write on the new replica, which
    //   must then have the older record.
    // The source releases each listed segment after it reads the segment, so a listed id can name
    // a segment that was freed and used again. A record in the new use of the segment is outside
    // the list, so in_list() checks the use of the segment, not only its id.
    const auto entry = _index.find(record.header.index_key());
    if (!entry) {
        return false;
    }
    if (entry->location == record.location) {
        return true;
    }
    return !in_list(entry->location.segment);
}

bool record_stream_source::in_list(log_segment_id segment_id) const {
    const auto it = std::ranges::lower_bound(_listed_uses, segment_id, {}, &segment_use::id);
    return it != _listed_uses.end() && it->id() == segment_id && it->current();
}

void record_stream_source::add_record(log_segment_id segment_id, const chunk_record& record) {
    // The scan of a chunk fails at a record whose schema version the schema table does not list, and
    // the chunk reader registered the schema table.
    const auto* mapping = _mappings.find(record.header.schema_version);
    if (!mapping) [[unlikely]] {
        on_internal_error(logstor_logger, fmt::format("Record stream of table {} has a record at {} of schema version {}, which has no column mapping",
                _table, record.location, record.header.schema_version));
    }
    auto writer = log_record_bytes_writer(record.header, record.bytes, *mapping);
    // A segment of the sender can be larger than a stream chunk, so a record of the segment can be
    // too large for the stream.
    const auto max_record_size = chunk_layout::max_record_size(_buffer.buffer_size(), segment_kind::full, *mapping);
    if (writer.record_size() > max_record_size) {
        throw record_stream_error(fmt::format("Record stream of table {} cannot send a record of {} bytes in {}, more than the limit of {} bytes",
                _table, writer.record_size(), segment_id, max_record_size));
    }
    if (!_buffer.fits(writer)) {
        seal_chunk();
    }
    _buffer.append(writer);
}

void record_stream_source::seal_chunk() {
    // The receiver does not read the segment sequence. parse_chunk() accepts only a chunk with the
    // segment id `log_segment_id{}`.
    const auto sealed = _buffer.seal(log_segment_id{}, segment_sequence{0}, _table);
    _stats.records_sent += _buffer.record_count();
    // The receiver takes the size of a chunk from its header, so the chunk goes without the padding
    // after its records.
    const auto chunk = sealed.substr(0, _buffer.unpadded_size());
    _chunks.emplace_back(reinterpret_cast<const char*>(chunk.data()), chunk.size());
    _buffer.reset();
}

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
    if (const uint16_t unknown = common.flags & ondisk::required_flags & ~ondisk::known_chunk_flags) {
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
        utils::phased_barrier::operation table_stream, record_stream_stats& stats)
    : _table(table)
    , _catalog(catalog)
    , _mappings(mappings)
    , _write_segment(std::move(write_segment))
    , _segment_manager_holder(std::move(segment_manager_holder))
    , _table_stream(std::move(table_stream))
    , _stats(stats)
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
    // The scan of a chunk fails at a record whose schema version the schema table does not list,
    // and the sink registered the schema table before the records. register_column_mappings() fails
    // at a schema version of another table, so the record is a record of the table of the stream.
    const auto* mapping = _mappings.find(header.schema_version);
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
            [stats = &_stats, index, key = std::move(key), timestamp = header.timestamp] (record_location location, seastar::gate::holder) {
        ++stats->records_received;
        const index_entry entry{.location = location, .timestamp = timestamp};
        const auto outcome = index->insert(key, entry);
        if (outcome.result == primary_index::insert_result::tied) {
            // Known limit: a streamed record replaces a stored record with the same timestamp, and
            // does not merge with it. See SCYLLADB-6194.
            index->replace_if(key, *outcome.previous_entry, entry);
        } else if (!outcome.inserted()) {
            ++stats->records_superseded;
        }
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
        utils::get_local_injector().inject("logstor_stream_sink_after_flush", [] {
            throw std::runtime_error("logstor_stream_sink_after_flush injection");
        });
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
