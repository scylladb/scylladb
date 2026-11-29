/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <functional>
#include <iterator>
#include <optional>
#include <span>
#include <type_traits>
#include <utility>
#include <vector>

#include <seastar/core/fstream.hh>
#include <seastar/core/simple-stream.hh>
#include <seastar/core/temporary_buffer.hh>

#include "replica/logstor/ondisk.hh"
#include "utils/small_vector.hh"

namespace replica::logstor {

// Returns the header of the chunk at the start of `in`, or nullopt if the header is not
// valid. This function does not read the chunk body, so only a segment_scanner can find a torn
// chunk. Throws std::runtime_error if the chunk has a format version that this code does not read
// or an unknown flag. `segment_id` is the segment that `in` reads, and the error message names it.
future<std::optional<ondisk::chunk_header>> read_chunk_header(seastar::input_stream<char>& in, log_segment_id segment_id);

// Reads a segment through its input stream, and keeps the position in the segment of what it
// reads next.
class segment_reader {
public:
    explicit segment_reader(seastar::input_stream<char>& in) noexcept : _in(in) {}

    size_t position() const noexcept {
        return _position;
    }

    future<temporary_buffer<char>> read_exactly(size_t n) {
        _position += n;
        return _in.read_exactly(n);
    }

    // Reads an on-disk T, or returns nullopt if the stream ends first.
    template <typename T>
    future<std::optional<T>> read() {
        constexpr size_t size = ser::serializer<T>::serialized_size;
        return read_exactly(size).then([] (temporary_buffer<char> buf) -> std::optional<T> {
            if (buf.size() < size) {
                return std::nullopt;
            }
            return ser::deserialize_from_buffer(buf, std::type_identity<T>{});
        });
    }

    // Does nothing if the reader is at or past the position already.
    future<> skip_to(size_t position) {
        if (_position >= position) {
            return make_ready_future<>();
        }
        auto n = position - _position;
        _position = position;
        return _in.skip(n);
    }

private:
    seastar::input_stream<char>& _in;
    size_t _position = 0;
};

// A record of a chunk. The views point into the chunk body.
struct chunk_record : ondisk::parsed_record_frame {
    record_location location;

    log_record to_log_record() const {
        return log_record{header, record_value(bytes.value)};
    }
};

// The entries of the schema table of a chunk. Their mapping views point into the chunk's body.
using schema_table_entries = utils::small_vector<ondisk::schema_table_entry, 2>;

class scanned_chunk;

// The records of a chunk body, in order. The range ends at the end of the record frames, before the
// schema table.
// An increment of the iterator throws std::runtime_error at a record frame that does not fit in the
// rest of the record frames, at a record with an unknown flag, as parse_record_frame() does, and at
// a record whose schema version the chunk does not list for the record's table.
class chunk_records {
public:
    class iterator {
    public:
        using value_type = chunk_record;
        using difference_type = std::ptrdiff_t;

        explicit iterator(const scanned_chunk& chunk);

        const chunk_record& operator*() const noexcept { return *_current; }
        const chunk_record* operator->() const noexcept { return &*_current; }
        iterator& operator++() {
            read_next();
            return *this;
        }
        void operator++(int) { read_next(); }
        bool operator==(std::default_sentinel_t) const noexcept { return !_current; }

    private:
        const scanned_chunk* _chunk;
        // What is left of the record frames after the current one.
        simple_memory_input_stream _records;
        std::optional<chunk_record> _current;

        void read_next();
    };

    explicit chunk_records(const scanned_chunk& chunk) noexcept : _chunk(chunk) {}

    iterator begin() const { return iterator(_chunk); }
    std::default_sentinel_t end() const noexcept { return {}; }

private:
    const scanned_chunk& _chunk;
};

// Holds a chunk whose header is valid: a chunk of the same use of the segment as the first chunk,
// which a segment_scanner reads, or a stream chunk, which parse_chunk() reads.
class scanned_chunk {
public:
    const segment_info& info() const noexcept { return _info; }
    // False if the body does not match its body CRC or is cut short. Such a chunk has no records:
    // a torn chunk can hold records of an earlier use of the segment that parse cleanly.
    bool body_valid() const noexcept { return _body_valid; }
    chunk_records records() const noexcept { return chunk_records(*this); }
    // Returns the entries of the schema table, or none if the body is not valid. Each record of the
    // chunk has the schema version and the table of one of the entries.
    std::span<const ondisk::schema_table_entry> schema_table() const noexcept { return _schema_table; }

private:
    log_segment_id _segment_id;
    segment_info _info;
    // The body holds the records and then the schema table.
    temporary_buffer<char> _body;
    size_t _records_size;
    // Holds the offset of the body in the segment, or in the stream chunk that parse_chunk() read.
    // The record locations are offsets from the same start.
    size_t _body_position;
    bool _body_valid;
    schema_table_entries _schema_table;

    friend class segment_scanner;
    friend class chunk_records::iterator;
    friend future<std::optional<scanned_chunk>> parse_chunk(temporary_buffer<char>);

    // The record frames, or nothing if the body is not valid.
    std::span<const char> record_bytes() const noexcept {
        return _body_valid ? std::span<const char>(_body.get(), _records_size) : std::span<const char>();
    }

    scanned_chunk(log_segment_id segment_id, segment_info info, temporary_buffer<char> body, size_t records_size, size_t body_position,
            bool body_valid, schema_table_entries schema_table)
        : _segment_id(segment_id)
        , _info(std::move(info))
        , _body(std::move(body))
        , _records_size(records_size)
        , _body_position(body_position)
        , _body_valid(body_valid)
        , _schema_table(std::move(schema_table))
    {}

    // Returns a chunk whose body is not read, because the body is cut short or goes past the end of
    // the segment.
    static scanned_chunk without_body(log_segment_id segment_id, segment_info info, size_t body_position) {
        return scanned_chunk(segment_id, std::move(info), {}, 0, body_position, false, {});
    }
};

// Returns the chunk that `chunk` holds, which is one whole chunk in memory, as a stream receives it.
// Returns nothing if the chunk header or the body is not valid, or if `chunk` holds more or fewer
// bytes than the chunk.
// Throws std::runtime_error if the chunk has a format version or a flag that this release does not
// read, or if its schema table does not parse.
//
// The record locations are offsets in `chunk`. Their segment is `log_segment_id{}`, which is
// segment 0 and not the segment of the records, so the caller must not use it.
future<std::optional<scanned_chunk>> parse_chunk(temporary_buffer<char> chunk);

// Scans the chunks of a segment in order. The scanner reads from the stream, and does not close
// it. The scan handles a chunk in one of these ways:
//
//   - At a chunk whose header is invalid or cut short, or whose segment_seq is not the one of
//     the first chunk, the scan stops and does not return the chunk.
//   - At a chunk whose body is cut short, the scan returns the chunk with its info and no records,
//     and then stops.
//   - At a chunk whose body fails its CRC check, the scan returns the chunk with its info and no
//     records, and then continues at the next chunk.
//   - At the only chunk of a full segment, the scan returns the chunk and then stops.
//   - At a chunk that has the segment_seq of the segment and a format version that this code does
//     not read or an unknown flag, next_chunk() throws std::runtime_error. Such a chunk is from
//     another release and does not mark the end of the segment.
//
// The scanner parses the schema table of a chunk whose body is valid before it returns the chunk,
// and next_chunk() throws std::runtime_error if the table does not parse. The iteration over the
// records of the chunk throws if the table does not list the version of a record.
class segment_scanner {
public:
    segment_scanner(seastar::input_stream<char>& in, log_segment_id segment_id, size_t segment_size);
    segment_scanner(const segment_scanner&) = delete;
    segment_scanner& operator=(const segment_scanner&) = delete;

    // The next chunk, or nullptr at the end of the scan. The chunk, and the views of its records,
    // are valid until the next call.
    future<const scanned_chunk*> next_chunk();

private:
    segment_reader _reader;
    log_segment_id _segment_id;
    size_t _segment_size;
    std::optional<segment_sequence> _segment_seq;
    std::optional<scanned_chunk> _chunk;
    // last: the chunk returned last is the last chunk of the scan. done: next_chunk() returned
    // nullptr.
    enum class scan_state { more, last, done };
    scan_state _state = scan_state::more;
    // The number of chunks whose body does not match its CRC or is cut short by the end of the
    // stream, and whether the last chunk of the scan is one of them.
    size_t _failed_chunks = 0;
    bool _last_chunk_failed = false;

    future<std::optional<scanned_chunk>> read_chunk();
    void report_failed_chunks() const;
};

using streamed_buffer_consumer = std::function<future<>(bytes_view)>;

// Rewrites the initial streamed logstor chunk header to the local segment sequence and
// forwards subsequent bytes unchanged. This preserves the current branch's streaming
// behavior, which only rewrites the first streamed chunk header.
class streamed_segment_rewriter {
    log_segment_id _target_segment;
    segment_sequence _target_seq;
    streamed_buffer_consumer _on_buffer;
    std::vector<char> _pending_data;
    std::optional<size_t> _initial_header_size;
    bool _header_rewritten = false;

    ondisk::chunk_header_common read_chunk_header_common() const;
    void maybe_parse_initial_header();
    void rewrite_chunk_header();
    future<> flush_pending_data();

public:
    streamed_segment_rewriter(log_segment_id target_segment, segment_sequence target_seq, streamed_buffer_consumer on_buffer);

    future<> put(std::span<temporary_buffer<char>> data);
    future<> close();

    size_t buffer_size() const noexcept;
};

}
