/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <array>
#include <deque>
#include <optional>
#include <span>
#include <stdexcept>
#include <vector>

#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/iostream.hh>
#include <seastar/core/temporary_buffer.hh>
#include <seastar/util/noncopyable_function.hh>

#include "replica/logstor/compaction.hh"
#include "replica/logstor/segment_ref.hh"
#include "replica/logstor/segment_scanner.hh"
#include "replica/logstor/write_buffer.hh"
#include "utils/chunked_vector.hh"
#include "utils/phased_barrier.hh"

namespace replica::logstor {

class column_mapping_registry;
class table_catalog;

// A chunk of a stream is at most this long. The limit is part of the stream protocol and does not
// follow the segment size of the sender or of the receiver, so that nodes with other segment sizes
// can stream to each other. The limit is the default segment size, so a record that a full segment
// of that size holds fits a stream chunk.
inline constexpr size_t max_stream_chunk_size = 128 * 1024;

// The sink and the source throw this error when a record stream is not valid, for example when a
// chunk does not parse, a record is not of the table of the stream, the stream ends inside a chunk,
// or a segment of the sender is not a full segment of the table.
class record_stream_error : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

// Counts the records of the record streams of a shard.
struct record_stream_stats {
    // Counts the records that the sources of the shard sent.
    uint64_t records_sent{0};
    // Counts the records that the sinks of the shard wrote to segments.
    uint64_t records_received{0};
    // Counts the received records that were older than the record of their key in the index, so
    // they were dead when they were written.
    uint64_t records_superseded{0};
};

// The sender of a record stream. It sends the live records of a compaction group from a list of
// segments that the segment manager makes, in chunks of at most `max_chunk_size` bytes, and then
// gives an empty buffer.
//
// The stream has these properties:
// - The stream carries each record that is live when the list is made, unless an erase removes
//   the key of the record later.
// - The stream does not carry a write that comes after the list. The write-both stage of the
//   migration applies such a write on the new replica.
// - The stream can carry more than one record of a key, and the receiver keeps the newest.
// - Compaction, a split and a merge of the group can run during the stream. The source holds each
//   listed segment until it reads the segment, and compaction does not select a held segment, so
//   that the segment and its copies do not both use space. A split compaction still rewrites a
//   held segment that straddles the split.
// - Each chunk of the stream lists the column mapping of each schema version of its records in its
//   schema table, as a chunk on disk does, so that the receiver can read the records with no other
//   copy of the mappings.
// - The stream fails at a segment that is not a valid full segment of the table, and at a record
//   that does not fit a stream chunk, so that the stream does not lose records without notice.
class record_stream_source final : public data_source_impl {
public:
    // Calls the function with each chunk of the segment, in order. The registry of the source must
    // have the column mappings that the schema table of a chunk lists before the function gets the
    // chunk.
    using chunk_reader = noncopyable_function<future<>(log_segment_id, noncopyable_function<future<>(const scanned_chunk&)>)>;

    // `segments` is the list: the reference of the source to each segment, and the use of the
    // segment at the list, in the order in which the source reads the segments.
    // The stream protocol limits `max_chunk_size` to max_stream_chunk_size. A smaller limit lets a
    // test split a segment that the index can hold.
    record_stream_source(table_id table, const primary_index& index, const column_mapping_registry& mappings,
            utils::chunked_vector<listed_segment> segments, chunk_reader read_chunks, size_t max_chunk_size, record_stream_stats& stats);

    future<temporary_buffer<char>> get() override;

private:
    table_id _table;
    const primary_index& _index;
    const column_mapping_registry& _mappings;
    // Holds the use of each listed segment, in ascending order of the ids, so that in_list() can
    // search them.
    utils::chunked_vector<segment_use> _listed_uses;
    // Holds the listed segments in the read order. The source drops the reference to each segment
    // after it reads the segment.
    utils::chunked_vector<listed_segment> _segments;
    size_t _next_segment = 0;
    chunk_reader _read_chunks;
    record_stream_stats& _stats;
    // Holds the chunk that takes the next record.
    chunk_builder _buffer;
    // Holds the sealed chunks that get() did not give yet. The records of one segment can fill
    // more than one chunk.
    std::deque<temporary_buffer<char>> _chunks;

    future<> collect_records(log_segment_id segment_id);
    // Returns true if the stream must carry the record.
    bool should_send(const chunk_record& record) const;
    // Returns true if the segment is in the list and still in its listed use.
    bool in_list(log_segment_id segment_id) const;
    void add_record(log_segment_id segment_id, const chunk_record& record);
    void seal_chunk();
};

// Cuts the bytes of a stream into chunks. The bytes arrive in buffers of any size, so a chunk can
// start in one buffer and end in a later one.
class stream_chunk_assembler {
    std::deque<temporary_buffer<char>> _buffers;
    size_t _size = 0;
    // Holds the size of the chunk at the front after its chunk header arrived.
    std::optional<size_t> _chunk_size;

    size_t read_chunk_size() const;
    void copy_front(char* out, size_t n) const;
    temporary_buffer<char> take_front(size_t n);

public:
    void push(temporary_buffer<char>);

    // Returns the next whole chunk, or nothing if not all bytes of the chunk arrived yet.
    // Throws record_stream_error if the chunk header is not valid, is not of a full segment, has a
    // format version or a flag that this release does not read, or gives a chunk longer than
    // max_stream_chunk_size.
    // This function does not check the CRCs, because parse_chunk() checks them.
    std::optional<temporary_buffer<char>> next_chunk();

    // Returns true if bytes arrived that are not in a chunk that next_chunk() returned.
    bool has_partial_chunk() const noexcept {
        return _size > 0;
    }
};

// A record stream sink has a buffer for each of two compaction groups, because a storage group in
// split mode gives the records of one tablet to two groups, and the sender can send the records of
// the two groups mixed.
inline constexpr size_t record_stream_sink_buffers = 2;

// The receiver of a record stream. It packs the records of each compaction group into full
// segments of that group, as compaction does, and adds each record to the index of its group when
// its segment is written. A record that is older than the record of its key in the index stays in
// its segment as dead space.
//
// The segment manager makes the sink. The sink finds the compaction group of each record in the
// table catalog of the segment manager. Before the sink writes the records of a chunk, it adds the
// column mappings that the schema table of the chunk lists to the registry of the segment manager,
// so that the segments of the sink list them too.
// The sink keeps three things until close() or abort(): a gate holder of the segment manager,
// record_stream_sink_buffers buffers of its pool, and `table_stream`, which keeps the stream in
// progress for the table.
// The caller must call one of the two, and must not start a call while another call is in
// progress.
class record_stream_sink {
public:
    // Writes the buffer as a full segment of the group, and completes the writes of the buffer.
    using segment_writer = noncopyable_function<future<>(full_write_buffer&, logstor_group&)>;

    // The sink has no buffers until set_buffers().
    record_stream_sink(table_id table, table_catalog& catalog, column_mapping_registry& mappings,
            segment_writer write_segment, seastar::gate::holder segment_manager_holder,
            utils::phased_barrier::operation table_stream, record_stream_stats& stats);
    record_stream_sink(const record_stream_sink&) = delete;
    record_stream_sink& operator=(const record_stream_sink&) = delete;
    ~record_stream_sink();

    // Gives the sink its buffers, which it closes in close() and abort().
    // `buffers` holds record_stream_sink_buffers buffers.
    // The caller must call set_buffers() once, before put() or close().
    void set_buffers(std::vector<owned_write_buffer> buffers) noexcept;

    // Writes the records of each whole chunk in `data`. After a put() fails, the sink refuses
    // put() and close(), and the caller must call abort().
    future<> put(std::span<temporary_buffer<char>> data);

    // Writes the records that are in the buffers. Fails and writes nothing if the stream ends inside
    // a chunk or if a put() failed. A close() that fails releases the sink as abort() does, so the
    // caller does not have to call abort() after it.
    future<> close();

    // Drops the records that are in the buffers. The segments that the sink wrote stay in their
    // groups.
    // A close() or an abort() releases the sink, and the caller must not call put() or close()
    // after it. An abort() of a released sink does nothing.
    future<> abort();

private:
    // The records of one compaction group that wait for their segment.
    struct group_buffer {
        owned_write_buffer buffer;
        // Holds the group of the records in the buffer, with its holders, as a normal write holds
        // them until its segment is in the group.
        // The buffer keeps its group after a flush only when the next record goes to the same group,
        // so the holders stay only while the buffer holds records of the group, and until close()
        // returns.
        write_target target;
        std::vector<future<>> index_updates;
    };

    table_id _table;
    table_catalog& _catalog;
    column_mapping_registry& _mappings;
    segment_writer _write_segment;
    seastar::gate::holder _segment_manager_holder;
    // Keeps the stream in progress for the table.
    utils::phased_barrier::operation _table_stream;
    record_stream_stats& _stats;
    // Each buffer goes back to the pool of the segment manager at its destruction, so the
    // declaration of the buffers comes after the gate holder.
    std::array<group_buffer, record_stream_sink_buffers> _buffers;
    // Holds the index in `_buffers` of the buffer of the last record.
    size_t _last_used = 0;
    stream_chunk_assembler _assembler;
    // This flag is true after a put() fails. A failed put() can leave part of a chunk in the buffer
    // and in the assembler, so the sink must not take more data after the failure.
    bool _failed = false;
    // This flag is true after release(), which gives the buffers back to the pool.
    bool _released = false;

    void throw_if_failed() const;
    // Calls on_internal_error() after release(), because a sink without buffers cannot write.
    void check_not_released() const;
    future<> write_chunk(temporary_buffer<char> bytes);
    // Adds the entries of the schema table of the chunk to the registry.
    // Throws record_stream_error if an entry is not of the table of the stream, or if the registry
    // rejects an entry.
    void register_column_mappings(const scanned_chunk& chunk);
    future<> write_record(const chunk_record& record);
    // Returns the compaction group of the token, with the holders that a write to the group takes.
    // Throws if the table catalog gives no group that takes a write of the token.
    write_target find_target(dht::token token);
    future<group_buffer*> buffer_for(write_target target);
    future<> write_buffered_records();
    future<> flush(group_buffer& gb);
    future<> release() noexcept;
};

}
