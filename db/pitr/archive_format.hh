/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <algorithm>
#include <map>
#include <memory>
#include <optional>
#include <stdexcept>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <seastar/core/file.hh>
#include <seastar/core/future.hh>
#include <seastar/core/iostream.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/temporary_buffer.hh>

#include "db/commitlog/replay_position.hh"
#include "mutation/frozen_mutation.hh"
#include "mutation/timestamp.hh"
#include "schema/schema.hh"
#include "seastarx.hh"
#include "utils/chunked_vector.hh"

/// The format of the archived commitlog: the objects that point-in-time
/// recovery writes to object storage with the writes that were recorded in the
/// commitlog, and reads back when it restores a table.
///
/// An object holds what one node wrote to any number of tables. Each section has
/// the writes of one table in the commitlog of one shard. The sections of each
/// table are together, so a restore reads only this part of the object. The
/// layout is:
///
///     table 1, shard 0 | table 1, shard 5 | table 2, shard 0 | ... | footer | trailer
///
/// * A section is a sequence of blocks. Together, the uncompressed blocks are
///   the writes (archived_write), in the order in which they were added, each
///   preceded by its size. A write may span blocks. Each block is compressed
///   and has a checksum.
/// * The footer (archive_footer) lists the sections, and tells until where the
///   commitlog of each shard was archived.
/// * The trailer has a fixed size, and holds the footer's size, the version of
///   the format, a checksum, and a magic number.
///
/// The footer and the trailer are at the end because this is easier for the
/// writer, which knows the sizes of the sections only after compressing them.
///
/// Everything is encoded by the IDL compiler's serializers (see
/// idl/pitr_archive.idl.hh). All integers are little-endian.
///
/// Objects are kept for as long as the retention period of the tables, so new
/// versions of Scylla must be able to read objects written by old ones. A
/// change that an old reader can't ignore, such as encrypting the sections,
/// must increase archive_format_version.
namespace db::pitr {

inline constexpr uint32_t archive_format_version = 1;

/// Thrown when an object can't be read: it is truncated or corrupted, or isn't
/// an archive object.
class malformed_archive_error : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

/// The object was written by a newer version of Scylla, in a version of the
/// format that this one doesn't know. The object itself may be good.
class unknown_archive_version_error : public malformed_archive_error {
public:
    using malformed_archive_error::malformed_archive_error;
};

/// One write in a section.
struct archived_write {
    // Where the write was recorded in the commitlog.
    db::replay_position position;
    // The columns of the schema version that the mutation uses. Set only in the
    // section's first write with this schema version.
    std::optional<column_mapping> mapping;
    frozen_mutation mutation;
};

/// The footer's description of one section.
struct table_section {
    table_id table;
    // The shard that wrote this, to its own commitlog.
    uint32_t shard = 0;
    // Where the section is in the object.
    uint64_t offset = 0;
    uint64_t size = 0;
    uint64_t uncompressed_size = 0;
    // The number of writes, and the range of their write timestamps.
    uint64_t writes = 0;
    api::timestamp_type min_timestamp = api::max_timestamp;
    api::timestamp_type max_timestamp = api::min_timestamp;

    bool operator==(const table_section&) const = default;
};

struct archive_footer {
    // Sorted by table and then by shard, with at most one section for both.
    utils::chunked_vector<table_section> sections;
    // For each shard whose commitlog is archived, the end of what was already
    // archived of it, in this object or in earlier ones. After the node
    // restarts, it continues from there.
    utils::chunked_vector<db::replay_position> archived_until;

    /// Returns the sections of this table. They are next to each other in the
    /// object too.
    auto find(table_id table) const {
        return std::ranges::equal_range(sections, table, {}, &table_section::table);
    }
};

/// Precedes each compressed block of a section.
struct archive_block_header {
    // The size of the block after and before compression, without this header.
    uint32_t size = 0;
    uint32_t uncompressed_size = 0;
    // Covers the fields above and the compressed block.
    uint32_t checksum = 0;
};

/// The last bytes of an object. Its layout must stay the same in all versions
/// of the format, because the version is read from it.
struct archive_trailer {
    uint32_t footer_size = 0;
    uint32_t version = 0;
    // Covers the footer and the fields above. It must cover the footer's size:
    // utils::crc32 starts from 0, so zero bytes that are wrongly taken as the
    // footer's beginning don't change it.
    uint32_t checksum = 0;
    uint64_t magic = 0;
};

/// The sections that one shard made for an object. They are already compressed.
/// Can also be read on another shard.
struct archive_part {
    struct section {
        // Without the offset, which depends on the object.
        table_section info;
        utils::chunked_vector<temporary_buffer<char>> blocks;
    };
    // Sorted by table.
    utils::chunked_vector<section> sections;
    size_t size = 0;
    // The approximate size of what the footer says about the sections.
    size_t footer_size = 0;
    // Everything that this shard wrote to its commitlog before this is in the
    // part, or was archived before.
    db::replay_position archived_until;
};

/// Writes an object that is made of these parts, which are of different shards.
/// Doesn't flush or close `out`. `archived_until` are the positions for the
/// footer, by shard. Returns the footer. All the arguments must stay alive until
/// the returned future resolves.
future<archive_footer> write_archive_object(output_stream<char>& out, const std::vector<const archive_part*>& parts,
        const std::map<uint32_t, db::replay_position>& archived_until);

/// Parts are not added to an object that already has a footer of this size, and a
/// writer whose sections take this much is full. To restore one table, the whole
/// footer is read to memory, also if the object has many thousands of other
/// tables.
inline constexpr size_t enough_footer_bytes = 512 * 1024;

/// Makes an archive_part. It is kept in memory, compressed, because the writes of
/// the different tables arrive interleaved.
class archive_writer {
    class section;
    std::map<table_id, section> _sections;
    size_t _size = 0;
    size_t _footer_size = 0;
public:
    archive_writer();
    ~archive_writer();
    archive_writer(archive_writer&&) noexcept;

    /// Adds a write to the section of its table. `mapping` describes the
    /// columns of the schema version that the mutation uses. A mutation that
    /// doesn't write anything is ignored.
    ///
    /// Until the returned future resolves, the writer must stay alive and add()
    /// must not be called again. If it fails, the writer can't be used any
    /// more.
    future<> add(db::replay_position position, const column_mapping& mapping, frozen_mutation mutation);

    /// Whether no writes were added.
    bool empty() const noexcept {
        return _sections.empty();
    }

    /// The approximate size of the part so far. Data that wasn't compressed
    /// yet, up to one block for each table, is counted by its uncompressed
    /// size.
    size_t size() const noexcept {
        return _size;
    }

    /// Like archive_part::footer_size.
    size_t footer_size() const noexcept {
        return _footer_size;
    }

    /// Ends the part. All the writes must be of this shard's commitlog, from
    /// before this position. The writer doesn't have to stay alive until the
    /// returned future resolves.
    future<archive_part> finish(db::replay_position archived_until) &&;
};

/// Reads a part of an archive object, and returns exactly `size` bytes.
using archive_read_function = noncopyable_function<future<temporary_buffer<char>>(uint64_t offset, size_t size)>;

/// Reads the footer of an archive object. Reads only the end of the object, in
/// small parts, usually one.
future<archive_footer> read_archive_footer(uint64_t object_size, archive_read_function read);

/// Reads the writes of one section.
class section_reader {
public:
    struct write {
        db::replay_position position;
        // The columns of the schema version that the mutation uses.
        lw_shared_ptr<const column_mapping> mapping;
        frozen_mutation mutation;
    };
private:
    input_stream<char> _in;
    table_section _section;
    std::unordered_map<table_schema_version, lw_shared_ptr<const column_mapping>> _mappings;
    // The uncompressed blocks that weren't fully consumed yet.
    std::vector<temporary_buffer<char>> _blocks;
    size_t _available = 0;
    // How much was read of the section so far.
    uint64_t _read = 0;
    uint64_t _uncompressed = 0;
    uint64_t _writes = 0;
public:
    /// `in` should provide the `section.size` bytes of the object that start at
    /// `section.offset`.
    section_reader(input_stream<char> in, table_section section);

    /// Returns the next write, or nullopt after the last one. Throws
    /// malformed_archive_error if the section is truncated or corrupted.
    future<std::optional<write>> next();

    future<> close() noexcept;
private:
    future<> read_block();
    // Waits until n uncompressed bytes are available.
    future<> ensure_available(size_t n);
    // Removes and returns the first n available bytes.
    std::vector<temporary_buffer<char>> consume(size_t n);
};

}
