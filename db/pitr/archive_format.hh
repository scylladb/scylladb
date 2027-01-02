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
#include "db/data_key_provider.hh"
#include "db/pitr/section_cipher.hh"
#include "locator/host_id.hh"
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
///   and has a checksum. If the table is encrypted at rest, each block is also
///   encrypted, after it is compressed.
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
/// change that an old reader can't ignore must increase archive_format_version.
namespace db::pitr {

inline constexpr uint32_t archive_format_version = 1;

/// Thrown when an object can't be read: it is truncated or corrupted, or isn't
/// an archive object.
class malformed_archive_error : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

/// This node can't get the key of an encrypted section, or the key that it got
/// is another one. Another node may have the right key, or the administrator may
/// restore it. But a damaged section may look like this too.
class section_key_error : public malformed_archive_error {
public:
    using malformed_archive_error::malformed_archive_error;
};

struct archived_column {
    bytes name;
    // As in a schema: db::marshal::type_parser.
    sstring type;
};

/// A column_mapping. In an object it is kept in this form, which can be checked
/// before the names of the types are parsed.
struct archived_columns {
    utils::chunked_vector<archived_column> columns;
    uint32_t n_static = 0;
};

/// How many types can be inside each other in the type of a column, unless the
/// reader is given a higher limit. Parsing is recursive, and much deeper types
/// could overflow the stack. CQL has a limit too, max_type_nesting, which allows
/// by default 65 in the way that we count: frozen<> counts too.
inline constexpr uint64_t default_max_type_depth = 100;

/// One write in a section.
struct archived_write {
    // Where the write was recorded in the commitlog.
    db::replay_position position;
    // The columns of the schema version that the mutation uses. Set only in the
    // section's first write with this schema version.
    std::optional<archived_columns> columns;
    frozen_mutation mutation;
};

/// How a section is encrypted: see section_cipher. None of this is secret.
struct section_encryption {
    // What is needed to find the table's key: see data_key.
    std::map<sstring, sstring> options;
    std::optional<bytes> key_id;
    bytes salt;
    // Authenticates everything else that the footer says about the section, and
    // also which object it is in.
    bytes tag;

    bool operator==(const section_encryption&) const = default;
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
    // Unset if the section isn't encrypted.
    std::optional<section_encryption> encryption;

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

/// Which object it is. This isn't in the object itself, only in its name. An
/// encrypted section can be read only if this is the same as when it was
/// written, so nobody can move it to another object.
struct archive_object_id {
    // The node whose commitlog it archives.
    locator::host_id host;
    // The objects of each node are numbered in the order in which it began to
    // write them.
    uint64_t number = 0;
};

/// Checks that this key is the one that encrypted the section, and that the
/// section's description wasn't changed. Throws malformed_archive_error if not.
section_cipher make_section_cipher(const table_section& section, bytes_view table_key, const archive_object_id& object);

/// Precedes each compressed block of a section.
struct archive_block_header {
    // The size of the block after compression and encryption, and its original
    // size. Both are without this header.
    uint32_t size = 0;
    uint32_t uncompressed_size = 0;
    // Covers the fields above and the block as it is stored. So damage can be
    // found without the key.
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

/// The sections that one shard made for an object. They are already compressed
/// and encrypted. Can also be read on another shard.
struct archive_part {
    struct section {
        // Without the offset, and without the tag of the encryption: they depend
        // on the object.
        table_section info;
        std::optional<section_cipher> cipher;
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
future<archive_footer> write_archive_object(output_stream<char>& out, const std::vector<const archive_part*>& parts, const archive_object_id& object,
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
    /// columns of the schema version that the mutation uses. `key` encrypts the
    /// table's section, or is null to leave it unencrypted. The first write of
    /// each table decides. A mutation that doesn't write anything is ignored.
    ///
    /// Until the returned future resolves, the writer must stay alive and add()
    /// must not be called again. If it fails, the writer can't be used any
    /// more.
    future<> add(db::replay_position position, const column_mapping& mapping, frozen_mutation mutation, lw_shared_ptr<const data_key> key);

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
    std::optional<section_cipher> _cipher;
    uint64_t _max_type_depth;
    std::unordered_map<table_schema_version, lw_shared_ptr<const column_mapping>> _mappings;
    // The uncompressed blocks that weren't fully consumed yet.
    std::vector<temporary_buffer<char>> _blocks;
    size_t _available = 0;
    // How much was read of the section so far.
    uint64_t _read = 0;
    uint64_t _uncompressed = 0;
    uint64_t _writes = 0;
    uint64_t _blocks_read = 0;
public:
    /// `in` should provide the `section.size` bytes of the object that start at
    /// `section.offset`. `cipher` must be set if the section is encrypted.
    section_reader(input_stream<char> in, table_section section, std::optional<section_cipher> cipher,
            uint64_t max_type_depth = default_max_type_depth);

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
