/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <array>
#include <concepts>
#include <limits>
#include <optional>
#include <span>
#include <variant>

#include <seastar/core/align.hh>
#include <seastar/core/simple-stream.hh>

#include "dht/token.hh"
#include "dht/decorated_key.hh"
#include "keys/keys.hh"
#include "replica/logstor/fixed_serializer.hh"
#include "replica/logstor/types.hh"
#include "serializer.hh"
#include "utils/managed_bytes.hh"
#include "utils/overloaded_functor.hh"

namespace replica::logstor::ondisk {

// This file defines the logstor on-disk format: the fixed-size headers, the encodings of their
// fields, the record frame, whose size varies with the partition key and the record value, and the
// schema table of a chunk. docs/dev/logstor.md gives the purpose of each part.
//
// A fixed-size type derives from fixed_layout, and fixed_serializer writes its fields one after
// another in declaration order, so the order of the members is the on-disk layout.

static constexpr size_t block_alignment = 4096;
static constexpr size_t record_alignment = 8;
// current_version is the format version that this code writes.
static constexpr uint8_t current_version = 1;
// min_read_version is the oldest format version that this code reads, and this code reads every
// version from min_read_version to current_version. To remove the read path of an old version,
// increase min_read_version.
static constexpr uint8_t min_read_version = 1;
// known_chunk_flags holds the chunk header flags that this code defines.
static constexpr uint16_t known_chunk_flags = 0;
// known_record_flags holds the record frame header flags that this code defines.
static constexpr uint16_t known_record_flags = 0;
// required_flags holds the flag bits of the chunk header and of the record frame header that a reader
// must know, so a reader fails on a chunk or a record with such a flag that it does not know.
// A flag of bits 8 to 15 gives information that a reader can do without, so a reader ignores such a
// flag that it does not know, and a later release can add such a flag with no new format version.
static constexpr uint16_t required_flags = 0x00ff;
static constexpr uint32_t chunk_header_magic = 0x4c475342;

// max_key_size is the size of the largest partition key that a record can hold. CQL limits the
// serialized key to this size (see validation::max_key_size), and the record frame header holds the
// key size in 16 bits.
static constexpr size_t max_key_size = std::numeric_limits<uint16_t>::max();

// segment_kind is the kind of the segment that holds a chunk, as the chunk header records it. The
// kind sets the layout of the chunk header, so the set of kinds is part of the format version, and
// a new kind needs a new format version. Then this code never reads a chunk of a kind that it does
// not define.
enum class segment_kind : uint8_t {
    mixed = 1,
    full = 2,
};

template <>
struct field<segment_kind> : enum_field<segment_kind, uint8_t> {};

template <>
struct field<segment_sequence> : projected_field<uint64_t, &segment_sequence::value> {};

template <>
struct field<log_segment_id> : projected_field<uint32_t, &log_segment_id::value> {};

// A dht::token is written as its raw value only, and not in its IDL form, which also holds the
// token kind.
template <>
struct field<dht::token> : projected_field<int64_t, &dht::token::raw, &dht::token::from_int64> {};

template <>
struct field<utils::UUID> {
    static constexpr size_t size = 2 * field<int64_t>::size;

    template <typename Output>
    [[gnu::always_inline]]
    static void write(Output& out, const utils::UUID& v) {
        field<int64_t>::write(out, v.get_most_significant_bits());
        field<int64_t>::write(out, v.get_least_significant_bits());
    }

    template <typename Input>
    [[gnu::always_inline]]
    static utils::UUID read(Input& in) {
        auto msb = field<int64_t>::read(in);
        auto lsb = field<int64_t>::read(in);
        return utils::UUID(msb, lsb);
    }
};

template <>
struct field<table_id> : projected_field<utils::UUID, &table_id::uuid> {};

template <>
struct field<table_schema_version> : projected_field<utils::UUID, &table_schema_version::uuid> {};

// api::timestamp_type is an alias, so it cannot have its own field<>, and fixed_serializer encodes
// it as int64_t.
static_assert(std::is_same_v<api::timestamp_type, int64_t>, "The timestamp must be of the on-disk type");

// A segment holds one or more chunks, each starting at a block_alignment boundary and padded to
// a multiple of it. A chunk is the chunk header and the chunk's body: the record frames and the
// schema table that follows them. Chunks are appended to a mixed segment one at a time; a full
// segment is a single chunk. A write buffer builds a chunk in memory and seals it - writes its
// schema table, pads it and fills in its header - before it is written.
//
// The chunk header has a layout that depends on the kind of the segment. chunk_header_common is the
// start of the header in every kind, and chunk_header_full_part follows it in a full segment. The
// chunk_header type holds the header in memory, and write_chunk_header() and parse_chunk_header()
// convert between the two forms.
//
// chunk_header_common, 16 bytes a row, little-endian:
//
//       0                   4    5    6         8                                       16
//       +-------------------+----+----+---------+---------------------------------------+
//    0  |       magic       |ver |kind|  flags  |              segment_seq              |
//       +-------------------+----+----+---------+-------------------+-------------------+
//   16  |    records_size   |      body_crc     | schema_table_size |     segment_id    |
//       +-------------------+-------------------+-------------------+-------------------+
//   32  |                                    reserved                                   |
//       +-----------------------------------------------------------+-------------------+
//   48  |                          reserved                         |        crc        |
//       +-----------------------------------------------------------+-------------------+
//
// The first row holds magic, version, kind, flags and segment_seq. The first row keeps its position
// in every format version, so that a reader can find the version and the end of a segment in any
// layout of the other bytes. `crc` covers bytes 0 to 59, and chunk_header_full_part in a full
// segment.
struct chunk_header_common : fixed_layout {
    uint32_t magic;
    uint8_t version;
    segment_kind kind;
    // The flags give properties that a chunk can have in a format version. No flag is defined yet.
    // required_flags gives the bits that a reader must know.
    uint16_t flags;
    segment_sequence segment_seq;
    uint32_t records_size; // size of the record frames following the header, padding included
    // CRC32 of the chunk's body: the record frames and the schema table, `records_size` +
    // `schema_table_size` bytes after the header. It is what tells a chunk whose header is durable
    // but whose body was only partly written - a crash mid-write over a reused segment - from a
    // whole one.
    uint32_t body_crc;
    uint32_t schema_table_size; // Size of the schema table that follows the record frames.
    // segment_id is the segment that the chunk was written for. A reader fails on a chunk that is in
    // another segment.
    // The segment ids of each shard start from 0, so segment_id does not identify the shard or the
    // node.
    log_segment_id segment_id;
    // The writer sets these bytes to zero. A new field uses part of these bytes, so that the header
    // keeps its size.
    std::array<char, 28> reserved;
    // crc is the CRC32 of the fields above it and, in a full segment, of chunk_header_full_part.
    // crc must stay the last field, because calculate_chunk_header_crc() covers the serialized
    // bytes before crc.
    uint32_t crc;

    bool operator==(const chunk_header_common& other) const noexcept = default;
};

// chunk_header_full_part is the part of the chunk header that follows chunk_header_common in a full
// segment. It gives the table and the token range of the records, which belong to one compaction
// group.
//
// chunk_header_full_part, 16 bytes a row, little-endian, at offset 64 of the header:
//
//       0                                       8                                       16
//       +-------------------------------------------------------------------------------+
//   64  |                                   table id                                    |
//       +---------------------------------------+---------------------------------------+
//   80  |              first_token              |              last_token               |
//       +---------------------------------------+---------------------------------------+
//   96  |                                   reserved                                    |
//       +-------------------------------------------------------------------------------+
//  112  |                                   reserved                                    |
//       +-------------------------------------------------------------------------------+
struct chunk_header_full_part : fixed_layout {
    table_id table;
    dht::token first_token;
    dht::token last_token;
    // The writer sets these bytes to zero. A new field of a full segment uses part of these bytes,
    // so that the header keeps its size.
    std::array<char, 32> reserved;

    bool operator==(const chunk_header_full_part& other) const noexcept = default;
};

// A record is stored on disk as a record frame: this header, the record header it sizes,
// and the record value, followed by padding to record_alignment. The frame header is what a
// record_location points at, and it is the only fixed-size part of a frame.
//
// The record frame header, little-endian:
//
//   0                    4         6          8                     12
//   +--------------------+---------+----------+---------------------+
//   |        crc         |  flags  | key_size |     value_size      |
//   +--------------------+---------+----------+---------------------+
struct record_frame_header : fixed_layout {
    // crc is the CRC-32 of the frame without its padding, from the end of the crc field. The record
    // CRC uses the polynomial of gzip, and not the CRC32C polynomial of the chunk CRCs.
    // The crc field is first, so that the CRC covers one range of bytes.
    uint32_t crc;
    // flags gives properties of the record. No flag is defined yet. required_flags gives the bits
    // that a reader must know.
    uint16_t flags;
    // key_size is the size of the partition key in the record_header that follows. 16 bits are
    // enough for max_key_size.
    uint16_t key_size;
    uint32_t value_size; // size of the record value that follows the record_header

    bool operator==(const record_frame_header& other) const noexcept = default;
};

static_assert(max_key_size == std::numeric_limits<decltype(record_frame_header::key_size)>::max(),
        "record_frame_header::key_size must hold every key size up to max_key_size");

// A record header starts with the token, the timestamp and the schema version, as four little-endian
// 64-bit words. The partition key follows them, in key_size bytes of its internal representation:
//
//   0         8             16                 32                 32 + key_size
//   +---------+-------------+------------------+-------------------+
//   |  token  |  timestamp  |  schema version  |   partition key   |
//   +---------+-------------+------------------+-------------------+
//
// The fixed fields come first so that they are at constant offsets. The key is the only variable
// part, and the record_frame_header before the record header holds the key size.
// The record header does not hold the table of the record, because a schema version belongs to one
// table, and the schema table of the chunk gives the table of each version.
struct record_header_fixed : fixed_layout {
    dht::token token;
    api::timestamp_type timestamp;
    table_schema_version schema_version;
};

// The start of an entry of the schema table. The column mapping follows it, `mapping_size` bytes.
struct schema_table_entry_fixed : fixed_layout {
    table_id table;
    table_schema_version schema_version;
    uint32_t mapping_size;

    bool operator==(const schema_table_entry_fixed& other) const noexcept = default;
};

// These constants are the on-disk sizes, which fixed_size calculates from the fields of each type.
static constexpr size_t chunk_header_common_size = fixed_size<chunk_header_common>;
static constexpr size_t chunk_header_full_part_size = fixed_size<chunk_header_full_part>;
static constexpr size_t record_frame_header_size = fixed_size<record_frame_header>;
static constexpr size_t record_header_fixed_size = fixed_size<record_header_fixed>;
// min_record_frame_size is the size of the smallest record frame, which holds a
// record_frame_header and a record header with an empty key.
static constexpr size_t min_record_frame_size = record_frame_header_size + record_header_fixed_size;
static constexpr size_t schema_table_entry_fixed_size = fixed_size<schema_table_entry_fixed>;

// Reports an internal error for a `kind` that segment_kind does not define. This function is out
// of line, so that the formatting is not in the inlined code.
[[noreturn]] void on_unknown_segment_kind(segment_kind kind);

// Returns the size of the header of a chunk in a segment of `kind`. The caller must check a kind
// from disk with validate_chunk_header_fields() first, because for a kind that segment_kind does
// not define, this function reports an internal error.
constexpr size_t chunk_header_size(segment_kind kind) {
    switch (kind) {
    case segment_kind::mixed:
        return chunk_header_common_size;
    case segment_kind::full:
        return chunk_header_common_size + chunk_header_full_part_size;
    }
    on_unknown_segment_kind(kind);
}

static_assert(chunk_header_size(segment_kind::mixed) % record_alignment == 0, "Chunk header size must be aligned by record_alignment");
static_assert(chunk_header_size(segment_kind::full) % record_alignment == 0, "Chunk header size must be aligned by record_alignment");

// Returns the size of the chunk header, the record frames and the schema table of the chunk whose
// header holds `common`, without the padding to block_alignment that follows the schema table on
// disk.
// The caller must check `common` with validate_chunk_header_fields() first.
constexpr size_t unpadded_chunk_size(const chunk_header_common& common) {
    return chunk_header_size(common.kind) + common.records_size + common.schema_table_size;
}

// segment_info describes a segment, and the header of each chunk in the segment holds it. Every
// chunk of one use of a segment has the same segment_info.
struct segment_info {
    segment_sequence segment_seq;

    struct mixed {
        bool operator==(const mixed& other) const noexcept = default;
    };
    struct full {
        table_id table;
        dht::token first_token;
        dht::token last_token;

        bool operator==(const full& other) const noexcept = default;
    };

    std::variant<mixed, full> v;

    segment_kind kind() const noexcept {
        return std::visit(overloaded_functor{
            [] (const mixed&) { return segment_kind::mixed; },
            [] (const full&) { return segment_kind::full; },
        }, v);
    }

    bool operator==(const segment_info& other) const noexcept = default;
};

// chunk_header holds a chunk header in memory. It does not hold the magic, the format version, the
// reserved bytes and the CRC, because write_chunk_header() writes them, and parse_chunk_header()
// checks the magic, the version and the CRC and ignores the reserved bytes.
struct chunk_header {
    segment_info segment;
    uint16_t flags;
    uint32_t records_size;
    uint32_t body_crc;
    uint32_t schema_table_size;
    log_segment_id segment_id;

    segment_kind kind() const noexcept {
        return segment.kind();
    }

    bool operator==(const chunk_header& other) const noexcept = default;
};

// Returns true if this code reads chunks of format version `v`.
constexpr bool can_read_version(uint8_t v) noexcept {
    return v >= min_read_version && v <= current_version;
}

// Returns true if `common` has the magic, a valid kind and a version that this code reads. The kind
// gives the size of the header. This function does not check the CRC, because the CRC also covers
// the bytes of the header after `common`.
bool validate_chunk_header_fields(const chunk_header_common& common);

// Returns the CRC that `common.crc` must hold, which covers the fields of `common` before `crc` and
// the bytes in `rest`, which are the bytes of the header after `common`. The CRC covers the reserved
// bytes as they are, so that a chunk keeps a valid CRC when a later release uses a reserved byte.
uint32_t calculate_chunk_header_crc(const chunk_header_common& common, std::span<const char> rest);

// Returns the chunk header that `common` and `rest` hold, where `rest` is the bytes of the header
// after `common`. Returns nullopt if the fields of `common` are not valid, if `rest` does not have
// the size that the kind gives, or if the CRC does not match.
std::optional<chunk_header> parse_chunk_header(const chunk_header_common& common, std::span<const char> rest);

// Writes `ch` in chunk_header_size(ch.kind()) bytes, with the magic, the current format version,
// zero reserved bytes and the CRC.
void write_chunk_header(seastar::simple_memory_output_stream& out, const chunk_header& ch);

// Returns the required flags of `ch` that are not in known_chunk_flags (see required_flags). A chunk
// with such a flag is from a release that this code cannot read, and it does not mark the end of the
// segment, so recovery must fail and not handle the segment as empty.
inline uint16_t unknown_required_chunk_flags(const chunk_header& ch) noexcept {
    return ch.flags & required_flags & ~known_chunk_flags;
}

// The CRC a chunk header carries in body_crc, over the chunk's body.
uint32_t calculate_body_crc(std::span<const char> body);

// Returns true if the body of the chunk, which is its record frames and schema table, is the body
// that the header was written with.
inline bool validate_chunk_body(const chunk_header& ch, std::span<const char> body) {
    return calculate_body_crc(body) == ch.body_crc;
}

// Returns the required flags of `frame_header` that are not in known_record_flags (see
// required_flags). A record with such a flag is from a release that this code cannot read, so a read
// or a scan must fail. A scan must not stop at that record as at the end of the chunk's frames,
// because the scan would then lose the records after that record.
inline uint16_t unknown_required_record_flags(const record_frame_header& frame_header) noexcept {
    return frame_header.flags & required_flags & ~known_record_flags;
}

// These functions are out of line, so that the formatting and the throw are not in the inlined read
// path.
[[noreturn]] void throw_invalid_record_frame(std::span<const char> frame);
[[noreturn]] void throw_unknown_record_flags(uint16_t unknown);

// Returns the CRC that the crc field of the record frame in `frame` must hold. `frame` holds the
// frame without its padding.
uint32_t calculate_record_crc(std::span<const char> frame) noexcept;

// Writes the CRC of the record frame in `frame` to its crc field, and returns the CRC. `frame` holds
// the frame without its padding, and the other bytes of the frame must already be written.
uint32_t write_record_crc(std::span<char> frame) noexcept;

// Throws std::runtime_error if the crc field of the record frame in `frame` does not hold the CRC of
// the frame, or if `frame` is too short to hold the crc field. `frame` holds the frame without its
// padding.
void check_record_crc(std::span<const char> frame);

constexpr size_t record_header_size(size_t key_size) noexcept {
    return record_header_fixed_size + key_size;
}

inline size_t record_header_size(const record_header& h) noexcept {
    return record_header_size(h.key.key().representation().size());
}

constexpr size_t record_header_size(const record_frame_header& frame_header) noexcept {
    return record_header_size(frame_header.key_size);
}

// Returns the size of the partition key in a record header of `header_size` bytes.
// The caller must make sure that `header_size` is at least record_header_fixed_size.
constexpr size_t record_key_size(size_t header_size) noexcept {
    return header_size - record_header_fixed_size;
}

// The size of the largest record header, whose partition key has max_key_size bytes.
inline constexpr size_t max_record_header_size = record_header_size(max_key_size);

// Returns true if a record frame header can describe a record header of `header_size` bytes: the
// record header holds the fixed part, and its key fits in record_frame_header::key_size.
constexpr bool validate_record_header_size(size_t header_size) noexcept {
    return header_size >= record_header_fixed_size && header_size <= max_record_header_size;
}

template <typename Output>
void write_record_header(Output& out, const record_header& h) {
    ser::serializer<record_header_fixed>::write(out, record_header_fixed {
        .token = h.key.token(),
        .timestamp = h.timestamp,
        .schema_version = h.schema_version,
    });
    for (bytes_view frag : fragment_range(managed_bytes_view(h.key.key().representation()))) {
        out.write(reinterpret_cast<const char*>(frag.data()), frag.size());
    }
}

// Reads the record header that fills all of `header`, which holds the fixed part and then the
// partition key. Throws std::out_of_range if `header` is shorter than the fixed part.
inline record_header read_record_header(bytes_view header) {
    seastar::simple_memory_input_stream in(reinterpret_cast<const char*>(header.data()), header.size());
    auto fixed = ser::serializer<record_header_fixed>::read(in);
    return record_header{
        .key = dht::decorated_key(fixed.token, partition_key::from_bytes(header.substr(record_header_fixed_size))),
        .timestamp = fixed.timestamp,
        .schema_version = fixed.schema_version,
    };
}

// A record frame, as write_record_frame() writes it and parse_record_frame() reads it:
//
//   0              12                   12 + header_size     frame_size
//   +--------------+--------------------+--------------------+.............+
//   | frame header |   record header    |    record value    |   padding   :
//   +--------------+--------------------+--------------------+.............+
//   |<- 12 bytes ->|<-- header_size --->|<--- value_size --->|
//   |<--------------------- frame_size --------------------->|
//
// A record_location points at the start of the frame. The write buffer pads each frame to
// record_alignment after its frame_size bytes.

// The bytes a record frame takes, its padding excluded - what record_location::size holds.
constexpr size_t record_frame_size(size_t header_size, size_t value_size) noexcept {
    return record_frame_header_size + header_size + value_size;
}

inline size_t record_frame_size(const log_record& r) noexcept {
    return record_frame_size(record_header_size(r.header), r.value.size());
}

// Returns the bytes that a record frame of `frame_size` takes in a chunk, its padding included.
constexpr size_t padded_frame_size(size_t frame_size) noexcept {
    return seastar::align_up(frame_size, record_alignment);
}

// Writes the record frame of `header` and `value`, without its padding, and returns the CRC of the
// frame.
// When `crc` has a value, the function writes `crc` to the crc field and does not calculate the CRC.
// Otherwise the function reads back the bytes that it wrote to `out` to calculate the CRC, so `out`
// is a memory stream.
// The caller must give as `crc` only the CRC of an earlier write of the same frame.
inline uint32_t write_record_frame(seastar::simple_memory_output_stream& out, const record_header& header, const record_value& value,
        std::optional<uint32_t> crc = std::nullopt) {
    char* const frame = out.begin();
    const size_t header_size = record_header_size(header);
    ser::serializer<record_frame_header>::write(out, record_frame_header {
        .crc = crc.value_or(0),
        .flags = 0,
        .key_size = static_cast<uint16_t>(record_key_size(header_size)),
        .value_size = static_cast<uint32_t>(value.size()),
    });
    write_record_header(out, header);
    for (bytes_view frag : value.representation().fragments()) {
        out.write(reinterpret_cast<const char*>(frag.data()), frag.size());
    }
    if (crc) {
        return *crc;
    }
    return write_record_crc(std::span(frame, record_frame_size(header_size, value.size())));
}

// Writes a copy of a record frame that parse_record_frame() read. The function copies the frame
// header as it is, so that the copy keeps the flags and a valid CRC.
template <typename Output>
void write_record_frame(Output& out, log_record_bytes_view record_view) {
    out.write(reinterpret_cast<const char*>(record_view.frame_header.data()), record_view.frame_header.size());
    out.write(reinterpret_cast<const char*>(record_view.header.data()), record_view.header.size());
    out.write(reinterpret_cast<const char*>(record_view.value.data()), record_view.value.size());
}

// Reads the record frame at the start of `in`, without its padding, and returns the bytes of its
// frame header, record header and record value, which point into `in`. Returns nullopt, and leaves
// `in` as it was, if the frame does not fit in `in`.
//
// This function checks the sizes in the frame header before it uses them, because the chunk CRC
// shows only that the bytes did not change after the write, and not that the writer wrote correct
// sizes.
//
// Throws std::runtime_error at a frame with an unknown required flag (see
// unknown_required_record_flags()). The function checks the flags after the sizes, so that bytes that
// are not a frame do not cause the unknown-flag error.
inline std::optional<log_record_bytes_view> parse_record_frame(seastar::simple_memory_input_stream& in) {
    if (in.size() < min_record_frame_size) {
        return std::nullopt;
    }
    auto rest = in;
    auto frame_header_bytes = rest;
    auto frame_header = ser::serializer<record_frame_header>::read(rest);
    const size_t header_size = record_header_size(frame_header);
    if (header_size + frame_header.value_size > rest.size()) {
        return std::nullopt;
    }
    if (const auto unknown = unknown_required_record_flags(frame_header)) [[unlikely]] {
        throw_unknown_record_flags(unknown);
    }
    auto header = rest.read_substream(header_size);
    auto value = rest.read_substream(frame_header.value_size);
    in = rest;
    return log_record_bytes_view{
        .frame_header = bytes_view(reinterpret_cast<const int8_t*>(frame_header_bytes.begin()), record_frame_header_size),
        .header = bytes_view(reinterpret_cast<const int8_t*>(header.begin()), header.size()),
        .value = bytes_view(reinterpret_cast<const int8_t*>(value.begin()), value.size()),
    };
}

// Reads a record frame that fills all of `in`, as a record_location gives it.
// Throws std::runtime_error, and leaves `in` as it was, if the CRC of the frame does not match, if
// the frame is invalid or if the frame does not fill all of `in`.
// The function checks the CRC before the sizes and the flags, so that corrupt bytes fail as
// corruption and not as a frame from another release.
inline log_record read_record_frame(seastar::simple_memory_input_stream& in) {
    check_record_crc(std::span(in.begin(), in.size()));
    auto rest = in;
    auto bytes = parse_record_frame(rest);
    if (!bytes || rest.size() != 0) [[unlikely]] {
        throw_invalid_record_frame(std::span(in.begin(), in.size()));
    }
    in = rest;
    return log_record {
        .header = read_record_header(bytes->header),
        .value = record_value(bytes->value),
    };
}

// A record that a frame holds: the record header, and the views of the serialized header and value
// in the buffer of the frame.
struct parsed_record_frame {
    record_header header;
    log_record_bytes_view bytes;
};

// Reads the record frame at the start of `in` as parse_record_frame() does, and also reads the
// record header in the frame. `in` can hold more bytes after the frame, such as the next frames of
// a chunk body.
inline std::optional<parsed_record_frame> try_read_record_frame(seastar::simple_memory_input_stream& in) {
    return parse_record_frame(in).transform([] (const log_record_bytes_view& bytes) {
        return parsed_record_frame{
            .header = read_record_header(bytes.header),
            .bytes = bytes,
        };
    });
}

// The schema table of a chunk lists the column mapping of every schema version that the records of
// the chunk were written under, once per version. The table follows the records of the chunk,
// because the schema versions of a chunk are known only when its buffer is finished, and
// chunk_header carries its size.
//
// The schema table, little-endian:
//
//   0         4                  4 + entry size
//   +---------+------------------+------------------+.....+
//   |  count  |     entry 0      |     entry 1      | ... :
//   +---------+------------------+------------------+.....+
//
// A schema table entry, which has no alignment, so that the next entry follows it directly:
//
//   0            16                 32               36                 36 + mapping_size
//   +------------+------------------+----------------+------------------+
//   |  table id  |  schema version  |  mapping_size  |  column mapping  |
//   +------------+------------------+----------------+------------------+
//   |<------ schema_table_entry_fixed, 36 bytes ---->|
//
// The column mapping is a column_mapping in the IDL serialization of idl/mutation.idl.hh. The
// table holds `count` entries and no bytes after them.
//
// Each record of a chunk has a schema version that the schema table lists, and a scan fails at a
// record whose version the schema table does not list.
// The schema table entry of the version of a record gives the table of the record.
struct schema_table_entry {
    table_id table;
    table_schema_version schema_version;
    bytes_view mapping; // The column mapping, in the IDL serialization.

    bool operator==(const schema_table_entry& other) const noexcept = default;
};

static constexpr size_t schema_table_header_size = sizeof(uint32_t);

constexpr size_t schema_table_entry_size(size_t mapping_size) noexcept {
    return schema_table_entry_fixed_size + mapping_size;
}

template <typename Output>
void write_schema_table_entry(Output& out, const schema_table_entry& e) {
    ser::serializer<schema_table_entry_fixed>::write(out, schema_table_entry_fixed {
        .table = e.table,
        .schema_version = e.schema_version,
        .mapping_size = static_cast<uint32_t>(e.mapping.size()),
    });
    out.write(reinterpret_cast<const char*>(e.mapping.data()), e.mapping.size());
}

// Calls `f(const schema_table_entry&)` for each entry of the schema table in `table`, whose
// mapping views point into `table`. Throws std::runtime_error if the table is malformed, and
// whatever `f` throws.
template <std::invocable<const schema_table_entry&> F>
void for_each_schema_table_entry(bytes_view table, F&& f) {
    auto in = seastar::simple_memory_input_stream(reinterpret_cast<const char*>(table.data()), table.size());
    if (in.size() < schema_table_header_size) {
        throw std::runtime_error(fmt::format("Schema table of {} bytes is shorter than its header", table.size()));
    }
    const auto count = ser::serializer<uint32_t>::read(in);
    for (uint32_t i = 0; i < count; ++i) {
        if (in.size() < schema_table_entry_fixed_size) {
            throw std::runtime_error(fmt::format("Schema table entry {} of {} is truncated", i, count));
        }
        const auto fixed = ser::serializer<schema_table_entry_fixed>::read(in);
        if (in.size() < fixed.mapping_size) {
            throw std::runtime_error(fmt::format("Schema table entry {} of {} gives a mapping size of {} bytes, but only {} bytes are left", i, count, fixed.mapping_size, in.size()));
        }
        auto mapping = bytes_view(reinterpret_cast<const int8_t*>(in.begin()), fixed.mapping_size);
        in.skip(fixed.mapping_size);
        f(schema_table_entry{
            .table = fixed.table,
            .schema_version = fixed.schema_version,
            .mapping = mapping,
        });
    }
    if (in.size() != 0) {
        throw std::runtime_error(fmt::format("Schema table has {} bytes past its {} entries", in.size(), count));
    }
}

} // namespace replica::logstor::ondisk

namespace replica::logstor {

// The code that picks a chunk layout uses the on-disk kind directly.
using ondisk::segment_kind;
// Recovery keeps the segment_info of each segment that the chunk headers give.
using ondisk::segment_info;

}
