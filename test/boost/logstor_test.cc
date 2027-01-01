/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#include <boost/test/unit_test.hpp>
#include <algorithm>
#include <chrono>
#include <array>
#include <cmath>
#include <deque>
#include <functional>
#include <limits>
#include <stdexcept>
#include <map>
#include <memory>
#include <numeric>
#include <random>
#include <ranges>
#include <span>
#include <vector>
#include <fmt/format.h>
#include <seastar/core/byteorder.hh>
#include <seastar/core/align.hh>
#include <seastar/core/file.hh>
#include <seastar/core/memory.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/seastar.hh>
#include <seastar/util/closeable.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/format.hh>
#include <seastar/core/temporary_buffer.hh>
#include <seastar/core/shard_id.hh>
#include <seastar/util/memory-data-source.hh>
#include <seastar/util/defer.hh>
#include <seastar/core/with_timeout.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/when_all.hh>
#include <seastar/util/file.hh>

#include "exceptions/exceptions.hh"
#include "mutation/canonical_mutation.hh"
#include "replica/logstor/compaction_policy.hh"
#include "replica/logstor/column_mapping_registry.hh"
#include "replica/logstor/erased_ranges.hh"
#include "replica/logstor/index.hh"
#include "replica/logstor/logstor.hh"
#include "replica/logstor/ondisk.hh"
#include "replica/logstor/record_merge.hh"
#include "replica/logstor/record_value.hh"
#include "replica/logstor/single_row_partition.hh"
#include "replica/logstor/write_buffer.hh"
#include <seastar/testing/on_internal_error.hh>
#include <seastar/testing/thread_test_case.hh>

#include "replica/logstor/record_stream.hh"
#include "replica/logstor/segment_file.hh"
#include "replica/logstor/segment_scanner.hh"
#include "replica/database.hh"
#include "replica/exceptions.hh"
#include "schema/schema_builder.hh"
#include "schema/schema_registry.hh"
#include "data_dictionary/user_types_metadata.hh"
#include "db/config.hh"
#include "db/schema_tables.hh"
#include "gms/feature_service.hh"
#include "init.hh"
#include <seastar/core/simple-stream.hh>
#include "partition_slice_builder.hh"
#include "serializer_impl.hh"
#include "test/lib/exception_utils.hh"
#include "test/lib/eventually.hh"
#include "test/lib/logstor_record_utils.hh"
#include "test/lib/logstor_test_utils.hh"
#include "test/lib/mutation_assertions.hh"
#include "test/lib/mutation_reader_assertions.hh"
#include "test/lib/reader_concurrency_semaphore.hh"
#include "test/lib/tmpdir.hh"
#include "utils/crc.hh"
#include "utils/disk-error-handler.hh"
#include "utils/signed_size.hh"
#include "utils/error_injection.hh"
#include "utils/exceptions.hh"
#include "utils/UUID_gen.hh"

using namespace replica::logstor;
using namespace tests::logstor;

namespace {

primary_index_key make_index_key(const schema&, const dht::decorated_key& dk) {
    return primary_index_key{dk};
}

temporary_buffer<char> concat_chunks(std::initializer_list<const temporary_buffer<char>*> bufs) {
    size_t total_size = 0;
    for (const auto* buf : bufs) {
        total_size += buf->size();
    }

    temporary_buffer<char> out(total_size);
    size_t offset = 0;
    for (const auto* buf : bufs) {
        std::copy_n(buf->get(), buf->size(), out.get_write() + offset);
        offset += buf->size();
    }
    return out;
}

void flip_byte(temporary_buffer<char>& buf, size_t offset) {
    buf.get_write()[offset] ^= char(0x1);
}

// Rewrites the common part of the chunk header at the start of `buf` with `change` applied and a
// matching CRC, so that the chunk has the header that a release which sets those fields writes.
void rewrite_chunk_header(temporary_buffer<char>& buf, std::function<void(ondisk::chunk_header_common&)> change) {
    auto common = read_chunk_header_common(buf);
    const auto rest = chunk_header_rest(buf, common.kind);
    change(common);
    common.crc = ondisk::calculate_chunk_header_crc(common, rest);
    auto out = seastar::simple_memory_output_stream(buf.get_write(), ondisk::chunk_header_common_size);
    ser::serialize(out, common);
}

std::optional<segment_info> read_chunk_info_from_bytes(const temporary_buffer<char>& buf) {
    temporary_buffer<char> copy(buf.size());
    std::copy_n(buf.get(), buf.size(), copy.get_write());
    auto in = seastar::util::as_input_stream(std::move(copy));
    auto header = read_chunk_header(in, log_segment_id{0}).get().transform([] (ondisk::chunk_header&& ch) { return std::move(ch.segment); });
    in.close().get();
    return header;
}

temporary_buffer<char> slice_buffer(const temporary_buffer<char>& buf, size_t offset, size_t size) {
    temporary_buffer<char> out(size);
    std::copy_n(buf.get() + offset, size, out.get_write());
    return out;
}

// Recomputes the chunk header's CRCs over the bytes as they are now, for a test that corrupts the
// records on purpose and wants the scan to get past the body CRC to what it is testing.
void reseal_chunk_crcs(temporary_buffer<char>& buf) {
    rewrite_chunk_header(buf, [&] (ondisk::chunk_header_common& common) {
        common.body_crc = ondisk::calculate_body_crc(std::span(buf.get() + ondisk::chunk_header_size(common.kind),
                size_t(common.records_size) + common.schema_table_size));
    });
}

// Overwrites on disk each column mapping that the schema table of a full segment lists with as many
// 0xff bytes, and reseals the chunk's CRCs. The framing of the table is left alone, so only the
// deserializer sees that the mappings do not parse.
void make_schema_table_unparsable_on_disk(logstor& ls, log_segment_id segment_id) {
    const logstor_params params;
    const uint64_t offset = segment_id.value % (params.file_size / params.segment_size) * params.segment_size;
    auto f = open_file_dma(ls.get_segment_manager().get_segment_file_path(segment_id), open_flags::rw).get();
    auto close_file = defer([&f] noexcept { f.close().get(); });

    auto buf = temporary_buffer<char>::aligned(f.memory_dma_alignment(), params.segment_size);
    BOOST_REQUIRE_EQUAL(f.dma_read(offset, buf.get_write(), buf.size()).get(), buf.size());
    const auto ch = read_chunk_header(buf).value();
    BOOST_REQUIRE(ch.kind() == segment_kind::full);
    auto pos = ondisk::chunk_header_size(ch.kind()) + ch.records_size + ondisk::schema_table_header_size;
    for (const auto& e : read_schema_table(bytes_view(reinterpret_cast<const int8_t*>(buf.get()), buf.size()), ch)) {
        pos += ondisk::schema_table_entry_fixed_size;
        std::fill_n(buf.get_write() + pos, e.mapping.size(), char(0xff));
        pos += e.mapping.size();
    }
    reseal_chunk_crcs(buf);
    BOOST_REQUIRE_EQUAL(f.dma_write(offset, buf.get(), buf.size()).get(), buf.size());
}

// Writes all the mutations and flushes the group's separator once, so that they all end up in a
// single segment of the group.
void write_and_flush_segment(logstor& ls, test_logstor_group& cg, std::span<const mutation> ms) {
    for (const auto& m : ms) {
        ls.write(m, cg.target(), db::no_timeout).get();
    }
    ls.flush_to_separator().get();
    cg.flush_separator().get();
}

void write_and_flush_segment(logstor& ls, test_logstor_group& cg, const mutation& m) {
    write_and_flush_segment(ls, cg, std::span(&m, 1));
}

// Which side of a split a key falls on is decided by its token, so a split test needs its keys in
// token order. Returns `count` distinct keys, sorted by token.
std::vector<sstring> make_token_ordered_keys(schema_ptr schema, size_t count) {
    auto token_of = [&] (const sstring& pk) {
        return dht::decorate_key(*schema, partition_key::from_single_value(*schema, serialized(pk))).token();
    };
    std::vector<sstring> keys;
    for (size_t i = 0; i < count; ++i) {
        keys.push_back(seastar::format("pk{}", i));
    }
    std::ranges::sort(keys, std::less<>{}, token_of);
    return keys;
}

// Scans the segments and counts the records they hold by their timestamp, which is
// what the tests give each record version to tell them apart.
std::map<api::timestamp_type, size_t> count_records_by_timestamp(logstor& ls, const std::set<log_segment_id>& segments) {
    std::map<api::timestamp_type, size_t> counts;
    for (const auto segment_id : segments) {
        segment_manager_test_access(ls.get_segment_manager()).read_chunks(segment_id, [&counts] (const scanned_chunk& chunk) {
            for (const auto& record : chunk.records()) {
                counts[record.header.timestamp]++;
            }
            return make_ready_future<>();
        }).get();
    }
    return counts;
}

size_t record_size_with_value(schema_ptr schema, const sstring& pk, size_t value_size) {
    return make_writer(make_log_record(schema, pk, sstring(value_size, 'x'))).record_size();
}

// Builds a mutation whose log record serializes to exactly `record_size` bytes, by sizing its value
// to whatever is left over. The serialized size grows by a byte per value byte, apart from the
// value's length prefix, so this converges in a step or two.
mutation make_kv_mutation_of_record_size(schema_ptr schema, const sstring& pk, size_t record_size) {
    const auto target = static_cast<utils::signed_size_t>(record_size);
    auto size_with_value = [&] (utils::signed_size_t value_size) {
        return static_cast<utils::signed_size_t>(record_size_with_value(schema, pk, std::max<utils::signed_size_t>(value_size, 0)));
    };

    utils::signed_size_t value_size = target - size_with_value(0);
    for (int i = 0; i < 4 && size_with_value(value_size) != target; ++i) {
        value_size += target - size_with_value(value_size);
    }

    BOOST_REQUIRE_EQUAL(size_with_value(value_size), target);
    return make_kv_mutation(schema, pk, sstring(value_size, 'x'));
}

// Checks that a fixed-size on-disk type serializes to the expected bytes, and that read() and skip()
// consume the same number of bytes. A change to the member order or to a field encoding, which
// together give the on-disk layout, changes the bytes and fails the test.
template <typename T>
void check_ondisk_layout(const char* name, const T& value, std::string_view expected_hex) {
    constexpr size_t size = ser::serializer<T>::serialized_size;

    BOOST_TEST_CONTEXT(name) {
        std::vector<char> buf(size);
        seastar::simple_memory_output_stream out(buf.data(), buf.size());
        ser::serialize(out, value);
        BOOST_REQUIRE_EQUAL(out.size(), 0);
        BOOST_REQUIRE_EQUAL(to_hex(bytes_view(reinterpret_cast<const int8_t*>(buf.data()), buf.size())), expected_hex);

        seastar::simple_memory_input_stream in(buf.data(), buf.size());
        auto read_back = ser::deserialize(in, std::type_identity<T>{});
        BOOST_REQUIRE_EQUAL(in.size(), 0);
        BOOST_REQUIRE(read_back == value);

        seastar::simple_memory_input_stream skip_in(buf.data(), buf.size());
        ser::serializer<T>::skip(skip_in);
        BOOST_REQUIRE_EQUAL(skip_in.size(), 0);
    }
}

}

// Every field has a distinct value, so a swapped pair of fields changes the bytes.
SEASTAR_THREAD_TEST_CASE(test_logstor_ondisk_layout) {
    auto table = table_id(utils::UUID(int64_t(0x1122334455667788), int64_t(0x99aabbccddeeff00)));

    std::array<char, 32> reserved;
    std::iota(reserved.begin(), reserved.end(), char(0x40));

    check_ondisk_layout("chunk_header_common", ondisk::chunk_header_common {
        .magic = ondisk::chunk_header_magic,
        .version = ondisk::current_version,
        .kind = segment_kind::full,
        .flags = 0x1234,
        .segment_seq = segment_sequence{0x0102030405060708},
        .records_size = 0xdeadbeef,
        .body_crc = 0x0badf00d,
        .schema_table_size = 0x5eed1e55,
        .reserved = reserved,
        .crc = 0xfeedface,
    }, "4253474c" "01" "02" "3412" "0807060504030201" "efbeadde" "0df0ad0b" "551eed5e"
       "404142434445464748494a4b4c4d4e4f505152535455565758595a5b5c5d5e5f" "cefaedfe");

    std::array<char, 32> full_part_reserved;
    std::iota(full_part_reserved.begin(), full_part_reserved.end(), char(0x70));

    const auto full_part = ondisk::chunk_header_full_part {
        .table = table,
        .first_token = dht::token::from_int64(-0x0123456789abcdef),
        .last_token = dht::token::from_int64(0x7fffffffffffffff),
        .reserved = full_part_reserved,
    };
    check_ondisk_layout("chunk_header_full_part", full_part,
        "8877665544332211" "00ffeeddccbbaa99" "1132547698badcfe" "ffffffffffffff7f"
        "707172737475767778797a7b7c7d7e7f808182838485868788898a8b8c8d8e8f");

    check_ondisk_layout("record_frame_header", ondisk::record_frame_header {
        .key_size = 0x0a0b,
        .flags = 0x0c0d,
        .value_size = 0xcafebabe,
    }, "0b0a" "0d0c" "bebafeca");

    check_ondisk_layout("schema_table_entry_fixed", ondisk::schema_table_entry_fixed {
        .table = table,
        .schema_version = table_schema_version(utils::UUID(int64_t(0x2132435465768798), int64_t(0xa9bacbdcedfe0f10))),
        .mapping_size = 0x13572468,
    }, "8877665544332211" "00ffeeddccbbaa99" "9887766554433221" "100ffeeddccbbaa9" "68245713");

    BOOST_TEST_CONTEXT("record_header") {
        const record_header header {
            .key = dht::decorated_key(dht::token::from_int64(-0x0123456789abcdef), partition_key::from_bytes(bytes("pk"))),
            .timestamp = api::timestamp_type(0x0f0e0d0c0b0a0908),
            .table = table,
            .schema_version = table_schema_version(utils::UUID(int64_t(0x2132435465768798), int64_t(0xa9bacbdcedfe0f10))),
        };
        std::vector<char> buf(ondisk::record_header_size(header));
        seastar::simple_memory_output_stream out(buf.data(), buf.size());
        ondisk::write_record_header(out, header);
        BOOST_REQUIRE_EQUAL(out.size(), 0);
        BOOST_REQUIRE_EQUAL(to_hex(bytes_view(reinterpret_cast<const int8_t*>(buf.data()), buf.size())),
                "1132547698badcfe" "08090a0b0c0d0e0f" "8877665544332211" "00ffeeddccbbaa99"
                "9887766554433221" "100ffeeddccbbaa9" "706b");
    }

    // The CRC covers the fields of chunk_header_common before `crc`, and chunk_header_full_part in a
    // full segment.
    auto common = ondisk::chunk_header_common {
        .magic = ondisk::chunk_header_magic,
        .version = ondisk::current_version,
        .kind = segment_kind::mixed,
        .flags = 0x1234,
        .segment_seq = segment_sequence{0x0102030405060708},
        .records_size = 0xdeadbeef,
        .body_crc = 0x0badf00d,
        .schema_table_size = 0x5eed1e55,
        .reserved = reserved,
        .crc = 0xfeedface,
    };
    BOOST_REQUIRE_EQUAL(ondisk::calculate_chunk_header_crc(common, {}), 0x7236b678u);
    common.kind = segment_kind::full;
    std::array<char, ondisk::chunk_header_full_part_size> full_part_bytes;
    seastar::simple_memory_output_stream full_part_out(full_part_bytes.data(), full_part_bytes.size());
    ser::serialize(full_part_out, full_part);
    BOOST_REQUIRE_EQUAL(ondisk::calculate_chunk_header_crc(common, full_part_bytes), 0x7034ebfdu);

    // write_chunk_header() writes the fields of chunk_header, and parse_chunk_header() reads them back.
    auto mixed_ch = ondisk::chunk_header {
        .segment = { .segment_seq = segment_sequence{0x0102030405060708} },
        .flags = 0x1234,
        .records_size = 0xdeadbeef,
        .body_crc = 0x0badf00d,
        .schema_table_size = 0x5eed1e55,
    };
    auto full_ch = mixed_ch;
    full_ch.segment.v = segment_info::full {
        .table = table,
        .first_token = full_part.first_token,
        .last_token = full_part.last_token,
    };
    for (const auto& ch : {mixed_ch, full_ch}) {
        std::vector<char> buf(ondisk::chunk_header_size(ch.kind()));
        seastar::simple_memory_output_stream out(buf.data(), buf.size());
        ondisk::write_chunk_header(out, ch);
        BOOST_REQUIRE_EQUAL(out.size(), 0);

        seastar::simple_memory_input_stream in(buf.data(), buf.size());
        const auto read_common = ser::deserialize(in, std::type_identity<ondisk::chunk_header_common>{});
        BOOST_REQUIRE(read_common.reserved == decltype(read_common.reserved){});
        if (ch.kind() == segment_kind::full) {
            // The reserved bytes of chunk_header_full_part are the last bytes of the header.
            const auto rest_reserved = std::span(buf).last(std::tuple_size_v<decltype(ondisk::chunk_header_full_part::reserved)>);
            BOOST_REQUIRE(std::ranges::all_of(rest_reserved, [] (char c) { return c == 0; }));
        }
        BOOST_REQUIRE(ondisk::parse_chunk_header(read_common, std::span(buf).subspan(ondisk::chunk_header_common_size)) == ch);
    }
}

// Serializes a record frame and returns its bytes, checking that the frame took exactly the size
// ondisk::record_frame_size() predicts.
std::vector<char> serialize_record_frame(const log_record& record) {
    const auto expected_size = ondisk::record_frame_size(record);

    seastar::measuring_output_stream ms;
    ondisk::write_record_frame(ms, record.header, record.value);
    BOOST_REQUIRE_EQUAL(ms.size(), expected_size);

    std::vector<char> buf(expected_size);
    seastar::simple_memory_output_stream out(buf.data(), buf.size());
    ondisk::write_record_frame(out, record.header, record.value);
    BOOST_REQUIRE_EQUAL(out.size(), 0u);
    return buf;
}

// Checks that ondisk::write_record_frame() and ondisk::read_record_frame() are inverses: the frame
// the write path puts in a buffer is exactly what the read path takes out, and writing the record
// that came back produces the same bytes. Also checks that the two write overloads agree, since
// compaction and the separator rewrite a record through the bytes one.
SEASTAR_THREAD_TEST_CASE(test_logstor_record_frame_round_trip) {
    auto schema = make_kv_schema();

    // A key longer than the inline size of managed_bytes, so the fragmented paths are exercised,
    // and an empty key, which is the smallest frame a scan has to accept.
    for (const auto& pk : {sstring("pk0"), sstring(100, 'k'), sstring("")}) {
        auto record = make_log_record(schema, pk, "a-value-of-some-length", api::timestamp_type(0x0f0e0d0c0b0a0908));
        const auto header_size = ondisk::record_header_size(record.header);
        const auto value_size = record.value.size();

        auto frame = serialize_record_frame(record);

        // Read it back and compare.
        seastar::simple_memory_input_stream in(frame.data(), frame.size());
        auto read_back = ondisk::read_record_frame(in);
        BOOST_REQUIRE_EQUAL(in.size(), 0u);
        BOOST_REQUIRE(read_back.header == record.header);
        BOOST_REQUIRE(read_back.header.key.equal(*schema, record.header.key));
        BOOST_REQUIRE(read_back.value == record.value);

        // Writing what came back gives the same bytes.
        BOOST_REQUIRE(serialize_record_frame(read_back) == frame);

        // The bytes overload, given the header and value slices of the frame as a scan hands them
        // out, writes the same frame.
        const auto* frame_bytes = reinterpret_cast<const int8_t*>(frame.data());
        log_record_bytes_view record_view {
            .header = bytes_view(frame_bytes + ondisk::record_frame_header_size, header_size),
            .value = bytes_view(frame_bytes + ondisk::record_frame_header_size + header_size, value_size),
        };
        std::vector<char> from_bytes(frame.size());
        seastar::simple_memory_output_stream bytes_out(from_bytes.data(), from_bytes.size());
        ondisk::write_record_frame(bytes_out, record_view);
        BOOST_REQUIRE_EQUAL(bytes_out.size(), 0u);
        BOOST_REQUIRE(from_bytes == frame);
    }
}

// Checks that ondisk::read_record_frame() rejects a frame header that does not match the frame
// it is read from, rather than cutting the key and the value in the wrong places. A size one short
// of the frame is the case that would otherwise go unnoticed, since the reads it sizes all fit.
SEASTAR_THREAD_TEST_CASE(test_logstor_record_frame_invalid_header) {
    auto schema = make_kv_schema();
    auto record = make_log_record(schema, "pk0", "a-value-of-some-length", api::timestamp_type(1));
    const auto frame = serialize_record_frame(record);
    const ondisk::record_frame_header good {
        .key_size = uint16_t(record.header.key.key().representation().size()),
        .value_size = uint32_t(record.value.size()),
    };

    auto read_with_header = [&] (ondisk::record_frame_header h) {
        auto corrupt = frame;
        seastar::simple_memory_output_stream out(corrupt.data(), ondisk::record_frame_header_size);
        ser::serializer<ondisk::record_frame_header>::write(out, h);
        seastar::simple_memory_input_stream in(corrupt.data(), corrupt.size());
        return ondisk::read_record_frame(in);
    };

    BOOST_REQUIRE(read_with_header(good).value == record.value);

    auto h = good;
    h.flags = ~ondisk::known_record_flags;
    BOOST_REQUIRE_THROW(read_with_header(h), std::runtime_error);

    for (int delta : {-1, 1}) {
        h = good;
        h.key_size += delta;
        BOOST_REQUIRE_THROW(read_with_header(h), std::runtime_error);

        h = good;
        h.value_size += delta;
        BOOST_REQUIRE_THROW(read_with_header(h), std::runtime_error);
    }
}

// Checks that ondisk::parse_record_frame() reads a frame at the start of a longer buffer, as a scan
// of a chunk does, that a frame which does not fit leaves the stream as it was, and that a frame
// with an unknown flag throws.
SEASTAR_THREAD_TEST_CASE(test_logstor_parse_record_frame) {
    auto schema = make_kv_schema();
    auto record = make_log_record(schema, "pk0", "a-value-of-some-length", api::timestamp_type(1));
    auto frame = serialize_record_frame(record);
    const auto frame_size = frame.size();
    frame.resize(frame_size + ondisk::record_alignment);

    seastar::simple_memory_input_stream in(frame.data(), frame.size());
    auto bytes = ondisk::parse_record_frame(in);
    BOOST_REQUIRE(bytes);
    BOOST_REQUIRE_EQUAL(in.size(), ondisk::record_alignment);
    BOOST_REQUIRE_EQUAL(ondisk::record_frame_size(bytes->header.size(), bytes->value.size()), frame_size);
    BOOST_REQUIRE(ondisk::read_record_header(bytes->header) == record.header);
    BOOST_REQUIRE(record_value(bytes->value) == record.value);

    seastar::simple_memory_input_stream short_in(frame.data(), frame_size - 1);
    BOOST_REQUIRE(!ondisk::parse_record_frame(short_in));
    BOOST_REQUIRE_EQUAL(short_in.size(), frame_size - 1);

    auto parses_with_header = [] (std::vector<char> buf, ondisk::record_frame_header h) {
        seastar::simple_memory_output_stream out(buf.data(), ondisk::record_frame_header_size);
        ser::serializer<ondisk::record_frame_header>::write(out, h);
        seastar::simple_memory_input_stream in(buf.data(), buf.size());
        if (ondisk::parse_record_frame(in)) {
            return true;
        }
        BOOST_REQUIRE_EQUAL(in.size(), buf.size());
        return false;
    };

    const auto key_size = uint16_t(record.header.key.key().representation().size());
    const auto value_size = uint32_t(record.value.size());

    // This is the largest key size that the frame header can hold.
    std::vector<char> large(ondisk::min_record_frame_size + ondisk::max_key_size + 2);
    BOOST_REQUIRE(parses_with_header(large, {.key_size = ondisk::max_key_size, .value_size = 2}));

    // A frame with an unknown flag throws, so that a scan does not stop there as at the end of the
    // frames.
    BOOST_REQUIRE_THROW(parses_with_header(frame, {.key_size = key_size, .flags = uint16_t(~ondisk::known_record_flags), .value_size = value_size}),
            std::runtime_error);
    // Bytes that are not a valid frame do not cause the unknown-flag error, whatever their flags
    // field holds.
    BOOST_REQUIRE(!parses_with_header(frame, {.key_size = key_size, .flags = uint16_t(~ondisk::known_record_flags), .value_size = uint32_t(frame.size())}));
}

// Checks that read_record_header() returns the record header that write_record_header() wrote,
// also with a key that is longer than the inline size of managed_bytes, that the header size is the
// fixed part plus the key, and that read_record_header() rejects a header that is shorter than its
// fixed part.
SEASTAR_THREAD_TEST_CASE(test_logstor_record_header_round_trip) {
    auto schema = make_kv_schema();
    auto m = make_kv_mutation(schema, sstring(100, 'k'), "v");
    record_header header {
        .key = m.decorated_key(),
        .timestamp = api::timestamp_type(0x0f0e0d0c0b0a0908),
        .table = table_id(utils::UUID(int64_t(0x1122334455667788), int64_t(0x99aabbccddeeff00))),
        .schema_version = table_schema_version(utils::UUID(int64_t(0x2132435465768798), int64_t(0xa9bacbdcedfe0f10))),
    };
    // The representation is the key bytes plus their length prefix.
    const auto key_size = header.key.key().representation().size();
    BOOST_REQUIRE_GE(key_size, 100u);

    const auto expected_size = ondisk::record_header_fixed_size + key_size;
    BOOST_REQUIRE_EQUAL(ondisk::record_header_size(header), expected_size);

    seastar::measuring_output_stream ms;
    ondisk::write_record_header(ms, header);
    BOOST_REQUIRE_EQUAL(ms.size(), expected_size);

    std::vector<char> buf(expected_size);
    seastar::simple_memory_output_stream out(buf.data(), buf.size());
    ondisk::write_record_header(out, header);
    BOOST_REQUIRE_EQUAL(out.size(), 0u);

    const bytes_view header_bytes(reinterpret_cast<const int8_t*>(buf.data()), buf.size());
    auto read_back = ondisk::read_record_header(header_bytes);
    BOOST_REQUIRE(read_back == header);
    BOOST_REQUIRE(read_back.key.equal(*schema, header.key));
    BOOST_REQUIRE(read_back.index_key() == header.index_key());

    BOOST_REQUIRE_THROW(ondisk::read_record_header(header_bytes.substr(0, ondisk::record_header_fixed_size - 1)), std::out_of_range);
}

namespace {

schema_ptr make_multi_column_schema() {
    return schema_builder(1, "ks", "cf_multi")
            .with_column("pk", utf8_type, column_kind::partition_key)
            .with_column("v", utf8_type)
            .with_column("w", int32_type)
            .with_column("x", bytes_type)
            .build();
}

// A partition with a live cell, an expiring cell and a dead cell, and a row marker.
mutation make_multi_column_mutation(schema_ptr schema, sstring pk, api::timestamp_type ts) {
    auto key = partition_key::from_single_value(*schema, serialized(pk));
    mutation m(schema, dht::decorate_key(*schema, key));
    auto& row = m.partition().clustered_row(*schema, clustering_key::make_empty());
    row.apply(row_marker(ts));
    const auto& v_def = *schema->get_column_definition("v");
    const auto& w_def = *schema->get_column_definition("w");
    const auto& x_def = *schema->get_column_definition("x");
    row.cells().apply(*schema, v_def, atomic_cell::make_live(*v_def.type, ts, serialized(sstring("value"))));
    row.cells().apply(*schema, w_def, atomic_cell::make_live(*w_def.type, ts, serialized(int32_t(42)),
            gc_clock::now() + std::chrono::hours(1), std::chrono::hours(1)));
    row.cells().apply(*schema, x_def, atomic_cell::make_dead(ts, gc_clock::now()));
    return m;
}

record_header make_header(const mutation& m, api::timestamp_type ts) {
    return record_header{
        .key = m.decorated_key(),
        .timestamp = ts,
        .table = m.schema()->id(),
        .schema_version = m.schema()->version(),
    };
}

} // anonymous namespace

// Checks that a record value decodes back to the partition it was encoded from, and that it is
// smaller than the canonical_mutation it is stripped from.
SEASTAR_THREAD_TEST_CASE(test_logstor_record_value_round_trip) {
    auto schema = make_multi_column_schema();
    const auto ts = api::timestamp_type(11);

    auto m = make_multi_column_mutation(schema, "pk0", ts);
    auto value = encode_record_value(m);
    assert_that(decode_to_mutation(value, schema, make_header(m, ts), test_registry())).is_equal_to(m);
    BOOST_REQUIRE_LT(value.size(), canonical_mutation(m).representation().size());

    // A partition tombstone alone, with no row.
    mutation deleted(schema, m.decorated_key());
    deleted.partition().apply(tombstone(ts, gc_clock::now()));
    auto deleted_value = encode_record_value(deleted);
    assert_that(decode_to_mutation(deleted_value, schema, make_header(deleted, ts), test_registry())).is_equal_to(deleted);
}

// Checks that a record written under one schema version reads under another the way a
// canonical_mutation does: a column the record has and the schema does not is dropped, a column
// the schema has and the record does not is absent.
SEASTAR_THREAD_TEST_CASE(test_logstor_record_value_decodes_under_another_schema_version) {
    auto schema = make_multi_column_schema();
    const auto ts = api::timestamp_type(21);

    auto m = make_multi_column_mutation(schema, "pk0", ts);
    auto value = encode_record_value(m);
    auto header = make_header(m, ts);
    auto oracle = canonical_mutation(m);
    test_registry().add(*schema);

    auto with_added = schema_builder(schema).with_column("y", long_type).build();
    BOOST_REQUIRE(with_added->version() != schema->version());
    assert_that(decode_to_mutation(value, with_added, header, test_registry())).is_equal_to(oracle.to_mutation(with_added));
    assert_that(decode_to_mutation(value, with_added, header, test_registry())).is_equal_to(m);

    auto with_dropped = schema_builder(schema).without_column("w", ts + 1).build();
    BOOST_REQUIRE(with_dropped->version() != schema->version());
    auto decoded = decode_to_mutation(value, with_dropped, header, test_registry());
    assert_that(decoded).is_equal_to(oracle.to_mutation(with_dropped));
    // Of the three cells written, the one of the dropped column is gone.
    const auto& cells = decoded.partition().clustered_row(*with_dropped, clustering_key::make_empty()).cells();
    BOOST_REQUIRE(cells.find_cell(with_dropped->get_column_definition("v")->id).has_value());
    BOOST_REQUIRE(cells.find_cell(with_dropped->get_column_definition("x")->id).has_value());
    BOOST_REQUIRE_EQUAL(cells.size(), 2u);

    // Without the mapping of the version that the record was written under, the record can only be
    // read under that version. A read under another version fails with an internal error.
    seastar::testing::scoped_no_abort_on_internal_error no_abort;
    column_mapping_registry without_mapping;
    BOOST_REQUIRE_THROW(decode_to_mutation(value, with_added, header, without_mapping), std::runtime_error);
    assert_that(decode_to_mutation(value, schema, header, without_mapping)).is_equal_to(m);

    // A mapping of the version that is registered under another table is not used either.
    column_mapping_registry other_table;
    other_table.add(table_id::create_random_id(), header.schema_version, test_registry().find(header.schema_version)->serialized);
    BOOST_REQUIRE_THROW(decode_to_mutation(value, with_added, header, other_table), std::runtime_error);
}

// Checks that a value is not decoded with the schema of another table: the table id comes from the
// header, and the check that used to be inside the canonical_mutation has to hold there.
SEASTAR_THREAD_TEST_CASE(test_logstor_record_value_rejects_the_schema_of_another_table) {
    auto schema = make_multi_column_schema();
    auto other = make_kv_schema();
    const auto ts = api::timestamp_type(31);

    auto m = make_multi_column_mutation(schema, "pk0", ts);
    auto value = encode_record_value(m);
    auto header = make_header(m, ts);

    BOOST_REQUIRE(other->id() != schema->id());
    BOOST_REQUIRE_THROW(decode_to_mutation(value, other, header, test_registry()), std::runtime_error);
    assert_that(decode_to_mutation(value, schema, header, test_registry())).is_equal_to(m);
}

// Checks that the frozen and the unfrozen forms of a mutation give the same record value and the
// same timestamp.
SEASTAR_THREAD_TEST_CASE(test_logstor_frozen_record_value_matches_the_unfrozen_one) {
    auto schema = make_multi_column_schema();
    const auto ts = api::timestamp_type(41);

    // One mutation per kind of row marker and per source of the record timestamp. Each has its own
    // partition key, and the record timestamp of each is ts.
    std::vector<mutation> ms;
    const auto add = [&] (const sstring& pk) -> mutation& {
        auto key = partition_key::from_single_value(*schema, serialized(pk));
        return ms.emplace_back(schema, dht::decorate_key(*schema, key));
    };
    const auto row = [&] (mutation& m) -> deletable_row& {
        return m.partition().clustered_row(*schema, clustering_key::make_empty());
    };

    // A live marker and cells that are live, expiring and dead.
    ms.push_back(make_multi_column_mutation(schema, "pk0", ts));

    // A row with an expiring marker.
    row(add("pk1")).apply(row_marker(ts, std::chrono::hours(1), gc_clock::now() + std::chrono::hours(1)));

    // A row with a dead marker. The timestamp comes from the tombstone of the marker.
    row(add("pk2")).apply(row_marker(tombstone(ts, gc_clock::now())));

    // A partition tombstone and no rows. The timestamp comes from the partition tombstone.
    add("pk3").partition().apply(tombstone(ts, gc_clock::now()));

    // A row with cells and no marker, and a partition tombstone.
    {
        auto& m = add("pk4");
        const auto& v_def = *schema->get_column_definition("v");
        row(m).cells().apply(*schema, v_def, atomic_cell::make_live(*v_def.type, ts, serialized(sstring("value"))));
        m.partition().apply(tombstone(ts, gc_clock::now()));
    }

    for (const auto& m : ms) {
        const auto frozen = freeze(m);
        BOOST_REQUIRE(encode_record_value(frozen) == encode_record_value(m));
        BOOST_REQUIRE_EQUAL(record_timestamp(m), ts);
        BOOST_REQUIRE_EQUAL(record_timestamp(frozen), ts);

        // The value decodes to the original mutation.
        assert_that(decode_to_mutation(encode_record_value(frozen), schema, make_header(m, ts), test_registry())).is_equal_to(m);
    }
}

// Checks that record_timestamp() throws for both forms of a mutation that has no row marker and
// no partition tombstone.
SEASTAR_THREAD_TEST_CASE(test_logstor_record_timestamp_requires_a_marker_or_a_tombstone) {
    auto schema = make_multi_column_schema();
    auto key = partition_key::from_single_value(*schema, serialized(sstring("pk0")));

    mutation empty(schema, dht::decorate_key(*schema, key));
    BOOST_REQUIRE_THROW(record_timestamp(empty), std::runtime_error);
    BOOST_REQUIRE_THROW(record_timestamp(freeze(empty)), std::runtime_error);

    // A row with cells and no marker.
    mutation cells_only(schema, dht::decorate_key(*schema, key));
    {
        auto& row = cells_only.partition().clustered_row(*schema, clustering_key::make_empty());
        const auto& v_def = *schema->get_column_definition("v");
        row.cells().apply(*schema, v_def, atomic_cell::make_live(*v_def.type, api::timestamp_type(51), serialized(sstring("v"))));
    }
    BOOST_REQUIRE_THROW(record_timestamp(cells_only), std::runtime_error);
    BOOST_REQUIRE_THROW(record_timestamp(freeze(cells_only)), std::runtime_error);
}

namespace {

schema_ptr make_two_column_schema() {
    return schema_builder(1, "ks", "cf_two")
            .with_column("pk", utf8_type, column_kind::partition_key)
            .with_column("v", utf8_type)
            .with_column("w", utf8_type)
            .build();
}

// A partition of the key "pk0" with a live row marker and the given cells, all with the timestamp
// `ts`. Each cell is a column name and a value.
mutation make_row_mutation(schema_ptr schema, api::timestamp_type ts, std::initializer_list<std::pair<sstring, sstring>> cells) {
    auto key = partition_key::from_single_value(*schema, serialized(sstring("pk0")));
    mutation m(schema, dht::decorate_key(*schema, key));
    auto& row = m.partition().clustered_row(*schema, clustering_key::make_empty());
    row.apply(row_marker(ts));
    for (const auto& [column, value] : cells) {
        const auto& def = *schema->get_column_definition(to_bytes(column));
        row.cells().apply(*schema, def, atomic_cell::make_live(*def.type, ts, serialized(value)));
    }
    return m;
}

// A partition of the key "pk0" that is only a partition tombstone with the timestamp `ts`.
mutation make_deletion(schema_ptr schema, api::timestamp_type ts) {
    auto key = partition_key::from_single_value(*schema, serialized(sstring("pk0")));
    mutation m(schema, dht::decorate_key(*schema, key));
    m.partition().apply(tombstone(ts, gc_clock::now()));
    return m;
}

merge_outcome merge_tied(const mutation& stored, const mutation& incoming) {
    return merge_tied_records(stored.schema(), stored.decorated_key(),
            to_single_row_partition(mutation(stored)), to_single_row_partition(mutation(incoming)));
}

}

// When one of two records with equal timestamps has all the content of the other one, the merge
// names it and builds no new record. Two equal records count as "the stored record contains the
// incoming one", so that a write of a record that is already stored writes nothing.
SEASTAR_THREAD_TEST_CASE(test_logstor_merge_tied_records_finds_the_record_that_contains_the_other) {
    auto schema = make_two_column_schema();
    const auto ts = api::timestamp_type(7);

    const auto both = make_row_mutation(schema, ts, {{"v", "a"}, {"w", "b"}});
    const auto only_v = make_row_mutation(schema, ts, {{"v", "a"}});

    auto same = merge_tied(both, both);
    BOOST_REQUIRE(same.result == merge_result::stored_contains_incoming);
    BOOST_REQUIRE(!same.merged);

    auto stored_has_more = merge_tied(both, only_v);
    BOOST_REQUIRE(stored_has_more.result == merge_result::stored_contains_incoming);
    BOOST_REQUIRE(!stored_has_more.merged);

    auto incoming_has_more = merge_tied(only_v, both);
    BOOST_REQUIRE(incoming_has_more.result == merge_result::incoming_contains_stored);
    BOOST_REQUIRE(!incoming_has_more.merged);
}

// Two values of one column with one timestamp reconcile by the cell rule, which keeps the larger
// value in both orders. So the record with the larger value contains the other record.
SEASTAR_THREAD_TEST_CASE(test_logstor_merge_tied_records_keeps_the_larger_value_of_a_column) {
    auto schema = make_two_column_schema();
    const auto ts = api::timestamp_type(7);

    const auto smaller = make_row_mutation(schema, ts, {{"v", "a"}});
    const auto larger = make_row_mutation(schema, ts, {{"v", "b"}});

    BOOST_REQUIRE(merge_tied(smaller, larger).result == merge_result::incoming_contains_stored);
    BOOST_REQUIRE(merge_tied(larger, smaller).result == merge_result::stored_contains_incoming);
}

// When each of two records with equal timestamps has content that the other one does not have, the
// merge is a new record with the content of both. It does not depend on the order of the two
// records, it has their timestamp, and it contains each of them.
SEASTAR_THREAD_TEST_CASE(test_logstor_merge_tied_records_merges_records_that_differ) {
    auto schema = make_two_column_schema();
    const auto ts = api::timestamp_type(7);

    const auto only_v = make_row_mutation(schema, ts, {{"v", "a"}});
    const auto only_w = make_row_mutation(schema, ts, {{"w", "b"}});
    const auto both = make_row_mutation(schema, ts, {{"v", "a"}, {"w", "b"}});

    auto merged = merge_tied(only_v, only_w);
    BOOST_REQUIRE(merged.result == merge_result::merged);
    BOOST_REQUIRE(merged.merged);
    assert_that(*merged.merged).is_equal_to(both);
    BOOST_REQUIRE_EQUAL(record_timestamp(*merged.merged), ts);

    auto merged_in_the_other_order = merge_tied(only_w, only_v);
    BOOST_REQUIRE(merged_in_the_other_order.result == merge_result::merged);
    assert_that(*merged_in_the_other_order.merged).is_equal_to(both);

    BOOST_REQUIRE(merge_tied(*merged.merged, only_v).result == merge_result::stored_contains_incoming);
    BOOST_REQUIRE(merge_tied(*merged.merged, only_w).result == merge_result::stored_contains_incoming);
}

// A deletion and a row with one timestamp merge to a deleted partition in both orders, because a
// tombstone wins against a cell and a row marker of the same timestamp. The merge drops the row
// that the tombstone covers, so the deletion contains the row.
// A stored record that has the row and the deletion in one mutation also contains the deletion.
SEASTAR_THREAD_TEST_CASE(test_logstor_merge_tied_records_of_a_deletion_and_a_row_is_a_deletion) {
    auto schema = make_two_column_schema();
    const auto ts = api::timestamp_type(7);

    const auto row = make_row_mutation(schema, ts, {{"v", "a"}});
    const auto deletion = make_deletion(schema, ts);

    BOOST_REQUIRE(merge_tied(row, deletion).result == merge_result::incoming_contains_stored);
    BOOST_REQUIRE(merge_tied(deletion, row).result == merge_result::stored_contains_incoming);

    auto row_and_deletion = row;
    row_and_deletion.apply(deletion);
    BOOST_REQUIRE(merge_tied(row_and_deletion, deletion).result == merge_result::stored_contains_incoming);
    BOOST_REQUIRE(merge_tied(deletion, row_and_deletion).result == merge_result::stored_contains_incoming);
}

// The merge drops a cell that a tombstone of the other record covers, also when the record of that
// cell has the timestamp of the merge from another cell. So a record that has the tombstone and the
// newer cells contains a record that has the older cell.
SEASTAR_THREAD_TEST_CASE(test_logstor_merge_tied_records_drops_a_covered_cell) {
    auto schema = make_two_column_schema();
    const auto ts = api::timestamp_type(7);
    const auto tombstone_ts = api::timestamp_type(5);
    const auto older_ts = api::timestamp_type(3);

    auto with_older_cell = make_row_mutation(schema, ts, {{"v", "new"}});
    const auto& w = *schema->get_column_definition(to_bytes("w"));
    with_older_cell.partition().clustered_row(*schema, clustering_key::make_empty()).cells().apply(
            *schema, w, atomic_cell::make_live(*w.type, older_ts, serialized(sstring("stale"))));

    auto deleted_and_rewritten = make_row_mutation(schema, ts, {{"v", "new"}});
    deleted_and_rewritten.apply(make_deletion(schema, tombstone_ts));

    BOOST_REQUIRE(merge_tied(with_older_cell, deleted_and_rewritten).result == merge_result::incoming_contains_stored);
    BOOST_REQUIRE(merge_tied(deleted_and_rewritten, with_older_cell).result == merge_result::stored_contains_incoming);
}

// A stored record of an older schema version merges with a record of the current version, after
// the decoder converts it to the current schema.
SEASTAR_THREAD_TEST_CASE(test_logstor_merge_tied_records_of_two_schema_versions) {
    auto old_schema = make_kv_schema();
    auto schema = schema_builder(old_schema).with_column("w", utf8_type).build();
    BOOST_REQUIRE(schema->version() != old_schema->version());
    const auto ts = api::timestamp_type(7);

    const auto stored = make_kv_mutation(old_schema, "pk0", "a", ts);
    const auto incoming = make_row_mutation(schema, ts, {{"w", "b"}});
    column_mapping_registry mappings;
    mappings.add(*old_schema);
    mappings.add(*schema);

    auto merged = merge_tied_records(schema, incoming.decorated_key(),
            decode_record_value(encode_record_value(stored), *schema, make_header(stored, ts), mappings),
            decode_record_value(encode_record_value(incoming), *schema, make_header(incoming, ts), mappings));
    BOOST_REQUIRE(merged.result == merge_result::merged);
    assert_that(*merged.merged).is_equal_to(make_row_mutation(schema, ts, {{"v", "a"}, {"w", "b"}}));
}

// Checks that a frozen mutation written through logstor::write() reads back as the original
// mutation, and that write() rejects a different schema version.
SEASTAR_THREAD_TEST_CASE(test_logstor_writes_a_frozen_mutation) {
    auto schema = make_multi_column_schema();
    const auto ts = api::timestamp_type(61);
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    // A row with a live marker and cells, a row with a dead marker, and a partition tombstone.
    std::vector<mutation> mutations;
    mutations.push_back(make_multi_column_mutation(schema, "pk0", ts));
    {
        auto key = partition_key::from_single_value(*schema, serialized(sstring("pk1")));
        auto& m = mutations.emplace_back(schema, dht::decorate_key(*schema, key));
        m.partition().clustered_row(*schema, clustering_key::make_empty()).apply(row_marker(tombstone(ts, gc_clock::now())));
    }
    {
        auto key = partition_key::from_single_value(*schema, serialized(sstring("pk2")));
        auto& m = mutations.emplace_back(schema, dht::decorate_key(*schema, key));
        m.partition().apply(tombstone(ts, gc_clock::now()));
    }

    for (const auto& expected : mutations) {
        ls.write(freeze(expected), *schema, cg.target(), db::no_timeout).get();
        ls.flush_to_separator().get();
        cg.flush_separator().get();

        auto actual = read_mutation(ls, schema, cg.logstor_index(), expected.decorated_key(), schema->full_slice()).get();
        BOOST_REQUIRE(actual);
        assert_that(*actual).is_equal_to(expected);
    }

    auto altered = schema_builder(schema).with_column("z", long_type).build();
    BOOST_REQUIRE(altered->version() != schema->version());
    BOOST_REQUIRE_THROW(ls.write(freeze(mutations.front()), *altered, cg.target(), db::no_timeout).get(),
            schema_mismatch_error);
}

// The record frame header holds the key size in 16 bits, so a write with a larger key fails, and the
// largest key that fits is written and read back.
SEASTAR_THREAD_TEST_CASE(test_logstor_write_rejects_a_key_over_the_frame_key_size) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    // CQL already limits a key that is built from its column value to max_key_size, so the test
    // builds the larger key from its serialized form, which is a 16-bit big-endian value size
    // followed by the value.
    bytes over(bytes::initialized_later(), ondisk::max_key_size + 1);
    const uint16_t over_value_size = over.size() - sizeof(uint16_t);
    seastar::write_be<uint16_t>(reinterpret_cast<char*>(over.data()), over_value_size);
    std::fill(over.begin() + sizeof(uint16_t), over.end(), int8_t('k'));
    auto too_large = make_kv_mutation(schema, partition_key::from_bytes(over), "v");
    BOOST_REQUIRE_THROW(ls.write(too_large, cg.target(), db::no_timeout).get(), std::runtime_error);

    auto largest = make_kv_mutation(schema, sstring(ondisk::max_key_size - sizeof(uint16_t), 'k'), "v");
    BOOST_REQUIRE_EQUAL(largest.key().representation().size(), ondisk::max_key_size);
    ls.write(largest, cg.target(), db::no_timeout).get();
    auto actual = read_mutation(ls, schema, cg.logstor_index(), largest.decorated_key(), schema->full_slice()).get();
    BOOST_REQUIRE(actual);
    assert_that(*actual).is_equal_to(largest);
}

// A record written to a mixed segment is rewritten by the separator into a full segment of its
// compaction group, so it has to fit a buffer of either kind, which do not have the same room for
// records. The write path used to bound a record by the mixed buffer alone, so a record that only
// fits that one was accepted and could then never be separated, spinning in write_to_separator.
SEASTAR_THREAD_TEST_CASE(test_logstor_largest_accepted_record_can_be_separated) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    const auto segment_size = ls.get_segment_manager().get_segment_size();
    const auto max_size = chunk_layout::max_record_size_any_kind(segment_size, test_registry().add(*schema));

    auto expected = make_kv_mutation_of_record_size(schema, "pk0", max_size);
    auto key = expected.decorated_key();

    ls.write(expected, cg.target(), db::no_timeout).get();
    ls.flush_to_separator().get();
    cg.flush_separator().get();

    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 1u);

    auto actual = read_mutation(ls, schema, cg.logstor_index(), key, schema->full_slice()).get();
    BOOST_REQUIRE(actual);
    assert_that(*actual).is_equal_to(expected);
}

// A read of a stopped logstor fails with the closed gate, which the read of the segment takes.
SEASTAR_THREAD_TEST_CASE(test_logstor_read_after_stop_fails_the_future) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();

    test_logstor_group cg(schema, ls);
    auto m = make_kv_mutation(schema, "pk0", "v0", api::timestamp_type(1));
    ls.write(m, cg.target(), db::no_timeout).get();
    ls.stop().get();

    BOOST_REQUIRE_THROW(read_mutation(ls, schema, cg.logstor_index(), m.decorated_key(), schema->full_slice()).get(), gate_closed_exception);
}

// A short read of a record frame before the end of the file makes the read of the segment read the
// record frame again, and the read returns the record.
SEASTAR_THREAD_TEST_CASE(test_logstor_read_after_short_read) {
    if constexpr (!std::is_same_v<utils::error_injection_type, utils::error_injection<true>>) {
        return;
    }

    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);
    auto expected = make_kv_mutation(schema, "pk0", "short-read-value");
    ls.write(expected, cg.target(), db::no_timeout).get();

    utils::get_local_injector().enable("logstor_read_short", true);
    auto actual = read_mutation(ls, schema, cg.logstor_index(), expected.decorated_key(), schema->full_slice()).get();
    // The injection is one-shot, so it is disabled only if the read went through it.
    BOOST_REQUIRE(!utils::get_local_injector().is_enabled("logstor_read_short"));
    BOOST_REQUIRE(actual);
    assert_that(*actual).is_equal_to(expected);
}

// A short read of a record frame at the end of the file makes the second read short too, and the
// read of the segment fails.
SEASTAR_THREAD_TEST_CASE(test_logstor_read_fails_after_two_short_reads) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);
    auto m = make_kv_mutation(schema, "pk0", "v0");
    ls.write(m, cg.target(), db::no_timeout).get();

    // The test truncates the file of the record's segment to zero bytes, so each read of the record
    // frame starts at the end of the file and returns no bytes.
    const auto location = lookup_location(cg.logstor_index(), make_index_key(*schema, m.decorated_key()), *schema);
    BOOST_REQUIRE(location);
    const std::string path = ls.get_segment_manager().get_segment_file_path(location->segment);
    std::filesystem::resize_file(path, 0);

    BOOST_REQUIRE_EXCEPTION(read_mutation(ls, schema, cg.logstor_index(), m.decorated_key(), schema->full_slice()).get(),
            std::runtime_error, exception_predicate::message_contains("Short read of segment"));
}

// Checks that a record that does not fit a segment of either kind is rejected by the write path,
// rather than accepted into a mixed segment that the separator would then not be able to split.
SEASTAR_THREAD_TEST_CASE(test_logstor_rejects_record_that_does_not_fit_a_segment_of_either_kind) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    const auto segment_size = ls.get_segment_manager().get_segment_size();
    const auto max_size = chunk_layout::max_record_size_any_kind(segment_size, test_registry().add(*schema));

    auto too_big = make_kv_mutation_of_record_size(schema, "pk0", max_size + 1);
    BOOST_REQUIRE_THROW(ls.write(too_big, cg.target(), db::no_timeout).get(), std::runtime_error);

    BOOST_REQUIRE(!cg.separator_has_data());
}

namespace {

// Checks that a compaction that fails at the injection `failure`, after it rewrote records into its
// buffer, returns the buffer to the pool, so that later compactions - and shutdown, which waits for
// the pool to drain - are not blocked by it.
void test_failed_compaction_returns_its_buffer_to_the_pool(std::string_view failure) {
    if constexpr (!std::is_same_v<utils::error_injection_type, utils::error_injection<true>>) {
        return;
    }

    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);
    auto setup_guard = std::make_optional(ls.get_compaction_manager().disable_compaction(cg).get());

    auto pk0_v0 = make_kv_mutation(schema, "pk0", "v0", api::timestamp_type(1));
    auto pk1_v0 = make_kv_mutation(schema, "pk1", "v1", api::timestamp_type(2));
    auto pk0_v1 = make_kv_mutation(schema, "pk0", "v0-new", api::timestamp_type(3));

    write_and_flush_segment(ls, cg, pk0_v0);
    write_and_flush_segment(ls, cg, pk1_v0);
    write_and_flush_segment(ls, cg, pk0_v1);

    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 3u);

    const auto pk0 = make_index_key(*schema, pk0_v1.decorated_key());
    const auto pk1 = make_index_key(*schema, pk1_v0.decorated_key());

    auto pk0_before = lookup_location(cg.logstor_index(), pk0, *schema);
    auto pk1_before = lookup_location(cg.logstor_index(), pk1, *schema);
    BOOST_REQUIRE(pk0_before);
    BOOST_REQUIRE(pk1_before);

    // The first compaction fails with records in its buffer that will never be flushed.
    utils::get_local_injector().enable(failure, true);

    setup_guard.reset();
    ls.get_compaction_manager().submit(cg);
    setup_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    // Nothing was flushed, so the index is unchanged, and the group lost only the segment of the
    // overwritten pk0_v0, which the compaction freed before it copied anything, because it is dead.
    BOOST_REQUIRE(!utils::get_local_injector().is_enabled(failure));
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 2u);
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("kept_segments"), 0u);
    BOOST_REQUIRE(*lookup_location(cg.logstor_index(), pk0, *schema) == *pk0_before);
    BOOST_REQUIRE(*lookup_location(cg.logstor_index(), pk1, *schema) == *pk1_before);

    // The buffer of the failed compaction is back in the pool, so this one runs to completion.
    setup_guard.reset();
    ls.get_compaction_manager().submit(cg);
    auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 1u);

    auto pk0_after = lookup_location(cg.logstor_index(), pk0, *schema);
    auto pk1_after = lookup_location(cg.logstor_index(), pk1, *schema);
    BOOST_REQUIRE(pk0_after);
    BOOST_REQUIRE(pk1_after);
    BOOST_REQUIRE(*pk0_after != *pk0_before);
    BOOST_REQUIRE(*pk1_after != *pk1_before);

    assert_that(*read_mutation(ls, schema, cg.logstor_index(), pk0_v1.decorated_key(), schema->full_slice()).get()).is_equal_to(pk0_v1);
    assert_that(*read_mutation(ls, schema, cg.logstor_index(), pk1_v0.decorated_key(), schema->full_slice()).get()).is_equal_to(pk1_v0);
}

}

// The compaction fails right after it rewrote a record.
SEASTAR_THREAD_TEST_CASE(test_logstor_failed_compaction_returns_its_buffer_to_the_pool) {
    test_failed_compaction_returns_its_buffer_to_the_pool("logstor_compaction_fail_after_rewrite");
}

#ifdef SCYLLA_ENABLE_ERROR_INJECTION

// The write of the chunk of the buffer to its segment fails. The write of a full segment leaves the
// writes of the buffer to its caller then, so the compaction must abort them when it closes the
// buffer.
SEASTAR_THREAD_TEST_CASE(test_logstor_compaction_with_a_failed_chunk_write_returns_its_buffer_to_the_pool) {
    test_failed_compaction_returns_its_buffer_to_the_pool("logstor_fail_segment_write");
}

// The reservation of the room for the new segment in the segment set of the group fails, before the
// compaction writes the segment.
SEASTAR_THREAD_TEST_CASE(test_logstor_compaction_with_a_failed_room_reservation_returns_its_buffer_to_the_pool) {
    test_failed_compaction_returns_its_buffer_to_the_pool("logstor_fail_segment_room_reservation");
}

#endif // SCYLLA_ENABLE_ERROR_INJECTION

// Checks that a compaction whose index updates fail returns its buffer to the pool. This failure
// surfaces only after the output segment was written, so it lands after flush() handed the pending
// updates to when_all_succeed() - which moves them out of the vector. That is the path where a
// teardown still walking that vector would operate on moved-from futures.
SEASTAR_THREAD_TEST_CASE(test_logstor_compaction_failing_index_update_returns_its_buffer_to_the_pool) {
    if constexpr (!std::is_same_v<utils::error_injection_type, utils::error_injection<true>>) {
        return;
    }

    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);
    auto setup_guard = std::make_optional(ls.get_compaction_manager().disable_compaction(cg).get());

    auto pk0_v0 = make_kv_mutation(schema, "pk0", "v0", api::timestamp_type(1));
    auto pk1_v0 = make_kv_mutation(schema, "pk1", "v1", api::timestamp_type(2));
    auto pk0_v1 = make_kv_mutation(schema, "pk0", "v0-new", api::timestamp_type(3));

    write_and_flush_segment(ls, cg, pk0_v0);
    write_and_flush_segment(ls, cg, pk1_v0);
    write_and_flush_segment(ls, cg, pk0_v1);

    utils::get_local_injector().enable("logstor_compaction_fail_index_update", true /* one shot */);

    setup_guard.reset();
    ls.get_compaction_manager().submit(cg);
    setup_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    // The records are readable whichever location the index kept for them.
    assert_that(*read_mutation(ls, schema, cg.logstor_index(), pk0_v1.decorated_key(), schema->full_slice()).get()).is_equal_to(pk0_v1);
    assert_that(*read_mutation(ls, schema, cg.logstor_index(), pk1_v0.decorated_key(), schema->full_slice()).get()).is_equal_to(pk1_v0);

    // The buffer of the failed compaction is back in the pool, so compaction still runs.
    setup_guard.reset();
    ls.get_compaction_manager().submit(cg);
    auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    assert_that(*read_mutation(ls, schema, cg.logstor_index(), pk0_v1.decorated_key(), schema->full_slice()).get()).is_equal_to(pk0_v1);
    assert_that(*read_mutation(ls, schema, cg.logstor_index(), pk1_v0.decorated_key(), schema->full_slice()).get()).is_equal_to(pk1_v0);
}

// Checks that the segment scan returns mixed-segment record locations that can be used to read back the expected records.
SEASTAR_THREAD_TEST_CASE(test_logstor_segment_scan_mixed_chunks_report_readable_record_locations) {
    auto schema = make_kv_schema();
    // A key well past the inline size of managed_bytes, so the variable part of the record header is exercised.
    const sstring long_pk(100, 'k');

    chunk_builder wb0(64 * 1024, segment_kind::mixed);
    chunk_builder wb1(64 * 1024, segment_kind::mixed);

    auto expected0 = make_kv_mutation(schema, "pk0", "value0", api::timestamp_type(11));
    auto expected1 = make_kv_mutation(schema, "pk1", "value1-longer", api::timestamp_type(12));
    auto expected2 = make_kv_mutation(schema, "pk2", "v2", api::timestamp_type(13));
    auto expected3 = make_kv_mutation(schema, long_pk, "value-three-is-even-longer-than-before", api::timestamp_type(14));

    wb0.append(make_writer(make_log_record(schema, "pk0", "value0", api::timestamp_type(11))));
    wb0.append(make_writer(make_log_record(schema, "pk1", "value1-longer", api::timestamp_type(12))));
    wb1.append(make_writer(make_log_record(schema, "pk2", "v2", api::timestamp_type(13))));
    wb1.append(make_writer(make_log_record(schema, long_pk, "value-three-is-even-longer-than-before", api::timestamp_type(14))));

    auto serialized0 = copy_chunk(wb0.seal(segment_sequence{23}));
    auto serialized1 = copy_chunk(wb1.seal(segment_sequence{23}));
    auto segment = concat_chunks({&serialized0, &serialized1});
    const auto segment_size = segment.size();
    const auto* segment_data = segment.get();
    auto in = seastar::util::as_input_stream(std::move(segment));

    std::vector<segment_info> seen_segment_infos;
    std::vector<record_header> seen_headers;
    std::vector<record_location> seen_locations;

    segment_scanner scanner(in, log_segment_id{3}, segment_size);
    while (auto* chunk = scanner.next_chunk().get()) {
        seen_segment_infos.push_back(chunk->info());
        for (const auto& record : chunk->records()) {
            seen_headers.push_back(record.header);
            seen_locations.push_back(record.location);
        }
    }
    in.close().get();

    temporary_buffer<char> segment_copy(segment_size);
    std::copy_n(segment_data, segment_size, segment_copy.get_write());

    BOOST_REQUIRE_EQUAL(seen_segment_infos.size(), 2u);
    for (const auto& sh : seen_segment_infos) {
        BOOST_REQUIRE(sh.kind() == segment_kind::mixed);
        BOOST_REQUIRE_EQUAL(sh.segment_seq.value, 23u);
    }

    BOOST_REQUIRE_EQUAL(seen_headers.size(), 4u);
    BOOST_REQUIRE_EQUAL(seen_headers[0].timestamp, api::timestamp_type(11));
    BOOST_REQUIRE_EQUAL(seen_headers[1].timestamp, api::timestamp_type(12));
    BOOST_REQUIRE_EQUAL(seen_headers[2].timestamp, api::timestamp_type(13));
    BOOST_REQUIRE_EQUAL(seen_headers[3].timestamp, api::timestamp_type(14));
    BOOST_REQUIRE_EQUAL(seen_headers[0].table, schema->id());
    BOOST_REQUIRE_EQUAL(seen_headers[1].table, schema->id());
    BOOST_REQUIRE_EQUAL(seen_headers[2].table, schema->id());
    BOOST_REQUIRE_EQUAL(seen_headers[3].table, schema->id());
    BOOST_REQUIRE(seen_headers[0].key.equal(*schema, expected0.decorated_key()));
    BOOST_REQUIRE(seen_headers[3].key.equal(*schema, expected3.decorated_key()));

    BOOST_REQUIRE_EQUAL(seen_locations.size(), 4u);
    assert_that(to_mutation(read_record_at_location(segment_copy, seen_locations[0]), schema, test_registry())).is_equal_to(expected0);
    assert_that(to_mutation(read_record_at_location(segment_copy, seen_locations[1]), schema, test_registry())).is_equal_to(expected1);
    assert_that(to_mutation(read_record_at_location(segment_copy, seen_locations[2]), schema, test_registry())).is_equal_to(expected2);
    assert_that(to_mutation(read_record_at_location(segment_copy, seen_locations[3]), schema, test_registry())).is_equal_to(expected3);

    auto maybe_header = read_chunk_info_from_bytes(segment_copy);
    BOOST_REQUIRE(maybe_header);
    BOOST_REQUIRE(maybe_header->kind() == segment_kind::mixed);
    BOOST_REQUIRE_EQUAL(maybe_header->segment_seq.value, 23u);
    BOOST_REQUIRE(std::holds_alternative<segment_info::mixed>(maybe_header->v));
}

// The record frames of a chunk fill the part of its body before the schema table, so a frame that
// does not fit in that part of a chunk whose CRCs match is a bug of the writer. The scan fails
// there, and does not skip the rest of the chunk, which would lose the records after the frame. The
// cases are a key_size that makes the first frame end after the end of the record frames, and a
// value_size that does the same for the second frame.
SEASTAR_THREAD_TEST_CASE(test_logstor_segment_scan_fails_on_a_record_frame_that_does_not_fit) {
    auto schema = make_kv_schema();

    chunk_builder wb(64 * 1024, segment_kind::mixed);
    wb.append(make_writer(make_log_record(schema, "pk0", "value0", api::timestamp_type(31))));
    wb.append(make_writer(make_log_record(schema, "pk1", "value1", api::timestamp_type(32))));
    wb.append(make_writer(make_log_record(schema, "pk2", "value2", api::timestamp_type(33))));
    const auto chunk = copy_chunk(wb.seal(segment_sequence{29}));
    const auto records = scan_buffer_records(chunk, log_segment_id{5});
    BOOST_REQUIRE_EQUAL(records.size(), 3u);

    // Writes `value` at `field_offset` in the frame header of the record at `location`, with
    // matching CRCs, and checks that the scan fails at that record.
    auto require_scan_fails = [&] (const record_location& location, size_t field_offset, auto value) {
        auto corrupt = slice_buffer(chunk, 0, chunk.size());
        seastar::simple_memory_output_stream out(corrupt.get_write() + location.offset + field_offset, sizeof(value));
        ser::serialize(out, value);
        reseal_chunk_crcs(corrupt);

        const auto expected = fmt::format("Cannot read the record at offset {} of segment(5), because its record frame does not fit in the record frames of the chunk",
                location.offset);
        BOOST_REQUIRE_EXCEPTION(scan_buffer_records(corrupt, log_segment_id{5}), std::runtime_error, [&] (const std::runtime_error& e) {
            return std::string_view(e.what()) == expected;
        });
    };

    // key_size is the first field of the frame header, and value_size is the third.
    require_scan_fails(records[0].location, 0, uint16_t(ondisk::max_key_size));
    require_scan_fails(records[1].location, 2 * sizeof(uint16_t), uint32_t(chunk.size()));
}

// A record frame with an unknown flag in a chunk whose CRCs match is from another release, so the
// scan fails and does not stop there as at the end of the chunk's frames. The error names the
// segment and the offset of the record, and it holds the flag error as the nested exception.
SEASTAR_THREAD_TEST_CASE(test_logstor_segment_scan_fails_on_a_record_with_an_unknown_flag) {
    auto schema = make_kv_schema();

    chunk_builder wb(64 * 1024, segment_kind::mixed);
    wb.append(make_writer(make_log_record(schema, "pk0", "value0", api::timestamp_type(31))));
    wb.append(make_writer(make_log_record(schema, "pk1", "value1", api::timestamp_type(32))));

    auto serialized = copy_chunk(wb.seal(segment_sequence{29}));
    // The first record_frame_header follows the chunk header; flags is its second field.
    seastar::simple_memory_output_stream out(serialized.get_write() + ondisk::chunk_header_size(segment_kind::mixed) + sizeof(uint16_t), sizeof(uint16_t));
    ser::serialize(out, uint16_t(~ondisk::known_record_flags));
    reseal_chunk_crcs(serialized);

    const auto names_the_record_and_the_flags = [] (const std::runtime_error& e) {
        const auto expected = fmt::format("Cannot read the record at offset {} of segment(5)", ondisk::chunk_header_size(segment_kind::mixed));
        BOOST_REQUIRE_EQUAL(std::string_view(e.what()), expected);
        try {
            std::rethrow_if_nested(e);
        } catch (const std::runtime_error& nested) {
            return std::string_view(nested.what()).contains("unknown flags");
        }
        return false;
    };
    BOOST_REQUIRE_EXCEPTION(scan_buffer_records(serialized, log_segment_id{5}), std::runtime_error, names_the_record_and_the_flags);
}

// Checks that the segment scan fails at a record whose schema version the schema table of its chunk
// does not list for the record's table.
SEASTAR_THREAD_TEST_CASE(test_logstor_segment_scan_fails_on_record_of_unlisted_schema_version) {
    auto schema = make_kv_schema();

    chunk_builder wb(64 * 1024, segment_kind::mixed);
    wb.append(make_writer(make_log_record(schema, "pk0", "value0", api::timestamp_type(41))));
    wb.append(make_writer(make_log_record(schema, "pk1", "value1", api::timestamp_type(42))));
    const auto sealed = wb.seal(segment_sequence{39});
    // The second record starts at `second_record`. Its table id follows its token and timestamp,
    // and its schema version follows the table id.
    const auto first_frame_size = ondisk::record_frame_header_size + make_writer(make_log_record(schema, "pk0", "value0", api::timestamp_type(41))).record_size();
    const auto second_record = ondisk::chunk_header_size(segment_kind::mixed) + align_up(first_frame_size, ondisk::record_alignment);
    const auto table_offset = second_record + ondisk::record_frame_header_size + 2 * sizeof(int64_t);
    const auto version_offset = table_offset + 2 * sizeof(int64_t);

    auto scan_with_flipped_byte = [&] (size_t offset) {
        auto serialized = copy_chunk(sealed);
        flip_byte(serialized, offset);
        reseal_chunk_crcs(serialized);
        const auto segment_size = serialized.size();
        auto in = seastar::util::as_input_stream(std::move(serialized));

        std::vector<api::timestamp_type> seen;
        segment_scanner scanner(in, log_segment_id{6}, segment_size);
        auto* chunk = scanner.next_chunk().get();
        BOOST_REQUIRE(chunk);
        BOOST_REQUIRE_THROW(([&] {
            for (const auto& record : chunk->records()) {
                seen.push_back(record.header.timestamp);
            }
        }()), std::runtime_error);
        in.close().get();
        return seen;
    };

    // The scan gives the first record, and fails at the second.
    const auto expected = std::vector<api::timestamp_type>{41};
    // The second record names a version that the table does not list.
    BOOST_REQUIRE(scan_with_flipped_byte(version_offset) == expected);
    // The second record names a version that the table lists, but for another table.
    BOOST_REQUIRE(scan_with_flipped_byte(table_offset) == expected);
}

// Checks that the scan fails, before it gives the chunk, if the schema table does not parse.
SEASTAR_THREAD_TEST_CASE(test_logstor_segment_scan_fails_on_corrupt_schema_table) {
    auto schema = make_kv_schema();
    auto altered = schema_builder(schema).with_column("w", int32_type).build();

    chunk_builder wb(64 * 1024, segment_kind::mixed);
    wb.append(make_writer(make_log_record(schema, "pk0", "value0", api::timestamp_type(61))));
    wb.append(make_writer(make_log_record(altered, "pk1", "value1", api::timestamp_type(62))));
    wb.append(make_writer(make_log_record(schema, "pk2", "value2", api::timestamp_type(63))));
    const auto sealed = wb.seal(segment_sequence{59});

    // The second entry, of the altered version, claims a mapping longer than what is left of the
    // table, so the table stops to parse after the first entry.
    auto truncated = copy_chunk(sealed);
    const auto ch = read_chunk_header(truncated).value();
    const auto second_entry = wb.chunk_header_size() + ch.records_size + ondisk::schema_table_header_size
            + ondisk::schema_table_entry_size(test_registry().find(schema->version())->serialized.size());
    const auto mapping_size_offset = second_entry + 4 * sizeof(int64_t);
    BOOST_REQUIRE_LT(mapping_size_offset + sizeof(uint32_t), truncated.size());
    std::fill_n(truncated.get_write() + mapping_size_offset, sizeof(uint32_t), char(0xff));
    reseal_chunk_crcs(truncated);

    auto segment = concat_chunks({&truncated});
    const auto segment_size = segment.size();
    auto in = seastar::util::as_input_stream(std::move(segment));
    segment_scanner scanner(in, log_segment_id{8}, segment_size);
    BOOST_REQUIRE_THROW(scanner.next_chunk().get(), std::runtime_error);
    in.close().get();
}

// Checks that the registry rejects an entry that a scan gives from the schema table of a chunk: a
// column mapping that does not parse, or a version that the registry has under another table.
SEASTAR_THREAD_TEST_CASE(test_logstor_registry_rejects_scanned_schema_table_entry) {
    auto schema = make_kv_schema();

    chunk_builder wb0(64 * 1024, segment_kind::mixed);
    chunk_builder wb1(64 * 1024, segment_kind::mixed);
    wb0.append(make_writer(make_log_record(schema, "pk0", "value0", api::timestamp_type(51))));
    wb0.append(make_writer(make_log_record(schema, "pk1", "value1", api::timestamp_type(52))));
    wb1.append(make_writer(make_log_record(schema, "pk2", "value2", api::timestamp_type(53))));

    auto serialized0 = copy_chunk(wb0.seal(segment_sequence{49}));
    auto serialized1 = copy_chunk(wb1.seal(segment_sequence{49}));

    // mapping_offset is the offset of the size at the head of the mapping of the chunk's one schema
    // table entry. The framing of the table is left alone, so only the deserializer sees that the
    // mapping is cut short.
    const auto ch0 = read_chunk_header(serialized0).value();
    const auto mapping_offset = wb0.chunk_header_size() + ch0.records_size
            + ondisk::schema_table_header_size + ondisk::schema_table_entry_fixed_size;
    BOOST_REQUIRE_LT(mapping_offset + sizeof(uint32_t), serialized0.size());
    std::fill_n(serialized0.get_write() + mapping_offset, sizeof(uint32_t), char(0xff));
    // The body CRC covers the table, and would reject the chunk before the table is parsed.
    reseal_chunk_crcs(serialized0);

    auto scan = [&] (std::initializer_list<const temporary_buffer<char>*> chunks, column_mapping_registry& registry, std::string_view error) {
        auto segment = concat_chunks(chunks);
        const auto segment_size = segment.size();
        auto in = seastar::util::as_input_stream(std::move(segment));
        segment_scanner scanner(in, log_segment_id{7}, segment_size);
        auto* chunk = scanner.next_chunk().get();
        BOOST_REQUIRE(chunk);
        BOOST_REQUIRE_EQUAL(chunk->schema_table().size(), 1u);
        // A segment scan in the segment manager adds the entries to the registry in the same way.
        const auto& e = chunk->schema_table().front();
        BOOST_REQUIRE_EXCEPTION(registry.add(e.table, e.schema_version, e.mapping), std::runtime_error, [error] (const std::runtime_error& ex) {
            return std::string_view(ex.what()).contains(error);
        });
        in.close().get();
    };

    column_mapping_registry recovered;
    scan({&serialized0, &serialized1}, recovered, "does not parse");
    BOOST_REQUIRE_EQUAL(recovered.size(), 0u);

    column_mapping_registry other_table;
    other_table.add(table_id::create_random_id(), schema->version(), test_registry().find(schema->version())->serialized);
    scan({&serialized1}, other_table, "is registered for table");
}

// Checks that the body CRC covers the schema table: a chunk whose table is corrupt gives its segment
// info, no table entries and no records, and the scan continues at the next chunk.
SEASTAR_THREAD_TEST_CASE(test_logstor_segment_scan_rejects_chunk_with_corrupt_schema_table) {
    auto schema = make_kv_schema();

    chunk_builder wb0(64 * 1024, segment_kind::mixed);
    chunk_builder wb1(64 * 1024, segment_kind::mixed);
    wb0.append(make_writer(make_log_record(schema, "pk0", "value0", api::timestamp_type(61))));
    wb0.append(make_writer(make_log_record(schema, "pk1", "value1", api::timestamp_type(62))));
    wb1.append(make_writer(make_log_record(schema, "pk2", "value2", api::timestamp_type(63))));

    auto serialized0 = copy_chunk(wb0.seal(segment_sequence{59}));
    auto serialized1 = copy_chunk(wb1.seal(segment_sequence{59}));

    // The flipped byte is a byte of the schema version of the table's one entry. The table still
    // parses, and lists a version that no record of the chunk has.
    const auto ch0 = read_chunk_header(serialized0).value();
    BOOST_REQUIRE_GT(ch0.schema_table_size, 0u);
    flip_byte(serialized0, wb0.chunk_header_size() + ch0.records_size + ondisk::schema_table_header_size + 2 * sizeof(int64_t));

    auto segment = concat_chunks({&serialized0, &serialized1});
    const auto segment_size = segment.size();
    auto in = seastar::util::as_input_stream(std::move(segment));

    size_t segment_infos = 0;
    std::vector<api::timestamp_type> seen;
    size_t schema_mappings = 0;
    segment_scanner scanner(in, log_segment_id{8}, segment_size);
    while (auto* chunk = scanner.next_chunk().get()) {
        ++segment_infos;
        schema_mappings += chunk->schema_table().size();
        for (const auto& record : chunk->records()) {
            seen.push_back(record.header.timestamp);
        }
    }
    in.close().get();

    // Only the second chunk gives its table entry and its record.
    BOOST_REQUIRE_EQUAL(segment_infos, 2u);
    BOOST_REQUIRE(seen == std::vector<api::timestamp_type>{api::timestamp_type(63)});
    BOOST_REQUIRE_EQUAL(schema_mappings, 1u);
}

// Checks that the segment scan reads all records from the chunk of a full segment with varying serialized sizes.
SEASTAR_THREAD_TEST_CASE(test_logstor_segment_scan_reads_full_chunk_records_with_varying_lengths) {
    auto schema = make_kv_schema();

    chunk_builder wb(64 * 1024, segment_kind::full);
    auto expected0 = make_kv_mutation(schema, "pk-full-0", "x", api::timestamp_type(31));
    auto expected1 = make_kv_mutation(schema, "pk-full-1-with-longer-key", "medium-value", api::timestamp_type(32));
    auto expected2 = make_kv_mutation(schema, "pk-full-2", "value-with-a-significantly-longer-payload-to-exercise-varying-record-sizes", api::timestamp_type(33));
    wb.append(make_writer(make_log_record(schema, "pk-full-0", "x", api::timestamp_type(31))));
    wb.append(make_writer(make_log_record(schema, "pk-full-1-with-longer-key", "medium-value", api::timestamp_type(32))));
    wb.append(make_writer(make_log_record(schema, "pk-full-2", "value-with-a-significantly-longer-payload-to-exercise-varying-record-sizes", api::timestamp_type(33))));
    const auto sealed = wb.seal(segment_sequence{41}, schema->id());

    auto serialized = copy_chunk(sealed);
    auto maybe_header = read_chunk_info_from_bytes(serialized);
    auto in = seastar::util::as_input_stream(std::move(serialized));

    std::vector<segment_info> seen_segment_infos;
    std::vector<log_record> seen_records;

    segment_scanner scanner(in, log_segment_id{7}, sealed.size());
    while (auto* chunk = scanner.next_chunk().get()) {
        seen_segment_infos.push_back(chunk->info());
        for (const auto& record : chunk->records()) {
            seen_records.push_back(record.to_log_record());
        }
    }
    in.close().get();

    BOOST_REQUIRE_EQUAL(seen_segment_infos.size(), 1u);
    BOOST_REQUIRE(seen_segment_infos.front().kind() == segment_kind::full);
    BOOST_REQUIRE_EQUAL(seen_segment_infos.front().segment_seq.value, 41u);
    BOOST_REQUIRE(std::holds_alternative<segment_info::full>(seen_segment_infos.front().v));
    BOOST_REQUIRE_EQUAL(seen_records.size(), 3u);
    BOOST_REQUIRE_EQUAL(seen_records[0].header.table, schema->id());
    BOOST_REQUIRE_EQUAL(seen_records[1].header.table, schema->id());
    BOOST_REQUIRE_EQUAL(seen_records[2].header.table, schema->id());
    BOOST_REQUIRE_EQUAL(seen_records[0].header.timestamp, api::timestamp_type(31));
    BOOST_REQUIRE_EQUAL(seen_records[1].header.timestamp, api::timestamp_type(32));
    BOOST_REQUIRE_EQUAL(seen_records[2].header.timestamp, api::timestamp_type(33));
    assert_that(to_mutation(seen_records[0], schema, test_registry())).is_equal_to(expected0);
    assert_that(to_mutation(seen_records[1], schema, test_registry())).is_equal_to(expected1);
    assert_that(to_mutation(seen_records[2], schema, test_registry())).is_equal_to(expected2);

    BOOST_REQUIRE(maybe_header);
    BOOST_REQUIRE(maybe_header->kind() == segment_kind::full);
    BOOST_REQUIRE_EQUAL(maybe_header->segment_seq.value, 41u);
    BOOST_REQUIRE(std::holds_alternative<segment_info::full>(maybe_header->v));
    auto& full = std::get<segment_info::full>(maybe_header->v);
    auto expected_first_token = std::min({
        seen_records[0].header.key.token(),
        seen_records[1].header.key.token(),
        seen_records[2].header.key.token(),
    });
    auto expected_last_token = std::max({
        seen_records[0].header.key.token(),
        seen_records[1].header.key.token(),
        seen_records[2].header.key.token(),
    });
    BOOST_REQUIRE_EQUAL(full.table, schema->id());
    BOOST_REQUIRE_EQUAL(full.first_token, expected_first_token);
    BOOST_REQUIRE_EQUAL(full.last_token, expected_last_token);
}

// Checks that the segment scan stops before a later mixed chunk whose sequence number is lower.
SEASTAR_THREAD_TEST_CASE(test_logstor_segment_scan_stops_on_mixed_chunk_lower_sequence_number) {
    auto schema = make_kv_schema();

    chunk_builder wb0(64 * 1024, segment_kind::mixed);
    chunk_builder wb1(64 * 1024, segment_kind::mixed);

    auto expected0 = make_kv_mutation(schema, "pk0", "value0", api::timestamp_type(51));
    auto expected1 = make_kv_mutation(schema, "pk1", "value1", api::timestamp_type(52));
    wb0.append(make_writer(make_log_record(schema, "pk0", "value0", api::timestamp_type(51))));
    wb0.append(make_writer(make_log_record(schema, "pk1", "value1", api::timestamp_type(52))));
    wb1.append(make_writer(make_log_record(schema, "pk2", "value2", api::timestamp_type(53))));
    wb1.append(make_writer(make_log_record(schema, "pk3", "value3", api::timestamp_type(54))));

    auto serialized0 = copy_chunk(wb0.seal(segment_sequence{61}));
    auto serialized1 = copy_chunk(wb1.seal(segment_sequence{60}));
    auto segment = concat_chunks({&serialized0, &serialized1});
    const auto segment_size = segment.size();
    auto in = seastar::util::as_input_stream(std::move(segment));

    std::vector<segment_info> seen_segment_infos;
    std::vector<record_header> seen_headers;
    std::vector<log_record> seen_records;

    segment_scanner scanner(in, log_segment_id{5}, segment_size);
    while (auto* chunk = scanner.next_chunk().get()) {
        seen_segment_infos.push_back(chunk->info());
        for (const auto& record : chunk->records()) {
            seen_headers.push_back(record.header);
            seen_records.push_back(record.to_log_record());
        }
    }
    in.close().get();

    BOOST_REQUIRE_EQUAL(seen_segment_infos.size(), 1u);
    BOOST_REQUIRE(seen_segment_infos.front().kind() == segment_kind::mixed);
    BOOST_REQUIRE_EQUAL(seen_segment_infos.front().segment_seq.value, 61u);

    BOOST_REQUIRE_EQUAL(seen_headers.size(), 2u);
    BOOST_REQUIRE_EQUAL(seen_headers[0].timestamp, api::timestamp_type(51));
    BOOST_REQUIRE_EQUAL(seen_headers[1].timestamp, api::timestamp_type(52));

    BOOST_REQUIRE_EQUAL(seen_records.size(), 2u);
    assert_that(to_mutation(seen_records[0], schema, test_registry())).is_equal_to(expected0);
    assert_that(to_mutation(seen_records[1], schema, test_registry())).is_equal_to(expected1);
}

// Checks that the scan of a full segment stops at a chunk of an earlier use of the segment, and
// that the scan reads all the chunks of the same use.
SEASTAR_THREAD_TEST_CASE(test_logstor_segment_scan_stops_on_full_segment_lower_sequence_number) {
    auto schema = make_kv_schema();

    auto make_chunk = [&] (segment_kind kind, api::timestamp_type ts, segment_sequence seq) {
        chunk_builder wb(64 * 1024, kind);
        wb.append(make_writer(make_log_record(schema, sstring(fmt::format("pk{}", ts)), "value", ts)));
        return copy_chunk(kind == segment_kind::full ? wb.seal(seq, schema->id()) : wb.seal(seq));
    };

    struct scan_result {
        std::vector<segment_sequence> segment_seqs;
        std::vector<api::timestamp_type> timestamps;
    };
    auto scan = [] (std::initializer_list<const temporary_buffer<char>*> chunks) {
        scan_result result;
        auto segment = concat_chunks(chunks);
        const auto segment_size = segment.size();
        auto in = seastar::util::as_input_stream(std::move(segment));
        segment_scanner scanner(in, log_segment_id{11}, segment_size);
        while (auto* chunk = scanner.next_chunk().get()) {
            result.segment_seqs.push_back(chunk->info().segment_seq);
            for (const auto& record : chunk->records()) {
                result.timestamps.push_back(record.header.timestamp);
            }
        }
        in.close().get();
        return result;
    };

    const auto seq = segment_sequence{71};
    const auto earlier_seq = segment_sequence{70};
    const auto full0 = make_chunk(segment_kind::full, api::timestamp_type(1), seq);
    const auto full1 = make_chunk(segment_kind::full, api::timestamp_type(2), seq);
    const auto earlier_full = make_chunk(segment_kind::full, api::timestamp_type(3), earlier_seq);
    const auto earlier_mixed = make_chunk(segment_kind::mixed, api::timestamp_type(4), earlier_seq);

    // A full chunk or a mixed chunk of an earlier use of the segment ends the scan.
    for (const auto* earlier : {&earlier_full, &earlier_mixed}) {
        auto result = scan({&full0, earlier});
        BOOST_REQUIRE(result.segment_seqs == std::vector<segment_sequence>{seq});
        BOOST_REQUIRE(result.timestamps == std::vector<api::timestamp_type>{api::timestamp_type(1)});
    }

    auto result = scan({&full0, &full1, &earlier_mixed});
    BOOST_REQUIRE(result.segment_seqs == std::vector<segment_sequence>(2, seq));
    BOOST_REQUIRE(result.timestamps == (std::vector<api::timestamp_type>{api::timestamp_type(1), api::timestamp_type(2)}));
}

// Checks that the segment scan stops after a later mixed chunk with a corrupted header crc.
SEASTAR_THREAD_TEST_CASE(test_logstor_segment_scan_stops_on_corrupted_later_mixed_chunk_header) {
    auto schema = make_kv_schema();

    chunk_builder wb0(64 * 1024, segment_kind::mixed);
    chunk_builder wb1(64 * 1024, segment_kind::mixed);

    auto expected0 = make_kv_mutation(schema, "pk0", "value0", api::timestamp_type(91));
    auto expected1 = make_kv_mutation(schema, "pk1", "value1", api::timestamp_type(92));

    wb0.append(make_writer(make_log_record(schema, "pk0", "value0", api::timestamp_type(91))));
    wb0.append(make_writer(make_log_record(schema, "pk1", "value1", api::timestamp_type(92))));
    wb1.append(make_writer(make_log_record(schema, "pk2", "value2", api::timestamp_type(93))));
    wb1.append(make_writer(make_log_record(schema, "pk3", "value3", api::timestamp_type(94))));

    auto serialized0 = copy_chunk(wb0.seal(segment_sequence{101}));
    auto serialized1 = copy_chunk(wb1.seal(segment_sequence{101}));
    // Flip a byte of crc, which is the last field of the header of a mixed segment.
    flip_byte(serialized1, ondisk::chunk_header_size(segment_kind::mixed) - sizeof(uint32_t));

    auto segment = concat_chunks({&serialized0, &serialized1});
    const auto segment_size = segment.size();
    auto in = seastar::util::as_input_stream(std::move(segment));

    std::vector<segment_info> seen_segment_infos;
    std::vector<record_header> seen_headers;
    std::vector<log_record> seen_records;

    segment_scanner scanner(in, log_segment_id{6}, segment_size);
    while (auto* chunk = scanner.next_chunk().get()) {
        seen_segment_infos.push_back(chunk->info());
        for (const auto& record : chunk->records()) {
            seen_headers.push_back(record.header);
            seen_records.push_back(record.to_log_record());
        }
    }
    in.close().get();

    BOOST_REQUIRE_EQUAL(seen_segment_infos.size(), 1u);
    BOOST_REQUIRE_EQUAL(seen_headers.size(), 2u);
    BOOST_REQUIRE_EQUAL(seen_records.size(), 2u);
    BOOST_REQUIRE_EQUAL(seen_headers[0].timestamp, api::timestamp_type(91));
    BOOST_REQUIRE_EQUAL(seen_headers[1].timestamp, api::timestamp_type(92));
    assert_that(to_mutation(seen_records[0], schema, test_registry())).is_equal_to(expected0);
    assert_that(to_mutation(seen_records[1], schema, test_registry())).is_equal_to(expected1);
}

// Requires that read_chunk_header() and the segment scan both fail with an error that contains
// `expected` on a segment whose chunk header has `change` applied, because the chunk is from another
// release and recovery must not free the segment as empty.
void require_segment_read_fails(std::function<void(ondisk::chunk_header_common&)> change, const sstring& expected) {
    auto schema = make_kv_schema();

    chunk_builder wb(64 * 1024, segment_kind::mixed);
    wb.append(make_writer(make_log_record(schema, "pk0", "value0", api::timestamp_type(71))));

    auto serialized = copy_chunk(wb.seal(segment_sequence{81}));
    rewrite_chunk_header(serialized, std::move(change));

    const auto contains_expected = exception_predicate::message_contains(expected);
    BOOST_REQUIRE_EXCEPTION(read_chunk_info_from_bytes(serialized), std::runtime_error, contains_expected);
    BOOST_REQUIRE_EXCEPTION(scan_buffer_records(serialized, log_segment_id{7}), std::runtime_error, contains_expected);
}

SEASTAR_THREAD_TEST_CASE(test_logstor_segment_scan_fails_on_a_chunk_of_another_format_version) {
    require_segment_read_fails([] (ondisk::chunk_header_common& ch) { ch.version = ondisk::min_read_version - 1; }, "has format version");
    require_segment_read_fails([] (ondisk::chunk_header_common& ch) { ch.version = ondisk::current_version + 1; }, "has format version");
}

SEASTAR_THREAD_TEST_CASE(test_logstor_segment_scan_fails_on_a_chunk_with_an_unknown_flag) {
    require_segment_read_fails([] (ondisk::chunk_header_common& ch) { ch.flags = ~ondisk::known_chunk_flags; }, "has flags");
}

// A flag that a bit flip set fails the CRC check, so the scan ends as it does for other corruption,
// and does not fail as it does for a flag from another release.
SEASTAR_THREAD_TEST_CASE(test_logstor_segment_scan_stops_on_a_corrupt_flag) {
    auto schema = make_kv_schema();

    chunk_builder wb(64 * 1024, segment_kind::mixed);
    wb.append(make_writer(make_log_record(schema, "pk0", "value0", api::timestamp_type(71))));

    auto serialized = copy_chunk(wb.seal(segment_sequence{81}));
    // flags is the 16-bit field at offset 6 of the chunk header.
    flip_byte(serialized, 6);

    BOOST_REQUIRE(!read_chunk_info_from_bytes(serialized));
    BOOST_REQUIRE(scan_buffer_records(serialized, log_segment_id{7}).empty());
}

// After its first chunk, a reused segment still holds the chunks of an earlier use of the segment,
// and those chunks can have a format version or flags that this code does not read. The scan checks
// segment_seq before the version and the flags, so it ends at such a chunk and does not fail.
SEASTAR_THREAD_TEST_CASE(test_logstor_segment_scan_stops_on_a_stale_chunk_of_another_format_version) {
    auto schema = make_kv_schema();

    chunk_builder wb0(64 * 1024, segment_kind::mixed);
    chunk_builder wb1(64 * 1024, segment_kind::mixed);

    auto expected0 = make_kv_mutation(schema, "pk0", "value0", api::timestamp_type(71));
    wb0.append(make_writer(make_log_record(schema, "pk0", "value0", api::timestamp_type(71))));
    wb1.append(make_writer(make_log_record(schema, "pk1", "value1", api::timestamp_type(72))));

    auto serialized0 = copy_chunk(wb0.seal(segment_sequence{81}));
    auto serialized1 = copy_chunk(wb1.seal(segment_sequence{80}));
    rewrite_chunk_header(serialized1, [] (ondisk::chunk_header_common& ch) {
        ch.version = ondisk::current_version + 1;
        ch.flags = ~ondisk::known_chunk_flags;
    });

    auto segment = concat_chunks({&serialized0, &serialized1});
    const auto segment_size = segment.size();
    auto in = seastar::util::as_input_stream(std::move(segment));

    std::vector<segment_info> seen_segment_infos;
    std::vector<log_record> seen_records;

    segment_scanner scanner(in, log_segment_id{8}, segment_size);
    while (auto* chunk = scanner.next_chunk().get()) {
        seen_segment_infos.push_back(chunk->info());
        for (const auto& record : chunk->records()) {
            seen_records.push_back(record.to_log_record());
        }
    }
    in.close().get();

    BOOST_REQUIRE_EQUAL(seen_segment_infos.size(), 1u);
    BOOST_REQUIRE_EQUAL(seen_segment_infos.front().segment_seq.value, 81u);
    BOOST_REQUIRE_EQUAL(seen_records.size(), 1u);
    assert_that(to_mutation(seen_records[0], schema, test_registry())).is_equal_to(expected0);
}

// Checks that the chunk header's CRC covers the full part of the header: a full segment whose
// header is corrupt there has no segment info and gives no records.
SEASTAR_THREAD_TEST_CASE(test_logstor_segment_scan_rejects_corrupt_full_chunk_header) {
    auto schema = make_kv_schema();

    chunk_builder wb(64 * 1024, segment_kind::full);
    wb.append(make_writer(make_log_record(schema, "pk0", "value0", api::timestamp_type(111))));

    auto serialized = copy_chunk(wb.seal(segment_sequence{121}, schema->id()));
    BOOST_REQUIRE(read_chunk_info_from_bytes(serialized));
    // Flip the last byte of the header of a full segment, which is a reserved byte that the CRC
    // also covers.
    flip_byte(serialized, ondisk::chunk_header_size(segment_kind::full) - 1);

    BOOST_REQUIRE(!read_chunk_info_from_bytes(serialized));

    const auto segment_size = serialized.size();
    auto in = seastar::util::as_input_stream(std::move(serialized));
    size_t seen_segment_infos = 0;
    size_t seen_headers = 0;

    segment_scanner scanner(in, log_segment_id{13}, segment_size);
    while (auto* chunk = scanner.next_chunk().get()) {
        ++seen_segment_infos;
        seen_headers += std::ranges::distance(chunk->records());
    }
    in.close().get();

    BOOST_REQUIRE_EQUAL(seen_segment_infos, 0u);
    BOOST_REQUIRE_EQUAL(seen_headers, 0u);
}

// A crash while a chunk is being written over a reused segment can leave the header on disk and
// only part of the body, with the previous incarnation's bytes in the rest. Where the old and the
// new records' boundaries line up - here, as they do under a uniform record size - the old records
// parse cleanly under the new header, so the scan has to check the chunk's body CRC before it
// delivers anything of the chunk. It still reports the segment info of the chunk, as recovery
// takes the highest segment_seq on disk from it.
SEASTAR_THREAD_TEST_CASE(test_logstor_segment_scan_rejects_torn_chunk) {
    auto schema = make_kv_schema();
    test_registry().add(*schema);
    constexpr size_t record_size = 1024;
    constexpr size_t record_count = 4;

    auto make_chunk = [&] (const char* key_prefix, api::timestamp_type first_ts, segment_sequence seq) {
        chunk_builder wb(64 * 1024, segment_kind::mixed);
        for (size_t i = 0; i < record_count; ++i) {
            auto m = make_kv_mutation_of_record_size(schema, fmt::format("{}{}", key_prefix, i), record_size);
            wb.append(make_writer(log_record {
                .header = {
                    .key = m.decorated_key(),
                    .timestamp = api::timestamp_type(first_ts + i),
                    .table = schema->id(),
                    .schema_version = schema->version(),
                },
                .value = encode_record_value(m),
            }));
        }
        return copy_chunk(wb.seal(seq));
    };
    auto old_incarnation = make_chunk("old", api::timestamp_type(1), segment_sequence{10});
    auto new_incarnation = make_chunk("new", api::timestamp_type(11), segment_sequence{11});
    BOOST_REQUIRE_EQUAL(old_incarnation.size(), new_incarnation.size());

    // The header and the first two record frames of the new incarnation made it to disk, the rest
    // is still the old one's.
    const size_t torn_at = ondisk::chunk_header_size(segment_kind::mixed) + 2 * align_up(ondisk::record_frame_header_size + record_size, ondisk::record_alignment);
    auto torn = slice_buffer(new_incarnation, 0, new_incarnation.size());
    std::copy_n(old_incarnation.get() + torn_at, old_incarnation.size() - torn_at, torn.get_write() + torn_at);

    struct scan_result {
        std::vector<segment_sequence> segment_seqs;
        std::vector<bool> body_valid;
        std::vector<api::timestamp_type> timestamps;
    };
    auto scan = [] (const temporary_buffer<char>& buf) {
        scan_result result;
        auto in = seastar::util::as_input_stream(slice_buffer(buf, 0, buf.size()));
        segment_scanner scanner(in, log_segment_id{8}, buf.size());
        while (auto* chunk = scanner.next_chunk().get()) {
            result.segment_seqs.push_back(chunk->info().segment_seq);
            result.body_valid.push_back(chunk->body_valid());
            for (const auto& record : chunk->records()) {
                result.timestamps.push_back(record.header.timestamp);
            }
        }
        in.close().get();
        return result;
    };

    const auto torn_result = scan(torn);
    BOOST_REQUIRE(torn_result.segment_seqs == std::vector<segment_sequence>{segment_sequence{11}});
    BOOST_REQUIRE(torn_result.body_valid == std::vector<bool>{false});
    BOOST_REQUIRE(torn_result.timestamps.empty());

    // The same bytes with the CRCs matching them, which is what a scan that did not check the body
    // would see: the old incarnation's records come back under the new sequence.
    reseal_chunk_crcs(torn);
    const auto resealed_result = scan(torn);
    const auto expected = std::vector<api::timestamp_type>{
        api::timestamp_type(11), api::timestamp_type(12), api::timestamp_type(3), api::timestamp_type(4),
    };
    BOOST_REQUIRE(resealed_result.timestamps == expected);
}

// A segment has one chunk write in flight at a time, so a crash tears only its last chunk. Checks
// that the scan skips a chunk whose body fails its CRC and continues at the next chunk. A chunk of
// an earlier generation after the failed chunk ends the scan.
SEASTAR_THREAD_TEST_CASE(test_logstor_segment_scan_skips_chunk_with_failed_body) {
    auto schema = make_kv_schema();

    auto make_chunk = [&] (api::timestamp_type ts, segment_sequence seq) {
        chunk_builder wb(64 * 1024, segment_kind::mixed);
        wb.append(make_writer(make_log_record(schema, sstring(fmt::format("pk{}", ts)), "value", ts)));
        return copy_chunk(wb.seal(seq));
    };
    auto make_failed_chunk = [&] (api::timestamp_type ts, segment_sequence seq) {
        auto chunk = make_chunk(ts, seq);
        // The first byte of the body. The header stays valid.
        flip_byte(chunk, ondisk::chunk_header_size(segment_kind::mixed));
        return chunk;
    };

    struct scan_result {
        std::vector<segment_sequence> segment_seqs;
        std::vector<bool> body_valid;
        std::vector<api::timestamp_type> timestamps;
    };
    auto scan = [] (std::initializer_list<const temporary_buffer<char>*> chunks) {
        scan_result result;
        auto segment = concat_chunks(chunks);
        const auto segment_size = segment.size();
        auto in = seastar::util::as_input_stream(std::move(segment));
        segment_scanner scanner(in, log_segment_id{9}, segment_size);
        while (auto* chunk = scanner.next_chunk().get()) {
            result.segment_seqs.push_back(chunk->info().segment_seq);
            result.body_valid.push_back(chunk->body_valid());
            for (const auto& record : chunk->records()) {
                result.timestamps.push_back(record.header.timestamp);
            }
        }
        in.close().get();
        return result;
    };

    const auto seq = segment_sequence{141};
    const auto chunk0 = make_chunk(api::timestamp_type(1), seq);
    const auto failed_chunk1 = make_failed_chunk(api::timestamp_type(2), seq);
    const auto chunk2 = make_chunk(api::timestamp_type(3), seq);

    // A corrupt chunk in the middle of the segment. The records of the chunks around it are kept.
    auto result = scan({&chunk0, &failed_chunk1, &chunk2});
    BOOST_REQUIRE(result.segment_seqs == std::vector<segment_sequence>(3, seq));
    BOOST_REQUIRE(result.body_valid == (std::vector<bool>{true, false, true}));
    BOOST_REQUIRE(result.timestamps == (std::vector<api::timestamp_type>{api::timestamp_type(1), api::timestamp_type(3)}));

    // A failed last chunk.
    result = scan({&chunk0, &failed_chunk1});
    BOOST_REQUIRE(result.segment_seqs == std::vector<segment_sequence>(2, seq));
    BOOST_REQUIRE(result.timestamps == std::vector<api::timestamp_type>{api::timestamp_type(1)});

    // A failed chunk with a chunk of an earlier generation after it ends the scan there.
    const auto earlier_chunk2 = make_chunk(api::timestamp_type(3), segment_sequence{140});
    result = scan({&chunk0, &failed_chunk1, &earlier_chunk2});
    BOOST_REQUIRE(result.segment_seqs == std::vector<segment_sequence>(2, seq));
    BOOST_REQUIRE(result.timestamps == std::vector<api::timestamp_type>{api::timestamp_type(1)});
}

// A chunk whose header is on disk and whose body is cut short still gives its segment info, and
// the scan ends after it.
SEASTAR_THREAD_TEST_CASE(test_logstor_segment_scan_gives_info_of_chunk_with_cut_short_body) {
    auto schema = make_kv_schema();

    auto make_chunk = [&] (api::timestamp_type ts) {
        chunk_builder wb(64 * 1024, segment_kind::mixed);
        wb.append(make_writer(make_log_record(schema, "pk", "value", ts)));
        return copy_chunk(wb.seal(segment_sequence{151}));
    };
    const auto chunk0 = make_chunk(api::timestamp_type(1));
    const auto chunk1 = make_chunk(api::timestamp_type(2));
    const auto cut_chunk1 = slice_buffer(chunk1, 0, ondisk::chunk_header_size(segment_kind::mixed) + ondisk::record_frame_header_size);

    // The segment is `extra_segment_size` bytes longer than the stream.
    auto check = [&] (size_t extra_segment_size) {
        auto segment = concat_chunks({&chunk0, &cut_chunk1});
        const auto segment_size = segment.size() + extra_segment_size;
        auto in = seastar::util::as_input_stream(std::move(segment));

        std::vector<segment_sequence> segment_seqs;
        std::vector<bool> body_valid;
        std::vector<api::timestamp_type> timestamps;
        segment_scanner scanner(in, log_segment_id{10}, segment_size);
        while (auto* chunk = scanner.next_chunk().get()) {
            segment_seqs.push_back(chunk->info().segment_seq);
            body_valid.push_back(chunk->body_valid());
            for (const auto& record : chunk->records()) {
                timestamps.push_back(record.header.timestamp);
            }
        }
        BOOST_REQUIRE(scanner.next_chunk().get() == nullptr);
        in.close().get();

        BOOST_REQUIRE(segment_seqs == std::vector<segment_sequence>(2, segment_sequence{151}));
        BOOST_REQUIRE(body_valid == (std::vector<bool>{true, false}));
        BOOST_REQUIRE(timestamps == std::vector<api::timestamp_type>{api::timestamp_type(1)});
    };

    // The header gives a body past the end of the segment.
    check(0);
    // The stream ends before the body does.
    check(ondisk::block_alignment);
}

// A later release can use the reserved bytes of the chunk header for a field that this code does
// not read. Checks that this code reads such a chunk.
SEASTAR_THREAD_TEST_CASE(test_logstor_chunk_with_reserved_bytes_set) {
    auto schema = make_kv_schema();

    chunk_builder wb(64 * 1024, segment_kind::full);
    wb.append(make_writer(make_log_record(schema, "pk0", "value0", api::timestamp_type(141))));

    auto serialized = copy_chunk(wb.seal(segment_sequence{151}, schema->id()));
    // The reserved bytes of chunk_header_full_part are the last bytes of the header.
    constexpr size_t reserved_size = std::tuple_size_v<decltype(ondisk::chunk_header_full_part::reserved)>;
    const auto full_part_reserved = std::span(serialized.get_write() + ondisk::chunk_header_size(segment_kind::full) - reserved_size, reserved_size);
    std::iota(full_part_reserved.begin(), full_part_reserved.end(), char(0x70));
    rewrite_chunk_header(serialized, [] (ondisk::chunk_header_common& common) {
        std::iota(common.reserved.begin(), common.reserved.end(), char(0x40));
    });

    BOOST_REQUIRE(read_chunk_info_from_bytes(serialized));
    BOOST_REQUIRE_EQUAL(scan_buffer_records(serialized, log_segment_id{15}).size(), 1u);
}

// A device error reported by the file layer on a segment write must fire the logstor disk error
// signal, on top of failing the write. The signal is what makes the node isolate itself instead of
// staying in the ring with a store it can no longer write to.
SEASTAR_THREAD_TEST_CASE(test_logstor_segment_write_io_error_signals_disk_error) {
    if constexpr (!std::is_same_v<utils::error_injection_type, utils::error_injection<true>>) {
        return;
    }

    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    unsigned signalled = 0;
    boost::signals2::scoped_connection conn = logstor_error.connect([&signalled] { ++signalled; });

    utils::get_local_injector().enable("logstor_segment_write_io_error", true /* one shot */);
    auto m = make_kv_mutation(schema, "pk0", "io-error-value");
    BOOST_REQUIRE_THROW(ls.write(m, cg.target(), db::no_timeout).get(), storage_io_error);
    BOOST_REQUIRE_EQUAL(signalled, 1u);

    // Only the segment of the failed write failed, so a write to a new segment still succeeds and
    // does not signal again.
    write_and_flush_segment(ls, cg, make_kv_mutation(schema, "pk1", "value-after-io-error"));
    BOOST_REQUIRE_EQUAL(signalled, 1u);
}

// Checks that a group can end right after a write to it. The write returns before the separator
// gets the record of the write, so the group waits for the separator, and the separator does not
// use a destroyed group.
SEASTAR_THREAD_TEST_CASE(test_logstor_group_ends_right_after_a_write) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    {
        test_logstor_group cg(schema, ls);
        ls.write(make_kv_mutation(schema, "pk0", "v0"), cg.target(), db::no_timeout).get();
    }
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("separator_task_failures"), 0);
}

SEASTAR_THREAD_TEST_CASE(test_logstor_write_and_separator_flush) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    auto expected = make_kv_mutation(schema, "pk0", "separator-value");
    auto key = expected.decorated_key();

    ls.write(expected, cg.target(), db::no_timeout).get();
    ls.flush_to_separator().get();

    BOOST_REQUIRE(cg.separator_has_data());
    BOOST_REQUIRE_EQUAL(cg.separator_held_segment_count(), 1u);
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 0u);

    auto entry_before_flush = lookup_location(cg.logstor_index(), make_index_key(*schema, key), *schema);
    BOOST_REQUIRE(entry_before_flush);

    cg.flush_separator().get();

    BOOST_REQUIRE(!cg.separator_has_data());
    // The flush released everything the buffer was holding, which is also what gives it back to the
    // pool: a group with nothing to separate holds no buffer.
    BOOST_REQUIRE_EQUAL(cg.separator_held_segment_count(), 0u);
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 1u);
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("kept_segments"), 0);

    const auto ids = segment_ids(ls, cg);
    BOOST_REQUIRE_EQUAL(ids.size(), 1u);

    auto entry_after_flush = lookup_location(cg.logstor_index(), make_index_key(*schema, key), *schema);
    BOOST_REQUIRE(entry_after_flush);
    BOOST_REQUIRE(entry_after_flush->segment != entry_before_flush->segment);
    BOOST_REQUIRE_EQUAL(entry_after_flush->segment.value, ids.begin()->value);

    auto actual = read_mutation(ls, schema, cg.logstor_index(), key, schema->full_slice()).get();
    BOOST_REQUIRE(actual);
    assert_that(*actual).is_equal_to(expected);
}

// A started store of the default test geometry with one group, whose space level the test changes
// through `level`.
class space_level_test_store {
public:
    schema_ptr schema;
    tmpdir dir;
    shared_logstor_cache cache;
    utils::updateable_value_source<double> level;
    test_table_catalog no_tables;
    logstor ls;
    std::optional<test_logstor_group> cg;
    // The value of each record, so that all records have the same frame size.
    sstring value = sstring(3900, 'v');
    int next_key = 0;

    // `table_schema` must have the columns of make_kv_schema().
    explicit space_level_test_store(double initial_level, logstor_params params = {}, schema_ptr table_schema = make_kv_schema())
        : schema(std::move(table_schema))
        , level(initial_level)
        , ls(make_test_logstor_config(dir.path(), with_level(std::move(params), level)), cache.shared_tracker, no_tables) {
        ls.do_recovery().get();
        ls.start().get();
        cg.emplace(schema, ls);
    }

    // Moves the records of the group to its own segments before it destroys the group, as the stop
    // of a table does, because the separator must not write to a destroyed group.
    // A failed check unwinds the stack through this destructor, so each step reports its failure
    // and does not throw, and the store always stops.
    ~space_level_test_store() {
        run_teardown_step("flush the write buffers", [&] { ls.flush_to_separator().get(); });
        run_teardown_step("flush the separator", [&] { cg->flush_separator().get(); });
        cg.reset();
        run_teardown_step("stop the store", [&] { ls.stop().get(); });
    }

    static logstor_params with_level(logstor_params params, utils::updateable_value_source<double>& level) {
        params.critical_disk_utilization_level = utils::updateable_value<double>(level);
        return params;
    }

    // Runs `step`, and reports its failure as a failed check, which does not throw.
    static void run_teardown_step(std::string_view name, noncopyable_function<void()> step) noexcept {
        try {
            step();
        } catch (...) {
            BOOST_ERROR(fmt::format("Cannot {}: {}", name, std::current_exception()));
        }
    }

    segment_manager& sm() {
        return ls.get_segment_manager();
    }

    static sstring key_name(int key) {
        return fmt::format("key{:06}", key);
    }

    future<> write(int key, sstring v, api::timestamp_type ts = api::min_timestamp) {
        return write(make_kv_mutation(schema, key_name(key), std::move(v), ts));
    }

    future<> write(const mutation& m) {
        return ls.write(m, cg->target(), db::no_timeout);
    }

    // Writes a partition tombstone of `key` at `ts`.
    future<> remove(int key, api::timestamp_type ts) {
        mutation m(schema, make_kv_mutation(schema, key_name(key), "").decorated_key());
        m.partition().apply(tombstone(ts, gc_clock::now()));
        return write(m);
    }

    mutation_opt read(int key) {
        auto dk = make_kv_mutation(schema, key_name(key), "").decorated_key();
        return read_mutation(ls, schema, cg->logstor_index(), dk, schema->full_slice()).get();
    }

    future<> write_new_key() {
        return write(next_key++, value);
    }

    // Returns a value whose record has a larger padded frame than the records of `value`.
    sstring larger_value() const {
        return value + sstring(ondisk::record_alignment, 'w');
    }

    // Writes new keys until a write fails, and returns the failure.
    std::exception_ptr write_until_rejected() {
        for (;;) {
            BOOST_REQUIRE_LT(next_key, 100000);
            auto f = write_new_key();
            f.wait();
            if (f.failed()) {
                return std::move(f).get_exception();
            }
        }
    }

    // Writes new keys, `parallel` at a time, until a write fails, and returns the failures of the
    // last batch.
    std::vector<std::exception_ptr> write_batches_until_rejected(size_t parallel) {
        for (;;) {
            BOOST_REQUIRE_LT(next_key, 1000000);
            std::vector<future<>> writes;
            for (size_t i = 0; i < parallel; ++i) {
                writes.push_back(write_new_key());
            }
            std::vector<std::exception_ptr> failures;
            for (auto& f : when_all(writes.begin(), writes.end()).get()) {
                if (f.failed()) {
                    failures.push_back(std::move(f).get_exception());
                }
            }
            if (!failures.empty()) {
                return failures;
            }
        }
    }

    // Writes new keys while the live records take at most `bytes`.
    void write_while_at_most(uint64_t bytes) {
        while (sm().live_padded_record_bytes() <= bytes) {
            write_new_key().get();
        }
    }

    // Returns the frame size of each record of the test with its padding, from the live records.
    // The caller must write records of one frame size only.
    uint64_t padded_frame_size() {
        const auto count = uint64_t(read_metric("logstor_sm", "live_record_count"));
        BOOST_REQUIRE_GT(count, 0);
        return sm().live_padded_record_bytes() / count;
    }
};

// Returns the failure of `f`. The future must fail.
static std::exception_ptr failure_of(future<> f) {
    f.wait();
    BOOST_REQUIRE(f.failed());
    return std::move(f).get_exception();
}

static bool is_space_rejection(std::exception_ptr ep) {
    auto* ex = try_catch<replica::critical_disk_utilization_exception>(ep);
    return ex && std::string_view(ex->what()).find("logstor store at") != std::string_view::npos;
}

SEASTAR_THREAD_TEST_CASE(test_logstor_usable_capacity_leaves_out_the_pool_reserves) {
    space_level_test_store store(1.0);
    const logstor_params params;
    const uint64_t segment_count = params.disk_size / params.segment_size;
    BOOST_REQUIRE_EQUAL(store.sm().usable_capacity(), (segment_count - compaction_segment_reserve - separator_segment_reserve) * params.segment_size);
    BOOST_REQUIRE_EQUAL(store.sm().space_utilization(), 0.0);

    store.write_new_key().get();
    BOOST_REQUIRE_EQUAL(store.sm().space_utilization(), double(store.sm().live_padded_record_bytes()) / store.sm().usable_capacity());
}

// Checks that a write that would take the live records above the space level fails with the
// critical disk utilization error, that an overwrite with a larger record fails too and leaves the
// old value, and that a truncate brings the shard back under the level.
SEASTAR_THREAD_TEST_CASE(test_logstor_rejects_a_write_over_the_space_level) {
    space_level_test_store store(0.5);
    const uint64_t limit = store.sm().usable_capacity() / 2;

    auto ep = store.write_until_rejected();
    BOOST_REQUIRE(is_space_rejection(ep));
    BOOST_REQUIRE_EQUAL(read_metric("logstor", "writes_rejected_space"), 1);
    BOOST_REQUIRE_EQUAL(read_metric("logstor", "write_failures"), 0);
    // The rejected key is not in the index, so the live records are those of the other keys.
    --store.next_key;
    BOOST_REQUIRE_LE(store.sm().live_padded_record_bytes(), limit);
    BOOST_REQUIRE_GT(store.sm().live_padded_record_bytes() + store.padded_frame_size(), limit);

    BOOST_REQUIRE(is_space_rejection(failure_of(store.write(0, store.larger_value()))));
    BOOST_REQUIRE_EQUAL(read_metric("logstor", "writes_rejected_space"), 2);
    auto old = store.read(0);
    BOOST_REQUIRE(old);
    assert_that(*old).is_equal_to(make_kv_mutation(store.schema, "key000000", store.value));

    store.cg->logstor_index().clear().get();
    BOOST_REQUIRE_EQUAL(store.sm().live_padded_record_bytes(), 0);
    store.write(0, sstring(store.value.size(), 'w')).get();
    BOOST_REQUIRE_EQUAL(read_metric("logstor", "writes_rejected_space"), 2);
}

// Checks that a shard over its space level accepts the writes that add nothing to the live
// records, and rejects the others.
SEASTAR_THREAD_TEST_CASE(test_logstor_admits_a_write_over_the_space_level_that_adds_no_live_records) {
    space_level_test_store store(1.0);
    store.write_while_at_most(store.sm().usable_capacity() / 5);
    // The live records stay far above this level, so every write of the test is over it.
    store.level.set(0.1);

    // An overwrite with a record of the same size, or a smaller one, passes.
    // The overwrites have a higher timestamp than the stored records, because a write with the
    // timestamp of the stored record merges with it.
    const uint64_t full = store.sm().live_padded_record_bytes();
    const sstring same_size(store.value.size(), 'w');
    store.write(0, same_size, 1).get();
    BOOST_REQUIRE_EQUAL(store.sm().live_padded_record_bytes(), full);
    assert_that(*store.read(0)).is_equal_to(make_kv_mutation(store.schema, store.key_name(0), same_size, 1));
    store.write(1, store.value.substr(0, 100), 1).get();
    BOOST_REQUIRE_LT(store.sm().live_padded_record_bytes(), full);
    BOOST_REQUIRE_EQUAL(read_metric("logstor", "writes_admitted_over_space_level"), 2);

    // A write older than the record in the index passes, also with a larger record, because the
    // index keeps the newer record.
    store.write(2, same_size, 10).get();
    const uint64_t before_older_write = store.sm().live_padded_record_bytes();
    store.write(2, store.larger_value(), 5).get();
    BOOST_REQUIRE_EQUAL(store.sm().live_padded_record_bytes(), before_older_write);
    assert_that(*store.read(2)).is_equal_to(make_kv_mutation(store.schema, store.key_name(2), same_size, 10));
    BOOST_REQUIRE_EQUAL(read_metric("logstor", "writes_admitted_over_space_level"), 4);

    // A delete of an existing key passes, and a delete of a key that the index does not have fails.
    store.remove(3, 1).get();
    BOOST_REQUIRE_LT(store.sm().live_padded_record_bytes(), before_older_write);
    BOOST_REQUIRE_EQUAL(read_metric("logstor", "writes_admitted_over_space_level"), 5);
    BOOST_REQUIRE(is_space_rejection(failure_of(store.remove(store.next_key, 1))));

    // A newer overwrite with a larger record fails.
    BOOST_REQUIRE(is_space_rejection(failure_of(store.write(4, store.larger_value()))));
    BOOST_REQUIRE_EQUAL(read_metric("logstor", "writes_rejected_space"), 2);
    BOOST_REQUIRE_EQUAL(read_metric("logstor", "write_failures"), 0);
}

// Checks that a shard over its space level rejects a write with the timestamp of the stored record
// when the merge of the two records has a larger frame than the stored record, although the record
// of the write alone does not, and that the stored record stays.
SEASTAR_THREAD_TEST_CASE(test_logstor_rejects_a_tied_write_over_the_space_level_whose_merge_adds_live_records) {
    space_level_test_store store(1.0, {}, make_two_column_schema());
    store.write_while_at_most(store.sm().usable_capacity() / 5);
    store.level.set(0.1);

    // The stored record of key 0 has only the column v, and the write has only the column w, with
    // a shorter value.
    mutation tied(store.schema, make_kv_mutation(store.schema, store.key_name(0), "").decorated_key());
    auto& row = tied.partition().clustered_row(*store.schema, clustering_key::make_empty());
    row.apply(row_marker(api::min_timestamp));
    const auto& w = *store.schema->get_column_definition("w");
    row.cells().apply(*store.schema, w, atomic_cell::make_live(*w.type, api::min_timestamp, serialized(store.value.substr(100))));

    const uint64_t live = store.sm().live_padded_record_bytes();
    BOOST_REQUIRE(is_space_rejection(failure_of(store.write(tied))));
    BOOST_REQUIRE_EQUAL(read_metric("logstor", "writes_rejected_space"), 1);
    BOOST_REQUIRE_EQUAL(read_metric("logstor", "tied_writes"), 1);
    BOOST_REQUIRE_EQUAL(read_metric("logstor", "tied_writes_merged"), 0);
    BOOST_REQUIRE_EQUAL(read_metric("logstor", "write_failures"), 0);
    BOOST_REQUIRE_EQUAL(store.sm().live_padded_record_bytes(), live);
    assert_that(*store.read(0)).is_equal_to(make_kv_mutation(store.schema, store.key_name(0), store.value));
}

// Checks that deletes bring a shard over its space level back under it, so that the writes of new
// keys pass again.
SEASTAR_THREAD_TEST_CASE(test_logstor_deletes_bring_the_shard_under_the_space_level) {
    space_level_test_store store(1.0);
    store.write_while_at_most(store.sm().usable_capacity() / 5);
    const uint64_t frame_size = store.padded_frame_size();
    store.level.set(0.1);
    const uint64_t limit = store.sm().usable_capacity() / 10;
    BOOST_REQUIRE(is_space_rejection(failure_of(store.write_new_key())));
    --store.next_key;

    int deleted = 0;
    while (store.sm().live_padded_record_bytes() + frame_size > limit) {
        BOOST_REQUIRE_LT(deleted, store.next_key);
        store.remove(deleted++, 1).get();
    }
    // The last deletes can pass under the limit, because the frame of a tombstone is small.
    BOOST_REQUIRE_GT(read_metric("logstor", "writes_admitted_over_space_level"), deleted / 2);
    BOOST_REQUIRE_LE(read_metric("logstor", "writes_admitted_over_space_level"), deleted);
    store.write_new_key().get();
    BOOST_REQUIRE_EQUAL(read_metric("logstor", "writes_rejected_space"), 1);
}

SEASTAR_THREAD_TEST_CASE(test_logstor_space_level_applies_a_live_update) {
    space_level_test_store store(1.0);
    const uint64_t capacity = store.sm().usable_capacity();

    store.write_while_at_most(capacity / 2);
    store.level.set(0.5);
    BOOST_REQUIRE(is_space_rejection(failure_of(store.write_new_key())));

    store.level.set(0.9);
    store.write_new_key().get();

    // A level outside (0, 1] is ignored, and the level before it stays in effect.
    store.level.set(0);
    store.write_new_key().get();
    store.level.set(1.5);
    store.write_new_key().get();
    BOOST_REQUIRE_EQUAL(read_metric("logstor", "writes_rejected_space"), 1);
}

// Checks that a level outside (0, 1] at start leaves the default level in effect.
SEASTAR_THREAD_TEST_CASE(test_logstor_keeps_the_default_space_level_for_a_level_outside_the_range_at_start) {
    for (double level : {0.0, 1.5, std::numeric_limits<double>::quiet_NaN()}) {
        space_level_test_store store(level);
        const size_t parallel_writes = 64;
        const auto limit = uint64_t(default_critical_disk_utilization_level * store.sm().usable_capacity());
        for (auto& ep : store.write_batches_until_rejected(parallel_writes)) {
            BOOST_REQUIRE(is_space_rejection(ep));
        }
        BOOST_REQUIRE_LE(store.sm().live_padded_record_bytes(), limit);
        BOOST_REQUIRE_GT(store.sm().live_padded_record_bytes() + (parallel_writes + 1) * store.padded_frame_size(), limit);
    }
}

// Checks that the space level counts the padding of each frame, which is a large part of a small
// frame, so that small records do not take the store above the level.
SEASTAR_THREAD_TEST_CASE(test_logstor_space_level_counts_the_frame_padding) {
    space_level_test_store store(0.05);
    const auto limit = uint64_t(0.05 * store.sm().usable_capacity());
    const size_t parallel_writes = 256;
    const auto alignment = ondisk::record_alignment;

    // The value size gives frames of 1 byte over a multiple of record_alignment, so that each frame
    // has the largest padding.
    store.value = "";
    store.write_new_key().get();
    const auto empty_frame_size = uint64_t(read_metric("logstor_sm", "live_record_bytes"));
    store.value = sstring((alignment + 1 - empty_frame_size % alignment) % alignment, 'v');
    store.write_new_key().get();
    const uint64_t frame_size = uint64_t(read_metric("logstor_sm", "live_record_bytes")) - empty_frame_size;
    BOOST_REQUIRE_EQUAL(frame_size % alignment, 1);

    for (auto& ep : store.write_batches_until_rejected(parallel_writes)) {
        BOOST_REQUIRE(is_space_rejection(ep));
    }
    const auto count = uint64_t(read_metric("logstor_sm", "live_record_count"));
    const uint64_t padded_size = align_up(frame_size, alignment);
    const uint64_t padded_record_bytes = align_up(empty_frame_size, alignment) + (count - 1) * padded_size;
    BOOST_REQUIRE_EQUAL(store.sm().live_padded_record_bytes(), padded_record_bytes);
    BOOST_REQUIRE_LE(padded_record_bytes, limit);
    BOOST_REQUIRE_GT(padded_record_bytes + (parallel_writes + 1) * padded_size, limit);
}

// Checks that the writes in flight count against the space level: many writes that start together
// near the level must not take the live records above it, although no write is in the index when
// the others check the level.
SEASTAR_THREAD_TEST_CASE(test_logstor_space_level_counts_the_writes_in_flight) {
    space_level_test_store store(0.5);
    const uint64_t limit = store.sm().usable_capacity() / 2;
    const size_t parallel_writes = 64;

    store.write_new_key().get();
    const uint64_t frame_size = store.padded_frame_size();
    store.write_while_at_most(limit - parallel_writes / 2 * frame_size);

    std::vector<future<>> writes;
    for (size_t i = 0; i < parallel_writes; ++i) {
        writes.push_back(store.write_new_key());
    }
    size_t rejected = 0;
    for (auto& f : when_all(writes.begin(), writes.end()).get()) {
        if (f.failed()) {
            BOOST_REQUIRE(is_space_rejection(std::move(f).get_exception()));
            ++rejected;
        }
    }
    BOOST_REQUIRE_GT(rejected, 0);
    BOOST_REQUIRE_LT(rejected, parallel_writes);
    BOOST_REQUIRE_LE(store.sm().live_padded_record_bytes(), limit);
}

// The shard memory of the stores of the memory level tests. A test gives its store a memory usage
// in these units, so that it does not depend on the memory that the store takes.
static constexpr size_t memory_level_test_shard_memory = 1000;

// Returns the parameters of a store whose memory level the test changes through `level`.
static logstor_params memory_level_params(utils::updateable_value_source<double>& level) {
    return logstor_params{
        .available_memory = memory_level_test_shard_memory,
        .critical_memory_utilization_level = utils::updateable_value<double>(level),
    };
}

static bool is_memory_rejection(std::exception_ptr ep) {
    auto* ex = try_catch<replica::critical_disk_utilization_exception>(ep);
    return ex && std::string_view(ex->what()).find("logstor memory at") != std::string_view::npos;
}

// Checks that a shard above its memory level rejects the writes that add a key to the index with
// the critical disk utilization error, and accepts the writes to the keys that the index has.
SEASTAR_THREAD_TEST_CASE(test_logstor_rejects_a_new_key_over_the_memory_level) {
    utils::updateable_value_source<double> level(0.5);
    space_level_test_store store(1.0, memory_level_params(level));
    const size_t limit = memory_level_test_shard_memory / 2;

    store.ls.update_total_memory_usage(limit);
    store.write(0, store.value).get();
    store.write(1, store.value).get();

    store.ls.update_total_memory_usage(limit + 1);
    BOOST_REQUIRE(is_memory_rejection(failure_of(store.write(2, store.value))));
    BOOST_REQUIRE_EQUAL(read_metric("logstor", "writes_rejected_memory"), 1);
    BOOST_REQUIRE(!store.read(2));

    // An overwrite, also with a larger record, and a delete of an existing key add no index entry.
    store.write(0, store.larger_value(), 1).get();
    store.remove(1, 1).get();
    // A delete of a key that the index does not have adds an index entry.
    BOOST_REQUIRE(is_memory_rejection(failure_of(store.remove(2, 1))));
    BOOST_REQUIRE_EQUAL(read_metric("logstor", "writes_rejected_memory"), 2);

    store.ls.update_total_memory_usage(limit);
    store.write(2, store.value).get();
    BOOST_REQUIRE_EQUAL(read_metric("logstor", "writes_rejected_memory"), 2);
    BOOST_REQUIRE_EQUAL(read_metric("logstor", "writes_rejected_space"), 0);
    BOOST_REQUIRE_EQUAL(read_metric("logstor", "writes_admitted_over_space_level"), 0);
    BOOST_REQUIRE_EQUAL(read_metric("logstor", "write_failures"), 0);
}

// Checks that on a shard above both levels a write of a new key fails for the memory level, and
// that the space level still decides on a write to an existing key.
SEASTAR_THREAD_TEST_CASE(test_logstor_memory_level_rejects_a_new_key_above_both_levels) {
    utils::updateable_value_source<double> level(0.5);
    space_level_test_store store(1.0, memory_level_params(level));
    store.write(0, store.value).get();
    store.write(1, store.value).get();
    // The two records take more than this fraction of the usable capacity.
    store.level.set(0.0001);
    store.ls.update_total_memory_usage(memory_level_test_shard_memory);

    BOOST_REQUIRE(is_memory_rejection(failure_of(store.write(2, store.value))));
    BOOST_REQUIRE_EQUAL(read_metric("logstor", "writes_rejected_memory"), 1);
    BOOST_REQUIRE_EQUAL(read_metric("logstor", "writes_rejected_space"), 0);
    BOOST_REQUIRE_EQUAL(read_metric("logstor", "writes_admitted_over_space_level"), 0);

    store.write(0, sstring(store.value.size(), 'w'), 1).get();
    BOOST_REQUIRE_EQUAL(read_metric("logstor", "writes_admitted_over_space_level"), 1);
    BOOST_REQUIRE(is_space_rejection(failure_of(store.write(1, store.larger_value(), 1))));
    BOOST_REQUIRE_EQUAL(read_metric("logstor", "writes_rejected_memory"), 1);
}

// Checks that a live update of the memory level takes effect at the next write, with no new memory
// usage, and that a level outside (0, 1] leaves the level before it in effect.
SEASTAR_THREAD_TEST_CASE(test_logstor_memory_level_applies_a_live_update) {
    utils::updateable_value_source<double> level(1.0);
    space_level_test_store store(1.0, memory_level_params(level));

    // The level of 1 disables the check, also for a usage above the shard memory.
    store.ls.update_total_memory_usage(2 * memory_level_test_shard_memory);
    store.write_new_key().get();

    store.ls.update_total_memory_usage(memory_level_test_shard_memory * 7 / 10);
    level.set(0.6);
    BOOST_REQUIRE(is_memory_rejection(failure_of(store.write_new_key())));
    level.set(0.8);
    store.write_new_key().get();

    level.set(0.6);
    level.set(0);
    BOOST_REQUIRE(is_memory_rejection(failure_of(store.write_new_key())));
    level.set(1.5);
    BOOST_REQUIRE(is_memory_rejection(failure_of(store.write_new_key())));
    BOOST_REQUIRE_EQUAL(read_metric("logstor", "writes_rejected_memory"), 3);

    level.set(1.0);
    store.write_new_key().get();
}

// Checks that a memory level outside (0, 1] at start leaves the default level in effect.
SEASTAR_THREAD_TEST_CASE(test_logstor_keeps_the_default_memory_level_for_a_level_outside_the_range_at_start) {
    for (double bad_level : {0.0, 1.5, std::numeric_limits<double>::quiet_NaN()}) {
        utils::updateable_value_source<double> level(bad_level);
        space_level_test_store store(1.0, memory_level_params(level));
        const auto limit = static_cast<size_t>(default_critical_memory_utilization_level * memory_level_test_shard_memory);

        store.ls.update_total_memory_usage(limit);
        store.write_new_key().get();
        store.ls.update_total_memory_usage(limit + 1);
        BOOST_REQUIRE(is_memory_rejection(failure_of(store.write_new_key())));
    }
}

// Checks that a group discarded while the separator still holds unflushed records for it gives up
// what it was holding: its records are left where they are, and the segments they are in are left
// allocated. The index still points at them there, so freeing one would let it be reallocated over
// live records - free_segment() aborts on the live data it finds rather than allow that, so the
// reference has to be released as a failed flush rather than as a completed one.
SEASTAR_THREAD_TEST_CASE(test_logstor_discarded_group_does_not_free_its_unflushed_source_segments) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    auto& sm = ls.get_segment_manager();
    test_logstor_group cg(schema, ls);
    // Writes for this group fill the shared active segment, so that the segment holding the record
    // below is switched away from and drops the reference it holds itself. Its own records are
    // separated out, which gives back the reference its separator buffer takes.
    test_logstor_group filler(schema, ls);

    auto expected = make_kv_mutation(schema, "pk0", "separator-value");
    auto key = expected.decorated_key();
    ls.write(expected, cg.target(), db::no_timeout).get();
    ls.flush_to_separator().get();
    BOOST_REQUIRE_EQUAL(cg.separator_held_segment_count(), 1u);

    auto entry_before_discard = lookup_location(cg.logstor_index(), make_index_key(*schema, key), *schema);
    BOOST_REQUIRE(entry_before_discard);

    // A value that takes most of a segment, so that the second record does not fit next to the first
    // and the active segment has to be switched.
    const auto filler_value = sstring(sm.get_segment_size() * 5 / 8, 'x');
    write_and_flush_segment(ls, filler, make_kv_mutation(schema, "fill0", filler_value));
    write_and_flush_segment(ls, filler, make_kv_mutation(schema, "fill1", filler_value));

    // The separator buffer of the group under test now holds the last reference to the segment its
    // record is in, and nothing has flushed it.
    BOOST_REQUIRE(cg.separator_has_data());
    BOOST_REQUIRE_EQUAL(cg.separator_held_segment_count(), 1u);

    // Discard the group the way a compaction group stopped while the separator still has records for
    // it does. Removing it rather than destroying it keeps its index readable below.
    ls.get_compaction_manager().remove(cg).get();

    // Nothing of the buffer is left held, which is also what gives it back to the pool.
    BOOST_REQUIRE(!cg.separator_has_data());
    BOOST_REQUIRE_EQUAL(cg.separator_held_segment_count(), 0u);
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("kept_segments"), 1);

    // The records were never written out, so the index still points at them where they were, and the
    // segment that holds them was not freed and reused underneath it.
    auto entry_after_discard = lookup_location(cg.logstor_index(), make_index_key(*schema, key), *schema);
    BOOST_REQUIRE(entry_after_discard);
    BOOST_REQUIRE(*entry_after_discard == *entry_before_discard);

    auto actual = read_mutation(ls, schema, cg.logstor_index(), key, schema->full_slice()).get();
    BOOST_REQUIRE(actual);
    assert_that(*actual).is_equal_to(expected);
}

// Discards the separator buffers of the group of `hold`, and returns the guards of both buffers in
// one vector.
utils::chunked_vector<segment_keep_guard> discard_separator(logstor_group::separator_hold hold) {
    auto source_segments = hold.discard().get();
    utils::chunked_vector<segment_keep_guard> joined;
    for (auto& guards : source_segments) {
        std::ranges::move(guards, std::back_inserter(joined));
    }
    return joined;
}

// A discard of the separator buffers of a group drops the copies of the records and writes none of
// them. The index still points at the records in their mixed segment, so the discard gives the
// guard of that segment to its caller, and a guard that the caller destroys keeps the segment.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_discard_gives_the_source_segments_to_its_caller) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    auto expected = make_kv_mutation(schema, "pk0", "separator-value");
    auto key = expected.decorated_key();
    ls.write(expected, cg.target(), db::no_timeout).get();
    ls.flush_to_separator().get();
    BOOST_REQUIRE(cg.separator_has_data());
    const auto location = lookup_location(cg.logstor_index(), make_index_key(*schema, key), *schema);
    BOOST_REQUIRE(location);

    auto source_segments = discard_separator(cg.hold_separator().get());

    BOOST_REQUIRE(!cg.separator_has_data());
    BOOST_REQUIRE_EQUAL(cg.separator_held_segment_count(), 0u);
    BOOST_REQUIRE_EQUAL(source_segments.size(), 1u);
    BOOST_REQUIRE_EQUAL(source_segments.front().ref().id().value, location->segment.value);
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("kept_segments"), 0);

    // A flush has nothing to write after the discard.
    cg.flush_separator().get();
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 0u);

    source_segments.clear();
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("kept_segments"), 1);
    BOOST_REQUIRE(lookup_location(cg.logstor_index(), make_index_key(*schema, key), *schema) == location);
    auto actual = read_mutation(ls, schema, cg.logstor_index(), key, schema->full_slice()).get();
    BOOST_REQUIRE(actual);
    assert_that(*actual).is_equal_to(expected);

    // The group takes separator writes and flushes after the discard.
    write_and_flush_segment(ls, cg, make_kv_mutation(schema, "pk1", "separator-value"));
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 1u);
}

// Checks that a group whose separator was closed takes no separator writes at all. Nothing can flush
// what such a group buffers, so a record handed to it afterwards - which is what a write that was
// already in flight when the group was closed amounts to - has to be refused rather than buffered.
// The write itself still succeeds and the record stays readable where it is.
SEASTAR_THREAD_TEST_CASE(test_logstor_closed_group_takes_no_separator_writes) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    // Close the group's separator the way stopping its compaction group does, and then write to it
    // anyway.
    ls.get_compaction_manager().remove(cg).get();

    auto expected = make_kv_mutation(schema, "pk0", "separator-value");
    auto key = expected.decorated_key();
    ls.write(expected, cg.target(), db::no_timeout).get();
    ls.flush_to_separator().get();

    // The separator refused the record, so the group holds nothing: no buffer of its own, no reference
    // to the segment the record is in, and no segment of its own that it was written into.
    BOOST_REQUIRE(!cg.separator_has_data());
    BOOST_REQUIRE_EQUAL(cg.separator_held_segment_count(), 0u);
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 0u);
    // The segment of the record is kept, because the index still points at the record there.
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("kept_segments"), 1);

    // The write itself succeeded and the record is readable where it was written.
    BOOST_REQUIRE(lookup_location(cg.logstor_index(), make_index_key(*schema, key), *schema));

    auto actual = read_mutation(ls, schema, cg.logstor_index(), key, schema->full_slice()).get();
    BOOST_REQUIRE(actual);
    assert_that(*actual).is_equal_to(expected);
}

#ifdef SCYLLA_ENABLE_ERROR_INJECTION

// Checks that a separator write whose group closes while the write waits for a pool buffer closes
// that buffer. The pool fails with an internal error at an open buffer.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_write_to_a_closed_group_closes_its_buffer) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    constexpr std::string_view allocated = "logstor_separator_buffer_allocated";
    auto& injector = utils::get_local_injector();
    injector.enable(allocated);
    auto disable = seastar::defer([&injector, allocated] noexcept { injector.disable(allocated); });

    auto expected = make_kv_mutation(schema, "pk0", "separator-value");
    auto key = expected.decorated_key();
    ls.write(expected, cg.target(), db::no_timeout).get();

    // After the write completes, the separator fiber takes the record, gets a buffer for the group,
    // and waits at the injection.
    auto separated = ls.flush_to_separator();
    BOOST_REQUIRE(eventually_true([&] { return injector.waiters(allocated) == 1; }));

    ls.get_compaction_manager().remove(cg).get();
    injector.receive_message(allocated);
    separated.get();

    // The separator refused the record, so the group holds no buffer and no segment.
    BOOST_REQUIRE(!cg.separator_has_data());
    BOOST_REQUIRE_EQUAL(cg.separator_held_segment_count(), 0u);
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 0u);

    auto actual = read_mutation(ls, schema, cg.logstor_index(), key, schema->full_slice()).get();
    BOOST_REQUIRE(actual);
    assert_that(*actual).is_equal_to(expected);
}

// Checks that two separator writers of one group that find no active buffer wait for one pool
// buffer, and that the group keeps that buffer for the records of both writers.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_writers_of_a_group_share_one_buffer_allocation) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    // Put two records in a full segment of the group, and then separate them again from that
    // segment.
    const sstring value = "separator-value";
    const auto keys = std::array<sstring, 2>{"pk0", "pk1"};
    for (const auto& pk : keys) {
        ls.write(make_kv_mutation(schema, pk, value), cg.target(), db::no_timeout).get();
    }
    ls.flush_to_separator().get();
    cg.flush_separator().get();
    const auto ids = segment_ids(ls, cg);
    BOOST_REQUIRE_EQUAL(ids.size(), 1u);
    const auto segment_id = *ids.begin();
    const auto seg_ref = segment_manager_test_access(ls.get_segment_manager()).make_segment_ref(segment_id);

    constexpr std::string_view allocated = "logstor_separator_buffer_allocated";
    auto& injector = utils::get_local_injector();
    injector.enable(allocated);
    auto disable = seastar::defer([&injector, allocated] noexcept { injector.disable(allocated); });

    // The write does not take the writer, so the writers live until the writes complete.
    const auto& mapping = ls.get_segment_manager().column_mappings().add(*schema);
    const auto writers = std::array<log_record_writer, 2>{
        log_record_writer(make_log_record(schema, keys[0], value), mapping),
        log_record_writer(make_log_record(schema, keys[1], value), mapping),
    };
    auto separate = [&] (const log_record_writer& writer) {
        auto key = writer.header().index_key();
        auto entry = lookup_location(cg.logstor_index(), key, *schema);
        BOOST_REQUIRE(entry);
        auto update = separator_index_update{
            .index = &cg.logstor_index(),
            .key = key,
            .prev_location = *entry,
        };
        return cg.write_to_separator(writer, seg_ref, std::nullopt, std::move(update));
    };

    auto first = separate(writers[0]);
    BOOST_REQUIRE(eventually_true([&] { return injector.waiters(allocated) == 1; }));

    // The pool has a buffer for each group and a reserve, so a second allocation would get a buffer
    // at once and wait at the injection too.
    auto second = separate(writers[1]);
    for (int i = 0; i < 10; ++i) {
        seastar::thread::yield();
    }
    BOOST_REQUIRE_EQUAL(injector.waiters(allocated), 1u);

    injector.receive_message(allocated);
    first.get();
    second.get();

    // Both records are in the buffer that the group kept.
    BOOST_REQUIRE(cg.separator_has_data());
    BOOST_REQUIRE_EQUAL(cg.separator_held_segment_count(), 1u);
    cg.flush_separator().get();
    BOOST_REQUIRE(!cg.separator_has_data());

    for (const auto& pk : keys) {
        auto m = make_kv_mutation(schema, pk, value);
        auto entry = lookup_location(cg.logstor_index(), make_index_key(*schema, m.decorated_key()), *schema);
        BOOST_REQUIRE(entry);
        BOOST_REQUIRE(entry->segment != segment_id);
        auto actual = read_mutation(ls, schema, cg.logstor_index(), m.decorated_key(), schema->full_slice()).get();
        BOOST_REQUIRE(actual);
        assert_that(*actual).is_equal_to(m);
    }
}

// Checks that the close of a group waits for a flush_separator() call that started before the
// close. The call and the close wait for the same flush, and the call resumes first and starts a
// flush of the other buffer. The close must not give that buffer back to the pool during the flush,
// and must not return while the call runs.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_close_waits_for_a_flush_that_started_before_it) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    constexpr std::string_view flush_wait = "logstor_separator_flush_wait";
    auto& injector = utils::get_local_injector();
    injector.enable(flush_wait);
    auto disable = seastar::defer([&injector, flush_wait] noexcept { injector.disable(flush_wait); });

    auto write_to_separator_buffer = [&] (const mutation& m) {
        ls.write(m, cg.target(), db::no_timeout).get();
        ls.flush_to_separator().get();
    };

    // The first flush takes the first record, and it waits at the injection.
    auto m0 = make_kv_mutation(schema, "pk0", "value0");
    write_to_separator_buffer(m0);
    auto first_flush = cg.flush_separator();
    BOOST_REQUIRE(eventually_true([&] { return injector.waiters(flush_wait) == 1; }));

    // The second record goes into the other buffer. The second flush and then the close wait for
    // the first flush.
    auto m1 = make_kv_mutation(schema, "pk1", "value1");
    write_to_separator_buffer(m1);
    auto second_flush = cg.flush_separator();
    auto remove = ls.get_compaction_manager().remove(cg);
    BOOST_REQUIRE(!second_flush.available());
    BOOST_REQUIRE(!remove.available());

    // The second flush resumes first, and it starts the flush of the second record, which waits at
    // the injection. The close waits for the second flush.
    injector.receive_message(flush_wait);
    first_flush.get();
    BOOST_REQUIRE(eventually_true([&] { return injector.enter_count(flush_wait) == 2 && injector.waiters(flush_wait) == 1; }));
    BOOST_REQUIRE(!second_flush.available());
    BOOST_REQUIRE(!remove.available());

    injector.receive_message(flush_wait);
    second_flush.get();
    remove.get();

    // A flush of the closed group returns with nothing to do.
    cg.flush_separator().get();

    // The close discarded nothing, so each record is in a segment of the group.
    BOOST_CHECK_EQUAL(injector.enter_count(flush_wait), 2u);
    BOOST_REQUIRE(!cg.separator_has_data());
    BOOST_REQUIRE_EQUAL(cg.separator_held_segment_count(), 0u);
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 2u);
    for (const auto& m : {m0, m1}) {
        auto read = read_mutation(ls, schema, cg.logstor_index(), m.decorated_key(), schema->full_slice()).get();
        BOOST_REQUIRE(read);
        assert_that(*read).is_equal_to(m);
    }
}

namespace {

// Checks that the flush wrote the records of `mutations` to the one segment of the group, that the
// index points at each record there, that the segment holds no other live record, and that the
// separator kept no segment.
void require_separated(logstor& ls, test_logstor_group& cg, schema_ptr schema, std::span<const mutation> mutations) {
    BOOST_REQUIRE(!cg.separator_has_data());
    BOOST_REQUIRE_EQUAL(cg.separator_held_segment_count(), 0u);
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("kept_segments"), 0u);

    const auto segments = segment_ids(ls, cg);
    BOOST_REQUIRE_EQUAL(segments.size(), 1u);
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_at(0).record_count, mutations.size());
    for (const auto& m : mutations) {
        auto entry = lookup_location(cg.logstor_index(), make_index_key(*schema, m.decorated_key()), *schema);
        BOOST_REQUIRE(entry);
        BOOST_REQUIRE_EQUAL(entry->segment.value, segments.begin()->value);

        auto read = read_mutation(ls, schema, cg.logstor_index(), m.decorated_key(), schema->full_slice()).get();
        BOOST_REQUIRE(read);
        assert_that(*read).is_equal_to(m);
    }
}

void require_separated(logstor& ls, test_logstor_group& cg, schema_ptr schema, const mutation& m) {
    require_separated(ls, cg, schema, std::span(&m, 1));
}

// The time at which a test enables the injection that fails a step of the separator.
enum class failure_start {
    // The injection fails a step of the separator task, which runs when a write completes.
    before_the_writes,
    // The injection fails a step of the flush. It starts when the records are in the separator
    // buffer, so it can be an injection that also fails the write of a mixed segment.
    before_the_flush,
};

// Checks that the separator tries a step again that fails one time at the injection `failure`, in
// the separator task or in the flush, and that each record is then in the segment of the group one
// time.
void test_separator_tries_a_failed_step_again(std::string_view failure, failure_start start) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    auto& injector = utils::get_local_injector();
    auto disable = seastar::defer([&injector, failure] noexcept { injector.disable(failure); });
    if (start == failure_start::before_the_writes) {
        injector.enable(failure, true);
    }

    // The writes start before the first of them completes, so one separator task has the records.
    std::vector<mutation> mutations;
    std::vector<future<>> writes;
    for (auto pk : {"pk0", "pk1", "pk2"}) {
        mutations.push_back(make_kv_mutation(schema, pk, "separator-value"));
        writes.push_back(ls.write(mutations.back(), cg.target(), db::no_timeout));
    }
    when_all_succeed(writes.begin(), writes.end()).get();
    ls.flush_to_separator().get();
    if (start == failure_start::before_the_flush) {
        injector.enable(failure, true);
    }
    cg.flush_separator().get();
    if (start == failure_start::before_the_flush) {
        BOOST_REQUIRE_EQUAL(read_segment_manager_metric("separator_flush_failures"), 1u);
    }

    // The one-shot injection is off after it failed one attempt.
    BOOST_REQUIRE(!injector.is_enabled(failure));
    require_separated(ls, cg, schema, mutations);
}

}

// The task fails before it writes a record to a group, so it runs again with all its records.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_task_tries_a_failed_start_again) {
    test_separator_tries_a_failed_step_again("logstor_fail_separator_task", failure_start::before_the_writes);
}

// The write of one record to its group fails. The record stays with the task, and the task writes
// it again and then the records after it.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_task_tries_a_failed_write_again) {
    test_separator_tries_a_failed_step_again("logstor_fail_separator_write", failure_start::before_the_writes);
}

// A failed chunk write frees its segment, and the next attempt seals the buffer again for a new
// segment.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_flush_tries_a_failed_chunk_write_again) {
    test_separator_tries_a_failed_step_again("logstor_fail_segment_write", failure_start::before_the_flush);
}

// The reservation of the room for the new segment in the segment set of the group fails, before the
// flush takes a segment.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_flush_tries_a_failed_room_reservation_again) {
    test_separator_tries_a_failed_step_again("logstor_fail_segment_room_reservation", failure_start::before_the_flush);
}

// Checks that a separator flush that keeps failing waits, and that it succeeds when the cause of the
// failure goes away.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_flush_waits_while_it_fails) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    constexpr std::string_view failure = "fail_flush_separator_buffer";
    auto& injector = utils::get_local_injector();
    injector.enable(failure);
    auto disable = seastar::defer([&injector, failure] noexcept { injector.disable(failure); });

    auto m = make_kv_mutation(schema, "pk0", "separator-value");
    ls.write(m, cg.target(), db::no_timeout).get();
    ls.flush_to_separator().get();

    auto flush = cg.flush_separator();
    BOOST_REQUIRE(eventually_true([&] { return injector.enter_count(failure) >= 2; }));
    BOOST_REQUIRE(!flush.available());
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 0u);

    injector.disable(failure);
    flush.get();
    require_separated(ls, cg, schema, m);
}

// Checks that a separator flush that does not start, for example because the allocation of its
// shared future fails, leaves the records in the buffer that the next flush takes. The flush call
// fails, and the next flush call writes the records.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_flush_that_does_not_start_leaves_its_records_for_the_next_flush) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    constexpr std::string_view failure = "logstor_fail_separator_flush_start";
    auto& injector = utils::get_local_injector();
    injector.enable(failure, true);
    auto disable = seastar::defer([&injector, failure] noexcept { injector.disable(failure); });

    auto m = make_kv_mutation(schema, "pk0", "separator-value");
    ls.write(m, cg.target(), db::no_timeout).get();
    ls.flush_to_separator().get();

    BOOST_REQUIRE_THROW(cg.flush_separator().get(), std::bad_alloc);
    BOOST_REQUIRE(cg.separator_has_data());
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 0u);

    cg.flush_separator().get();
    require_separated(ls, cg, schema, m);
}

// Checks that a separator flush that retries while the other buffer of its group is full completes
// when the failure ends, and that the separator then goes on for all the groups.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_flush_retry_with_both_buffers_of_the_group_busy) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group retrying(schema, ls);
    test_logstor_group other(schema, ls);

    constexpr std::string_view failure = "fail_flush_separator_buffer";
    auto& injector = utils::get_local_injector();
    injector.enable(failure);
    auto disable = seastar::defer([&injector, failure] noexcept { injector.disable(failure); });

    // Each value takes most of a separator buffer, so each record needs a buffer of its own.
    const auto large_value = sstring(ls.get_segment_manager().get_segment_size() * 5 / 8, 'x');
    std::vector<mutation> retrying_records;
    for (auto pk : {"a0", "a1", "a2"}) {
        retrying_records.push_back(make_kv_mutation(schema, pk, large_value));
    }

    // The second record switches the buffers of the group, and the flush of the first record starts
    // and fails. The third record finds both buffers busy.
    ls.write(retrying_records[0], retrying.target(), db::no_timeout).get();
    ls.write(retrying_records[1], retrying.target(), db::no_timeout).get();
    ls.flush_to_separator().get();
    ls.write(retrying_records[2], retrying.target(), db::no_timeout).get();

    auto other_record = make_kv_mutation(schema, "b0", "other-value");
    ls.write(other_record, other.target(), db::no_timeout).get();
    auto separated = ls.flush_to_separator();
    BOOST_REQUIRE(eventually_true([&] { return injector.enter_count(failure) >= 2; }));

    injector.disable(failure);
    separated.get();
    other.flush_separator().get();
    retrying.flush_separator().get();

    require_separated(ls, other, schema, other_record);
    BOOST_REQUIRE_EQUAL(retrying.logstor_segments().segment_count(), retrying_records.size());
    for (const auto& m : retrying_records) {
        auto read = read_mutation(ls, schema, retrying.logstor_index(), m.decorated_key(), schema->full_slice()).get();
        BOOST_REQUIRE(read);
        assert_that(*read).is_equal_to(m);
    }
}

// Checks that the stop of the table of a group ends the retry of a separator flush of the group,
// whose chunk write fails at each attempt. The index still points at the record in its mixed
// segment, so the flush fails and keeps that segment, and the close of the group, which waits for
// the flush, completes.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_flush_retry_ends_when_the_table_stops) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    constexpr std::string_view failure = "logstor_fail_segment_write";
    auto& injector = utils::get_local_injector();
    auto disable = seastar::defer([&injector, failure] noexcept { injector.disable(failure); });

    auto m = make_kv_mutation(schema, "pk0", "separator-value");
    ls.write(m, cg.target(), db::no_timeout).get();
    ls.flush_to_separator().get();
    // The record is in its mixed segment, so the injection fails only the writes of the flush.
    injector.enable(failure);

    auto flush = cg.flush_separator();
    auto remove = ls.get_compaction_manager().remove(cg);
    BOOST_REQUIRE(eventually_true([&] { return injector.enter_count(failure) >= 2; }));
    BOOST_REQUIRE(!flush.available());
    BOOST_REQUIRE(!remove.available());

    cg.set_table_stopped();
    BOOST_REQUIRE_THROW(flush.get(), std::runtime_error);
    remove.get();

    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 0u);
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("kept_segments"), 1u);
    auto read = read_mutation(ls, schema, cg.logstor_index(), m.decorated_key(), schema->full_slice()).get();
    BOOST_REQUIRE(read);
    assert_that(*read).is_equal_to(m);
}

// Checks that the stop of the table ends the sleep between two attempts of a separator flush, so
// that the stop does not wait for the rest of a long sleep.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_flush_retry_sleep_ends_when_the_table_stops) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    constexpr std::string_view failure = "fail_flush_separator_buffer";
    auto& injector = utils::get_local_injector();
    injector.enable(failure);
    auto disable = seastar::defer([&injector, failure] noexcept { injector.disable(failure); });

    ls.write(make_kv_mutation(schema, "pk0", "separator-value"), cg.target(), db::no_timeout).get();
    ls.flush_to_separator().get();

    // The sleep starts at 100 ms and doubles, so the sleep after the sixth attempt takes 3.2 s.
    // The loop polls at a fixed rate, because eventually_true() can return late in that sleep.
    auto flush = cg.flush_separator();
    while (injector.enter_count(failure) < 6) {
        BOOST_REQUIRE(!flush.available());
        seastar::sleep(std::chrono::milliseconds(10)).get();
    }

    const auto stop_time = std::chrono::steady_clock::now();
    cg.set_table_stopped();
    BOOST_REQUIRE_THROW(flush.get(), std::runtime_error);
    BOOST_REQUIRE_LT((std::chrono::steady_clock::now() - stop_time) / std::chrono::milliseconds(1), 1600);
}

// Checks that each flush call after a separator flush of the group failed reports the failure, also
// a call that has no buffer to flush, because the records of the failed flush are in no segment of
// the group.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_flush_call_after_a_failed_flush_reports_the_failure) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    constexpr std::string_view failure = "fail_flush_separator_buffer";
    auto& injector = utils::get_local_injector();
    injector.enable(failure);
    auto disable = seastar::defer([&injector, failure] noexcept { injector.disable(failure); });

    auto m = make_kv_mutation(schema, "pk0", "separator-value");
    ls.write(m, cg.target(), db::no_timeout).get();
    ls.flush_to_separator().get();

    auto flush = cg.flush_separator();
    BOOST_REQUIRE(eventually_true([&] { return injector.enter_count(failure) >= 2; }));
    cg.set_table_stopped();
    BOOST_REQUIRE_THROW(flush.get(), std::runtime_error);

    BOOST_REQUIRE(!cg.separator_has_data());
    BOOST_REQUIRE_THROW(cg.flush_separator().get(), std::runtime_error);
}

// Checks a separator task that has records of more compaction groups than it writes to at one
// time. One write of the task fails one time, and each record still goes to its group.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_task_writes_to_more_groups_than_it_writes_to_at_one_time) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    // The task writes to at most 4 groups at one time.
    constexpr size_t group_count = 6;
    test_logstor_group first_group(schema, ls);
    std::vector<std::unique_ptr<test_logstor_group>> other_groups;
    std::vector<test_logstor_group*> groups{&first_group};
    for (size_t i = 1; i < group_count; ++i) {
        other_groups.push_back(std::make_unique<test_logstor_group>(schema, ls, first_group.logstor_index()));
        groups.push_back(other_groups.back().get());
    }

    // The injection holds the task before its first step, and a message releases only one task.
    constexpr std::string_view task_wait = "logstor_separator_task_wait";
    constexpr std::string_view failure = "logstor_fail_separator_write";
    auto& injector = utils::get_local_injector();
    injector.enable(task_wait);
    // The injection fails one time.
    injector.enable(failure, true);
    auto disable = seastar::defer([&injector, task_wait, failure] noexcept {
        injector.disable(task_wait);
        injector.disable(failure);
    });

    // The writes start before the first of them completes, so one separator task has all the
    // records.
    std::vector<mutation> records;
    std::vector<future<>> writes;
    for (size_t i = 0; i < group_count; ++i) {
        records.push_back(make_kv_mutation(schema, seastar::format("pk{}", i), "separator-value"));
        writes.push_back(ls.write(records.back(), groups[i]->target(), db::no_timeout));
    }
    when_all_succeed(writes.begin(), writes.end()).get();

    BOOST_REQUIRE(eventually_true([&] { return injector.waiters(task_wait) == 1; }));
    injector.receive_message(task_wait);
    // A second task would wait for a message of its own, so this wait also checks that one task
    // has all the records.
    BOOST_REQUIRE(eventually_true([&] {
        return std::ranges::all_of(groups, [] (const test_logstor_group* cg) { return cg->separator_has_data(); });
    }));
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("separator_task_failures"), 1u);

    for (size_t i = 0; i < group_count; ++i) {
        groups[i]->flush_separator().get();
        require_separated(ls, *groups[i], schema, records[i]);
    }
}

// Checks that the stop of a table ends the retry of a separator task for the records of that table
// only. The task has a record of each of two tables, and the writes to the first table fail. The
// record of the second table goes to its group while the task tries again. When the first table
// stops, the task gives up the record of that table and ends, and it keeps its segment, because the
// index still points at that record there.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_task_retry_ends_for_the_table_that_stops) {
    auto stopping_schema = make_kv_schema();
    auto other_schema = schema_builder(1, "ks", "other_cf")
            .with_column("pk", utf8_type, column_kind::partition_key)
            .with_column("v", utf8_type)
            .build();
    BOOST_REQUIRE(stopping_schema->id() != other_schema->id());
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group stopping(stopping_schema, ls);
    test_logstor_group other(other_schema, ls);

    constexpr std::string_view failure = "logstor_fail_separator_write";
    auto& injector = utils::get_local_injector();
    injector.enable(failure, false, {{"table", fmt::to_string(stopping.table_id())}});
    auto disable = seastar::defer([&injector, failure] noexcept { injector.disable(failure); });

    // The writes start before the first of them completes, so one separator task has both records.
    auto stopping_record = make_kv_mutation(stopping_schema, "pk0", "stopping-value");
    auto other_record = make_kv_mutation(other_schema, "pk0", "other-value");
    auto stopping_write = ls.write(stopping_record, stopping.target(), db::no_timeout);
    auto other_write = ls.write(other_record, other.target(), db::no_timeout);
    stopping_write.get();
    other_write.get();

    auto separated = ls.flush_to_separator();
    BOOST_REQUIRE(eventually_true([&] { return other.separator_has_data() && injector.enter_count(failure) >= 3; }));
    BOOST_REQUIRE(!separated.available());
    BOOST_REQUIRE(!stopping.separator_has_data());

    other.flush_separator().get();
    require_separated(ls, other, other_schema, other_record);

    stopping.set_table_stopped();
    separated.get();
    BOOST_REQUIRE(!stopping.separator_has_data());
    BOOST_REQUIRE_EQUAL(stopping.logstor_segments().segment_count(), 0u);
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("kept_segments"), 1u);
    auto read = read_mutation(ls, stopping_schema, stopping.logstor_index(), stopping_record.decorated_key(), stopping_schema->full_slice()).get();
    BOOST_REQUIRE(read);
    assert_that(*read).is_equal_to(stopping_record);
}

// Checks that a separator task lets go of the group of a record that it moved to a separator buffer,
// while it tries again the writes to another group. The stop of a compaction group waits for each
// write that holds the group, so the stop of the first group must not wait for the task. The task
// has a record of each of two tables, and the writes to the second table fail.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_task_lets_go_of_the_group_of_a_moved_record) {
    auto moved_schema = make_kv_schema();
    auto failing_schema = schema_builder(1, "ks", "other_cf")
            .with_column("pk", utf8_type, column_kind::partition_key)
            .with_column("v", utf8_type)
            .build();
    BOOST_REQUIRE(moved_schema->id() != failing_schema->id());
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group moved(moved_schema, ls);
    test_logstor_group failing(failing_schema, ls);

    constexpr std::string_view failure = "logstor_fail_separator_write";
    auto& injector = utils::get_local_injector();
    injector.enable(failure, false, {{"table", fmt::to_string(failing.table_id())}});
    auto disable = seastar::defer([&injector, failure] noexcept { injector.disable(failure); });

    // The gate stands for the gate of the compaction group, which the write holds until its record
    // is in a separator buffer of the group.
    seastar::gate moved_group_gate;
    // The writes start before the first of them completes, so one separator task has both records.
    auto moved_write = ls.write(make_kv_mutation(moved_schema, "pk0", "moved-value"),
            write_target(&moved, {}, moved_group_gate.hold()), db::no_timeout);
    auto failing_write = ls.write(make_kv_mutation(failing_schema, "pk0", "failing-value"),
            failing.target(), db::no_timeout);
    moved_write.get();
    failing_write.get();

    auto separated = ls.flush_to_separator();
    BOOST_REQUIRE(eventually_true([&] { return moved.separator_has_data() && injector.enter_count(failure) >= 2; }));

    auto moved_group_closed = moved_group_gate.close();
    BOOST_REQUIRE(eventually_true([&] { return moved_group_closed.available(); }));
    BOOST_REQUIRE(!separated.available());
    moved_group_closed.get();

    failing.set_table_stopped();
    separated.get();
}

// Checks that the stop of logstor ends the retry of a separator task, so that the stop does not
// wait for a task that keeps failing. The task keeps its segment, and recovery separates the record
// at the next start.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_task_retry_ends_when_logstor_stops) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    constexpr std::string_view failure = "logstor_fail_separator_write";
    auto& injector = utils::get_local_injector();
    injector.enable(failure);
    auto disable = seastar::defer([&injector, failure] noexcept { injector.disable(failure); });

    ls.write(make_kv_mutation(schema, "pk0", "separator-value"), cg.target(), db::no_timeout).get();
    auto separated = ls.flush_to_separator();
    BOOST_REQUIRE(eventually_true([&] { return injector.enter_count(failure) >= 2; }));
    BOOST_REQUIRE(!separated.available());

    ls.stop().get();
    separated.get();
    BOOST_REQUIRE(!cg.separator_has_data());
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("kept_segments"), 1u);
}

// Checks a separator task against a failed allocation at each of its allocation points, one point
// in each round. The task moves its record to the separator buffer of the group, the separator
// fiber goes on with the next task, and no segment is kept.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_task_survives_allocation_failures) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);
    // Each round adds one segment to the group, and the checks count the segments, so no compaction
    // may merge them.
    auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    // The injection holds each task before its first step, so that the failed allocation is one
    // of the task and not one of the write.
    constexpr std::string_view task_wait = "logstor_separator_task_wait";
    auto& injector = utils::get_local_injector();
    injector.enable(task_wait);
    auto disable = seastar::defer([&injector, task_wait] noexcept { injector.disable(task_wait); });

    auto& alloc_injector = memory::local_failure_injector();
    auto cancel = seastar::defer([&alloc_injector] noexcept { alloc_injector.cancel(); });
    for (uint64_t round = 0; ; ++round) {
        auto m = make_kv_mutation(schema, seastar::format("pk{}", round), "separator-value");
        ls.write(m, cg.target(), db::no_timeout).get();
        BOOST_REQUIRE(eventually_true([&] { return injector.waiters(task_wait) == 1; }));

        alloc_injector.fail_after(round);
        injector.receive_message(task_wait);
        // This wait makes no allocation, so the failed allocation is one of the task.
        while (!cg.separator_has_data()) {
            seastar::thread::yield();
        }
        const bool injected = alloc_injector.failed();
        alloc_injector.cancel();
        testlog.debug("round {}: injected {}", round, injected);

        ls.flush_to_separator().get();
        cg.flush_separator().get();
        BOOST_REQUIRE(!cg.separator_has_data());
        BOOST_REQUIRE_EQUAL(cg.separator_held_segment_count(), 0u);
        BOOST_REQUIRE_EQUAL(read_segment_manager_metric("kept_segments"), 0u);
        BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), round + 1);
        auto read = read_mutation(ls, schema, cg.logstor_index(), m.decorated_key(), schema->full_slice()).get();
        BOOST_REQUIRE(read);
        assert_that(*read).is_equal_to(m);

        if (!injected) {
            break;
        }
    }
}

// Checks a separator task against a failed allocation at each of its allocation points up to the
// point where the allocation of the separator buffer of the group waits for the pool, one point in
// each round. A write that fails while that allocation waits runs again, and it must not start a
// second allocation of a buffer, because the group can keep only one buffer.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_task_survives_allocation_failures_while_a_buffer_allocation_waits) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);
    // Each round adds one segment to the group, and the checks count the segments, so no compaction
    // may merge them.
    auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    // The test takes all the buffers of the pool of separator buffers, so that the allocation of the
    // buffer of the group waits. A wait injection cannot hold the allocation here, because the wait
    // of an injection allocates in a function that must not fail.
    std::vector<owned_write_buffer> pool_buffers;
    auto give_back_pool_buffers = [&pool_buffers] {
        for (auto& buf : pool_buffers) {
            buf->close().get();
        }
        pool_buffers.clear();
    };
    auto give_back = seastar::defer([&give_back_pool_buffers] noexcept { give_back_pool_buffers(); });

    // The first injection holds each task before its first step, so that the failed allocation is
    // one of the task and not one of the write.
    // The second injection counts the ends of the backoffs of the separator retries.
    constexpr std::string_view task_wait = "logstor_separator_task_wait";
    constexpr std::string_view retry_resumed = "logstor_separator_retry_resumed";
    auto& injector = utils::get_local_injector();
    injector.enable(task_wait);
    injector.enable(retry_resumed);
    auto disable = seastar::defer([&injector, task_wait, retry_resumed] noexcept {
        injector.disable(task_wait);
        injector.disable(retry_resumed);
    });
    // Returns the failed attempts of all the separator retries, because all of them end their
    // backoffs in the same injection.
    auto separator_failures = [] {
        return uint64_t(read_segment_manager_metric("separator_task_failures") + read_segment_manager_metric("separator_flush_failures"));
    };

    auto& alloc_injector = memory::local_failure_injector();
    auto cancel = seastar::defer([&alloc_injector] noexcept { alloc_injector.cancel(); });
    for (uint64_t round = 0; ; ++round) {
        const auto pool_capacity = size_t(read_segment_manager_metric("separator_buffer_pool_capacity"));
        while (pool_buffers.size() < pool_capacity) {
            pool_buffers.push_back(ls.get_compaction_manager().allocate_separator_buffer().get());
        }

        auto m = make_kv_mutation(schema, seastar::format("pk{}", round), "separator-value");
        ls.write(m, cg.target(), db::no_timeout).get();
        BOOST_REQUIRE(eventually_true([&] { return injector.waiters(task_wait) == 1; }));

        const auto pool_waits_before = read_segment_manager_metric("separator_buffer_allocation_waits");
        const auto failures_before = separator_failures();
        const auto resumes_before = injector.enter_count(retry_resumed);

        alloc_injector.fail_after(round);
        injector.receive_message(task_wait);
        // The loop ends when an allocation of the buffer waits for the pool and no retry waits for
        // its backoff, so a second allocation of a buffer, if a retry starts one, also waits.
        // A retry waits for its backoff while the failures are more than the ends of the backoffs.
        // The two counts only increase, so the result does not depend on when the loop reads them.
        // The loop makes no allocation that can fail, so the failed allocation is one of the task.
        while (true) {
            {
                // The read of a metric allocates.
                memory::scoped_critical_alloc_section metric_reads;
                const auto failures = separator_failures() - failures_before;
                const auto resumes = injector.enter_count(retry_resumed) - resumes_before;
                if (failures == resumes
                        && read_segment_manager_metric("separator_buffer_allocation_waits") > pool_waits_before) {
                    break;
                }
            }
            seastar::thread::yield();
        }
        const bool injected = alloc_injector.failed();
        alloc_injector.cancel();
        testlog.debug("round {}: injected {}", round, injected);

        // Each allocation that waits gets a buffer now. A second allocation for the group ends in
        // an internal error.
        give_back_pool_buffers();
        BOOST_REQUIRE(eventually_true([&] { return cg.separator_has_data(); }));

        ls.flush_to_separator().get();
        cg.flush_separator().get();
        BOOST_REQUIRE(!cg.separator_has_data());
        BOOST_REQUIRE_EQUAL(cg.separator_held_segment_count(), 0u);
        BOOST_REQUIRE_EQUAL(read_segment_manager_metric("kept_segments"), 0u);
        BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), round + 1);
        auto read = read_mutation(ls, schema, cg.logstor_index(), m.decorated_key(), schema->full_slice()).get();
        BOOST_REQUIRE(read);
        assert_that(*read).is_equal_to(m);

        if (!injected) {
            break;
        }
    }
}

// Checks that the stop of logstor ends the retry of a separator flush, so that the stop does not
// wait for a flush that keeps failing. The flush keeps the segment of its record, and recovery
// separates the record at the next start.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_flush_retry_ends_when_logstor_stops) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    constexpr std::string_view failure = "fail_flush_separator_buffer";
    auto& injector = utils::get_local_injector();
    injector.enable(failure);
    auto disable = seastar::defer([&injector, failure] noexcept { injector.disable(failure); });

    ls.write(make_kv_mutation(schema, "pk0", "separator-value"), cg.target(), db::no_timeout).get();
    ls.flush_to_separator().get();

    auto flush = cg.flush_separator();
    BOOST_REQUIRE(eventually_true([&] { return injector.enter_count(failure) >= 2; }));
    BOOST_REQUIRE(!flush.available());

    ls.stop().get();
    BOOST_REQUIRE_THROW(flush.get(), std::runtime_error);
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 0u);
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("kept_segments"), 1u);
}

// Checks that a discard of the separator buffers waits for at most the flush in flight. A
// flush_separator() call that waits for the same flush resumes first, and it must not start a flush
// of the other buffer before the discard ends, because writes to the group could then start one
// flush after another and keep the discard waiting.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_discard_waits_for_at_most_the_flush_in_flight) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    constexpr std::string_view flush_wait = "logstor_separator_flush_wait";
    auto& injector = utils::get_local_injector();
    injector.enable(flush_wait);
    auto disable = seastar::defer([&injector, flush_wait] noexcept { injector.disable(flush_wait); });

    auto write_to_separator_buffer = [&] (const mutation& m) {
        ls.write(m, cg.target(), db::no_timeout).get();
        ls.flush_to_separator().get();
    };

    // The first flush takes the first record, and it waits at the injection.
    auto m0 = make_kv_mutation(schema, "pk0", "value0");
    write_to_separator_buffer(m0);
    auto first_flush = cg.flush_separator();
    BOOST_REQUIRE(eventually_true([&] { return injector.waiters(flush_wait) == 1; }));

    // The second record goes into the other buffer. The second flush and then the hold wait for
    // the first flush.
    auto m1 = make_kv_mutation(schema, "pk1", "value1");
    write_to_separator_buffer(m1);
    const auto m1_location = lookup_location(cg.logstor_index(), make_index_key(*schema, m1.decorated_key()), *schema);
    BOOST_REQUIRE(m1_location);
    auto second_flush = cg.flush_separator();
    auto hold = cg.hold_separator();
    BOOST_REQUIRE(!second_flush.available());
    BOOST_REQUIRE(!hold.available());

    // The first flush has a free segment, so it writes the first record although the hold requested
    // the abort. The hold starts with no other message, so it waits for no other flush.
    injector.receive_message(flush_wait);
    auto held = hold.get();
    for (int i = 0; i < 100; ++i) {
        seastar::thread::yield();
    }
    BOOST_CHECK_EQUAL(injector.waiters(flush_wait), 0u);
    BOOST_CHECK(!second_flush.available());
    auto source_segments = discard_separator(std::move(held));
    // The first flush call waits for the end of the hold too.
    first_flush.get();
    BOOST_REQUIRE(!cg.separator_has_data());
    BOOST_REQUIRE_EQUAL(source_segments.size(), 1u);
    BOOST_REQUIRE_EQUAL(source_segments.front().ref().id().value, m1_location->segment.value);
    source_segments.clear();

    // The second flush starts a flush of the empty buffers after the discard, which writes nothing.
    BOOST_REQUIRE(eventually_true([&] { return injector.waiters(flush_wait) == 1; }));
    injector.receive_message(flush_wait);
    second_flush.get();
    BOOST_CHECK_EQUAL(injector.enter_count(flush_wait), 2u);
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 1u);
}

// Checks that a discard of the separator buffers ends a flush that keeps failing. The guard of the
// source segment goes to the caller of the discard, the end of the flush does not count as a
// failure, and the flush call completes with no error.
// A later flush of the group succeeds, because the group does not keep the failure of the flush
// that the discard ended.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_discard_ends_a_flush_that_keeps_failing) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    constexpr std::string_view failure = "fail_flush_separator_buffer";
    auto& injector = utils::get_local_injector();
    injector.enable(failure);
    auto disable = seastar::defer([&injector, failure] noexcept { injector.disable(failure); });

    auto m0 = make_kv_mutation(schema, "pk0", "value0");
    ls.write(m0, cg.target(), db::no_timeout).get();
    ls.flush_to_separator().get();
    const auto location = lookup_location(cg.logstor_index(), make_index_key(*schema, m0.decorated_key()), *schema);
    BOOST_REQUIRE(location);

    auto flush = cg.flush_separator();
    BOOST_REQUIRE(eventually_true([&] { return read_segment_manager_metric("separator_flush_failures") >= 2; }));
    BOOST_REQUIRE(!flush.available());

    const auto failures = read_segment_manager_metric("separator_flush_failures");
    auto source_segments = discard_separator(cg.hold_separator().get());
    flush.get();
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("separator_flush_failures"), failures);
    BOOST_REQUIRE(!cg.separator_has_data());
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 0u);
    BOOST_REQUIRE_EQUAL(source_segments.size(), 1u);
    BOOST_REQUIRE_EQUAL(source_segments.front().ref().id().value, location->segment.value);
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("kept_segments"), 0u);

    injector.disable(failure);
    write_and_flush_segment(ls, cg, make_kv_mutation(schema, "pk1", "value1"));
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 1u);
}

// Checks that a hold of the separator flushes that ends without a discard loses no record. The hold
// ends a flush that keeps failing, and the end of the hold starts that flush again.
// A flush_separator() call that waited before the hold or that comes during the hold must not return
// before the records are in a segment of the group.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_hold_without_a_discard_flushes_the_records) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);
    auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    constexpr std::string_view failure = "fail_flush_separator_buffer";
    auto& injector = utils::get_local_injector();
    injector.enable(failure);
    auto disable = seastar::defer([&injector, failure] noexcept { injector.disable(failure); });

    auto write_to_separator_buffer = [&] (const mutation& m) {
        ls.write(m, cg.target(), db::no_timeout).get();
        ls.flush_to_separator().get();
    };

    write_to_separator_buffer(make_kv_mutation(schema, "pk0", "value0"));
    auto flush_before_hold = cg.flush_separator();
    BOOST_REQUIRE(eventually_true([&] { return injector.enter_count(failure) > 0; }));

    std::optional<logstor_group::separator_hold> hold(cg.hold_separator().get());
    auto flush_of_held_buffer = cg.flush_separator();
    write_to_separator_buffer(make_kv_mutation(schema, "pk1", "value1"));
    auto flush_of_active_buffer = cg.flush_separator();
    // A flush attempt during the hold would succeed now.
    injector.disable(failure);
    for (int i = 0; i < 100; ++i) {
        seastar::thread::yield();
    }
    // A failed check does not stop the test, because the calls use the group.
    BOOST_CHECK(!flush_before_hold.available());
    BOOST_CHECK(!flush_of_held_buffer.available());
    BOOST_CHECK(!flush_of_active_buffer.available());
    BOOST_CHECK_EQUAL(cg.logstor_segments().segment_count(), 0u);

    hold.reset();
    flush_before_hold.get();
    flush_of_held_buffer.get();
    BOOST_CHECK_GE(cg.logstor_segments().segment_count(), 1u);
    flush_of_active_buffer.get();
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 2u);
    BOOST_REQUIRE(!cg.separator_has_data());
    BOOST_REQUIRE_EQUAL(cg.separator_held_segment_count(), 0u);
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("kept_segments"), 0u);
    require_recovery_matches(ls, schema, cg.logstor_index());
}

// Checks a second hold of the separator flushes, for example the one of an erase that is tried again.
// The first hold ends without a discard, so the flush that it ended starts again and keeps failing.
// The second hold must end that flush too, and its discard must drop the records of both buffers.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_second_hold_ends_the_flush_that_the_first_hold_restarted) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    constexpr std::string_view failure = "fail_flush_separator_buffer";
    auto& injector = utils::get_local_injector();
    injector.enable(failure);
    auto disable = seastar::defer([&injector, failure] noexcept { injector.disable(failure); });

    auto write_to_separator_buffer = [&] (const mutation& m) {
        ls.write(m, cg.target(), db::no_timeout).get();
        ls.flush_to_separator().get();
    };

    write_to_separator_buffer(make_kv_mutation(schema, "pk0", "value0"));
    auto flush = cg.flush_separator();
    BOOST_REQUIRE(eventually_true([&] { return injector.enter_count(failure) > 0; }));

    {
        auto first_hold = cg.hold_separator().get();
    }
    const auto attempts = injector.enter_count(failure);
    BOOST_REQUIRE(eventually_true([&] { return injector.enter_count(failure) > attempts; }));
    BOOST_REQUIRE(!flush.available());
    write_to_separator_buffer(make_kv_mutation(schema, "pk1", "value1"));

    auto source_segments = discard_separator(cg.hold_separator().get());
    flush.get();
    // Each buffer had one record.
    BOOST_REQUIRE_EQUAL(source_segments.size(), 2u);
    BOOST_REQUIRE(!cg.separator_has_data());
    BOOST_REQUIRE_EQUAL(cg.separator_held_segment_count(), 0u);
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 0u);
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("kept_segments"), 0u);

    // The group flushes new records after the discard.
    injector.disable(failure);
    write_and_flush_segment(ls, cg, make_kv_mutation(schema, "pk2", "value2"));
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 1u);
}

// Checks a stop of the table during a hold of the separator flushes that ends without a discard. The
// flush that starts again at the end of the hold fails because the table stopped, so its records are
// in no segment of the group. The flush_separator() calls must report that failure, and the source
// segment of the records is kept.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_flush_reports_a_table_stop_during_a_hold) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    constexpr std::string_view failure = "fail_flush_separator_buffer";
    auto& injector = utils::get_local_injector();
    injector.enable(failure);
    auto disable = seastar::defer([&injector, failure] noexcept { injector.disable(failure); });

    ls.write(make_kv_mutation(schema, "pk0", "value0"), cg.target(), db::no_timeout).get();
    ls.flush_to_separator().get();
    auto flush = cg.flush_separator();
    BOOST_REQUIRE(eventually_true([&] { return injector.enter_count(failure) > 0; }));

    {
        auto hold = cg.hold_separator().get();
        BOOST_REQUIRE(cg.separator_has_data());
        cg.set_table_stopped();
    }

    BOOST_REQUIRE_THROW(flush.get(), std::runtime_error);
    BOOST_REQUIRE_THROW(cg.flush_separator().get(), std::runtime_error);
    BOOST_REQUIRE(!cg.separator_has_data());
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 0u);
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("kept_segments"), 1u);
}

// Checks a discard of the separator buffers against a failed allocation at each of its allocation
// points, one point in each round. In each round, a flush that keeps failing holds one record, and
// the active buffer holds another record.
// A discard that fails leaves both records in the group, so a later flush writes them to segments of
// the group. No round keeps a segment.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_discard_survives_allocation_failures) {
    // Only an allocation in the scheduling group of the test fails, see
    // test_logstor_separator_flush_survives_allocation_failures.
    auto sg = create_scheduling_group("logstor_test", 100).get();
    auto destroy_sg = seastar::defer([&sg] noexcept { destroy_scheduling_group(sg).get(); });
    auto fail_in_group = [sg] {
        if (current_scheduling_group() == sg) {
            throw std::bad_alloc();
        }
    };

    // The cache is created in the main group, because the destruction of its cache tracker does not
    // wait for the worker fibers of the tracker, and no fiber may be left in `sg` when the test
    // destroys it.
    shared_logstor_cache cache;

    seastar::async(thread_attributes{.sched_group = sg}, [&] {
        auto schema = make_kv_schema();
        tmpdir dir;

        test_table_catalog no_tables;
        logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
        ls.do_recovery().get();
        ls.start().get();
        auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

        test_logstor_group cg(schema, ls);

        constexpr std::string_view failure = "fail_flush_separator_buffer";
        auto& injector = utils::get_local_injector();
        auto disable = seastar::defer([&injector, failure] noexcept { injector.disable(failure); });

        auto& alloc_injector = memory::local_failure_injector();
        auto cancel = seastar::defer([&alloc_injector] noexcept { alloc_injector.cancel(); });
        // Only a build with allocation failure injection reads the count.
        [[maybe_unused]] size_t failed_discards = 0;
        for (uint64_t round = 0; ; ++round) {
            auto write_to_separator_buffer = [&] (const mutation& m) {
                ls.write(m, cg.target(), db::no_timeout).get();
                ls.flush_to_separator().get();
            };

            injector.enable(failure);
            const auto failures_before = read_segment_manager_metric("separator_flush_failures");
            auto flushing = make_kv_mutation(schema, seastar::format("pk{}-flushing", round), "value");
            write_to_separator_buffer(flushing);
            auto flush = cg.flush_separator();
            BOOST_REQUIRE(eventually_true([&] { return read_segment_manager_metric("separator_flush_failures") > failures_before; }));
            auto active = make_kv_mutation(schema, seastar::format("pk{}-active", round), "value");
            write_to_separator_buffer(active);

            separator_source_segments source_segments;
            bool discard_failed = false;
            try {
                alloc_injector.run_with_callback(fail_in_group, [&] {
                    alloc_injector.fail_after(round);
                    auto hold = cg.hold_separator().get();
                    source_segments = hold.discard().get();
                });
            } catch (const std::bad_alloc&) {
                discard_failed = true;
            }
            const bool injected = alloc_injector.failed();
            alloc_injector.cancel();
            testlog.debug("round {}: injected {}, discard failed {}", round, injected, discard_failed);

            injector.disable(failure);
            flush.get();
            if (discard_failed) {
                ++failed_discards;
                cg.flush_separator().get();
                for (const auto& m : {flushing, active}) {
                    auto read = read_mutation(ls, schema, cg.logstor_index(), m.decorated_key(), schema->full_slice()).get();
                    BOOST_REQUIRE(read);
                    assert_that(*read).is_equal_to(m);
                }
                BOOST_REQUIRE_GT(cg.logstor_segments().segment_count(), 0u);
            }
            BOOST_REQUIRE(!cg.separator_has_data());
            BOOST_REQUIRE_EQUAL(cg.separator_held_segment_count(), 0u);

            // The guards can be cancelled only when the index does not point at the records.
            cg.logstor_index().erase(dht::token_range()).get();
            cg.logstor_index().await_read_guards().get();
            for (auto& guards : source_segments) {
                BOOST_REQUIRE_EQUAL(guards.empty(), discard_failed);
                for (auto& guard : guards) {
                    guard.cancel();
                }
            }
            BOOST_REQUIRE_EQUAL(read_segment_manager_metric("kept_segments"), 0u);
            BOOST_REQUIRE_EQUAL(read_segment_manager_metric("separator_buffers_in_use"), 0u);

            if (!injected) {
                break;
            }
        }
#ifdef SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION
        BOOST_REQUIRE_GT(failed_discards, 0u);
#endif
    }).get();
}

#endif // SCYLLA_ENABLE_ERROR_INJECTION

// Checks a separator flush against a failed allocation at each of its allocation points, one point
// in each round. The flush call succeeds, or it fails and the next call succeeds. In both cases the
// record is in a segment of the group, and no segment is kept.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_flush_survives_allocation_failures) {
    // The store and the flush run in a scheduling group of their own, and only an allocation in this
    // group fails.
    // A failed allocation in the main group can end the process, because the fiber of the reactor that
    // submits a disk write again allocates in a noexcept function.
    auto sg = create_scheduling_group("logstor_test", 100).get();
    auto destroy_sg = seastar::defer([&sg] noexcept { destroy_scheduling_group(sg).get(); });
    auto fail_in_group = [sg] {
        if (current_scheduling_group() == sg) {
            throw std::bad_alloc();
        }
    };

    // The cache is created in the main group. Each mutation cleaner of its tracker starts a worker
    // fiber in the scheduling group that it is created in, and the destruction of the tracker does
    // not wait for the fibers to end. destroy_scheduling_group() frees the task queue of the group
    // even when tasks are still queued in it, and the reactor then uses the freed queue.
    shared_logstor_cache cache;

    seastar::async(thread_attributes{.sched_group = sg}, [&] {
        auto schema = make_kv_schema();
        tmpdir dir;

        test_table_catalog no_tables;
        logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
        ls.do_recovery().get();
        ls.start().get();
        auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

        test_logstor_group cg(schema, ls);
        // Each round adds one segment to the group, and the checks count the segments, so no compaction
        // may merge them.
        auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();

        auto& alloc_injector = memory::local_failure_injector();
        auto cancel = seastar::defer([&alloc_injector] noexcept { alloc_injector.cancel(); });
        for (uint64_t round = 0; ; ++round) {
            auto m = make_kv_mutation(schema, seastar::format("pk{}", round), "separator-value");
            ls.write(m, cg.target(), db::no_timeout).get();
            ls.flush_to_separator().get();

            bool call_failed = false;
            try {
                alloc_injector.run_with_callback(fail_in_group, [&] {
                    alloc_injector.fail_after(round);
                    cg.flush_separator().get();
                });
            } catch (const std::bad_alloc&) {
                call_failed = true;
            }
            const bool injected = alloc_injector.failed();
            alloc_injector.cancel();
            testlog.debug("round {}: injected {}, call failed {}", round, injected, call_failed);
            if (call_failed) {
                cg.flush_separator().get();
            }

            BOOST_REQUIRE(!cg.separator_has_data());
            BOOST_REQUIRE_EQUAL(cg.separator_held_segment_count(), 0u);
            BOOST_REQUIRE_EQUAL(read_segment_manager_metric("kept_segments"), 0u);
            BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), round + 1);
            auto read = read_mutation(ls, schema, cg.logstor_index(), m.decorated_key(), schema->full_slice()).get();
            BOOST_REQUIRE(read);
            assert_that(*read).is_equal_to(m);

            if (!injected) {
                break;
            }
        }
    }).get();
}

// The live bytes of a segment set are maintained as segments are linked, freed from and unlinked,
// rather than computed by walking it, so every one of those paths has to keep them in step with the
// segments the set actually holds.
SEASTAR_THREAD_TEST_CASE(test_logstor_segment_set_live_bytes) {
    constexpr uint64_t segment_size = 128 * 1024;
    constexpr size_t record_size = 1024;

    // Descriptors are intrusively linked into the sets, so they must keep their addresses, and every
    // set must be destroyed before them.
    std::deque<segment_descriptor> descs;
    segment_set segments{segment_size};

    auto add_segment = [&] (segment_set& set, size_t live_records) -> segment_descriptor& {
        auto& desc = descs.emplace_back();
        desc.reset(segment_size);
        desc.on_write(live_records * record_size, live_records);
        set.add_segment(desc);
        return desc;
    };

    // An empty set holds nothing.
    BOOST_REQUIRE_EQUAL(segments.live_record_bytes(), 0);

    // A segment joins with the records it already holds.
    auto& sparse = add_segment(segments, 1);
    auto& dense = add_segment(segments, 16);
    BOOST_REQUIRE_EQUAL(segments.live_record_bytes(), 17 * record_size);

    // Freeing records takes off exactly the space they gave back.
    dense.on_free(6 * record_size, 6);
    segments.update_segment(dense, 6 * record_size);
    BOOST_REQUIRE_EQUAL(segments.live_record_bytes(), 11 * record_size);

    // Merging hands the segments over together with their live bytes.
    segment_set other{segment_size};
    other.merge(segments).get();
    BOOST_REQUIRE_EQUAL(segments.live_record_bytes(), 0);
    BOOST_REQUIRE_EQUAL(other.live_record_bytes(), 11 * record_size);

    // Removing a segment takes its bytes out of the set.
    other.remove_segment(sparse);
    BOOST_REQUIRE_EQUAL(other.live_record_bytes(), 10 * record_size);

    other.clear();
    BOOST_REQUIRE_EQUAL(other.live_record_bytes(), 0);
}

// A move of a segment to another set fails when that set cannot grow. The segment must then stay in
// its set, because nothing compacts, streams or frees a segment that no set holds.
SEASTAR_THREAD_TEST_CASE(test_logstor_segment_set_move_survives_allocation_failures) {
    constexpr uint64_t segment_size = 128 * 1024;
    constexpr size_t record_size = 1024;
    // The target set grows several times while it takes this many segments.
    constexpr size_t segment_count = 40;

    // Descriptors are intrusively linked into the sets, so they must keep their addresses, and every
    // set must be destroyed before them.
    std::deque<segment_descriptor> descs;
    segment_set source{segment_size};
    segment_set target{segment_size};
    for (size_t i = 0; i < segment_count; ++i) {
        auto& desc = descs.emplace_back();
        desc.reset(segment_size);
        desc.on_write((i + 1) * record_size, i + 1);
        source.add_segment(desc);
    }

    size_t failed_moves = 0;
    for (auto& desc : descs) {
        const auto source_count = source.segment_count();
        const auto source_bytes = source.live_record_bytes();
        const auto target_count = target.segment_count();
        const auto target_bytes = target.live_record_bytes();
        const auto desc_bytes = desc.record_bytes(segment_size);

        memory::with_allocation_failures([&] {
            try {
                target.move_segment_from(source, desc);
            } catch (const std::bad_alloc&) {
                ++failed_moves;
                BOOST_REQUIRE(desc.owner == &source);
                BOOST_REQUIRE_EQUAL(desc.ref_count, 1);
                BOOST_REQUIRE_EQUAL(source.segment_count(), source_count);
                BOOST_REQUIRE_EQUAL(source.live_record_bytes(), source_bytes);
                BOOST_REQUIRE_EQUAL(target.segment_count(), target_count);
                BOOST_REQUIRE_EQUAL(target.live_record_bytes(), target_bytes);
                throw;
            }
        });

        BOOST_REQUIRE(desc.owner == &target);
        BOOST_REQUIRE_EQUAL(desc.ref_count, 1);
        BOOST_REQUIRE_EQUAL(source.segment_count(), source_count - 1);
        BOOST_REQUIRE_EQUAL(source.live_record_bytes(), source_bytes - desc_bytes);
        BOOST_REQUIRE_EQUAL(target.segment_count(), target_count + 1);
        BOOST_REQUIRE_EQUAL(target.live_record_bytes(), target_bytes + desc_bytes);
    }
#ifdef SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION
    BOOST_REQUIRE_GT(failed_moves, 0);
#endif
    BOOST_REQUIRE(source.empty());
    BOOST_REQUIRE_EQUAL(target.stats().live_record_bytes, target.recompute_stats_for_test().live_record_bytes);
}

#ifdef SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION

// Checks that a segment set keeps the rooms of reserve_room() free while it gets other segments, so
// that the add of a segment in a room makes no allocation. The test holds two rooms at one time,
// because a set can have a room for each of two writes that run at the same time.
// The counts of the other segments include the sizes at which the list of the set is full, while
// the list is smaller than one chunk and at the end of its first chunk.
SEASTAR_THREAD_TEST_CASE(test_logstor_segment_set_keeps_reserved_rooms_free) {
    constexpr uint64_t segment_size = 128 * 1024;
    constexpr size_t chunk_capacity = utils::chunked_vector<segment_descriptor*>::max_chunk_capacity();

    auto& alloc_injector = memory::local_failure_injector();
    auto cancel = seastar::defer([&alloc_injector] noexcept { alloc_injector.cancel(); });

    auto check = [&] (size_t other_segments) {
        // The set links its descriptors, so the set must be destroyed before them.
        std::deque<segment_descriptor> descs;
        segment_set segments{segment_size};
        auto new_segment = [&] () -> segment_descriptor& {
            auto& desc = descs.emplace_back();
            desc.reset(segment_size);
            return desc;
        };

        auto first_room = segments.reserve_room();
        for (size_t i = 0; i < other_segments / 2; ++i) {
            segments.add_segment(new_segment());
        }
        auto second_room = segments.reserve_room();
        for (size_t i = other_segments / 2; i < other_segments; ++i) {
            segments.add_segment(new_segment());
        }

        auto& first = new_segment();
        auto& second = new_segment();
        // The add in a room is noexcept, so an allocation in it ends the test with std::terminate.
        alloc_injector.fail_after(0);
        segments.add_segment(first, std::move(first_room));
        segments.add_segment(second, std::move(second_room));
        const bool injected = alloc_injector.failed();
        alloc_injector.cancel();
        BOOST_REQUIRE(!injected);
        BOOST_REQUIRE_EQUAL(segments.segment_count(), other_segments + 2);
    };

    for (size_t other_segments = 0; other_segments <= 70; ++other_segments) {
        check(other_segments);
    }
    for (size_t other_segments = chunk_capacity - 4; other_segments <= chunk_capacity + 2; ++other_segments) {
        check(other_segments);
    }
}

#endif // SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION

// A segment set does not walk its segments to get its statistics. It updates them when it links or
// unlinks a segment, and when a record is freed. Thus, each of these paths must keep the statistics
// equal to the segments in the set, and to the shard-wide statistics.
SEASTAR_THREAD_TEST_CASE(test_logstor_segment_set_stats) {
    constexpr uint64_t segment_size = 128 * 1024;
    // Each record frame fills one utilization bucket. Thus, a segment with n records has a
    // utilization of n/N, the upper limit of bucket n - 1. The limit is inclusive, so the segment
    // goes into bucket n - 1.
    constexpr size_t frame_size = segment_size / utilization_bucket_count;

    // The sets link the descriptors intrusively. Thus, the descriptors must not move, and all the
    // sets must be destroyed before the descriptors.
    std::deque<segment_descriptor> descs;
    shard_segment_totals shard;
    segment_set segments{segment_size, &shard};
    segment_set other{segment_size, &shard};

    auto add_segment = [&] (segment_set& set, size_t live_records) -> segment_descriptor& {
        auto& desc = descs.emplace_back();
        desc.reset(segment_size);
        desc.on_write(live_records * frame_size, live_records);
        set.add_segment(desc);
        return desc;
    };

    auto check_stats = [&] (const segment_set& set, uint64_t expected_segments, uint64_t expected_live_record_bytes) {
        const auto& stats = set.stats();
        BOOST_REQUIRE_EQUAL(stats.segment_count, expected_segments);
        BOOST_REQUIRE_EQUAL(stats.live_record_bytes, expected_live_record_bytes);
        BOOST_REQUIRE_EQUAL(set.live_record_bytes(), expected_live_record_bytes);
        // The maintained statistics must agree with the segments, for all the paths that changed
        // the set.
        BOOST_REQUIRE(set.recompute_stats_for_test() == stats);
        // Each segment of the set is in exactly one bucket.
        uint64_t counted = 0;
        for (auto count : stats.utilization) {
            counted += count;
        }
        BOOST_REQUIRE_EQUAL(counted, expected_segments);
    };

    // The shard statistics are the sum of the statistics of the two sets, after all operations.
    // Each operation also counts in `set_changes`, so that the compaction driver sees it.
    uint64_t last_set_changes = 0;
    auto check_shard = [&] {
        BOOST_REQUIRE_GT(shard.set_changes(), last_set_changes);
        last_set_changes = shard.set_changes();
        segment_stats expected;
        for (const auto* set : {&segments, &other}) {
            expected.segment_count += set->stats().segment_count;
            expected.live_record_bytes += set->stats().live_record_bytes;
            expected.dead_segments += set->stats().dead_segments;
            for (size_t i = 0; i < utilization_bucket_count; ++i) {
                expected.utilization[i] += set->stats().utilization[i];
            }
        }
        BOOST_REQUIRE(shard.stats() == expected);
    };

    auto bucket_of = [&] (const segment_set& set, size_t bucket) {
        return set.stats().utilization[bucket];
    };

    // An empty set has zero statistics.
    check_stats(segments, 0, 0);
    BOOST_REQUIRE(shard.stats() == segment_stats{});
    BOOST_REQUIRE_EQUAL(shard.set_changes(), 0);

    // A segment goes into the bucket of its utilization. A segment with a utilization of 1 goes
    // into the last bucket, not into a bucket after the end of the histogram.
    auto& sparse = add_segment(segments, 1);
    auto& full = add_segment(segments, utilization_bucket_count);
    check_stats(segments, 2, (utilization_bucket_count + 1) * frame_size);
    BOOST_REQUIRE_EQUAL(bucket_of(segments, 0), 1);
    BOOST_REQUIRE_EQUAL(bucket_of(segments, utilization_bucket_count - 1), 1);
    check_shard();

    // A free of records moves a segment down the histogram. The live record bytes decrease by
    // exactly the freed record bytes.
    constexpr size_t freed_records = utilization_bucket_count / 2;
    full.on_free(freed_records * frame_size, freed_records);
    segments.update_segment(full, freed_records * frame_size);
    check_stats(segments, 2, (freed_records + 1) * frame_size);
    BOOST_REQUIRE_EQUAL(bucket_of(segments, utilization_bucket_count - 1), 0);
    BOOST_REQUIRE_EQUAL(bucket_of(segments, freed_records - 1), 1);
    check_shard();

    // A segment whose last record is freed stays in bucket 0, so only the dead count shows it.
    sparse.on_free(frame_size, 1);
    segments.update_segment(sparse, frame_size);
    check_stats(segments, 2, freed_records * frame_size);
    BOOST_REQUIRE_EQUAL(bucket_of(segments, 0), 1);
    BOOST_REQUIRE_EQUAL(segments.stats().dead_segments, 1);
    check_shard();

    // A merge moves the segments and their statistics to the other set. The shard statistics do not
    // change.
    other.merge(segments).get();
    check_stats(segments, 0, 0);
    check_stats(other, 2, freed_records * frame_size);
    BOOST_REQUIRE_EQUAL(bucket_of(other, 0), 1);
    BOOST_REQUIRE_EQUAL(bucket_of(other, freed_records - 1), 1);
    BOOST_REQUIRE_EQUAL(other.stats().dead_segments, 1);
    check_shard();
    BOOST_REQUIRE_EQUAL(shard.stats().segment_count, 2);

    // A removal takes the segment and its bytes out of the set and out of the shard statistics.
    other.remove_segment(sparse);
    check_stats(other, 1, freed_records * frame_size);
    BOOST_REQUIRE_EQUAL(bucket_of(other, 0), 0);
    BOOST_REQUIRE_EQUAL(other.stats().dead_segments, 0);
    check_shard();

    other.clear();
    check_stats(other, 0, 0);
    check_shard();
    BOOST_REQUIRE(shard.stats() == segment_stats{});
    // 2 adds, 2 frees, 2 moves of a merge that each add and remove, 1 removal and 1 clear.
    BOOST_REQUIRE_EQUAL(shard.set_changes(), 10);
}

// The metric exports the utilization histogram as a Prometheus histogram. The buckets of a
// Prometheus histogram are cumulative, and the sum is the sum of the utilizations of the segments.
SEASTAR_THREAD_TEST_CASE(test_logstor_segment_utilization_histogram_export) {
    constexpr uint64_t segment_size = 128 * 1024;
    constexpr size_t frame_size = segment_size / utilization_bucket_count;

    auto add_segment = [&] (segment_stats& stats, uint64_t live_record_bytes) {
        stats.add_segment(live_record_bytes, utilization_bucket_of(live_record_bytes, segment_size));
    };

    // An empty histogram has zero values.
    const auto empty = to_metrics_histogram(segment_stats{}, segment_size);
    BOOST_REQUIRE_EQUAL(empty.buckets.size(), utilization_bucket_count);
    BOOST_REQUIRE_EQUAL(empty.sample_count, 0);
    BOOST_REQUIRE_EQUAL(empty.sample_sum, 0);
    for (const auto& bucket : empty.buckets) {
        BOOST_REQUIRE_EQUAL(bucket.count, 0);
    }

    // Two segments without live records go into the first bucket. One segment has a utilization of
    // 3/N, the upper limit of bucket 2. The limit is inclusive, so the segment goes into bucket 2. A
    // full segment goes into the last bucket.
    segment_stats stats;
    add_segment(stats, 0);
    add_segment(stats, 0);
    add_segment(stats, 3 * frame_size);
    add_segment(stats, segment_size);

    const auto hist = to_metrics_histogram(stats, segment_size);
    BOOST_REQUIRE_EQUAL(hist.buckets.size(), utilization_bucket_count);
    for (size_t i = 0; i < utilization_bucket_count; ++i) {
        // The limit of bucket i is the upper limit of its utilization range.
        BOOST_REQUIRE_EQUAL(hist.buckets[i].upper_bound, double(i + 1) / utilization_bucket_count);
        // Each bucket counts its segments and the segments of all the buckets before it.
        const uint64_t expected_count = i < 2 ? 2 : i < utilization_bucket_count - 1 ? 3 : 4;
        BOOST_REQUIRE_EQUAL(hist.buckets[i].count, expected_count);
    }
    BOOST_REQUIRE_EQUAL(hist.buckets.back().upper_bound, 1.0);
    BOOST_REQUIRE_EQUAL(hist.sample_count, 4);
    // The utilizations are 0, 0, 3 / utilization_bucket_count and 1. These values are exact in
    // binary floating point.
    BOOST_REQUIRE_EQUAL(hist.sample_sum, 3.0 / utilization_bucket_count + 1.0);
}

// The upper limit of a utilization bucket is inclusive, as in a Prometheus histogram. Thus, a
// segment with a utilization equal to the upper limit of a bucket goes into that bucket. A segment
// with one more live record byte goes into the next bucket.
SEASTAR_THREAD_TEST_CASE(test_logstor_utilization_bucket_limits) {
    constexpr uint64_t segment_size = 128 * 1024;
    constexpr uint64_t bucket_size = segment_size / utilization_bucket_count;

    // A segment without live records goes into the first bucket.
    BOOST_REQUIRE_EQUAL(utilization_bucket_of(0, segment_size), 0);
    BOOST_REQUIRE_EQUAL(utilization_bucket_of(1, segment_size), 0);

    for (size_t i = 0; i < utilization_bucket_count; ++i) {
        const uint64_t limit = (i + 1) * bucket_size;
        BOOST_REQUIRE_EQUAL(utilization_bucket_of(limit - 1, segment_size), i);
        BOOST_REQUIRE_EQUAL(utilization_bucket_of(limit, segment_size), i);
        if (i + 1 < utilization_bucket_count) {
            BOOST_REQUIRE_EQUAL(utilization_bucket_of(limit + 1, segment_size), i + 1);
        }
    }

    // A full segment goes into the last bucket.
    BOOST_REQUIRE_EQUAL(utilization_bucket_of(segment_size, segment_size), utilization_bucket_count - 1);

    // The limits also apply when the segment size is not a multiple of the bucket count.
    constexpr uint64_t odd_segment_size = 1000;
    for (uint64_t live_record_bytes = 0; live_record_bytes <= odd_segment_size; ++live_record_bytes) {
        const auto bucket = utilization_bucket_of(live_record_bytes, odd_segment_size);
        // The utilization is not more than the upper limit of the bucket.
        BOOST_REQUIRE_LE(live_record_bytes * utilization_bucket_count, (bucket + 1) * odd_segment_size);
        // The utilization is more than the lower limit of the bucket, except in the first bucket.
        if (bucket > 0) {
            BOOST_REQUIRE_GT(live_record_bytes * utilization_bucket_count, bucket * odd_segment_size);
        }
    }
}

SEASTAR_THREAD_TEST_CASE(test_logstor_group_compaction_rewrites_live_records) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);
    auto setup_guard = std::make_optional(ls.get_compaction_manager().disable_compaction(cg).get());

    auto pk0_v0 = make_kv_mutation(schema, "pk0", "v0", api::timestamp_type(1));
    auto pk1_v0 = make_kv_mutation(schema, "pk1", "v1", api::timestamp_type(2));
    auto pk2_v0 = make_kv_mutation(schema, "pk2", "v2", api::timestamp_type(3));
    auto pk0_v1 = make_kv_mutation(schema, "pk0", "v0-new", api::timestamp_type(4));
    auto pk1_v1 = make_kv_mutation(schema, "pk1", "v1-new", api::timestamp_type(5));

    write_and_flush_segment(ls, cg, pk0_v0);
    write_and_flush_segment(ls, cg, pk1_v0);
    write_and_flush_segment(ls, cg, pk2_v0);

    const auto pk0 = make_index_key(*schema, pk0_v1.decorated_key());
    const auto pk1 = make_index_key(*schema, pk1_v1.decorated_key());
    const auto pk2 = make_index_key(*schema, pk2_v0.decorated_key());

    auto stale_pk0_location = lookup_location(cg.logstor_index(), pk0, *schema);
    auto stale_pk1_location = lookup_location(cg.logstor_index(), pk1, *schema);

    BOOST_REQUIRE(stale_pk0_location);
    BOOST_REQUIRE(stale_pk1_location);

    write_and_flush_segment(ls, cg, pk0_v1);
    write_and_flush_segment(ls, cg, pk1_v1);

    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 5u);

    auto live_pk0_before = lookup_location(cg.logstor_index(), pk0, *schema);
    auto live_pk1_before = lookup_location(cg.logstor_index(), pk1, *schema);
    auto live_pk2_before = lookup_location(cg.logstor_index(), pk2, *schema);

    BOOST_REQUIRE(live_pk0_before);
    BOOST_REQUIRE(live_pk1_before);
    BOOST_REQUIRE(live_pk2_before);

    const auto old_segment_ids = segment_ids(ls, cg);
    BOOST_REQUIRE_EQUAL(old_segment_ids.size(), 5u);

    setup_guard.reset();
    ls.get_compaction_manager().submit(cg);
    auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    const auto new_segment_ids = segment_ids(ls, cg);
    BOOST_REQUIRE_EQUAL(new_segment_ids.size(), 1u);

    auto live_pk0_after = lookup_location(cg.logstor_index(), pk0, *schema);
    auto live_pk1_after = lookup_location(cg.logstor_index(), pk1, *schema);
    auto live_pk2_after = lookup_location(cg.logstor_index(), pk2, *schema);

    BOOST_REQUIRE(live_pk0_after);
    BOOST_REQUIRE(live_pk1_after);
    BOOST_REQUIRE(live_pk2_after);

    BOOST_REQUIRE(*live_pk0_after != *live_pk0_before);
    BOOST_REQUIRE(*live_pk1_after != *live_pk1_before);
    BOOST_REQUIRE(*live_pk2_after != *live_pk2_before);

    BOOST_REQUIRE(new_segment_ids.contains(live_pk0_after->segment));
    BOOST_REQUIRE(new_segment_ids.contains(live_pk1_after->segment));
    BOOST_REQUIRE(new_segment_ids.contains(live_pk2_after->segment));

    for (const auto old_segment_id : old_segment_ids) {
        BOOST_REQUIRE(!new_segment_ids.contains(old_segment_id));
    }

    BOOST_REQUIRE(!new_segment_ids.contains(stale_pk0_location->segment));
    BOOST_REQUIRE(!new_segment_ids.contains(stale_pk1_location->segment));

    auto actual_pk0 = read_mutation(ls, schema, cg.logstor_index(), pk0_v1.decorated_key(), schema->full_slice()).get();
    auto actual_pk1 = read_mutation(ls, schema, cg.logstor_index(), pk1_v1.decorated_key(), schema->full_slice()).get();
    auto actual_pk2 = read_mutation(ls, schema, cg.logstor_index(), pk2_v0.decorated_key(), schema->full_slice()).get();

    BOOST_REQUIRE(actual_pk0);
    BOOST_REQUIRE(actual_pk1);
    BOOST_REQUIRE(actual_pk2);

    assert_that(*actual_pk0).is_equal_to(pk0_v1);
    assert_that(*actual_pk1).is_equal_to(pk1_v1);
    assert_that(*actual_pk2).is_equal_to(pk2_v0);

    // Scan all segments after compaction and verify they contain exactly the live records.
    // Live records (pk0_v1 ts=4, pk1_v1 ts=5, pk2_v0 ts=3) must appear exactly once;
    // overwritten records (pk0_v0 ts=1, pk1_v0 ts=2) must not appear at all.
    auto record_counts = count_records_by_timestamp(ls, new_segment_ids);

    // Each live record appears exactly once.
    BOOST_REQUIRE_EQUAL(record_counts[api::timestamp_type(3)], 1u); // pk2_v0 - untouched
    BOOST_REQUIRE_EQUAL(record_counts[api::timestamp_type(4)], 1u); // pk0_v1 - latest version
    BOOST_REQUIRE_EQUAL(record_counts[api::timestamp_type(5)], 1u); // pk1_v1 - latest version

    // Overwritten records do not appear.
    BOOST_REQUIRE_EQUAL(record_counts.count(api::timestamp_type(1)), 0u); // pk0_v0 - stale
    BOOST_REQUIRE_EQUAL(record_counts.count(api::timestamp_type(2)), 0u); // pk1_v0 - stale
}

// Checks that a compaction completes when the writes left free only the compaction reserve of the
// segment pool, and the compaction needs more output segments than that. A compaction that freed
// its input segments only when it ended would take the whole reserve and then wait for ever for a
// segment that only its own end could free.
SEASTAR_THREAD_TEST_CASE(test_logstor_compaction_needing_more_outputs_than_the_reserve_completes) {
    auto schema = make_kv_schema();
    tmpdir dir;

    constexpr size_t segment_size = 128 * 1024;
    constexpr size_t segment_count = 512;
    auto cfg = make_test_logstor_config(dir.path(), logstor_params{
        .segment_size = segment_size,
        .disk_size = segment_count * segment_size,
    });

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(std::move(cfg), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);
    // No compaction runs before the test submits one.
    auto setup_guard = std::make_optional(ls.get_compaction_manager().disable_compaction(cg).get());
    auto& sm = ls.get_segment_manager();
    auto free_segments = [&] {
        return segment_count - sm.get_usage().segment_bytes_in_use / segment_size;
    };
    // The compaction reserve, and the few segments that a write holds besides it.
    constexpr size_t setup_free_segments = compaction_segment_reserve + 4;

    // Four records fill most of a segment, and a fifth does not fit, so each segment of the group
    // holds the four records that one write_and_flush_segment() writes.
    constexpr size_t records_per_segment = 4;
    const sstring value(29 * 1024, 'x');
    auto make_record = [&] (size_t key, api::timestamp_type ts) {
        return make_kv_mutation(schema, fmt::format("pk{}", key), value, ts);
    };

    // Fill most of the disk, and then overwrite the first key of each segment, four per segment,
    // until only the compaction reserve and the segments that a write holds are free. The segments
    // whose first key was overwritten are then three quarters live, so a compaction of them reclaims
    // a quarter of its inputs, and writes three times as many output segments as it reclaims.
    std::vector<mutation> latest;
    for (size_t key = 0; free_segments() > segment_count / 6; key += records_per_segment) {
        std::array<mutation, records_per_segment> ms{make_record(key, 1), make_record(key + 1, 1), make_record(key + 2, 1), make_record(key + 3, 1)};
        write_and_flush_segment(ls, cg, ms);
        for (auto& m : ms) {
            latest.push_back(std::move(m));
        }
    }
    const size_t first_pass_keys = latest.size();
    constexpr size_t stride = records_per_segment * records_per_segment;
    for (size_t key = 0; key + stride <= first_pass_keys && free_segments() > setup_free_segments; key += stride) {
        std::array<mutation, records_per_segment> ms{make_record(key, 2), make_record(key + 4, 2), make_record(key + 8, 2), make_record(key + 12, 2)};
        write_and_flush_segment(ls, cg, ms);
        for (size_t i = 0; i < records_per_segment; ++i) {
            latest[key + i * records_per_segment] = std::move(ms[i]);
        }
    }
    const auto free_before = free_segments();
    BOOST_REQUIRE_LE(free_before, setup_free_segments);
    const auto group_segments_before = cg.logstor_segments().segment_count();

    // A compaction that cannot get its output segments never ends, so the test gives up on it, and
    // the teardown aborts it.
    setup_guard.reset();
    ls.get_compaction_manager().submit(cg);
    auto compaction_guard = with_timeout(lowres_clock::now() + std::chrono::seconds(60),
            ls.get_compaction_manager().disable_compaction(cg)).get();

    // The compaction needed more output segments than were free when it started.
    const auto reclaimed = group_segments_before - cg.logstor_segments().segment_count();
    BOOST_REQUIRE_GT(3 * reclaimed, free_before);
    BOOST_REQUIRE_GT(free_segments(), free_before);
    for (const auto& m : latest) {
        auto actual = read_mutation(ls, schema, cg.logstor_index(), m.decorated_key(), schema->full_slice()).get();
        BOOST_REQUIRE(actual);
        assert_that(*actual).is_equal_to(m);
    }
}

// Checks that compaction rewrites the records of two schema versions into one segment, whose schema
// table lists both versions with the column mappings it takes from the registry, and that the
// records stay readable under a later schema version.
SEASTAR_THREAD_TEST_CASE(test_logstor_compaction_rewrites_records_of_two_schema_versions) {
    auto schema = make_kv_schema();
    auto altered = schema_builder(schema).with_column("w", int32_type).build();
    auto latest = schema_builder(altered).with_column("z", long_type).build();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);
    auto setup_guard = std::make_optional(ls.get_compaction_manager().disable_compaction(cg).get());

    // Each write goes to a segment of its own. pk0 is written under both versions, and only the
    // write under the altered schema is live.
    write_and_flush_segment(ls, cg, make_kv_mutation(schema, "pk0", "v0", api::timestamp_type(1)));
    write_and_flush_segment(ls, cg, make_kv_mutation(schema, "pk1", "v1", api::timestamp_type(2)));
    write_and_flush_segment(ls, cg, make_kv_mutation(altered, "pk2", "v2", api::timestamp_type(3)));
    write_and_flush_segment(ls, cg, make_kv_mutation(altered, "pk0", "v0-new", api::timestamp_type(4)));
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 4u);

    setup_guard.reset();
    ls.get_compaction_manager().submit(cg);
    auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    const auto segments = segment_ids(ls, cg);
    BOOST_REQUIRE_EQUAL(segments.size(), 1u);

    std::vector<table_schema_version> listed;
    std::vector<api::timestamp_type> seen;
    segment_manager_test_access(ls.get_segment_manager()).read_chunks(*segments.begin(), [&] (const scanned_chunk& chunk) {
        for (const auto& e : chunk.schema_table()) {
            listed.push_back(e.schema_version);
        }
        for (const auto& record : chunk.records()) {
            seen.push_back(record.header.timestamp);
        }
        return make_ready_future<>();
    }).get();

    std::ranges::sort(seen);
    BOOST_REQUIRE(seen == (std::vector<api::timestamp_type>{2, 3, 4}));
    BOOST_REQUIRE_EQUAL(listed.size(), 2u);
    BOOST_REQUIRE(std::ranges::contains(listed, schema->version()));
    BOOST_REQUIRE(std::ranges::contains(listed, altered->version()));

    // A read under a version that no record was written under converts the records of both.
    auto expect = [&] (sstring pk, sstring value, api::timestamp_type ts) {
        auto expected = make_kv_mutation(latest, pk, value, ts);
        auto actual = read_mutation(ls, latest, cg.logstor_index(), expected.decorated_key(), latest->full_slice()).get();
        BOOST_REQUIRE(actual);
        assert_that(*actual).is_equal_to(expected);
    };
    expect("pk0", "v0-new", api::timestamp_type(4));
    expect("pk1", "v1", api::timestamp_type(2));
    expect("pk2", "v2", api::timestamp_type(3));
}

// Checks that compaction fails, and does not move a record, when the schema table of a segment lists
// a column mapping that does not parse.
SEASTAR_THREAD_TEST_CASE(test_logstor_compaction_fails_on_mapping_that_does_not_parse) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);
    auto setup_guard = std::make_optional(ls.get_compaction_manager().disable_compaction(cg).get());

    // The same writes as in test_logstor_compaction_rewrites_records_of_two_schema_versions, which
    // compaction rewrites into one segment.
    write_and_flush_segment(ls, cg, make_kv_mutation(schema, "pk0", "v0", api::timestamp_type(1)));
    write_and_flush_segment(ls, cg, make_kv_mutation(schema, "pk1", "v1", api::timestamp_type(2)));
    write_and_flush_segment(ls, cg, make_kv_mutation(schema, "pk2", "v2", api::timestamp_type(3)));
    write_and_flush_segment(ls, cg, make_kv_mutation(schema, "pk0", "v0-new", api::timestamp_type(4)));
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 4u);

    // Make the mapping that the segments list unparsable on disk, and erase the version from the
    // registry, as after a restart, so that the compaction scan parses the copy on disk. The writes
    // are flushed, so no reference to the erased entry is left.
    auto& mappings = ls.get_segment_manager().column_mappings();
    for (const auto segment_id : segment_ids(ls, cg)) {
        make_schema_table_unparsable_on_disk(ls, segment_id);
    }
    BOOST_REQUIRE_EQUAL(mappings.erase_if([&] (const schema_mapping& m) { return m.schema_version == schema->version(); }), 1u);

    const auto live = std::vector{
        make_kv_mutation(schema, "pk0", "v0-new", api::timestamp_type(4)),
        make_kv_mutation(schema, "pk1", "v1", api::timestamp_type(2)),
        make_kv_mutation(schema, "pk2", "v2", api::timestamp_type(3)),
    };
    auto locations = [&] {
        std::vector<record_location> result;
        for (const auto& m : live) {
            auto entry = lookup_location(cg.logstor_index(), make_index_key(*schema, m.decorated_key()), *schema);
            BOOST_REQUIRE(entry);
            result.push_back(*entry);
        }
        return result;
    };
    const auto locations_before = locations();
    const auto failures_before = read_segment_manager_metric("compaction_failures");

    setup_guard.reset();
    ls.get_compaction_manager().submit(cg);
    auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    // submit() drops the error of the compaction, so the metric shows that the compaction ran and failed.
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("compaction_failures") - failures_before, 1);
    BOOST_REQUIRE(locations() == locations_before);
    BOOST_REQUIRE(!mappings.find(schema->version()));
    for (const auto& expected : live) {
        auto actual = read_mutation(ls, schema, cg.logstor_index(), expected.decorated_key(), schema->full_slice()).get();
        BOOST_REQUIRE(actual);
        assert_that(*actual).is_equal_to(expected);
    }
}

// Checks that compaction estimates the schema table of the output segments of a table from the
// segments that the table writes: a segment that holds records of two schema versions is charged
// both entries, and the segments of a wide table do not change the estimate of a narrow one.
SEASTAR_THREAD_TEST_CASE(test_logstor_compaction_estimates_the_schema_table_per_table) {
    auto schema = make_kv_schema();
    auto altered = schema_builder(schema).with_column("w", int32_type).build();
    schema_builder wide_builder(1, "ks", "wide");
    wide_builder.with_column("pk", utf8_type, column_kind::partition_key);
    wide_builder.with_column("v", utf8_type);
    for (int i = 0; i < 40; ++i) {
        wide_builder.with_column(to_bytes(fmt::format("c{}", i)), utf8_type);
    }
    auto wide = wide_builder.build();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);
    test_logstor_group wide_cg(wide, ls);
    auto guard = ls.get_compaction_manager().disable_compaction(cg).get();
    auto wide_guard = ls.get_compaction_manager().disable_compaction(wide_cg).get();
    auto& estimates = ls.get_compaction_manager();
    BOOST_REQUIRE_EQUAL(estimates.schema_table_size_estimate(schema->id()), 0u);

    // One segment holds a record of each version.
    const std::array two_versions{
        make_kv_mutation(schema, "pk0", "v0", api::timestamp_type(1)),
        make_kv_mutation(altered, "pk1", "v1", api::timestamp_type(2)),
    };
    write_and_flush_segment(ls, cg, two_versions);
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 1u);

    auto entry_size = [&] (const schema_ptr& s) {
        return ondisk::schema_table_entry_size(ls.get_segment_manager().column_mappings().find(s->version())->serialized.size());
    };
    const auto expected = ondisk::schema_table_header_size + entry_size(schema) + entry_size(altered);
    BOOST_REQUIRE_EQUAL(estimates.schema_table_size_estimate(schema->id()), expected);

    write_and_flush_segment(ls, wide_cg, make_kv_mutation(wide, "pk0", "v0", api::timestamp_type(3)));
    BOOST_REQUIRE_EQUAL(estimates.schema_table_size_estimate(wide->id()), ondisk::schema_table_header_size + entry_size(wide));
    BOOST_REQUIRE_GT(entry_size(wide), entry_size(schema) + entry_size(altered));
    BOOST_REQUIRE_EQUAL(estimates.schema_table_size_estimate(schema->id()), expected);
}

// Checks that drop_table_state() erases the column mappings of every schema version of the table and
// the schema table size estimate of the table, and keeps those of another table.
SEASTAR_THREAD_TEST_CASE(test_logstor_drop_table_state_erases_the_column_mappings_of_the_table) {
    auto schema = make_kv_schema();
    auto altered = schema_builder(schema).with_column("w", int32_type).build();
    auto other = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
    const auto& mappings = ls.get_segment_manager().column_mappings();
    const auto& estimates = ls.get_compaction_manager();

    test_logstor_group other_cg(other, ls);
    auto other_guard = ls.get_compaction_manager().disable_compaction(other_cg).get();
    write_and_flush_segment(ls, other_cg, make_kv_mutation(other, "pk0", "v0", api::timestamp_type(1)));
    const auto other_estimate = estimates.schema_table_size_estimate(other->id());
    BOOST_REQUIRE_GT(other_estimate, 0u);

    // The table is dropped as a table is: its whole range is erased and its group is removed before
    // the state of the table is dropped.
    {
        test_logstor_group cg(schema, ls);
        auto guard = ls.get_compaction_manager().disable_compaction(cg).get();
        const std::array two_versions{
            make_kv_mutation(schema, "pk0", "v0", api::timestamp_type(2)),
            make_kv_mutation(altered, "pk1", "v1", api::timestamp_type(3)),
        };
        write_and_flush_segment(ls, cg, two_versions);
        BOOST_REQUIRE_GT(estimates.schema_table_size_estimate(schema->id()), 0u);
        ls.erase(cg.logstor_index(), dht::token_range(), list_of({&cg})).get();
    }
    BOOST_REQUIRE_EQUAL(mappings.size(), 3u);

    ls.drop_table_state(schema->id());

    BOOST_REQUIRE_EQUAL(mappings.size(), 1u);
    BOOST_REQUIRE(!mappings.find(schema->version()));
    BOOST_REQUIRE(!mappings.find(altered->version()));
    BOOST_REQUIRE(mappings.find(other->id(), other->version()));
    BOOST_REQUIRE_EQUAL(estimates.schema_table_size_estimate(schema->id()), 0u);
    BOOST_REQUIRE_EQUAL(estimates.schema_table_size_estimate(other->id()), other_estimate);
}

SEASTAR_THREAD_TEST_CASE(test_logstor_disabled_group_does_not_compact_on_submit) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);
    auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    auto pk0_v0 = make_kv_mutation(schema, "pk0", "v0", api::timestamp_type(1));
    auto pk1_v0 = make_kv_mutation(schema, "pk1", "v1", api::timestamp_type(2));
    auto pk2_v0 = make_kv_mutation(schema, "pk2", "v2", api::timestamp_type(3));
    auto pk0_v1 = make_kv_mutation(schema, "pk0", "v0-new", api::timestamp_type(4));
    auto pk1_v1 = make_kv_mutation(schema, "pk1", "v1-new", api::timestamp_type(5));

    write_and_flush_segment(ls, cg, pk0_v0);
    write_and_flush_segment(ls, cg, pk1_v0);
    write_and_flush_segment(ls, cg, pk2_v0);
    write_and_flush_segment(ls, cg, pk0_v1);
    write_and_flush_segment(ls, cg, pk1_v1);

    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 5u);

    const auto pk0 = make_index_key(*schema, pk0_v1.decorated_key());
    const auto pk1 = make_index_key(*schema, pk1_v1.decorated_key());
    const auto pk2 = make_index_key(*schema, pk2_v0.decorated_key());

    auto live_pk0_before = lookup_location(cg.logstor_index(), pk0, *schema);
    auto live_pk1_before = lookup_location(cg.logstor_index(), pk1, *schema);
    auto live_pk2_before = lookup_location(cg.logstor_index(), pk2, *schema);

    BOOST_REQUIRE(live_pk0_before);
    BOOST_REQUIRE(live_pk1_before);
    BOOST_REQUIRE(live_pk2_before);

    const auto segment_ids_before = segment_ids(ls, cg);

    ls.get_compaction_manager().submit(cg);

    const auto segment_ids_after = segment_ids(ls, cg);

    BOOST_REQUIRE(segment_ids_after == segment_ids_before);

    auto live_pk0_after = lookup_location(cg.logstor_index(), pk0, *schema);
    auto live_pk1_after = lookup_location(cg.logstor_index(), pk1, *schema);
    auto live_pk2_after = lookup_location(cg.logstor_index(), pk2, *schema);

    BOOST_REQUIRE(live_pk0_after);
    BOOST_REQUIRE(live_pk1_after);
    BOOST_REQUIRE(live_pk2_after);

    BOOST_REQUIRE(*live_pk0_after == *live_pk0_before);
    BOOST_REQUIRE(*live_pk1_after == *live_pk1_before);
    BOOST_REQUIRE(*live_pk2_after == *live_pk2_before);

    auto actual_pk0 = read_mutation(ls, schema, cg.logstor_index(), pk0_v1.decorated_key(), schema->full_slice()).get();
    auto actual_pk1 = read_mutation(ls, schema, cg.logstor_index(), pk1_v1.decorated_key(), schema->full_slice()).get();
    auto actual_pk2 = read_mutation(ls, schema, cg.logstor_index(), pk2_v0.decorated_key(), schema->full_slice()).get();

    BOOST_REQUIRE(actual_pk0);
    BOOST_REQUIRE(actual_pk1);
    BOOST_REQUIRE(actual_pk2);

    assert_that(*actual_pk0).is_equal_to(pk0_v1);
    assert_that(*actual_pk1).is_equal_to(pk1_v1);
    assert_that(*actual_pk2).is_equal_to(pk2_v0);
}

#ifdef SCYLLA_ENABLE_ERROR_INJECTION

// Checks a compaction that fails after it freed a part of its segments. The freed segments are out
// of the group, the other segments stay in the group, every record is readable, and the next
// compaction of the group frees the segments that the failed one left.
SEASTAR_THREAD_TEST_CASE(test_logstor_compaction_that_fails_after_a_free_keeps_the_other_segments) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);
    auto setup_guard = std::make_optional(ls.get_compaction_manager().disable_compaction(cg).get());

    // A segment holds 10 records of this value size, and has no room for one more.
    constexpr size_t tenth_of_segment_value_size = 12000;
    constexpr size_t tenth_of_segment_records = 10;
    constexpr size_t input_count = 4;
    constexpr size_t overwrites_per_segment = tenth_of_segment_records / 2;

    auto make_version = [&] (size_t segment, size_t record, unsigned version) {
        return make_kv_mutation(schema, seastar::format("s{}r{}", segment, record),
                sstring(tenth_of_segment_value_size, char('a' + version)), api::timestamp_type(1 + version));
    };
    auto require_latest_versions = [&] {
        for (size_t s = 0; s < input_count; ++s) {
            for (size_t r = 0; r < tenth_of_segment_records; ++r) {
                const auto expected = make_version(s, r, r < overwrites_per_segment ? 1 : 0);
                auto actual = read_mutation(ls, schema, cg.logstor_index(), expected.decorated_key(), schema->full_slice()).get();
                BOOST_REQUIRE(actual);
                assert_that(*actual).is_equal_to(expected);
            }
        }
    };

    for (size_t s = 0; s < input_count; ++s) {
        std::vector<mutation> ms;
        for (size_t r = 0; r < tenth_of_segment_records; ++r) {
            ms.push_back(make_version(s, r, 0));
        }
        write_and_flush_segment(ls, cg, ms);
    }
    const auto input_ids = segment_ids(ls, cg);
    BOOST_REQUIRE_EQUAL(input_ids.size(), input_count);

    // Overwrite half of the records of each segment. The overwrites fill their own segments, so
    // the compaction takes the first segments only. Their live records need two new segments, and
    // the first flush comes before the end of the scan.
    std::vector<mutation> ms;
    for (size_t s = 0; s < input_count; ++s) {
        for (size_t r = 0; r < overwrites_per_segment; ++r) {
            ms.push_back(make_version(s, r, 1));
        }
        if (ms.size() == tenth_of_segment_records) {
            write_and_flush_segment(ls, cg, ms);
            ms.clear();
        }
    }
    BOOST_REQUIRE(ms.empty());
    const auto segment_count_before = cg.logstor_segments().segment_count();
    const auto segments_in_before = read_segment_manager_metric("compaction_segments_in");
    const auto segments_out_before = read_segment_manager_metric("compaction_segments_out");

    // One shot, so that the next compaction of the group completes.
    utils::get_local_injector().enable("logstor_compaction_fail_after_free", true);

    setup_guard.reset();
    ls.get_compaction_manager().submit(cg);
    setup_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    // The compaction wrote one new segment and freed the segments that the new segment emptied.
    const auto ids_after_failure = segment_ids(ls, cg);
    const auto kept_inputs = std::ranges::count_if(input_ids, [&] (log_segment_id id) { return ids_after_failure.contains(id); });
    BOOST_REQUIRE_GT(kept_inputs, 0);
    BOOST_REQUIRE_LT(kept_inputs, input_count);
    BOOST_REQUIRE_EQUAL(ids_after_failure.size(), segment_count_before - (input_count - kept_inputs) + 1);
    // The metrics count the segments that the failed compaction freed and wrote.
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("compaction_segments_in") - segments_in_before, input_count - kept_inputs);
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("compaction_segments_out") - segments_out_before, 1);
    require_latest_versions();

    // The next compaction takes the inputs that the first one left, and frees them.
    setup_guard.reset();
    ls.get_compaction_manager().submit(cg);
    setup_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    const auto ids_after_next_compaction = segment_ids(ls, cg);
    BOOST_REQUIRE_EQUAL(ids_after_next_compaction.size(), ids_after_failure.size() - kept_inputs + 1);
    BOOST_REQUIRE(std::ranges::none_of(input_ids, [&] (log_segment_id id) { return ids_after_next_compaction.contains(id); }));
    require_latest_versions();
}

#endif // SCYLLA_ENABLE_ERROR_INJECTION

// Split compaction hands every segment of a group to the group its records belong to after the
// split: a segment whose records are all on one side is moved as it is, and one that straddles the
// split is rewritten into a segment per side, skipping the records that are no longer live.
SEASTAR_THREAD_TEST_CASE(test_logstor_split_compaction_splits_segments_between_target_groups) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    // The src and target groups in a split share the logstor index.
    test_logstor_group src(schema, ls);
    test_logstor_group left(schema, ls, src.logstor_index());
    test_logstor_group right(schema, ls, src.logstor_index());
    auto& index = src.logstor_index();
    auto setup_guard = std::make_optional(ls.get_compaction_manager().disable_compaction(src).get());

    // Keys in token order, split in the middle: keys[0..2] go to the left group, keys[3..5] to the
    // right one.
    const auto keys = make_token_ordered_keys(schema, 6);
    const auto boundary = dht::decorate_key(*schema, partition_key::from_single_value(*schema, serialized(keys[2]))).token();
    auto classify = [boundary] (dht::token t) -> mutation_writer::token_group_id {
        return t <= boundary ? 0 : 1;
    };

    auto k0 = make_kv_mutation(schema, keys[0], "v0", api::timestamp_type(1));
    auto k1 = make_kv_mutation(schema, keys[1], "v1", api::timestamp_type(2));
    auto k2_v0 = make_kv_mutation(schema, keys[2], "v2", api::timestamp_type(3));
    auto k3 = make_kv_mutation(schema, keys[3], "v3", api::timestamp_type(4));
    auto k4 = make_kv_mutation(schema, keys[4], "v4", api::timestamp_type(5));
    auto k5 = make_kv_mutation(schema, keys[5], "v5", api::timestamp_type(6));
    auto k2_v1 = make_kv_mutation(schema, keys[2], "v2-new", api::timestamp_type(7));

    // One segment on each side of the split, one that straddles it, and one that overwrites a
    // record of the straddling segment, so that the split also has a dead record to skip.
    write_and_flush_segment(ls, src, k0);
    const std::array right_only = {k4, k5};
    write_and_flush_segment(ls, src, right_only);
    const std::array straddling = {k1, k2_v0, k3};
    write_and_flush_segment(ls, src, straddling);
    write_and_flush_segment(ls, src, k2_v1);

    BOOST_REQUIRE_EQUAL(src.logstor_segments().segment_count(), 4u);

    std::vector<primary_index_key> index_keys;
    for (const auto& m : {k0, k1, k2_v1, k3, k4, k5}) {
        index_keys.push_back(make_index_key(*schema, m.decorated_key()));
    }

    std::vector<record_location> locations_before;
    for (const auto& key : index_keys) {
        auto location = lookup_location(index, key, *schema);
        BOOST_REQUIRE(location);
        locations_before.push_back(*location);
    }

    const auto single_sided_segments = std::set<log_segment_id>{
        locations_before[0].segment, // k0
        locations_before[2].segment, // k2_v1
        locations_before[4].segment, // k4, k5
    };
    const auto straddling_segment = locations_before[1].segment; // k1, k2_v0, k3
    BOOST_REQUIRE(!single_sided_segments.contains(straddling_segment));
    BOOST_REQUIRE(locations_before[4].segment == locations_before[5].segment);
    BOOST_REQUIRE(locations_before[3].segment == straddling_segment);

    setup_guard.reset();
    ls.get_compaction_manager().submit_split_compaction(src, classify,
            [&] (log_segment_id, dht::token first_token, dht::token last_token) -> logstor_group& {
                // Split compaction only asks about segments it has decided are on a single side.
                BOOST_REQUIRE_EQUAL(classify(first_token), classify(last_token));
                return classify(first_token) == 0 ? static_cast<logstor_group&>(left) : right;
            }).get();

    // Every segment of the group being split ends up in one of the target groups.
    BOOST_REQUIRE_EQUAL(src.logstor_segments().segment_count(), 0u);

    const auto left_ids = segment_ids(ls, left);
    const auto right_ids = segment_ids(ls, right);

    std::vector<record_location> locations_after;
    for (const auto& key : index_keys) {
        auto location = lookup_location(index, key, *schema);
        BOOST_REQUIRE(location);
        locations_after.push_back(*location);
    }

    // The single-sided segments were moved as they are: the records they hold did not move, and
    // their segments are now owned by the group of their side.
    BOOST_REQUIRE(locations_after[0] == locations_before[0]);
    BOOST_REQUIRE(locations_after[2] == locations_before[2]);
    BOOST_REQUIRE(locations_after[4] == locations_before[4]);
    BOOST_REQUIRE(locations_after[5] == locations_before[5]);
    BOOST_REQUIRE(left_ids.contains(locations_after[0].segment));
    BOOST_REQUIRE(left_ids.contains(locations_after[2].segment));
    BOOST_REQUIRE(right_ids.contains(locations_after[4].segment));

    // The straddling segment was rewritten into a new segment per side and freed.
    BOOST_REQUIRE(locations_after[1] != locations_before[1]);
    BOOST_REQUIRE(locations_after[3] != locations_before[3]);
    BOOST_REQUIRE(left_ids.contains(locations_after[1].segment));
    BOOST_REQUIRE(right_ids.contains(locations_after[3].segment));
    BOOST_REQUIRE(!left_ids.contains(straddling_segment));
    BOOST_REQUIRE(!right_ids.contains(straddling_segment));

    // All the records are readable, from whichever group they ended up in.
    for (const auto& expected : {k0, k1, k2_v1, k3, k4, k5}) {
        auto actual = read_mutation(ls, schema, index, expected.decorated_key(), schema->full_slice()).get();
        BOOST_REQUIRE(actual);
        assert_that(*actual).is_equal_to(expected);
    }

    // Each live record is held exactly once, by the group of its side, and the record the overwrite
    // of k2 made dead was not rewritten.
    auto left_records = count_records_by_timestamp(ls, left_ids);
    auto right_records = count_records_by_timestamp(ls, right_ids);

    const auto expected_left = std::map<api::timestamp_type, size_t>{
        {api::timestamp_type(1), 1}, // k0
        {api::timestamp_type(2), 1}, // k1
        {api::timestamp_type(7), 1}, // k2_v1
    };
    const auto expected_right = std::map<api::timestamp_type, size_t>{
        {api::timestamp_type(4), 1}, // k3
        {api::timestamp_type(5), 1}, // k4
        {api::timestamp_type(6), 1}, // k5
    };
    BOOST_REQUIRE(left_records == expected_left);
    BOOST_REQUIRE(right_records == expected_right);
}

// Checks that a split compaction completes when only the compaction reserve of the segment pool and a
// few more segments are free, and nearly all the live records of each segment it splits are on one
// side of the split. A split compaction frees an input segment only when the buffers of both sides
// wrote its records, and the buffer of the side with the few records would take a whole batch to
// fill. If the split waited for it, it would need the output segments of almost the whole batch
// before it freed an input, more than are free, and wait for ever.
SEASTAR_THREAD_TEST_CASE(test_logstor_split_compaction_with_most_records_on_one_side_completes) {
    auto schema = make_kv_schema();
    tmpdir dir;

    constexpr size_t segment_size = 128 * 1024;
    constexpr size_t segment_count = 128;
    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path(), logstor_params{
        .segment_size = segment_size,
        .disk_size = segment_count * segment_size,
    }), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    // The src and target groups in a split share the logstor index.
    test_logstor_group src(schema, ls);
    test_logstor_group left(schema, ls, src.logstor_index());
    test_logstor_group right(schema, ls, src.logstor_index());
    // If the test fails while the split runs, the removal of the group being split aborts the split
    // and waits for it, before the target groups are destroyed.
    auto abort_split = seastar::defer([&] noexcept { ls.get_compaction_manager().remove(src).get(); });
    auto setup_guard = std::make_optional(ls.get_compaction_manager().disable_compaction(src).get());
    auto& sm = ls.get_segment_manager();
    auto free_segments = [&] {
        return segment_count - sm.get_usage().segment_bytes_in_use / segment_size;
    };
    // The compaction reserve, and the few segments that a write holds besides it.
    constexpr size_t setup_free_segments = compaction_segment_reserve + 4;

    // Each segment holds three large records on the left side of the split and one small record on
    // the right side. Four large records fill an output segment, so a batch of 32 segments needs 24
    // output segments for its left side, and its right side fills only a quarter of one.
    constexpr size_t left_records_per_segment = 3;
    const auto keys = make_token_ordered_keys(schema, (left_records_per_segment + 1) * segment_count);
    const size_t left_key_count = left_records_per_segment * segment_count;
    const auto boundary = dht::decorate_key(*schema, partition_key::from_single_value(*schema, serialized(keys[left_key_count - 1]))).token();
    auto classify = [boundary] (dht::token t) -> mutation_writer::token_group_id {
        return t <= boundary ? 0 : 1;
    };
    const sstring left_value(29 * 1024, 'x');
    const sstring right_value(1024, 'y');

    std::vector<mutation> written;
    for (size_t i = 0; i < segment_count && free_segments() > setup_free_segments; ++i) {
        std::array ms{
            make_kv_mutation(schema, keys[left_records_per_segment * i], left_value, api::timestamp_type(1)),
            make_kv_mutation(schema, keys[left_records_per_segment * i + 1], left_value, api::timestamp_type(1)),
            make_kv_mutation(schema, keys[left_records_per_segment * i + 2], left_value, api::timestamp_type(1)),
            make_kv_mutation(schema, keys[left_key_count + i], right_value, api::timestamp_type(1)),
        };
        write_and_flush_segment(ls, src, ms);
        for (auto& m : ms) {
            written.push_back(std::move(m));
        }
    }
    BOOST_REQUIRE_LE(free_segments(), setup_free_segments);
    // More segments than a batch of the split, so that the split needs several batches.
    BOOST_REQUIRE_GT(src.logstor_segments().segment_count(), 64u);

    // A split that cannot get its output segments never ends, so the test gives up on it, and the
    // teardown aborts it. The callback copies classify, which is destroyed before the teardown.
    setup_guard.reset();
    with_timeout(lowres_clock::now() + std::chrono::seconds(60),
            ls.get_compaction_manager().submit_split_compaction(src, classify,
                    [&, classify] (log_segment_id, dht::token first_token, dht::token last_token) -> logstor_group& {
                        BOOST_REQUIRE_EQUAL(classify(first_token), classify(last_token));
                        return classify(first_token) == 0 ? static_cast<logstor_group&>(left) : right;
                    })).get();

    // Every segment of the group being split ends up in one of the target groups, and all the
    // records are readable.
    BOOST_REQUIRE_EQUAL(src.logstor_segments().segment_count(), 0u);
    for (const auto& m : written) {
        auto actual = read_mutation(ls, schema, src.logstor_index(), m.decorated_key(), schema->full_slice()).get();
        BOOST_REQUIRE(actual);
        assert_that(*actual).is_equal_to(m);
    }
}

// The writes and the separator do not take the compaction reserve of the segment pool, so the store
// refuses a disk too small to take a write and copy it to its group besides the reserve, and on the
// smallest disk it accepts, a write can be copied to its group and read.
SEASTAR_THREAD_TEST_CASE(test_logstor_rejects_a_disk_too_small_for_a_write_besides_the_compaction_reserve) {
    auto schema = make_kv_schema();
    tmpdir dir;
    constexpr size_t segment_size = 128 * 1024;
    shared_logstor_cache cache;
    auto make_config = [&] (size_t segment_count) {
        return make_test_logstor_config(dir.path(), logstor_params{
            .segment_size = segment_size,
            .file_size = segment_size,
            .disk_size = segment_count * segment_size,
        });
    };
    test_table_catalog no_tables;
    // Check that a disk of one segment fewer than the minimum is refused, for this reason.
    BOOST_REQUIRE_EXCEPTION(logstor(make_config(min_disk_segment_count - 1), cache.shared_tracker, no_tables), exceptions::configuration_exception,
            exception_predicate::message_contains("reserves for compaction"));

    logstor ls(make_config(min_disk_segment_count), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
    test_logstor_group cg(schema, ls);

    // Check that after a write on the smallest disk, the separator can take a segment to copy the
    // write to its group. If it could not, the copy would wait for a segment for ever, and so would
    // the shutdown, which flushes the separator too. The pool is refilled in the background.
    const auto m = make_kv_mutation(schema, "pk", "v", api::timestamp_type(1));
    ls.write(m, cg.target(), db::no_timeout).get();
    ls.flush_to_separator().get();
    BOOST_REQUIRE(eventually_true([] {
        return read_segment_manager_metric("segment_pool_size") > compaction_segment_reserve;
    }));

    // Check that the write is copied to its group, and can be read.
    cg.flush_separator().get();
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 1u);
    auto actual = read_mutation(ls, schema, cg.logstor_index(), m.decorated_key(), schema->full_slice()).get();
    BOOST_REQUIRE(actual);
    assert_that(*actual).is_equal_to(m);
}

// Everything a reader test needs: a started logstor holding a single compaction group, and a
// semaphore to take read permits from. Tests fill the group with populate() and read it back
// through make_reader().
struct reader_test_env {
    schema_ptr schema;
    tmpdir dir;
    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls{make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables};
    std::optional<test_logstor_group> cg;
    tests::reader_concurrency_semaphore_wrapper semaphore;

    explicit reader_test_env(bool cache_enabled = false, schema_ptr s = make_kv_schema())
            : schema(std::move(s)) {
        ls.do_recovery().get();
        ls.start().get();
        cg.emplace(schema, ls, cache_enabled);
    }

    ~reader_test_env() {
        cg->logstor_index().drain_cache().get();
        cg.reset();
        ls.stop().get();
    }

    void populate(std::span<const mutation> ms) {
        write_and_flush_segment(ls, *cg, ms);
    }

    mutation_reader make_reader(const dht::partition_range& pr,
            streamed_mutation::forwarding fwd = streamed_mutation::forwarding::no,
            mutation_reader::forwarding fwd_mr = mutation_reader::forwarding::no) {
        return make_reader(pr, schema->full_slice(), fwd, fwd_mr);
    }

    mutation_reader make_reader(const dht::partition_range& pr, const query::partition_slice& slice,
            streamed_mutation::forwarding fwd = streamed_mutation::forwarding::no,
            mutation_reader::forwarding fwd_mr = mutation_reader::forwarding::no) {
        return make_reader(schema, pr, slice, fwd, fwd_mr);
    }

    // Under a query schema of the caller's: the reversed one, for a reversed read.
    mutation_reader make_reader(schema_ptr query_schema, const dht::partition_range& pr, const query::partition_slice& slice,
            streamed_mutation::forwarding fwd = streamed_mutation::forwarding::no,
            mutation_reader::forwarding fwd_mr = mutation_reader::forwarding::no) {
        return ls.make_reader(std::move(query_schema), cg->logstor_index(), semaphore.make_permit(), pr, slice, nullptr, fwd, fwd_mr);
    }

    const ::cache_tracker::stats& cache_stats() const {
        return cache.shared_tracker.get_stats();
    }
};

// Distinct key-value mutations in token order, which is also the order a reader produces them in.
std::vector<mutation> make_token_ordered_mutations(schema_ptr schema, size_t count) {
    std::vector<mutation> ms;
    for (const auto& key : make_token_ordered_keys(schema, count)) {
        ms.push_back(make_kv_mutation(schema, key, "value-" + key, api::timestamp_type(1)));
    }
    return ms;
}

dht::partition_range singular_range(const mutation& m) {
    return dht::partition_range::make_singular(m.decorated_key());
}

// The range between two mutations, excluding both.
dht::partition_range range_between(const mutation& lower, const mutation& upper) {
    using bound = dht::partition_range::bound;
    return dht::partition_range(bound(dht::ring_position(lower.decorated_key()), false),
            bound(dht::ring_position(upper.decorated_key()), false));
}

// Runs a reader test twice: with the partitions read from the log, and with the cache enabled and
// holding all of them, so that the same assertions check the readers' cache path.
static void with_and_without_cache(size_t partitions, std::function<void(reader_test_env&, const std::vector<mutation>&)> body) {
    for (const bool cache_enabled : {false, true}) {
        reader_test_env env(cache_enabled);
        auto ms = make_token_ordered_mutations(env.schema, partitions);
        env.populate(ms);
        if (cache_enabled) {
            for (const auto& m : ms) {
                assert_that(env.make_reader(singular_range(m))).produces(m).produces_end_of_stream();
            }
        }
        body(env, ms);
    }
}

// A reader stops at the buffer size the caller asked for, between any two fragments, those inside
// a partition included. Without that, a caller that shrank its buffer is served a whole partition
// in one fill.
SEASTAR_THREAD_TEST_CASE(test_logstor_readers_honor_max_buffer_size) {
    // Fills the reader with the smallest buffer bound there is and tells whether it stopped short
    // of the end of the partition it was on. A reader that ignores the bound hands over the whole
    // partition, its end included, in one go.
    auto stops_inside_the_partition = [] (mutation_reader rd) {
        rd.set_max_buffer_size(1);
        rd.fill_buffer().get();
        bool saw_partition_end = false;
        while (!rd.is_buffer_empty()) {
            saw_partition_end |= rd.pop_mutation_fragment().is_end_of_partition();
        }
        rd.close().get();
        return !saw_partition_end;
    };

    with_and_without_cache(2, [&] (reader_test_env& env, const std::vector<mutation>& ms) {
        BOOST_REQUIRE(stops_inside_the_partition(env.make_reader(singular_range(ms[0]))));
        BOOST_REQUIRE(stops_inside_the_partition(env.make_reader(query::full_partition_range)));
    });
}

// Checks that a reader over a singular partition range honors the mutation_reader
// contract: next_partition() called before the partition was entered must not skip
// it, a caller that may fast-forward the reader is served the following ranges, and
// a forwarding reader produces a partition in clustering sub-streams.
SEASTAR_THREAD_TEST_CASE(test_logstor_single_key_reader_partition_navigation) {
    reader_test_env env;
    auto ms = make_token_ordered_mutations(env.schema, 2);
    env.populate(ms);

    const auto& first = ms[0];
    const auto& second = ms[1];

    assert_that(env.make_reader(singular_range(first)))
            .produces(first)
            .produces_end_of_stream();

    // next_partition() before the partition was entered must not skip it.
    assert_that(env.make_reader(singular_range(first)))
            .next_partition()
            .produces_partition_start(first.decorated_key())
            .next_partition()
            .produces_end_of_stream();

    // A reader that may be fast-forwarded has to serve the ranges it is moved to, so a
    // single-partition reader must not be used for it: make_reader() hands out the range
    // reader instead, which serves a singular range too.
    assert_that(env.make_reader(singular_range(first), streamed_mutation::forwarding::no, mutation_reader::forwarding::yes))
            .produces(first)
            .produces_end_of_stream()
            .fast_forward_to(singular_range(second))
            .produces(second)
            .produces_end_of_stream();

    // In forwarding mode the partition is produced in clustering sub-streams.
    assert_that(env.make_reader(singular_range(first), streamed_mutation::forwarding::yes))
            .produces_partition_start(first.decorated_key())
            .produces_end_of_stream()
            .fast_forward_to(position_range::all_clustered_rows())
            .produces_row_with_key(clustering_key::make_empty())
            .produces_end_of_stream();
}

// Checks that next_partition() does not skip a partition when the reader's buffer ran out right
// at the end of the previous one, and that it does skip what is left of a partition the reader
// is in the middle of.
SEASTAR_THREAD_TEST_CASE(test_logstor_range_reader_next_partition_at_buffer_boundary) {
    with_and_without_cache(4, [] (reader_test_env& env, const std::vector<mutation>& ms) {

        // A buffer this small holds a single fragment, so the reader runs out of buffer at every
        // fragment boundary, the ones inside a partition included.
        auto at_partition_end = env.make_reader(query::full_partition_range);
        at_partition_end.set_max_buffer_size(1);
        auto at_partition_end_assertions = assert_that(std::move(at_partition_end));
        for (const auto& m : ms) {
            at_partition_end_assertions.produces_partition_start(m.decorated_key())
                    .produces_row_with_key(clustering_key::make_empty())
                    .produces_partition_end()
                    .next_partition();
        }
        at_partition_end_assertions.produces_end_of_stream();

        // Called with the partition entered but not consumed, next_partition() drops the rest of it
        // and moves on to the one that follows.
        auto mid_partition = env.make_reader(query::full_partition_range);
        mid_partition.set_max_buffer_size(1);
        auto mid_partition_assertions = assert_that(std::move(mid_partition));
        for (const auto& m : ms) {
            mid_partition_assertions.produces_partition_start(m.decorated_key())
                    .next_partition();
        }
        mid_partition_assertions.produces_end_of_stream();
    });
}

// Checks that the range reader serves the bounds of the partition range it was given. It scans
// the index by token, with both ends of the token range inclusive, so keys that fall outside the
// range have to be filtered out by key once their records were read.
SEASTAR_THREAD_TEST_CASE(test_logstor_range_reader_honors_partition_range_bounds) {
    using bound = dht::partition_range::bound;

    with_and_without_cache(5, [] (reader_test_env& env, const std::vector<mutation>& ms) {

        auto pos = [] (const mutation& m) { return dht::ring_position(m.decorated_key()); };

        assert_that(env.make_reader(query::full_partition_range))
                .produces(ms)
                .produces_end_of_stream();

        // [1, 3]
        assert_that(env.make_reader(dht::partition_range(bound(pos(ms[1]), true), bound(pos(ms[3]), true))))
                .produces(ms[1])
                .produces(ms[2])
                .produces(ms[3])
                .produces_end_of_stream();

        // (1, 3)
        assert_that(env.make_reader(dht::partition_range(bound(pos(ms[1]), false), bound(pos(ms[3]), false))))
                .produces(ms[2])
                .produces_end_of_stream();

        // (-inf, 1]
        assert_that(env.make_reader(dht::partition_range(std::nullopt, bound(pos(ms[1]), true))))
                .produces(ms[0])
                .produces(ms[1])
                .produces_end_of_stream();

        // [3, +inf)
        assert_that(env.make_reader(dht::partition_range(bound(pos(ms[3]), true), std::nullopt)))
                .produces(ms[3])
                .produces(ms[4])
                .produces_end_of_stream();

        // Bounds given by token only, without a key.
        assert_that(env.make_reader(dht::partition_range(
                        bound(dht::ring_position::starting_at(ms[2].token()), true),
                        bound(dht::ring_position::ending_at(ms[3].token()), true))))
                .produces(ms[2])
                .produces(ms[3])
                .produces_end_of_stream();
    });
}

// Checks that a reader that may be fast-forwarded serves every range it is moved to, including
// ranges that hold nothing and ranges it is moved to before the current partition was consumed.
SEASTAR_THREAD_TEST_CASE(test_logstor_range_reader_fast_forward_to) {
    with_and_without_cache(5, [] (reader_test_env& env, const std::vector<mutation>& ms) {

        auto make_forwardable_reader = [&] {
            return env.make_reader(singular_range(ms[0]), streamed_mutation::forwarding::no,
                    mutation_reader::forwarding::yes);
        };

        assert_that(make_forwardable_reader())
                .produces(ms[0])
                .produces_end_of_stream()
                .fast_forward_to(singular_range(ms[2]))
                .produces(ms[2])
                .produces_end_of_stream()
                .fast_forward_to(singular_range(ms[4]))
                .produces(ms[4])
                .produces_end_of_stream();

        // A range with nothing in it is served as an empty stream, and does not end the reader:
        // it still serves the range it is moved to next.
        assert_that(make_forwardable_reader())
                .produces(ms[0])
                .produces_end_of_stream()
                .fast_forward_to(range_between(ms[1], ms[2]))
                .produces_end_of_stream()
                .fast_forward_to(singular_range(ms[3]))
                .produces(ms[3])
                .produces_end_of_stream();

        // Forwarding out of a partition that was entered but not consumed.
        auto mid_partition = make_forwardable_reader();
        mid_partition.set_max_buffer_size(1);
        assert_that(std::move(mid_partition))
                .produces_partition_start(ms[0].decorated_key())
                .fast_forward_to(singular_range(ms[1]))
                .produces(ms[1])
                .produces_end_of_stream();
    });
}

// The index scan hands the reader one batch of entries at a time, so a scan of more partitions
// than a batch holds has to carry on across batches without dropping, repeating or reordering a
// partition.
SEASTAR_THREAD_TEST_CASE(test_logstor_range_reader_scans_across_index_batches) {
    // Comfortably more than the reader's read-ahead, so the scan takes several batches.
    with_and_without_cache(25, [] (reader_test_env& env, const std::vector<mutation>& ms) {

        assert_that(env.make_reader(query::full_partition_range))
                .produces(ms)
                .produces_end_of_stream();

        assert_that(env.make_reader(query::full_partition_range)).has_monotonic_positions();
    });
}

// Returns `count` key-value mutations whose keys all have the token `token`, in ring order. The
// partitioner computes a token from the key, so the function builds each decorated key with the
// token of the run. Each partition key starts with `prefix` and has at least `key_size` bytes.
std::vector<mutation> make_same_token_mutations(schema_ptr schema, int64_t token, std::string_view prefix, size_t count, size_t key_size = 0) {
    std::vector<mutation> ms;
    for (size_t i = 0; i < count; ++i) {
        auto pk = fmt::format("{}-{:06d}", prefix, i);
        if (pk.size() < key_size) {
            pk.resize(key_size, 'k');
        }
        auto m = make_kv_mutation(schema, sstring(pk), "value", api::timestamp_type(1));
        ms.emplace_back(schema, dht::decorated_key(dht::token::from_int64(token), m.key()), std::move(m.partition()));
    }
    std::ranges::sort(ms, [&] (const mutation& a, const mutation& b) {
        return a.decorated_key().tri_compare(*schema, b.decorated_key()) < 0;
    });
    return ms;
}

// Fills the cache with each of `ms`, through a point read.
void populate_cache_by_point_reads(reader_test_env& env, std::span<const mutation> ms) {
    for (const auto& m : ms) {
        assert_that(env.make_reader(singular_range(m))).produces(m).produces_end_of_stream();
    }
}

// The index orders the keys of one token by their hash, so the range reader must sort a token run
// by key, also when the run is longer than the batch that the reader takes from the index scan.
SEASTAR_THREAD_TEST_CASE(test_logstor_range_reader_reads_a_long_token_run_in_ring_order) {
    using bound = dht::partition_range::bound;
    constexpr int64_t token = 1000;

    for (const bool cache_enabled : {false, true}) {
        reader_test_env env(cache_enabled);
        const auto before = make_same_token_mutations(env.schema, token - 1, "before", 2);
        // The run is not a multiple of the batch of the reader, so the last batch of the run also
        // takes the next run.
        const auto run = make_same_token_mutations(env.schema, token, "run", 95);
        const auto after = make_same_token_mutations(env.schema, token + 1, "after", 2);
        std::vector<mutation> all;
        std::ranges::copy(before, std::back_inserter(all));
        std::ranges::copy(run, std::back_inserter(all));
        std::ranges::copy(after, std::back_inserter(all));
        env.populate(all);
        if (cache_enabled) {
            populate_cache_by_point_reads(env, all);
        }

        assert_that(env.make_reader(query::full_partition_range))
                .produces(all)
                .produces_end_of_stream();

        // A range that starts after a key inside the run, as the resume of a paged scan does.
        const auto pos = [] (const mutation& m) { return dht::ring_position(m.decorated_key()); };
        std::vector<mutation> tail(run.begin() + 41, run.end());
        std::ranges::copy(after, std::back_inserter(tail));
        assert_that(env.make_reader(dht::partition_range(bound(pos(run[40]), false), std::nullopt)))
                .produces(tail)
                .produces_end_of_stream();

        // Both bounds inside the run.
        assert_that(env.make_reader(dht::partition_range(bound(pos(run[10]), true), bound(pos(run[60]), true))))
                .produces(std::vector<mutation>(run.begin() + 10, run.begin() + 61))
                .produces_end_of_stream();

        // The token of the run alone.
        assert_that(env.make_reader(dht::partition_range(
                        bound(dht::ring_position::starting_at(dht::token::from_int64(token)), true),
                        bound(dht::ring_position::ending_at(dht::token::from_int64(token)), true))))
                .produces(run)
                .produces_end_of_stream();
    }
}

// Checks that a range reader in forwarding mode produces every partition in clustering
// sub-streams, and that next_partition() is what moves it to the next partition.
SEASTAR_THREAD_TEST_CASE(test_logstor_range_reader_streamed_mutation_forwarding) {
    with_and_without_cache(3, [] (reader_test_env& env, const std::vector<mutation>& ms) {

        auto assertions = assert_that(env.make_reader(query::full_partition_range, streamed_mutation::forwarding::yes));
        for (const auto& m : ms) {
            assertions.produces_partition_start(m.decorated_key())
                    .produces_end_of_stream()
                    .fast_forward_to(position_range::all_clustered_rows())
                    .produces_row_with_key(clustering_key::make_empty())
                    .produces_end_of_stream()
                    .next_partition();
        }
        assertions.produces_end_of_stream();
    });
}

// Checks that a range holding no key ends the stream right away, whether the key it asks for was
// never written or the range simply falls between two keys that were.
SEASTAR_THREAD_TEST_CASE(test_logstor_reader_produces_nothing_for_empty_ranges) {
    for (const bool cache_enabled : {false, true}) {
        reader_test_env env(cache_enabled);
        auto ms = make_token_ordered_mutations(env.schema, 3);
        // Everything but the middle mutation, so that its key is the one missing from a populated index.
        const std::array written = {ms[0], ms[2]};
        env.populate(written);
        if (cache_enabled) {
            for (const auto& m : written) {
                assert_that(env.make_reader(singular_range(m))).produces(m).produces_end_of_stream();
            }
        }

        assert_that(env.make_reader(singular_range(ms[1])))
                .produces_end_of_stream();

        assert_that(env.make_reader(singular_range(ms[1]), streamed_mutation::forwarding::no, mutation_reader::forwarding::yes))
                .produces_end_of_stream();

        // The keys that were written bound this range without being in it, so the reader has to
        // take their partitions - from the log or from the cache - and then filter both of them out.
        assert_that(env.make_reader(range_between(ms[0], ms[2])))
                .produces_end_of_stream();
    }
}

// The shapes a logstor partition takes, on the key-value schema: a live row, a row with a row
// tombstone older than its marker, a row whose marker and cell expire, a row whose marker is dead,
// and a partition that is only a tombstone. One per key, in token order.
static std::vector<mutation> make_partition_shapes(schema_ptr schema) {
    const auto ts = api::timestamp_type(7);
    const auto now = gc_clock::now();
    auto keys = make_token_ordered_keys(schema, 5);
    std::vector<mutation> ms;

    ms.push_back(make_kv_mutation(schema, keys[0], "live", ts));

    auto shadowed = make_kv_mutation(schema, keys[1], "shadowed", ts);
    shadowed.partition().clustered_row(*schema, clustering_key::make_empty()).apply(row_tombstone(tombstone(ts - 1, now)));
    ms.push_back(std::move(shadowed));

    mutation expiring(schema, make_kv_mutation(schema, keys[2], "", ts).decorated_key());
    {
        auto& row = expiring.partition().clustered_row(*schema, clustering_key::make_empty());
        row.apply(row_marker(ts, std::chrono::hours(1), now + std::chrono::hours(1)));
        const auto& v_def = *schema->get_column_definition("v");
        row.cells().apply(*schema, v_def, atomic_cell::make_live(*v_def.type, ts, serialized(sstring("expiring")),
                now + std::chrono::hours(1), std::chrono::hours(1)));
    }
    ms.push_back(std::move(expiring));

    mutation dead_marker(schema, make_kv_mutation(schema, keys[3], "", ts).decorated_key());
    dead_marker.partition().clustered_row(*schema, clustering_key::make_empty()).apply(row_marker(tombstone(ts, now)));
    ms.push_back(std::move(dead_marker));

    mutation deleted(schema, make_kv_mutation(schema, keys[4], "", ts).decorated_key());
    deleted.partition().apply(tombstone(ts, now));
    ms.push_back(std::move(deleted));

    return ms;
}

// Drains two readers side by side and requires them to produce the same fragments.
static void require_same_fragments(const schema& s, mutation_reader actual, mutation_reader expected) {
    auto close_actual = deferred_close(actual);
    auto close_expected = deferred_close(expected);
    while (auto expected_mf = expected().get()) {
        auto actual_mf = actual().get();
        BOOST_REQUIRE(actual_mf);
        BOOST_REQUIRE(actual_mf->equal(s, *expected_mf));
    }
    BOOST_REQUIRE(!actual().get());
}

// A read of a key the cache holds is served from it, straight into the reader's buffer, and
// produces what a read that bypasses the cache produces - for every shape a partition takes.
SEASTAR_THREAD_TEST_CASE(test_logstor_single_key_reader_serves_a_hit_from_the_cache) {
    reader_test_env env(true);
    auto ms = make_partition_shapes(env.schema);
    env.populate(ms);

    auto bypassing = partition_slice_builder(*env.schema).with_option<query::partition_slice::option::bypass_cache>().build();

    const auto& stats = env.cache_stats();
    for (const auto& m : ms) {
        const auto hits = stats.partition_hits;
        const auto misses = stats.partition_misses;

        // The first read misses and admits the partition.
        assert_that(env.make_reader(singular_range(m))).produces(m).produces_end_of_stream();
        BOOST_REQUIRE_EQUAL(stats.partition_misses, misses + 1);
        BOOST_REQUIRE_EQUAL(stats.partition_hits, hits);

        // The second is a hit, and produces the same fragments as a read that goes to the log.
        require_same_fragments(*env.schema, env.make_reader(singular_range(m)), env.make_reader(singular_range(m), bypassing));
        BOOST_REQUIRE_EQUAL(stats.partition_hits, hits + 1);
        BOOST_REQUIRE_EQUAL(stats.partition_misses, misses + 1);
    }
}

// A hit honors the buffer bound like any other read: with the smallest bound each fill_buffer()
// delivers one fragment, and the fragments not delivered yet wait for the next call. The row is
// charged to the permit while it waits, and the charge is released when the row is pushed.
SEASTAR_THREAD_TEST_CASE(test_logstor_single_key_reader_hit_honors_max_buffer_size) {
    reader_test_env env(true);
    auto ms = make_token_ordered_mutations(env.schema, 1);
    env.populate(ms);
    assert_that(env.make_reader(singular_range(ms[0]))).produces(ms[0]).produces_end_of_stream();

    const auto hits = env.cache_stats().partition_hits;
    auto rd = env.make_reader(singular_range(ms[0]));
    auto close_rd = deferred_close(rd);
    rd.set_max_buffer_size(1);

    std::vector<mutation_fragment_v2::kind> kinds;
    // The memory charged to the permit after each fill, when the fragments of the fill are gone.
    std::vector<utils::signed_size_t> memory;
    while (!rd.is_end_of_stream()) {
        rd.fill_buffer().get();
        while (!rd.is_buffer_empty()) {
            kinds.push_back(rd.pop_mutation_fragment().mutation_fragment_kind());
        }
        memory.push_back(rd.permit().consumed_resources().memory);
    }
    BOOST_REQUIRE_EQUAL(env.cache_stats().partition_hits, hits + 1);
    BOOST_REQUIRE_EQUAL(memory.size(), 3);
    const std::vector<mutation_fragment_v2::kind> expected{
        mutation_fragment_v2::kind::partition_start,
        mutation_fragment_v2::kind::clustering_row,
        mutation_fragment_v2::kind::partition_end,
    };
    BOOST_REQUIRE(kinds == expected);
    BOOST_REQUIRE_GT(memory[0], memory[1]);
    BOOST_REQUIRE_EQUAL(memory[1], memory[2]);
}

// A cached partition that does not carry the key it was looked up by - a hash collision, or a
// corruption - is rejected by the reader with key_mismatch_error.
SEASTAR_THREAD_TEST_CASE(test_logstor_single_key_reader_rejects_a_cached_partition_of_another_key) {
    reader_test_env env(true);
    auto ms = make_token_ordered_mutations(env.schema, 2);
    env.populate(ms);

    auto& index = env.cg->logstor_index();
    primary_index_key key(ms[0].decorated_key());
    auto where = lookup_guarded_location(index, key, *env.schema);
    BOOST_REQUIRE(where);
    BOOST_REQUIRE(index.populate_cache(where->guard, key, where->location, ms[1].schema(), ms[1].key(), to_single_row_partition(mutation(ms[1]))));

    auto rd = env.make_reader(singular_range(ms[0]));
    auto close_rd = deferred_close(rd);
    BOOST_REQUIRE_THROW(rd.fill_buffer().get(), key_mismatch_error);
}

// An eviction between two reads turns the second into a miss, which admits the partition again.
SEASTAR_THREAD_TEST_CASE(test_logstor_single_key_reader_misses_after_an_eviction) {
    reader_test_env env(true);
    auto ms = make_token_ordered_mutations(env.schema, 1);
    env.populate(ms);
    const auto& m = ms[0];
    const auto& stats = env.cache_stats();

    assert_that(env.make_reader(singular_range(m))).produces(m).produces_end_of_stream();
    assert_that(env.make_reader(singular_range(m))).produces(m).produces_end_of_stream();
    BOOST_REQUIRE_EQUAL(stats.partition_hits, 1);
    BOOST_REQUIRE_EQUAL(stats.partition_misses, 1);

    // The one cached partition goes with the cache's contents.
    env.cg->logstor_index().drain_cache().get();

    assert_that(env.make_reader(singular_range(m))).produces(m).produces_end_of_stream();
    BOOST_REQUIRE_EQUAL(stats.partition_misses, 2);
    assert_that(env.make_reader(singular_range(m))).produces(m).produces_end_of_stream();
    BOOST_REQUIRE_EQUAL(stats.partition_hits, 2);
}

// The reader contract over a cached partition: next_partition() before the partition was entered
// does not skip it, and a forwarding reader produces it in clustering sub-streams.
SEASTAR_THREAD_TEST_CASE(test_logstor_single_key_reader_partition_navigation_on_a_hit) {
    reader_test_env env(true);
    auto ms = make_token_ordered_mutations(env.schema, 1);
    env.populate(ms);
    const auto& first = ms[0];
    assert_that(env.make_reader(singular_range(first))).produces(first).produces_end_of_stream();
    const auto hits = env.cache_stats().partition_hits;

    assert_that(env.make_reader(singular_range(first)))
            .next_partition()
            .produces_partition_start(first.decorated_key())
            .next_partition()
            .produces_end_of_stream();

    assert_that(env.make_reader(singular_range(first), streamed_mutation::forwarding::yes))
            .produces_partition_start(first.decorated_key())
            .produces_end_of_stream()
            .fast_forward_to(position_range::all_clustered_rows())
            .produces_row_with_key(clustering_key::make_empty())
            .produces_end_of_stream();

    BOOST_REQUIRE_EQUAL(env.cache_stats().partition_hits, hits + 2);
}

// The partition of a hit is built inside the cache's allocating section and pushed outside it, so
// an allocation failure that makes the section retry duplicates nothing: whatever allocation
// fails, a read that completes produces exactly one partition.
SEASTAR_THREAD_TEST_CASE(test_logstor_single_key_reader_hit_survives_allocation_failures) {
    reader_test_env env(true);
    auto ms = make_token_ordered_mutations(env.schema, 1);
    env.populate(ms);
    assert_that(env.make_reader(singular_range(ms[0]))).produces(ms[0]).produces_end_of_stream();

    memory::with_allocation_failures([&] {
        auto rd = env.make_reader(singular_range(ms[0]));
        auto close_rd = deferred_close(rd);
        // The hit path does not yield, so this neither suspends the thread nor lets another task
        // consume the injected failure.
        rd.fill_buffer().get();
        unsigned partition_starts = 0;
        unsigned rows = 0;
        while (!rd.is_buffer_empty()) {
            auto mf = rd.pop_mutation_fragment();
            partition_starts += mf.is_partition_start();
            rows += mf.is_clustering_row();
        }
        BOOST_REQUIRE_EQUAL(partition_starts, 1);
        BOOST_REQUIRE_EQUAL(rows, 1);
        BOOST_REQUIRE(rd.is_end_of_stream());
    });
}

// Checks that a make_record_stream_source() that fails at an allocation leaves no reference to a
// segment of the group. Each round fails one allocation of the function.
SEASTAR_THREAD_TEST_CASE(test_logstor_failed_record_source_leaves_no_segment_reference) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);
    auto m = make_kv_mutation(schema, "pk0", "separator-value");
    ls.write(m, write_target(&cg, {}), db::no_timeout).get();
    ls.flush_to_separator().get();
    cg.flush_separator().get();
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 1u);
    // The group holds the one reference.
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_at(0).ref_count, 1);

    auto& alloc_injector = memory::local_failure_injector();
    auto cancel = seastar::defer([&alloc_injector] noexcept { alloc_injector.cancel(); });
    for (uint64_t round = 0; ; ++round) {
        alloc_injector.fail_after(round);
        try {
            ls.get_segment_manager().make_record_stream_source(cg).get();
        } catch (const std::bad_alloc&) {
        }
        const bool injected = alloc_injector.failed();
        alloc_injector.cancel();

        BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_at(0).ref_count, 1);
        if (!injected) {
            break;
        }
    }
}

// The schema registry of the shard, initialized the way a node's is: what a reversed read needs,
// since the reversed schema of a table comes from it.
struct schema_registry_init {
    std::unique_ptr<db::config> config = std::make_unique<db::config>();
    gms::feature_service fs{{get_disabled_features_from_db_config(*config)}};
    schema_registry_init() {
        local_schema_registry().init(db::schema_ctxt(config->extensions(), config->murmur3_partitioner_ignore_msb_bits(),
                std::make_shared<data_dictionary::dummy_user_types_storage>(), fs),
                std::chrono::seconds(config->schema_registry_grace_period()));
    }
};

// A reversed read comes under the reversed schema, and a table without clustering columns has
// nothing to reverse: it produces what the forward read does, from the log and from the cache, and
// the cache serves it as it serves the forward read - a reversed read of a cached key is a hit,
// and so is the forward read that follows it.
SEASTAR_THREAD_TEST_CASE(test_logstor_single_key_reader_serves_a_reversed_read) {
    // Registered, as a table's schema is, so that the reversed schema is the registry's and knows
    // the table's as its own reverse.
    schema_registry_init registry;
    reader_test_env env(true, local_schema_registry().learn(make_kv_schema()));
    auto ms = make_partition_shapes(env.schema);
    env.populate(ms);

    auto reversed_schema = env.schema->get_reversed();
    BOOST_REQUIRE(reversed_schema->get_reversed() == env.schema);
    auto reversed = partition_slice_builder(*reversed_schema).with_option<query::partition_slice::option::reversed>().build();
    auto reversed_bypassing = partition_slice_builder(*reversed_schema, reversed).with_option<query::partition_slice::option::bypass_cache>().build();

    const auto& stats = env.cache_stats();
    for (const auto& m : ms) {
        const auto hits = stats.partition_hits;
        const auto misses = stats.partition_misses;

        // The forward read, drained first, misses and admits the partition; the reversed read that
        // follows is a hit, and produces the same fragments.
        require_same_fragments(*env.schema, env.make_reader(reversed_schema, singular_range(m), reversed),
                env.make_reader(singular_range(m)));
        BOOST_REQUIRE_EQUAL(stats.partition_misses, misses + 1);
        BOOST_REQUIRE_EQUAL(stats.partition_hits, hits + 1);

        // A reversed hit produces what a reversed read of the log does, and the forward read
        // after it is a hit too.
        require_same_fragments(*env.schema, env.make_reader(reversed_schema, singular_range(m), reversed),
                env.make_reader(reversed_schema, singular_range(m), reversed_bypassing));
        assert_that(env.make_reader(singular_range(m))).produces(m).produces_end_of_stream();
        BOOST_REQUIRE_EQUAL(stats.partition_hits, hits + 3);
        BOOST_REQUIRE_EQUAL(stats.partition_misses, misses + 1);
    }
}

// A slice whose row ranges exclude the one row a logstor partition has - an empty list of ranges,
// since a logstor schema has no clustering columns for a range to be built on - gets the partition
// without its row, from the log and from the cache alike.
SEASTAR_THREAD_TEST_CASE(test_logstor_single_key_reader_drops_the_row_the_slice_excludes) {
    reader_test_env env(true);
    auto ms = make_token_ordered_mutations(env.schema, 1);
    env.populate(ms);
    const auto& m = ms[0];

    auto no_rows = partition_slice_builder(*env.schema).with_ranges({}).build();
    const auto& stats = env.cache_stats();
    const auto misses = stats.partition_misses;
    const auto hits = stats.partition_hits;
    for (unsigned read = 0; read < 2; ++read) {
        assert_that(env.make_reader(singular_range(m), no_rows))
                .produces_partition_start(m.decorated_key())
                .produces_partition_end()
                .produces_end_of_stream();
    }
    BOOST_REQUIRE_EQUAL(stats.partition_misses, misses + 1);
    BOOST_REQUIRE_EQUAL(stats.partition_hits, hits + 1);
}

// A range read of cached partitions serves them from the cache, counting a hit per partition, and
// produces what a read that bypasses the cache produces - for every shape a partition takes.
SEASTAR_THREAD_TEST_CASE(test_logstor_range_reader_serves_hits_from_the_cache) {
    reader_test_env env(true);
    auto ms = make_partition_shapes(env.schema);
    env.populate(ms);
    for (const auto& m : ms) {
        assert_that(env.make_reader(singular_range(m))).produces(m).produces_end_of_stream();
    }

    auto bypassing = partition_slice_builder(*env.schema).with_option<query::partition_slice::option::bypass_cache>().build();
    const auto& stats = env.cache_stats();
    const auto hits = stats.partition_hits;
    const auto misses = stats.partition_misses;
    require_same_fragments(*env.schema, env.make_reader(query::full_partition_range),
            env.make_reader(query::full_partition_range, bypassing));
    BOOST_REQUIRE_EQUAL(stats.partition_hits, hits + ms.size());
    BOOST_REQUIRE_EQUAL(stats.partition_misses, misses);
}

// A reversed range read comes under the reversed schema, and produces what the forward read does,
// from the log and from the cache. Its reads of the cache are hits.
SEASTAR_THREAD_TEST_CASE(test_logstor_range_reader_serves_a_reversed_read) {
    // Registered, as a table's schema is, so that the reversed schema is the registry's and knows
    // the table's as its own reverse.
    schema_registry_init registry;
    reader_test_env env(true, local_schema_registry().learn(make_kv_schema()));
    auto ms = make_partition_shapes(env.schema);
    env.populate(ms);

    auto reversed_schema = env.schema->get_reversed();
    auto reversed = partition_slice_builder(*reversed_schema).with_option<query::partition_slice::option::reversed>().build();
    auto bypassing = partition_slice_builder(*env.schema).with_option<query::partition_slice::option::bypass_cache>().build();

    // A range read does not populate the cache, so both reads go to the log.
    require_same_fragments(*env.schema, env.make_reader(reversed_schema, query::full_partition_range, reversed),
            env.make_reader(query::full_partition_range, bypassing));

    for (const auto& m : ms) {
        assert_that(env.make_reader(singular_range(m))).produces(m).produces_end_of_stream();
    }
    const auto& stats = env.cache_stats();
    const auto hits = stats.partition_hits;
    const auto misses = stats.partition_misses;
    require_same_fragments(*env.schema, env.make_reader(reversed_schema, query::full_partition_range, reversed),
            env.make_reader(query::full_partition_range, bypassing));
    BOOST_REQUIRE_EQUAL(stats.partition_hits, hits + ms.size());
    BOOST_REQUIRE_EQUAL(stats.partition_misses, misses);
}

// Checks that a store whose segment pool keeps failing to refill still stops. Nothing waits for a
// segment, so the stop waits only for the refill of the pool, which it stops between two of its
// attempts.
SEASTAR_THREAD_TEST_CASE(test_logstor_stops_while_segment_allocation_fails) {
    if constexpr (!std::is_same_v<utils::error_injection_type, utils::error_injection<true>>) {
        return;
    }

    tmpdir dir;

    // The store has more segments than the pool holds, so that the refill of the pool allocates new
    // segments and does not wait for a freed segment.
    constexpr size_t segment_size = 128 * 1024;
    constexpr size_t file_size = 32 * segment_size;
    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path(), {
        .segment_size = segment_size,
        .file_size = file_size,
        .disk_size = 8 * file_size,
    }), cache.shared_tracker, no_tables);
    ls.do_recovery().get();

    // The pool is empty when the store starts, so the first allocation of the refill fails.
    utils::get_local_injector().enable("logstor_allocate_segment_fail");
    auto disable_injection = seastar::defer([] noexcept {
        utils::get_local_injector().disable("logstor_allocate_segment_fail");
    });

    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    // The refill waits before its next attempt, and the count grows before that wait, so the stop
    // starts during the wait.
    BOOST_REQUIRE(eventually_true([] { return segment_manager_metric("segment_allocation_failures") > 0; }));

    ls.stop().get();
}

// Checks that a write that waits for a segment fails when the segment pool cannot allocate one, and
// does not wait forever. The write gets the error of the failed allocation. When allocation works
// again, writes succeed again.
SEASTAR_THREAD_TEST_CASE(test_logstor_write_fails_when_segment_allocation_fails) {
    if constexpr (!std::is_same_v<utils::error_injection_type, utils::error_injection<true>>) {
        return;
    }

    auto schema = make_kv_schema();
    tmpdir dir;

    // The store has more segments than the pool holds, so the pool allocates new segments while the
    // writes take segments from the pool.
    constexpr size_t segment_size = 128 * 1024;
    constexpr size_t file_size = 32 * segment_size;
    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path(), {
        .segment_size = segment_size,
        .file_size = file_size,
        .disk_size = 8 * file_size,
    }), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    const auto before = make_kv_mutation(schema, "before", "value");
    write_and_flush_segment(ls, cg, before);

    utils::get_local_injector().enable("logstor_allocate_segment_fail");
    auto disable_injection = seastar::defer([] noexcept {
        utils::get_local_injector().disable("logstor_allocate_segment_fail");
    });

    // Each write takes most of a segment, so each write takes at least one segment from the pool.
    // The pool cannot replace them, thus a write must wait for a segment after some writes. That
    // write gets the error of the failed allocation.
    // The loop does not wait for the separator, because the separator tries a failed flush again
    // until the allocation works again.
    const auto value = sstring(segment_size * 5 / 8, 'x');
    std::exception_ptr write_error;
    for (size_t i = 0; i < 1000 && !write_error; ++i) {
        try {
            ls.write(make_kv_mutation(schema, seastar::format("pk{}", i), value), cg.target(), db::no_timeout).get();
        } catch (...) {
            write_error = std::current_exception();
        }
    }
    BOOST_REQUIRE(write_error);
    BOOST_REQUIRE_GT(segment_manager_metric("segment_allocation_failures"), 0u);
    try {
        std::rethrow_exception(write_error);
    } catch (const std::runtime_error& e) {
        BOOST_REQUIRE_EQUAL(std::string_view(e.what()), "segment allocation failed by injection");
    }

    utils::get_local_injector().disable("logstor_allocate_segment_fail");

    const auto after = make_kv_mutation(schema, "after", "value");
    write_and_flush_segment(ls, cg, after);
    for (const auto& expected : {before, after}) {
        auto actual = read_mutation(ls, schema, cg.logstor_index(), expected.decorated_key(), schema->full_slice()).get();
        BOOST_REQUIRE(actual);
        assert_that(*actual).is_equal_to(expected);
    }
}

// Checks that the store continues with free segments when it cannot allocate a new segment, because
// the format of its file failed.
// The segment allocator tries the new segment again on each allocation, but it uses a free segment
// when the new segment fails.
// When the format works again, the next allocation of a file after the retry interval formats the
// file, and the store grows again.
SEASTAR_THREAD_TEST_CASE(test_logstor_uses_free_segments_when_file_format_fails) {
    if constexpr (!std::is_same_v<utils::error_injection_type, utils::error_injection<true>>) {
        return;
    }

    auto schema = make_kv_schema();
    tmpdir dir;

    constexpr size_t segment_size = 128 * 1024;
    constexpr size_t file_size = 32 * segment_size;
    shared_logstor_cache cache;
    test_table_catalog no_tables;
    logstor ls(make_test_logstor_config(dir.path(), {
        .segment_size = segment_size,
        .file_size = file_size,
        .disk_size = 8 * file_size,
        .format_on_startup = false,
    }), cache.shared_tracker, no_tables);
    ls.do_recovery().get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    auto& sm = ls.get_segment_manager();
    test_logstor_group cg(schema, ls);

    auto file_path = [&] (file_id_t file_id) {
        return file_name::data(this_shard_id(), file_id).in(dir.path()).string();
    };

    // The first write takes the active segment, and the segment pool fills itself, which allocates
    // the first files. The pool holds 4 files of segments, so the store is in the fifth file when the
    // pool is full. Wait for the background format of the next file, and then make each later format
    // fail. The format checks the injection before it creates the file, thus the format of that file is
    // not affected.
    ls.write(make_kv_mutation(schema, "first", "value"), cg.target(), db::no_timeout).get();
    BOOST_REQUIRE(eventually_true([&] { return sm.get_usage().disk_usage >= 5 * file_size; }));
    const auto allocated_files = sm.get_usage().disk_usage / file_size;
    BOOST_REQUIRE(eventually_true([&] { return seastar::file_exists(file_path(allocated_files)).get(); }));
    utils::get_local_injector().enable("logstor_format_file_fail");
    auto disable_injection = seastar::defer([] noexcept {
        utils::get_local_injector().disable("logstor_format_file_fail");
    });

    // Each write takes two segments: a mixed segment, which is free again after the separator flush,
    // and a segment for the group. The pool and the new segments of the formatted files are not
    // sufficient for these writes, thus the pool must also use free segments.
    const auto value = sstring(segment_size * 5 / 8, 'x');
    for (size_t i = 0; i < 150; ++i) {
        write_and_flush_segment(ls, cg, make_kv_mutation(schema, seastar::format("pk{}", i), value));
    }

    // The file after the formatted files was not allocated, because its format failed. The count is
    // exact because the refill of the pool was idle, with a full pool, when the injection was enabled.
    BOOST_REQUIRE_EQUAL(sm.get_usage().disk_usage, (allocated_files + 1) * file_size);

    // When the format works again, the allocation of the next file tries the format again after the
    // retry interval of the test config. The writes continue until the store allocates that file.
    utils::get_local_injector().disable("logstor_format_file_fail");
    for (size_t i = 150; sm.get_usage().disk_usage < (allocated_files + 2) * file_size; ++i) {
        BOOST_REQUIRE_LT(i, 1000u);
        write_and_flush_segment(ls, cg, make_kv_mutation(schema, seastar::format("pk{}", i), value));
    }
}

// Checks that the registry parses a mapping that it gets in serialized form, that it adds nothing
// for a mapping that does not parse, that erase_if() erases the entries that match, and that a
// version is not taken under a second table.
SEASTAR_THREAD_TEST_CASE(test_logstor_column_mapping_registry) {
    auto schema = make_kv_schema();
    auto altered = schema_builder(schema).with_column("w", int32_type).build();

    column_mapping_registry written;
    const auto& from_schema = written.add(*schema);
    BOOST_REQUIRE(from_schema.mapping == schema->get_column_mapping());
    BOOST_REQUIRE_EQUAL(written.find(schema->version()), &from_schema);
    BOOST_REQUIRE_EQUAL(&written.add(*schema), &from_schema);
    BOOST_REQUIRE(!written.find(altered->version()));

    // A serialized mapping is parsed. A registered version gives its entry, and the new bytes are not
    // parsed.
    column_mapping_registry scanned;
    const auto& from_table = scanned.add(schema->id(), schema->version(), from_schema.serialized);
    BOOST_REQUIRE(from_table.mapping == schema->get_column_mapping());
    BOOST_REQUIRE(from_table.serialized == from_schema.serialized);
    BOOST_REQUIRE_EQUAL(&scanned.add(schema->id(), schema->version(), bytes_view(from_schema.serialized).substr(1)), &from_table);
    BOOST_REQUIRE_EQUAL(&scanned.add(*schema), &from_table);

    // A mapping cut short, or with bytes after its end, does not parse, and nothing is added.
    const auto& altered_from_schema = written.add(*altered);
    const auto truncated = bytes_view(altered_from_schema.serialized).substr(0, altered_from_schema.serialized.size() - 1);
    BOOST_REQUIRE_THROW(scanned.add(altered->id(), altered->version(), truncated), std::runtime_error);
    bytes with_trailing_byte(altered_from_schema.serialized.size() + 1, int8_t(0));
    std::ranges::copy(altered_from_schema.serialized, with_trailing_byte.begin());
    BOOST_REQUIRE_THROW(scanned.add(altered->id(), altered->version(), with_trailing_byte), std::runtime_error);
    BOOST_REQUIRE(!scanned.find(altered->version()));
    BOOST_REQUIRE_EQUAL(scanned.size(), 1u);

    // erase_if() erases the entries that match, and only those.
    const auto& altered_from_table = scanned.add(altered->id(), altered->version(), altered_from_schema.serialized);
    BOOST_REQUIRE(altered_from_table.mapping == altered->get_column_mapping());
    BOOST_REQUIRE_EQUAL(scanned.erase_if([&] (const schema_mapping& m) { return m.schema_version == altered->version(); }), 1u);
    BOOST_REQUIRE(!scanned.find(altered->version()));
    BOOST_REQUIRE_EQUAL(scanned.find(schema->version()), &from_table);

    // A version of one table is not taken under another, from a schema table or from a schema.
    BOOST_REQUIRE_THROW(scanned.add(table_id::create_random_id(), schema->version(), from_schema.serialized), std::runtime_error);
    column_mapping_registry other_table;
    other_table.add(table_id::create_random_id(), schema->version(), from_schema.serialized);
    BOOST_REQUIRE_THROW(other_table.add(*schema), std::runtime_error);
}

namespace {

// A started logstor over a new test directory, with its cache. The destructor stops the logstor.
class started_logstor {
    tmpdir _dir;
    shared_logstor_cache _cache;
    test_table_catalog _no_tables;
    logstor _ls;
public:
    explicit started_logstor(logstor_params params = {})
        : _ls(make_test_logstor_config(_dir.path(), std::move(params)), _cache.shared_tracker, _no_tables) {
        _ls.do_recovery().get();
        _ls.start().get();
    }

    ~started_logstor() {
        _ls.stop().get();
    }

    logstor& ls() noexcept {
        return _ls;
    }

    const std::filesystem::path& dir() const noexcept {
        return _dir.path();
    }
};

// Returns the value of the metric `name` of the store on this shard.
uint64_t store_metric(std::string_view name) {
    uint64_t value = 0;
    for (const auto& [family_name, family] : seastar::metrics::impl::get_value_map()) {
        for (const auto& [labels, metric] : family) {
            if (metric && metric->get_id().group_name() == "logstor" && metric->get_id().name() == name) {
                value += metric->get_function()().ui();
            }
        }
    }
    return value;
}

// Requires the counts of the writes that found a stored record with their timestamp.
void require_tied_writes(uint64_t tied, uint64_t contained, uint64_t merged) {
    BOOST_REQUIRE_EQUAL(store_metric("tied_writes"), tied);
    BOOST_REQUIRE_EQUAL(store_metric("tied_writes_contained"), contained);
    BOOST_REQUIRE_EQUAL(store_metric("tied_writes_merged"), merged);
    BOOST_REQUIRE_EQUAL(store_metric("write_failures"), 0u);
}

future<> start_write(logstor& ls, test_logstor_group& cg, const mutation& m) {
    return ls.write(m, cg.target(), db::no_timeout);
}

void write_and_wait(logstor& ls, test_logstor_group& cg, const mutation& m) {
    start_write(ls, cg, m).get();
}

// Requires that a read of the key of `expected` gives `expected`.
void require_stored(logstor& ls, test_logstor_group& cg, const mutation& expected) {
    auto actual = read_mutation(ls, expected.schema(), cg.logstor_index(), expected.decorated_key(), expected.schema()->full_slice()).get();
    BOOST_REQUIRE(actual);
    assert_that(*actual).is_equal_to(expected);
}

record_location stored_location(test_logstor_group& cg, const mutation& m) {
    const auto entry = cg.logstor_index().find(primary_index_key(m.decorated_key()));
    BOOST_REQUIRE(entry);
    return entry->location;
}

// Writes the mutation of the key "pk0" and two other keys, each into a full segment of its own, so
// that a compaction of the group has three segments to merge and moves the record of "pk0".
void write_to_segments_that_a_compaction_merges(logstor& ls, test_logstor_group& cg, const mutation& pk0) {
    auto schema = pk0.schema();
    const auto ts = record_timestamp(pk0);
    for (const sstring pk : {"pk1", "pk2"}) {
        mutation other(schema, dht::decorate_key(*schema, partition_key::from_single_value(*schema, serialized(pk))));
        other.partition().clustered_row(*schema, clustering_key::make_empty()).apply(row_marker(ts));
        write_and_flush_segment(ls, cg, other);
    }
    write_and_flush_segment(ls, cg, pk0);
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 3u);
}

}

// Two writes of one key with one timestamp, where each has content that the other one does not
// have, leave their merge, in both orders of arrival. The second write of each order finds the
// first one in the index, reads it, and stores the merge.
SEASTAR_THREAD_TEST_CASE(test_logstor_tied_writes_merge_in_both_orders) {
    auto schema = make_two_column_schema();
    const auto ts = api::timestamp_type(1);
    const auto two_cells = make_row_mutation(schema, ts, {{"v", "a"}, {"w", "b"}});
    const auto larger_v = make_row_mutation(schema, ts, {{"v", "c"}});
    const auto merge = make_row_mutation(schema, ts, {{"v", "c"}, {"w", "b"}});

    for (const auto& [first, second] : {std::pair(two_cells, larger_v), std::pair(larger_v, two_cells)}) {
        started_logstor store;
        auto& ls = store.ls();
        test_logstor_group cg(schema, ls);

        write_and_wait(ls, cg, first);
        write_and_wait(ls, cg, second);

        require_stored(ls, cg, merge);
        require_tied_writes(1, 0, 1);
    }
}

// A write whose content is already stored with its timestamp appends nothing, and the store counts
// it as a write and not as a failure. The copies that the separator and compaction make of the
// stored record do not change this.
SEASTAR_THREAD_TEST_CASE(test_logstor_tied_write_of_stored_content_appends_nothing) {
    auto schema = make_kv_schema();
    started_logstor store;
    auto& ls = store.ls();
    test_logstor_group cg(schema, ls);
    auto compaction_guard = std::make_optional(ls.get_compaction_manager().disable_compaction(cg).get());

    const auto m = make_kv_mutation(schema, "pk0", "v0", api::timestamp_type(1));
    write_and_wait(ls, cg, m);

    const auto bytes_written = segment_manager_metric("bytes_written");
    write_and_wait(ls, cg, m);
    require_tied_writes(1, 1, 0);
    BOOST_REQUIRE_EQUAL(segment_manager_metric("bytes_written"), bytes_written);

    // The separator moves the record to a full segment, and a compaction moves it again.
    ls.flush_to_separator().get();
    cg.flush_separator().get();
    write_to_segments_that_a_compaction_merges(ls, cg, make_kv_mutation(schema, "pk0", "v0", api::timestamp_type(1)));
    require_tied_writes(2, 2, 0);
    const auto location_before_compaction = stored_location(cg, m);
    compaction_guard.reset();
    ls.get_compaction_manager().submit(cg);
    compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();
    BOOST_REQUIRE(stored_location(cg, m) != location_before_compaction);

    const auto bytes_written_after_copies = segment_manager_metric("bytes_written");
    write_and_wait(ls, cg, m);
    require_tied_writes(3, 3, 0);
    BOOST_REQUIRE_EQUAL(segment_manager_metric("bytes_written"), bytes_written_after_copies);
    require_stored(ls, cg, m);
}

// A write with a lower timestamp than the stored record of its key appends nothing, and the store
// counts it as a write and not as a failure.
SEASTAR_THREAD_TEST_CASE(test_logstor_superseded_write_appends_nothing) {
    auto schema = make_kv_schema();
    started_logstor store;
    auto& ls = store.ls();
    test_logstor_group cg(schema, ls);
    auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    const auto stored = make_kv_mutation(schema, "pk0", "v1", api::timestamp_type(2));
    write_and_wait(ls, cg, stored);

    const auto bytes_written = segment_manager_metric("bytes_written");
    write_and_wait(ls, cg, make_kv_mutation(schema, "pk0", "v0", api::timestamp_type(1)));
    BOOST_REQUIRE_EQUAL(segment_manager_metric("bytes_written"), bytes_written);
    BOOST_REQUIRE_EQUAL(store_metric("write_failures"), 0u);
    require_stored(ls, cg, stored);
}

// Of two values of one column with one timestamp, the larger value stays, and not the value of the
// later write. This is the rule that a read at QUORUM applies when it merges the answers of two
// replicas, so a replica gives the same value as such a read.
SEASTAR_THREAD_TEST_CASE(test_logstor_tied_writes_keep_the_larger_value_and_not_the_later_one) {
    auto schema = make_kv_schema();
    started_logstor store;
    auto& ls = store.ls();
    test_logstor_group cg(schema, ls);

    const auto larger = make_kv_mutation(schema, "pk0", "v2", api::timestamp_type(1));
    const auto smaller = make_kv_mutation(schema, "pk0", "v1", api::timestamp_type(1));

    write_and_wait(ls, cg, larger);
    write_and_wait(ls, cg, smaller);

    require_stored(ls, cg, larger);
    require_tied_writes(1, 1, 0);
}

// A write whose merge with the stored record of the same timestamp is larger than the maximum
// record size fails, although each of the two records is smaller, and the stored record stays.
SEASTAR_THREAD_TEST_CASE(test_logstor_tied_write_fails_when_the_merge_exceeds_the_maximum_record_size) {
    auto schema = make_two_column_schema();
    started_logstor store;
    auto& ls = store.ls();
    test_logstor_group cg(schema, ls);

    const size_t max_size = chunk_layout::max_record_size_any_kind(ls.get_segment_manager().get_segment_size(),
            ls.get_segment_manager().column_mappings().add(*schema));
    const sstring half(max_size / 2, 'x');
    const auto ts = api::timestamp_type(1);
    const auto only_v = make_row_mutation(schema, ts, {{"v", half}});
    write_and_wait(ls, cg, only_v);

    auto ep = failure_of(start_write(ls, cg, make_row_mutation(schema, ts, {{"w", half}})));
    auto* ex = try_catch<std::runtime_error>(ep);
    BOOST_REQUIRE(ex);
    BOOST_REQUIRE_NE(std::string_view(ex->what()).find("The merge of a write"), std::string_view::npos);
    BOOST_REQUIRE_EQUAL(store_metric("tied_writes"), 1u);
    BOOST_REQUIRE_EQUAL(store_metric("tied_writes_merged"), 0u);
    BOOST_REQUIRE_EQUAL(store_metric("write_failures"), 1u);
    require_stored(ls, cg, only_v);
}

// A deletion and a row with one timestamp leave the deletion in both orders of arrival, because a
// tombstone wins against a row marker and a cell of the same timestamp, and the merge drops the row
// that the tombstone covers. So the deletion contains the row, and neither order writes a merge.
SEASTAR_THREAD_TEST_CASE(test_logstor_tied_deletion_and_row_leave_a_deletion_in_both_orders) {
    auto schema = make_two_column_schema();
    const auto ts = api::timestamp_type(1);
    const auto row = make_row_mutation(schema, ts, {{"v", "a"}});
    const auto deletion = make_deletion(schema, ts);

    struct order {
        const mutation& first;
        const mutation& second;
        uint64_t contained;
    };
    for (const auto& [first, second, contained] : {order{row, deletion, 0}, order{deletion, row, 1}}) {
        started_logstor store;
        auto& ls = store.ls();
        test_logstor_group cg(schema, ls);

        write_and_wait(ls, cg, first);
        write_and_wait(ls, cg, second);

        require_stored(ls, cg, deletion);
        require_tied_writes(1, contained, 0);
    }
}

// Two writes of one key with one timestamp that are in flight together both find no stored record
// before they append. The second one finds the tie when it installs its record. Its record is on
// disk with no index entry, so it reads the record back and merges it with the stored one.
SEASTAR_THREAD_TEST_CASE(test_logstor_tied_write_found_at_the_insert_merges) {
    auto schema = make_two_column_schema();
    const auto ts = api::timestamp_type(1);
    started_logstor store;
    auto& ls = store.ls();
    test_logstor_group cg(schema, ls);

    const auto only_v = make_row_mutation(schema, ts, {{"v", "a"}});
    const auto only_w = make_row_mutation(schema, ts, {{"w", "b"}});

    auto first = start_write(ls, cg, only_v);
    auto second = start_write(ls, cg, only_w);
    first.get();
    second.get();

    require_stored(ls, cg, make_row_mutation(schema, ts, {{"v", "a"}, {"w", "b"}}));
    require_tied_writes(1, 0, 1);
}

// Two writes of the same content that are in flight together leave one of the two records in the
// index. The second write finds the tie when it installs its record, and it stores nothing more.
SEASTAR_THREAD_TEST_CASE(test_logstor_tied_write_found_at_the_insert_with_stored_content) {
    auto schema = make_kv_schema();
    started_logstor store;
    auto& ls = store.ls();
    test_logstor_group cg(schema, ls);

    const auto m = make_kv_mutation(schema, "pk0", "v0", api::timestamp_type(1));

    auto first = start_write(ls, cg, m);
    auto second = start_write(ls, cg, m);
    first.get();
    second.get();

    require_stored(ls, cg, m);
    require_tied_writes(1, 1, 0);
}

#ifdef SCYLLA_ENABLE_ERROR_INJECTION

// Waits until a fiber waits on the injection `name`.
void wait_for_waiter(std::string_view name) {
    while (utils::get_local_injector().waiters(name) == 0) {
        seastar::sleep(std::chrono::milliseconds(1)).get();
    }
}

// A write that finds the tie at the insert, and whose record contains the stored one, appends its
// record a second time and installs the second one. It does not install the first one, because
// the separator can copy the buffer of the first one and free its mixed segment while the write
// reads the stored record. An index entry at the first location would then point into a free
// segment, or the free of the segment would find a live record in it.
// The test holds the write before its insert while the stored record is written, so the write
// finds the tie at the insert. The test then parks the write in the read of the stored record,
// switches the active segment, and starts the separator flushes. The flush of the group moves the
// stored record and then waits for the read guard of the write, so the write reads the stored
// record again at its new location.
SEASTAR_THREAD_TEST_CASE(test_logstor_tied_write_does_not_install_a_record_that_the_separator_can_free) {
    auto schema = make_two_column_schema();
    auto other_schema = make_kv_schema();
    const auto ts = api::timestamp_type(1);
    started_logstor store;
    auto& ls = store.ls();
    test_logstor_group cg(schema, ls);
    test_logstor_group other_cg(other_schema, ls);
    auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    const auto only_v = make_row_mutation(schema, ts, {{"v", "a"}});
    const auto both = make_row_mutation(schema, ts, {{"v", "a"}, {"w", "b"}});

    auto& injector = utils::get_local_injector();
    const auto hold_insert = "logstor_write_wait_before_insert";
    const auto hold_read = "logstor_write_wait_in_tie_read";

    // Two writes that are in flight together can install their records in either order, so the
    // test sets the order with the injection before the insert. The write of `only_v` does not
    // wait there, because a one-shot injection does not fire again while it waits.
    injector.enable(hold_insert, true);
    auto second = start_write(ls, cg, both);
    wait_for_waiter(hold_insert);
    write_and_wait(ls, cg, only_v);
    injector.enable(hold_read, true);
    injector.receive_message(hold_insert);
    wait_for_waiter(hold_read);
    const auto mixed_segment = stored_location(cg, only_v).segment;

    // Writes of another table fill the active segment, so that the store switches to a new one and
    // the segment of the two records can be freed.
    const sstring filler(16 * 1024, 'x');
    for (int i = 0; i < 10; ++i) {
        write_and_wait(ls, other_cg, make_kv_mutation(other_schema, fmt::format("pk{}", i), filler));
    }
    const auto segments_freed = segment_manager_metric("segments_freed");
    ls.flush_to_separator().get();
    other_cg.flush_separator().get();
    auto group_flush = cg.flush_separator();
    while (stored_location(cg, only_v).segment == mixed_segment) {
        seastar::sleep(std::chrono::milliseconds(1)).get();
    }
    BOOST_REQUIRE(!group_flush.available());
    BOOST_REQUIRE(!second.available());

    injector.receive_message(hold_read);
    second.get();
    group_flush.get();

    require_stored(ls, cg, both);
    require_tied_writes(1, 0, 0);
    BOOST_REQUIRE(stored_location(cg, both).segment != mixed_segment);
    BOOST_REQUIRE_GT(segment_manager_metric("segments_freed"), segments_freed);

    // The second record of the write goes through the separator and a read like every record.
    ls.flush_to_separator().get();
    cg.flush_separator().get();
    require_stored(ls, cg, both);
}

// A compaction moves the stored record while a tied write reads it. The compaction updates the
// index first and frees the old segment only after the read guard of the write is gone, so the
// read is safe. The write then finds another location in the index than the one that it read, so
// it reads the record again there before it stores the merge.
SEASTAR_THREAD_TEST_CASE(test_logstor_tied_write_reads_again_a_record_that_moved_during_the_read) {
    auto schema = make_two_column_schema();
    const auto ts = api::timestamp_type(1);
    started_logstor store;
    auto& ls = store.ls();
    test_logstor_group cg(schema, ls);
    auto compaction_guard = std::make_optional(ls.get_compaction_manager().disable_compaction(cg).get());

    const auto only_v = make_row_mutation(schema, ts, {{"v", "a"}});
    const auto only_w = make_row_mutation(schema, ts, {{"w", "b"}});
    write_to_segments_that_a_compaction_merges(ls, cg, only_v);
    const auto location_before = stored_location(cg, only_v);

    auto& injector = utils::get_local_injector();
    const auto hold_read = "logstor_write_wait_in_tie_read";
    injector.enable(hold_read, true);
    auto write = start_write(ls, cg, only_w);
    wait_for_waiter(hold_read);

    compaction_guard.reset();
    ls.get_compaction_manager().submit(cg);
    auto compaction_done = ls.get_compaction_manager().disable_compaction(cg);
    while (stored_location(cg, only_v) == location_before) {
        seastar::sleep(std::chrono::milliseconds(1)).get();
    }
    BOOST_REQUIRE(!compaction_done.available());

    injector.receive_message(hold_read);
    write.get();
    compaction_guard = compaction_done.get();

    require_stored(ls, cg, make_row_mutation(schema, ts, {{"v", "a"}, {"w", "b"}}));
    require_tied_writes(1, 0, 1);
}

// A compaction moves the stored record after a tied write decided what to store and before its
// record is on disk. The write installs its record only over the index value that it compared
// with, so the install fails, the record stays on disk with no index entry, and the write decides
// and appends again.
SEASTAR_THREAD_TEST_CASE(test_logstor_tied_write_appends_again_when_the_stored_record_moved_during_the_append) {
    auto schema = make_two_column_schema();
    const auto ts = api::timestamp_type(1);
    started_logstor store;
    auto& ls = store.ls();
    test_logstor_group cg(schema, ls);
    auto compaction_guard = std::make_optional(ls.get_compaction_manager().disable_compaction(cg).get());

    const auto only_v = make_row_mutation(schema, ts, {{"v", "a"}});
    const auto only_w = make_row_mutation(schema, ts, {{"w", "b"}});
    write_to_segments_that_a_compaction_merges(ls, cg, only_v);
    const auto location_before = stored_location(cg, only_v);

    auto& injector = utils::get_local_injector();
    const auto hold_append = "logstor_write_wait_before_append";
    injector.enable(hold_append, true);
    auto write = start_write(ls, cg, only_w);
    wait_for_waiter(hold_append);

    compaction_guard.reset();
    ls.get_compaction_manager().submit(cg);
    compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();
    BOOST_REQUIRE(stored_location(cg, only_v) != location_before);

    const auto bytes_written = segment_manager_metric("bytes_written");
    injector.receive_message(hold_append);
    write.get();

    require_stored(ls, cg, make_row_mutation(schema, ts, {{"v", "a"}, {"w", "b"}}));
    require_tied_writes(1, 0, 1);
    // The write appended the merge two times, each time in a chunk of its own.
    BOOST_REQUIRE_EQUAL(segment_manager_metric("bytes_written") - bytes_written, 2 * ondisk::block_alignment);
}

// A tied write keeps its write target until it ends, also while it reads the stored record and
// has no record in a write buffer. So a compaction group cannot stop under the write.
SEASTAR_THREAD_TEST_CASE(test_logstor_tied_write_holds_its_target_until_it_ends) {
    auto schema = make_two_column_schema();
    const auto ts = api::timestamp_type(1);
    started_logstor store;
    auto& ls = store.ls();
    test_logstor_group cg(schema, ls);

    write_and_wait(ls, cg, make_row_mutation(schema, ts, {{"v", "a"}}));

    auto& injector = utils::get_local_injector();
    const auto hold_read = "logstor_write_wait_in_tie_read";
    injector.enable(hold_read, true);
    seastar::gate group_gate;
    auto write = ls.write(make_row_mutation(schema, ts, {{"w", "b"}}),
            write_target{.cg = &cg, .alive_holder = group_gate.hold()}, db::no_timeout);
    wait_for_waiter(hold_read);

    auto group_stopped = group_gate.close();
    BOOST_REQUIRE(!group_stopped.available());

    injector.receive_message(hold_read);
    write.get();
    group_stopped.get();
    require_tied_writes(1, 0, 1);
}

#endif // SCYLLA_ENABLE_ERROR_INJECTION

namespace {

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
// Waits until `ready` returns true, and returns false when it does not within 30 seconds.
// A test that holds a fiber at an injection checks the result without a stop of the test, because
// the fiber can use the objects of the test, so the test must release the fiber and wait for it first.
// The deadline is shorter than the 60 second timeout of the injections that hold the fibers, because
// an injection that times out raises an internal error, which ends the test process.
bool wait_for(std::function<bool()> ready) {
    const auto deadline = seastar::lowres_clock::now() + std::chrono::seconds(30);
    while (!ready()) {
        if (seastar::lowres_clock::now() >= deadline) {
            return false;
        }
        seastar::sleep(std::chrono::milliseconds(1)).get();
    }
    return true;
}

// Waits until `ready` returns true, and fails the test when it does not within 30 seconds, so that a
// regression fails the test and does not hang it.
void wait_until(std::function<bool()> ready, std::string_view what) {
    BOOST_REQUIRE_MESSAGE(wait_for(std::move(ready)), fmt::format("Timed out waiting for {}", what));
}
#endif

} // anonymous namespace

// The erased range of an erase covers the range of the erase and nothing else, so the keys outside
// it stay, on disk and in the rebuilt index alike.
SEASTAR_THREAD_TEST_CASE(test_logstor_erase_covers_only_its_range) {
    auto schema = make_kv_schema();
    started_logstor store;
    auto& ls = store.ls();

    test_logstor_group cg(schema, ls);
    auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    // Each key is written twice, first to a segment of the group, and then to the shared mixed
    // segment.
    constexpr size_t key_count = 8;
    const auto keys = make_token_ordered_keys(schema, key_count);
    std::vector<mutation> ms;
    for (const auto& key : keys) {
        ms.push_back(make_kv_mutation(schema, key, "v1", api::timestamp_type(1)));
    }
    write_and_flush_segment(ls, cg, ms);
    for (const auto& key : keys) {
        ls.write(make_kv_mutation(schema, key, "v2", api::timestamp_type(2)), cg.target(), db::no_timeout).get();
    }
    ls.flush_to_separator().get();
    require_recovery_matches(ls, schema, cg.logstor_index());
    // The range covers only a part of the group, so the erase needs the separator buffers of the
    // group to hold no record.
    cg.flush_separator().get();

    // The range is the lower half, with an exclusive start and an inclusive end, as the range of a
    // tablet has.
    const auto range = dht::token_range::make({dht::minimum_token(), false}, {ms[key_count / 2 - 1].token(), true});
    ls.erase(cg.logstor_index(), range, list_of({&cg})).get();

    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, key_count / 2);
    for (size_t i = 0; i < key_count; ++i) {
        const auto found = lookup_location(cg.logstor_index(), make_index_key(*schema, ms[i].decorated_key()), *schema).has_value();
        BOOST_REQUIRE_EQUAL(found, i >= key_count / 2);
    }
    require_recovery_matches(ls, schema, cg.logstor_index());
}

// A range that holds no token has nothing to erase, so the erase returns before it drains anything,
// saves no erased range and leaves the index as it was.
SEASTAR_THREAD_TEST_CASE(test_logstor_erase_of_an_empty_range_does_nothing) {
    auto schema = make_kv_schema();
    started_logstor store;
    auto& ls = store.ls();

    test_logstor_group cg(schema, ls);
    auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    ls.write(make_kv_mutation(schema, "pk0", "v0"), cg.target(), db::no_timeout).get();
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 1u);

    const auto token = dht::token::from_int64(10);
    for (const auto& range : {
            dht::token_range::make({token, false}, {dht::token::from_int64(11), false}),
            dht::token_range::make({token, true}, {dht::token::from_int64(9), true}),
            dht::token_range::make_starting_with({dht::token::from_int64(std::numeric_limits<int64_t>::max()), false})}) {
        ls.erase(cg.logstor_index(), range, list_of({&cg})).get();
    }

    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 1u);
    BOOST_REQUIRE(erased_ranges::load(store.dir(), this_shard_id()).get().empty());
    ls.flush_to_separator().get();
    require_recovery_matches(ls, schema, cg.logstor_index());
}

// The caller of an erase gives the groups of the range. A group that the compaction manager no
// longer has is a stopped group, and one erase frees the segments of a registered group and of a
// stopped group.
SEASTAR_THREAD_TEST_CASE(test_logstor_erase_frees_the_segments_of_a_stopped_group) {
    auto schema = make_kv_schema();
    started_logstor store;
    auto& ls = store.ls();

    test_logstor_group cg(schema, ls);
    test_logstor_group stopped_cg(schema, ls, cg.logstor_index());
    auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    write_and_flush_segment(ls, cg, make_kv_mutation(schema, "pk0", "v0"));
    write_and_flush_segment(ls, stopped_cg, make_kv_mutation(schema, "pk1", "v1"));
    ls.get_compaction_manager().remove(stopped_cg).get();
    BOOST_REQUIRE(ls.get_compaction_manager().is_registered(cg));
    BOOST_REQUIRE(!ls.get_compaction_manager().is_registered(stopped_cg));
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 1u);
    BOOST_REQUIRE_EQUAL(stopped_cg.logstor_segments().segment_count(), 1u);
    const auto segments_freed = read_segment_manager_metric("segments_freed");

    ls.erase(cg.logstor_index(), dht::token_range(), list_of({&cg, &stopped_cg})).get();

    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 0u);
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("segments_freed"), segments_freed + 2);
    BOOST_REQUIRE(cg.logstor_segments().empty());
    BOOST_REQUIRE(stopped_cg.logstor_segments().empty());
}

// An erase does not free a segment that has another reference, as when a migration streams the
// segment out. The erased range covers the records of the segment, so the erase only takes the
// segment out of the group, the reader can still read it, and the last reference frees it.
SEASTAR_THREAD_TEST_CASE(test_logstor_erase_leaves_a_referenced_segment_to_its_reference) {
    auto schema = make_kv_schema();
    started_logstor store;
    auto& ls = store.ls();

    auto& sm = ls.get_segment_manager();
    test_logstor_group cg(schema, ls);
    auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    write_and_flush_segment(ls, cg, make_kv_mutation(schema, "pk0", "v0", api::timestamp_type(1)));
    write_and_flush_segment(ls, cg, make_kv_mutation(schema, "pk1", "v0", api::timestamp_type(1)));
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 2u);

    // A record stream source holds such references to the segments of its group.
    segment_manager_test_access access(sm);
    std::vector<segment_ref> refs;
    for (const auto segment_id : segment_ids(ls, cg)) {
        refs.push_back(access.make_segment_ref(segment_id));
    }
    BOOST_REQUIRE_EQUAL(refs.size(), 2u);

    ls.erase(cg.logstor_index(), dht::token_range(), list_of({&cg})).get();
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 0u);
    BOOST_REQUIRE(cg.logstor_segments().empty());

    // The holder of the references can still read the segments.
    for (const auto& ref : refs) {
        size_t chunk_count = 0;
        access.read_chunks(ref.id(), [&chunk_count] (const scanned_chunk& chunk) {
            ++chunk_count;
            BOOST_REQUIRE(chunk.body_valid());
            BOOST_REQUIRE(chunk.info().kind() == segment_kind::full);
            return make_ready_future<>();
        }).get();
        BOOST_REQUIRE_EQUAL(chunk_count, 1u);
    }
    require_recovery_matches(ls, schema, cg.logstor_index());

    // The release of the last references frees the segments, and the store goes on.
    const auto in_use_before_release = sm.get_usage().segment_bytes_in_use;
    refs.clear();
    BOOST_REQUIRE_EQUAL(in_use_before_release - sm.get_usage().segment_bytes_in_use, 2 * sm.get_segment_size());
    write_and_flush_segment(ls, cg, make_kv_mutation(schema, "pk2", "v0", api::timestamp_type(1)));
    require_recovery_matches(ls, schema, cg.logstor_index());
}

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
// make_record_stream_source() reads the segments of its group by their positions in the group, and an
// erase that takes a segment out of the group moves another segment to a new position.
// An erase that runs while the source lists the segments of the same group must not change the list,
// so the source gets a reference to each segment of the group, and the erase leaves each of these
// segments to that reference.
SEASTAR_THREAD_TEST_CASE(test_logstor_erase_leaves_a_new_record_source_its_segments) {
    auto schema = make_kv_schema();
    started_logstor store;
    auto& ls = store.ls();

    auto& sm = ls.get_segment_manager();
    test_logstor_group cg(schema, ls);
    auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    constexpr size_t segment_count = 3;
    for (size_t i = 0; i < segment_count; ++i) {
        write_and_flush_segment(ls, cg, make_kv_mutation(schema, seastar::format("pk{}", i), "v0", api::timestamp_type(1)));
    }
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), segment_count);
    const auto freed_before = read_segment_manager_metric("segments_freed");

    // The function stops after it has a reference to the first segment of the list.
    auto& injector = utils::get_local_injector();
    const auto hold = "logstor_make_record_source_after_segment";
    injector.enable(hold, true);
    auto source_future = sm.make_record_stream_source(cg);
    wait_for_waiter(hold);

    // The erase either ends while the function stops, or waits for the function at the erase
    // semaphore.
    // A failed check does not stop the test, because the function and the erase use the group, so
    // they must end before the test destroys the group.
    auto erase = ls.erase(cg.logstor_index(), dht::token_range(), list_of({&cg}));
    BOOST_CHECK_MESSAGE(wait_for([&] { return erase.available() || cg.logstor_index().erase_semaphore().waiters() > 0; }),
            "Timed out waiting for the erase to end or to wait for the source");

    injector.receive_message(hold);
    // The test waits for both fibers before it checks their results, so that a failed fiber does not
    // stop the test while the other fiber still uses the group.
    auto [source_result, erase_result] = seastar::when_all(std::move(source_future), std::move(erase)).get();
    auto source = source_result.get();
    erase_result.get();
    BOOST_REQUIRE(source);
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 0u);
    BOOST_REQUIRE(cg.logstor_segments().empty());

    // The source holds the last reference to each segment, and releases it after the read of the
    // segment. The read fails at a segment that holds no chunk of the group. The source sends no
    // record, because the erase removed the keys.
    // The erase frees none of the segments, so the source does not free a segment a second time.
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("segments_freed") - freed_before, 0);
    BOOST_REQUIRE(source->get().get().empty());
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("segments_freed") - freed_before, segment_count);
    require_recovery_matches(ls, schema, cg.logstor_index());
}
#endif

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
// A switch of the active segment takes the new segment's sequence first and makes the segment
// active later.
// An erase that chooses its sequence between the two does not wait for the switch, so the switch
// makes a segment at or below the sequence of the erase active.
// The next write switches away from that segment. Otherwise the write would land at or below the
// sequence of the erase, and the next recovery would drop it.
SEASTAR_THREAD_TEST_CASE(test_logstor_write_after_an_erase_skips_a_running_switch_below_its_sequence) {
    auto schema = make_kv_schema();
    auto other_schema = make_kv_schema();
    started_logstor store;
    auto& ls = store.ls();

    test_logstor_group cg(schema, ls);
    test_logstor_group other_cg(other_schema, ls);
    auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    // Writes of another table fill the active segment until one of them needs a new segment. That
    // switch then waits with the new segment's sequence issued.
    auto& injector = utils::get_local_injector();
    const auto hold_switch = "logstor_switch_wait_after_get_segment";
    injector.enable(hold_switch, true);
    const sstring filler(16 * 1024, 'x');
    // More writes than fit in one segment always need a new segment.
    const size_t max_writes = ls.get_segment_manager().get_segment_size() / filler.size() + 2;
    std::optional<future<>> held_write;
    for (size_t i = 0; !held_write; ++i) {
        BOOST_REQUIRE_MESSAGE(i < max_writes, fmt::format("No write of {} reached {}", i, hold_switch));
        auto write = ls.write(make_kv_mutation(other_schema, fmt::format("pk{}", i), filler), other_cg.target(), db::no_timeout);
        wait_until([&] { return write.available() || injector.waiters(hold_switch) > 0; }, "the write to end or to wait for the switch");
        if (write.available()) {
            write.get();
        } else {
            held_write = std::move(write);
        }
    }

    // The test calls segment_manager::erase() directly, because logstor::erase() drains the write
    // path, and the drain waits for the held write.
    // The sequence of the erase is above the sequence of the held switch, and the erase ends while
    // the switch is still held.
    ls.get_segment_manager().erase(cg.logstor_index(), dht::token_range(), list_of({&cg})).get();
    BOOST_REQUIRE_EQUAL(injector.waiters(hold_switch), 1u);

    injector.receive_message(hold_switch);
    held_write->get();

    auto after = make_kv_mutation(schema, "pk0", "v0");
    ls.write(after, cg.target(), db::no_timeout).get();
    ls.flush_to_separator().get();
    require_recovery_matches(ls, schema, cg.logstor_index());
}

// An erase that fails after its erased range is durable still raises the floor of the active
// segment before it returns. Otherwise the next write lands in the active segment, at or below the
// sequence of the erase, and the next recovery drops it.
SEASTAR_THREAD_TEST_CASE(test_logstor_write_after_a_failed_erase_lands_above_its_sequence) {
    auto schema = make_kv_schema();
    auto other_schema = make_kv_schema();
    started_logstor store;
    auto& ls = store.ls();

    test_logstor_group cg(schema, ls);
    test_logstor_group other_cg(other_schema, ls);
    auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    // A record of another table makes an active segment, so the erase takes the sequence of that
    // segment and not 0, at which the erase would save nothing.
    // The record is of another table, because the failed erase leaves the records of its range in
    // the index, and the next recovery drops them.
    ls.write(make_kv_mutation(other_schema, "pk0", "v0"), other_cg.target(), db::no_timeout).get();
    ls.flush_to_separator().get();

    utils::get_local_injector().enable("logstor_erase_after_save", true, {{"action", "fail"}});
    BOOST_REQUIRE_THROW(ls.erase(cg.logstor_index(), dht::token_range(), list_of({&cg})).get(), std::runtime_error);
    BOOST_REQUIRE_EQUAL(erased_ranges::load(store.dir(), this_shard_id()).get().size(), 1u);

    ls.write(make_kv_mutation(schema, "pk0", "v0"), cg.target(), db::no_timeout).get();
    ls.flush_to_separator().get();
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 1u);
    require_recovery_matches(ls, schema, cg.logstor_index());
}

// An erase whose save fails erases nothing, and still raises the floor of the active segment
// before it returns, because a failed sync of the directory can leave the erased range in the file.
SEASTAR_THREAD_TEST_CASE(test_logstor_write_after_an_erase_with_a_failed_save_lands_above_its_sequence) {
    auto schema = make_kv_schema();
    started_logstor store;
    auto& ls = store.ls();

    test_logstor_group cg(schema, ls);
    auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    auto location_of = [&] (const mutation& m) {
        return *lookup_location(cg.logstor_index(), make_index_key(*schema, m.decorated_key()), *schema);
    };
    const auto before = make_kv_mutation(schema, "pk0", "v0");
    ls.write(before, cg.target(), db::no_timeout).get();
    ls.flush_to_separator().get();
    const auto before_location = location_of(before);

    utils::get_local_injector().enable("logstor_erased_ranges_save_fail", true);
    BOOST_REQUIRE_THROW(ls.erase(cg.logstor_index(), dht::token_range(), list_of({&cg})).get(), std::runtime_error);
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 1u);
    // The group still has the copy of the record in its separator buffer.
    BOOST_REQUIRE(cg.separator_has_data());
    BOOST_REQUIRE(location_of(before) == before_location);
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("kept_segments"), 0);

    const auto after = make_kv_mutation(schema, "pk1", "v0");
    ls.write(after, cg.target(), db::no_timeout).get();
    ls.flush_to_separator().get();
    BOOST_REQUIRE(location_of(after).segment != before_location.segment);
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 2u);
    require_recovery_matches(ls, schema, cg.logstor_index());

    // The group flushes the records after the failed erase.
    cg.flush_separator().get();
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 1u);
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("kept_segments"), 0);
    require_recovery_matches(ls, schema, cg.logstor_index());
}

// Checks an erase that fails after its erased range is durable, while a separator buffer holds a
// record of the range. The group flushes the record to a segment above the sequence of the erase, so
// the erased range does not cover that copy. A second erase must remove it, also for recovery.
SEASTAR_THREAD_TEST_CASE(test_logstor_retry_of_an_erase_removes_the_records_flushed_after_the_failure) {
    auto schema = make_kv_schema();
    started_logstor store;
    auto& ls = store.ls();

    test_logstor_group cg(schema, ls);
    auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    ls.write(make_kv_mutation(schema, "pk0", "v0"), cg.target(), db::no_timeout).get();
    ls.flush_to_separator().get();

    utils::get_local_injector().enable("logstor_erase_after_save", true, {{"action", "fail"}});
    BOOST_REQUIRE_THROW(ls.erase(cg.logstor_index(), dht::token_range(), list_of({&cg})).get(), std::runtime_error);
    BOOST_REQUIRE_EQUAL(erased_ranges::load(store.dir(), this_shard_id()).get().size(), 1u);
    BOOST_REQUIRE(cg.separator_has_data());

    cg.flush_separator().get();
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 1u);
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 1u);
    require_recovery_matches(ls, schema, cg.logstor_index());

    ls.erase(cg.logstor_index(), dht::token_range(), list_of({&cg})).get();
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 0u);
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 0u);
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("kept_segments"), 0);
    require_recovery_matches(ls, schema, cg.logstor_index());
}
#endif

// An erase discards the separator buffers of each group that it gets.
// A record left in the buffer of a group would be written out later, in a segment above the
// sequence of the erase, and the next recovery would bring it back.
SEASTAR_THREAD_TEST_CASE(test_logstor_erase_discards_the_separator_buffers_of_each_group_that_it_gets) {
    auto schema = make_kv_schema();
    started_logstor store;
    auto& ls = store.ls();

    test_logstor_group cg(schema, ls);
    test_logstor_group other(schema, ls, cg.logstor_index());
    auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();
    auto other_compaction_guard = ls.get_compaction_manager().disable_compaction(other).get();

    // The record is in the separator buffer of the second group, and in no segment of a group.
    ls.write(make_kv_mutation(schema, "pk0", "v0"), other.target(), db::no_timeout).get();
    ls.flush_to_separator().get();
    BOOST_REQUIRE(other.separator_has_data());

    ls.erase(cg.logstor_index(), dht::token_range(), list_of({&cg, &other})).get();

    // The erase wrote no copy of the record, and it kept no segment.
    BOOST_REQUIRE(!other.separator_has_data());
    BOOST_REQUIRE_EQUAL(other.separator_held_segment_count(), 0u);
    BOOST_REQUIRE_EQUAL(other.logstor_segments().segment_count(), 0u);
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("kept_segments"), 0);
    other.flush_separator().get();

    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 0u);
    require_recovery_matches(ls, schema, cg.logstor_index());
}

// An erase completes on a store that has no free segment for the separator, where a flush of a
// separator buffer waits with no bound. Such a store is where a truncate is needed to free space.
// The erase ends the flush of the group that already waits for a segment, writes no record, and
// frees the segments of the group and the mixed segment of the discarded record.
SEASTAR_THREAD_TEST_CASE(test_logstor_erase_on_a_full_store_does_not_wait_for_a_segment) {
    auto schema = make_kv_schema();
    auto other_schema = make_kv_schema();
    constexpr size_t segment_size = 128 * 1024;
    constexpr size_t segment_count = 32;
    started_logstor store(logstor_params{
        .segment_size = segment_size,
        .disk_size = segment_count * segment_size,
    });
    auto& ls = store.ls();

    test_logstor_group cg(schema, ls);
    test_logstor_group other_cg(other_schema, ls);
    // Nothing frees a segment before the erase.
    auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();
    auto other_compaction_guard = ls.get_compaction_manager().disable_compaction(other_cg).get();

    // The segments that a write or a separator flush can still take.
    // The refill of the segment pool takes a segment out of this count while it opens the segment,
    // so the count is exact only while the refill has nothing to open. After the refill opened
    // every segment of the disk, it opens a segment again only when one is freed, which nothing
    // does before the erase.
    auto takeable_segments = [] {
        return read_segment_manager_metric("free_segments") - compaction_segment_reserve;
    };
    BOOST_REQUIRE(eventually_true([&] { return read_segment_manager_metric("segment_pool_size") == segment_count; }));
    auto write_to_separator_buffer = [&] (test_logstor_group& group, schema_ptr s, size_t key) {
        ls.write(make_kv_mutation(s, fmt::format("pk{}", key), "v0"), group.target(), db::no_timeout).get();
        ls.flush_to_separator().get();
    };

    // Each flush takes one segment for the group. The records are small, so all of them fit in
    // the first active segment, and no write takes a segment after the first one.
    size_t key_count = 0;
    while (takeable_segments() > 1) {
        write_to_separator_buffer(cg, schema, key_count++);
        cg.flush_separator().get();
    }
    BOOST_REQUIRE_EQUAL(takeable_segments(), 1);
    const auto group_segments = cg.logstor_segments().segment_count();
    BOOST_REQUIRE_GT(group_segments, 0u);

    // Each group has a record in its separator buffer. The flush of the other table takes the last
    // segment, so the flush of the group waits for a segment that nothing frees.
    write_to_separator_buffer(cg, schema, key_count++);
    write_to_separator_buffer(other_cg, other_schema, 0);
    other_cg.flush_separator().get();
    BOOST_REQUIRE_EQUAL(takeable_segments(), 0);
    const auto flush_failures = read_segment_manager_metric("separator_flush_failures");
    auto waiting_flush = cg.flush_separator();
    BOOST_REQUIRE(!waiting_flush.available());
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, key_count);

    ls.erase(cg.logstor_index(), dht::token_range(), list_of({&cg})).get();
    waiting_flush.get();

    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 0u);
    BOOST_REQUIRE(!cg.separator_has_data());
    BOOST_REQUIRE_EQUAL(cg.separator_held_segment_count(), 0u);
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 0u);
    // The erase freed the segments of the group. The mixed segment of the discarded record is
    // still the active segment, so it is not free, and it is not kept.
    BOOST_REQUIRE(eventually_true([&] { return takeable_segments() == group_segments; }));
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("kept_segments"), 0);
    // The flush that the erase ended does not count as a failure of the separator.
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("separator_flush_failures"), flush_failures);
    require_recovery_matches(ls, schema, cg.logstor_index());

    // The group takes writes and separator flushes after the erase.
    const auto after = make_kv_mutation(schema, "after", "v1");
    write_and_flush_segment(ls, cg, after);
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 1u);
    auto read = read_mutation(ls, schema, cg.logstor_index(), after.decorated_key(), schema->full_slice()).get();
    BOOST_REQUIRE(read);
    assert_that(*read).is_equal_to(after);
    require_recovery_matches(ls, schema, cg.logstor_index());
}

// The discard of a separator buffer drops all its records. So an erase of a part of a group that
// has records in its separator buffers fails with an internal error before it changes anything,
// and it passes after a flush of the group.
SEASTAR_THREAD_TEST_CASE(test_logstor_erase_of_a_part_of_a_group_needs_empty_separator_buffers) {
    const auto abort_on_internal_error = set_abort_on_internal_error(false);
    auto reset_abort_on_internal_error = seastar::defer([abort_on_internal_error] noexcept {
        set_abort_on_internal_error(abort_on_internal_error);
    });
    auto schema = make_kv_schema();
    started_logstor store;
    auto& ls = store.ls();

    test_logstor_group cg(schema, ls);
    auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    constexpr size_t key_count = 4;
    const auto keys = make_token_ordered_keys(schema, key_count);
    std::vector<mutation> ms;
    for (const auto& key : keys) {
        ms.push_back(make_kv_mutation(schema, key, "v0"));
        ls.write(ms.back(), cg.target(), db::no_timeout).get();
    }
    ls.flush_to_separator().get();

    // The group holds the whole ring, and the range is its lower half.
    const auto range = dht::token_range::make({dht::minimum_token(), false}, {ms[key_count / 2 - 1].token(), true});
    BOOST_REQUIRE_THROW(ls.erase(cg.logstor_index(), range, list_of({&cg})).get(), std::runtime_error);
    BOOST_REQUIRE(cg.separator_has_data());
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, key_count);
    BOOST_REQUIRE(erased_ranges::load(store.dir(), this_shard_id()).get().empty());

    cg.flush_separator().get();
    ls.erase(cg.logstor_index(), range, list_of({&cg})).get();
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, key_count / 2);
    require_recovery_matches(ls, schema, cg.logstor_index());
}

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
// An erase lists the groups of the table after it takes the erase semaphore.
// A tablet split can add a group while the erase waits, and a split compaction can move a segment
// with an old record to that group. The erase must also disable the compaction of that group.
// Otherwise the compaction writes a copy of the record above the sequence of the erase, and the
// next recovery brings the record back.
SEASTAR_THREAD_TEST_CASE(test_logstor_erase_covers_a_group_that_a_split_adds_while_it_waits) {
    auto schema = make_kv_schema();
    started_logstor store;
    auto& ls = store.ls();
    auto& cm = ls.get_compaction_manager();

    test_logstor_group src(schema, ls);
    test_logstor_group child(schema, ls, src.logstor_index());
    auto& index = src.logstor_index();
    // Each segment holds one small record, so a compaction can put both in one segment.
    auto src_guard = std::make_optional(cm.disable_compaction(src).get());
    auto child_guard = std::make_optional(cm.disable_compaction(child).get());
    write_and_flush_segment(ls, src, make_kv_mutation(schema, "pk0", "v0", api::timestamp_type(1)));
    write_and_flush_segment(ls, src, make_kv_mutation(schema, "pk1", "v1", api::timestamp_type(2)));
    src_guard.reset();

    auto& injector = utils::get_local_injector();
    const auto hold = "logstor_erase_after_save";
    injector.enable(hold, true, {{"action", "wait"}});

    // The test holds the erase semaphore, so the erase waits for it.
    auto units = std::make_optional(get_units(index.erase_semaphore(), 1).get());
    utils::chunked_vector<logstor_group*> table_groups;
    table_groups.push_back(&src);
    auto erase = ls.erase(index, dht::token_range(), [&table_groups] { return table_groups; });
    // A failed check does not stop the test, because the erase uses the groups, so it must end
    // before the test destroys them.
    BOOST_CHECK_MESSAGE(wait_for([&index] { return index.erase_semaphore().waiters() == 1; }),
            "Timed out waiting for the erase to wait for the semaphore");

    table_groups.push_back(&child);
    cm.submit_split_compaction(src, [] (dht::token) -> mutation_writer::token_group_id { return 0; },
            [&child] (log_segment_id, dht::token, dht::token) -> logstor_group& { return child; }).get();
    BOOST_CHECK(src.logstor_segments().empty());
    BOOST_CHECK_EQUAL(child.logstor_segments().segment_count(), 2u);
    child_guard.reset();

    units.reset();
    BOOST_CHECK_MESSAGE(wait_for([&] { return injector.waiters(hold) > 0; }), "Timed out waiting for the erase to save its range");
    // The erase chose its sequence. The compaction manager refuses this compaction, or else the
    // compaction ends before disable_compaction() returns.
    cm.submit(child);
    child_guard = cm.disable_compaction(child).get();

    injector.receive_message(hold);
    erase.get();
    BOOST_REQUIRE_EQUAL(index.get_usage().key_count, 0u);
    require_recovery_matches(ls, schema, index);
    BOOST_REQUIRE(child.logstor_segments().empty());
}

// A tablet split can add a group while an erase waits for the end of a split compaction that it found
// running, and that split compaction can still move a segment to the new group.
// The erase lists the groups again after the wait, so it also disables the compaction of the new group,
// and no copy of an erased record gets above the sequence of the erase.
SEASTAR_THREAD_TEST_CASE(test_logstor_erase_covers_a_group_that_a_running_split_compaction_fills) {
    auto schema = make_kv_schema();
    started_logstor store;
    auto& ls = store.ls();
    auto& cm = ls.get_compaction_manager();

    test_logstor_group src(schema, ls);
    test_logstor_group child(schema, ls, src.logstor_index());
    auto& index = src.logstor_index();
    // Each segment holds one small record, so a compaction can put both in one segment.
    auto src_guard = std::make_optional(cm.disable_compaction(src).get());
    auto child_guard = std::make_optional(cm.disable_compaction(child).get());
    write_and_flush_segment(ls, src, make_kv_mutation(schema, "pk0", "v0", api::timestamp_type(1)));
    write_and_flush_segment(ls, src, make_kv_mutation(schema, "pk1", "v1", api::timestamp_type(2)));
    src_guard.reset();
    child_guard.reset();

    auto& injector = utils::get_local_injector();
    const auto hold = "logstor_erase_after_save";
    injector.enable(hold, true, {{"action", "wait"}});

    // The split compaction starts in the first list that the erase makes under the semaphore. It adds
    // `child` to the table when it places its first segment, which is after that list.
    utils::chunked_vector<logstor_group*> table_groups;
    table_groups.push_back(&src);
    std::optional<future<>> split;
    auto units = std::make_optional(get_units(index.erase_semaphore(), 1).get());
    auto erase = ls.erase(index, dht::token_range(), [&] {
        auto groups = table_groups;
        if (!units && !split) {
            split = cm.submit_split_compaction(src, [] (dht::token) -> mutation_writer::token_group_id { return 0; },
                    [&] (log_segment_id, dht::token, dht::token) -> logstor_group& {
                if (table_groups.size() == 1) {
                    table_groups.push_back(&child);
                }
                return child;
            });
        }
        return groups;
    });
    // A failed check does not stop the test, because the erase uses the groups, so it must end
    // before the test destroys them.
    BOOST_CHECK_MESSAGE(wait_for([&index] { return index.erase_semaphore().waiters() == 1; }),
            "Timed out waiting for the erase to wait for the semaphore");
    units.reset();
    BOOST_CHECK_MESSAGE(wait_for([&] { return injector.waiters(hold) > 0; }), "Timed out waiting for the erase to save its range");
    BOOST_CHECK(split);
    BOOST_CHECK_EQUAL(child.logstor_segments().segment_count(), 2u);

    // The compaction manager refuses this compaction, or else the compaction ends before
    // disable_compaction() returns.
    cm.submit(child);
    child_guard = cm.disable_compaction(child).get();

    injector.receive_message(hold);
    erase.get();
    if (split) {
        split->get();
    }
    BOOST_REQUIRE_EQUAL(index.get_usage().key_count, 0u);
    require_recovery_matches(ls, schema, index);
    BOOST_REQUIRE(child.logstor_segments().empty());
}

// An erase uses the compaction state of the registered groups that it got until it ends. So the
// removal of one of them, which the stop of a compaction group does, waits for the erase.
SEASTAR_THREAD_TEST_CASE(test_logstor_group_removal_waits_for_an_erase) {
    auto schema = make_kv_schema();
    started_logstor store;
    auto& ls = store.ls();

    test_logstor_group cg(schema, ls);
    test_logstor_group other(schema, ls, cg.logstor_index());
    write_and_flush_segment(ls, other, make_kv_mutation(schema, "pk0", "v0"));

    auto& injector = utils::get_local_injector();
    const auto hold = "logstor_erase_after_save";
    injector.enable(hold, true, {{"action", "wait"}});
    auto erase = ls.erase(cg.logstor_index(), dht::token_range(), list_of({&cg, &other}));
    wait_for_waiter(hold);

    // The removal waits for the erase semaphore of the index, which the erase holds.
    // A failed check does not stop the test, because the erase and the removal use the groups, so
    // they must end before the test destroys the groups.
    auto removal = ls.get_compaction_manager().remove(other);
    BOOST_CHECK_MESSAGE(wait_for([&cg] { return cg.logstor_index().erase_semaphore().waiters() == 1; }),
            "Timed out waiting for the removal to wait for the erase");
    BOOST_CHECK(!removal.available());

    injector.receive_message(hold);
    // The test waits for both fibers before it checks their results, so that a failed fiber does not
    // stop the test while the other fiber still uses the groups.
    auto [erase_result, removal_result] = seastar::when_all(std::move(erase), std::move(removal)).get();
    erase_result.get();
    removal_result.get();
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 0u);
    BOOST_REQUIRE(other.logstor_segments().empty());
    require_recovery_matches(ls, schema, cg.logstor_index());
}

// An erase frees the segments of a group that is not registered, and it does not wait for the
// compaction of such a group. So the removal of a group keeps the erase semaphore until the
// compaction of the group ends, and an erase that starts during the removal waits for it.
SEASTAR_THREAD_TEST_CASE(test_logstor_group_removal_keeps_the_erase_semaphore_until_its_compaction_ends) {
    auto schema = make_kv_schema();
    started_logstor store;
    auto& ls = store.ls();
    auto& cm = ls.get_compaction_manager();

    test_logstor_group cg(schema, ls);
    test_logstor_group other(schema, ls, cg.logstor_index());
    // The third write makes the record of the first segment dead, so compaction has a batch.
    auto setup_guard = std::make_optional(cm.disable_compaction(other).get());
    write_and_flush_segment(ls, other, make_kv_mutation(schema, "pk0", "v0", api::timestamp_type(1)));
    write_and_flush_segment(ls, other, make_kv_mutation(schema, "pk1", "v1", api::timestamp_type(2)));
    write_and_flush_segment(ls, other, make_kv_mutation(schema, "pk0", "v0-new", api::timestamp_type(3)));

    auto& injector = utils::get_local_injector();
    const auto hold = "logstor_compaction_wait_before_remove_segments";
    injector.enable(hold, true);
    setup_guard.reset();
    cm.submit(other);
    wait_for_waiter(hold);

    // A failed check does not stop the test, because the compaction, the removal and the erase use
    // the groups, so they must end before the test destroys the groups.
    auto& erase_semaphore = cg.logstor_index().erase_semaphore();
    auto removal = cm.remove(other);
    BOOST_CHECK_MESSAGE(wait_for([&] { return erase_semaphore.available_units() == 0; }),
            "Timed out waiting for the removal to take the erase semaphore");

    // The group is not registered, and the erase waits for the removal.
    auto erase = ls.erase(cg.logstor_index(), dht::token_range(), list_of({&cg, &other}));
    BOOST_CHECK_MESSAGE(wait_for([&] { return erase_semaphore.waiters() == 1; }),
            "Timed out waiting for the erase to wait for the removal");
    BOOST_CHECK(!removal.available());

    injector.receive_message(hold);
    // The test waits for both fibers before it checks their results, so that a failed fiber does not
    // stop the test while the other fiber still uses the groups.
    auto [removal_result, erase_result] = seastar::when_all(std::move(removal), std::move(erase)).get();
    removal_result.get();
    erase_result.get();
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 0u);
    BOOST_REQUIRE(other.logstor_segments().empty());
    require_recovery_matches(ls, schema, cg.logstor_index());
}

// An erase removes every record of a group that its range covers in full, so it does not wait for
// the end of a compaction of such a group. It aborts the compaction, and frees the segments of the
// group, the inputs of the compaction too.
SEASTAR_THREAD_TEST_CASE(test_logstor_erase_aborts_the_compaction_of_a_group_that_it_covers) {
    auto schema = make_kv_schema();
    started_logstor store;
    auto& ls = store.ls();
    auto& cm = ls.get_compaction_manager();

    test_logstor_group cg(schema, ls);
    // The third write makes the record of the first segment dead, so compaction has a batch.
    auto setup_guard = std::make_optional(cm.disable_compaction(cg).get());
    write_and_flush_segment(ls, cg, make_kv_mutation(schema, "pk0", "v0", api::timestamp_type(1)));
    write_and_flush_segment(ls, cg, make_kv_mutation(schema, "pk1", "v1", api::timestamp_type(2)));
    write_and_flush_segment(ls, cg, make_kv_mutation(schema, "pk0", "v0-new", api::timestamp_type(3)));

    auto& injector = utils::get_local_injector();
    const auto hold = "logstor_compaction_wait_for_abort";
    injector.enable(hold, true);
    const auto failures = read_segment_manager_metric("compaction_failures");
    setup_guard.reset();
    cm.submit(cg);
    wait_for_waiter(hold);

    // The test sends no message to the injection, so the erase ends only if it aborts the
    // compaction.
    ls.erase(cg.logstor_index(), dht::token_range(), list_of({&cg})).get();

    BOOST_REQUIRE_EQUAL(injector.waiters(hold), 0u);
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("compaction_failures"), failures + 1);
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 0u);
    BOOST_REQUIRE(cg.logstor_segments().empty());
    require_recovery_matches(ls, schema, cg.logstor_index());

    // The compaction of the group runs again after the erase.
    write_and_flush_segment(ls, cg, make_kv_mutation(schema, "pk2", "v2", api::timestamp_type(4)));
    injector.disable(hold);
    cm.submit(cg);
    auto compaction_guard = cm.disable_compaction(cg).get();
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("compaction_failures"), failures + 1);
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 1u);
}

// A group that joins the registry during an erase is not in the list of the erase. The erase does
// not fail, and a record that is written to the group after the erase stays after a recovery.
SEASTAR_THREAD_TEST_CASE(test_logstor_erase_takes_no_step_for_a_group_that_joins_during_the_erase) {
    auto schema = make_kv_schema();
    started_logstor store;
    auto& ls = store.ls();

    test_logstor_group cg(schema, ls);
    write_and_flush_segment(ls, cg, make_kv_mutation(schema, "pk0", "v0"));

    auto& injector = utils::get_local_injector();
    const auto hold = "logstor_erase_after_save";
    injector.enable(hold, true, {{"action", "wait"}});
    auto erase = ls.erase(cg.logstor_index(), dht::token_range(), list_of({&cg}));
    wait_for_waiter(hold);

    test_logstor_group joined(schema, ls, cg.logstor_index());

    injector.receive_message(hold);
    erase.get();
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 0u);

    write_and_flush_segment(ls, joined, make_kv_mutation(schema, "pk1", "v1"));
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 1u);
    require_recovery_matches(ls, schema, cg.logstor_index());
}
#endif

namespace {

dht::token raw_token(int64_t raw) {
    return dht::token::from_int64(raw);
}

dht::token_range raw_token_range(int64_t first, bool first_inclusive, int64_t last, bool last_inclusive) {
    return dht::token_range::make({dht::token::from_int64(first), first_inclusive}, {dht::token::from_int64(last), last_inclusive});
}

// Returns a set that holds the erases `ranges`, added in order. The set saves each erase to a file
// in a directory that the function removes at its end.
erased_ranges make_erased_ranges(std::initializer_list<erased_range> ranges) {
    tmpdir dir;
    erased_ranges erased;
    for (const auto& r : ranges) {
        erased.insert_and_save(r, dir.path(), this_shard_id()).get();
    }
    return erased;
}

// Three erases of two tables: two overlapping ranges of table_a, and the whole ring of table_b.
// Nothing erases table_c.
struct erased_ranges_example {
    const table_id table_a = table_id(utils::UUID_gen::get_time_UUID());
    const table_id table_b = table_id(utils::UUID_gen::get_time_UUID());
    const table_id table_c = table_id(utils::UUID_gen::get_time_UUID());
    const erased_range a1 = erased_ranges::make(table_a, raw_token_range(10, false, 20, false), segment_sequence(5));
    const erased_range a2 = erased_ranges::make(table_a, raw_token_range(15, true, 30, true), segment_sequence(9));
    const erased_range b = erased_ranges::make(table_b, dht::token_range(), segment_sequence(3));
    const erased_ranges set = make_erased_ranges({a1, a2, b});

    // Requires that `erased` covers what `set` covers.
    void require_coverage(const erased_ranges& erased) const {
        // Only a1 covers token 12.
        BOOST_REQUIRE(erased.covers(table_a, raw_token(12), segment_sequence(5)));
        BOOST_REQUIRE(!erased.covers(table_a, raw_token(12), segment_sequence(6)));
        // Both a1 and a2 cover token 17, and the higher sequence counts.
        BOOST_REQUIRE(erased.covers(table_a, raw_token(17), segment_sequence(9)));
        BOOST_REQUIRE(!erased.covers(table_a, raw_token(17), segment_sequence(10)));
        // Only a2 covers tokens 25 and 30.
        BOOST_REQUIRE(erased.covers(table_a, raw_token(25), segment_sequence(7)));
        BOOST_REQUIRE(erased.covers(table_a, raw_token(30), segment_sequence(9)));
        // Neither a1 nor a2 covers tokens 10 and 31.
        BOOST_REQUIRE(!erased.covers(table_a, raw_token(10), segment_sequence(1)));
        BOOST_REQUIRE(!erased.covers(table_a, raw_token(31), segment_sequence(1)));
        // b covers the whole ring of table_b, and nothing covers table_c.
        BOOST_REQUIRE(erased.covers(table_b, raw_token(std::numeric_limits<int64_t>::min()), segment_sequence(3)));
        BOOST_REQUIRE(erased.covers(table_b, raw_token(std::numeric_limits<int64_t>::max()), segment_sequence(3)));
        BOOST_REQUIRE(!erased.covers(table_b, raw_token(0), segment_sequence(4)));
        BOOST_REQUIRE(!erased.covers(table_c, raw_token(0), segment_sequence(1)));
        // a1 and a2 together cover the tokens from 11 to 30 at sequence 5, and only a2 covers the
        // tokens from 15 to 30 at sequence 9.
        BOOST_REQUIRE(erased.covers_all(table_a, raw_token(11), raw_token(30), segment_sequence(5)));
        BOOST_REQUIRE(!erased.covers_all(table_a, raw_token(11), raw_token(30), segment_sequence(6)));
        BOOST_REQUIRE(erased.covers_all(table_a, raw_token(15), raw_token(30), segment_sequence(9)));
        BOOST_REQUIRE(!erased.covers_all(table_a, raw_token(15), raw_token(30), segment_sequence(10)));
        // A span that reaches a token that no erased range covers is not covered.
        BOOST_REQUIRE(!erased.covers_all(table_a, raw_token(10), raw_token(30), segment_sequence(1)));
        BOOST_REQUIRE(!erased.covers_all(table_a, raw_token(11), raw_token(31), segment_sequence(1)));
        BOOST_REQUIRE(erased.covers_all(table_b, raw_token(std::numeric_limits<int64_t>::min()), raw_token(std::numeric_limits<int64_t>::max()),
                segment_sequence(3)));
        BOOST_REQUIRE(!erased.covers_all(table_c, raw_token(0), raw_token(0), segment_sequence(1)));
    }
};

} // anonymous namespace

// The bounds of an erased range are the inclusive raw tokens that the index reads a range as.
SEASTAR_THREAD_TEST_CASE(test_logstor_erased_range_bounds) {
    const auto table = table_id(utils::UUID_gen::get_time_UUID());
    const auto r = erased_ranges::make(table, raw_token_range(10, false, 20, false), segment_sequence(5));
    BOOST_REQUIRE_EQUAL(r.first_token, 11);
    BOOST_REQUIRE_EQUAL(r.last_token, 19);
    const auto whole = erased_ranges::make(table, dht::token_range(), segment_sequence(3));
    BOOST_REQUIRE_EQUAL(whole.first_token, std::numeric_limits<int64_t>::min());
    BOOST_REQUIRE_EQUAL(whole.last_token, std::numeric_limits<int64_t>::max());
}

// An erased range covers a record of its table in its range at its sequence or below, and where
// erased ranges overlap, the highest sequence counts.
// The erased ranges cover a span of tokens when they cover each token of the span.
SEASTAR_THREAD_TEST_CASE(test_logstor_erased_ranges_coverage) {
    const erased_ranges_example example;
    example.require_coverage(example.set);
    BOOST_REQUIRE(example.set.seq_floor() == segment_sequence(9));

    // For many nested, overlapping and adjacent ranges of one table, covers() gives the same result
    // as a direct check of each range.
    std::mt19937_64 rng(42);
    std::uniform_int_distribution<int64_t> bound(-50, 50);
    std::uniform_int_distribution<uint64_t> sequence(1, 20);
    tmpdir dir;
    std::vector<erased_range> added;
    erased_ranges many;
    for (int i = 0; i < 200; ++i) {
        auto first = bound(rng);
        auto last = bound(rng);
        if (first > last) {
            std::swap(first, last);
        }
        added.push_back(erased_range{.table = example.table_c, .first_token = first, .last_token = last, .seq = segment_sequence(sequence(rng))});
        many.insert_and_save(added.back(), dir.path(), this_shard_id()).get();
    }
    // `highest` holds the highest sequence that covers each token from -60 to 60.
    std::vector<segment_sequence> highest;
    for (int64_t raw = -60; raw <= 60; ++raw) {
        highest.push_back(segment_sequence{0});
        for (const auto& r : added) {
            if (r.first_token <= raw && raw <= r.last_token) {
                highest.back() = std::max(highest.back(), r.seq);
            }
        }
        for (uint64_t seq = 1; seq <= 21; ++seq) {
            BOOST_REQUIRE_EQUAL(many.covers(example.table_c, raw_token(raw), segment_sequence(seq)), segment_sequence(seq) <= highest.back());
        }
    }

    // For each span of these tokens, covers_all() gives the same result as covers() on each token of
    // the span.
    const auto raw_of = [] (size_t i) { return int64_t(i) - 60; };
    for (size_t first = 0; first < highest.size(); ++first) {
        auto lowest = highest[first];
        for (size_t last = first; last < highest.size(); ++last) {
            lowest = std::min(lowest, highest[last]);
            for (uint64_t seq = 1; seq <= 21; ++seq) {
                BOOST_REQUIRE_EQUAL(many.covers_all(example.table_c, raw_token(raw_of(first)), raw_token(raw_of(last)), segment_sequence(seq)),
                        segment_sequence(seq) <= lowest);
            }
        }
    }
}

// The set keeps, for each token, the highest sequence of the erases that cover it. So an erase
// splits or replaces the erased ranges under it, the erased ranges of a table do not overlap, and
// the number of erases does not change the size of the set.
SEASTAR_THREAD_TEST_CASE(test_logstor_erased_ranges_keep_the_highest_sequence) {
    const erased_ranges_example example;
    auto r = [&] (int64_t first, int64_t last, uint64_t seq) {
        return erased_range{.table = example.table_c, .first_token = first, .last_token = last, .seq = segment_sequence(seq)};
    };
    using list = std::vector<erased_range>;
    tmpdir dir;
    erased_ranges set;
    auto insert = [&] (erased_range added) {
        set.insert_and_save(added, dir.path(), this_shard_id()).get();
        return set.all();
    };
    // A wider later erase replaces the erased range under it.
    insert(r(100, 300, 100));
    BOOST_REQUIRE((insert(r(50, 500, 200)) == list{r(50, 500, 200)}));
    // A narrower later erase splits the erased range under it.
    BOOST_REQUIRE((insert(r(100, 300, 300)) == list{r(50, 99, 200), r(100, 300, 300), r(301, 500, 200)}));
    // Two later erases together replace every erased range under them.
    insert(r(50, 200, 400));
    BOOST_REQUIRE((insert(r(201, 500, 500)) == list{r(50, 200, 400), r(201, 500, 500)}));
    // An erase at a lower sequence changes only the tokens where its sequence is the highest.
    BOOST_REQUIRE((insert(r(0, 600, 450)) == list{r(0, 200, 450), r(201, 500, 500), r(501, 600, 450)}));
    // Adjacent erases at one sequence are one erased range, and an erase inside it, or a retry of
    // the same erase, adds nothing.
    for (const auto& erased : {make_erased_ranges({r(0, 100, 5), r(101, 200, 5)}),
                               make_erased_ranges({r(0, 200, 5), r(10, 20, 5)}),
                               make_erased_ranges({r(10, 20, 5), r(0, 200, 5), r(0, 200, 5)})}) {
        BOOST_REQUIRE((erased.all() == list{r(0, 200, 5)}));
    }
    // An erase of the whole ring leaves only itself for its table, and the other tables alone.
    const auto whole = erased_ranges::make(example.table_c, dht::token_range(), segment_sequence(600));
    insert(example.b);
    BOOST_REQUIRE(std::ranges::is_permutation(insert(whole), list{example.b, whole}));
    BOOST_REQUIRE(set.covers(example.table_c, raw_token(0), segment_sequence(600)));
    BOOST_REQUIRE(!set.covers(example.table_c, raw_token(0), segment_sequence(601)));
}

// The erased ranges survive a save and a load, and insert_and_save() adds an erased range to the
// file and to the set in memory.
SEASTAR_THREAD_TEST_CASE(test_logstor_erased_ranges_save_and_load) {
    tmpdir dir;
    const erased_ranges_example example;

    // A missing file loads as an empty set.
    const auto empty = erased_ranges::load(dir.path(), this_shard_id()).get();
    BOOST_REQUIRE(empty.empty());
    BOOST_REQUIRE(!empty.covers(example.table_a, raw_token(0), segment_sequence(1)));

    example.set.save(dir.path(), this_shard_id()).get();
    auto loaded = erased_ranges::load(dir.path(), this_shard_id()).get();
    BOOST_REQUIRE(loaded.all() == example.set.all());
    BOOST_REQUIRE(loaded.seq_floor() == segment_sequence(9));
    example.require_coverage(loaded);

    const auto c = erased_ranges::make(example.table_c, dht::token_range(), segment_sequence(12));
    loaded.insert_and_save(c, dir.path(), this_shard_id()).get();
    for (const auto& erased : {loaded, erased_ranges::load(dir.path(), this_shard_id()).get()}) {
        BOOST_REQUIRE(erased.covers(example.table_c, raw_token(0), segment_sequence(12)));
        BOOST_REQUIRE(erased.seq_floor() == segment_sequence(12));
        BOOST_REQUIRE_EQUAL(erased.size(), 4u);
        BOOST_REQUIRE(erased.covers(example.table_a, raw_token(17), segment_sequence(9)));
        BOOST_REQUIRE(!erased.covers(example.table_a, raw_token(17), segment_sequence(10)));
    }
}

// A file of more erased ranges than the streams of a load and a save buffer, of more tables than
// one, loads, and the save of the loaded set writes the same bytes.
SEASTAR_THREAD_TEST_CASE(test_logstor_erased_ranges_save_and_load_many) {
    tmpdir dir;
    std::vector<table_id> tables;
    for (int i = 0; i < 3; ++i) {
        tables.push_back(table_id(utils::UUID_gen::get_time_UUID()));
    }
    std::ranges::sort(tables);

    // 3 tables of 2000 disjoint ranges each give 6000 erased ranges, 240000 bytes.
    // The test writes the file in the layout that test_logstor_erased_ranges_file_layout checks,
    // with the tables in the order of their ids and the ranges of a table in the order of their
    // tokens.
    constexpr int64_t ranges_per_table = 2000;
    std::string contents;
    auto put = [&contents] (auto value) {
        std::array<char, sizeof(value)> bytes;
        seastar::write_le(bytes.data(), value);
        contents.append(bytes.data(), bytes.size());
    };
    put(uint32_t(0x4c475345));
    put(uint8_t(1));
    put(uint8_t(0));
    put(uint16_t(0));
    put(uint32_t(tables.size() * ranges_per_table));
    put(uint64_t(ranges_per_table));
    for (const auto& table : tables) {
        for (int64_t i = 0; i < ranges_per_table; ++i) {
            put(table.uuid().get_most_significant_bits());
            put(table.uuid().get_least_significant_bits());
            put(10 * i);
            put(10 * i + 4);
            put(uint64_t(i + 1));
        }
    }
    utils::crc32 crc;
    crc.process(reinterpret_cast<const uint8_t*>(contents.data()), contents.size());
    put(crc.get());
    const auto path = erased_ranges::file_path(dir.path(), this_shard_id()).string();
    auto out = seastar::make_file_output_stream(seastar::open_file_dma(path, seastar::open_flags::wo | seastar::open_flags::create).get()).get();
    out.write(contents.data(), contents.size()).get();
    out.close().get();

    const auto loaded = erased_ranges::load(dir.path(), this_shard_id()).get();
    BOOST_REQUIRE_EQUAL(loaded.size(), 6000u);
    BOOST_REQUIRE(loaded.seq_floor() == segment_sequence(ranges_per_table));
    for (const auto& table : tables) {
        BOOST_REQUIRE(loaded.covers(table, raw_token(10 * 1999 + 4), segment_sequence(2000)));
        BOOST_REQUIRE(!loaded.covers(table, raw_token(10 * 1999 + 5), segment_sequence(1)));
    }

    loaded.save(dir.path(), this_shard_id()).get();
    const auto saved = seastar::util::read_entire_file_contiguous(path).get();
    BOOST_REQUIRE(saved == contents);
}

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
// An insert_and_save() whose save fails leaves the set in memory and the file as they were, also
// for a table that had no erased range.
SEASTAR_THREAD_TEST_CASE(test_logstor_erased_ranges_failed_save_changes_nothing) {
    tmpdir dir;
    const erased_ranges_example example;
    auto erased = example.set;
    erased.save(dir.path(), this_shard_id()).get();

    for (const auto& r : {erased_ranges::make(example.table_a, dht::token_range(), segment_sequence(20)),
                          erased_ranges::make(example.table_c, dht::token_range(), segment_sequence(20))}) {
        utils::get_local_injector().enable("logstor_erased_ranges_save_fail", true);
        BOOST_REQUIRE_THROW(erased.insert_and_save(r, dir.path(), this_shard_id()).get(), std::runtime_error);
        BOOST_REQUIRE(erased.all() == example.set.all());
        BOOST_REQUIRE(erased.seq_floor() == segment_sequence(9));
        example.require_coverage(erased);
        BOOST_REQUIRE(erased_ranges::load(dir.path(), this_shard_id()).get().all() == example.set.all());
    }
}
#endif

// Checks the exact bytes of the erased range file, so that a changed member order or field type
// fails the test and does not silently change the format.
// A change of the format must also change the expected bytes here.
SEASTAR_THREAD_TEST_CASE(test_logstor_erased_ranges_file_layout) {
    tmpdir dir;
    const auto erased = make_erased_ranges({erased_range{
        .table = table_id(utils::UUID(int64_t(0x1122334455667788), int64_t(0x99aabbccddeeff00))),
        .first_token = -0x0123456789abcdef,
        .last_token = std::numeric_limits<int64_t>::max(),
        .seq = segment_sequence{0x0102030405060708},
    }});
    erased.save(dir.path(), this_shard_id()).get();

    const auto contents = seastar::util::read_entire_file_contiguous(erased_ranges::file_path(dir.path(), this_shard_id())).get();
    BOOST_REQUIRE_EQUAL(to_hex(bytes_view(reinterpret_cast<const int8_t*>(contents.data()), contents.size())),
            // The header holds the magic, the version, the reserved bytes, the count and the sequence floor.
            "4553474c" "01" "000000" "01000000" "0807060504030201"
            // The erased range holds the table, the first token, the last token and the sequence.
            "8877665544332211" "00ffeeddccbbaa99" "1132547698badcfe" "ffffffffffffff7f" "0807060504030201"
            // The CRC follows.
            "aee69c7e");
}

// An erased range below the lowest sequence on disk is obsolete, and so is every erased range when
// the shard holds no chunk.
// The sequence floor stays when the erased ranges go, in memory and through the file, because the
// recovered sequence counter must not go back to a sequence that an erase covered.
SEASTAR_THREAD_TEST_CASE(test_logstor_erased_ranges_drop_obsolete) {
    tmpdir dir;
    const erased_ranges_example example;
    auto erased = example.set;

    BOOST_REQUIRE(!erased.drop_obsolete(segment_sequence(3)).get());
    BOOST_REQUIRE(erased.drop_obsolete(segment_sequence(6)).get());
    BOOST_REQUIRE(erased.all() == std::vector<erased_range>{example.a2});
    erased.insert_and_save(example.b, dir.path(), this_shard_id()).get();
    BOOST_REQUIRE(erased.drop_obsolete(std::nullopt).get());
    BOOST_REQUIRE(erased.empty());

    BOOST_REQUIRE(erased.seq_floor() == segment_sequence(9));
    erased.save(dir.path(), this_shard_id()).get();
    BOOST_REQUIRE(erased_ranges::load(dir.path(), this_shard_id()).get().seq_floor() == segment_sequence(9));
}

// load() refuses a file of a format version that this release does not read, and a corrupt file.
// The save replaces the file by a rename, so a torn write does not leave a corrupt file, and these
// checks find damage to the file itself.
SEASTAR_THREAD_TEST_CASE(test_logstor_erased_ranges_refuse_a_corrupt_file) {
    tmpdir dir;
    const erased_ranges_example example;
    const auto path = erased_ranges::file_path(dir.path(), this_shard_id()).string();

    // Saves the example set, calls `change` on the bytes of the file, and then cuts `cut` bytes from
    // the end of the file.
    auto save_and_change = [&] (std::function<void(std::span<char>)> change, size_t cut = 0) {
        example.set.save(dir.path(), this_shard_id()).get();
        auto f = seastar::open_file_dma(path, seastar::open_flags::rw).get();
        const auto size = f.size().get();
        auto buf = temporary_buffer<char>::aligned(ondisk::block_alignment, ondisk::block_alignment);
        BOOST_REQUIRE_EQUAL(f.dma_read(0, buf.get_write(), buf.size()).get(), size);
        change(std::span(buf.get_write(), size));
        BOOST_REQUIRE_EQUAL(f.dma_write(0, buf.get(), buf.size()).get(), buf.size());
        f.truncate(size - cut).get();
        f.flush().get();
        f.close().get();
    };

    // The version is the byte after the 4-byte magic.
    save_and_change([] (std::span<char> contents) { contents[4] = 2; });
    BOOST_REQUIRE_EXCEPTION(erased_ranges::load(dir.path(), this_shard_id()).get(), std::runtime_error,
            exception_predicate::message_contains("has format version 2"));
    // A file of a later version can have another size, and the load still reports the version.
    save_and_change([] (std::span<char> contents) { contents[4] = 2; }, 1);
    BOOST_REQUIRE_EXCEPTION(erased_ranges::load(dir.path(), this_shard_id()).get(), std::runtime_error,
            exception_predicate::message_contains("has format version 2"));
    // A file of this version with a size that does not match its count is corrupt.
    save_and_change([] (std::span<char>) {}, 1);
    BOOST_REQUIRE_EXCEPTION(erased_ranges::load(dir.path(), this_shard_id()).get(), std::runtime_error,
            exception_predicate::message_contains("count"));

    save_and_change([] (std::span<char> contents) { contents[contents.size() / 2] ^= 0x55; });
    BOOST_REQUIRE_EXCEPTION(erased_ranges::load(dir.path(), this_shard_id()).get(), std::runtime_error,
            exception_predicate::message_contains("crc"));

    save_and_change([] (std::span<char> contents) { contents[0] ^= 0x55; });
    BOOST_REQUIRE_EXCEPTION(erased_ranges::load(dir.path(), this_shard_id()).get(), std::runtime_error,
            exception_predicate::message_contains("magic"));

    // The erased ranges of a table must not overlap. The example set saves a2 as [15, 30], next to
    // [11, 14] of a1, so a first token of 14 makes them overlap.
    // The header has 20 bytes, an erased range has 40 bytes, and its first token is at byte 16.
    // The change also writes a new CRC, so that the order is the only damage.
    save_and_change([] (std::span<char> contents) {
        const size_t crc_offset = contents.size() - sizeof(uint32_t);
        for (size_t offset = 20; offset < crc_offset; offset += 40) {
            if (seastar::read_le<int64_t>(contents.data() + offset + 16) == 15) {
                seastar::write_le<int64_t>(contents.data() + offset + 16, 14);
            }
        }
        utils::crc32 crc;
        crc.process(reinterpret_cast<const uint8_t*>(contents.data()), crc_offset);
        seastar::write_le<uint32_t>(contents.data() + crc_offset, crc.get());
    });
    BOOST_REQUIRE_EXCEPTION(erased_ranges::load(dir.path(), this_shard_id()).get(), std::runtime_error,
            exception_predicate::message_contains("out of order"));

    // A file that ends inside the header is corrupt before the load reads the version.
    example.set.save(dir.path(), this_shard_id()).get();
    auto f = seastar::open_file_dma(path, seastar::open_flags::rw).get();
    f.truncate(4).get();
    f.flush().get();
    f.close().get();
    BOOST_REQUIRE_EXCEPTION(erased_ranges::load(dir.path(), this_shard_id()).get(), std::runtime_error,
            exception_predicate::message_contains("size 4"));
}
