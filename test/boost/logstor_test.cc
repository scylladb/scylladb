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
#include <seastar/core/metrics_api.hh>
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
#include "replica/logstor/record_value.hh"
#include "replica/logstor/single_row_partition.hh"
#include "replica/logstor/write_buffer.hh"
#include <seastar/testing/on_internal_error.hh>
#include <seastar/testing/thread_test_case.hh>

#include "replica/logstor/segment_file.hh"
#include "replica/logstor/segment_io.hh"
#include "replica/database.hh"
#include "replica/exceptions.hh"
#include "schema/schema_builder.hh"
#include "schema/schema_registry.hh"
#include "data_dictionary/user_types_metadata.hh"
#include "db/config.hh"
#include "db/schema_tables.hh"
#include "gms/feature_service.hh"
#include "init.hh"
#include <seastar/core/metrics_api.hh>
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

struct rewritten_stream_result {
    temporary_buffer<char> data;
    size_t write_count{0};
};

rewritten_stream_result rewrite_streamed_segment(log_segment_id segment_id, segment_sequence seq_num, std::span<temporary_buffer<char>> pieces) {
    std::vector<char> written;
    size_t write_count = 0;

    streamed_segment_rewriter rewriter(segment_id, seq_num, [&written, &write_count] (bytes_view data) {
        auto* ptr = reinterpret_cast<const char*>(data.data());
        written.insert(written.end(), ptr, ptr + data.size());
        ++write_count;
        return make_ready_future<>();
    });

    rewriter.put(pieces).get();
    rewriter.close().get();

    temporary_buffer<char> out(written.size());
    std::copy(written.begin(), written.end(), out.get_write());
    return rewritten_stream_result{.data = std::move(out), .write_count = write_count};
}

std::set<log_segment_id> snapshot_segment_ids(const utils::chunked_vector<segment_snapshot>& snapshot) {
    std::set<log_segment_id> ids;
    for (const auto& seg : snapshot) {
        ids.insert(seg.segment_id);
    }
    return ids;
}

// Writes all the mutations and flushes the group's separator once, so that they all end up in a
// single segment of the group.
void write_and_flush_segment(logstor& ls, test_logstor_group& cg, std::span<const mutation> ms) {
    for (const auto& m : ms) {
        ls.write(m, write_target(&cg, {}), db::no_timeout).get();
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

// Scans every segment of the snapshot and counts the records it holds by their timestamp, which is
// what the tests give each record version to tell them apart.
std::map<api::timestamp_type, size_t> count_records_by_timestamp(logstor& ls, utils::chunked_vector<segment_snapshot>& snapshot) {
    std::map<api::timestamp_type, size_t> counts;
    const auto segment_size = ls.get_segment_manager().get_segment_size();
    for (auto& snap : snapshot) {
        auto in = snap.source(seastar::file_input_stream_options{
            .buffer_size = std::min<size_t>(segment_size, 128 * 1024),
            .read_ahead = 1,
        }).get();
        segment_scanner scanner(in, snap.segment_id, segment_size);
        while (auto* chunk = scanner.next_chunk().get()) {
            for (const auto& record : chunk->records()) {
                counts[record.header.timestamp]++;
            }
        }
        in.close().get();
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
    const auto target = static_cast<ssize_t>(record_size);
    auto size_with_value = [&] (ssize_t value_size) {
        return static_cast<ssize_t>(record_size_with_value(schema, pk, std::max<ssize_t>(value_size, 0)));
    };

    ssize_t value_size = target - size_with_value(0);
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

// Checks that a frozen mutation written through logstor::write() reads back as the original
// mutation, and that write() rejects a different schema version.
SEASTAR_THREAD_TEST_CASE(test_logstor_writes_a_frozen_mutation) {
    auto schema = make_multi_column_schema();
    const auto ts = api::timestamp_type(61);
    tmpdir dir;

    shared_logstor_cache cache;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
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
        ls.write(freeze(expected), *schema, write_target(&cg, {}), db::no_timeout).get();
        ls.flush_to_separator().get();
        cg.flush_separator().get();

        auto actual = read_mutation(ls, schema, cg.logstor_index(), expected.decorated_key(), schema->full_slice()).get();
        BOOST_REQUIRE(actual);
        assert_that(*actual).is_equal_to(expected);
    }

    auto altered = schema_builder(schema).with_column("z", long_type).build();
    BOOST_REQUIRE(altered->version() != schema->version());
    BOOST_REQUIRE_THROW(ls.write(freeze(mutations.front()), *altered, write_target(&cg, {}), db::no_timeout).get(),
            schema_mismatch_error);
}

// The record frame header holds the key size in 16 bits, so a write with a larger key fails, and the
// largest key that fits is written and read back.
SEASTAR_THREAD_TEST_CASE(test_logstor_write_rejects_a_key_over_the_frame_key_size) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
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
    BOOST_REQUIRE_THROW(ls.write(too_large, write_target(&cg, {}), db::no_timeout).get(), std::runtime_error);

    auto largest = make_kv_mutation(schema, sstring(ondisk::max_key_size - sizeof(uint16_t), 'k'), "v");
    BOOST_REQUIRE_EQUAL(largest.key().representation().size(), ondisk::max_key_size);
    ls.write(largest, write_target(&cg, {}), db::no_timeout).get();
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
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    const auto segment_size = ls.get_segment_manager().get_segment_size();
    const auto max_size = chunk_layout::max_record_size_any_kind(segment_size, test_registry().add(*schema));

    auto expected = make_kv_mutation_of_record_size(schema, "pk0", max_size);
    auto key = expected.decorated_key();

    ls.write(expected, write_target(&cg, {}), db::no_timeout).get();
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
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
    ls.start().get();

    test_logstor_group cg(schema, ls);
    auto m = make_kv_mutation(schema, "pk0", "v0", api::timestamp_type(1));
    ls.write(m, write_target(&cg, {}), db::no_timeout).get();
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
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);
    auto expected = make_kv_mutation(schema, "pk0", "short-read-value");
    ls.write(expected, write_target(&cg, {}), db::no_timeout).get();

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
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);
    auto m = make_kv_mutation(schema, "pk0", "v0");
    ls.write(m, write_target(&cg, {}), db::no_timeout).get();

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
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    const auto segment_size = ls.get_segment_manager().get_segment_size();
    const auto max_size = chunk_layout::max_record_size_any_kind(segment_size, test_registry().add(*schema));

    auto too_big = make_kv_mutation_of_record_size(schema, "pk0", max_size + 1);
    BOOST_REQUIRE_THROW(ls.write(too_big, write_target(&cg, {}), db::no_timeout).get(), std::runtime_error);

    BOOST_REQUIRE(!cg.separator_has_data());
}

// Checks that a compaction that fails after rewriting records into its buffer returns the buffer to
// the pool, so that later compactions - and shutdown, which waits for the pool to drain - are not
// blocked by it.
SEASTAR_THREAD_TEST_CASE(test_logstor_failed_compaction_returns_its_buffer_to_the_pool) {
    if constexpr (!std::is_same_v<utils::error_injection_type, utils::error_injection<true>>) {
        return;
    }

    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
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

    // The first compaction fails right after rewriting a record, leaving records in its buffer that
    // will never be flushed.
    utils::get_local_injector().enable("logstor_compaction_fail_after_rewrite", true /* one shot */);

    setup_guard.reset();
    ls.get_compaction_manager().submit(cg);
    setup_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    // Nothing was flushed, so the index is unchanged, and the group lost only the segment of the
    // overwritten pk0_v0, which the compaction freed before it copied anything, because it is dead.
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 2u);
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
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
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

// Checks that the segment scan stops at a record whose key_size is corrupt instead of trusting it, and
// resumes with the next chunk of a mixed segment.
SEASTAR_THREAD_TEST_CASE(test_logstor_segment_scan_rejects_corrupt_key_size) {
    auto schema = make_kv_schema();

    auto scan_with_corrupt_key_size = [&] (uint16_t key_size) {
        chunk_builder wb0(64 * 1024, segment_kind::mixed);
        chunk_builder wb1(64 * 1024, segment_kind::mixed);
        wb0.append(make_writer(make_log_record(schema, "pk0", "value0", api::timestamp_type(31))));
        wb0.append(make_writer(make_log_record(schema, "pk1", "value1", api::timestamp_type(32))));
        wb1.append(make_writer(make_log_record(schema, "pk2", "value2", api::timestamp_type(33))));

        auto serialized0 = copy_chunk(wb0.seal(segment_sequence{29}));
        auto serialized1 = copy_chunk(wb1.seal(segment_sequence{29}));
        // The first record_frame_header of the first chunk follows the chunk header; key_size is its first field.
        seastar::simple_memory_output_stream out(serialized0.get_write() + ondisk::chunk_header_size(segment_kind::mixed), sizeof(uint16_t));
        ser::serialize(out, key_size);
        // The corruption is in the records, which is what the body CRC would catch first.
        reseal_chunk_crcs(serialized0);

        auto segment = concat_chunks({&serialized0, &serialized1});
        const auto segment_size = segment.size();
        auto in = seastar::util::as_input_stream(std::move(segment));

        std::vector<api::timestamp_type> seen;
        segment_scanner scanner(in, log_segment_id{5}, segment_size);
        while (auto* chunk = scanner.next_chunk().get()) {
            for (const auto& record : chunk->records()) {
                seen.push_back(record.header.timestamp);
            }
        }
        in.close().get();
        return seen;
    };

    // The size check rejects a frame that ends after the end of the chunk.
    auto seen = scan_with_corrupt_key_size(ondisk::max_key_size);
    BOOST_REQUIRE_EQUAL(seen.size(), 1u);
    BOOST_REQUIRE_EQUAL(seen[0], api::timestamp_type(33));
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

// Requires that read_chunk_header(), the segment scan and the streamed rewriter all fail with an error
// that contains `expected` on a segment whose chunk header has `change` applied, because the chunk
// is from another release and recovery must not free the segment as empty.
void require_segment_read_fails(std::function<void(ondisk::chunk_header_common&)> change, const sstring& expected) {
    auto schema = make_kv_schema();

    chunk_builder wb(64 * 1024, segment_kind::mixed);
    wb.append(make_writer(make_log_record(schema, "pk0", "value0", api::timestamp_type(71))));

    auto serialized = copy_chunk(wb.seal(segment_sequence{81}));
    rewrite_chunk_header(serialized, std::move(change));

    const auto contains_expected = exception_predicate::message_contains(expected);
    BOOST_REQUIRE_EXCEPTION(read_chunk_info_from_bytes(serialized), std::runtime_error, contains_expected);
    BOOST_REQUIRE_EXCEPTION(scan_buffer_records(serialized, log_segment_id{7}), std::runtime_error, contains_expected);
    BOOST_REQUIRE_EXCEPTION(rewrite_streamed_segment(log_segment_id{9}, segment_sequence{91}, std::span(&serialized, 1)),
            std::runtime_error, contains_expected);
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
// header is corrupt there has no segment info, gives no records, and is not taken in by the streamed
// rewriter.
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
    BOOST_REQUIRE_THROW(rewrite_streamed_segment(log_segment_id{13}, segment_sequence{131}, std::span(&serialized, 1)), std::runtime_error);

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

// Checks that the rewriter updates the initial full chunk header sequence number.
SEASTAR_THREAD_TEST_CASE(test_logstor_streamed_segment_rewriter_rewrites_initial_full_chunk_header) {
    auto schema = make_kv_schema();

    chunk_builder wb(64 * 1024, segment_kind::full);
    auto expected0 = make_kv_mutation(schema, "pk0", "value0", api::timestamp_type(201));
    auto expected1 = make_kv_mutation(schema, "pk1-longer-key", "value1", api::timestamp_type(202));
    auto expected2 = make_kv_mutation(schema, "pk2", "value2-with-a-longer-payload", api::timestamp_type(203));
    wb.append(make_writer(make_log_record(schema, "pk0", "value0", api::timestamp_type(201))));
    wb.append(make_writer(make_log_record(schema, "pk1-longer-key", "value1", api::timestamp_type(202))));
    wb.append(make_writer(make_log_record(schema, "pk2", "value2-with-a-longer-payload", api::timestamp_type(203))));

    auto serialized = copy_chunk(wb.seal(segment_sequence{211}, schema->id()));
    auto rewritten = rewrite_streamed_segment(log_segment_id{33}, segment_sequence{221}, std::span(&serialized, 1));
    auto ch = read_chunk_header(rewritten.data);
    BOOST_REQUIRE(ch);

    auto rewritten_size = rewritten.data.size();
    auto in = seastar::util::as_input_stream(rewritten.data.share());
    std::vector<segment_info> seen_segment_infos;
    std::vector<log_record> seen_records;

    segment_scanner scanner(in, log_segment_id{33}, rewritten_size);
    while (auto* chunk = scanner.next_chunk().get()) {
        seen_segment_infos.push_back(chunk->info());
        for (const auto& record : chunk->records()) {
            seen_records.push_back(record.to_log_record());
        }
    }
    in.close().get();

    BOOST_REQUIRE_EQUAL(rewritten.write_count, 1u);
    BOOST_REQUIRE_EQUAL(ch->segment.segment_seq.value, 221u);
    BOOST_REQUIRE_EQUAL(seen_segment_infos.size(), 1u);
    BOOST_REQUIRE(seen_segment_infos.front().kind() == segment_kind::full);
    BOOST_REQUIRE_EQUAL(seen_segment_infos.front().segment_seq.value, 221u);
    BOOST_REQUIRE(std::holds_alternative<segment_info::full>(seen_segment_infos.front().v));
    BOOST_REQUIRE_EQUAL(seen_records.size(), 3u);
    BOOST_REQUIRE_EQUAL(seen_records[0].header.timestamp, api::timestamp_type(201));
    BOOST_REQUIRE_EQUAL(seen_records[1].header.timestamp, api::timestamp_type(202));
    BOOST_REQUIRE_EQUAL(seen_records[2].header.timestamp, api::timestamp_type(203));
    BOOST_REQUIRE_EQUAL(seen_records[0].header.table, schema->id());
    BOOST_REQUIRE_EQUAL(seen_records[1].header.table, schema->id());
    BOOST_REQUIRE_EQUAL(seen_records[2].header.table, schema->id());
    assert_that(to_mutation(seen_records[0], schema, test_registry())).is_equal_to(expected0);
    assert_that(to_mutation(seen_records[1], schema, test_registry())).is_equal_to(expected1);
    assert_that(to_mutation(seen_records[2], schema, test_registry())).is_equal_to(expected2);
}

// A later release can use the reserved bytes of the chunk header for a field that this code does
// not read. Checks that this code reads such a chunk, and that the streamed rewriter keeps those
// bytes.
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
    const auto header_bytes = slice_buffer(serialized, 0, ondisk::chunk_header_size(segment_kind::full));

    BOOST_REQUIRE(read_chunk_info_from_bytes(serialized));
    BOOST_REQUIRE_EQUAL(scan_buffer_records(serialized, log_segment_id{15}).size(), 1u);

    auto rewritten = rewrite_streamed_segment(log_segment_id{15}, segment_sequence{161}, std::span(&serialized, 1));
    auto ch = read_chunk_header(rewritten.data);
    BOOST_REQUIRE(ch);
    BOOST_REQUIRE_EQUAL(ch->segment.segment_seq.value, 161u);
    BOOST_REQUIRE(read_chunk_header_common(rewritten.data).reserved == read_chunk_header_common(header_bytes).reserved);
    BOOST_REQUIRE(std::ranges::equal(chunk_header_rest(rewritten.data, segment_kind::full), chunk_header_rest(header_bytes, segment_kind::full)));
}

// Checks that the rewriter can wait for a fragmented initial header before rewriting it.
SEASTAR_THREAD_TEST_CASE(test_logstor_streamed_segment_rewriter_handles_fragmented_initial_header) {
    auto schema = make_kv_schema();

    chunk_builder wb(64 * 1024, segment_kind::mixed);
    wb.append(make_writer(make_log_record(schema, "pk0", "value0", api::timestamp_type(231))));

    auto serialized = copy_chunk(wb.seal(segment_sequence{241}));
    auto split = ondisk::chunk_header_common_size - 1;
    std::vector<temporary_buffer<char>> pieces;
    pieces.push_back(slice_buffer(serialized, 0, split));
    pieces.push_back(slice_buffer(serialized, split, serialized.size() - split));

    auto rewritten = rewrite_streamed_segment(log_segment_id{35}, segment_sequence{251}, pieces);
    auto ch = read_chunk_header(rewritten.data);

    BOOST_REQUIRE_EQUAL(rewritten.write_count, 1u);
    BOOST_REQUIRE(ch);
    BOOST_REQUIRE_EQUAL(ch->segment.segment_seq.value, 251u);
}

// Checks that the rewriter rejects a stream whose initial chunk header is corrupted.
SEASTAR_THREAD_TEST_CASE(test_logstor_streamed_segment_rewriter_rejects_invalid_initial_header) {
    auto schema = make_kv_schema();

    chunk_builder wb(64 * 1024, segment_kind::mixed);
    wb.append(make_writer(make_log_record(schema, "pk0", "value0", api::timestamp_type(291))));

    auto serialized = copy_chunk(wb.seal(segment_sequence{301}));
    flip_byte(serialized, 0);

    BOOST_REQUIRE_THROW(rewrite_streamed_segment(log_segment_id{39}, segment_sequence{311}, std::span(&serialized, 1)), std::runtime_error);
}

// Checks that the rewriter rejects streams that end before the initial header is complete.
SEASTAR_THREAD_TEST_CASE(test_logstor_streamed_segment_rewriter_rejects_truncated_initial_header) {
    auto schema = make_kv_schema();

    chunk_builder wb(64 * 1024, segment_kind::mixed);
    wb.append(make_writer(make_log_record(schema, "pk0", "value0", api::timestamp_type(321))));

    auto serialized = copy_chunk(wb.seal(segment_sequence{331}));
    auto truncated = slice_buffer(serialized, 0, ondisk::chunk_header_common_size - 1);

    BOOST_REQUIRE_THROW(rewrite_streamed_segment(log_segment_id{41}, segment_sequence{341}, std::span(&truncated, 1)), std::runtime_error);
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
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    unsigned signalled = 0;
    boost::signals2::scoped_connection conn = logstor_error.connect([&signalled] { ++signalled; });

    utils::get_local_injector().enable("logstor_segment_write_io_error", true /* one shot */);
    auto m = make_kv_mutation(schema, "pk0", "io-error-value");
    BOOST_REQUIRE_THROW(ls.write(m, write_target(&cg, {}), db::no_timeout).get(), storage_io_error);
    BOOST_REQUIRE_EQUAL(signalled, 1u);

    // Only the segment of the failed write failed, so a write to a new segment still succeeds and
    // does not signal again.
    write_and_flush_segment(ls, cg, make_kv_mutation(schema, "pk1", "value-after-io-error"));
    BOOST_REQUIRE_EQUAL(signalled, 1u);
}

// Returns the value of the counter or gauge `name` in the metric group `group` of this shard.
static double read_metric(std::string_view group, std::string_view name) {
    const auto& family = seastar::metrics::impl::get_value_map().at(sstring(fmt::format("{}_{}", group, name)));
    std::optional<double> value;
    for (const auto& [labels, metric] : family) {
        // The unregistration of a metric has two stages, so the family can hold a null metric.
        if (metric) {
            BOOST_REQUIRE(!value);
            value = (*metric)().d();
        }
    }
    BOOST_REQUIRE(value);
    return *value;
}

// Returns the value of the counter or gauge `name` of the segment manager of this shard.
static double read_segment_manager_metric(std::string_view name) {
    return read_metric("logstor_sm", name);
}

SEASTAR_THREAD_TEST_CASE(test_logstor_write_and_separator_flush) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    auto expected = make_kv_mutation(schema, "pk0", "separator-value");
    auto key = expected.decorated_key();

    ls.write(expected, write_target(&cg, {}), db::no_timeout).get();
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

    auto snapshot = ls.get_segment_manager().make_snapshot(cg).get();
    BOOST_REQUIRE_EQUAL(snapshot.size(), 1u);

    auto entry_after_flush = lookup_location(cg.logstor_index(), make_index_key(*schema, key), *schema);
    BOOST_REQUIRE(entry_after_flush);
    BOOST_REQUIRE(entry_after_flush->segment != entry_before_flush->segment);
    BOOST_REQUIRE_EQUAL(entry_after_flush->segment.value, snapshot.front().segment_id.value);

    auto actual = read_mutation(ls, schema, cg.logstor_index(), key, schema->full_slice()).get();
    BOOST_REQUIRE(actual);
    assert_that(*actual).is_equal_to(expected);
}

// A started store of the default test geometry with one group, whose space level the test changes
// through `level`.
class space_level_test_store {
public:
    schema_ptr schema = make_kv_schema();
    tmpdir dir;
    shared_logstor_cache cache;
    utils::updateable_value_source<double> level;
    logstor ls;
    std::optional<test_logstor_group> cg;
    // The value of each record, so that all records have the same frame size.
    sstring value = sstring(3900, 'v');
    int next_key = 0;

    explicit space_level_test_store(double initial_level)
        : level(initial_level)
        , ls(make_test_logstor_config(dir.path(), logstor_params{
                .critical_disk_utilization_level = utils::updateable_value<double>(level),
            }), cache.shared_tracker) {
        test_recovery_catalog no_tables;
        ls.do_recovery(no_tables).get();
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
        return ls.write(m, write_target(&*cg, {}), db::no_timeout);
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

SEASTAR_THREAD_TEST_CASE(test_logstor_usable_capacity_leaves_out_the_compaction_reserve) {
    space_level_test_store store(1.0);
    const logstor_params params;
    const uint64_t segment_count = params.disk_size / params.segment_size;
    BOOST_REQUIRE_EQUAL(store.sm().usable_capacity(), (segment_count - compaction_segment_reserve) * params.segment_size);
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
    const uint64_t full = store.sm().live_padded_record_bytes();
    const sstring same_size(store.value.size(), 'w');
    store.write(0, same_size).get();
    BOOST_REQUIRE_EQUAL(store.sm().live_padded_record_bytes(), full);
    assert_that(*store.read(0)).is_equal_to(make_kv_mutation(store.schema, store.key_name(0), same_size));
    store.write(1, store.value.substr(0, 100)).get();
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

// Checks that a group discarded while the separator still holds unflushed records for it gives up
// what it was holding: its records are left where they are, and the segments they are in are left
// allocated. The index still points at them there, so freeing one would let it be reallocated over
// live records - free_segment() aborts on the live data it finds rather than allow that, so the
// reference has to be released as a failed flush rather than as a completed one.
SEASTAR_THREAD_TEST_CASE(test_logstor_discarded_group_does_not_free_its_unflushed_source_segments) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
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
    ls.write(expected, write_target(&cg, {}), db::no_timeout).get();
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

// A discard of the separator buffers of a group drops the copies of the records and writes none of
// them. The index still points at the records in their mixed segment, so the discard gives the
// guard of that segment to its caller, and a guard that the caller destroys keeps the segment.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_discard_gives_the_source_segments_to_its_caller) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    auto expected = make_kv_mutation(schema, "pk0", "separator-value");
    auto key = expected.decorated_key();
    ls.write(expected, write_target(&cg, {}), db::no_timeout).get();
    ls.flush_to_separator().get();
    BOOST_REQUIRE(cg.separator_has_data());
    const auto location = lookup_location(cg.logstor_index(), make_index_key(*schema, key), *schema);
    BOOST_REQUIRE(location);

    auto source_segments = cg.discard_separator().get();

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
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    // Close the group's separator the way stopping its compaction group does, and then write to it
    // anyway.
    ls.get_compaction_manager().remove(cg).get();

    auto expected = make_kv_mutation(schema, "pk0", "separator-value");
    auto key = expected.decorated_key();
    ls.write(expected, write_target(&cg, {}), db::no_timeout).get();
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
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    constexpr std::string_view allocated = "logstor_separator_buffer_allocated";
    auto& injector = utils::get_local_injector();
    injector.enable(allocated);
    auto disable = seastar::defer([&injector, allocated] noexcept { injector.disable(allocated); });

    auto expected = make_kv_mutation(schema, "pk0", "separator-value");
    auto key = expected.decorated_key();
    ls.write(expected, write_target(&cg, {}), db::no_timeout).get();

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
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    // Put two records in a full segment of the group, and then separate them again from that
    // segment.
    const sstring value = "separator-value";
    const auto keys = std::array<sstring, 2>{"pk0", "pk1"};
    for (const auto& pk : keys) {
        ls.write(make_kv_mutation(schema, pk, value), write_target(&cg, {}), db::no_timeout).get();
    }
    ls.flush_to_separator().get();
    cg.flush_separator().get();
    auto snapshot = ls.get_segment_manager().make_snapshot(cg).get();
    BOOST_REQUIRE_EQUAL(snapshot.size(), 1u);

    constexpr std::string_view allocated = "logstor_separator_buffer_allocated";
    auto& injector = utils::get_local_injector();
    injector.enable(allocated);
    auto disable = seastar::defer([&injector, allocated] noexcept { injector.disable(allocated); });

    auto separate = [&] (const sstring& pk) {
        auto record = make_log_record(schema, pk, value);
        auto key = record.header.index_key();
        auto entry = lookup_location(cg.logstor_index(), key, *schema);
        BOOST_REQUIRE(entry);
        auto update = separator_index_update{
            .index = &cg.logstor_index(),
            .key = key,
            .prev_location = *entry,
        };
        const auto& mapping = ls.get_segment_manager().column_mappings().add(*schema);
        return cg.write_to_separator(log_record_writer(std::move(record), mapping), snapshot.front().seg_ref,
                std::nullopt, std::move(update));
    };

    auto first = separate(keys[0]);
    BOOST_REQUIRE(eventually_true([&] { return injector.waiters(allocated) == 1; }));

    // The pool has a buffer for each group and a reserve, so a second allocation would get a buffer
    // at once and wait at the injection too.
    auto second = separate(keys[1]);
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
        BOOST_REQUIRE(entry->segment != snapshot.front().segment_id);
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
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    constexpr std::string_view flush_wait = "logstor_separator_flush_wait";
    auto& injector = utils::get_local_injector();
    injector.enable(flush_wait);
    auto disable = seastar::defer([&injector, flush_wait] noexcept { injector.disable(flush_wait); });

    auto write_to_separator_buffer = [&] (const mutation& m) {
        ls.write(m, write_target(&cg, {}), db::no_timeout).get();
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

// Checks that a discard of the separator buffers waits for at most the flush in flight. A
// flush_separator() call that waits for the same flush resumes first, and it must not start a flush
// of the other buffer before the discard ends, because writes to the group could then start one
// flush after another and keep the discard waiting.
SEASTAR_THREAD_TEST_CASE(test_logstor_separator_discard_waits_for_at_most_the_flush_in_flight) {
    auto schema = make_kv_schema();
    tmpdir dir;

    shared_logstor_cache cache;
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    constexpr std::string_view flush_wait = "logstor_separator_flush_wait";
    auto& injector = utils::get_local_injector();
    injector.enable(flush_wait);
    auto disable = seastar::defer([&injector, flush_wait] noexcept { injector.disable(flush_wait); });

    auto write_to_separator_buffer = [&] (const mutation& m) {
        ls.write(m, write_target(&cg, {}), db::no_timeout).get();
        ls.flush_to_separator().get();
    };

    // The first flush takes the first record, and it waits at the injection.
    auto m0 = make_kv_mutation(schema, "pk0", "value0");
    write_to_separator_buffer(m0);
    auto first_flush = cg.flush_separator();
    BOOST_REQUIRE(eventually_true([&] { return injector.waiters(flush_wait) == 1; }));

    // The second record goes into the other buffer. The second flush and then the discard wait for
    // the first flush.
    auto m1 = make_kv_mutation(schema, "pk1", "value1");
    write_to_separator_buffer(m1);
    const auto m1_location = lookup_location(cg.logstor_index(), make_index_key(*schema, m1.decorated_key()), *schema);
    BOOST_REQUIRE(m1_location);
    auto second_flush = cg.flush_separator();
    auto discard = cg.discard_separator();
    BOOST_REQUIRE(!second_flush.available());
    BOOST_REQUIRE(!discard.available());

    // The first flush has a free segment, so it writes the first record although the discard
    // requested the abort. The discard ends with no other message, so it waits for no other flush.
    injector.receive_message(flush_wait);
    first_flush.get();
    auto source_segments = discard.get();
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

#endif // SCYLLA_ENABLE_ERROR_INJECTION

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
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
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

    auto old_snapshot = ls.get_segment_manager().make_snapshot(cg).get();
    BOOST_REQUIRE_EQUAL(old_snapshot.size(), 5u);
    const auto old_segment_ids = snapshot_segment_ids(old_snapshot);

    setup_guard.reset();
    ls.get_compaction_manager().submit(cg);
    auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    auto new_snapshot = ls.get_segment_manager().make_snapshot(cg).get();
    BOOST_REQUIRE_EQUAL(new_snapshot.size(), 1u);
    const auto new_segment_ids = snapshot_segment_ids(new_snapshot);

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
    auto record_counts = count_records_by_timestamp(ls, new_snapshot);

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
    logstor ls(std::move(cfg), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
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
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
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

    auto snapshot = ls.get_segment_manager().make_snapshot(cg).get();
    BOOST_REQUIRE_EQUAL(snapshot.size(), 1u);

    std::vector<table_schema_version> listed;
    std::vector<api::timestamp_type> seen;
    const auto segment_size = ls.get_segment_manager().get_segment_size();
    auto in = snapshot.front().source(seastar::file_input_stream_options{
        .buffer_size = std::min<size_t>(segment_size, 128 * 1024),
        .read_ahead = 1,
    }).get();
    segment_scanner scanner(in, snapshot.front().segment_id, segment_size);
    while (auto* chunk = scanner.next_chunk().get()) {
        for (const auto& e : chunk->schema_table()) {
            listed.push_back(e.schema_version);
        }
        for (const auto& record : chunk->records()) {
            seen.push_back(record.header.timestamp);
        }
    }
    in.close().get();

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
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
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
    for (const auto& snap : ls.get_segment_manager().make_snapshot(cg).get()) {
        make_schema_table_unparsable_on_disk(ls, snap.segment_id);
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
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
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
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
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
        ls.erase(schema->id(), cg.logstor_index(), dht::token_range()).get();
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
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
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

    auto snapshot_before = ls.get_segment_manager().make_snapshot(cg).get();
    const auto segment_ids_before = snapshot_segment_ids(snapshot_before);

    ls.get_compaction_manager().submit(cg);

    auto snapshot_after = ls.get_segment_manager().make_snapshot(cg).get();
    const auto segment_ids_after = snapshot_segment_ids(snapshot_after);

    BOOST_REQUIRE_EQUAL(snapshot_after.size(), snapshot_before.size());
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
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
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
    auto segment_ids = [&] {
        return snapshot_segment_ids(ls.get_segment_manager().make_snapshot(cg).get());
    };

    for (size_t s = 0; s < input_count; ++s) {
        std::vector<mutation> ms;
        for (size_t r = 0; r < tenth_of_segment_records; ++r) {
            ms.push_back(make_version(s, r, 0));
        }
        write_and_flush_segment(ls, cg, ms);
    }
    const auto input_ids = segment_ids();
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
    const auto ids_after_failure = segment_ids();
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

    const auto ids_after_next_compaction = segment_ids();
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
    logstor ls(make_test_logstor_config(dir.path()), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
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

    auto left_snapshot = ls.get_segment_manager().make_snapshot(left).get();
    auto right_snapshot = ls.get_segment_manager().make_snapshot(right).get();
    const auto left_ids = snapshot_segment_ids(left_snapshot);
    const auto right_ids = snapshot_segment_ids(right_snapshot);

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
    auto left_records = count_records_by_timestamp(ls, left_snapshot);
    auto right_records = count_records_by_timestamp(ls, right_snapshot);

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
    logstor ls(make_test_logstor_config(dir.path(), logstor_params{
        .segment_size = segment_size,
        .disk_size = segment_count * segment_size,
    }), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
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
    // Check that a disk of one segment fewer than the minimum is refused, for this reason.
    BOOST_REQUIRE_EXCEPTION(logstor(make_config(min_disk_segment_count - 1), cache.shared_tracker), exceptions::configuration_exception,
            exception_predicate::message_contains("reserves for compaction"));

    logstor ls(make_config(min_disk_segment_count), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
    test_logstor_group cg(schema, ls);

    // Check that after a write on the smallest disk, the separator can take a segment to copy the
    // write to its group. If it could not, the copy would wait for a segment for ever, and so would
    // the shutdown, which flushes the separator too. The pool is refilled in the background.
    const auto m = make_kv_mutation(schema, "pk", "v", api::timestamp_type(1));
    ls.write(m, write_target(&cg, {}), db::no_timeout).get();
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
    logstor ls{make_test_logstor_config(dir.path()), cache.shared_tracker};
    std::optional<test_logstor_group> cg;
    tests::reader_concurrency_semaphore_wrapper semaphore;

    explicit reader_test_env(bool cache_enabled = false, schema_ptr s = make_kv_schema())
            : schema(std::move(s)) {
        test_recovery_catalog no_tables;
        ls.do_recovery(no_tables).get();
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
    std::vector<ssize_t> memory;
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

// Returns the value of the segment manager metric `name` on this shard.
uint64_t segment_manager_metric(std::string_view name) {
    uint64_t value = 0;
    for (const auto& [family_name, family] : seastar::metrics::impl::get_value_map()) {
        for (const auto& [labels, metric] : family) {
            if (metric && metric->get_id().group_name() == "logstor_sm" && metric->get_id().name() == name) {
                value += metric->get_function()().ui();
            }
        }
    }
    return value;
}

// Checks that a store whose reserve replenisher keeps failing to allocate a segment still stops.
SEASTAR_THREAD_TEST_CASE(test_logstor_stops_while_segment_allocation_fails) {
    if constexpr (!std::is_same_v<utils::error_injection_type, utils::error_injection<true>>) {
        return;
    }

    tmpdir dir;

    // The store has more segments than the segment pool holds, so that the replenisher allocates
    // new segments and does not wait for a freed one.
    constexpr size_t segment_size = 128 * 1024;
    constexpr size_t file_size = 32 * segment_size;
    shared_logstor_cache cache;
    logstor ls(make_test_logstor_config(dir.path(), {
        .segment_size = segment_size,
        .file_size = file_size,
        .disk_size = 8 * file_size,
    }), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();

    // The pool is empty when the store starts, so the first allocation of the replenisher fails.
    utils::get_local_injector().enable("logstor_allocate_segment_fail");
    auto disable_injection = seastar::defer([] noexcept {
        utils::get_local_injector().disable("logstor_allocate_segment_fail");
    });

    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    // The replenisher waits before its next attempt, and the count grows before that wait, so the
    // stop starts during the wait.
    BOOST_REQUIRE(eventually_true([] { return segment_manager_metric("segment_allocation_failures") > 0; }));

    ls.stop().get();
}

// Checks that a write that waits for a segment fails when the replenisher cannot allocate one, and
// does not wait forever. The write gets the error of the failed allocation. When allocation works
// again, writes succeed again.
SEASTAR_THREAD_TEST_CASE(test_logstor_write_fails_when_segment_allocation_fails) {
    if constexpr (!std::is_same_v<utils::error_injection_type, utils::error_injection<true>>) {
        return;
    }

    auto schema = make_kv_schema();
    tmpdir dir;

    // The store has more segments than the segment pool holds, so that the replenisher allocates
    // new segments while the writes take segments from the pool.
    constexpr size_t segment_size = 128 * 1024;
    constexpr size_t file_size = 32 * segment_size;
    shared_logstor_cache cache;
    logstor ls(make_test_logstor_config(dir.path(), {
        .segment_size = segment_size,
        .file_size = file_size,
        .disk_size = 8 * file_size,
    }), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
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
    // The replenisher cannot replace them, so a write must wait for a segment after some writes.
    // That write gets the error of the failed allocation.
    const auto value = sstring(segment_size * 5 / 8, 'x');
    std::exception_ptr write_error;
    for (size_t i = 0; i < 1000 && !write_error; ++i) {
        try {
            write_and_flush_segment(ls, cg, make_kv_mutation(schema, seastar::format("pk{}", i), value));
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
// the format of its file failed. The replenisher tries the new segment again on each allocation, but
// it uses a free segment when the new segment fails. When the format works again, the next
// allocation of a file after the retry interval formats the file, and the store grows again.
SEASTAR_THREAD_TEST_CASE(test_logstor_uses_free_segments_when_file_format_fails) {
    if constexpr (!std::is_same_v<utils::error_injection_type, utils::error_injection<true>>) {
        return;
    }

    auto schema = make_kv_schema();
    tmpdir dir;

    constexpr size_t segment_size = 128 * 1024;
    constexpr size_t file_size = 32 * segment_size;
    shared_logstor_cache cache;
    logstor ls(make_test_logstor_config(dir.path(), {
        .segment_size = segment_size,
        .file_size = file_size,
        .disk_size = 8 * file_size,
        .format_on_startup = false,
    }), cache.shared_tracker);
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    auto& sm = ls.get_segment_manager();
    test_logstor_group cg(schema, ls);

    auto file_path = [&] (file_id_t file_id) {
        return file_name::data(this_shard_id(), file_id).in(dir.path()).string();
    };

    // The first write takes the active segment, and the replenisher fills the pool, which allocates
    // the first files. The pool holds 4 files of segments, so the store is in the fifth file when the
    // pool is full. Wait for the background format of the next file, and then make each later format
    // fail. The format checks the injection before it creates the file, so the format of that file is
    // not affected.
    ls.write(make_kv_mutation(schema, "first", "value"), write_target(&cg, {}), db::no_timeout).get();
    BOOST_REQUIRE(eventually_true([&] { return sm.get_usage().disk_usage >= 5 * file_size; }));
    const auto allocated_files = sm.get_usage().disk_usage / file_size;
    BOOST_REQUIRE(eventually_true([&] { return seastar::file_exists(file_path(allocated_files)).get(); }));
    utils::get_local_injector().enable("logstor_format_file_fail");
    auto disable_injection = seastar::defer([] noexcept {
        utils::get_local_injector().disable("logstor_format_file_fail");
    });

    // Each write takes two segments: a mixed segment, which is free again after the separator flush,
    // and a segment for the group. The pool and the new segments of the formatted files are not
    // sufficient for these writes, so the replenisher must also use free segments.
    const auto value = sstring(segment_size * 5 / 8, 'x');
    for (size_t i = 0; i < 150; ++i) {
        write_and_flush_segment(ls, cg, make_kv_mutation(schema, seastar::format("pk{}", i), value));
    }

    // The file after the formatted files was not allocated, because its format failed. The count is
    // exact because the replenisher was idle, with a full pool, when the injection was enabled.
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
    logstor _ls;
    test_recovery_catalog _no_tables;
public:
    explicit started_logstor(logstor_params params = {})
        : _ls(make_test_logstor_config(_dir.path(), std::move(params)), _cache.shared_tracker) {
        _ls.do_recovery(_no_tables).get();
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

// Waits until a fiber waits on the injection `name`.
void wait_for_waiter(std::string_view name) {
    wait_until([name] { return utils::get_local_injector().waiters(name) > 0; }, fmt::format("a waiter on {}", name));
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
        ls.write(make_kv_mutation(schema, key, "v2", api::timestamp_type(2)), write_target(&cg, {}), db::no_timeout).get();
    }
    ls.flush_to_separator().get();
    require_recovery_matches(ls, schema->id(), cg.logstor_index());
    // The range covers only a part of the group, so the erase needs the separator buffers of the
    // group to hold no record.
    cg.flush_separator().get();

    // The range is the lower half, with an exclusive start and an inclusive end, as the range of a
    // tablet has.
    const auto range = dht::token_range::make({dht::minimum_token(), false}, {ms[key_count / 2 - 1].token(), true});
    ls.erase(schema->id(), cg.logstor_index(), range).get();

    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, key_count / 2);
    for (size_t i = 0; i < key_count; ++i) {
        const auto found = lookup_location(cg.logstor_index(), make_index_key(*schema, ms[i].decorated_key()), *schema).has_value();
        BOOST_REQUIRE_EQUAL(found, i >= key_count / 2);
    }
    require_recovery_matches(ls, schema->id(), cg.logstor_index());
}

// A range that holds no token has nothing to erase, so the erase returns before it drains anything,
// saves no erased range and leaves the index as it was.
SEASTAR_THREAD_TEST_CASE(test_logstor_erase_of_an_empty_range_does_nothing) {
    auto schema = make_kv_schema();
    started_logstor store;
    auto& ls = store.ls();

    test_logstor_group cg(schema, ls);
    auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    ls.write(make_kv_mutation(schema, "pk0", "v0"), write_target(&cg, {}), db::no_timeout).get();
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 1u);

    const auto token = dht::token::from_int64(10);
    for (const auto& range : {
            dht::token_range::make({token, false}, {dht::token::from_int64(11), false}),
            dht::token_range::make({token, true}, {dht::token::from_int64(9), true}),
            dht::token_range::make_starting_with({dht::token::from_int64(std::numeric_limits<int64_t>::max()), false})}) {
        ls.erase(schema->id(), cg.logstor_index(), range).get();
    }

    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 1u);
    BOOST_REQUIRE(erased_ranges::load(store.dir(), this_shard_id()).get().empty());
    ls.flush_to_separator().get();
    require_recovery_matches(ls, schema->id(), cg.logstor_index());
}

// An erase does not free a segment that a snapshot refers to, as when a migration streams the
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

    auto snapshot = sm.make_snapshot(cg).get();
    BOOST_REQUIRE_EQUAL(snapshot.size(), 2u);

    ls.erase(schema->id(), cg.logstor_index(), dht::token_range()).get();
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 0u);
    BOOST_REQUIRE(cg.logstor_segments().empty());

    // The snapshot can still read the segments.
    for (const auto& seg : snapshot) {
        auto in = seg.source(seastar::file_input_stream_options{.buffer_size = 4096, .read_ahead = 0}).get();
        auto close_in = seastar::defer([&in] noexcept { in.close().get(); });
        auto header = read_chunk_header(in, seg.segment_id).get();
        BOOST_REQUIRE(header);
        BOOST_REQUIRE(header->kind() == segment_kind::full);
    }
    require_recovery_matches(ls, schema->id(), cg.logstor_index());

    // The release of the snapshot, which holds the last references, frees the segments, and the
    // store goes on.
    const auto in_use_before_release = sm.get_usage().segment_bytes_in_use;
    snapshot.clear();
    BOOST_REQUIRE_EQUAL(in_use_before_release - sm.get_usage().segment_bytes_in_use, 2 * sm.get_segment_size());
    write_and_flush_segment(ls, cg, make_kv_mutation(schema, "pk2", "v0", api::timestamp_type(1)));
    require_recovery_matches(ls, schema->id(), cg.logstor_index());
}

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
// A snapshot reads the segments of its group by their positions in the group, and an erase that
// takes a segment out of the group moves another segment to a new position.
// An erase that runs while a snapshot collects the segments of the same group must not change the
// segments that the snapshot gets, so the snapshot gets each segment of the group with its records,
// and the erase leaves each of these segments to the reference of the snapshot.
SEASTAR_THREAD_TEST_CASE(test_logstor_erase_during_a_snapshot_leaves_the_snapshot_its_segments) {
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

    // The snapshot stops after the first segment of the group.
    auto& injector = utils::get_local_injector();
    const auto hold = "logstor_make_snapshot_after_segment";
    injector.enable(hold, true);
    auto snapshot_future = sm.make_snapshot(cg);
    wait_for_waiter(hold);

    // The erase either ends while the snapshot stops, or waits for the snapshot at the erase
    // semaphore.
    // A failed check does not stop the test, because the snapshot and the erase use the group, so
    // they must end before the test destroys the group.
    auto erase = ls.erase(schema->id(), cg.logstor_index(), dht::token_range());
    BOOST_CHECK_MESSAGE(wait_for([&] { return erase.available() || cg.logstor_index().erase_semaphore().waiters() > 0; }),
            "Timed out waiting for the erase to end or to wait for the snapshot");

    injector.receive_message(hold);
    // The test waits for both fibers before it checks their results, so that a failed fiber does not
    // stop the test while the other fiber still uses the group.
    auto [snapshot_result, erase_result] = seastar::when_all(std::move(snapshot_future), std::move(erase)).get();
    auto snapshot = snapshot_result.get();
    erase_result.get();
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 0u);
    BOOST_REQUIRE(cg.logstor_segments().empty());

    // Each segment of the snapshot is a different segment, and it still holds the full chunk of the
    // group.
    BOOST_REQUIRE_EQUAL(snapshot.size(), segment_count);
    std::set<log_segment_id> snapshot_segments;
    for (const auto& seg : snapshot) {
        BOOST_REQUIRE(snapshot_segments.insert(seg.segment_id).second);
        auto in = seg.source(seastar::file_input_stream_options{.buffer_size = 4096, .read_ahead = 0}).get();
        auto close_in = seastar::defer([&in] noexcept { in.close().get(); });
        auto header = read_chunk_header(in, seg.segment_id).get();
        BOOST_REQUIRE_MESSAGE(header, fmt::format("{} of the snapshot holds no chunk", seg.segment_id));
        BOOST_REQUIRE(header->kind() == segment_kind::full);
    }

    // The release of the snapshot, which holds the last references, frees the segments.
    // The erase frees none of them, so the release does not free a segment a second time.
    const auto in_use_before_release = sm.get_usage().segment_bytes_in_use;
    snapshot.clear();
    BOOST_REQUIRE_EQUAL(in_use_before_release - sm.get_usage().segment_bytes_in_use, segment_count * sm.get_segment_size());
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("segments_freed") - freed_before, segment_count);
    require_recovery_matches(ls, schema->id(), cg.logstor_index());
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
        auto write = ls.write(make_kv_mutation(other_schema, fmt::format("pk{}", i), filler), write_target(&other_cg, {}), db::no_timeout);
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
    ls.get_segment_manager().erase(schema->id(), cg.logstor_index(), dht::token_range()).get();
    BOOST_REQUIRE_EQUAL(injector.waiters(hold_switch), 1u);

    injector.receive_message(hold_switch);
    held_write->get();

    auto after = make_kv_mutation(schema, "pk0", "v0");
    ls.write(after, write_target(&cg, {}), db::no_timeout).get();
    ls.flush_to_separator().get();
    require_recovery_matches(ls, schema->id(), cg.logstor_index());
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
    ls.write(make_kv_mutation(other_schema, "pk0", "v0"), write_target(&other_cg, {}), db::no_timeout).get();
    ls.flush_to_separator().get();

    utils::get_local_injector().enable("logstor_erase_after_save", true, {{"action", "fail"}});
    BOOST_REQUIRE_THROW(ls.erase(schema->id(), cg.logstor_index(), dht::token_range()).get(), std::runtime_error);
    BOOST_REQUIRE_EQUAL(erased_ranges::load(store.dir(), this_shard_id()).get().size(), 1u);

    ls.write(make_kv_mutation(schema, "pk0", "v0"), write_target(&cg, {}), db::no_timeout).get();
    ls.flush_to_separator().get();
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 1u);
    require_recovery_matches(ls, schema->id(), cg.logstor_index());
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
    ls.write(before, write_target(&cg, {}), db::no_timeout).get();
    ls.flush_to_separator().get();
    const auto before_location = location_of(before);

    utils::get_local_injector().enable("logstor_erased_ranges_save_fail", true);
    BOOST_REQUIRE_THROW(ls.erase(schema->id(), cg.logstor_index(), dht::token_range()).get(), std::runtime_error);
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 1u);
    // The erase discarded the copy of the record in the separator buffer before the save, and the
    // index still points at the record. So the erase keeps the mixed segment of the record.
    BOOST_REQUIRE(!cg.separator_has_data());
    BOOST_REQUIRE(location_of(before) == before_location);
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("kept_segments"), 1);

    const auto after = make_kv_mutation(schema, "pk1", "v0");
    ls.write(after, write_target(&cg, {}), db::no_timeout).get();
    ls.flush_to_separator().get();
    BOOST_REQUIRE(location_of(after).segment != before_location.segment);
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 2u);
    require_recovery_matches(ls, schema->id(), cg.logstor_index());
}
#endif

// The erase finds the groups of the table in the range itself, so it discards the separator buffers
// of every one of them.
// A record left in the buffer of a group that the erase did not find would be written out later,
// in a segment above the sequence of the erase, and the next recovery would bring it back.
SEASTAR_THREAD_TEST_CASE(test_logstor_erase_discards_the_separator_buffers_of_every_group_of_the_table) {
    auto schema = make_kv_schema();
    started_logstor store;
    auto& ls = store.ls();

    test_logstor_group cg(schema, ls);
    test_logstor_group other(schema, ls, cg.logstor_index());
    auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();
    auto other_compaction_guard = ls.get_compaction_manager().disable_compaction(other).get();

    // The record is in the separator buffer of the second group, and in no segment of a group.
    ls.write(make_kv_mutation(schema, "pk0", "v0"), write_target(&other, {}), db::no_timeout).get();
    ls.flush_to_separator().get();
    BOOST_REQUIRE(other.separator_has_data());

    ls.erase(schema->id(), cg.logstor_index(), dht::token_range()).get();

    // The erase wrote no copy of the record, and it kept no segment.
    BOOST_REQUIRE(!other.separator_has_data());
    BOOST_REQUIRE_EQUAL(other.separator_held_segment_count(), 0u);
    BOOST_REQUIRE_EQUAL(other.logstor_segments().segment_count(), 0u);
    BOOST_REQUIRE_EQUAL(read_segment_manager_metric("kept_segments"), 0);
    other.flush_separator().get();

    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 0u);
    require_recovery_matches(ls, schema->id(), cg.logstor_index());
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
        ls.write(make_kv_mutation(s, fmt::format("pk{}", key), "v0"), write_target(&group, {}), db::no_timeout).get();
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

    ls.erase(schema->id(), cg.logstor_index(), dht::token_range()).get();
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
    require_recovery_matches(ls, schema->id(), cg.logstor_index());

    // The group takes writes and separator flushes after the erase.
    const auto after = make_kv_mutation(schema, "after", "v1");
    write_and_flush_segment(ls, cg, after);
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 1u);
    auto read = read_mutation(ls, schema, cg.logstor_index(), after.decorated_key(), schema->full_slice()).get();
    BOOST_REQUIRE(read);
    assert_that(*read).is_equal_to(after);
    require_recovery_matches(ls, schema->id(), cg.logstor_index());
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
        ls.write(ms.back(), write_target(&cg, {}), db::no_timeout).get();
    }
    ls.flush_to_separator().get();

    // The group holds the whole ring, and the range is its lower half.
    const auto range = dht::token_range::make({dht::minimum_token(), false}, {ms[key_count / 2 - 1].token(), true});
    BOOST_REQUIRE_THROW(ls.erase(schema->id(), cg.logstor_index(), range).get(), std::runtime_error);
    BOOST_REQUIRE(cg.separator_has_data());
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, key_count);
    BOOST_REQUIRE(erased_ranges::load(store.dir(), this_shard_id()).get().empty());

    cg.flush_separator().get();
    ls.erase(schema->id(), cg.logstor_index(), range).get();
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, key_count / 2);
    require_recovery_matches(ls, schema->id(), cg.logstor_index());
}

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
// An erase uses the groups that it found in the registry until it is done. Removing one of them,
// which stopping a compaction group does before the group is destroyed, waits for the erase.
SEASTAR_THREAD_TEST_CASE(test_logstor_group_removal_waits_for_an_erase) {
    auto schema = make_kv_schema();
    started_logstor store;
    auto& ls = store.ls();

    test_logstor_group cg(schema, ls);
    std::optional<test_logstor_group> other(std::in_place, schema, ls, cg.logstor_index());
    write_and_flush_segment(ls, *other, make_kv_mutation(schema, "pk0", "v0"));

    auto& injector = utils::get_local_injector();
    const auto hold = "logstor_erase_after_save";
    injector.enable(hold, true, {{"action", "wait"}});
    auto erase = ls.erase(schema->id(), cg.logstor_index(), dht::token_range());
    wait_for_waiter(hold);

    // The group's destructor removes it from the compaction manager, and the removal waits for the
    // erase semaphore of the index, which the erase holds.
    // A failed check does not stop the test, because the erase and the removal use the groups, so
    // they must end before the test destroys the groups.
    auto destroy = seastar::async([&other] { other.reset(); });
    BOOST_CHECK_MESSAGE(wait_for([&cg] { return cg.logstor_index().erase_semaphore().waiters() == 1; }),
            "Timed out waiting for the removal to wait for the erase");
    BOOST_CHECK(!destroy.available());

    injector.receive_message(hold);
    // The test waits for both fibers before it checks their results, so that a failed fiber does not
    // stop the test while the other fiber still uses the groups.
    auto [erase_result, destroy_result] = seastar::when_all(std::move(erase), std::move(destroy)).get();
    erase_result.get();
    destroy_result.get();
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 0u);
    require_recovery_matches(ls, schema->id(), cg.logstor_index());
}

// An erase that does not find a group does not disable the compaction of the group. So the removal
// of the group keeps the erase semaphore until that compaction ends, and an erase that starts
// during the removal waits for it.
SEASTAR_THREAD_TEST_CASE(test_logstor_group_removal_keeps_the_erase_semaphore_until_its_compaction_ends) {
    auto schema = make_kv_schema();
    started_logstor store;
    auto& ls = store.ls();
    auto& cm = ls.get_compaction_manager();

    test_logstor_group cg(schema, ls);
    std::optional<test_logstor_group> other(std::in_place, schema, ls, cg.logstor_index());
    // The third write makes the record of the first segment dead, so compaction has a batch.
    auto setup_guard = std::make_optional(cm.disable_compaction(*other).get());
    write_and_flush_segment(ls, *other, make_kv_mutation(schema, "pk0", "v0", api::timestamp_type(1)));
    write_and_flush_segment(ls, *other, make_kv_mutation(schema, "pk1", "v1", api::timestamp_type(2)));
    write_and_flush_segment(ls, *other, make_kv_mutation(schema, "pk0", "v0-new", api::timestamp_type(3)));

    auto& injector = utils::get_local_injector();
    const auto hold = "logstor_compaction_wait_before_remove_segments";
    injector.enable(hold, true);
    setup_guard.reset();
    cm.submit(*other);
    wait_for_waiter(hold);

    // A failed check does not stop the test, because the compaction, the removal and the erase use
    // the groups, so they must end before the test destroys the groups.
    auto& erase_semaphore = cg.logstor_index().erase_semaphore();
    auto destroy = seastar::async([&other] { other.reset(); });
    BOOST_CHECK_MESSAGE(wait_for([&] { return erase_semaphore.available_units() == 0; }),
            "Timed out waiting for the removal to take the erase semaphore");

    // The erase does not find the group, and it waits for the removal.
    auto erase = ls.erase(schema->id(), cg.logstor_index(), dht::token_range());
    BOOST_CHECK_MESSAGE(wait_for([&] { return erase_semaphore.waiters() == 1; }),
            "Timed out waiting for the erase to wait for the removal");
    BOOST_CHECK(!destroy.available());

    injector.receive_message(hold);
    // The test waits for both fibers before it checks their results, so that a failed fiber does not
    // stop the test while the other fiber still uses the groups.
    auto [destroy_result, erase_result] = seastar::when_all(std::move(destroy), std::move(erase)).get();
    destroy_result.get();
    erase_result.get();
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 0u);
    require_recovery_matches(ls, schema->id(), cg.logstor_index());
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
