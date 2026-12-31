/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#undef SEASTAR_TESTING_MAIN
#include <boost/test/unit_test.hpp>
#include <list>
#include <seastar/testing/thread_test_case.hh>

#include <seastar/core/byteorder.hh>
#include <seastar/core/fstream.hh>
#include <seastar/core/seastar.hh>
#include <seastar/util/closeable.hh>
#include <seastar/util/file.hh>

#include "db/pitr/archive_format.hh"
#include "db/pitr/archive_storage.hh"
#include "db/pitr/trim.hh"
#include "mutation/frozen_mutation.hh"
#include "schema/schema_builder.hh"
#include "test/lib/mutation_source_test.hh"
#include "test/lib/tmpdir.hh"
#include "utils/crc.hh"

BOOST_AUTO_TEST_SUITE(pitr_archive_test)

using namespace db::pitr;

namespace {

// A write to be archived, and what is expected to be read back.
struct test_write {
    db::replay_position position;
    schema_ptr schema;
    frozen_mutation mutation;
};

const db::replay_position test_end(3, 1000, 1'000'000);

future<archive_footer> write_parts(const fs::path& path, const std::vector<archive_part>& parts) {
    std::vector<const archive_part*> pointers;
    std::map<uint32_t, db::replay_position> archived_until;
    for (const auto& part : parts) {
        pointers.push_back(&part);
        archived_until.emplace(part.archived_until.shard_id(), part.archived_until);
    }
    auto f = co_await open_file_dma(path.native(), open_flags::rw | open_flags::create | open_flags::truncate);
    auto out = co_await make_file_output_stream(std::move(f));
    auto footer = co_await write_archive_object(out, pointers, archived_until);
    co_await out.close();
    co_return footer;
}

future<sstring> write_object(const fs::path& path, const std::vector<test_write>& writes, archive_footer* footer = nullptr) {
    archive_writer writer;
    for (const auto& w : writes) {
        co_await writer.add(w.position, w.schema->get_column_mapping(), w.mutation);
    }
    std::vector<archive_part> parts;
    parts.push_back(co_await std::move(writer).finish(test_end));
    auto written = co_await write_parts(path, parts);
    if (footer) {
        *footer = std::move(written);
    }
    co_return co_await seastar::util::read_entire_file_contiguous(path);
}

future<archive_footer> read_footer(const fs::path& path) {
    auto f = co_await open_file_dma(path.native(), open_flags::ro);
    co_return co_await with_closeable(std::move(f), [] (file& f) {
        return f.size().then([&f] (uint64_t size) {
            return read_archive_footer(size, [&f] (uint64_t offset, size_t size) {
                return f.dma_read_bulk<char>(offset, size).then([size] (temporary_buffer<char> buf) {
                    buf.trim(size);
                    return buf;
                });
            });
        });
    });
}

// Reads the section from a stream that has only the section's bytes, or fewer
// of them if `size` is given.
future<std::vector<section_reader::write>> read_section(const fs::path& path, const table_section& section, std::optional<uint64_t> size = {}) {
    auto f = co_await open_file_dma(path.native(), open_flags::ro);
    section_reader reader(make_file_input_stream(std::move(f), section.offset, size.value_or(section.size)), section);
    std::vector<section_reader::write> ret;
    std::exception_ptr ex;
    try {
        while (auto w = co_await reader.next()) {
            ret.push_back(std::move(*w));
        }
    } catch (...) {
        ex = std::current_exception();
    }
    co_await reader.close();
    if (ex) {
        std::rethrow_exception(ex);
    }
    co_return ret;
}

void write_file(const fs::path& path, std::string_view contents) {
    auto f = open_file_dma(path.native(), open_flags::rw | open_flags::create | open_flags::truncate).get();
    auto out = make_file_output_stream(std::move(f)).get();
    out.write(contents.data(), contents.size()).get();
    out.close().get();
}

void check_section(const fs::path& path, const archive_footer& footer, const std::vector<test_write>& all_writes, table_id table) {
    std::vector<test_write> expected;
    timestamp_range timestamps;
    for (const auto& w : all_writes) {
        if (w.schema->id() == table) {
            expected.push_back(w);
            auto range = write_timestamps(w.mutation).get();
            timestamps.update(range.min);
            timestamps.update(range.max);
        }
    }
    const auto sections = footer.find(table);
    BOOST_REQUIRE_EQUAL(sections.size(), 1);
    const auto* section = &sections.front();
    BOOST_REQUIRE_EQUAL(section->writes, expected.size());
    BOOST_REQUIRE_EQUAL(section->min_timestamp, timestamps.min);
    BOOST_REQUIRE_EQUAL(section->max_timestamp, timestamps.max);

    auto writes = read_section(path, *section).get();
    BOOST_REQUIRE_EQUAL(writes.size(), expected.size());
    for (size_t i = 0; i < writes.size(); ++i) {
        BOOST_REQUIRE(writes[i].position == expected[i].position);
        BOOST_REQUIRE(*writes[i].mapping == expected[i].schema->get_column_mapping());
        BOOST_REQUIRE(writes[i].mutation.representation() == expected[i].mutation.representation());
    }
}

schema_builder new_table(sstring name) {
    return schema_builder(this_smp_shard_count(), "ks", name)
            .with_column("pk", int32_type, column_kind::partition_key)
            .with_column("ck", int32_type, column_kind::clustering_key)
            .with_column("s", bytes_type, column_kind::static_column)
            .with_column("v", bytes_type);
}

test_write make_write(schema_ptr s, int i, api::timestamp_type timestamp, size_t value_size = 10) {
    mutation m(s, partition_key::from_single_value(*s, int32_type->decompose(i)));
    // The value is different in each write, and hardly compressible.
    std::mt19937 engine(i);
    bytes value(bytes::initialized_later(), value_size);
    std::ranges::generate(value, engine);
    m.set_clustered_cell(clustering_key::from_single_value(*s, int32_type->decompose(i)), "v", data_value(value), timestamp);
    return {db::replay_position(0, 1000, 100 * (i + 1)), s, freeze(m)};
}

}

// Check that writes of several tables, which were added interleaved and with
// more than one schema version of the same table, can be read back.
SEASTAR_THREAD_TEST_CASE(test_archive_round_trip) {
    tmpdir dir;
    auto path = dir.path() / "object";

    // Tables with random contents and all kinds of data. Each one has more data
    // than fits in one block.
    std::vector<test_write> writes;
    std::vector<table_id> tables;
    std::list<random_mutation_generator> generators;
    for (uint32_t seed : {1, 2, 3}) {
        generators.emplace_back(random_mutation_generator::generate_counters::no, seed);
        tables.push_back(generators.back().schema()->id());
    }
    // A table with small writes, whose schema changes twice.
    auto v1 = new_table("t").build();
    auto v2 = schema_builder(v1).with_column("v2", int32_type).build();
    auto v3 = schema_builder(v2).set_comment("a change that doesn't affect the columns").build();
    tables.push_back(v1->id());

    int i = 0;
    for (int round = 0; round < 30; ++round) {
        for (auto& gen : generators) {
            writes.push_back({db::replay_position(0, 1000, 100 * ++i), gen.schema(), freeze(gen())});
        }
        for (auto& s : {v1, v2, v3, v1}) {
            ++i;
            writes.push_back(make_write(s, i, 1000 - i));
        }
    }

    archive_footer written;
    auto object = write_object(path, writes, &written).get();
    auto footer = read_footer(path).get();
    BOOST_REQUIRE(footer.sections == written.sections);
    BOOST_REQUIRE_EQUAL(footer.sections.size(), tables.size());
    for (auto table : tables) {
        check_section(path, footer, writes, table);
    }
    BOOST_REQUIRE(footer.find(table_id::create_random_id()).empty());

    // Check that the object depends only on the writes, so that uploading the
    // same writes again (with the same version of zstd) produces the same
    // object.
    BOOST_REQUIRE(write_object(path, writes).get() == object);
}

// Check writes that are larger than a block, next to small ones.
SEASTAR_THREAD_TEST_CASE(test_archive_large_writes) {
    tmpdir dir;
    auto path = dir.path() / "object";
    auto s = new_table("t").build();
    std::vector<test_write> writes;
    for (size_t size : {10, 1'000'000, 10, 65'536, 200'000, 65'000, 10}) {
        writes.push_back(make_write(s, writes.size(), 1000 + writes.size(), size));
    }
    write_object(path, writes).get();
    check_section(path, read_footer(path).get(), writes, s->id());
}

// Check an object with so many tables that its footer is larger than what is
// read at first.
SEASTAR_THREAD_TEST_CASE(test_archive_many_tables) {
    tmpdir dir;
    auto path = dir.path() / "object";
    std::vector<test_write> writes;
    for (int i = 0; i < 1000; ++i) {
        writes.push_back(make_write(new_table(format("t{}", i)).build(), i, i));
    }
    write_object(path, writes).get();
    auto footer = read_footer(path).get();
    BOOST_REQUIRE_EQUAL(footer.sections.size(), writes.size());
    for (const auto& i : {0, 500, 999}) {
        check_section(path, footer, writes, writes[i].schema->id());
    }
}

// Check that size() counts all the data, including what wasn't compressed yet.
SEASTAR_THREAD_TEST_CASE(test_archive_writer_size) {
    const auto small = new_table("small").build();
    const auto large = new_table("large").build();
    archive_writer writer;
    BOOST_REQUIRE(writer.empty());
    BOOST_REQUIRE_EQUAL(writer.size(), 0);
    size_t written = 0;
    for (int i = 0; i < 30; ++i) {
        auto s = i % 10 ? large : small;
        auto w = make_write(s, i, i, 10'000);
        writer.add(w.position, s->get_column_mapping(), w.mutation).get();
        written += 10'000;
        BOOST_REQUIRE_GE(writer.size(), written);
        BOOST_REQUIRE_LE(writer.size(), written * 1.1);
    }
    BOOST_REQUIRE(!writer.empty());
}

// Check an object without any writes, and that a mutation that doesn't write
// anything isn't stored.
SEASTAR_THREAD_TEST_CASE(test_archive_empty) {
    tmpdir dir;
    auto path = dir.path() / "object";
    write_object(path, {}).get();
    BOOST_REQUIRE(read_footer(path).get().sections.empty());

    auto s = new_table("t").build();
    mutation nothing(s, partition_key::from_single_value(*s, int32_type->decompose(1)));
    write_object(path, {{db::replay_position(0, 1000, 100), s, freeze(nothing)}}).get();
    BOOST_REQUIRE(read_footer(path).get().sections.empty());
}

// Check the exact bytes of the parts that can never change, because every
// version of Scylla must be able to find and check them: the header of a block,
// and the trailer.
SEASTAR_THREAD_TEST_CASE(test_archive_layout) {
    tmpdir dir;
    auto path = dir.path() / "object";
    auto s = new_table("t").build();
    archive_footer footer;
    const auto object = write_object(path, {make_write(s, 0, 0)}, &footer).get();
    auto checksum = [] (std::initializer_list<std::string_view> parts) {
        utils::crc32 crc;
        for (auto part : parts) {
            crc.process(reinterpret_cast<const uint8_t*>(part.data()), part.size());
        }
        return crc.get();
    };

    // The small section has one block, with a 12-byte header.
    const auto section = footer.sections.at(0);
    const auto block = std::string_view(object).substr(0, section.size);
    BOOST_REQUIRE_EQUAL(section.offset, 0);
    BOOST_REQUIRE_EQUAL(read_le<uint32_t>(block.data()), block.size() - 12);
    BOOST_REQUIRE_EQUAL(read_le<uint32_t>(block.data() + 4), section.uncompressed_size);
    BOOST_REQUIRE_EQUAL(read_le<uint32_t>(block.data() + 8), checksum({block.substr(0, 8), block.substr(12)}));

    // The rest is the footer and the 20-byte trailer.
    const auto rest = std::string_view(object).substr(section.size);
    const auto trailer = rest.substr(rest.size() - 20);
    BOOST_REQUIRE_EQUAL(read_le<uint32_t>(trailer.data()), rest.size() - 20);
    BOOST_REQUIRE_EQUAL(read_le<uint32_t>(trailer.data() + 4), archive_format_version);
    BOOST_REQUIRE_EQUAL(read_le<uint32_t>(trailer.data() + 8), checksum({rest.substr(0, rest.size() - 12)}));
    BOOST_REQUIRE_EQUAL(trailer.substr(12), "SCYLPITR");
}

// Check that damaged objects are refused, and never read as different data.
SEASTAR_THREAD_TEST_CASE(test_archive_damaged) {
    tmpdir dir;
    auto path = dir.path() / "object";
    auto s = new_table("t").build();
    std::vector<test_write> writes;
    for (int i = 0; i < 3; ++i) {
        writes.push_back(make_write(s, i, i, 50'000));
    }
    const auto object = write_object(path, writes).get();
    const auto footer = read_footer(path).get();
    const auto section = footer.sections.front();

    // Check that a change of any byte is detected. Reading the section is slow,
    // so only some of its bytes are changed, including all of the first block's
    // header.
    auto change_byte = [&] (size_t i) {
        auto changed = object;
        changed[i] ^= 1;
        write_file(path, changed);
    };
    for (size_t i = 0; i < section.size; i += i < 20 ? 1 : 9973) {
        change_byte(i);
        BOOST_REQUIRE(read_footer(path).get().sections == footer.sections);
        BOOST_REQUIRE_THROW(read_section(path, section).get(), malformed_archive_error);
    }
    for (size_t i = section.size; i < object.size(); ++i) {
        change_byte(i);
        BOOST_REQUIRE_THROW(read_footer(path).get(), malformed_archive_error);
    }

    // Check truncated objects, and a file that isn't an archive object.
    for (size_t size : {size_t(0), size_t(1), size_t(19), size_t(20), size_t(section.size), object.size() / 2, object.size() - 1}) {
        write_file(path, std::string_view(object).substr(0, size));
        BOOST_REQUIRE_THROW(read_footer(path).get(), malformed_archive_error);
    }
    write_file(path, std::string(100'000, 'x'));
    BOOST_REQUIRE_THROW(read_footer(path).get(), malformed_archive_error);

    // Check a section whose data ends too early.
    write_file(path, object);
    BOOST_REQUIRE_EQUAL(read_section(path, section).get().size(), writes.size());
    for (uint64_t size : {uint64_t(0), uint64_t(5), uint64_t(12), section.size / 2, section.size - 1}) {
        BOOST_REQUIRE_THROW(read_section(path, section, size).get(), malformed_archive_error);
    }

    // Check that an object with an unknown format version is refused because of
    // its version, which is 16 bytes before the end.
    auto newer = object;
    newer[newer.size() - 16] = archive_format_version + 1;
    write_file(path, newer);
    BOOST_REQUIRE_EXCEPTION(read_footer(path).get(), malformed_archive_error, [] (const malformed_archive_error& e) {
        return std::string_view(e.what()).contains("unknown version 2");
    });
}

// The names of archive objects should be parsed back, and sort by the end of
// what they cover, so that a list can start after a position.
BOOST_AUTO_TEST_CASE(test_archive_object_names) {
    const archive_object_name name{.number = 1000, .min_timestamp = -5, .size = 12345};
    BOOST_REQUIRE(archive_object_name::parse(name.to_string()) == name);
    for (const uint64_t number : {0, 999, 1000}) {
        BOOST_REQUIRE_LT(archive_objects_from(number), name.to_string());
    }
    for (const uint64_t number : {1001, 2000, 10000}) {
        BOOST_REQUIRE_GT(archive_objects_from(number), name.to_string());
    }
    const auto good = name.to_string();
    for (const auto& bad : {std::string(), good.substr(1), good + "_1", good + "x", good.substr(0, good.rfind('_')), std::string("_") + good}) {
        BOOST_REQUIRE(!archive_object_name::parse(bad));
    }
}

// Check which objects are late, and which objects a restore to some time may
// ignore: an object that isn't late can be ignored only if all its writes are
// later than that time.
BOOST_AUTO_TEST_CASE(test_archive_late_objects) {
    const uint64_t number = 1'700'000'000'000;
    const api::timestamp_type limit = number * 1000 - 600'000'000;
    for (const auto& [min_timestamp, late] : std::vector<std::pair<api::timestamp_type, bool>>{
            {number * 1000, false}, {limit, false}, {limit - 1, true}, {0, true}, {-5, true}, {api::min_timestamp, true}, {api::max_timestamp, false}}) {
        const archive_object_name name{.number = number, .min_timestamp = min_timestamp, .size = 123};
        BOOST_REQUIRE(archive_object_name::parse(name.to_string()) == name);
        BOOST_REQUIRE_EQUAL(name.late(), late);
        if (!late) {
            BOOST_REQUIRE(name.may_have_writes_until(min_timestamp));
        }
        BOOST_REQUIRE(name.may_have_writes_until(limit));
        BOOST_REQUIRE(!name.may_have_writes_until(limit - 1));
    }
}

// Check an object that several shards wrote together: the sections of each table
// are next to each other, by the order of the shards, and each is read by
// itself. Some of the shards have nothing for the object, but the footer has
// until where the commitlog of each was archived.
SEASTAR_THREAD_TEST_CASE(test_archive_several_shards) {
    tmpdir dir;
    auto path = dir.path() / "object";
    const auto t1 = new_table("t1").build();
    const auto t2 = new_table("t2").build();
    std::vector<archive_part> parts;
    std::vector<test_write> writes;
    for (unsigned shard : {5, 0, 3, 1}) {
        archive_writer writer;
        for (const auto& s : shard == 3 ? std::vector<schema_ptr>() : shard == 1 ? std::vector{t2} : std::vector{t1, t2}) {
            const db::replay_position position(shard, 7, writes.size());
            const auto w = make_write(s, writes.size(), 1);
            writer.add(position, s->get_column_mapping(), w.mutation).get();
            writes.push_back({position, s, w.mutation});
        }
        parts.push_back(std::move(writer).finish(db::replay_position(shard, 8, shard)).get());
    }
    write_parts(path, parts).get();

    const auto footer = read_footer(path).get();
    BOOST_REQUIRE_EQUAL(footer.sections.size(), 5);
    const std::vector<db::replay_position> archived_until(footer.archived_until.begin(), footer.archived_until.end());
    BOOST_REQUIRE(archived_until == (std::vector{db::replay_position(0, 8, 0), db::replay_position(1, 8, 1), db::replay_position(3, 8, 3), db::replay_position(5, 8, 5)}));
    for (const auto& s : {t1, t2}) {
        const auto sections = footer.find(s->id());
        const auto shards = sections | std::views::transform(&table_section::shard) | std::ranges::to<std::vector>();
        BOOST_REQUIRE(shards == (s == t1 ? std::vector<uint32_t>{0, 5} : std::vector<uint32_t>{0, 1, 5}));
        auto offset = sections.front().offset;
        for (const auto& section : sections) {
            BOOST_REQUIRE_EQUAL(section.offset, offset);
            offset += section.size;
            const auto read = read_section(path, section).get();
            BOOST_REQUIRE_EQUAL(read.size(), 1);
            const auto& expected = *std::ranges::find(writes, read[0].position, &test_write::position);
            BOOST_REQUIRE_EQUAL(read[0].position.shard_id(), section.shard);
            BOOST_REQUIRE(expected.schema == s);
            BOOST_REQUIRE(read[0].mutation.representation() == expected.mutation.representation());
        }
    }
}

BOOST_AUTO_TEST_SUITE_END()
