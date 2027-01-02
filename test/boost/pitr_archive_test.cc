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
#include "db/pitr/local_keys.hh"
#include "db/pitr/trim.hh"
#include "mutation/frozen_mutation.hh"
#include "schema/schema_builder.hh"
#include "test/lib/mutation_source_test.hh"
#include "test/lib/tmpdir.hh"
#include "types/list.hh"
#include "types/user.hh"
#include "utils/crc.hh"

BOOST_AUTO_TEST_SUITE(pitr_archive_test)

using namespace db::pitr;
using namespace std::string_view_literals;

namespace {

// A write to be archived, and what is expected to be read back.
struct test_write {
    db::replay_position position;
    schema_ptr schema;
    frozen_mutation mutation;
};

// The keys of the tables that are encrypted.
using table_keys = std::map<table_id, lw_shared_ptr<const db::data_key>>;

const archive_object_id test_object{
    .host = locator::host_id(utils::UUID("6c2f3a8e-3f0b-4b53-9b1d-3c8f0a6f7a11")),
    .number = 1000,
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
    auto footer = co_await write_archive_object(out, pointers, test_object, archived_until);
    co_await out.close();
    co_return footer;
}

future<sstring> write_object(const fs::path& path, const std::vector<test_write>& writes, archive_footer* footer = nullptr, const table_keys& keys = {}) {
    archive_writer writer;
    for (const auto& w : writes) {
        const auto key = keys.find(w.schema->id());
        co_await writer.add(w.position, w.schema->get_column_mapping(), w.mutation, key == keys.end() ? nullptr : key->second);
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
future<std::vector<section_reader::write>> read_section(const fs::path& path, const table_section& section, std::optional<uint64_t> size = {},
        std::optional<section_cipher> cipher = {}, uint64_t max_type_depth = default_max_type_depth) {
    auto f = co_await open_file_dma(path.native(), open_flags::ro);
    section_reader reader(make_file_input_stream(std::move(f), section.offset, size.value_or(section.size)), section, std::move(cipher), max_type_depth);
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

void check_section(const fs::path& path, const archive_footer& footer, const std::vector<test_write>& all_writes, table_id table,
        std::optional<section_cipher> cipher = {}) {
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

    auto writes = read_section(path, *section, {}, std::move(cipher)).get();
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
        writer.add(w.position, s->get_column_mapping(), w.mutation, nullptr).get();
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

// Check that the deepest types that we allow can be read, without overflowing
// the stack, and that deeper types are refused. User-defined types need the most
// stack.
SEASTAR_THREAD_TEST_CASE(test_archive_deep_types) {
    tmpdir dir;
    auto path = dir.path() / "object";
    auto s = new_table("t").build();
    const auto w = make_write(s, 1, 1);
    auto make_mapping = [] (data_type type) {
        // Don't copy the column: this would parse its type here, on the small
        // stack of this thread.
        utils::chunked_vector<column_mapping_entry> columns;
        columns.emplace_back(to_bytes("v"), std::move(type));
        return column_mapping(std::move(columns), 0);
    };
    auto write = [&] (const column_mapping& mapping) {
        archive_writer writer;
        writer.add(w.position, mapping, w.mutation, nullptr).get();
        std::vector<archive_part> parts;
        parts.push_back(std::move(writer).finish(test_end).get());
        write_parts(path, parts).get();
        return read_footer(path).get().sections.front();
    };

    // Each of these counts as two: FrozenType(UserType(...)).
    static_assert(default_max_type_depth % 2 == 0);
    data_type type = int32_type;
    for (unsigned depth = 0; depth < default_max_type_depth; depth += 2) {
        type = user_type_impl::get_instance("ks", to_bytes("type"), {to_bytes("field")}, {type}, false);
    }
    const auto deepest = make_mapping(type);
    BOOST_REQUIRE_EQUAL(std::ranges::count(type->name(), '('), default_max_type_depth);
    BOOST_REQUIRE(*read_section(path, write(deepest)).get().at(0).mapping == deepest);

    // One more than we allow.
    const auto too_deep = make_mapping(list_type_impl::get_instance(type, true));
    BOOST_REQUIRE_EQUAL(std::ranges::count(too_deep.columns()[0].type_name(), '('), default_max_type_depth + 1);
    const auto section = write(too_deep);
    BOOST_REQUIRE_EXCEPTION(read_section(path, section).get(), malformed_archive_error, [] (const malformed_archive_error& e) {
        return std::string_view(e.what()).contains("nested too deeply");
    });
    BOOST_REQUIRE(*read_section(path, section, {}, {}, default_max_type_depth + 1).get().at(0).mapping == too_deep);
}

// Check that an object that someone prepared to confuse us is refused, although
// all its checksums are right, and doesn't make us read or allocate more memory
// than the object needs.
SEASTAR_THREAD_TEST_CASE(test_archive_malicious) {
    tmpdir dir;
    auto path = dir.path() / "object";
    auto s = new_table("t").build();
    const auto w = make_write(s, 1, 1);

    // More static columns than there are columns.
    archive_writer writer;
    writer.add(w.position, column_mapping(s->get_column_mapping().columns(), 1000), w.mutation, nullptr).get();
    std::vector<archive_part> parts;
    parts.push_back(std::move(writer).finish(test_end).get());
    write_parts(path, parts).get();
    const auto footer = read_footer(path).get();
    BOOST_REQUIRE_EXCEPTION(read_section(path, footer.sections.front()).get(), malformed_archive_error, [] (const malformed_archive_error& e) {
        return std::string_view(e.what()).contains("too many static columns");
    });

    // A footer that says that it has 2^32-1 sections, without any of them. An
    // object ends with the footer and then the trailer: the footer's size, the
    // version, a checksum and the magic number.
    std::string object(8, 0);
    write_le<uint32_t>(object.data(), 8);
    write_le<uint32_t>(object.data() + 4, 0xffffffff);
    std::string trailer(20, 0);
    write_le<uint32_t>(trailer.data(), object.size());
    write_le<uint32_t>(trailer.data() + 4, archive_format_version);
    utils::crc32 crc;
    crc.process(reinterpret_cast<const uint8_t*>(object.data()), object.size());
    crc.process(reinterpret_cast<const uint8_t*>(trailer.data()), 8);
    write_le<uint32_t>(trailer.data() + 8, crc.get());
    std::ranges::copy("SCYLPITR"sv, trailer.begin() + 12);
    write_file(path, object + trailer);
    BOOST_REQUIRE_EXCEPTION(read_footer(path).get(), malformed_archive_error, [] (const malformed_archive_error& e) {
        return std::string_view(e.what()).contains("wrong serialization");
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

namespace {

lw_shared_ptr<const db::data_key> make_key(std::string_view key) {
    return make_lw_shared<const db::data_key>({.key = to_bytes(key), .options = {{"key_provider", "test"}}, .id = to_bytes(fmt::format("id of {} bytes", key.size()))});
}

section_cipher make_cipher(const table_section& section, const table_keys& keys) {
    return make_section_cipher(section, keys.at(section.table)->key, test_object);
}

}

// Check an object with two tables that have different keys, and one that isn't
// encrypted.
SEASTAR_THREAD_TEST_CASE(test_archive_encrypted) {
    tmpdir dir;
    auto path = dir.path() / "object";
    const std::vector<schema_ptr> tables{new_table("t1").build(), new_table("t2").build(), new_table("plain").build()};
    const table_keys keys{{tables[0]->id(), make_key("0123456789abcdef")}, {tables[1]->id(), make_key("another key, of 24 bytes")}};
    // The value is easy to find in the object if it isn't encrypted: zstd
    // stores it as it is, because it can't be compressed.
    std::vector<test_write> writes;
    for (int i = 0; i < 30; ++i) {
        writes.push_back(make_write(tables[i % 3], i, i, 20'000));
    }
    archive_footer written;
    const auto object = write_object(path, writes, &written, keys).get();
    const auto footer = read_footer(path).get();
    BOOST_REQUIRE(footer.sections == written.sections);

    for (const auto& s : tables) {
        const auto& section = footer.find(s->id()).front();
        const auto stored = std::string_view(object).substr(section.offset, section.size);
        const bool encrypted = keys.contains(s->id());
        BOOST_REQUIRE_EQUAL(section.encryption.has_value(), encrypted);
        size_t found = 0;
        for (const auto& w : writes) {
            if (w.schema == s) {
                const auto m = w.mutation.unfreeze(s);
                const auto value = m.partition().clustered_rows().begin()->row().cells().cell_at(s->get_column_definition("v")->id)
                        .as_atomic_cell(*s->get_column_definition("v")).value().linearize();
                found += stored.contains(std::string_view(reinterpret_cast<const char*>(value.data()), 100));
            }
        }
        BOOST_REQUIRE_EQUAL(found, encrypted ? 0 : 10);
        // The names of the columns are in the section too.
        if (encrypted) {
            const auto& key = *keys.at(s->id());
            BOOST_REQUIRE(section.encryption->options == key.options);
            BOOST_REQUIRE(section.encryption->key_id == key.id);
            BOOST_REQUIRE(!std::string_view(object).contains(std::string_view(reinterpret_cast<const char*>(key.key.data()), key.key.size())));
            check_section(path, footer, writes, s->id(), make_cipher(section, keys));
        } else {
            check_section(path, footer, writes, s->id());
        }
    }

    // Each section has a salt of its own, so the same writes with the same key
    // look different.
    archive_footer again;
    write_object(path, writes, &again, keys).get();
    BOOST_REQUIRE(again.find(tables[0]->id()).front().encryption->salt != footer.find(tables[0]->id()).front().encryption->salt);
}

// Check that an encrypted section can't be read with a wrong key, or if anything
// that the footer says about it was changed, or if it was moved to another
// table or object.
SEASTAR_THREAD_TEST_CASE(test_archive_encrypted_description) {
    tmpdir dir;
    auto path = dir.path() / "object";
    const auto s = new_table("t").build();
    const auto key = make_key("0123456789abcdef");
    archive_footer footer;
    write_object(path, {make_write(s, 0, 0)}, &footer, {{s->id(), key}}).get();
    const auto section = footer.sections.at(0);
    make_section_cipher(section, key->key, test_object);

    auto check_refused = [&] (const table_section& section, bytes_view key, const archive_object_id& object) {
        BOOST_REQUIRE_THROW(make_section_cipher(section, key, object), malformed_archive_error);
    };
    check_refused(section, make_key("0123456789abcdeF")->key, test_object);
    auto check_change = [&] (auto change) {
        auto changed = section;
        change(changed);
        check_refused(changed, key->key, test_object);
    };
    check_change([] (table_section& s) { s.table = table_id::create_random_id(); });
    check_change([] (table_section& s) { ++s.shard; });
    check_change([] (table_section& s) { ++s.offset; });
    check_change([] (table_section& s) { --s.size; });
    check_change([] (table_section& s) { --s.uncompressed_size; });
    check_change([] (table_section& s) { --s.writes; });
    check_change([] (table_section& s) { --s.min_timestamp; });
    check_change([] (table_section& s) { ++s.max_timestamp; });
    check_change([] (table_section& s) { s.encryption->options["key_provider"] = "other"; });
    check_change([] (table_section& s) { s.encryption->key_id = std::nullopt; });
    check_change([] (table_section& s) { s.encryption->salt[0] ^= 1; });
    check_change([] (table_section& s) { s.encryption->salt = bytes(); });
    check_change([] (table_section& s) { s.encryption->tag[0] ^= 1; });
    check_change([] (table_section& s) { s.encryption->tag = bytes(); });
    auto check_other_object = [&] (auto change) {
        auto object = test_object;
        change(object);
        check_refused(section, key->key, object);
    };
    check_other_object([] (archive_object_id& o) { o.host = locator::host_id::create_random_id(); });
    check_other_object([] (archive_object_id& o) { ++o.number; });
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
    const auto key = make_key("0123456789abcdef");
    std::vector<archive_part> parts;
    std::vector<test_write> writes;
    for (unsigned shard : {5, 0, 3, 1}) {
        archive_writer writer;
        for (const auto& s : shard == 3 ? std::vector<schema_ptr>() : shard == 1 ? std::vector{t2} : std::vector{t1, t2}) {
            const db::replay_position position(shard, 7, writes.size());
            const auto w = make_write(s, writes.size(), 1);
            writer.add(position, s->get_column_mapping(), w.mutation, s == t2 ? key : nullptr).get();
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
            const auto read = read_section(path, section, {}, s == t2 ? std::optional(make_section_cipher(section, key->key, test_object)) : std::nullopt).get();
            BOOST_REQUIRE_EQUAL(read.size(), 1);
            const auto& expected = *std::ranges::find(writes, read[0].position, &test_write::position);
            BOOST_REQUIRE_EQUAL(read[0].position.shard_id(), section.shard);
            BOOST_REQUIRE(expected.schema == s);
            BOOST_REQUIRE(read[0].mutation.representation() == expected.mutation.representation());
        }
    }
}

// Check that someone who changes the blocks of an encrypted section, and also
// corrects their checksums, is noticed.
SEASTAR_THREAD_TEST_CASE(test_archive_encrypted_changed) {
    tmpdir dir;
    auto path = dir.path() / "object";
    const auto s = new_table("t").build();
    const table_keys keys{{s->id(), make_key("0123456789abcdef")}};
    std::vector<test_write> writes;
    for (int i = 0; i < 4; ++i) {
        writes.push_back(make_write(s, i, i, 50'000));
    }
    archive_footer footer;
    const auto object = write_object(path, writes, &footer, keys).get();
    const auto section = footer.sections.at(0);
    const auto cipher = make_cipher(section, keys);

    // Where each block starts, and its size with its header.
    std::vector<std::pair<size_t, size_t>> blocks;
    for (size_t pos = 0; pos < section.size;) {
        const size_t size = 12 + read_le<uint32_t>(object.data() + pos);
        blocks.emplace_back(pos, size);
        pos += size;
    }
    BOOST_REQUIRE_GE(blocks.size(), 3);
    auto correct_checksum = [] (std::string& object, size_t block) {
        const size_t size = read_le<uint32_t>(object.data() + block);
        utils::crc32 crc;
        crc.process(reinterpret_cast<const uint8_t*>(object.data() + block), 8);
        crc.process(reinterpret_cast<const uint8_t*>(object.data() + block + 12), size);
        write_le<uint32_t>(object.data() + block + 8, crc.get());
    };
    auto check_refused = [&] (const std::string& object) {
        write_file(path, object);
        BOOST_REQUIRE_THROW(read_section(path, section, {}, cipher).get(), malformed_archive_error);
    };

    for (const auto& [pos, size] : blocks) {
        // The uncompressed size, the first and the last byte of the data, and
        // the last byte of the tag.
        for (const size_t i : {size_t(4), size_t(12), size - 17, size - 1}) {
            std::string changed(object);
            changed[pos + i] ^= 1;
            correct_checksum(changed, pos);
            check_refused(changed);
        }
    }
    // Two blocks that change places. All except the last one have about the
    // same size.
    const auto block = [&] (size_t i) { return object.substr(blocks[i].first, blocks[i].second); };
    check_refused(std::string(block(1)) + std::string(block(0)) + std::string(object.substr(blocks[2].first)));
}

// Check the exact result of the encryption, because objects must stay readable
// by later versions. The expected values were calculated independently, with
// Python's cryptography package.
BOOST_AUTO_TEST_CASE(test_section_cipher) {
    const auto salt = from_hex("000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f");
    const section_cipher cipher(to_bytes("0123456789abcdef"), salt);
    const std::string_view text = "some data";
    std::vector<char> buf(text.size() + section_cipher::tag_size);
    std::ranges::copy(text, buf.begin());
    cipher.encrypt_block(258, "header", buf.data(), text.size());
    BOOST_REQUIRE_EQUAL(to_hex(bytes_view(reinterpret_cast<const int8_t*>(buf.data()), buf.size())), "e49ff6b9633725b49c7f687892de35c62ff579252c1c3a9cce");
    BOOST_REQUIRE_EQUAL(to_hex(cipher.sign_description(to_bytes("description"))), "a85cf5649126d2f9d807d550cf8a4774");
    BOOST_REQUIRE(cipher.check_description(to_bytes("description"), from_hex("a85cf5649126d2f9d807d550cf8a4774")));
    BOOST_REQUIRE(!cipher.decrypt_block(259, "header", std::vector<char>(buf).data(), text.size()));
    BOOST_REQUIRE(!cipher.decrypt_block(258, "Header", std::vector<char>(buf).data(), text.size()));
    BOOST_REQUIRE(cipher.decrypt_block(258, "header", buf.data(), text.size()));
    BOOST_REQUIRE_EQUAL(std::string_view(buf.data(), text.size()), text);
}

// Check how a node proves which key it has. Nodes of different versions should
// give the same answer. The expected value was calculated independently, with
// Python's hmac module.
BOOST_AUTO_TEST_CASE(test_key_challenge) {
    const auto challenge = from_hex("000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f");
    const auto key = to_bytes("0123456789abcdef");
    BOOST_REQUIRE_EQUAL(to_hex(answer_key_challenge(bytes_view(key), challenge)), "334e95fbe25875e96655f141d6e90f19cf3677807d5bee825bd49b53d0f705b3");
}

BOOST_AUTO_TEST_SUITE_END()
