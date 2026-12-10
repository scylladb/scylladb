/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <seastar/core/sstring.hh>
#include <seastar/core/future-util.hh>
#include <seastar/core/align.hh>
#include <seastar/core/aligned_buffer.hh>
#include <seastar/core/byteorder.hh>
#include <seastar/core/do_with.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/smp.hh>
#include <seastar/util/short_streams.hh>
#include <seastar/util/closeable.hh>
#include <seastar/util/file.hh>

#include "sstables/checksum_utils.hh"
#include "sstables/generation_type.hh"
#include "sstables/hyperloglog.hh"
#include "sstables/sstables.hh"
#include "sstables/key.hh"
#include "sstables/open_info.hh"
#include "sstables/version.hh"
#include "sstables/sstable_version.hh"
#include "test/lib/exception_utils.hh"
#include "test/lib/log.hh"
#include "test/lib/mutation_reader_assertions.hh"
#include "test/lib/random_schema.hh"
#include "test/lib/sstable_utils.hh"
#include "test/lib/random_utils.hh"
#include "test/lib/reader_concurrency_semaphore.hh"
#include "test/lib/scylla_test_case.hh"
#include "test/lib/test_utils.hh"
#include "schema/schema.hh"
#include "sstables/compressor.hh"
#include "replica/database.hh"
#include "test/boost/sstable_test.hh"
#include "test/lib/tmpdir.hh"
#include "test/lib/simple_schema.hh"
#include "readers/from_mutations.hh"
#include "partition_slice_builder.hh"
#include "sstables/sstable_mutation_reader.hh"
#include "sstables/binary_search.hh"
#include "sstables/exceptions.hh"
#include "sstables/decompressing_cursor.hh"
#include "sstables/trie/bti_index.hh"
#include "sstables/trie/bti_page_footer.hh"
#include "sstables/consumer.hh"
#include "sstables/sstable_compressor_factory.hh"
#include "test/lib/mutation_reader_assertions.hh"

#include <boost/range/combine.hpp>

using namespace sstables;

bytes as_bytes(const sstring& s) {
    return { reinterpret_cast<const int8_t*>(s.data()), s.size() };
}

future<> test_using_working_sst(schema_ptr s, sstring dir) {
    return test_env::do_with_async([s = std::move(s), dir = std::move(dir)] (test_env& env) {
        (void)env.reusable_sst(std::move(s), std::move(dir)).get();
    });
}

SEASTAR_TEST_CASE(uncompressed_data) {
    return test_using_working_sst(uncompressed_schema(), uncompressed_dir());
}

static auto make_schema_for_compressed_sstable() {
    return schema_builder(this_smp_shard_count(), "ks", "cf").with_column("pk", utf8_type, column_kind::partition_key).build();
}

SEASTAR_TEST_CASE(compressed_data) {
    auto s = make_schema_for_compressed_sstable();
    return test_using_working_sst(std::move(s), "test/resource/sstables/compressed");
}

SEASTAR_TEST_CASE(composite_index) {
    return test_using_working_sst(composite_schema(), "test/resource/sstables/composite");
}

template<std::invocable<test_env&, sstable_ptr> Func>
inline future<std::invoke_result_t<Func, test_env&, sstable_ptr>>
test_using_reusable_sst(schema_ptr s, sstring dir, sstables::generation_type::int_t gen, Func&& func) {
    using ret_type = std::invoke_result_t<Func, test_env&, sstable_ptr>;
    return test_env::do_with_async_returning<ret_type>([s = std::move(s), dir = std::move(dir), gen, func = std::move(func)] (test_env& env) {
        auto sst = env.reusable_sst(std::move(s), std::move(dir), generation_from_value(gen)).get();
        return func(env, std::move(sst));
    });
}

future<std::vector<partition_key>> index_read(schema_ptr schema, sstring path) {
    return test_using_reusable_sst(std::move(schema), std::move(path), 1, [] (test_env& env, sstable_ptr ptr) {
        auto indexes = sstables::test(ptr).read_indexes(env.make_reader_permit()).get();
        return indexes | std::views::transform([] (const sstables::test::index_entry& e) { return e.key; }) | std::ranges::to<std::vector<partition_key>>();
    });
}

SEASTAR_TEST_CASE(simple_index_read) {
    auto vec = co_await index_read(uncompressed_schema(), uncompressed_dir());
    BOOST_REQUIRE(vec.size() == 4);
}

SEASTAR_TEST_CASE(composite_index_read) {
    auto vec = co_await index_read(composite_schema(), "test/resource/sstables/composite");
    BOOST_REQUIRE(vec.size() == 20);
}

template<uint64_t Position, uint64_t EntryPosition, uint64_t EntryKeySize>
future<> summary_query(schema_ptr schema, sstring path, sstables::generation_type::int_t generation) {
    return test_using_reusable_sst(std::move(schema), path, generation, [] (test_env& env, sstable_ptr ptr) {
        auto entry = sstables::test(ptr).read_summary_entry(Position).get();
        BOOST_REQUIRE(entry.position == EntryPosition);
        BOOST_REQUIRE(entry.key.size() == EntryKeySize);
    });
}

template<uint64_t Position, uint64_t EntryPosition, uint64_t EntryKeySize>
future<> summary_query_fail(schema_ptr schema, sstring path, sstables::generation_type::int_t generation) {
    try {
        co_await summary_query<Position, EntryPosition, EntryKeySize>(std::move(schema), std::move(path), generation);
    } catch (const std::out_of_range&) {
    }
}

SEASTAR_TEST_CASE(small_summary_query_ok) {
    return summary_query<0, 0, 5>(uncompressed_schema(), uncompressed_dir(), 1);
}

SEASTAR_TEST_CASE(small_summary_query_fail) {
    return summary_query_fail<2, 0, 5>(uncompressed_schema(), uncompressed_dir(), 1);
}

SEASTAR_TEST_CASE(small_summary_query_negative_fail) {
    return summary_query_fail<-uint64_t(2), 0, 5>(uncompressed_schema(), uncompressed_dir(), 1);
}

SEASTAR_TEST_CASE(big_summary_query_0) {
    return summary_query<0, 0, 182>(uncompressed_schema(), "test/resource/sstables/bigsummary", 76);
}

SEASTAR_TEST_CASE(big_summary_query_32) {
    return summary_query<32, 0xc4000, 182>(uncompressed_schema(), "test/resource/sstables/bigsummary", 76);
}

// The following two files are just a copy of uncompressed's 1. But the Summary
// is removed (and removed from the TOC as well). We should reconstruct it
// in this case, so the queries should still go through
SEASTAR_TEST_CASE(missing_summary_query_ok) {
    return summary_query<0, 0, 5>(uncompressed_schema(), uncompressed_dir(), 2);
}

SEASTAR_TEST_CASE(missing_summary_query_fail) {
    return summary_query_fail<2, 0, 5>(uncompressed_schema(), uncompressed_dir(), 2);
}

SEASTAR_TEST_CASE(missing_summary_query_negative_fail) {
    return summary_query_fail<-uint64_t(2), 0, 5>(uncompressed_schema(), uncompressed_dir(), 2);
}

// TODO: only one interval is generated with size-based sampling. Test it with a sstable that will actually result
// in two intervals.
#if 0
SEASTAR_TEST_CASE(missing_summary_interval_1_query_ok) {
    return summary_query<1, 19, 6>(uncompressed_schema(1), uncompressed_dir(), 2);
}
#endif

SEASTAR_TEST_CASE(missing_summary_first_last_sane) {
    return test_using_reusable_sst(uncompressed_schema(), uncompressed_dir(), 2, [] (test_env& env, shared_sstable ptr) {
        const auto& summary = ptr->get_summary();
        BOOST_REQUIRE(summary.header.size == 1);
        BOOST_REQUIRE(summary.positions.size() == 1);
        BOOST_REQUIRE(summary.entries.size() == 1);
        BOOST_REQUIRE(bytes_view(summary.first_key) == as_bytes("vinna"));
        BOOST_REQUIRE(bytes_view(summary.last_key) == as_bytes("finna"));
    });
}

static future<std::pair<sstable_ptr, sstable_ptr>> do_write_sst(test_env& env, schema_ptr schema, sstring load_dir, sstring write_dir, sstables::generation_type generation) {
    auto sst = co_await env.reusable_sst(std::move(schema), load_dir, generation);
    sstable_generation_generator gen;
    auto sst2 = co_await sstables::test(sst).store(write_dir, gen());
    co_return std::make_pair(sst, sst2);
}

static future<std::pair<sstables::generation_type, sstables::generation_type>> write_sst_info(schema_ptr schema, sstring load_dir, sstring write_dir, sstables::generation_type generation) {
    std::pair<sstables::generation_type, sstables::generation_type> ret;
    co_await test_env::do_with_async([schema = std::move(schema), load_dir = std::move(load_dir), write_dir = std::move(write_dir),
                                    generation = std::move(generation), &ret] (test_env& env) {
        auto [sst1, sst2] = do_write_sst(env, std::move(schema), std::move(load_dir), std::move(write_dir), std::move(generation)).get();
        ret = std::make_pair(sst1->generation(), sst2->generation());
    });
    co_return ret;
}

static future<> check_component_integrity(component_type component) {
    tmpdir tmp;
    auto load_gen = sstables::generation_type(1);
    auto [gen1, gen2] = co_await write_sst_info(make_schema_for_compressed_sstable(), "test/resource/sstables/compressed", tmp.path().string(), load_gen);
    auto file_path_a = sstable::filename("test/resource/sstables/compressed", "ks", "cf", la, load_gen, component);
    auto file_path_b = sstable::filename(tmp.path().string(), "ks", "cf", la, gen2, component);
    auto eq = co_await tests::compare_files(file_path_a, file_path_b);
    BOOST_REQUIRE(eq);
}

SEASTAR_TEST_CASE(check_compressed_info_func) {
    return check_component_integrity(component_type::CompressionInfo);
}

future<>
write_and_validate_sst(schema_ptr s, sstring dir, sstables::generation_type load_gen, noncopyable_function<void (shared_sstable sst1, shared_sstable sst2)> func) {
    return test_env::do_with_async([s = std::move(s), dir = std::move(dir), load_gen, func = std::move(func)] (test_env& env) mutable {
        auto [sst1, sst2] = do_write_sst(env, s, dir, env.tempdir().path().native(), load_gen).get();
        func(std::move(sst1), std::move(sst2));
    });
}

SEASTAR_TEST_CASE(check_summary_func) {
    auto s = make_schema_for_compressed_sstable();
    return write_and_validate_sst(std::move(s), "test/resource/sstables/compressed", sstables::generation_type(1), [] (shared_sstable sst1, shared_sstable sst2) {
        sstables::test(sst2).read_summary().get();

        const summary& sst1_s = sst1->get_summary();
        const summary& sst2_s = sst2->get_summary();

        BOOST_REQUIRE(::memcmp(&sst1_s.header, &sst2_s.header, sizeof(summary::header)) == 0);
        BOOST_REQUIRE(sst1_s.positions == sst2_s.positions);
        BOOST_REQUIRE(sst1_s.entries == sst2_s.entries);
        BOOST_REQUIRE(sst1_s.first_key.value == sst2_s.first_key.value);
        BOOST_REQUIRE(sst1_s.last_key.value == sst2_s.last_key.value);
    });
}

SEASTAR_TEST_CASE(check_filter_func) {
    return check_component_integrity(component_type::Filter);
}

SEASTAR_TEST_CASE(check_statistics_func) {
    auto s = make_schema_for_compressed_sstable();
    return write_and_validate_sst(std::move(s), "test/resource/sstables/compressed", sstables::generation_type(1), [] (shared_sstable sst1, shared_sstable sst2) {
        sstables::test(sst2).read_statistics().get();
        // The sketch isn't kept in memory, so compare it on disk.
        BOOST_REQUIRE(sst1->read_compaction_metadata().get().cardinality.elements == sst2->read_compaction_metadata().get().cardinality.elements);
        const auto& sst1_s = sst1->get_statistics();
        const auto& sst2_s = sst2->get_statistics();

        BOOST_REQUIRE(sst1_s.offsets.elements.size() == sst2_s.offsets.elements.size());
        BOOST_REQUIRE(sst1_s.contents.size() == sst2_s.contents.size());

        for (auto&& e : boost::combine(sst1_s.offsets.elements, sst2_s.offsets.elements)) {
            BOOST_REQUIRE(boost::get<0>(e).second ==  boost::get<1>(e).second);
        }
        // TODO: compare the field contents from both sstables.
    });
}

SEASTAR_TEST_CASE(check_toc_func) {
    auto s = make_schema_for_compressed_sstable();
    return write_and_validate_sst(std::move(s), "test/resource/sstables/compressed", sstables::generation_type(1), [] (shared_sstable sst1, shared_sstable sst2) {
        sstables::test(sst2).read_toc().get();
        auto& sst1_c = sstables::test(sst1).get_components();
        auto& sst2_c = sstables::test(sst2).get_components();

        BOOST_REQUIRE(sst1_c == sst2_c);
    });
}

SEASTAR_TEST_CASE(uncompressed_random_access_read) {
    return test_using_reusable_sst(uncompressed_schema(), uncompressed_dir(), 1, [] (auto& env, auto sstp) {
        temporary_buffer<char> buf = sstp->data_read(97, 6, env.make_reader_permit()).get();
        BOOST_REQUIRE(sstring(buf.get(), buf.size()) == "gustaf");
    });
}

SEASTAR_TEST_CASE(compressed_random_access_read) {
    auto s = make_schema_for_compressed_sstable();
    return test_using_reusable_sst(std::move(s), "test/resource/sstables/compressed", 1, [] (auto& env, auto sstp) {
        temporary_buffer<char> buf = sstp->data_read(97, 6, env.make_reader_permit()).get();
        BOOST_REQUIRE(sstring(buf.get(), buf.size()) == "gustaf");
    });
}


SEASTAR_TEST_CASE(find_key_map) {
    return test_using_reusable_sst(map_schema(), "test/resource/sstables/map_pk", 1, [] (auto& env, auto sstp) {
        schema_ptr s = map_schema();
        auto& summary = sstables::test(sstp)._summary();
        std::vector<data_value> kk;

        auto b1 = to_bytes("2");
        auto b2 = to_bytes("2");

        auto map_type = map_type_impl::get_instance(bytes_type, bytes_type, true);
        auto map_element = std::make_pair<data_value, data_value>(data_value(b1), data_value(b2));
        std::vector<std::pair<data_value, data_value>> map;
        map.push_back(map_element);

        kk.push_back(make_map_value(map_type, map));

        auto key = sstables::key::from_deeply_exploded(*s, kk);
        BOOST_REQUIRE(sstables::binary_search(s->get_partitioner(), summary.entries, key) == 0);
    });
}

SEASTAR_TEST_CASE(find_key_set) {
    return test_using_reusable_sst(set_schema(), "test/resource/sstables/set_pk", 1, [] (auto& env, auto sstp) {
        schema_ptr s = set_schema();
        auto& summary = sstables::test(sstp)._summary();
        std::vector<data_value> kk;

        std::vector<data_value> set;

        bytes b1("1");
        bytes b2("2");

        set.push_back(data_value(b1));
        set.push_back(data_value(b2));
        auto set_type = set_type_impl::get_instance(bytes_type, true);
        kk.push_back(make_set_value(set_type, set));

        auto key = sstables::key::from_deeply_exploded(*s, kk);
        BOOST_REQUIRE(sstables::binary_search(s->get_partitioner(), summary.entries, key) == 0);
    });
}

SEASTAR_TEST_CASE(find_key_list) {
    return test_using_reusable_sst(list_schema(), "test/resource/sstables/list_pk", 1, [] (auto& env, auto sstp) {
        schema_ptr s = set_schema();
        auto& summary = sstables::test(sstp)._summary();
        std::vector<data_value> kk;

        std::vector<data_value> list;

        bytes b1("1");
        bytes b2("2");
        list.push_back(data_value(b1));
        list.push_back(data_value(b2));

        auto list_type = list_type_impl::get_instance(bytes_type, true);
        kk.push_back(make_list_value(list_type, list));

        auto key = sstables::key::from_deeply_exploded(*s, kk);
        BOOST_REQUIRE(sstables::binary_search(s->get_partitioner(), summary.entries, key) == 0);
    });
}


SEASTAR_TEST_CASE(find_key_composite) {
    return test_using_reusable_sst(composite_schema(), "test/resource/sstables/composite", 1, [] (auto& env, auto sstp) {
        schema_ptr s = composite_schema();
        auto& summary = sstables::test(sstp)._summary();
        std::vector<data_value> kk;

        auto b1 = bytes("HCG8Ee7ENWqfCXipk4-Ygi2hzrbfHC8pTtH3tEmV3d9p2w8gJPuMN_-wp1ejLRf4kNEPEgtgdHXa6NoFE7qUig==");
        auto b2 = bytes("VJizqYxC35YpLaPEJNt_4vhbmKJxAg54xbiF1UkL_9KQkqghVvq34rZ6Lm8eRTi7JNJCXcH6-WtNUSFJXCOfdg==");

        kk.push_back(data_value(b1));
        kk.push_back(data_value(b2));

        auto key = sstables::key::from_deeply_exploded(*s, kk);
        BOOST_REQUIRE(sstables::binary_search(s->get_partitioner(), summary.entries, key) == 0);
    });
}

SEASTAR_TEST_CASE(all_in_place) {
    return test_using_reusable_sst(uncompressed_schema(), "test/resource/sstables/bigsummary", 76, [] (auto& env, auto sstp) {
        auto& summary = sstables::test(sstp)._summary();

        int idx = 0;
        for (auto& e: summary.entries) {
            auto key = sstables::key::from_bytes(bytes(e.key));
            BOOST_REQUIRE(sstables::binary_search(sstp->get_schema()->get_partitioner(), summary.entries, key) == idx++);
        }
    });
}

SEASTAR_TEST_CASE(full_index_search) {
    return test_using_reusable_sst(uncompressed_schema(), uncompressed_dir(), 1, [] (auto& env, auto sstp) {
        auto index_list = sstables::test(sstp).read_indexes(env.make_reader_permit()).get();
        int idx = 0;
        for (auto& e : index_list) {
            auto key = key::from_partition_key(*sstp->get_schema(), e.key);
            BOOST_REQUIRE(sstables::binary_search(sstp->get_schema()->get_partitioner(), index_list, key) == idx++);
        }
    });
}

SEASTAR_TEST_CASE(not_find_key_composite_bucket0) {
    return test_using_reusable_sst(composite_schema(), "test/resource/sstables/composite", 1, [] (auto& env, auto sstp) {
        schema_ptr s = composite_schema();
        auto& summary = sstables::test(sstp)._summary();
        std::vector<data_value> kk;

        auto b1 = bytes("ZEunFCoqAidHOrPiU3U6UAvUU01IYGvT3kYtYItJ1ODTk7FOsEAD-dqmzmFNfTDYvngzkZwKrLxthB7ItLZ4HQ==");
        auto b2 = bytes("K-GpWx-QtyzLb12z5oNS0C03d3OzNyBKdYJh1XjHiC53KudoqdoFutHUMFLe6H9Emqv_fhwIJEKEb5Csn72f9A==");

        kk.push_back(data_value(b1));
        kk.push_back(data_value(b2));

        auto key = sstables::key::from_deeply_exploded(*s, kk);
        // (result + 1) * -1 -1 = 0
        BOOST_REQUIRE(sstables::binary_search(s->get_partitioner(), summary.entries, key) == -2);
    });
}

// See CASSANDRA-7593. This sstable writes 0 in the range_start. We need to handle that case as well
SEASTAR_TEST_CASE(wrong_range) {
    return test_using_reusable_sst(uncompressed_schema(), "test/resource/sstables/wrongrange", 114, [] (auto& env, auto sstp) {
        auto range = dht::partition_range::make_singular(make_dkey(uncompressed_schema(), "todata"));
        auto s = columns_schema();
        auto rd = sstp->make_reader(s, env.make_reader_permit(), range, s->full_slice());
        auto close_rd = deferred_close(rd);
        (void)read_mutation_from_mutation_reader(rd).get();
    });
}

future<sstable_ptr> mutate_sstable_level(test_env& env, sstable_ptr sstp, const std::string& dir_path, uint32_t new_level, sstables::update_sstable_id update_id = sstables::update_sstable_id::no) {
    auto modifier = [new_level] (sstables::sstable& sst) {
        sst.mutate_sstable_level(new_level);
    };
    auto creator = [&env, &dir_path] (shared_sstable sstp) {
        return env.make_sstable(sstp->get_schema(), dir_path, sstp->get_version());
    };

    auto new_sst = co_await sstp->link_with_rewritten_component(std::move(creator), component_type::Statistics, modifier, update_id);
    co_await sstp->unlink();
    sstp = new_sst;

    sstp = co_await env.reusable_sst(uncompressed_schema(), dir_path, sstp->generation());
    co_return sstp;
}

SEASTAR_TEST_CASE(statistics_rewrite) {
    return test_env::do_with_async([] (test_env& env) {
        auto random_spec = tests::make_random_schema_specification(
            "ks",
            std::uniform_int_distribution<size_t>(1, 4),
            std::uniform_int_distribution<size_t>(2, 4),
            std::uniform_int_distribution<size_t>(2, 8),
            std::uniform_int_distribution<size_t>(2, 8));
        auto random_schema = tests::random_schema{tests::random::get_int<uint32_t>(), *random_spec};
        auto schema = random_schema.schema();

        const auto muts = tests::generate_random_mutations(random_schema, 2).get();
        auto sstp = make_sstable_containing(env.make_sstable(schema, sstable::version_types::me), muts).get();

        auto toc_path = fmt::to_string(sstp->toc_filename());
        auto dir_path = std::filesystem::path(toc_path).parent_path().string();

        BOOST_REQUIRE(sstp->get_sstable_level() != 10);

        sstp = mutate_sstable_level(env, sstp, dir_path, 10).get();
        sstp = env.reusable_sst(schema, dir_path, sstp->generation()).get();
        BOOST_REQUIRE(sstp->get_sstable_level() == 10);
    });
}

static future<uint64_t> calculate_actual_on_disk_size(shared_sstable sst) {
    return map_reduce(
        sst->all_components(),
        [sst] (const auto& p) {
            return file_size(sst->get_filename(p.first).format());
        },
        uint64_t{0},
        std::plus{}
    );
}

static future<shared_sstable> mutate_sstable(test_env& env, shared_sstable sst, std::function<void(sstables::sstable&)> modifier, sstables::component_type type = sstables::component_type::Statistics, sstables::update_sstable_id update_id = sstables::update_sstable_id::no) {
    auto toc_path = fmt::to_string(sst->toc_filename());
    auto dir_path = std::filesystem::path(toc_path).parent_path().string();

    auto creator = [&env, &dir_path] (shared_sstable sst) {
        return env.make_sstable(sst->get_schema(), dir_path, sst->get_version());
    };

    auto new_sst = co_await sst->link_with_rewritten_component(std::move(creator), type, std::move(modifier), update_id);
    co_await sst->unlink();
    co_return new_sst;
}

static void do_test_link_with_rewritten_component_size(test_env& env) {
    auto random_spec = tests::make_random_schema_specification(
        "ks",
        std::uniform_int_distribution<size_t>(1, 4),
        std::uniform_int_distribution<size_t>(2, 4),
        std::uniform_int_distribution<size_t>(2, 8),
        std::uniform_int_distribution<size_t>(2, 8));
    auto random_schema = tests::random_schema{tests::random::get_int<uint32_t>(), *random_spec};
    auto schema = random_schema.schema();

    const auto muts = tests::generate_random_mutations(random_schema, 10).get();
    auto sst = make_sstable_containing(env.make_sstable(schema, sstable::version_types::me), muts).get();

    auto before_size = calculate_actual_on_disk_size(sst).get();
    BOOST_REQUIRE_EQUAL(before_size, sst->bytes_on_disk());

    auto new_sst = mutate_sstable(env, std::move(sst), std::identity{}).get();

    auto after_size = calculate_actual_on_disk_size(new_sst).get();
    BOOST_REQUIRE_EQUAL(after_size, new_sst->bytes_on_disk());
}

// The options in CompressionInfo.db outlive both the write and a reload.
SEASTAR_TEST_CASE(test_compression_options_survive_reload) {
    return test_env::do_with_async([] (test_env& env) {
        auto s = schema_builder(this_smp_shard_count(), "ks", "cf")
                .with_column("pk", int32_type, column_kind::partition_key)
                .with_column("v", int32_type)
                .set_compressor_params(compression_parameters({{compression_parameters::SSTABLE_COMPRESSION, "LZ4Compressor"}}))
                .build();
        mutation m(s, partition_key::from_single_value(*s, int32_type->decompose(1)));
        m.set_clustered_cell(clustering_key::make_empty(), "v", data_value(1), 1);
        auto sst = make_sstable_containing(env.make_sstable(s), {std::move(m)}).get();
        for (const auto& x : {sst, env.reusable_sst(sst).get()}) {
            BOOST_REQUIRE_EQUAL(options_from_compression(x->get_compression()).at("crc_check_chance"), "1.0");
        }
    });
}

SEASTAR_TEST_CASE(test_link_with_rewritten_component_bytes_on_disk) {
    return test_env::do_with_async(do_test_link_with_rewritten_component_size);
}

// Tests for reading a large partition for which the index contains a
// "promoted index", i.e., a sample of the column names inside the partition,
// with which we can avoid reading the entire partition when we look only
// for a specific subset of columns. The test sstable for the read test was
// generated in Cassandra.

static schema_ptr large_partition_schema() {
    static thread_local auto s = [] {
        schema_builder builder(this_smp_shard_count(), "try1", "data", generate_legacy_id("try1", "data"));
        builder.with_column("t1", utf8_type, column_kind::partition_key);
        builder.with_column("t2", utf8_type, column_kind::clustering_key);
        builder.with_column("t3", utf8_type);
        return builder.build(schema_builder::compact_storage::no);
    }();
    return s;
}

// Must run in a thread.
static shared_sstable load_large_partition_sst(test_env& env, const resource_sstable_variant& variant) {
    return load_resource_sstable(env, large_partition_schema(), "large_partition", 3, variant);
}

// This is a rudimentary test that reads an sstable exported from Cassandra
// which contains a promoted index. It just checks that the promoted index
// is read from disk, as an unparsed array, and doesn't actually use it to
// search for anything.
SEASTAR_TEST_CASE(promoted_index_read) {
  return for_each_resource_sstable_variant([] (const resource_sstable_variant& variant) {
    if (!has_summary_and_index(variant.version)) {
        // This test is so basic that updating it to support `ms` sstables is not worth the effort.
        return make_ready_future<>();
    }
    return test_env::do_with_async([variant] (test_env& env) {
        auto sstp = load_large_partition_sst(env, variant);
        std::vector<sstables::test::index_entry> vec = sstables::test(sstp).read_indexes(env.make_reader_permit()).get();
        BOOST_REQUIRE(vec.size() == 1);
        BOOST_REQUIRE(vec[0].promoted_index_size > 0);
    });
  });
}

// Use an empty string for ck1, ck2, or both, for unbounded ranges.
static query::partition_slice make_partition_slice(const schema& s, sstring ck1, sstring ck2) {
    std::optional<query::clustering_range::bound> b1;
    if (!ck1.empty()) {
        b1.emplace(clustering_key_prefix::from_single_value(
                s, utf8_type->decompose(ck1)));
    }
    std::optional<query::clustering_range::bound> b2;
    if (!ck2.empty()) {
        b2.emplace(clustering_key_prefix::from_single_value(
                s, utf8_type->decompose(ck2)));
    }
    return partition_slice_builder(s).
            with_range(query::clustering_range(b1, b2)).build();
}

// Count the number of CQL rows in one partition between clustering key
// prefix ck1 to ck2.
static future<int> count_rows(test_env& env, sstable_ptr sstp, schema_ptr s, sstring key, sstring ck1, sstring ck2) {
    return seastar::async([&env, sstp, s, key, ck1, ck2] () mutable {
        auto ps = make_partition_slice(*s, ck1, ck2);
        auto pr = dht::partition_range::make_singular(make_dkey(s, key.c_str()));
        auto rd = sstp->make_reader(s, env.make_reader_permit(), pr, ps);
        auto close_rd = deferred_close(rd);
        auto mfopt = rd().get();
        if (!mfopt) {
            return 0;
        }
        int nrows = 0;
        mfopt = rd().get();
        while (mfopt) {
            if (mfopt->is_clustering_row()) {
                nrows++;
            }
            mfopt = rd().get();
        }
        return nrows;
    });
}

// Count the number of CQL rows in one partition
static future<int> count_rows(test_env& env, sstable_ptr sstp, schema_ptr s, sstring key) {
    return seastar::async([&env, sstp, s, key] () mutable {
        auto pr = dht::partition_range::make_singular(make_dkey(s, key.c_str()));
        auto rd = sstp->make_reader(s, env.make_reader_permit(), pr, s->full_slice());
        auto close_rd = deferred_close(rd);
        auto mfopt = rd().get();
        if (!mfopt) {
            return 0;
        }
        int nrows = 0;
        mfopt = rd().get();
        while (mfopt) {
            if (mfopt->is_clustering_row()) {
                nrows++;
            }
            mfopt = rd().get();
        }
        return nrows;
    });
}

// Count the number of CQL rows between clustering key prefix ck1 to ck2
// in all partitions in the sstable (using sstable::read_range_rows).
static future<int> count_rows(test_env& env, sstable_ptr sstp, schema_ptr s, sstring ck1, sstring ck2) {
    return seastar::async([&env, sstp, s, ck1, ck2] () mutable {
        auto ps = make_partition_slice(*s, ck1, ck2);
        auto reader = sstp->make_reader(s, env.make_reader_permit(), query::full_partition_range, ps);
        auto close_reader = deferred_close(reader);
        int nrows = 0;
        auto mfopt = reader().get();
        while (mfopt) {
            mfopt = reader().get();
            BOOST_REQUIRE(mfopt);
            while (!mfopt->is_end_of_partition()) {
                if (mfopt->is_clustering_row()) {
                    nrows++;
                }
                mfopt = reader().get();
            }
            mfopt = reader().get();
        }
        return nrows;
    });
}

// This test reads, using sstable::read_row(), a slice (a range of clustering
// rows) from one large partition in an sstable written in Cassandra.
// This large partition includes 13520 clustering rows, and spans about
// 700 KB on disk. When we ask to read only a part of it, the promoted index
// (included in this sstable) may be used to allow reading only a part of the
// partition from disk. This test doesn't directly verify that the promoted
// index is actually used - and can work even without a promoted index
// support - but can be used to check that adding promoted index read supports
// did not break anything.
// To verify that the promoted index was actually used to reduce the size
// of read from disk, add printouts to the row reading code.
SEASTAR_TEST_CASE(sub_partition_read) {
  schema_ptr s = large_partition_schema();
  return for_each_resource_sstable_variant([s] (const resource_sstable_variant& variant) {
    return test_env::do_with_async([s, variant] (test_env& env) {
        auto sstp = load_large_partition_sst(env, variant);
        {
            auto nrows = count_rows(env, sstp, s, "v1", "18wX", "18xB").get();
            // there should be 5 rows (out of 13520 = 20*26*26) in this range:
            // 18wX, 18wY, 18wZ, 18xA, 18xB.
            BOOST_REQUIRE(nrows == 5);
        }
        {
            auto nrows = count_rows(env, sstp, s, "v1", "13aB", "15aA").get();
            // There should be 26*26*2 rows in this range. It spans two
            // promoted-index blocks, so we get to test that case.
            BOOST_REQUIRE(nrows == 2*26*26);
        }
        {
            auto nrows = count_rows(env, sstp, s, "v1", "10aB", "19aA").get();
            // There should be 26*26*9 rows in this range. It spans many
            // promoted-index blocks.
            BOOST_REQUIRE(nrows == 9*26*26);
        }
        {
            auto nrows = count_rows(env, sstp, s, "v1", "0", "z").get();
            // All rows, 20*26*26 of them, are in this range. It spans all
            // the promoted-index blocks, but the range is still bounded
            // on both sides
            BOOST_REQUIRE(nrows == 20*26*26);
        }
        {
            // range that is outside (after) the actual range of the data.
            // No rows should match.
            auto nrows = count_rows(env, sstp, s, "v1", "y", "z").get();
            BOOST_REQUIRE(nrows == 0);
        }
        {
            // range that is outside (before) the actual range of the data.
            // No rows should match.
            auto nrows = count_rows(env, sstp, s, "v1", "_a", "_b").get();
            BOOST_REQUIRE(nrows == 0);
        }
        {
            // half-infinite range
            auto nrows = count_rows(env, sstp, s, "v1", "", "10aA").get();
            BOOST_REQUIRE(nrows == (1*26*26 + 1));
        }
        {
            // half-infinite range
            auto nrows = count_rows(env, sstp, s, "v1", "10aA", "").get();
            BOOST_REQUIRE(nrows == 19*26*26);
        }
        {
            // count all rows, but giving an explicit all-encompasing filter
            auto nrows = count_rows(env, sstp, s, "v1", "", "").get();
            BOOST_REQUIRE(nrows == 20*26*26);
        }
        {
            // count all rows, without a filter
            auto nrows = count_rows(env, sstp, s, "v1").get();
            BOOST_REQUIRE(nrows == 20*26*26);
        }
    });
  });
}

// Same as previous test, just using read_range_rows instead of read_row
// to read parts of potentially more than one partition (in this particular
// sstable, there is actually just one partition).
SEASTAR_TEST_CASE(sub_partitions_read) {
  schema_ptr s = large_partition_schema();
  return for_each_resource_sstable_variant([s] (const resource_sstable_variant& variant) {
   return test_env::do_with_async([s, variant] (test_env& env) {
        auto sstp = load_large_partition_sst(env, variant);
        auto nrows = count_rows(env, sstp, s, "18wX", "18xB").get();
        BOOST_REQUIRE(nrows == 5);
   });
  });
}

// A uniform read interface over the two compressed-stream implementations that
// test_skipping_in_compressed_stream exercises. Logically-indexed sstables (`me`
// and earlier) are read through make_compressed_file_m_format_input_stream, which
// yields a plain input_stream<char>. Physically-indexed sstables (`mu`) are read
// through decompressing_cursor, which is driven by physical positions
// and speaks the continuous_data_consumer_input_stream interface (consume /
// skip) instead. This adapter lets the test drive either with the same
// read_exactly / read / skip operations.
namespace {
class compressed_reader {
    std::variant<input_stream<char>, std::unique_ptr<data_consumer::continuous_data_consumer_input_stream>> _stream;

    data_consumer::continuous_data_consumer_input_stream& cds() {
        return *std::get<std::unique_ptr<data_consumer::continuous_data_consumer_input_stream>>(_stream);
    }

    future<temporary_buffer<char>> read_via_consume() {
        // Takes a single buffer (an empty one at end of file), and stops.
        temporary_buffer<char> out;
        co_await cds().consume(std::nullopt, [&] (temporary_buffer<char> data) -> consumption_result<char> {
            out = std::move(data);
            return stop_consuming<char>{temporary_buffer<char>()};
        });
        co_return out;
    }

    future<temporary_buffer<char>> read_exactly_via_consume(size_t n) {
        temporary_buffer<char> out(n);
        size_t filled = 0;
        if (n != 0) {
            co_await cds().consume(std::nullopt, [&] (temporary_buffer<char> data) -> consumption_result<char> {
                const size_t take = std::min(data.size(), n - filled);
                std::copy_n(data.get(), take, out.get_write() + filled);
                filled += take;
                if (filled == n) {
                    // Hand back what we didn't take, so the next read gets it.
                    return stop_consuming<char>{data.share(take, data.size() - take)};
                }
                return continue_consuming{};
            });
        }
        out.trim(filled);
        co_return out;
    }

public:
    explicit compressed_reader(input_stream<char> s) : _stream(std::move(s)) {}
    explicit compressed_reader(std::unique_ptr<data_consumer::continuous_data_consumer_input_stream> s) : _stream(std::move(s)) {}

    future<temporary_buffer<char>> read_exactly(size_t n) {
        if (auto* is = std::get_if<input_stream<char>>(&_stream)) {
            return is->read_exactly(n);
        }
        return read_exactly_via_consume(n);
    }

    future<temporary_buffer<char>> read() {
        if (auto* is = std::get_if<input_stream<char>>(&_stream)) {
            return is->read();
        }
        return read_via_consume();
    }

    future<> skip(uint64_t n) {
        if (auto* is = std::get_if<input_stream<char>>(&_stream)) {
            return is->skip(n);
        }
        return cds().skip(n);
    }
};
} // anonymous namespace

SEASTAR_TEST_CASE(test_skipping_in_compressed_stream) {
    return seastar::async([] {
        tests::reader_concurrency_semaphore_wrapper semaphore;

      for (const auto version : {sstables::sstable_version_types::me, sstables::sstable_version_types::mu}) {
        tmpdir tmp;
        auto file_path = (tmp.path() / "test").string();
        file f = open_file_dma(file_path, open_flags::create | open_flags::wo).get();

        file_input_stream_options opts;
        opts.read_ahead = 0;

        compression_parameters cp({
            { compression_parameters::SSTABLE_COMPRESSION, "LZ4Compressor" },
            { compression_parameters::CHUNK_LENGTH_KB, std::to_string(opts.buffer_size/1024) },
        });

        sstables::compression c;
        // this initializes "c"
        auto os = make_file_output_stream(f, file_output_stream_options()).get();
        auto out = make_compressed_file_m_format_output_stream(std::move(os), &c, version, cp, 0.0, make_lz4_sstable_compressor_for_tests(), 0);

        // Make sure that amount of written data is a multiple of chunk_len so that we hit #2143.
        temporary_buffer<char> buf1(c.uncompressed_chunk_length());
        strcpy(buf1.get_write(), "buf1");
        temporary_buffer<char> buf2(c.uncompressed_chunk_length());
        strcpy(buf2.get_write(), "buf2");

        size_t uncompressed_size = 0;
        out.write(buf1.get(), buf1.size()).get();
        uncompressed_size += buf1.size();
        out.write(buf2.get(), buf2.size()).get();
        uncompressed_size += buf2.size();
        out.close().get();

        auto compressed_size = seastar::file_size(file_path).get();
        c.update(compressed_size);

        auto make_is = [&] () -> compressed_reader {
            if (index_holds_physical_positions(version)) {
                // Physically-indexed (`mu`): navigate by chunk coordinates through
                // decompressing_cursor, opening a fresh data source over
                // the whole compressed file each time.
                auto opener = [file_path, compressed_size] () -> future<data_source> {
                    auto rf = co_await open_file_dma(file_path, open_flags::ro);
                    file_input_stream_options options;
                    options.read_ahead = 0;
                    co_return make_file_data_source(std::move(rf), 0, compressed_size, std::move(options));
                };
                return compressed_reader(make_decompressing_cursor(
                        sstables::decompressing_cursor_source_opener(std::move(opener)),
                        sstables::disk_read_range(sstables::sstable_position::from_physical(0, 0, 0),
                                sstables::sstable_position::from_physical(compressed_size, 0, 0)),
                        c.get_compressor(), sstables::framed_chunk_codec(version, c.uncompressed_chunk_length()), compressed_size, semaphore.make_permit(), std::nullopt));
            }
            f = open_file_dma(file_path, open_flags::ro).get();
            auto stream_creator = [f](uint64_t pos, uint64_t len, file_input_stream_options options)->future<input_stream<char>> {
                co_return input_stream<char>(make_file_data_source(std::move(f), pos, len, std::move(options)));
            };
            return compressed_reader(make_compressed_file_m_format_input_stream(stream_creator, &c, version,
                    sstables::disk_read_range(sstables::sstable_position::from_logical(0),
                                              sstables::sstable_position::from_logical(uncompressed_size)),
                    opts, semaphore.make_permit(), std::nullopt));
        };

        auto expect = [] (compressed_reader& in, const temporary_buffer<char>& buf) {
            auto b = in.read_exactly(buf.size()).get();
            BOOST_REQUIRE(b == buf);
        };

        auto expect_eof = [] (compressed_reader& in) {
            auto b = in.read().get();
            BOOST_REQUIRE(b.empty());
        };

      {
        auto in = make_is();
        expect(in, buf1);
        expect(in, buf2);
        expect_eof(in);
      }

      {
        auto in = make_is();
        in.skip(0).get();
        expect(in, buf1);
        expect(in, buf2);
        expect_eof(in);
      }

      {
        auto in = make_is();
        expect(in, buf1);
        in.skip(0).get();
        expect(in, buf2);
        expect_eof(in);
      }

      {
        auto in = make_is();
        expect(in, buf1);
        in.skip(opts.buffer_size).get();
        expect_eof(in);
      }

      {
        auto in = make_is();
        in.skip(opts.buffer_size * 2).get();
        expect_eof(in);
      }

      {
        auto in = make_is();
        in.skip(opts.buffer_size).get();
        in.skip(opts.buffer_size).get();
        expect_eof(in);
      }
      }
    });
}

namespace {

// tests::random::get_bytes() yields 0..127 only, which zstd compresses by more than 10%.
bytes incompressible_bytes(size_t n) {
    bytes b(bytes::initialized_later(), n);
    std::ranges::generate(b, [] { return bytes::value_type(tests::random::get_int<uint8_t>()); });
    return b;
}

struct raw_chunks_file {
    tmpdir tmp;
    sstables::compression c;
    uint64_t uncompressed_size = 0;
    bytes input;
    sstring path;
    sstables::sstable_version_types version = sstables::sstable_version_types::mu;
    std::optional<std::vector<uint64_t>> lens;
};

// The stored length of every chunk, excluding frames and checksum. `mu` only has a sample
// of the offsets in CompressionInfo.db, so walk the headers.
std::vector<uint64_t> read_stored_chunk_lens(const sstables::compression& c, sstables::sstable_version_types version, const sstring& path) {
    std::vector<uint64_t> lens;
    const auto codec = sstables::framed_chunk_codec(version, c.uncompressed_chunk_length());
    auto f = open_file_dma(path, open_flags::ro).get();
    auto in = make_file_input_stream(f);
    auto data = seastar::util::read_entire_stream_contiguous(in).get();
    in.close().get();
    for (size_t pos = 0; pos < data.size();) {
        auto len = codec.decode_header(std::string_view(data).substr(pos)).compressed_len;
        lens.push_back(len);
        pos += codec.extent(len);
    }
    return lens;
}

// The dictionary compressors need a sharded factory; a random dictionary leaves random data incompressible.
struct raw_chunks_factory {
    sharded<default_sstable_compressor_factory> factory;
    table_id table = table_id::create_random_id();
    raw_chunks_factory() {
        factory.start().get();
        auto dict = incompressible_bytes(4096);
        factory.local().set_recommended_dict(table, std::as_bytes(std::span(dict))).get();
    }
    ~raw_chunks_factory() {
        factory.stop().get();
    }
};

// Writes chunks through the compressing sink, then a random tail of `tail_len` bytes.
void write_raw_chunks_file(raw_chunks_factory& rcf, raw_chunks_file& rf, compression_parameters::algorithm algo, double ratio, unsigned chunk_kb,
        const std::vector<bytes>& chunks, size_t tail_len, sstables::raw_chunk_heuristic heuristic = {}) {
    rf.path = (rf.tmp.path() / "test").string();
    auto f = open_file_dma(rf.path, open_flags::create | open_flags::wo).get();
    compression_parameters cp({
        { compression_parameters::SSTABLE_COMPRESSION, sstring(compression_parameters::algorithm_to_name(algo)) },
        { compression_parameters::CHUNK_LENGTH_KB, std::to_string(chunk_kb) },
    });
    auto& factory = rcf.factory.local();
    auto compressor = factory.make_compressor_for_writing_for_tests(cp, rcf.table).get();
    auto os = make_file_output_stream(f, file_output_stream_options()).get();
    auto out = make_compressed_file_m_format_output_stream(std::move(os), &rf.c, rf.version, cp, ratio, std::move(compressor), 0, {}, heuristic);
    for (const auto& b : chunks) {
        BOOST_REQUIRE_EQUAL(b.size(), rf.c.uncompressed_chunk_length());
        out.write(reinterpret_cast<const char*>(b.data()), b.size()).get();
        rf.uncompressed_size += b.size();
        rf.input += b;
    }
    if (tail_len) {
        auto b = incompressible_bytes(tail_len);
        out.write(reinterpret_cast<const char*>(b.data()), b.size()).get();
        rf.uncompressed_size += b.size();
        rf.input += b;
    }
    out.close().get();
    rf.c.update(seastar::file_size(rf.path).get());
    auto stored_opts = rf.c.options;
    auto reader = factory.make_compressor_for_reading(rf.c).get();
    rf.c.set_compressor(std::move(reader));
    rf.c.options = std::move(stored_opts);
}

uint64_t stored_chunk_len(raw_chunks_file& rf, size_t i) {
    if (!rf.lens) {
        rf.lens = read_stored_chunk_lens(rf.c, rf.version, rf.path);
    }
    return rf.lens->at(i);
}

uint64_t last_chunk_len(uint64_t uncompressed_size, uint64_t ucl) {
    return uncompressed_size ? (uncompressed_size - 1) % ucl + 1 : 0;
}

// A raw chunk stores exactly its uncompressed length.
bool is_raw(raw_chunks_file& rf, size_t i) {
    const auto ucl = rf.c.uncompressed_chunk_length();
    const bool last = i + 1 == (rf.uncompressed_size + ucl - 1) / ucl;
    return stored_chunk_len(rf, i) == (last ? last_chunk_len(rf.uncompressed_size, ucl) : ucl);
}

// `raw` tells the reader to recognize raw chunks, as the RawChunks bit of Scylla.db does.
bytes read_raw_chunks_file(raw_chunks_file& rf, reader_permit permit, bool raw, uint64_t pos = 0) {
    auto codec = sstables::framed_chunk_codec(rf.version, rf.c.uncompressed_chunk_length());
    const auto size = seastar::file_size(rf.path).get();
    const auto ucl = rf.c.uncompressed_chunk_length();
    // Start inside the chunk holding `pos`, as the reader does with a position from the index.
    uint64_t chunk_pos = 0;
    for (size_t i = 0; i < pos / ucl; ++i) {
        chunk_pos += codec.extent(stored_chunk_len(rf, i));
    }
    if (raw) {
        codec = codec.with_raw_chunks(last_chunk_len(rf.uncompressed_size, ucl));
    }
    // The source must start where make_decompressing_cursor() expects: aligned down to its 512-byte disk block.
    const uint64_t source_start = align_down<uint64_t>(chunk_pos, 512);
    auto opener = [path = rf.path, size, source_start] () -> future<data_source> {
        auto f = co_await open_file_dma(path, open_flags::ro);
        file_input_stream_options options;
        options.read_ahead = 0;
        co_return make_file_data_source(std::move(f), source_start, size - source_start, std::move(options));
    };
    compressed_reader in(sstables::make_decompressing_cursor(sstables::decompressing_cursor_source_opener(std::move(opener)),
            sstables::disk_read_range(sstables::sstable_position::from_physical(chunk_pos, 0, pos % ucl),
                    sstables::sstable_position::from_physical(size, 0, 0)),
            rf.c.get_compressor(), codec, size, std::move(permit), std::nullopt));
    bytes ret;
    while (auto b = in.read().get()) {
        ret += bytes(reinterpret_cast<const int8_t*>(b.get()), b.size());
    }
    return ret;
}

bytes read_raw_chunks_file(raw_chunks_file& rf, reader_permit permit, uint64_t pos = 0) {
    return read_raw_chunks_file(rf, std::move(permit), rf.c.raw_chunks(), pos);
}

// Incompressible chunks are random, the others are zeros.
std::vector<bytes> make_chunks(const std::vector<bool>& incompressible, unsigned chunk_kb) {
    return incompressible | std::views::transform([chunk_kb] (bool inc) {
        return inc ? incompressible_bytes(chunk_kb * 1024) : bytes(chunk_kb * 1024, int8_t(0));
    }) | std::ranges::to<std::vector>();
}

uint64_t count_raw_chunks(const sstables::compression& c, sstables::sstable_version_types version, const sstring& path) {
    const auto lens = read_stored_chunk_lens(c, version, path);
    const auto ucl = c.uncompressed_chunk_length();
    const auto last = last_chunk_len(c.uncompressed_file_length(), ucl);
    uint64_t n = 0;
    for (size_t i = 0; i < lens.size(); ++i) {
        n += lens[i] == (i + 1 == lens.size() ? last : ucl);
    }
    return n;
}

bool has_raw_chunks_bit(const shared_sstable& sst) {
    const auto* f = sstables::test(sst)._scylla_metadata()->get_incompatible_features();
    return f && f->has(sstables::sstable_incompatible_feature::RawChunks);
}

}

// Every incompressible chunk is stored raw, compressible ones aren't, and the data reads back intact.
SEASTAR_THREAD_TEST_CASE(test_raw_chunks_roundtrip) {
    tests::reader_concurrency_semaphore_wrapper semaphore;
    raw_chunks_factory rcf;
    using algo = compression_parameters::algorithm;
    const std::vector<bool> pattern{true, false, true, false, false, true};
    for (auto a : {algo::lz4, algo::lz4_with_dicts, algo::zstd, algo::zstd_with_dicts, algo::snappy, algo::deflate}) {
        for (unsigned chunk_kb : {4, 16, 64, 128}) {
            const size_t chunk = chunk_kb * 1024;
            // A random short last chunk is raw too, stored at its own length.
            for (size_t tail : {size_t(0), size_t(1), chunk - 100}) {
                testlog.info("algo={} chunk_kb={} tail={}", compression_parameters::algorithm_to_name(a), chunk_kb, tail);
                raw_chunks_file rf;
                write_raw_chunks_file(rcf, rf, a, 1.1, chunk_kb, make_chunks(pattern, chunk_kb), tail);
                BOOST_REQUIRE(rf.c.raw_chunks());
                for (size_t i = 0; i < pattern.size(); ++i) {
                    BOOST_REQUIRE_MESSAGE(is_raw(rf, i) == pattern[i], fmt::format("algo={} chunk_kb={} tail={} chunk={} stored={}",
                            compression_parameters::algorithm_to_name(a), chunk_kb, tail, i, stored_chunk_len(rf, i)));
                }
                if (tail) {
                    BOOST_REQUIRE_EQUAL(stored_chunk_len(rf, pattern.size()), tail);
                }
                auto data = read_raw_chunks_file(rf, semaphore.make_permit());
                BOOST_REQUIRE(data == rf.input);
                // Data read from `pos` onward must equal the tail of a full read.
                const uint64_t pos = chunk / 2;
                BOOST_REQUIRE(read_raw_chunks_file(rf, semaphore.make_permit(), pos) == bytes_view(data).substr(pos));
            }
        }
    }
}

// A chunk is stored raw unless it compresses to at most 1/ratio of its size.
SEASTAR_THREAD_TEST_CASE(test_raw_chunks_ratio) {
    tests::reader_concurrency_semaphore_wrapper semaphore;
    raw_chunks_factory rcf;
    // Half random, half zeros: LZ4 halves it, roughly.
    auto chunks = make_chunks({false}, 4);
    std::copy_n(incompressible_bytes(2048).begin(), 2048, chunks[0].begin());
    for (double ratio : {1.0, 1.5, 3.0}) {
        raw_chunks_file rf;
        write_raw_chunks_file(rcf, rf, compression_parameters::algorithm::lz4, ratio, 4, chunks, 0);
        BOOST_REQUIRE_EQUAL(is_raw(rf, 0), ratio == 3.0);
        BOOST_REQUIRE(read_raw_chunks_file(rf, semaphore.make_permit()) == rf.input);
    }
}

// Without the option, output is unchanged: nothing is stored raw, even what compression grows.
SEASTAR_THREAD_TEST_CASE(test_raw_chunks_off_by_default) {
    tests::reader_concurrency_semaphore_wrapper semaphore;
    raw_chunks_factory rcf;
    raw_chunks_file rf;
    // A flag left from an earlier write must not apply.
    rf.c.set_raw_chunks(true);
    write_raw_chunks_file(rcf, rf, compression_parameters::algorithm::lz4, 0, 4, make_chunks({true, true, true, true}, 4), 0);
    BOOST_REQUIRE(!rf.c.raw_chunks());
    for (size_t i = 0; i < 4; ++i) {
        BOOST_REQUIRE_GT(stored_chunk_len(rf, i), 4096);
    }
    BOOST_REQUIRE(read_raw_chunks_file(rf, semaphore.make_permit()) == rf.input);
}

// After a raw streak the sink stops trying, but probes every probe_interval chunks.
SEASTAR_THREAD_TEST_CASE(test_raw_chunks_skip_heuristic) {
    tests::reader_concurrency_semaphore_wrapper semaphore;
    raw_chunks_factory rcf;
    const sstables::raw_chunk_heuristic h{.skip_after = 2, .probe_interval = 4};
    // 2 raw chunks start the streak; chunks 2..4 are skipped (stored raw although compressible), chunk 5 is probed.
    std::vector<bool> pattern{true, true, false, false, false, false, false};
    {
        raw_chunks_file rf;
        write_raw_chunks_file(rcf, rf, compression_parameters::algorithm::lz4, 1.1, 4, make_chunks(pattern, 4), 0, h);
        for (size_t i = 0; i < pattern.size(); ++i) {
            BOOST_REQUIRE_EQUAL(is_raw(rf, i), i < 5);
        }
        BOOST_REQUIRE(read_raw_chunks_file(rf, semaphore.make_permit()) == rf.input);
    }
    {
        // A failed probe keeps the streak: in a long incompressible run only every probe_interval-th chunk is compressed.
        std::vector<bool> long_run(12, true);
        long_run.push_back(false);
        long_run.push_back(false);
        raw_chunks_file rf;
        write_raw_chunks_file(rcf, rf, compression_parameters::algorithm::lz4, 1.1, 4, make_chunks(long_run, 4), 0, h);
        // Probes are chunks 5, 9 and 13; chunk 12 is skipped although compressible.
        for (size_t i = 0; i < long_run.size(); ++i) {
            BOOST_REQUIRE_EQUAL(is_raw(rf, i), i < 13);
        }
    }
    {
        // A short last chunk skipped mid-streak is stored raw at its own length.
        raw_chunks_file rf;
        write_raw_chunks_file(rcf, rf, compression_parameters::algorithm::lz4, 1.1, 4, make_chunks({true, true, true}, 4), 1, h);
        BOOST_REQUIRE_EQUAL(stored_chunk_len(rf, 3), 1);
        BOOST_REQUIRE(read_raw_chunks_file(rf, semaphore.make_permit()) == rf.input);
    }
    {
        // Every probe compresses, so after min_probes probes skipping stops.
        std::vector<bool> mixed;
        for (int cycle = 0; cycle < 3; ++cycle) {
            mixed.insert(mixed.end(), {true, true, false, false, false, false, false});
        }
        raw_chunks_file rf;
        write_raw_chunks_file(rcf, rf, compression_parameters::algorithm::lz4, 1.1, 4, make_chunks(mixed, 4), 0,
                {.skip_after = 2, .probe_interval = 4, .min_probes = 2});
        for (size_t i = 0; i < mixed.size(); ++i) {
            BOOST_REQUIRE_EQUAL(is_raw(rf, i), i % 7 < (i < 14 ? 5 : 2));
        }
        BOOST_REQUIRE(read_raw_chunks_file(rf, semaphore.make_permit()) == rf.input);
    }
    {
        // Probes 5 (miss) and 9 (hit) stop skipping, which stays off: chunk 24 after a long run is compressed.
        std::vector<bool> runs(6, true);
        runs.insert(runs.end(), 6, false);
        runs.insert(runs.end(), 12, true);
        runs.insert(runs.end(), 2, false);
        raw_chunks_file rf;
        write_raw_chunks_file(rcf, rf, compression_parameters::algorithm::lz4, 1.1, 4, make_chunks(runs, 4), 0,
                {.skip_after = 2, .probe_interval = 4, .min_probes = 2});
        for (size_t i = 0; i < runs.size(); ++i) {
            BOOST_REQUIRE_EQUAL(is_raw(rf, i), i < 9 || (i >= 12 && i < 24));
        }
        BOOST_REQUIRE(read_raw_chunks_file(rf, semaphore.make_permit()) == rf.input);
    }
}

// A chunk with an impossible length is rejected rather than misread.
SEASTAR_THREAD_TEST_CASE(test_raw_chunks_strict_reader) {
    tests::reader_concurrency_semaphore_wrapper semaphore;
    sstables::scoped_no_abort_on_malformed_sstable_error no_abort;
    raw_chunks_factory rcf;
    {
        // Last chunk: the stored chunks pretend to belong to a file whose last chunk is short.
        raw_chunks_file rf;
        write_raw_chunks_file(rcf, rf, compression_parameters::algorithm::lz4, 1.1, 4, make_chunks({true, true}, 4), 0);
        rf.c.set_uncompressed_file_length(rf.uncompressed_size - 1);
        rf.uncompressed_size -= 1;
        BOOST_REQUIRE_EXCEPTION(read_raw_chunks_file(rf, semaphore.make_permit()), malformed_sstable_exception,
                exception_predicate::message_contains("more than its uncompressed length"));
    }
    {
        // Compression grew these chunks; with raw chunks, a writer never stores that.
        raw_chunks_file rf;
        write_raw_chunks_file(rcf, rf, compression_parameters::algorithm::lz4, 0, 4, make_chunks({true, true}, 4), 0);
        BOOST_REQUIRE(read_raw_chunks_file(rf, semaphore.make_permit(), false) == rf.input);
        BOOST_REQUIRE_EXCEPTION(read_raw_chunks_file(rf, semaphore.make_permit(), true), malformed_sstable_exception,
                exception_predicate::message_contains("more than its uncompressed length"));
    }
    {
        // A raw chunk is still checksummed: one flipped byte is caught, not returned.
        raw_chunks_file rf;
        write_raw_chunks_file(rcf, rf, compression_parameters::algorithm::lz4, 1.1, 4, make_chunks({true, true}, 4), 0);
        BOOST_REQUIRE(is_raw(rf, 0));
        auto f = open_file_dma(rf.path, open_flags::rw).get();
        auto buf = temporary_buffer<char>::aligned(f.memory_dma_alignment(), f.disk_write_dma_alignment());
        BOOST_REQUIRE_EQUAL(f.dma_read(0, buf.get_write(), buf.size()).get(), buf.size());
        buf.get_write()[100] ^= 1;
        f.dma_write(0, buf.get(), buf.size()).get();
        f.close().get();
        BOOST_REQUIRE_EXCEPTION(read_raw_chunks_file(rf, semaphore.make_permit()), malformed_sstable_exception,
                exception_predicate::message_contains("failed checksum"));
    }
}

// min_compress_ratio follows Cassandra: 0 (off) or at least 1.0, and only with a compressor.
SEASTAR_THREAD_TEST_CASE(test_min_compress_ratio_option) {
    using cp = compression_parameters;
    const auto dicts = cp::dicts_feature_enabled::yes;
    const auto ratio_on = cp::min_compress_ratio_feature_enabled::yes;
    auto make = [] (sstring v, sstring algo = "LZ4Compressor") {
        return cp({{cp::SSTABLE_COMPRESSION, algo}, {cp::MIN_COMPRESS_RATIO, v}});
    };
    for (sstring v : {"0", "1", "1.1", "8"}) {
        auto p = make(v);
        p.validate(dicts, ratio_on);
        BOOST_REQUIRE_EQUAL(p.min_compress_ratio(), std::stod(v));
        // The option survives the schema's round trip through its options map.
        BOOST_REQUIRE(cp(p.get_options()) == p);
    }
    for (sstring v : {"0.5", "-1", "nan", "inf"}) {
        BOOST_REQUIRE_THROW(make(v).validate(dicts, ratio_on), exceptions::configuration_exception);
    }
    BOOST_REQUIRE_THROW(make("abc"), exceptions::syntax_exception);
    BOOST_REQUIRE_EXCEPTION(make("1.1", "").validate(dicts, ratio_on), exceptions::configuration_exception,
            exception_predicate::message_contains("requires compression"));
    BOOST_REQUIRE_EXCEPTION(make("1.1").validate(dicts, cp::min_compress_ratio_feature_enabled::no), exceptions::configuration_exception,
            exception_predicate::message_contains("all nodes are upgraded"));
    // 0 needs no cluster feature.
    make("0").validate(dicts, cp::min_compress_ratio_feature_enabled::no);
    // ...and stays out of the schema, which older nodes must still be able to load.
    BOOST_REQUIRE(!make("0").get_options().contains(cp::MIN_COMPRESS_RATIO));
    BOOST_REQUIRE_EQUAL(cp().min_compress_ratio(), 0);
}

// Full sstables with blob cells: `mu` stores raw chunks, marks them in Scylla.db and reads back; other formats ignore the option.
SEASTAR_TEST_CASE(test_raw_chunks_sstable) {
    return test_env::do_with_async([] (test_env& env) {
        for (auto version : writable_sstable_versions) {
            for (double ratio : {0.0, 1.1}) {
                testlog.info("version={} ratio={}", version, ratio);
                // Single-shard sharder: this shard must own all the fixed keys.
                auto s = schema_builder(1, "ks", "raw_chunks")
                        .with_column("pk", int32_type, column_kind::partition_key)
                        .with_column("ck", int32_type, column_kind::clustering_key)
                        .with_column("v", bytes_type)
                        .set_compressor_params(compression_parameters({
                            {compression_parameters::SSTABLE_COMPRESSION, "LZ4Compressor"},
                            {compression_parameters::MIN_COMPRESS_RATIO, std::to_string(ratio)}}))
                        .build();
                utils::chunked_vector<mutation> muts;
                for (int pk = 0; pk < 3; ++pk) {
                    mutation m(s, partition_key::from_single_value(*s, int32_type->decompose(pk)));
                    for (int ck = 0; ck < 4; ++ck) {
                        // Alternate a random 64 KiB blob and a compressible one.
                        auto v = ck % 2 ? incompressible_bytes(64 * 1024) : bytes(64 * 1024, int8_t(ck));
                        m.set_clustered_cell(clustering_key::from_single_value(*s, int32_type->decompose(ck)), "v", data_value(v), 1);
                    }
                    muts.push_back(std::move(m));
                }
                auto sst = make_sstable_containing(env.make_sstable(s, version), muts).get();
                const bool raw = ratio && supports_incompatible_features(version) && !has_parquet_data_file(version);
                if (supports_incompatible_features(version)) {
                    BOOST_REQUIRE_EQUAL(has_raw_chunks_bit(sst), raw);
                }
                if (raw) {
                    BOOST_REQUIRE_GT(count_raw_chunks(sstables::test(sst)._compression(), version, sst->get_filename().format()), 0);
                }
                BOOST_REQUIRE(sstables::validate_checksums_and_digests(sst, env.make_reader_permit()).get().status == validate_checksums_status::valid);
                // Reload from disk: raw chunks are recognized from Scylla.db alone.
                auto reloaded = env.reusable_sst(sst).get();
                if (supports_incompatible_features(version)) {
                    BOOST_REQUIRE_EQUAL(has_raw_chunks_bit(reloaded), raw);
                }
                for (const auto& x : {sst, reloaded}) {
                    // CompressionInfo.db doesn't carry the option.
                    BOOST_REQUIRE(!options_from_compression(x->get_compression()).contains(compression_parameters::MIN_COMPRESS_RATIO));
                }
                auto rd = assert_that(reloaded->as_mutation_source().make_mutation_reader(s, env.make_reader_permit()));
                std::vector<mutation> sorted(muts.begin(), muts.end());
                std::ranges::sort(sorted, mutation_decorated_key_less_comparator());
                for (const auto& m : sorted) {
                    rd.produces(m);
                }
                rd.produces_end_of_stream();
            }
        }
    });
}

// Test that sstables::key_view::tri_compare(const schema& s, partition_key_view other)
// should correctly compare empty keys. The fact we did this incorrectly was
// noticed while fixing #9375, and a separate issue on it is #10178.
BOOST_AUTO_TEST_CASE(test_empty_key_view_comparison) {
    auto s_ptr = schema_builder(1, "", "")
            .with_column("p", bytes_type, column_kind::partition_key)
            .build();
    const schema& s = *s_ptr;

    sstables::key empty_sstable_key = sstables::key::from_deeply_exploded(s, {data_value(bytes(""))});
    sstables::key_view empty_sstable_key_view = empty_sstable_key;
    partition_key empty_partition_key = partition_key::from_deeply_exploded(s, {data_value(bytes(""))});
    partition_key_view empty_partition_key_view = empty_partition_key;

    // Two empty keys should be equal (this check failed in #10178)
    BOOST_CHECK_EQUAL(std::strong_ordering::equal,
        empty_sstable_key_view.tri_compare(s, empty_partition_key_view));

    // For completeness, compare also an empty key to a non-empty key, and
    // two equal non-empty keys. An empty key is supposed to be less-than
    // a non-empty key.
    sstables::key hello_sstable_key = sstables::key::from_deeply_exploded(s, {data_value(bytes("hello"))});
    sstables::key_view hello_sstable_key_view = hello_sstable_key;
    partition_key hello_partition_key = partition_key::from_deeply_exploded(s, {data_value(bytes("hello"))});
    partition_key_view hello_partition_key_view = hello_partition_key;
    BOOST_CHECK_EQUAL(std::strong_ordering::less,
        empty_sstable_key_view.tri_compare(s, hello_partition_key_view));
    BOOST_CHECK_EQUAL(std::strong_ordering::greater,
        hello_sstable_key_view.tri_compare(s, empty_partition_key_view));
    BOOST_CHECK_EQUAL(std::strong_ordering::equal,
        hello_sstable_key_view.tri_compare(s, hello_partition_key_view));

    // The underlying cause of #10178 was that legacy_form() returned
    // a legacy_compound_view<> which, despite being empty, did not
    // have begin()==end(). So let's reproduce that directly:
    auto lf = empty_partition_key_view.legacy_form(s);
    BOOST_CHECK_EQUAL(0, lf.size());
    BOOST_CHECK(lf.begin() == lf.end());
}

static sstables::entry_descriptor make_entry_descriptor(sstables::generation_type gen, sstables::sstable_disk_version_types version, sstables::component_type component) {
    optimized_optional<sstables::sstable_id> sid;
    if (gen.is_uuid_based()) {
        sid = sstables::sstable_id(gen.as_uuid());
    }
    return entry_descriptor{
        gen,
        sid,
        version,
        component
    };
}

// Test that sstables::parse_path is able to parse the paths of sstables
BOOST_AUTO_TEST_CASE(test_parse_path_good) {
    struct sstable_case {
        std::string_view path;
        std::string_view ks;
        std::string_view cf;
        sstables::entry_descriptor desc;
    };
    const sstable_case sstables[] = {
        {
            "/scylla/system/truncated-38c19fd0fb863310a4b70d0cc66628aa/mc-2-big-Data.db",
            "system",
            "truncated",
            make_entry_descriptor(
                generation_type{2},
                sstable_disk_version_types::mc,
                component_type::Data
            )
        },
        {
            "/scylla/system/scylla_local-2972ec7ffb2038ddaac1d876f2e3fcbd/mc-3-big-Summary.db",
            "system",
            "scylla_local",
            make_entry_descriptor(
                generation_type{3},
                sstable_disk_version_types::mc,
                component_type::Summary
            )
        },
        {
            "/scylla/system_distributed/cdc_generation_timestamps-fdf455c4cfec3e009719d7a45436c89d/me-3g9p_0938_0ecz429c6f019i7yuf-big-Index.db",
            "system_distributed",
            "cdc_generation_timestamps",
            make_entry_descriptor(
                generation_type::from_string("3g9p_0938_0ecz429c6f019i7yuf"),
                sstable_disk_version_types::me,
                component_type::Index
            )
         },
         {
            "/system_schema/columns-24101c25a2ae3af787c1b40ee1aca33f/md-3g9r_04ux_4be4w2d7t8bg6u7nok-big-Statistics.db",
            "system_schema",
            "columns",
            make_entry_descriptor(
                generation_type::from_string("3g9r_04ux_4be4w2d7t8bg6u7nok"),
                sstable_disk_version_types::md,
                component_type::Statistics
            )
        },
        {
            "/system_schema/columns-24101c25a2ae3af787c1b40ee1aca33f/md-3g9r_04ux_4be4w2d7t8bg6u7nok-big-ReallyBigData.db",
            "system_schema",
            "columns",
            make_entry_descriptor(
                generation_type::from_string("3g9r_04ux_4be4w2d7t8bg6u7nok"),
                sstable_disk_version_types::md,
                component_type::Unknown
            )
        },
        {
            "/scylla/ks/cf-38c19fd0fb863310a4b70d0cc66628aa/mu-3g9r_04ux_4be4w2d7t8bg6u7nok-big-Data.parquet",
            "ks",
            "cf",
            make_entry_descriptor(
                generation_type::from_string("3g9r_04ux_4be4w2d7t8bg6u7nok"),
                sstable_disk_version_types::mu,
                component_type::Data
            )
        },
        {
            "/scylla/ks/cf-38c19fd0fb863310a4b70d0cc66628aa/mu-3g9r_04ux_4be4w2d7t8bg6u7nok-big-Data.db",
            "ks",
            "cf",
            make_entry_descriptor(
                generation_type::from_string("3g9r_04ux_4be4w2d7t8bg6u7nok"),
                sstable_disk_version_types::mu,
                component_type::Data
            )
        },
        {
            // Only `mu` can have a Parquet Data file.
            "/scylla/ks/cf-38c19fd0fb863310a4b70d0cc66628aa/mt-3g9r_04ux_4be4w2d7t8bg6u7nok-big-Data.parquet",
            "ks",
            "cf",
            make_entry_descriptor(
                generation_type::from_string("3g9r_04ux_4be4w2d7t8bg6u7nok"),
                sstable_disk_version_types::mt,
                component_type::Unknown
            )
        }
    };
    for (auto& [path, expected_ks, expected_cf, expected_desc] : sstables) {
        auto [desc, ks, cf] = parse_path(path).value();
        BOOST_CHECK_EQUAL(ks, expected_ks);
        BOOST_CHECK_EQUAL(cf, expected_cf);
        BOOST_CHECK_EQUAL(expected_desc.generation, desc.generation);
        BOOST_CHECK_EQUAL(expected_desc.version, desc.version);
        BOOST_CHECK_EQUAL(expected_desc.format(), desc.format());
        BOOST_CHECK_EQUAL(expected_desc.component, desc.component);
    }
}

// Test that sstables::parse_path throws at seeing malformed sstable names
BOOST_AUTO_TEST_CASE(test_parse_path_bad) {
    const std::string_view paths[] = {
        "",
        "/",
        "=",
        "hmm",
        "//-/-",
        "mc-2-big-Data.db",
        "truncated~38c19fd0fb863310a4b70d0cc66628aa/",
        "truncated-38c19fd0fb863310a4b70d0cc66628aa/mc-2-big-Data.db",
        "truncated~38c19fd0fb863310a4b70d0cc66628aa/mc-2-big-Data.db",
        "/scylla/system/truncated~38c19fd0fb863310a4b70d0cc66628aa/404.db",
        "/scylla/system/truncated~38c19fd0fb863310a4b70d0cc66628aa/mc/foo/bar.db",
        "/scylla/system/truncated~38c19fd0fb863310a4b70d0cc66628aa/mc/-------",
        "/scylla/system/truncated~38c19fd0fb863310a4b70d0cc66628aa/mc-2-big-Data.db",
        "/scylla/system/truncated-38c19fd0fb863310a4b70d0cc66628aa/zz-2-big-Data.db",
        "/scylla/system/truncated-38c19fd0fb863310a4b70d0cc66628aa/mc-x-big-Data.db",
        "/scylla/system/truncated-38c19fd0fb863310a4b70d0cc66628aa/mc-i~am~not~an~id-big-Data.db",
        "/scylla/system/truncated~38c19fd0fb863310a4b70d0cc66628aa/mc-2--Data.db",
        "/scylla/system/truncated~38c19fd0fb863310a4b70d0cc66628aa/mc-2-grand-Data.db",
        // `big` is the only format.
        "/scylla/system/truncated-38c19fd0fb863310a4b70d0cc66628aa/mu-3g9r_04ux_4be4w2d7t8bg6u7nok-parquet-Data.parquet",
        // `mu_parquet` is not a name of a version in a file name.
        "/scylla/system/truncated-38c19fd0fb863310a4b70d0cc66628aa/mu_parquet-3g9r_04ux_4be4w2d7t8bg6u7nok-big-Data.parquet",
    };
    for (auto path : paths) {
        BOOST_CHECK(!parse_path(path).has_value());
    }
}

BOOST_AUTO_TEST_CASE(test_resolve_version) {
    for (auto v : all_sstable_versions) {
        BOOST_CHECK_EQUAL(resolve_version(disk_version_of(v), parquet_data_file(has_parquet_data_file(v))), v);
    }
    BOOST_CHECK_EQUAL(disk_version_of(sstable_version_types::mu_parquet), sstable_disk_version_types::mu);
    BOOST_CHECK_THROW(resolve_version(sstable_disk_version_types::mt, parquet_data_file::yes), std::invalid_argument);

    BOOST_CHECK_EQUAL(version_and_format_from_strings("mu", "big"), sstable_disk_version_types::mu);
    BOOST_CHECK_THROW(version_and_format_from_strings("mu", "parquet"), std::out_of_range);
    BOOST_CHECK_THROW(version_and_format_from_strings("mu_parquet", "big"), std::out_of_range);

    // A stored name is that of the disk version. Logs and the options of the
    // tools tell the variant apart.
    BOOST_CHECK_EQUAL(fmt::to_string(disk_version_of(sstable_version_types::mu_parquet)), "mu");
    BOOST_CHECK_EQUAL(fmt::to_string(sstable_version_types::mu_parquet), "mu_parquet");
    BOOST_CHECK_EQUAL(fmt::to_string(sstable_version_types::mu), "mu");
    for (auto v : all_sstable_versions) {
        BOOST_CHECK_EQUAL(version_from_display_name(fmt::to_string(v)), v);
    }
}

// `mu_parquet` has the index and the metadata of `mu`, but a Parquet Data file.
BOOST_AUTO_TEST_CASE(test_mu_parquet_predicates) {
    constexpr auto mu_parquet = sstable_version_types::mu_parquet;
    constexpr auto mu = sstable_version_types::mu;
    BOOST_CHECK(has_parquet_data_file(mu_parquet));
    BOOST_CHECK(!has_parquet_data_file(mu));
    BOOST_CHECK(!has_mx_data_file(mu_parquet));
    BOOST_CHECK(!has_kl_data_file(mu_parquet));
    BOOST_CHECK(!has_compression_info_or_crc(mu_parquet));
    BOOST_CHECK(has_compression_info_or_crc(mu));
    BOOST_CHECK(!has_m_format_checksums(mu_parquet));
    BOOST_CHECK(!supports_compact_storage(mu_parquet));
    BOOST_CHECK(is_writable(mu_parquet));
    for (auto pred : {has_summary_and_index, has_mx_promoted_index, has_serialization_header, has_compaction_ancestors,
            has_correct_max_deletion_time, has_correct_min_max_column_names, has_originating_host_id, has_m_format_filter,
            uses_legacy_dk_order, index_keys_have_canonical_nans_and_varints, supports_incompatible_features,
            writes_columns_in_schema_order}) {
        BOOST_CHECK_EQUAL(pred(mu_parquet), pred(mu));
    }
    BOOST_CHECK_EQUAL(trie::bti_index_has_page_footers(mu_parquet), trie::bti_index_has_page_footers(mu));
    // The index of a Parquet Data file holds row ordinals, and the Data file
    // has no chunks to frame.
    BOOST_CHECK(!index_holds_physical_positions(mu_parquet));
    BOOST_CHECK(!chunk_has_length_framing(mu_parquet));
}

BOOST_AUTO_TEST_CASE(test_mu_parquet_file_names) {
    const auto gen = generation_type::from_string("3g9r_04ux_4be4w2d7t8bg6u7nok");
    const auto mu_parquet = sstable_version_types::mu_parquet;
    const auto mu = sstable_version_types::mu;
    BOOST_CHECK_EQUAL(sstable::component_basename("ks", "cf", mu_parquet, gen, component_type::Data), "mu-3g9r_04ux_4be4w2d7t8bg6u7nok-big-Data.parquet");
    BOOST_CHECK_EQUAL(sstable::component_basename("ks", "cf", mu, gen, component_type::Data), "mu-3g9r_04ux_4be4w2d7t8bg6u7nok-big-Data.db");

    const auto& mu_parquet_components = sstable_version_constants::get_component_map(mu_parquet);
    for (const auto& [type, name] : sstable_version_constants::get_component_map(mu)) {
        auto expect = type != component_type::CompressionInfo && type != component_type::CRC;
        BOOST_CHECK_EQUAL(mu_parquet_components.contains(type), expect);
        if (!expect) {
            continue;
        }
        BOOST_CHECK_EQUAL(mu_parquet_components.at(type), type == component_type::Data ? "Data.parquet" : name);
        auto path = sstable::filename("/scylla/ks/cf-38c19fd0fb863310a4b70d0cc66628aa", "ks", "cf", mu_parquet, gen, type);
        auto [desc, ks, cf] = parse_path(std::string(path)).value();
        BOOST_CHECK_EQUAL(desc.version, sstable_disk_version_types::mu);
        BOOST_CHECK_EQUAL(desc.format(), sstable_format_types::big);
        BOOST_CHECK_EQUAL(desc.generation, gen);
        BOOST_CHECK_EQUAL(desc.component, type);
    }
    BOOST_CHECK_EQUAL(mu_parquet_components.size() + 2, sstable_version_constants::get_component_map(mu).size());
}

// A `mu_parquet` sstable loads and reads back what was written. A compact
// storage table cannot load it, because the reader takes the column names
// from the serialization header, which a dense table does not follow.
SEASTAR_TEST_CASE(test_mu_parquet_load) {
    return test_env::do_with_async([] (test_env& env) {
        auto s = schema_builder(this_smp_shard_count(), "ks", "cf")
                .with_column("pk", int32_type, column_kind::partition_key)
                .with_column("ck", int32_type, column_kind::clustering_key)
                .with_column("v", int32_type)
                .build();
        auto mut = mutation(s, partition_key::from_single_value(*s, int32_type->decompose(1)));
        mut.set_clustered_cell(clustering_key::from_single_value(*s, int32_type->decompose(2)), "v", data_value(3), api::new_timestamp());

        auto sst = env.make_sstable(s, sstable_version_types::mu_parquet);
        BOOST_CHECK_EQUAL(sst->get_format(), sstable_format_types::big);
        BOOST_CHECK_EQUAL(sst->get_disk_version(), sstable_disk_version_types::mu);
        auto rd = make_mutation_reader_from_mutations(s, env.make_reader_permit(), mut);
        sst->write_components(std::move(rd), 1, s, env.manager().configure_writer("test"), encoding_stats{}).get();

        auto sst2 = env.make_sstable(s, sst->generation(), sstable_version_types::mu_parquet);
        sst2->load(s->get_sharder()).get();
        assert_that(sst2->make_reader(s, env.make_reader_permit(), query::full_partition_range, s->full_slice()))
                .produces(mut)
                .produces_end_of_stream();

        auto compact = schema_builder(s).with(schema_builder::compact_storage::yes).build();
        auto sst3 = env.make_sstable(compact, sst->generation(), sstable_version_types::mu_parquet);
        BOOST_REQUIRE_EXCEPTION(sst3->load(compact->get_sharder()).get(), std::runtime_error,
                exception_predicate::message_contains("compact storage table"));
    });
}

// Replaces the TOC of `sst` with what `modify` makes of it.
static void rewrite_toc(const shared_sstable& sst, std::function<sstring (sstring)> modify) {
    const auto toc_path = fmt::to_string(sst->toc_filename());
    auto toc = modify(util::read_entire_file_contiguous(toc_path).get());
    auto f = open_file_dma(toc_path, open_flags::wo | open_flags::truncate).get();
    auto out = make_file_output_stream(std::move(f)).get();
    out.write(toc).get();
    out.flush().get();
    out.close().get();
}

// An sstable made with the disk version, as a loader makes it, resolves the
// version from the name of the Data component in the TOC. An sstable made
// with the version checks that the TOC agrees with it.
SEASTAR_TEST_CASE(test_resolve_version_from_toc) {
    return test_env::do_with_async([] (test_env& env) {
        auto s = schema_builder(this_smp_shard_count(), "ks", "cf")
                .with_column("pk", int32_type, column_kind::partition_key)
                .with_column("v", int32_type)
                .build();
        auto mut = mutation(s, partition_key::from_single_value(*s, int32_type->decompose(1)));
        mut.set_cell(clustering_key::make_empty(), "v", data_value(3), api::new_timestamp());

        for (auto version : {sstable_version_types::mu, sstable_version_types::mu_parquet}) {
            auto other = version == sstable_version_types::mu ? sstable_version_types::mu_parquet : sstable_version_types::mu;
            auto sst = make_sstable_containing(env.make_sstable(s, version), {mut}).get();

            auto loaded = env.make_sstable(s, sst->generation(), sstable_disk_version_types::mu);
            BOOST_REQUIRE_EQUAL(loaded->get_disk_version(), sstable_disk_version_types::mu);
            loaded->load(s->get_sharder()).get();
            BOOST_REQUIRE_EQUAL(loaded->get_version(), version);
            BOOST_REQUIRE(loaded->get_filename().format().ends_with(version == sstable_version_types::mu ? "-Data.db" : "-Data.parquet"));
            assert_that(loaded->make_reader(s, env.make_reader_permit(), query::full_partition_range, s->full_slice()))
                    .produces(mut)
                    .produces_end_of_stream();

            auto mismatched = env.make_sstable(s, sst->generation(), other);
            BOOST_REQUIRE_EXCEPTION(mismatched->load(s->get_sharder()).get(), malformed_sstable_exception,
                    exception_predicate::message_contains("TOC lists the components of version"));
        }

        // Before the TOC is read, every component but Data can be named. Asking
        // for the version or for the Data component is an internal error, which
        // aborts a test.
        auto sst = make_sstable_containing(env.make_sstable(s, sstable_version_types::mu), {mut}).get();
        auto unresolved = env.make_sstable(s, sst->generation(), sstable_disk_version_types::mu);
        BOOST_REQUIRE(fmt::to_string(unresolved->toc_filename()).ends_with("-big-TOC.txt"));
        BOOST_REQUIRE(fmt::to_string(unresolved->get_filename(component_type::Statistics)).ends_with("-big-Statistics.db"));

        // A TOC with both names of the Data component.
        rewrite_toc(sst, [] (sstring toc) { return toc + "Data.parquet\n"; });
        auto both = env.make_sstable(s, sst->generation(), sstable_disk_version_types::mu);
        BOOST_REQUIRE_EXCEPTION(both->load(s->get_sharder()).get(), malformed_sstable_exception,
                exception_predicate::message_contains("TOC lists both Data.db and Data.parquet"));

        // Only `mu` can have a Parquet Data file.
        auto mt = make_sstable_containing(env.make_sstable(s, sstable_version_types::mt), {mut}).get();
        rewrite_toc(mt, [] (sstring toc) {
            auto i = toc.find("Data.db");
            BOOST_REQUIRE(i != sstring::npos);
            return toc.substr(0, i) + "Data.parquet" + toc.substr(i + std::string_view("Data.db").size());
        });
        auto mt_parquet = env.make_sstable(s, mt->generation(), sstable_disk_version_types::mt);
        BOOST_REQUIRE_EXCEPTION(mt_parquet->load(s->get_sharder()).get(), malformed_sstable_exception,
                exception_predicate::message_contains("sstable version mt cannot have a Parquet Data file"));
    });
}

using compress_sstable = tests::random_schema_specification::compress_sstable;
static future<> test_component_digest_persistence(component_type component, sstable::version_types version, compress_sstable compress = compress_sstable::no, bool rewrite_statistics = false) {
    return test_env::do_with_async([component, version, compress, rewrite_statistics] (test_env& env) mutable {
        auto random_spec = tests::make_random_schema_specification(
            "ks",
            std::uniform_int_distribution<size_t>(1, 4),
            std::uniform_int_distribution<size_t>(2, 4),
            std::uniform_int_distribution<size_t>(2, 8),
            std::uniform_int_distribution<size_t>(2, 8),
            compress);
        auto random_schema = tests::random_schema{tests::random::get_int<uint32_t>(), *random_spec};
        auto schema = random_schema.schema();

        const auto muts = tests::generate_random_mutations(random_schema, 2).get();
        auto sst_original = make_sstable_containing(env.make_sstable(schema, version), muts).get();

        auto& components = sstables::test(sst_original).get_components();
        bool has_component = components.find(component) != components.end();
        BOOST_REQUIRE(has_component);

        auto toc_path = fmt::to_string(sst_original->toc_filename());
        auto entry_desc = sstables::parse_path(toc_path, schema->ks_name(), schema->cf_name()).value();
        auto dir_path = std::filesystem::path(toc_path).parent_path().string();

        std::optional<uint32_t> original_digest;
        if (rewrite_statistics) {
            auto original_sstable_id = sst_original->sstable_identifier();
            original_digest = sst_original->get_component_digest(component);
            BOOST_REQUIRE(original_digest.has_value());

            sst_original = mutate_sstable_level(env, sst_original, dir_path, 10, sstables::update_sstable_id::yes).get();
            entry_desc.generation = sst_original->generation();

            auto new_digest = sst_original->get_component_digest(component);
            BOOST_REQUIRE(new_digest.has_value());
            BOOST_REQUIRE(original_digest.value() != new_digest.value());

            BOOST_REQUIRE_NE(original_sstable_id, sst_original->sstable_identifier());
        }

        sst_original = nullptr;

        auto sst_reopened = env.make_sstable(schema, dir_path, entry_desc.generation, entry_desc.version);
        sst_reopened->load(schema->get_sharder()).get();

        auto loaded_digest = sst_reopened->get_component_digest(component);
        BOOST_REQUIRE(loaded_digest.has_value());

        auto f = open_file_dma(sstables::test(sst_reopened).filename(component).native(), open_flags::ro).get();
        auto stream = make_file_input_stream(f);
        auto close_stream = deferred_close(stream);
        auto component_data = util::read_entire_stream_contiguous(stream).get();
        auto calculated_digest = crc32_utils::checksum(component_data.begin(), component_data.size());
        BOOST_REQUIRE_EQUAL(calculated_digest, loaded_digest.value());

        // calculate scylla component digest, by reading file_size - sizeof(uint32_t)
        auto f2 = open_file_dma(sstables::test(sst_reopened).filename(sstables::component_type::Scylla).native(), open_flags::ro).get();
        auto stream2 = make_file_input_stream(f2);
        auto close_stream2 = deferred_close(stream2);
        auto scylla_data = util::read_entire_stream_contiguous(stream2).get();
        auto calc_scylla_digest = crc32_utils::checksum(scylla_data.begin(), scylla_data.size() - sizeof(uint32_t));
        BOOST_REQUIRE_EQUAL(calc_scylla_digest, sst_reopened->get_component_digest(sstables::component_type::Scylla).value());
    });
}

// Digest.crc32 must hold exactly one unsigned decimal number. Anything else
// must surface as a malformed_sstable_exception naming the component file,
// instead of an opaque parse error.
SEASTAR_TEST_CASE(test_read_malformed_digest) {
    return test_env::do_with_async([] (test_env& env) {
        sstables::scoped_no_abort_on_malformed_sstable_error no_abort;

        auto random_spec = tests::make_random_schema_specification(
            "ks",
            std::uniform_int_distribution<size_t>(1, 2),
            std::uniform_int_distribution<size_t>(1, 2),
            std::uniform_int_distribution<size_t>(1, 2),
            std::uniform_int_distribution<size_t>(1, 2));
        auto random_schema = tests::random_schema{tests::random::get_int<uint32_t>(), *random_spec};
        const auto muts = tests::generate_random_mutations(random_schema, 1).get();
        // Skip validation so nothing reads (and caches) the digest before the test does.
        auto sst = make_sstable_containing(env.make_sstable(random_schema.schema(), sstable::version_types::me), muts, validate::no).get();

        auto& storage = sstables::test(sst).get_storage();
        auto write_digest = [&] (std::string_view content) {
            auto os = output_stream<char>(storage.make_component_sink(*sst, component_type::Digest, open_flags::wo | open_flags::truncate, {}).get());
            auto close_os = deferred_close(os);
            os.write(content.data(), content.size()).get();
            os.flush().get();
        };
        const auto digest_filename = sst->get_filename(component_type::Digest).format();

        auto require_malformed = [&] (std::string_view content, std::vector<std::string_view> expected_fragments) {
            write_digest(content);
            expected_fragments.push_back(digest_filename);
            BOOST_REQUIRE_EXCEPTION(sst->read_digest().get(), malformed_sstable_exception, [&] (const malformed_sstable_exception& e) {
                const std::string_view what = e.what();
                for (auto fragment : expected_fragments) {
                    if (what.find(fragment) == std::string_view::npos) {
                        testlog.error("expected fragment \"{}\" missing from exception message: {}", fragment, what);
                        return false;
                    }
                }
                return true;
            });
        };

        require_malformed("", {"Failed to parse Digest (0 bytes)"});
        require_malformed("abc", {"Failed to parse Digest (3 bytes)"});
        require_malformed("-1", {"Failed to parse Digest (2 bytes)"});
        require_malformed("+1", {"Failed to parse Digest (2 bytes)"});
        require_malformed(" 1", {"Failed to parse Digest (2 bytes)"});
        require_malformed("12\n", {"Failed to parse Digest (3 bytes)", "1 trailing byte(s) after the number"});
        require_malformed("12 34", {"Failed to parse Digest (5 bytes)", "3 trailing byte(s) after the number"});
        require_malformed("4294967296", {"Failed to parse Digest (10 bytes)"});
        require_malformed("99999999999999999999", {"Failed to parse Digest (20 bytes)"});
        // A digit string padded with zero bytes, as left behind by a lost truncate.
        require_malformed(std::string_view("12\0\0\0", 5), {"Failed to parse Digest (5 bytes)", "3 trailing byte(s) after the number"});

        // Valid content, boundary values. read_digest() caches on success, so
        // drop the cached value before reading the second one. Don't reload the
        // sstable for this: loading populates the cache from the Data digest
        // stored in Scylla.db, bypassing the Digest file entirely.
        write_digest("0");
        BOOST_REQUIRE_EQUAL(sst->read_digest().get().value(), 0u);
        write_digest("4294967295");
        sstables::test(sst).set_digest(std::nullopt);
        BOOST_REQUIRE_EQUAL(sst->read_digest().get().value(), std::numeric_limits<uint32_t>::max());
    });
}

// CRC.db starts with the chunk size, which the checksummed readers turn into
// shifts and masks. Anything but a non-zero power of two must be rejected as a
// malformed sstable naming the component file.
SEASTAR_TEST_CASE(test_read_malformed_crc_chunk_size) {
    return test_env::do_with_async([] (test_env& env) {
        sstables::scoped_no_abort_on_malformed_sstable_error no_abort;

        auto random_spec = tests::make_random_schema_specification(
            "ks",
            std::uniform_int_distribution<size_t>(1, 2),
            std::uniform_int_distribution<size_t>(1, 2),
            std::uniform_int_distribution<size_t>(1, 2),
            std::uniform_int_distribution<size_t>(1, 2),
            compress_sstable::no);
        auto random_schema = tests::random_schema{tests::random::get_int<uint32_t>(), *random_spec};
        const auto muts = tests::generate_random_mutations(random_schema, 1).get();
        auto sst = make_sstable_containing(env.make_sstable(random_schema.schema(), sstable::version_types::me), muts, validate::no).get();
        BOOST_REQUIRE(sstables::test(sst).get_components().contains(component_type::CRC));

        auto& storage = sstables::test(sst).get_storage();
        auto write_crc = [&] (uint32_t chunk_size, std::vector<uint32_t> checksums) {
            auto os = output_stream<char>(storage.make_component_sink(*sst, component_type::CRC, open_flags::wo | open_flags::truncate, {}).get());
            auto close_os = deferred_close(os);
            auto write_be = [&] (uint32_t v) {
                v = net::hton(v);
                os.write(reinterpret_cast<const char*>(&v), sizeof(v)).get();
            };
            write_be(chunk_size);
            for (auto c : checksums) {
                write_be(c);
            }
            os.flush().get();
        };
        const auto crc_filename = sst->get_filename(component_type::CRC).format();

        auto require_malformed = [&] (uint32_t chunk_size) {
            write_crc(chunk_size, {1, 2, 3});
            BOOST_REQUIRE_EXCEPTION(sst->read_checksum().get(), malformed_sstable_exception, [&] (const malformed_sstable_exception& e) {
                const std::string_view what = e.what();
                const auto expected = fmt::format("CRC chunk size {} is not a power of two", chunk_size);
                if (what.find(expected) == std::string_view::npos || what.find(crc_filename) == std::string_view::npos) {
                    testlog.error("unexpected exception message: {}", what);
                    return false;
                }
                return true;
            });
        };
        require_malformed(0);
        require_malformed(3);
        require_malformed(65535);

        // Valid content is accepted and parsed back as written.
        write_crc(65536, {1, 2, 3});
        auto checksum = sst->read_checksum().get();
        BOOST_REQUIRE(checksum);
        BOOST_REQUIRE_EQUAL(checksum->chunk_size, 65536u);
        BOOST_REQUIRE_EQUAL(checksum->checksums.size(), 3u);
    });
}

SEASTAR_TEST_CASE(test_digest_persistence_index) {
    return test_component_digest_persistence(component_type::Index, sstable::version_types::me);
}

SEASTAR_TEST_CASE(test_digest_persistence_partitions) {
    return test_component_digest_persistence(component_type::Partitions, sstable::version_types::ms);
}

SEASTAR_TEST_CASE(test_digest_persistence_rows) {
    return test_component_digest_persistence(component_type::Rows, sstable::version_types::ms);
}

SEASTAR_TEST_CASE(test_digest_persistence_summary) {
    return test_component_digest_persistence(component_type::Summary, sstable::version_types::me);
}

SEASTAR_TEST_CASE(test_digest_persistence_filter) {
    return test_component_digest_persistence(component_type::Filter, sstable::version_types::me);
}

SEASTAR_TEST_CASE(test_digest_persistence_compression) {
    return test_component_digest_persistence(component_type::CompressionInfo, sstable::version_types::me, compress_sstable::yes);
}

SEASTAR_TEST_CASE(test_digest_persistence_toc) {
    return test_component_digest_persistence(component_type::TOC, sstable::version_types::me);
}

SEASTAR_TEST_CASE(test_digest_persistence_statistics) {
    return test_component_digest_persistence(component_type::Statistics, sstable::version_types::me);
}

SEASTAR_TEST_CASE(test_digest_persistence_statistics_rewrite) {
    return test_component_digest_persistence(component_type::Statistics, sstable::version_types::me, compress_sstable::no, true);
}

SEASTAR_TEST_CASE(test_digest_persistence_data) {
    return test_component_digest_persistence(component_type::Data, sstable::version_types::me);
}

SEASTAR_TEST_CASE(test_digest_persistence_data_compressed) {
    return test_component_digest_persistence(component_type::Data, sstable::version_types::me, compress_sstable::yes);
}

SEASTAR_TEST_CASE(test_digest_persistence_data_compressed_mu) {
    return test_component_digest_persistence(component_type::Data, sstable::version_types::mu, compress_sstable::yes);
}

static future<> test_component_digest_validation(component_type component, sstable::version_types version, sstring expected_message, compress_sstable compress = compress_sstable::no) {
    return test_env::do_with_async([component, version, expected_message = std::move(expected_message), compress] (test_env& env) mutable {
        sstables::scoped_no_abort_on_malformed_sstable_error no_abort;
        auto random_spec = tests::make_random_schema_specification(
            "ks",
            std::uniform_int_distribution<size_t>(1, 4),
            std::uniform_int_distribution<size_t>(2, 4),
            std::uniform_int_distribution<size_t>(2, 8),
            std::uniform_int_distribution<size_t>(2, 8),
            compress);
        auto random_schema = tests::random_schema{tests::random::get_int<uint32_t>(), *random_spec};
        auto schema = random_schema.schema();

        const auto muts = tests::generate_random_mutations(random_schema, 2).get();
        auto sst = make_sstable_containing(env.make_sstable(schema, version), muts).get();

        auto digest = sst->get_component_digest(component);
        BOOST_REQUIRE(digest.has_value());

        auto toc_path = fmt::to_string(sst->toc_filename());
        auto entry_desc = sstables::parse_path(toc_path, schema->ks_name(), schema->cf_name()).value();
        auto dir_path = std::filesystem::path(toc_path).parent_path().string();

        slightly_corrupt_sstable(sst, component);

        BOOST_REQUIRE(sstables::validate_checksums_and_digests(sst, env.make_reader_permit()).get().status == validate_checksums_status::invalid);

        // Loading the sstable should detect the digest mismatch
        auto sst_corrupted = env.make_sstable(schema, dir_path, entry_desc.generation, entry_desc.version);
        BOOST_REQUIRE_EXCEPTION(sst_corrupted->load(schema->get_sharder()).get(), malformed_sstable_exception,
            exception_predicate::message_contains(expected_message));
    });
}

SEASTAR_TEST_CASE(test_digest_validation_statistics) {
    return test_component_digest_validation(component_type::Statistics, sstable::version_types::me, "Statistics digest mismatch");
}

// A Statistics rewrite re-reads the cardinality sketch from disk; it must not launder a corrupt file.
// Reading the sketch alone doesn't check the digest, so corruption that still parses doesn't affect it.
SEASTAR_TEST_CASE(test_statistics_rewrite_validates_digest) {
    return test_env::do_with_async([] (test_env& env) {
        sstables::scoped_no_abort_on_malformed_sstable_error no_abort;
        auto random_spec = tests::make_random_schema_specification(
            "ks",
            std::uniform_int_distribution<size_t>(1, 4),
            std::uniform_int_distribution<size_t>(2, 4),
            std::uniform_int_distribution<size_t>(2, 8),
            std::uniform_int_distribution<size_t>(2, 8));
        auto random_schema = tests::random_schema{tests::random::get_int<uint32_t>(), *random_spec};
        auto schema = random_schema.schema();
        const auto muts = tests::generate_random_mutations(random_schema, 2).get();
        auto sst = make_sstable_containing(env.make_sstable(schema, sstable::version_types::me), muts).get();
        auto dir_path = std::filesystem::path(fmt::to_string(sst->toc_filename())).parent_path().string();
        const auto sketch = sst->read_cardinality_estimator().get();
        BOOST_REQUIRE(sketch);

        // Flips the last byte, which is in the Serialization header, not the Compaction section.
        slightly_corrupt_sstable(sst, component_type::Statistics);

        const auto corrupt_sketch = sst->read_cardinality_estimator().get();
        BOOST_REQUIRE(corrupt_sketch);
        BOOST_REQUIRE_EQUAL(corrupt_sketch->estimate(), sketch->estimate());
        BOOST_REQUIRE_EXCEPTION(mutate_sstable_level(env, sst, dir_path, 10).get(), malformed_sstable_exception,
            exception_predicate::message_contains("Statistics digest mismatch"));
    });
}

SEASTAR_TEST_CASE(test_digest_validation_filter) {
    return test_component_digest_validation(component_type::Filter, sstable::version_types::me, "Filter digest mismatch");
}

SEASTAR_TEST_CASE(test_digest_validation_compression) {
    return test_component_digest_validation(component_type::CompressionInfo, sstable::version_types::me, "CompressionInfo digest mismatch", compress_sstable::yes);
}

SEASTAR_TEST_CASE(test_digest_validation_toc) {
    return test_component_digest_validation(component_type::TOC, sstable::version_types::me, "TOC digest mismatch");
}

SEASTAR_TEST_CASE(test_digest_validation_scylla) {
    return test_component_digest_validation(component_type::Scylla, sstable::version_types::me, "Scylla digest mismatch");
}

// Formats that support incompatible features always write an empty
// IncompatibleFeatures entry to Scylla.db. Older formats don't write it.
// Loading an sstable that uses an unknown incompatible feature must fail.
SEASTAR_TEST_CASE(test_incompatible_features) {
    return test_env::do_with_async([] (test_env& env) {
        auto random_spec = tests::make_random_schema_specification(
            "ks",
            std::uniform_int_distribution<size_t>(1, 4),
            std::uniform_int_distribution<size_t>(2, 4),
            std::uniform_int_distribution<size_t>(2, 8),
            std::uniform_int_distribution<size_t>(2, 8));
        auto random_schema = tests::random_schema{tests::random::get_int<uint32_t>(), *random_spec};
        auto schema = random_schema.schema();
        const auto muts = tests::generate_random_mutations(random_schema, 2).get();

        for (auto version : writable_sstable_versions) {
            testlog.info("version={}", version);
            auto sst = make_sstable_containing(env.make_sstable(schema, version), muts).get();
            auto* features = sstables::test(sst)._scylla_metadata()->get_incompatible_features();
            BOOST_REQUIRE_EQUAL(bool(features), supports_incompatible_features(version));
            if (features) {
                BOOST_REQUIRE(features->words.elements.empty());
            }
        }

        auto sst = make_sstable_containing(env.make_sstable(schema, sstable_version_types::mu), muts).get();
        auto toc_path = fmt::to_string(sst->toc_filename());
        auto entry_desc = sstables::parse_path(toc_path, schema->ks_name(), schema->cf_name()).value();
        auto dir_path = std::filesystem::path(toc_path).parent_path().string();

        // Set feature 100, which this version of Scylla doesn't know.
        sstables::test(sst).remove_component(component_type::Scylla).get();
        sst->write_component_with_metadata_and_modifier(component_type::Scylla, [&] (sstable&) {
            sstable_incompatible_features features;
            features.words.elements = {0, uint64_t(1) << 36};
            sstables::test(sst)._scylla_metadata()->data.set<scylla_metadata_type::IncompatibleFeatures>(std::move(features));
        });
        sst = nullptr;

        auto sst_reopened = env.make_sstable(schema, dir_path, entry_desc.generation, entry_desc.version);
        BOOST_REQUIRE_EXCEPTION(sst_reopened->load(schema->get_sharder()).get(), std::runtime_error,
            exception_predicate::message_contains("uses incompatible features unknown to this version of Scylla: 100"));
    });
}

// Changes one byte in each page of a file.
static void corrupt_every_page(sstring path) {
    auto f = open_file_dma(path, open_flags::rw).get();
    auto close_f = deferred_close(f);
    auto size = f.size().get();
    for (uint64_t pos = 0; pos < size; pos += sstables::trie::BTI_PAGE_SIZE) {
        auto page = f.dma_read_exactly<char>(pos, sstables::trie::BTI_PAGE_SIZE).get();
        auto buf = temporary_buffer<char>::aligned(f.memory_dma_alignment(), page.size());
        std::copy(page.begin(), page.end(), buf.get_write());
        buf.get_write()[7] ^= 1;
        f.dma_write(pos, buf.get(), buf.size()).get();
    }
    f.flush().get();
}

// The CRC32 of each page of the BTI index files of `mu` is checked on every
// path that reads the pages from disk: when the sstable is loaded, and by index
// readers with and without the index cache.
SEASTAR_TEST_CASE(test_mu_index_page_checksums) {
    return test_env::do_with_async([] (test_env& env) {
        for (auto compression : {compression_parameters::no_compression(), compression_parameters(compression_parameters::algorithm::lz4)}) {
            auto s = schema_builder(this_smp_shard_count(), "ks", "cf")
                .with_column("pk", int32_type, column_kind::partition_key)
                .with_column("ck", int32_type, column_kind::clustering_key)
                .with_column("v", bytes_type)
                .set_compressor_params(compression)
                .build();
            utils::chunked_vector<mutation> muts;
            for (int32_t i = 0; i < 10; ++i) {
                mutation m(s, partition_key::from_single_value(*s, int32_type->decompose(i)));
                // Partition 0 is large, so it has a row index.
                for (int32_t ck = 0; ck < (i == 0 ? 2000 : 1); ++ck) {
                    m.set_clustered_cell(clustering_key::from_single_value(*s, int32_type->decompose(ck)), "v",
                        data_value(bytes(200, int8_t(0x5a))), api::new_timestamp());
                }
                muts.push_back(std::move(m));
            }
            auto sst = make_sstable_containing(env.make_sstable(s, sstable_version_types::mu), muts).get();
            auto toc_path = fmt::to_string(sst->toc_filename());
            auto entry_desc = sstables::parse_path(toc_path, s->ks_name(), s->cf_name()).value();
            auto dir_path = std::filesystem::path(toc_path).parent_path().string();
            BOOST_REQUIRE_GT(std::filesystem::file_size(sst->get_filename(component_type::Rows).format().c_str()), 0);

            auto look_up_all = [&] (use_caching caching) {
                auto ir = sst->make_index_reader(env.make_reader_permit(), {}, caching, false);
                auto close_ir = deferred_close(*ir);
                for (const auto& m : muts) {
                    BOOST_REQUIRE(ir->advance_lower_and_check_if_present(dht::ring_position_view(m.decorated_key())).get());
                    (void)ir->sstable_positions();
                }
            };
            // Without the cache, so that Rows.db stays uncached.
            look_up_all(use_caching::no);

            // Each check matches the file named in the error, so that an error
            // from the other corrupt file doesn't satisfy it.
            const auto bad_rows_page = exception_predicate::message_contains("Rows.db: BTI index page at");
            const auto bad_partitions_page = exception_predicate::message_contains("Partitions.db: BTI index page at");

            // Rows.db isn't cached yet, so both paths read it from disk.
            corrupt_every_page(sst->get_filename(component_type::Rows).format());
            BOOST_REQUIRE_EXCEPTION(look_up_all(use_caching::no), sstables::malformed_sstable_exception, bad_rows_page);
            BOOST_REQUIRE_EXCEPTION(look_up_all(use_caching::yes), sstables::malformed_sstable_exception, bad_rows_page);

            // Loading the sstable read the Partitions.db trailer through the
            // cache, so only the path without the cache reads it from disk.
            // Rows.db is still corrupt, but the lookup reads Partitions.db first.
            corrupt_every_page(sst->get_filename(component_type::Partitions).format());
            BOOST_REQUIRE_EXCEPTION(look_up_all(use_caching::no), sstables::malformed_sstable_exception, bad_partitions_page);

            // Loading the sstable again reads the trailer from disk.
            sst = nullptr;
            auto sst_reopened = env.make_sstable(s, dir_path, entry_desc.generation, entry_desc.version);
            BOOST_REQUIRE_EXCEPTION(sst_reopened->load(s->get_sharder()).get(), sstables::malformed_sstable_exception, bad_partitions_page);
        }
    });
}
