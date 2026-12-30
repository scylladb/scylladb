/*
 * Copyright (C) 2022-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "replica/memtable.hh"
#include "readers/from_fragments.hh"
#include "repair/hash.hh"
#include "repair/hash_sketch.hh"
#include "repair/row.hh"
#include "repair/row_hash_provider.hh"
#include "repair/writer.hh"
#include "repair/reader.hh"
#include "repair/row_level.hh"
#include "test/lib/mutation_source_test.hh"
#include "test/lib/random_utils.hh"
#include "test/lib/cql_test_env.hh"
#include "service/storage_proxy.hh"
#include "test/lib/reader_concurrency_semaphore.hh"
#include <boost/lexical_cast.hpp>
#include <random>
#include <set>
#undef SEASTAR_TESTING_MAIN
#include <seastar/testing/test_case.hh>
#include <seastar/core/sleep.hh>
#include <seastar/util/defer.hh>
#include <seastar/util/short_streams.hh>
#include "test/lib/sstable_utils.hh"
#include "readers/mutation_fragment_v1_stream.hh"
#include "schema/schema_registry.hh"
#include "utils/chunked_vector.hh"
#include "repair/incremental.hh"
#include "sstables/exceptions.hh"
#include "db/config.hh"

BOOST_AUTO_TEST_SUITE(repair_test)

// Helper mutation_fragment_queue that stores the received stream of
// mutation_fragments in a passed in deque of mutation_fragment_v2.
// This allows easy reader construction to verify what was sent to the queue
class test_mutation_fragment_queue_impl : public mutation_fragment_queue::impl, enable_lw_shared_from_this<test_mutation_fragment_queue_impl> {
    std::deque<mutation_fragment_v2>& _fragments;
public:
    test_mutation_fragment_queue_impl(std::deque<mutation_fragment_v2>& fragments)
        : mutation_fragment_queue::impl()
        , _fragments(fragments)
    {}

    virtual future<> push(mutation_fragment_v2 mf) override {
        _fragments.push_back(std::move(mf));
        return make_ready_future();
    }

    virtual void abort(std::exception_ptr ep) override {}

    virtual void push_end_of_stream() override {}
};

mutation_fragment_queue make_test_mutation_fragment_queue(schema_ptr s, reader_permit permit, std::deque<mutation_fragment_v2>& fragments) {
    return mutation_fragment_queue(std::move(s), std::move(permit), seastar::make_shared<test_mutation_fragment_queue_impl>(fragments));
}

// repair_writer::impl abstracts away underlying writer that will receive
// mutation fragments sent to the underlying queue. This implementation
// receives the queue as its dependency and delegates all related work
// to the queue.
class test_repair_writer_impl : public repair_writer::impl {
    mutation_fragment_queue _queue;
public:
    test_repair_writer_impl(mutation_fragment_queue queue)
        : _queue(std::move(queue))
    {}

    virtual future<> wait_for_writer_done() override {
        return make_ready_future();
    }

    virtual mutation_fragment_queue& queue() override {
        return _queue;
    }

    virtual void create_writer(lw_shared_ptr<repair_writer> writer) override {
        // Empty implementation. The queue received in constructor
        // should already contain a fully initialised consumer.
    }
};

// Creates a helper repair_writer object that will fill in the passed in
// deque of fragments as it receives repair_rows during flush
lw_shared_ptr<repair_writer> make_test_repair_writer(schema_ptr schema, reader_permit permit, std::deque<mutation_fragment_v2>& fragments) {
    mutation_fragment_queue mq = make_test_mutation_fragment_queue(schema, permit, fragments);
    return make_lw_shared<repair_writer>(std::move(schema), std::move(permit), std::make_unique<test_repair_writer_impl>(std::move(mq)));
}

repair_rows_on_wire make_random_repair_rows_on_wire(random_mutation_generator& gen, schema_ptr s, reader_permit permit, lw_shared_ptr<replica::memtable> m) {
    repair_rows_on_wire input;
    utils::chunked_vector<mutation> muts = gen(100);

    for (mutation& mut : muts) {
        partition_key pk = mut.key();
        auto m2 = make_memtable(s, {mut}).get();
        m->apply(mut);
        auto reader = mutation_fragment_v1_stream(m2->make_mutation_reader(s, permit));
        auto close_reader = deferred_close(reader);
        utils::chunked_vector<frozen_mutation_fragment> mfs;
        reader.consume_pausable([s, &mfs](mutation_fragment mf) {
            if ((mf.is_partition_start() && !mf.as_partition_start().partition_tombstone()) || mf.is_end_of_partition()) {
                // Stream of mutations coming from the wire doesn't contain partition_end
                // fragments. partition_start can be sent only if it contains a tombstone.
                return stop_iteration::no;
            }

            mfs.push_back(freeze(*s, std::move(mf)));
            return stop_iteration::no;
        }).get();
        input.push_back(partition_key_and_mutation_fragments(pk, std::move(mfs)));
    }
    return input;
};

SEASTAR_TEST_CASE(flush_repair_rows_on_wire_to_sstable) {
    // The basic premise of repairing is applying missing mutations from other nodes
    // to the current one and vice versa. The missing mutations are passed on the
    // wire in the form of repair_rows_on_wire objects.
    //
    // This test exercises the path of receiving rows on wire and flushing them
    // to disk. repair_rows_on_wire is optimised for wire transfer and not for
    // internal manipulation of the data and writing to disk, so they are converted
    // to a friendlier representation of std::list<repair_row>. Such list is then
    // flushed to disk.
    //
    // The test generates a random stream of mutations, converts them to repair_rows_on_wire,
    // converts them to std::list<repair_row> and verifies that if they were flushed
    // to disk, they would produce the original stream.
    return seastar::async([&] {
        tests::reader_concurrency_semaphore_wrapper semaphore;
        reader_permit permit = semaphore.make_permit();
        random_mutation_generator gen{random_mutation_generator::generate_counters::no};
        schema_ptr s = gen.schema();
        auto m = make_lw_shared<replica::memtable>(s);
        repair_rows_on_wire input = make_random_repair_rows_on_wire(gen, s, permit, m);
        std::deque<mutation_fragment_v2> fragments;
        lw_shared_ptr<repair_writer> writer = make_test_repair_writer(s, permit, fragments);
        uint64_t seed = tests::random::get_int<uint64_t>();
        std::list<repair_row> repair_rows = to_repair_rows_list(std::move(input), s, seed, repair_master::yes, permit, repair_hasher(seed, s)).get();
        flush_rows(s, repair_rows, writer);
        writer->wait_for_writer_done().get();
        compare_readers(*s, m->make_mutation_reader(s, permit), make_mutation_reader_from_fragments(s, permit, std::move(fragments)));
    });
}

SEASTAR_TEST_CASE(test_reader_with_different_strategies) {
    // The test generates random mutations and persists them into the database.
    // It then tries to read them back with different repair_reader read_strategies.
    // Two cases are considered - when remote_sharder is different from
    // the local one and when it's the same.
    // In the first case we compare the output of multishard_split and multishard_filter
    // readers, in the second case we exercise the local read strategy and
    // compare its output to both multishard_split and multishard_filter.

    return do_with_cql_env([] (cql_test_env& e) -> future<> {
        random_mutation_generator gen{random_mutation_generator::generate_counters::no, local_shard_only::no};
        co_await e.db().invoke_on_all([gs = global_schema_ptr(gen.schema())](replica::database& db) -> future<> {
            co_await db.add_column_family_and_make_directory(co_await gs.get(db::no_timeout), replica::database::is_new_cf::yes);
        });
        auto& cf = e.local_db().find_column_family(gen.schema());
        const auto& local_sharder = cf.schema()->get_sharder();

        const auto token_max = std::numeric_limits<int64_t>::max();
        const auto token_min = std::numeric_limits<int64_t>::min();
        auto min_token = token_max;
        auto max_token = token_min;
        {
            auto mutations = gen(100);
            for (const auto& m: mutations) {
                const auto t = m.token().raw();
                min_token = std::min(min_token, t);
                max_token = std::max(max_token, t);
            }
            auto& storage_proxy = e.get_storage_proxy().local();
            co_await storage_proxy.mutate_locally(std::move(mutations), tracing::trace_state_ptr());
        }

        auto do_check = [&](const dht::static_sharder& remote_sharder,
            repair_reader::read_strategy strategy1, repair_reader::read_strategy strategy2) -> future<>
        {
            const auto& s = *cf.schema();
            // local strategy can read only from the current shard
            const auto remote_shard = strategy1 == repair_reader::read_strategy::local || strategy2 == repair_reader::read_strategy::local
                ? this_shard_id()
                : tests::random::get_int(remote_sharder.shard_count() - 1);
            const auto random_range = std::invoke([&] {
                const auto left = tests::random::get_int(token_min, max_token);
                const auto right = tests::random::get_int(left == token_max ? token_max : left + 1, token_max);
                return dht::token_range::make(
                    {dht::token::from_int64(left), tests::random::with_probability(0.5)},
                    {dht::token::from_int64(right), tests::random::with_probability(0.5)});
            });
            auto read_all = [&](repair_reader::read_strategy strategy) -> future<std::vector<mutation_fragment>> {
                auto reader = repair_reader(e.db(), cf, cf.schema(), make_reader_permit(e),
                    random_range, remote_sharder, remote_shard, 0, strategy, gc_clock::now(), incremental_repair_meta(),
                    e.db_config().repair_multishard_reader_buffer_hint_size(),
                    e.db_config().repair_multishard_reader_enable_read_ahead());
                std::vector<mutation_fragment> result;
                while (auto mf = co_await reader.read_mutation_fragment()) {
                    result.push_back(std::move(*mf));
                }
                co_await reader.on_end_of_stream();
                co_await reader.close();
                co_return result;
            };
            auto dump = [&](std::ostream& target, const std::vector<mutation_fragment>& fragments) {
                for (const auto& f: fragments) {
                    ::fmt::print(target, "\n{}", mutation_fragment::printer(s, f));
                }
            };

            const auto data1 = co_await read_all(strategy1);
            const auto data2 = co_await read_all(strategy2);
            std::optional<sstring> mismatch;
            if (data1.size() != data2.size()) {
                mismatch = ::format("size1 {} != size2 {}", data1.size(), data2.size());
            } else {
                for (unsigned i = 0; i < data1.size(); ++i) {
                    const auto& mf1 = data1[i];
                    const auto& mf2 = data2[i];
                    if (!mf1.equal(s, mf2)) {
                        mismatch = ::format("{} != {}",
                            mutation_fragment::printer(s, mf1), mutation_fragment::printer(s, mf2));
                        break;
                    }
                }
            }
            if (mismatch) {
                std::cout << "data1:";
                dump(std::cout, data1);
                std::cout << "\ndata2:";
                dump(std::cout, data2);
                std::cout << std::endl;
                BOOST_FAIL(::format("s1={}, s2={}, mismatch={}", strategy1, strategy2, *mismatch));
            }
        };

        co_await do_check(dht::static_sharder(local_sharder.shard_count() + 1, local_sharder.sharding_ignore_msb()),
            repair_reader::read_strategy::multishard_split,
            repair_reader::read_strategy::multishard_filter);
        co_await do_check(local_sharder,
            repair_reader::read_strategy::local,
            repair_reader::read_strategy::multishard_filter);
        co_await do_check(local_sharder,
            repair_reader::read_strategy::local,
            repair_reader::read_strategy::multishard_split);
    });
}

static future<> corrupt_data_component(sstables::shared_sstable sst) {
    auto f = co_await open_file_dma(sstables::test(sst).filename(component_type::Data).native(), open_flags::wo);
    const auto align = f.memory_dma_alignment();
    const auto len = f.disk_write_dma_alignment();
    auto wbuf = seastar::temporary_buffer<char>::aligned(align, len);
    std::fill(wbuf.get_write(), wbuf.get_write() + len, 0xba);
    co_await f.dma_write(0, wbuf.get(), len);
    co_await f.close();
}

static future<> run_repair_reader_corruption_test(random_mutation_generator::compress compress, const sstring& expected_error_msg) {
    return do_with_cql_env([=](cql_test_env& e) -> future<> {
        sstables::scoped_no_abort_on_malformed_sstable_error no_abort;
        random_mutation_generator gen{random_mutation_generator::generate_counters::no, local_shard_only::no,
            random_mutation_generator::generate_uncompactable::no, std::nullopt, "ks", "cf", compress};

        co_await e.db().invoke_on_all([gs = global_schema_ptr(gen.schema())](replica::database& db) -> future<> {
            co_await db.add_column_family_and_make_directory(co_await gs.get(db::no_timeout), replica::database::is_new_cf::yes);
        });

        auto& cf = e.local_db().find_column_family(gen.schema());
        const auto& local_sharder = cf.schema()->get_sharder();

        auto mutations = gen(30);
        auto& storage_proxy = e.get_storage_proxy().local();
        co_await storage_proxy.mutate_locally(std::move(mutations), tracing::trace_state_ptr());

        co_await cf.flush();

        auto sstables = cf.get_sstables();
        BOOST_REQUIRE_GT(sstables->size(), 0);
        auto sst = *sstables->begin();

        co_await corrupt_data_component(sst);

        bool caught_expected_error = false;
        auto test_range = dht::token_range::make_open_ended_both_sides();
        auto reader = repair_reader(e.db(), cf, cf.schema(), make_reader_permit(e),
            test_range, local_sharder, 0, 0, repair_reader::read_strategy::local,
            gc_clock::now(), incremental_repair_meta(),
            e.db_config().repair_multishard_reader_buffer_hint_size(),
            e.db_config().repair_multishard_reader_enable_read_ahead());

        try {
            while (auto mf = co_await reader.read_mutation_fragment()) {
                // Read until error occurs
            }
            co_await reader.on_end_of_stream();
        } catch (const malformed_sstable_exception& e) {
            caught_expected_error = (sstring(e.what()).find(expected_error_msg) != sstring::npos);
        }

        co_await reader.close();

        BOOST_REQUIRE(caught_expected_error);
    });
}

SEASTAR_TEST_CASE(test_repair_reader_checksum_mismatch_compressed) {
    return run_repair_reader_corruption_test(
        random_mutation_generator::compress::yes,
        "failed checksum"
    );
}

SEASTAR_TEST_CASE(test_repair_reader_checksum_mismatch_uncompressed) {
    return run_repair_reader_corruption_test(
        random_mutation_generator::compress::no,
        "failed checksum"
    );
}

SEASTAR_TEST_CASE(repair_rows_size_considers_external_memory) {
    return seastar::async([&] {
        tests::reader_concurrency_semaphore_wrapper semaphore;
        reader_permit permit = semaphore.make_permit();
        random_mutation_generator gen{random_mutation_generator::generate_counters::no};
        schema_ptr s = gen.schema();
        auto m = make_lw_shared<replica::memtable>(s);
        auto r = *make_random_repair_rows_on_wire(gen, s, permit, m).begin();
        uint64_t seed = tests::random::get_int<uint64_t>();

        auto& frozen_mf = *r.get_mutation_fragments().begin();
        auto mf = make_lw_shared<mutation_fragment>(frozen_mf.unfreeze(*s, permit));
        auto dk_ptr = make_lw_shared<const decorated_key_with_hash>(*s, dht::decorate_key(*s, r.get_key()), seed);
        position_in_partition pos(mf->position());
        auto fmf_size = frozen_mf.representation().size();

        // Test that frozen mutation fragment memory is counted.
        repair_row row{frozen_mf, std::nullopt, nullptr, std::nullopt, is_dirty_on_master::no, nullptr};
        BOOST_REQUIRE_EQUAL(row.size(), fmf_size + sizeof(repair_row));

        // Test that mutation fragment memory is counted.
        repair_row row_with_mf{frozen_mf, std::nullopt, nullptr, std::nullopt, is_dirty_on_master::no, mf};
        BOOST_REQUIRE_EQUAL(row_with_mf.size(), fmf_size + mf->memory_usage() + sizeof(repair_row));

        // Test that boundary memory is counted.
        repair_row row_with_boundary{frozen_mf, pos, dk_ptr, std::nullopt, is_dirty_on_master::no, nullptr};
        BOOST_REQUIRE_EQUAL(row_with_boundary.size(), fmf_size + dk_ptr->dk.external_memory_usage() + pos.external_memory_usage() + sizeof(repair_row));
    });
}

SEASTAR_TEST_CASE(test_tablet_token_range_count) {
    {
        // Simple case: one large range covers a smaller one
        utils::chunked_vector<tablet_token_range> r1 = {{10, 20}};
        utils::chunked_vector<tablet_token_range> r2 = {{0, 100}};
        BOOST_REQUIRE(co_await count_finished_tablets(r1, r2) == 1);
    }
    {
        // r2 ranges overlap and should merge to cover r1
        // r2: [0, 50] + [40, 100] -> merges to [0, 100]
        // r1: [10, 90] should be covered
        utils::chunked_vector<tablet_token_range> r1 = {{10, 90}};
        utils::chunked_vector<tablet_token_range> r2 = {{0, 50}, {40, 100}};
        BOOST_REQUIRE(co_await count_finished_tablets(r1, r2) == 1);
    }
    {
        // r2 ranges are adjacent (contiguous) and should merge
        // r2: [0, 10] + [11, 20] -> merges to [0, 20]
        // r1: [5, 15] should be covered
        utils::chunked_vector<tablet_token_range> r1 = {{5, 15}};
        utils::chunked_vector<tablet_token_range> r2 = {{0, 10}, {11, 20}};
        BOOST_REQUIRE(co_await count_finished_tablets(r1, r2) == 1);
    }
    {
        // r1 overlaps r2 but is not FULLY contained
        // r2: [0, 10]
        // r1: [5, 15] (Ends too late), [ -5, 5 ] (Starts too early)
        utils::chunked_vector<tablet_token_range> r1 = {{5, 15}, {-5, 5}};
        utils::chunked_vector<tablet_token_range> r2 = {{0, 10}};
        BOOST_REQUIRE(co_await count_finished_tablets(r1, r2) == 0);
    }
    {
        // A single merged range in r2 covers multiple distinct ranges in r1
        utils::chunked_vector<tablet_token_range> r1 = {{10, 20}, {30, 40}, {50, 60}};
        utils::chunked_vector<tablet_token_range> r2 = {{0, 100}};
        BOOST_REQUIRE(co_await count_finished_tablets(r1, r2) == 3);
    }
    {
        // Inputs are provided in random order, ensuring the internal sort works
        utils::chunked_vector<tablet_token_range> r1 = {{50, 60}, {10, 20}};
        utils::chunked_vector<tablet_token_range> r2 = {{50, 100}, {0, 40}};
        // r2 merges effectively to [0, 40] and [50, 100]
        // Both r1 items are covered
        BOOST_REQUIRE(co_await count_finished_tablets(r1, r2) == 2);
    }
    {
        utils::chunked_vector<tablet_token_range> r1 = {{10, 20}};
        utils::chunked_vector<tablet_token_range> r2_empty = {};
        utils::chunked_vector<tablet_token_range> r1_empty = {};
        utils::chunked_vector<tablet_token_range> r2 = {{0, 100}};

        BOOST_REQUIRE(co_await count_finished_tablets(r1, r2_empty) == 0);
        BOOST_REQUIRE(co_await count_finished_tablets(r1_empty, r2) == 0);
    }
}

// Two sketches of sets with a symmetric difference of d hashes; subtracting and
// peeling must list exactly the difference once the sketch has 2 cells per hash.
SEASTAR_TEST_CASE(test_row_hash_sketch_lists_difference) {
    std::mt19937_64 rng(1);
    for (size_t d : {0, 1, 3, 50, 500, 5000}) {
        for (int trial = 0; trial < 10; ++trial) {
            size_t cells = std::max<size_t>(256, 2 * d);
            auto a = repair_hash_sketch::with_cells(cells);
            auto b = repair_hash_sketch::with_cells(cells);
            for (int i = 0; i < 20000; ++i) {
                auto h = rng();
                a.add(h);
                b.add(h);
            }
            std::set<uint64_t> only_a, only_b;
            for (size_t i = 0; i < d; ++i) {
                auto h = rng();
                if (i % 2) {
                    a.add(h);
                    only_a.insert(h);
                } else {
                    b.add(h);
                    only_b.insert(h);
                }
            }
            a.subtract(b);
            auto diff = co_await repair_hash_sketch::decode(std::move(a));
            BOOST_REQUIRE(diff);
            BOOST_REQUIRE(std::set<uint64_t>(diff->added.begin(), diff->added.end()) == only_a);
            BOOST_REQUIRE(std::set<uint64_t>(diff->removed.begin(), diff->removed.end()) == only_b);
        }
    }
    co_return;
}

// A sketch far too small to peel still estimates the difference it holds, for
// hashes all on one side or on both sides. Relative deviation is about
// sqrt(2 / cells), 9% at 256 cells.
SEASTAR_TEST_CASE(test_row_hash_sketch_estimates_difference) {
    std::mt19937_64 rng(2);
    for (bool one_sided : {false, true}) {
        for (size_t d : {300, 1000, 10000, 100000}) {
            auto a = repair_hash_sketch::with_cells(256);
            auto b = repair_hash_sketch::with_cells(256);
            for (size_t i = 0; i < d; ++i) {
                (one_sided || i % 2 ? a : b).add(rng());
            }
            a.subtract(b);
            auto est = a.estimate_difference();
            BOOST_REQUIRE_GT(est, 0.7 * d);
            BOOST_REQUIRE_LT(est, 1.3 * d);
            BOOST_REQUIRE(!co_await repair_hash_sketch::decode(std::move(a)));
        }
    }
    co_return;
}

SEASTAR_TEST_CASE(test_row_hash_sketch_rejects_malformed) {
    auto s = repair_hash_sketch::with_cells(256);
    BOOST_REQUIRE(s.well_formed());
    BOOST_REQUIRE_EQUAL(s.cells(), 256);
    BOOST_REQUIRE_EQUAL(repair_hash_sketch::with_cells(5).cells(), 8);
    s.key_sums.pop_back();
    BOOST_REQUIRE(!s.well_formed());
    BOOST_REQUIRE(!co_await repair_hash_sketch::decode(std::move(s)));
    BOOST_REQUIRE(!co_await repair_hash_sketch::decode(repair_hash_sketch{}));
    BOOST_REQUIRE(!repair_hash_sketch{}.well_formed());
    // One cell per sub-table is not a sketch, and with_cells() never makes one.
    BOOST_REQUIRE_EQUAL(repair_hash_sketch::with_cells(1).cells(), 8);
    BOOST_REQUIRE(!(repair_hash_sketch{{0, 0, 0, 0}, {0, 0, 0, 0}, {0, 0, 0, 0}}).well_formed());
    // Counts without hashes: nothing is pure and the cells do not empty.
    auto bad = repair_hash_sketch::with_cells(256);
    for (size_t i = 0; i < bad.cells(); ++i) {
        bad.counts[i] = 1;
    }
    BOOST_REQUIRE(!co_await repair_hash_sketch::decode(std::move(bad)));
    co_return;
}

// A sketch folds into a smaller one of the same hashes, and is rebuilt exactly
// from that smaller one plus an extension; a mismatched extension is rejected.
SEASTAR_TEST_CASE(test_row_hash_sketch_extends) {
    std::mt19937_64 rng(4);
    for (size_t stride : {2, 3, 7}) {
        auto small = repair_hash_sketch::with_cells(256);
        auto big = repair_hash_sketch::with_cells(256 * stride);
        for (int i = 0; i < 20000; ++i) {
            auto h = rng();
            small.add(h);
            big.add(h);
        }
        auto folded = big.fold(256);
        BOOST_REQUIRE(folded.counts == small.counts && folded.key_sums == small.key_sums && folded.check_sums == small.check_sums);
        auto ext = co_await big.strip(256);
        BOOST_REQUIRE_EQUAL(ext.stride, stride);
        BOOST_REQUIRE_EQUAL(ext.partial.cells(), 256 * (stride - 1));
        auto grown = co_await repair_hash_sketch::extended(small, ext);
        BOOST_REQUIRE(grown);
        BOOST_REQUIRE(grown->counts == big.counts && grown->key_sums == big.key_sums && grown->check_sums == big.check_sums);
        BOOST_REQUIRE(!co_await repair_hash_sketch::extended(repair_hash_sketch::with_cells(512), ext));
        ext.stride = 1;
        BOOST_REQUIRE(!co_await repair_hash_sketch::extended(small, ext));
    }
    // The stride limit, with partials of the matching size.
    const auto max_stride = repair_hash_sketch_extension::max_stride;
    BOOST_REQUIRE_EQUAL(repair_sketch_extension_stride(256, std::numeric_limits<uint32_t>::max()), max_stride);
    auto base = repair_hash_sketch::with_cells(8);
    BOOST_REQUIRE(co_await repair_hash_sketch::extended(base, {max_stride, repair_hash_sketch::with_cells(8 * size_t(max_stride - 1))}));
    BOOST_REQUIRE(!co_await repair_hash_sketch::extended(base, {max_stride + 1, repair_hash_sketch::with_cells(8 * size_t(max_stride))}));
    co_return;
}

// Rebuilding a peer's set from its sketch: exact across a range of differences,
// and rejected on a wrong combined hash.
SEASTAR_TEST_CASE(test_decode_peer_row_hashes) {
    std::mt19937_64 rng(3);
    for (size_t d : {0, 1, 10, 100, 1000}) {
        for (int trial = 0; trial < 5; ++trial) {
            std::vector<repair_hash> rows;
            for (int i = 0; i < 5000; ++i) {
                rows.emplace_back(rng());
            }
            repair_hash_set reference(rows.begin(), rows.end());
            repair_hash_set peer = reference;
            for (size_t i = 0; i < d; ++i) {
                if (i % 2) {
                    peer.emplace(rng());
                } else {
                    peer.erase(rows[rng() % rows.size()]);
                }
            }
            auto sketch = repair_hash_sketch::with_cells(std::max<size_t>(256, 2 * d));
            repair_hash combined;
            for (auto& h : peer) {
                sketch.add(h.hash);
                combined.add(h);
            }
            auto wrong = combined;
            wrong.add(repair_hash(1));
            BOOST_REQUIRE(!co_await decode_peer_row_hashes(reference, sketch, wrong));
            size_t est = 0;
            auto decoded = co_await decode_peer_row_hashes(reference, std::move(sketch), combined, &est);
            BOOST_REQUIRE(decoded);
            BOOST_REQUIRE(decoded->hashes == peer);
            size_t expected = 0;
            for (auto& h : reference) {
                expected += !peer.contains(h);
            }
            for (auto& h : peer) {
                expected += !reference.contains(h);
            }
            BOOST_REQUIRE_EQUAL(decoded->diff_size, expected);
            if (d >= 100) {
                BOOST_REQUIRE_GT(est, expected * 7 / 10);
                BOOST_REQUIRE_LT(est, expected * 13 / 10);
            }
        }
    }
    // Malformed, and a difference far larger than the sketch.
    repair_hash_set reference;
    auto bad = repair_hash_sketch::with_cells(256);
    bad.key_sums.pop_back();
    BOOST_REQUIRE(!co_await decode_peer_row_hashes(reference, std::move(bad), repair_hash()));
    auto small = repair_hash_sketch::with_cells(256);
    repair_hash combined;
    for (int i = 0; i < 2000; ++i) {
        repair_hash h(rng());
        small.add(h.hash);
        combined.add(h);
    }
    size_t est = 0;
    BOOST_REQUIRE(!co_await decode_peer_row_hashes(reference, std::move(small), combined, &est));
    BOOST_REQUIRE_GT(est, 1400u);
    BOOST_REQUIRE_LT(est, 2600u);
}

// The size a history asks for is 1.5 cells per hash of its largest difference,
// in whole multiples of the smallest sketch, so that it folds to that one.
SEASTAR_TEST_CASE(test_row_hash_sketch_history_cells) {
    repair_sketch_history::pair_history h;
    BOOST_REQUIRE(!h.known());
    h.record(0);
    BOOST_REQUIRE(h.known());
    BOOST_REQUIRE_EQUAL(h.cells(), 256);
    h.record(500);
    BOOST_REQUIRE_EQUAL(h.cells(), 768);
    h.record(10);
    BOOST_REQUIRE_EQUAL(h.cells(), 768);
    h.record(512);
    BOOST_REQUIRE_EQUAL(h.cells(), 768);
    h.record(513);
    BOOST_REQUIRE_EQUAL(h.cells(), 1024);
    // The largest difference leaves after four more rounds.
    for (int i = 0; i < 4; ++i) {
        h.record(1);
    }
    BOOST_REQUIRE_EQUAL(h.cells(), 256);
    co_return;
}

// Followers of a round whose rows are given as sets of hashes. They answer sketch
// requests as repair_meta does, except where a test asks for something else.
class fake_row_hash_peers : public row_hash_peers {
public:
    repair_hash_set master;
    std::vector<repair_hash_set> followers;
    host_id_vector_replica_set ids;
    // Full lists sent, per follower.
    std::vector<int> lists;
    // Followers that send no sketch, or one with a missing cell.
    std::set<unsigned> declining;
    std::set<unsigned> malformed;
    // Followers that refuse to extend their sketch, or send wrong hashes in it.
    std::set<unsigned> refusing;
    std::set<unsigned> corrupting;
    std::vector<int> extensions;
    // Follower whose extension fails, before the others' are ready.
    std::optional<unsigned> failing;
    int extensions_in_flight = 0;
    // check_abort() throws once this many calls have passed.
    int checks_before_abort = std::numeric_limits<int>::max();

    explicit fake_row_hash_peers(size_t nr_followers)
        : followers(nr_followers)
        , lists(nr_followers)
        , extensions(nr_followers)
    {
        for (size_t i = 0; i < nr_followers; ++i) {
            ids.push_back(locator::host_id::create_random_id());
        }
    }

    static repair_hash combine(const repair_hash_set& rows) {
        repair_hash combined;
        for (auto& h : rows) {
            combined.add(h);
        }
        return combined;
    }

    static repair_hash_sketch sketch_of(const repair_hash_set& rows, size_t cells) {
        auto sketch = repair_hash_sketch::with_cells(cells);
        for (auto& h : rows) {
            sketch.add(h.hash);
        }
        return sketch;
    }

    future<repair_hash> get_own_combined_hash() override {
        co_return combine(master);
    }

    future<repair_hash_set> get_own_row_hashes() override {
        co_return master;
    }

    future<repair_sketch_response> get_combined_hash_and_sketch(unsigned node_idx, repair_sketch_request request) override {
        co_await yield();
        BOOST_REQUIRE(request.master_hash == combine(master));
        repair_sketch_response resp{combine(followers[node_idx])};
        if (resp.hash != request.master_hash && !declining.contains(node_idx)) {
            resp.sketch = sketch_of(followers[node_idx], request.cells);
            if (malformed.contains(node_idx)) {
                resp.sketch->key_sums.pop_back();
            }
        }
        co_return resp;
    }

    future<std::optional<repair_hash_sketch_extension>> get_sketch_extension(unsigned node_idx, uint32_t base_cells, uint32_t stride) override {
        ++extensions_in_flight;
        auto done = defer([this] () noexcept { --extensions_in_flight; });
        ++extensions[node_idx];
        co_await yield();
        if (failing == node_idx) {
            throw std::runtime_error("extension failed");
        }
        if (failing) {
            co_await sleep(std::chrono::milliseconds(10));
        }
        if (refusing.contains(node_idx)) {
            co_return std::nullopt;
        }
        auto ext = co_await sketch_of(followers[node_idx], size_t(base_cells) * stride).strip(base_cells);
        if (corrupting.contains(node_idx)) {
            ext.partial.key_sums[0] ^= 1;
        }
        co_return ext;
    }

    void check_abort() override {
        if (checks_before_abort-- <= 0) {
            throw abort_requested_exception();
        }
    }

    future<repair_hash> get_combined_hash(unsigned node_idx) override {
        co_await yield();
        co_return combine(followers[node_idx]);
    }

    future<repair_hash_set> get_full_row_hashes(unsigned node_idx) override {
        co_await yield();
        ++lists[node_idx];
        co_return followers[node_idx];
    }
};

// The rows of a round's followers and what is kept across rounds.
struct row_hash_provider_env {
    fake_row_hash_peers peers;
    table_id table = table_id(utils::make_random_uuid());
    locator::host_id master_id = locator::host_id::create_random_id();
    repair_sketch_history history;
    repair_sketch_counters counters;

    explicit row_hash_provider_env(size_t nr_followers)
        : peers(nr_followers)
    {}

    row_hash_provider make_provider() {
        return row_hash_provider(peers, peers.ids, row_hash_provider::sketch_params{table, master_id, history, counters});
    }

    // Runs a round, which must find every follower's rows and stream a list from
    // the followers in `lists` only.
    future<> run(std::set<unsigned> lists) {
        std::ranges::fill(peers.lists, 0);
        auto provider = make_provider();
        co_await provider.ask();
        co_await provider.recover();
        std::vector<repair_hash_set> rows(peers.followers.size());
        for (unsigned i = 0; i < rows.size(); ++i) {
            co_await provider.get_row_hashes(i, rows[i]);
            BOOST_REQUIRE(rows[i] == peers.followers[i]);
            BOOST_REQUIRE_EQUAL(peers.lists[i], lists.contains(i));
        }
    }
};

static void add_random_hashes(repair_hash_set& rows, size_t n, std::mt19937_64& rng) {
    for (size_t i = 0; i < n; ++i) {
        rows.emplace(rng());
    }
}

// Without sketches the provider hands out every follower's combined hash and
// full list.
SEASTAR_TEST_CASE(test_row_hash_provider_full_lists) {
    std::mt19937_64 rng(5);
    fake_row_hash_peers peers(2);
    add_random_hashes(peers.master, 100, rng);
    peers.followers = {peers.master, peers.master};
    add_random_hashes(peers.followers[1], 10, rng);
    row_hash_provider provider(peers, peers.ids);
    co_await provider.ask();
    auto combined = std::vector<repair_hash>{peers.combine(peers.master), peers.combine(peers.followers[0]), peers.combine(peers.followers[1])};
    BOOST_REQUIRE(provider.combined_hashes() == combined);
    for (unsigned i = 0; i < 2; ++i) {
        repair_hash_set rows;
        co_await provider.get_row_hashes(i, rows);
        BOOST_REQUIRE(rows == peers.followers[i]);
        BOOST_REQUIRE_EQUAL(peers.lists[i], 1);
    }
}

// Followers that decode, match the master, decline and send a malformed sketch:
// only the last two stream their list.
SEASTAR_TEST_CASE(test_row_hash_provider_sketches) {
    std::mt19937_64 rng(6);
    row_hash_provider_env env(4);
    add_random_hashes(env.peers.master, 5000, rng);
    for (unsigned i = 0; i < 4; ++i) {
        env.peers.followers[i] = env.peers.master;
        if (i != 1) {
            add_random_hashes(env.peers.followers[i], 20, rng);
            env.peers.followers[i].erase(env.peers.followers[i].begin());
        }
    }
    env.peers.declining = {2};
    env.peers.malformed = {3};
    co_await env.run({2, 3});
    BOOST_REQUIRE_EQUAL(env.counters.decoded_nr, 1);
    BOOST_REQUIRE_EQUAL(env.counters.in_sync_nr, 1);
    BOOST_REQUIRE_EQUAL(env.counters.declined_nr, 1);
    BOOST_REQUIRE_EQUAL(env.counters.fallback_nr, 1);
    // The differences were recorded whichever way they were measured, and none
    // for the follower that matched.
    for (unsigned i = 0; i < 4; ++i) {
        BOOST_REQUIRE_EQUAL(env.history.cells(env.table, env.peers.ids[i], env.master_id).has_value(), i != 1);
    }
}

// An abort during recovery stops it.
SEASTAR_TEST_CASE(test_row_hash_provider_abort) {
    std::mt19937_64 rng(7);
    row_hash_provider_env env(2);
    add_random_hashes(env.peers.master, 5000, rng);
    env.peers.followers = {env.peers.master, env.peers.master};
    add_random_hashes(env.peers.followers[0], 20, rng);
    add_random_hashes(env.peers.followers[1], 20, rng);
    env.peers.checks_before_abort = 1;
    auto provider = env.make_provider();
    co_await provider.ask();
    BOOST_REQUIRE_THROW(co_await provider.recover(), abort_requested_exception);
    BOOST_REQUIRE_EQUAL(env.counters.decoded_nr, 1);
}

// Differences too large for the first sketch: one follower's extended sketch
// decodes, one refuses to extend, and one's does not decode after two extensions.
SEASTAR_TEST_CASE(test_row_hash_provider_extension) {
    std::mt19937_64 rng(8);
    row_hash_provider_env env(3);
    add_random_hashes(env.peers.master, 5000, rng);
    for (auto& rows : env.peers.followers) {
        rows = env.peers.master;
        add_random_hashes(rows, 500, rng);
    }
    env.peers.refusing = {1};
    env.peers.corrupting = {2};
    co_await env.run({1, 2});
    BOOST_REQUIRE_EQUAL(env.peers.extensions[1], 1);
    BOOST_REQUIRE_EQUAL(env.peers.extensions[2], 2);
    BOOST_REQUIRE_EQUAL(env.counters.extended_nr, env.peers.extensions[0] + env.peers.extensions[2]);
    BOOST_REQUIRE_EQUAL(env.counters.decoded_nr, 1);
    BOOST_REQUIRE_EQUAL(env.counters.fallback_nr, 2);
}

// Neither an abort nor a failed extension leaves the other extensions running.
SEASTAR_TEST_CASE(test_row_hash_provider_extension_errors) {
    std::mt19937_64 rng(9);
    row_hash_provider_env env(3);
    add_random_hashes(env.peers.master, 5000, rng);
    for (auto& rows : env.peers.followers) {
        rows = env.peers.master;
        add_random_hashes(rows, 500, rng);
    }
    {
        // Past the check of each follower's first sketch and the first extension's.
        env.peers.checks_before_abort = 4;
        auto provider = env.make_provider();
        co_await provider.ask();
        BOOST_REQUIRE_THROW(co_await provider.recover(), abort_requested_exception);
        BOOST_REQUIRE_EQUAL(env.peers.extensions_in_flight, 0);
        BOOST_REQUIRE((env.peers.extensions == std::vector<int>{1, 0, 0}));
    }
    env.peers.checks_before_abort = std::numeric_limits<int>::max();
    env.peers.failing = 0;
    auto provider = env.make_provider();
    co_await provider.ask();
    BOOST_REQUIRE_THROW(co_await provider.recover(), std::runtime_error);
    BOOST_REQUIRE_EQUAL(env.peers.extensions_in_flight, 0);
    BOOST_REQUIRE((env.peers.extensions == std::vector<int>{2, 1, 1}));
}

// The master is stale and the followers agree: the second follower's sketch is
// peeled against the first's, and applied once the first is recovered. If it is
// not, both stream their list. A warm round decodes both from their sketches.
SEASTAR_TEST_CASE(test_row_hash_provider_pair) {
    std::mt19937_64 rng(10);
    row_hash_provider_env env(2);
    add_random_hashes(env.peers.master, 5000, rng);
    env.peers.followers[0] = env.peers.master;
    add_random_hashes(env.peers.followers[0], 500, rng);
    env.peers.followers[1] = env.peers.followers[0];
    add_random_hashes(env.peers.followers[1], 5, rng);

    env.peers.refusing = {0};
    co_await env.run({0, 1});
    BOOST_REQUIRE((env.peers.extensions == std::vector<int>{1, 0}));
    BOOST_REQUIRE_EQUAL(env.counters.fallback_nr, 2);
    BOOST_REQUIRE_EQUAL(env.counters.reference_hit_nr, 0);

    env.peers.refusing = {};
    env.history = {};
    env.counters = {};
    co_await env.run({});
    BOOST_REQUIRE_EQUAL(env.peers.extensions[1], 0);
    BOOST_REQUIRE_EQUAL(env.counters.decoded_nr, 2);
    BOOST_REQUIRE_EQUAL(env.counters.reference_hit_nr, 1);
    BOOST_REQUIRE_EQUAL(*env.history.cells(env.table, env.peers.ids[0], env.master_id), 768);
    BOOST_REQUIRE_EQUAL(*env.history.cells(env.table, env.peers.ids[1], env.master_id), 768);
    BOOST_REQUIRE_EQUAL(*env.history.cells(env.table, env.peers.ids[1], env.peers.ids[0]), 256);

    env.peers.extensions = {0, 0};
    env.counters = {};
    co_await env.run({});
    BOOST_REQUIRE((env.peers.extensions == std::vector<int>{0, 0}));
    BOOST_REQUIRE_EQUAL(env.counters.decoded_nr, 2);
    BOOST_REQUIRE_EQUAL(env.counters.reference_hit_nr, 1);
}

// The rows recovered for one follower measure a later one that streams its list,
// after they were handed out.
SEASTAR_TEST_CASE(test_row_hash_provider_history_after_list) {
    std::mt19937_64 rng(11);
    row_hash_provider_env env(2);
    add_random_hashes(env.peers.master, 5000, rng);
    env.peers.followers[0] = env.peers.master;
    add_random_hashes(env.peers.followers[0], 20, rng);
    env.peers.followers[1] = env.peers.followers[0];
    add_random_hashes(env.peers.followers[1], 600, rng);
    env.peers.declining = {1};
    co_await env.run({1});
    BOOST_REQUIRE_EQUAL(*env.history.cells(env.table, env.peers.ids[1], env.peers.ids[0]), 1024);
    BOOST_REQUIRE_EQUAL(*env.history.cells(env.table, env.peers.ids[1], env.master_id), 1024);
}

BOOST_AUTO_TEST_SUITE_END()
