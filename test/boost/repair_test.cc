/*
 * Copyright (C) 2022-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "replica/memtable.hh"
#include "readers/from_fragments.hh"
#include "mutation/collection_mutation.hh"
#include "mutation/counters.hh"
#include "schema/schema_builder.hh"
#include "types/map.hh"
#include "repair/hash.hh"
#include "repair/row.hh"
#include "repair/writer.hh"
#include "repair/reader.hh"
#include "repair/row_level.hh"
#include "test/lib/mutation_source_test.hh"
#include "test/lib/random_utils.hh"
#include "test/lib/simple_schema.hh"
#include "test/lib/cql_test_env.hh"
#include "service/storage_proxy.hh"
#include "test/lib/reader_concurrency_semaphore.hh"
#include <boost/lexical_cast.hpp>
#undef SEASTAR_TESTING_MAIN
#include <seastar/testing/test_case.hh>
#include <seastar/testing/thread_test_case.hh>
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

static future<> run_repair_reader_corruption_test(random_mutation_generator::compress compress, const sstring& expected_error_msg, sstring data_format) {
    cql_test_config cfg;
    cfg.test_sstable_data_format_default = std::move(data_format);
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
    }, cfg);
}

// These two tests expect the message of the chunk checksums of a native
// Data file, so they pin the native format.
SEASTAR_TEST_CASE(test_repair_reader_checksum_mismatch_compressed) {
    return run_repair_reader_corruption_test(
        random_mutation_generator::compress::yes,
        "failed checksum",
        "native"
    );
}

SEASTAR_TEST_CASE(test_repair_reader_checksum_mismatch_uncompressed) {
    return run_repair_reader_corruption_test(
        random_mutation_generator::compress::no,
        "failed checksum",
        "native"
    );
}

// The damage hits the header of the first page of a `mu_parquet` Data file, so
// the reader fails before it gets to the page checksum.
SEASTAR_TEST_CASE(test_repair_reader_checksum_mismatch_parquet) {
    return run_repair_reader_corruption_test(
        random_mutation_generator::compress::yes,
        "Parquet metadata is malformed",
        "parquet"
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
        BOOST_REQUIRE_EQUAL(row.size(), fmf_size + repair_row::overhead);

        // Test that mutation fragment memory is counted.
        repair_row row_with_mf{frozen_mf, std::nullopt, nullptr, std::nullopt, is_dirty_on_master::no, mf};
        BOOST_REQUIRE_EQUAL(row_with_mf.size(), fmf_size + mf->memory_usage() + repair_row::overhead);

        // Test that boundary memory is counted.
        repair_row row_with_boundary{frozen_mf, pos, dk_ptr, std::nullopt, is_dirty_on_master::no, nullptr};
        BOOST_REQUIRE_EQUAL(row_with_boundary.size(), fmf_size + dk_ptr->dk.external_memory_usage() + pos.external_memory_usage() + repair_row::overhead);
    });
}

// Fixed sizes of rows read from disk: they set round boundaries, which peers
// of different versions must agree on.
SEASTAR_THREAD_TEST_CASE(repair_row_size_from_disk_is_stable) {
    tests::reader_concurrency_semaphore_wrapper semaphore;
    reader_permit permit = semaphore.make_permit();
    simple_schema ss;
    schema_ptr s = ss.schema();
    const uint64_t seed = 42;
    using cases_t = std::vector<std::pair<mutation_fragment, size_t>>;
    auto check = [&] (const schema_ptr& s, const dht::decorated_key& pk, cases_t& cases) {
        repair_hasher hasher(seed, s);
        auto dk = make_lw_shared<const decorated_key_with_hash>(*s, pk, seed);
        for (auto& [mf, expected] : cases) {
            auto row = make_repair_row_from_disk(dk, hasher, *s, mutation_fragment(*s, permit, mf));
            BOOST_CHECK_EQUAL(row.size(), expected);
            // Frozen on demand: same bytes as freezing the fragment, same size as before freezing.
            row.freeze_for_send(*s);
            BOOST_CHECK_EQUAL(row.size(), expected);
            BOOST_CHECK(row.get_frozen_mutation().representation() == freeze(*s, mf).representation());
            // Frozen at read time, as node operations do: same size, same bytes.
            auto eager = make_repair_row_from_disk(dk, hasher, *s, mutation_fragment(*s, permit, mf), true);
            BOOST_CHECK_EQUAL(eager.size(), expected);
            BOOST_CHECK(eager.get_frozen_mutation().representation() == row.get_frozen_mutation().representation());
        }
    };

    cases_t cases;
    cases.emplace_back(mutation_fragment(*s, permit, partition_start(ss.make_pkey(0), ss.new_tombstone())), 140);
    cases.emplace_back(ss.make_static_row(permit, "static"), 150);
    cases.emplace_back(ss.make_row(permit, ss.make_ckey(0), "value"), 225);
    cases.emplace_back(ss.make_row(permit, ss.make_ckey(sstring(100, 'k')), sstring(1000, 'v')), 1418);
    cases.emplace_back(mutation_fragment(*s, permit, ss.make_range_tombstone(ss.make_ckey_range(1, 3))), 166);
    check(s, ss.make_pkey(0), cases);

    // Cells simple_schema lacks: TTL, collection, counter, and a value over 128 KiB (fragmented).
    auto s2 = schema_builder(this_smp_shard_count(), "ks", "cf2")
            .with_column("pk", int32_type, column_kind::partition_key)
            .with_column("ck", int32_type, column_kind::clustering_key)
            .with_column("v", bytes_type)
            .with_column("m", map_type_impl::get_instance(int32_type, utf8_type, true))
            .build();
    auto cs = schema_builder(this_smp_shard_count(), "ks", "cnt")
            .with_column("pk", int32_type, column_kind::partition_key)
            .with_column("ck", int32_type, column_kind::clustering_key)
            .with_column("c", counter_type)
            .build();
    auto pkey = [] (const schema& s) { return dht::decorate_key(s, partition_key::from_single_value(s, int32_type->decompose(0))); };
    auto row_with = [&] (const schema_ptr& sp, int ck, const char* col, atomic_cell_or_collection cell) {
        clustering_row cr(clustering_key::from_single_value(*sp, int32_type->decompose(ck)));
        cr.cells().apply(*sp, *sp->get_column_definition(col), std::move(cell));
        return mutation_fragment(*sp, permit, std::move(cr));
    };
    const auto expiry = gc_clock::time_point(gc_clock::duration(1'000'000));
    collection_mutation_writer w(tombstone(1, expiry));
    auto k1 = int32_type->decompose(1);
    auto k2 = int32_type->decompose(2);
    w.push_back(bytes_view(k1), atomic_cell::make_live(*utf8_type, 2, utf8_type->decompose(sstring("a")), atomic_cell::collection_member::yes));
    w.push_back(bytes_view(k2), atomic_cell::make_dead(2, expiry));
    counter_cell_builder cb;
    cb.add_shard(counter_shard(counter_id(utils::UUID(1, 1)), 5, 1));
    cb.add_shard(counter_shard(counter_id(utils::UUID(1, 2)), -4, 1));

    cases_t cases2;
    cases2.emplace_back(row_with(s2, 1, "v", atomic_cell::make_live(*bytes_type, 1, to_bytes("ttl"), expiry, std::chrono::seconds(3600))), 231);
    cases2.emplace_back(row_with(s2, 2, "m", std::move(w).finish()), 293);
    cases2.emplace_back(row_with(s2, 3, "v", atomic_cell::make_live(*bytes_type, 1, bytes(200 * 1024, int8_t('v')))), 205012);
    check(s2, pkey(*s2), cases2);
    cases_t cases3;
    cases3.emplace_back(row_with(cs, 1, "c", cb.build(1)), 284);
    check(cs, pkey(*cs), cases3);
}

SEASTAR_THREAD_TEST_CASE(repair_row_freezes_on_demand) {
    tests::reader_concurrency_semaphore_wrapper semaphore;
    reader_permit permit = semaphore.make_permit();
    simple_schema ss;
    schema_ptr s = ss.schema();
    repair_hasher hasher(0, s);
    auto dk = make_lw_shared<const decorated_key_with_hash>(*s, ss.make_pkey(0), 0);
    auto ck = ss.make_ckey(0);
    position_in_partition::equal_compare eq(*s);

    // Row read from disk: held off the permit and frozen once.
    auto mf = ss.make_row(permit, ck, "value");
    auto expected = freeze(*s, mf);
    const auto consumed = permit.consumed_resources().memory;
    auto row = make_repair_row_from_disk(dk, hasher, *s, mutation_fragment(*s, permit, mf));
    BOOST_REQUIRE_EQUAL(permit.consumed_resources().memory, consumed);
    BOOST_REQUIRE(eq(row.position(), position_in_partition::for_key(ck)));
    row.freeze_for_send(*s);
    BOOST_REQUIRE(!row.get_mutation_fragment_ptr());
    BOOST_REQUIRE(eq(row.position(), position_in_partition::for_key(ck)));
    BOOST_REQUIRE(row.get_frozen_mutation().representation() == expected.representation());
    // As copy_rows_from_working_row_buf_within_set_diff(): the next peer's copy reuses the frozen form.
    auto fm_data = (*row.get_frozen_mutation().representation().begin()).data();
    repair_row copy = row;
    row.freeze_for_send(*s);
    BOOST_REQUIRE((*row.get_frozen_mutation().representation().begin()).data() == fm_data);
    BOOST_REQUIRE(copy.get_frozen_mutation().representation() == expected.representation());

    // Row from a peer, built like to_repair_rows_list(): freeze_for_send() leaves it untouched.
    auto kept = make_lw_shared<mutation_fragment>(expected.unfreeze(*s, permit));
    repair_row dirty{freeze(*s, *kept), position_in_partition(kept->position()), dk, repair_hash(), is_dirty_on_master::yes, kept};
    fm_data = (*dirty.get_frozen_mutation().representation().begin()).data();
    dirty.freeze_for_send(*s);
    BOOST_REQUIRE(dirty.get_mutation_fragment_ptr() == kept);
    BOOST_REQUIRE((*dirty.get_frozen_mutation().representation().begin()).data() == fm_data);
}

// Packs rows into wire messages as put_row_diff does: copies for one of several peers, moves for a sole peer.
static repair_rows_on_wire pack_rows_on_wire(const schema& s, std::list<repair_row>& rows, bool msg_split, bool move) {
    repair_rows_on_wire out;
    rows_on_wire_builder builder(s, msg_split);
    for (repair_row& r : rows) {
        r.freeze_for_send(s);
        if (auto m = builder.add(r.get_dk_with_hash(), move ? r.take_frozen_mutation() : frozen_mutation_fragment(r.get_frozen_mutation()))) {
            out.push_back(std::move(*m));
        }
    }
    if (auto m = builder.finish()) {
        out.push_back(std::move(*m));
    }
    return out;
}

SEASTAR_THREAD_TEST_CASE(repair_rows_on_wire_builder_packs_rows) {
    tests::reader_concurrency_semaphore_wrapper semaphore;
    reader_permit permit = semaphore.make_permit();
    simple_schema ss;
    schema_ptr s = ss.schema();
    const uint64_t seed = 0;
    repair_hasher hasher(seed, s);
    auto pkeys = ss.make_pkeys(3);
    // Partition 0 has three ~100 KiB rows, so the 240 KiB message limit splits it after two.
    const std::vector<size_t> value_sizes[] = {{100 * 1024, 100 * 1024, 100 * 1024}, {1, 1, 1}, {1}};
    std::list<repair_row> rows;
    std::vector<frozen_mutation_fragment> expected;
    for (size_t p = 0; p < pkeys.size(); ++p) {
        auto dk = make_lw_shared<const decorated_key_with_hash>(*s, pkeys[p], seed);
        for (size_t c = 0; c < value_sizes[p].size(); ++c) {
            auto mf = ss.make_row(permit, ss.make_ckey(c), sstring(value_sizes[p][c], 'v'));
            expected.push_back(freeze(*s, mf));
            rows.push_back(make_repair_row_from_disk(dk, hasher, *s, std::move(mf)));
        }
    }
    // {partition, use_last_partition_key, fragments} per message.
    using shape = std::vector<std::tuple<size_t, bool, size_t>>;
    auto check = [&](const repair_rows_on_wire& msgs, const shape& want) {
        BOOST_REQUIRE_EQUAL(msgs.size(), want.size());
        auto exp = expected.begin();
        auto msg = msgs.begin();
        for (auto& [p, use_last, nr] : want) {
            BOOST_REQUIRE_EQUAL(msg->use_last_partition_key(), use_last);
            if (!use_last) {
                BOOST_REQUIRE(msg->get_key().equal(*s, pkeys[p].key()));
            }
            BOOST_REQUIRE_EQUAL(msg->get_mutation_fragments().size(), nr);
            for (auto& fm : msg->get_mutation_fragments()) {
                BOOST_REQUIRE(fm.representation() == (exp++)->representation());
            }
            ++msg;
        }
    };
    const shape split = {{0, false, 2}, {0, true, 1}, {1, false, 3}, {2, false, 1}};
    const shape unsplit = {{0, false, 3}, {1, false, 3}, {2, false, 1}};

    check(pack_rows_on_wire(*s, rows, false, false), unsplit);
    // Several peers: each gets its own copy and the rows stay intact for the next one.
    check(pack_rows_on_wire(*s, rows, true, false), split);
    auto msgs = pack_rows_on_wire(*s, rows, true, false);
    check(msgs, split);
    // The receiver rebuilds the same rows, in order.
    auto received = to_repair_rows_list(std::move(msgs), s, seed, repair_master::yes, permit, hasher).get();
    BOOST_REQUIRE_EQUAL(received.size(), rows.size());
    for (auto r = rows.begin(), rr = received.begin(); r != rows.end(); ++r, ++rr) {
        BOOST_REQUIRE(r->hash() == rr->hash());
    }
    // A sole peer takes the frozen rows: same messages, rows left empty.
    check(pack_rows_on_wire(*s, rows, true, true), split);
    for (auto& r : rows) {
        BOOST_REQUIRE_THROW(r.get_frozen_mutation(), std::runtime_error);
    }
}

SEASTAR_THREAD_TEST_CASE(row_diff_selector_selects_rows) {
    tests::reader_concurrency_semaphore_wrapper semaphore;
    reader_permit permit = semaphore.make_permit();
    simple_schema ss;
    schema_ptr s = ss.schema();
    const uint64_t seed = 0;
    repair_hasher hasher(seed, s);
    std::list<repair_row> rows;
    std::vector<repair_hash> hashes;
    for (const auto& pk : ss.make_pkeys(3)) {
        auto dk = make_lw_shared<const decorated_key_with_hash>(*s, pk, seed);
        for (int c = 0; c < 2; ++c) {
            rows.push_back(make_repair_row_from_disk(dk, hasher, *s, ss.make_row(permit, ss.make_ckey(c), "v")));
            hashes.push_back(rows.back().hash());
        }
    }
    // The second row of partition 1 and the first row of partition 2.
    const repair_hash_set set_diff{hashes[3], hashes[4]};
    auto check = [&] (const repair_hash_set& diff, bool needs_all_rows, bool uses_logstor, const std::vector<bool>& want, bool hash_conflict) {
        row_diff_selector selector(*s, rows, diff, needs_all_rows, uses_logstor);
        std::vector<bool> selected;
        for (auto it = rows.begin(); it != rows.end(); ++it) {
            selected.push_back(selector.select(it));
        }
        BOOST_REQUIRE(selected == want);
        BOOST_REQUIRE_EQUAL(selector.nr_selected(), size_t(std::ranges::count(want, true)));
        BOOST_REQUIRE_EQUAL(selector.hash_conflict(), hash_conflict);
    };
    check(set_diff, false, false, {false, false, false, true, true, false}, false);
    // Logstor gets whole partitions.
    check(set_diff, false, true, {false, false, true, true, true, true}, false);
    const std::vector<bool> all(rows.size(), true);
    for (bool uses_logstor : {false, true}) {
        check(repair_hash_set(hashes.begin(), hashes.end()), true, uses_logstor, all, false);
        // Fewer hashes than rows: some rows have the same hash.
        check(set_diff, true, uses_logstor, all, true);
    }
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

BOOST_AUTO_TEST_SUITE_END()
