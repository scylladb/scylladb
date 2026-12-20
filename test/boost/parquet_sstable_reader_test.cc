/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

// Tests of the reader of sstables with a Parquet Data file (version `mu_parquet`,
// sstables/parquet/sstable_reader.hh), and of the read side of the mapping
// (sstables/parquet/mapping_reader.hh).
//
// The mutation source conformance suite, and the other tests that loop over
// the sstable versions, cover the reader's contract. The tests here cover
// what they do not:
//
// - Random schemas and mutations, written with row defaults picked at
//   random, read back and compared with the input and with an `mt` sstable
//   written from the same mutations.
// - Reverse reads with random clustering slices, of random mutations and of
//   wide partitions with many range tombstones, compared with the in-memory
//   reversing reader over a forward read and with an `mt` sstable.
// - The I/O of a reverse read of a few rows of a wide partition, which is
//   bounded by those rows and not by the partition.
// - Damage to the Data file, which the reader reports as a malformed sstable.
// - Rows that break the decoding rules of mapping.hh, written leaf by leaf
//   with the codec writer, which the row decoder reports as corruption.
// - The size measures that the reader and the sstable report:
//   data_size(), read progress, and the key estimate.
// - Checksum validation: the checksums of the pages and the footer, and
//   the digest, and the digest check of whole-file streams.
// - Golden sstables, written by an earlier build, read and compared with
//   content that the test builds.

#include <filesystem>
#include <fstream>
#include <map>

#include <seastar/testing/on_internal_error.hh>
#include <seastar/testing/thread_test_case.hh>
#include <seastar/util/closeable.hh>
#include <seastar/util/defer.hh>

#include "mutation/mutation_rebuilder.hh"
#include "mutation/position_range_utils.hh"
#include "partition_slice_builder.hh"
#include "readers/combined.hh"
#include "readers/from_fragments.hh"
#include "readers/from_mutations.hh"
#include "readers/reversing.hh"
#include "schema/schema_builder.hh"
#include "sstables/file_writer.hh"
#include "sstables/metadata_collector.hh"
#include "sstables/parquet/file_summary.hh"
#include "sstables/parquet/file_verifier.hh"
#include "sstables/parquet/mapping_reader.hh"
#include "sstables/parquet/page_decoder.hh"
#include "sstables/parquet/reader.hh"
#include "sstables/parquet/sstable_reader.hh"
#include "sstables/parquet/stats.hh"
#include "sstables/parquet/sstable_writer.hh"
#include "sstables/compressor.hh"
#include "sstables/parquet/writer.hh"
#include "sstables/serialization_header_builder.hh"
#include "sstables/sstables.hh"
// The serialization header is a Statistics.db component, whose virtual
// write() needs the serialization templates.
#include "sstables/writer.hh"
#include "test/lib/eventually.hh"
#include "test/lib/log.hh"
#include "test/lib/memory_file.hh"
#include "test/lib/mutation_reader_assertions.hh"
#include "test/lib/mutation_source_test.hh"
#include "test/lib/random_schema.hh"
#include "test/lib/random_utils.hh"
#include "test/lib/simple_schema.hh"
#include "test/lib/sstable_test_env.hh"
#include "test/lib/sstable_utils.hh"
#include "types/list.hh"
#include "types/map.hh"
#include "types/set.hh"
#include "types/user.hh"
#include "utils/memory_data_sink.hh"

using namespace sstables;

namespace {

constexpr auto mu_parquet = sstable_version_types::mu_parquet;
constexpr auto mt = sstable_version_types::mt;

using tweak_config = std::function<void (sstable_writer_config&)>;

// The writer tunables that the tests vary: the defaults, and page sets and
// row groups so small that partitions have many index blocks and the file
// has many row groups and late columns.
const std::vector<std::pair<const char*, tweak_config>> configs = {
    {"default", [] (sstable_writer_config&) {}},
    {"tiny", [] (sstable_writer_config& cfg) {
        cfg.parquet_page_set_size = 1;
        cfg.parquet_min_page_size = 1;
        cfg.parquet_row_group_size = 1;
    }},
    {"small", [] (sstable_writer_config& cfg) {
        cfg.parquet_page_set_size = 512;
        cfg.parquet_min_page_size = 128;
        cfg.parquet_row_group_size = 4096;
    }},
};

shared_sstable write(test_env& env, schema_ptr s, const utils::chunked_vector<mutation>& muts, sstable_version_types v, tweak_config tweak = {}) {
    auto sst = env.make_sstable(s, v);
    auto cfg = env.manager().configure_writer("test");
    if (tweak) {
        tweak(cfg);
    }
    sst->write_components(make_mutation_reader_from_mutations(s, env.make_reader_permit(), muts), muts.size(), s, cfg, encoding_stats{}).get();
    sst->load(s->get_sharder()).get();
    return sst;
}

// Validates `sst` as the `validate` mode of scrub does, and returns the
// number of errors.
uint64_t validation_errors(test_env& env, shared_sstable sst) {
    abort_source abort;
    uint64_t reported = 0;
    const auto errors = sst->validate(env.make_reader_permit(), abort, [&] (sstring what) {
        ++reported;
        testlog.info("validation error: {}", what);
    }).get();
    BOOST_REQUIRE_EQUAL(errors, reported);
    return errors;
}

// Ranges of positions in the order of `s`, with bounds at random prefixes
// of `keys`, as the mutation source suite makes them.
std::vector<position_range> random_position_ranges(const schema& s, const std::vector<clustering_key_prefix>& keys, std::mt19937& engine) {
    std::vector<position_in_partition> positions;
    if (tests::random::get_bool(engine)) {
        positions.push_back(position_in_partition::before_all_clustered_rows());
    }
    for (const auto& k : keys) {
        const auto exploded = k.explode(s);
        if (exploded.empty()) {
            continue;
        }
        const auto tag = tests::random::get_int<int>(1, 3, engine);
        const auto prefix_size = tag == 2 ? exploded.size() : tests::random::get_int<size_t>(1, exploded.size(), engine);
        auto prefix = clustering_key_prefix::from_exploded(s, std::vector<bytes>(exploded.begin(), exploded.begin() + prefix_size));
        switch (tag) {
        case 1:
            positions.emplace_back(position_in_partition::before_clustering_row_tag_t{}, std::move(prefix));
            break;
        case 2:
            positions.emplace_back(position_in_partition::clustering_row_tag_t{}, std::move(prefix));
            break;
        default:
            positions.emplace_back(position_in_partition_view::after_all_prefixed(prefix));
            break;
        }
    }
    const auto subset_size = tests::random::get_int<size_t>(0, positions.size(), engine);
    positions = tests::random::random_subset<position_in_partition>(std::move(positions), subset_size, engine);
    std::ranges::sort(positions, position_in_partition::less_compare(s));
    positions.erase(std::unique(positions.begin(), positions.end(), position_in_partition::equal_compare(s)), positions.end());
    if (tests::random::get_bool(engine)) {
        positions.push_back(position_in_partition::after_all_clustered_rows());
    }
    std::vector<position_range> ranges;
    for (size_t i = 0; i + 1 < positions.size(); i += 2) {
        ranges.emplace_back(std::move(positions[i]), std::move(positions[i + 1]));
    }
    if (ranges.empty()) {
        ranges.emplace_back(position_in_partition::before_all_clustered_rows(), position_in_partition::after_all_clustered_rows());
    }
    return ranges;
}

// Clustering ranges in the order of the table, of a shape picked at random:
// the full partition, several ranges with bounds at prefixes, single rows,
// or ranges that start and end inside range tombstones.
query::clustering_row_ranges random_clustering_ranges(const schema& s, const utils::chunked_vector<mutation>& muts, std::mt19937& engine) {
    std::vector<clustering_key_prefix> row_keys;
    std::vector<range_tombstone> rts;
    for (const auto& m : muts) {
        for (const auto& r : m.partition().clustered_rows()) {
            row_keys.push_back(r.key());
        }
        for (const auto& rt : m.partition().row_tombstones()) {
            rts.push_back(rt.tombstone());
        }
    }
    const position_in_partition::less_compare less(s);
    std::vector<position_range> ranges;
    switch (tests::random::get_int<int>(0, 3, engine)) {
    case 0:
        break;
    case 1: {
        auto keys = row_keys;
        for (const auto& rt : rts) {
            keys.push_back(rt.start);
            keys.push_back(rt.end);
        }
        ranges = random_position_ranges(s, keys, engine);
        break;
    }
    case 2: {
        auto keys = tests::random::random_subset<clustering_key_prefix>(row_keys, std::min<size_t>(row_keys.size(), 4), engine);
        for (const auto& k : keys) {
            ranges.emplace_back(position_in_partition::before_key(k), position_in_partition(position_in_partition_view::after_all_prefixed(k)));
        }
        break;
    }
    default: {
        auto picked = tests::random::random_subset<range_tombstone>(rts, std::min<size_t>(rts.size(), 3), engine);
        for (const auto& rt : picked) {
            // Strictly inside the tombstone if possible.
            position_in_partition start(position_in_partition_view::after_all_prefixed(rt.start));
            position_in_partition end(rt.end_position());
            if (!less(start, end)) {
                start = position_in_partition(rt.position());
            }
            if (less(start, end)) {
                ranges.emplace_back(std::move(start), std::move(end));
            }
        }
        break;
    }
    }
    std::ranges::sort(ranges, less, [] (const position_range& r) -> position_in_partition_view { return r.start(); });
    query::clustering_row_ranges result;
    std::optional<position_in_partition> last_end;
    for (const auto& r : ranges) {
        if (last_end && less(r.start(), *last_end)) {
            continue;
        }
        if (auto cr = position_range_to_clustering_range(r, s)) {
            result.push_back(std::move(*cr));
            last_end = position_in_partition(r.end());
        }
    }
    if (result.empty()) {
        result.push_back(query::clustering_range::make_open_ended_both_sides());
    }
    return result;
}

std::vector<mutation> read_partitions(mutation_reader& rd) {
    std::vector<mutation> r;
    while (auto m = read_mutation_from_mutation_reader(rd).get()) {
        r.push_back(std::move(*m));
    }
    return r;
}

std::vector<mutation> read_all(mutation_reader rd) {
    auto close = deferred_close(rd);
    return read_partitions(rd);
}

void check_equal(const std::vector<mutation>& actual, const std::vector<mutation>& expected) {
    BOOST_REQUIRE_EQUAL(actual.size(), expected.size());
    for (size_t i = 0; i < actual.size(); ++i) {
        assert_that(actual[i]).is_equal_to(expected[i]);
    }
}

// Reads `sst` in reverse with random clustering slices, and compares the
// result with the in-memory reversing reader over a forward read of `sst`,
// and with a reverse read of `ref`, an `mt` sstable of the same mutations.
// Covers single-partition reads, multi-partition reads, and both kinds of
// fast-forwarding.
void check_reverse_reads(test_env& env, schema_ptr s, const utils::chunked_vector<mutation>& muts, shared_sstable ref, shared_sstable sst,
        std::mt19937& engine) {
    const auto rs = s->make_reversed();
    for (int i = 0; i < 4; ++i) {
        const auto fwd_slice = partition_slice_builder(*s).with_ranges(random_clustering_ranges(*s, muts, engine)).build();
        const auto rev_slice = query::reverse_slice(*s, fwd_slice);
        testlog.debug("reversed slice: {}", rev_slice);
        // The reversing reader may emit redundant range tombstone changes,
        // so it is compared by the mutations that it produces. So is a
        // multi-partition reverse read of `mt`, which goes through it too.
        // A single-partition reverse read of `mt` is native, and the
        // fragments must match exactly.
        auto check = [&] (const dht::partition_range& pr) {
            testlog.debug("partition range: {}", pr);
            auto permit = env.make_reader_permit();
            const auto actual = read_all(sst->make_reader(rs, permit, pr, rev_slice));
            check_equal(actual, read_all(make_reversing_reader(sst->make_reader(s, permit, pr, fwd_slice), permit.max_result_size())));
            if (pr.is_singular()) {
                compare_readers(*rs, ref->make_reader(rs, permit, pr, rev_slice), sst->make_reader(rs, permit, pr, rev_slice), true);
            } else {
                check_equal(actual, read_all(ref->make_reader(rs, permit, pr, rev_slice)));
            }
        };
        check(query::full_partition_range);
        for (const auto& m : muts) {
            check(dht::partition_range::make_singular(m.decorated_key()));
        }

        // fast_forward_to(partition_range): every other partition, one at a
        // time. The `mx` reader does not support it in reverse, so the
        // reference is the reversing reader over a forward read of `mt`.
        {
            // The ranges are not singular, because the `mx` reader of a
            // singular range does not support fast_forward_to() either.
            std::vector<dht::partition_range> ranges;
            for (size_t k = 0; k < muts.size(); k += 2) {
                std::optional<dht::partition_range::bound> end;
                if (k + 1 < muts.size()) {
                    end = dht::partition_range::bound(muts[k + 1].decorated_key(), false);
                }
                ranges.push_back(dht::partition_range(dht::partition_range::bound(muts[k].decorated_key(), true), std::move(end)));
            }
            auto permit = env.make_reader_permit();
            auto expected = make_reversing_reader(ref->make_reader(s, permit, ranges.front(), fwd_slice, nullptr,
                    streamed_mutation::forwarding::no, mutation_reader::forwarding::yes), permit.max_result_size());
            auto close_expected = deferred_close(expected);
            auto actual = sst->make_reader(rs, permit, ranges.front(), rev_slice, nullptr, streamed_mutation::forwarding::no, mutation_reader::forwarding::yes);
            auto close_actual = deferred_close(actual);
            for (size_t k = 0; k < ranges.size(); ++k) {
                if (k) {
                    expected.fast_forward_to(ranges[k]).get();
                    actual.fast_forward_to(ranges[k]).get();
                }
                check_equal(read_partitions(actual), read_partitions(expected));
            }
        }
    }

    // fast_forward_to(position_range), with ranges in the reversed order.
    std::vector<clustering_key_prefix> keys;
    for (const auto& m : muts) {
        for (const auto& r : m.partition().clustered_rows()) {
            keys.push_back(r.key());
        }
    }
    const auto rev_full_slice = query::reverse_slice(*s, s->full_slice());
    for (const auto& m : muts) {
        const auto fwd_ranges = random_position_ranges(*rs, keys, engine);
        const auto pr = dht::partition_range::make_singular(m.decorated_key());
        auto permit = env.make_reader_permit();
        // Forwarding may split range tombstones differently in equivalent
        // streams (see #9472), so the results are compared as mutations.
        const auto expected = forwardable_reader_to_mutation(
                ref->make_reader(rs, permit, pr, rev_full_slice, nullptr, streamed_mutation::forwarding::yes, mutation_reader::forwarding::no),
                fwd_ranges);
        const auto actual = forwardable_reader_to_mutation(
                sst->make_reader(rs, permit, pr, rev_full_slice, nullptr, streamed_mutation::forwarding::yes, mutation_reader::forwarding::no),
                fwd_ranges);
        assert_that(actual).is_equal_to(expected);
    }
}

// Writes `muts` as `mu_parquet` with the row defaults picked at random, and checks
// what the readers produce against the input and against `mt`.
void check_round_trip(test_env& env, schema_ptr s, const utils::chunked_vector<mutation>& muts, uint64_t seed) {
    auto ref = write(env, s, muts, mt);
    for (const auto& [name, tweak] : configs) {
        testlog.info("config: {}, row defaults seed: {}", name, seed);
        auto sst = write(env, s, muts, mu_parquet, [&, &tweak = tweak] (sstable_writer_config& cfg) {
            tweak(cfg);
            cfg.parquet_random_row_defaults_seed = seed;
        });

        {
            auto rd = assert_that(sst->make_reader(s, env.make_reader_permit(), query::full_partition_range, s->full_slice()));
            for (const auto& m : muts) {
                rd.produces(m);
            }
            rd.produces_end_of_stream();
        }
        {
            auto rd = assert_that(sst->make_full_scan_reader(s, env.make_reader_permit()));
            for (const auto& m : muts) {
                rd.produces(m);
            }
            rd.produces_end_of_stream();
        }

        compare_readers(*s,
                ref->make_reader(s, env.make_reader_permit(), query::full_partition_range, s->full_slice()),
                sst->make_reader(s, env.make_reader_permit(), query::full_partition_range, s->full_slice()),
                true);

        // Single-partition reads, which go through the index.
        for (const auto& m : muts) {
            const auto pr = dht::partition_range::make_singular(m.decorated_key());
            compare_readers(*s,
                    ref->make_reader(s, env.make_reader_permit(), pr, s->full_slice()),
                    sst->make_reader(s, env.make_reader_permit(), pr, s->full_slice()),
                    true);
        }

        // Validation finds no error in a valid sstable, also with many
        // row index blocks.
        BOOST_REQUIRE_EQUAL(validation_errors(env, sst), 0);

        std::mt19937 engine(seed);
        check_reverse_reads(env, s, muts, ref, sst, engine);
    }
}

// Expires a third of the cells. The expiry times fit the 32 bits of the
// `mx` format, so that the `mt` sstable keeps them.
tests::expiry_generator random_expiry_generator() {
    return [] (std::mt19937& engine, tests::timestamp_destination) -> std::optional<tests::expiry_info> {
        if (tests::random::get_int<int>(0, 2, engine)) {
            return std::nullopt;
        }
        return tests::expiry_info{
            .ttl = gc_clock::duration(tests::random::get_int<int32_t>(1, 1'000'000, engine)),
            .expiry_point = gc_clock::time_point(gc_clock::duration(tests::random::get_int<int64_t>(1, std::numeric_limits<int32_t>::max() - 1, engine))),
        };
    };
}

} // anonymous namespace

SEASTAR_THREAD_TEST_CASE(test_random_schemas_round_trip) {
    test_env::do_with_async([] (test_env& env) {
        for (int i = 0; i < 4; ++i) {
            const auto seed = tests::random::get_int<uint32_t>();
            testlog.info("seed: {}", seed);
            auto spec = tests::make_random_schema_specification(fmt::format("ks{}", i));
            auto random_schema = tests::random_schema{seed, *spec};
            testlog.debug("schema:\n{}", random_schema.cql());
            const auto all = tests::generate_random_mutations(seed, random_schema, tests::default_timestamp_generator(),
                    random_expiry_generator(), std::uniform_int_distribution<size_t>(1, 8),
                    std::uniform_int_distribution<size_t>(0, 32), std::uniform_int_distribution<size_t>(0, 8)).get();
            // The writer refuses an sstable whose partitions all belong to
            // another shard, so only the partitions of this shard are kept.
            const auto s = random_schema.schema();
            utils::chunked_vector<mutation> muts;
            for (const auto& m : all) {
                if (s->get_sharder().shard_for_reads(m.token()) == this_shard_id()) {
                    muts.push_back(m);
                }
            }
            if (muts.empty()) {
                testlog.info("no partition of this shard");
                continue;
            }
            check_round_trip(env, s, muts, seed);
        }
    }).get();
}

SEASTAR_THREAD_TEST_CASE(test_random_mutations_round_trip) {
    test_env::do_with_async([] (test_env& env) {
        for (auto counters : {random_mutation_generator::generate_counters::no, random_mutation_generator::generate_counters::yes}) {
            const auto seed = tests::random::get_int<uint32_t>();
            testlog.info("counters: {}, seed: {}", bool(counters), seed);
            random_mutation_generator gen(counters, local_shard_only::yes, random_mutation_generator::generate_uncompactable::no, seed);
            check_round_trip(env, gen.schema(), gen(6), seed);
        }
    }).get();
}

// A boolean partition key keeps its serialized byte. CQL accepts any byte in
// a boolean, and the token is a hash of the serialized key. A key read back
// as another byte would have another token than its position in the sstable.
SEASTAR_THREAD_TEST_CASE(test_boolean_partition_key_keeps_its_byte) {
    test_env::do_with_async([] (test_env& env) {
        auto s = schema_builder(this_smp_shard_count(), "ks", "boolean_key")
                .with_column("pk", boolean_type, column_kind::partition_key)
                .with_column("v", int32_type)
                .build();
        utils::chunked_vector<mutation> muts;
        for (const int8_t b : {0, 1, 2, -1}) {
            mutation m(s, partition_key::from_single_value(*s, bytes(1, b)));
            m.set_clustered_cell(clustering_key::make_empty(), "v", data_value(int32_t(b)), 1000);
            muts.push_back(std::move(m));
        }
        std::ranges::sort(muts, mutation_decorated_key_less_comparator());
        check_round_trip(env, s, muts, 0);
    }).get();
}

// An empty timeuuid is a valid list key. CQL writes one with
// SCYLLA_TIMEUUID_LIST_INDEX(blobAsTimeuuid(0x)).
SEASTAR_THREAD_TEST_CASE(test_empty_list_key) {
    test_env::do_with_async([] (test_env& env) {
        auto list_type = list_type_impl::get_instance(int32_type, true);
        auto s = schema_builder(this_smp_shard_count(), "ks", "empty_list_key")
                .with_column("pk", int32_type, column_kind::partition_key)
                .with_column("l", list_type)
                .build();
        const auto key = timeuuid_type->from_string("d2177dd0-eaa2-11de-a572-001b779c76e3");
        collection_mutation_writer l(tombstone{});
        l.push_back(managed_bytes(bytes()), atomic_cell::make_live(*int32_type, 1000, int32_type->decompose(7), atomic_cell::collection_member::yes));
        l.push_back(managed_bytes(key), atomic_cell::make_live(*int32_type, 1000, int32_type->decompose(8), atomic_cell::collection_member::yes));
        mutation m(s, partition_key::from_single_value(*s, int32_type->decompose(1)));
        m.set_clustered_cell(clustering_key::make_empty(), *s->get_column_definition("l"), std::move(l).finish());
        check_round_trip(env, s, {m}, 0);
    }).get();
}

// A column that the sstable has but the reading schema lacks. The read fails
// if the column has cells and was not dropped, because a compaction would
// lose them. It succeeds if the column has no cells, as for a read with the
// schema from before an ALTER TABLE ADD, and if the column was dropped.
// `mt` behaves the same in these cases.
SEASTAR_THREAD_TEST_CASE(test_column_missing_in_current_schema) {
    test_env::do_with_async([] (test_env& env) {
        auto v1 = schema_builder(this_smp_shard_count(), "ks", "missing_column")
                .with_column("pk", int32_type, column_kind::partition_key)
                .with_column("ck", int32_type, column_kind::clustering_key)
                .with_column("v", int32_type)
                .build();
        auto v2 = schema_builder(v1).with_column("x", int32_type).build();
        auto v3 = schema_builder(v2).remove_column("x", 2000).build();
        auto make = [&] (schema_ptr s, bool with_x) {
            mutation m(s, partition_key::from_single_value(*s, int32_type->decompose(1)));
            auto ck = clustering_key::from_single_value(*s, int32_type->decompose(1));
            m.set_clustered_cell(ck, *s->get_column_definition("v"), atomic_cell::make_live(*int32_type, 1000, int32_type->decompose(10)));
            if (with_x) {
                m.set_clustered_cell(ck, *s->get_column_definition("x"), atomic_cell::make_live(*int32_type, 1000, int32_type->decompose(20)));
            }
            return m;
        };
        for (const auto version : {mt, mu_parquet}) {
            testlog.info("version: {}", version);
            auto with_cells = write(env, v2, {make(v2, true)}, version);
            auto without_cells = write(env, v2, {make(v2, false)}, version);
            auto read = [&] (schema_ptr s, shared_sstable sst) {
                return assert_that(env.reusable_sst(s, sst).get()->make_full_scan_reader(s, env.make_reader_permit()));
            };
            BOOST_REQUIRE_THROW(read(v1, with_cells).produces_end_of_stream(), malformed_sstable_exception);
            read(v1, without_cells).produces(make(v1, false)).produces_end_of_stream();
            read(v3, with_cells).produces(make(v3, false)).produces_end_of_stream();
        }
    }).get();
}

// A forwarding read returns a range tombstone in every clustering range that
// it is forwarded to under the tombstone, also when the data range of the
// read ends between the tombstone's two bounds. The row cache reads like
// this: with a slice, and forwarded to each part of the slice that it does
// not hold.
SEASTAR_THREAD_TEST_CASE(test_forwarding_under_range_tombstone_open_across_index_blocks) {
    test_env::do_with_async([] (test_env& env) {
        simple_schema ss;
        auto s = ss.schema();

        // The bounds are 10 and 20 for the sake of the trie index. It splits
        // the keys between two index blocks at a short key prefix, not at an
        // exact key, and only a read before the split reaches the bug. Keys
        // 14 to 16 are before it. With bounds 0 and 4, keys 1 to 3 are after it.
        mutation m(s, ss.make_pkey());
        ss.delete_range(m, ss.make_ckey_range(10, 20));

        // One index block per fragment, so that a block starts between the
        // two bounds of the tombstone.
        auto sst = write(env, s, {m}, mu_parquet, [] (sstable_writer_config& cfg) {
            cfg.parquet_page_set_size = 1;
            cfg.parquet_min_page_size = 1;
            cfg.parquet_row_group_size = 1;
        });

        const auto pr = dht::partition_range::make_singular(m.decorated_key());
        const auto slice = partition_slice_builder(*s).with_range(ss.make_ckey_range(14, 16)).build();
        // [14, 15) and [15, 16].
        const std::vector<position_range> fwd_ranges = {
            position_range(position_in_partition::before_key(ss.make_ckey(14)), position_in_partition::before_key(ss.make_ckey(15))),
            position_range(position_in_partition::before_key(ss.make_ckey(15)), position_in_partition::after_key(*s, ss.make_ckey(16))),
        };
        auto rd = sst->make_reader(s, env.make_reader_permit(), pr, slice, nullptr, streamed_mutation::forwarding::yes);
        assert_that(forwardable_reader_to_mutation(std::move(rd), fwd_ranges)).is_equal_to(m, slice.row_ranges(*s, m.key()));
    }).get();
}

// A read counts the range tombstone changes that it reads in the
// range_tombstone_reads metric, as a read of the native format counts its
// range tombstone markers.
SEASTAR_THREAD_TEST_CASE(test_range_tombstone_reads_are_counted) {
    test_env::do_with_async([] (test_env& env) {
        simple_schema ss;
        auto s = ss.schema();

        // Three changes: the start at 1, the boundary at 5, and the end at 9.
        mutation m(s, ss.make_pkey());
        ss.delete_range(m, query::clustering_range::make({ss.make_ckey(1)}, {{ss.make_ckey(5), false}}));
        ss.delete_range(m, ss.make_ckey_range(5, 9));
        ss.add_row(m, ss.make_ckey(7), "value");

        auto count = [&] (sstable_version_types v, bool full_scan) {
            auto sst = write(env, s, {m}, v);
            const auto before = sstables_stats::get_shard_stats().range_tombstone_reads;
            auto rd = full_scan
                    ? sst->make_full_scan_reader(s, env.make_reader_permit())
                    : sst->make_reader(s, env.make_reader_permit(), query::full_partition_range, s->full_slice());
            auto close = deferred_close(rd);
            while (rd().get()) {}
            return sstables_stats::get_shard_stats().range_tombstone_reads - before;
        };
        for (const bool full_scan : {false, true}) {
            BOOST_REQUIRE_EQUAL(count(sstable_version_types::mu, full_scan), 3);
            BOOST_REQUIRE_EQUAL(count(mu_parquet, full_scan), 3);
        }
    }).get();
}

namespace {

// Writes an sstable with several row groups, flips one byte of its Data
// file, and checks that a full read raises the malformed sstable error.
// `offset` picks the byte from the summary of the file.
void check_damage_is_detected(std::function<uint64_t (const parquet::file_summary&)> offset) {
    test_env::do_with_async([&] (test_env& env) {
        simple_schema ss(simple_schema::with_static::yes);
        auto s = ss.schema();
        utils::chunked_vector<mutation> muts;
        for (const auto& pk : ss.make_pkeys(4)) {
            mutation m(s, pk);
            ss.add_static_row(m, "static");
            for (int i = 0; i < 200; ++i) {
                ss.add_row(m, ss.make_ckey(i), fmt::format("value {} {}", i, tests::random::get_sstring(16)));
            }
            muts.push_back(std::move(m));
        }
        auto sst = write(env, s, muts, mu_parquet, [] (sstable_writer_config& cfg) {
            cfg.parquet_page_set_size = 1024;
            cfg.parquet_min_page_size = 256;
            cfg.parquet_row_group_size = 4096;
        });
        BOOST_REQUIRE_GT(sst->get_parquet_file_summary().row_groups(), 1);
        const uint64_t at = offset(sst->get_parquet_file_summary());
        testlog.info("flipping the byte at offset {}", at);

        {
            std::fstream f(sstables::test(sst).filename(component_type::Data).native(), std::ios::in | std::ios::out | std::ios::binary);
            BOOST_REQUIRE(f);
            f.seekg(at);
            char c;
            f.read(&c, 1);
            c ^= 0x5a;
            f.seekp(at);
            f.write(&c, 1);
            BOOST_REQUIRE(f);
        }

        // Opening the sstable may read the first and the last rows, so the
        // error may come from the open already. A fresh sstable object has
        // empty caches.
        auto read_all = [&] (bool full_scan) {
            auto damaged = env.reusable_sst(s, sst).get();
            auto rd = full_scan
                    ? damaged->make_full_scan_reader(s, env.make_reader_permit())
                    : damaged->make_reader(s, env.make_reader_permit(), query::full_partition_range, s->full_slice());
            auto close = deferred_close(rd);
            while (rd().get()) {}
        };
        BOOST_REQUIRE_THROW(read_all(true), malformed_sstable_exception);
        BOOST_REQUIRE_THROW(read_all(false), malformed_sstable_exception);
    }).get();
}

} // anonymous namespace

SEASTAR_THREAD_TEST_CASE(test_damaged_page) {
    // Bytes spread over the chunks of the first and the last row group,
    // which hit page headers and page bodies.
    for (int i = 1; i < 8; ++i) {
        check_damage_is_detected([i] (const parquet::file_summary& summary) {
            return summary.region_start(0) + summary.region_size(0) * i / 8;
        });
        check_damage_is_detected([i] (const parquet::file_summary& summary) {
            const uint32_t g = summary.row_groups() - 1;
            return summary.region_start(g) + summary.region_size(g) * i / 8;
        });
    }
}

SEASTAR_THREAD_TEST_CASE(test_damaged_offset_index) {
    for (int i = 0; i < 8; ++i) {
        check_damage_is_detected([i] (const parquet::file_summary& summary) {
            const auto& g = summary.row_group(0);
            return g.offset_index_offset + g.offset_index_length * i / 8;
        });
    }
}

namespace {

uint64_t count_rows(test_env& env, shared_sstable sst) {
    auto s = sst->get_schema();
    auto rd = sst->make_reader(s, env.make_reader_permit(), query::full_partition_range, s->full_slice());
    auto close = deferred_close(rd);
    uint64_t rows = 0;
    while (auto mf = rd().get()) {
        rows += mf->is_clustering_row();
    }
    return rows;
}

} // anonymous namespace

// The footer summary is read once, and a load from foreign_sstable_open_info
// reuses it: on the same shard, as resharding does, and on another shard.
SEASTAR_THREAD_TEST_CASE(test_load_from_open_info) {
    test_env::do_with_async([] (test_env& env) {
        simple_schema ss;
        auto s = ss.schema();
        utils::chunked_vector<mutation> muts;
        for (const auto& pk : ss.make_pkeys(4)) {
            mutation m(s, pk);
            for (int i = 0; i < 10; ++i) {
                ss.add_row(m, ss.make_ckey(i), "value");
            }
            muts.push_back(std::move(m));
        }
        auto src = write(env, s, muts, mu_parquet);
        const auto* summary = &src->get_parquet_file_summary();

        auto dst = env.make_sstable(s, src->generation(), mu_parquet);
        dst->load(src->get_open_info().get()).get();
        BOOST_REQUIRE_EQUAL(&dst->get_parquet_file_summary(), summary);
        BOOST_REQUIRE_EQUAL(count_rows(env, dst), 40);

        if (smp::count < 2) {
            testlog.warn("The load on another shard is not tested, because there is only one shard");
            return;
        }
        const sstring dir = env.tempdir().path().native();
        smp::submit_to(1, [dir, info = src->get_open_info().get(), generation = src->generation(), summary] () mutable {
            return test_env::do_with_async([&] (test_env& env) {
                simple_schema ss;
                auto sst = env.make_sstable(ss.schema(), dir, generation, mu_parquet);
                sst->load(std::move(info)).get();
                BOOST_REQUIRE_EQUAL(&sst->get_parquet_file_summary(), summary);
                BOOST_REQUIRE_EQUAL(count_rows(env, sst), 40);
            });
        }).get();
    }).get();
}

namespace {

namespace pq = sstables::parquet;

// A file with one row, written leaf by leaf with the codec writer, so that
// the row can break the rules that the mapping writer follows. The row
// starts a partition. Then the row decoder decodes it as the sstable reader
// does.
class raw_row {
    schema_ptr _s;
    serialization_header _header;
    pq::table_mapping _mapping;
    memory_data_sink_buffers _bufs;
    file_writer _fw;
    pq::writer _w;
public:
    raw_row()
        : _s(schema_builder(this_smp_shard_count(), "ks", "raw")
                .with_column("pk", int32_type, column_kind::partition_key)
                .with_column("c1", int32_type, column_kind::clustering_key)
                .with_column("c2", int32_type, column_kind::clustering_key)
                .with_column("s", int32_type, column_kind::static_column)
                .with_column("v", int32_type)
                .with_column("st", set_type_impl::get_instance(int32_type, true))
                .build())
        , _header(make_serialization_header(*_s, encoding_stats{}))
        , _mapping(pq::table_mapping::from_header(_header, pq::key_parquet_names(*_s)))
        , _fw(data_sink(std::make_unique<memory_data_sink>(_bufs)))
        , _w(_fw, _mapping.get_schema(), pq::writer_config{})
    {
        _w.append(_mapping.partition_key()[0].value, int32_t(1));
    }

    const pq::table_mapping& mapping() const { return _mapping; }
    const pq::row_columns& row() const { return _mapping.row(); }
    const pq::cell_columns& cell(std::string_view name) const {
        for (const auto* columns : {&_mapping.static_columns(), &_mapping.regular_columns()}) {
            for (const auto& c : *columns) {
                if (c.parquet_name == name) {
                    return c;
                }
            }
        }
        throw std::invalid_argument(fmt::format("no column {}", name));
    }
    uint16_t max_def(pq::column_id c) const { return _mapping.get_schema().get_column(c).max_def; }

    template <typename T>
    void set(pq::column_id c, T v) {
        _w.append(c, v);
    }
    template <typename T>
    void set_element(pq::column_id c, uint16_t rep, T v) {
        _w.append(c, pq::levels{.rep = rep, .def = max_def(c)}, v);
    }
    void row_kind(pq::fragment_kind k) {
        set(row().kind, int32_t(k));
    }
    void clustering_key() {
        set(_mapping.clustering_key()[0].value, int32_t(1));
        set(_mapping.clustering_key()[1].value, int32_t(2));
    }

    // Ends the row and the file, and decodes the row.
    void decode() {
        _w.end_row();
        _w.finish(pq::file_key_value_metadata());
        _fw.close();
        std::string data;
        for (const auto& b : _bufs.buffers()) {
            data.append(b.get(), b.size());
        }
        const uint64_t size = data.size();
        auto [f, impl] = tests::make_memory_file(std::move(data));
        const auto summary = pq::read_file_summary(f, size, std::nullopt).get();
        const auto opened = pq::open_mapping(_header, summary);
        column_translation ct;
        const pq::read_plan plan(opened, summary, *_s, ct.get_for_schema(*_s, _header, sstable_enabled_features{}, sstable_version_types::mu_parquet));
        logalloc::region region;
        ::lru lru_list;
        pq::metadata_cache_stats cache_stats;
        pq::metadata_cache cache(region, lru_list, cache_stats);
        pq::reader r(f, summary, cache, plan.projection());
        auto close = deferred_close(r);
        pq::row_decoder d(*_s, plan, r, pq::read_direction::forward);
        d.position(0).get();
        BOOST_REQUIRE(d.starts_partition());
        d.decode_partition_key();
        d.decode_partition_tombstone();
        switch (d.kind()) {
        case pq::fragment_kind::none:
            d.check_none_row();
            break;
        case pq::fragment_kind::static_row:
            d.decode_static_row();
            break;
        case pq::fragment_kind::clustering_row:
        case pq::fragment_kind::clustering_row_with_marker: {
            clustering_row cr(d.decode_clustering_key());
            d.decode_clustering_row(cr);
            break;
        }
        default:
            d.decode_bound();
            break;
        }
    }
};

void check_corrupt(std::string_view what, std::function<void (raw_row&)> write) {
    testlog.info("{}", what);
    raw_row r;
    write(r);
    BOOST_REQUIRE_EXCEPTION(r.decode(), malformed_sstable_exception, [] (const malformed_sstable_exception& e) {
        testlog.info("error: {}", e.what());
        return true;
    });
}

} // anonymous namespace

SEASTAR_THREAD_TEST_CASE(test_valid_raw_rows) {
    // The harness decodes rows that follow the rules.
    raw_row none;
    none.row_kind(pq::fragment_kind::none);
    none.decode();

    raw_row cr;
    cr.row_kind(pq::fragment_kind::clustering_row);
    cr.set(cr.row().ts, int64_t(10));
    cr.clustering_key();
    cr.set(cr.cell("v").value, int32_t(5));
    cr.decode();

    raw_row bound;
    bound.row_kind(pq::fragment_kind::incl_start);
    bound.set(bound.row().ts, int64_t(10));
    bound.set(bound.row().tomb_deletion_time, int64_t(100));
    bound.decode();
}

SEASTAR_THREAD_TEST_CASE(test_corrupt_rows) {
    using k = pq::fragment_kind;
    check_corrupt("a row without a kind", [] (raw_row& r) {
        r.set(r.row().ts, int64_t(10));
    });
    check_corrupt("a kind out of range", [] (raw_row& r) {
        r.set(r.row().kind, int32_t(8));
    });
    check_corrupt("a clustering row without a timestamp", [] (raw_row& r) {
        r.row_kind(k::clustering_row);
        r.clustering_key();
    });
    check_corrupt("a row of kind none with a timestamp", [] (raw_row& r) {
        r.row_kind(k::none);
        r.set(r.row().ts, int64_t(10));
    });
    check_corrupt("a row of kind none with a cell", [] (raw_row& r) {
        r.row_kind(k::none);
        r.set(r.cell("v").value, int32_t(5));
    });
    check_corrupt("a TTL without an expiry", [] (raw_row& r) {
        r.row_kind(k::clustering_row);
        r.set(r.row().ts, int64_t(10));
        r.clustering_key();
        r.set(r.row().ttl, int32_t(10));
    });
    check_corrupt("a TTL of zero", [] (raw_row& r) {
        r.row_kind(k::clustering_row);
        r.set(r.row().ts, int64_t(10));
        r.clustering_key();
        r.set(r.row().ttl, int32_t(0));
        r.set(r.row().expiry, int64_t(1000));
    });
    check_corrupt("a row tombstone timestamp without a deletion time", [] (raw_row& r) {
        r.row_kind(k::clustering_row);
        r.set(r.row().ts, int64_t(10));
        r.clustering_key();
        r.set(r.row().tomb_ts, int64_t(1));
    });
    check_corrupt("a partition tombstone without a deletion time", [] (raw_row& r) {
        r.row_kind(k::none);
        r.set(r.row().partition_tomb_ts, int64_t(1));
    });
    check_corrupt("a marker deletion time without a marker", [] (raw_row& r) {
        r.row_kind(k::clustering_row);
        r.set(r.row().ts, int64_t(10));
        r.clustering_key();
        r.set(r.row().marker_deletion_time, int64_t(100));
    });
    check_corrupt("a clustering key component after a null one", [] (raw_row& r) {
        r.row_kind(k::incl_start);
        r.set(r.row().ts, int64_t(10));
        r.set(r.row().tomb_deletion_time, int64_t(100));
        r.set(r.mapping().clustering_key()[1].value, int32_t(2));
    });
    check_corrupt("a clustering row with a partial key", [] (raw_row& r) {
        r.row_kind(k::clustering_row);
        r.set(r.row().ts, int64_t(10));
        r.set(r.mapping().clustering_key()[0].value, int32_t(1));
    });
    check_corrupt("a static row with a clustering key", [] (raw_row& r) {
        r.row_kind(k::static_row);
        r.set(r.row().ts, int64_t(10));
        r.clustering_key();
        r.set(r.cell("s").value, int32_t(5));
    });
    check_corrupt("a static row with a regular cell", [] (raw_row& r) {
        r.row_kind(k::static_row);
        r.set(r.row().ts, int64_t(10));
        r.set(r.cell("v").value, int32_t(5));
    });
    check_corrupt("a range tombstone bound without a deletion time", [] (raw_row& r) {
        r.row_kind(k::excl_end);
        r.set(r.row().ts, int64_t(10));
    });
    check_corrupt("a range tombstone bound with a cell", [] (raw_row& r) {
        r.row_kind(k::incl_start);
        r.set(r.row().ts, int64_t(10));
        r.set(r.row().tomb_deletion_time, int64_t(100));
        r.set(r.cell("v").value, int32_t(5));
    });
    check_corrupt("a dead cell with a value", [] (raw_row& r) {
        r.row_kind(k::clustering_row);
        r.set(r.row().ts, int64_t(10));
        r.clustering_key();
        r.set(r.cell("v").value, int32_t(5));
        r.set(r.cell("v").meta.deletion_time, int64_t(100));
    });
    check_corrupt("cell metadata without a cell", [] (raw_row& r) {
        r.row_kind(k::clustering_row);
        r.set(r.row().ts, int64_t(10));
        r.clustering_key();
        r.set(r.cell("v").meta.ts, int64_t(1));
    });
    check_corrupt("an expiry on a cell that does not expire", [] (raw_row& r) {
        r.row_kind(k::clustering_row);
        r.set(r.row().ts, int64_t(10));
        r.clustering_key();
        r.set(r.cell("v").value, int32_t(5));
        r.set(*r.cell("v").meta.expiry, int64_t(1000));
    });
    check_corrupt("an expiring cell without an expiry", [] (raw_row& r) {
        r.row_kind(k::clustering_row);
        r.set(r.row().ts, int64_t(10));
        r.clustering_key();
        r.set(r.cell("v").value, int32_t(5));
        r.set(*r.cell("v").meta.ttl, int32_t(10));
    });
    check_corrupt("a metadata list longer than the elements", [] (raw_row& r) {
        r.row_kind(k::clustering_row);
        r.set(r.row().ts, int64_t(10));
        r.clustering_key();
        const auto& st = r.cell("st");
        r.set_element(st.value, 0, int32_t(1));
        r.set_element(st.meta.ts, 0, int64_t(1));
        r.set_element(st.meta.ts, 1, int64_t(2));
    });
    check_corrupt("a collection tombstone timestamp without a deletion time", [] (raw_row& r) {
        r.row_kind(k::clustering_row);
        r.set(r.row().ts, int64_t(10));
        r.clustering_key();
        r.set(*r.cell("st").tomb_ts, int64_t(1));
    });
}

namespace {

// A copy of `s` whose top-level fields are `top_level`, in this order.
// Returns the copy, and the column id in the copy of each column of `s`.
// With `always_present` false, no column of the copy is always present.
std::pair<pq::schema, std::vector<pq::column_id>> reorder(const pq::schema& s, const std::vector<pq::node_id>& top_level, bool always_present = true) {
    pq::schema r;
    std::vector<pq::column_id> ids(s.columns());
    std::function<void (pq::node_id, pq::node_id)> copy = [&] (pq::node_id from, pq::node_id parent) {
        const auto& n = s.get_node(from);
        if (n.column) {
            const auto& c = s.get_column(*n.column);
            ids[*n.column] = r.add_column(parent, n.name, *n.repetition, c.type, pq::column_options{.type_length = c.type_length,
                    .converted = n.converted, .logical = n.logical, .always_present = always_present && c.always_present});
            return;
        }
        const auto g = r.add_group(parent, n.name, *n.repetition, n.converted, n.logical);
        for (auto child : n.children) {
            copy(child, g);
        }
    };
    for (auto u : top_level) {
        copy(u, pq::schema::root);
    }
    return {std::move(r), std::move(ids)};
}

} // anonymous namespace

// The reader matches the leaves of a file by their paths. The key columns
// come first, and the other top-level fields may come in any order, which
// the writer picks from the row groups in which they first get content.
SEASTAR_THREAD_TEST_CASE(test_open_mapping_matches_leaves_by_path) {
    auto s = schema_builder(this_smp_shard_count(), "ks", "t")
            .with_column("pk", int32_type, column_kind::partition_key)
            .with_column("ck", int32_type, column_kind::clustering_key)
            .with_column("v", int32_type)
            .with_column("w", utf8_type)
            .build();
    const auto header = make_serialization_header(*s, encoding_stats{});
    const auto m = pq::table_mapping::from_header(header, pq::key_parquet_names(*s));
    const auto& ms = m.get_schema();
    const auto& units = ms.get_node(pq::schema::root).children;
    const auto& v = m.regular_columns()[0];
    const auto& w = m.regular_columns()[1];
    BOOST_REQUIRE_EQUAL(v.parquet_name, "v");

    // Writes one clustering row with the schema `fs`, and opens the mapping.
    auto open = [&] (const pq::schema& fs, const std::vector<pq::column_id>& ids, std::function<void (pq::writer&)> extra = {}) {
        memory_data_sink_buffers bufs;
        file_writer fw(data_sink(std::make_unique<memory_data_sink>(bufs)));
        pq::writer wr(fw, fs, pq::writer_config{});
        wr.append(ids[m.partition_key()[0].value], int32_t(1));
        wr.append(ids[m.clustering_key()[0].value], int32_t(2));
        wr.append(ids[m.row().kind], int32_t(pq::fragment_kind::clustering_row));
        wr.append(ids[m.row().ts], int64_t(10));
        wr.append(ids[v.value], int32_t(3));
        wr.append(ids[w.meta.deletion_time], int64_t(20));
        if (extra) {
            extra(wr);
        }
        wr.end_row();
        wr.finish(pq::file_key_value_metadata());
        fw.close();
        std::string data;
        for (const auto& b : bufs.buffers()) {
            data.append(b.get(), b.size());
        }
        const uint64_t size = data.size();
        auto [f, impl] = tests::make_memory_file(std::move(data));
        auto summary = pq::read_file_summary(f, size, std::nullopt).get();
        auto opened = pq::open_mapping(header, summary);
        return std::make_pair(std::move(summary), std::move(opened));
    };

    // The keys, then the other top-level fields in reverse.
    std::vector<pq::node_id> order(units.begin(), units.begin() + 2);
    order.insert(order.end(), units.rbegin(), units.rend() - 2);
    const auto [fs, ids] = reorder(ms, order);
    const auto [summary, opened] = open(fs, ids);
    std::vector<std::string> paths;
    for (pq::leaf_index l = 0; l < summary.columns().size(); ++l) {
        paths.push_back(fmt::format("{}", fmt::join(summary.column(l).path, ".")));
    }
    BOOST_REQUIRE_EQUAL(fmt::format("{}", fmt::join(paths, " ")), "pk ck _scylla_deletion_time_w _scylla_ts _scylla_kind v");
    for (const auto c : {m.partition_key()[0].value, m.clustering_key()[0].value, m.row().kind, m.row().ts, v.value, w.meta.deletion_time}) {
        BOOST_REQUIRE(opened.leaves[c]);
        BOOST_REQUIRE(summary.column(*opened.leaves[c]).path == ms.path(c));
    }
    BOOST_REQUIRE(!opened.leaves[w.value]);
    BOOST_REQUIRE(!opened.leaves[m.row().ttl]);

    auto require_malformed = [] (std::string_view what, std::function<void ()> f) {
        testlog.info("{}", what);
        BOOST_REQUIRE_EXCEPTION(f(), malformed_sstable_exception, [] (const malformed_sstable_exception& e) {
            testlog.info("error: {}", e.what());
            return true;
        });
    };
    require_malformed("a key column after another field", [&] {
        // The writer puts always-present columns first.
        std::vector<pq::node_id> keys_later(units.begin(), units.end());
        std::swap(keys_later[1], keys_later[2]);
        const auto [fs, ids] = reorder(ms, keys_later, false);
        open(fs, ids);
    });
    require_malformed("a field that the header does not have", [&] {
        auto [fs, ids] = reorder(ms, order);
        const auto extra = fs.add_column(pq::schema::root, "x", pq::repetition_type::optional, pq::physical_type::int32);
        open(fs, ids, [&] (pq::writer& wr) { wr.append(extra, int32_t(1)); });
    });
    require_malformed("a leaf of a field that the header has, with another type", [&] {
        auto [fs, ids] = reorder(ms, order);
        pq::schema other;
        std::vector<pq::column_id> other_ids(ms.columns());
        for (const auto u : order) {
            const auto& n = ms.get_node(u);
            const auto& c = ms.get_column(*n.column);
            const auto type = n.name == "v" ? pq::physical_type::int64 : c.type;
            other_ids[*n.column] = other.add_column(pq::schema::root, n.name, *n.repetition, type, pq::column_options{.type_length = c.type_length,
                    .converted = n.name == "v" ? std::nullopt : n.converted, .logical = n.name == "v" ? std::nullopt : n.logical,
                    .always_present = c.always_present});
        }
        memory_data_sink_buffers bufs;
        file_writer fw(data_sink(std::make_unique<memory_data_sink>(bufs)));
        pq::writer wr(fw, other, pq::writer_config{});
        wr.append(other_ids[m.partition_key()[0].value], int32_t(1));
        wr.append(other_ids[v.value], int64_t(3));
        wr.end_row();
        wr.finish(pq::file_key_value_metadata());
        fw.close();
        std::string data;
        for (const auto& b : bufs.buffers()) {
            data.append(b.get(), b.size());
        }
        const uint64_t size = data.size();
        auto [f, impl] = tests::make_memory_file(std::move(data));
        pq::open_mapping(header, pq::read_file_summary(f, size, std::nullopt).get());
    });
}

namespace {

// Wide partitions with many overlapping range deletions, which the writer
// turns into many range tombstone boundaries, and with a static row in some.
utils::chunked_vector<mutation> wide_partitions(simple_schema& ss, std::mt19937& engine) {
    auto s = ss.schema();
    utils::chunked_vector<mutation> muts;
    auto pkeys = ss.make_pkeys(3);
    for (size_t p = 0; p < pkeys.size(); ++p) {
        mutation m(s, pkeys[p]);
        if (p != 1) {
            ss.add_static_row(m, "static");
        }
        for (uint32_t i = 0; i < 600; ++i) {
            if (tests::random::get_int<int>(0, 4, engine)) {
                ss.add_row(m, ss.make_ckey(i), fmt::format("value {}", i));
            }
        }
        for (int i = 0; i < 80; ++i) {
            const auto a = tests::random::get_int<uint32_t>(0, 620, engine);
            const auto b = tests::random::get_int<uint32_t>(a, std::min<uint32_t>(a + 40, 620), engine);
            const bool a_incl = tests::random::get_bool(engine);
            const bool b_incl = tests::random::get_bool(engine) || a == b;
            ss.delete_range(m, query::clustering_range(
                    query::clustering_range::bound(ss.make_ckey(a), a_incl || a == b),
                    query::clustering_range::bound(ss.make_ckey(b), b_incl)));
        }
        muts.push_back(std::move(m));
    }
    std::ranges::sort(muts, mutation_decorated_key_less_comparator());
    return muts;
}

} // anonymous namespace

SEASTAR_THREAD_TEST_CASE(test_reverse_reads_of_wide_partitions) {
    test_env::do_with_async([] (test_env& env) {
        const auto seed = tests::random::get_int<uint32_t>();
        testlog.info("seed: {}", seed);
        std::mt19937 engine(seed);
        simple_schema ss;
        const auto muts = wide_partitions(ss, engine);
        auto s = ss.schema();
        auto ref = write(env, s, muts, mt);
        for (const auto& [name, tweak] : configs) {
            testlog.info("config: {}", name);
            auto sst = write(env, s, muts, mu_parquet, tweak);
            check_reverse_reads(env, s, muts, ref, sst, engine);
        }
    }).get();
}

namespace {

// Counts the reads from a file and their bytes.
class counting_file_impl : public file_impl {
    file _file;
public:
    uint64_t reads = 0;
    uint64_t bytes = 0;
    // The lowest offset read by dma_read_bulk().
    uint64_t lowest = std::numeric_limits<uint64_t>::max();
    std::vector<std::pair<uint64_t, uint64_t>> requests;
    explicit counting_file_impl(file f) : _file(std::move(f)) {}
    future<size_t> write_dma(uint64_t pos, const void* buffer, size_t len, io_intent* intent) override {
        return get_file_impl(_file)->write_dma(pos, buffer, len, intent);
    }
    future<size_t> write_dma(uint64_t pos, std::vector<iovec> iov, io_intent* intent) override {
        return get_file_impl(_file)->write_dma(pos, std::move(iov), intent);
    }
    future<size_t> read_dma(uint64_t pos, void* buffer, size_t len, io_intent* intent) override {
        ++reads;
        bytes += len;
        return get_file_impl(_file)->read_dma(pos, buffer, len, intent);
    }
    future<size_t> read_dma(uint64_t pos, std::vector<iovec> iov, io_intent* intent) override {
        ++reads;
        for (const auto& v : iov) {
            bytes += v.iov_len;
        }
        return get_file_impl(_file)->read_dma(pos, std::move(iov), intent);
    }
    future<temporary_buffer<uint8_t>> dma_read_bulk(uint64_t offset, size_t range_size, io_intent* intent) override {
        ++reads;
        bytes += range_size;
        lowest = std::min(lowest, offset);
        requests.emplace_back(offset, range_size);
        return get_file_impl(_file)->dma_read_bulk(offset, range_size, intent);
    }
    future<> flush() override { return get_file_impl(_file)->flush(); }
    future<struct stat> stat() override { return get_file_impl(_file)->stat(); }
    future<> truncate(uint64_t length) override { return get_file_impl(_file)->truncate(length); }
    future<> discard(uint64_t offset, uint64_t length) override { return get_file_impl(_file)->discard(offset, length); }
    future<> allocate(uint64_t position, uint64_t length) override { return get_file_impl(_file)->allocate(position, length); }
    future<uint64_t> size() override { return get_file_impl(_file)->size(); }
    future<> close() override { return get_file_impl(_file)->close(); }
    std::unique_ptr<seastar::file_handle_impl> dup() override { return get_file_impl(_file)->dup(); }
    subscription<directory_entry> list_directory(std::function<future<> (directory_entry de)> next) override {
        return get_file_impl(_file)->list_directory(std::move(next));
    }
};

// Holds every read until `release` is set.
class blocking_file_impl : public counting_file_impl {
public:
    shared_promise<> release;
    uint64_t waiting = 0;
    using counting_file_impl::counting_file_impl;
    future<size_t> read_dma(uint64_t pos, void* buffer, size_t len, io_intent* intent) override {
        ++waiting;
        co_await release.get_shared_future();
        co_return co_await counting_file_impl::read_dma(pos, buffer, len, intent);
    }
    future<size_t> read_dma(uint64_t pos, std::vector<iovec> iov, io_intent* intent) override {
        ++waiting;
        co_await release.get_shared_future();
        co_return co_await counting_file_impl::read_dma(pos, std::move(iov), intent);
    }
    future<temporary_buffer<uint8_t>> dma_read_bulk(uint64_t offset, size_t range_size, io_intent* intent) override {
        ++waiting;
        co_await release.get_shared_future();
        co_return co_await counting_file_impl::dma_read_bulk(offset, range_size, intent);
    }
};

// Checks that read progress never goes back, and records where it ended.
// Positions are logical, in units of data_size().
class progress_checker : public read_monitor {
    const reader_position_tracker* _tracker = nullptr;
    uint64_t _last = 0;
public:
    std::optional<uint64_t> final_position;
    uint64_t start = 0;
    void on_read_started(const reader_position_tracker& t) override {
        _tracker = &t;
        _last = t.position.to_logical();
        start = _last;
    }
    void on_read_completed() override {
        check();
        final_position = _tracker->position.to_logical();
        _tracker = nullptr;
    }
    void check() {
        if (_tracker) {
            BOOST_REQUIRE_GE(_tracker->position.to_logical(), _last);
            _last = _tracker->position.to_logical();
        }
    }
};

} // anonymous namespace

// The trie index stores a deletion time in 32 bits, capped at
// max_deletion_time, while the Data file stores it uncapped. For tombstones
// past 2038, reads that skip with the index see the same tombstones as a
// sequential read of the Data file, in both directions, and validate()
// accepts the sstable.
SEASTAR_THREAD_TEST_CASE(test_deletion_times_beyond_the_index_cap) {
  // Without static columns, the reader may take the partition tombstone
  // from the index.
  for (const auto ws : {simple_schema::with_static::yes, simple_schema::with_static::no}) {
    test_env::do_with_async([ws] (test_env& env) {
        simple_schema ss(ws);
        auto s = ss.schema();
        const auto rs = s->make_reversed();
        const auto far = gc_clock::time_point(gc_clock::duration(int64_t(1) << 33));
        BOOST_REQUIRE_GT(far.time_since_epoch().count(), sstables::max_deletion_time);
        auto pk = ss.make_pkey();
        mutation m(s, pk);
        m.partition().apply(tombstone(api::new_timestamp(), far));
        const uint32_t rows = 3000;
        for (uint32_t i = 0; i < rows; ++i) {
            ss.add_row(m, ss.make_ckey(i), fmt::format("value {}", i));
        }
        // Range tombstones that span many index blocks, newer than the rows.
        std::vector<uint32_t> starts;
        for (uint32_t a = 100; a + 500 < rows; a += 700) {
            starts.push_back(a);
            ss.delete_range(m, query::clustering_range::make({ss.make_ckey(a), true}, {ss.make_ckey(a + 500), false}),
                    tombstone(api::new_timestamp(), far + std::chrono::seconds(a)));
        }
        auto sst = write(env, s, {m}, mu_parquet, [] (sstable_writer_config& cfg) {
            cfg.parquet_page_set_size = 1024;
            cfg.parquet_min_page_size = 256;
            cfg.parquet_row_group_size = 16 * 1024;
        });
        auto permit = env.make_reader_permit();
        // A full scan reads the Data file in order, without the index.
        check_equal(read_all(sst->make_full_scan_reader(s, permit)), {m});
        BOOST_REQUIRE_EQUAL(validation_errors(env, sst), 0);

        const auto pr = dht::partition_range::make_singular(pk);
        auto check = [&] (std::vector<query::clustering_range> ranges) {
            const auto fwd_slice = partition_slice_builder(*s).with_ranges(std::move(ranges)).build();
            const auto rev_slice = query::reverse_slice(*s, fwd_slice);
            testlog.debug("slice: {}", fwd_slice);
            check_equal(read_all(sst->make_reader(s, permit, pr, fwd_slice)),
                    read_all(make_mutation_reader_from_mutations(s, permit, m, fwd_slice)));
            check_equal(read_all(sst->make_reader(rs, permit, pr, rev_slice)),
                    read_all(make_reversing_reader(make_mutation_reader_from_mutations(s, permit, m, fwd_slice), permit.max_result_size())));
        };
        for (const auto a : starts) {
            // Ranges that start and end inside a range tombstone, far from
            // its bounds, so that the reader skips into it with the index.
            check({ss.make_ckey_range(a + 200, a + 300)});
            check({ss.make_ckey_range(a + 50, a + 60), ss.make_ckey_range(a + 400, a + 450)});
        }
        check({query::clustering_range::make_starting_with({ss.make_ckey(starts.back() + 250), true})});
        check({query::clustering_range::make_ending_with({ss.make_ckey(starts.front() + 250), true})});
    }).get();
  }
}

// A reverse read of a few rows of a wide partition reads the pages of those
// rows, of the partition's head, and some read-ahead, but not the whole
// partition. Checked by counting the bytes read from the Data file, at the
// end of the partition (where the walk starts), at its start (reached with
// an index skip before the walk reads anything), and in its middle.
// A reverse read of the whole partition reads ahead backward: it makes about
// as many requests as a forward read. Read progress grows in both directions.
SEASTAR_THREAD_TEST_CASE(test_reverse_read_io_is_bounded) {
    test_env::do_with_async([] (test_env& env) {
        simple_schema ss;
        auto s = ss.schema();
        const auto rs = s->make_reversed();
        const uint32_t rows = 4000;
        auto pk = ss.make_pkey();
        mutation m(s, pk);
        ss.add_static_row(m, "static");
        // The values are random, from a fixed seed, so that the file and the
        // bytes read are the same in every run.
        std::mt19937 engine(1);
        for (uint32_t i = 0; i < rows; ++i) {
            ss.add_row(m, ss.make_ckey(i), fmt::format("value {} {}", i, tests::random::get_sstring(64, engine)));
        }
        auto sst = write(env, s, {m}, mu_parquet, [] (sstable_writer_config& cfg) {
            cfg.parquet_page_set_size = 4096;
            cfg.parquet_min_page_size = 1024;
            cfg.parquet_row_group_size = 64 * 1024;
        });
        BOOST_REQUIRE_GT(sst->get_parquet_file_summary().row_groups(), 4);
        const auto pr = dht::partition_range::make_singular(pk);

        struct result {
            uint64_t reads;
            uint64_t bytes;
            uint64_t rows;
        };
        // Reads `range` in the given direction. A fresh sstable object has
        // empty caches of OffsetIndexes and dictionaries.
        auto read = [&] (query::clustering_range range, bool reverse) {
            auto fresh = env.reusable_sst(s, sst).get();
            auto counting = make_shared<counting_file_impl>(sstables::test(fresh).data_file());
            sstables::test(fresh).data_file() = file(counting);
            auto slice = partition_slice_builder(*s).with_range(std::move(range)).build();
            if (reverse) {
                slice = query::reverse_slice(*s, std::move(slice));
            }
            const auto& qs = reverse ? rs : s;
            progress_checker progress;
            auto rd = fresh->make_reader(qs, env.make_reader_permit(), pr, slice, nullptr,
                    streamed_mutation::forwarding::no, mutation_reader::forwarding::no, progress);
            uint64_t produced = 0;
            std::optional<clustering_key> last;
            while (auto mf = rd().get()) {
                progress.check();
                if (mf->is_clustering_row()) {
                    if (last) {
                        BOOST_REQUIRE(clustering_key::less_compare(*qs)(*last, mf->as_clustering_row().key()));
                    }
                    last = mf->as_clustering_row().key();
                    ++produced;
                }
            }
            rd.close().get();
            BOOST_REQUIRE(progress.final_position);
            BOOST_REQUIRE_LE(*progress.final_position, sst->data_size());
            return result{counting->reads, counting->bytes, produced};
        };

        const auto all = query::clustering_range::make_open_ended_both_sides();
        const auto forward = read(all, false);
        const auto full = read(all, true);
        testlog.info("the full partition: {} reads and {} bytes forward, {} reads and {} bytes in reverse",
                forward.reads, forward.bytes, full.reads, full.bytes);
        BOOST_REQUIRE_EQUAL(forward.rows, rows);
        BOOST_REQUIRE_EQUAL(full.rows, rows);
        BOOST_REQUIRE_LE(full.reads, 2 * forward.reads);
        for (const uint32_t first : {rows - 5, 0u, rows / 2}) {
            const auto r = read(ss.make_ckey_range(first, first + 4), true);
            testlog.info("rows [{}, {}]: {} reads and {} bytes", first, first + 4, r.reads, r.bytes);
            BOOST_REQUIRE_EQUAL(r.rows, 5);
            // The read in the middle reads the most: about a ninth of the
            // bytes of the full read.
            BOOST_REQUIRE_LT(r.bytes * 5, full.bytes);
        }
    }).get();
}

namespace {

// A table whose raw size per row is known: a clustering row with one cell
// of `v` has the values of `_scylla_kind` (4 bytes), `_scylla_ts` (8 bytes),
// `ck` (4 bytes), and `v`. The first row of a partition also has `pk`
// (4 bytes). The cell has the row's default timestamp, so its own
// timestamp column is null.
schema_ptr sized_table(compression_parameters cp) {
    return schema_builder(this_smp_shard_count(), "ks", "sized")
            .with_column("pk", int32_type, column_kind::partition_key)
            .with_column("ck", int32_type, column_kind::clustering_key)
            .with_column("v", utf8_type)
            .set_compressor_params(cp)
            .build();
}

constexpr uint64_t sized_row_overhead = 4 + 8 + 4;
constexpr uint64_t sized_partition_overhead = 4;

// A partition of `rows` rows, whose values have sizes from `value_size`.
mutation sized_partition(schema_ptr s, int32_t pk, int rows, std::function<size_t (int)> value_size) {
    mutation m(s, partition_key::from_single_value(*s, int32_type->decompose(pk)));
    const auto& v = *s->get_column_definition("v");
    for (int i = 0; i < rows; ++i) {
        auto ck = clustering_key::from_single_value(*s, int32_type->decompose(i));
        sstring value(value_size(i), 'x');
        m.set_clustered_cell(ck, v, atomic_cell::make_live(*utf8_type, 1000 + i, utf8_type->decompose(value)));
    }
    return m;
}

uint64_t raw_size_of(const mutation& m) {
    const auto& v = *m.schema()->get_column_definition("v");
    uint64_t size = sized_partition_overhead;
    for (const auto& r : m.partition().clustered_rows()) {
        size += sized_row_overhead + r.row().cells().cell_at(v.id).as_atomic_cell(v).value().size();
    }
    return size;
}

// Mutations of partitions on this shard, sorted.
utils::chunked_vector<mutation> local_sorted(utils::chunked_vector<mutation> muts) {
    utils::chunked_vector<mutation> local;
    for (auto& m : muts) {
        if (m.schema()->get_sharder().shard_for_reads(m.token()) == this_shard_id()) {
            local.push_back(std::move(m));
        }
    }
    std::ranges::sort(local, mutation_decorated_key_less_comparator());
    return local;
}

} // anonymous namespace

// data_size() is the total raw size of the rows, which Scylla.db stores, and
// ondisk_data_size() is the size of the file. The compression ratio is
// their quotient for a table with compression.
SEASTAR_THREAD_TEST_CASE(test_data_size) {
    test_env::do_with_async([] (test_env& env) {
        using algorithm = compression_parameters::algorithm;
        for (const auto alg : {algorithm::none, algorithm::zstd}) {
            testlog.info("compression {}", compression_parameters::algorithm_to_name(alg));
            auto s = sized_table(compression_parameters(alg));
            utils::chunked_vector<mutation> muts;
            for (int pk = 0; pk < 50; ++pk) {
                muts.push_back(sized_partition(s, pk, pk % 7 + 1, [pk] (int i) { return (pk * 37 + i * 101) % 500; }));
            }
            muts = local_sorted(std::move(muts));
            BOOST_REQUIRE(!muts.empty());
            const uint64_t raw = std::ranges::fold_left(muts | std::views::transform(raw_size_of), uint64_t(0), std::plus());
            auto sst = write(env, s, muts, mu_parquet, [] (sstable_writer_config& cfg) {
                cfg.parquet_row_group_size = 4096;
            });
            const auto* entry = sst->get_scylla_metadata()->get_parquet_data_file();
            BOOST_REQUIRE(entry);
            const uint64_t file_size = std::filesystem::file_size(sstables::test(sst).filename(component_type::Data).native());
            BOOST_REQUIRE_EQUAL(sst->data_size(), raw);
            BOOST_REQUIRE_EQUAL(entry->raw_size, raw);
            BOOST_REQUIRE_EQUAL(sst->ondisk_data_size(), file_size);
            BOOST_REQUIRE_EQUAL(entry->file_size, file_size);
            const auto stats = sst->get_file_size_stats();
            BOOST_REQUIRE_EQUAL(stats.on_disk - stats.before_compression, file_size - raw);
            if (alg == algorithm::none) {
                BOOST_REQUIRE_EQUAL(sst->get_compression_ratio(), metadata_collector::NO_COMPRESSION_RATIO);
            } else {
                BOOST_REQUIRE_LT(file_size, raw);
                BOOST_REQUIRE_EQUAL(sst->get_compression_ratio(), double(file_size) / raw);
            }
        }
    }).get();
}

// Read progress is the total raw size times the rows read, divided by the
// total rows. It never goes back, and a full scan
// ends at data_size(), which compaction and view building expect.
SEASTAR_THREAD_TEST_CASE(test_read_progress) {
    test_env::do_with_async([] (test_env& env) {
        auto s = sized_table(compression_parameters(compression_parameters::algorithm::lz4));
        utils::chunked_vector<mutation> muts;
        // Partitions of different sizes, so that progress by raw size and
        // progress by rows differ.
        for (int pk = 0; pk < 40; ++pk) {
            muts.push_back(sized_partition(s, pk, pk % 5 + 1, [pk] (int) { return pk % 2 ? 10 : 1000; }));
        }
        muts = local_sorted(std::move(muts));
        BOOST_REQUIRE_GE(muts.size(), 4u);
        auto sst = write(env, s, muts, mu_parquet, [] (sstable_writer_config& cfg) {
            cfg.parquet_page_set_size = 512;
            cfg.parquet_row_group_size = 4096;
        });
        const uint64_t data_size = sst->data_size();
        const uint64_t total_rows = sst->get_parquet_file_summary().rows();
        auto progress_at = [&] (uint64_t row) {
            return uint64_t((unsigned __int128)data_size * row / total_rows);
        };

        {
            progress_checker progress;
            auto rd = sst->make_full_scan_reader(s, env.make_reader_permit(), nullptr, progress);
            while (rd().get()) {
                progress.check();
            }
            rd.close().get();
            BOOST_REQUIRE_EQUAL(progress.start, 0);
            BOOST_REQUIRE_EQUAL(progress.final_position.value(), data_size);
        }

        // Each partition alone. Its first row is the sum of the rows of the
        // partitions before it.
        uint64_t first = 0;
        for (const auto& m : muts) {
            const uint64_t end = first + std::ranges::distance(m.partition().clustered_rows());
            // The reader keeps a reference to the range.
            const auto pr = dht::partition_range::make_singular(m.decorated_key());
            progress_checker progress;
            auto rd = sst->make_reader(s, env.make_reader_permit(), pr, s->full_slice(),
                    nullptr, streamed_mutation::forwarding::no, mutation_reader::forwarding::no, progress);
            uint64_t rows = 0;
            while (auto mf = rd().get()) {
                rows += mf->is_clustering_row();
                progress.check();
            }
            rd.close().get();
            BOOST_REQUIRE_EQUAL(rows, end - first);
            BOOST_REQUIRE_EQUAL(progress.start, progress_at(first));
            BOOST_REQUIRE_EQUAL(progress.final_position.value(), progress_at(end));
            first = end;
        }
        BOOST_REQUIRE_EQUAL(first, total_rows);
    }).get();
}

// The key estimate for a token range is the range of row ordinals that the
// index gives, divided by the total rows, times the key count.
// With one row per partition, it is exact up to the
// inexactness of the trie index at each end, whatever the sizes of the
// partitions.
SEASTAR_THREAD_TEST_CASE(test_key_estimate_uses_ordinals) {
    test_env::do_with_async([] (test_env& env) {
        auto s = sized_table(compression_parameters::no_compression());
        utils::chunked_vector<mutation> muts;
        for (int pk = 0; pk < 2000; ++pk) {
            // Some partitions are a hundred times larger than others.
            muts.push_back(sized_partition(s, pk, 1, [pk] (int) { return pk % 3 ? 10 : 1000; }));
        }
        muts = local_sorted(std::move(muts));
        const auto n = muts.size();
        BOOST_REQUIRE_GE(n, 100u);
        auto sst = write(env, s, muts, mu_parquet);
        BOOST_REQUIRE_EQUAL(sst->get_estimated_key_count(), n);
        BOOST_REQUIRE_EQUAL(sst->estimated_keys_for_range(dht::token_range::make_open_ended_both_sides()).get(), n);
        for (const auto& [lower, upper] : {std::pair<size_t, size_t>{0, n / 10}, {n / 4, n / 2}, {n / 3, n / 3}, {n / 2, n - 1}}) {
            const auto r = dht::token_range::make(muts[lower].token(), muts[upper].token());
            const auto est = sst->estimated_keys_for_range(r).get();
            testlog.info("[{}, {}]: {}", lower, upper, est);
            BOOST_REQUIRE_GE(est, upper - lower + 1);
            BOOST_REQUIRE_LE(est, upper - lower + 3);
        }
    }).get();
}

namespace {

void flip_byte(shared_sstable sst, uint64_t at) {
    std::fstream f(sstables::test(sst).filename(component_type::Data).native(), std::ios::in | std::ios::out | std::ios::binary);
    BOOST_REQUIRE(f);
    f.seekg(at);
    char c;
    f.read(&c, 1);
    c ^= 0x5a;
    f.seekp(at);
    f.write(&c, 1);
    BOOST_REQUIRE(f);
}

// A table whose column `w` gets its first value in the last partitions, so
// that the Data file has late chunks (see sstables/parquet/writer.hh).
schema_ptr late_column_table() {
    return schema_builder(this_smp_shard_count(), "ks", "late")
            .with_column("pk", int32_type, column_kind::partition_key)
            .with_column("ck", int32_type, column_kind::clustering_key)
            .with_column("v", utf8_type)
            .with_column("w", int32_type)
            .set_compressor_params(compression_parameters(compression_parameters::algorithm::lz4))
            .build();
}

utils::chunked_vector<mutation> late_column_mutations(schema_ptr s) {
    const auto& v = *s->get_column_definition("v");
    const auto& w = *s->get_column_definition("w");
    utils::chunked_vector<mutation> muts;
    for (int pk = 0; pk < 40; ++pk) {
        mutation m(s, partition_key::from_single_value(*s, int32_type->decompose(pk)));
        for (int ck = 0; ck < 20; ++ck) {
            auto key = clustering_key::from_single_value(*s, int32_type->decompose(ck));
            m.set_clustered_cell(key, v, atomic_cell::make_live(*utf8_type, 1000, utf8_type->decompose(tests::random::get_sstring(16))));
        }
        muts.push_back(std::move(m));
    }
    muts = local_sorted(std::move(muts));
    // Only the last partitions in the file have `w`.
    for (size_t i = muts.size() - std::min<size_t>(muts.size(), 3); i < muts.size(); ++i) {
        for (int ck = 0; ck < 20; ++ck) {
            auto key = clustering_key::from_single_value(*s, int32_type->decompose(ck));
            muts[i].set_clustered_cell(key, w, atomic_cell::make_live(*int32_type, 1000, int32_type->decompose(ck)));
        }
    }
    return muts;
}

// Runs the verifier of the Data file directly, and returns the number of
// problems. Without the digest, only the checksums of the pages and the
// footer can detect damage.
// `wrong_digest` replaces the digest by a wrong one.
uint64_t count_problems(test_env& env, shared_sstable sst, bool with_digest, bool wrong_digest = false) {
    auto permit = env.make_reader_permit();
    auto in = sst->data_stream_raw(permit, nullptr, nullptr).get();
    auto close = deferred_close(in);
    auto digest = with_digest ? sst->read_digest().get() : std::nullopt;
    if (digest && wrong_digest) {
        *digest += 1;
    }
    return parquet::verify_file(in, sst->make_data_file_for_read(permit, nullptr), sst->get_parquet_file_summary(), parquet::verify_options{
        .file_size = sst->ondisk_data_size(),
        .footer_crc32 = sst->get_scylla_metadata()->get_parquet_data_file()->footer_crc32,
        .digest = digest,
        .permit = permit,
    }, [] (sstring what) {
        testlog.info("problem: {}", what);
    }).get();
}

} // anonymous namespace

static const tweak_config small_pages = [] (sstable_writer_config& cfg) {
    cfg.parquet_page_set_size = 512;
    cfg.parquet_min_page_size = 128;
    cfg.parquet_row_group_size = 4096;
};

// Checksum validation of a Parquet Data file checks the checksum of every
// page, the footer checksum, and the digest of the whole file. Damage
// anywhere fails validation. A damaged page body or footer is reported
// without the digest too. test_validate_page_damage covers pages byte by
// byte.
SEASTAR_THREAD_TEST_CASE(test_validate_checksums) {
    struct damage {
        const char* what;
        std::function<uint64_t (const parquet::file_summary&)> offset;
        // The exact number of problems that the verifier reports, without
        // the digest. Unset where the byte may lie in a page header or an
        // OffsetIndex, which a damaged byte may change to another valid
        // value, or make contradict the pages.
        std::optional<uint64_t> problems;
    };
    const std::vector<damage> damages = {
        {"a page of the first row group", [] (const parquet::file_summary& s) { return s.region_start(0) + s.region_size(0) / 2; }, std::nullopt},
        {"a page of the last row group", [] (const parquet::file_summary& s) {
            const uint32_t g = s.row_groups() - 1;
            return s.region_start(g) + s.region_size(g) / 3;
        }, std::nullopt},
        {"an OffsetIndex block", [] (const parquet::file_summary& s) {
            return s.row_group(0).offset_index_offset + s.row_group(0).offset_index_length / 2;
        }, std::nullopt},
        {"a late chunk", [] (const parquet::file_summary& s) {
            const uint64_t start = s.region_start(s.row_groups());
            return start + (s.footer_offset() - start) / 2;
        }, std::nullopt},
        {"the footer", [] (const parquet::file_summary& s) { return s.footer_offset() + 10; }, 1},
    };
    for (const auto& d : damages) {
        testlog.info("damage: {}", d.what);
        test_env::do_with_async([&] (test_env& env) {
            auto s = late_column_table();
            auto sst = write(env, s, late_column_mutations(s), mu_parquet, small_pages);
            const auto& summary = sst->get_parquet_file_summary();
            BOOST_REQUIRE_GT(summary.row_groups(), 2);
            BOOST_REQUIRE_LT(summary.region_start(summary.row_groups()), summary.footer_offset());
            auto permit = env.make_reader_permit();

            auto res = validate_checksums_and_digests(sst, permit).get();
            BOOST_REQUIRE(res.status == validate_checksums_status::valid);
            BOOST_REQUIRE(res.has_digest);
            BOOST_REQUIRE(res.has_checksum);
            BOOST_REQUIRE_EQUAL(count_problems(env, sst, true), 0);

            flip_byte(sst, d.offset(summary));
            res = validate_checksums_and_digests(sst, permit).get();
            BOOST_REQUIRE(res.status == validate_checksums_status::invalid);
            BOOST_REQUIRE_GE(count_problems(env, sst, true), 1);
            if (d.problems) {
                BOOST_REQUIRE_EQUAL(count_problems(env, sst, true), *d.problems + 1);
                BOOST_REQUIRE_EQUAL(count_problems(env, sst, false), *d.problems);
            }
        }).get();
    }

    // The digest alone: the Data file is intact and the expected digest is
    // wrong. Scylla.db holds the digest that the sstable uses, so this is
    // tested with the verifier directly.
    test_env::do_with_async([] (test_env& env) {
        auto s = late_column_table();
        auto sst = write(env, s, late_column_mutations(s), mu_parquet);
        BOOST_REQUIRE_EQUAL(count_problems(env, sst, true, true), 1);
    }).get();
}

// Damages each byte of the page headers of the first row group, and a few
// bytes of each page body, one at a time. Validation must fail every time.
// Without the digest, the verifier must report a damaged body exactly once,
// and it reports most damaged header bytes too. file_verifier.hh lists the
// fields that only the digest guards. In this file, that is the length of
// the definition levels.
SEASTAR_THREAD_TEST_CASE(test_validate_page_damage) {
    test_env::do_with_async([] (test_env& env) {
        auto s = late_column_table();
        auto sst = write(env, s, late_column_mutations(s), mu_parquet, small_pages);
        const auto& summary = sst->get_parquet_file_summary();
        auto permit = env.make_reader_permit();
        std::string data;
        {
            std::ifstream f(sstables::test(sst).filename(component_type::Data).native(), std::ios::binary);
            data.assign(std::istreambuf_iterator<char>(f), {});
        }
        BOOST_REQUIRE_EQUAL(data.size(), sst->ondisk_data_size());

        // The extents of the pages of row group 0: start, header size, size.
        struct extent {
            uint64_t start;
            uint64_t header;
            uint64_t size;
        };
        std::vector<extent> pages;
        const auto& rg = summary.row_group(0);
        temporary_buffer<char> block(data.data() + rg.offset_index_offset, rg.offset_index_length);
        std::vector<temporary_buffer<char>> pieces;
        pieces.push_back(std::move(block));
        auto idx = parquet::decode_row_group_index(summary, 0, fragmented_temporary_buffer(std::move(pieces), rg.offset_index_length)).get();
        auto add_page = [&] (uint64_t start, uint64_t size) {
            parquet::thrift::decoder d(std::span<const char>(data.data() + start, size));
            parquet::parse_page_header(d);
            pages.push_back({start, d.position(), size});
        };
        for (parquet::leaf_index c = 0; c < summary.columns().size(); ++c) {
            if (!summary.in_place(0, c)) {
                continue;
            }
            if (summary.has_dictionary(0, c)) {
                add_page(idx.chunk_start(c), idx.dictionary_size(c));
            }
            for (uint32_t j = 0; j < idx.pages(c); ++j) {
                add_page(idx.page_at(c, j).offset, idx.page_at(c, j).size);
            }
        }
        BOOST_REQUIRE_GT(pages.size(), 4);

        uint64_t header_bytes = 0;
        uint64_t header_bytes_detected = 0;
        auto damage = [&] (uint64_t at, bool in_header) {
            flip_byte(sst, at);
            BOOST_REQUIRE(validate_checksums_and_digests(sst, permit).get().status == validate_checksums_status::invalid);
            BOOST_REQUIRE_GE(count_problems(env, sst, true), 1);
            const auto problems = count_problems(env, sst, false);
            if (in_header) {
                ++header_bytes;
                header_bytes_detected += problems > 0;
            } else {
                BOOST_REQUIRE_EQUAL(problems, 1);
            }
            flip_byte(sst, at);
        };
        for (const auto& p : pages) {
            for (uint64_t i = 0; i < p.header; ++i) {
                damage(p.start + i, true);
            }
            const uint64_t body = p.size - p.header;
            for (uint64_t i : {uint64_t(0), body / 2, body - 1}) {
                damage(p.start + p.header + i, false);
            }
        }
        BOOST_REQUIRE_EQUAL(count_problems(env, sst, true), 0);
        testlog.info("damaged header bytes detected without the digest: {} of {}", header_bytes_detected, header_bytes);
        // The writer's headers take about 30 bytes, and the definition
        // level length takes one of them.
        BOOST_REQUIRE_GE(header_bytes_detected * 10, header_bytes * 9);
    }).get();
}

// The verifier charges the OffsetIndex block that it decodes, and the
// totals of the row groups, to the permit of its options, and releases
// them when it returns. The stream and the file use another permit, so
// that their buffers do not count.
SEASTAR_THREAD_TEST_CASE(test_verifier_charges_permit) {
    test_env::do_with_async([] (test_env& env) {
        auto s = late_column_table();
        auto sst = write(env, s, late_column_mutations(s), mu_parquet, small_pages);
        const auto& summary = sst->get_parquet_file_summary();
        // The last byte of the region of row group 0 is in the body of its
        // last page. The verifier reports it while it holds the block.
        flip_byte(sst, summary.row_group(0).offset_index_offset - 1);

        auto io_permit = env.make_reader_permit();
        auto permit = env.make_reader_permit();
        const auto baseline = permit.consumed_resources().memory;
        auto in = sst->data_stream_raw(io_permit, nullptr, nullptr).get();
        auto close = deferred_close(in);
        std::optional<ssize_t> charged;
        const auto problems = parquet::verify_file(in, sst->make_data_file_for_read(io_permit, nullptr), summary, parquet::verify_options{
            .file_size = sst->ondisk_data_size(),
            .footer_crc32 = sst->get_scylla_metadata()->get_parquet_data_file()->footer_crc32,
            .permit = permit,
        }, [&] (sstring what) {
            testlog.info("problem: {}", what);
            if (!charged) {
                charged = permit.consumed_resources().memory - baseline;
            }
        }).get();
        BOOST_REQUIRE_EQUAL(problems, 1);
        BOOST_REQUIRE(charged);
        BOOST_REQUIRE_GE(*charged, ssize_t(parquet::row_group_index_decode_memory(summary, 0) + summary.row_groups() * 32));
        BOOST_REQUIRE_EQUAL(permit.consumed_resources().memory, baseline);
    }).get();
}

// A whole-file stream with the integrity check checks the digest, once the
// sstable has read it.
SEASTAR_THREAD_TEST_CASE(test_whole_file_stream_checks_digest) {
    test_env::do_with_async([] (test_env& env) {
        auto s = sized_table(compression_parameters(compression_parameters::algorithm::lz4));
        utils::chunked_vector<mutation> muts;
        for (int pk = 0; pk < 20; ++pk) {
            muts.push_back(sized_partition(s, pk, 10, [] (int i) { return 100 + i; }));
        }
        muts = local_sorted(std::move(muts));
        auto sst = write(env, s, muts, mu_parquet);
        auto permit = env.make_reader_permit();
        BOOST_REQUIRE(sst->read_digest().get());

        auto read_whole_file = [&] {
            auto in = sst->data_stream_compressed_chunks(permit, nullptr, nullptr, {}, integrity_check::yes).get();
            auto close = deferred_close(in);
            uint64_t size = 0;
            while (auto buf = in.read().get()) {
                size += buf.size();
            }
            return size;
        };
        BOOST_REQUIRE_EQUAL(read_whole_file(), sst->ondisk_data_size());
        flip_byte(sst, sst->get_parquet_file_summary().region_start(0) + 10);
        BOOST_REQUIRE_THROW(read_whole_file(), malformed_sstable_exception);
    }).get();
}

// A stream of a range of a Parquet Data file does not decode the pages, so it
// cannot check their integrity. Asking for one with the integrity check is an
// internal error, and not a stream that checks nothing.
SEASTAR_THREAD_TEST_CASE(test_ranged_stream_with_integrity_check) {
    test_env::do_with_async([] (test_env& env) {
        auto s = sized_table(compression_parameters(compression_parameters::algorithm::lz4));
        auto sst = write(env, s, local_sorted({sized_partition(s, 0, 10, [] (int i) { return 100 + i; })}), mu_parquet);
        auto permit = env.make_reader_permit();
        BOOST_REQUIRE(sst->read_digest().get());
        seastar::testing::scoped_no_abort_on_internal_error no_abort;
        for (const auto& [pos, len] : {std::pair<uint64_t, uint64_t>{0, sst->ondisk_data_size()}, {1, sst->ondisk_data_size() - 1}}) {
            const auto range = disk_read_range(sstable_position::from_logical(pos), sstable_position::from_logical(pos + len));
            BOOST_REQUIRE_THROW(sst->data_stream(range, permit, nullptr, nullptr, integrity_check::yes).get(), std::runtime_error);
            auto in = sst->data_stream(range, permit, nullptr, nullptr, integrity_check::no).get();
            in->close().get();
        }
    }).get();
}

namespace {

// Writes fragments as they come, with validation of their order off, as the
// scrub tests do to make an sstable with rows out of order.
shared_sstable write_fragments(test_env& env, schema_ptr s, std::deque<mutation_fragment_v2> frags) {
    auto sst = env.make_sstable(s, mu_parquet);
    auto cfg = env.manager().configure_writer("test");
    cfg.validation_level = mutation_fragment_stream_validation_level::partition_region;
    auto rd = make_mutation_reader_from_fragments(s, env.make_reader_permit(), std::move(frags));
    sst->write_components(std::move(rd), 1, s, cfg, encoding_stats{}).get();
    sst->load(s->get_sharder()).get();
    return sst;
}

} // anonymous namespace

// A clustering row after a range tombstone bound that ends after all
// clustering rows gives the malformed sstable error in a full scan. The
// full slice ends at that bound, and the scan, which does not skip,
// read the row again forever.
SEASTAR_THREAD_TEST_CASE(test_full_scan_of_row_after_the_last_bound) {
    test_env::do_with_async([] (test_env& env) {
        simple_schema ss;
        auto s = ss.schema();
        auto permit = env.make_reader_permit();
        std::deque<mutation_fragment_v2> frags;
        frags.emplace_back(*s, permit, partition_start(ss.make_pkeys(1)[0], {}));
        frags.emplace_back(*s, permit, range_tombstone_change(position_in_partition::before_key(ss.make_ckey(0)), ss.new_tombstone()));
        frags.emplace_back(*s, permit, range_tombstone_change(position_in_partition::after_all_clustered_rows(), {}));
        frags.push_back(ss.make_row_v2(permit, ss.make_ckey(1), "v"));
        frags.emplace_back(*s, permit, partition_end());
        auto sst = write_fragments(env, s, std::move(frags));

        auto rd = sst->make_full_scan_reader(s, permit);
        auto close = deferred_close(rd);
        BOOST_REQUIRE_THROW(while (rd().get()) {}, malformed_sstable_exception);
        BOOST_REQUIRE_GT(validation_errors(env, sst), 0);
    }).get();
}

// An index whose rows pass the end of the Data file gives the malformed
// sstable error, and not an internal error.
SEASTAR_THREAD_TEST_CASE(test_index_past_the_end_of_the_data_file) {
    test_env::do_with_async([] (test_env& env) {
        simple_schema ss;
        auto s = ss.schema();
        const auto keys = ss.make_pkeys(4);
        auto make_muts = [&] (int rows) {
            utils::chunked_vector<mutation> muts;
            for (const auto& pk : keys) {
                mutation m(s, pk);
                for (int i = 0; i < rows; ++i) {
                    ss.add_row(m, ss.make_ckey(i), "value");
                }
                muts.push_back(std::move(m));
            }
            return muts;
        };
        // The same partitions with more rows: the index of `larger` has
        // rows past the end of the Data file of `sst`.
        auto sst = write(env, s, make_muts(10), mu_parquet);
        auto larger = write(env, s, make_muts(100), mu_parquet);
        for (auto c : {component_type::Partitions, component_type::Rows}) {
            std::filesystem::copy_file(sstables::test(larger).filename(c).native(), sstables::test(sst).filename(c).native(),
                    std::filesystem::copy_options::overwrite_existing);
        }
        // The open must not read the first and the last rows with the index.
        sst = env.reusable_sst(s, sstring(sst->get_storage().prefix()), sst->generation(), mu_parquet,
                sstable_open_config{.load_first_and_last_position_metadata = false}).get();
        auto read = [&] (const dht::partition_range& pr) {
            auto rd = sst->make_reader(s, env.make_reader_permit(), pr, s->full_slice());
            auto close = deferred_close(rd);
            while (rd().get()) {}
        };
        // A scan of the whole sstable reads the Data file in order, and
        // needs no position from the index but the first.
        for (const auto& pk : keys) {
            BOOST_REQUIRE_THROW(read(dht::partition_range::make_singular(pk)), malformed_sstable_exception);
        }
    }).get();
}

// The validate mode of scrub reports
// errors and counts them, as for `mx`: rows out of order, a damaged page,
// and an index that does not match the Data file. It stops when asked to.
SEASTAR_THREAD_TEST_CASE(test_validate) {
    test_env::do_with_async([] (test_env& env) {
        simple_schema ss(simple_schema::with_static::yes);
        auto s = ss.schema();
        auto permit = env.make_reader_permit();
        const auto keys = ss.make_pkeys(6);

        testlog.info("rows out of order");
        {
            std::deque<mutation_fragment_v2> frags;
            frags.emplace_back(*s, permit, partition_start(keys[0], {}));
            for (int ck : {0, 2, 1, 3}) {
                frags.push_back(ss.make_row_v2(permit, ss.make_ckey(ck), "v"));
            }
            frags.emplace_back(*s, permit, partition_end());
            auto sst = write_fragments(env, s, std::move(frags));
            BOOST_REQUIRE_GT(validation_errors(env, sst), 0);
        }

        // Partitions with many index blocks.
        auto make_muts = [&] (int rows) {
            utils::chunked_vector<mutation> muts;
            for (const auto& pk : keys) {
                mutation m(s, pk);
                ss.add_static_row(m, "static");
                for (int i = 0; i < rows; ++i) {
                    ss.add_row(m, ss.make_ckey(i), fmt::format("value {}", i));
                }
                muts.push_back(std::move(m));
            }
            return muts;
        };
        const auto tweak = [] (sstable_writer_config& cfg) {
            cfg.parquet_page_set_size = 256;
            cfg.parquet_min_page_size = 64;
            cfg.parquet_row_group_size = 4096;
        };

        testlog.info("a damaged page");
        {
            auto sst = write(env, s, make_muts(100), mu_parquet, tweak);
            BOOST_REQUIRE_EQUAL(validation_errors(env, sst), 0);
            const auto& summary = sst->get_parquet_file_summary();
            flip_byte(sst, summary.region_start(1) + summary.region_size(1) / 2);
            sst = env.reusable_sst(s, sst).get();
            BOOST_REQUIRE_GT(validation_errors(env, sst), 0);

            testlog.info("abort");
            abort_source abort;
            abort.request_abort();
            BOOST_REQUIRE_EQUAL(sst->validate(permit, abort, [] (sstring) {}).get(), 0);
        }

        testlog.info("an index of another Data file");
        {
            // The same partitions with another number of rows: the
            // partitions, and the row index blocks, are at other rows.
            auto sst = write(env, s, make_muts(100), mu_parquet, tweak);
            auto other = write(env, s, make_muts(90), mu_parquet, tweak);
            for (auto c : {component_type::Partitions, component_type::Rows}) {
                std::filesystem::copy_file(sstables::test(other).filename(c).native(), sstables::test(sst).filename(c).native(),
                        std::filesystem::copy_options::overwrite_existing);
            }
            // A fresh object, which reads the copied index. Validation of
            // the component digests would stop at the copied files, so the
            // Parquet validation runs directly.
            // The open must not read the first and the last rows with the index.
            sst = env.reusable_sst(s, sstring(sst->get_storage().prefix()), sst->generation(), mu_parquet,
                    sstable_open_config{.load_first_and_last_position_metadata = false}).get();
            abort_source abort;
            uint64_t index_errors = 0;
            const auto errors = parquet::validate(sst, permit, abort, [&] (sstring what) {
                testlog.info("validation error: {}", what);
                index_errors += what.starts_with("mismatching index/data");
            }, default_read_monitor()).get();
            BOOST_REQUIRE_GT(index_errors, 0);
            BOOST_REQUIRE_EQUAL(errors, index_errors);
        }
    }).get();
}

// A range scan that reads only the head of each partition skips to the
// next partition after it. It is not a bulk read, so it does not stream,
// and neither does a scan of whole partitions. The consumer stops each
// partition after a few rows with PER PARTITION LIMIT, and after one row
// with SELECT DISTINCT. Here the reads stop after the first row, as the
// compactor would. The read-ahead window adapts to the skips, so such a
// scan reads less than half the bytes of a scan of whole partitions.
SEASTAR_THREAD_TEST_CASE(test_range_scan_of_partition_heads_does_not_stream) {
    test_env::do_with_async([] (test_env& env) {
        const auto& stats = parquet::local_shard_stats;
        simple_schema ss;
        auto s = ss.schema();
        std::mt19937 engine(1);
        utils::chunked_vector<mutation> muts;
        for (const auto& pk : ss.make_pkeys(20)) {
            mutation m(s, pk);
            for (int i = 0; i < 2000; ++i) {
                ss.add_row(m, ss.make_ckey(i), tests::random::get_sstring(32, engine));
            }
            muts.push_back(std::move(m));
        }
        auto sst = write(env, s, muts, mu_parquet, [] (sstable_writer_config& cfg) {
            cfg.parquet_page_set_size = 4096;
            cfg.parquet_min_page_size = 1024;
            cfg.parquet_row_group_size = 64 * 1024;
        });
        BOOST_REQUIRE_GT(sst->get_parquet_file_summary().row_groups(), 4);
        struct result {
            uint64_t streamed_row_groups;
            uint64_t bytes_read;
            uint64_t partitions;
        };
        // Scans the sstable. With `heads`, skips to the next partition after
        // the first clustering row of each.
        auto scan = [&] (const query::partition_slice& slice, bool heads) {
            const auto before = stats;
            auto fresh = env.reusable_sst(s, sst).get();
            auto rd = fresh->make_reader(s, env.make_reader_permit(), query::full_partition_range, slice);
            auto close = deferred_close(rd);
            uint64_t partitions = 0;
            while (auto mf = rd().get()) {
                partitions += mf->is_partition_start();
                if (heads && mf->is_clustering_row()) {
                    rd.next_partition().get();
                }
            }
            close.close_now();
            return result{stats.streamed_row_groups - before.streamed_row_groups, stats.bytes_read - before.bytes_read, partitions};
        };
        const auto whole = scan(s->full_slice(), false);
        testlog.info("whole partitions: {} row groups streamed, {} bytes read", whole.streamed_row_groups, whole.bytes_read);
        BOOST_REQUIRE_EQUAL(whole.partitions, muts.size());
        BOOST_REQUIRE_EQUAL(whole.streamed_row_groups, 0);
        BOOST_REQUIRE_GE(whole.bytes_read, sst->ondisk_data_size());
        const auto limited = partition_slice_builder(*s).with_partition_row_limit(1).build();
        const auto distinct = partition_slice_builder(*s).with_option<query::partition_slice::option::distinct>().build();
        for (const auto& [name, slice] : {std::pair("per partition limit", &limited), std::pair("distinct", &distinct)}) {
            const auto r = scan(*slice, true);
            testlog.info("{}: {} row groups streamed, {} bytes read", name, r.streamed_row_groups, r.bytes_read);
            BOOST_REQUIRE_EQUAL(r.partitions, muts.size());
            BOOST_REQUIRE_EQUAL(r.streamed_row_groups, 0);
            BOOST_REQUIRE_LT(r.bytes_read * 2, whole.bytes_read);
        }
    }).get();
}

// A range scan of small partitions that stops each partition after its
// first row skips to the next partition, which is in the pages fetched
// ahead. Those pages are kept, so the scan reads about as much as the
// same scan that reads every row. Without them, it read a third more.
SEASTAR_THREAD_TEST_CASE(test_range_scan_of_small_partition_heads_reads_the_file_once) {
    test_env::do_with_async([] (test_env& env) {
        const auto& stats = parquet::local_shard_stats;
        simple_schema ss;
        auto s = ss.schema();
        std::mt19937 engine(1);
        utils::chunked_vector<mutation> muts;
        for (const auto& pk : ss.make_pkeys(20000)) {
            mutation m(s, pk);
            for (int i = 0; i < 4; ++i) {
                ss.add_row(m, ss.make_ckey(i), tests::random::get_sstring(32, engine));
            }
            muts.push_back(std::move(m));
        }
        auto sst = write(env, s, muts, mu_parquet);
        const auto slice = partition_slice_builder(*s).with_partition_row_limit(1).build();
        // Scans the sstable. With `heads`, skips to the next partition after
        // the first clustering row of each.
        auto scan = [&] (bool heads) {
            const auto before = stats;
            auto fresh = env.reusable_sst(s, sst).get();
            auto rd = fresh->make_reader(s, env.make_reader_permit(), query::full_partition_range, slice);
            auto close = deferred_close(rd);
            uint64_t partitions = 0;
            while (auto mf = rd().get()) {
                partitions += mf->is_partition_start();
                if (heads && mf->is_clustering_row()) {
                    rd.next_partition().get();
                }
            }
            close.close_now();
            BOOST_REQUIRE_EQUAL(partitions, muts.size());
            testlog.info("heads {}: {} requests, {} bytes read, data file of {} bytes", heads, stats.read_requests - before.read_requests,
                    stats.bytes_read - before.bytes_read, sst->data_size());
            return stats.bytes_read - before.bytes_read;
        };
        const uint64_t all = scan(false);
        const uint64_t heads = scan(true);
        BOOST_REQUIRE_LE(heads, all * 21 / 20);
    }).get();
}

// Only the reads of a whole sstable, or of a large part of it, stream: full
// scans, and the bulk reads of compaction, repair, and streaming
// (reader_permit::set_bulk_read()). A range read over the full range with
// the full slice reads with requests: a user's range scan that bypasses the
// cache reads so, and it often reads a small part of the sstable. A
// compaction reads with such a reader too, so only the flag tells them
// apart.
SEASTAR_THREAD_TEST_CASE(test_only_bulk_reads_stream) {
    test_env::do_with_async([] (test_env& env) {
        const auto& stats = parquet::local_shard_stats;
        simple_schema ss;
        auto s = ss.schema();
        utils::chunked_vector<mutation> muts;
        for (const auto& pk : ss.make_pkeys(8)) {
            mutation m(s, pk);
            for (int i = 0; i < 200; ++i) {
                ss.add_row(m, ss.make_ckey(i), fmt::format("value {}", i));
            }
            muts.push_back(std::move(m));
        }
        auto sst = write(env, s, muts, mu_parquet, [] (sstable_writer_config& cfg) {
            cfg.parquet_page_set_size = 1024;
            cfg.parquet_min_page_size = 256;
            cfg.parquet_row_group_size = 4096;
        });
        const std::vector<mutation> expected(muts.begin(), muts.end());
        const auto row_groups = sst->get_parquet_file_summary().row_groups();
        BOOST_REQUIRE_GT(row_groups, 4);
        // Runs `read` and returns the row groups that it streamed.
        auto streamed = [&] (std::string_view name, std::function<void ()> read) {
            const auto before = stats.streamed_row_groups;
            read();
            const auto n = stats.streamed_row_groups - before;
            testlog.info("{}: {} of {} row groups streamed", name, n, row_groups);
            return n;
        };
        auto range_read = [&] (reader_permit permit) {
            return [&, permit] {
                check_equal(read_all(sst->make_reader(s, permit, query::full_partition_range, s->full_slice())), expected);
            };
        };

        BOOST_REQUIRE_EQUAL(streamed("range read", range_read(env.make_reader_permit())), 0);
        auto bulk = env.make_reader_permit();
        bulk.set_bulk_read();
        BOOST_REQUIRE_EQUAL(streamed("bulk range read", range_read(bulk)), row_groups);
        // A bulk read of a single partition does not stream.
        BOOST_REQUIRE_EQUAL(streamed("bulk single-partition read", [&] {
            auto pr = dht::partition_range::make_singular(muts.front().decorated_key());
            check_equal(read_all(sst->make_reader(s, bulk, pr, s->full_slice())), {muts.front()});
        }), 0);

        auto table = env.make_table_for_tests(s);
        auto close_table = deferred_stop(table);
        BOOST_REQUIRE_EQUAL(streamed("streaming", [&] {
            auto set = make_lw_shared<sstable_set>(make_partitioned_sstable_set(s));
            set->insert(sst);
            check_equal(read_all(table->make_streaming_reader(s, env.make_reader_permit(), query::full_partition_range, set, gc_clock::now())),
                    expected);
        }), row_groups);
        BOOST_REQUIRE_EQUAL(streamed("compaction", [&] {
            compact_sstables(env, compaction::compaction_descriptor({sst}), table, [&] { return env.make_sstable(s); }).get();
        }), row_groups);
    }).get();
}

// The shard counters behind the Parquet metrics (sstables/parquet/stats.hh)
// count the pages and row groups of a file when its writer finishes, the
// reads of a reader when it closes, and the memory of the footer summary
// and of the metadata cache while the sstable is open.
SEASTAR_THREAD_TEST_CASE(test_shard_stats) {
    test_env::do_with_async([] (test_env& env) {
        const auto& stats = parquet::local_shard_stats;
        const auto before = stats;
        simple_schema ss;
        auto s = ss.schema();
        utils::chunked_vector<mutation> muts;
        for (const auto& pk : ss.make_pkeys(4)) {
            mutation m(s, pk);
            for (int i = 0; i < 200; ++i) {
                ss.add_row(m, ss.make_ckey(i), fmt::format("value {}", i % 7));
            }
            muts.push_back(std::move(m));
        }
        auto sst = write(env, s, muts, mu_parquet, [] (sstable_writer_config& cfg) {
            cfg.parquet_page_set_size = 1024;
            cfg.parquet_min_page_size = 256;
            cfg.parquet_row_group_size = 4096;
        });
        const auto& summary = sst->get_parquet_file_summary();
        BOOST_REQUIRE_GT(summary.row_groups(), 1);
        BOOST_REQUIRE_EQUAL(stats.row_groups_written - before.row_groups_written, summary.row_groups());
        BOOST_REQUIRE_GE(stats.data_pages_written - before.data_pages_written, summary.row_groups() * summary.columns().size());
        BOOST_REQUIRE_GT(stats.dictionary_pages_written, before.dictionary_pages_written);
        BOOST_REQUIRE_EQUAL(stats.footer_summary_bytes - before.footer_summary_bytes, summary.memory_usage());

        // A range read that is not a bulk read reads with requests.
        const auto before_read = stats;
        {
            auto rd = sst->make_reader(s, env.make_reader_permit(), query::full_partition_range, s->full_slice());
            auto close = deferred_close(rd);
            while (rd().get()) {}
        }
        BOOST_REQUIRE_EQUAL(stats.streamed_row_groups, before_read.streamed_row_groups);
        BOOST_REQUIRE_GT(stats.read_requests, before_read.read_requests);
        BOOST_REQUIRE_GT(stats.bytes_read, before_read.bytes_read);
        BOOST_REQUIRE_GE(stats.data_pages_read - before_read.data_pages_read, summary.row_groups());
        BOOST_REQUIRE_GT(stats.dictionary_pages_read, before_read.dictionary_pages_read);
        BOOST_REQUIRE_GE(stats.offset_index_reads - before_read.offset_index_reads, summary.row_groups());
        BOOST_REQUIRE_GE(stats.offset_index_cache_misses - before_read.offset_index_cache_misses, summary.row_groups());
        BOOST_REQUIRE_GT(stats.dictionary_cache_misses, before_read.dictionary_cache_misses);
        const auto& cache = sst->get_parquet_read_state().cache();
        BOOST_REQUIRE_GT(cache.memory_usage(), 0);
        BOOST_REQUIRE_EQUAL(stats.metadata_cache_bytes - before.metadata_cache_bytes, cache.memory_usage());

        // A full scan streams every row group, and finds the OffsetIndexes
        // in the cache.
        const auto before_second_read = stats;
        {
            auto rd = sst->make_full_scan_reader(s, env.make_reader_permit());
            auto close = deferred_close(rd);
            while (rd().get()) {}
        }
        BOOST_REQUIRE_EQUAL(stats.streamed_row_groups - before_second_read.streamed_row_groups, summary.row_groups());
        BOOST_REQUIRE_EQUAL(stats.read_requests, before_second_read.read_requests);
        BOOST_REQUIRE_GT(stats.bytes_read, before_second_read.bytes_read);
        BOOST_REQUIRE_EQUAL(stats.offset_index_reads, before_second_read.offset_index_reads);
        BOOST_REQUIRE_GT(stats.offset_index_cache_hits, before_second_read.offset_index_cache_hits);

        // The memory is released with the sstable.
        sst = {};
        REQUIRE_EVENTUALLY_EQUAL<uint64_t>([&] { return stats.footer_summary_bytes; }, before.footer_summary_bytes);
        REQUIRE_EVENTUALLY_EQUAL<uint64_t>([&] { return stats.metadata_cache_bytes; }, before.metadata_cache_bytes);
    }).get();
}

// compression_parameters_of() inverts the writer's choice of compression
// codec, which the tool's schema loader and the REST API use to report the
// compression of a Parquet sstable.
SEASTAR_THREAD_TEST_CASE(test_compression_parameters_of_codec) {
    test_env::do_with_async([] (test_env& env) {
        using algorithm = compression_parameters::algorithm;
        const std::vector<std::pair<algorithm, algorithm>> cases = {
            {algorithm::none, algorithm::none},
            {algorithm::lz4, algorithm::lz4},
            {algorithm::lz4_with_dicts, algorithm::lz4},
            {algorithm::snappy, algorithm::snappy},
            {algorithm::deflate, algorithm::deflate},
            {algorithm::zstd, algorithm::zstd},
            {algorithm::zstd_with_dicts, algorithm::zstd},
        };
        const auto cfg = env.manager().configure_writer("test");
        for (const auto& [table, expected] : cases) {
            const auto codec = parquet::make_writer_config(cfg, compression_parameters(table)).codec;
            BOOST_REQUIRE(parquet::compression_parameters_of(codec).get_algorithm() == expected);
            BOOST_REQUIRE(parquet::make_writer_config(cfg, parquet::compression_parameters_of(codec)).codec == codec);
        }

        // get_parquet_compression() reports the codec of an sstable.
        auto write_one = [&] (compression_parameters cp, sstable_version_types v) {
            auto s = sized_table(cp);
            return write(env, s, {sized_partition(s, 0, 3, [] (int) { return 100; })}, v);
        };
        const auto zstd = write_one(compression_parameters(algorithm::zstd_with_dicts), mu_parquet)->get_parquet_compression();
        BOOST_REQUIRE(zstd);
        BOOST_REQUIRE_EQUAL(zstd->algorithm, compression_parameters::algorithm_to_qualified_name(algorithm::zstd));
        BOOST_REQUIRE_EQUAL(zstd->codec, "ZSTD");
        BOOST_REQUIRE(!write_one(compression_parameters(algorithm::none), mu_parquet)->get_parquet_compression());
        BOOST_REQUIRE(!write_one(compression_parameters(algorithm::zstd), sstable_version_types::mu)->get_parquet_compression());
    }).get();
}

// The OffsetIndexes and dictionaries of an sstable are cached in the LSA
// region and in the LRU of the cache_tracker, as index entries.
// Memory reclaim evicts them through the cache_tracker, and a read fetches
// them again. A reader keeps working when the entries that it uses are
// evicted under it.
SEASTAR_THREAD_TEST_CASE(test_metadata_cache_eviction) {
    test_env::do_with_async([] (test_env& env) {
        simple_schema ss;
        auto s = ss.schema();
        auto pk = ss.make_pkey();
        mutation m(s, pk);
        for (uint32_t i = 0; i < 2000; ++i) {
            // Few distinct values, so that the chunks have dictionaries.
            ss.add_row(m, ss.make_ckey(i), fmt::format("value {}", i % 7));
        }
        auto sst = write(env, s, {m}, mu_parquet, [] (sstable_writer_config& cfg) {
            cfg.parquet_page_set_size = 1024;
            cfg.parquet_min_page_size = 256;
            cfg.parquet_row_group_size = 4096;
        });
        const auto row_groups = sst->get_parquet_file_summary().row_groups();
        BOOST_REQUIRE_GT(row_groups, 4);
        auto& tracker = env.manager().get_cache_tracker();
        const auto& tracker_stats = tracker.get_parquet_metadata_cache_stats();
        const auto& cache = sst->get_parquet_read_state().cache();
        const auto& stats = parquet::local_shard_stats;
        const std::vector<mutation> expected{m};
        auto read = [&] {
            check_equal(read_all(sst->make_reader(s, env.make_reader_permit(), query::full_partition_range, s->full_slice())), expected);
        };

        const auto misses = stats.offset_index_cache_misses;
        read();
        BOOST_REQUIRE_GT(cache.size(), row_groups);
        BOOST_REQUIRE_GT(cache.memory_usage(), 0);
        BOOST_REQUIRE_EQUAL(tracker_stats.used_bytes, cache.memory_usage());
        BOOST_REQUIRE_GE(tracker.region().occupancy().used_space(), cache.memory_usage());
        BOOST_REQUIRE_GE(stats.offset_index_cache_misses - misses, row_groups);
        // A second read finds every OffsetIndex block in the cache.
        const auto index_reads = stats.offset_index_reads;
        read();
        BOOST_REQUIRE_EQUAL(stats.offset_index_reads, index_reads);

        // The evictor of the region evicts the entries in LRU order.
        const auto evictions = stats.metadata_cache_evictions;
        const auto entries = cache.size();
        while (cache.size() && tracker.region().evict_some() == memory::reclaiming_result::reclaimed_something) {}
        BOOST_REQUIRE_EQUAL(cache.size(), 0);
        BOOST_REQUIRE_EQUAL(tracker_stats.used_bytes, 0);
        BOOST_REQUIRE_EQUAL(stats.metadata_cache_evictions - evictions, entries);
        // The read misses every OffsetIndex block again.
        const auto misses_after_eviction = stats.offset_index_cache_misses;
        read();
        BOOST_REQUIRE_GE(stats.offset_index_cache_misses - misses_after_eviction, row_groups);
        BOOST_REQUIRE_EQUAL(cache.size(), entries);

        // Memory reclaim evicts from the LRU, here all of it, while a reader
        // is in the middle of the partition.
        auto rd = sst->make_reader(s, env.make_reader_permit(), query::full_partition_range, s->full_slice());
        auto close = deferred_close(rd);
        mutation_rebuilder_v2 rebuilder(s);
        for (int i = 0; i < 1000; ++i) {
            auto mf = rd().get();
            BOOST_REQUIRE(mf);
            rebuilder.consume(std::move(*mf));
        }
        tracker.clear();
        BOOST_REQUIRE_EQUAL(cache.size(), 0);
        BOOST_REQUIRE_EQUAL(tracker_stats.used_bytes, 0);
        while (auto mf = rd().get()) {
            rebuilder.consume(std::move(*mf));
        }
        auto result = rebuilder.consume_end_of_stream();
        BOOST_REQUIRE(result);
        assert_that(*result).is_equal_to(m);
        BOOST_REQUIRE_GT(cache.size(), 0);

        // Dropping the caches of the sstable evicts its entries.
        sst->drop_caches().get();
        BOOST_REQUIRE_EQUAL(cache.size(), 0);
        BOOST_REQUIRE_EQUAL(tracker_stats.used_bytes, 0);
    }).get();
}

// A read of an uncompressed sstable with dictionaries leaves no memory
// charged to its permit once the reader is closed, while the cache holds
// its OffsetIndexes and dictionary pages. Concurrent readers populate the
// cache once.
SEASTAR_THREAD_TEST_CASE(test_metadata_cache_holds_no_permit) {
    test_env::do_with_async([] (test_env& env) {
        auto s = sized_table(compression_parameters::no_compression());
        utils::chunked_vector<mutation> muts;
        for (int32_t pk = 0; pk < 4; ++pk) {
            mutation m(s, partition_key::from_single_value(*s, int32_type->decompose(pk)));
            for (int32_t i = 0; i < 2000; ++i) {
                // Few distinct values, so that the chunks have dictionaries.
                m.set_clustered_cell(clustering_key::from_single_value(*s, int32_type->decompose(i)), "v",
                        data_value(fmt::format("value {}", i % 7)), api::timestamp_type(1));
            }
            muts.push_back(std::move(m));
        }
        std::ranges::sort(muts, mutation_decorated_key_less_comparator());
        auto sst = write(env, s, muts, mu_parquet, [] (sstable_writer_config& cfg) {
            cfg.parquet_page_set_size = 1024;
            cfg.parquet_min_page_size = 256;
            cfg.parquet_row_group_size = 4096;
        });
        const auto& summary = sst->get_parquet_file_summary();
        BOOST_REQUIRE_GT(summary.row_groups(), 2);
        const auto& cache = sst->get_parquet_read_state().cache();
        const auto& stats = parquet::local_shard_stats;

        reader_concurrency_semaphore semaphore(reader_concurrency_semaphore::for_tests{}, "test", 100, 100 << 20, 100,
                utils::updateable_value<uint32_t>(2));
        auto stop = deferred_stop(semaphore);
        const auto initial = semaphore.available_resources();
        auto read = [&] {
            auto rd = sst->make_reader(s, semaphore.obtain_permit(s, "read", 0, db::no_timeout, {}).get(),
                    query::full_partition_range, s->full_slice());
            auto close = deferred_close(rd);
            while (rd().get()) {}
        };
        const auto dictionary_misses = stats.dictionary_cache_misses;
        read();
        BOOST_REQUIRE_GT(stats.dictionary_cache_misses, dictionary_misses);
        BOOST_REQUIRE_GT(cache.size(), summary.row_groups());
        BOOST_REQUIRE(semaphore.available_resources() == initial);
        BOOST_REQUIRE_EQUAL(semaphore.get_stats().current_permits, 0);

        // The entries stay, and readers that run at once find them or add
        // them once.
        const auto entries = cache.size();
        const auto bytes = cache.memory_usage();
        when_all_succeed(seastar::async(read), seastar::async(read)).get();
        BOOST_REQUIRE_EQUAL(cache.size(), entries);
        BOOST_REQUIRE_EQUAL(cache.memory_usage(), bytes);
        env.manager().get_cache_tracker().clear();
        when_all_succeed(seastar::async(read), seastar::async(read), seastar::async(read)).get();
        BOOST_REQUIRE_EQUAL(cache.size(), entries);
        BOOST_REQUIRE_EQUAL(cache.memory_usage(), bytes);
        BOOST_REQUIRE(semaphore.available_resources() == initial);
        BOOST_REQUIRE_EQUAL(semaphore.get_stats().current_permits, 0);
    }).get();
}

// Full scans, bulk reads, BYPASS CACHE reads, and reads with
// cache_index_pages off do not add OffsetIndex blocks or dictionaries to the
// metadata cache. A compaction would otherwise fill it with the metadata of
// its inputs, which no read uses again, and evict the entries of user reads.
// Such reads still find the entries that other reads added.
SEASTAR_THREAD_TEST_CASE(test_metadata_cache_not_populated_by_bulk_reads) {
    test_env::do_with_async([] (test_env& env) {
        simple_schema ss;
        auto s = ss.schema();
        utils::chunked_vector<mutation> muts;
        for (const auto& pk : ss.make_pkeys(4)) {
            mutation m(s, pk);
            for (uint32_t i = 0; i < 500; ++i) {
                // Few distinct values, so that the chunks have dictionaries.
                ss.add_row(m, ss.make_ckey(i), fmt::format("value {}", i % 7));
            }
            muts.push_back(std::move(m));
        }
        auto sst = write(env, s, muts, mu_parquet, [] (sstable_writer_config& cfg) {
            cfg.parquet_page_set_size = 1024;
            cfg.parquet_min_page_size = 256;
            cfg.parquet_row_group_size = 4096;
        });
        const auto row_groups = sst->get_parquet_file_summary().row_groups();
        BOOST_REQUIRE_GT(row_groups, 4);
        const auto& cache = sst->get_parquet_read_state().cache();
        const auto& stats = parquet::local_shard_stats;
        const std::vector<mutation> expected(muts.begin(), muts.end());
        auto range_read = [&] (reader_permit permit, const query::partition_slice& slice) {
            check_equal(read_all(sst->make_reader(s, std::move(permit), query::full_partition_range, slice)), expected);
        };
        auto bulk_permit = [&] {
            auto permit = env.make_reader_permit();
            permit.set_bulk_read();
            return permit;
        };
        const auto bypass_cache = partition_slice_builder(*s).with_option<query::partition_slice::option::bypass_cache>().build();

        const auto dictionary_misses = stats.dictionary_cache_misses;
        check_equal(read_all(sst->make_full_scan_reader(s, env.make_reader_permit())), expected);
        BOOST_REQUIRE_GT(stats.dictionary_cache_misses, dictionary_misses);
        BOOST_REQUIRE_EQUAL(cache.size(), 0);
        range_read(bulk_permit(), s->full_slice());
        BOOST_REQUIRE_EQUAL(cache.size(), 0);
        range_read(env.make_reader_permit(), bypass_cache);
        BOOST_REQUIRE_EQUAL(cache.size(), 0);
        {
            const auto saved = sstables::global_cache_index_pages;
            auto restore = defer([&] () noexcept { sstables::global_cache_index_pages = saved; });
            sstables::global_cache_index_pages = utils::updateable_value<bool>(false);
            range_read(env.make_reader_permit(), s->full_slice());
            BOOST_REQUIRE_EQUAL(cache.size(), 0);
        }

        // A random read populates the cache. A bulk read then finds every
        // OffsetIndex block in it, and adds nothing.
        range_read(env.make_reader_permit(), s->full_slice());
        BOOST_REQUIRE_GT(cache.size(), row_groups);
        const auto entries = cache.size();
        const auto index_reads = stats.offset_index_reads;
        const auto dictionary_hits = stats.dictionary_cache_hits;
        range_read(bulk_permit(), s->full_slice());
        BOOST_REQUIRE_EQUAL(stats.offset_index_reads, index_reads);
        BOOST_REQUIRE_GT(stats.dictionary_cache_hits, dictionary_hits);
        BOOST_REQUIRE_EQUAL(cache.size(), entries);

        // A compaction reads its input as a bulk read.
        env.manager().get_cache_tracker().clear();
        BOOST_REQUIRE_EQUAL(cache.size(), 0);
        auto table = env.make_table_for_tests(s);
        auto close_table = deferred_stop(table);
        compact_sstables(env, compaction::compaction_descriptor({sst}), table, [&] { return env.make_sstable(s); }).get();
        BOOST_REQUIRE_EQUAL(cache.size(), 0);
    }).get();
}

// For a partition with a row index, and a table without static columns,
// the reader takes the partition's key and tombstone from the index, as
// the mx reader does. A slice at the end of a wide partition then reads
// nothing of the partition's first row group, forward or in reverse.
SEASTAR_THREAD_TEST_CASE(test_partition_head_from_index) {
    test_env::do_with_async([] (test_env& env) {
        simple_schema ss(simple_schema::with_static::no);
        auto s = ss.schema();
        const auto rs = s->make_reversed();
        const uint32_t rows = 4000;
        auto pk = ss.make_pkey();
        mutation m(s, pk);
        m.partition().apply(ss.new_tombstone());
        for (uint32_t i = 0; i < rows; ++i) {
            ss.add_row(m, ss.make_ckey(i), fmt::format("value {} {}", i, tests::random::get_sstring(64)));
        }
        auto sst = write(env, s, {m}, mu_parquet, [] (sstable_writer_config& cfg) {
            cfg.parquet_page_set_size = 4096;
            cfg.parquet_min_page_size = 1024;
            cfg.parquet_row_group_size = 64 * 1024;
        });
        const auto& summary = sst->get_parquet_file_summary();
        BOOST_REQUIRE_GT(summary.row_groups(), 4);
        const auto pr = dht::partition_range::make_singular(pk);

        // Reads `range` with a fresh sstable object, whose caches are empty,
        // and returns the lowest offset read from the Data file.
        auto read = [&] (query::clustering_range range, bool reverse) {
            auto fresh = env.reusable_sst(s, sst).get();
            auto counting = make_shared<counting_file_impl>(sstables::test(fresh).data_file());
            sstables::test(fresh).data_file() = file(counting);
            const auto fwd_slice = partition_slice_builder(*s).with_range(std::move(range)).build();
            auto permit = env.make_reader_permit();
            if (reverse) {
                check_equal(read_all(fresh->make_reader(rs, permit, pr, query::reverse_slice(*s, fwd_slice))),
                        read_all(make_reversing_reader(make_mutation_reader_from_mutations(s, permit, m, fwd_slice), permit.max_result_size())));
            } else {
                check_equal(read_all(fresh->make_reader(s, permit, pr, fwd_slice)),
                        read_all(make_mutation_reader_from_mutations(s, permit, m, fwd_slice)));
            }
            return counting->lowest;
        };
        for (const bool reverse : {false, true}) {
            const auto lowest = read(ss.make_ckey_range(rows - 5, rows - 1), reverse);
            testlog.info("reverse {}: lowest offset {}, row group 1 starts at {}", reverse, lowest, summary.region_start(1));
            BOOST_REQUIRE_GE(lowest, summary.region_start(1));
            // A full read reads the head.
            BOOST_REQUIRE_LT(read(query::clustering_range::make_open_ended_both_sides(), reverse), summary.region_start(1));
        }
    }).get();
}

namespace {

// A table with `columns` regular int columns.
schema_ptr int_columns_table(size_t columns) {
    const auto name = fmt::format("int_columns_{}", columns);
    schema_builder b(this_smp_shard_count(), "ks", name);
    b.with_column("pk", int32_type, column_kind::partition_key);
    b.with_column("ck", int32_type, column_kind::clustering_key);
    for (size_t i = 0; i < columns; ++i) {
        b.with_column(to_bytes(fmt::format("c{}", i)), int32_type);
    }
    return b.build();
}

utils::chunked_vector<mutation> int_columns_partitions(schema_ptr s, int partitions, int rows, uint32_t seed) {
    std::mt19937 engine(seed);
    utils::chunked_vector<mutation> muts;
    const api::timestamp_type ts = 1;
    for (int p = 0; p < partitions; ++p) {
        mutation m(s, partition_key::from_single_value(*s, int32_type->decompose(int32_t(p))));
        for (int r = 0; r < rows; ++r) {
            const auto ck = clustering_key::from_single_value(*s, int32_type->decompose(int32_t(r)));
            for (const auto& cdef : s->regular_columns()) {
                m.set_clustered_cell(ck, cdef, atomic_cell::make_live(*int32_type, ts, int32_type->decompose(int32_t(engine()))));
            }
        }
        muts.push_back(std::move(m));
    }
    return local_sorted(std::move(muts));
}

struct read_measure {
    uint64_t reads = 0;
    uint64_t bytes = 0;
    uint64_t index_reads = 0;
    uint64_t pages = 0;
    uint64_t dictionary_pages = 0;
    // The most memory that the read's permit held: read buffers and pages.
    int64_t peak_memory = 0;
};

} // anonymous namespace

// Measures read-ahead and the cost of point reads by counters, for tables
// of 5, 20, and 100 int columns, and logs the numbers. The bounds checked
// are loose: they catch unbounded windows and refetching, not tuning.
// While a read waits for its pages, its permit is marked as waiting for
// I/O, as an mx read is. The reader concurrency semaphore admits new reads
// only while few admitted reads need the CPU, so a read that counted as
// needing the CPU while it waited would hold back the reads behind it.
SEASTAR_THREAD_TEST_CASE(test_permit_awaits_while_reading) {
    test_env::do_with_async([] (test_env& env) {
        simple_schema ss;
        auto s = ss.schema();
        auto pk = ss.make_pkey();
        mutation m(s, pk);
        for (uint32_t i = 0; i < 100; ++i) {
            ss.add_row(m, ss.make_ckey(i), fmt::format("value {}", i));
        }
        auto sst = env.reusable_sst(s, write(env, s, {m}, mu_parquet)).get();
        auto blocking = make_shared<blocking_file_impl>(sstables::test(sst).data_file());
        auto original = sstables::test(sst).data_file();
        sstables::test(sst).data_file() = file(blocking);

        auto permit = env.make_reader_permit();
        reader_permit::need_cpu_guard need_cpu(permit);
        BOOST_REQUIRE(permit.get_state() == reader_permit::state::active_need_cpu);
        const auto pr = dht::partition_range::make_singular(pk);
        auto rd = sst->make_reader(s, permit, pr, s->full_slice());
        auto close = deferred_close(rd);
        auto first = rd();
        for (int i = 0; i < 1000 && !blocking->waiting; ++i) {
            seastar::sleep(std::chrono::milliseconds(1)).get();
        }
        BOOST_REQUIRE(blocking->waiting);
        const auto state = permit.get_state();
        blocking->release.set_value();
        first.get();
        BOOST_REQUIRE_EQUAL(int(state), int(reader_permit::state::active_await));
        while (rd().get()) {
        }
        BOOST_REQUIRE(permit.get_state() == reader_permit::state::active_need_cpu);
        sstables::test(sst).data_file() = original;
    }).get();
}

SEASTAR_THREAD_TEST_CASE(test_read_ahead_counters) {
    test_env::do_with_async([] (test_env& env) {
        for (const size_t columns : {5, 20, 100}) {
            auto s = int_columns_table(columns);
            const int partitions = 8;
            const int rows = columns == 100 ? 500 : 2500;
            const auto muts = int_columns_partitions(s, partitions, rows, 7);
            // Row groups of 1 MiB, the default. The numbers in fetcher.hh
            // come from a run with row groups of 8 MiB and about 8 MiB per
            // file, before full scans streamed.
            auto tweak = [] (sstable_writer_config& cfg) {
                cfg.parquet_row_group_size = 1 << 20;
            };
            auto sst = write(env, s, muts, mu_parquet, tweak);
            const auto& summary = sst->get_parquet_file_summary();
            const size_t leaves = summary.columns().size();

            // Reads with a fresh sstable object, whose caches are empty, or
            // with `warm` and its caches.
            auto measure = [&] (shared_sstable warm, std::function<mutation_reader (shared_sstable, reader_permit)> make) {
                auto fresh = warm ? warm : env.reusable_sst(s, sst).get();
                auto counting = make_shared<counting_file_impl>(sstables::test(fresh).data_file());
                auto original = sstables::test(fresh).data_file();
                sstables::test(fresh).data_file() = file(counting);
                read_measure r;
                const auto stats_before = parquet::local_shard_stats;
                auto& sem = env.semaphore();
                const auto base = sem.consumed_resources().memory;
                auto rd = make(fresh, env.make_reader_permit());
                while (auto mf = rd().get()) {
                    r.peak_memory = std::max(r.peak_memory, sem.consumed_resources().memory - base);
                }
                rd.close().get();
                sstables::test(fresh).data_file() = original;
                testlog.debug("requests: {}", counting->requests);
                r.index_reads = parquet::local_shard_stats.offset_index_reads - stats_before.offset_index_reads;
                r.pages = parquet::local_shard_stats.data_pages_read - stats_before.data_pages_read;
                r.dictionary_pages = parquet::local_shard_stats.dictionary_pages_read - stats_before.dictionary_pages_read;
                r.reads = counting->reads;
                r.bytes = counting->bytes;
                return r;
            };
            const auto file_size = sst->ondisk_data_size();
            const auto scan = measure(nullptr, [&] (shared_sstable x, reader_permit p) { return x->make_full_scan_reader(s, p); });
            testlog.info("{} columns, {} leaves, {} row groups, {} bytes: full scan: {} reads, {} bytes, {:.1f} reads per MiB, peak memory {}",
                    columns, leaves, summary.row_groups(), file_size, scan.reads, scan.bytes, scan.reads * double(1 << 20) / file_size, scan.peak_memory);
            // A scan reads every byte once, apart from the blocks at the
            // ends of its requests, which are aligned to 4 KiB (the
            // alignment of counting_file_impl).
            const uint64_t alignment = 4096;
            BOOST_REQUIRE_LE(scan.bytes, file_size + 2 * alignment * scan.reads);
            uint64_t largest_region = 0;
            for (uint32_t g = 0; g < summary.row_groups(); ++g) {
                largest_region = std::max(largest_region, summary.region_size(g) + summary.row_group(g).offset_index_length);
            }
            // The window is at most a row group, plus the pages that the
            // cursors hold, plus one more row group's OffsetIndexes.
            BOOST_REQUIRE_LE(uint64_t(scan.peak_memory), 3 * std::max<uint64_t>(largest_region, 640 << 10));

            // The partitions are those of the local shard.
            const auto& pk = muts[muts.size() / 2].decorated_key();
            const auto pr = dht::partition_range::make_singular(pk);
            auto point_slice = [&] (int row) {
                return partition_slice_builder(*s).with_range(query::clustering_range::make_singular(
                        clustering_key::from_single_value(*s, int32_type->decompose(int32_t(row))))).build();
            };
            auto point = [&] (shared_sstable warm, int row) {
                auto slice = point_slice(row);
                return measure(warm, [&] (shared_sstable x, reader_permit p) { return x->make_reader(s, p, pr, slice); });
            };
            // The first read fills the caches of OffsetIndexes and dictionaries.
            auto warm = env.reusable_sst(s, sst).get();
            point(warm, rows / 2);
            const auto warm_point = point(warm, rows / 2 + 1);
            const auto other_point = point(warm, rows / 4);
            auto describe = [] (const read_measure& r) {
                return fmt::format("{} reads, {} bytes, {} pages, {} dictionary pages, {} OffsetIndex blocks", r.reads, r.bytes, r.pages,
                        r.dictionary_pages, r.index_reads);
            };
            testlog.info("{} columns: point read: {}; another row: {}, peak memory {}",
                    columns, describe(warm_point), describe(other_point), other_point.peak_memory);
            // A page per leaf, and no dictionary, because the values are
            // random. At most one request per page, plus one for each page
            // that crosses a multiple of the largest request.
            for (const auto& r : {warm_point, other_point}) {
                BOOST_REQUIRE_EQUAL(r.pages, leaves);
                BOOST_REQUIRE_LE(r.reads, leaves + r.bytes / (128 << 10) + 1);
            }

            const auto rs = s->make_reversed();
            const auto rev_slice = query::reverse_slice(*s, partition_slice_builder(*s).with_range(query::clustering_range::make(
                    {clustering_key::from_single_value(*s, int32_type->decompose(int32_t(rows - 100))), true},
                    {clustering_key::from_single_value(*s, int32_type->decompose(int32_t(rows - 1))), true})).build());
            const auto reverse = measure(nullptr, [&] (shared_sstable x, reader_permit p) { return x->make_reader(rs, p, pr, rev_slice); });
            testlog.info("{} columns: reverse slice of 100 rows: {} reads, {} bytes, peak memory {}", columns, reverse.reads, reverse.bytes, reverse.peak_memory);
            // Nothing is read twice, apart from the blocks at the ends of
            // the requests. The files are small, so the slice's pages may
            // cover much of them.
            BOOST_REQUIRE_LE(reverse.bytes, file_size + 2 * alignment * reverse.reads);

            // A compaction reads several sstables at once.
            std::vector<shared_sstable> ssts;
            for (int i = 0; i < 4; ++i) {
                ssts.push_back(write(env, s, int_columns_partitions(s, partitions, rows, 100 + i), mu_parquet, tweak));
            }
            auto permit = env.make_reader_permit();
            std::vector<mutation_reader> readers;
            for (auto& x : ssts) {
                readers.push_back(x->make_full_scan_reader(s, permit));
            }
            auto& sem = env.semaphore();
            const auto base = sem.consumed_resources().memory;
            int64_t peak = 0;
            auto rd = make_combined_reader(s, permit, std::move(readers));
            while (auto mf = rd().get()) {
                peak = std::max(peak, sem.consumed_resources().memory - base);
            }
            rd.close().get();
            testlog.info("{} columns: compaction of 4 sstables: peak memory {}", columns, peak);
            BOOST_REQUIRE_LE(uint64_t(peak), 4 * 3 * std::max<uint64_t>(largest_region, 640 << 10));
        }
    }).get();
}

// Read-ahead stops at the end of the reader's current partition range. A
// reader that may be fast-forwarded to another range reads no further than
// one that may not.
SEASTAR_THREAD_TEST_CASE(test_read_ahead_stops_at_the_end_of_the_range) {
    test_env::do_with_async([] (test_env& env) {
        auto s = int_columns_table(5);
        // The partitions are those of the local shard.
        const auto muts = int_columns_partitions(s, 64, 150, 9);
        const size_t n = muts.size();
        BOOST_REQUIRE_GE(n, 16);
        auto sst = write(env, s, muts, mu_parquet, [] (sstable_writer_config& cfg) {
            cfg.parquet_page_set_size = 4096;
            cfg.parquet_min_page_size = 1024;
            cfg.parquet_row_group_size = 16 << 10;
        });
        BOOST_REQUIRE_GE(sst->get_parquet_file_summary().row_groups(), 6);
        auto range = [&] (size_t first, size_t last) {
            return dht::partition_range::make({muts[first].decorated_key(), true}, {muts[last].decorated_key(), true});
        };
        const dht::partition_range_vector ranges{range(n / 8, n / 8 + 2), range(5 * n / 8, 5 * n / 8 + 2)};

        // Reads `ranges` in turn with a fresh sstable object, and returns
        // the end of the furthest read of the Data file after each range.
        auto furthest = [&] (const dht::partition_range_vector& ranges, mutation_reader::forwarding fwd_mr) {
            auto fresh = env.reusable_sst(s, sst).get();
            auto counting = make_shared<counting_file_impl>(sstables::test(fresh).data_file());
            auto original = sstables::test(fresh).data_file();
            sstables::test(fresh).data_file() = file(counting);
            auto permit = env.make_reader_permit();
            auto rd = fresh->make_reader(s, permit, ranges.front(), s->full_slice(), nullptr, streamed_mutation::forwarding::no, fwd_mr);
            auto close = deferred_close(rd);
            std::vector<uint64_t> ends;
            for (size_t i = 0; i < ranges.size(); ++i) {
                if (i) {
                    rd.fast_forward_to(ranges[i]).get();
                }
                while (rd().get()) {
                }
                uint64_t end = 0;
                for (const auto& [offset, size] : counting->requests) {
                    end = std::max(end, offset + size);
                }
                ends.push_back(end);
            }
            sstables::test(fresh).data_file() = original;
            return ends;
        };
        const auto forwarded = furthest(ranges, mutation_reader::forwarding::yes);
        const auto first = furthest({ranges[0]}, mutation_reader::forwarding::no);
        const auto second = furthest({ranges[1]}, mutation_reader::forwarding::no);
        testlog.info("file of {} bytes: forwarded reads up to {} and {}, single ranges up to {} and {}",
                sst->ondisk_data_size(), forwarded[0], forwarded[1], first[0], second[0]);
        BOOST_REQUIRE_LT(first[0], sst->ondisk_data_size() / 2);
        BOOST_REQUIRE_LE(forwarded[0], first[0]);
        BOOST_REQUIRE_LE(forwarded[1], second[0]);
    }).get();
}

// A reader that may be fast-forwarded to another partition range keeps its
// pages and its streamed row groups at the end of a range, because the next
// range often starts in them. Cleanup compaction and vnode streaming read
// so, through make_multi_range_reader(). Here one reader is fast-forwarded
// over 40 token ranges with a gap of one partition between them, as a bulk
// read with the full slice (a sequential read, which streams), and as a
// read with a clustering slice (a random read). When the reader dropped its
// pages at the end of each range, it read the file 8 times. A fast-forward
// to a range far away drops the pages of the row groups before it.
SEASTAR_THREAD_TEST_CASE(test_fast_forwarded_reader_reads_the_file_once) {
    test_env::do_with_async([] (test_env& env) {
        auto s = int_columns_table(5);
        // The partitions are those of the local shard.
        const auto muts = int_columns_partitions(s, 8000, 4, 13);
        const size_t n = muts.size();
        auto sst = write(env, s, muts, mu_parquet, [] (sstable_writer_config& cfg) {
            cfg.parquet_page_set_size = 16384;
            cfg.parquet_min_page_size = 4096;
            cfg.parquet_row_group_size = 64 << 10;
        });
        const auto& summary = sst->get_parquet_file_summary();
        BOOST_REQUIRE_GE(summary.row_groups(), 4);
        const size_t count = 40;
        const size_t step = n / count;
        BOOST_REQUIRE_GE(step, 4);
        dht::partition_range_vector ranges;
        std::vector<std::vector<mutation>> expected;
        for (size_t i = 0; i < count; ++i) {
            const size_t first = i * step;
            const size_t last = (i + 1) * step - 1;
            ranges.push_back(dht::to_partition_range(dht::token_range::make(
                    {muts[first].decorated_key().token(), false}, {muts[last].decorated_key().token(), true})));
            expected.emplace_back(muts.begin() + first + 1, muts.begin() + last + 1);
        }
        const auto sliced = partition_slice_builder(*s).with_range(query::clustering_range::make_starting_with(
                clustering_key::from_single_value(*s, int32_type->decompose(int32_t(0))))).build();
        const uint64_t file_size = sst->ondisk_data_size();
        for (const auto& [name, slice] : {std::pair("full slice", &s->full_slice()), std::pair("clustering slice", &sliced)}) {
            auto fresh = env.reusable_sst(s, sst).get();
            auto counting = make_shared<counting_file_impl>(sstables::test(fresh).data_file());
            auto original = sstables::test(fresh).data_file();
            sstables::test(fresh).data_file() = file(counting);
            auto permit = env.make_reader_permit();
            if (slice == &s->full_slice()) {
                permit.set_bulk_read();
            }
            auto rd = fresh->make_reader(s, permit, ranges.front(), *slice, nullptr,
                    streamed_mutation::forwarding::no, mutation_reader::forwarding::yes);
            auto close = deferred_close(rd);
            for (size_t i = 0; i < ranges.size(); ++i) {
                if (i) {
                    rd.fast_forward_to(ranges[i]).get();
                }
                check_equal(read_partitions(rd), expected[i]);
            }
            close.close_now();
            sstables::test(fresh).data_file() = original;
            testlog.info("{}: file of {} bytes in {} row groups, {} ranges: {} reads, {} bytes", name, file_size, summary.row_groups(),
                    ranges.size(), counting->reads, counting->bytes);
            // Each byte is read about once. The blocks at the ends of the
            // requests may be read twice.
            BOOST_REQUIRE_LE(counting->bytes, file_size * 3 / 2);
        }

        // The memory that the read holds after the first range, and after
        // a fast-forward to the last range, in the last row group. The read
        // streams, and the first range is in the first row group, which the
        // fast-forward drops with the pages.
        auto& sem = env.semaphore();
        const auto base = sem.consumed_resources().memory;
        auto fresh = env.reusable_sst(s, sst).get();
        auto permit = env.make_reader_permit();
        permit.set_bulk_read();
        auto rd = fresh->make_reader(s, permit, ranges.front(), s->full_slice(), nullptr,
                streamed_mutation::forwarding::no, mutation_reader::forwarding::yes);
        auto close = deferred_close(rd);
        check_equal(read_partitions(rd), expected.front());
        const auto at_end = sem.consumed_resources().memory - base;
        rd.fast_forward_to(ranges.back()).get();
        const auto forwarded = sem.consumed_resources().memory - base;
        const int64_t first_row_group = summary.region_size(0) + summary.row_group(0).offset_index_length;
        testlog.info("memory: {} at the end of the first range, {} after a fast-forward to the last range, the first row group has {} bytes",
                at_end, forwarded, first_row_group);
        BOOST_REQUIRE_GE(at_end - forwarded, first_row_group);
        check_equal(read_partitions(rd), expected.back());
    }).get();
}

// The read side of a table with many columns makes no allocation above
// 128 KiB: the footer summary, the mapping, the read plan, and the reader.
// The sstable is written before the check, which covers reads only.
SEASTAR_THREAD_TEST_CASE(test_many_columns_read_allocations) {
    test_env::do_with_async([] (test_env& env) {
        // Each column has one leaf in the file, and 7 nodes in the mapping.
        auto s = int_columns_table(2000);
        const auto muts = int_columns_partitions(s, 2, 2, 11);
        auto sst = write(env, s, muts, mu_parquet);
        BOOST_REQUIRE_GT(sst->get_parquet_file_summary().columns().size(), 2000);
        auto read = [&] {
            auto fresh = env.reusable_sst(s, sst).get();
            return read_all(fresh->make_reader(s, env.make_reader_permit(), query::full_partition_range, s->full_slice()));
        };
        const std::vector<mutation> expected(muts.begin(), muts.end());
        check_equal(read(), expected);
        const auto before = seastar::memory::stats();
        std::vector<mutation> actual;
        {
            const seastar::memory::scoped_large_allocation_warning_threshold guard((128 << 10) + 1);
            actual = read();
        }
        BOOST_REQUIRE_EQUAL(seastar::memory::stats().large_allocations(), before.large_allocations());
        check_equal(actual, expected);
    }).get();
}

namespace {

// The golden sstables in test/resource/sstables/parquet/golden: `mu_parquet`
// sstables of golden_mutations(), written once by an earlier build. They
// guard the reading of Data files that are already on disk, so a change of
// the writer and the reader that still passes every round trip cannot stop
// them from opening. Each case covers a part of the format: a compression
// codec, many row groups with late chunks, or a dictionary fallback.
//
// The test reads them by default. With the environment variable
// SCYLLA_TEST_PARQUET_GOLDEN_OUTPUT_DIR set, it writes them to that
// directory with the current writer, checks that each has the shape of its
// case, and reads them from there. To update the golden sstables after an
// intended change of the format, run it like that and copy the directory
// over test/resource/sstables/parquet/golden.
constexpr auto golden_dir = "test/resource/sstables/parquet/golden";
constexpr auto golden_output_dir_variable = "SCYLLA_TEST_PARQUET_GOLDEN_OUTPUT_DIR";

struct golden_case {
    const char* name;
    compression_parameters::algorithm algorithm;
    parquet::compression_codec codec;
    tweak_config tweak;
    // Several row groups, and late chunks of the column `late`.
    bool many_row_groups = false;
    // Chunks of `v` start with a dictionary and fall back from it when the
    // dictionary reaches a small limit. The case has the tunables of
    // small_row_groups, and the writer must fall back more often than for
    // small_row_groups.
    bool dictionary_fallback = false;
};

const tweak_config golden_small_row_groups = [] (sstable_writer_config& cfg) {
    cfg.parquet_page_set_size = 512;
    cfg.parquet_min_page_size = 128;
    cfg.parquet_row_group_size = 4096;
};

const std::vector<golden_case> golden_cases = {
    {.name = "uncompressed", .algorithm = compression_parameters::algorithm::none, .codec = parquet::compression_codec::uncompressed},
    {.name = "lz4", .algorithm = compression_parameters::algorithm::lz4, .codec = parquet::compression_codec::lz4_raw},
    {.name = "snappy", .algorithm = compression_parameters::algorithm::snappy, .codec = parquet::compression_codec::snappy},
    {.name = "deflate", .algorithm = compression_parameters::algorithm::deflate, .codec = parquet::compression_codec::gzip},
    {.name = "zstd", .algorithm = compression_parameters::algorithm::zstd, .codec = parquet::compression_codec::zstd},
    {
        .name = "small_row_groups",
        .algorithm = compression_parameters::algorithm::lz4,
        .codec = parquet::compression_codec::lz4_raw,
        .tweak = golden_small_row_groups,
        .many_row_groups = true,
    },
    {
        .name = "dictionary_fallback",
        .algorithm = compression_parameters::algorithm::lz4,
        .codec = parquet::compression_codec::lz4_raw,
        .tweak = [] (sstable_writer_config& cfg) {
            golden_small_row_groups(cfg);
            cfg.parquet_dictionary_page_limit = 128;
        },
        .many_row_groups = true,
        .dictionary_fallback = true,
    },
};

schema_ptr golden_table(compression_parameters::algorithm algorithm) {
    auto ut = user_type_impl::get_instance("ks", to_bytes("ut"), {to_bytes("a"), to_bytes("b")}, {int32_type, utf8_type}, true);
    // One shard, so that the sharding metadata in Scylla.db is one range,
    // whatever the shard count of the run that writes the sstables.
    return schema_builder(1, "ks", "golden")
            .with_column("p1", int32_type, column_kind::partition_key)
            .with_column("p2", utf8_type, column_kind::partition_key)
            .with_column("c1", reversed_type_impl::get_instance(int32_type), column_kind::clustering_key)
            .with_column("c2", utf8_type, column_kind::clustering_key)
            .with_column("s", int32_type, column_kind::static_column)
            .with_column("v", utf8_type)
            .with_column("i", int32_type)
            .with_column("d", double_type)
            .with_column("m", map_type_impl::get_instance(int32_type, utf8_type, true))
            .with_column("st", set_type_impl::get_instance(int32_type, true))
            .with_column("l", list_type_impl::get_instance(utf8_type, true))
            .with_column("u", ut)
            .with_column("f", list_type_impl::get_instance(int32_type, false))
            .with_column("late", int32_type)
            .with_column("big", utf8_type)
            .set_compressor_params(compression_parameters(algorithm))
            .build();
}

// The content of every golden sstable. It is fixed: it uses no random
// values and no current time. A change of it needs new golden sstables.
//
// It has partition and range tombstones, row deletions, static rows, rows
// without a marker, live, dead, and expiring cells, empty values of
// fixed-width types in keys and cells, NaN and -0.0, a value of 20000 bytes
// in the column `big`,
// collections with tombstones and dead elements, a non-frozen UDT, and a
// column `late` that only the last two partitions have.
utils::chunked_vector<mutation> golden_mutations(schema_ptr s) {
    constexpr api::timestamp_type ts = 1700000000000000;
    const auto time = [] (int64_t seconds) { return gc_clock::time_point(gc_clock::duration(seconds)); };
    const auto deletion_time = time(1700000000);
    const auto expiry = time(2000000000);
    const auto ttl = gc_clock::duration(3600);
    const auto member = atomic_cell::collection_member::yes;
    const auto col = [&] (std::string_view name) -> const column_definition& { return *s->get_column_definition(to_bytes(name)); };
    const bytes list_key1 = timeuuid_type->decompose(utils::UUID("d2177dd0-eaa2-11de-a572-001b779c76e3"));
    const bytes list_key2 = timeuuid_type->decompose(utils::UUID("d2177dd1-eaa2-11de-a572-001b779c76e3"));

    utils::chunked_vector<mutation> muts;
    for (int32_t p = 0; p < 12; ++p) {
        // An empty value of a fixed-width type in the partition key.
        const bytes p1 = p == 11 ? bytes() : int32_type->decompose(p);
        mutation m(s, partition_key::from_exploded(*s, {p1, utf8_type->decompose(fmt::format("partition {}", p))}));
        if (p % 4 == 1) {
            m.partition().apply(tombstone(ts - 10, deletion_time));
        }
        if (p % 3 == 0) {
            m.set_static_cell(col("s"), atomic_cell::make_live(*int32_type, ts, int32_type->decompose(p)));
        } else if (p == 5) {
            m.set_static_cell(col("s"), atomic_cell::make_live(*int32_type, ts, int32_type->decompose(p), expiry, ttl));
        }
        const auto prefix = [&] (int32_t c1) { return clustering_key_prefix::from_exploded(*s, {int32_type->decompose(c1)}); };
        if (p % 2 == 0) {
            // c1 is in descending order, so the range from 4 down to 2.
            m.partition().apply_delete(*s, range_tombstone(prefix(4), bound_kind::incl_start, prefix(2), bound_kind::incl_end,
                    tombstone(ts - 5, deletion_time)));
        }
        for (int32_t r = 0; r < 10; ++r) {
            const auto t = ts + r;
            // An empty value of a fixed-width type in the clustering key.
            const bytes c1 = r == 9 ? bytes() : int32_type->decompose(r);
            auto ck = clustering_key::from_exploded(*s, {c1, utf8_type->decompose(fmt::format("row {}", r))});
            if (r % 5 != 4) {
                m.partition().clustered_row(*s, ck).apply(row_marker(t));
            }
            if (r == 7 && p % 2 == 0) {
                m.partition().apply_delete(*s, ck, tombstone(ts - 1, deletion_time));
            }
            // Each value repeats in five rows, so that a dictionary wins,
            // until it reaches a small limit.
            const auto v = fmt::format("a value that repeats in five rows, number {}", (p * 10 + r) / 5);
            m.set_clustered_cell(ck, col("v"), atomic_cell::make_live(*utf8_type, t, utf8_type->decompose(v)));
            if (p == 2 && r == 3) {
                m.set_clustered_cell(ck, col("big"), atomic_cell::make_live(*utf8_type, t, utf8_type->decompose(sstring(20000, 'x'))));
            }
            switch (r % 4) {
            case 0:
                m.set_clustered_cell(ck, col("i"), atomic_cell::make_live(*int32_type, t, int32_type->decompose(p * 100 + r)));
                break;
            case 1:
                m.set_clustered_cell(ck, col("i"), atomic_cell::make_live(*int32_type, t, bytes()));
                break;
            case 2:
                m.set_clustered_cell(ck, col("i"), atomic_cell::make_dead(t, deletion_time));
                break;
            default:
                m.set_clustered_cell(ck, col("i"), atomic_cell::make_live(*int32_type, t, int32_type->decompose(r), expiry, ttl));
                break;
            }
            const double d = r % 3 == 0 ? std::numeric_limits<double>::quiet_NaN() : r % 3 == 1 ? -0.0 : p + r / 10.0;
            m.set_clustered_cell(ck, col("d"), atomic_cell::make_live(*double_type, t, double_type->decompose(d)));
            if (r % 2 == 0) {
                collection_mutation_writer mw(r == 4 ? tombstone(t - 1, deletion_time) : tombstone{});
                mw.push_back(managed_bytes(int32_type->decompose(r)), atomic_cell::make_live(*utf8_type, t, utf8_type->decompose(sstring("a")), member));
                mw.push_back(managed_bytes(int32_type->decompose(r + 1)), atomic_cell::make_dead(t, deletion_time));
                m.set_clustered_cell(ck, col("m"), std::move(mw).finish());
            }
            if (r % 3 == 0) {
                collection_mutation_writer sw(tombstone{});
                sw.push_back(managed_bytes(int32_type->decompose(1)), atomic_cell::make_live(*bytes_type, t, bytes(), member));
                sw.push_back(managed_bytes(int32_type->decompose(2)), atomic_cell::make_live(*bytes_type, t, bytes(), expiry, ttl, member));
                sw.push_back(managed_bytes(int32_type->decompose(r + 10)), atomic_cell::make_live(*bytes_type, t, bytes(), member));
                m.set_clustered_cell(ck, col("st"), std::move(sw).finish());
            }
            if (r % 4 == 0) {
                collection_mutation_writer lw(tombstone{});
                lw.push_back(managed_bytes(list_key1), atomic_cell::make_live(*utf8_type, t, utf8_type->decompose(sstring("first")), member));
                lw.push_back(managed_bytes(list_key2), atomic_cell::make_live(*utf8_type, t, utf8_type->decompose(sstring("second")), member));
                m.set_clustered_cell(ck, col("l"), std::move(lw).finish());
            }
            if (r % 5 == 1) {
                collection_mutation_writer uw(r == 6 ? tombstone(t - 1, deletion_time) : tombstone{});
                uw.push_back(managed_bytes(serialize_field_index(0)), atomic_cell::make_live(*int32_type, t, int32_type->decompose(r), member));
                uw.push_back(managed_bytes(serialize_field_index(1)), r == 6
                        ? atomic_cell::make_dead(t, deletion_time)
                        : atomic_cell::make_live(*utf8_type, t, utf8_type->decompose(sstring("b")), expiry, ttl, member));
                m.set_clustered_cell(ck, col("u"), std::move(uw).finish());
            }
            if (r % 2 == 1) {
                const auto& f_type = static_cast<const list_type_impl&>(*col("f").type);
                const auto f = make_list_value(col("f").type, list_type_impl::native_type{data_value(r), data_value(r + 1)});
                m.set_clustered_cell(ck, col("f"), atomic_cell::make_live(f_type, t, f.serialize_nonnull()));
            }
        }
        muts.push_back(std::move(m));
    }
    std::ranges::sort(muts, mutation_decorated_key_less_comparator());
    for (size_t i = muts.size() - 2; i < muts.size(); ++i) {
        for (const auto& row : muts[i].partition().clustered_rows()) {
            const auto c1 = row.key().explode(*s)[0];
            if (!c1.empty()) {
                muts[i].set_clustered_cell(row.key(), col("late"), atomic_cell::make_live(*int32_type, ts, c1));
            }
        }
    }
    return muts;
}

// Writes the golden sstable of `c` to `dir` with the current writer, checks
// that it has late chunks if the case asks for them, and returns the number
// of dictionary fallbacks.
uint64_t write_golden_sstable(test_env& env, const golden_case& c, const sstring& dir) {
    std::filesystem::remove_all(dir.c_str());
    std::filesystem::create_directories(dir.c_str());
    auto s = golden_table(c.algorithm);
    const auto muts = golden_mutations(s);
    const auto before = parquet::local_shard_stats;
    auto sst = env.make_sstable(s, dir, generation_type(1), mu_parquet);
    auto cfg = env.manager().configure_writer("test");
    if (c.tweak) {
        c.tweak(cfg);
    }
    sst->write_components(make_mutation_reader_from_mutations(s, env.make_reader_permit(), muts), muts.size(), s, cfg, encoding_stats{}).get();
    const auto& stats = parquet::local_shard_stats;
    BOOST_REQUIRE_EQUAL(stats.late_chunks_written > before.late_chunks_written, c.many_row_groups);
    const auto fallbacks = stats.dictionary_fallbacks - before.dictionary_fallbacks;
    testlog.info("wrote the golden sstable {}, with {} dictionary fallbacks", c.name, fallbacks);
    return fallbacks;
}

// Reads the golden sstable of `c` in `dir`, and compares it with
// golden_mutations().
void check_golden_sstable(test_env& env, const golden_case& c, const sstring& dir) {
    testlog.info("checking the golden sstable {}", c.name);
    auto s = golden_table(c.algorithm);
    const auto muts = golden_mutations(s);
    auto sst = env.make_sstable(s, dir, generation_type(1), mu_parquet);
    sst->load(s->get_sharder()).get();

    const auto& summary = sst->get_parquet_file_summary();
    BOOST_REQUIRE_EQUAL(summary.rows() > 0, true);
    BOOST_REQUIRE_EQUAL(summary.row_groups() > 1, c.many_row_groups);
    bool late = false;
    bool dictionary = false;
    for (parquet::leaf_index l = 0; l < summary.columns().size(); ++l) {
        BOOST_REQUIRE(summary.column(l).codec == c.codec);
        late |= summary.column(l).first_in_place > 0;
        for (uint32_t g = 0; g < summary.row_groups(); ++g) {
            dictionary |= summary.has_dictionary(g, l);
        }
    }
    BOOST_REQUIRE_EQUAL(late, c.many_row_groups);
    BOOST_REQUIRE(dictionary);
    if (c.dictionary_fallback) {
        const auto v = summary.find_column({"v"});
        BOOST_REQUIRE(v);
        BOOST_REQUIRE(summary.has_dictionary(0, *v));
    }

    auto permit = env.make_reader_permit();
    assert_that(sst->make_full_scan_reader(s, permit)).produces(muts).produces_end_of_stream();
    assert_that(sst->make_reader(s, permit, query::full_partition_range, s->full_slice())).produces(muts).produces_end_of_stream();
    const auto rs = s->make_reversed();
    const auto reversed_slice = query::reverse_slice(*s, s->full_slice());
    for (const auto& m : muts) {
        const auto pr = dht::partition_range::make_singular(m.decorated_key());
        assert_that(sst->make_reader(s, permit, pr, s->full_slice())).produces(m).produces_end_of_stream();
        check_equal(read_all(sst->make_reader(rs, permit, pr, reversed_slice)), {reverse(m)});
    }
    BOOST_REQUIRE(validate_checksums_and_digests(sst, permit).get().status == validate_checksums_status::valid);
    BOOST_REQUIRE_EQUAL(validation_errors(env, sst), 0);
}

} // anonymous namespace

SEASTAR_THREAD_TEST_CASE(test_golden_sstables) {
    test_env::do_with_async([] (test_env& env) {
        const char* output_dir = std::getenv(golden_output_dir_variable);
        const sstring root = output_dir ? output_dir : golden_dir;
        std::map<std::string_view, uint64_t> fallbacks;
        for (const auto& c : golden_cases) {
            const auto dir = fmt::format("{}/{}", root, c.name);
            if (output_dir) {
                fallbacks[c.name] = write_golden_sstable(env, c, dir);
                if (c.dictionary_fallback) {
                    BOOST_REQUIRE_GT(fallbacks[c.name], fallbacks.at("small_row_groups"));
                }
            }
            check_golden_sstable(env, c, dir);
        }
    }).get();
}
