/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#undef SEASTAR_TESTING_MAIN
#include <seastar/util/closeable.hh>
#include <seastar/testing/test_case.hh>

#include <algorithm>
#include <fstream>
#include <iterator>
#include <map>
#include <set>
#include <span>
#include <string>

#include "dht/i_partitioner.hh"
#include "test/lib/cql_test_env.hh"
#include "test/lib/reader_concurrency_semaphore.hh"
#include "types/types.hh"
#include "schema/schema.hh"
#include "replica/database.hh"
#include "locator/tablets.hh"
#include "readers/mutation_reader.hh"
#include "mutation/mutation.hh"
#include "sstables/exceptions.hh"
#include "sstables/parquet/file_summary.hh"
#include "sstables/parquet/metadata.hh"
#include "sstables/parquet/page_decoder.hh"
#include "sstables/parquet/thrift.hh"
#include "utils/fragmented_temporary_buffer.hh"
#include "test/lib/sstable_utils.hh"
#include "db/commitlog/commitlog.hh"
#include "db/config.hh"

BOOST_AUTO_TEST_SUITE(table_streaming_reader_test)

// Verifies that the streaming reader can read memtables from multiple tablets
// (storage groups) on the same shard. The test creates a streaming reader on
// two token ranges belonging to different tablets and verifies that the
// memtable data from both tablets is read, while data from other tablets are not.
SEASTAR_TEST_CASE(test_streaming_reader_reads_all_tablets_memtables) {
    if (this_smp_shard_count() > 1) {
        std::cerr << "Cannot run test " << get_name() << " with this_smp_shard_count() > 2" << std::endl;
        return make_ready_future<>();
    }
    return do_with_cql_env_thread([] (cql_test_env& e) {
        auto ks_name = sstring("test_ks");
        // The test runs on a single shard (see custom_args in test_config.yaml),
        // so this shard owns all tablets.
        e.execute_cql(format("CREATE KEYSPACE {} "
                "WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} "
                "AND tablets = {{'enabled': true, 'initial': 4}}", ks_name)).get();
        e.execute_cql(format("CREATE TABLE {}.t (pk int PRIMARY KEY, v int)", ks_name)).get();

        auto& db = e.local_db();
        auto s = db.find_schema(ks_name, "t");
        auto uuid = s->id();
        auto& table = db.find_column_family(uuid);

        auto& stm = db.get_shared_token_metadata();
        const auto& tmap = stm.get()->tablets().get_tablet_map(uuid);

        // Find one representative partition key per tablet.
        // Data is applied to the memtable (not flushed) so that the streaming
        // reader must go through add_memtables_to_reader_list(). The tablet map
        // is ordered by token, so iterating it in ascending tablet_id order also
        // yields keys in ascending token order (required for sorted ranges).
        std::map<locator::tablet_id, dht::decorated_key> keys_by_tablet;
        for (int32_t i = 0; i < 100000 && keys_by_tablet.size() < 3; ++i) {
            auto pkey = partition_key::from_single_value(*s, int32_type->decompose(i));
            auto dk = dht::decorate_key(*s, pkey);
            auto tid = tmap.get_tablet_id(dk.token());
            keys_by_tablet.try_emplace(tid, std::move(dk));
        }
        BOOST_REQUIRE_MESSAGE(keys_by_tablet.size() >= 3, "Could not find keys in three distinct tablets");

        // Pick three tablets in ascending token order. Insert one key to each
        // one of them and then stream the outer two (non-adjacent) tablets.
        auto it = keys_by_tablet.begin();
        const dht::decorated_key& low_key = (it++)->second;
        const dht::decorated_key& mid_key = (it++)->second;
        const dht::decorated_key& high_key = (it++)->second;

        auto apply = [&] (const dht::decorated_key& dk, int32_t v) {
            mutation m(s, dk);
            m.set_clustered_cell(clustering_key_prefix::make_empty(), "v", v, api::new_timestamp());
            db.apply(s, freeze(m), tracing::trace_state_ptr(), db::commitlog::force_sync::no, db::no_timeout).get();
        };
        apply(low_key, 1);
        apply(mid_key, 2);
        apply(high_key, 3);

        // Two sorted, disjoint singular ranges in non-adjacent tablets. The
        // middle tablet is not covered by any range.
        dht::partition_range_vector ranges;
        ranges.push_back(dht::partition_range::make_singular(low_key));
        ranges.push_back(dht::partition_range::make_singular(high_key));

        tests::reader_concurrency_semaphore_wrapper semaphore;
        auto reader = table.make_streaming_reader(s, semaphore.make_permit(), ranges, gc_clock::now());
        auto close_reader = deferred_close(reader);

        std::set<dht::decorated_key, dht::decorated_key::less_comparator> read_keys{
                dht::decorated_key::less_comparator(s)};
        while (auto mutation = read_mutation_from_mutation_reader(reader).get()) {
            read_keys.insert(mutation->decorated_key());
        }

        BOOST_REQUIRE_MESSAGE(read_keys.contains(low_key),
                "Streaming reader missed the partition in the first range's tablet");
        BOOST_REQUIRE_MESSAGE(read_keys.contains(high_key),
                "Streaming reader missed the partition in the second range's tablet");
        BOOST_REQUIRE_MESSAGE(!read_keys.contains(mid_key),
                "Streaming reader returned a partition from an unrequested tablet");
    });
}

// Damages the Data component of `sst`, and returns the message of the
// integrity check which a read of the damaged sstable fails.
// In a native Data file, the damage overwrites the beginning of the file, and
// fails the chunk checksum, which only a reader that checks integrity
// verifies. In a Parquet Data file, the damage flips the last byte of the
// first data page of a column. The structure of the file stays intact, so
// only the checksum of the page detects the damage. A Parquet reader checks
// the checksum of every page that it reads, with or without an integrity
// check.
static sstring corrupt_data_component(const sstables::shared_sstable& sst) {
    namespace pq = sstables::parquet;
    const auto path = sstables::test(sst).filename(component_type::Data).native();
    if (!sstables::has_parquet_data_file(sst->get_version())) {
        auto f = open_file_dma(path, open_flags::wo).get();
        auto len = f.disk_write_dma_alignment();
        auto buf = temporary_buffer<char>::aligned(f.memory_dma_alignment(), len);
        std::fill(buf.get_write(), buf.get_write() + len, 0xba);
        f.dma_write(0, buf.get(), len).get();
        f.close().get();
        return "failed checksum";
    }
    std::string data;
    {
        std::ifstream f(path, std::ios::binary);
        data.assign(std::istreambuf_iterator<char>(f), {});
    }
    BOOST_REQUIRE_EQUAL(data.size(), sst->ondisk_data_size());
    const auto& summary = sst->get_parquet_file_summary();
    const auto& rg = summary.row_group(0);
    std::vector<temporary_buffer<char>> pieces;
    pieces.emplace_back(data.data() + rg.offset_index_offset, rg.offset_index_length);
    const auto idx = pq::decode_row_group_index(summary, 0, fragmented_temporary_buffer(std::move(pieces), rg.offset_index_length)).get();
    // The first column whose chunk in the row group has pages, which every
    // read of a row of the row group reads.
    pq::leaf_index c = 0;
    while (c < summary.columns().size() && (!summary.in_place(0, c) || summary.all_null(0, c))) {
        ++c;
    }
    BOOST_REQUIRE_LT(c, summary.columns().size());
    const auto& page = idx.page_at(c, 0);
    pq::thrift::decoder d(std::span<const char>(data.data() + page.offset, page.size));
    pq::parse_page_header(d);
    // The last byte of the page is in its body, after the header.
    BOOST_REQUIRE_LT(d.position(), page.size);
    std::fstream f(path, std::ios::in | std::ios::out | std::ios::binary);
    const uint64_t at = page.offset + page.size - 1;
    f.seekp(at);
    f.put(char(data[at] ^ 0x5a));
    BOOST_REQUIRE(f);
    return "page checksum mismatch";
}

static void require_malformed_sstable(mutation_reader& reader, const sstring& expected_message) {
    BOOST_REQUIRE_EXCEPTION(read_mutation_from_mutation_reader(reader).get(), sstables::malformed_sstable_exception,
            [&] (const sstables::malformed_sstable_exception& e) {
                return sstring(e.what()).find(expected_message) != sstring::npos;
            });
}

// Verifies that the streaming reader checks the integrity of the sstables
// it reads also when it reads a single partition of a table with tablets -
// which the table reads with the sstable set's single-partition reader.
// The test corrupts the Data component of an uncompressed sstable, whose
// checksums are verified only by a reader which checks integrity, and
// expects the read to fail the integrity check.
SEASTAR_TEST_CASE(test_streaming_reader_checks_integrity_of_single_partition) {
    if (this_smp_shard_count() > 1) {
        std::cerr << "Cannot run test " << get_name() << " with this_smp_shard_count() > 1" << std::endl;
        return make_ready_future<>();
    }
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE test_ks "
                "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                "AND tablets = {'enabled': true}").get();
        e.execute_cql("CREATE TABLE test_ks.t (pk int PRIMARY KEY, v int) "
                "WITH compression = {'sstable_compression': ''}").get();
        e.execute_cql("INSERT INTO test_ks.t (pk, v) VALUES (1, 1)").get();

        auto& db = e.local_db();
        auto s = db.find_schema("test_ks", "t");
        auto& table = db.find_column_family(s->id());
        table.flush().get();
        auto sstables = table.get_sstables();
        BOOST_REQUIRE_EQUAL(sstables->size(), 1);
        auto sst = *sstables->begin();

        const auto expected_message = corrupt_data_component(sst);

        auto dk = dht::decorate_key(*s, partition_key::from_single_value(*s, int32_type->decompose(1)));
        auto range = dht::partition_range::make_singular(dk);
        tests::reader_concurrency_semaphore_wrapper semaphore;
        auto reader = table.make_streaming_reader(s, semaphore.make_permit(), range, gc_clock::now());
        auto close_reader = deferred_close(reader);
        require_malformed_sstable(reader, expected_message);
    });
}

// Verifies that the streaming reader checks the integrity of the sstables
// it reads also when it reads a single partition of a table with
// TimeWindowCompactionStrategy - which the table reads with the optimized
// single-partition reader of the time-series sstable set.
// The test corrupts the Data component of an uncompressed sstable, whose
// checksums are verified only by a reader which checks integrity, and
// expects the read to fail the integrity check.
SEASTAR_TEST_CASE(test_streaming_reader_checks_integrity_of_single_partition_twcs) {
    if (this_smp_shard_count() > 1) {
        std::cerr << "Cannot run test " << get_name() << " with this_smp_shard_count() > 1" << std::endl;
        return make_ready_future<>();
    }
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE test_ks "
                "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                "AND tablets = {'enabled': false}").get();
        e.execute_cql("CREATE TABLE test_ks.t (pk int, ck int, v int, PRIMARY KEY (pk, ck)) "
                "WITH compaction = {'class': 'TimeWindowCompactionStrategy', 'enable_optimized_twcs_queries': 'true'} "
                "AND compression = {'sstable_compression': ''}").get();
        e.execute_cql("INSERT INTO test_ks.t (pk, ck, v) VALUES (1, 1, 1)").get();

        auto& db = e.local_db();
        auto s = db.find_schema("test_ks", "t");
        auto& table = db.find_column_family(s->id());
        table.flush().get();
        auto sstables = table.get_sstables();
        BOOST_REQUIRE_EQUAL(sstables->size(), 1);
        auto sst = *sstables->begin();

        const auto expected_message = corrupt_data_component(sst);

        auto dk = dht::decorate_key(*s, partition_key::from_single_value(*s, int32_type->decompose(1)));
        auto range = dht::partition_range::make_singular(dk);
        tests::reader_concurrency_semaphore_wrapper semaphore;
        const auto clustering_filter_count = table.cf_stats()->clustering_filter_count;
        auto reader = table.make_streaming_reader(s, semaphore.make_permit(), range, gc_clock::now());
        auto close_reader = deferred_close(reader);
        // Only the optimized single-partition reader uses the clustering filter.
        BOOST_REQUIRE_EQUAL(table.cf_stats()->clustering_filter_count, clustering_filter_count + 1);
        require_malformed_sstable(reader, expected_message);
    });
}

// Verifies that the streaming reader of a logstor table can move from one
// singular range to the next one. The multi-range reader asks its source for a
// reader that it can fast-forward, and a logstor reader of a singular range
// supports that only when it gets the forwarding flags.
SEASTAR_TEST_CASE(test_logstor_streaming_reader_forwards_across_singular_ranges) {
    if (this_smp_shard_count() > 1) {
        std::cerr << "Cannot run test " << get_name() << " with this_smp_shard_count() > 1" << std::endl;
        return make_ready_future<>();
    }
    auto db_cfg = make_shared<db::config>();
    db_cfg->experimental_features({db::experimental_features_t::feature::LOGSTOR});
    db_cfg->logstor_disk_size_in_mb(20);
    db_cfg->logstor_file_size_in_mb(1);
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE KEYSPACE test_ks "
                "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                "AND tablets = {'enabled': true}").get();
        e.execute_cql("CREATE TABLE test_ks.t (pk int PRIMARY KEY, v int) WITH storage_engine = 'logstor'").get();
        for (int pk = 0; pk < 3; ++pk) {
            e.execute_cql(format("INSERT INTO test_ks.t (pk, v) VALUES ({}, {})", pk, pk)).get();
        }

        auto& db = e.local_db();
        auto s = db.find_schema("test_ks", "t");
        auto& table = db.find_column_family(s->id());

        std::vector<dht::decorated_key> keys;
        for (int pk = 0; pk < 3; ++pk) {
            keys.push_back(dht::decorate_key(*s, partition_key::from_single_value(*s, int32_type->decompose(pk))));
        }
        std::ranges::sort(keys, dht::decorated_key::less_comparator(s));

        auto read_keys = [&] (mutation_reader& reader) {
            std::vector<dht::decorated_key> read;
            while (auto m = read_mutation_from_mutation_reader(reader).get()) {
                read.push_back(m->decorated_key());
            }
            return read;
        };
        auto require_keys = [&] (const std::vector<dht::decorated_key>& actual, const std::vector<dht::decorated_key>& expected) {
            BOOST_REQUIRE_EQUAL(actual.size(), expected.size());
            for (size_t i = 0; i < actual.size(); ++i) {
                BOOST_REQUIRE(actual[i].equal(*s, expected[i]));
            }
        };

        tests::reader_concurrency_semaphore_wrapper semaphore;

        // The multi-range overload, with the middle key left out.
        {
            dht::partition_range_vector ranges{
                    dht::partition_range::make_singular(keys[0]),
                    dht::partition_range::make_singular(keys[2])};
            auto reader = table.make_streaming_reader(s, semaphore.make_permit(), ranges, gc_clock::now());
            auto close_reader = deferred_close(reader);
            require_keys(read_keys(reader), {keys[0], keys[2]});
        }

        // The single-range overload, which the caller fast-forwards.
        {
            auto reader = table.make_streaming_reader(s, semaphore.make_permit(), dht::partition_range::make_singular(keys[0]),
                    s->full_slice(), mutation_reader::forwarding::yes, gc_clock::now());
            auto close_reader = deferred_close(reader);
            require_keys(read_keys(reader), {keys[0]});
            auto next_range = dht::partition_range::make_singular(keys[2]);
            reader.fast_forward_to(next_range).get();
            require_keys(read_keys(reader), {keys[2]});
        }
    }, std::move(db_cfg));
}

BOOST_AUTO_TEST_SUITE_END()
