/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <algorithm>

#include <boost/test/unit_test.hpp>
#include <seastar/net/inet_address.hh>
#include "sstables/generation_type.hh"
#include "test/lib/scylla_test_case.hh"
#include <seastar/testing/thread_test_case.hh>
#include <seastar/util/closeable.hh>
#include <seastar/util/file.hh>

#include "test/boost/sstable_test.hh"
#include "sstables/key.hh"
#include "sstables/compressor.hh"
#include <seastar/core/do_with.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/thread.hh>
#include "sstables/sstables.hh"
#include "sstables/storage.hh"
#include "replica/database.hh"
#include "mutation/timestamp.hh"
#include "schema/schema_builder.hh"
#include "partition_slice_builder.hh"
#include "readers/combined.hh"
#include "replica/memtable-sstable.hh"
#include "test/lib/index_reader_assertions.hh"
#include "test/lib/mutation_reader_assertions.hh"
#include "test/lib/simple_schema.hh"
#include "test/lib/sstable_utils.hh"
#include "test/lib/make_random_string.hh"
#include "test/lib/data_model.hh"
#include "test/lib/random_utils.hh"
#include "test/lib/log.hh"
#include "test/lib/error_injection.hh"
#include "test/lib/exception_utils.hh"

#include "readers/from_fragments.hh"

using namespace sstables;
using namespace std::chrono_literals;

SEASTAR_TEST_CASE(nonexistent_key) {
  return test_env::do_with_async([] (test_env& env) {
      auto sstp = env.reusable_sst(uncompressed_schema(), uncompressed_dir()).get();
      auto pr = dht::partition_range::make_singular(make_dkey(uncompressed_schema(), "invalid_key"));
      auto s = uncompressed_schema();
      auto rd = sstp->make_reader(s, env.make_reader_permit(), pr, s->full_slice());
      auto close_rd = deferred_close(rd);
      auto mutation = rd().get();
      BOOST_REQUIRE(!mutation);
  });
}

void test_no_clustered(sstables::test_env& env, bytes&& key, std::unordered_map<bytes, data_value> &&map) {
    auto sstp = env.reusable_sst(uncompressed_schema(), uncompressed_dir()).get();
    auto pr = dht::partition_range::make_singular(make_dkey(uncompressed_schema(), std::move(key)));
    auto s = uncompressed_schema();
    auto rd = sstp->make_reader(s, env.make_reader_permit(), pr, s->full_slice());
    auto close_rd = deferred_close(rd);
    auto mutation = read_mutation_from_mutation_reader(rd).get();
    BOOST_REQUIRE(mutation);
    auto& mp = mutation->partition();
    for (auto&& e : mp.range(*s, interval<clustering_key_prefix>())) {
        BOOST_REQUIRE(to_bytes(e.key()) == to_bytes(""));
        BOOST_REQUIRE(e.row().cells().size() == map.size());

        auto &row = e.row().cells();
        for (auto&& c: map) {
            match_live_cell(row, *s, c.first, c.second);
        }
    }
}

SEASTAR_TEST_CASE(uncompressed_1) {
  return test_env::do_with_async([] (test_env& env) {
    test_no_clustered(env, "vinna", {{ "col1", to_sstring("daughter") }, { "col2", 3 }});
  });
}

SEASTAR_TEST_CASE(uncompressed_2) {
  return test_env::do_with_async([] (test_env& env) {
    test_no_clustered(env, "gustaf", {{ "col1", to_sstring("son") }, { "col2", 0 }});
  });
}

SEASTAR_TEST_CASE(uncompressed_3) {
  return test_env::do_with_async([] (test_env& env) {
    test_no_clustered(env, "isak", {{ "col1", to_sstring("son") }, { "col2", 1 }});
  });
}

SEASTAR_TEST_CASE(uncompressed_4) {
  return test_env::do_with_async([] (test_env& env) {
    test_no_clustered(env, "finna", {{ "col1", to_sstring("daughter") }, { "col2", 2 }});
  });
}

/*
 *
 * insert into todata.complex_schema (key, clust1, clust2, reg_set, reg, static_obj) values ('key1', 'cl1.1', 'cl2.1', { '1', '2' }, 'v1', 'static_value');
 * insert into todata.complex_schema (key, clust1, clust2, reg_list, reg, static_obj) values ('key1', 'cl1.2', 'cl2.2', [ '2', '1'], 'v2','static_value');
 * insert into todata.complex_schema (key, clust1, clust2, reg_map, reg, static_obj) values ('key2', 'kcl1.1', 'kcl2.1', { '3': '1', '4' : '2' }, 'v3', 'static_value');
 * insert into todata.complex_schema (key, clust1, clust2, reg_fset, reg, static_obj) values ('key2', 'kcl1.2', 'kcl2.2', { '3', '1', '4' , '2' }, 'v4', 'static_value');
 * insert into todata.complex_schema (key, static_collection) values ('key2', { '1', '2', '3' , '4' });
 * (flush)
 *
 * delete reg from todata.complex_schema where key = 'key2' and clust1 = 'kcl1.2' and clust2 = 'kcl2.2';
 * insert into todata.complex_schema (key, clust1, clust2, reg, static_obj) values ('key3', 'tcl1.1', 'tcl2.1', 'v5', 'static_value_3') using ttl 86400;
 * delete from todata.complex_schema where key = 'key1' and clust1='cl1.1';
 * delete static_obj from todata.complex_schema where key = 'key2';
 * delete reg_list[0] from todata.complex_schema where key = 'key1' and clust1='cl1.2' and clust2='cl2.2';
 * delete reg_fset from todata.complex_schema where key = 'key2' and clust1='kcl1.2' and clust2='kcl2.2';
 * delete reg_map['3'] from todata.complex_schema where key = 'key2' and clust1='kcl1.1' and clust2='kcl2.1';
 * delete static_collection['1'] from todata.complex_schema where key = 'key2';
 * (flush)
 *
 * insert into todata.complex_schema (key, static_obj) values('key2', 'final_static');
 * update todata.complex_schema set reg_map = reg_map + { '6': '1' } where key = 'key2' and clust1='kcl1.1' and clust2='kcl2.1';
 * update todata.complex_schema set reg_list = reg_list + [ '6' ] where key = 'key1' and clust1='cl1.2' and clust2='cl2.2';
 * update todata.complex_schema set reg_set = reg_set + { '6' } where key = 'key1' and clust1='cl1.2' and clust2='cl2.2';
 * (flush)
 */

// FIXME: we are lacking a full deletion test
static mutation generate_clustered(sstables::test_env& env, bytes&& key, generation_type gen) {
    auto sstp = env.reusable_sst(complex_schema(), "test/resource/sstables/complex", gen).get();
    auto pr = dht::partition_range::make_singular(make_dkey(complex_schema(), std::move(key)));
    auto s = complex_schema();
    auto rd = sstp->make_reader(s, env.make_reader_permit(), pr, s->full_slice());
    auto close_rd = deferred_close(rd);
    auto mutation = read_mutation_from_mutation_reader(rd).get();
    BOOST_REQUIRE(mutation);
    return std::move(*mutation);
}

inline auto clustered_row(mutation& mutation, const schema& s, std::vector<bytes>&& v) {
    auto exploded = exploded_clustering_prefix(std::move(v));
    auto clustering_pair = clustering_key::from_clustering_prefix(s, exploded);
    return deletable_row(s, mutation.partition().clustered_row(s, clustering_pair));
}

SEASTAR_TEST_CASE(complex_sst1_k1) {
    return test_env::do_with_async([] (test_env& env) {
        auto mutation = generate_clustered(env, "key1", generation_type{1});
        auto s = complex_schema();

        auto& sr = mutation.partition().static_row().get();
        match_live_cell(sr, *s, "static_obj", data_value(to_bytes("static_value")));

        auto row1 = clustered_row(mutation, *s, {"cl1.1", "cl2.1"});
        match_live_cell(row1.cells(), *s, "reg", data_value(to_bytes("v1")));
        match_absent(row1.cells(), *s, "reg_list");
        match_absent(row1.cells(), *s, "reg_map");
        match_absent(row1.cells(), *s, "reg_fset");
        auto reg_set = match_collection(row1.cells(), *s, "reg_set", tombstone(deletion_time{1431451390, 1431451390209521l}));
        match_collection_element<status::live>(reg_set[0], to_bytes("1"), bytes_opt{});
        match_collection_element<status::live>(reg_set[1], to_bytes("2"), bytes_opt{});

        auto row2 = clustered_row(mutation, *s, {"cl1.2", "cl2.2"});
        match_live_cell(row2.cells(), *s, "reg", data_value(to_bytes("v2")));
        match_absent(row2.cells(), *s, "reg_set");
        match_absent(row2.cells(), *s, "reg_map");
        match_absent(row2.cells(), *s, "reg_fset");
        auto reg_list = match_collection(row2.cells(), *s, "reg_list", tombstone(deletion_time{1431451390, 1431451390213471l}));
        match_collection_element<status::live>(reg_list[0], bytes_opt{}, to_bytes("2"));
        match_collection_element<status::live>(reg_list[1], bytes_opt{}, to_bytes("1"));
    });
}

SEASTAR_TEST_CASE(complex_sst1_k2) {
    return test_env::do_with_async([] (test_env& env) {
        auto mutation = generate_clustered(env, "key2", generation_type{1});
        auto s = complex_schema();

        auto& sr = mutation.partition().static_row().get();
        match_live_cell(sr, *s, "static_obj", data_value(to_bytes("static_value")));
        auto static_set = match_collection(sr, *s, "static_collection", tombstone(deletion_time{1431451390, 1431451390225257l}));
        match_collection_element<status::live>(static_set[0], to_bytes("1"), bytes_opt{});
        match_collection_element<status::live>(static_set[1], to_bytes("2"), bytes_opt{});
        match_collection_element<status::live>(static_set[2], to_bytes("3"), bytes_opt{});
        match_collection_element<status::live>(static_set[3], to_bytes("4"), bytes_opt{});

        auto row1 = clustered_row(mutation, *s, {"kcl1.1", "kcl2.1"});
        match_live_cell(row1.cells(), *s, "reg", data_value(to_bytes("v3")));
        match_absent(row1.cells(), *s, "reg_list");
        match_absent(row1.cells(), *s, "reg_set");
        match_absent(row1.cells(), *s, "reg_fset");
        auto reg_map = match_collection(row1.cells(), *s, "reg_map", tombstone(deletion_time{1431451390, 1431451390217436l}));
        match_collection_element<status::live>(reg_map[0], to_bytes("3"), to_bytes("1"));
        match_collection_element<status::live>(reg_map[1], to_bytes("4"), to_bytes("2"));

        auto row2 = clustered_row(mutation, *s, {"kcl1.2", "kcl2.2"});
        match_live_cell(row2.cells(), *s, "reg", data_value(to_bytes("v4")));
        match_absent(row2.cells(), *s, "reg_set");
        match_absent(row2.cells(), *s, "reg_map");
        match_absent(row2.cells(), *s, "reg_list");
    });
}

SEASTAR_TEST_CASE(complex_sst2_k1) {
    return test_env::do_with_async([] (test_env& env) {
        auto mutation = generate_clustered(env, "key1", generation_type{2});
        auto s = complex_schema();

        auto exploded = exploded_clustering_prefix({"cl1.1", "cl2.1"});
        auto clustering = clustering_key::from_clustering_prefix(*s, exploded);

        auto t1 = mutation.partition().range_tombstone_for_row(*s, clustering);
        BOOST_REQUIRE(t1.timestamp == 1431451394600754l);
        BOOST_REQUIRE(t1.deletion_time == gc_clock::time_point(gc_clock::duration(1431451394)));

        auto row = clustered_row(mutation, *s, {"cl1.2", "cl2.2"});
        auto reg_list = match_collection(row.cells(), *s, "reg_list", tombstone(deletion_time{0, api::missing_timestamp}));
        match_collection_element<status::dead>(reg_list[0], bytes_opt{}, bytes_opt{});
    });
}

SEASTAR_TEST_CASE(complex_sst2_k2) {
    return test_env::do_with_async([] (test_env& env) {
        auto mutation = generate_clustered(env, "key2", generation_type{2});
        auto s = complex_schema();

        auto& sr = mutation.partition().static_row().get();
        match_dead_cell(sr, *s, "static_obj");
        auto static_set = match_collection(sr, *s, "static_collection", tombstone(deletion_time{0, api::missing_timestamp}));
        match_collection_element<status::dead>(static_set[0], to_bytes("1"), bytes_opt{});

        auto row1 = clustered_row(mutation, *s, {"kcl1.1", "kcl2.1"});
        // map dead
        match_absent(row1.cells(), *s, "reg_list");
        match_absent(row1.cells(), *s, "reg_set");
        match_absent(row1.cells(), *s, "reg_fset");
        match_absent(row1.cells(), *s, "reg");
        match_collection(row1.cells(), *s, "reg_map", tombstone(deletion_time{0, api::missing_timestamp}));

        auto row2 = clustered_row(mutation, *s, {"kcl1.2", "kcl2.2"});
        match_dead_cell(row2.cells(), *s, "reg");
        match_absent(row2.cells(), *s, "reg_map");
        match_absent(row2.cells(), *s, "reg_list");
        match_absent(row2.cells(), *s, "reg_set");
        match_dead_cell(row2.cells(), *s, "reg_fset");
        match_dead_cell(row2.cells(), *s, "reg");
    });
}

SEASTAR_TEST_CASE(complex_sst2_k3) {
    return test_env::do_with_async([] (test_env& env) {
        auto mutation = generate_clustered(env, "key3", generation_type{2});
        auto s = complex_schema();

        auto& sr = mutation.partition().static_row().get();
        match_expiring_cell(sr, *s, "static_obj", data_value(to_bytes("static_value_3")), 1431451394597062l, 1431537794);

        auto row1 = clustered_row(mutation, *s, {"tcl1.1", "tcl2.1"});
        BOOST_REQUIRE(row1.created_at() == 1431451394597062l);
        match_expiring_cell(row1.cells(), *s, "reg", data_value(to_bytes("v5")), 1431451394597062l, 1431537794);
        match_absent(row1.cells(), *s, "reg_list");
        match_absent(row1.cells(), *s, "reg_set");
        match_absent(row1.cells(), *s, "reg_map");
        match_absent(row1.cells(), *s, "reg_fset");
    });
}

SEASTAR_TEST_CASE(complex_sst3_k1) {
    return test_env::do_with_async([] (test_env& env) {
        auto mutation = generate_clustered(env, "key1", generation_type{3});
        auto s = complex_schema();

        auto row = clustered_row(mutation, *s, {"cl1.2", "cl2.2"});

        auto reg_set = match_collection(row.cells(), *s, "reg_set", tombstone(deletion_time{0, api::missing_timestamp}));
        match_collection_element<status::live>(reg_set[0], to_bytes("6"), bytes_opt{});

        auto reg_list = match_collection(row.cells(), *s, "reg_list", tombstone(deletion_time{0, api::missing_timestamp}));
        match_collection_element<status::live>(reg_list[0], bytes_opt{}, to_bytes("6"));

        match_absent(row.cells(), *s, "static_obj");
        match_absent(row.cells(), *s, "reg_map");
        match_absent(row.cells(), *s, "reg");
        match_absent(row.cells(), *s, "reg_fset");
    });
}

SEASTAR_TEST_CASE(complex_sst3_k2) {
    return test_env::do_with_async([] (test_env& env) {
        auto mutation = generate_clustered(env, "key2", generation_type{3});
        auto s = complex_schema();

        auto& sr = mutation.partition().static_row().get();
        match_live_cell(sr, *s, "static_obj", data_value(to_bytes("final_static")));

        auto row = clustered_row(mutation, *s, {"kcl1.1", "kcl2.1"});
        auto reg_map = match_collection(row.cells(), *s, "reg_map", tombstone(deletion_time{0, api::missing_timestamp}));
        match_collection_element<status::live>(reg_map[0], to_bytes("6"), to_bytes("1"));
        match_absent(row.cells(), *s, "reg_list");
        match_absent(row.cells(), *s, "reg_set");
        match_absent(row.cells(), *s, "reg");
        match_absent(row.cells(), *s, "reg_fset");
    });
}

void test_range_reads(sstables::test_env& env, const dht::token& min, const dht::token& max, std::vector<bytes>& expected) {
    auto sstp = env.reusable_sst(uncompressed_schema(), uncompressed_dir()).get();
    auto s = uncompressed_schema();
    size_t count = 0;
    auto expected_size = expected.size();
    auto pr = dht::partition_range::make(dht::ring_position::starting_at(min), dht::ring_position::ending_at(max));
    auto mutations = sstp->make_reader(s, env.make_reader_permit(), pr, s->full_slice());
    auto close_m = deferred_close(mutations);
    while (true) {
        // Note: The data in the following lambda, including
        // "mutations", continues to live until after the last
        // iteration's future completes, so its lifetime is safe.
        mutation_fragment_v2_opt mfopt = mutations().get();
        if (!mfopt) {
            break;
        }
        BOOST_REQUIRE(mfopt->is_partition_start());
        BOOST_REQUIRE(count < expected_size);
        BOOST_REQUIRE(std::vector<bytes>({expected.back()}) == mfopt->as_partition_start().key().key().explode());
        expected.pop_back();
        count++;
        mutations.next_partition().get();
    }
    BOOST_REQUIRE(count == expected_size);
}

SEASTAR_TEST_CASE(read_range) {
    return test_env::do_with_async([] (test_env& env) {
        std::vector<bytes> expected = { to_bytes("finna"), to_bytes("isak"), to_bytes("gustaf"), to_bytes("vinna") };
        test_range_reads(env, dht::minimum_token(), dht::maximum_token(), expected);
    });
}

SEASTAR_TEST_CASE(read_partial_range) {
    return test_env::do_with_async([] (test_env& env) {
        std::vector<bytes> expected = { to_bytes("finna"), to_bytes("isak") };
        test_range_reads(env, uncompressed_schema()->get_partitioner().get_token(key_view(bytes_view(expected.back()))), dht::maximum_token(), expected);
    });
}

SEASTAR_TEST_CASE(read_partial_range_2) {
    return test_env::do_with_async([] (test_env& env) {
        std::vector<bytes> expected = { to_bytes("gustaf"), to_bytes("vinna") };
        test_range_reads(env, dht::minimum_token(), uncompressed_schema()->get_partitioner().get_token(key_view(bytes_view(expected.front()))), expected);
    });
}

static
mutation_source make_sstable_mutation_source(sstables::test_env& env, schema_ptr s, utils::chunked_vector<mutation> mutations,
        sstables::sstable::version_types version, db_clock::time_point query_time = db_clock::now()) {
    return make_sstable_easy(env, make_memtable(s, mutations).get(), env.manager().configure_writer(), version, mutations.size(), query_time)->as_mutation_source();
}

SEASTAR_TEST_CASE(test_sstable_can_write_and_read_range_tombstone) {
    return test_env::do_with_async([] (test_env& env) {
        auto s = schema_builder(this_smp_shard_count(), "ks", "cf")
                    .with_column("p1", utf8_type, column_kind::partition_key)
                    .with_column("c1", int32_type, column_kind::clustering_key)
                    .with_column("r1", int32_type)
                    .build();
        auto sst_gen = env.make_sst_factory(s);

        auto key = tests::generate_partition_key(s);
        auto c_key_start = clustering_key::from_exploded(*s, {int32_type->decompose(1)});
        auto c_key_end = clustering_key::from_exploded(*s, {int32_type->decompose(2)});

        mutation m(s, key);
        auto ttl = gc_clock::now() + std::chrono::seconds(1);
        m.partition().apply_delete(*s, range_tombstone(c_key_start, bound_kind::excl_start, c_key_end, bound_kind::excl_end, tombstone(9, ttl)));

        auto mt = make_memtable(s, {std::move(m)}).get();

        verify_mutation(env, env.make_sstable(s), mt, query::full_partition_range, [&] (mutation_opt& mut) {
            BOOST_REQUIRE(bool(mut));
            auto rts = mut->partition().row_tombstones();
            BOOST_REQUIRE(rts.size() == 1);
            auto it = rts.begin();
            BOOST_REQUIRE(it->tombstone().equal(*s, range_tombstone(
                          c_key_start,
                          bound_kind::excl_start,
                          c_key_end,
                          bound_kind::excl_end,
                          tombstone(9, ttl))));
            return stop_iteration::yes;
        }).get();
    });
}

SEASTAR_TEST_CASE(compact_storage_sparse_read) {
    return test_env::do_with_async([] (test_env& env) {
        auto sstp = env.reusable_sst(compact_sparse_schema(), "test/resource/sstables/compact_sparse").get();
        auto pr = dht::partition_range::make_singular(make_dkey(compact_sparse_schema(), "first_row"));
        auto s = compact_sparse_schema();
        auto rd = sstp->make_reader(s, env.make_reader_permit(), pr, s->full_slice());
        auto close_rd = deferred_close(rd);
        auto mutation = read_mutation_from_mutation_reader(rd).get();
        BOOST_REQUIRE(mutation);
        auto& mp = mutation->partition();
        auto& row = mp.clustered_row(*s, clustering_key::make_empty());
        match_live_cell(row.cells(), *s, "cl1", data_value(to_bytes("cl1")));
        match_live_cell(row.cells(), *s, "cl2", data_value(to_bytes("cl2")));
    });
}

SEASTAR_TEST_CASE(compact_storage_simple_dense_read) {
    return test_env::do_with_async([] (test_env& env) {
        auto sstp = env.reusable_sst(compact_simple_dense_schema(), "test/resource/sstables/compact_simple_dense").get();
        auto pr = dht::partition_range::make_singular(make_dkey(compact_simple_dense_schema(), "first_row"));
        auto s = compact_simple_dense_schema();
        auto rd = sstp->make_reader(s, env.make_reader_permit(), pr, s->full_slice());
        auto close_rd = deferred_close(rd);
        auto mutation = read_mutation_from_mutation_reader(rd).get();
        auto& mp = mutation->partition();

        auto exploded = exploded_clustering_prefix({"cl1"});
        auto clustering = clustering_key::from_clustering_prefix(*s, exploded);

        auto& row = mp.clustered_row(*s, clustering);
        match_live_cell(row.cells(), *s, "cl2", data_value(to_bytes("cl2")));
    });
}

SEASTAR_TEST_CASE(compact_storage_dense_read) {
    return test_env::do_with_async([] (test_env& env) {
        auto sstp = env.reusable_sst(compact_dense_schema(), "test/resource/sstables/compact_dense").get();
        auto pr = dht::partition_range::make_singular(make_dkey(compact_dense_schema(), "first_row"));
        auto s = compact_dense_schema();
        auto rd = sstp->make_reader(s, env.make_reader_permit(), pr, s->full_slice());
        auto close_rd = deferred_close(rd);
        auto mutation = read_mutation_from_mutation_reader(rd).get();
        auto& mp = mutation->partition();

        auto exploded = exploded_clustering_prefix({"cl1", "cl2"});
        auto clustering = clustering_key::from_clustering_prefix(*s, exploded);

        auto& row = mp.clustered_row(*s, clustering);
        match_live_cell(row.cells(), *s, "cl3", data_value(to_bytes("cl3")));
    });
}

// We recently had an issue, documented at #188, where range-reading from an
// sstable would break if collections were used.
//
// Make sure we don't regress on that.
SEASTAR_TEST_CASE(broken_ranges_collection) {
    return test_env::do_with_async([] (test_env& env) {
        auto sstp = env.reusable_sst(peers_schema(), "test/resource/sstables/broken_ranges", generation_type{2}).get();
        auto s = peers_schema();
        auto reader = sstp->as_mutation_source().make_mutation_reader(s, env.make_reader_permit(), query::full_partition_range);
        auto close_r = deferred_close(reader);
        while (true) {
            mutation_opt mut = read_mutation_from_mutation_reader(reader).get();
            auto key_equal = [s, &mut] (sstring ip) {
                return mut->key().equal(*s, partition_key::from_deeply_exploded(*s, { net::inet_address(ip) }));
            };

            if (!mut) {
                break;
            } else if (key_equal("127.0.0.1")) {
                auto& row = mut->partition().clustered_row(*s, clustering_key::make_empty());
                match_absent(row.cells(), *s, "tokens");
            } else if (key_equal("127.0.0.3")) {
                auto& row = mut->partition().clustered_row(*s, clustering_key::make_empty());
                auto tokens = match_collection(row.cells(), *s, "tokens", tombstone(deletion_time{0x55E5F2D5, 0x051EB3FC99715Dl }));
                match_collection_element<status::live>(tokens[0], to_bytes("-8180144272884242102"), bytes_opt{});
            } else {
                BOOST_REQUIRE(key_equal("127.0.0.2"));
                auto t = mut->partition().partition_tombstone();
                BOOST_REQUIRE(t.timestamp == 0x051EB3FB016850l);
            }
        }
    });
}

static schema_ptr tombstone_overlap_schema() {
    static thread_local auto s = [] {
        schema_builder builder(this_smp_shard_count(), "try1", "tab", generate_legacy_id("try1", "tab"));
        builder.with_column("pk", utf8_type, column_kind::partition_key);
        builder.with_column("ck1", utf8_type, column_kind::clustering_key);
        builder.with_column("ck2", utf8_type, column_kind::clustering_key);
        builder.with_column("data", utf8_type);
        return builder.build(schema_builder::compact_storage::no);
    }();
    return s;
}


static future<sstable_ptr> ka_sst(sstables::test_env& env, schema_ptr schema, sstring dir, sstables::generation_type::int_t generation) {
    return env.reusable_sst(std::move(schema), std::move(dir), sstables::generation_from_value(generation), sstables::sstable::version_types::ka, big, sstable_open_config{});
}

//  Considering the schema above, the sstable looks like:
//     {"key": "pk",
//      "cells": [["aaa:_","aaa:bbb:_",1459334681228103,"t",1459334681],
//                ["aaa:bbb:_","aaa:bbb:!",1459334681244989,"t",1459334681],
//                ["aaa:bbb:!","aaa:!",1459334681228103,"t",1459334681]]}
//               ]
SEASTAR_TEST_CASE(tombstone_in_tombstone) {
    return test_env::do_with_async([] (test_env& env) {
        auto sstp = ka_sst(env, tombstone_overlap_schema(), "test/resource/sstables/tombstone_overlap", 1).get();
        auto s = tombstone_overlap_schema();
        auto reader = sstp->make_reader(s, env.make_reader_permit(), query::full_partition_range, s->full_slice());
        auto close_r = deferred_close(reader);
        while (true) {
            mutation_opt mut = read_mutation_from_mutation_reader(reader).get();
            if (!mut) {
                break;
            }
            auto make_pkey = [s] (sstring b) {
                return partition_key::from_deeply_exploded(*s, { data_value(b) });
            };
            auto make_ckey = [s] (sstring c1, sstring c2 = {}) {
                std::vector<data_value> v;
                v.push_back(data_value(c1));
                if (!c2.empty()) {
                    v.push_back(data_value(c2));
                }
                return clustering_key::from_deeply_exploded(*s, std::move(v));
            };
            BOOST_REQUIRE(mut->key().equal(*s, make_pkey("pk")));
            // Somewhat counterintuitively, scylla represents
            // deleting a small row with all clustering keys set - not
            // as a "row tombstone" but rather as a deleted clustering row.
            auto rts = mut->partition().row_tombstones();
            BOOST_REQUIRE(rts.size() == 2);
            auto it = rts.begin();
            BOOST_REQUIRE(it->tombstone().equal(*s, range_tombstone(
                            make_ckey("aaa"),
                            bound_kind::incl_start,
                            make_ckey("aaa", "bbb"),
                            bound_kind::excl_end,
                            tombstone(1459334681228103LL, it->tombstone().tomb.deletion_time))));
            ++it;
            BOOST_REQUIRE(it->tombstone().equal(*s, range_tombstone(
                            make_ckey("aaa", "bbb"),
                            bound_kind::excl_start,
                            make_ckey("aaa"),
                            bound_kind::incl_end,
                            tombstone(1459334681228103LL, it->tombstone().tomb.deletion_time))));
            auto rows = mut->partition().clustered_rows();
            BOOST_REQUIRE(rows.calculate_size() == 1);
            for (auto& e : rows) {
                BOOST_REQUIRE(e.key().equal(*s, make_ckey("aaa", "bbb")));
                BOOST_REQUIRE(e.row().deleted_at().tomb().timestamp == 1459334681244989LL);
            }
        }
    });
}

//  Same schema as above, the sstable looks like:
//    {"key": "pk",
//     "cells": [["aaa:_","aaa:bbb:_",1459334681228103,"t",1459334681],
//               ["aaa:bbb:_","aaa:ccc:!",1459334681228103,"t",1459334681],
//               ["aaa:ccc:!","aaa:ddd:!",1459334681228103,"t",1459334681],
//               ["aaa:ddd:!","aaa:!",1459334681228103,"t",1459334681]]}
//
// We're not sure how this sort of sstable can be generated with Cassandra 2's
// CQL, but we saw a similar thing is a real use case.
SEASTAR_TEST_CASE(range_tombstone_reading) {
    return test_env::do_with_async([] (test_env& env) {
        auto sstp = ka_sst(env, tombstone_overlap_schema(), "test/resource/sstables/tombstone_overlap", 4).get();
        auto s = tombstone_overlap_schema();
        auto reader = sstp->make_reader(s, env.make_reader_permit(), query::full_partition_range, s->full_slice());
        auto close_r = deferred_close(reader);
        while (true) {
            mutation_opt mut = read_mutation_from_mutation_reader(reader).get();
            if (!mut) {
                break;
            }
            auto make_pkey = [s] (sstring b) {
                return partition_key::from_deeply_exploded(*s, { data_value(b) });
            };
            auto make_ckey = [s] (sstring c1, sstring c2 = {}) {
                std::vector<data_value> v;
                v.push_back(data_value(c1));
                if (!c2.empty()) {
                    v.push_back(data_value(c2));
                }
                return clustering_key::from_deeply_exploded(*s, std::move(v));
            };
            BOOST_REQUIRE(mut->key().equal(*s, make_pkey("pk")));
            auto rts = mut->partition().row_tombstones();
            BOOST_REQUIRE(rts.size() == 1);
            auto it = rts.begin();
            BOOST_REQUIRE(it->tombstone().equal(*s, range_tombstone(
                            make_ckey("aaa"),
                            bound_kind::incl_start,
                            make_ckey("aaa"),
                            bound_kind::incl_end,
                            tombstone(1459334681228103LL, it->tombstone().tomb.deletion_time))));
            auto rows = mut->partition().clustered_rows();
            BOOST_REQUIRE(rows.calculate_size() == 0);
        }
    });
}

// In this test case we have *three* levels of of tombstones:
//     create COLUMNFAMILY tab2 (pk text, ck1 text, ck2 text, ck3 text, data text, primary key(pk, ck1, ck2, ck3));
//     delete from tab2 where pk = 'pk' and ck1 = 'aaa';
//     delete from tab2 where pk = 'pk' and ck1 = 'aaa' and ck2 = 'bbb';
//     delete from tab2 where pk = 'pk' and ck1 = 'aaa' and ck2 = 'bbb' and ck3 = 'ccc';
// And then, to have more fun, I edited the resulting sstable manually (using
// Cassandra's json2sstable and sstable2json tools) to further split the
// resulting tombstones into even more tombstones:
//  {"key": "pk",
//   "cells":
//       [["aaa:_","aaa:bba:_",1459438519943668,"t",1459438519],
//        ["aaa:bba:_","aaa:bbb:_",1459438519943668,"t",1459438519],
//        ["aaa:bbb:_","aaa:bbb:ccb:_",1459438519950348,"t",1459438519],
//        ["aaa:bbb:ccb:_","aaa:bbb:ccc:_",1459438519950348,"t",1459438519],
//        ["aaa:bbb:ccc:_","aaa:bbb:ccc:!",1459438519958850,"t",1459438519],
//        ["aaa:bbb:ccc:!","aaa:bbb:ddd:!",1459438519950348,"t",1459438519],
//        ["aaa:bbb:ddd:!","aaa:bbb:!",1459438519950348,"t",1459438519],
//        ["aaa:bbb:!","aaa:!",1459438519943668,"t",1459438519]]}
static schema_ptr tombstone_overlap_schema2() {
    static thread_local auto s = [] {
        schema_builder builder(this_smp_shard_count(), "try1", "tab2", generate_legacy_id("try1", "tab2"));
        builder.with_column("pk", utf8_type, column_kind::partition_key);
        builder.with_column("ck1", utf8_type, column_kind::clustering_key);
        builder.with_column("ck2", utf8_type, column_kind::clustering_key);
        builder.with_column("ck3", utf8_type, column_kind::clustering_key);
        builder.with_column("data", utf8_type);
        return builder.build(schema_builder::compact_storage::no);
    }();
    return s;
}
SEASTAR_TEST_CASE(tombstone_in_tombstone2) {
    return test_env::do_with_async([] (test_env& env) {
        auto sstp = ka_sst(env, tombstone_overlap_schema2(), "test/resource/sstables/tombstone_overlap", 3).get();
        auto s = tombstone_overlap_schema2();
        auto reader = sstp->make_reader(s, env.make_reader_permit(), query::full_partition_range, s->full_slice());
        auto close_r = deferred_close(reader);
        while (true) {
            mutation_opt mut = read_mutation_from_mutation_reader(reader).get();
            if (!mut) {
                break;
            }
            auto make_pkey = [s] (sstring b) {
                return partition_key::from_deeply_exploded(*s, { data_value(b) });
            };
            auto make_ckey = [s] (sstring c1, sstring c2 = {}, sstring c3 = {}) {
                std::vector<data_value> v;
                v.push_back(data_value(c1));
                if (!c2.empty()) {
                    v.push_back(data_value(c2));
                }
                if (!c3.empty()) {
                    v.push_back(data_value(c3));
                }
                return clustering_key::from_deeply_exploded(*s, std::move(v));
            };
            BOOST_REQUIRE(mut->key().equal(*s, make_pkey("pk")));
            auto rows = mut->partition().clustered_rows();
            auto rts = mut->partition().row_tombstones();

            auto it = rts.begin();
            BOOST_REQUIRE(it->start_bound().equal(*s, bound_view(make_ckey("aaa"), bound_kind::incl_start)));
            BOOST_REQUIRE(it->end_bound().equal(*s, bound_view(make_ckey("aaa", "bbb"), bound_kind::excl_end)));
            BOOST_REQUIRE(it->tombstone().tomb.timestamp == 1459438519943668L);
            ++it;
            BOOST_REQUIRE(it->start_bound().equal(*s, bound_view(make_ckey("aaa", "bbb"), bound_kind::incl_start)));
            BOOST_REQUIRE(it->end_bound().equal(*s, bound_view(make_ckey("aaa", "bbb", "ccc"), bound_kind::excl_end)));
            BOOST_REQUIRE(it->tombstone().tomb.timestamp == 1459438519950348L);
            ++it;
            BOOST_REQUIRE(it->start_bound().equal(*s, bound_view(make_ckey("aaa", "bbb", "ccc"), bound_kind::excl_start)));
            BOOST_REQUIRE(it->end_bound().equal(*s, bound_view(make_ckey("aaa", "bbb"), bound_kind::incl_end)));
            BOOST_REQUIRE(it->tombstone().tomb.timestamp == 1459438519950348L);
            ++it;
            BOOST_REQUIRE(it->start_bound().equal(*s, bound_view(make_ckey("aaa", "bbb"), bound_kind::excl_start)));
            BOOST_REQUIRE(it->end_bound().equal(*s, bound_view(make_ckey("aaa"), bound_kind::incl_end)));
            BOOST_REQUIRE(it->tombstone().tomb.timestamp == 1459438519943668L);
            ++it;
            BOOST_REQUIRE(it == rts.end());

            BOOST_REQUIRE(rows.calculate_size() == 1);
            for (auto& e : rows) {
                BOOST_REQUIRE(e.key().equal(*s, make_ckey("aaa", "bbb", "ccc")));
                BOOST_REQUIRE(e.row().deleted_at().tomb().timestamp == 1459438519958850LL);
            }
        }
    });
}

// Reproducer for #4783
static schema_ptr buffer_overflow_schema() {
    static thread_local auto s = [] {
        schema_builder builder(this_smp_shard_count(), "test_ks", "test_tab", generate_legacy_id("test_ks", "test_tab"));
        builder.with_column("pk", int32_type, column_kind::partition_key);
        builder.with_column("ck1", int32_type, column_kind::clustering_key);
        builder.with_column("ck2", int32_type, column_kind::clustering_key);
        builder.with_column("data", utf8_type);
        return builder.build(schema_builder::compact_storage::no);
    }();
    return s;
}
SEASTAR_TEST_CASE(buffer_overflow) {
  return test_env::do_with_async([] (test_env& env) {
    auto s = buffer_overflow_schema();
    auto sstp = ka_sst(env, s, "test/resource/sstables/buffer_overflow", 5).get();
    auto r = sstp->make_reader(s, env.make_reader_permit(), query::full_partition_range, s->full_slice());
    auto pk1 = partition_key::from_exploded(*s, { int32_type->decompose(4) });
    auto dk1 = dht::decorate_key(*s, pk1);
    auto pk2 = partition_key::from_exploded(*s, { int32_type->decompose(3) });
    auto dk2 = dht::decorate_key(*s, pk2);
    auto ck1 = clustering_key::from_exploded(*s, {int32_type->decompose(2), int32_type->decompose(2)});
    auto ck2 = clustering_key::from_exploded(*s, {int32_type->decompose(1), int32_type->decompose(2)});
    auto tk1 = clustering_key::from_exploded(*s, {int32_type->decompose(2)});
    auto tk2 = clustering_key::from_exploded(*s, {int32_type->decompose(1)});
    range_tombstone_change rt1_before(position_in_partition_view(tk1, bound_weight::before_all_prefixed),
                                      tombstone{1564482368866800, gc_clock::from_time_t(1564482368)});
    range_tombstone_change rt1_after(position_in_partition_view(tk1, bound_weight::after_all_prefixed), tombstone());
    range_tombstone_change rt2_before(position_in_partition_view(tk2, bound_weight::before_all_prefixed),
                                      tombstone{1564482374781792, gc_clock::from_time_t(1564482374)});
    range_tombstone_change rt2_after(position_in_partition_view(tk2, bound_weight::after_all_prefixed), tombstone());
    r.set_max_buffer_size(std::max(
                mutation_fragment_v2(*s, env.make_reader_permit(), partition_start(dk1, rt1_before.tombstone())).memory_usage()
                    + mutation_fragment_v2(*s, env.make_reader_permit(), range_tombstone_change(rt1_before)).memory_usage(),
                mutation_fragment_v2(*s, env.make_reader_permit(), clustering_row(ck1)).memory_usage()));
    mutation_reader_assertions rd(std::move(r));
    rd.produces_partition_start(dk1)
        .produces_range_tombstone_change(rt1_before)
        .produces_row_with_key(ck1)
        .produces_range_tombstone_change(rt1_after)
        .produces_partition_end()
        .produces_partition_start(dk2)
        .produces_range_tombstone_change(rt2_before)
        .produces_row_with_key(ck2)
        .produces_range_tombstone_change(rt2_after)
        .produces_partition_end()
        .produces_end_of_stream();
  });
}

SEASTAR_TEST_CASE(test_non_compound_table_row_is_not_marked_as_static) {
   return test_env::do_with_async([] (test_env& env) {
      for (const auto version : writable_sstable_versions) {
        schema_builder builder(this_smp_shard_count(), "ks", "cf");
        builder.with_column("p", utf8_type, column_kind::partition_key);
        builder.with_column("c", int32_type, column_kind::clustering_key);
        builder.with_column("v", int32_type);
        auto s = builder.build(schema_builder::compact_storage::yes);

        auto k = tests::generate_partition_key(s);
        auto ck = clustering_key::from_exploded(*s, {int32_type->decompose(static_cast<int32_t>(0xffff0000))});

        mutation m(s, k);
        auto cell = atomic_cell::make_live(*int32_type, 1, int32_type->decompose(17), { });
        m.set_clustered_cell(ck, *s->get_column_definition("v"), std::move(cell));

        auto sst = make_sstable_containing(env.make_sstable(s, version), {std::move(m)}).get();
        auto mut = with_closeable(sst->make_reader(s, env.make_reader_permit(), query::full_partition_range, s->full_slice()), [] (auto& mr) {
            return read_mutation_from_mutation_reader(mr);
        }).get();
        BOOST_REQUIRE(bool(mut));
      }
    });
}

SEASTAR_TEST_CASE(test_has_partition_key) {
    return test_env::do_with_async([] (test_env& env) {
        for (const auto version : writable_sstable_versions) {
            schema_builder builder(this_smp_shard_count(), "ks", "cf");
            builder.with_column("p", utf8_type, column_kind::partition_key);
            builder.with_column("c", int32_type, column_kind::clustering_key);
            builder.with_column("v", int32_type);
            auto s = builder.build(schema_builder::compact_storage::yes);

            auto dk = tests::generate_partition_key(s);
            auto ck = clustering_key::from_exploded(*s, {int32_type->decompose(static_cast<int32_t>(0xffff0000))});

            mutation m(s, dk);
            auto cell = atomic_cell::make_live(*int32_type, 1, int32_type->decompose(17), { });
            m.set_clustered_cell(ck, *s->get_column_definition("v"), std::move(cell));

            auto sst = make_sstable_containing(env.make_sstable(s, version), {std::move(m)}).get();
            auto hk = sstables::sstable::make_hashed_key(*s, dk.key());
            auto mr = sst->make_reader(s, env.make_reader_permit(), query::full_partition_range, s->full_slice());
            auto close_mr = deferred_close(mr);
            auto res =  sst->has_partition_key(hk, dk).get();
            BOOST_REQUIRE(bool(res));

            auto dk2 = dht::decorate_key(*s, partition_key::from_nodetool_style_string(s, "xx"));
            auto hk2 = sstables::sstable::make_hashed_key(*s, dk2.key());
            res =  sst->has_partition_key(hk2, dk2).get();
            BOOST_REQUIRE(! bool(res));
        }
    });
}

static std::unique_ptr<abstract_index_reader> get_index_reader(shared_sstable sst, reader_permit permit) {
    return sst->make_index_reader(std::move(permit));
}

SEASTAR_TEST_CASE(test_promoted_index_blocks_are_monotonic) {
    return test_env::do_with_async([] (test_env& env) {
        schema_builder builder(this_smp_shard_count(), "ks", "cf");
        builder.with_column("p", utf8_type, column_kind::partition_key);
        builder.with_column("c1", int32_type, column_kind::clustering_key);
        builder.with_column("c2", int32_type, column_kind::clustering_key);
        builder.with_column("v", int32_type);
        auto s = builder.build();

        auto k = tests::generate_partition_key(s);
        auto cell = atomic_cell::make_live(*int32_type, 1, int32_type->decompose(88), { });
        mutation m(s, k);

        auto ck = clustering_key::from_exploded(*s, {int32_type->decompose(1), int32_type->decompose(2)});
        m.set_clustered_cell(ck, *s->get_column_definition("v"), atomic_cell(*int32_type, cell));

        ck = clustering_key::from_exploded(*s, {int32_type->decompose(1), int32_type->decompose(4)});
        m.set_clustered_cell(ck, *s->get_column_definition("v"), atomic_cell(*int32_type, cell));

        ck = clustering_key::from_exploded(*s, {int32_type->decompose(1), int32_type->decompose(6)});
        m.set_clustered_cell(ck, *s->get_column_definition("v"), atomic_cell(*int32_type, cell));

        ck = clustering_key::from_exploded(*s, {int32_type->decompose(3), int32_type->decompose(9)});
        m.set_clustered_cell(ck, *s->get_column_definition("v"), atomic_cell(*int32_type, cell));

        m.partition().apply_row_tombstone(*s, range_tombstone(
                clustering_key_prefix::from_exploded(*s, {int32_type->decompose(1)}),
                bound_kind::excl_start,
                clustering_key_prefix::from_exploded(*s, {int32_type->decompose(2)}),
                bound_kind::incl_end,
                {1, gc_clock::now()}));

        auto mt = make_memtable(s, {std::move(m)}).get();
        sstable_writer_config cfg = env.manager().configure_writer();
        cfg.promoted_index_block_size = 1;
        cfg.promoted_index_auto_scale_threshold = 0; // disable auto-scaling

        auto sst = make_sstable_easy(env, mt, cfg);
        assert_that(get_index_reader(sst, env.make_reader_permit())).has_monotonic_positions(*s);
    });
}

SEASTAR_TEST_CASE(test_promoted_index_blocks_are_monotonic_with_auto_scaling) {
    return test_env::do_with_async([] (test_env& env) {
        schema_builder builder(this_smp_shard_count(), "ks", "cf");
        builder.with_column("p", utf8_type, column_kind::partition_key);
        builder.with_column("c1", int32_type, column_kind::clustering_key);
        builder.with_column("c2", int32_type, column_kind::clustering_key);
        builder.with_column("v", int32_type);
        auto s = builder.build();

        auto k = tests::generate_partition_key(s);
        auto cell = atomic_cell::make_live(*int32_type, 1, int32_type->decompose(88), { });
        mutation m(s, k);

        for (int i = 1; i <= 1024; i++) {
          auto ck = clustering_key::from_exploded(*s, {int32_type->decompose(i), int32_type->decompose(i*2)});
          m.set_clustered_cell(ck, *s->get_column_definition("v"), atomic_cell(*int32_type, cell));
        }

        m.partition().apply_row_tombstone(*s, range_tombstone(
                clustering_key_prefix::from_exploded(*s, {int32_type->decompose(1)}),
                bound_kind::excl_start,
                clustering_key_prefix::from_exploded(*s, {int32_type->decompose(2)}),
                bound_kind::incl_end,
                {1, gc_clock::now()}));

        auto mt = make_memtable(s, {std::move(m)}).get();
        sstable_writer_config cfg = env.manager().configure_writer();
        cfg.promoted_index_block_size = 1;
        cfg.promoted_index_auto_scale_threshold = 100;  // set to a low value to trigger auto-scaling

        auto sst = make_sstable_easy(env, mt, cfg);
        assert_that(get_index_reader(sst, env.make_reader_permit())).has_monotonic_positions(*s);
    });
}

SEASTAR_TEST_CASE(test_promoted_index_blocks_are_monotonic_compound_dense) {
   return test_env::do_with_async([] (test_env& env) {
      for (const auto version : writable_sstable_versions) {
        schema_builder builder(this_smp_shard_count(), "ks", "cf");
        builder.with_column("p", utf8_type, column_kind::partition_key);
        builder.with_column("c1", int32_type, column_kind::clustering_key);
        builder.with_column("c2", int32_type, column_kind::clustering_key);
        builder.with_column("v", int32_type);
        auto s = builder.build(schema_builder::compact_storage::yes);

        auto dk = tests::generate_partition_key(s);
        auto cell = atomic_cell::make_live(*int32_type, 1, int32_type->decompose(88), { });
        mutation m(s, dk);

        auto ck1 = clustering_key::from_exploded(*s, {int32_type->decompose(1), int32_type->decompose(2)});
        m.set_clustered_cell(ck1, *s->get_column_definition("v"), atomic_cell(*int32_type, cell));

        auto ck2 = clustering_key::from_exploded(*s, {int32_type->decompose(1), int32_type->decompose(4)});
        m.set_clustered_cell(ck2, *s->get_column_definition("v"), atomic_cell(*int32_type, cell));

        auto ck3 = clustering_key::from_exploded(*s, {int32_type->decompose(1), int32_type->decompose(6)});
        m.set_clustered_cell(ck3, *s->get_column_definition("v"), atomic_cell(*int32_type, cell));

        auto ck4 = clustering_key::from_exploded(*s, {int32_type->decompose(3), int32_type->decompose(9)});
        m.set_clustered_cell(ck4, *s->get_column_definition("v"), atomic_cell(*int32_type, cell));

        m.partition().apply_row_tombstone(*s, range_tombstone(
                clustering_key_prefix::from_exploded(*s, {int32_type->decompose(1)}),
                bound_kind::incl_start,
                clustering_key_prefix::from_exploded(*s, {int32_type->decompose(2)}),
                bound_kind::incl_end,
                {1, gc_clock::now()}));

        auto mt = make_memtable(s, {m}).get();
        sstable_writer_config cfg = env.manager().configure_writer();
        cfg.promoted_index_block_size = 1;

        auto sst = make_sstable_easy(env, mt, cfg, version);

        {
            assert_that(get_index_reader(sst, env.make_reader_permit())).has_monotonic_positions(*s);
        }

        {
            auto slice = partition_slice_builder(*s).with_range(query::clustering_range::make_starting_with({ck1})).build();
            assert_that(sst->as_mutation_source().make_mutation_reader(s, env.make_reader_permit(), dht::partition_range::make_singular(dk), slice))
                    .produces(m, slice.get_all_ranges())
                    .produces_end_of_stream();
        }
      }
    });
}

SEASTAR_TEST_CASE(test_promoted_index_blocks_are_monotonic_non_compound_dense) {
   return test_env::do_with_async([] (test_env& env) {
      for (const auto version : writable_sstable_versions) {
        schema_builder builder(this_smp_shard_count(), "ks", "cf");
        builder.with_column("p", utf8_type, column_kind::partition_key);
        builder.with_column("c1", int32_type, column_kind::clustering_key);
        builder.with_column("v", int32_type);
        auto s = builder.build(schema_builder::compact_storage::yes);

        auto dk = tests::generate_partition_key(s);
        auto cell = atomic_cell::make_live(*int32_type, 1, int32_type->decompose(88), { });
        mutation m(s, dk);

        auto ck1 = clustering_key::from_exploded(*s, {int32_type->decompose(1)});
        m.set_clustered_cell(ck1, *s->get_column_definition("v"), atomic_cell(*int32_type, cell));

        auto ck2 = clustering_key::from_exploded(*s, {int32_type->decompose(2)});
        m.set_clustered_cell(ck2, *s->get_column_definition("v"), atomic_cell(*int32_type, cell));

        auto ck3 = clustering_key::from_exploded(*s, {int32_type->decompose(3)});
        m.set_clustered_cell(ck3, *s->get_column_definition("v"), atomic_cell(*int32_type, cell));

        m.partition().apply_row_tombstone(*s, range_tombstone(
                clustering_key_prefix::from_exploded(*s, {int32_type->decompose(1)}),
                bound_kind::incl_start,
                clustering_key_prefix::from_exploded(*s, {int32_type->decompose(2)}),
                bound_kind::incl_end,
                {1, gc_clock::now()}));

        auto mt = make_memtable(s, {m}).get();
        sstable_writer_config cfg = env.manager().configure_writer();
        cfg.promoted_index_block_size = 1;

        auto sst = make_sstable_easy(env, mt, cfg, version);

        {
            assert_that(get_index_reader(sst, env.make_reader_permit())).has_monotonic_positions(*s);
        }

        {
            auto slice = partition_slice_builder(*s).with_range(query::clustering_range::make_starting_with({ck1})).build();
            assert_that(sst->as_mutation_source().make_mutation_reader(s, env.make_reader_permit(), dht::partition_range::make_singular(dk), slice))
                    .produces(m)
                    .produces_end_of_stream();
        }
      }
    });
}

SEASTAR_TEST_CASE(test_promoted_index_repeats_open_tombstones) {
   return test_env::do_with_async([] (test_env& env) {
      for (const auto version : writable_sstable_versions) {
        int id = 0;
        for (auto& compact : { schema_builder::compact_storage::no, schema_builder::compact_storage::yes }) {
            const auto generation = id++;
            schema_builder builder(this_smp_shard_count(), "ks", format("cf{:d}", generation));
            builder.with_column("p", utf8_type, column_kind::partition_key);
            builder.with_column("c1", bytes_type, column_kind::clustering_key);
            builder.with_column("v", int32_type);
            auto s = builder.build(compact);

            auto dk = tests::generate_partition_key(s);
            auto cell = atomic_cell::make_live(*int32_type, 1, int32_type->decompose(88), { });
            mutation m(s, dk);

            m.partition().apply_row_tombstone(*s, range_tombstone(
                    clustering_key_prefix::from_exploded(*s, {bytes_type->decompose(data_value(to_bytes("ck1")))}),
                    bound_kind::incl_start,
                    clustering_key_prefix::from_exploded(*s, {bytes_type->decompose(data_value(to_bytes("ck5")))}),
                    bound_kind::incl_end,
                    {1, gc_clock::now()}));

            auto ck = clustering_key::from_exploded(*s, {bytes_type->decompose(data_value(to_bytes("ck3")))});
            m.set_clustered_cell(ck, *s->get_column_definition("v"), atomic_cell(*int32_type, cell));

            auto mt = make_memtable(s, {m}).get();
            sstable_writer_config cfg = env.manager().configure_writer();
            cfg.promoted_index_block_size = 1;

            auto sst = make_sstable_easy(env, mt, cfg, version);

            {
                auto slice = partition_slice_builder(*s).with_range(query::clustering_range::make_starting_with({ck})).build();
                assert_that(sst->as_mutation_source().make_mutation_reader(s, env.make_reader_permit(), dht::partition_range::make_singular(dk), slice))
                        .produces(m, slice.get_all_ranges())
                        .produces_end_of_stream();
            }
        }
      }
    });
}

SEASTAR_TEST_CASE(test_range_tombstones_are_correctly_seralized_for_non_compound_dense_schemas) {
   return test_env::do_with_async([] (test_env& env) {
      for (const auto version : writable_sstable_versions) {
        schema_builder builder(this_smp_shard_count(), "ks", "cf");
        builder.with_column("p", utf8_type, column_kind::partition_key);
        builder.with_column("c", int32_type, column_kind::clustering_key);
        builder.with_column("v", int32_type);
        auto s = builder.build(schema_builder::compact_storage::yes);

        auto dk = tests::generate_partition_key(s);
        mutation m(s, dk);

        m.partition().apply_row_tombstone(*s, range_tombstone(
                clustering_key_prefix::from_exploded(*s, {int32_type->decompose(1)}),
                bound_kind::incl_start,
                clustering_key_prefix::from_exploded(*s, {int32_type->decompose(2)}),
                bound_kind::incl_end,
                {1, gc_clock::now()}));

        auto mt = make_memtable(s, {m}).get();
        sstable_writer_config cfg = env.manager().configure_writer();

        auto sst = make_sstable_easy(env, mt, cfg, version);

        {
            auto slice = partition_slice_builder(*s).build();
            assert_that(sst->as_mutation_source().make_mutation_reader(s, env.make_reader_permit(), dht::partition_range::make_singular(dk), slice))
                    .produces(m)
                    .produces_end_of_stream();
        }
      }
    });
}

SEASTAR_TEST_CASE(test_promoted_index_is_absent_for_schemas_without_clustering_key) {
   return test_env::do_with_async([] (test_env& env) {
      for (const auto version : writable_sstable_versions) {
        schema_builder builder(this_smp_shard_count(), "ks", "cf");
        builder.with_column("p", utf8_type, column_kind::partition_key);
        builder.with_column("v", int32_type);
        auto s = builder.build(schema_builder::compact_storage::yes);

        auto dk = tests::generate_partition_key(s);
        mutation m(s, dk);
        for (auto&& v : { 1, 2, 3, 4 }) {
            auto cell = atomic_cell::make_live(*int32_type, 1, int32_type->decompose(v), { });
            m.set_clustered_cell(clustering_key_prefix::make_empty(), *s->get_column_definition("v"), atomic_cell(*int32_type, cell));
        }
        auto mt = make_memtable(s, {m}).get();
        sstable_writer_config cfg = env.manager().configure_writer();
        cfg.promoted_index_block_size = 1;

        auto sst = make_sstable_easy(env, mt, cfg, version);
        assert_that(get_index_reader(sst, env.make_reader_permit())).is_empty(*s);
      }
    });
}

SEASTAR_TEST_CASE(test_writing_combined_stream_with_tombstones_at_the_same_position) {
   return test_env::do_with_async([] (test_env& env) {
      for (const auto version : writable_sstable_versions) {
        simple_schema ss;
        auto s = ss.schema();

        auto rt1 = ss.make_range_tombstone(ss.make_ckey_range(1, 10));
        auto rt2 = ss.make_range_tombstone(ss.make_ckey_range(1, 5)); // rt1 + rt2 = {[1, 5], (5, 10]}

        auto local_k = tests::generate_partition_key(s);

        mutation m1(s, local_k);
        ss.add_row(m1, ss.make_ckey(0), "v0"); // So that we don't hit workaround for #1203, which would cover up bugs
        m1.partition().apply_delete(*s, rt1);
        m1.partition().apply_delete(*s, ss.make_ckey(4), ss.new_tombstone());

        auto rt3 = ss.make_range_tombstone(ss.make_ckey_range(20, 21));
        m1.partition().apply_delete(*s, ss.make_ckey(20), ss.new_tombstone());
        m1.partition().apply_delete(*s, rt3);

        mutation m2(s, local_k);
        m2.partition().apply_delete(*s, rt2);
        ss.add_row(m2, ss.make_ckey(4), "v2"); // position inside rt2

        auto mt1 = make_memtable(s, {m1}).get();
        auto mt2 = make_memtable(s, {m2}).get();
        auto combined_permit = env.make_reader_permit();
        auto mr = make_combined_reader(s, combined_permit,
            mt1->make_mutation_reader(s, combined_permit), mt2->make_mutation_reader(s, combined_permit));
        auto sst = make_sstable_easy(env, std::move(mr), env.manager().configure_writer(), version);

        assert_that(sst->as_mutation_source().make_mutation_reader(s, env.make_reader_permit()))
            .produces(m1 + m2)
            .produces_end_of_stream();
      }
    });
}

SEASTAR_TEST_CASE(test_no_index_reads_when_rows_fall_into_range_boundaries) {
    return test_env::do_with_async([] (test_env& env) {
        for (const auto version : writable_sstable_versions) {
            simple_schema ss(simple_schema::with_static::yes);
            auto s = ss.schema();

            auto pks = tests::generate_partition_keys(2, s);

            mutation m1(s, pks[0]);
            ss.add_row(m1, ss.make_ckey(1), "v");
            ss.add_row(m1, ss.make_ckey(2), "v");
            ss.add_row(m1, ss.make_ckey(5), "v");
            ss.add_row(m1, ss.make_ckey(6), "v");

            mutation m2(s, pks[1]);
            ss.add_static_row(m2, "svalue");
            ss.add_row(m2, ss.make_ckey(2), "v");
            ss.add_row(m2, ss.make_ckey(5), "v");
            ss.add_row(m2, ss.make_ckey(6), "v");

            auto ms = make_sstable_mutation_source(env, s, {m1, m2}, version);

            auto index_accesses = [&env] {
                auto&& stats = env.manager().get_cache_tracker().get_partition_index_cache_stats();
                return stats.hits + stats.misses + stats.blocks;
            };

            auto before = index_accesses();

            {
                assert_that(ms.make_mutation_reader(s, env.make_reader_permit()))
                    .produces(m1)
                    .produces(m2)
                    .produces_end_of_stream();

                BOOST_REQUIRE_EQUAL(index_accesses(), before);
            }
      }
    });
}

SEASTAR_TEST_CASE(test_key_count_estimation) {
    return test_env::do_with_async([] (test_env& env) {
        for (const auto version : writable_sstable_versions) {
            auto s = schema_builder(this_smp_shard_count(), "ks", "cf")
                .with_column("pk", bytes_type, column_kind::partition_key)
                .with_column("v", int32_type)
                .build();

            int count = 10'000;
            std::vector<dht::decorated_key> all_pks = tests::generate_partition_keys(count + 2, s, local_shard_only::yes, tests::key_size{8, 8});
            std::vector<dht::decorated_key> pks(all_pks.begin() + 1, all_pks.end() - 1);
            auto mt = make_lw_shared<replica::memtable>(s);
            for (auto pk : pks) {
                mutation m(s, pk);
                m.set_clustered_cell(clustering_key::make_empty(), bytes("v"), data_value(int32_t(1)), 1 /* ts */);
                mt->apply(m);
            }

            auto _ = env.tempdir().make_sweeper();
            shared_sstable sst = make_sstable_easy(env, mt, env.manager().configure_writer(), version, pks.size());

            auto max_est = sst->get_estimated_key_count();
            testlog.trace("count = {}", count);
            testlog.trace("est = {}", max_est);

            // Logically indexed sstables know the exact uncompressed offset of
            // every index entry, so the estimate for a range is an upper bound on
            // the number of keys in it. Physically indexed ones (`mu`) only know
            // which compression chunk an entry lives in, and not where that chunk
            // begins in the uncompressed stream; the estimate converts chunk
            // positions with the file's average compression ratio. That is accurate
            // to a fraction of a percent, but it is no longer an upper bound, so
            // allow a small undershoot for those.
            const auto min_est = [&] (uint64_t keys_in_range) -> uint64_t {
                return sst->uses_physical_positions() ? uint64_t(std::ceil(keys_in_range * 0.95)) : keys_in_range;
            };

            {
                auto est = sst->estimated_keys_for_range(dht::token_range::make_open_ended_both_sides()).get();
                testlog.trace("est([-inf; +inf]) = {}", est);
                BOOST_REQUIRE_EQUAL(est, sst->get_estimated_key_count());
            }

            for (int size : {1, 64, 256, 512, 1024, 4096, count}) {
                auto r = dht::token_range::make(pks[0].token(), pks[size - 1].token());
                auto est = sst->estimated_keys_for_range(r).get();
                testlog.trace("est([0; {}] = {}", size - 1, est);
                BOOST_REQUIRE_GE(est, min_est(size));
                BOOST_REQUIRE_LE(est, max_est);
            }

            for (int size : {1, 64, 256, 512, 1024, 4096, count}) {
                auto lower = 5000;
                auto upper = std::min(count - 1, lower + size - 1);
                auto r = dht::token_range::make(pks[lower].token(), pks[upper].token());
                auto est = sst->estimated_keys_for_range(r).get();
                testlog.trace("est([{}; {}]) = {}", lower, upper, est);
                BOOST_REQUIRE_GE(est, min_est(upper - lower + 1));
                BOOST_REQUIRE_LE(est, max_est);
            }

            {
                auto r = dht::token_range::make(all_pks[0].token(), all_pks[0].token());
                auto est = sst->estimated_keys_for_range(r).get();
                testlog.trace("est(non-overlapping to the left) = {}", est);
                BOOST_REQUIRE_EQUAL(est, 0);
            }

            {
                auto r = dht::token_range::make(all_pks[all_pks.size() - 1].token(), all_pks[all_pks.size() - 1].token());
                auto est = sst->estimated_keys_for_range(r).get();
                testlog.trace("est(non-overlapping to the right) = {}", est);
                BOOST_REQUIRE_EQUAL(est, 0);
            }
        }
    });
}

SEASTAR_TEST_CASE(test_large_index_pages_do_not_cause_large_allocations) {
  return test_env::do_with_async([] (test_env& env) {
    // We create a sequence of partitions such that first we have a partition with a very long key, then
    // series of partitions with small keys. This should result in large index page.

    simple_schema ss;
    auto s = ss.schema();

    const size_t large_key_pad_size = 9000;
    const size_t small_key_pad_size = 16;
    const size_t n_small_keys = 100000;

    auto make_pkey_text = [] (size_t pad_size) -> sstring {
        static int i = 0;
        return format("pkey_0x{:x}_{}", i++, make_random_string(pad_size));
    };

    // Choose min from several random keys
    std::optional<dht::decorated_key> large_key;
    for (int i = 0; i < 10; ++i) {
        auto pk = ss.make_pkey(make_pkey_text(large_key_pad_size));
        if (!large_key || pk.less_compare(*s, *large_key)) {
            large_key = std::move(pk);
        }
    }

    std::vector<dht::decorated_key> small_keys; // only larger than *large_key
    while (small_keys.size() < n_small_keys) {
        auto pk = ss.make_pkey(make_pkey_text(small_key_pad_size));
        if (large_key->less_compare(*s, pk)) {
            small_keys.emplace_back(std::move(pk));
        }
    }

    std::sort(small_keys.begin(), small_keys.end(), dht::decorated_key::less_comparator(s));

    seastar::memory::scoped_large_allocation_warning_threshold mtg(logalloc::segment_size);

    auto mt = make_lw_shared<replica::memtable>(s);
    {
        mutation m(s, *large_key);
        ss.add_row(m, ss.make_ckey(0), "v");
        mt->apply(m);
    }

    for (auto&& key : small_keys) {
        mutation m(s, key);
        auto value = make_random_string(128);
        ss.add_row(m, ss.make_ckey(0), value);
        mt->apply(m);
    }

    sstable_writer_config cfg = env.manager().configure_writer();
    auto sst = make_sstable_easy(env, mt, cfg);

    auto pr = dht::partition_range::make_singular(small_keys[0]);

    mutation expected = *with_closeable(mt->make_mutation_reader(s, env.make_reader_permit(), pr), [] (auto& mt_reader) {
        return read_mutation_from_mutation_reader(mt_reader);
    }).get();

    auto t0 = std::chrono::steady_clock::now();
    auto large_allocs_before = memory::stats().large_allocations();
    mutation actual = *with_closeable(sst->as_mutation_source().make_mutation_reader(s, env.make_reader_permit(), pr), [] (auto& sst_reader) {
        return read_mutation_from_mutation_reader(sst_reader);
    }).get();
    auto large_allocs_after = memory::stats().large_allocations();
    auto duration = std::chrono::steady_clock::now() - t0;

    testlog.trace("Read took {:d} us", duration / 1us);

    assert_that(actual).is_equal_to(expected);
    BOOST_REQUIRE_EQUAL(large_allocs_after - large_allocs_before, 0);
  });
}

SEASTAR_TEST_CASE(test_reading_serialization_header) {
  return test_env::do_with_async([] (test_env& env) {
    auto random_int32_value = [] {
        return int32_type->decompose(tests::random::get_int<int32_t>());
    };

    auto td = tests::data_model::table_description({ { "pk", int32_type } }, { { "ck", utf8_type } });

    auto td1 = td;
    td1.add_static_column("s1", int32_type);
    td1.add_regular_column("v1", int32_type);
    td1.add_regular_column("v2", int32_type);
    auto built_schema = td1.build();
    auto s = built_schema.schema;

    auto md1 = tests::data_model::mutation_description({ to_bytes("pk1") });
    md1.add_clustered_row_marker({ to_bytes("ck1") }, -10);
    md1.add_clustered_cell({ to_bytes("ck1") }, "v1", random_int32_value());
    auto m1 = md1.build(s);

    auto now = gc_clock::now();
    auto ttl = gc_clock::duration(std::chrono::hours(1));
    auto expiry_time = now + ttl;

    auto md2 = tests::data_model::mutation_description({ to_bytes("pk2") });
    md2.add_static_cell("s1",
            tests::data_model::mutation_description::atomic_value(random_int32_value(), tests::data_model::data_timestamp, ttl, expiry_time));
    auto m2 = md2.build(s);

    auto mt = make_memtable(s, {m1, m2}).get();
    auto md1_overwrite = tests::data_model::mutation_description({ to_bytes("pk1") });
    md1_overwrite.add_clustered_row_marker({ to_bytes("ck1") }, 10);
    auto m1ow = md1_overwrite.build(s);
    mt->apply(m1ow);

    std::optional<sstables::generation_type> gen;
    {
        // SSTable class has way too many responsibilities. In particular, it mixes the reading and
        // writing parts. Let's use a separate objects for writing and reading to ensure that nothing
        // carries over that wouldn't normally be read from disk.
        auto sst = env.make_sstable(s);
        gen.emplace(sst->generation());
        sst->write_components(mt->make_mutation_reader(s, env.make_reader_permit()), 2, s, env.manager().configure_writer(), mt->get_encoding_stats()).get();
    }

    auto sst = env.reusable_sst(s, *gen).get();

    auto hdr = sst->get_serialization_header();
    BOOST_CHECK_EQUAL(hdr.static_columns.elements.size(), 1);
    BOOST_CHECK_EQUAL(hdr.static_columns.elements[0].name.value, to_bytes("s1"));
    BOOST_CHECK_EQUAL(hdr.regular_columns.elements.size(), 2);
    BOOST_CHECK(hdr.regular_columns.elements[0].name.value == to_bytes("v1"));
    BOOST_CHECK(hdr.regular_columns.elements[1].name.value == to_bytes("v2"));

    BOOST_CHECK_EQUAL(hdr.get_min_timestamp(), -10);
    BOOST_CHECK_EQUAL(hdr.get_min_local_deletion_time(), expiry_time.time_since_epoch().count());
    BOOST_CHECK_EQUAL(hdr.get_min_ttl(), ttl.count());

    auto stats = sst->get_encoding_stats_for_compaction();
    BOOST_CHECK(stats.min_local_deletion_time == expiry_time);
    BOOST_CHECK_EQUAL(stats.min_timestamp, 10);
    // Like Cassandra even if a row marker is not expiring we update the metadata with NO_TTL value
    // which is 0.
    BOOST_CHECK(stats.min_ttl == gc_clock::duration(0));
  });
}

SEASTAR_THREAD_TEST_CASE(test_merging_encoding_stats) {
    auto ecc = encoding_stats_collector{};
    auto ec1 = encoding_stats{};

    ecc.update(ec1);
    auto ec = ecc.get();
    BOOST_CHECK_EQUAL(ec.min_timestamp, ec1.min_timestamp);
    BOOST_CHECK(ec.min_local_deletion_time == ec1.min_local_deletion_time);
    BOOST_CHECK(ec.min_ttl == ec1.min_ttl);

    ec1.min_timestamp = -10;
    ec1.min_local_deletion_time = gc_clock::now();
    ec1.min_ttl = gc_clock::duration(std::chrono::hours(1));

    ecc = encoding_stats_collector{};
    ecc.update(ec1);
    ec = ecc.get();
    BOOST_CHECK_EQUAL(ec.min_timestamp, ec1.min_timestamp);
    BOOST_CHECK(ec.min_local_deletion_time == ec1.min_local_deletion_time);
    BOOST_CHECK(ec.min_ttl == ec1.min_ttl);

    auto ec2 = encoding_stats{};
    ec2.min_timestamp = -20;
    ec2.min_local_deletion_time = ec1.min_local_deletion_time - std::chrono::seconds(1);
    ec2.min_ttl = gc_clock::duration(std::chrono::hours(2));
    ecc.update(ec2);

    ec = ecc.get();
    BOOST_CHECK_EQUAL(ec.min_timestamp, -20);
    BOOST_CHECK(ec.min_local_deletion_time == ec2.min_local_deletion_time);
    BOOST_CHECK(ec.min_ttl == ec1.min_ttl);
}


// Reproducer for #4206
SEASTAR_TEST_CASE(test_counter_header_size) {
  return test_env::do_with_async([] (test_env& env) {
    auto s = schema_builder(this_smp_shard_count(), "ks", "counter_test")
        .with_column("pk", int32_type, column_kind::partition_key)
        .with_column("ck", int32_type, column_kind::clustering_key)
        .with_column("c1", counter_type)
        .build();

    auto pk = partition_key::from_single_value(*s, int32_type->decompose(0));
    auto ck = clustering_key::from_single_value(*s, int32_type->decompose(0));

    auto& col = *s->get_column_definition(utf8_type->decompose(sstring("c1")));

    auto ids = std::vector<counter_id>();
    for (auto i = 0; i < 128; i++) {
        ids.emplace_back(counter_id(utils::make_random_uuid()));
    }
    std::sort(ids.begin(), ids.end());

    mutation m(s, pk);
    counter_cell_builder ccb;
    for (auto id : ids) {
        ccb.add_shard(counter_shard(id, 1, 1));
    }
    m.set_clustered_cell(ck, col, ccb.build(api::new_timestamp()));

    auto mt = make_memtable(s, {m}).get();
    for (const auto version : writable_sstable_versions) {
        auto sst = make_sstable_easy(env, mt, env.manager().configure_writer(), version);
        assert_that(sst->as_mutation_source().make_mutation_reader(s, env.make_reader_permit()))
            .produces(m)
            .produces_end_of_stream();
    }
  });
}

SEASTAR_TEST_CASE(test_static_compact_tables_are_read) {
    return test_env::do_with_async([] (test_env& env) {
        for (const auto version : writable_sstable_versions) {
            auto s = schema_builder(this_smp_shard_count(), "ks", "test")
                .with_column("pk", int32_type, column_kind::partition_key)
                .with_column("v1", int32_type)
                .with_column("v2", int32_type)
                .build(schema_builder::compact_storage::yes);

            auto pk1 = partition_key::from_exploded(*s, {int32_type->decompose(1)});
            auto dk1 = dht::decorate_key(*s, pk1);
            mutation m1(s, dk1);
            m1.set_clustered_cell(clustering_key::make_empty(), *s->get_column_definition("v1"),
                atomic_cell::make_live(*int32_type, 1511270919978349, int32_type->decompose(4), {}));

            auto pk2 = partition_key::from_exploded(*s, {int32_type->decompose(2)});
            auto dk2 = dht::decorate_key(*s, pk2);
            mutation m2(s, dk2);
            m2.set_clustered_cell(clustering_key::make_empty(), *s->get_column_definition("v1"),
                atomic_cell::make_live(*int32_type, 1511270919978348, int32_type->decompose(5), {}));
            m2.set_clustered_cell(clustering_key::make_empty(), *s->get_column_definition("v2"),
                atomic_cell::make_live(*int32_type, 1511270919978347, int32_type->decompose(6), {}));

            utils::chunked_vector<mutation> muts = {m1, m2};
            std::ranges::sort(muts, mutation_decorated_key_less_comparator{});

            auto ms = make_sstable_mutation_source(env, s, muts, version);

            assert_that(ms.make_mutation_reader(s, env.make_reader_permit()))
                .produces(muts[0])
                .produces(muts[1])
                .produces_end_of_stream();
        }
    });
}

// A column dropped and added again as the other kind keeps its name. The data's
// column has no definition in the new schema, so its cells are skipped like those
// of any dropped column, instead of landing on the column that now has the old id.
SEASTAR_TEST_CASE(test_cells_of_column_readded_as_other_kind_are_skipped) {
    return test_env::do_with_async([] (test_env& env) {
        auto v1 = schema_builder(this_smp_shard_count(), "ks", "cf")
                .with_column("pk", int32_type, column_kind::partition_key)
                .with_column("ck", int32_type, column_kind::clustering_key)
                .with_column("s1", int32_type, column_kind::static_column)
                .with_column("r1", int32_type)
                .with_column("r2", int32_type)
                .build();
        // r1 is dropped at 10 and added back static; s1 is dropped at 10 and added
        // back regular. r2 takes r1's regular id 0.
        auto v2 = schema_builder(v1)
                .remove_column("r1", 10)
                .with_column("r1", int32_type, column_kind::static_column)
                .remove_column("s1", 10)
                .with_column("s1", int32_type)
                .build();

        auto pk = partition_key::from_single_value(*v1, serialized(int32_t(1)));
        auto ck = clustering_key::from_single_value(*v1, serialized(int32_t(1)));
        mutation m(v1, pk);
        m.set_static_cell("s1", data_value(int32_t(7)), 6);
        m.set_clustered_cell(ck, "r1", data_value(int32_t(7)), 6);
        m.set_clustered_cell(ck, "r2", data_value(int32_t(2)), 5);
        mutation expected(v2, pk);
        expected.set_clustered_cell(ck, "r2", data_value(int32_t(2)), 5);

        for (const auto version : writable_sstable_versions) {
            auto ms = make_sstable_mutation_source(env, v1, {m}, version);
            assert_that(ms.make_mutation_reader(v2, env.make_reader_permit()))
                .produces(expected)
                .produces_end_of_stream();
        }
    });
}

SEASTAR_TEST_CASE(writer_handles_subsequent_range_tombstone_changes_without_tombstones) {
    // This test exposes a problem of a peculiar setup of tombstones that trigger
    // a mutation fragment stream validation exception if stream is compacted.
    //
    // Applying tombstones in the order:
    //
    // range_tombstone_change pos(ck1), after_all_prefixed, tombstone_timestamp=1
    // range_tombstone_change pos(ck2), before_all_prefixed, tombstone=NONE
    // range_tombstone_change pos(NONE), after_all_prefixed, tombstone=NONE
    //
    // Can lead to swapping the order of mutations when written and read from
    // disk via sstable writer. This is caused by conversion of
    // range_tombstone_change (in memory representation) to range tombstone
    // marker (on disk representation) and back.
    //
    // When this mutation stream is written to disk, the range tombstone
    // markers type is calculated based on the relationship between
    // range_tombstone_changes. The RTC series as above produces markers
    // (start, end, start). When the last marker is loaded from disk, it's kind
    // gets incorrectly loaded as before_all_prefixed instead of
    // after_all_prefixed. This leads to incorrect order of mutations.
    return test_env::do_with_async([] (test_env& env) {
        for ([[maybe_unused]] const auto version : writable_sstable_versions) {
            schema_ptr s = schema_builder(this_smp_shard_count(), "ks", "cf")
                .with_column("pk", bytes_type, column_kind::partition_key)
                .with_column("ck1", bytes_type, column_kind::clustering_key)
                .with_column("ck2", bytes_type, column_kind::clustering_key)
                .build();
            tests::reader_concurrency_semaphore_wrapper sem;
            auto pk = tests::generate_partition_key(s);
            reader_permit p = sem.make_permit();
            auto make_rtc = [s, p](bound_weight bw, std::vector<bytes>&& ck, tombstone t) {
                return mutation_fragment_v2(*s, p, range_tombstone_change(
                    position_in_partition(partition_region::clustered, bw, clustering_key_prefix{std::move(ck)}),
                    std::move(t)));
            };
            std::deque<mutation_fragment_v2> fragments;
            fragments.emplace_back(*s, p, partition_start(pk, {}));
            fragments.push_back(make_rtc(bound_weight::after_all_prefixed, {serialized(1l)}, {api::min_timestamp + 1, {}}));
            fragments.push_back(make_rtc(bound_weight::before_all_prefixed, {serialized(2l)}, {}));
            fragments.push_back(make_rtc(bound_weight::after_all_prefixed, {}, {}));
            fragments.emplace_back(*s, p, partition_end{});

            mutation_reader input_reader = make_mutation_reader_from_fragments(s, p, std::move(fragments));
            deferred_close dc1{input_reader};
            sstable_writer_config cfg = env.manager().configure_writer();
            auto _ = env.tempdir().make_sweeper();
            auto sstable = make_sstable_easy(env, std::move(input_reader), cfg);

            mutation_fragment_stream_validating_filter f{"mutation_order_violation_test", *s, mutation_fragment_stream_validation_level::clustering_key};
            auto sstable_reader = sstable->make_reader(s, sem.make_permit(), query::full_partition_range, s->full_slice());
            deferred_close dc{sstable_reader};
            sstable_reader.consume_pausable([&f](mutation_fragment_v2 mf) {
                f(mf);
                return stop_iteration::no;
            }).get();
        }
    });
}

// Checks that data_read() reports a corrupt chunk with an exception.
// data_read() must close the stream before it rethrows; destroying the stream
// with reads in flight aborts. The corrupt chunk lies inside the second read
// buffer, not at its start. The second buffer is normally read by the time it
// is needed, so the stream takes it without waiting, issues the read-ahead of
// the third buffer, and finds the corrupt chunk while that read is in flight.
SEASTAR_TEST_CASE(test_data_read_corrupt_chunk) {
    return test_env::do_with_async([] (test_env& env) {
        for (const auto version : writable_sstable_versions) {
            simple_schema ss;
            auto s = ss.schema();
            mutation m(s, ss.make_pkey());
            for (uint32_t i = 0; i < 40000; ++i) {
                ss.add_row(m, ss.make_ckey(i), tests::random::get_sstring(50));
            }
            auto sst = make_sstable_containing(env.make_sstable(s, version), {std::move(m)}).get();
            BOOST_REQUIRE(sst->has_component(component_type::CompressionInfo));
            BOOST_REQUIRE_GT(sst->ondisk_data_size(), 4 * default_sstable_buffer_size);

            // Flip a bit in the chunk that contains corrupt_pos.
            {
                const uint64_t corrupt_pos = default_sstable_buffer_size * 5 / 4;
                auto f = open_file_dma(test(sst).filename(component_type::Data).native(), open_flags::rw).get();
                auto close_f = deferred_close(f);
                const auto block_size = f.disk_write_dma_alignment();
                const auto block_pos = align_down<uint64_t>(corrupt_pos, block_size);
                auto buf = temporary_buffer<char>::aligned(f.memory_dma_alignment(), block_size);
                BOOST_REQUIRE_EQUAL(f.dma_read(block_pos, buf.get_write(), block_size).get(), block_size);
                buf.get_write()[corrupt_pos - block_pos] ^= 1;
                BOOST_REQUIRE_EQUAL(f.dma_write(block_pos, buf.get(), block_size).get(), block_size);
            }

            // Read with a disk_read_range, because an sstable that uses
            // physical positions can't be read from a logical position.
            BOOST_REQUIRE_THROW(sst->data_read(sst->full_range(), sst->data_size(), env.make_reader_permit()).get(), malformed_sstable_exception);
        }
    });
}

// A reverse read of a partition must read the data file in large blocks, not
// once per row.
SEASTAR_TEST_CASE(test_reversed_read_io_does_not_scale_with_row_count) {
    return test_env::do_with_async([] (test_env& env) {
        constexpr uint32_t rows = 2000;
        for (const auto version : writable_sstable_versions) {
            simple_schema ss;
            auto s = ss.schema();
            auto pk = ss.make_pkey();
            mutation m(s, pk);
            for (uint32_t i = 0; i < rows; ++i) {
                ss.add_row(m, ss.make_ckey(i), "v");
            }
            auto sst = make_sstable_containing(env.make_sstable(s, version), {std::move(m)}).get();
            BOOST_REQUIRE(sst->has_component(component_type::CompressionInfo));

            auto pr = dht::partition_range::make_singular(pk);
            auto rev_s = s->make_reversed();
            auto slice = partition_slice_builder(*rev_s, rev_s->full_slice())
                    .with_option<query::partition_slice::option::reversed>()
                    .build();
            reactor& r = *local_engine;
            auto reads_before = r.get_io_stats().aio_reads;
            {
                auto a = assert_that(sst->make_reader(rev_s, env.make_reader_permit(), pr, slice));
                a.produces_partition_start(pk);
                for (uint32_t i = rows; i-- > 0;) {
                    a.produces_row_with_key(ss.make_ckey(i));
                }
                a.produces_partition_end().produces_end_of_stream();
            }
            auto reads = r.get_io_stats().aio_reads - reads_before;
            testlog.info("version {}: {} reads to reverse {} rows", version, reads, rows);
            BOOST_REQUIRE_LT(reads, rows / 10);
        }
    });
}

// SCYLLADB-6534: a corrupt prev_unfiltered_size must fail a reversed read of a mu
// sstable, not make it read into earlier partitions or allocate the corrupt size.
SEASTAR_TEST_CASE(test_reversed_read_corrupt_prev_row_size) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    std::cerr << "Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n";
    co_return;
#else
    co_await test_env::do_with_async([] (test_env& env) {
        simple_schema ss;
        auto s = ss.schema();
        auto pks = ss.make_pkeys(2);
        utils::chunked_vector<mutation> muts;
        for (const auto& pk : pks) {
            mutation m(s, pk);
            // Writing reads the last partition reversed, so it has one row: a reversed read
            // ignores a single row's size.
            const uint32_t rows = muts.empty() ? 100 : 1;
            for (uint32_t i = 0; i < rows; ++i) {
                ss.add_row(m, ss.make_ckey(i), "v");
            }
            muts.push_back(m);
        }
        auto sst = [&] {
            scoped_error_injection corrupt("sstable_writer_corrupt_prev_row_size");
            return make_sstable_containing(env.make_sstable(s, sstable_version_types::mu), muts, validate::no).get();
        }();
        BOOST_REQUIRE(sst->uses_physical_positions());

        // The corrupt size would reach before the start of the first partition.
        auto pr = dht::partition_range::make_singular(pks[0]);
        auto rev_s = s->make_reversed();
        auto slice = partition_slice_builder(*rev_s, rev_s->full_slice())
                .with_option<query::partition_slice::option::reversed>()
                .build();
        auto rd = sst->make_reader(rev_s, env.make_reader_permit(), pr, slice);
        BOOST_REQUIRE_EXCEPTION(read_mutation_from_mutation_reader(rd).get(), malformed_sstable_exception,
                exception_predicate::message_contains("starts before the partition start"));
        rd.close().get();
    });
#endif
}

// Returns the decompressed data component of `sst`, read with a full scan.
static temporary_buffer<char> read_data_component(test_env& env, const shared_sstable& sst) {
    const uint64_t size = sst->data_size();
    temporary_buffer<char> data(size);
    auto stream = sst->data_stream(sst->full_range(), env.make_reader_permit(), nullptr, nullptr).get();
    auto close_stream = defer([&] noexcept { stream->close().get(); });
    uint64_t filled = 0;
    stream->consume(std::nullopt, [&] (temporary_buffer<char> buf) -> consumption_result<char> {
        BOOST_REQUIRE_LE(filled + buf.size(), size);
        std::copy_n(buf.get(), buf.size(), data.get_write() + filled);
        filled += buf.size();
        return seastar::continue_consuming{};
    }).get();
    BOOST_REQUIRE_EQUAL(filled, size);
    return data;
}

// Returns the offset of every chunk of an sstable that uses physical
// positions. Its CompressionInfo.db stores only a sample of them, so this
// follows the chunk headers in Data.db.
static std::vector<uint64_t> read_all_chunk_offsets(const shared_sstable& sst) {
    const auto codec = sst->get_chunk_codec();
    auto f = open_file_dma(test(sst).filename(component_type::Data).native(), open_flags::ro).get();
    auto close_f = deferred_close(f);
    std::vector<uint64_t> offsets;
    uint64_t pos = 0;
    while (pos < sst->ondisk_data_size()) {
        offsets.push_back(pos);
        // Every chunk is longer than the largest header, so this read stays
        // in the file.
        auto header = f.dma_read_exactly<char>(pos, codec.max_frame_len()).get();
        pos += codec.extent(codec.decode_header(std::string_view(header.get(), header.size())).compressed_len);
    }
    BOOST_REQUIRE_EQUAL(pos, sst->ondisk_data_size());
    return offsets;
}

// Returns the offsets that CompressionInfo.db of `sst` stores.
static std::vector<uint64_t> get_stored_compression_offsets(const shared_sstable& sst) {
    std::vector<uint64_t> offsets;
    sst->for_each_compression_offset([&] (uint64_t offset) {
        offsets.push_back(offset);
    }).get();
    return offsets;
}

// A schema whose sstables are compressed in chunks of `chunk_len_kb` KiB.
static schema_ptr make_schema_with_chunk_length(unsigned chunk_len_kb) {
    return schema_builder(this_smp_shard_count(), "ks", "cf")
            .with_column("pk", int32_type, column_kind::partition_key)
            .with_column("ck", int32_type, column_kind::clustering_key)
            .with_column("v", utf8_type)
            .set_compressor_params(std::map<sstring, sstring>{
                {compression_parameters::SSTABLE_COMPRESSION, "LZ4Compressor"},
                {compression_parameters::CHUNK_LENGTH_KB, fmt::to_string(chunk_len_kb)},
            })
            .build();
}

// A partition with `rows` rows of about 1 KiB of random data.
static mutation make_partition_with_random_rows(schema_ptr s, int32_t rows) {
    mutation m(s, partition_key::from_single_value(*s, int32_type->decompose(int32_t(0))));
    for (int32_t i = 0; i < rows; ++i) {
        auto ck = clustering_key::from_single_value(*s, int32_type->decompose(i));
        m.set_clustered_cell(ck, "v", data_value(tests::random::get_sstring(1000)), api::new_timestamp());
    }
    return m;
}

// Checks that data_read() honours its stream options. With buffers that hold
// any one chunk and no read-ahead, as the data-file sampler uses, reading a
// chunk takes one I/O, although the range ends at end_position().
SEASTAR_TEST_CASE(test_physical_data_read_reads_chunk_in_one_io) {
    return test_env::do_with_async([] (test_env& env) {
        for (const auto version : writable_sstable_versions) {
            simple_schema ss;
            auto s = ss.schema();
            auto pk = ss.make_pkey();
            mutation m(s, pk);
            for (uint32_t i = 0; i < 20000; ++i) {
                ss.add_row(m, ss.make_ckey(i), tests::random::get_sstring(50));
            }
            auto sst = make_sstable_containing(env.make_sstable(s, version), {std::move(m)}).get();
            if (!sst->uses_physical_positions()) {
                continue;
            }
            const auto codec = sst->get_chunk_codec();
            const uint64_t chunk_len = codec.uncompressed_chunk_length();
            const uint64_t max_extent = codec.extent(compressed_chunk_length_limit(chunk_len));
            const uint64_t alignment = sst->get_data_file().disk_read_dma_alignment();
            file_input_stream_options options;
            options.buffer_size = alignment - 1 + max_extent;
            options.read_ahead = 0;

            const auto offsets = read_all_chunk_offsets(sst);
            reactor& r = *local_engine;
            for (size_t i = 0; i < offsets.size(); ++i) {
                disk_read_range range{sstable_position::from_physical(offsets[i], 0, 0), sst->end_position()};
                const auto stats_before = r.get_io_stats();
                auto buf = sst->data_read(range, chunk_len, env.make_reader_permit(), options).get();
                const auto stats_after = r.get_io_stats();
                BOOST_TEST_INFO(fmt::format("version {}, chunk {}", version, i));
                BOOST_REQUIRE_EQUAL(buf.size(), std::min(chunk_len, sst->data_size() - i * chunk_len));
                BOOST_REQUIRE_EQUAL(stats_after.aio_reads - stats_before.aio_reads, 1);
                BOOST_REQUIRE_LE(stats_after.aio_read_bytes - stats_before.aio_read_bytes, align_up(options.buffer_size, alignment));
            }
        }
    });
}

// Checks that data_read() returns the same bytes as a full scan of the data
// component, for ranges that start, end or cross chunk boundaries.
SEASTAR_TEST_CASE(test_data_read) {
    return test_env::do_with_async([] (test_env& env) {
        for (const auto version : writable_sstable_versions) {
            simple_schema ss;
            auto s = ss.schema();
            auto pk = ss.make_pkey();
            mutation m(s, pk);
            for (uint32_t i = 0; i < 1000; ++i) {
                ss.add_row(m, ss.make_ckey(i), tests::random::get_sstring(50));
            }
            auto sst = make_sstable_containing(env.make_sstable(s, version), {std::move(m)}).get();
            BOOST_REQUIRE(sst->has_component(component_type::CompressionInfo));

            const uint64_t size = sst->data_size();
            const uint64_t chunk_len = sst->get_compression().uncompressed_chunk_length();
            // Several chunks, so that ranges can cross chunk boundaries.
            BOOST_REQUIRE_GT(size, 4 * chunk_len);

            const auto expected = read_data_component(env, sst);

            if (!sst->uses_physical_positions()) {
                auto check = [&] (uint64_t pos, uint64_t len) {
                    testlog.trace("version {}: data_read({}, {})", version, pos, len);
                    auto buf = sst->data_read(pos, len, env.make_reader_permit()).get();
                    const uint64_t want = pos < size ? std::min(len, size - pos) : 0;
                    BOOST_REQUIRE_EQUAL(buf.size(), want);
                    BOOST_REQUIRE(std::equal(buf.begin(), buf.end(), expected.begin() + std::min(pos, size)));
                };
                check(0, 1);
                check(0, size);
                check(0, size + 1);
                check(chunk_len - 1, 2);
                check(chunk_len, chunk_len);
                check(chunk_len, chunk_len + 1);
                check(chunk_len - 1, 2 * chunk_len + 2);
                check(size - 1, 1);
                check(size - 1, 10);
                check(size - size % chunk_len, chunk_len);
                check(size, 5);
                check(0, 0);
                check(chunk_len, 0);
                check(size, 0);
                check(chunk_len, std::numeric_limits<uint64_t>::max());
                for (int i = 0; i < 20; ++i) {
                    check(tests::random::get_int<uint64_t>(0, size - 1), tests::random::get_int<uint64_t>(1, 3 * chunk_len));
                }
                continue;
            }

            // An sstable that uses physical positions can only be read from a
            // physical position. Read from positions inside each chunk to
            // end_position(), so that reads can continue into the following
            // chunks.
            const auto offsets = read_all_chunk_offsets(sst);
            BOOST_REQUIRE_EQUAL(offsets.size(), sst->get_compression().chunk_count());
            auto check_physical = [&] (size_t chunk, uint64_t offset_in_chunk, uint64_t len) {
                testlog.trace("version {}: physical data_read(chunk {}, offset {}, len {})", version, chunk, offset_in_chunk, len);
                const uint64_t pos = chunk * chunk_len + offset_in_chunk;
                disk_read_range range{sstable_position::from_physical(offsets[chunk], 0, offset_in_chunk), sst->end_position()};
                auto buf = sst->data_read(range, len, env.make_reader_permit()).get();
                BOOST_REQUIRE_EQUAL(buf.size(), std::min(len, size - pos));
                BOOST_REQUIRE(std::equal(buf.begin(), buf.end(), expected.begin() + pos));
            };
            for (size_t i = 0; i < offsets.size(); ++i) {
                const uint64_t this_chunk_len = std::min(chunk_len, size - i * chunk_len);
                check_physical(i, 0, 1);
                check_physical(i, 0, chunk_len);
                check_physical(i, 0, size);
                check_physical(i, this_chunk_len / 2, 3 * chunk_len);
                check_physical(i, this_chunk_len - 1, 2);
            }

            // Reads of a range that ends before the end of the data. They must
            // stop at the end of the range, also inside a chunk.
            auto check_physical_bounded = [&] (size_t chunk, uint64_t offset_in_chunk, size_t end_chunk, uint64_t end_offset_in_chunk, uint64_t len) {
                testlog.trace("version {}: physical data_read(chunk {}, offset {}, end chunk {}, end offset {}, len {})",
                        version, chunk, offset_in_chunk, end_chunk, end_offset_in_chunk, len);
                const uint64_t pos = chunk * chunk_len + offset_in_chunk;
                const uint64_t end = end_chunk * chunk_len + end_offset_in_chunk;
                disk_read_range range{sstable_position::from_physical(offsets[chunk], 0, offset_in_chunk),
                        sstable_position::from_physical(offsets[end_chunk], 0, end_offset_in_chunk)};
                auto buf = sst->data_read(range, len, env.make_reader_permit()).get();
                BOOST_REQUIRE_EQUAL(buf.size(), std::min(len, end - pos));
                BOOST_REQUIRE(std::equal(buf.begin(), buf.end(), expected.begin() + pos));
            };
            // Chunks i and i + 1 are full.
            for (size_t i = 0; i + 2 < offsets.size(); ++i) {
                check_physical_bounded(i, 0, i, chunk_len / 2, 2 * chunk_len);
                check_physical_bounded(i, 1, i, 2, chunk_len);
                check_physical_bounded(i, 1, i + 1, 0, 2 * chunk_len);
                check_physical_bounded(i, 1, i + 1, 1, 2 * chunk_len);
                check_physical_bounded(i, chunk_len / 2, i + 1, chunk_len / 2, 10);
            }
        }
    });
}

// Checks that for_each_compression_offset() and read_sampled_offsets() return
// the offsets that CompressionInfo.db stores, for every format. For an sstable
// that uses physical positions, these are a sample of the chunk offsets: checks
// that each is the start of a chunk that isn't near the end of the data (see
// sampled_chunk_min_data), and that each sampled chunk holds the expected data.
SEASTAR_TEST_CASE(test_for_each_compression_offset) {
    return test_env::do_with_async([] (test_env& env) {
        // With 1 KiB chunks, a `mu` sstable has about 30 sampled offsets.
        auto s = make_schema_with_chunk_length(1);
        for (const auto version : writable_sstable_versions) {
            auto sst = make_sstable_containing(env.make_sstable(s, version), {make_partition_with_random_rows(s, 2000)}).get();
            BOOST_REQUIRE(sst->has_component(component_type::CompressionInfo));

            const auto& c = sst->get_compression();
            const uint64_t size = sst->data_size();
            const uint64_t chunk_len = c.uncompressed_chunk_length();
            BOOST_REQUIRE_EQUAL(chunk_len, 1024);
            BOOST_REQUIRE_EQUAL(c.chunk_count(), (size + chunk_len - 1) / chunk_len);

            const auto offsets = get_stored_compression_offsets(sst);
            BOOST_REQUIRE(std::ranges::adjacent_find(offsets, std::ranges::greater_equal()) == offsets.end());

            if (!sst->uses_physical_positions()) {
                BOOST_REQUIRE_EQUAL(offsets.size(), c.chunk_count());
                BOOST_REQUIRE_EQUAL(offsets.front(), 0);
                BOOST_REQUIRE_LT(offsets.back(), c.compressed_file_length());
                std::vector<uint64_t> in_memory;
                for (uint64_t offset : c.offsets) {
                    in_memory.push_back(offset);
                }
                BOOST_REQUIRE(offsets == in_memory);
                continue;
            }
            BOOST_REQUIRE_EQUAL(c.offsets.size(), 0);
            BOOST_REQUIRE_EQUAL(offsets.size(), c.sample_size());
            BOOST_REQUIRE_GT(offsets.size(), 0);

            // read_sampled_offsets() returns the same offsets, also for
            // repeated and unsorted indices.
            {
                const std::vector<uint64_t> indices = {0, offsets.size() / 2, offsets.size() / 2, offsets.size() - 1, 0};
                std::vector<uint64_t> wanted;
                for (const uint64_t i : indices) {
                    wanted.push_back(offsets[i]);
                }
                BOOST_REQUIRE(sst->read_sampled_offsets(indices).get() == wanted);
                BOOST_REQUIRE(sst->read_sampled_offsets({}).get().empty());
            }

            const auto all_offsets = read_all_chunk_offsets(sst);
            BOOST_REQUIRE_EQUAL(all_offsets.size(), c.chunk_count());
            const auto expected = read_data_component(env, sst);
            for (const uint64_t offset : offsets) {
                auto it = std::ranges::lower_bound(all_offsets, offset);
                BOOST_REQUIRE(it != all_offsets.end() && *it == offset);
                const size_t i = it - all_offsets.begin();
                BOOST_REQUIRE_LE(i * chunk_len + std::max<uint64_t>(sampled_chunk_min_data, chunk_len), size);
                BOOST_REQUIRE_LT(i + 1, all_offsets.size());
                disk_read_range range{
                    sstable_position::from_physical(offset, all_offsets[i + 1] - offset, 0),
                    sstable_position::from_physical(all_offsets[i + 1], 0, 0),
                };
                auto stream = sst->data_stream(range, env.make_reader_permit(), nullptr, nullptr).get();
                auto close_stream = defer([&] noexcept { stream->close().get(); });
                uint64_t filled = 0;
                stream->consume(std::nullopt, [&] (temporary_buffer<char> data) -> consumption_result<char> {
                    BOOST_REQUIRE_LE(filled + data.size(), chunk_len);
                    BOOST_REQUIRE(std::equal(data.begin(), data.end(), expected.begin() + i * chunk_len + filled));
                    filled += data.size();
                    return seastar::continue_consuming{};
                }).get();
                // The sampled chunk isn't the last one, so it is full.
                BOOST_REQUIRE_EQUAL(filled, chunk_len);
            }
        }
    });
}

// Checks the statistics of the sample of chunk offsets that the writer of a
// `mu` sstable keeps: it keeps about one chunk in sampling_denominator(), but
// none near the end of the data.
SEASTAR_TEST_CASE(test_compression_offset_sample_size) {
    return test_env::do_with_async([] (test_env& env) {
        auto s = make_schema_with_chunk_length(1);
        auto sst = make_sstable_containing(env.make_sstable(s, sstable_version_types::mu), {make_partition_with_random_rows(s, 6400)}).get();
        BOOST_REQUIRE(sst->uses_physical_positions());
        const auto& c = sst->get_compression();
        BOOST_REQUIRE_EQUAL(c.sampling_denominator(), 64);

        const auto offsets = get_stored_compression_offsets(sst);
        BOOST_REQUIRE(std::ranges::adjacent_find(offsets, std::ranges::greater_equal()) == offsets.end());
        const auto all_offsets = read_all_chunk_offsets(sst);
        // The chunks [0, n_eligible) start at least min_data bytes before the
        // end of the data.
        const uint64_t size = sst->data_size();
        const uint64_t chunk_len = c.uncompressed_chunk_length();
        const uint64_t min_data = std::max<uint64_t>(sampled_chunk_min_data, chunk_len);
        BOOST_REQUIRE_GE(size, min_data);
        const uint64_t n_eligible = (size - min_data) / chunk_len + 1;
        BOOST_REQUIRE_LT(n_eligible, all_offsets.size());
        for (const uint64_t offset : offsets) {
            auto it = std::ranges::lower_bound(all_offsets, offset);
            BOOST_REQUIRE(it != all_offsets.end() && *it == offset);
            BOOST_REQUIRE_LT(uint64_t(it - all_offsets.begin()), n_eligible);
        }

        // Each eligible chunk is in the sample with probability p, so the
        // sample size has a binomial distribution. Allow 5 standard deviations.
        const double p = 1.0 / c.sampling_denominator();
        const double n = n_eligible;
        const double mean = n * p;
        const double margin = 5 * std::sqrt(n * p * (1 - p));
        testlog.info("{} chunks, {} sampled offsets, expected {} +- {}", all_offsets.size(), offsets.size(), mean, margin);
        BOOST_REQUIRE_GT(mean, 50);
        BOOST_REQUIRE_GE(double(offsets.size()), mean - margin);
        BOOST_REQUIRE_LE(double(offsets.size()), mean + margin);
    });
}

// Checks that the sampled chunk offsets of a `mu` sstable can't be read after
// the sstable is unlinked, and that the error is ENOENT.
SEASTAR_TEST_CASE(test_sampled_offsets_of_unlinked_sstable) {
    return test_env::do_with_async([] (test_env& env) {
        auto s = make_schema_with_chunk_length(1);
        auto sst = make_sstable_containing(env.make_sstable(s, sstable_version_types::mu), {make_partition_with_random_rows(s, 2000)}).get();
        BOOST_REQUIRE_GT(sst->get_compression().sample_size(), 0);
        sst->unlink().get();
        auto is_gone = [] (const std::system_error& e) {
            return e.code() == std::errc::no_such_file_or_directory;
        };
        BOOST_REQUIRE_EXCEPTION(sst->read_sampled_offsets({0}).get(), std::system_error, is_gone);
        BOOST_REQUIRE_EXCEPTION(sst->for_each_compression_offset([] (uint64_t) {}).get(), std::system_error, is_gone);
    });
}

// Checks that a `mu` sstable whose sampled chunk offsets are invalid fails to load.
SEASTAR_TEST_CASE(test_invalid_compression_offset_sample) {
    return test_env::do_with_async([] (test_env& env) {
        auto s = make_schema_with_chunk_length(1);
        auto make_sstable = [&] {
            auto sst = make_sstable_containing(env.make_sstable(s, sstable_version_types::mu), {make_partition_with_random_rows(s, 2000)}).get();
            BOOST_REQUIRE_GE(sst->get_compression().sample_size(), 2);
            return sst;
        };
        auto message_contains = [] (std::string_view text) {
            return [text] (const malformed_sstable_exception& e) {
                return std::string_view(e.what()).find(text) != std::string_view::npos;
            };
        };

        // The first two sampled offsets are swapped.
        {
            auto sst = make_sstable();
            const auto& c = sst->get_compression();
            const auto path = test(sst).filename(component_type::CompressionInfo).native();
            auto contents = util::read_entire_file_contiguous(path).get();
            char* first = contents.data() + c.offsets_start_pos();
            std::swap_ranges(first, first + sizeof(uint64_t), first + sizeof(uint64_t));
            auto f = open_file_dma(path, open_flags::wo | open_flags::truncate).get();
            auto out = make_file_output_stream(std::move(f)).get();
            out.write(contents.data(), contents.size()).get();
            out.close().get();
            BOOST_REQUIRE_EXCEPTION(env.reusable_sst(sst).get(), malformed_sstable_exception, message_contains("doesn't follow"));
        }
    });
}

// The keys of the trie-based indexes encode the NaNs, and the varints with redundant
// sign bytes, in the canonical way only in the `mu` format. The indexes of the `ms` and
// `mt` formats keep the old encoding (see canonical_nans_and_varints), which they were
// always written with, and an index is only searched correctly with keys which are
// encoded like its own.
//
// The partitions of this test are ones which the old encoding happens to order like
// the comparator does, so they can be written in all three formats. Each time, every
// row has to be found through the index by its key as it was written.
//
// A key in another representation of the same value - the varint without its redundant
// sign bytes, the usual NaN - shows which encoding an index has. Only the canonical
// encoding encodes it like the stored key, so it finds its row in `mu`. In `ms` and
// `mt` it is ordered before all the keys of the index, or after all of them, so it
// doesn't.
SEASTAR_TEST_CASE(test_index_keys_with_nans_and_varints_in_each_format) {
    return test_env::do_with_async([] (test_env& env) {
        // An index block for every row, so the rows are only all found if the index is searched correctly.
        env.manager().set_promoted_index_block_size(1);

        struct row_key {
            clustering_key stored;
            // Another representation of the same value.
            clustering_key other;
        };
        struct table {
            schema_ptr s;
            std::vector<row_key> keys;
        };
        std::vector<table> tables;
        const int n_rows = 20;
        for (const bool reverse : {false, true}) {
            // Varints in 8 bytes, which is how a bigint is serialized. One byte is enough for these numbers.
            for (const int sign : {1, -1}) {
                auto s = schema_builder(this_smp_shard_count(), "ks", "cf")
                    .with_column("pk", int32_type, column_kind::partition_key)
                    .with_column("ck", reverse ? reversed(varint_type) : varint_type, column_kind::clustering_key)
                    .with_column("v", int32_type)
                    .build();
                std::vector<row_key> keys;
                for (int i = 1; i <= n_rows; ++i) {
                    keys.emplace_back(
                            clustering_key::from_single_value(*s, long_type->decompose(int64_t(sign * i))),
                            clustering_key::from_single_value(*s, byte_type->decompose(int8_t(sign * i))));
                }
                tables.emplace_back(std::move(s), std::move(keys));
            }
            // The same NaN, with its sign bit set, in the first clustering column of all the rows.
            // The usual NaN doesn't have that bit.
            auto s = schema_builder(this_smp_shard_count(), "ks", "cf")
                .with_column("pk", int32_type, column_kind::partition_key)
                .with_column("ck1", reverse ? reversed(float_type) : float_type, column_kind::clustering_key)
                .with_column("ck2", int32_type, column_kind::clustering_key)
                .with_column("v", int32_type)
                .build();
            std::vector<row_key> keys;
            for (int i = 1; i <= n_rows; ++i) {
                keys.emplace_back(
                        clustering_key::from_exploded(*s, {from_hex("ffc00000"), int32_type->decompose(i)}),
                        clustering_key::from_exploded(*s, {from_hex("7fc00000"), int32_type->decompose(i)}));
            }
            tables.emplace_back(std::move(s), std::move(keys));
        }

        for (const auto version : {sstable_version_types::ms, sstable_version_types::mt, sstable_version_types::mu}) {
            const bool canonical = version == sstable_version_types::mu;
            for (auto& [s, keys] : tables) {
                std::ranges::sort(keys, clustering_key::less_compare(*s), &row_key::stored);
                const auto dk = dht::decorate_key(*s, partition_key::from_single_value(*s, int32_type->decompose(0)));
                mutation m(s, dk);
                for (const auto& k : keys) {
                    m.set_clustered_cell(k.stored, "v", data_value(0), api::new_timestamp());
                }
                utils::chunked_vector<mutation> muts;
                muts.push_back(std::move(m));
                auto sst = make_sstable_containing(env.make_sstable(s, version), std::move(muts)).get();
                // Open it like a node which didn't write it does.
                sst = env.reusable_sst(sst).get();

                const auto pr = dht::partition_range::make_singular(dk);
                // Each row, by its key.
                for (const auto& k : keys) {
                    const auto slice = partition_slice_builder(*s)
                        .with_range(query::clustering_range::make_singular(k.stored))
                        .build();
                    assert_that(sst->make_reader(s, env.make_reader_permit(), pr, slice))
                        .produces_partition_start(dk)
                        .produces_row_with_key(k.stored)
                        .produces_partition_end()
                        .produces_end_of_stream();
                }
                // A slice in the middle of the partition.
                const int first = 5, end = 14;
                const auto slice = partition_slice_builder(*s)
                    .with_range(query::clustering_range::make({keys[first].stored, true}, {keys[end].stored, false}))
                    .build();
                auto reader = assert_that(sst->make_reader(s, env.make_reader_permit(), pr, slice));
                reader.produces_partition_start(dk);
                for (int i = first; i < end; ++i) {
                    reader.produces_row_with_key(keys[i].stored);
                }
                reader.produces_partition_end().produces_end_of_stream();
                // The same slice, read in reverse.
                const auto reversed_s = s->make_reversed();
                const auto reversed_slice = partition_slice_builder(*reversed_s)
                    .with_range(query::clustering_range::make({keys[end].stored, false}, {keys[first].stored, true}))
                    .with_option<query::partition_slice::option::reversed>()
                    .build();
                auto reversed_reader = assert_that(sst->make_reader(reversed_s, env.make_reader_permit(), pr, reversed_slice));
                reversed_reader.produces_partition_start(dk);
                for (int i = end - 1; i >= first; --i) {
                    reversed_reader.produces_row_with_key(keys[i].stored);
                }
                reversed_reader.produces_partition_end().produces_end_of_stream();

                // A row in the middle of the partition, by the other representation of its key.
                // Where the key is ordered outside the keys of the index, the read ends after the
                // first block, as the reader takes its end from the index too, or it starts at the
                // end of the partition.
                const auto& middle = keys[n_rows / 2];
                const auto other_slice = partition_slice_builder(*s)
                    .with_range(query::clustering_range::make_singular(middle.other))
                    .build();
                auto other_reader = assert_that(sst->make_reader(s, env.make_reader_permit(), pr, other_slice));
                other_reader.produces_partition_start(dk);
                if (canonical) {
                    other_reader.produces_row_with_key(middle.stored);
                }
                other_reader.produces_partition_end().produces_end_of_stream();
            }
        }
    });
}

namespace {

using seastar::testing::exception_predicate::message_contains;

constexpr int32_t reversed_read_ck_base = 0x7a7b7c00;

// One partition with three rows in an uncompressed sstable, and where each row
// starts in Data.db and has its previous-row size.
struct reversed_read_corruption_fixture {
    schema_ptr s;
    partition_key pk;
    shared_sstable sst;
    sstring data;
    std::vector<uint64_t> row_starts;
    std::vector<uint64_t> prev_size_pos;
};

reversed_read_corruption_fixture make_reversed_read_corruption_fixture(test_env& env,
        sstable_version_types version = sstables::get_highest_sstable_version()) {
    auto s = schema_builder(this_smp_shard_count(), "ks", "cf")
            .with_column("pk", int32_type, column_kind::partition_key)
            .with_column("ck", int32_type, column_kind::clustering_key)
            .with_column("v", int32_type)
            .set_compressor_params(compression_parameters::no_compression())
            .build();
    auto pk = partition_key::from_single_value(*s, int32_type->decompose(1));
    mutation m(s, pk);
    for (int32_t i = 0; i < 3; ++i) {
        m.set_clustered_cell(clustering_key::from_single_value(*s, int32_type->decompose(reversed_read_ck_base + i)), to_bytes("v"), data_value(i), 1);
    }
    auto sst = make_sstable_containing(env.make_sstable(s, version), {std::move(m)}).get();
    BOOST_REQUIRE(!sst->has_component(component_type::CompressionInfo));
    auto data = util::read_entire_file_contiguous(test(sst).filename(component_type::Data).native()).get();

    // The mx layout of these rows: a flags byte, a one-byte clustering block
    // header, the 4-byte key, then the row_body_size and prev_unfiltered_size
    // vints, one byte each for rows this small. The previous-row sizes are
    // checked against the row starts below, so a layout change fails here.
    constexpr uint64_t key_offset = 2;
    std::vector<uint64_t> row_starts;
    std::vector<uint64_t> prev_size_pos;
    std::string_view view(data);
    for (int32_t i = 0; i < 3; ++i) {
        auto ck = int32_type->decompose(reversed_read_ck_base + i);
        auto pos = view.find(std::string_view(reinterpret_cast<const char*>(ck.data()), ck.size()));
        BOOST_REQUIRE(pos != std::string_view::npos && pos >= key_offset);
        row_starts.push_back(pos - key_offset);
        prev_size_pos.push_back(pos + ck.size() + 1);
        BOOST_REQUIRE_LT(prev_size_pos.back(), view.size());
        // The partition starts at offset 0, so row 0's previous unfiltered (the partition header) starts there.
        const uint64_t prev_start = i ? row_starts[i - 1] : 0;
        BOOST_REQUIRE_EQUAL(uint8_t(view[prev_size_pos.back()]), row_starts.back() - prev_start);
    }
    BOOST_REQUIRE_LT(row_starts.back() - row_starts.front(), 0x7f);
    return {std::move(s), std::move(pk), std::move(sst), std::move(data), std::move(row_starts), std::move(prev_size_pos)};
}

void write_data(const shared_sstable& sst, std::string_view contents) {
    auto f = open_file_dma(test(sst).filename(component_type::Data).native(), open_flags::wo | open_flags::truncate).get();
    auto out = make_file_output_stream(std::move(f)).get();
    out.write(contents.data(), contents.size()).get();
    out.close().get();
}

// Reads the partition reversed, with a range ending at reversed_read_ck_base + last_ck if given.
mutation_opt read_reversed(const reversed_read_corruption_fixture& fx, test_env& env, std::optional<int32_t> last_ck = {}) {
    auto slice = fx.s->full_slice();
    if (last_ck) {
        auto ck = clustering_key::from_single_value(*fx.s, int32_type->decompose(reversed_read_ck_base + *last_ck));
        slice = partition_slice_builder(*fx.s).with_range(query::clustering_range::make_ending_with({ck})).build();
    }
    slice = query::reverse_slice(*fx.s, std::move(slice));
    auto pr = dht::partition_range::make_singular(dht::decorate_key(*fx.s, fx.pk));
    auto rd = fx.sst->make_reader(fx.s->make_reversed(), env.make_reader_permit(), pr, slice);
    auto close_rd = deferred_close(rd);
    return read_mutation_from_mutation_reader(rd).get();
}

} // anonymous namespace

// A Data.db that ends before the end of partition flag must fail a reversed
// read, not make it loop forever looking for the last row (SCYLLADB-6533).
SEASTAR_TEST_CASE(test_reversed_read_truncated_data) {
    return test_env::do_with_async([] (test_env& env) {
        auto fx = make_reversed_read_corruption_fixture(env);
        // A single partition Data.db ends with the end of partition flag.
        write_data(fx.sst, std::string_view(fx.data).substr(0, fx.data.size() - 1));
        BOOST_REQUIRE_EXCEPTION(read_reversed(fx, env), malformed_sstable_exception, message_contains("no end of partition"));
    });
}

// A previous-row size that reaches before the first row must fail a reversed
// read, not parse bytes of the partition header as a row (SCYLLADB-6534).
// Reading the first row itself starts exactly at the first row.
SEASTAR_TEST_CASE(test_reversed_read_prev_row_size_before_first_row) {
    return test_env::do_with_async([] (test_env& env) {
        auto fx = make_reversed_read_corruption_fixture(env);
        BOOST_REQUIRE(read_reversed(fx, env));
        auto data = fx.data;
        ++data[fx.prev_size_pos[1]];
        write_data(fx.sst, data);
        BOOST_REQUIRE_EXCEPTION(read_reversed(fx, env), malformed_sstable_exception, message_contains("previous row start"));
    });
}

// Same, when the range ends before the last row, so the read starts from the
// first row after the range, found through the promoted index.
SEASTAR_TEST_CASE(test_reversed_read_prev_row_size_before_first_row_at_range_end) {
    return test_env::do_with_async([] (test_env& env) {
        env.manager().set_promoted_index_block_size(1);
        auto fx = make_reversed_read_corruption_fixture(env);
        BOOST_REQUIRE(read_reversed(fx, env, 0));
        auto data = fx.data;
        ++data[fx.prev_size_pos[1]];
        write_data(fx.sst, data);
        BOOST_REQUIRE_EXCEPTION(read_reversed(fx, env, 0), malformed_sstable_exception, message_contains("previous row start"));
    });
}

// Same, when the range ends before the first row. Only the bsearch promoted
// index of `me` gives the first row's start as the reverse upper bound.
SEASTAR_TEST_CASE(test_reversed_read_range_before_first_row) {
    return test_env::do_with_async([] (test_env& env) {
        env.manager().set_promoted_index_block_size(1);
        auto fx = make_reversed_read_corruption_fixture(env, sstable_version_types::me);
        read_reversed(fx, env, -1);
        auto data = fx.data;
        ++data[fx.prev_size_pos[0]];
        write_data(fx.sst, data);
        BOOST_REQUIRE_EXCEPTION(read_reversed(fx, env, -1), malformed_sstable_exception, message_contains("doesn't lead to the partition start"));
    });
}
