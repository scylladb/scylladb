/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

// Tests of paging and reconciliation. They read from simulated replicas
// through the production read path, and compare the pages with the complete
// answer of the read model. See test/lib/paged_read.hh.

#undef SEASTAR_TESTING_MAIN

#include <bit>
#include <cstdlib>
#include <map>

#include <boost/test/unit_test.hpp>
#include <fmt/ranges.h>
#include <seastar/testing/thread_test_case.hh>

#include "build_mode.hh"
#include "db/config.hh"
#include "db/extensions.hh"
#include "service/read_page_resolution.hh"
#include "test/lib/cql_test_env.hh"
#include "test/lib/log.hh"
#include "test/lib/paged_read.hh"
#include "test/lib/random_utils.hh"
#include "tombstone_gc_extension.hh"

using namespace tests::read_model;
using namespace tests::paged_read;

BOOST_AUTO_TEST_SUITE(paged_read_test)

namespace {

const std::string_view keyspace = "paged_read";

// Registers the tombstone_gc extension, so that a table can disable
// tombstone GC.
cql_test_config config_with_tombstone_gc_extension() {
    auto ext = std::make_shared<db::extensions>();
    ext->add_schema_extension<tombstone_gc_extension>(tombstone_gc_extension::NAME);
    return cql_test_config(seastar::make_shared<db::config>(ext));
}

// Creates a keyspace, and runs `f` with the environment.
void with_keyspace(std::function<void(cql_test_env&)> f) {
    do_with_cql_env_thread([f = std::move(f)] (cql_test_env& env) {
        env.execute_cql(fmt::format("CREATE KEYSPACE {} WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}}"
                " AND tablets = {{'enabled': 'false'}}", keyspace)).get();
        f(env);
    }, config_with_tombstone_gc_extension()).get();
}

// Creates a keyspace and a table of the read model, and runs `f` with a
// harness of the table.
void with_harness(std::function<void(harness&)> f) {
    with_keyspace([f = std::move(f)] (cql_test_env& env) {
        harness h(env, keyspace, "cf");
        f(h);
    });
}

// Runs `c`, and reports a test error for the properties which the run
// violates. Returns the outcome of the run.
outcome run_and_check(harness& hs, const read_case& c) {
    const auto expected = evaluate(*hs.schema(), complete_history(c.history), c.query);
    testlog.debug("Running {}", describe(c));
    auto o = hs.run(c);
    const auto violations = check(o, expected);
    if (!violations.empty()) {
        BOOST_ERROR(report(c, o, expected, violations));
    }
    return o;
}

// The number of lines of the traces of `o` which contain `text`.
size_t count_trace_lines(const outcome& o, std::string_view text) {
    size_t count = 0;
    for (const auto& p : o.pages) {
        count += std::ranges::count_if(p.trace, [&] (const std::string& line) { return line.find(text) != std::string::npos; });
    }
    return count;
}

// Partition 1 has a static cell and rows 1 to 4, and row 3 is deleted.
// Partition 2 has only a static cell. Partition 3 has rows 1 to 3, and a
// range deletion of [2, 3) covers row 2. Partition 4 has only a deleted row.
history mixed_partitions() {
    return {
        static_cell_write{1, 5, 1},
        regular_cell_write{1, 1, regular_column::v1, 11, 2},
        regular_cell_write{1, 2, regular_column::v1, 12, 3},
        regular_cell_write{1, 3, regular_column::v1, 13, 4},
        regular_cell_write{1, 4, regular_column::v2, 14, 5},
        row_deletion{1, 3, 6},

        static_cell_write{2, 6, 7},

        row_marker_write{3, 1, 8},
        regular_cell_write{3, 2, regular_column::v1, 32, 9},
        regular_cell_write{3, 3, regular_column::v2, 33, 10},
        range_deletion{3, bound{2, true}, bound{3, false}, 11},

        regular_cell_write{4, 1, regular_column::v1, 41, 12},
        row_deletion{4, 1, 13},
    };
}

std::vector<select_query> paging_queries() {
    return {
        select_query{},
        select_query{.select_s = false},
        select_query{.partitions = std::vector<int32_t>{1, 3}},
        select_query{.partitions = std::vector<int32_t>{1}, .reversed = true},
        select_query{.ck_start = bound{2, true}},
        select_query{.distinct = true, .select_v1 = false, .select_v2 = false},
        select_query{.filter = {{column::v1, comparison::gt, 11}}},
        select_query{.per_partition_limit = 1},
        select_query{.limit = 3},
        // A list of clustering keys gives a read several clustering ranges.
        select_query{.clustering_keys = std::vector<int32_t>{4, 1, 2}},
        select_query{.partitions = std::vector<int32_t>{1}, .clustering_keys = std::vector<int32_t>{2, 4, 1}, .reversed = true},
        // A token range which starts right after partition 2.
        select_query{.token_start = token_bound{token_of(*make_schema(), 2), false}},
    };
}

// Runs every paging query with every page size in `page_sizes`.
void run_paging_queries(harness& hs, const placed_history& h, read_options opts, std::initializer_list<int32_t> page_sizes) {
    for (const auto& q : paging_queries()) {
        for (auto page_size : page_sizes) {
            opts.page_size = page_size;
            run_and_check(hs, read_case{h, q, opts});
        }
    }
}

} // anonymous namespace

// A single replica has nothing to reconcile.
SEASTAR_THREAD_TEST_CASE(test_single_replica) {
    with_harness([] (harness& hs) {
        run_paging_queries(hs, on_replicas(mixed_partitions(), 0b1), read_options{.replica_count = 1}, {0, 1, 2, 3, 100});
    });
}

// Identical replicas have matching digests.
SEASTAR_THREAD_TEST_CASE(test_identical_replicas) {
    with_harness([] (harness& hs) {
        run_paging_queries(hs, on_replicas(mixed_partitions(), 0b11), read_options{}, {0, 1, 2, 3, 100});
    });
}

// Identical replicas give the complete answer with any schedule of the
// coordinator. The test also requires that the schedules split some scans,
// and that some rounds merge their contiguous ranges and some do not.
SEASTAR_THREAD_TEST_CASE(test_identical_replicas_with_schedules) {
    with_harness([] (harness& hs) {
        size_t merged = 0;
        size_t apart = 0;
        for (uint32_t seed = 1; seed <= 10; ++seed) {
            for (const auto& q : paging_queries()) {
                for (auto page_size : {1, 3, 100}) {
                    const read_options opts{.replica_count = 3, .extra_replicas = 1, .page_size = page_size, .schedule_seed = seed};
                    const auto o = run_and_check(hs, read_case{on_replicas(mixed_partitions(), 0b111), q, opts});
                    // The trace of a split scan says whether it merges ranges.
                    merged += count_trace_lines(o, "merging contiguous ranges");
                    apart += count_trace_lines(o, "without merging ranges");
                }
            }
        }
        BOOST_REQUIRE_GT(merged, 0);
        BOOST_REQUIRE_GT(apart, 0);
    });
}

// Without native_reverse_queries, the replicas other than the coordinator's
// own receive reversed reads in the legacy reversed format.
SEASTAR_THREAD_TEST_CASE(test_identical_replicas_with_legacy_reversed_format) {
    with_harness([] (harness& hs) {
        size_t legacy_reads = 0;
        for (uint32_t seed = 1; seed <= 5; ++seed) {
            for (auto page_size : {1, 3, 100}) {
                const read_options opts{.page_size = page_size, .native_reverse_queries = false, .read_frontiers = false, .schedule_seed = seed};
                const auto q = select_query{.partitions = std::vector<int32_t>{1}, .reversed = true};
                const auto o = run_and_check(hs, read_case{on_replicas(mixed_partitions(), 0b11), q, opts});
                legacy_reads += count_trace_lines(o, "legacy reversed format");
            }
        }
        BOOST_REQUIRE_GT(legacy_reads, 0);
    });
}

namespace {

// mixed_partitions(), with the writes spread over the three pairs of three
// replicas. The replicas differ, and any two of them hold every write.
placed_history mixed_partitions_on_pairs() {
    placed_history h;
    for (const auto& op : mixed_partitions()) {
        h.push_back({op, replica_set(0b111 & ~(1u << (h.size() % 3)))});
    }
    return h;
}

} // anonymous namespace

// Some reads fail their page, and the client retries it with the same paging
// state. The replicas which read before the failure keep their queriers,
// which are then ahead of the retry. The test also requires that requests
// fail before the consistency level and in reconciliation rounds.
SEASTAR_THREAD_TEST_CASE(test_client_retries) {
    with_harness([] (harness& hs) {
        size_t retried = 0;
        size_t before_cl = 0;
        size_t in_reconciliation = 0;
        for (uint32_t seed = 1; seed <= 10; ++seed) {
            for (const auto& h : {on_replicas(mixed_partitions(), 0b111), mixed_partitions_on_pairs()}) {
                for (const auto& q : paging_queries()) {
                    for (auto page_size : {1, 3, 100}) {
                        const read_options opts{.replica_count = 3, .extra_replicas = 1, .page_size = page_size, .querier_cache = true,
                                .schedule_seed = seed, .client_retries = true, .rotating_replicas = true};
                        const auto o = run_and_check(hs, read_case{h, q, opts});
                        retried += o.retried_pages;
                        before_cl += count_trace_lines(o, "before the consistency level is reached, fails");
                        in_reconciliation += count_trace_lines(o, "of the reconciliation fails");
                    }
                }
            }
        }
        BOOST_REQUIRE_GT(before_cl, 0);
        BOOST_REQUIRE_GT(in_reconciliation, 0);
        BOOST_REQUIRE_EQUAL(retried, before_cl + in_reconciliation);
    });
}

// Each read chooses the two replicas which count toward the consistency
// level, and may leave out the third one. Any two replicas hold every write.
// The test also requires that some reads choose other replicas than the first
// two, and that some reads leave a replica out.
SEASTAR_THREAD_TEST_CASE(test_rotating_replicas_and_partial_contact) {
    with_harness([] (harness& hs) {
        size_t reads = 0;
        size_t first_two = 0;
        size_t all_contacted = 0;
        for (uint32_t seed = 1; seed <= 10; ++seed) {
            for (const auto& q : paging_queries()) {
                for (auto page_size : {1, 3, 100}) {
                    const read_options opts{.replica_count = 3, .extra_replicas = 1, .page_size = page_size, .querier_cache = true,
                            .schedule_seed = seed, .rotating_replicas = true, .partial_contact = true};
                    const auto o = run_and_check(hs, read_case{mixed_partitions_on_pairs(), q, opts});
                    reads += count_trace_lines(o, "count toward the consistency level");
                    first_two += count_trace_lines(o, "replicas 0, 1 count toward the consistency level");
                    all_contacted += count_trace_lines(o, "not contacted: none");
                }
            }
        }
        BOOST_REQUIRE_GT(reads, first_two);
        BOOST_REQUIRE_GT(reads, all_contacted);
    });
}

// Each read of a query has another coordinator, with other vnode boundaries
// and on another replica. The replicas keep their queriers, whose ranges then
// differ from the ranges of the next page.
SEASTAR_THREAD_TEST_CASE(test_changing_coordinator) {
    with_harness([] (harness& hs) {
        size_t changes = 0;
        for (uint32_t seed = 1; seed <= 10; ++seed) {
            for (const auto& h : {on_replicas(mixed_partitions(), 0b111), mixed_partitions_on_pairs()}) {
                for (const auto& q : paging_queries()) {
                    for (auto page_size : {1, 3, 100}) {
                        const read_options opts{.replica_count = 3, .page_size = page_size, .querier_cache = true, .schedule_seed = seed,
                                .changing_coordinator = true};
                        const auto o = run_and_check(hs, read_case{h, q, opts});
                        changes += count_trace_lines(o, "another coordinator serves the read");
                    }
                }
            }
        }
        BOOST_REQUIRE_GT(changes, 0);
    });
}

// The cluster enables its features after the first page. The pages after it
// continue the paging state of a coordinator without read_frontiers, and the
// replicas continue with the queriers of its reads. Identical replicas give
// the complete answer also without read_frontiers.
SEASTAR_THREAD_TEST_CASE(test_identical_replicas_with_upgrade) {
    with_harness([] (harness& hs) {
        size_t upgrades = 0;
        for (bool native_reverse_queries : {false, true}) {
            for (const auto& q : paging_queries()) {
                for (auto page_size : {1, 2, 3}) {
                    const read_options opts{.page_size = page_size, .native_reverse_queries = native_reverse_queries, .read_frontiers = false,
                            .old_coordinator = true, .querier_cache = true, .schedule_seed = 1, .upgrade_at_page = 1};
                    const auto o = run_and_check(hs, read_case{on_replicas(mixed_partitions(), 0b11), q, opts});
                    upgrades += count_trace_lines(o, "the cluster enables every feature");
                }
            }
        }
        BOOST_REQUIRE_GT(upgrades, 0);
    });
}

// The replica continues each page with the querier which it cached on the
// previous page. Without a schedule, no replica evicts queriers.
SEASTAR_THREAD_TEST_CASE(test_single_replica_with_querier_cache) {
    with_harness([] (harness& hs) {
        run_paging_queries(hs, on_replicas(mixed_partitions(), 0b1), read_options{.replica_count = 1, .querier_cache = true}, {1, 2, 3, 100});
    });
}

SEASTAR_THREAD_TEST_CASE(test_identical_replicas_with_querier_cache) {
    with_harness([] (harness& hs) {
        run_paging_queries(hs, on_replicas(mixed_partitions(), 0b11), read_options{.querier_cache = true}, {1, 2, 3, 100});
    });
}

namespace {

// mixed_partitions() on two replicas. Replica 1 also holds a newer value of a
// cell of every live row, and of every live static row. So the replicas hold
// the same rows and tombstones, and their digests differ on most pages, which
// are then reconciled.
placed_history mixed_partitions_with_newer_values() {
    auto h = on_replicas(mixed_partitions(), 0b11);
    for (const auto& op : history{
            static_cell_write{1, 50, 20},
            regular_cell_write{1, 1, regular_column::v1, 110, 21},
            regular_cell_write{1, 2, regular_column::v1, 120, 22},
            regular_cell_write{1, 4, regular_column::v2, 140, 23},
            static_cell_write{2, 60, 24},
            regular_cell_write{3, 1, regular_column::v2, 310, 25},
            regular_cell_write{3, 3, regular_column::v2, 330, 26},
        }) {
        h.push_back({op, 0b10});
    }
    return h;
}

} // anonymous namespace

// Without a schedule, no replica evicts queriers. A replica which stopped its
// read where the page stopped must then reuse its querier on the next page.
// Replicas which hold the same rows and tombstones stop where the page stops.
// The test requires that every lookup of a cached querier finds one, on one
// replica, on two identical replicas, and on two replicas whose pages are
// reconciled, which also look up mutation queriers. It leaves out queries
// whose queriers are not reused by design:
// - a reversed query: querier_cache::insert_querier() does not save a
//   reversed querier, see #3159;
// - a query of several listed partitions: every page reads all the listed
//   partitions which remain, like storage_proxy::query_singular(). The
//   querier which a page saves in a later partition stops inside it, and the
//   next page reads that partition from its start.
// Then it requires the misses of cases which drop their queriers by design,
// because the next page's slice differs from the querier's slice.
SEASTAR_THREAD_TEST_CASE(test_cached_queriers_are_reused) {
    with_harness([] (harness& hs) {
        size_t lookups = 0;
        size_t reconciliations = 0;
        for (const auto& [h, replica_count] : {
                std::pair(on_replicas(mixed_partitions(), 0b1), size_t(1)),
                std::pair(on_replicas(mixed_partitions(), 0b11), size_t(2)),
                std::pair(mixed_partitions_with_newer_values(), size_t(2))}) {
            for (const auto& q : paging_queries()) {
                if (q.reversed || (q.partitions && q.partitions->size() > 1)) {
                    continue;
                }
                for (auto page_size : {1, 2, 3}) {
                    const read_case c{h, q, read_options{.replica_count = replica_count, .page_size = page_size, .querier_cache = true}};
                    const auto o = run_and_check(hs, c);
                    BOOST_TEST_INFO(describe(c));
                    BOOST_CHECK_EQUAL(o.reused_queriers, o.querier_lookups);
                    lookups += o.querier_lookups;
                    reconciliations += count_trace_lines(o, "reconciling");
                }
            }
        }
        BOOST_REQUIRE_GT(lookups, 0);
        BOOST_REQUIRE_GT(reconciliations, 0);

        const std::vector<std::pair<read_case, size_t>> with_misses{
            // Page 0 stops on the tombstone limit after the deleted row 1, so
            // the static-only row of partition 1 is pending. Page 1 asks for
            // static content, so its slice has one more option than the
            // querier's.
            {read_case{
                on_replicas({static_cell_write{1, 5, 1}, row_deletion{1, 1, 2}, row_marker_write{1, 2, 3}}, 0b1),
                select_query{},
                read_options{.replica_count = 1, .tombstone_limit = 1, .querier_cache = true},
            }, 1},
            // A range tombstone covers rows 2 and 4, each of which is a
            // clustering range of the query. Pages 0 and 1 stop at the last
            // row of a clustering range, inside the tombstone. A cached
            // querier reopens the tombstone right after its stop, and a new
            // reader at the start of the next page's first clustering range,
            // which lies elsewhere. So the next page drops the querier.
            {read_case{
                on_replicas({range_deletion{1, bound{1, true}, bound{5, true}, 1}, row_marker_write{1, 2, 2}, row_marker_write{1, 4, 3}}, 0b1),
                select_query{.clustering_keys = std::vector<int32_t>{2, 4}},
                read_options{.replica_count = 1, .page_size = 1, .querier_cache = true},
            }, 2},
        };
        for (const auto& [c, misses] : with_misses) {
            const auto o = run_and_check(hs, c);
            BOOST_TEST_INFO(describe(c));
            BOOST_CHECK_EQUAL(o.querier_lookups - o.reused_queriers, misses);
        }
    });
}

// A page size in bytes of 1 stops a replica's page after its first live row.
SEASTAR_THREAD_TEST_CASE(test_single_replica_with_a_small_page_size_in_bytes) {
    with_harness([] (harness& hs) {
        run_paging_queries(hs, on_replicas(mixed_partitions(), 0b1), read_options{.replica_count = 1, .page_size_in_bytes = 1}, {1, 3, 100});
    });
}

// Cases which catch defects of a page which continues a partition. With each
// defect, its case returns a wrong answer or fails. Each comment describes the
// defect.
SEASTAR_THREAD_TEST_CASE(test_witnesses_of_page_resume) {
    const std::vector<read_case> witnesses{
        // A page which continues a partition drops the partition tombstone, so a
        // deleted row is returned.
        read_case{
            placed_history{
                {partition_deletion{1, 9}, 0b10},
                {regular_cell_write{1, 4, regular_column::v2, 8, 11, lifetime::permanent}, 0b10},
                {regular_cell_write{1, 5, regular_column::v2, 2, 2, lifetime::expiring}, 0b1},
            },
            select_query{.partitions = std::vector<int32_t>{1}, .select_v1 = false, .select_v2 = false},
            read_options{.replica_count = 2, .page_size = 5, .page_size_in_bytes = 1, .querier_cache = true},
        },
        // A page which continues a partition drops the static row, so a row is
        // returned without its static cell.
        read_case{
            placed_history{
                {regular_cell_write{4, 2, regular_column::v2, 9, 16, lifetime::expiring}, 0b10},
                {regular_cell_write{4, 4, regular_column::v2, 1, 22, lifetime::permanent}, 0b1},
                {static_cell_write{4, 5, 2, lifetime::permanent}, 0b10},
            },
            select_query{.partitions = std::vector<int32_t>{4}, .select_v2 = false},
            read_options{.replica_count = 2, .page_size = 1, .querier_cache = true},
        },
        // A page which continues a partition reopens its range tombstone after
        // the static row, so a deleted row is returned.
        read_case{
            placed_history{
                {range_deletion{4, bound{2, true}, bound{2, true}, 18}, 0b1},
                {range_deletion{4, bound{0, true}, std::nullopt, 12}, 0b1},
                {regular_cell_write{4, 3, regular_column::v1, 6, 10, lifetime::expiring}, 0b10},
                {static_cell_write{4, 3, 11, lifetime::permanent}, 0b1},
            },
            select_query{.partitions = std::vector<int32_t>{4}, .select_s = false, .select_v1 = false},
            read_options{.replica_count = 2, .page_size = 2, .page_size_in_bytes = 279, .querier_cache = true},
        },
        // A page which continues a partition decides its static-only row with the
        // querier's slice. It fills the row limit with a row which it does not
        // return, so the query ends, and the next partition's row is lost.
        read_case{
            placed_history{
                {static_cell_write{1, 4, 3, lifetime::permanent}, 0b1},
                {row_deletion{1, 4, 4}, 0b1},
                {row_marker_write{1, 2, 6, lifetime::permanent}, 0b1},
                {row_marker_write{2, 1, 7, lifetime::permanent}, 0b1},
            },
            select_query{.select_s = false},
            read_options{.replica_count = 1, .page_size = 1, .querier_cache = true},
        },
        // A cached querier which finished a partition is reused for a page which
        // continues it, and skips the partition. The page has neither a partition
        // nor a cursor, and a later row is lost.
        read_case{
            placed_history{
                {static_cell_write{3, 2, 10, lifetime::permanent}, 0b1},
                {regular_cell_write{3, 2, regular_column::v1, std::nullopt, 6, lifetime::permanent}, 0b10},
                {range_deletion{2, bound{0, true}, bound{5, true}, 7}, 0b1},
                {static_cell_write{2, 5, 3, lifetime::permanent}, 0b1},
            },
            select_query{.select_v1 = false, .select_v2 = false},
            read_options{.replica_count = 2, .page_size = 1, .querier_cache = true},
        },
        // A cached querier is reused for a page which asks for no clustering row
        // of its partition. It returns a row which another replica deleted, and a
        // later row is lost.
        read_case{
            placed_history{
                {regular_cell_write{1, 2, regular_column::v2, 6, 7, lifetime::permanent}, 0b1},
                {static_cell_write{2, 1, 17, lifetime::permanent}, 0b1},
                {range_deletion{1, std::nullopt, std::nullopt, 20}, 0b10},
                {row_marker_write{1, 4, 11, lifetime::permanent}, 0b1},
            },
            select_query{.select_v1 = false, .select_v2 = false},
            read_options{.replica_count = 2, .page_size = 100, .page_size_in_bytes = 6, .querier_cache = true},
        },
        // A cached querier which stopped before a row, at the end of a range
        // tombstone, is reused for a page which starts after the row, and returns
        // the row again.
        read_case{
            placed_history{
                {row_marker_write{2, 5, 8, lifetime::permanent}, 0b1},
                {regular_cell_write{2, 1, regular_column::v1, 6, 7, lifetime::permanent}, 0b1},
                {range_deletion{2, bound{0, false}, bound{5, false}, 6}, 0b1},
            },
            select_query{.select_v2 = false},
            read_options{.replica_count = 2, .extra_replicas = 1, .page_size = 1, .tombstone_limit = 2, .querier_cache = true, .schedule_seed = 3},
        },
        // A cached querier which reads nothing reports the previous page's
        // position, so the next page returns a row again.
        read_case{
            placed_history{
                {regular_cell_write{2, 1, regular_column::v2, 3, 9, lifetime::expiring}, 0b11},
                {row_marker_write{2, 3, 15, lifetime::expiring}, 0b1},
            },
            select_query{.select_s = false, .select_v1 = false},
            read_options{.replica_count = 2, .extra_replicas = 1, .page_size = 1, .querier_cache = true},
        },
        // The same defect, with another effect. Replica 2's cached querier
        // reads nothing new on page 1, and reports the position where page 0
        // ended. The digests match, and that position is the smallest one, so
        // page 1 ends where page 0 did, and the paging state repeats.
        read_case{
            placed_history{
                {row_deletion{2, 3, 4}, 0b101},
                {row_marker_write{2, 5, 3, lifetime::expired}, 0b1},
                {regular_cell_write{4, 2, regular_column::v1, 4, 12, lifetime::permanent}, 0b1},
                {regular_cell_write{1, 5, regular_column::v1, 4, 11, lifetime::permanent}, 0b1},
            },
            select_query{},
            read_options{.replica_count = 3, .extra_replicas = 2, .page_size = 2, .tombstone_limit = 1, .querier_cache = true, .schedule_seed = 2389981646},
        },
    };
    with_harness([&] (harness& hs) {
        for (const auto& c : witnesses) {
            run_and_check(hs, c);
        }
    });
}

// A case which catches a digest which does not cover what makes a
// static-only row live. Replica 0 holds a live static cell of partition 2.
// Replica 1 holds a later null static cell, which deletes it. A DISTINCT
// query which selects no static column returns the partition from replica 0
// and nothing from replica 1. If the digest of the partition covers only its
// key, both digests cover it, because replica 1 read a tombstone of the
// partition. They match, and the page returns the partition, which has no
// live data.
SEASTAR_THREAD_TEST_CASE(test_witness_of_digest_of_static_only_row) {
    const read_case witness{
        placed_history{
            {static_cell_write{2, 3, 1, lifetime::permanent}, 0b1},
            {static_cell_write{2, std::nullopt, 4, lifetime::permanent}, 0b10},
        },
        select_query{.distinct = true, .select_s = false, .select_v1 = false, .select_v2 = false},
        read_options{.replica_count = 2, .page_size = 3},
    };
    with_harness([&] (harness& hs) {
        run_and_check(hs, witness);
    });
}

// Cases which catch a digest which does not cover what makes a row live. Each
// replica holds a live version of row (1, 1), and a later tombstone of what
// makes the row live on the other replica. So each replica returns the row,
// and the merged row is dead. If the digests cover only the selected cells,
// they match, and the page returns the dead row.
SEASTAR_THREAD_TEST_CASE(test_witnesses_of_digest_of_liveness) {
    const read_options opts{.replica_count = 2};
    const std::vector<read_case> witnesses{
        // The row is live through a different unselected cell on each replica.
        read_case{
            placed_history{
                {regular_cell_write{1, 1, regular_column::v1, 1, 1}, 0b1},
                {regular_cell_write{1, 1, regular_column::v2, std::nullopt, 4}, 0b1},
                {regular_cell_write{1, 1, regular_column::v2, 1, 2}, 0b10},
                {regular_cell_write{1, 1, regular_column::v1, std::nullopt, 3}, 0b10},
            },
            select_query{.select_v1 = false, .select_v2 = false},
            opts,
        },
        // The row is live through its marker on replica 0, and through an
        // unselected cell on replica 1, which holds a later expired marker.
        read_case{
            placed_history{
                {row_marker_write{1, 1, 1}, 0b1},
                {regular_cell_write{1, 1, regular_column::v2, std::nullopt, 4}, 0b1},
                {row_marker_write{1, 1, 2, lifetime::expired}, 0b10},
                {regular_cell_write{1, 1, regular_column::v2, 1, 3}, 0b10},
            },
            select_query{.select_v2 = false},
            opts,
        },
    };
    with_harness([&] (harness& hs) {
        for (const auto& c : witnesses) {
            const auto o = run_and_check(hs, c);
            BOOST_REQUIRE_GT(count_trace_lines(o, "digests differ"), 0);
        }
    });
}

namespace {

// Runs `c` without and with read_frontiers, which chooses the digest
// algorithm: xxHash or xxHash_v2. Requires that the first round of both runs
// decides the page as `reconciles` says, and that the coordinator plans
// repairs iff it reconciles.
void check_digest_decision(harness& hs, read_case c, bool reconciles) {
    for (bool read_frontiers : {false, true}) {
        c.options.read_frontiers = read_frontiers;
        const auto o = run_and_check(hs, c);
        BOOST_TEST_INFO(describe(c));
        BOOST_CHECK_EQUAL(count_trace_lines(o, "digests differ") > 0, reconciles);
        BOOST_TEST_INFO(describe(c));
        BOOST_CHECK_EQUAL(count_trace_lines(o, "digests match") > 0, !reconciles);
        BOOST_TEST_INFO(describe(c));
        BOOST_CHECK_EQUAL(o.repair_mutations > 0, reconciles);
    }
}

} // anonymous namespace

// Cases which catch a digest of xxHash_v2 which covers less than the digest
// of xxHash. Replica 0 holds a tombstone in partition 1, and replica 1 holds
// nothing. Neither replica returns a row. The digest of xxHash covers the
// key of a partition whose tombstones the replica read, so the digests
// differ, and the reconciliation repairs replica 1. If the digest of
// xxHash_v2 omits that key, the digests match, and replica 1 never gets the
// tombstone. A later read which contacts replica 1 and a replica with the
// deleted data then returns that data again, after this read did not.
SEASTAR_THREAD_TEST_CASE(test_witnesses_of_digest_of_tombstones) {
    const read_options opts{.replica_count = 2};
    const std::vector<read_case> witnesses{
        // A deleted row, without the row.
        read_case{placed_history{{row_deletion{1, 1, 1}, 0b1}}, select_query{}, opts},
        // A deleted row, with the row.
        read_case{
            placed_history{
                {regular_cell_write{1, 1, regular_column::v1, 1, 1}, 0b1},
                {row_deletion{1, 1, 2}, 0b1},
            },
            select_query{},
            opts,
        },
        // A range tombstone.
        read_case{placed_history{{range_deletion{1, bound{1, true}, bound{3, true}, 1}, 0b1}}, select_query{}, opts},
        // A partition tombstone.
        read_case{placed_history{{partition_deletion{1, 1}, 0b1}}, select_query{}, opts},
    };
    with_harness([&] (harness& hs) {
        for (const auto& c : witnesses) {
            check_digest_decision(hs, c, true);
        }
    });
}

// Cases which catch a digest of xxHash_v2 which covers more than it needs to
// prove that the returned rows are live. In each case, both replicas return
// the same row, and the selected cells alone prove that it survives the
// merge. The replicas differ only in something which the query does not
// return. The digests of xxHash match. If the digests of xxHash_v2 differ,
// the coordinator reconciles a page whose data reply was already right.
SEASTAR_THREAD_TEST_CASE(test_witnesses_of_digest_of_unneeded_data) {
    const read_options opts{.replica_count = 2};
    const std::vector<read_case> witnesses{
        // The row has no marker. Both replicas hold its selected cell v1.
        // Only replica 0 holds the unselected cell v2.
        read_case{
            placed_history{
                {regular_cell_write{1, 1, regular_column::v1, 1, 1}, 0b11},
                {regular_cell_write{1, 1, regular_column::v2, 2, 2}, 0b1},
            },
            select_query{.select_v2 = false},
            opts,
        },
        // Both replicas hold the selected cell v1 of the row. Only replica 0
        // holds its marker.
        read_case{
            placed_history{
                {regular_cell_write{1, 1, regular_column::v1, 1, 1}, 0b11},
                {row_marker_write{1, 1, 2}, 0b1},
            },
            select_query{},
            opts,
        },
        // Both replicas hold a live row of partition 1, so the partition does
        // not return a static-only row. Only replica 0 holds the static cell,
        // which the query does not select.
        read_case{
            placed_history{
                {regular_cell_write{1, 1, regular_column::v1, 1, 1}, 0b11},
                {static_cell_write{1, 5, 2}, 0b1},
            },
            select_query{.select_s = false},
            opts,
        },
    };
    with_harness([&] (harness& hs) {
        for (const auto& c : witnesses) {
            check_digest_decision(hs, c, false);
        }
    });
}

// Cases which catch defects of a DISTINCT query with filtering. The
// filtering pager of a coordinator older than read_frontiers sets the
// per-partition limit of each read command to the page size, DISTINCT
// included. If the per-partition limit of such a DISTINCT read overrides its
// limit of one row, the replica returns two rows of the partition, and the
// query returns the partition twice. The first case runs the current
// coordinator, and the second an old one.
SEASTAR_THREAD_TEST_CASE(test_witnesses_of_distinct_with_filtering) {
    const placed_history h{
        {row_marker_write{1, 1, 1, lifetime::permanent}, 0b1},
        {row_marker_write{1, 2, 2, lifetime::permanent}, 0b1},
    };
    const select_query q{.distinct = true, .select_v1 = false, .select_v2 = false, .filter = {{column::pk, comparison::gt, 0}}};
    const std::vector<read_case> witnesses{
        read_case{h, q, read_options{.replica_count = 1, .page_size = 100}},
        read_case{h, q, read_options{.replica_count = 1, .page_size = 100, .read_frontiers = false, .old_coordinator = true}},
    };
    with_harness([&] (harness& hs) {
        for (const auto& c : witnesses) {
            run_and_check(hs, c);
        }
    });
}

// A case which catches a defect of a page which stops inside a range
// tombstone. The replicas differ, so the coordinator reconciles the page and
// converts it to a data result. The conversion stops after row 2 of partition
// 4, because the page holds one row. If the conversion still passes on the end
// of the range tombstone, the page's cursor moves to the end of the tombstone,
// before row 5. The next page starts there, and row 4 is lost.
SEASTAR_THREAD_TEST_CASE(test_witness_of_stop_inside_range_tombstone) {
    const read_case witness{
        placed_history{
            {regular_cell_write{4, 2, regular_column::v2, 4, 14, lifetime::permanent}, 0b1},
            {row_deletion{2, 4, 21}, 0b10},
            {regular_cell_write{3, 2, regular_column::v1, 6, 19, lifetime::permanent}, 0b1},
            {range_deletion{4, bound{2, true}, bound{5, false}, 8}, 0b1},
            {regular_cell_write{4, 4, regular_column::v1, 3, 10, lifetime::permanent}, 0b10},
            {regular_cell_write{2, 4, regular_column::v2, 2, 17, lifetime::permanent}, 0b1},
        },
        select_query{.per_partition_limit = 3},
        read_options{.replica_count = 2, .page_size = 1},
    };
    with_harness([&] (harness& hs) {
        run_and_check(hs, witness);
    });
}

// Cases which catch defects of the pre-READ_FRONTIERS decision of a page:
// of the reconciliation, and of the lowering of the cursor after a digest
// match. With each defect, its case returns a wrong answer or fails. Each
// comment describes the defect.
SEASTAR_THREAD_TEST_CASE(test_witnesses_of_frontier_reconciliation) {
    const std::vector<read_case> witnesses{
        // In a DISTINCT read, each replica stops at its first live row. Each
        // replica deleted the other's first row. The merge keeps the row of the
        // replica which read further, though the other replica deleted it in the
        // part which it did not read. The query returns a deleted partition.
        read_case{
            placed_history{
                {range_deletion{1, bound{1, true}, bound{3, true}, 12}, 0b10},
                {regular_cell_write{1, 5, regular_column::v1, 4, 10, lifetime::expiring}, 0b10},
                {row_marker_write{1, 2, 6, lifetime::expiring}, 0b1},
                {range_deletion{1, bound{4, true}, std::nullopt, 11}, 0b1},
            },
            select_query{.distinct = true, .select_v1 = false, .select_v2 = false},
            read_options{.replica_count = 2, .page_size = 2},
        },
        // The same, under LIMIT and without short reads, after a retry.
        read_case{
            placed_history{
                {range_deletion{2, bound{1, true}, bound{5, false}, 16}, 0b1},
                {regular_cell_write{2, 3, regular_column::v2, 2, 8, lifetime::permanent}, 0b10},
                {regular_cell_write{2, 5, regular_column::v1, 0, 7, lifetime::permanent}, 0b1},
                {range_deletion{2, bound{4, false}, bound{6, false}, 11}, 0b10},
            },
            select_query{.distinct = true, .select_s = false, .select_v1 = false, .select_v2 = false, .limit = 1},
            read_options{.replica_count = 2, .page_size = 5},
        },
        // Under LIMIT 1, one replica stops after a row which the other replica
        // deleted. The other replica has only a static cell left. The merge
        // returns a static-only row, though the first replica holds a live row
        // after its stop.
        read_case{
            placed_history{
                {regular_cell_write{1, 3, regular_column::v2, 1, 3, lifetime::permanent}, 0b1},
                {static_cell_write{1, 3, 7, lifetime::expiring}, 0b10},
                {regular_cell_write{1, 4, regular_column::v1, 3, 9, lifetime::permanent}, 0b1},
                {range_deletion{1, bound{2, true}, std::nullopt, 6}, 0b10},
            },
            select_query{.select_s = false, .select_v1 = false, .limit = 1},
            read_options{.replica_count = 2, .page_size = 100},
        },
        // Under LIMIT 1, one replica stops after a row which the other replica
        // deleted. The merge returns the other replica's row of a later
        // partition. The row of a partition in between, which only the first
        // replica holds, is lost.
        read_case{
            placed_history{
                {row_marker_write{4, 3, 8, lifetime::permanent}, 0b1},
                {regular_cell_write{3, 2, regular_column::v2, 4, 5, lifetime::permanent}, 0b10},
                {static_cell_write{1, 4, 4, lifetime::permanent}, 0b1},
                {row_deletion{2, 4, 7}, 0b10},
                {regular_cell_write{2, 4, regular_column::v2, 6, 2, lifetime::permanent}, 0b1},
            },
            select_query{.ck_end = bound{6, true}, .select_v1 = false, .limit = 1},
            read_options{.replica_count = 2, .page_size = 0},
        },
        // A reconciled DISTINCT page is short, with its cursor inside a
        // partition, before the partition's first live row. The next page moves
        // past the partition, so the partition is lost.
        read_case{
            placed_history{
                {row_deletion{2, 1, 11}, 0b1},
                {range_deletion{1, std::nullopt, bound{3, true}, 1}, 0b1},
                {regular_cell_write{2, 2, regular_column::v1, 8, 3, lifetime::permanent}, 0b10},
                {regular_cell_write{1, 2, regular_column::v2, 5, 10, lifetime::expiring}, 0b1},
                {static_cell_write{4, 3, 4, lifetime::permanent}, 0b1},
                {regular_cell_write{1, 1, regular_column::v2, std::nullopt, 17, lifetime::permanent}, 0b1},
            },
            select_query{.distinct = true, .select_v1 = false, .select_v2 = false},
            read_options{.replica_count = 2, .page_size = 2, .page_size_in_bytes = 777},
        },
        // An unpaged read under LIMIT 1 retries the reconciliation with the same
        // limits, so it gets the same replies, and retries until it times out.
        read_case{
            placed_history{
                {regular_cell_write{1, 1, regular_column::v1, 9, 7, lifetime::permanent}, 0b100},
                {static_cell_write{4, 0, 5, lifetime::permanent}, 0b1},
                {regular_cell_write{1, 3, regular_column::v2, 4, 11, lifetime::permanent}, 0b10},
                {row_deletion{1, 1, 12}, 0b1},
            },
            select_query{.select_s = false, .select_v1 = false, .select_v2 = false, .limit = 1},
            read_options{.replica_count = 3, .page_size = 0},
        },
        // The digests match. The replica with data stopped at its tombstone
        // limit. The other replicas have no data and send no last position, so
        // lowering the page's cursor to the earliest one removes it. The page is
        // short, but has neither a partition nor a cursor. The pager would fail
        // an assertion on it.
        read_case{
            placed_history{
                {row_marker_write{2, 5, 8, lifetime::permanent}, 0b1},
                {regular_cell_write{2, 1, regular_column::v1, 6, 7, lifetime::permanent}, 0b1},
                {range_deletion{1, std::nullopt, bound{4, true}, 4}, 0b1},
                {range_deletion{2, bound{0, false}, bound{5, false}, 6}, 0b1},
            },
            select_query{.select_v2 = false},
            read_options{.replica_count = 3, .extra_replicas = 2, .page_size = 1, .tombstone_limit = 1, .querier_cache = true, .schedule_seed = 4178336223},
        },
        // The digests match. The digest replica stopped at its tombstone limit,
        // before a live row of partition 1. The data replica has no data and
        // reached the end of the range. If the page ends where the data reply
        // ended, it has no cursor, and the row is lost.
        read_case{
            placed_history{
                {row_marker_write{4, 5, 13, lifetime::permanent}, 0b10},
                {row_deletion{1, 1, 9}, 0b1},
                {regular_cell_write{1, 3, regular_column::v2, 4, 11, lifetime::permanent}, 0b1},
            },
            select_query{.select_v2 = false},
            read_options{.replica_count = 2, .page_size = 3, .tombstone_limit = 1, .schedule_seed = 2049622551},
        },
        // In each of these cases, a reconciled page holds no live row after the
        // merge. The resolver marks it short, but gives it neither a partition
        // nor a cursor. The pager would fail an assertion on it.
        read_case{
            placed_history{
                {partition_deletion{1, 12}, 0b1},
                {row_marker_write{1, 4, 6, lifetime::expired}, 0b11},
                {row_marker_write{1, 5, 5, lifetime::permanent}, 0b10},
            },
            select_query{.select_s = false},
            read_options{.replica_count = 2, .page_size = 2, .page_size_in_bytes = 44, .querier_cache = true},
        },
        read_case{
            placed_history{
                {row_marker_write{3, 2, 8, lifetime::expiring}, 0b1},
                {static_cell_write{2, 1, 9, lifetime::permanent}, 0b1},
                {regular_cell_write{1, 5, regular_column::v2, 8, 7, lifetime::permanent}, 0b1},
                {regular_cell_write{2, 5, regular_column::v1, std::nullopt, 2, lifetime::permanent}, 0b10},
                {row_marker_write{4, 3, 4, lifetime::permanent}, 0b1},
            },
            select_query{.select_s = false, .select_v1 = false, .select_v2 = false},
            read_options{.replica_count = 2, .page_size = 1, .querier_cache = true, .schedule_seed = 3230499980},
        },
        read_case{
            placed_history{
                {range_deletion{1, bound{2, true}, std::nullopt, 15}, 0b1},
                {row_marker_write{1, 3, 9, lifetime::expired}, 0b11},
                {row_marker_write{3, 5, 8, lifetime::expiring}, 0b11},
                {regular_cell_write{2, 2, regular_column::v2, 1, 16, lifetime::permanent}, 0b1},
                {regular_cell_write{1, 5, regular_column::v1, 4, 5, lifetime::permanent}, 0b11},
            },
            select_query{.select_s = false, .select_v2 = false},
            read_options{.replica_count = 2, .extra_replicas = 1, .page_size = 3, .page_size_in_bytes = 25, .querier_cache = true, .schedule_seed = 3651344462},
        },
        read_case{
            placed_history{
                {row_marker_write{1, 2, 13, lifetime::permanent}, 0b101},
                {range_deletion{1, bound{2, false}, bound{6, false}, 14}, 0b110},
                {range_deletion{2, bound{1, true}, bound{2, false}, 1}, 0b101},
                {regular_cell_write{1, 1, regular_column::v2, 1, 3, lifetime::expiring}, 0b1},
                {static_cell_write{1, 3, 2, lifetime::permanent}, 0b10},
            },
            select_query{.ck_end = bound{3, false}, .select_v1 = false, .select_v2 = false},
            read_options{.replica_count = 3, .extra_replicas = 1, .page_size = 3, .page_size_in_bytes = 37, .querier_cache = true, .schedule_seed = 2743198667},
        },
        read_case{
            placed_history{
                {static_cell_write{2, 0, 3, lifetime::permanent}, 0b10},
                {row_marker_write{2, 4, 8, lifetime::expired}, 0b1},
                {row_marker_write{4, 1, 1, lifetime::permanent}, 0b10},
            },
            select_query{.select_s = false},
            read_options{.replica_count = 2, .page_size = 1},
        },
        read_case{
            placed_history{
                {static_cell_write{2, std::nullopt, 11, lifetime::permanent}, 0b10},
                {regular_cell_write{3, 5, regular_column::v1, 8, 1, lifetime::expiring}, 0b1},
            },
            select_query{.select_s = false, .select_v1 = false},
            read_options{.replica_count = 2, .page_size = 2, .page_size_in_bytes = 4},
        },
        read_case{
            placed_history{
                {regular_cell_write{1, 5, regular_column::v2, std::nullopt, 8, lifetime::permanent}, 0b1},
                {regular_cell_write{2, 4, regular_column::v1, 0, 15, lifetime::permanent}, 0b1},
                {static_cell_write{1, 4, 5, lifetime::expiring}, 0b10},
            },
            select_query{.select_s = false, .select_v1 = false},
            read_options{.replica_count = 2, .page_size = 1, .schedule_seed = 3637446295},
        },
        read_case{
            placed_history{
                {static_cell_write{1, 1, 9, lifetime::expiring}, 0b1},
                {range_deletion{4, bound{5, true}, std::nullopt, 8}, 0b10},
            },
            select_query{.select_s = false},
            read_options{.replica_count = 2, .page_size = 2, .page_size_in_bytes = 2},
        },
    };
    with_harness([&] (harness& hs) {
        for (const auto& c : witnesses) {
            run_and_check(hs, c);
        }
    });
}

// Without read_frontiers, the pre-READ_FRONTIERS resolver can return a short
// page without a partition and without a cursor. Replica 0 holds the deletion
// of partition 1, and replica 1 holds a row which it shadows. Both mutation
// pages stop short on the byte limit. The resolver takes replica 0's page,
// which has no clustering row, to stop before the partition's rows, and trims
// the partition away. The pager then fails the page with an internal error,
// which the harness allows without the feature.
SEASTAR_THREAD_TEST_CASE(test_page_without_partition_or_cursor_fails) {
    with_harness([] (harness& hs) {
        auto o = run_and_check(hs, read_case{
            placed_history{
                {regular_cell_write{1, 1, regular_column::v1, std::nullopt, 12, lifetime::permanent}, 0b10},
                {range_deletion{3, std::nullopt, std::nullopt, 13}, 0b1},
                {partition_deletion{1, 21}, 0b1},
            },
            select_query{.select_s = false, .select_v1 = false, .select_v2 = false},
            read_options{.replica_count = 2, .page_size = 2, .page_size_in_bytes = 3, .read_frontiers = false},
        });
        BOOST_REQUIRE(o.allowed_error);
    });
}

// Cases which catch defects of a page which stops inside a partition, before
// the point which decides whether the partition yields a static-only row or a
// DISTINCT row. With each defect, its case returns a wrong answer. Each comment
// describes the defect.
SEASTAR_THREAD_TEST_CASE(test_witnesses_of_undecided_partition_row) {
    const std::vector<read_case> witnesses{
        // Partition 4 has a live static cell, a live row 4, and a deleted row
        // 2. Replica 0 stops its data page and its mutation page inside the
        // partition, after row 2. The reconciled page returns a static-only row
        // of the partition, though row 4 cancels it, and the next page returns
        // row 4 too.
        read_case{
            placed_history{
                {range_deletion{4, bound{0, true}, bound{6, true}, 16}, 0b10},
                {regular_cell_write{4, 2, regular_column::v1, 2, 13, lifetime::permanent}, 0b1},
                {regular_cell_write{4, 4, regular_column::v1, 5, 22, lifetime::permanent}, 0b1},
                {static_cell_write{4, 4, 6, lifetime::permanent}, 0b1},
            },
            select_query{.select_s = false, .select_v1 = false, .select_v2 = false},
            read_options{.replica_count = 2, .page_size = 3, .page_size_in_bytes = 41},
        },
        // A single replica stops its data page on the tombstone limit, after the
        // live static row and the deleted row 1 of partition 1. The coordinator
        // accepts the data page, which holds a static-only row of the partition,
        // though row 2 cancels it, and the next page returns row 2 too.
        read_case{
            on_replicas({
                static_cell_write{1, 5, 1},
                row_deletion{1, 1, 2},
                row_marker_write{1, 2, 3},
            }, 0b1),
            select_query{},
            read_options{.replica_count = 1, .tombstone_limit = 1},
        },
        // Replica 0 stops its mutation page in partition 4, after the deleted
        // row 1 and before the live row 4, which decides the partition's
        // DISTINCT row. A DISTINCT query has no clustering key, so the next page
        // moves past the partition, and the partition is lost.
        read_case{
            placed_history{
                {range_deletion{1, std::nullopt, bound{2, false}, 3}, 0b1},
                {regular_cell_write{4, 1, regular_column::v1, std::nullopt, 1, lifetime::permanent}, 0b1},
                {row_marker_write{4, 4, 2, lifetime::permanent}, 0b1},
            },
            select_query{.distinct = true, .select_v1 = false, .select_v2 = false},
            read_options{.replica_count = 2, .page_size = 5, .page_size_in_bytes = 427},
        },
        // Only replica 0 holds partition 2: a live static cell, a row 2 whose
        // only cell has expired, and a live row 4. The digests differ, and the
        // reconciliation reads from replica 0 alone. Its mutation page stops
        // on the byte limit inside the partition, after row 2. The page
        // returns a static-only row of the partition, though row 4 cancels it,
        // and the next page returns row 4 too.
        read_case{
            placed_history{
                {regular_cell_write{2, 2, regular_column::v1, 2, 4, lifetime::expired}, 0b1},
                {regular_cell_write{2, 4, regular_column::v1, 0, 6, lifetime::expiring}, 0b1},
                {static_cell_write{2, 9, 5, lifetime::permanent}, 0b1},
            },
            select_query{.partitions = std::vector<int32_t>{1, 2}, .select_s = false, .select_v1 = false, .select_v2 = false},
            read_options{.replica_count = 2, .extra_replicas = 1, .page_size = 3, .page_size_in_bytes = 7, .schedule_seed = 408707876},
        },
        // The read asks for static content, for the rows up to row 5, with a
        // limit of one row. Partition 1 has a live static cell, and row 5 is
        // live on replica 0 and deleted on replica 1. Replica 0 stops its
        // mutation page on the row limit, after row 5. No clustering range
        // remains after that stop, so the data before it decides the
        // partition. The coordinator still treats the partition as undecided,
        // finds nothing left to read, and returns no static-only row.
        read_case{
            placed_history{
                {static_cell_write{1, 7, 1}, 0b11},
                {row_marker_write{1, 5, 2}, 0b11},
                {row_deletion{1, 5, 3}, 0b10},
            },
            select_query{.partitions = std::vector<int32_t>{1}, .ck_end = bound{5, true}, .limit = 1, .static_content = true},
            read_options{.replica_count = 2, .page_size = 0},
        },
        // The same read with a per-partition limit of one row in place of the
        // limit. Replica 0 does not stop: it leaves the partition at the
        // per-partition limit, after row 5. The coordinator cuts the partition
        // at that skip, and loses the static-only row in the same way.
        read_case{
            placed_history{
                {static_cell_write{1, 7, 1}, 0b11},
                {row_marker_write{1, 5, 2}, 0b11},
                {row_deletion{1, 5, 3}, 0b10},
            },
            select_query{.partitions = std::vector<int32_t>{1}, .ck_end = bound{5, true}, .per_partition_limit = 1, .static_content = true},
            read_options{.replica_count = 2, .page_size = 0},
        },
    };
    with_harness([&] (harness& hs) {
        for (const auto& c : witnesses) {
            run_and_check(hs, c);
        }
    });
}

// Cases which catch defects of a SERIAL read, whose paxos rounds read the
// current values in their PREPARE phase, or else with a read at QUORUM. With
// each defect, its case returns a wrong answer or fails. Each comment
// describes the defect.
SEASTAR_THREAD_TEST_CASE(test_witnesses_of_serial_read) {
    const std::vector<read_case> witnesses{
        // Only replica 0 holds partition 2: a static cell and a deleted row 1.
        // The PREPARE digests differ, so the round reads at QUORUM. That read
        // stops inside the partition, after row 1, and withholds the
        // partition's static-only row, which a later row may cancel. If the
        // SERIAL read does not tell the pager so, the next page does not ask
        // for the static row, and the row is lost.
        read_case{
            placed_history{
                {static_cell_write{2, 6, 5, lifetime::expiring}, 0b1},
                {row_deletion{2, 1, 1}, 0b1},
            },
            select_query{.partitions = std::vector<int32_t>{2}, .select_v2 = false},
            read_options{.replica_count = 2, .page_size = 2, .page_size_in_bytes = 52, .serial = true},
        },
        // Both replicas hold rows 1 and 2 of partition 1. Replica 1 also holds
        // the deleted rows 3 and 4 and a live row 5. In PREPARE, replica 1
        // stops short on the tombstone limit, after row 3. Its digest covers
        // rows 1 and 2 and matches replica 0's data, which is complete. If the
        // round uses that data, row 5 is lost.
        read_case{
            placed_history{
                {row_marker_write{1, 1, 1, lifetime::permanent}, 0b11},
                {row_marker_write{1, 2, 2, lifetime::permanent}, 0b11},
                {row_deletion{1, 3, 3}, 0b10},
                {row_deletion{1, 4, 4}, 0b10},
                {row_marker_write{1, 5, 5, lifetime::permanent}, 0b10},
            },
            select_query{.partitions = std::vector<int32_t>{1}},
            read_options{.replica_count = 2, .page_size = 100, .tombstone_limit = 1, .serial = true},
        },
        // Both replicas hold the deleted row 1 of partition 1. Replica 1 also
        // holds the deleted row 2 and a live row 3. In PREPARE, replica 1
        // stops short on the tombstone limit, after row 2 and before any
        // live row. Neither replica returns a row, so both digests cover only
        // the partition's key, and they match. Replica 0's data is complete
        // and empty. If the round uses that data, row 3 is lost.
        read_case{
            placed_history{
                {row_deletion{1, 1, 1}, 0b11},
                {row_deletion{1, 2, 2}, 0b10},
                {row_marker_write{1, 3, 3, lifetime::permanent}, 0b10},
            },
            select_query{.partitions = std::vector<int32_t>{1}},
            read_options{.replica_count = 2, .page_size = 100, .tombstone_limit = 2, .serial = true},
        },
        // A single replica holds a live static cell, a deleted row 1 and a live
        // row 2 of partition 1. In PREPARE, it stops short on the tombstone
        // limit after row 1. Its data then ends with a static-only row of the
        // partition, though row 2 cancels it. If the round uses that data, the
        // next page returns row 2 too.
        read_case{
            on_replicas({
                static_cell_write{1, 5, 1},
                row_deletion{1, 1, 2},
                row_marker_write{1, 2, 3},
            }, 0b1),
            select_query{.partitions = std::vector<int32_t>{1}},
            read_options{.replica_count = 1, .tombstone_limit = 1, .serial = true},
        },
    };
    with_harness([&] (harness& hs) {
        for (const auto& c : witnesses) {
            run_and_check(hs, c);
        }
    });
}

// A paged SERIAL read whose pages fill by bytes before rows. In the PREPARE
// phase of each round, both replicas stop short on the byte limit, after the
// same row. With read_frontiers, their replies tell where they stopped, so
// each round uses the values of its PREPARE phase, and reads none at QUORUM.
SEASTAR_THREAD_TEST_CASE(test_serial_read_uses_short_prepare_values) {
    const read_case c{
        on_replicas({
            row_marker_write{1, 1, 1},
            row_marker_write{1, 2, 2},
            row_marker_write{1, 3, 3},
        }, 0b11),
        select_query{.partitions = std::vector<int32_t>{1}},
        read_options{.replica_count = 2, .page_size_in_bytes = 1, .serial = true},
    };
    with_harness([&] (harness& hs) {
        const auto o = run_and_check(hs, c);
        BOOST_REQUIRE_GE(o.pages.size(), 3);
        BOOST_REQUIRE_EQUAL(count_trace_lines(o, "reading the current values"), 0);
    });
}

// Cases which catch defects of PER PARTITION LIMIT in the pager, which
// counts the rows of the cursor's partition in the paging state. With each
// defect, its case returns a wrong answer. Each comment describes the defect.
// The defects predate read_frontiers, so each case runs with and without it.
SEASTAR_THREAD_TEST_CASE(test_witnesses_of_per_partition_limit) {
    const std::vector<read_case> witnesses{
        // Page 0 returns row 5 of partition 2, and stops short on the
        // tombstone limit inside partition 4, before its row 3. The paging
        // state takes the count of partition 2 for partition 4, so the next
        // page drops row 3, which is within the limit.
        read_case{
            placed_history{
                {regular_cell_write{2, 5, regular_column::v2, 1, 13, lifetime::permanent}, 0b1},
                {regular_cell_write{4, 3, regular_column::v1, 3, 20, lifetime::permanent}, 0b1},
                {range_deletion{1, bound{1, true}, bound{5, true}, 14}, 0b1},
                {range_deletion{4, std::nullopt, bound{2, true}, 8}, 0b1},
                {row_marker_write{3, 1, 16, lifetime::permanent}, 0b1},
            },
            select_query{.select_v1 = false, .select_v2 = false, .per_partition_limit = 1},
            read_options{.replica_count = 1, .page_size = 100, .tombstone_limit = 4},
        },
        // Page 0 returns row 1 of partition 4. Page 1 is empty, and stops
        // short inside the partition. The paging state resets the count of
        // partition 4 to 0, so page 2 returns row 5, beyond the limit.
        read_case{
            placed_history{
                {regular_cell_write{4, 4, regular_column::v1, 1, 4, lifetime::expiring}, 0b10},
                {row_marker_write{4, 1, 10, lifetime::expiring}, 0b1},
                {regular_cell_write{4, 5, regular_column::v1, 2, 7, lifetime::permanent}, 0b1},
                {range_deletion{4, bound{0, true}, bound{5, false}, 9}, 0b1},
            },
            select_query{.select_v1 = false, .per_partition_limit = 1},
            read_options{.replica_count = 2, .page_size = 3, .page_size_in_bytes = 22},
        },
    };
    with_harness([&] (harness& hs) {
        for (auto c : witnesses) {
            for (bool read_frontiers : {true, false}) {
                c.options.read_frontiers = read_frontiers;
                run_and_check(hs, c);
            }
        }
    });
}

namespace {

// Partition 1 holds `dead_rows` rows which are live on the replicas
// `live_on`, and which the replicas `deleted_on` deleted, then 3 rows which
// are live on `deleted_on`. In each read of the dead rows, a replica of
// `live_on` reads as many of them as the per-partition limit, and the merge
// finds them all dead. Partitions 2 to `agreeing_partitions` + 1 follow,
// with 8 rows on all these replicas, but with a static cell only on
// `live_on`, so that every page of them is reconciled.
placed_history rows_dead_on_some_replicas(int32_t dead_rows, replica_set live_on, replica_set deleted_on, int32_t agreeing_partitions) {
    placed_history h;
    api::timestamp_type ts = 0;
    for (int32_t ck = 1; ck <= dead_rows; ++ck) {
        h.push_back({row_marker_write{1, ck, ++ts}, live_on});
    }
    for (int32_t ck = 1; ck <= dead_rows; ++ck) {
        h.push_back({row_deletion{1, ck, ++ts}, deleted_on});
    }
    for (int32_t ck = dead_rows + 1; ck <= dead_rows + 3; ++ck) {
        h.push_back({row_marker_write{1, ck, ++ts}, deleted_on});
    }
    for (int32_t pk = 2; pk <= agreeing_partitions + 1; ++pk) {
        for (int32_t ck = 1; ck <= 8; ++ck) {
            h.push_back({row_marker_write{pk, ck, ++ts}, live_on | deleted_on});
        }
        h.push_back({static_cell_write{pk, pk, ++ts}, live_on});
    }
    return h;
}

// The pages of `o`, and the reconciliation rounds after the first one of
// each read.
size_t cost_of(const outcome& o) {
    // Every round after the first one traces its range.
    return o.pages.size() + count_trace_lines(o, ": range ");
}

// Reads rows_dead_on_some_replicas() with every query of `queries` and every
// page size of `page_sizes`, and checks every run. A run may cost more than
// the same read of replicas which agree, see cost_of(), but not much more:
// - ⌈dead_rows / page size⌉ pages. The replicas count the dead rows which
//   they hold live toward the row limit, and the reconciliation grows the
//   row limit only up to the page size;
// - 2 ⌈log2 dead_rows⌉, because each round or page doubles the limits of
//   the reconciliation, and a forged exponent of 0 may reset them once;
// - the larger forged exponent, because each page with evidence halves each
//   limit only once;
// - and a little more for the reads around the dead rows.
// Without the growth of the limits, the dead rows cost one round or page
// for each row of the per-partition limit or of the query's limit.
void check_rows_dead_on_some_replicas(harness& hs, int32_t dead_rows, replica_set live_on, replica_set deleted_on, int32_t agreeing_partitions,
        const std::vector<select_query>& queries, read_options opts, std::initializer_list<int32_t> page_sizes) {
    const auto h = rows_dead_on_some_replicas(dead_rows, live_on, deleted_on, agreeing_partitions);
    const auto agreeing = on_replicas(complete_history(h), replica_set((1u << opts.replica_count) - 1));
    for (const auto& q : queries) {
        for (auto page_size : page_sizes) {
            opts.page_size = page_size;
            const read_case c{h, q, opts};
            const auto o = run_and_check(hs, c);
            const auto baseline = run_and_check(hs, read_case{agreeing, q, opts});
            const auto forged = opts.forged_limit_exponents.value_or(service::reconciliation_limit_exponents{});
            const size_t allowance = (page_size ? (dead_rows + page_size - 1) / page_size : 0) + 2 * std::bit_width(uint32_t(dead_rows - 1))
                    + std::min(std::max(forged.partition_row_limit, forged.row_limit), service::max_reconciliation_limit_exponent) + 4;
            if (cost_of(o) > cost_of(baseline) + allowance) {
                BOOST_ERROR(fmt::format("{}\ncosts {} pages and rounds, but replicas which agree cost {}, and the allowance is {}",
                        describe(c), cost_of(o), cost_of(baseline), allowance));
            }
        }
    }
}

} // anonymous namespace

// Rows of one partition are live on one replica and dead on the other. Each
// scenario reads only with the queries and page sizes which show the bug
// which it checks for. The other queries and the options add only model
// checks, which test_general covers. The scenarios share one environment,
// because starting an environment costs more than reading a scenario.
SEASTAR_THREAD_TEST_CASE(test_rows_dead_on_one_replica) {
    const auto distinct = select_query{.distinct = true, .select_v1 = false, .select_v2 = false};
    // One schedule, without the querier cache and forged exponents.
    const auto opts = read_options{.replica_count = 2, .schedule_seed = 1};
    with_harness([&] (harness& hs) {
        // Without the growth of the limits, the reads of many dead rows
        // exceed the allowance. DISTINCT and PER PARTITION LIMIT 1 show a
        // missing growth of the per-partition limit, and LIMIT 3 a missing
        // growth of the row limit. With a page size of 1, the allowance
        // covers a page for each dead row, so such a page size would not
        // show it. With fewer than 64 dead rows, the extra rounds of LIMIT 3
        // stay within the allowance.
        check_rows_dead_on_some_replicas(hs, 128, 0b01, 0b10, 2, {distinct, select_query{.per_partition_limit = 1}, select_query{.limit = 3}}, opts,
                {0, 3});

        // Many partitions, on which the replicas disagree, follow the dead
        // rows. A DISTINCT replica counts up to the per-partition limit of
        // rows of each partition toward the row limit. So after the dead
        // rows grew the limit, the pages must shrink it, or each of them
        // returns fewer partitions. With fewer than 32 partitions, or with a
        // page size of 2, the pages which a missing shrink adds barely exceed
        // the allowance, or stay within it.
        check_rows_dead_on_some_replicas(hs, 16, 0b01, 0b10, 32, {distinct}, opts, {4});
    });
}

// Without native_reverse_queries, a replica converts a reversed read from the
// legacy format with partition_slice_builder, which must keep the
// per-partition limit. Otherwise the replica returns both rows of partition 1.
SEASTAR_THREAD_TEST_CASE(test_legacy_reversed_read_keeps_per_partition_limit) {
    with_harness([] (harness& hs) {
        run_and_check(hs, read_case{
            on_replicas({
                regular_cell_write{1, 5, regular_column::v2, 9, 17},
                regular_cell_write{1, 3, regular_column::v2, 9, 13},
            }, 0b1),
            select_query{.partitions = std::vector<int32_t>{1}, .reversed = true, .per_partition_limit = 1},
            read_options{.replica_count = 1, .page_size = 5, .native_reverse_queries = false, .read_frontiers = false, .schedule_seed = 695175667},
        });
    });
}

namespace {

// 1 to 4 replicas, of which all but one may be extra replicas. A quarter of
// the cases choose the replicas which count toward the consistency level anew
// in each read.
read_options random_replicas() {
    read_options opts;
    opts.replica_count = tests::random::get_int<size_t>(1, 4);
    opts.extra_replicas = tests::random::get_int<size_t>(0, opts.replica_count - 1);
    opts.rotating_replicas = tests::random::get_int(0, 3) == 0;
    return opts;
}

// Places the writes of each group of `groups` on a random set of the replicas
// of `replicas`, see random_history_groups(). Each set includes a replica
// which counts toward the consistency level. With rotating_replicas, each set
// has more replicas than the extra ones.
//
// A third of the histories draw a set for each group.
//
// A third draw a palette of sets first, and each group chooses a set of the
// palette. Many groups then share their replicas, so a row with several
// writes is often whole on some replicas and absent from the others, and a
// run of rows on one set is often deleted on another. Half of the palettes
// start with the set of all replicas. The replicas then agree on the groups
// which choose it. The palette has one or two random sets too.
//
// A third place the writes by their timestamps. Each replica but one in four
// has an outage: a random interval of timestamps, whose writes the replica
// lacks. Such a replica lacks everything which was written or deleted during
// its outage, in all partitions, like a node which was down for a while.
placed_history random_placement(const std::vector<history>& groups, const read_options& replicas) {
    const size_t block_for = replicas.replica_count - replicas.extra_replicas;
    const replica_set cl_replicas((uint64_t(1) << block_for) - 1);
    const replica_set all_replicas((uint64_t(1) << replicas.replica_count) - 1);
    // Adds replicas to `holders` until the harness accepts the set.
    const auto valid_set = [&] (replica_set holders) {
        if ((holders & cl_replicas).none()) {
            holders.set(tests::random::get_int<size_t>(0, block_for - 1));
        }
        while (replicas.rotating_replicas && holders.count() <= replicas.extra_replicas) {
            holders.set(tests::random::get_int<size_t>(0, replicas.replica_count - 1));
        }
        return holders;
    };
    const auto random_set = [&] {
        return valid_set(replica_set(tests::random::get_int<uint64_t>(1, all_replicas.to_ullong())));
    };
    placed_history placed;
    const auto mode = tests::random::get_int(0, 2);
    if (mode == 0) {
        // The timestamps of a history are 1 to the number of its writes.
        const api::timestamp_type writes = std::ranges::fold_left(groups | std::views::transform(&history::size), size_t(0), std::plus<>());
        std::vector<std::pair<api::timestamp_type, api::timestamp_type>> outages;
        for (size_t r = 0; r < replicas.replica_count; ++r) {
            auto first = tests::random::get_int<api::timestamp_type>(1, writes);
            auto last = tests::random::get_int<api::timestamp_type>(1, writes);
            if (first > last) {
                std::swap(first, last);
            }
            // An empty interval is no outage.
            outages.push_back(tests::random::get_int(0, 3) == 0 ? std::pair<api::timestamp_type, api::timestamp_type>(1, 0) : std::pair(first, last));
        }
        for (const auto& group : groups) {
            for (const auto& op : group) {
                const auto ts = std::visit([] (const auto& o) { return o.ts; }, op);
                replica_set holders;
                for (size_t r = 0; r < replicas.replica_count; ++r) {
                    holders.set(r, ts < outages[r].first || ts > outages[r].second);
                }
                placed.push_back(placed_operation{op, valid_set(holders)});
            }
        }
        return placed;
    }
    std::vector<replica_set> palette;
    if (mode == 1) {
        if (tests::random::get_bool()) {
            palette.push_back(all_replicas);
        }
        for (int n = tests::random::get_int(1, 2); n > 0; --n) {
            palette.push_back(random_set());
        }
    }
    for (const auto& group : groups) {
        const auto holders = palette.empty() ? random_set() : palette[tests::random::get_int<size_t>(0, palette.size() - 1)];
        for (const auto& op : group) {
            placed.push_back(placed_operation{op, holders});
        }
    }
    return placed;
}

// A random query of a history of `shape`, which may read at SERIAL. Only a
// query of one partition can read at SERIAL. Few random queries read one
// partition, so a quarter of the others read one of the keys instead, at
// SERIAL.
std::pair<select_query, bool> random_query_and_serial(const history_shape& shape) {
    auto q = random_query(shape);
    if (q.partitions && q.partitions->size() == 1) {
        return {std::move(q), tests::random::get_bool()};
    }
    if (tests::random::get_int(0, 3) != 0) {
        return {std::move(q), false};
    }
    // A query of given partitions does not restrict the partition key, nor
    // its token.
    std::erase_if(q.filter, [] (const predicate& p) { return p.col == column::pk; });
    q.token_start.reset();
    q.token_end.reset();
    q.partitions = std::vector<int32_t>{tests::random::get_int<int32_t>(1, shape.partitions + 1)};
    return {std::move(q), true};
}

// `opts` with its replica counts and rotating_replicas kept, and everything
// else random: the page size, the byte and tombstone limits, the cluster
// features and an upgrade, an old coordinator, the querier cache, repairs,
// the schedule, and the options which draw from it.
read_options random_options(read_options opts) {
    // A page size of 0 makes the query unpaged.
    opts.page_size = std::array{0, 1, 2, 3, 5, 100}[tests::random::get_int(0, 5)];
    // Page sizes in bytes range from 1, which stops a page after its first
    // row, to a few kilobytes, which a small history rarely reaches. Each
    // range [2^k, 2^(k+1)) is equally likely, so small sizes are more likely.
    if (tests::random::get_bool()) {
        const auto magnitude = tests::random::get_int(0, 12);
        opts.page_size_in_bytes = tests::random::get_int<uint64_t>(uint64_t(1) << magnitude, (uint64_t(2) << magnitude) - 1);
    }
    if (tests::random::get_int(0, 3) == 0) {
        opts.tombstone_limit = tests::random::get_int<uint64_t>(1, 8);
    }
    // Each feature requires the older features before it.
    opts.empty_replica_pages = tests::random::get_int(0, 3) != 0;
    opts.empty_replica_mutation_pages = opts.empty_replica_pages && tests::random::get_int(0, 3) != 0;
    opts.native_reverse_queries = opts.empty_replica_mutation_pages && tests::random::get_int(0, 3) != 0;
    opts.read_frontiers = opts.native_reverse_queries && tests::random::get_int(0, 3) != 0;
    opts.old_coordinator = !opts.read_frontiers && tests::random::get_int(0, 3) != 0;
    opts.querier_cache = tests::random::get_bool();
    opts.apply_repairs = !opts.querier_cache && tests::random::get_bool();
    // 0 resets an exponent which the first page grew, like an older
    // coordinator, which drops it. The others are small exponents, and one
    // which the reconciliation clamps.
    if (tests::random::get_int(0, 3) == 0) {
        constexpr std::array<uint8_t, 5> choices{0, 1, 2, 4, 255};
        opts.forged_limit_exponents = service::reconciliation_limit_exponents{choices[tests::random::get_int(0, 4)], choices[tests::random::get_int(0, 4)]};
    }
    opts.schedule_seed = tests::random::get_int<uint32_t>();
    opts.client_retries = tests::random::get_int(0, 3) == 0;
    opts.partial_contact = tests::random::get_int(0, 3) == 0;
    opts.changing_coordinator = tests::random::get_int(0, 3) == 0;
    // Most queries end after a page or two, so most upgrades happen after
    // the first page.
    if (!opts.read_frontiers && tests::random::get_bool()) {
        opts.upgrade_at_page = tests::random::get_int(0, 3) != 0 ? 1 : tests::random::get_int<size_t>(2, 3);
    }
    return opts;
}

} // anonymous namespace

// The general test. It draws random histories of random shapes on random
// replicas, see history_shape and random_placement(). It reads
// each history with ten random queries and random options: page sizes, byte
// and tombstone limits, cluster features and an upgrade during the query, an
// old coordinator, serial reads of one partition, unpaged reads which ask for
// static content, a querier cache, repairs,
// a forged paging state, a schedule of the coordinator, failed pages which
// the client retries, replicas which change from read to read, and a
// coordinator which changes too. It uses every feature of the harness. It
// checks each run under the contract of its options, see contract_of():
// without read_frontiers, the coordinator runs the pre-READ_FRONTIERS code,
// whose defects stay. It also requires that the runs with a querier cache
// reuse some cached queriers.
//
// The test draws default_history_count histories. A useful campaign takes
// longer, so the environment variable SCYLLA_PAGED_READ_CAMPAIGN can set
// another number of histories. The test reports each failure with a shrunk
// case, and logs the number of failures of each kind. When the environment
// variable SCYLLA_PAGED_READ_STOP_AT_FAILURE is set, the test stops after
// its first failure. When the environment variable SCYLLA_PAGED_READ_VIOLATION
// is set, a run fails only if one of its violations contains the variable's
// value. This keeps a campaign on one kind of defect while the code has
// others.
SEASTAR_THREAD_TEST_CASE(test_general) {
    constexpr int default_history_count = 100;
    const char* histories = std::getenv("SCYLLA_PAGED_READ_CAMPAIGN");
    const int history_count = histories ? std::stoi(histories) : default_history_count;
    const bool stop_at_failure = std::getenv("SCYLLA_PAGED_READ_STOP_AT_FAILURE");
    const char* violation_filter = std::getenv("SCYLLA_PAGED_READ_VIOLATION");
    with_harness([history_count, stop_at_failure, violation_filter] (harness& hs) {
        size_t runs = 0;
        // The cached queriers which the runs with a querier cache reused.
        size_t reused_queriers = 0;
        std::map<std::string, size_t> failures;
        auto stopped = [&] { return stop_at_failure && !failures.empty(); };
        for (int i = 0; i < history_count && !stopped(); ++i) {
            const auto replicas = random_replicas();
            // Longer histories give denser partitions and longer runs of
            // tombstones. The shape decides how many partitions and rows the
            // writes share, and whether some writes repeat over runs of rows.
            const auto shape = random_shape();
            // A wide shape spreads its writes over many partitions, so it
            // gets more of them.
            const auto max_groups = shape.max_partition_run > 1 ? std::array{12, 24, 48} : std::array{6, 12, 24};
            const auto h = random_placement(random_history_groups(max_groups[tests::random::get_int(0, 2)], shape), replicas);
            for (int j = 0; j < 10 && !stopped(); ++j) {
                auto [q, serial] = random_query_and_serial(shape);
                read_case c{h, std::move(q), random_options(replicas)};
                c.options.serial = serial;
                // A quarter of the queries which can ask for static content
                // do, and run unpaged. See select_query::static_content. The
                // option changes the answer only with a clustering
                // restriction.
                if (c.query.partitions && (c.query.ck_start || c.query.ck_end || c.query.clustering_keys) && c.query.filter.empty()
                        && !c.query.distinct && tests::random::get_int(0, 3) == 0) {
                    c.query.static_content = true;
                    c.options.page_size = 0;
                    // An unpaged read does not stop short, so only a limit
                    // stops a replica inside a partition. The reads which
                    // ask for static content in production have a limit of
                    // one row, or none.
                    if (tests::random::get_bool()) {
                        (tests::random::get_bool() ? c.query.limit : c.query.per_partition_limit) = 1;
                    }
                }
                testlog.debug("Running {}", describe(c));
                ++runs;
                const auto o = hs.run(c);
                if (c.options.querier_cache) {
                    reused_queriers += o.reused_queriers;
                }
                const auto violations = check(o, expected_answer(*hs.schema(), c, o), contract_of(c.options));
                if (violations.empty() || (violation_filter && std::ranges::none_of(violations, [&] (const std::string& v) {
                        return v.contains(violation_filter);
                    }))) {
                    continue;
                }
                ++failures[violation_kind(violations)];
                const auto shrunk = hs.shrink(c);
                const auto shrunk_outcome = hs.run(shrunk);
                const auto expected = expected_answer(*hs.schema(), shrunk, shrunk_outcome);
                BOOST_ERROR(fmt::format("Shrunk from:\n{}\n{}", describe(c), report(shrunk, shrunk_outcome, expected,
                        check(shrunk_outcome, expected, contract_of(shrunk.options)))));
            }
        }
        for (const auto& [kind, count] : failures) {
            testlog.info("{} failures: {}", count, kind);
        }
        testlog.info("{} of {} runs failed", std::ranges::fold_left(failures | std::views::values, size_t(0), std::plus<>()), runs);
        testlog.info("The runs with a querier cache reused {} cached queriers", reused_queriers);
        // A hundred runs make many reads with a querier cache, and some of
        // them must reuse a querier.
        if (runs >= 100) {
            BOOST_REQUIRE_GT(reused_queriers, 0);
        }
    });
}

namespace {

// Random options of a read from a database_table: the page size, the byte
// and tombstone limits like random_options(), and the kinds of reads.
database_read_options random_database_options() {
    database_read_options opts;
    opts.page_size = std::array{0, 1, 2, 3, 5, 100}[tests::random::get_int(0, 5)];
    if (tests::random::get_bool()) {
        const auto magnitude = tests::random::get_int(0, 12);
        opts.page_size_in_bytes = tests::random::get_int<uint64_t>(uint64_t(1) << magnitude, (uint64_t(2) << magnitude) - 1);
    }
    if (tests::random::get_int(0, 3) == 0) {
        opts.tombstone_limit = tests::random::get_int<uint64_t>(1, 8);
    }
    opts.scan_mutations = tests::random::get_bool();
    opts.with_digest = tests::random::get_bool();
    opts.extra_reads = tests::random::get_bool();
    return opts;
}

} // anonymous namespace

// A differential test of the replica code which the harness does not run:
// the reads of a node with several shards, with the database's querier
// caches, see database_table. Scans which several shards own run
// replica::query_data_on_all_shards() and
// replica::query_mutations_on_all_shards(), with their shard queriers, and
// the conversion of a mutation page to data. The test writes random histories
// of random shapes into tables with vnodes or tablets, in memtables or
// sstables. It reads each history with ten random queries and random
// options, see random_database_options(). It requires the complete answer,
// and checks the frontier of every reply. It also requires that the runs
// reuse some of the shards' queriers.
//
// The test draws default_history_count histories, or the number in the
// environment variable SCYLLA_PAGED_READ_MULTISHARD_CAMPAIGN. Each history
// has its own table.
SEASTAR_THREAD_TEST_CASE(test_multishard_replica) {
#ifdef SCYLLA_BUILD_MODE_DEBUG
    constexpr int default_history_count = 10;
#else
    constexpr int default_history_count = 20;
#endif
    const char* histories = std::getenv("SCYLLA_PAGED_READ_MULTISHARD_CAMPAIGN");
    const int history_count = histories ? std::stoi(histories) : default_history_count;
    with_keyspace([history_count] (cql_test_env& env) {
        if (smp::count < 2) {
            testlog.warn("The node has one shard, so the test does not read across shards");
        }
        // Scans of a table with tablets read the tablets one after the
        // other, each on its shard.
        const std::string_view tablets_keyspace = "paged_read_tablets";
        env.execute_cql(fmt::format("CREATE KEYSPACE {} WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}}"
                " AND tablets = {{'initial': 8}}", tablets_keyspace)).get();
        size_t runs = 0;
        size_t failures = 0;
        size_t querier_lookups = 0;
        size_t reused_queriers = 0;
        for (int i = 0; i < history_count; ++i) {
            const auto shape = random_shape();
            const auto max_groups = shape.max_partition_run > 1 ? std::array{12, 24, 48} : std::array{6, 12, 24};
            database_table table(env, tests::random::get_bool() ? tablets_keyspace : keyspace, fmt::format("multishard_{}", i),
                    random_history(max_groups[tests::random::get_int(0, 2)], shape), tests::random::get_bool());
            for (int j = 0; j < 10; ++j) {
                auto q = random_query(shape);
                auto opts = random_database_options();
                // Like test_general.
                if (q.partitions && (q.ck_start || q.ck_end || q.clustering_keys) && q.filter.empty() && !q.distinct && tests::random::get_int(0, 3) == 0) {
                    q.static_content = true;
                    opts.page_size = 0;
                    if (tests::random::get_bool()) {
                        (tests::random::get_bool() ? q.limit : q.per_partition_limit) = 1;
                    }
                }
                ++runs;
                const auto o = table.run(q, opts);
                querier_lookups += o.querier_lookups;
                reused_queriers += o.reused_queriers;
                const auto expected = evaluate(*table.schema(), table.history(), q);
                const auto violations = check(o, expected);
                if (!violations.empty()) {
                    ++failures;
                    BOOST_ERROR(table.report(q, opts, o, expected, violations));
                }
            }
        }
        testlog.info("{} of {} runs failed", failures, runs);
        testlog.info("The runs looked up {} cached queriers, and reused {} of them", querier_lookups, reused_queriers);
        if (runs >= 100) {
            BOOST_REQUIRE_GT(reused_queriers, 0);
        }
    });
}

BOOST_AUTO_TEST_SUITE_END()
