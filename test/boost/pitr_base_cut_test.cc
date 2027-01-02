/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#undef SEASTAR_TESTING_MAIN
#include <boost/test/unit_test.hpp>
#include <seastar/core/sleep.hh>
#include <seastar/testing/thread_test_case.hh>

#include "db/commitlog/commitlog.hh"
#include "db/pitr/base.hh"
#include "db/pitr/base_cut.hh"
#include "db/pitr/base_scheduler.hh"
#include "db/snapshot_types.hh"
#include "db/system_distributed_keyspace.hh"
#include "replica/database.hh"
#include "test/lib/cql_assertions.hh"
#include "test/lib/cql_test_env.hh"
#include "test/lib/eventually.hh"
#include "utils/error_injection.hh"

BOOST_AUTO_TEST_SUITE(pitr_base_cut_test)

// Gives the shard some time to run whatever is ready to run.
static void run_other_tasks() {
    for (int i = 0; i < 100; ++i) {
        seastar::yield().get();
    }
}

static size_t memtable_partitions(replica::table& t) {
    size_t count = 0;
    t.for_each_active_memtable([&count] (replica::memtable& m) { count += m.partition_count(); });
    return count;
}

// A write that begins after the cut has a later position, and doesn't delay the
// cut. A write that is in progress does.
SEASTAR_THREAD_TEST_CASE(test_cut_waits_for_earlier_writes) {
    do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE TABLE ks.t (p int PRIMARY KEY, v int)").get();
        auto& table = e.local_db().find_column_family("ks", "t");
        const auto id = table.schema()->id();
        auto& log = *table.commitlog();

        auto earlier = std::make_optional(table.write_in_progress());
        const auto before = log.cut_position();
        auto cut = db::pitr::cut_commitlog(e.db(), id);
        run_other_tasks();
        BOOST_REQUIRE(!cut.available());
        // A later write doesn't delay the cut.
        auto later = table.write_in_progress();
        earlier.reset();
        const auto result = cut.get();
        // There is no archiver here.
        BOOST_REQUIRE(!result.first_object);
        const auto& positions = result.positions;
        BOOST_REQUIRE_EQUAL(positions.size(), this_smp_shard_count());
        for (unsigned shard = 0; shard < positions.size(); ++shard) {
            BOOST_REQUIRE_EQUAL(positions[shard].shard_id(), shard);
        }
        BOOST_REQUIRE(positions[this_shard_id()] >= before);
    }).get();
}

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
// A write is added to the commitlog and then to the memtable. Check that if a
// cut is made in the middle, and so the write's position is before the cut, the
// cut waits until the write is in the memtable. Otherwise a snapshot after the
// cut would not have it, and a restore would not look for it in the commitlog.
SEASTAR_THREAD_TEST_CASE(test_cut_between_commitlog_and_memtable) {
    do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE TABLE ks.stalled (p int PRIMARY KEY, v int)").get();
        const auto id = e.local_db().find_column_family("ks", "stalled").schema()->id();
        constexpr auto injection = "database_apply_after_commitlog";
        auto partitions = [&] {
            return e.db().map_reduce0([id] (replica::database& db) { return memtable_partitions(db.find_column_family(id)); }, size_t(0), std::plus<size_t>()).get();
        };
        auto is_waiting = [&] {
            return e.db().map_reduce0([] (replica::database&) { return utils::get_local_injector().waiters(injection); }, size_t(0), std::plus<size_t>()).get() > 0;
        };
        smp::invoke_on_all([] {
            utils::get_local_injector().enable(injection, false, {{"cf_name", "stalled"}});
        }).get();
        auto write = e.execute_cql("INSERT INTO ks.stalled (p, v) VALUES (1, 2)");
        BOOST_REQUIRE(eventually_true(is_waiting));
        BOOST_REQUIRE_EQUAL(partitions(), 0);

        auto cut = db::pitr::cut_commitlog(e.db(), id);
        run_other_tasks();
        BOOST_REQUIRE(!cut.available());
        utils::error_injection_type::receive_message_on_all(injection).get();
        cut.get();
        BOOST_REQUIRE_EQUAL(partitions(), 1);
        write.get();
        smp::invoke_on_all([] {
            utils::get_local_injector().disable(injection);
        }).get();
    }).get();
}
#endif

// What the nodes write to system_distributed.snapshot_cuts is what is read.
SEASTAR_THREAD_TEST_CASE(test_snapshot_cuts_table) {
    do_with_cql_env_thread([] (cql_test_env& e) {
        db::snapshot_table_helper sth(e.local_qp());
        const auto cl = db::consistency_level::ONE;
        const auto host1 = locator::host_id::create_random_id();
        const auto host2 = locator::host_id::create_random_id();
        const auto host3 = locator::host_id::create_random_id();
        const auto now = db_clock::now();
        BOOST_REQUIRE(!sth.get_snapshot_cut("s", "ks", "t", cl).get());

        sth.insert_snapshot_cut_members("s", "ks", "t", {host1, host2}, {host3}, 12345, cl).get();
        auto cut = sth.get_snapshot_cut("s", "ks", "t", cl).get();
        BOOST_REQUIRE(cut);
        BOOST_REQUIRE(cut->members == (std::unordered_set{host1, host2}));
        BOOST_REQUIRE(cut->left == std::unordered_set{host3});
        BOOST_REQUIRE(cut->period_start == 12345);
        BOOST_REQUIRE(cut->nodes.empty());
        BOOST_REQUIRE(!cut->is_complete());

        // Both numbers are unsigned, and don't fit in the signed types of CQL.
        const db::snapshot_node_cut cut1{
            .positions = {db::replay_position(0, 123, 456), db::replay_position(1023, 789, std::numeric_limits<uint32_t>::max())},
            .cut_time = now,
            .max_timestamp = 17,
            .truncated_at = now - std::chrono::hours(1),
        };
        const db::snapshot_node_cut cut2{.positions = {db::replay_position(0, 1, 2)}, .cut_time = now};
        sth.insert_snapshot_node_cut("s", "ks", "t", host1, cut1, cl).get();
        BOOST_REQUIRE(!sth.get_snapshot_cut("s", "ks", "t", cl).get()->is_complete());
        sth.insert_snapshot_node_cut("s", "ks", "t", host2, cut2, cl).get();
        cut = sth.get_snapshot_cut("s", "ks", "t", cl).get();
        BOOST_REQUIRE(cut->is_complete());
        BOOST_REQUIRE_EQUAL(cut->nodes.size(), 2);
        BOOST_REQUIRE(cut->nodes.at(host1) == cut1);
        BOOST_REQUIRE(cut->nodes.at(host2) == cut2);

        BOOST_REQUIRE(!sth.get_snapshot_cut("s", "ks", "t2", cl).get());
        sth.delete_snapshot_cut("s", "ks", "t", api::new_timestamp(), cl).get();
        BOOST_REQUIRE(!sth.get_snapshot_cut("s", "ks", "t", cl).get());
    }).get();
}

// Which tables the next base is of. The interval is 1000 seconds, and the times
// are in seconds.
BOOST_AUTO_TEST_CASE(test_choose_tables_for_base) {
    constexpr api::timestamp_type second = 1'000'000;
    const auto table = [] (sstring name, api::timestamp_type start, bool starts_empty, std::optional<api::timestamp_type> last_base) {
        db::pitr::open_period p{.keyspace_name = "ks", .table_name = std::move(name), .period = {.start = start * second, .starts_empty = starts_empty}};
        if (last_base) {
            p.period.last_base = *last_base * second;
        }
        return p;
    };
    const auto choose = [] (utils::chunked_vector<db::pitr::open_period> tables, api::timestamp_type now) {
        return db::pitr::choose_tables_for_base(std::move(tables), now * second, std::chrono::seconds(1000))
                | std::views::transform(&db::pitr::open_period::table_name) | std::ranges::to<std::vector<sstring>>();
    };
    using names = std::vector<sstring>;

    BOOST_REQUIRE(choose({}, 10000) == names{});
    // A table that had data when its backup began needs a base immediately, and
    // doesn't bring forward the bases of others.
    const auto had_data = table("had_data", 10000, false, std::nullopt);
    BOOST_REQUIRE(choose({table("a", 0, true, 9100), had_data}, 10000) == names{"had_data"});
    // So does a table that was truncated.
    auto truncated = table("truncated", 10000, true, std::nullopt);
    truncated.period.older_writes_until = 15;
    BOOST_REQUIRE(choose({truncated}, 10000) == names{"truncated"});
    // A table that was empty needs one only after the interval.
    const auto was_empty = table("was_empty", 10000, true, std::nullopt);
    BOOST_REQUIRE(choose({was_empty}, 10999) == names{});
    BOOST_REQUIRE(choose({was_empty}, 11000) == names{"was_empty"});
    // When one table needs a base, those that will need it soon are also in it.
    BOOST_REQUIRE(choose({table("recent", 0, true, 9501), table("half", 0, false, 9500), table("old", 0, false, 9000)}, 10000) == (names{"old", "half"}));
    BOOST_REQUIRE(choose({table("half", 0, false, 9500), table("old", 0, false, 9001)}, 10000) == names{});
    BOOST_REQUIRE(choose({table("old", 0, false, 9000), had_data}, 10000) == (names{"had_data", "old"}));
}

// The times that a table can be restored to, by the periods of its backup.
BOOST_AUTO_TEST_CASE(test_restorable_ranges) {
    using db::pitr::backup_period;
    // The first and the last time of each range. The last is 0 if there is
    // none.
    using ranges = std::vector<std::pair<int, int>>;
    const auto find = [] (std::vector<backup_period> periods, bool until_disabled = false) {
        return db::pitr::find_restorable_ranges(periods, until_disabled)
                | std::views::transform([] (const auto& r) { return std::pair<int, int>(r.earliest, r.latest.value_or(0)); }) | std::ranges::to<ranges>();
    };
    BOOST_REQUIRE(find({}) == ranges{});
    BOOST_REQUIRE(find({{.start = 10, .starts_empty = true}}) == (ranges{{10, 0}}));
    BOOST_REQUIRE(find({{.start = 10, .starts_empty = true, .first_base = 20}}) == (ranges{{10, 0}}));
    BOOST_REQUIRE(find({{.start = 10, .starts_empty = false}}) == ranges{});
    BOOST_REQUIRE(find({{.start = 10, .starts_empty = false, .first_base = 20, .last_base = 30}}) == (ranges{{20, 0}}));
    // Disabled now, then dropped too.
    BOOST_REQUIRE(find({{.start = 10, .end = 20, .starts_empty = true}}) == (ranges{{10, 19}}));
    BOOST_REQUIRE(find({{.start = 10, .end = 20, .starts_empty = true}}, true) == ranges{});
    BOOST_REQUIRE(find({{.start = 10, .end = 20, .starts_empty = true, .dropped = 30}}) == (ranges{{10, 19}}));
    BOOST_REQUIRE(find({{.start = 10, .end = 20, .starts_empty = true, .dropped = 30}}, true) == ranges{});
    // Dropped while it was enabled.
    BOOST_REQUIRE(find({{.start = 10, .end = 20, .starts_empty = true, .dropped = 20}}, true) == (ranges{{10, 19}}));
    // Disabled for some time.
    BOOST_REQUIRE(find({{.start = 10, .end = 20, .starts_empty = true}, {.start = 21, .starts_empty = false, .first_base = 25}}) == (ranges{{10, 19}, {25, 0}}));
    BOOST_REQUIRE(find({{.start = 10, .end = 20, .starts_empty = true}, {.start = 21, .starts_empty = false, .first_base = 25}}, true) == (ranges{{25, 0}}));
    // Truncated, before the next base and after it.
    BOOST_REQUIRE(find({{.start = 10, .end = 20, .starts_empty = true}, {.start = 20, .starts_empty = true, .older_writes_until = 15}}) == (ranges{{10, 19}, {20, 0}}));
    BOOST_REQUIRE(find({{.start = 10, .end = 20, .starts_empty = true}, {.start = 20, .starts_empty = true, .older_writes_until = 15, .first_base = 25}})
            == (ranges{{10, 19}, {20, 0}}));
    // sstables were loaded, before the next base and after it.
    BOOST_REQUIRE(find({{.start = 10, .end = 20, .starts_empty = true}, {.start = 20, .starts_empty = false}}) == (ranges{{10, 19}}));
    BOOST_REQUIRE(find({{.start = 10, .end = 20, .starts_empty = true}, {.start = 20, .starts_empty = false, .first_base = 25}}) == (ranges{{10, 19}, {25, 0}}));
    // Loaded twice, and there was no base between them. Then also when there
    // was one, but only just before the second.
    BOOST_REQUIRE(find({{.start = 10, .end = 20, .starts_empty = true}, {.start = 20, .end = 30, .starts_empty = false},
            {.start = 30, .starts_empty = false, .first_base = 35}}) == (ranges{{10, 19}, {35, 0}}));
    BOOST_REQUIRE(find({{.start = 10, .end = 20, .starts_empty = false}, {.start = 20, .end = 30, .starts_empty = false, .first_base = 30},
            {.start = 30, .starts_empty = false}}) == ranges{});
    // A clock was ahead and was corrected, so the second one really began before
    // the first one ended. Then also the first one did.
    BOOST_REQUIRE(find({{.start = 10, .end = 50, .starts_empty = true}, {.start = 50, .starts_empty = true, .real_start = 20}}) == (ranges{{10, 19}, {20, 0}}));
    BOOST_REQUIRE(find({{.start = 40, .end = 50, .starts_empty = true, .real_start = 10}, {.start = 50, .starts_empty = false, .first_base = 25, .real_start = 20}})
            == (ranges{{10, 19}, {25, 0}}));
}

// Which entries of a node's commitlogs are from before a cut.
BOOST_AUTO_TEST_CASE(test_cut_has_position) {
    using rp = db::replay_position;
    const db::pitr::commitlog_cut cut{.positions = {rp(0, 7, 100), rp(1, 9, 200)}, .first_object = 1};
    BOOST_REQUIRE(cut.has(rp(0, 7, 100)));
    BOOST_REQUIRE(!cut.has(rp(0, 7, 101)));
    BOOST_REQUIRE(!cut.has(rp(0, 8, 0)));
    BOOST_REQUIRE(cut.has(rp(1, 8, 1000)));
    BOOST_REQUIRE(!cut.has(rp(1, 10, 0)));
    // This shard existed only before the cut, with lower segment ids, or only
    // after it, with higher ones.
    BOOST_REQUIRE(cut.has(rp(2, 9, 1000000)));
    BOOST_REQUIRE(!cut.has(rp(2, 10, 0)));
    // A node that joined the cluster later.
    BOOST_REQUIRE(!db::pitr::commitlog_cut().has(rp(0, 1, 0)));
}

BOOST_AUTO_TEST_SUITE_END()
