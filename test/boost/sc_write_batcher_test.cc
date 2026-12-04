/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <list>
#include <boost/test/unit_test.hpp>
#undef SEASTAR_TESTING_MAIN
#include <seastar/testing/thread_test_case.hh>
#include <seastar/core/abort_source.hh>
#include <seastar/util/later.hh>
#include <fmt/ranges.h>

#include "raft/raft.hh"
#include "service/strong_consistency/write_batcher.hh"
#include "idl/strong_consistency/state_machine.dist.hh"
#include "idl/strong_consistency/state_machine.dist.impl.hh"
#include "test/lib/simple_schema.hh"

namespace service::strong_consistency {

static std::ostream& operator<<(std::ostream& os, write_batcher::outcome value) {
    return os << static_cast<int>(value);
}

}

using namespace service::strong_consistency;
using outcome = write_batcher::outcome;

namespace {

// A raft group whose entries commit or fail when the test says so.
struct fake_group : public write_batcher::group {
    bool leader = true;
    api::timestamp_type last_ts = 0;
    struct entry {
        write_batch batch;
        promise<> done;
    };
    std::list<entry> entries;
    bool fail_timestamps = false;
    bool fail_appends = false;

    std::optional<api::timestamp_type> next_timestamp() override {
        if (fail_timestamps) {
            throw std::runtime_error("no timestamp");
        }
        if (!leader) {
            return std::nullopt;
        }
        return ++last_ts;
    }
    future<> append(write_batch batch) override {
        if (fail_appends) {
            throw std::runtime_error("append failed");
        }
        auto& added = entries.emplace_back(entry{std::move(batch), promise<>()});
        return added.done.get_future();
    }
    entry& nth(size_t i) {
        BOOST_REQUIRE_LT(i, entries.size());
        return *std::next(entries.begin(), i);
    }
};

// Writes of one partition each, named by their number; records the timestamp each got.
struct test_writes {
    simple_schema test_schema;
    std::list<write_batcher::mutation_gen> gens;
    std::list<abort_source> aborts;
    std::vector<std::optional<api::timestamp_type>> stamps;
    std::vector<future<outcome>> results;

    // Starts write `index` (the next one) with a `value_size` byte value. write() runs until it
    // yields or waits, so it has queued the write when this returns. A write at a free slot is
    // appended after its yield, see start_settled().
    size_t start(write_batcher& batcher, fake_group& group, const write_batcher::limits& limits, size_t value_size = 1) {
        const auto index = stamps.size();
        stamps.emplace_back();
        auto& gen = gens.emplace_back([this, index, value_size] (api::timestamp_type timestamp) {
            stamps[index] = timestamp;
            auto mut = test_schema.new_mutation(format("w{}", index));
            test_schema.add_row(mut, test_schema.make_ckey("c"), sstring(value_size, 'v'), timestamp);
            return mut;
        });
        results.push_back(batcher.write(group, gen, limits, aborts.emplace_back()));
        return index;
    }

    // Starts the next write and lets its yield end, so a write at a free slot is in flight.
    size_t start_settled(write_batcher& batcher, fake_group& group, const write_batcher::limits& limits, size_t value_size = 1);

    abort_source& abort_of(size_t index) {
        return *std::next(aborts.begin(), index);
    }

    // The write numbers in `batch`, in order.
    std::vector<size_t> ids(const write_batch& batch) {
        std::vector<size_t> ret;
        for (const auto& frozen : batch.mutations) {
            std::optional<size_t> id;
            for (size_t index = 0; index < stamps.size(); ++index) {
                if (frozen.key().equal(*test_schema.schema(), test_schema.make_pkey(format("w{}", index)).key())) {
                    id = index;
                }
            }
            BOOST_REQUIRE(id);
            ret.push_back(*id);
        }
        return ret;
    }
};

const write_batcher::limits default_limits{.max_in_flight = 1, .max_writes = 256, .max_bytes = 64 * 1024};

// Lets the continuations of a committed entry run, and the coordinators they wake.
void settle() {
    for (int i = 0; i < 10; ++i) {
        seastar::yield().get();
    }
}

size_t test_writes::start_settled(write_batcher& batcher, fake_group& group, const write_batcher::limits& limits, size_t value_size) {
    const auto index = start(batcher, group, limits, value_size);
    settle();
    return index;
}

using ids = std::vector<size_t>;

void require_ids(test_writes& writes, const write_batch& batch, ids want) {
    const auto got = writes.ids(batch);
    BOOST_REQUIRE_MESSAGE(got == want, fmt::format("batch has writes {}, expected {}", got, want));
}

}

BOOST_AUTO_TEST_SUITE(sc_write_batcher_test)

// The first write is appended after its yield, alone. The writes arriving while its entry
// is in flight queue, and form the next entry; each gets a timestamp in log order.
SEASTAR_THREAD_TEST_CASE(test_writes_queued_behind_an_entry_form_one_batch) {
    auto batcher = make_lw_shared<write_batcher>();
    fake_group group;
    test_writes writes;
    writes.start_settled(*batcher, group, default_limits);
    BOOST_REQUIRE_EQUAL(group.entries.size(), 1);
    for (int i = 0; i < 3; ++i) {
        writes.start(*batcher, group, default_limits);
    }
    BOOST_REQUIRE_EQUAL(group.entries.size(), 1);
    BOOST_REQUIRE_EQUAL(batcher->queued(), 3);
    BOOST_REQUIRE(!writes.stamps[1]);

    group.nth(0).done.set_value();
    settle();
    BOOST_REQUIRE_EQUAL(writes.results[0].get(), outcome::committed);
    BOOST_REQUIRE_EQUAL(group.entries.size(), 2);
    require_ids(writes, group.nth(1).batch, {1, 2, 3});
    BOOST_REQUIRE_EQUAL(batcher->queued(), 0);
    for (size_t index = 1; index < writes.stamps.size(); ++index) {
        BOOST_REQUIRE_LT(*writes.stamps[index - 1], *writes.stamps[index]);
    }

    group.nth(1).done.set_value();
    settle();
    for (size_t index = 1; index < 4; ++index) {
        BOOST_REQUIRE_EQUAL(writes.results[index].get(), outcome::committed);
    }
    BOOST_REQUIRE_EQUAL(batcher->in_flight(), 0);
}

SEASTAR_THREAD_TEST_CASE(test_max_in_flight_entries) {
    auto batcher = make_lw_shared<write_batcher>();
    fake_group group;
    test_writes writes;
    auto limits = default_limits;
    limits.max_in_flight = 2;
    writes.start_settled(*batcher, group, limits);
    writes.start_settled(*batcher, group, limits);
    writes.start(*batcher, group, limits);
    BOOST_REQUIRE_EQUAL(group.entries.size(), 2);
    BOOST_REQUIRE_EQUAL(batcher->in_flight(), 2);
    BOOST_REQUIRE_EQUAL(batcher->queued(), 1);

    group.nth(1).done.set_value();
    settle();
    BOOST_REQUIRE_EQUAL(group.entries.size(), 3);
    require_ids(writes, group.nth(2).batch, {2});
    group.nth(0).done.set_value();
    group.nth(2).done.set_value();
    settle();
    for (auto& result : writes.results) {
        BOOST_REQUIRE_EQUAL(result.get(), outcome::committed);
    }
}

SEASTAR_THREAD_TEST_CASE(test_max_writes_splits_the_queue) {
    auto batcher = make_lw_shared<write_batcher>();
    fake_group group;
    test_writes writes;
    auto limits = default_limits;
    limits.max_writes = 2;
    writes.start_settled(*batcher, group, limits);
    for (int i = 0; i < 5; ++i) {
        writes.start(*batcher, group, limits);
    }
    require_ids(writes, group.nth(0).batch, {0});
    for (size_t entry_index = 0; entry_index < 3; ++entry_index) {
        group.nth(entry_index).done.set_value();
        settle();
    }
    BOOST_REQUIRE_EQUAL(group.entries.size(), 4);
    require_ids(writes, group.nth(1).batch, {1, 2});
    require_ids(writes, group.nth(2).batch, {3, 4});
    require_ids(writes, group.nth(3).batch, {5});
    group.nth(3).done.set_value();
    settle();
    for (auto& result : writes.results) {
        BOOST_REQUIRE_EQUAL(result.get(), outcome::committed);
    }
}

// A write that would take a batch over max_bytes is appended as its own entry right after
// it, with a later timestamp, even though that takes one entry more than max_in_flight.
SEASTAR_THREAD_TEST_CASE(test_write_over_max_bytes_gets_its_own_entry) {
    auto batcher = make_lw_shared<write_batcher>();
    fake_group group;
    test_writes writes;
    auto limits = default_limits;
    limits.max_bytes = 4096;
    writes.start_settled(*batcher, group, limits);
    writes.start(*batcher, group, limits);
    writes.start(*batcher, group, limits, 8192);
    writes.start(*batcher, group, limits);
    group.nth(0).done.set_value();
    settle();
    BOOST_REQUIRE_EQUAL(group.entries.size(), 3);
    require_ids(writes, group.nth(1).batch, {1});
    require_ids(writes, group.nth(2).batch, {2});
    BOOST_REQUIRE_EQUAL(batcher->in_flight(), 2);
    BOOST_REQUIRE_EQUAL(batcher->queued(), 1);
    BOOST_REQUIRE(!writes.stamps[3]);

    group.nth(1).done.set_value();
    settle();
    // Still one entry over the limit in flight.
    BOOST_REQUIRE_EQUAL(group.entries.size(), 3);
    group.nth(2).done.set_value();
    settle();
    require_ids(writes, group.nth(3).batch, {3});
    group.nth(3).done.set_value();
    settle();
    for (auto& result : writes.results) {
        BOOST_REQUIRE_EQUAL(result.get(), outcome::committed);
    }
}

// A write aborted while queued is never generated nor appended; the queue goes on without it.
SEASTAR_THREAD_TEST_CASE(test_abort_while_queued) {
    auto batcher = make_lw_shared<write_batcher>();
    fake_group group;
    test_writes writes;
    writes.start_settled(*batcher, group, default_limits);
    writes.start(*batcher, group, default_limits);
    writes.start(*batcher, group, default_limits);
    writes.abort_of(1).request_abort();
    BOOST_REQUIRE_EQUAL(batcher->queued(), 1);
    BOOST_REQUIRE_THROW(writes.results[1].get(), raft::request_aborted);

    group.nth(0).done.set_value();
    settle();
    require_ids(writes, group.nth(1).batch, {2});
    BOOST_REQUIRE(!writes.stamps[1]);
    group.nth(1).done.set_value();
    settle();
    BOOST_REQUIRE_EQUAL(writes.results[0].get(), outcome::committed);
    BOOST_REQUIRE_EQUAL(writes.results[2].get(), outcome::committed);
}

// An abort of the first queued write around the commit that wakes it does not stop the
// queue. The task order is shuffled in debug mode, so the abort may come before the wake-up,
// after it, or after the write was appended; the write behind it is appended in each case.
SEASTAR_THREAD_TEST_CASE(test_abort_of_the_woken_write) {
    auto batcher = make_lw_shared<write_batcher>();
    fake_group group;
    test_writes writes;
    writes.start_settled(*batcher, group, default_limits);
    writes.start(*batcher, group, default_limits);
    writes.start(*batcher, group, default_limits);
    group.nth(0).done.set_value();
    // Without shuffling, the commit has woken write 1 here, and write 1 has not run yet.
    seastar::yield().get();
    writes.abort_of(1).request_abort();
    settle();
    BOOST_REQUIRE_EQUAL(writes.results[0].get(), outcome::committed);
    BOOST_REQUIRE_THROW(writes.results[1].get(), raft::request_aborted);
    BOOST_REQUIRE_EQUAL(group.entries.size(), 2);
    BOOST_REQUIRE_EQUAL(batcher->queued(), 0);
    if (writes.stamps[1]) {
        require_ids(writes, group.nth(1).batch, {1, 2});
    } else {
        require_ids(writes, group.nth(1).batch, {2});
    }
    group.nth(1).done.set_value();
    settle();
    BOOST_REQUIRE_EQUAL(writes.results[2].get(), outcome::committed);
    BOOST_REQUIRE_EQUAL(batcher->in_flight(), 0);
}

// An abort after the write was appended ends the wait, while its entry stays in flight.
SEASTAR_THREAD_TEST_CASE(test_abort_after_append) {
    auto batcher = make_lw_shared<write_batcher>();
    fake_group group;
    test_writes writes;
    writes.start_settled(*batcher, group, default_limits);
    writes.abort_of(0).request_abort();
    BOOST_REQUIRE_THROW(writes.results[0].get(), raft::request_aborted);
    BOOST_REQUIRE_EQUAL(batcher->in_flight(), 1);

    // The writes queued behind the entry wait for its commit.
    writes.start(*batcher, group, default_limits);
    BOOST_REQUIRE_EQUAL(group.entries.size(), 1);
    group.nth(0).done.set_value();
    settle();
    require_ids(writes, group.nth(1).batch, {1});
    group.nth(1).done.set_value();
    settle();
    BOOST_REQUIRE_EQUAL(writes.results[1].get(), outcome::committed);
}

// Lost leadership sends every queued write back to its coordinator, without a timestamp.
SEASTAR_THREAD_TEST_CASE(test_lost_leadership_while_queued) {
    auto batcher = make_lw_shared<write_batcher>();
    fake_group group;
    test_writes writes;
    writes.start_settled(*batcher, group, default_limits);
    writes.start(*batcher, group, default_limits);
    writes.start(*batcher, group, default_limits);
    group.leader = false;
    group.nth(0).done.set_value();
    settle();
    BOOST_REQUIRE_EQUAL(writes.results[0].get(), outcome::committed);
    BOOST_REQUIRE_EQUAL(writes.results[1].get(), outcome::retry_lost_leadership);
    BOOST_REQUIRE_EQUAL(writes.results[2].get(), outcome::retry_lost_leadership);
    BOOST_REQUIRE(!writes.stamps[1] && !writes.stamps[2]);
    BOOST_REQUIRE_EQUAL(group.entries.size(), 1);
    BOOST_REQUIRE_EQUAL(batcher->queued(), 0);
}

// A failed entry shares its fate: every write in it retries or fails with the same error,
// and the queue behind it goes on.
SEASTAR_THREAD_TEST_CASE(test_failed_entry_fails_all_its_writes) {
    auto batcher = make_lw_shared<write_batcher>();
    fake_group group;
    test_writes writes;
    writes.start_settled(*batcher, group, default_limits);
    writes.start(*batcher, group, default_limits);
    writes.start(*batcher, group, default_limits);
    group.nth(0).done.set_value();
    settle();
    require_ids(writes, group.nth(1).batch, {1, 2});
    writes.start(*batcher, group, default_limits);
    writes.start(*batcher, group, default_limits);
    group.nth(1).done.set_exception(raft::not_a_leader(raft::server_id::create_random_id()));
    settle();
    BOOST_REQUIRE_EQUAL(writes.results[1].get(), outcome::retry_not_a_leader);
    BOOST_REQUIRE_EQUAL(writes.results[2].get(), outcome::retry_not_a_leader);

    require_ids(writes, group.nth(2).batch, {3, 4});
    writes.start(*batcher, group, default_limits);
    writes.start(*batcher, group, default_limits);
    group.nth(2).done.set_exception(raft::dropped_entry());
    settle();
    BOOST_REQUIRE_EQUAL(writes.results[3].get(), outcome::retry_dropped_entry);
    BOOST_REQUIRE_EQUAL(writes.results[4].get(), outcome::retry_dropped_entry);

    require_ids(writes, group.nth(3).batch, {5, 6});
    group.nth(3).done.set_exception(raft::commit_status_unknown());
    settle();
    BOOST_REQUIRE_THROW(writes.results[5].get(), raft::commit_status_unknown);
    BOOST_REQUIRE_THROW(writes.results[6].get(), raft::commit_status_unknown);
    BOOST_REQUIRE_EQUAL(batcher->in_flight(), 0);
}

// A generator that throws fails its own write only.
SEASTAR_THREAD_TEST_CASE(test_failing_generator_fails_its_write_only) {
    auto batcher = make_lw_shared<write_batcher>();
    fake_group group;
    test_writes writes;
    writes.start_settled(*batcher, group, default_limits);
    writes.start(*batcher, group, default_limits);
    write_batcher::mutation_gen failing = [] (api::timestamp_type) -> mutation {
        throw std::runtime_error("generator failed");
    };
    abort_source as;
    auto failed = batcher->write(group, failing, default_limits, as);
    writes.start(*batcher, group, default_limits);
    group.nth(0).done.set_value();
    settle();
    require_ids(writes, group.nth(1).batch, {1, 2});
    BOOST_REQUIRE_THROW(failed.get(), std::runtime_error);
    group.nth(1).done.set_value();
    settle();
    BOOST_REQUIRE_EQUAL(writes.results[1].get(), outcome::committed);
    BOOST_REQUIRE_EQUAL(writes.results[2].get(), outcome::committed);
}

// An append that throws fails the writes of its entry, and frees its slot.
SEASTAR_THREAD_TEST_CASE(test_append_that_throws_fails_its_writes) {
    auto batcher = make_lw_shared<write_batcher>();
    fake_group group;
    test_writes writes;
    group.fail_appends = true;
    writes.start(*batcher, group, default_limits);
    writes.start(*batcher, group, default_limits);
    settle();
    BOOST_REQUIRE_THROW(writes.results[0].get(), std::runtime_error);
    BOOST_REQUIRE_THROW(writes.results[1].get(), std::runtime_error);
    BOOST_REQUIRE_EQUAL(group.entries.size(), 0);
    BOOST_REQUIRE_EQUAL(batcher->in_flight(), 0);

    group.fail_appends = false;
    writes.start_settled(*batcher, group, default_limits);
    require_ids(writes, group.nth(0).batch, {2});
    group.nth(0).done.set_value();
    settle();
    BOOST_REQUIRE_EQUAL(writes.results[2].get(), outcome::committed);
}

// A flush that fails before it appends anything fails every queued write. With no entry
// in flight, no commit would wake a write left in the queue.
SEASTAR_THREAD_TEST_CASE(test_failed_flush_fails_the_queue) {
    auto batcher = make_lw_shared<write_batcher>();
    fake_group group;
    test_writes writes;
    writes.start_settled(*batcher, group, default_limits);
    writes.start(*batcher, group, default_limits);
    writes.start(*batcher, group, default_limits);
    BOOST_REQUIRE_EQUAL(batcher->queued(), 2);
    group.fail_timestamps = true;
    group.nth(0).done.set_value();
    settle();
    BOOST_REQUIRE_EQUAL(writes.results[0].get(), outcome::committed);
    BOOST_REQUIRE(writes.results[1].available() && writes.results[2].available());
    BOOST_REQUIRE_THROW(writes.results[1].get(), std::runtime_error);
    BOOST_REQUIRE_THROW(writes.results[2].get(), std::runtime_error);
    BOOST_REQUIRE_EQUAL(batcher->queued(), 0);
    BOOST_REQUIRE_EQUAL(batcher->in_flight(), 0);
    BOOST_REQUIRE_EQUAL(group.entries.size(), 1);
}

// A write at a free slot yields once before it is appended; the writes arriving during the
// yield share its entry, in arrival and timestamp order.
SEASTAR_THREAD_TEST_CASE(test_writes_arriving_during_the_yield_join_the_entry) {
    auto batcher = make_lw_shared<write_batcher>();
    fake_group group;
    test_writes writes;
    for (int i = 0; i < 3; ++i) {
        writes.start(*batcher, group, default_limits);
    }
    BOOST_REQUIRE_EQUAL(group.entries.size(), 0);
    BOOST_REQUIRE_EQUAL(batcher->queued(), 3);
    settle();
    BOOST_REQUIRE_EQUAL(group.entries.size(), 1);
    require_ids(writes, group.nth(0).batch, {0, 1, 2});
    BOOST_REQUIRE_LT(*writes.stamps[0], *writes.stamps[1]);
    BOOST_REQUIRE_LT(*writes.stamps[1], *writes.stamps[2]);
    group.nth(0).done.set_value();
    settle();
    for (auto& result : writes.results) {
        BOOST_REQUIRE_EQUAL(result.get(), outcome::committed);
    }
}

// A write alone at an idle group is still appended, after its yield.
SEASTAR_THREAD_TEST_CASE(test_lone_write_is_appended_after_its_yield) {
    auto batcher = make_lw_shared<write_batcher>();
    fake_group group;
    test_writes writes;
    writes.start(*batcher, group, default_limits);
    BOOST_REQUIRE_EQUAL(group.entries.size(), 0);
    settle();
    BOOST_REQUIRE_EQUAL(group.entries.size(), 1);
    require_ids(writes, group.nth(0).batch, {0});
    group.nth(0).done.set_value();
    settle();
    BOOST_REQUIRE_EQUAL(writes.results[0].get(), outcome::committed);
}

// A write aborted during its yield is never appended. The writes that queued behind it
// are appended after their own yields.
SEASTAR_THREAD_TEST_CASE(test_abort_during_the_yield) {
    auto batcher = make_lw_shared<write_batcher>();
    fake_group group;
    test_writes writes;
    for (int i = 0; i < 3; ++i) {
        writes.start(*batcher, group, default_limits);
    }
    writes.abort_of(0).request_abort();
    settle();
    BOOST_REQUIRE_EQUAL(group.entries.size(), 1);
    require_ids(writes, group.nth(0).batch, {1, 2});
    BOOST_REQUIRE(!writes.stamps[0]);
    BOOST_REQUIRE_THROW(writes.results[0].get(), raft::request_aborted);
    group.nth(0).done.set_value();
    settle();
    BOOST_REQUIRE_EQUAL(writes.results[1].get(), outcome::committed);
    BOOST_REQUIRE_EQUAL(writes.results[2].get(), outcome::committed);
}

SEASTAR_THREAD_TEST_CASE(test_abort_of_a_lone_write_during_the_yield) {
    auto batcher = make_lw_shared<write_batcher>();
    fake_group group;
    test_writes writes;
    writes.start(*batcher, group, default_limits);
    writes.abort_of(0).request_abort();
    settle();
    BOOST_REQUIRE_THROW(writes.results[0].get(), raft::request_aborted);
    BOOST_REQUIRE_EQUAL(group.entries.size(), 0);
    BOOST_REQUIRE_EQUAL(batcher->queued(), 0);
    BOOST_REQUIRE(!writes.stamps[0]);
}

// Leadership lost during the yield sends the writes back before any is appended.
SEASTAR_THREAD_TEST_CASE(test_lost_leadership_during_the_yield) {
    auto batcher = make_lw_shared<write_batcher>();
    fake_group group;
    test_writes writes;
    writes.start(*batcher, group, default_limits);
    writes.start(*batcher, group, default_limits);
    group.leader = false;
    settle();
    BOOST_REQUIRE_EQUAL(writes.results[0].get(), outcome::retry_lost_leadership);
    BOOST_REQUIRE_EQUAL(writes.results[1].get(), outcome::retry_lost_leadership);
    BOOST_REQUIRE_EQUAL(group.entries.size(), 0);
    BOOST_REQUIRE(!writes.stamps[0] && !writes.stamps[1]);
}

// Below max_in_flight, writes are appended without waiting for a commit; at max_in_flight
// they queue and form one entry when an entry commits.
SEASTAR_THREAD_TEST_CASE(test_writes_below_the_cap_go_out_and_the_cap_merges) {
    auto batcher = make_lw_shared<write_batcher>();
    fake_group group;
    test_writes writes;
    auto limits = default_limits;
    limits.max_in_flight = 2;
    writes.start_settled(*batcher, group, limits);
    writes.start(*batcher, group, limits);
    writes.start(*batcher, group, limits);
    settle();
    BOOST_REQUIRE_EQUAL(group.entries.size(), 2);
    require_ids(writes, group.nth(1).batch, {1, 2});
    BOOST_REQUIRE_EQUAL(batcher->in_flight(), 2);

    for (int i = 0; i < 5; ++i) {
        writes.start(*batcher, group, limits);
    }
    settle();
    BOOST_REQUIRE_EQUAL(group.entries.size(), 2);
    BOOST_REQUIRE_EQUAL(batcher->queued(), 5);
    group.nth(0).done.set_value();
    settle();
    BOOST_REQUIRE_EQUAL(group.entries.size(), 3);
    require_ids(writes, group.nth(2).batch, {3, 4, 5, 6, 7});
    group.nth(1).done.set_value();
    group.nth(2).done.set_value();
    settle();
    for (auto& result : writes.results) {
        BOOST_REQUIRE_EQUAL(result.get(), outcome::committed);
    }
}

// An entry that commits while a write at a free slot yields asks that write to flush too;
// the write is still appended once.
SEASTAR_THREAD_TEST_CASE(test_commit_during_the_yield) {
    auto batcher = make_lw_shared<write_batcher>();
    fake_group group;
    test_writes writes;
    auto limits = default_limits;
    limits.max_in_flight = 2;
    writes.start_settled(*batcher, group, limits);
    writes.start(*batcher, group, limits);
    group.nth(0).done.set_value();
    settle();
    BOOST_REQUIRE_EQUAL(group.entries.size(), 2);
    require_ids(writes, group.nth(1).batch, {1});
    BOOST_REQUIRE_EQUAL(batcher->queued(), 0);
    group.nth(1).done.set_value();
    settle();
    BOOST_REQUIRE_EQUAL(writes.results[0].get(), outcome::committed);
    BOOST_REQUIRE_EQUAL(writes.results[1].get(), outcome::committed);
    BOOST_REQUIRE_EQUAL(group.entries.size(), 2);
}

// max_in_flight is live-updatable: writes started with different limits all end up in
// exactly one entry and commit.
SEASTAR_THREAD_TEST_CASE(test_max_in_flight_live_update) {
    auto batcher = make_lw_shared<write_batcher>();
    fake_group group;
    test_writes writes;
    auto raised = default_limits;
    raised.max_in_flight = 3;
    writes.start_settled(*batcher, group, default_limits);
    writes.start(*batcher, group, raised);
    writes.start(*batcher, group, raised);
    settle();
    BOOST_REQUIRE_EQUAL(group.entries.size(), 2);
    require_ids(writes, group.nth(1).batch, {1, 2});

    // Lowered back to 1 with two entries in flight: the write waits for both to commit.
    writes.start(*batcher, group, default_limits);
    group.nth(0).done.set_value();
    settle();
    BOOST_REQUIRE_EQUAL(group.entries.size(), 2);
    group.nth(1).done.set_value();
    settle();
    BOOST_REQUIRE_EQUAL(group.entries.size(), 3);
    require_ids(writes, group.nth(2).batch, {3});
    group.nth(2).done.set_value();
    settle();
    for (auto& result : writes.results) {
        BOOST_REQUIRE_EQUAL(result.get(), outcome::committed);
    }
}

// The serialized framing of a write in a write_batch stays within per_write_overhead, so
// a batch within max_bytes stays within the raft command size limit.
SEASTAR_THREAD_TEST_CASE(test_per_write_overhead_bounds_the_framing) {
    simple_schema test_schema;
    write_batch batch;
    size_t bytes = 0;
    for (int i = 0; i < 100; ++i) {
        auto mut = test_schema.new_mutation(format("w{}", i));
        test_schema.add_row(mut, test_schema.make_ckey("c"), sstring(i, 'v'), 1);
        batch.mutations.push_back(freeze(mut));
        bytes += batch.mutations.back().representation().size() + write_batcher::per_write_overhead;
    }
    raft::command cmd;
    ser::serialize(cmd, raft_command{.change = std::move(batch)});
    // The few bytes of the command, the variant and the vector themselves.
    BOOST_REQUIRE_LE(cmd.size(), bytes + 64);
}

BOOST_AUTO_TEST_SUITE_END()
