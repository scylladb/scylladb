/*
 * Copyright (C) 2020-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <seastar/testing/test_case.hh>
#include <seastar/testing/on_internal_error.hh>
#include <array>
#include <deque>
#include <unordered_set>
#include <ranges>
#include <seastar/core/coroutine.hh>
#include <seastar/core/smp.hh>

#include "db/config.hh"
#include "raft/raft.hh"
#include "utils/UUID_gen.hh"

#include "test/lib/random_utils.hh"
#include "test/lib/log.hh"

#include "service/raft/raft_sys_table_storage.hh"
#include "service/strong_consistency/raft_commitlog.hh"
#include "service/strong_consistency/raft_groups_storage.hh"
#include "db/commitlog/commitlog.hh"
#include "dht/fixed_shard.hh"

#include "test/lib/cql_test_env.hh"
#include "cql3/query_processor.hh"
#include "transport/messages/result_message.hh"
#include "cql3/untyped_result_set.hh"
#include "replica/database.hh"
#include "db/system_keyspace.hh"

#include "gms/inet_address_serializer.hh"

#include "locator/tablets.hh"
#include "locator/token_metadata.hh"
#include "mutation/mutation.hh"
#include "service/migration_manager.hh"
#include "service/strong_consistency/raft_resize_tracker.hh"
#include "service/strong_consistency/state_machine.hh"
#include "idl/strong_consistency/state_machine.dist.hh"
#include "idl/strong_consistency/state_machine.dist.impl.hh"

namespace raft{

// these operators provided exclusively for testing purposes

static bool operator==(const configuration& lhs, const configuration& rhs) {
    return lhs.current == rhs.current && lhs.previous == rhs.previous;
}

static bool operator==(const snapshot_descriptor& lhs, const snapshot_descriptor& rhs) {
    return lhs.idx == rhs.idx &&
        lhs.term == rhs.term &&
        lhs.config == rhs.config &&
        lhs.id == rhs.id;
}

static bool operator==(const log_entry::dummy&, const log_entry::dummy&) {
    return true;
}

static bool operator==(const log_entry& lhs, const log_entry& rhs) {
    return lhs.term == rhs.term &&
        lhs.idx == rhs.idx &&
        lhs.data == rhs.data;
}

} // namespace raft

using namespace service::strong_consistency;

static raft::group_id gid{utils::UUID_gen::min_time_UUID()};
static constexpr shard_id test_shard = 0;

// Create a randomized test log to harden Raft storage tests.
// Randomizes: length (min_entries..max_entries, default 0..20), first index,
// entry types (command/configuration/dummy), command payloads, configuration
// member counts, and terms (monotonically non-decreasing).
//
// Empty logs and logs missing some entry types are intentional — they
// exercise corner cases that are also valid real-world states.
//
// To reproduce a failure, pass --random-seed=<N> printed by the test runner.
// server_id values inside configuration entries are derived from tests::random
// so the same seed always produces the identical log.
static std::vector<raft::log_entry_ptr> create_test_log(size_t min_entries = 0, size_t max_entries = 20) {
    SCYLLA_ASSERT(min_entries <= max_entries);

    uint64_t first_idx = tests::random::get_int<uint64_t>(1, 1000);

    // Helper: build one configuration entry (data only, no idx/term yet).
    auto make_config_data = []() -> raft::configuration {
        int num_members = tests::random::get_int(1, 5);
        raft::config_member_set members;
        for (int m = 0; m < num_members; ++m) {
            members.emplace(raft::config_member{
                raft::server_address{
                    raft::server_id{utils::UUID(
                        tests::random::get_int<uint64_t>(),
                        tests::random::get_int<uint64_t>())},
                    {}},
                raft::is_voter::yes});
        }
        return raft::configuration{std::move(members)};
    };

    // Helper: build one command entry (data only).
    auto make_cmd_data = []() -> raft::command {
        raft::command cmd;
        ser::serialize(cmd, tests::random::get_int(0, 100000));
        return cmd;
    };

    size_t count = tests::random::get_int(min_entries, max_entries);

    using data_t = std::variant<raft::command, raft::configuration, raft::log_entry::dummy>;
    std::vector<data_t> data_vec;
    data_vec.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        switch (tests::random::get_int(0, 2)) {
        case 0: data_vec.push_back(make_cmd_data());          break;
        case 1: data_vec.push_back(make_config_data());       break;
        case 2: data_vec.push_back(raft::log_entry::dummy()); break;
        }
    }

    // Assign monotonically non-decreasing terms and contiguous indices.
    std::vector<raft::log_entry_ptr> entries;
    entries.reserve(data_vec.size());
    uint64_t term = 1;
    for (size_t i = 0; i < data_vec.size(); ++i) {
        term += tests::random::get_int(0, 3);
        entries.push_back(make_lw_shared(raft::log_entry{
            .term = raft::term_t(term),
            .idx  = raft::index_t(first_idx + i),
            .data = std::move(data_vec[i])}));
    }

    // Log generated entries to aid reproduction: rerun with same --random-seed=<N>.
    testlog.info("create_test_log: {} entries, first_idx={}", entries.size(), first_idx);
    for (const auto& e : entries) {
        const char* type = std::holds_alternative<raft::command>(e->data)       ? "command"
                         : std::holds_alternative<raft::configuration>(e->data) ? "configuration"
                         :                                                         "dummy";
        testlog.info("  idx={} term={} type={}", e->idx, e->term, type);
    }

    return entries;
}

// Factory functions to create storage instances with uniform interface
static service::raft_sys_table_storage make_sys_table_storage(cql_test_env& env, raft::group_id group_id) {
    return service::raft_sys_table_storage(env.local_qp(), group_id, raft::server_id::create_random_id());
}

static raft_groups_storage make_groups_storage(cql_test_env& env, raft::group_id group_id) {
    return raft_groups_storage(env.local_qp(), env.local_db(), group_id, raft::server_id::create_random_id(), test_shard,
            *env.local_db().commitlog(), table_id(utils::UUID_gen::get_time_UUID()), {});
}

static future<> do_with_cql_env_strongly_consistent(std::function<future<>(cql_test_env&)> func) {
    auto db_cfg_ptr = make_shared<db::config>();
    auto& db_cfg = *db_cfg_ptr;
    db_cfg.experimental_features({db::experimental_features_t::feature::STRONGLY_CONSISTENT_TABLES});
    return do_with_cql_env(std::move(func), std::move(db_cfg_ptr));
}

// A log of nothing but command entries, for tests where a configuration entry would
// change what a release persists.
static std::vector<raft::log_entry_ptr> create_test_command_log(size_t count) {
    std::vector<raft::log_entry_ptr> entries;
    for (uint64_t i = 1; i <= count; ++i) {
        raft::command cmd;
        ser::serialize(cmd, int32_t(i));
        entries.push_back(make_lw_shared<raft::log_entry>(
                raft::log_entry{.term = raft::term_t(1), .idx = raft::index_t(i), .data = std::move(cmd)}));
    }
    return entries;
}

// Same, with small commitlog segments so that a group's entries span several
// segments, and so several records, without writing 64MB.
static future<> do_with_cql_env_small_segments(std::function<future<>(cql_test_env&)> func) {
    auto db_cfg_ptr = make_shared<db::config>();
    auto& db_cfg = *db_cfg_ptr;
    db_cfg.experimental_features({db::experimental_features_t::feature::STRONGLY_CONSISTENT_TABLES});
    db_cfg.commitlog_segment_size_in_mb(1);
    return do_with_cql_env(std::move(func), std::move(db_cfg_ptr));
}

// A command entry padded to `payload` bytes, for filling commitlog segments.
static raft::log_entry_ptr make_command_entry_sized(raft::term_t term, raft::index_t idx, size_t payload) {
    raft::command cmd;
    ser::serialize(cmd, int32_t(idx.value()));
    ser::serialize(cmd, bytes(bytes::initialized_later(), payload));
    return make_lw_shared<raft::log_entry>(
            raft::log_entry{.term = term, .idx = idx, .data = std::move(cmd)});
}

static raft::log_entry_ptr make_command_entry(raft::term_t term, raft::index_t idx) {
    raft::command cmd;
    ser::serialize(cmd, int32_t(idx.value()));
    return make_lw_shared<raft::log_entry>(
            raft::log_entry{.term = term, .idx = idx, .data = std::move(cmd)});
}

static raft::log_entry_ptr make_config_entry(raft::term_t term, raft::index_t idx, raft::configuration config) {
    return make_lw_shared<raft::log_entry>(
            raft::log_entry{.term = term, .idx = idx, .data = std::move(config)});
}

static raft::log_entry_ptr make_dummy_entry(raft::term_t term, raft::index_t idx) {
    return make_lw_shared<raft::log_entry>(
            raft::log_entry{.term = term, .idx = idx, .data = raft::log_entry::dummy{}});
}

// A configuration of one voter with a random id, so that two of them never compare equal.
static raft::configuration make_single_voter_config() {
    raft::config_member srv{raft::server_address{
            raft::server_id::create_random_id(), {}
        }, raft::is_voter::yes};
    return raft::configuration({std::move(srv)});
}

// A flush-round position naming every segment, for tests where the round is not the subject.
static db::replay_position round_past_every_segment() {
    return db::replay_position(
            std::numeric_limits<db::segment_id_type>::max(), std::numeric_limits<db::position_type>::max());
}

// The vote and the bootstrap row reach disk through CQL, and raft acts on a vote
// as soon as the store resolves. Without this flag the write returns before the
// commitlog sync, so a crash can lose a vote the node already cast and let it
// vote twice in one term (SCYLLADB-3828).
SEASTAR_TEST_CASE(test_groups_table_waits_for_the_commitlog_sync) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env&) -> future<> {
        BOOST_REQUIRE(db::system_keyspace::raft_groups()->wait_for_sync_to_commitlog());
        co_return;
    });
}

// A command carrying one real mutation, encoded as the coordinator encodes it.
// apply() deserializes this shape to reach schema resolution.
static raft::log_entry_ptr make_mutation_entry(const schema_ptr& s, raft::term_t term,
        raft::index_t idx, int32_t pk, int32_t v) {
    mutation m(s, partition_key::from_single_value(*s, int32_type->decompose(pk)));
    const auto ck = clustering_key::make_empty();
    const auto ts = api::new_timestamp();
    m.set_clustered_cell(ck, to_bytes("v"), data_value(v), ts);
    m.partition().clustered_row(*s, ck).apply(row_marker(ts));
    raft::command cmd;
    ser::serialize(cmd, service::strong_consistency::raft_command{
            .change = service::strong_consistency::write_mutation{.mutation = freeze(m)}});
    return make_lw_shared<raft::log_entry>(
            raft::log_entry{.term = term, .idx = idx, .data = std::move(cmd)});
}

// Do everything a record waits for before it can be released: commit, apply, close.
static future<> release_everything(raft_groups_storage& storage,
        const std::vector<raft::log_entry_ptr>& entries) {
    BOOST_REQUIRE(!entries.empty());
    for (const auto& entry : entries) {
        if (std::holds_alternative<raft::command>(entry->data)) {
            storage.note_applied(entry->idx);
        }
    }
    co_await storage.store_commit_idx(entries.back()->idx);
    storage.mark_segment_closed(db::replay_position(
            std::numeric_limits<db::segment_id_type>::max(), std::numeric_limits<db::position_type>::max()));
}

// Store command batches from index 1 on, committing and applying nothing, until two
// more segments are dirty than before the call, and return the entries. Only a closed
// segment is counted dirty, and the count covers every table of the shard, which is
// why the bound is relative. Needs the 1MB segments of do_with_cql_env_small_segments().
static future<std::vector<raft::log_entry_ptr>> store_until_two_more_dirty_segments(
        db::commitlog& cl, raft_groups_storage& storage) {
    const auto dirty_before = cl.get_num_dirty_segments();
    std::vector<raft::log_entry_ptr> entries;
    raft::index_t next_idx{1};
    do {
        std::vector<raft::log_entry_ptr> batch;
        for (int i = 0; i < 4; ++i) {
            batch.push_back(make_command_entry_sized(raft::term_t(1), next_idx, 64 * 1024));
            next_idx = next_idx + raft::index_t{1};
        }
        co_await storage.store_log_entries(batch);
        entries.insert(entries.end(), batch.begin(), batch.end());
        // A 1MB segment holds far fewer than this many 64KB entries.
        BOOST_REQUIRE_LT(next_idx.value(), 4096u);
    } while (cl.get_num_dirty_segments() < dirty_before + 2);
    co_return entries;
}

//
// Templated test implementations for common storage tests
//

template <typename StorageFactory>
future<> test_store_load_term_and_vote_impl(StorageFactory&& make_storage) {
    return do_with_cql_env_strongly_consistent([make_storage = std::forward<StorageFactory>(make_storage)] (cql_test_env& env) -> future<> {
        auto storage = make_storage(env, gid);

        raft::term_t vote_term(1);
        auto vote_id = raft::server_id::create_random_id();

        co_await storage.store_term_and_vote(vote_term, vote_id);
        auto persisted = co_await storage.load_term_and_vote();

        BOOST_CHECK_EQUAL(vote_term, persisted.first);
        BOOST_CHECK_EQUAL(vote_id, persisted.second);
    });
}

template <typename StorageFactory>
future<> test_store_load_snapshot_impl(StorageFactory&& make_storage) {
    return do_with_cql_env_strongly_consistent([make_storage = std::forward<StorageFactory>(make_storage)] (cql_test_env& env) -> future<> {
        auto storage = make_storage(env, gid);

        raft::term_t snp_term(1);
        raft::index_t snp_idx(1);
        raft::config_member srv{raft::server_address{
                raft::server_id::create_random_id(),
                ser::serialize_to_buffer<bytes>(gms::inet_address("localhost"))
            }, raft::is_voter::yes};
        raft::configuration snp_cfg({std::move(srv)});
        auto snp_id = raft::snapshot_id::create_random_id();

        raft::snapshot_descriptor snp{
            .idx = snp_idx,
            .term = snp_term,
            .config = std::move(snp_cfg),
            .id = std::move(snp_id)};

        // deliberately larger than log size to keep the log intact
        static constexpr size_t preserve_log_entries = 10;

        co_await storage.store_snapshot_descriptor(snp, preserve_log_entries);
        raft::snapshot_descriptor loaded_snp = co_await storage.load_snapshot_descriptor();

        BOOST_CHECK(snp == loaded_snp);
    });
}

template <typename StorageFactory>
future<> test_store_load_log_entries_impl(StorageFactory&& make_storage) {
    return do_with_cql_env_strongly_consistent([make_storage = std::forward<StorageFactory>(make_storage)] (cql_test_env& env) -> future<> {
        auto storage = make_storage(env, gid);

        // Empty-log round-trip: store nothing, load nothing.
        std::vector<raft::log_entry_ptr> empty_entries;
        co_await storage.store_log_entries(empty_entries);
        raft::log_entries loaded_empty = co_await storage.load_log();
        BOOST_CHECK_EQUAL(0u, loaded_empty.size());

        std::vector<raft::log_entry_ptr> entries = create_test_log();
        co_await storage.store_log_entries(entries);
        raft::log_entries loaded_entries = co_await storage.load_log();

        BOOST_CHECK_EQUAL(entries.size(), loaded_entries.size());
        for (size_t i = 0, end = entries.size(); i != end; ++i) {
            BOOST_CHECK(*entries[i] == *loaded_entries[i]);
        }
    });
}

template <typename StorageFactory>
future<> test_truncate_log_impl(StorageFactory&& make_storage) {
    return do_with_cql_env_strongly_consistent([make_storage = std::forward<StorageFactory>(make_storage)] (cql_test_env& env) -> future<> {
        auto storage = make_storage(env, gid);

        std::vector<raft::log_entry_ptr> entries = create_test_log(3, 20);
        co_await storage.store_log_entries(entries);
        // truncate the last entry from the log
        co_await storage.truncate_log(entries.back()->idx);

        raft::log_entries loaded_entries = co_await storage.load_log();
        BOOST_CHECK_EQUAL(loaded_entries.size(), entries.size() - 1);
        for (size_t i = 0, end = loaded_entries.size(); i != end; ++i) {
            BOOST_CHECK(*entries[i] == *loaded_entries[i]);
        }
    });
}

template <typename StorageFactory>
future<> test_store_snapshot_truncate_log_tail_impl(StorageFactory&& make_storage) {
    return do_with_cql_env_strongly_consistent([make_storage = std::forward<StorageFactory>(make_storage)] (cql_test_env& env) -> future<> {
        auto storage = make_storage(env, gid);

        std::vector<raft::log_entry_ptr> entries = create_test_log(3, 20);
        co_await storage.store_log_entries(entries);

        raft::term_t snp_term = entries.back()->term;
        raft::index_t snp_idx = entries.back()->idx;
        raft::config_member srv{raft::server_address{
                raft::server_id::create_random_id(),
                ser::serialize_to_buffer<bytes>(gms::inet_address("localhost"))
            }, raft::is_voter::yes};
        raft::configuration snp_cfg({std::move(srv)});
        auto snp_id = raft::snapshot_id::create_random_id();

        raft::snapshot_descriptor snp{
            .idx = snp_idx,
            .term = snp_term,
            .config = std::move(snp_cfg),
            .id = std::move(snp_id)};

        // leave the last 2 entries in the log after saving the snapshot
        static constexpr size_t preserve_log_entries = 2;

        co_await storage.store_snapshot_descriptor(snp, preserve_log_entries);
        raft::log_entries loaded_entries = co_await storage.load_log();
        BOOST_CHECK_EQUAL(loaded_entries.size(), preserve_log_entries);
        for (size_t i = 0, end = loaded_entries.size(); i != end; ++i) {
            BOOST_CHECK(*entries[entries.size() - preserve_log_entries + i] == *loaded_entries[i]);
        }
    });
}

template <typename StorageFactory>
future<> test_storage_bootstrap_impl(StorageFactory&& make_storage) {
    return do_with_cql_env_strongly_consistent([make_storage = std::forward<StorageFactory>(make_storage)] (cql_test_env& env) -> future<> {
        raft::group_id bootstrap_gid{utils::UUID_gen::get_time_UUID()};
        auto storage = make_storage(env, bootstrap_gid);

        raft::config_member srv1{raft::server_address{
                raft::server_id::create_random_id(), {}
            }, raft::is_voter::yes};
        raft::config_member srv2{raft::server_address{
                raft::server_id::create_random_id(), {}
            }, raft::is_voter::yes};
        raft::configuration initial_cfg({srv1, srv2});

        co_await storage.bootstrap(initial_cfg, false);

        auto snap = co_await storage.load_snapshot_descriptor();
        BOOST_CHECK(snap.id);
        BOOST_CHECK_EQUAL(snap.idx, raft::index_t{0});
        BOOST_CHECK_EQUAL(snap.config.current.size(), 2);
    });
}

//
// raft_sys_table_storage tests
//

SEASTAR_TEST_CASE(test_sys_table_store_load_term_and_vote) {
    return test_store_load_term_and_vote_impl(make_sys_table_storage);
}

SEASTAR_TEST_CASE(test_sys_table_store_load_snapshot) {
    return test_store_load_snapshot_impl(make_sys_table_storage);
}

SEASTAR_TEST_CASE(test_sys_table_store_load_log_entries) {
    return test_store_load_log_entries_impl(make_sys_table_storage);
}

SEASTAR_TEST_CASE(test_sys_table_truncate_log) {
    return test_truncate_log_impl(make_sys_table_storage);
}

SEASTAR_TEST_CASE(test_sys_table_store_snapshot_truncate_log_tail) {
    return test_store_snapshot_truncate_log_tail_impl(make_sys_table_storage);
}

SEASTAR_TEST_CASE(test_sys_table_storage_bootstrap) {
    return test_storage_bootstrap_impl(make_sys_table_storage);
}

//
// raft_groups_storage tests
//
// Note: raft_groups_storage uses commitlog-based persistence for log entries.
// store_log_entries() writes to the commitlog, while load_log() returns entries
// from the replay buffer provided at construction time. Tests that involve
// log entries must construct the storage with pre-populated replayed_data
// to simulate a commitlog replay cycle.
//

SEASTAR_TEST_CASE(test_groups_store_load_term_and_vote) {
    return test_store_load_term_and_vote_impl(make_groups_storage);
}

// Record releases write a group's persisted descriptor. store_snapshot_descriptor()
// is a no-op, so a load returns what bootstrap() or the last release put in the row.
SEASTAR_TEST_CASE(test_groups_store_snapshot_descriptor_is_a_noop) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        auto storage = make_groups_storage(env, gid);

        raft::config_member srv{raft::server_address{
                raft::server_id::create_random_id(), {}
            }, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);
        const auto after_bootstrap = co_await storage.load_snapshot_descriptor();
        // Raft checks id to decide whether to call the state machine's
        // load_snapshot(). The id is synthesized per load, so its value means nothing.
        BOOST_CHECK(bool(after_bootstrap.id));
        BOOST_CHECK_EQUAL(after_bootstrap.idx, raft::index_t(0));

        raft::snapshot_descriptor snp{
            .idx = raft::index_t(1000),
            .term = raft::term_t(7),
            .config = raft::configuration({srv}),
            .id = raft::snapshot_id::create_random_id()};
        co_await storage.store_snapshot_descriptor(snp, 10);

        const auto loaded = co_await storage.load_snapshot_descriptor();
        BOOST_CHECK_EQUAL(loaded.idx, after_bootstrap.idx);
        BOOST_CHECK_EQUAL(loaded.term, after_bootstrap.term);
        BOOST_CHECK(bool(loaded.id));
    });
}

// Test that load_log returns entries from the replayed data provided at construction
SEASTAR_TEST_CASE(test_groups_load_log_from_replayed_data) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());

        std::vector<raft::log_entry_ptr> entries = create_test_log(1, 20);

        // What a commitlog replay hands over: the entries, and the reference of the
        // batch it rewrote them as.
        recovered_raft_log replayed_data{
            .ref = rp_holder(
                    co_await write_raft_batch(cl, db::system_keyspace::raft_groups()->id(), gid, raft::index_t(0), entries)),
            .entries = entries,
        };

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, std::move(replayed_data));

        raft::log_entries loaded_entries = co_await storage.load_log();

        BOOST_CHECK_EQUAL(entries.size(), loaded_entries.size());
        for (size_t i = 0, end = entries.size(); i != end; ++i) {
            BOOST_CHECK(*entries[i] == *loaded_entries[i]);
        }
    });
}

// truncate_log() leaves the log alone. Raft calls it only right before it stores the
// entries that take the place of the truncated ones, and until those are on disk the
// truncated entries are the only copy of that part of the log. So every index is still
// held by its record afterwards.
SEASTAR_TEST_CASE(test_groups_truncate_log_is_a_noop) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});

        std::vector<raft::log_entry_ptr> entries = create_test_log(3, 20);
        co_await storage.store_log_entries(entries);

        co_await storage.truncate_log(entries[1]->idx);

        for (const auto& entry : entries) {
            auto pin = storage.pin_target_table_for_apply(entry->idx);
            BOOST_CHECK(bool(pin));
        }
    });
}

// The descriptor tracks what a group's records made durable, so storing log
// entries alone must not move it. Only a release does.
SEASTAR_TEST_CASE(test_groups_descriptor_unmoved_by_log_writes) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});

        raft::config_member srv{raft::server_address{
                raft::server_id::create_random_id(), {}
            }, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);

        std::vector<raft::log_entry_ptr> entries = create_test_log(3, 20);
        co_await storage.store_log_entries(entries);

        // Nothing released yet, so the persisted index is still bootstrap's.
        const auto loaded = co_await storage.load_snapshot_descriptor();
        BOOST_CHECK_EQUAL(loaded.idx, raft::index_t(0));
        BOOST_CHECK_EQUAL(co_await storage.load_commit_idx(), raft::index_t(0));
    });
}

// Verify partitioner round-trip: token_for_shard -> shard_of returns the original shard
SEASTAR_TEST_CASE(test_fixed_shard_partitioner_shard_mapping) {
    for (uint16_t shard = 0; shard < 256; ++shard) {
        uint64_t group_id_hash = 0x123456789ABCDEF0ULL + shard;
        auto token = dht::fixed_shard_partitioner::token_for_shard(shard, group_id_hash);
        unsigned computed_shard = dht::fixed_shard_partitioner::shard_of(token);
        BOOST_CHECK_EQUAL(shard, computed_shard);
    }

    // Edge cases
    auto zero_hash_token = dht::fixed_shard_partitioner::token_for_shard(0, 0);
    BOOST_CHECK_EQUAL(0u, dht::fixed_shard_partitioner::shard_of(zero_hash_token));

    auto max_shard_token = dht::fixed_shard_partitioner::token_for_shard(dht::fixed_shard_partitioner::max_shard, 0xFFFFFFFFFFFFFFFFULL);
    BOOST_CHECK_EQUAL(dht::fixed_shard_partitioner::max_shard, dht::fixed_shard_partitioner::shard_of(max_shard_token));

    return make_ready_future<>();
}

SEASTAR_TEST_CASE(test_groups_storage_bootstrap) {
    return test_storage_bootstrap_impl(make_groups_storage);
}

// Verify raft group storages of different shards do not interfere with each other
SEASTAR_TEST_CASE(test_groups_storage_shard_isolation) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        raft::group_id iso_gid{utils::UUID_gen::get_time_UUID()};
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());

        // Simulate replayed entries for shard 0 only. At least one entry, since
        // the release below needs an index to commit to.
        std::vector<raft::log_entry_ptr> entries = create_test_log(1, 20);
        recovered_raft_log replayed_data0{
            .ref = rp_holder(
                    co_await write_raft_batch(cl, db::system_keyspace::raft_groups()->id(), iso_gid, raft::index_t(0), entries)),
            .entries = entries,
        };

        raft_groups_storage storage0(qp, env.local_db(), iso_gid, raft::server_id::create_random_id(), 0, cl, dummy_table, std::move(replayed_data0));
        raft_groups_storage storage1(qp, env.local_db(), iso_gid, raft::server_id::create_random_id(), 1, cl, dummy_table, {});

        // Log entries - shard 0 has replayed entries, shard 1 does not
        auto loaded0 = co_await storage0.load_log();
        BOOST_CHECK_EQUAL(entries.size(), loaded0.size());

        auto loaded1 = co_await storage1.load_log();
        BOOST_CHECK_EQUAL(0u, loaded1.size());

        // Vote/term
        co_await storage0.store_term_and_vote(raft::term_t(100), raft::server_id::create_random_id());

        auto vote0 = co_await storage0.load_term_and_vote();
        BOOST_CHECK_EQUAL(raft::term_t(100), vote0.first);

        auto vote1 = co_await storage1.load_term_and_vote();
        BOOST_CHECK_EQUAL(raft::term_t{}, vote1.first);

        // store_commit_idx() is in-memory: the row moves only on a release.
        co_await storage0.store_commit_idx(raft::index_t(42));
        BOOST_CHECK_EQUAL(raft::index_t(0), co_await storage0.load_commit_idx());
        BOOST_CHECK_EQUAL(raft::index_t(0), co_await storage1.load_commit_idx());

        // The two shards are separate partitions of system.raft_groups, so
        // releasing shard 0's record, the one of the replayed entries, must leave
        // shard 1's row alone.
        for (const auto& entry : entries) {
            if (std::holds_alternative<raft::command>(entry->data)) {
                storage0.note_applied(entry->idx);
            }
        }
        co_await storage0.store_commit_idx(entries.back()->idx);
        storage0.mark_segment_closed(db::replay_position(
                std::numeric_limits<db::segment_id_type>::max(), std::numeric_limits<db::position_type>::max()));
        BOOST_CHECK_EQUAL(entries.back()->idx, co_await storage0.load_commit_idx());
        BOOST_CHECK_EQUAL(raft::index_t(0), co_await storage1.load_commit_idx());
    });
}

// Test store_descriptor: writes the descriptor it is given, and load_descriptor reads
// it back whole. Commitlog replay calls store_descriptor at its end, and only for an
// index above the row's: the function itself does not compare with the row.
SEASTAR_TEST_CASE(test_groups_store_descriptor) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});

        // Initially no snapshot, and no row at all.
        auto snp0 = co_await storage.load_snapshot_descriptor();
        BOOST_CHECK(!snp0.id);
        BOOST_CHECK(!(co_await raft_groups_storage::load_descriptor(qp, gid, test_shard)).has_value());

        const auto cfg = make_single_voter_config();
        co_await raft_groups_storage::store_descriptor(qp, gid, test_shard,
                raft::index_t(10), raft::term_t(3), cfg);

        auto snp1 = co_await storage.load_snapshot_descriptor();
        BOOST_CHECK_EQUAL(snp1.idx, raft::index_t(10));
        BOOST_CHECK_EQUAL(snp1.term, raft::term_t(3));
        BOOST_CHECK(snp1.config == cfg);
        const auto row1 = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
        BOOST_CHECK(row1.has_value());
        BOOST_CHECK_EQUAL(row1->idx, raft::index_t(10));
        BOOST_CHECK_EQUAL(row1->term, raft::term_t(3));
        BOOST_CHECK(row1->config == cfg);

        // Advance further to 20
        co_await raft_groups_storage::store_descriptor(qp, gid, test_shard,
                raft::index_t(20), raft::term_t(4), raft::configuration{});

        auto snp2 = co_await storage.load_snapshot_descriptor();
        BOOST_CHECK_EQUAL(snp2.idx, raft::index_t(20));
        BOOST_CHECK_EQUAL(snp2.term, raft::term_t(4));
        BOOST_CHECK(snp2.config.current.empty());

        // A lower index is written like any other: skipping it is the caller's decision.
        co_await raft_groups_storage::store_descriptor(qp, gid, test_shard,
                raft::index_t(15), raft::term_t(3), raft::configuration{});

        auto snp3 = co_await storage.load_snapshot_descriptor();
        BOOST_CHECK_EQUAL(snp3.idx, raft::index_t(15));
        BOOST_CHECK_EQUAL(snp3.term, raft::term_t(3));
    });
}

// Test erase_persisted_state: everything this shard persists about the group is gone
// afterwards, and the group reads as one that was never bootstrapped - which is what
// makes start_raft_group() bootstrap it afresh if the tablet is migrated back here.
SEASTAR_TEST_CASE(test_groups_erase_persisted_state) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard, cl, dummy_table, {});

        raft::configuration cfg;
        cfg.current.insert(raft::config_member{
                raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes});
        co_await storage.bootstrap(cfg, false);
        co_await storage.store_term_and_vote(raft::term_t(11), raft::server_id::create_random_id());

        // A released record puts an index in the row. Commands only: a
        // configuration entry makes the release persist that configuration
        // instead of bootstrap's.
        std::vector<raft::log_entry_ptr> entries = create_test_command_log(3);
        co_await storage.store_log_entries(entries);
        for (const auto& entry : entries) {
            storage.note_applied(entry->idx);
        }
        co_await storage.store_commit_idx(entries.back()->idx);
        storage.mark_segment_closed(db::replay_position(
                std::numeric_limits<db::segment_id_type>::max(), std::numeric_limits<db::position_type>::max()));

        // Everything is there before the erase.
        BOOST_CHECK_EQUAL((co_await storage.load_term_and_vote()).first, raft::term_t(11));
        BOOST_CHECK_EQUAL(co_await storage.load_commit_idx(), entries.back()->idx);
        BOOST_CHECK((co_await storage.load_snapshot_descriptor()).id);
        BOOST_CHECK((co_await storage.load_snapshot_descriptor()).config == cfg);

        co_await raft_groups_storage::erase_persisted_state(qp, gid, test_shard);

        BOOST_CHECK(!(co_await raft_groups_storage::load_descriptor(qp, gid, test_shard)).has_value());
        BOOST_CHECK_EQUAL((co_await storage.load_term_and_vote()).first, raft::term_t{});
        BOOST_CHECK_EQUAL(co_await storage.load_commit_idx(), raft::index_t(0));
        // No snapshot id is what start_raft_group() reads as "never bootstrapped".
        BOOST_CHECK(!(co_await storage.load_snapshot_descriptor()).id);

        // Erasing again, or erasing a group that never existed, is a no-op. Tablet
        // cleanup is retried by the coordinator, so this has to be idempotent.
        co_await raft_groups_storage::erase_persisted_state(qp, gid, test_shard);
        co_await raft_groups_storage::erase_persisted_state(qp, raft::group_id{utils::UUID_gen::get_time_UUID()}, test_shard);

        // The group can be bootstrapped again afterwards, and comes back with no
        // history of what was erased.
        co_await storage.bootstrap(raft::configuration{}, false);
        auto snp = co_await storage.load_snapshot_descriptor();
        BOOST_CHECK(snp.id);
        BOOST_CHECK_EQUAL(snp.idx, raft::index_t(0));
        BOOST_CHECK(snp.config.current.empty());
        BOOST_CHECK_EQUAL(co_await storage.load_commit_idx(), raft::index_t(0));
    });
}

// Test that erase_persisted_state only touches the group and shard it was given.
SEASTAR_TEST_CASE(test_groups_erase_persisted_state_isolation) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid0{utils::UUID_gen::get_time_UUID()};
        raft::group_id gid1{utils::UUID_gen::get_time_UUID()};

        // The same group on two shards, plus another group on the erased shard. Only
        // the first must be affected: an intra-node migration leaves the group running
        // on the other shard of the same host.
        raft_groups_storage storage_g0_s0(qp, env.local_db(), gid0, raft::server_id::create_random_id(), 0, cl, dummy_table, {});
        raft_groups_storage storage_g0_s1(qp, env.local_db(), gid0, raft::server_id::create_random_id(), 1, cl, dummy_table, {});
        raft_groups_storage storage_g1_s0(qp, env.local_db(), gid1, raft::server_id::create_random_id(), 0, cl, dummy_table, {});

        for (auto* storage : {&storage_g0_s0, &storage_g0_s1, &storage_g1_s0}) {
            co_await storage->bootstrap(raft::configuration{}, false);
        }

        co_await raft_groups_storage::erase_persisted_state(qp, gid0, 0);

        BOOST_CHECK(!(co_await raft_groups_storage::load_descriptor(qp, gid0, 0)).has_value());
        BOOST_CHECK(!(co_await storage_g0_s0.load_snapshot_descriptor()).id);

        BOOST_CHECK((co_await raft_groups_storage::load_descriptor(qp, gid0, 1)).has_value());
        BOOST_CHECK((co_await storage_g0_s1.load_snapshot_descriptor()).id);

        BOOST_CHECK((co_await raft_groups_storage::load_descriptor(qp, gid1, 0)).has_value());
        BOOST_CHECK((co_await storage_g1_s0.load_snapshot_descriptor()).id);
    });
}

// A resize marker and a truncate record carry a timestamp of the group's leader, whose
// clock can be ahead of this node's by any amount. The row keeps that timestamp as a
// value and writes the cells at this shard's own timestamp, like every other cell of
// the row. So the erase removes them with the rest of the row, and the same entries
// applied after the erase write them again.
SEASTAR_TEST_CASE(test_groups_erase_takes_cells_carrying_a_leaders_timestamp) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};
        auto& raft_groups_table = env.local_db().find_column_family(db::system_keyspace::raft_groups()->id());
        const auto ahead = api::new_timestamp()
                + std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::hours(1)).count();

        const resize_marker end_marker{.kind = resize_marker_kind::end_resize, .timestamp = ahead};
        const truncate_record record{.truncated_at = ahead, .last_truncate_request_id = utils::make_random_uuid(),
                .truncate_index = raft::index_t(3)};
        // What bootstrap() writes. Only a bootstrapped group applies entries, and a row
        // without a descriptor reads as no row at all.
        const auto bootstrap_row = [&] {
            return raft_groups_storage::store_descriptor(qp, gid, test_shard, raft::index_t(0), raft::term_t(0),
                    raft::configuration{});
        };
        // What applying a marker entry and a truncate entry writes to the row. The
        // segment reference they carry in a running group plays no part here.
        const auto apply_both = [&] {
            raft_groups_table.apply(make_resize_marker_mutation(gid, test_shard, end_marker));
            raft_groups_table.apply(raft_groups_storage::make_truncate_record_mutation(gid, test_shard, record));
        };
        const auto load_end_resize = [&] () -> future<std::optional<api::timestamp_type>> {
            auto rs = co_await qp.execute_internal(
                    "SELECT end_resize FROM system.raft_groups WHERE shard = ? AND group_id = ?",
                    {int16_t(test_shard), gid.id}, cql3::query_processor::cache_internal::no);
            if (rs->empty()) {
                co_return std::nullopt;
            }
            co_return rs->one().get_opt<api::timestamp_type>("end_resize");
        };

        co_await bootstrap_row();
        apply_both();
        BOOST_CHECK(co_await load_end_resize() == ahead);
        const auto loaded = co_await raft_groups_storage::load_truncate_record(qp, gid, test_shard);
        BOOST_CHECK_EQUAL(loaded.truncated_at, ahead);
        BOOST_CHECK(loaded.last_truncate_request_id == record.last_truncate_request_id);
        BOOST_CHECK_EQUAL(loaded.truncate_index, record.truncate_index);

        co_await raft_groups_storage::erase_persisted_state(qp, gid, test_shard);
        BOOST_CHECK(!(co_await raft_groups_storage::load_descriptor(qp, gid, test_shard)).has_value());
        BOOST_CHECK(!(co_await load_end_resize()).has_value());
        BOOST_CHECK_EQUAL((co_await raft_groups_storage::load_truncate_record(qp, gid, test_shard)).truncated_at,
                api::min_timestamp);

        // The tombstone is at the local time of the erase, below any later write, so
        // a new bootstrap and cells holding the same values as before are live again.
        co_await bootstrap_row();
        apply_both();
        BOOST_CHECK(co_await load_end_resize() == ahead);
        BOOST_CHECK_EQUAL((co_await raft_groups_storage::load_truncate_record(qp, gid, test_shard)).truncate_index,
                record.truncate_index);
    });
}

// The row as a restart finds it after the node's clock was set back: its cells were
// written at timestamps above the clock. seed_raft_groups_row_timestamp() runs at
// startup so that the writes of the new run are above them.
SEASTAR_TEST_CASE(test_groups_row_writes_follow_cells_written_under_a_clock_ahead) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};
        auto schema = db::system_keyspace::raft_groups();
        auto& raft_groups_table = env.local_db().find_column_family(schema->id());
        const auto ahead = api::new_timestamp()
                + std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::hours(1)).count();

        mutation m(schema, partition_key::from_exploded(*schema,
                {short_type->decompose(int16_t(test_shard)), timeuuid_type->decompose(gid.id)}));
        m.set_clustered_cell(clustering_key::make_empty(), "snapshot_idx", data_value(int64_t(5)), ahead);
        raft_groups_table.apply(m);
        BOOST_CHECK_EQUAL((co_await raft_groups_storage::load_descriptor(qp, gid, test_shard)).value().idx, raft::index_t(5));

        seed_raft_groups_row_timestamp(env.local_db());
        BOOST_CHECK_GT(next_raft_groups_row_timestamp(), ahead);

        co_await raft_groups_storage::store_descriptor(qp, gid, test_shard, raft::index_t(7), raft::term_t(1),
                raft::configuration{});
        BOOST_CHECK_EQUAL((co_await raft_groups_storage::load_descriptor(qp, gid, test_shard)).value().idx, raft::index_t(7));

        co_await raft_groups_storage::erase_persisted_state(qp, gid, test_shard);
        BOOST_CHECK(!(co_await raft_groups_storage::load_descriptor(qp, gid, test_shard)).has_value());
    });
}

// The markers of a resize as the row holds them: start_resize is a flag, and end_resize
// is the timestamp its marker entry carried, a number every replica has to read back
// unchanged whatever its own clock says. groups_manager::start() reads the same two
// cells, with load_group_boot_states(), when a replica restarts in the middle of a
// resize.
SEASTAR_TEST_CASE(test_groups_end_resize_holds_the_markers_timestamp) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};
        auto& raft_groups_table = env.local_db().find_column_family(db::system_keyspace::raft_groups()->id());
        // An hour ahead of this node's clock, so that no write time of a cell equals it.
        const auto leader_timestamp = api::new_timestamp()
                + std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::hours(1)).count();

        const auto load_markers = [&] () -> future<::shared_ptr<cql3::untyped_result_set>> {
            co_return co_await qp.execute_internal(
                    "SELECT start_resize, end_resize FROM system.raft_groups WHERE shard = ? AND group_id = ?",
                    {int16_t(test_shard), gid.id}, cql3::query_processor::cache_internal::no);
        };

        raft_groups_table.apply(make_resize_marker_mutation(gid, test_shard,
                resize_marker{.kind = resize_marker_kind::start_resize, .timestamp = leader_timestamp - 1}));
        {
            const auto rs = co_await load_markers();
            BOOST_REQUIRE(!rs->empty());
            BOOST_CHECK(rs->one().get_as<bool>("start_resize"));
            BOOST_CHECK(!rs->one().has("end_resize"));
        }

        raft_groups_table.apply(make_resize_marker_mutation(gid, test_shard,
                resize_marker{.kind = resize_marker_kind::end_resize, .timestamp = leader_timestamp}));
        {
            const auto rs = co_await load_markers();
            BOOST_REQUIRE(!rs->empty());
            BOOST_CHECK(rs->one().get_as<bool>("start_resize"));
            BOOST_CHECK_EQUAL(rs->one().get_as<api::timestamp_type>("end_resize"), leader_timestamp);
        }

        // Reads end_resize as a timestamp: a mismatch with the type the cell is written
        // with fails here.
        const auto states = co_await raft_groups_storage::load_group_boot_states(qp, test_shard);
        const auto it = std::ranges::find(states, gid, &raft_groups_storage::group_boot_state::group_id);
        BOOST_REQUIRE(it != states.end());
        BOOST_CHECK(it->start_resize);
        BOOST_CHECK(it->end_resize_timestamp == leader_timestamp);
    });
}

// Every write to a group's row takes its timestamp from one counter of the hosting
// shard, so the writes take effect in the order they were made, whether they go
// through CQL (bootstrap, the descriptor written at the end of commitlog replay, the
// erase) or straight into the memtable (a release). An older descriptor that won would
// point the log's start below segments that are already deleted, and a tombstone that
// won over a later write would swallow the group's next bootstrap.
SEASTAR_TEST_CASE(test_groups_row_writes_take_effect_in_the_order_made) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        {
            raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                    cl, dummy_table, {});
            const auto cfg = make_single_voter_config();
            co_await storage.bootstrap(cfg, false);

            // Two records, each in a segment of its own, released one right after the
            // other.
            std::vector<raft::log_entry_ptr> entries;
            for (int i = 1; i <= 3; ++i) {
                entries.push_back(make_command_entry(raft::term_t(1), raft::index_t(i)));
            }
            co_await storage.store_log_entries(entries);
            co_await cl.force_new_active_segment();
            std::vector<raft::log_entry_ptr> second;
            for (int i = 4; i <= 6; ++i) {
                second.push_back(make_command_entry(raft::term_t(2), raft::index_t(i)));
            }
            co_await storage.store_log_entries(second);
            entries.insert(entries.end(), second.begin(), second.end());
            co_await release_everything(storage, entries);

            auto row = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
            BOOST_CHECK_EQUAL(row->idx, raft::index_t(6));
            BOOST_CHECK_EQUAL(row->term, raft::term_t(2));
            // Neither record carried a configuration, so both wrote bootstrap's again.
            BOOST_CHECK(row->config == cfg);

            // A descriptor written by CQL after the releases, then a release after it.
            co_await raft_groups_storage::store_descriptor(qp, gid, test_shard,
                    raft::index_t(10), raft::term_t(3), cfg);
            row = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
            BOOST_CHECK_EQUAL(row->idx, raft::index_t(10));
            BOOST_CHECK_EQUAL(row->term, raft::term_t(3));

            std::vector<raft::log_entry_ptr> third = {
                make_command_entry(raft::term_t(4), raft::index_t(11)),
                make_command_entry(raft::term_t(4), raft::index_t(12)),
            };
            co_await storage.store_log_entries(third);
            co_await release_everything(storage, third);
            row = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
            BOOST_CHECK_EQUAL(row->idx, raft::index_t(12));
            BOOST_CHECK_EQUAL(row->term, raft::term_t(4));
        }

        co_await raft_groups_storage::erase_persisted_state(qp, gid, test_shard);
        BOOST_CHECK(!(co_await raft_groups_storage::load_descriptor(qp, gid, test_shard)).has_value());

        // The tablet returns to this shard: the group is bootstrapped, votes and
        // releases again, and none of it is hidden by the tombstone.
        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});
        const auto cfg = make_single_voter_config();
        co_await storage.bootstrap(cfg, false);
        auto row = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
        BOOST_REQUIRE(row.has_value());
        BOOST_CHECK_EQUAL(row->idx, raft::index_t(0));
        BOOST_CHECK(row->config == cfg);

        co_await storage.store_term_and_vote(raft::term_t(5), raft::server_id::create_random_id());
        BOOST_CHECK_EQUAL((co_await storage.load_term_and_vote()).first, raft::term_t(5));

        std::vector<raft::log_entry_ptr> entries = create_test_command_log(2);
        co_await storage.store_log_entries(entries);
        co_await release_everything(storage, entries);
        row = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
        BOOST_CHECK_EQUAL(row->idx, entries.back()->idx);
        BOOST_CHECK_EQUAL(row->term, entries.back()->term);
        BOOST_CHECK(row->config == cfg);
    });
}

// The state machine reads the truncate record from memory, so a restarted group has to load it
// with its descriptor.
SEASTAR_TEST_CASE(test_groups_truncate_record_survives_reload) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};
        auto storage = make_groups_storage(env, gid);
        raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);
        BOOST_CHECK(storage.last_truncate() == truncate_record{});

        truncate_record record{.truncated_at = api::new_timestamp(), .last_truncate_request_id = utils::make_random_uuid(),
                .truncate_index = raft::index_t(7)};
        env.local_db().find_column_family(db::system_keyspace::raft_groups()->id())
                .apply(raft_groups_storage::make_truncate_record_mutation(gid, test_shard, record));

        auto restarted = make_groups_storage(env, gid);
        co_await restarted.load_snapshot_descriptor();
        BOOST_CHECK(restarted.last_truncate() == record);
    });
}

// The sstables to delete are added to and removed from the row one by one: a write leaves
// the ones it doesn't name as they were.
SEASTAR_TEST_CASE(test_groups_sstables_to_delete) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};
        auto storage = make_groups_storage(env, gid);
        raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);
        using generations = std::vector<sstables::generation_type>;
        auto load = [&] () -> future<std::unordered_set<sstables::generation_type>> {
            co_return (co_await raft_groups_storage::load_descriptor(env.local_qp(), gid, test_shard))->sstables_to_delete;
        };
        auto store = [&] (const generations& added, const generations& removed) {
            auto m = make_sstables_to_delete_mutation(gid, test_shard, added, removed, next_raft_groups_row_timestamp());
            return env.local_db().apply_in_memory(m, m.schema()->table(), db::rp_handle(), db::no_timeout);
        };
        auto as_set = [] (const generations& sstables) {
            return std::unordered_set<sstables::generation_type>(sstables.begin(), sstables.end());
        };
        BOOST_CHECK((co_await load()).empty());

        const generations received{
                sstables::generation_type(utils::UUID_gen::get_time_UUID()),
                sstables::generation_type(utils::UUID_gen::get_time_UUID())};
        co_await store(received, {});
        BOOST_CHECK(co_await load() == as_set(received));

        // One write adds some and removes others.
        const generations other{sstables::generation_type(utils::UUID_gen::get_time_UUID())};
        co_await store(other, {received[0]});
        BOOST_CHECK(co_await load() == as_set({received[1], other[0]}));

        co_await store({}, {received[1], other[0]});
        BOOST_CHECK((co_await load()).empty());
    });
}

// A starting node reads the lists of all its groups, and empties them once the sstables are
// deleted. A group can record sstables again afterwards.
SEASTAR_TEST_CASE(test_groups_load_and_forget_sstables_to_delete) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        using generations = std::vector<sstables::generation_type>;
        raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        const std::array gids{raft::group_id{utils::UUID_gen::get_time_UUID()}, raft::group_id{utils::UUID_gen::get_time_UUID()}};
        auto first = make_groups_storage(env, gids[0]);
        auto second = make_groups_storage(env, gids[1]);
        co_await first.bootstrap(raft::configuration({srv}), false);
        co_await second.bootstrap(raft::configuration({srv}), false);
        auto store = [&] (raft_groups_storage& storage, raft::group_id gid, const generations& added) {
            auto m = make_sstables_to_delete_mutation(gid, test_shard, added, {}, next_raft_groups_row_timestamp());
            return env.local_db().apply_in_memory(m, m.schema()->table(), db::rp_handle(), db::no_timeout);
        };
        auto new_generation = [] { return sstables::generation_type(utils::UUID_gen::get_time_UUID()); };
        BOOST_CHECK((co_await load_sstables_to_delete(env.qp())).empty());

        const generations of_first{new_generation(), new_generation()};
        const generations of_second{new_generation()};
        co_await store(first, gids[0], of_first);
        co_await store(second, gids[1], of_second);
        BOOST_CHECK(co_await load_sstables_to_delete(env.qp())
                == std::unordered_set<sstables::generation_type>({of_first[0], of_first[1], of_second[0]}));

        co_await forget_sstables_to_delete(env.qp(), env.db());
        BOOST_CHECK((co_await load_sstables_to_delete(env.qp())).empty());

        const generations later{new_generation()};
        co_await store(first, gids[0], later);
        BOOST_CHECK(co_await load_sstables_to_delete(env.qp()) == std::unordered_set<sstables::generation_type>({later[0]}));
    });
}

// Every stored index is held by a record, and the reference it hands out is a
// clone at the start of the segment the batch was written to.
SEASTAR_TEST_CASE(test_groups_store_and_get_replay_positions) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});

        std::vector<raft::log_entry_ptr> entries = create_test_log(3, 20);
        co_await storage.store_log_entries(entries);

        // One batch, so one segment, and every entry's reference reports its start.
        std::optional<db::replay_position> batch_pos;
        for (const auto& entry : entries) {
            auto pin = storage.pin_target_table_for_apply(entry->idx);
            BOOST_CHECK(bool(pin));
            BOOST_CHECK_EQUAL(pin.rp().pos, 0u);
            if (!batch_pos) {
                batch_pos = pin.rp();
            } else {
                BOOST_CHECK(pin.rp() == *batch_pos);
            }
        }
    });
}

// The record keeps its own reference when it hands one out, so the same index
// can be pinned again and the references are independent.
SEASTAR_TEST_CASE(test_groups_get_partial_replay_positions) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});

        std::vector<raft::log_entry_ptr> entries = create_test_log(3, 20);
        co_await storage.store_log_entries(entries);

        const auto idx = entries.front()->idx;
        auto first = storage.pin_target_table_for_apply(idx);
        auto second = storage.pin_target_table_for_apply(idx);
        BOOST_CHECK(bool(first));
        BOOST_CHECK(bool(second));
        BOOST_CHECK(first.rp() == second.rp());

        // Dropping one reference leaves the other, and the record, holding the segment.
        { auto dropped = std::move(first); }
        auto third = storage.pin_target_table_for_apply(idx);
        BOOST_CHECK(bool(third));
        BOOST_CHECK(third.rp() == second.rp());
    });
}

// A record holds a whole index range, so commands at non-contiguous indexes can
// each be pinned.
SEASTAR_TEST_CASE(test_groups_acquire_handles_skips_non_command_entries) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});

        std::vector<raft::log_entry_ptr> entries;
        const uint64_t base = 100;
        for (uint64_t i = 0; i < 6; ++i) {
            const auto idx = raft::index_t(base + i);
            if (i % 2 == 0) {
                raft::command cmd;
                ser::serialize(cmd, int32_t(i));
                entries.push_back(make_lw_shared<raft::log_entry>(
                        raft::log_entry{.term = raft::term_t(1), .idx = idx, .data = std::move(cmd)}));
            } else {
                entries.push_back(make_lw_shared<raft::log_entry>(
                        raft::log_entry{.term = raft::term_t(1), .idx = idx, .data = raft::log_entry::dummy{}}));
            }
        }
        co_await storage.store_log_entries(entries);

        for (uint64_t i = 0; i < 6; i += 2) {
            auto pin = storage.pin_target_table_for_apply(raft::index_t(base + i));
            BOOST_CHECK(bool(pin));
        }
    });
}

// The entries stored after a truncation replace everything from their first index on.
// Here they land inside the only record: it is cut down to the indexes below the
// replacement and then extended over it, so the indexes above the replacement's last
// are held by no record.
SEASTAR_TEST_CASE(test_groups_replacement_batch_truncates_the_log) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});

        std::vector<raft::log_entry_ptr> entries = create_test_log(3, 20);
        co_await storage.store_log_entries(entries);

        // A new leader overwrites the log from the second entry on with one entry of its own.
        const auto cut = entries[1]->idx;
        co_await storage.truncate_log(cut);
        std::vector<raft::log_entry_ptr> replacement = {
            make_command_entry(entries.back()->term + raft::term_t(1), cut),
        };
        co_await storage.store_log_entries(replacement);

        {
            auto pin = storage.pin_target_table_for_apply(entries[0]->idx);
            BOOST_CHECK(bool(pin));
        }

        {
            seastar::testing::scoped_no_abort_on_internal_error no_abort;
            for (size_t i = 2; i < entries.size(); ++i) {
                try {
                    storage.pin_target_table_for_apply(entries[i]->idx);
                    BOOST_FAIL("Expected on_internal_error for a truncated index");
                } catch (...) {
                    // Expected.
                }
            }
        }

        // What is left of the log ends with the replacement: releasing it persists the
        // replacement's index and term.
        std::vector<raft::log_entry_ptr> remaining = {entries[0], replacement[0]};
        co_await release_everything(storage, remaining);
        const auto persisted = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
        BOOST_CHECK_EQUAL(persisted->idx, cut);
        BOOST_CHECK_EQUAL(persisted->term, replacement[0]->term);
    });
}

// A truncation takes effect when the replacement batch is stored, not when raft
// announces it. Until then the record holding the old end of the log keeps its range,
// which is above the commit index, so no release can take it and drop its reference.
// A crash before the replacement is on disk then still finds the old end of the log.
SEASTAR_TEST_CASE(test_groups_truncation_takes_effect_with_the_replacement_batch) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});
        co_await storage.bootstrap(make_single_voter_config(), false);

        // 1..8 in term 1, of which 1..6 are committed and applied.
        std::vector<raft::log_entry_ptr> old_leader;
        for (int i = 1; i <= 8; ++i) {
            old_leader.push_back(make_command_entry(raft::term_t(1), raft::index_t(i)));
        }
        co_await storage.store_log_entries(old_leader);
        for (int i = 1; i <= 6; ++i) {
            storage.note_applied(raft::index_t(i));
        }
        co_await storage.store_commit_idx(raft::index_t(6));

        // A new leader is about to overwrite the log from 7.
        co_await storage.truncate_log(raft::index_t(7));
        storage.mark_segment_closed(round_past_every_segment());

        // The record still spans 1..8. Cut down to 1..6 it would have been released
        // just now: its segment is closed and 1..6 are committed and applied.
        BOOST_CHECK_EQUAL((co_await raft_groups_storage::load_descriptor(qp, gid, test_shard))->idx, raft::index_t(0));
        {
            auto pin = storage.pin_target_table_for_apply(raft::index_t(8));
            BOOST_CHECK(bool(pin));
        }

        // The replacement goes to a new segment, so it starts a record of its own.
        co_await cl.force_new_active_segment();
        std::vector<raft::log_entry_ptr> new_leader;
        for (int i = 7; i <= 9; ++i) {
            new_leader.push_back(make_command_entry(raft::term_t(2), raft::index_t(i)));
        }
        co_await storage.store_log_entries(new_leader);

        // Now the old record is 1..6, and the next look at the release gate takes it.
        co_await storage.store_commit_idx(raft::index_t(6));
        auto persisted = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
        BOOST_CHECK_EQUAL(persisted->idx, raft::index_t(6));
        BOOST_CHECK_EQUAL(persisted->term, raft::term_t(1));

        // 7..9 are held by the new leader's record, with its term.
        co_await release_everything(storage, new_leader);
        persisted = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
        BOOST_CHECK_EQUAL(persisted->idx, raft::index_t(9));
        BOOST_CHECK_EQUAL(persisted->term, raft::term_t(2));
    });
}

// account_batch() is where a truncation happens. A batch starting at or below the
// newest index held replaces everything from its first index on: the records made up
// only of replaced entries go, with their references, and the record the batch's first
// index falls inside is cut down, together with the term changes, configurations and
// non-command indexes it remembered at or above the cut.
SEASTAR_TEST_CASE(test_account_batch_replaces_the_truncated_records) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        auto& cl = *env.local_db().commitlog();
        const auto raft_groups_table = db::system_keyspace::raft_groups()->id();
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        std::deque<segment_record> queue;
        // Each batch goes to a segment of its own, so each starts a record.
        const auto write_in_new_segment = [&] (std::vector<raft::log_entry_ptr> entries) -> future<> {
            co_await cl.force_new_active_segment();
            auto handle = co_await write_raft_batch(cl, raft_groups_table, gid, raft::index_t(0), entries);
            account_batch(queue, std::move(handle), entries);
        };

        const auto kept_config = make_single_voter_config();
        co_await write_in_new_segment({
            make_command_entry(raft::term_t(1), raft::index_t(1)),
            make_command_entry(raft::term_t(1), raft::index_t(2)),
            make_config_entry(raft::term_t(1), raft::index_t(3), kept_config),
            make_command_entry(raft::term_t(1), raft::index_t(4)),
        });
        co_await write_in_new_segment({
            make_command_entry(raft::term_t(1), raft::index_t(5)),
            make_command_entry(raft::term_t(1), raft::index_t(6)),
            make_config_entry(raft::term_t(2), raft::index_t(7), make_single_voter_config()),
            make_dummy_entry(raft::term_t(2), raft::index_t(8)),
        });
        co_await write_in_new_segment({
            make_command_entry(raft::term_t(2), raft::index_t(9)),
            make_command_entry(raft::term_t(2), raft::index_t(10)),
        });
        BOOST_REQUIRE_EQUAL(queue.size(), 3u);
        BOOST_REQUIRE_EQUAL(queue[1].max_index, raft::index_t(8));
        BOOST_REQUIRE_EQUAL(queue[1].max_term(), raft::term_t(2));
        BOOST_REQUIRE(queue[1].last_conf() != nullptr);
        BOOST_REQUIRE_EQUAL(queue[1].noncmd_indexes.size(), 2u);
        const auto straddled_segment = queue[1].segment();

        // A leader of term 3 overwrites the log from 7.
        co_await write_in_new_segment({
            make_command_entry(raft::term_t(3), raft::index_t(7)),
            make_command_entry(raft::term_t(3), raft::index_t(8)),
        });
        BOOST_REQUIRE_EQUAL(queue.size(), 3u);

        // 1..4 is below the replacement and untouched.
        BOOST_CHECK_EQUAL(queue[0].first_index, raft::index_t(1));
        BOOST_CHECK_EQUAL(queue[0].max_index, raft::index_t(4));
        BOOST_REQUIRE(queue[0].last_conf() != nullptr);
        BOOST_CHECK(*queue[0].last_conf() == kept_config);

        // 5..8 is cut down to 5..6: it keeps its segment, and forgets the term change
        // at 7, the configuration at 7 and the two non-commands.
        BOOST_CHECK(bool(queue[1].ref));
        BOOST_CHECK_EQUAL(queue[1].segment(), straddled_segment);
        BOOST_CHECK_EQUAL(queue[1].first_index, raft::index_t(5));
        BOOST_CHECK_EQUAL(queue[1].max_index, raft::index_t(6));
        BOOST_CHECK_EQUAL(queue[1].max_term(), raft::term_t(1));
        BOOST_CHECK(queue[1].last_conf() == nullptr);
        BOOST_CHECK(queue[1].noncmd_indexes.empty());
        BOOST_CHECK(queue[1].last_cmd() == raft::index_t(6));

        // 9..10 is gone, and the replacement has a record in a newer segment.
        BOOST_CHECK_EQUAL(queue[2].first_index, raft::index_t(7));
        BOOST_CHECK_EQUAL(queue[2].max_index, raft::index_t(8));
        BOOST_CHECK_EQUAL(queue[2].max_term(), raft::term_t(3));
        BOOST_CHECK_GT(queue[2].segment(), straddled_segment);

        // A batch starting exactly at a record's first index replaces that record whole.
        co_await write_in_new_segment({
            make_command_entry(raft::term_t(4), raft::index_t(5)),
        });
        BOOST_REQUIRE_EQUAL(queue.size(), 2u);
        BOOST_CHECK_EQUAL(queue[0].max_index, raft::index_t(4));
        BOOST_CHECK_EQUAL(queue[1].first_index, raft::index_t(5));
        BOOST_CHECK_EQUAL(queue[1].max_index, raft::index_t(5));
        BOOST_CHECK_EQUAL(queue[1].max_term(), raft::term_t(4));
        BOOST_CHECK_GT(queue[1].segment(), straddled_segment);
    });
}

// The gate waits for every index in the record to be committed, not only for its
// commands to be applied. An early release writes an uncommitted index as
// snapshot_idx, the floor a restart resumes from, and a later replay applies
// entries no quorum ever committed.
SEASTAR_TEST_CASE(test_groups_release_waits_for_the_commit_index) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});
        raft::config_member srv{raft::server_address{
                raft::server_id::create_random_id(), {}
            }, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);

        std::vector<raft::log_entry_ptr> entries;
        for (uint64_t i = 1; i <= 3; ++i) {
            entries.push_back(make_command_entry(raft::term_t(1), raft::index_t(i)));
        }
        co_await storage.store_log_entries(entries);

        // Every command applied and the segment closed, so the commit index is the
        // only gate left, and it is short of the record's max.
        for (const auto& entry : entries) {
            storage.note_applied(entry->idx);
        }
        storage.mark_segment_closed(db::replay_position(
                std::numeric_limits<db::segment_id_type>::max(), std::numeric_limits<db::position_type>::max()));
        co_await storage.store_commit_idx(entries.front()->idx);

        // The record still holds its indexes, and the row still holds bootstrap's.
        {
            auto pin = storage.pin_target_table_for_apply(entries.back()->idx);
            BOOST_CHECK(bool(pin));
        }
        const auto held = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
        BOOST_CHECK_EQUAL(held->idx, raft::index_t(0));

        // Committing the rest releases the record.
        co_await storage.store_commit_idx(entries.back()->idx);
        const auto released = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
        BOOST_CHECK_EQUAL(released->idx, entries.back()->idx);
    });
}

// A record is released once its indexes are committed, its commands applied and
// its segment closed. The release writes the record's (max, term) as the group's
// persisted descriptor and drops the record.
SEASTAR_TEST_CASE(test_groups_release_persists_the_descriptor) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});

        raft::config_member srv{raft::server_address{
                raft::server_id::create_random_id(), {}
            }, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);

        std::vector<raft::log_entry_ptr> entries = create_test_log(3, 20);
        co_await storage.store_log_entries(entries);

        // The segment is still the newest and still open, so nothing is released.
        co_await storage.store_commit_idx(entries.back()->idx);
        for (const auto& entry : entries) {
            if (std::holds_alternative<raft::command>(entry->data)) {
                storage.note_applied(entry->idx);
            }
        }
        {
            auto pin = storage.pin_target_table_for_apply(entries.front()->idx);
            BOOST_CHECK(bool(pin));
        }

        storage.mark_segment_closed(db::replay_position(
                std::numeric_limits<db::segment_id_type>::max(), std::numeric_limits<db::position_type>::max()));

        {
            seastar::testing::scoped_no_abort_on_internal_error no_abort;
            try {
                storage.pin_target_table_for_apply(entries.front()->idx);
                BOOST_FAIL("Expected the record to have been released");
            } catch (...) {
                // Expected: no record holds the index any more.
            }
        }

        const auto persisted = co_await storage.load_commit_idx();
        BOOST_CHECK_EQUAL(persisted, entries.back()->idx);
        const auto snap = co_await storage.load_snapshot_descriptor();
        BOOST_CHECK_EQUAL(snap.idx, entries.back()->idx);
        BOOST_CHECK_EQUAL(snap.term, entries.back()->term);
        BOOST_CHECK(bool(snap.id));
        // The newest configuration the record carried, or the one bootstrap wrote
        // when it carried none. Dropping either the last_conf() lookup or the
        // snapshot_config cell restarts the replica on a stale membership
        // (SCYLLADB-3842, SCYLLADB-2365).
        raft::configuration expected_config({srv});
        for (const auto& entry : entries) {
            if (std::holds_alternative<raft::configuration>(entry->data)) {
                expected_config = std::get<raft::configuration>(entry->data);
            }
        }
        BOOST_CHECK(snap.config.current == expected_config.current);
        BOOST_REQUIRE(!snap.config.current.empty());
    });
}

// What a release writes for a record that does not end with a command. snapshot_idx
// is the record's last index, not its last command: the entries after the last command
// are committed too, and raft's log starts right after snapshot_idx. snapshot_term is
// the term of the entry at that index. snapshot_config is the last configuration the
// record carried, and a later record carrying none writes the same one again, so the
// row always holds a whole descriptor.
SEASTAR_TEST_CASE(test_groups_release_writes_the_records_last_index_term_and_config) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});
        co_await storage.bootstrap(make_single_voter_config(), false);

        const auto new_config = make_single_voter_config();
        std::vector<raft::log_entry_ptr> entries = {
            make_command_entry(raft::term_t(1), raft::index_t(1)),
            make_config_entry(raft::term_t(1), raft::index_t(2), new_config),
            make_command_entry(raft::term_t(2), raft::index_t(3)),
            make_dummy_entry(raft::term_t(3), raft::index_t(4)),
        };
        co_await storage.store_log_entries(entries);
        co_await storage.store_commit_idx(raft::index_t(4));
        storage.mark_segment_closed(round_past_every_segment());

        // Committed and closed, but the last command, at 3, is not applied yet.
        storage.note_applied(raft::index_t(1));
        BOOST_CHECK_EQUAL((co_await raft_groups_storage::load_descriptor(qp, gid, test_shard))->idx, raft::index_t(0));

        storage.note_applied(raft::index_t(3));
        auto row = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
        BOOST_CHECK_EQUAL(row->idx, raft::index_t(4));
        BOOST_CHECK_EQUAL(row->term, raft::term_t(3));
        BOOST_CHECK(row->config == new_config);

        // The record went with the release: nothing holds its indexes any more.
        {
            seastar::testing::scoped_no_abort_on_internal_error no_abort;
            try {
                storage.pin_target_table_for_apply(raft::index_t(3));
                BOOST_FAIL("Expected the record to have been released");
            } catch (...) {
                // Expected.
            }
        }

        std::vector<raft::log_entry_ptr> next = {
            make_command_entry(raft::term_t(3), raft::index_t(5)),
        };
        co_await storage.store_log_entries(next);
        co_await release_everything(storage, next);
        row = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
        BOOST_CHECK_EQUAL(row->idx, raft::index_t(5));
        BOOST_CHECK_EQUAL(row->term, raft::term_t(3));
        BOOST_CHECK(row->config == new_config);
    });
}

// A group that stops writing releases its last record on the flush-round signal
// alone; see raft_commitlog::mark_segment_closed(). The queue is left at a single
// record, so no newer record tells that its segment is closed.
SEASTAR_TEST_CASE(test_groups_quiescent_group_releases_on_flush_round) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});
        raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);

        std::vector<raft::log_entry_ptr> entries;
        for (int i = 1; i <= 4; ++i) {
            entries.push_back(make_command_entry(raft::term_t(1), raft::index_t(i)));
        }
        co_await storage.store_log_entries(entries);
        for (const auto& entry : entries) {
            storage.note_applied(entry->idx);
        }
        co_await storage.store_commit_idx(entries.back()->idx);

        // Nothing has said the segment is closed, and no later record implies it.
        const auto before = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
        BOOST_CHECK_EQUAL(before->idx, raft::index_t(0));

        // What groups_manager's flush handler does on a (raft_groups, pos) round.
        storage.mark_segment_closed(db::replay_position(
                std::numeric_limits<db::segment_id_type>::max(), std::numeric_limits<db::position_type>::max()));

        const auto persisted = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
        BOOST_REQUIRE(persisted.has_value());
        BOOST_CHECK_EQUAL(persisted->idx, entries.back()->idx);
    });
}

// The other way a record learns that its segment is closed: a newer record follows it.
// A later batch landed in a newer segment, and a segment never reopens. Under steady
// writes this releases every record but the newest, with no flush round involved.
SEASTAR_TEST_CASE(test_groups_newer_record_closes_the_front_one) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});
        co_await storage.bootstrap(make_single_voter_config(), false);

        std::vector<raft::log_entry_ptr> first;
        for (int i = 1; i <= 3; ++i) {
            first.push_back(make_command_entry(raft::term_t(1), raft::index_t(i)));
        }
        co_await storage.store_log_entries(first);
        for (const auto& entry : first) {
            storage.note_applied(entry->idx);
        }
        co_await storage.store_commit_idx(first.back()->idx);

        // Committed and applied, but nothing says that the segment is closed.
        BOOST_CHECK_EQUAL((co_await raft_groups_storage::load_descriptor(qp, gid, test_shard))->idx, raft::index_t(0));

        co_await cl.force_new_active_segment();
        std::vector<raft::log_entry_ptr> second = {
            make_command_entry(raft::term_t(1), raft::index_t(4)),
            make_command_entry(raft::term_t(1), raft::index_t(5)),
        };
        co_await storage.store_log_entries(second);
        for (const auto& entry : second) {
            storage.note_applied(entry->idx);
        }
        co_await storage.store_commit_idx(second.back()->idx);

        // The first record went. The second is committed and applied as well, but it
        // is the newest and no round has named its segment, so it stays.
        BOOST_CHECK_EQUAL((co_await raft_groups_storage::load_descriptor(qp, gid, test_shard))->idx, first.back()->idx);
        {
            auto pin = storage.pin_target_table_for_apply(second.back()->idx);
            BOOST_CHECK(bool(pin));
        }
    });
}

// A batch is written under system.raft_groups, not under the tablet's table. The
// tablet's table gets a count on the segment only when a command is applied, with the
// reference the mutation takes to its memtable. So the commitlog asks the tablet's
// table to flush a segment only for commands that were applied, as for any write.
SEASTAR_TEST_CASE(test_groups_batch_is_accounted_to_raft_groups) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        // Nothing else writes under this id, so whatever the commitlog has for it comes
        // from this group.
        auto target_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, target_table, {});

        // A segment notes the time of a table's first write there when the table gets
        // its first count on it, so the commitlog has such a time for a table once a
        // segment was dirty for it.
        const auto has_been_dirty_for = [&cl] (table_id id) {
            return cl.min_gc_time(id) != gc_clock::time_point::max();
        };

        std::vector<raft::log_entry_ptr> entries = create_test_command_log(3);
        co_await storage.store_log_entries(entries);
        BOOST_CHECK(has_been_dirty_for(db::system_keyspace::raft_groups()->id()));
        BOOST_CHECK(!has_been_dirty_for(target_table));

        auto pin = storage.pin_target_table_for_apply(entries.front()->idx);
        BOOST_CHECK(has_been_dirty_for(target_table));
    });
}

// The reference a command is applied with comes from the front record: commands are
// applied in index order, and a record is released as soon as its last command is
// applied, so the command being applied is always there. The reference is one more
// count on that record's segment, at the segment start, whichever table it is
// accounted to. An index held by a later record is an internal error.
SEASTAR_TEST_CASE(test_groups_pin_for_apply_takes_the_front_records_segment) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});
        co_await storage.bootstrap(make_single_voter_config(), false);

        // Two records: the second batch goes to a segment of its own.
        std::vector<raft::log_entry_ptr> front_batch = {
            make_command_entry(raft::term_t(1), raft::index_t(1)),
            make_command_entry(raft::term_t(1), raft::index_t(2)),
        };
        co_await storage.store_log_entries(front_batch);
        co_await cl.force_new_active_segment();
        std::vector<raft::log_entry_ptr> next_batch = {
            make_command_entry(raft::term_t(1), raft::index_t(3)),
            make_command_entry(raft::term_t(1), raft::index_t(4)),
        };
        co_await storage.store_log_entries(next_batch);
        co_await storage.store_commit_idx(next_batch.back()->idx);

        db::segment_id_type front_segment = 0;
        {
            auto table_pin = storage.pin_target_table_for_apply(raft::index_t(1));
            auto raft_groups_pin = storage.pin_raft_groups_for_apply(raft::index_t(2));
            BOOST_REQUIRE(bool(table_pin));
            BOOST_REQUIRE(bool(raft_groups_pin));
            front_segment = table_pin.rp().id;
            BOOST_CHECK_EQUAL(raft_groups_pin.rp().id, front_segment);
            BOOST_CHECK_EQUAL(table_pin.rp().pos, 0u);
            BOOST_CHECK_EQUAL(raft_groups_pin.rp().pos, 0u);
        }

        {
            seastar::testing::scoped_no_abort_on_internal_error no_abort;
            for (const auto& entry : next_batch) {
                BOOST_CHECK_THROW(storage.pin_target_table_for_apply(entry->idx), std::runtime_error);
                BOOST_CHECK_THROW(storage.pin_raft_groups_for_apply(entry->idx), std::runtime_error);
            }
        }

        // Applying the front record's last command releases it: it is committed, and
        // the record after it shows that its segment is closed. The next record is then
        // the front one, in a newer segment.
        for (const auto& entry : front_batch) {
            storage.note_applied(entry->idx);
        }
        BOOST_CHECK_EQUAL((co_await raft_groups_storage::load_descriptor(qp, gid, test_shard))->idx,
                front_batch.back()->idx);
        auto next_pin = storage.pin_target_table_for_apply(next_batch.front()->idx);
        BOOST_REQUIRE(bool(next_pin));
        BOOST_CHECK_GT(next_pin.rp().id, front_segment);
    });
}

// A release hands the segment over to the system.raft_groups memtable: the descriptor
// goes there carrying a count on the segment, so the segment stays until the
// descriptor is in an sstable. One flush of that memtable makes the descriptor durable
// and lets the segment go.
SEASTAR_TEST_CASE(test_groups_released_segment_goes_with_the_raft_groups_flush) {
    return do_with_cql_env_small_segments([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});
        co_await storage.bootstrap(make_single_voter_config(), false);

        const auto entries = co_await store_until_two_more_dirty_segments(cl, storage);
        co_await storage.store_commit_idx(entries.back()->idx);
        storage.mark_segment_closed(round_past_every_segment());

        // Reporting the last command applied releases every record in one call. No
        // segment goes clean: each descriptor took a count on its record's segment
        // into the memtable.
        const auto dirty_held = cl.get_num_dirty_segments();
        storage.note_applied(entries.back()->idx);
        BOOST_REQUIRE_EQUAL(cl.get_num_dirty_segments(), dirty_held);
        BOOST_REQUIRE_EQUAL((co_await raft_groups_storage::load_descriptor(qp, gid, test_shard))->idx,
                entries.back()->idx);

        co_await env.local_db().find_column_family(db::system_keyspace::raft_groups()->id()).flush();

        // Coarse on purpose: other tables of the test environment have data in the
        // commitlog too, so only a segment holding nothing but this group's batches
        // goes clean.
        BOOST_CHECK_LT(cl.get_num_dirty_segments(), dirty_held);
    });
}

// Tearing a group down for good, because its tablet left the shard or its table was
// dropped, drops every reference at once and writes no descriptor: nothing will read
// this log again.
SEASTAR_TEST_CASE(test_groups_release_all_drops_every_reference) {
    return do_with_cql_env_small_segments([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});

        const auto entries = co_await store_until_two_more_dirty_segments(cl, storage);
        const auto dirty_held = cl.get_num_dirty_segments();

        storage.release_all();

        // Coarse for the same reason as in
        // test_groups_released_segment_goes_with_the_raft_groups_flush.
        BOOST_CHECK_LT(cl.get_num_dirty_segments(), dirty_held);
        BOOST_CHECK(!(co_await raft_groups_storage::load_descriptor(qp, gid, test_shard)).has_value());
        {
            seastar::testing::scoped_no_abort_on_internal_error no_abort;
            try {
                storage.pin_target_table_for_apply(entries.front()->idx);
                BOOST_FAIL("Expected no record to be left");
            } catch (...) {
                // Expected.
            }
        }
    });
}

// Destroying the storage without release_all(), as at shutdown, gives up no count: the
// segments stay dirty, so they stay on disk and the next start replays the group's log
// from them.
SEASTAR_TEST_CASE(test_groups_destruction_keeps_the_segments) {
    return do_with_cql_env_small_segments([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        uint64_t dirty_held = 0;
        {
            raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                    cl, dummy_table, {});
            co_await store_until_two_more_dirty_segments(cl, storage);
            dirty_held = cl.get_num_dirty_segments();
        }
        BOOST_CHECK_EQUAL(cl.get_num_dirty_segments(), dirty_held);
    });
}

// A batch whose commands are never applied must not wedge the queue. The gate waits
// for the record's last command, so an unapplied batch holds its record and every
// record behind it, and the segments stay dirty. note_applied() on the batch's last
// index is what the discard paths reach through note_batch_discarded();
// test_groups_dropped_table_batch_is_reported_as_applied drives the same release
// through state_machine::apply() instead.
SEASTAR_TEST_CASE(test_groups_discarded_batch_does_not_wedge_the_queue) {
    return do_with_cql_env_small_segments([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});
        raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);

        // Write until a segment is dirty, so the records hold real commands and the
        // gate has something to wait for.
        std::vector<raft::log_entry_ptr> dropped;
        raft::index_t next_idx{1};
        while (cl.get_num_dirty_segments() == 0) {
            std::vector<raft::log_entry_ptr> batch;
            for (int i = 0; i < 4; ++i) {
                batch.push_back(make_command_entry_sized(raft::term_t(1), next_idx, 64 * 1024));
                next_idx = next_idx + raft::index_t{1};
            }
            co_await storage.store_log_entries(batch);
            for (auto& entry : batch) {
                dropped.push_back(entry);
            }
        }
        BOOST_REQUIRE(!dropped.empty());

        // Nothing applied, so the gate still holds the front record.
        co_await storage.store_commit_idx(dropped.back()->idx);
        storage.mark_segment_closed(db::replay_position(
                std::numeric_limits<db::segment_id_type>::max(), std::numeric_limits<db::position_type>::max()));
        const auto stuck = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
        BOOST_CHECK_EQUAL(stuck->idx, raft::index_t(0));

        // note_applied() is the call the swallow paths make.
        storage.note_applied(dropped.back()->idx);

        // Every record is gone, so no index pins any more.
        {
            seastar::testing::scoped_no_abort_on_internal_error no_abort;
            try {
                storage.pin_target_table_for_apply(dropped.front()->idx);
                BOOST_FAIL("Expected the discarded batch's record to have been released");
            } catch (...) {
                // Expected: no record holds the index any more.
            }
        }

        const auto released = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
        BOOST_CHECK_EQUAL(released->idx, dropped.back()->idx);
    });
}

// apply() reaches note_batch_discarded() through its no_such_column_family
// handler when a DROP races the applier. The record's gate is its last command,
// and a dropped table applies no commands, so the handler must report the batch
// as applied.
SEASTAR_TEST_CASE(test_groups_dropped_table_batch_is_reported_as_applied) {
    return do_with_cql_env_small_segments([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        co_await env.execute_cql("CREATE TABLE ks.sc_dropped (pk int PRIMARY KEY, v int)");
        const auto schema = env.local_db().find_schema("ks", "sc_dropped");

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, schema->id(), {});
        raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);

        service::strong_consistency::raft_resize_tracker resize_tracker;
        auto state_machine = service::strong_consistency::make_state_machine(
                schema->id(), gid, env.local_db(), env.migration_manager().local(),
                env.get_system_keyspace().local(), env.get_messaging_service().local(), storage, resize_tracker,
                make_lw_shared<service::strong_consistency::state_machine_stats>());

        std::vector<raft::log_entry_ptr> batch = {
            make_mutation_entry(schema, raft::term_t(1), raft::index_t(1), 0, 13),
        };
        co_await storage.store_log_entries(batch);
        co_await storage.store_commit_idx(batch.back()->idx);
        storage.mark_segment_closed(db::replay_position(
                std::numeric_limits<db::segment_id_type>::max(), std::numeric_limits<db::position_type>::max()));

        // Committed and closed, nothing applied. The gate still holds.
        const auto stuck = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
        BOOST_CHECK_EQUAL(stuck->idx, raft::index_t(0));

        co_await env.execute_cql("DROP TABLE ks.sc_dropped");

        // apply() swallows the drop.
        co_await state_machine->apply(batch);

        const auto released = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
        BOOST_CHECK_EQUAL(released->idx, batch.back()->idx);
    });
}

// A resize marker entry going through the state machine: apply() writes its cell to the
// group's row, taking the reference for it from the record that holds the entry, and
// reports the entry as applied, so that the record can be released.
SEASTAR_TEST_CASE(test_groups_applied_resize_marker_reaches_the_row) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        co_await env.execute_cql("CREATE TABLE ks.sc_resized (pk int PRIMARY KEY, v int)");
        const auto schema = env.local_db().find_schema("ks", "sc_resized");

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, schema->id(), {});
        co_await storage.bootstrap(make_single_voter_config(), false);

        raft_resize_tracker resize_tracker;
        auto state_machine = make_state_machine(
                schema->id(), gid, env.local_db(), env.migration_manager().local(),
                env.get_system_keyspace().local(), env.get_messaging_service().local(), storage, resize_tracker,
                make_lw_shared<state_machine_stats>());

        // An hour ahead of this node's clock, as a leader with a faster clock stamps it.
        const auto leader_timestamp = api::new_timestamp()
                + std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::hours(1)).count();
        raft::command cmd;
        ser::serialize(cmd, raft_command{
                .change = resize_marker{.kind = resize_marker_kind::end_resize, .timestamp = leader_timestamp}});
        std::vector<raft::log_entry_ptr> batch = {
            make_lw_shared<raft::log_entry>(
                    raft::log_entry{.term = raft::term_t(1), .idx = raft::index_t(1), .data = std::move(cmd)}),
        };
        co_await storage.store_log_entries(batch);
        co_await storage.store_commit_idx(batch.back()->idx);
        storage.mark_segment_closed(round_past_every_segment());

        // Committed and closed, but not applied: the gate still holds.
        BOOST_CHECK_EQUAL((co_await raft_groups_storage::load_descriptor(qp, gid, test_shard))->idx, raft::index_t(0));

        co_await state_machine->apply(batch);

        auto rs = co_await qp.execute_internal(
                "SELECT end_resize FROM system.raft_groups WHERE shard = ? AND group_id = ?",
                {int16_t(test_shard), gid.id}, cql3::query_processor::cache_internal::no);
        BOOST_REQUIRE(!rs->empty());
        BOOST_CHECK_EQUAL(rs->one().get_as<api::timestamp_type>("end_resize"), leader_timestamp);
        BOOST_CHECK_EQUAL((co_await raft_groups_storage::load_descriptor(qp, gid, test_shard))->idx, batch.back()->idx);
    });
}

// The seals written into the group's row are loaded with the snapshot descriptor,
// and a later write replaces them all. In memory, only a seal newer than the last
// one is added.
SEASTAR_TEST_CASE(test_groups_seals_are_loaded_with_the_descriptor) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        {
            raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                    cl, dummy_table, {});
            raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
            co_await storage.bootstrap(raft::configuration({srv}), false);
        }

        for (const std::vector<raft_seal>& seals : {std::vector<raft_seal>{{.idx = raft::index_t(1), .ts = 10}},
                                                     std::vector<raft_seal>{{.idx = raft::index_t(2), .ts = 20},
                                                                            {.idx = raft::index_t(3), .ts = 30}}}) {
            auto m = make_seals_mutation(gid, test_shard, seals);
            co_await env.local_db().apply_in_memory(m, m.schema()->table(), db::rp_handle(), db::no_timeout);
        }

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});
        co_await storage.load_snapshot_descriptor();
        BOOST_CHECK(storage.seals() == (std::vector<raft_seal>{
            {.idx = raft::index_t(2), .ts = 20},
            {.idx = raft::index_t(3), .ts = 30},
        }));

        storage.add_seal({.idx = raft::index_t(3), .ts = 30});
        storage.add_seal({.idx = raft::index_t(1), .ts = 10});
        storage.add_seal({.idx = raft::index_t(4), .ts = 40});
        BOOST_CHECK(storage.seals() == (std::vector<raft_seal>{
            {.idx = raft::index_t(2), .ts = 20},
            {.idx = raft::index_t(3), .ts = 30},
            {.idx = raft::index_t(4), .ts = 40},
        }));
    });
}

// Installing a snapshot moves the row's snapshot index to it and forgets the stored entries
// it covers: what they said about terms and configurations is not written by a later release.
SEASTAR_TEST_CASE(test_groups_update_snapshot_on_disk) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});
        const auto snapshot_config = make_single_voter_config();
        co_await storage.bootstrap(snapshot_config, false);
        // The snapshot at 3 covers a configuration and two terms which the group must forget.
        std::vector<raft::log_entry_ptr> entries{
            make_command_entry(raft::term_t(1), raft::index_t(1)),
            make_config_entry(raft::term_t(1), raft::index_t(2), make_single_voter_config()),
            make_dummy_entry(raft::term_t(2), raft::index_t(3)),
            make_command_entry(raft::term_t(3), raft::index_t(4)),
            make_command_entry(raft::term_t(3), raft::index_t(5)),
        };
        co_await storage.store_log_entries(entries);
        auto load = [&] {
            return raft_groups_storage::load_descriptor(qp, gid, test_shard);
        };
        auto holds = [&] (raft::index_t idx) {
            seastar::testing::scoped_no_abort_on_internal_error no_abort;
            try {
                storage.pin_target_table_for_apply(idx);
                return true;
            } catch (...) {
                return false;
            }
        };

        // Across the only record: the entries above the snapshot stay.
        int row_writes = 0;
        co_await storage.update_snapshot_on_disk(raft::snapshot_descriptor{.idx = raft::index_t(3), .term = raft::term_t(2),
                .config = snapshot_config}, [&] (mutation&) { ++row_writes; });
        BOOST_CHECK_EQUAL(row_writes, 1);
        auto persisted = co_await load();
        BOOST_CHECK_EQUAL(persisted->idx, raft::index_t(3));
        BOOST_CHECK_EQUAL(persisted->term, raft::term_t(2));
        BOOST_CHECK_EQUAL(persisted->received_snapshot_idx, raft::index_t(3));
        BOOST_CHECK(!holds(raft::index_t(3)));
        BOOST_CHECK(holds(raft::index_t(4)));

        // The release of what is left writes its own term, and the configuration of the
        // snapshot: the one in the log was below it.
        co_await release_everything(storage, entries);
        persisted = co_await load();
        BOOST_CHECK_EQUAL(persisted->idx, raft::index_t(5));
        BOOST_CHECK_EQUAL(persisted->term, raft::term_t(3));
        BOOST_CHECK(persisted->config == snapshot_config);
        // A release leaves it alone.
        BOOST_CHECK_EQUAL(persisted->received_snapshot_idx, raft::index_t(3));

        // Above the whole log. A release which becomes possible while the row is written
        // has to wait: its write would be the newer one and move the index back to 7.
        const std::vector<raft::log_entry_ptr> more{
            make_command_entry(raft::term_t(3), raft::index_t(6)),
            make_command_entry(raft::term_t(3), raft::index_t(7)),
        };
        co_await storage.store_log_entries(more);
        co_await storage.store_commit_idx(raft::index_t(7));
        co_await storage.update_snapshot_on_disk(raft::snapshot_descriptor{.idx = raft::index_t(10), .term = raft::term_t(3),
                .config = snapshot_config}, [&] (mutation&) {
            storage.note_applied(raft::index_t(7));
            storage.mark_segment_closed(round_past_every_segment());
        });
        BOOST_CHECK(!holds(raft::index_t(7)));
        persisted = co_await load();
        BOOST_CHECK_EQUAL(persisted->idx, raft::index_t(10));
        BOOST_CHECK_EQUAL(persisted->received_snapshot_idx, raft::index_t(10));
    });
}

// Replacing the seals leaves only the given ones, in the row and in memory: the pending
// seals and the promoted one. A seal above the applied index is not reported as applied.
SEASTAR_TEST_CASE(test_groups_replace_seals) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};
        const std::vector<raft_seal> own{
            {.idx = raft::index_t(2), .ts = 20},
            {.idx = raft::index_t(3), .ts = 30},
        };
        const raft_seal promoted{.idx = raft::index_t(5), .ts = 50};
        const std::vector<raft_seal> taken{
            {.idx = raft::index_t(6), .ts = 60},
            {.idx = raft::index_t(8), .ts = 80},
        };

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});
        raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);
        for (const auto& seal : own) {
            storage.add_seal(seal);
            auto m = make_seals_mutation(gid, test_shard, storage.seals());
            co_await env.local_db().apply_in_memory(m, m.schema()->table(), db::rp_handle(), db::no_timeout);
        }
        auto load = [&] {
            return raft_groups_storage::load_descriptor(qp, gid, test_shard);
        };

        auto m = make_replace_seals_mutation(gid, test_shard, taken, promoted);
        co_await env.local_db().apply_in_memory(m, m.schema()->table(), db::rp_handle(), db::no_timeout);
        storage.replace_seals(taken, promoted);
        BOOST_CHECK(storage.seals() == taken);
        BOOST_CHECK(storage.promoted_seal() == promoted);
        auto persisted = co_await load();
        BOOST_CHECK(persisted->ledger.seals() == taken);
        BOOST_CHECK(persisted->ledger.promoted_seal() == promoted);

        BOOST_CHECK_EQUAL(storage.newest_applied_seal(), promoted.ts);
        storage.note_applied(raft::index_t(7));
        BOOST_CHECK_EQUAL(storage.newest_applied_seal(), taken[0].ts);
        storage.note_applied(raft::index_t(8));
        BOOST_CHECK_EQUAL(storage.newest_applied_seal(), taken[1].ts);

        // No seals at all.
        m = make_replace_seals_mutation(gid, test_shard, {}, std::nullopt);
        co_await env.local_db().apply_in_memory(m, m.schema()->table(), db::rp_handle(), db::no_timeout);
        storage.replace_seals({}, std::nullopt);
        BOOST_CHECK(storage.seals().empty());
        BOOST_CHECK(!storage.promoted_seal());
        BOOST_CHECK_EQUAL(storage.newest_applied_seal(), api::min_timestamp);
        persisted = co_await load();
        BOOST_CHECK(persisted->ledger.seals().empty());
        BOOST_CHECK(!persisted->ledger.promoted_seal());
    });
}

// Promoting a seal records it and removes it and every older seal, from the row and
// from memory. An older promotion applied again changes neither, and neither does
// adding a seal at or below the promoted one again.
SEASTAR_TEST_CASE(test_groups_promote_a_seal) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};
        const std::vector<raft_seal> seals{
            {.idx = raft::index_t(2), .ts = 20},
            {.idx = raft::index_t(3), .ts = 30},
            {.idx = raft::index_t(4), .ts = 40},
        };
        const std::vector<raft_seal> expected_seals{seals.back()};
        const raft_seal expected_promoted = seals[1];

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});
        raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);
        for (const auto& seal : seals) {
            storage.add_seal(seal);
            auto m = make_seals_mutation(gid, test_shard, storage.seals());
            co_await env.local_db().apply_in_memory(m, m.schema()->table(), db::rp_handle(), db::no_timeout);
        }

        auto m = make_promote_seal_mutation(gid, test_shard, seals[1], storage.seals());
        co_await env.local_db().apply_in_memory(m, m.schema()->table(), db::rp_handle(), db::no_timeout);
        storage.promote_seal(seals[1].idx);
        // The row is written only for a promotion memory accepts; see apply_promote().
        storage.promote_seal(seals[0].idx);
        BOOST_CHECK(storage.seals() == expected_seals);
        BOOST_CHECK(storage.promoted_seal() == expected_promoted);

        raft_groups_storage restarted(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});
        co_await restarted.load_snapshot_descriptor();
        BOOST_CHECK(restarted.seals() == expected_seals);
        BOOST_CHECK(restarted.promoted_seal() == expected_promoted);

        // With no seals left, only the promoted one tells that an older seal is old.
        restarted.promote_seal(seals[2].idx);
        restarted.add_seal(seals[1]);
        BOOST_CHECK(restarted.seals().empty());

        const auto persisted = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
        BOOST_CHECK(persisted->ledger.seals() == expected_seals);
        BOOST_CHECK(persisted->ledger.promoted_seal() == expected_promoted);
    });
}

// A TRUNCATE entry is told from a retry of its request by its log index. The same
// request at the same index is the same entry applied a second time, which happens
// after a restart. It truncates again: the writes ahead of it in the log were applied
// again before it, and they must go. The same request at another index is a retry by a
// coordinator that did not know whether its first attempt was committed. It is skipped,
// or it would delete the writes made between the two.
SEASTAR_TEST_CASE(test_apply_truncate_command_tells_the_same_entry_from_a_retry) {
    auto db_cfg_ptr = make_shared<db::config>();
    db_cfg_ptr->experimental_features({db::experimental_features_t::feature::STRONGLY_CONSISTENT_TABLES});
    db_cfg_ptr->tablets_mode_for_new_keyspaces(db::tablets_mode_t::mode::enabled);
    cql_test_config cfg(std::move(db_cfg_ptr));
    // One tablet, so that the whole table is the tablet being truncated.
    cfg.initial_tablets = 1;
    // The truncate finds the tablet by its raft group.
    cfg.strongly_consistent_tables = true;

    return do_with_cql_env([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();

        co_await env.execute_cql("CREATE TABLE ks.sc_truncated (pk int PRIMARY KEY, v int)");
        const auto schema = env.local_db().find_schema("ks", "sc_truncated");
        const auto table = schema->id();
        // The tablet's data is on the shard hosting the tablet, and the truncate record
        // goes to the group's row of that shard.
        const auto& tmap = env.local_db().get_token_metadata().tablets().get_tablet_map(table);
        const auto owner = tmap.get_tablet_info(locator::tablet_id(0)).replicas.front().shard;
        const auto gid = tmap.get_tablet_raft_info(locator::tablet_id(0)).group_id;
        // The first tablet goes to shard 0, so the queries below can run here.
        BOOST_REQUIRE_EQUAL(owner, this_shard_id());

        truncate_record record;
        const auto apply_at = [&] (raft::index_t idx, const truncate_command& tc) -> future<> {
            co_await env.db().invoke_on(owner, [&] (replica::database& db) {
                // No segment reference: the entry is not in the commitlog here.
                return apply_truncate_command(db, table, gid, idx, tc, record, db::rp_handle());
            });
        };
        const auto write_row = [&] () -> future<> {
            co_await env.execute_cql("INSERT INTO ks.sc_truncated (pk, v) VALUES (1, 1)",
                    std::make_unique<cql3::query_options>(db::consistency_level::QUORUM, std::vector<cql3::raw_value>{}));
        };
        const auto count_rows = [&] () -> future<size_t> {
            auto msg = co_await env.execute_cql("SELECT pk FROM ks.sc_truncated WHERE pk = 1");
            co_return dynamic_pointer_cast<cql_transport::messages::result_message::rows>(msg)->rs().result_set().size();
        };

        const truncate_command request{.truncated_at = api::new_timestamp(), .request_id = utils::make_random_uuid()};

        co_await write_row();
        co_await apply_at(raft::index_t(7), request);
        BOOST_CHECK_EQUAL(co_await count_rows(), 0u);
        auto persisted = co_await raft_groups_storage::load_truncate_record(qp, gid, owner);
        BOOST_CHECK_EQUAL(persisted.truncated_at, request.truncated_at);
        BOOST_CHECK(persisted.last_truncate_request_id == request.request_id);
        BOOST_CHECK_EQUAL(persisted.truncate_index, raft::index_t(7));
        BOOST_CHECK(record.last_truncate_request_id == request.request_id);
        BOOST_CHECK_EQUAL(record.truncate_index, raft::index_t(7));

        // A write, then a retry of the request committed at index 9.
        co_await write_row();
        co_await apply_at(raft::index_t(9), request);
        BOOST_CHECK_EQUAL(co_await count_rows(), 1u);
        BOOST_CHECK_EQUAL(record.truncate_index, raft::index_t(7));
        persisted = co_await raft_groups_storage::load_truncate_record(qp, gid, owner);
        BOOST_CHECK_EQUAL(persisted.truncate_index, raft::index_t(7));

        // The entry at 7 applied again.
        co_await apply_at(raft::index_t(7), request);
        BOOST_CHECK_EQUAL(co_await count_rows(), 0u);

        // Another request truncates at whatever index it is committed, and replaces the record.
        const truncate_command other{.truncated_at = request.truncated_at + 1, .request_id = utils::make_random_uuid()};
        co_await write_row();
        co_await apply_at(raft::index_t(12), other);
        BOOST_CHECK_EQUAL(co_await count_rows(), 0u);
        persisted = co_await raft_groups_storage::load_truncate_record(qp, gid, owner);
        BOOST_CHECK_EQUAL(persisted.truncated_at, other.truncated_at);
        BOOST_CHECK(persisted.last_truncate_request_id == other.request_id);
        BOOST_CHECK_EQUAL(persisted.truncate_index, raft::index_t(12));
    }, std::move(cfg));
}
