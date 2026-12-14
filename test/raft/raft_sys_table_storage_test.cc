/*
 * Copyright (C) 2020-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <seastar/testing/test_case.hh>
#include <seastar/testing/on_internal_error.hh>
#include <array>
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
#include "service/strong_consistency/raft_groups_storage.hh"
#include "db/commitlog/raft_commitlog_replay_buffer.hh"
#include "dht/fixed_shard.hh"

#include "test/lib/cql_test_env.hh"
#include "cql3/query_processor.hh"
#include "cql3/untyped_result_set.hh"
#include "replica/database.hh"
#include "db/system_keyspace.hh"

#include "gms/inet_address_serializer.hh"

#include "locator/tablets.hh"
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

// Same, with a small disk budget: a few megabytes of held references push the
// commitlog over its limit, so allocate_segment() runs a flush round of its own.
static future<> do_with_cql_env_small_commitlog(std::function<future<>(cql_test_env&)> func) {
    auto db_cfg_ptr = make_shared<db::config>();
    auto& db_cfg = *db_cfg_ptr;
    db_cfg.experimental_features({db::experimental_features_t::feature::STRONGLY_CONSISTENT_TABLES});
    db_cfg.commitlog_segment_size_in_mb(1);
    // The commitlog gives each shard commitlog_total_space_in_mb / this_smp_shard_count()
    // (max_disk_size). Scale the total so every shard gets 16MB at any shard count;
    // a 1MB share stalls add_mutation() under a held filler segment.
    db_cfg.commitlog_total_space_in_mb(16 * seastar::this_smp_shard_count());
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

        std::vector<raft::log_entry_ptr> entries = create_test_log();

        // Simulate a commitlog replay by populating replayed_data_per_group
        replayed_data_per_group replayed_data;
        for (auto& e : entries) {
            replayed_data.entries.push_back(e);
        }

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, std::move(replayed_data));

        raft::log_entries loaded_entries = co_await storage.load_log();

        BOOST_CHECK_EQUAL(entries.size(), loaded_entries.size());
        for (size_t i = 0, end = entries.size(); i != end; ++i) {
            BOOST_CHECK(*entries[i] == *loaded_entries[i]);
        }
    });
}

// truncate_log() drops the indexes at or above the cut: the survivors still have
// a record holding them, the truncated indexes do not.
SEASTAR_TEST_CASE(test_groups_truncate_log) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});

        std::vector<raft::log_entry_ptr> entries = create_test_log(3, 20);
        co_await storage.store_log_entries(entries);

        co_await storage.truncate_log(entries.back()->idx);

        for (size_t i = 0; i + 1 < entries.size(); ++i) {
            auto pin = storage.pin_target_table_for_apply(entries[i]->idx);
            BOOST_CHECK(bool(pin));
        }

        // The truncated index is not held by any record.
        {
            seastar::testing::scoped_no_abort_on_internal_error no_abort;
            try {
                storage.pin_target_table_for_apply(entries.back()->idx);
                BOOST_FAIL("Expected on_internal_error for a truncated index");
            } catch (...) {
                // Expected.
            }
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
        BOOST_CHECK_EQUAL(co_await raft_groups_storage::load_commit_idx(qp, gid, test_shard), raft::index_t(0));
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
        replayed_data_per_group replayed_data0;
        for (auto& e : entries) {
            replayed_data0.entries.push_back(e);
        }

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
        // releasing shard 0's record must leave shard 1's row alone. Replayed
        // entries are not a record, so store them to get one.
        co_await storage0.store_log_entries(entries);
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

// Test store_descriptor: advances the persisted descriptor,
// and refuses to go backwards (guard against repeated replays).
SEASTAR_TEST_CASE(test_groups_store_descriptor) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});

        // Initially no snapshot
        auto snp0 = co_await storage.load_snapshot_descriptor();
        BOOST_CHECK(!snp0.id);

        // Advance snapshot index to 10
        co_await raft_groups_storage::store_descriptor(qp, gid, test_shard,
                raft::index_t(10), raft::term_t(3), raft::configuration{}, {});

        auto snp1 = co_await storage.load_snapshot_descriptor();
        BOOST_CHECK_EQUAL(snp1.idx, raft::index_t(10));
        BOOST_CHECK_EQUAL(snp1.term, raft::term_t(3));

        // Advance further to 20
        co_await raft_groups_storage::store_descriptor(qp, gid, test_shard,
                raft::index_t(20), raft::term_t(4), raft::configuration{}, {});

        auto snp2 = co_await storage.load_snapshot_descriptor();
        BOOST_CHECK_EQUAL(snp2.idx, raft::index_t(20));
        BOOST_CHECK_EQUAL(snp2.term, raft::term_t(4));

        // Attempt to go backwards to 15 — should be a no-op
        co_await raft_groups_storage::store_descriptor(qp, gid, test_shard,
                raft::index_t(15), raft::term_t(3), raft::configuration{}, {});

        auto snp3 = co_await storage.load_snapshot_descriptor();
        BOOST_CHECK_EQUAL(snp3.idx, raft::index_t(20));
        BOOST_CHECK_EQUAL(snp3.term, raft::term_t(4));

        // Same index — should also be a no-op
        co_await raft_groups_storage::store_descriptor(qp, gid, test_shard,
                raft::index_t(20), raft::term_t(5), raft::configuration{}, {});

        auto snp4 = co_await storage.load_snapshot_descriptor();
        BOOST_CHECK_EQUAL(snp4.idx, raft::index_t(20));
        BOOST_CHECK_EQUAL(snp4.term, raft::term_t(4));
    });
}

// Test load_commit_idx_if_persisted: separates "this shard persists nothing about the
// group" from "persisted, but nothing committed yet". Both read as commit index 0
// through load_commit_idx(), and replay has to tell them apart.
SEASTAR_TEST_CASE(test_groups_load_commit_idx_if_persisted) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        // Nothing was ever written for this group.
        BOOST_CHECK(!(co_await raft_groups_storage::load_commit_idx_if_persisted(qp, gid, test_shard)));
        BOOST_CHECK_EQUAL(co_await raft_groups_storage::load_commit_idx(qp, gid, test_shard), raft::index_t(0));

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard, cl, dummy_table, {});

        // Bootstrapped, nothing committed yet: state exists, commit index is still 0.
        co_await storage.bootstrap(raft::configuration{}, false);
        auto persisted = co_await raft_groups_storage::load_commit_idx_if_persisted(qp, gid, test_shard);
        BOOST_REQUIRE(persisted.has_value());
        BOOST_CHECK_EQUAL(*persisted, raft::index_t(0));

        // store_commit_idx() is in-memory, so the row moves only when a record is
        // released. Release one, and the persisted index is that record's last.
        std::vector<raft::log_entry_ptr> entries = create_test_command_log(3);
        co_await storage.store_log_entries(entries);
        for (const auto& entry : entries) {
            storage.note_applied(entry->idx);
        }
        co_await storage.store_commit_idx(entries.back()->idx);
        storage.mark_segment_closed(db::replay_position(
                std::numeric_limits<db::segment_id_type>::max(), std::numeric_limits<db::position_type>::max()));
        persisted = co_await raft_groups_storage::load_commit_idx_if_persisted(qp, gid, test_shard);
        BOOST_REQUIRE(persisted.has_value());
        BOOST_CHECK_EQUAL(*persisted, entries.back()->idx);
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

        BOOST_CHECK(!(co_await raft_groups_storage::load_commit_idx_if_persisted(qp, gid, test_shard)));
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

        BOOST_CHECK(!(co_await raft_groups_storage::load_commit_idx_if_persisted(qp, gid0, 0)));
        BOOST_CHECK(!(co_await storage_g0_s0.load_snapshot_descriptor()).id);

        BOOST_CHECK(co_await raft_groups_storage::load_commit_idx_if_persisted(qp, gid0, 1));
        BOOST_CHECK((co_await storage_g0_s1.load_snapshot_descriptor()).id);

        BOOST_CHECK(co_await raft_groups_storage::load_commit_idx_if_persisted(qp, gid1, 0));
        BOOST_CHECK((co_await storage_g1_s0.load_snapshot_descriptor()).id);
    });
}

// A resize marker applied after an erase stamped ahead of this node's clock, as after a
// backwards clock step, survives it: the marker is written at the row's counter, which is seeded
// above the erase. It holds the leader's timestamp, and a later erase takes it with the row.
SEASTAR_TEST_CASE(test_groups_resize_marker_after_erase_ahead) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};
        const auto ahead = api::new_timestamp()
                + std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::hours(1)).count();
        const auto load_marker = [&] () -> future<std::optional<api::timestamp_type>> {
            auto rs = co_await qp.execute_internal(
                    "SELECT end_resize FROM system.raft_groups WHERE shard = ? AND group_id = ?",
                    {int16_t(test_shard), gid.id}, cql3::query_processor::cache_internal::no);
            if (rs->empty() || !rs->one().has("end_resize")) {
                co_return std::nullopt;
            }
            co_return rs->one().get_as<api::timestamp_type>("end_resize");
        };

        co_await qp.execute_internal(
                "DELETE FROM system.raft_groups USING TIMESTAMP ? WHERE shard = ? AND group_id = ?",
                {ahead, int16_t(test_shard), gid.id}, cql3::query_processor::cache_internal::no);

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                *env.local_db().commitlog(), table_id(utils::UUID_gen::get_time_UUID()), {});
        co_await storage.load_snapshot_descriptor();
        const resize_marker marker{.kind = resize_marker_kind::end_resize, .timestamp = ahead};
        auto m = make_resize_marker_mutation(gid, test_shard, marker, storage.next_row_timestamp());
        co_await env.local_db().apply_in_memory(m, m.schema()->table(), db::rp_handle(), db::no_timeout);
        const auto loaded = co_await load_marker();
        BOOST_REQUIRE(loaded);
        BOOST_CHECK_EQUAL(*loaded, ahead);

        co_await raft_groups_storage::erase_persisted_state(qp, gid, test_shard);
        BOOST_CHECK(!co_await load_marker());
    });
}

// The truncate record is stamped by this node's clock, not by the leader's truncated_at, so a
// plain erase takes it with the row, and a record written after another is stamped above it.
SEASTAR_TEST_CASE(test_groups_erase_persisted_state_takes_truncate_record) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};
        const auto ahead = api::new_timestamp()
                + std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::hours(1)).count();
        truncate_record record{.truncated_at = ahead, .last_truncate_request_id = utils::make_random_uuid(),
                .truncate_index = raft::index_t(3)};
        co_await raft_groups_storage::store_truncate_record(env.local_db(), gid, test_shard, record);
        const auto loaded = co_await raft_groups_storage::load_truncate_record(qp, gid, test_shard);
        BOOST_CHECK_EQUAL(loaded.truncated_at, ahead);
        BOOST_CHECK_EQUAL(loaded.written_at, record.written_at);
        BOOST_CHECK_LT(loaded.written_at, ahead);

        truncate_record next{.truncated_at = ahead + 1, .last_truncate_request_id = utils::make_random_uuid(),
                .truncate_index = raft::index_t(5), .written_at = loaded.written_at};
        co_await raft_groups_storage::store_truncate_record(env.local_db(), gid, test_shard, next);
        BOOST_CHECK_GT(next.written_at, loaded.written_at);
        BOOST_CHECK_EQUAL((co_await raft_groups_storage::load_truncate_record(qp, gid, test_shard)).truncate_index, raft::index_t(5));

        co_await raft_groups_storage::erase_persisted_state(qp, gid, test_shard);
        BOOST_CHECK_EQUAL((co_await raft_groups_storage::load_truncate_record(qp, gid, test_shard)).truncated_at, api::min_timestamp);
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
        co_await raft_groups_storage::store_truncate_record(env.local_db(), gid, test_shard, record);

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
            co_return (co_await raft_groups_storage::load_descriptor(env.local_qp(), gid, test_shard)).sstables_to_delete;
        };
        auto store = [&] (const generations& added, const generations& removed) {
            auto m = make_sstables_to_delete_mutation(gid, test_shard, added, removed, storage.next_row_timestamp());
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
            auto m = make_sstables_to_delete_mutation(gid, test_shard, added, {}, storage.next_row_timestamp());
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

// Test truncate_log at an index inside the record's range: the record is clamped,
// so the indexes below the cut are still held and the indexes at or above it are not.
SEASTAR_TEST_CASE(test_groups_truncate_log_then_get_handles_for_remaining) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});

        std::vector<raft::log_entry_ptr> entries = create_test_log(3, 20);
        co_await storage.store_log_entries(entries);

        co_await storage.truncate_log(entries[1]->idx);

        auto pin = storage.pin_target_table_for_apply(entries[0]->idx);
        BOOST_CHECK(bool(pin));

        {
            seastar::testing::scoped_no_abort_on_internal_error no_abort;
            for (size_t i = 1; i < entries.size(); ++i) {
                try {
                    storage.pin_target_table_for_apply(entries[i]->idx);
                    BOOST_FAIL("Expected on_internal_error for a truncated index");
                } catch (...) {
                    // Expected.
                }
            }
        }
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
        BOOST_CHECK_EQUAL(held.idx, raft::index_t(0));

        // Committing the rest releases the record.
        co_await storage.store_commit_idx(entries.back()->idx);
        const auto released = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
        BOOST_CHECK_EQUAL(released.idx, entries.back()->idx);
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

        const auto persisted = co_await raft_groups_storage::load_commit_idx(qp, gid, test_shard);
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

// truncate_log() clamps the record it lands inside and adds a truncation record,
// which the next release persists. The commitlog is append-only, so the discarded
// entries stay on disk and the truncation record is all replay has to spot them.
SEASTAR_TEST_CASE(test_groups_truncate_persists_the_truncation_record) {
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
        for (int i = 1; i <= 10; ++i) {
            entries.push_back(make_command_entry(raft::term_t(1), raft::index_t(i)));
        }
        co_await storage.store_log_entries(entries);

        // A new leader overwrites from 6.
        co_await storage.truncate_log(raft::index_t(6));

        // 1..5 survive, so the record is still there and still holds them.
        {
            auto pin = storage.pin_target_table_for_apply(raft::index_t(5));
            BOOST_CHECK(bool(pin));
        }

        // The release writes both the clamped index and the truncation record.
        std::vector<raft::log_entry_ptr> survivors(entries.begin(), entries.begin() + 5);
        co_await release_everything(storage, survivors);

        const auto persisted = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
        BOOST_CHECK(persisted.exists);
        BOOST_CHECK_EQUAL(persisted.idx, raft::index_t(5));
        BOOST_REQUIRE_EQUAL(persisted.truncations.size(), 1);
        BOOST_CHECK_EQUAL(persisted.truncations[0].from, raft::index_t(6));
        BOOST_CHECK_EQUAL(persisted.truncations[0].to, raft::index_t(10));
        BOOST_CHECK_GT(persisted.truncations[0].segment, 0u);
    });
}

// A truncation reaching back past the newest segment pops those records whole,
// one truncation record each, and clamps the one it lands inside. All of them
// reach the row.
SEASTAR_TEST_CASE(test_groups_truncate_pops_whole_records) {
    return do_with_cql_env_small_segments([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});
        raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);

        // Fill more than one 1MB segment, so the group ends up with several records.
        std::vector<raft::log_entry_ptr> all;
        raft::index_t next{1};
        for (int batch = 0; batch < 8; ++batch) {
            std::vector<raft::log_entry_ptr> entries;
            for (int i = 0; i < 4; ++i) {
                entries.push_back(make_command_entry_sized(raft::term_t(1), next, 64 * 1024));
                next = next + raft::index_t{1};
            }
            co_await storage.store_log_entries(entries);
            all.insert(all.end(), entries.begin(), entries.end());
        }

        // Index 6 is in the second batch, near the start of the log, so several later
        // records go too.
        const auto cut = raft::index_t(6);
        co_await storage.truncate_log(cut);

        // Everything from the cut on is gone from the log...
        {
            seastar::testing::scoped_no_abort_on_internal_error no_abort;
            try {
                storage.pin_target_table_for_apply(cut);
                BOOST_FAIL("Expected no record to hold a truncated index");
            } catch (...) {
            }
        }
        // ...and 1..5 are still held.
        {
            auto pin = storage.pin_target_table_for_apply(raft::index_t(5));
            BOOST_CHECK(bool(pin));
        }

        std::vector<raft::log_entry_ptr> survivors(all.begin(), all.begin() + 5);
        co_await release_everything(storage, survivors);

        const auto persisted = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
        BOOST_CHECK_EQUAL(persisted.idx, raft::index_t(5));
        // The records tile exactly what was discarded. Their order in the row is
        // not part of the contract: replay keys a cursor on each record's own
        // segment.
        BOOST_REQUIRE_GT(persisted.truncations.size(), 1);
        auto sorted = persisted.truncations;
        std::ranges::sort(sorted, {}, &service::strong_consistency::truncation_record::from);
        BOOST_CHECK_EQUAL(sorted.front().from, cut);
        BOOST_CHECK_EQUAL(sorted.back().to, all.back()->idx);
        raft::index_t expected_next = cut;
        std::unordered_set<db::segment_id_type> segments;
        for (const auto& truncation : sorted) {
            BOOST_CHECK_EQUAL(truncation.from, expected_next);
            BOOST_CHECK_LE(truncation.from, truncation.to);
            BOOST_CHECK_GT(truncation.segment, 0u);
            // One record per segment: a segment's live tail is one range.
            BOOST_CHECK(segments.insert(truncation.segment).second);
            expected_next = truncation.to + raft::index_t{1};
        }
        // Later entries went to later segments, so ranges ascend with segment ids.
        for (size_t i = 0; i + 1 < sorted.size(); ++i) {
            BOOST_CHECK_LT(sorted[i].segment, sorted[i + 1].segment);
        }
    });
}

// Truncating everything leaves no record to release, so the truncation records
// wait in memory for the next release. Losing them lets stale copies replay.
SEASTAR_TEST_CASE(test_groups_truncations_survive_until_the_next_release) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});
        raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);

        std::vector<raft::log_entry_ptr> first;
        for (int i = 1; i <= 4; ++i) {
            first.push_back(make_command_entry(raft::term_t(1), raft::index_t(i)));
        }
        co_await storage.store_log_entries(first);

        // Nothing is left to release, so the row is untouched for now.
        co_await storage.truncate_log(raft::index_t(1));
        auto after_truncate = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
        BOOST_CHECK_EQUAL(after_truncate.idx, raft::index_t(0));
        BOOST_CHECK(after_truncate.truncations.empty());

        std::vector<raft::log_entry_ptr> second;
        for (int i = 1; i <= 3; ++i) {
            second.push_back(make_command_entry(raft::term_t(2), raft::index_t(i)));
        }
        co_await storage.store_log_entries(second);
        co_await release_everything(storage, second);

        // The release carries the earlier truncation to disk.
        const auto persisted = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
        BOOST_CHECK_EQUAL(persisted.idx, raft::index_t(3));
        BOOST_CHECK_EQUAL(persisted.term, raft::term_t(2));
        BOOST_REQUIRE_EQUAL(persisted.truncations.size(), 1);
        BOOST_CHECK_EQUAL(persisted.truncations[0].from, raft::index_t(1));
        BOOST_CHECK_EQUAL(persisted.truncations[0].to, raft::index_t(4));
    });
}

// The seals written into the group's row are loaded with the snapshot descriptor,
// oldest first, and the same seal written twice is kept once. In memory, only a
// seal newer than the last one is added.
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

        for (const raft_seal seal : {raft_seal{.idx = raft::index_t(3), .ts = 30},
                                     raft_seal{.idx = raft::index_t(2), .ts = 20},
                                     raft_seal{.idx = raft::index_t(2), .ts = 20}}) {
            auto m = make_seal_mutation(gid, test_shard, seal, api::new_timestamp());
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

// Removing a seal removes it and every older seal, from the row and from memory.
SEASTAR_TEST_CASE(test_groups_remove_seals_up_to_a_seal) {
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
        const std::vector<raft_seal> expected{seals.back()};

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});
        raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);
        for (const auto& seal : seals) {
            auto m = make_seal_mutation(gid, test_shard, seal, storage.next_row_timestamp());
            co_await env.local_db().apply_in_memory(m, m.schema()->table(), db::rp_handle(), db::no_timeout);
            storage.add_seal(seal);
        }

        auto m = make_remove_seals_mutation(gid, test_shard, std::span(seals).first(2), storage.next_row_timestamp());
        co_await env.local_db().apply_in_memory(m, m.schema()->table(), db::rp_handle(), db::no_timeout);
        storage.remove_seals(seals[1]);
        BOOST_CHECK(storage.seals() == expected);

        raft_groups_storage restarted(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});
        co_await restarted.load_snapshot_descriptor();
        BOOST_CHECK(restarted.seals() == expected);
    });
}

// Installing a snapshot moves the row's snapshot index to it and forgets the stored entries
// it covers: their copies are recorded as truncations, so that a replay skips them, and what
// they said about terms and configurations is not written by a later release.
SEASTAR_TEST_CASE(test_groups_update_snapshot_on_disk) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});
        raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        raft::config_member other{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        const raft::configuration snapshot_config({srv});
        co_await storage.bootstrap(snapshot_config, false);
        // The snapshot at 3 covers a configuration and two terms which the group must forget.
        std::vector<raft::log_entry_ptr> entries{
            make_command_entry(raft::term_t(1), raft::index_t(1)),
            make_lw_shared<raft::log_entry>(raft::log_entry{.term = raft::term_t(1), .idx = raft::index_t(2),
                    .data = raft::configuration({srv, other})}),
            make_lw_shared<raft::log_entry>(raft::log_entry{.term = raft::term_t(2), .idx = raft::index_t(3),
                    .data = raft::log_entry::dummy{}}),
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
                .config = snapshot_config}, [&] (mutation&, api::timestamp_type) { ++row_writes; });
        BOOST_CHECK_EQUAL(row_writes, 1);
        auto persisted = co_await load();
        BOOST_CHECK_EQUAL(persisted.idx, raft::index_t(3));
        BOOST_CHECK_EQUAL(persisted.term, raft::term_t(2));
        BOOST_CHECK_EQUAL(persisted.received_snapshot_idx, raft::index_t(3));
        BOOST_REQUIRE_EQUAL(persisted.truncations.size(), 1);
        BOOST_CHECK_EQUAL(persisted.truncations[0].from, raft::index_t(1));
        BOOST_CHECK_EQUAL(persisted.truncations[0].to, raft::index_t(3));
        BOOST_CHECK(!holds(raft::index_t(3)));
        BOOST_CHECK(holds(raft::index_t(4)));

        // The release of what is left writes its own term, and the configuration of the
        // snapshot: the one in the log was below it.
        co_await release_everything(storage, entries);
        persisted = co_await load();
        BOOST_CHECK_EQUAL(persisted.idx, raft::index_t(5));
        BOOST_CHECK_EQUAL(persisted.term, raft::term_t(3));
        BOOST_CHECK(persisted.config == snapshot_config);
        // A release leaves it alone.
        BOOST_CHECK_EQUAL(persisted.received_snapshot_idx, raft::index_t(3));

        // Above the whole log. A release which becomes possible while the row is written
        // has to wait: its write would be the newer one and move the index back to 7.
        const std::vector<raft::log_entry_ptr> more{
            make_command_entry(raft::term_t(3), raft::index_t(6)),
            make_command_entry(raft::term_t(3), raft::index_t(7)),
        };
        co_await storage.store_log_entries(more);
        co_await storage.store_commit_idx(raft::index_t(7));
        co_await storage.update_snapshot_on_disk(raft::snapshot_descriptor{.idx = raft::index_t(10), .term = raft::term_t(3),
                .config = snapshot_config}, [&] (mutation&, api::timestamp_type) {
            storage.note_applied(raft::index_t(7));
            storage.mark_segment_closed(db::replay_position(
                    std::numeric_limits<db::segment_id_type>::max(), std::numeric_limits<db::position_type>::max()));
        });
        BOOST_CHECK(!holds(raft::index_t(7)));
        persisted = co_await load();
        BOOST_CHECK_EQUAL(persisted.idx, raft::index_t(10));
        BOOST_REQUIRE_EQUAL(persisted.truncations.size(), 2);
        BOOST_CHECK_EQUAL(persisted.truncations[1].from, raft::index_t(6));
        BOOST_CHECK_EQUAL(persisted.truncations[1].to, raft::index_t(7));
    });
}

// A snapshot which lands in a segment whose tail raft has cut and written again, and one
// which covers a whole record and a part of the next: replay, which tries the truncations
// of a segment in the order they were written, drops exactly the copies at or below it.
SEASTAR_TEST_CASE(test_groups_update_snapshot_on_disk_replay_drop) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        const raft::configuration config({srv});
        auto make_entries = [] (raft::term_t term, int first, int last) {
            std::vector<raft::log_entry_ptr> entries;
            for (int i = first; i <= last; ++i) {
                entries.push_back(make_command_entry(term, raft::index_t(i)));
            }
            return entries;
        };
        auto cursors_of = [] (const std::vector<truncation_record>& truncations, db::segment_id_type segment) {
            db::raft_buffer_detail::segment_cursors cursors;
            for (const auto& truncation : truncations) {
                if (truncation.segment == segment) {
                    cursors.push_back(db::raft_buffer_detail::truncation_cursor{
                            .from = truncation.from, .to = truncation.to, .next = truncation.from});
                }
            }
            return cursors;
        };

        {
            raft::group_id gid{utils::UUID_gen::get_time_UUID()};
            raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                    cl, dummy_table, {});
            co_await storage.bootstrap(config, false);
            // 1..6, then raft cuts from 4 and writes 4..5 again, into the same segment.
            const auto old_leader = make_entries(raft::term_t(1), 1, 6);
            co_await storage.store_log_entries(old_leader);
            co_await storage.truncate_log(raft::index_t(4));
            const auto new_leader = make_entries(raft::term_t(2), 4, 5);
            co_await storage.store_log_entries(new_leader);

            co_await storage.update_snapshot_on_disk(raft::snapshot_descriptor{.idx = raft::index_t(4), .term = raft::term_t(2),
                    .config = config}, [] (mutation&, api::timestamp_type) {});
            const auto persisted = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
            BOOST_CHECK_EQUAL(persisted.idx, raft::index_t(4));
            BOOST_REQUIRE_EQUAL(persisted.truncations.size(), 2);
            BOOST_REQUIRE_EQUAL(persisted.truncations[0].segment, persisted.truncations[1].segment);
            // The copies in write order: the old 1..6 all go, of the new 4..5 only 5 stays.
            auto cursors = cursors_of(persisted.truncations, persisted.truncations[0].segment);
            BOOST_CHECK(db::raft_buffer_detail::drop_truncated_copies(cursors, old_leader).empty());
            const auto survivors = db::raft_buffer_detail::drop_truncated_copies(cursors, new_leader);
            BOOST_REQUIRE_EQUAL(survivors.size(), 1);
            BOOST_CHECK_EQUAL(survivors.front()->idx, raft::index_t(5));
            BOOST_CHECK_EQUAL(survivors.front()->term, raft::term_t(2));
        }

        {
            raft::group_id gid{utils::UUID_gen::get_time_UUID()};
            raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                    cl, dummy_table, {});
            co_await storage.bootstrap(config, false);
            // Two records: 1..3 in one segment, 4..6 in the next.
            const auto first = make_entries(raft::term_t(1), 1, 3);
            co_await storage.store_log_entries(first);
            co_await cl.force_new_active_segment();
            const auto second = make_entries(raft::term_t(1), 4, 6);
            co_await storage.store_log_entries(second);

            co_await storage.update_snapshot_on_disk(raft::snapshot_descriptor{.idx = raft::index_t(5), .term = raft::term_t(1),
                    .config = config}, [] (mutation&, api::timestamp_type) {});
            const auto persisted = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
            BOOST_CHECK_EQUAL(persisted.idx, raft::index_t(5));
            BOOST_REQUIRE_EQUAL(persisted.truncations.size(), 2);
            BOOST_REQUIRE_LT(persisted.truncations[0].segment, persisted.truncations[1].segment);
            auto first_cursors = cursors_of(persisted.truncations, persisted.truncations[0].segment);
            BOOST_CHECK(db::raft_buffer_detail::drop_truncated_copies(first_cursors, first).empty());
            auto second_cursors = cursors_of(persisted.truncations, persisted.truncations[1].segment);
            const auto survivors = db::raft_buffer_detail::drop_truncated_copies(second_cursors, second);
            BOOST_REQUIRE_EQUAL(survivors.size(), 1);
            BOOST_CHECK_EQUAL(survivors.front()->idx, raft::index_t(6));
        }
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
            auto m = make_seal_mutation(gid, test_shard, seal, storage.next_row_timestamp());
            co_await env.local_db().apply_in_memory(m, m.schema()->table(), db::rp_handle(), db::no_timeout);
            storage.add_seal(seal);
        }
        auto load = [&] {
            return raft_groups_storage::load_descriptor(qp, gid, test_shard);
        };

        auto m = make_replace_seals_mutation(gid, test_shard, taken, promoted, storage.next_row_timestamp());
        co_await env.local_db().apply_in_memory(m, m.schema()->table(), db::rp_handle(), db::no_timeout);
        storage.replace_seals(taken, promoted);
        BOOST_CHECK(storage.seals() == taken);
        BOOST_CHECK(storage.promoted_seal() == promoted);
        auto persisted = co_await load();
        BOOST_CHECK(persisted.ledger.seals() == taken);
        BOOST_CHECK(persisted.ledger.promoted_seal() == promoted);

        BOOST_CHECK_EQUAL(storage.newest_applied_seal(), promoted.ts);
        storage.note_applied(raft::index_t(7));
        BOOST_CHECK_EQUAL(storage.newest_applied_seal(), taken[0].ts);
        storage.note_applied(raft::index_t(8));
        BOOST_CHECK_EQUAL(storage.newest_applied_seal(), taken[1].ts);

        // No seals at all.
        m = make_replace_seals_mutation(gid, test_shard, {}, std::nullopt, storage.next_row_timestamp());
        co_await env.local_db().apply_in_memory(m, m.schema()->table(), db::rp_handle(), db::no_timeout);
        storage.replace_seals({}, std::nullopt);
        BOOST_CHECK(storage.seals().empty());
        BOOST_CHECK(!storage.promoted_seal());
        BOOST_CHECK_EQUAL(storage.newest_applied_seal(), api::min_timestamp);
        persisted = co_await load();
        BOOST_CHECK(persisted.ledger.seals().empty());
        BOOST_CHECK(!persisted.ledger.promoted_seal());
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
            auto m = make_seal_mutation(gid, test_shard, seal, storage.next_row_timestamp());
            co_await env.local_db().apply_in_memory(m, m.schema()->table(), db::rp_handle(), db::no_timeout);
            storage.add_seal(seal);
        }

        auto m = make_promote_seal_mutation(gid, test_shard, seals[1], storage.seals(), storage.next_row_timestamp());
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
        BOOST_CHECK(persisted.ledger.seals() == expected_seals);
        BOOST_CHECK(persisted.ledger.promoted_seal() == expected_promoted);
    });
}

// A release leaves the truncations cell alone when the history has not moved. A
// release rewrites the whole list, and the list grows with every leader change.
// The cell is independent of the other cells, so skipping it keeps the last value.
SEASTAR_TEST_CASE(test_groups_unchanged_truncations_are_not_rewritten) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});
        raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);

        // A truncation, then a release that carries it to the row.
        std::vector<raft::log_entry_ptr> first;
        for (int i = 1; i <= 4; ++i) {
            first.push_back(make_command_entry(raft::term_t(1), raft::index_t(i)));
        }
        co_await storage.store_log_entries(first);
        co_await storage.truncate_log(raft::index_t(1));

        std::vector<raft::log_entry_ptr> second;
        for (int i = 1; i <= 3; ++i) {
            second.push_back(make_command_entry(raft::term_t(2), raft::index_t(i)));
        }
        co_await storage.store_log_entries(second);
        co_await release_everything(storage, second);

        const auto writetime_of_truncations = [&] () -> future<int64_t> {
            const auto cql = format("SELECT WRITETIME(truncations) AS wt FROM system.{} "
                    "WHERE shard = ? AND group_id = ?", db::system_keyspace::RAFT_GROUPS);
            auto rs = co_await qp.execute_internal(cql, {int16_t(test_shard), gid.id},
                    cql3::query_processor::cache_internal::no);
            BOOST_REQUIRE(!rs->empty());
            co_return rs->one().get_as<api::timestamp_type>("wt");
        };

        const auto after_first = co_await writetime_of_truncations();

        // A second release, with no truncation in between.
        std::vector<raft::log_entry_ptr> third;
        for (int i = 4; i <= 6; ++i) {
            third.push_back(make_command_entry(raft::term_t(2), raft::index_t(i)));
        }
        co_await storage.store_log_entries(third);
        co_await release_everything(storage, third);

        const auto persisted = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
        BOOST_CHECK_EQUAL(persisted.idx, raft::index_t(6));
        // The history is still there, read back intact...
        BOOST_REQUIRE_EQUAL(persisted.truncations.size(), 1);
        BOOST_CHECK_EQUAL(persisted.truncations[0].from, raft::index_t(1));
        BOOST_CHECK_EQUAL(persisted.truncations[0].to, raft::index_t(4));
        // ...but the cell was not written again.
        BOOST_CHECK_EQUAL(co_await writetime_of_truncations(), after_first);
    });
}

// A group that stops writing releases its last record on the flush-round signal
// alone; raft_commitlog::closed_up_to() describes that signal. The queue is left
// at a single record, so the queue.size() > 1 arm cannot release it.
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
        BOOST_CHECK_EQUAL(before.idx, raft::index_t(0));

        // What groups_manager's flush handler does on a (raft_groups, pos) round.
        storage.mark_segment_closed(db::replay_position(
                std::numeric_limits<db::segment_id_type>::max(), std::numeric_limits<db::position_type>::max()));

        const auto persisted = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
        BOOST_REQUIRE(persisted.exists);
        BOOST_CHECK_EQUAL(persisted.idx, entries.back()->idx);
    });
}

// Records the flush requests a release makes, in place of groups_manager's.
struct flush_request_log {
    std::vector<std::pair<db::cf_id_type, db::replay_position>> requests;

    service::strong_consistency::flush_request_fn recorder() {
        return [this](db::cf_id_type id, db::replay_position pos) {
            requests.emplace_back(id, pos);
        };
    }

    bool asked_for(db::cf_id_type id, db::replay_position pos) const {
        return std::ranges::find(requests, std::pair(id, pos)) != requests.end();
    }
};

// Giving up a group's segments asks the tablet table to flush what apply() left
// in them. release_all() is the teardown path, a tablet migrating away or its
// table dropped, and it writes no descriptor, so the records' raft_groups
// references just go. The per-command references apply() put in the tablet
// table's memtable belong to the memtable, and a segment's flush round happens
// once, so once the round is past nothing else asks for them.
SEASTAR_TEST_CASE(test_groups_giving_up_the_segments_asks_the_table_to_flush) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto target_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        flush_request_log flushes;
        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, target_table, {}, flushes.recorder());
        raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);

        std::vector<raft::log_entry_ptr> entries;
        for (int i = 1; i <= 4; ++i) {
            entries.push_back(make_command_entry(raft::term_t(1), raft::index_t(i)));
        }
        co_await storage.store_log_entries(entries);
        const auto segment = storage.pin_target_table_for_apply(entries.back()->idx).rp().id;

        // Applied 2 of 4: the gate still waits for the last command, but two
        // per-command references are already in the tablet table's memtable.
        storage.note_applied(raft::index_t(2));
        co_await storage.store_commit_idx(entries.back()->idx);
        storage.mark_segment_closed(db::replay_position(
                std::numeric_limits<db::segment_id_type>::max(), std::numeric_limits<db::position_type>::max()));
        BOOST_REQUIRE_EQUAL((co_await raft_groups_storage::load_descriptor(qp, gid, test_shard)).idx,
                raft::index_t(0));
        BOOST_REQUIRE(flushes.requests.empty());

        storage.release_all();

        // Only the tablet table: no descriptor was written, so raft_groups holds nothing.
        const auto expected = db::replay_position(segment + 1, 0);
        BOOST_CHECK(flushes.asked_for(target_table, expected));
        BOOST_CHECK(!flushes.asked_for(db::system_keyspace::raft_groups()->id(), expected));
        BOOST_CHECK_EQUAL(flushes.requests.size(), 1u);
    });
}

// Test: giving up segments whose flush round is still ahead asks for nothing.
// The flush round names the tablet table by itself, so asking as well is pure cost.
SEASTAR_TEST_CASE(test_groups_giving_up_before_the_round_asks_for_nothing) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto target_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        flush_request_log flushes;
        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, target_table, {}, flushes.recorder());
        raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);

        std::vector<raft::log_entry_ptr> entries;
        for (int i = 1; i <= 4; ++i) {
            entries.push_back(make_command_entry(raft::term_t(1), raft::index_t(i)));
        }
        co_await storage.store_log_entries(entries);
        storage.note_applied(raft::index_t(2));

        // Deliberately no mark_segment_closed(), and the commitlog's own flush
        // position is still below this segment, so the round is ahead.
        storage.release_all();

        BOOST_CHECK(flushes.requests.empty());
    });
}

// Test: a record with no command asks for nothing when the segments are given
// up, because apply() never put a reference into the tablet table for it.
SEASTAR_TEST_CASE(test_groups_giving_up_a_command_free_segment_asks_for_nothing) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto target_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        flush_request_log flushes;
        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, target_table, {}, flushes.recorder());
        raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);

        std::vector<raft::log_entry_ptr> entries;
        for (int i = 1; i <= 3; ++i) {
            entries.push_back(make_lw_shared<raft::log_entry>(raft::log_entry{
                    .term = raft::term_t(1), .idx = raft::index_t(i), .data = raft::log_entry::dummy{}}));
        }
        co_await storage.store_log_entries(entries);

        // Past its round, so only the missing command keeps it from asking.
        storage.mark_segment_closed(db::replay_position(
                std::numeric_limits<db::segment_id_type>::max(), std::numeric_limits<db::position_type>::max()));
        flushes.requests.clear();

        storage.release_all();

        BOOST_CHECK(flushes.requests.empty());
    });
}

// A flush round nobody told the group about still counts. A round can happen
// with no groups_manager handler registered, since commitlog replay writes a
// group's recovered tail long before groups_manager::start() registers one, and
// a round never repeats for the same segment. So the release gate also reads the
// commitlog's own flush position; without that half of closed_up_to() a record
// in this state is never releasable.
SEASTAR_TEST_CASE(test_groups_release_reads_the_commitlogs_flush_position) {
    return do_with_cql_env_small_commitlog([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto target_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        flush_request_log flushes;
        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, target_table, {}, flushes.recorder());
        raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);

        std::vector<raft::log_entry_ptr> entries;
        for (int i = 1; i <= 3; ++i) {
            entries.push_back(make_command_entry(raft::term_t(1), raft::index_t(i)));
        }
        co_await storage.store_log_entries(entries);
        // pin_target_table_for_apply() returns a reference at the segment start: only its id is the record's.
        const auto record_segment = storage.pin_target_table_for_apply(entries.back()->idx).rp().id;

        // Unrelated writes under a table of their own, until the commitlog runs
        // a round covering the group's segment. The references are held: a filler
        // segment that goes clean is recycled without ever costing disk space, and
        // the disk limit makes the commitlog flush.
        const auto filler_table = table_id(utils::UUID_gen::get_time_UUID());
        const auto payload = bytes(64 * 1024, int8_t('x'));
        std::vector<db::rp_handle> filler_held;
        for (int written = 0; cl.flush_position().id <= record_segment; ++written) {
            filler_held.push_back(co_await cl.add_mutation(filler_table, payload.size(),
                    db::commitlog::force_sync::no, [&payload](db::commitlog::output& dst) {
                dst.write(reinterpret_cast<const char*>(payload.data()), payload.size());
            }));
            // 64KB a time against a 16MB budget: a round is due long before this.
            BOOST_REQUIRE_LT(written, 2048);
        }

        // Committed and applied, with the closure known only to the commitlog.
        for (const auto& entry : entries) {
            storage.note_applied(entry->idx);
        }
        co_await storage.store_commit_idx(entries.back()->idx);

        const auto persisted = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
        BOOST_CHECK_EQUAL(persisted.idx, entries.back()->idx);
        // And the release knew its round was past, so it asked for the flush.
        BOOST_CHECK(flushes.asked_for(db::system_keyspace::raft_groups()->id(),
                db::replay_position(record_segment + 1, 0)));
    });
}

// A record released after its segment's flush round asks both of its tables to
// flush, one position past the segment. The commitlog names a closed segment's
// dirty tables exactly once (segment_manager::_flush_position), and this
// record's descriptor enters the raft_groups memtable after that round, so
// without the release's own request the segment stays on disk for good.
SEASTAR_TEST_CASE(test_groups_release_after_the_round_asks_for_the_flush) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto target_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        flush_request_log flushes;
        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, target_table, {}, flushes.recorder());
        raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);

        std::vector<raft::log_entry_ptr> entries;
        for (int i = 1; i <= 4; ++i) {
            entries.push_back(make_command_entry(raft::term_t(1), raft::index_t(i)));
        }
        co_await storage.store_log_entries(entries);
        // The segment the record holds.
        const auto segment = storage.pin_target_table_for_apply(entries.back()->idx).rp().id;

        for (const auto& entry : entries) {
            storage.note_applied(entry->idx);
        }
        co_await storage.store_commit_idx(entries.back()->idx);
        // Nothing has said the segment is closed, so nothing was released yet.
        BOOST_REQUIRE(flushes.requests.empty());

        // The round, as groups_manager's flush handler reports it.
        storage.mark_segment_closed(db::replay_position(
                std::numeric_limits<db::segment_id_type>::max(), std::numeric_limits<db::position_type>::max()));

        // One past the segment, above every position in it, so the request covers
        // the whole segment.
        const auto expected = db::replay_position(segment + 1, 0);
        BOOST_CHECK(flushes.asked_for(target_table, expected));
        BOOST_CHECK(flushes.asked_for(db::system_keyspace::raft_groups()->id(), expected));
        // Exactly those two: one record released, one request per table.
        BOOST_CHECK_EQUAL(flushes.requests.size(), 2u);
    });
}

// A record released before its segment's flush round asks for nothing. The
// record goes because a newer one exists in the queue, so the round is still
// ahead, and that round covers everything the record put in the segment: both
// tables are dirty there already. Asking as well is pure cost.
SEASTAR_TEST_CASE(test_groups_release_before_the_round_asks_for_nothing) {
    return do_with_cql_env_small_segments([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto target_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        flush_request_log flushes;
        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, target_table, {}, flushes.recorder());
        raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);

        // Write, commit and apply until a release happens. With no mark_segment_closed()
        // and no flush round this early, only a newer record makes the front releasable,
        // which means the group rolling to a new segment. A non-zero index is the signal,
        // since bootstrap() above already wrote a descriptor at index 0.
        raft::index_t next_idx{1};
        while (true) {
            std::vector<raft::log_entry_ptr> batch;
            for (int i = 0; i < 4; ++i) {
                batch.push_back(make_command_entry_sized(raft::term_t(1), next_idx, 64 * 1024));
                next_idx = next_idx + raft::index_t{1};
            }
            co_await storage.store_log_entries(batch);
            for (const auto& entry : batch) {
                storage.note_applied(entry->idx);
            }
            co_await storage.store_commit_idx(batch.back()->idx);
            if ((co_await raft_groups_storage::load_descriptor(qp, gid, test_shard)).idx > raft::index_t(0)) {
                break;
            }
            // A 1MB segment holds far fewer than this many 64KB entries.
            BOOST_REQUIRE_LT(next_idx.value(), 4096u);
        }

        BOOST_CHECK(flushes.requests.empty());
    });
}

// A record holding no command asks only system.raft_groups to flush. apply()
// never sees dummies or configurations, so the tablet table got no per-command
// reference into this segment, and the batch's own reference goes with the pop.
// Nothing of this group's is left there for the tablet table to flush.
SEASTAR_TEST_CASE(test_groups_record_without_commands_asks_only_for_raft_groups) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto target_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        flush_request_log flushes;
        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, target_table, {}, flushes.recorder());
        raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);

        std::vector<raft::log_entry_ptr> entries;
        for (int i = 1; i <= 3; ++i) {
            entries.push_back(make_lw_shared<raft::log_entry>(raft::log_entry{
                    .term = raft::term_t(1), .idx = raft::index_t(i), .data = raft::log_entry::dummy{}}));
        }
        co_await storage.store_log_entries(entries);
        const auto segment = storage.pin_target_table_for_apply(entries.back()->idx).rp().id;

        // last_cmd() is disengaged, so committing and closing is all it waits for.
        co_await storage.store_commit_idx(entries.back()->idx);
        storage.mark_segment_closed(db::replay_position(
                std::numeric_limits<db::segment_id_type>::max(), std::numeric_limits<db::position_type>::max()));

        const auto expected = db::replay_position(segment + 1, 0);
        BOOST_CHECK(flushes.asked_for(db::system_keyspace::raft_groups()->id(), expected));
        BOOST_CHECK(!flushes.asked_for(target_table, expected));
        BOOST_CHECK_EQUAL(flushes.requests.size(), 1u);
    });
}

// The flush requests a release makes are enough to reclaim the segment. The
// tests above check which requests are made; this test performs the requests as
// groups_manager does and requires segments to go clean. Without the requests
// nothing is freed: pin_raft_groups moved into the descriptor mutation and the round is past.
SEASTAR_TEST_CASE(test_groups_requested_flushes_reclaim_the_segment) {
    return do_with_cql_env_small_segments([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto target_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        flush_request_log flushes;
        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, target_table, {}, flushes.recorder());
        raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);

        // Fill until two more segments are dirty than the environment already
        // had. Only closed segments are counted dirty and only they can be
        // reclaimed; the count is shard-global, so the bound is relative.
        const auto dirty_before = cl.get_num_dirty_segments();
        raft::index_t next_idx{1};
        std::vector<raft::log_entry_ptr> entries;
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
        BOOST_REQUIRE(!entries.empty());

        // The round for the front record's segment, before anything is releasable.
        const auto front_segment = storage.pin_target_table_for_apply(entries.front()->idx).rp().id;
        storage.mark_segment_closed(db::replay_position(front_segment + 1, 0));

        const auto dirty_after_round = cl.get_num_dirty_segments();
        BOOST_REQUIRE_GT(dirty_after_round, 0u);

        // Now the release: it moves pin_raft_groups into the descriptor mutation, so the
        // segment stays held by the raft_groups memtable, and its round is past.
        for (const auto& entry : entries) {
            storage.note_applied(entry->idx);
        }
        co_await storage.store_commit_idx(entries.back()->idx);
        // Its round is past, so its request has to be there.
        BOOST_REQUIRE(flushes.asked_for(db::system_keyspace::raft_groups()->id(),
                db::replay_position(front_segment + 1, 0)));

        // What groups_manager::request_flush() does for each of them.
        for (const auto& [id, pos] : flushes.requests) {
            if (auto table = env.local_db().get_tables_metadata().get_table_if_exists(id)) {
                co_await table->flush_memtables(pos);
            }
        }

        // The check is coarse on purpose: other tables of the test environment
        // also have data in these segments, and every released record hands its
        // pin_raft_groups to the same raft_groups memtable, so one flush covers them all.
        // The check does pin one fact: withholding the requests frees nothing.
        BOOST_CHECK_LT(cl.get_num_dirty_segments(), dirty_after_round);
    });
}

// An index is pinned from the record holding it, wherever that record sits in the
// queue. Demanding the front record would turn an unreleased front, which a failed
// descriptor write leaves behind, into an internal error that stops the group.
SEASTAR_TEST_CASE(test_groups_pin_for_apply_finds_an_index_past_the_front_record) {
    return do_with_cql_env_small_segments([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, dummy_table, {});
        raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);

        std::vector<raft::log_entry_ptr> entries;
        raft::index_t next_idx{1};
        const auto write_batch = [&] () -> future<> {
            std::vector<raft::log_entry_ptr> batch;
            for (int i = 0; i < 4; ++i) {
                batch.push_back(make_command_entry_sized(raft::term_t(1), next_idx, 64 * 1024));
                next_idx = next_idx + raft::index_t{1};
            }
            co_await storage.store_log_entries(batch);
            entries.insert(entries.end(), batch.begin(), batch.end());
        };
        // Write until the newest entry pins a different segment from the first, so the
        // group holds a second record behind the front one. Nothing is applied and the
        // commit index stays at 0, so neither record is released.
        co_await write_batch();
        const auto front_segment = storage.pin_target_table_for_apply(entries.front()->idx).rp().id;
        while (storage.pin_target_table_for_apply(entries.back()->idx).rp().id == front_segment) {
            co_await write_batch();
            BOOST_REQUIRE_LT(next_idx.value(), 4096u);
        }

        // Each index pins the record holding it. The first entry still pins the front
        // record, the ids only move forward, and the last entry is past the front.
        BOOST_REQUIRE_EQUAL(storage.pin_target_table_for_apply(entries.front()->idx).rp().id, front_segment);
        auto previous_segment = front_segment;
        for (const auto& entry : entries) {
            auto pin = storage.pin_target_table_for_apply(entry->idx);
            BOOST_REQUIRE(bool(pin));
            BOOST_REQUIRE_GE(pin.rp().id, previous_segment);
            previous_segment = pin.rp().id;
        }
        BOOST_CHECK_GT(previous_segment, front_segment);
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
        BOOST_CHECK_EQUAL(stuck.idx, raft::index_t(0));

        // note_applied() is the call the swallow paths make.
        storage.note_applied(dropped.back()->idx);

        // The record is gone, so no index it held pins any more. A pin of a later
        // index proves nothing: pin_target_table_for_apply() searches the queue.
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
        BOOST_CHECK_EQUAL(released.idx, dropped.back()->idx);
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
                locator::global_tablet_id{.table = schema->id(), .tablet = locator::tablet_id(0)},
                dht::token_range::make_open_ended_both_sides(),
                gid, env.local_db(), env.migration_manager().local(),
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
        BOOST_CHECK_EQUAL(stuck.idx, raft::index_t(0));

        co_await env.execute_cql("DROP TABLE ks.sc_dropped");

        // apply() swallows the drop.
        co_await state_machine->apply(batch);

        const auto released = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
        BOOST_CHECK_EQUAL(released.idx, batch.back()->idx);
    });
}

// The truncation records a release persists are exactly what replay needs to
// drop the superseded copies: this test feeds the write side's output to the
// read side's rule, for a rewrite in a term above and below the truncated one.
SEASTAR_TEST_CASE(test_groups_persisted_truncations_drive_the_replay_drop) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        auto dummy_table = table_id(utils::UUID_gen::get_time_UUID());
        for (const auto& [old_term, new_term] : {std::pair{raft::term_t(1), raft::term_t(2)},
                std::pair{raft::term_t(3), raft::term_t(2)}}) {
            raft::group_id gid{utils::UUID_gen::get_time_UUID()};

            raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                    cl, dummy_table, {});
            raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
            co_await storage.bootstrap(raft::configuration({srv}), false);

            // The log holds 1..3 in term 1 and 4..6 in old_term. A new leader truncates
            // from 4 and rewrites 4..5 in new_term; new_term < old_term is the Raft paper's
            // Figure 8. Terms never decrease along a log, so 1..3 use term 1.
            std::vector<raft::log_entry_ptr> old_leader;
            for (int i = 1; i <= 6; ++i) {
                old_leader.push_back(make_command_entry(i <= 3 ? raft::term_t(1) : old_term, raft::index_t(i)));
            }
            co_await storage.store_log_entries(old_leader);
            co_await storage.truncate_log(raft::index_t(4));

            std::vector<raft::log_entry_ptr> new_leader;
            for (int i = 4; i <= 5; ++i) {
                new_leader.push_back(make_command_entry(new_term, raft::index_t(i)));
            }
            co_await storage.store_log_entries(new_leader);
            co_await release_everything(storage, new_leader);

            const auto persisted = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
            BOOST_REQUIRE_EQUAL(persisted.truncations.size(), 1);
            // snapshot_term is the term of the entry at snapshot_idx, the rewrite's.
            BOOST_CHECK_EQUAL(persisted.idx, raft::index_t(5));
            BOOST_CHECK_EQUAL(persisted.term, new_term);

            // Replay reads the copies in write order: the old leader's 1..6, then the
            // new leader's 4..5.
            db::raft_buffer_detail::segment_cursors cursors;
            for (const auto& truncation : persisted.truncations) {
                cursors.push_back(db::raft_buffer_detail::truncation_cursor{
                        .from = truncation.from, .to = truncation.to, .next = truncation.from});
            }
            auto survivors = db::raft_buffer_detail::drop_truncated_copies(cursors, old_leader);
            BOOST_REQUIRE_EQUAL(survivors.size(), 3);
            BOOST_CHECK_EQUAL(survivors.back()->idx, raft::index_t(3));
            // The new leader's copies are not covered by any record, so they stand.
            BOOST_CHECK_EQUAL(drop_truncated_copies(cursors, new_leader).size(), 2);
        }
    });
}
