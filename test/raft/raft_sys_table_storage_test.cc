/*
 * Copyright (C) 2020-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <seastar/testing/test_case.hh>
#include <seastar/testing/thread_test_case.hh>
#include <seastar/testing/on_internal_error.hh>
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

// The schema_changed the leader appends ahead of the first write of `s`'s version.
static raft::log_entry_ptr make_schema_changed_entry(const schema_ptr& s, raft::term_t term, raft::index_t idx) {
    raft::command cmd;
    ser::serialize(cmd, service::strong_consistency::raft_command{
            .change = service::strong_consistency::schema_changed{
                    .version = s->version(), .mapping = s->get_column_mapping(),
                    // The oldest, reached by any node that has a group0 schema version.
                    .group0_schema_version = table_schema_version(utils::UUID_gen::min_time_UUID())}});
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

// Test that erase_persisted_state() deletes a resize marker stamped by a clock ahead of this
// node's once it is given the marker's timestamp, and only then.
SEASTAR_TEST_CASE(test_groups_erase_persisted_state_above_markers) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};
        const auto ahead = api::new_timestamp()
                + std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::hours(1)).count();

        co_await qp.execute_internal(
                "INSERT INTO system.raft_groups (shard, group_id, end_resize) VALUES (?, ?, true) USING TIMESTAMP ?",
                {int16_t(test_shard), gid.id, ahead}, cql3::query_processor::cache_internal::no);
        const auto marker_present = [&] () -> future<bool> {
            auto rs = co_await qp.execute_internal(
                    "SELECT end_resize FROM system.raft_groups WHERE shard = ? AND group_id = ?",
                    {int16_t(test_shard), gid.id}, cql3::query_processor::cache_internal::no);
            co_return !rs->empty() && rs->one().has("end_resize");
        };

        co_await raft_groups_storage::erase_persisted_state(qp, gid, test_shard);
        BOOST_CHECK(co_await marker_present());

        co_await raft_groups_storage::erase_persisted_state(qp, gid, test_shard, ahead);
        BOOST_CHECK(!co_await marker_present());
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

        service::strong_consistency::raft_resize_tracker resize_tracker(env.get_system_keyspace().local());
        auto state_machine = service::strong_consistency::make_state_machine(
                locator::global_tablet_id{.table = schema->id(), .tablet = locator::tablet_id(0)},
                gid, env.local_db(), env.migration_manager().local(),
                env.get_system_keyspace().local(), storage, resize_tracker,
                make_lw_shared<service::strong_consistency::state_machine_stats>());

        std::vector<raft::log_entry_ptr> batch = {
            make_schema_changed_entry(schema, raft::term_t(1), raft::index_t(1)),
            make_mutation_entry(schema, raft::term_t(1), raft::index_t(2), 0, 13),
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

// The release of a schema_changed adds its version to the row's list as the one in effect,
// with no flush, and the row keeps the earlier versions for the writes the segments still
// hold. The version in effect announced again, as a new term does, changes nothing, and
// another version announced again moves to the end.
SEASTAR_TEST_CASE(test_groups_schema_switch_lists_the_versions_in_the_row) {
    return do_with_cql_env_small_segments([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        co_await env.execute_cql("CREATE TABLE ks.sc_switch (pk int PRIMARY KEY, v int)");
        const auto schema = env.local_db().find_schema("ks", "sc_switch");
        auto& table = env.local_db().find_column_family(schema->id());

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, schema->id(), {});
        raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);

        service::strong_consistency::raft_resize_tracker resize_tracker(env.get_system_keyspace().local());
        auto state_machine = service::strong_consistency::make_state_machine(
                locator::global_tablet_id{.table = schema->id(), .tablet = locator::tablet_id(0)},
                gid, env.local_db(), env.migration_manager().local(),
                env.get_system_keyspace().local(), storage, resize_tracker,
                make_lw_shared<service::strong_consistency::state_machine_stats>());

        // Committed and closed before the apply, so that the apply releases the record.
        const auto apply = [&] (std::vector<raft::log_entry_ptr> batch) -> future<> {
            co_await storage.store_log_entries(batch);
            co_await storage.store_commit_idx(batch.back()->idx);
            storage.mark_segment_closed(db::replay_position(
                    std::numeric_limits<db::segment_id_type>::max(), std::numeric_limits<db::position_type>::max()));
            co_await state_machine->apply(std::move(batch));
        };
        const auto listed_versions = [&] () -> future<std::vector<table_schema_version>> {
            std::vector<table_schema_version> versions;
            for (const auto& record : (co_await raft_groups_storage::load_descriptor(qp, gid, test_shard)).schema_changes) {
                versions.push_back(record.change.version);
            }
            co_return versions;
        };

        const auto switches_before = table.get_stats().memtable_switch_count;
        co_await apply({
            make_schema_changed_entry(schema, raft::term_t(1), raft::index_t(1)),
            make_mutation_entry(schema, raft::term_t(1), raft::index_t(2), 0, 13),
        });
        BOOST_CHECK((co_await listed_versions()) == std::vector{schema->version()});

        co_await apply({make_schema_changed_entry(schema, raft::term_t(2), raft::index_t(3))});
        BOOST_CHECK((co_await listed_versions()) == std::vector{schema->version()});

        co_await env.execute_cql("ALTER TABLE ks.sc_switch ADD w int");
        const auto altered = env.local_db().find_schema("ks", "sc_switch");
        co_await apply({
            make_schema_changed_entry(altered, raft::term_t(2), raft::index_t(4)),
            make_mutation_entry(altered, raft::term_t(2), raft::index_t(5), 1, 14),
        });
        BOOST_CHECK((co_await listed_versions()) == (std::vector{schema->version(), altered->version()}));

        co_await apply({
            make_schema_changed_entry(schema, raft::term_t(2), raft::index_t(6)),
            make_mutation_entry(schema, raft::term_t(2), raft::index_t(7), 2, 15),
        });
        BOOST_CHECK((co_await listed_versions()) == (std::vector{altered->version(), schema->version()}));
        BOOST_CHECK_EQUAL(table.get_stats().memtable_switch_count, switches_before);
    });
}

// The leader announcing a version again takes its group0 schema version from the storage,
// before the release that puts the announcement in the row and after it.
SEASTAR_TEST_CASE(test_groups_listed_group0_schema_version) {
    return do_with_cql_env_small_segments([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};

        co_await env.execute_cql("CREATE TABLE ks.sc_listed (pk int PRIMARY KEY, v int)");
        const auto schema = env.local_db().find_schema("ks", "sc_listed");
        co_await env.execute_cql("ALTER TABLE ks.sc_listed ADD w int");
        const auto altered = env.local_db().find_schema("ks", "sc_listed");

        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                *env.local_db().commitlog(), schema->id(), {});
        raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);

        const auto announcement = [] (const schema_ptr& s) {
            return service::strong_consistency::schema_changed{.version = s->version(), .mapping = s->get_column_mapping(),
                    .group0_schema_version = table_schema_version(utils::UUID_gen::get_time_UUID())};
        };
        const auto first = announcement(schema);
        const auto second = announcement(altered);
        const std::vector<raft::log_entry_ptr> entries{make_schema_changed_entry(schema, raft::term_t(1), raft::index_t(1)),
                make_schema_changed_entry(altered, raft::term_t(1), raft::index_t(2))};
        BOOST_CHECK(!storage.listed_group0_schema_version(schema->version()));

        co_await storage.store_log_entries({entries[0]});
        storage.note_schema_changed(raft::index_t(1), first);
        storage.note_applied(raft::index_t(1));
        BOOST_CHECK(storage.listed_group0_schema_version(schema->version()) == first.group0_schema_version);

        co_await storage.store_log_entries({entries[1]});
        storage.note_schema_changed(raft::index_t(2), second);
        co_await release_everything(storage, entries);
        BOOST_CHECK_EQUAL((co_await raft_groups_storage::load_descriptor(qp, gid, test_shard)).schema_changes.size(), 2u);
        BOOST_CHECK(storage.listed_group0_schema_version(schema->version()) == first.group0_schema_version);
        BOOST_CHECK(storage.listed_group0_schema_version(altered->version()) == second.group0_schema_version);
    });
}

// A version is stale once the commitlog no longer holds the segment where the next version
// was announced. The version in effect is never stale.
SEASTAR_THREAD_TEST_CASE(test_count_stale_schema_changes) {
    using service::strong_consistency::schema_changed_record;
    const auto record = [] (db::segment_id_type segment) {
        return schema_changed_record{.change = {.version = table_schema_version(utils::make_random_uuid())},
                .segment = segment};
    };
    const std::vector<schema_changed_record> records{record(1), record(3), record(5)};
    BOOST_CHECK_EQUAL(service::strong_consistency::count_stale_schema_changes(records, 3), 0u);
    BOOST_CHECK_EQUAL(service::strong_consistency::count_stale_schema_changes(records, 4), 1u);
    BOOST_CHECK_EQUAL(service::strong_consistency::count_stale_schema_changes(records, 100), 2u);
    BOOST_CHECK_EQUAL(service::strong_consistency::count_stale_schema_changes({record(1)}, 100), 0u);
}

// A schema_changed of a fresh version. The storage does not read the mapping.
static service::strong_consistency::schema_changed make_announcement() {
    return {.version = table_schema_version(utils::make_random_uuid()),
            .group0_schema_version = table_schema_version(utils::UUID_gen::get_time_UUID())};
}

static future<std::vector<table_schema_version>> listed_versions(cql3::query_processor& qp, raft::group_id gid) {
    std::vector<table_schema_version> versions;
    for (const auto& record : (co_await raft_groups_storage::load_descriptor(qp, gid, test_shard)).schema_changes) {
        versions.push_back(record.change.version);
    }
    co_return versions;
}

// The segment of the record holding `idx`.
static db::segment_id_type segment_of(raft_groups_storage& storage, raft::index_t idx) {
    return storage.pin_target_table_for_apply(idx).rp().id;
}

// Stores four 64KB command entries from `next` on.
static future<std::vector<raft::log_entry_ptr>> store_batch(raft_groups_storage& storage, raft::index_t& next) {
    std::vector<raft::log_entry_ptr> batch;
    for (int i = 0; i < 4; ++i) {
        batch.push_back(make_command_entry_sized(raft::term_t(1), next, 64 * 1024));
        next = next + raft::index_t{1};
    }
    co_await storage.store_log_entries(batch);
    co_return batch;
}

// Stores batches until the newest entry is in a segment after `segment`, and returns that entry's index.
static future<raft::index_t> store_past_segment(raft_groups_storage& storage, raft::index_t& next,
        db::segment_id_type segment) {
    raft::index_t last;
    do {
        last = (co_await store_batch(storage, next)).back()->idx;
        // A 1MB segment holds far fewer than this many 64KB entries.
        BOOST_REQUIRE_LT(last.value(), 4096u);
    } while (segment_of(storage, last) == segment);
    co_return last;
}

// Commits, applies and closes everything up to `last`, so every record is released.
static future<> release_up_to(raft_groups_storage& storage, raft::index_t last) {
    storage.note_applied(last);
    co_await storage.store_commit_idx(last);
    storage.mark_segment_closed(db::replay_position(
            std::numeric_limits<db::segment_id_type>::max(), std::numeric_limits<db::position_type>::max()));
}

// An announcement reaches the row with the release of the record holding it, not with
// the release of an earlier record: the row's last version is the one in effect at snapshot_idx.
SEASTAR_TEST_CASE(test_groups_announcement_waits_for_the_release_of_its_record) {
    return do_with_cql_env_small_segments([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};
        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                *env.local_db().commitlog(), table_id(utils::UUID_gen::get_time_UUID()), {});
        raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);

        // a in the first segment, b in the next one.
        raft::index_t next{1};
        co_await store_batch(storage, next);
        const auto a = make_announcement();
        storage.note_schema_changed(raft::index_t(1), a);
        const auto first_segment = segment_of(storage, raft::index_t(1));
        const auto b_idx = co_await store_past_segment(storage, next, first_segment);
        const auto b = make_announcement();
        storage.note_schema_changed(b_idx, b);
        const auto second_segment = segment_of(storage, b_idx);

        // All committed and applied. The newer record releases the first one, and the
        // second waits for its segment to close.
        storage.note_applied(b_idx);
        co_await storage.store_commit_idx(b_idx);
        auto persisted = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
        BOOST_REQUIRE_GE(persisted.idx, raft::index_t(1));
        BOOST_REQUIRE_LT(persisted.idx, b_idx);
        BOOST_REQUIRE_EQUAL(persisted.schema_changes.size(), 1u);
        BOOST_CHECK(persisted.schema_changes[0].change.version == a.version);
        BOOST_CHECK_EQUAL(persisted.schema_changes[0].segment, first_segment);
        // The leader still finds b in the queue.
        BOOST_CHECK(storage.listed_group0_schema_version(b.version) == b.group0_schema_version);

        storage.mark_segment_closed(db::replay_position(
                std::numeric_limits<db::segment_id_type>::max(), std::numeric_limits<db::position_type>::max()));
        persisted = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
        BOOST_CHECK_EQUAL(persisted.idx, b_idx);
        BOOST_REQUIRE_EQUAL(persisted.schema_changes.size(), 2u);
        BOOST_CHECK(persisted.schema_changes[1].change.version == b.version);
        BOOST_CHECK_EQUAL(persisted.schema_changes[0].segment, first_segment);
        BOOST_CHECK_EQUAL(persisted.schema_changes[1].segment, second_segment);
    });
}

// A release leaves the schema_changes cell alone when the list has not changed, as with
// the truncations. The cell keeps the last value.
SEASTAR_TEST_CASE(test_groups_unchanged_schema_changes_are_not_rewritten) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};
        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                *env.local_db().commitlog(), table_id(utils::UUID_gen::get_time_UUID()), {});
        raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);

        const auto release = [&] (int first, int last, std::optional<service::strong_consistency::schema_changed> change) -> future<> {
            std::vector<raft::log_entry_ptr> entries;
            for (int i = first; i <= last; ++i) {
                entries.push_back(make_command_entry(raft::term_t(1), raft::index_t(i)));
            }
            co_await storage.store_log_entries(entries);
            if (change) {
                storage.note_schema_changed(raft::index_t(first), *change);
            }
            co_await release_everything(storage, entries);
        };
        const auto writetime_of_schema_changes = [&] () -> future<int64_t> {
            const auto cql = format("SELECT WRITETIME(schema_changes) AS wt FROM system.{} "
                    "WHERE shard = ? AND group_id = ?", db::system_keyspace::RAFT_GROUPS);
            auto rs = co_await qp.execute_internal(cql, {int16_t(test_shard), gid.id},
                    cql3::query_processor::cache_internal::no);
            BOOST_REQUIRE(!rs->empty());
            co_return rs->one().get_as<api::timestamp_type>("wt");
        };

        const auto a = make_announcement();
        co_await release(1, 3, a);
        const auto after_a = co_await writetime_of_schema_changes();

        co_await release(4, 6, std::nullopt);
        BOOST_CHECK_EQUAL((co_await raft_groups_storage::load_descriptor(qp, gid, test_shard)).idx, raft::index_t(6));
        BOOST_CHECK((co_await listed_versions(qp, gid)) == std::vector{a.version});
        BOOST_CHECK_EQUAL(co_await writetime_of_schema_changes(), after_a);

        const auto b = make_announcement();
        co_await release(7, 9, b);
        BOOST_CHECK((co_await listed_versions(qp, gid)) == (std::vector{a.version, b.version}));
        BOOST_CHECK_GT(co_await writetime_of_schema_changes(), after_a);
    });
}

// A version leaves the row once the commitlog no longer lists the segment where the next
// version was announced: its writes are in that segment or older ones. The version in
// effect stays.
SEASTAR_TEST_CASE(test_groups_release_prunes_the_versions_of_reclaimed_segments) {
    return do_with_cql_env_small_segments([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};
        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, table_id(utils::UUID_gen::get_time_UUID()), {});
        raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);

        raft::index_t next{1};
        const auto release = [&] { return release_up_to(storage, next - raft::index_t{1}); };

        co_await store_batch(storage, next);
        const auto a = make_announcement();
        storage.note_schema_changed(raft::index_t(1), a);
        const auto first_segment = segment_of(storage, raft::index_t(1));
        const auto b_idx = co_await store_past_segment(storage, next, first_segment);
        const auto b = make_announcement();
        storage.note_schema_changed(b_idx, b);
        const auto second_segment = segment_of(storage, b_idx);
        // Holds the second segment, as an unflushed write of a stored there before b would.
        auto unflushed = storage.pin_target_table_for_apply(b_idx);
        co_await release();
        BOOST_REQUIRE((co_await listed_versions(qp, gid)) == (std::vector{a.version, b.version}));

        // The commitlog drops the first segment, but not the second, so a is kept.
        co_await env.local_db().flush_commitlog();
        BOOST_REQUIRE_GT(cl.min_position().id, first_segment);
        co_await store_batch(storage, next);
        co_await release();
        BOOST_CHECK((co_await listed_versions(qp, gid)) == (std::vector{a.version, b.version}));
        BOOST_CHECK(storage.listed_group0_schema_version(a.version) == a.group0_schema_version);

        // The second segment goes too, so the next release drops a.
        unflushed = db::rp_handle();
        co_await env.local_db().flush_commitlog();
        BOOST_REQUIRE_GT(cl.min_position().id, second_segment);
        co_await store_batch(storage, next);
        co_await release();
        BOOST_CHECK((co_await listed_versions(qp, gid)) == std::vector{b.version});
        BOOST_CHECK(!storage.listed_group0_schema_version(a.version));
    });
}

// A version announced again takes the segment of its new announcement, so the version
// listed before it stays while that segment is listed: its writes may be there, in front
// of the announcement.
SEASTAR_TEST_CASE(test_groups_reannounced_version_keeps_the_version_before_it) {
    return do_with_cql_env_small_segments([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};
        raft_groups_storage storage(qp, env.local_db(), gid, raft::server_id::create_random_id(), test_shard,
                cl, table_id(utils::UUID_gen::get_time_UUID()), {});
        raft::config_member srv{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes};
        co_await storage.bootstrap(raft::configuration({srv}), false);

        raft::index_t next{1};
        const auto release = [&] { return release_up_to(storage, next - raft::index_t{1}); };

        // a in the first segment, b in the second, a again in the third.
        co_await store_batch(storage, next);
        const auto a = make_announcement();
        storage.note_schema_changed(raft::index_t(1), a);
        const auto b_idx = co_await store_past_segment(storage, next, segment_of(storage, raft::index_t(1)));
        const auto b = make_announcement();
        storage.note_schema_changed(b_idx, b);
        const auto second_segment = segment_of(storage, b_idx);
        const auto a_again_idx = co_await store_past_segment(storage, next, second_segment);
        storage.note_schema_changed(a_again_idx, a);
        const auto third_segment = segment_of(storage, a_again_idx);
        auto unflushed = storage.pin_target_table_for_apply(a_again_idx);
        co_await release();
        const auto persisted = co_await raft_groups_storage::load_descriptor(qp, gid, test_shard);
        BOOST_REQUIRE_EQUAL(persisted.schema_changes.size(), 2u);
        BOOST_CHECK(persisted.schema_changes[0].change.version == b.version);
        BOOST_CHECK(persisted.schema_changes[1].change.version == a.version);
        BOOST_CHECK_EQUAL(persisted.schema_changes[1].segment, third_segment);

        // The first two segments go, the third stays, so b is kept.
        co_await env.local_db().flush_commitlog();
        BOOST_REQUIRE_GT(cl.min_position().id, second_segment);
        co_await store_batch(storage, next);
        co_await release();
        BOOST_CHECK((co_await listed_versions(qp, gid)) == (std::vector{b.version, a.version}));

        unflushed = db::rp_handle();
        co_await env.local_db().flush_commitlog();
        BOOST_REQUIRE_GT(cl.min_position().id, third_segment);
        co_await store_batch(storage, next);
        co_await release();
        BOOST_CHECK((co_await listed_versions(qp, gid)) == std::vector{a.version});
    });
}

// A restarted group seeds the list from its row, so its first release adds to the list
// instead of replacing it.
SEASTAR_TEST_CASE(test_groups_listed_versions_survive_a_restart) {
    return do_with_cql_env_strongly_consistent([] (cql_test_env& env) -> future<> {
        cql3::query_processor& qp = env.local_qp();
        auto& cl = *env.local_db().commitlog();
        raft::group_id gid{utils::UUID_gen::get_time_UUID()};
        const auto server_id = raft::server_id::create_random_id();
        const auto table = table_id(utils::UUID_gen::get_time_UUID());
        const auto commands = [] (int first, int last) {
            std::vector<raft::log_entry_ptr> entries;
            for (int i = first; i <= last; ++i) {
                entries.push_back(make_command_entry(raft::term_t(1), raft::index_t(i)));
            }
            return entries;
        };

        const auto a = make_announcement();
        {
            raft_groups_storage storage(qp, env.local_db(), gid, server_id, test_shard, cl, table, {});
            raft::config_member srv{raft::server_address{server_id, {}}, raft::is_voter::yes};
            co_await storage.bootstrap(raft::configuration({srv}), false);
            const auto entries = commands(1, 3);
            co_await storage.store_log_entries(entries);
            storage.note_schema_changed(raft::index_t(1), a);
            co_await release_everything(storage, entries);
        }

        // The group starts again, and raft loads its descriptor.
        raft_groups_storage storage(qp, env.local_db(), gid, server_id, test_shard, cl, table, {});
        co_await storage.load_snapshot_descriptor();
        BOOST_CHECK(storage.listed_group0_schema_version(a.version) == a.group0_schema_version);

        const auto b = make_announcement();
        const auto entries = commands(4, 6);
        co_await storage.store_log_entries(entries);
        storage.note_schema_changed(raft::index_t(4), b);
        co_await release_everything(storage, entries);
        BOOST_CHECK((co_await listed_versions(qp, gid)) == (std::vector{a.version, b.version}));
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
