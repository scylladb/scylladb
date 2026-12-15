/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <algorithm>
#include <functional>
#include <unordered_set>
#include <boost/test/unit_test.hpp>
#include <fmt/ranges.h>

#undef SEASTAR_TESTING_MAIN
#include <seastar/testing/test_case.hh>
#include <seastar/testing/on_internal_error.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future-util.hh>
#include <seastar/core/sleep.hh>
#include <seastar/util/defer.hh>

#include "clocks-impl.hh"
#include "db/commitlog/commitlog.hh"
#include "db/commitlog/commitlog_entry.hh"
#include "test/lib/tmpdir.hh"
#include "test/lib/cql_test_env.hh"
#include "test/lib/cql_assertions.hh"
#include "replica/database.hh"
#include "db/config.hh"
#include "utils/UUID_gen.hh"
#include "raft/raft.hh"
#include "service/raft/group0_fwd.hh"
#include "idl/commitlog.dist.hh"
#include "idl/commitlog.dist.impl.hh"
#include "test/lib/mutation_source_test.hh"
#include "service/strong_consistency/raft_commitlog.hh"
#include "service/strong_consistency/groups_manager.hh"
#include "service/strong_consistency/raft_groups_storage.hh"
#include "service/strong_consistency/raft_resize_tracker.hh"
#include "service/strong_consistency/state_machine.hh"
#include "idl/strong_consistency/state_machine.dist.hh"
#include "idl/strong_consistency/state_machine.dist.impl.hh"
#include "service/migration_manager.hh"
#include "db/system_keyspace.hh"
#include "test/lib/error_injection.hh"
#include "locator/tablets.hh"
#include "locator/token_metadata.hh"
#include "service/storage_service.hh"
#include "dht/token.hh"
#include "idl/raft_storage.dist.hh"
#include "idl/raft_storage.dist.impl.hh"
#include "mutation/mutation.hh"

BOOST_AUTO_TEST_SUITE(commitlog_raft_replay_test)

using namespace db;

namespace {

raft::log_entry_ptr make_dummy_entry(raft::term_t term, raft::index_t idx) {
    return make_lw_shared<raft::log_entry>(raft::log_entry{.term = term, .idx = idx, .data = raft::log_entry::dummy{}});
}

raft::log_entry_ptr make_command_entry_sized(raft::term_t term, raft::index_t idx, size_t payload_size) {
    raft::command cmd;
    ser::serialize(cmd, bytes(payload_size, 'x'));
    return make_lw_shared<raft::log_entry>(raft::log_entry{.term = term, .idx = idx, .data = std::move(cmd)});
}

raft::log_entry_ptr make_command_entry(raft::term_t term, raft::index_t idx) {
    raft::command cmd;
    ser::serialize(cmd, 123);
    return make_lw_shared<raft::log_entry>(raft::log_entry{.term = term, .idx = idx, .data = std::move(cmd)});
}

// A LeaseGuard-stamped entry. The bounds are deliberately not whole
// microseconds: raft::lease_clock fixes the wire unit at nanoseconds, so if that
// ever coarsened these digits would be lost rather than the change passing
// unnoticed.
constexpr int64_t lease_earliest_ns = 1'234'567'891;
constexpr int64_t lease_latest_ns = 1'234'567'893;

raft::log_entry_ptr make_lease_entry(raft::term_t term, raft::index_t idx) {
    return make_lw_shared<raft::log_entry>(raft::log_entry{.term = term, .idx = idx,
            .data = raft::log_entry::dummy{},
            .lease_time = raft::time_bounds{
                    raft::lease_clock::time_point(std::chrono::nanoseconds(lease_earliest_ns)),
                    raft::lease_clock::time_point(std::chrono::nanoseconds(lease_latest_ns))}});
}

raft::log_entry_ptr make_config_entry(raft::term_t term, raft::index_t idx) {
    return make_lw_shared<raft::log_entry>(raft::log_entry{.term = term,
            .idx = idx,
            .data = raft::configuration{{raft::config_member{raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes}}}});
}

raft::group_id make_group_id() {
    return raft::group_id{utils::UUID_gen::get_time_UUID()};
}

table_id make_table_id() {
    return table_id(utils::UUID_gen::get_time_UUID());
}

future<> cl_test(commitlog::config cfg, noncopyable_function<future<>(commitlog&)> f) {
    if (cfg.metrics_category_name.empty()) {
        cfg.metrics_category_name = "commitlog";
    }
    cfg.descriptor_tag = "variant";
    tmpdir tmp;
    cfg.commit_log_location = tmp.path().string();
    return commitlog::create_commitlog(cfg)
            .then([f = std::move(f)](commitlog log) mutable {
                // Kept alive with the commitlog: a coroutine `f` keeps its captures in it.
                return do_with(std::move(log), std::move(f), [](commitlog& log, auto& f) {
                    return futurize_invoke(f, log).finally([&log] {
                        return log.shutdown().then([&log] {
                            return log.clear();
                        });
                    });
                });
            })
            .finally([tmp = std::move(tmp)] {});
}

future<> cl_test(noncopyable_function<future<>(commitlog&)> f) {
    return cl_test(commitlog::config{}, std::move(f));
}

service::strong_consistency::raft_replay_consumer make_replay_buffer(cql_test_env& env) {
    return service::strong_consistency::raft_replay_consumer(env.local_db(), env.local_qp(), env.get_system_keyspace().local());
}

// Write a raft log entry to the commitlog and return the rp_handle.
future<rp_handle> write_raft_entry_to_commitlog(commitlog& cl, table_id tid, raft::group_id gid, raft::log_entry_ptr entry) {
    const std::vector<raft::log_entry_ptr> entries{entry};
    commitlog_raft_batch_writer writer(gid, raft::index_t{0}, entries);
    const auto target_size = writer.size();
    co_return co_await cl.add(tid, target_size, db::no_timeout, db::commitlog_force_sync::yes, [entries, gid](auto& out) {
        commitlog_raft_batch_writer w(gid, raft::index_t{0}, entries);
        w.write(out);
    });
}

} // anonymous namespace

// Test commitlog_raft_batch_writer: size computation is consistent with
// the serialized output, and a write/read roundtrip preserves all fields
// for every entry type (command, configuration, dummy, LeaseGuard-stamped).
//
// This is the *persisted* encoding, which is not the same byte format as the
// plain ser::serialize/ser::deserialize pair -- see the SCYLLADB-1029 note in
// db/commitlog/commitlog_entry.cc: the writer path
// (ser::writer_of_commitlog_entry) and the "manual" deserializer are not binary
// compatible, which is why replay reads through the view deserializer. So a
// field surviving ser::serialize says nothing about it surviving here, and
// log_entry::lease_time has to be asserted on this path too. The last entry
// below carries an interval and the others do not, covering both cases.
SEASTAR_TEST_CASE(test_commitlog_raft_batch_writer) {
    return cl_test([](commitlog& log) -> future<> {
        auto gid = make_group_id();
        auto tid = make_table_id();

        std::vector<raft::log_entry_ptr> entries = {
                make_command_entry(raft::term_t(1), raft::index_t(1)),
                make_config_entry(raft::term_t(2), raft::index_t(2)),
                make_dummy_entry(raft::term_t(3), raft::index_t(3)),
                make_lease_entry(raft::term_t(4), raft::index_t(4)),
        };

        // Verify size() and accessor for each entry type, then write to commitlog.
        std::vector<replay_position> rps;
        for (const auto& entry : entries) {
            const std::vector<raft::log_entry_ptr> batch{entry};
            commitlog_raft_batch_writer writer(gid, raft::index_t{0}, batch);
            // size() must exceed the bare raft::log_entry serialization because
            // the writer wraps it in a commitlog_entry + raft_commitlog_batch envelope.
            BOOST_REQUIRE_GT(writer.size(), 0u);
            BOOST_REQUIRE_GT(writer.size(), ser::get_sizeof(*entry));
            BOOST_REQUIRE_EQUAL(writer.group_id(), gid);

            auto handle = co_await write_raft_entry_to_commitlog(log, tid, gid, entry);
            rps.push_back(handle.rp());
        }

        co_await log.sync_all_segments();

        auto segments = log.get_active_segment_names();
        BOOST_REQUIRE(!segments.empty());

        size_t found = 0;
        for (auto& seg : segments) {
            co_await db::commitlog::read_log_file(
                    seg, db::commitlog::descriptor::FILENAME_PREFIX, [&](db::commitlog::buffer_and_replay_position buf_rp) -> future<> {
                        auto&& [buf, replay_pos] = buf_rp;
                        auto it = std::ranges::find(rps, replay_pos);
                        if (it == rps.end()) {
                            co_return;
                        }

                        auto idx = std::distance(rps.begin(), it);
                        const auto& expected = entries[idx];

                        commitlog_entry_reader reader(buf, detail::commitlog_entry_serialization_format::variant);
                        auto& entry_var = reader.entry().item;
                        BOOST_REQUIRE(std::holds_alternative<raft_commitlog_batch>(entry_var));

                        auto& rle = std::get<raft_commitlog_batch>(entry_var);
                        BOOST_REQUIRE_EQUAL(rle.group_id, gid);
                        BOOST_REQUIRE_EQUAL(rle.entries.at(0)->term, expected->term);
                        BOOST_REQUIRE_EQUAL(rle.entries.at(0)->idx, expected->idx);
                        BOOST_REQUIRE_EQUAL(rle.entries.at(0)->data.index(), expected->data.index());
                        // A LeaseGuard interval must survive the envelope intact,
                        // and an entry written without one must not gain one.
                        BOOST_REQUIRE_EQUAL(rle.entries.at(0)->lease_time.has_value(),
                                expected->lease_time.has_value());
                        if (expected->lease_time) {
                            BOOST_REQUIRE_EQUAL(
                                    rle.entries.at(0)->lease_time->earliest.time_since_epoch().count(),
                                    lease_earliest_ns);
                            BOOST_REQUIRE_EQUAL(
                                    rle.entries.at(0)->lease_time->latest.time_since_epoch().count(),
                                    lease_latest_ns);
                        }
                        ++found;
                        co_return;
                    });
        }
        BOOST_REQUIRE_EQUAL(found, entries.size());
    });
}

// A batch of several entries survives the round trip in order.
//
// The writer serializes entries one at a time into the batch's sequence, so a
// fault in that loop, such as a dropped entry, a miscounted length or entries
// reordered, only shows up with more than one entry in a batch, which every
// other writer test here has exactly one of.
SEASTAR_TEST_CASE(test_commitlog_raft_batch_writer_multiple_entries) {
    return cl_test([](commitlog& log) -> future<> {
        auto gid = make_group_id();
        auto tid = make_table_id();
        const raft::index_t commit_idx{7};

        const std::vector<raft::log_entry_ptr> batch = {
                make_command_entry_sized(raft::term_t(1), raft::index_t(11), 128),
                make_config_entry(raft::term_t(2), raft::index_t(12)),
                make_dummy_entry(raft::term_t(3), raft::index_t(13)),
                make_lease_entry(raft::term_t(4), raft::index_t(14)),
                make_command_entry_sized(raft::term_t(5), raft::index_t(15), 256),
        };

        commitlog_raft_batch_writer writer(gid, commit_idx, batch);
        const auto handle = co_await log.add(tid, writer.size(), db::no_timeout,
                db::commitlog_force_sync::yes, [&writer](auto& out) { writer.write(out); });
        const auto written_at = handle.rp();
        co_await log.sync_all_segments();

        bool seen = false;
        for (const auto& name : log.get_active_segment_names()) {
            co_await commitlog::read_log_file(name, commitlog::descriptor::FILENAME_PREFIX,
                    [&](commitlog::buffer_and_replay_position buf_rp) -> future<> {
                if (buf_rp.position != written_at) {
                    co_return;
                }
                seen = true;
                commitlog_entry_reader reader(buf_rp.buffer,
                        detail::commitlog_entry_serialization_format::variant);
                auto& item = reader.entry().item;
                BOOST_REQUIRE(std::holds_alternative<raft_commitlog_batch>(item));
                auto& read = std::get<raft_commitlog_batch>(item);

                BOOST_REQUIRE_EQUAL(read.group_id, gid);
                BOOST_REQUIRE_EQUAL(read.commit_idx, commit_idx);
                BOOST_REQUIRE_EQUAL(read.entries.size(), batch.size());
                for (size_t i = 0; i < batch.size(); ++i) {
                    BOOST_REQUIRE_EQUAL(read.entries[i]->idx, batch[i]->idx);
                    BOOST_REQUIRE_EQUAL(read.entries[i]->term, batch[i]->term);
                    BOOST_REQUIRE_EQUAL(read.entries[i]->data.index(), batch[i]->data.index());
                    // Compare the payloads. The persisted encoding differs from
                    // ser::serialize, so corrupted command bytes pass every other
                    // check in this test.
                    if (std::holds_alternative<raft::command>(batch[i]->data)) {
                        BOOST_REQUIRE(std::get<raft::command>(read.entries[i]->data)
                                == std::get<raft::command>(batch[i]->data));
                    }
                    if (std::holds_alternative<raft::configuration>(batch[i]->data)) {
                        BOOST_REQUIRE(std::get<raft::configuration>(read.entries[i]->data).current
                                == std::get<raft::configuration>(batch[i]->data).current);
                    }
                }
            });
        }
        BOOST_REQUIRE(seen);
    });
}

// Test that multiple raft entries written to the commitlog can be read back
// correctly, each preserving its term, index, and group_id.
SEASTAR_TEST_CASE(test_commitlog_raft_entry_roundtrip) {
    return cl_test([](commitlog& log) -> future<> {
        auto gid = make_group_id();
        auto tid = make_table_id();

        constexpr int n = 5;
        std::vector<raft::log_entry_ptr> entries;
        std::vector<replay_position> rps;

        for (int i = 1; i <= n; ++i) {
            auto entry = make_dummy_entry(raft::term_t(1), raft::index_t(i));
            entries.push_back(entry);

            auto handle = co_await write_raft_entry_to_commitlog(log, tid, gid, entry);
            rps.push_back(handle.rp());
        }

        co_await log.sync_all_segments();

        auto segments = log.get_active_segment_names();
        BOOST_REQUIRE(!segments.empty());

        size_t raft_entries_found = 0;
        for (auto& seg : segments) {
            co_await db::commitlog::read_log_file(
                    seg, db::commitlog::descriptor::FILENAME_PREFIX, [&](db::commitlog::buffer_and_replay_position buf_rp) -> future<> {
                        auto&& [buf, rp] = buf_rp;
                        auto it = std::ranges::find(rps, rp);
                        if (it == rps.end()) {
                            co_return;
                        }

                        commitlog_entry_reader reader(buf, detail::commitlog_entry_serialization_format::variant);
                        auto& entry_var = reader.entry().item;
                        BOOST_REQUIRE(std::holds_alternative<raft_commitlog_batch>(entry_var));

                        auto& rle = std::get<raft_commitlog_batch>(entry_var);
                        BOOST_REQUIRE_EQUAL(rle.group_id, gid);

                        auto idx = std::distance(rps.begin(), it);
                        BOOST_REQUIRE_EQUAL(rle.entries.at(0)->idx, entries[idx]->idx);
                        BOOST_REQUIRE_EQUAL(rle.entries.at(0)->term, entries[idx]->term);
                        BOOST_REQUIRE(std::holds_alternative<raft::log_entry::dummy>(rle.entries.at(0)->data));

                        ++raft_entries_found;
                        co_return;
                    });
        }

        BOOST_REQUIRE_EQUAL(raft_entries_found, n);
    });
}

// Test that raft entries and mutation entries can coexist in the same commitlog
// and are correctly distinguished when read back, with data integrity verified.
SEASTAR_TEST_CASE(test_commitlog_mixed_raft_and_mutation_entries) {
    return cl_test([](commitlog& log) -> future<> {
        auto gid = make_group_id();

        random_mutation_generator gen(random_mutation_generator::generate_counters::no);
        auto s = gen.schema();
        auto tid = s->id();

        // Interleave raft entries of different types with real mutation entries.
        std::vector<raft::log_entry_ptr> raft_entries = {
                make_command_entry(raft::term_t(1), raft::index_t(1)),
                make_config_entry(raft::term_t(2), raft::index_t(2)),
                make_dummy_entry(raft::term_t(3), raft::index_t(3)),
                make_command_entry(raft::term_t(4), raft::index_t(4)),
        };

        std::vector<replay_position> raft_rps;
        std::vector<replay_position> mutation_rps;

        for (const auto& entry : raft_entries) {
            auto handle = co_await write_raft_entry_to_commitlog(log, tid, gid, entry);
            raft_rps.push_back(handle.rp());

            // Insert a real mutation entry after each raft entry using add_entry,
            // which wraps it in a commitlog_entry envelope — matching production code.
            auto fm = freeze(gen());
            commitlog_mutation_entry_writer cew(s, fm, db::commitlog::force_sync::no);
            auto mut_handle = co_await log.add_entry(tid, cew, db::no_timeout);
            mutation_rps.push_back(mut_handle.rp());
        }

        co_await log.sync_all_segments();

        auto segments = log.get_active_segment_names();
        BOOST_REQUIRE(!segments.empty());

        size_t raft_found = 0;
        size_t mutation_found = 0;

        for (auto& seg : segments) {
            co_await db::commitlog::read_log_file(
                    seg, db::commitlog::descriptor::FILENAME_PREFIX, [&](db::commitlog::buffer_and_replay_position buf_rp) -> future<> {
                        auto&& [buf, rp] = buf_rp;

                        // With variant format enabled, both raft and mutation entries
                        // use the same variant serialization format (v5 segments).
                        auto is_raft_entry = std::ranges::find(raft_rps, rp) != raft_rps.end();
                        auto format = detail::commitlog_entry_serialization_format::variant;

                        commitlog_entry_reader reader(buf, format);
                        auto& entry_var = reader.entry().item;

                        if (is_raft_entry) {
                            BOOST_REQUIRE(std::holds_alternative<raft_commitlog_batch>(entry_var));
                            auto it = std::ranges::find(raft_rps, rp);
                            auto idx = std::distance(raft_rps.begin(), it);
                            const auto& expected = raft_entries[idx];

                            auto& rle = std::get<raft_commitlog_batch>(entry_var);
                            BOOST_REQUIRE_EQUAL(rle.group_id, gid);
                            BOOST_REQUIRE_EQUAL(rle.entries.at(0)->term, expected->term);
                            BOOST_REQUIRE_EQUAL(rle.entries.at(0)->idx, expected->idx);
                            BOOST_REQUIRE_EQUAL(rle.entries.at(0)->data.index(), expected->data.index());
                            ++raft_found;
                        } else {
                            BOOST_REQUIRE(std::holds_alternative<mutation_entry>(entry_var));
                            auto it = std::ranges::find(mutation_rps, rp);
                            BOOST_REQUIRE(it != mutation_rps.end());
                            ++mutation_found;
                        }

                        co_return;
                    });
        }

        BOOST_REQUIRE_EQUAL(raft_found, raft_entries.size());
        BOOST_REQUIRE_EQUAL(mutation_found, mutation_rps.size());
    });
}

// Installs a tablet map for `table` with a single tablet, one raft group and the given
// replica set, so that replay has tablet metadata to decide ownership from.
future<> set_sc_tablet_metadata(cql_test_env& env, table_id table, raft::group_id gid,
        locator::tablet_replica_set replicas) {
    co_await locator::shared_token_metadata::mutate_on_all_shards(env.shared_token_metadata(),
            [table, gid, replicas = std::move(replicas)] (locator::token_metadata& tm) -> future<> {
        locator::tablet_map tmap(1, true /* with_raft_info */);
        const auto tid = *tmap.tablet_ids().begin();
        tmap.set_tablet(tid, locator::tablet_info{replicas});
        tmap.set_tablet_raft_info(tid, locator::tablet_raft_info{gid});
        locator::tablet_metadata tmeta = co_await tm.tablets().copy();
        tmeta.set_tablet_map(table, std::move(tmap));
        tm.set_tablets(std::move(tmeta));
    });
}

// Drops the map set_sc_tablet_metadata() installed for `table`. The tablet load balancer
// raises an internal error on a replica whose host is not in topology, so a map with
// such a replica is dropped as soon as the step that needs it is done.
future<> drop_sc_tablet_metadata(cql_test_env& env, table_id table) {
    co_await locator::shared_token_metadata::mutate_on_all_shards(env.shared_token_metadata(),
            [table] (locator::token_metadata& tm) -> future<> {
        locator::tablet_metadata tmeta = co_await tm.tablets().copy();
        tmeta.drop_tablet_map(table);
        tm.set_tablets(std::move(tmeta));
    });
}

// End-to-end commitlog persistence roundtrip with full field verification.
// Writes raft entries from two groups (with command, config, and dummy types)
// to a commitlog, reads active segments back, and verifies every entry's
// group_id, term, index, and data variant are recovered exactly.
SEASTAR_TEST_CASE(test_end_to_end_commitlog_replay_full_verification) {
    return cl_test([](commitlog& log) -> future<> {
        auto gid1 = make_group_id();
        auto gid2 = make_group_id();
        auto tid = make_table_id();

        struct entry_info {
            raft::group_id gid;
            raft::term_t term;
            raft::index_t idx;
            size_t variant_idx; // 0=command, 1=config, 2=dummy
        };

        std::vector<entry_info> infos = {
                {gid1, raft::term_t(1), raft::index_t(1), 0},
                {gid1, raft::term_t(1), raft::index_t(2), 1},
                {gid2, raft::term_t(2), raft::index_t(1), 2},
                {gid1, raft::term_t(1), raft::index_t(3), 0},
                {gid2, raft::term_t(2), raft::index_t(2), 0},
                {gid1, raft::term_t(2), raft::index_t(4), 2},
                {gid2, raft::term_t(3), raft::index_t(3), 1},
                {gid1, raft::term_t(2), raft::index_t(5), 0},
                {gid2, raft::term_t(3), raft::index_t(4), 2},
                {gid1, raft::term_t(2), raft::index_t(6), 1},
        };

        auto make_entry = [](const entry_info& e) -> raft::log_entry_ptr {
            if (e.variant_idx == 0)
                return make_command_entry(e.term, e.idx);
            if (e.variant_idx == 1)
                return make_config_entry(e.term, e.idx);
            return make_dummy_entry(e.term, e.idx);
        };

        // Write entries to commitlog.
        std::vector<replay_position> written_rps;
        for (auto& info : infos) {
            auto entry = make_entry(info);
            auto handle = co_await write_raft_entry_to_commitlog(log, tid, info.gid, entry);
            written_rps.push_back(handle.rp());
        }

        co_await log.sync_all_segments();

        // Read back from active segments and verify each entry.
        auto segments = log.get_active_segment_names();
        BOOST_REQUIRE(!segments.empty());

        size_t found = 0;
        for (auto& seg : segments) {
            co_await db::commitlog::read_log_file(
                    seg, db::commitlog::descriptor::FILENAME_PREFIX, [&](db::commitlog::buffer_and_replay_position buf_rp) -> future<> {
                        auto&& [buf, rp] = buf_rp;
                        auto it = std::ranges::find(written_rps, rp);
                        if (it == written_rps.end()) {
                            co_return;
                        }

                        auto idx = std::distance(written_rps.begin(), it);
                        const auto& expected = infos[idx];

                        commitlog_entry_reader reader(buf, detail::commitlog_entry_serialization_format::variant);
                        auto& entry_var = reader.entry().item;
                        BOOST_REQUIRE(std::holds_alternative<raft_commitlog_batch>(entry_var));

                        auto& rle = std::get<raft_commitlog_batch>(entry_var);
                        BOOST_REQUIRE_EQUAL(rle.group_id, expected.gid);
                        BOOST_REQUIRE_EQUAL(rle.entries.at(0)->term, expected.term);
                        BOOST_REQUIRE_EQUAL(rle.entries.at(0)->idx, expected.idx);
                        BOOST_REQUIRE_EQUAL(rle.entries.at(0)->data.index(), expected.variant_idx);
                        ++found;
                        co_return;
                    });
        }
        BOOST_REQUIRE_EQUAL(found, infos.size());
    });
}

// Test: one batch becomes one record, held by the reference the batch was written
// with, and trim_from() clamps that record. The entries stay on disk, since the
// commitlog is append-only: the record only stops covering them.
SEASTAR_TEST_CASE(test_raft_batch_record_and_trim_from) {
    return cl_test([](commitlog& log) -> future<> {
        auto gid = make_group_id();
        auto rg_tid = make_table_id();

        raft::log_entry_ptr_list all_entries;
        for (int i = 1; i <= 10; ++i) {
            all_entries.push_back(make_command_entry(raft::term_t(1), raft::index_t(i)));
        }

        std::deque<service::strong_consistency::segment_record> segment_queue;
        // The whole batch is one commitlog entry, so one record.
        auto handle = co_await service::strong_consistency::write_raft_batch(
                log, rg_tid, gid, raft::index_t(0), all_entries);
        const auto batch_position = handle.rp();
        service::strong_consistency::account_batch(segment_queue, std::move(handle), all_entries);
        BOOST_REQUIRE_EQUAL(segment_queue.size(), 1);
        BOOST_REQUIRE_EQUAL(segment_queue.front().first_index, raft::index_t(1));
        BOOST_REQUIRE_EQUAL(segment_queue.front().max_index, raft::index_t(10));
        BOOST_REQUIRE_EQUAL(segment_queue.front().max_term(), raft::term_t(1));
        BOOST_REQUIRE(segment_queue.front().last_cmd().has_value());
        BOOST_REQUIRE_EQUAL(*segment_queue.front().last_cmd(), raft::index_t(10));
        // The record's one reference is the handle the batch was written with, at the
        // batch's own position.
        BOOST_REQUIRE(bool(segment_queue.front().ref));
        BOOST_REQUIRE(segment_queue.front().ref.rp() == batch_position);

        // A leader change discards 6..10: max is clamped, the reference stays for 1..5.
        segment_queue.back().trim_from(raft::index_t(6));
        BOOST_REQUIRE_EQUAL(segment_queue.front().max_index, raft::index_t(5));
        BOOST_REQUIRE_EQUAL(*segment_queue.front().last_cmd(), raft::index_t(5));
        BOOST_REQUIRE(bool(segment_queue.front().ref));
    });
}

// Test: trim_from() trims `max`, the term runs, the configurations and the
// non-command indexes. Entries a leader change discarded leave no trace in the
// record.
SEASTAR_TEST_CASE(test_trim_from_drops_terms_configs_and_noncmd_indexes) {
    return cl_test([](commitlog& log) -> future<> {
        auto gid = make_group_id();
        auto rg_tid = make_table_id();

        // Three term runs, two configurations, four non-commands.
        raft::log_entry_ptr_list entries = {
            make_command_entry(raft::term_t(1), raft::index_t(1)),
            make_config_entry(raft::term_t(1), raft::index_t(2)),
            make_command_entry(raft::term_t(2), raft::index_t(3)),
            make_dummy_entry(raft::term_t(2), raft::index_t(4)),
            make_command_entry(raft::term_t(3), raft::index_t(5)),
            make_config_entry(raft::term_t(3), raft::index_t(6)),
            make_command_entry(raft::term_t(3), raft::index_t(7)),
            make_dummy_entry(raft::term_t(3), raft::index_t(8)),
        };
        std::deque<service::strong_consistency::segment_record> segment_queue;
        service::strong_consistency::account_batch(segment_queue,
                co_await service::strong_consistency::write_raft_batch(
                        log, rg_tid, gid, raft::index_t(0), entries), entries);
        BOOST_REQUIRE_EQUAL(segment_queue.size(), 1);
        auto& record = segment_queue.front();
        BOOST_REQUIRE_EQUAL(record.max_index, raft::index_t(8));
        BOOST_REQUIRE_EQUAL(record.terms.size(), 3);
        BOOST_REQUIRE_EQUAL(record.configs.size(), 2);
        BOOST_REQUIRE_EQUAL(record.noncmd_indexes.size(), 4);

        // 6..8 go: the run that starts at 5 stays, the configuration at 6 goes.
        record.trim_from(raft::index_t(6));
        BOOST_REQUIRE_EQUAL(record.max_index, raft::index_t(5));
        BOOST_REQUIRE_EQUAL(record.terms.size(), 3);
        BOOST_REQUIRE_EQUAL(record.max_term(), raft::term_t(3));
        BOOST_REQUIRE_EQUAL(record.configs.size(), 1);
        BOOST_REQUIRE_EQUAL(record.configs.back().first, raft::index_t(2));
        BOOST_REQUIRE_EQUAL(record.noncmd_indexes.size(), 2);
        BOOST_REQUIRE_EQUAL(*record.last_cmd(), raft::index_t(5));

        // 3..5 go: two term runs with them, so the reported term falls back to 1.
        record.trim_from(raft::index_t(3));
        BOOST_REQUIRE_EQUAL(record.max_index, raft::index_t(2));
        BOOST_REQUIRE_EQUAL(record.terms.size(), 1);
        BOOST_REQUIRE_EQUAL(record.max_term(), raft::term_t(1));
        BOOST_REQUIRE_EQUAL(record.configs.size(), 1);
        BOOST_REQUIRE_EQUAL(record.noncmd_indexes.size(), 1);
        BOOST_REQUIRE_EQUAL(*record.last_cmd(), raft::index_t(1));

        // Only index 1 is left: no configuration, no non-command, and the first
        // term run survives because a record always reports some term.
        record.trim_from(raft::index_t(2));
        BOOST_REQUIRE_EQUAL(record.max_index, raft::index_t(1));
        BOOST_REQUIRE_EQUAL(record.terms.size(), 1);
        BOOST_REQUIRE_EQUAL(record.max_term(), raft::term_t(1));
        BOOST_REQUIRE(record.configs.empty());
        BOOST_REQUIRE(record.noncmd_indexes.empty());
        BOOST_REQUIRE(record.last_conf() == nullptr);
        BOOST_REQUIRE_EQUAL(*record.last_cmd(), raft::index_t(1));
    });
}

// Test: the release gate is the record's last *command*. Dummy and configuration
// entries never reach apply(), so gating on them would hold the record forever.
SEASTAR_TEST_CASE(test_raft_batch_record_release_gate) {
    return cl_test([](commitlog& log) -> future<> {
        auto gid = make_group_id();
        auto rg_tid = make_table_id();

        raft::log_entry_ptr_list mixed = {
            make_command_entry(raft::term_t(1), raft::index_t(1)),
            make_command_entry(raft::term_t(1), raft::index_t(2)),
            make_config_entry(raft::term_t(1), raft::index_t(3)),
            make_dummy_entry(raft::term_t(1), raft::index_t(4)),
        };
        std::deque<service::strong_consistency::segment_record> segment_queue;
        service::strong_consistency::account_batch(segment_queue,
                co_await service::strong_consistency::write_raft_batch(
                        log, rg_tid, gid, raft::index_t(0), mixed), mixed);
        BOOST_REQUIRE_EQUAL(segment_queue.size(), 1);
        auto& record = segment_queue.front();
        BOOST_REQUIRE_EQUAL(record.max_index, raft::index_t(4));
        // The gate is command 2, not the dummy at 4.
        BOOST_REQUIRE_EQUAL(*record.last_cmd(), raft::index_t(2));
        BOOST_REQUIRE_EQUAL(record.noncmd_indexes.size(), 2);
        // The configuration is remembered so releasing the record can persist it.
        BOOST_REQUIRE(record.last_conf() != nullptr);
        BOOST_REQUIRE_EQUAL(record.configs.back().first, raft::index_t(3));

        // A record of non-commands only has no gate: nothing will ever apply.
        raft::log_entry_ptr_list only_noncmd = {
            make_dummy_entry(raft::term_t(2), raft::index_t(5)),
            make_config_entry(raft::term_t(2), raft::index_t(6)),
        };
        std::deque<service::strong_consistency::segment_record> queue2;
        service::strong_consistency::account_batch(queue2,
                co_await service::strong_consistency::write_raft_batch(
                        log, rg_tid, gid, raft::index_t(4), only_noncmd), only_noncmd);
        BOOST_REQUIRE_EQUAL(queue2.size(), 1);
        BOOST_REQUIRE(!queue2.front().last_cmd().has_value());
        BOOST_REQUIRE_EQUAL(queue2.front().max_term(), raft::term_t(2));
    });
}

// Test: Replay across multiple commitlog segments. Write enough entries to fill
// several segments, then read all active segments back and verify order is
// preserved.
SEASTAR_TEST_CASE(test_replay_with_multiple_segments) {
    // 1MB segments and 64KB entries, so the log spans several segments.
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    return cl_test(std::move(cfg), [](commitlog& log) -> future<> {
        auto gid = make_group_id();
        auto tid = make_table_id();

        constexpr int num_entries = 50;

        // Hold the references. A segment with no references is recycled once
        // it is sealed.
        std::vector<rp_handle> handles;
        for (int i = 1; i <= num_entries; ++i) {
            auto entry = make_command_entry_sized(raft::term_t(1), raft::index_t(i), 64 * 1024);
            handles.push_back(co_await write_raft_entry_to_commitlog(log, tid, gid, entry));
        }

        co_await log.sync_all_segments();

        auto segments = log.get_active_segment_names();
        BOOST_REQUIRE_GT(segments.size(), 1u);
        BOOST_TEST_MESSAGE("Active segments: " << segments.size());

        // Collect all raft entries in replay order.
        std::vector<std::pair<raft::index_t, raft::term_t>> replayed_entries;

        for (auto& seg : segments) {
            co_await db::commitlog::read_log_file(
                    seg, db::commitlog::descriptor::FILENAME_PREFIX, [&](db::commitlog::buffer_and_replay_position buf_rp) -> future<> {
                        auto&& [buf, rp] = buf_rp;
                        commitlog_entry_reader reader(buf, detail::commitlog_entry_serialization_format::variant);
                        auto& entry_var = reader.entry().item;
                        if (std::holds_alternative<raft_commitlog_batch>(entry_var)) {
                            auto& rle = std::get<raft_commitlog_batch>(entry_var);
                            replayed_entries.emplace_back(rle.entries.at(0)->idx, rle.entries.at(0)->term);
                        }
                        co_return;
                    });
        }

        BOOST_REQUIRE_EQUAL(replayed_entries.size(), num_entries);

        // Verify entries are in ascending index order.
        for (int i = 0; i < num_entries; ++i) {
            BOOST_REQUIRE_EQUAL(replayed_entries[i].first, raft::index_t(i + 1));
            BOOST_REQUIRE_EQUAL(replayed_entries[i].second, raft::term_t(1));
        }
    });
}

// Test: Mixed raft and mutation entries in one commitlog.
// Write interleaved raft + mutation entries, then verify each reads back as its
// own variant alternative: raft batches as batches, mutations as mutations.
SEASTAR_TEST_CASE(test_mixed_raft_and_mutation_entries_replay_separation) {
    return cl_test([](commitlog& log) -> future<> {
        auto gid = make_group_id();

        random_mutation_generator gen(random_mutation_generator::generate_counters::no);
        auto s = gen.schema();
        auto tid = s->id();

        // Write interleaved raft and mutation entries.
        constexpr int count = 5;
        std::vector<replay_position> raft_rps;
        std::vector<replay_position> mutation_rps;

        for (int i = 1; i <= count; ++i) {
            // Raft entry
            auto entry = make_command_entry(raft::term_t(1), raft::index_t(i));
            auto raft_handle = co_await write_raft_entry_to_commitlog(log, tid, gid, entry);
            raft_rps.push_back(raft_handle.rp());

            // Mutation entry
            auto fm = freeze(gen());
            commitlog_mutation_entry_writer cew(s, fm, db::commitlog::force_sync::no);
            auto mut_handle = co_await log.add_entry(tid, cew, db::no_timeout);
            mutation_rps.push_back(mut_handle.rp());
        }

        co_await log.sync_all_segments();

        // Read all entries and separate them by type.
        auto segments = log.get_active_segment_names();
        BOOST_REQUIRE(!segments.empty());

        // The separation lives in the on-disk format, so count the alternatives here.
        size_t raft_batch_count = 0;
        size_t raft_entry_count = 0;
        std::unordered_set<raft::group_id> raft_groups;
        size_t mutation_count = 0;

        for (auto& seg : segments) {
            co_await db::commitlog::read_log_file(
                    seg, db::commitlog::descriptor::FILENAME_PREFIX, [&](db::commitlog::buffer_and_replay_position buf_rp) -> future<> {
                        auto&& [buf, rp] = buf_rp;
                        commitlog_entry_reader reader(buf, detail::commitlog_entry_serialization_format::variant);
                        auto& entry_var = reader.entry().item;

                        if (std::holds_alternative<raft_commitlog_batch>(entry_var)) {
                            auto& rle = std::get<raft_commitlog_batch>(entry_var);
                            ++raft_batch_count;
                            raft_entry_count += rle.entries.size();
                            raft_groups.insert(rle.group_id);
                        } else {
                            BOOST_REQUIRE(std::holds_alternative<mutation_entry>(entry_var));
                            ++mutation_count;
                        }
                        co_return;
                    });
        }

        BOOST_REQUIRE_EQUAL(raft_batch_count, count);
        BOOST_REQUIRE_EQUAL(raft_entry_count, count);
        BOOST_REQUIRE_EQUAL(raft_groups.size(), 1);
        BOOST_REQUIRE_EQUAL(mutation_count, count);
    });
}

// Test: one record per segment, each with its own reference, since records are the
// unit of retention. A batch that starts inside an older record replaces the log from
// its first index on: the newer records go whole, with their references, and the record
// the batch starts in is clamped and keeps its reference for the entries below.
SEASTAR_TEST_CASE(test_raft_batch_records_across_segments) {
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    return cl_test(std::move(cfg), [](commitlog& log) -> future<> {
        auto gid = make_group_id();
        auto rg_tid = make_table_id();

        std::deque<service::strong_consistency::segment_record> segment_queue;
        raft::index_t next{1};
        // Each batch is one commitlog entry, so a handful of 4x64KB batches
        // fills a 1MB segment.
        while (segment_queue.size() < 3) {
            raft::log_entry_ptr_list batch;
            for (int i = 0; i < 4; ++i) {
                batch.push_back(make_command_entry_sized(raft::term_t(1), next, 64 * 1024));
                next = next + raft::index_t{1};
            }
            service::strong_consistency::account_batch(segment_queue,
                    co_await service::strong_consistency::write_raft_batch(
                            log, rg_tid, gid, raft::index_t(0), batch), batch);
        }

        for (size_t i = 0; i + 1 < segment_queue.size(); ++i) {
            BOOST_REQUIRE_LT(segment_queue[i].segment(), segment_queue[i + 1].segment());
            BOOST_REQUIRE_LT(segment_queue[i].max_index, segment_queue[i + 1].first_index);
        }
        for (const auto& record : segment_queue) {
            BOOST_REQUIRE(bool(record.ref));
        }
        // Only a sealed segment reports as dirty: the two older records hold theirs.
        BOOST_REQUIRE_EQUAL(log.get_num_dirty_segments(), 2);

        // A new leader's batch that starts one past the middle record's first index.
        const auto middle_segment = segment_queue[1].segment();
        const auto middle_first = segment_queue[1].first_index;
        const auto cut = middle_first + raft::index_t{1};
        raft::log_entry_ptr_list replacement;
        for (int i = 0; i < 4; ++i) {
            replacement.push_back(make_command_entry_sized(raft::term_t(2), cut + raft::index_t(i), 64 * 1024));
        }
        service::strong_consistency::account_batch(segment_queue,
                co_await service::strong_consistency::write_raft_batch(
                        log, rg_tid, gid, raft::index_t(0), replacement), replacement);

        // The newest record is gone, the middle one covers only its first index, and
        // the batch has a record of its own: its segment is newer than the middle one's.
        BOOST_REQUIRE_EQUAL(segment_queue.size(), 3);
        BOOST_REQUIRE_EQUAL(segment_queue[1].segment(), middle_segment);
        BOOST_REQUIRE_EQUAL(segment_queue[1].first_index, middle_first);
        BOOST_REQUIRE_EQUAL(segment_queue[1].max_index, middle_first);
        BOOST_REQUIRE_EQUAL(segment_queue[1].max_term(), raft::term_t(1));
        BOOST_REQUIRE(bool(segment_queue[1].ref));
        BOOST_REQUIRE_GT(segment_queue[2].segment(), middle_segment);
        BOOST_REQUIRE_EQUAL(segment_queue[2].first_index, cut);
        BOOST_REQUIRE_EQUAL(segment_queue[2].max_index, cut + raft::index_t{3});
        BOOST_REQUIRE_EQUAL(segment_queue[2].max_term(), raft::term_t(2));
        // The clamped record still holds its segment, for the one entry it kept.
        BOOST_REQUIRE_EQUAL(log.get_num_dirty_segments(), 2);
    });
}

// Test: a batch that starts at or below an older record's first index replaces that
// record and every newer one. Such a record holds only replaced entries, so it goes
// with its reference, and nothing of the group keeps its segment any more.
SEASTAR_TEST_CASE(test_account_batch_pops_the_records_a_replacement_covers) {
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    return cl_test(std::move(cfg), [](commitlog& log) -> future<> {
        auto gid = make_group_id();
        auto rg_tid = make_table_id();

        std::deque<service::strong_consistency::segment_record> segment_queue;
        // Writes and accounts one batch of four 64KB commands of `term`, starting at `first`.
        const auto write_batch = [&](raft::term_t term, raft::index_t first) -> future<> {
            raft::log_entry_ptr_list batch;
            for (int i = 0; i < 4; ++i) {
                batch.push_back(make_command_entry_sized(term, first + raft::index_t(i), 64 * 1024));
            }
            service::strong_consistency::account_batch(segment_queue,
                    co_await service::strong_consistency::write_raft_batch(
                            log, rg_tid, gid, raft::index_t(0), batch), batch);
        };

        // The log of a term-1 leader, over three segments.
        raft::index_t next{1};
        while (segment_queue.size() < 3) {
            co_await write_batch(raft::term_t(1), next);
            next = next + raft::index_t{4};
        }
        // Only a sealed segment reports as dirty: the two older records hold theirs.
        BOOST_REQUIRE_EQUAL(log.get_num_dirty_segments(), 2);

        // A batch starting at the middle record's first index: the middle and the newest
        // records go, the oldest is not touched, and the batch starts a record.
        const auto oldest_segment = segment_queue[0].segment();
        const auto oldest_max = segment_queue[0].max_index;
        const auto middle_first = segment_queue[1].first_index;
        co_await write_batch(raft::term_t(2), middle_first);
        BOOST_REQUIRE_EQUAL(segment_queue.size(), 2);
        BOOST_REQUIRE_EQUAL(segment_queue[0].segment(), oldest_segment);
        BOOST_REQUIRE_EQUAL(segment_queue[0].first_index, raft::index_t(1));
        BOOST_REQUIRE_EQUAL(segment_queue[0].max_index, oldest_max);
        BOOST_REQUIRE_EQUAL(segment_queue[1].first_index, middle_first);
        BOOST_REQUIRE_EQUAL(segment_queue[1].max_index, middle_first + raft::index_t{3});
        BOOST_REQUIRE_EQUAL(segment_queue[1].max_term(), raft::term_t(2));
        // The middle record's segment is sealed, and its reference went with the record.
        BOOST_REQUIRE_EQUAL(log.get_num_dirty_segments(), 1);

        // A batch starting at 2, below the first index of the record the previous batch
        // started: that record goes, and the oldest one is clamped to index 1.
        co_await write_batch(raft::term_t(3), raft::index_t(2));
        BOOST_REQUIRE_EQUAL(segment_queue.size(), 2);
        BOOST_REQUIRE_EQUAL(segment_queue[0].segment(), oldest_segment);
        BOOST_REQUIRE_EQUAL(segment_queue[0].max_index, raft::index_t(1));
        BOOST_REQUIRE_EQUAL(segment_queue[1].first_index, raft::index_t(2));
        BOOST_REQUIRE_EQUAL(segment_queue[1].max_index, raft::index_t(5));
        BOOST_REQUIRE_EQUAL(segment_queue[1].max_term(), raft::term_t(3));

        // A batch starting at the oldest record's first index: nothing of the old log
        // is left, and no sealed segment is held.
        co_await write_batch(raft::term_t(4), raft::index_t(1));
        BOOST_REQUIRE_EQUAL(segment_queue.size(), 1);
        BOOST_REQUIRE_GT(segment_queue[0].segment(), oldest_segment);
        BOOST_REQUIRE_EQUAL(segment_queue[0].first_index, raft::index_t(1));
        BOOST_REQUIRE_EQUAL(segment_queue[0].max_index, raft::index_t(4));
        BOOST_REQUIRE_EQUAL(segment_queue[0].max_term(), raft::term_t(4));
        BOOST_REQUIRE_EQUAL(log.get_num_dirty_segments(), 0);
    });
}

// Test: a batch that starts inside the newest record and landed in that record's own
// segment. The record is clamped at the batch's first index and then takes the batch: it
// drops the terms, configurations and non-command indexes of the replaced entries, picks
// up those of the new ones, and keeps the reference it had.
SEASTAR_TEST_CASE(test_account_batch_replaces_the_end_of_the_newest_record) {
    return cl_test([](commitlog& log) -> future<> {
        auto gid = make_group_id();
        auto rg_tid = make_table_id();

        // The old leader's entries. The part that gets replaced, 6..10, holds a
        // configuration and a dummy.
        raft::log_entry_ptr_list old_entries = {
            make_command_entry(raft::term_t(1), raft::index_t(1)),
            make_config_entry(raft::term_t(1), raft::index_t(2)),
            make_command_entry(raft::term_t(1), raft::index_t(3)),
            make_command_entry(raft::term_t(1), raft::index_t(4)),
            make_command_entry(raft::term_t(1), raft::index_t(5)),
            make_command_entry(raft::term_t(1), raft::index_t(6)),
            make_config_entry(raft::term_t(1), raft::index_t(7)),
            make_command_entry(raft::term_t(1), raft::index_t(8)),
            make_dummy_entry(raft::term_t(1), raft::index_t(9)),
            make_command_entry(raft::term_t(1), raft::index_t(10)),
        };
        std::deque<service::strong_consistency::segment_record> segment_queue;
        auto handle = co_await service::strong_consistency::write_raft_batch(
                log, rg_tid, gid, raft::index_t(0), old_entries);
        const auto first_batch_position = handle.rp();
        service::strong_consistency::account_batch(segment_queue, std::move(handle), old_entries);
        BOOST_REQUIRE_EQUAL(segment_queue.size(), 1);
        BOOST_REQUIRE_EQUAL(segment_queue.front().max_index, raft::index_t(10));
        BOOST_REQUIRE_EQUAL(segment_queue.front().configs.size(), 2);
        BOOST_REQUIRE_EQUAL(segment_queue.front().noncmd_indexes.size(), 3);

        // The new leader's 6..8, ending in a dummy.
        raft::log_entry_ptr_list replacement = {
            make_command_entry(raft::term_t(2), raft::index_t(6)),
            make_command_entry(raft::term_t(2), raft::index_t(7)),
            make_dummy_entry(raft::term_t(2), raft::index_t(8)),
        };
        auto replacement_handle = co_await service::strong_consistency::write_raft_batch(
                log, rg_tid, gid, raft::index_t(0), replacement);
        // Both batches are small, so they share the segment.
        BOOST_REQUIRE_EQUAL(replacement_handle.rp().id, first_batch_position.id);
        service::strong_consistency::account_batch(segment_queue, std::move(replacement_handle), replacement);

        BOOST_REQUIRE_EQUAL(segment_queue.size(), 1);
        const auto& record = segment_queue.front();
        BOOST_REQUIRE_EQUAL(record.first_index, raft::index_t(1));
        BOOST_REQUIRE_EQUAL(record.max_index, raft::index_t(8));
        // 1..5 keep term 1, and the run that starts at 6 is the new leader's.
        BOOST_REQUIRE_EQUAL(record.terms.size(), 2);
        BOOST_REQUIRE_EQUAL(record.terms.back().idx, raft::index_t(6));
        BOOST_REQUIRE_EQUAL(record.max_term(), raft::term_t(2));
        // The configuration at 7 and the dummy at 9 went with the old entries.
        BOOST_REQUIRE_EQUAL(record.configs.size(), 1);
        BOOST_REQUIRE_EQUAL(record.configs.back().first, raft::index_t(2));
        BOOST_REQUIRE_EQUAL(record.noncmd_indexes.size(), 2);
        BOOST_REQUIRE_EQUAL(record.noncmd_indexes.back(), raft::index_t(8));
        BOOST_REQUIRE_EQUAL(*record.last_cmd(), raft::index_t(7));
        // The record holds the segment already, so it keeps the reference of its first
        // batch and the replacement's own handle is dropped.
        BOOST_REQUIRE(record.ref.rp() == first_batch_position);

        // A batch starting at the record's first index leaves nothing of the record: it is
        // dropped whole, and the batch starts a new one with its own reference.
        raft::log_entry_ptr_list from_the_start = {
            make_command_entry(raft::term_t(3), raft::index_t(1)),
        };
        auto last_handle = co_await service::strong_consistency::write_raft_batch(
                log, rg_tid, gid, raft::index_t(0), from_the_start);
        const auto last_batch_position = last_handle.rp();
        service::strong_consistency::account_batch(segment_queue, std::move(last_handle), from_the_start);
        BOOST_REQUIRE_EQUAL(segment_queue.size(), 1);
        BOOST_REQUIRE_EQUAL(segment_queue.front().first_index, raft::index_t(1));
        BOOST_REQUIRE_EQUAL(segment_queue.front().max_index, raft::index_t(1));
        BOOST_REQUIRE_EQUAL(segment_queue.front().terms.size(), 1);
        BOOST_REQUIRE_EQUAL(segment_queue.front().max_term(), raft::term_t(3));
        BOOST_REQUIRE(segment_queue.front().configs.empty());
        BOOST_REQUIRE(segment_queue.front().noncmd_indexes.empty());
        BOOST_REQUIRE(segment_queue.front().ref.rp() == last_batch_position);
    });
}

// Test: a batch too large for one segment is still one batch. The commitlog spreads
// it over several segments as fragments of one entry, the group gets one record for it,
// and it reads back as one batch with every entry in order. allow_fragmented_entries is
// on, as in production.
SEASTAR_TEST_CASE(test_raft_batch_larger_than_a_segment_is_one_batch) {
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    cfg.commitlog_total_space_in_mb = 64 * this_smp_shard_count();
    cfg.allow_fragmented_entries = true;
    return cl_test(std::move(cfg), [](commitlog& log) -> future<> {
        auto gid = make_group_id();
        auto rg_tid = make_table_id();
        const raft::index_t commit_idx{3};

        // 24 x 64KB is 1.5MB: more than a whole segment, and three times what one
        // unfragmented commitlog entry may hold.
        raft::log_entry_ptr_list big;
        for (int i = 1; i <= 24; ++i) {
            big.push_back(make_command_entry_sized(raft::term_t(1), commit_idx + raft::index_t(i), 64 * 1024));
        }
        BOOST_REQUIRE_GT(big.size() * 64 * 1024, 2 * log.max_record_size());

        std::deque<service::strong_consistency::segment_record> segment_queue;
        service::strong_consistency::account_batch(segment_queue,
                co_await service::strong_consistency::write_raft_batch(
                        log, rg_tid, gid, commit_idx, big), big);
        BOOST_REQUIRE_EQUAL(segment_queue.size(), 1);
        BOOST_REQUIRE_EQUAL(segment_queue.front().first_index, big.front()->idx);
        BOOST_REQUIRE_EQUAL(segment_queue.front().max_index, big.back()->idx);
        BOOST_REQUIRE(bool(segment_queue.front().ref));

        co_await log.sync_all_segments();

        // The segments in the order they were written, read with one replay state: it
        // collects the fragments of the batch across the files.
        auto segments = log.get_active_segment_names();
        BOOST_REQUIRE_GT(segments.size(), 1u);
        std::ranges::sort(segments, std::less<>{}, [] (const sstring& name) {
            return commitlog::descriptor(name).id;
        });
        commitlog::replay_state state;
        size_t batches = 0;
        for (const auto& name : segments) {
            co_await commitlog::read_log_file(state, name, commitlog::descriptor::FILENAME_PREFIX,
                    [&](commitlog::buffer_and_replay_position buf_rp) -> future<> {
                commitlog_entry_reader reader(buf_rp.buffer,
                        detail::commitlog_entry_serialization_format::variant);
                auto& item = reader.entry().item;
                BOOST_REQUIRE(std::holds_alternative<raft_commitlog_batch>(item));
                auto& read = std::get<raft_commitlog_batch>(item);
                ++batches;

                BOOST_REQUIRE_EQUAL(read.group_id, gid);
                BOOST_REQUIRE_EQUAL(read.commit_idx, commit_idx);
                BOOST_REQUIRE_EQUAL(read.entries.size(), big.size());
                for (size_t i = 0; i < big.size(); ++i) {
                    BOOST_REQUIRE_EQUAL(read.entries[i]->idx, big[i]->idx);
                    BOOST_REQUIRE_EQUAL(read.entries[i]->term, big[i]->term);
                    BOOST_REQUIRE(std::get<raft::command>(read.entries[i]->data)
                            == std::get<raft::command>(big[i]->data));
                }
                co_return;
            });
        }
        BOOST_REQUIRE_EQUAL(batches, 1u);
    });
}

namespace {

// Writes batches to `log` until a segment is sealed, and returns the reference of the
// first one as replay hands it over: only sealed segments are dirty, and the later
// batches are written only to seal the first one's segment.
future<service::strong_consistency::recovered_raft_log> recover_one_batch(commitlog& log) {
    auto gid = make_group_id();
    auto rg_tid = make_table_id();
    service::strong_consistency::recovered_raft_log recovered;
    raft::index_t next{1};
    while (log.get_num_dirty_segments() == 0) {
        raft::log_entry_ptr_list batch;
        for (int i = 0; i < 4; ++i) {
            batch.push_back(make_command_entry_sized(raft::term_t(1), next, 64 * 1024));
            next = next + raft::index_t{1};
        }
        auto handle = co_await service::strong_consistency::write_raft_batch(
                log, rg_tid, gid, raft::index_t(0), batch);
        // The later batches only seal the first one's segment: their references
        // are dropped here, which decrements.
        if (!recovered.ref) {
            recovered = service::strong_consistency::recovered_raft_log{
                .ref = service::strong_consistency::rp_holder(std::move(handle)),
                .entries = std::move(batch),
            };
        }
    }
    co_return recovered;
}

} // anonymous namespace

// Test: a recovered log that no group takes detaches its reference when the map that
// holds it is destroyed, and does not release it, for the reason rp_holder
// gives. The segment must stay dirty.
SEASTAR_TEST_CASE(test_recovered_raft_log_detaches_when_destroyed) {
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    return cl_test(std::move(cfg), [](commitlog& log) -> future<> {
        {
            service::strong_consistency::recovered_raft_logs logs;
            logs.emplace(make_group_id(), co_await recover_one_batch(log));
            BOOST_REQUIRE_GT(log.get_num_dirty_segments(), 0);
        }
        BOOST_REQUIRE_GT(log.get_num_dirty_segments(), 0);
    });
}

// Test: a recovered log that is overwritten detaches its reference, as when it is
// destroyed.
SEASTAR_TEST_CASE(test_recovered_raft_log_detaches_when_overwritten) {
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    return cl_test(std::move(cfg), [](commitlog& log) -> future<> {
        auto recovered = co_await recover_one_batch(log);
        BOOST_REQUIRE_GT(log.get_num_dirty_segments(), 0);
        recovered = service::strong_consistency::recovered_raft_log{};
        BOOST_REQUIRE_GT(log.get_num_dirty_segments(), 0);
    });
}

// Test: taking the reference out of a recovered log and dropping it gives the segment
// up, which is how groups_manager::start() discards the log of a group it does not
// host. Pairs with the tests above: each alone passes if both paths behave the same.
SEASTAR_TEST_CASE(test_recovered_raft_log_reference_taken_out_is_released) {
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    return cl_test(std::move(cfg), [](commitlog& log) -> future<> {
        auto recovered = co_await recover_one_batch(log);
        BOOST_REQUIRE_GT(log.get_num_dirty_segments(), 0);
        std::move(recovered.ref).take();
        BOOST_REQUIRE_EQUAL(log.get_num_dirty_segments(), 0);
    });
}

// Test: a group destroyed deliberately gives up its segment references instead
// of detaching them: see raft_commitlog::release_all() (SCYLLADB-3827).
SEASTAR_TEST_CASE(test_raft_commitlog_release_all_frees_the_segments) {
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    return cl_test(std::move(cfg), [](commitlog& log) -> future<> {
        auto gid = make_group_id();
        auto tid = make_table_id();
        auto rg_tid = make_table_id();

        {
            service::strong_consistency::raft_commitlog rc(gid, log, tid, rg_tid, {});

            // Fill past one segment: only sealed ones are dirty and reclaimable.
            raft::index_t next{1};
            while (log.get_num_dirty_segments() == 0) {
                raft::log_entry_ptr_list batch;
                for (int i = 0; i < 4; ++i) {
                    batch.push_back(make_command_entry_sized(raft::term_t(1), next, 64 * 1024));
                    next = next + raft::index_t{1};
                }
                co_await rc.store_log_entries(batch, raft::index_t(0));
            }
            BOOST_REQUIRE_GT(log.get_num_dirty_segments(), 0);
            BOOST_REQUIRE(bool(rc.pin_target_table_for_apply(raft::index_t(1))));

            rc.release_all();

            // No record holds anything any more...
            {
                seastar::testing::scoped_no_abort_on_internal_error no_abort;
                try {
                    rc.pin_target_table_for_apply(raft::index_t(1));
                    BOOST_FAIL("Expected the records to have been released");
                } catch (...) {
                    // Expected.
                }
            }
            // ...and the segments it kept dirty are clean; detaching leaves them dirty.
            BOOST_REQUIRE_EQUAL(log.get_num_dirty_segments(), 0);
        }
    });
}

// Test: destroying a group without release_all() detaches its references, so the
// segments stay dirty (the shutdown path, group_deletion_reason::node_shutdown). Pairs with the
// test above: each test alone passes if both paths behave the same.
SEASTAR_TEST_CASE(test_raft_commitlog_destructor_detaches_the_segments) {
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    return cl_test(std::move(cfg), [](commitlog& log) -> future<> {
        auto gid = make_group_id();
        auto tid = make_table_id();
        auto rg_tid = make_table_id();

        uint64_t dirty = 0;
        {
            service::strong_consistency::raft_commitlog rc(gid, log, tid, rg_tid, {});

            raft::index_t next{1};
            while (log.get_num_dirty_segments() == 0) {
                raft::log_entry_ptr_list batch;
                for (int i = 0; i < 4; ++i) {
                    batch.push_back(make_command_entry_sized(raft::term_t(1), next, 64 * 1024));
                    next = next + raft::index_t{1};
                }
                co_await rc.store_log_entries(batch, raft::index_t(0));
            }
            dirty = log.get_num_dirty_segments();
            BOOST_REQUIRE_GT(dirty, 0);
        }
        // Asserted after the group is gone: a destructor that dropped the
        // handles instead of detaching them brings the count to zero.
        BOOST_REQUIRE_EQUAL(log.get_num_dirty_segments(), dirty);
    });
}

// Test: when a group's oldest record may be released, and which record apply takes its
// references from. A record is released once its segment is closed, its entries are
// committed and its last command is applied. A segment is known to be closed when the
// group has a newer record, since segments never reopen, or when a commitlog flush round
// reported a position in that segment or a later one. Commands apply in index order and
// a record goes as soon as its last command is applied, so apply finds its command in
// the oldest record, and asking for any other index is an internal error.
SEASTAR_TEST_CASE(test_raft_commitlog_release_gate_and_front_record_references) {
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    return cl_test(std::move(cfg), [](commitlog& log) -> future<> {
        auto gid = make_group_id();
        auto tid = make_table_id();
        auto rg_tid = make_table_id();
        service::strong_consistency::raft_commitlog rc(gid, log, tid, rg_tid, {});

        // Batches of four 64KB commands until one lands in a second segment. Only a
        // sealed segment reports as dirty, so the group then has two records: one for
        // the sealed segment and one for the last batch.
        raft::index_t next{1};
        while (log.get_num_dirty_segments() == 0) {
            raft::log_entry_ptr_list batch;
            for (int i = 0; i < 4; ++i) {
                batch.push_back(make_command_entry_sized(raft::term_t(1), next, 64 * 1024));
                next = next + raft::index_t{1};
            }
            co_await rc.store_log_entries(batch, raft::index_t(0));
        }
        const auto newest = next - raft::index_t{1};

        // No flush round was reported, and the older record is closed all the same: the
        // group has a newer one.
        const auto* front = rc.front_releasable(newest, newest);
        BOOST_REQUIRE(front);
        BOOST_REQUIRE_EQUAL(front->first_index, raft::index_t(1));
        const auto front_max = front->max_index;
        BOOST_REQUIRE_LT(front_max, newest);
        // Closed is not enough. Its last entry is not committed:
        BOOST_REQUIRE(!rc.front_releasable(front_max - raft::index_t{1}, newest));
        // Its last command is not applied:
        BOOST_REQUIRE(!rc.front_releasable(newest, front_max - raft::index_t{1}));
        // Both reach exactly its last entry:
        BOOST_REQUIRE(rc.front_releasable(front_max, front_max));

        // References for apply come from the oldest record only.
        BOOST_REQUIRE(bool(rc.pin_target_table_for_apply(front_max)));
        BOOST_REQUIRE(bool(rc.pin_raft_groups_for_apply(front_max)));
        {
            seastar::testing::scoped_no_abort_on_internal_error no_abort;
            BOOST_REQUIRE_THROW((void)rc.pin_target_table_for_apply(front_max + raft::index_t{1}),
                    std::runtime_error);
            BOOST_REQUIRE_THROW((void)rc.pin_raft_groups_for_apply(front_max + raft::index_t{1}),
                    std::runtime_error);
        }

        // Once the oldest record is released, the next one takes its place.
        rc.pop_released();
        const auto segment = rc.pin_target_table_for_apply(front_max + raft::index_t{1}).rp().id;
        // It is the group's newest record, so only a flush round can tell that its
        // segment is closed.
        BOOST_REQUIRE(!rc.front_releasable(newest, newest));
        // A round that stopped at an older segment says nothing about this one.
        rc.mark_segment_closed(db::replay_position(segment - 1, 0));
        BOOST_REQUIRE(!rc.front_releasable(newest, newest));
        rc.mark_segment_closed(db::replay_position(segment, 0));
        const auto* last = rc.front_releasable(newest, newest);
        BOOST_REQUIRE(last);
        BOOST_REQUIRE_EQUAL(last->first_index, front_max + raft::index_t{1});
        BOOST_REQUIRE_EQUAL(last->max_index, newest);
        // The furthest position reported stands: a later report of an older position
        // does not take the closing back.
        rc.mark_segment_closed(db::replay_position(segment - 1, 0));
        BOOST_REQUIRE(rc.front_releasable(newest, newest));
    });
}

// The other encoding of lease_time: the plain ser::serialize/ser::deserialize
// pair, which is what idl/raft.idl.hh uses for append_request::entries. That is
// the replication path, and for LeaseGuard it is the primary one: "the log is
// the lease" reaches a new leader over append_entries, not off disk. The
// persisted encoding is a different byte format and is covered by
// test_commitlog_raft_batch_writer above; neither test substitutes for the
// other.
//
// A misread here is silent and unsafe: a lease decoded as younger than it is
// lets a deposed leader serve a stale local read. So the encoding must be a
// fixed unit rather than whatever std::chrono::system_clock::period happens to
// be for the build (see raft::lease_clock). The bounds are deliberately not
// whole microseconds, so a coarsened unit drops digits here. Cross-build
// divergence is what the static_asserts in raft/bounded_clock.hh guard -- a
// round trip cannot see it, since both ends share a standard library.
BOOST_AUTO_TEST_CASE(test_log_entry_lease_time_round_trip) {
    constexpr int64_t earliest_ns = lease_earliest_ns;
    constexpr int64_t latest_ns = lease_latest_ns;

    raft::log_entry_ptr entry = make_lease_entry(raft::term_t(7), raft::index_t(11));

    bytes_ostream buf;
    ser::serialize(buf, entry);
    auto bv = buf.linearize();
    auto in = ser::as_input_stream(bv);
    auto decoded = ser::deserialize(in, std::type_identity<raft::log_entry_ptr>());

    BOOST_REQUIRE(decoded->lease_time);
    BOOST_REQUIRE_EQUAL(decoded->lease_time->earliest.time_since_epoch().count(), earliest_ns);
    BOOST_REQUIRE_EQUAL(decoded->lease_time->latest.time_since_epoch().count(), latest_ns);

    // An absent interval must stay absent (leases disabled, or an unsynchronized
    // clock at the time the entry was created).
    raft::log_entry_ptr no_lease = make_lw_shared<raft::log_entry>(raft::log_entry{
            .term = raft::term_t(7), .idx = raft::index_t(12), .data = raft::log_entry::dummy{}});
    bytes_ostream buf2;
    ser::serialize(buf2, no_lease);
    auto bv2 = buf2.linearize();
    auto in2 = ser::as_input_stream(bv2);
    BOOST_REQUIRE(!ser::deserialize(in2, std::type_identity<raft::log_entry_ptr>())->lease_time);
}

// Test: clone() takes a reference on the handle's segment under any cf, any number of
// times. Checked through the dirty count: a clone that took none still passes rp() and bool().
SEASTAR_TEST_CASE(test_rp_handle_clone) {
    return cl_test([](commitlog& log) -> future<> {
        auto gid = make_group_id();
        auto tid = make_table_id();
        auto other_tid = make_table_id();

        auto entry = make_command_entry(raft::term_t(1), raft::index_t(1));
        std::optional handle = co_await write_raft_entry_to_commitlog(log, tid, gid, entry);
        BOOST_REQUIRE(bool(*handle));

        // A clone is at the segment start, which no entry occupies.
        const db::replay_position segment_start(handle->rp().id, 0);
        BOOST_REQUIRE(handle->rp() != segment_start);

        std::optional dup = handle->clone(tid);
        BOOST_REQUIRE(bool(*dup));
        BOOST_REQUIRE(dup->rp() == segment_start);

        // Only a sealed segment reports as dirty, so the count shows up only now.
        co_await log.force_new_active_segment();
        BOOST_REQUIRE_EQUAL(log.get_num_dirty_segments(), 1);

        // dup holds the segment alone: earlier other_tid clones would hide a dup that took no count.
        handle.reset();
        BOOST_REQUIRE_EQUAL(log.get_num_dirty_segments(), 1);

        // A cf that never wrote to the segment, as system.raft_groups. Repeats are legal.
        std::optional pin1 = dup->clone(other_tid);
        std::optional pin2 = dup->clone(other_tid);
        BOOST_REQUIRE(bool(*pin1));
        BOOST_REQUIRE(pin1->rp() == segment_start);
        BOOST_REQUIRE(bool(*pin2));

        std::optional chained = pin1->clone(other_tid);
        BOOST_REQUIRE(chained->rp() == segment_start);

        // The other_tid clones go last: one that took no reference empties the segment early.
        dup.reset();
        BOOST_REQUIRE_EQUAL(log.get_num_dirty_segments(), 1);
        pin1.reset();
        BOOST_REQUIRE_EQUAL(log.get_num_dirty_segments(), 1);
        pin2.reset();
        BOOST_REQUIRE_EQUAL(log.get_num_dirty_segments(), 1);
        chained.reset();
        BOOST_REQUIRE_EQUAL(log.get_num_dirty_segments(), 0);
    });
}

// Test: clone(cf) charges the table it is given. Drop one table's counts and see which
// reference still holds the segment.
SEASTAR_TEST_CASE(test_rp_handle_clone_charges_the_given_table) {
    return cl_test([](commitlog& log) -> future<> {
        auto gid = make_group_id();
        auto tid = make_table_id();
        auto rg_tid = make_table_id();

        auto entry = make_command_entry(raft::term_t(1), raft::index_t(1));
        auto handle = co_await write_raft_entry_to_commitlog(log, tid, gid, entry);
        auto cloned = handle.clone(rg_tid);

        // Only a sealed segment reports as dirty.
        co_await log.force_new_active_segment();
        BOOST_REQUIRE_EQUAL(log.get_num_dirty_segments(), 1);

        // A clone() that charged tid would free the segment here.
        log.discard_completed_segments(tid);
        BOOST_REQUIRE_EQUAL(log.get_num_dirty_segments(), 1);

        log.discard_completed_segments(rg_tid);
        BOOST_REQUIRE_EQUAL(log.get_num_dirty_segments(), 0);
    });
}

// Test: a clone given to a memtable is released by that memtable's flush, so its
// (segment id, 0) position lands in the right segment's rp_set count.
SEASTAR_TEST_CASE(test_rp_handle_clone_released_through_rp_set) {
    return cl_test([](commitlog& log) -> future<> {
        auto gid = make_group_id();
        auto tid = make_table_id();
        auto rg_tid = make_table_id();

        auto entry = make_command_entry(raft::term_t(1), raft::index_t(1));
        std::optional handle = co_await write_raft_entry_to_commitlog(log, tid, gid, entry);

        // What memtable::update() does with the handle it is given.
        db::rp_set memtable_set;
        memtable_set.put(handle->clone(rg_tid));
        // The source goes first: the memtable's count holds the segment alone.
        handle.reset();

        co_await log.force_new_active_segment();
        BOOST_REQUIRE_EQUAL(log.get_num_dirty_segments(), 1);

        // What the memtable's flush does.
        log.discard_completed_segments(rg_tid, memtable_set);
        BOOST_REQUIRE_EQUAL(log.get_num_dirty_segments(), 0);
    });
}

// Test: cloning an empty or a released handle is an internal error.
SEASTAR_TEST_CASE(test_rp_handle_clone_of_empty_handle) {
    return cl_test([](commitlog& log) -> future<> {
        seastar::testing::scoped_no_abort_on_internal_error no_abort;
        auto tid = make_table_id();

        rp_handle empty;
        BOOST_REQUIRE_THROW((void)empty.clone(tid), std::runtime_error);

        auto entry = make_command_entry(raft::term_t(1), raft::index_t(1));
        auto handle = co_await write_raft_entry_to_commitlog(log, tid, make_group_id(), entry);
        handle.release();
        BOOST_REQUIRE_THROW((void)handle.clone(tid), std::runtime_error);
    });
}

// Test: cloning a handle whose segment the commitlog already discarded is an internal
// error. A dropped table's counts are wiped while its handles still live.
SEASTAR_TEST_CASE(test_rp_handle_clone_of_released_segment) {
    return cl_test([](commitlog& log) -> future<> {
        seastar::testing::scoped_no_abort_on_internal_error no_abort;
        auto tid = make_table_id();

        auto entry = make_command_entry(raft::term_t(1), raft::index_t(1));
        auto handle = co_await write_raft_entry_to_commitlog(log, tid, make_group_id(), entry);
        co_await log.force_new_active_segment();
        log.discard_completed_segments(tid);
        BOOST_REQUIRE_EQUAL(log.get_num_dirty_segments(), 0);

        BOOST_REQUIRE_THROW((void)handle.clone(make_table_id()), std::runtime_error);
    });
}

// Test: the clone's table is dated no later than the source table's first write in
// the segment, since a clone can outlive every count of the source table.
SEASTAR_TEST_CASE(test_rp_handle_clone_inherits_write_time) {
    return cl_test([](commitlog& log) -> future<> {
        auto tid = make_table_id();
        auto rg_tid = make_table_id();

        auto entry = make_command_entry(raft::term_t(1), raft::index_t(1));
        auto handle = co_await write_raft_entry_to_commitlog(log, tid, make_group_id(), entry);
        const auto written_at = log.min_gc_time(tid);
        BOOST_REQUIRE(written_at != gc_clock::time_point::max());

        // gc_clock counts whole seconds. Without the jump, the clone time equals the
        // write time and the check below proves nothing.
        forward_jump_clocks(std::chrono::seconds(1));
        auto restore_clocks = defer([] noexcept { forward_jump_clocks(-std::chrono::seconds(1)); });

        auto cloned = handle.clone(rg_tid);
        BOOST_REQUIRE_EQUAL(log.min_gc_time(rg_tid).time_since_epoch().count(), written_at.time_since_epoch().count());

        // A table whose own first write came later moves back to the source table's time.
        auto own_tid = make_table_id();
        auto own = co_await write_raft_entry_to_commitlog(log, own_tid, make_group_id(), entry);
        BOOST_REQUIRE_EQUAL(own.rp().id, handle.rp().id);
        BOOST_REQUIRE(log.min_gc_time(own_tid) > written_at);
        auto cloned_to_own = handle.clone(own_tid);
        BOOST_REQUIRE_EQUAL(log.min_gc_time(own_tid).time_since_epoch().count(), written_at.time_since_epoch().count());
    });
}

namespace {

// The old segments hold three batches: 1..5 and 6..8, written with nothing committed
// yet, then 9..10, whose header says 5 was. So replay ends with a commit index of 5 and
// an uncommitted tail of 6..10. The header that commits 5 arrives only after 6..8 are
// buffered behind it, so applying the committed entries has a tail to leave in place.
const auto replay_floor = raft::index_t{5};
const auto replay_tail_end = raft::index_t{10};
const auto replay_term = raft::term_t{1};

// One raft batch as replay hands it over, with the commit index from its header.
struct replayed_batch {
    raft::index_t commit_idx;
    std::vector<raft::log_entry_ptr> entries;
};

// Dummies: only which indexes and terms come back matters, and a dummy is never
// applied as a mutation. Fresh objects per call, so two calls stand for two copies on disk.
std::vector<raft::log_entry_ptr> dummy_range(raft::term_t term, raft::index_t from, raft::index_t to) {
    std::vector<raft::log_entry_ptr> entries;
    for (auto i = from; i <= to; ++i) {
        entries.push_back(make_dummy_entry(term, i));
    }
    return entries;
}

std::vector<raft::log_entry_ptr> index_range(raft::index_t from, raft::index_t to) {
    return dummy_range(replay_term, from, to);
}

// Shorthand for dummy_range(), for the tests that spell their logs out in numbers.
std::vector<raft::log_entry_ptr> dummies(uint64_t term, uint64_t from, uint64_t to) {
    return dummy_range(raft::term_t(term), raft::index_t(from), raft::index_t(to));
}

// term:index of every entry, as a string, so a mismatch prints both sides.
sstring log_shape(std::span<const raft::log_entry_ptr> entries) {
    std::vector<sstring> parts;
    for (const auto& entry : entries) {
        parts.push_back(fmt::format("{}:{}", entry->term, entry->idx));
    }
    return fmt::to_string(fmt::join(parts, ","));
}

cql_test_config sc_replay_config() {
    auto cfg = cql_test_config();
    // system.raft_groups exists only under this flag, and the flag also gives
    // the commitlog the descriptor tag a raft batch is written under.
    cfg.db_config->experimental_features(
            {db::experimental_features_t::feature::STRONGLY_CONSISTENT_TABLES},
            db::config::config_source::CommandLine);
    cfg.db_config->auto_snapshot.set(false);
    cfg.db_config->tablets_mode_for_new_keyspaces.set(db::tablets_mode_t::mode::enabled);
    cfg.initial_tablets = 1;
    return cfg;
}

// The same, with the override that starts a node whose commitlog replay reported damage.
cql_test_config sc_replay_config_starting_on_damage() {
    auto cfg = sc_replay_config();
    cfg.db_config->strongly_consistent_tables_start_on_damaged_commitlog.set(true);
    return cfg;
}


// A COMMAND entry carrying one real mutation, encoded as the coordinator does: a
// raft_command holding a frozen_mutation in raft::command. Dummies do not work
// for the stale-copy test below: dropped or applied, a dummy leaves no trace.
raft::log_entry_ptr make_mutation_entry(const schema_ptr& schema, raft::term_t term, raft::index_t idx,
        int32_t pk, int32_t v, api::timestamp_type ts) {
    mutation m(schema, partition_key::from_single_value(*schema, int32_type->decompose(pk)));
    const auto ck = clustering_key::make_empty();
    m.set_clustered_cell(ck, to_bytes("v"), data_value(v), ts);
    // A row marker, as an INSERT writes one, so the row exists in its own right.
    m.partition().clustered_row(*schema, ck).apply(row_marker(ts));
    raft::command cmd;
    ser::serialize(cmd, service::strong_consistency::raft_command{
            .change = service::strong_consistency::write_mutation{.mutation = freeze(m)}});
    return make_lw_shared<raft::log_entry>(raft::log_entry{
            .term = term, .idx = idx, .data = std::move(cmd)});
}

// A COMMAND entry carrying a truncate of the group's tablet, issued by the topology
// request `request_id`, encoded as the coordinator does.
raft::log_entry_ptr make_truncate_entry(raft::term_t term, raft::index_t idx, utils::UUID request_id,
        api::timestamp_type truncated_at) {
    raft::command cmd;
    ser::serialize(cmd, service::strong_consistency::raft_command{
            .change = service::strong_consistency::truncate_command{
                    .truncated_at = truncated_at, .request_id = request_id}});
    return make_lw_shared<raft::log_entry>(raft::log_entry{
            .term = term, .idx = idx, .data = std::move(cmd)});
}

// Gives this shard a group to replay: the group's row in system.raft_groups, which
// replay requires of a hosted group, and a single-tablet map for `table` whose only
// replica is this shard, which is what makes the shard host the group. A table has one
// map, so a second call for the same table ends the hosting of the first call's group.
void seed_hosted_group(cql_test_env& env, table_id table, raft::group_id gid,
        raft::index_t row_idx, raft::term_t row_term, const raft::configuration& row_config = raft::configuration{}) {
    service::strong_consistency::raft_groups_storage::store_descriptor(
            env.local_qp(), gid, this_shard_id(), row_idx, row_term, row_config).get();
    set_sc_tablet_metadata(env, table, gid, locator::tablet_replica_set{
            {env.local_db().get_token_metadata().get_my_id(), this_shard_id()}}).get();
}

// Hands one raft batch to the buffer the way commitlog_replayer does for a group this
// shard hosts. The group must be in tablet metadata before the buffer is asked about
// any group: the buffer builds its map of hosted groups once.
void replay_batch(service::strong_consistency::raft_replay_consumer& buffer, raft::group_id gid,
        raft::index_t commit_idx, const std::vector<raft::log_entry_ptr>& entries) {
    const auto* hosted = buffer.find_hosted_group(gid);
    BOOST_REQUIRE(hosted);
    buffer.add_batch(raft_commitlog_batch{gid, commit_idx, entries}, *hosted).get();
}

service::strong_consistency::recovered_raft_logs finalize(service::strong_consistency::raft_replay_consumer& buffer) {
    return buffer.finalize().get();
}

// The log `logs` holds for `gid`, empty if none.
service::strong_consistency::recovered_raft_log take_log(service::strong_consistency::recovered_raft_logs& logs,
        raft::group_id gid) {
    auto node = logs.extract(gid);
    return node ? std::move(node.mapped()) : service::strong_consistency::recovered_raft_log{};
}

// One replay pass over `batches`, returning what the starting group gets. A fresh
// buffer each time, as a fresh startup has.
service::strong_consistency::recovered_raft_log replay_pass(cql_test_env& env, raft::group_id gid,
        const std::vector<replayed_batch>& batches) {
    auto buffer = make_replay_buffer(env);
    for (const auto& batch : batches) {
        replay_batch(buffer, gid, batch.commit_idx, batch.entries);
    }
    auto logs = finalize(buffer);
    auto data = take_log(logs, gid);
    return data;
}

// `replay_step` must refuse the boot over a hole in a group's log, and name the
// indexes in `missing`.
void require_refused_over_a_hole(std::function<void()> replay_step, const sstring& missing) {
    seastar::testing::scoped_no_abort_on_internal_error no_abort;
    BOOST_REQUIRE_EXCEPTION(
            replay_step(),
            std::runtime_error,
            [&](const std::runtime_error& e) {
                const sstring what(e.what());
                return what.find("cannot replay the raft log") != sstring::npos
                        && what.find(missing) != sstring::npos;
            });
}

// add_batch() must refuse the batch, as above.
void require_refused_over_a_hole(service::strong_consistency::raft_replay_consumer& buffer,
        raft::group_id gid, raft::index_t commit_idx, const std::vector<raft::log_entry_ptr>& entries,
        const sstring& missing) {
    require_refused_over_a_hole([&] { replay_batch(buffer, gid, commit_idx, entries); }, missing);
}

// Two tables for the tests that read replayed writes back. `d` carries the writes and
// is read through the ordinary path. `g` only gives a group a tablet: seed_hosted_group()
// replaces its tablet map, which leaves `d`'s metadata as CQL made it.
struct replayed_writes_fixture {
    cql_test_env& env;
    schema_ptr schema;
    table_id group_table;
    // The one tablet of `d`, and the last token of that tablet.
    locator::global_tablet_id data_tablet{table_id{}, locator::tablet_id(0)};
    dht::token data_tablet_last_token;

    explicit replayed_writes_fixture(cql_test_env& env_)
        : env(env_)
    {
        env.execute_cql("create table ks.d (pk int primary key, v int)").get();
        env.execute_cql("create table ks.g (pk int primary key)").get();
        schema = env.local_db().find_schema("ks", "d");
        group_table = env.local_db().find_schema("ks", "g")->id();

        // `d`'s tablet must have a replica on this shard: replay writes to the memtable
        // of the shard it runs on. Only the first tablet table created here is sure of a
        // replica on this shard, so `d` is created first. Asserted, so reordering the
        // CREATEs fails here, not in table::apply().
        const auto token_metadata = env.local_db().get_shared_token_metadata().get();
        const auto& tablets = token_metadata->tablets().get_tablet_map(schema->id());
        const auto tablet = *tablets.tablet_ids().begin();
        BOOST_REQUIRE(tablets.has_replica(tablet,
                locator::tablet_replica{.host = token_metadata->get_my_id(), .shard = this_shard_id()}));
        data_tablet = locator::global_tablet_id{.table = schema->id(), .tablet = tablet};
        data_tablet_last_token = tablets.get_last_token(tablet);
    }

    // The entry at `idx`, writing v = `v` at pk = `pk`.
    raft::log_entry_ptr write(raft::term_t term, raft::index_t idx, int32_t pk, int32_t v,
            api::timestamp_type ts) const {
        return make_mutation_entry(schema, term, idx, pk, v, ts);
    }

    // `d` holds exactly these (pk, v) rows.
    void require_rows(const std::vector<std::pair<int32_t, int32_t>>& rows) const {
        std::vector<std::vector<bytes_opt>> expected;
        for (const auto& [pk, v] : rows) {
            expected.push_back({int32_type->decompose(pk), int32_type->decompose(v)});
        }
        assert_that(env.execute_cql("select pk, v from ks.d").get())
                .is_rows().with_rows_ignore_order(expected);
    }
};

} // anonymous namespace

// A group's log must come back whole. Every batch after the first one read continues
// the previous one or replaces its end, and add_batch() refuses one that starts further
// on: a segment holding the entries in between is gone. The first batch read may be
// preceded by entries in deleted segments, so what is missing in front of it shows only
// later: when an entry is applied, which must happen at or below the index after the
// row's, or in finalize(), where the log left must continue the commit index. The
// refusal needs no damage report: a segment file that is simply missing leaves the same
// evidence.
SEASTAR_TEST_CASE(test_replay_refuses_a_hole_in_the_log) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const auto table = table_id(utils::UUID_gen::get_time_UUID());

        // The log was read up to 3 and the next batch starts at 11, so 4..10 are gone,
        // whatever that batch's header says about them.
        {
            const auto gid = make_group_id();
            seed_hosted_group(env, table, gid, raft::index_t(0), raft::term_t(0));
            auto buffer = make_replay_buffer(env);
            replay_batch(buffer, gid, raft::index_t(0), dummies(1, 1, 3));
            require_refused_over_a_hole(buffer, gid, raft::index_t(10), dummies(1, 11, 12),
                    "is missing indexes 4 to 10");
        }

        // The row says 5 and the only batch read starts at 7: the segment that held 6
        // is gone. The batch is accepted, because a later one could still bring 6, and
        // the end of the pass finds that none did.
        {
            const auto gid = make_group_id();
            seed_hosted_group(env, table, gid, raft::index_t(5), raft::term_t(1));
            auto buffer = make_replay_buffer(env);
            replay_batch(buffer, gid, raft::index_t(5), dummies(1, 7, 7));
            require_refused_over_a_hole([&] { finalize(buffer); }, "is missing indexes 6 to 6");
        }

        // The only batch read starts at 4 over a row of 0, and its header says 3 is
        // committed. 1..3 are in no segment, and the end of the pass refuses although
        // the entries left start right after the commit index.
        {
            const auto gid = make_group_id();
            seed_hosted_group(env, table, gid, raft::index_t(0), raft::term_t(0));
            auto buffer = make_replay_buffer(env);
            replay_batch(buffer, gid, raft::index_t(3), dummies(1, 4, 6));
            require_refused_over_a_hole([&] { finalize(buffer); }, "is missing indexes 1 to 3");
        }

        // The first batch read starts at 4 over a row of 0, and the header of the next
        // batch commits it. 1..3 are committed too and are in no segment, so applying 4
        // is refused.
        {
            const auto gid = make_group_id();
            seed_hosted_group(env, table, gid, raft::index_t(0), raft::term_t(0));
            auto buffer = make_replay_buffer(env);
            replay_batch(buffer, gid, raft::index_t(0), dummies(1, 4, 6));
            require_refused_over_a_hole(buffer, gid, raft::index_t(6), dummies(1, 7, 8),
                    "is missing indexes 1 to 3");
        }

        // A crash while the old segments were being deleted after a replay. The group's
        // uncommitted tail 1..6 was in two segments. The replay rewrote it as one batch
        // in a new segment, and the deletion removed the older of the two, which held
        // 1..3. This replay reads 4..6 first, with nothing before it, and then the
        // rewritten batch, which brings 1..3 and replaces 4..6 with themselves.
        {
            const auto gid = make_group_id();
            seed_hosted_group(env, table, gid, raft::index_t(0), raft::term_t(0));
            auto buffer = make_replay_buffer(env);
            replay_batch(buffer, gid, raft::index_t(0), dummies(1, 4, 6));
            replay_batch(buffer, gid, raft::index_t(0), dummies(1, 1, 6));
            auto logs = finalize(buffer);
            auto data = take_log(logs, gid);
            BOOST_REQUIRE_EQUAL(log_shape(data.entries), "1:1,1:2,1:3,1:4,1:5,1:6");
        }

        // The first batch read may start anywhere up to one past the row's index. Here
        // the row says 5 and the oldest segment left starts the group's log at 3. Nothing
        // is missing, so the node starts, and 6 is the tail above the row's index.
        {
            const auto gid = make_group_id();
            seed_hosted_group(env, table, gid, raft::index_t(5), raft::term_t(1));
            auto buffer = make_replay_buffer(env);
            replay_batch(buffer, gid, raft::index_t(2), dummies(1, 3, 4));
            replay_batch(buffer, gid, raft::index_t(4), dummies(1, 5, 6));
            auto logs = finalize(buffer);
            auto data = take_log(logs, gid);
            BOOST_REQUIRE_EQUAL(log_shape(data.entries), "1:6");
        }

        // The row's index bounds only the first batch read. Here the row says 10 and
        // the oldest segment left holds 3..5. The commitlog deletes segments oldest
        // first, so the ones that held 6..10 must still be there, and their commands
        // may have reached only memtables the crash lost: a batch starting at 11 has
        // a hole in front of it, although the row covers 6..10.
        {
            const auto gid = make_group_id();
            seed_hosted_group(env, table, gid, raft::index_t(10), raft::term_t(1));
            auto buffer = make_replay_buffer(env);
            replay_batch(buffer, gid, raft::index_t(2), dummies(1, 3, 5));
            require_refused_over_a_hole(buffer, gid, raft::index_t(10), dummies(1, 11, 12),
                    "is missing indexes 6 to 10");
        }

        // The row says 10 and the only batch read holds 3..5. Once replay has applied
        // an entry, every later segment is on disk, and those held 6..10. The log ends
        // below the row's index, so the end of the pass refuses although nothing is
        // left in the buffer.
        {
            const auto gid = make_group_id();
            seed_hosted_group(env, table, gid, raft::index_t(10), raft::term_t(1));
            auto buffer = make_replay_buffer(env);
            replay_batch(buffer, gid, raft::index_t(2), dummies(1, 3, 5));
            require_refused_over_a_hole([&] { finalize(buffer); }, "is missing indexes 6 to 10");
        }

        // A replacement takes back the indexes it replaces. The first batch holds 1 and
        // 2. A new leader's batch replaces the log from 1 on and holds only 1, and the
        // segment with the new 2 is gone. The log read so far ends at 1, so the batch
        // starting at 3 has a hole in front of it, although an index 2 was read.
        {
            const auto gid = make_group_id();
            seed_hosted_group(env, table, gid, raft::index_t(0), raft::term_t(0));
            auto buffer = make_replay_buffer(env);
            replay_batch(buffer, gid, raft::index_t(0), dummies(1, 1, 2));
            replay_batch(buffer, gid, raft::index_t(0), dummies(2, 1, 1));
            require_refused_over_a_hole(buffer, gid, raft::index_t(2), dummies(2, 3, 3),
                    "is missing indexes 2 to 2");
        }

        // A batch that starts below everything buffered replaces all of it, and the log
        // continues from that batch's end. Nothing is missing, so the node starts on the
        // new leader's entries: 1 and 2 committed, 3 in the tail.
        {
            const auto gid = make_group_id();
            seed_hosted_group(env, table, gid, raft::index_t(0), raft::term_t(0));
            auto buffer = make_replay_buffer(env);
            replay_batch(buffer, gid, raft::index_t(0), dummies(1, 1, 4));
            replay_batch(buffer, gid, raft::index_t(0), dummies(2, 1, 2));
            replay_batch(buffer, gid, raft::index_t(2), dummies(2, 3, 3));
            auto logs = finalize(buffer);
            auto data = take_log(logs, gid);
            BOOST_REQUIRE_EQUAL(log_shape(data.entries), "2:3");
            const auto persisted = service::strong_consistency::raft_groups_storage::load_descriptor(
                    env.local_qp(), gid, this_shard_id()).get();
            BOOST_REQUIRE_EQUAL(persisted->idx, raft::index_t(2));
            BOOST_REQUIRE_EQUAL(persisted->term, raft::term_t(2));
        }
    }, sc_replay_config());
}

// The damage override starts a node over a segment that could not be read. A hole in a
// group's log is a separate refusal, which the override does not reach: add_batch()
// throws for the missing entries and never reads the flag.
SEASTAR_TEST_CASE(test_the_damage_override_does_not_start_a_node_over_a_hole) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const auto table = table_id(utils::UUID_gen::get_time_UUID());
        const auto gid = make_group_id();
        seed_hosted_group(env, table, gid, raft::index_t(0), raft::term_t(0));

        // The hole of the first case in test_replay_refuses_a_hole_in_the_log, with the
        // segment between the two batches reported unreadable.
        auto buffer = make_replay_buffer(env);
        replay_batch(buffer, gid, raft::index_t(0), dummies(1, 1, 3));
        buffer.on_unreadable_segment(2);
        require_refused_over_a_hole(buffer, gid, raft::index_t(10), dummies(1, 11, 12),
                "is missing indexes 4 to 10");
    }, sc_replay_config_starting_on_damage());
}

// A refused boot has to leave system.raft_groups alone, so that the next replay of the
// same segments starts from the row it started from this time. Replay writes the row
// only in finalize(), after every batch was accepted.
SEASTAR_TEST_CASE(test_a_refused_replay_leaves_the_row_untouched) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const auto table = table_id(utils::UUID_gen::get_time_UUID());

        const auto still_seeded_at = [&](raft::group_id gid, raft::index_t idx) {
            const auto persisted = service::strong_consistency::raft_groups_storage::load_descriptor(
                    env.local_qp(), gid, this_shard_id()).get();
            BOOST_REQUIRE(persisted.has_value());
            BOOST_REQUIRE_EQUAL(persisted->idx, idx);
        };

        // 6..8 are read, and the next batch starts at 10 with a header saying 8 is
        // committed. 9 is missing, and the batch is refused before its header moves the
        // commit index above the row's.
        {
            const auto gid = make_group_id();
            seed_hosted_group(env, table, gid, raft::index_t(5), raft::term_t(1));
            auto buffer = make_replay_buffer(env);
            replay_batch(buffer, gid, raft::index_t(5), dummies(1, 6, 8));
            require_refused_over_a_hole(buffer, gid, raft::index_t(8), dummies(1, 10, 11),
                    "is missing indexes 9 to 9");
            still_seeded_at(gid, raft::index_t(5));
        }

        // A hole in the part of the log that no header reports committed.
        {
            const auto gid = make_group_id();
            seed_hosted_group(env, table, gid, raft::index_t(5), raft::term_t(1));
            auto buffer = make_replay_buffer(env);
            replay_batch(buffer, gid, raft::index_t(5), dummies(1, 6, 6));
            require_refused_over_a_hole(buffer, gid, raft::index_t(5), dummies(1, 8, 8),
                    "is missing indexes 7 to 7");
            still_seeded_at(gid, raft::index_t(5));
        }
    }, sc_replay_config());
}

namespace {

// One group with a row at 5 and one batch holding 6, so the log replay read is whole.
struct damaged_segment_fixture {
    cql_test_env& env;
    table_id table = table_id(utils::UUID_gen::get_time_UUID());
    raft::group_id gid = make_group_id();

    void seed(locator::tablet_replica_set replicas) {
        service::strong_consistency::raft_groups_storage::store_descriptor(
                env.local_qp(), gid, this_shard_id(), raft::index_t(5), raft::term_t(1),
                raft::configuration{}).get();
        set_sc_tablet_metadata(env, table, gid, std::move(replicas)).get();
    }

    void read_one_batch(service::strong_consistency::raft_replay_consumer& buffer) {
        replay_batch(buffer, gid, raft::index_t(5), dummies(1, 6, 6));
    }
};

} // anonymous namespace

// Test: a damaged segment refuses the boot once this shard hosts a strongly consistent
// group. The unread bytes may have held raft batches the node acknowledged, and a lost
// tail leaves nothing to find: the batch declaring the higher commit_idx went down
// with the tail, so the index checks pass over the shorter log.
SEASTAR_TEST_CASE(test_replay_refuses_a_damaged_segment) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const auto my_id = env.local_db().get_token_metadata().get_my_id();

        // The group's only replica is on another host, so this shard does not host the
        // group: the replayer skips its batches and the shard recovers no log. The unread
        // bytes cost it nothing. This case runs first: the tablet metadata the second
        // block writes stays in the environment, and one hosted group is enough to refuse.
        {
            damaged_segment_fixture fixture{env};
            fixture.seed(locator::tablet_replica_set{
                    {locator::host_id{utils::UUID_gen::get_time_UUID()}, 0}});
            auto buffer = make_replay_buffer(env);
            BOOST_REQUIRE(!buffer.find_hosted_group(fixture.gid));
            BOOST_REQUIRE_NO_THROW(buffer.on_unreadable_segment(3));
            drop_sc_tablet_metadata(env, fixture.table).get();
        }

        // Nothing is missing between the row's index and the tail, and the segment that
        // could not be read still refuses.
        {
            damaged_segment_fixture fixture{env};
            fixture.seed(locator::tablet_replica_set{{my_id, this_shard_id()}});
            auto buffer = make_replay_buffer(env);
            fixture.read_one_batch(buffer);
            BOOST_REQUIRE_EXCEPTION(
                    buffer.on_unreadable_segment(3),
                    std::runtime_error,
                    [](const std::runtime_error& e) {
                        const sstring what(e.what());
                        return what.find("could not be read in full") != sstring::npos
                                && what.find("hosts 1 strongly consistent raft group") != sstring::npos;
                    });
            // The refusal leaves the row at the index it was seeded with.
            const auto persisted = service::strong_consistency::raft_groups_storage::load_descriptor(
                    env.local_qp(), fixture.gid, this_shard_id()).get();
            BOOST_REQUIRE(persisted.has_value());
            BOOST_REQUIRE_EQUAL(persisted->idx, raft::index_t(5));
        }
    }, sc_replay_config());
}

// Test: strongly_consistent_tables_start_on_damaged_commitlog starts the node the
// refusal above stops. The commitlog still reports an intact segment as damaged on some
// paths (SCYLLADB-4853), so an operator needs a way past the refusal.
SEASTAR_TEST_CASE(test_replay_starts_on_a_damaged_segment_when_the_override_is_set) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const auto my_id = env.local_db().get_token_metadata().get_my_id();
        damaged_segment_fixture fixture{env};
        fixture.seed(locator::tablet_replica_set{{my_id, this_shard_id()}});
        auto buffer = make_replay_buffer(env);
        fixture.read_one_batch(buffer);
        BOOST_REQUIRE_NO_THROW(buffer.on_unreadable_segment(3));
        auto logs = finalize(buffer);
        // The tail replay recovered is handed over, so the group starts with index 6.
        auto data = take_log(logs, fixture.gid);
        BOOST_REQUIRE_EQUAL(data.entries.size(), 1u);
        BOOST_REQUIRE_EQUAL(data.entries.front()->idx, raft::index_t(6));
    }, sc_replay_config_starting_on_damage());
}

// hosts_raft_group() answers both "should this shard run the group" and "should replay
// recover its log", so a stage it gets wrong either tears down a group that is still a
// member or resurrects a group that is not. The rollback stages matter most: the
// pending replica may be the leader driving its own demotion.
BOOST_AUTO_TEST_CASE(test_hosts_raft_group_per_stage) {
    using namespace locator;
    using service::strong_consistency::hosts_raft_group;

    const tablet_replica leaving{host_id{utils::UUID_gen::get_time_UUID()}, 0};
    const tablet_replica staying{host_id{utils::UUID_gen::get_time_UUID()}, 0};
    const tablet_replica pending{host_id{utils::UUID_gen::get_time_UUID()}, 0};

    tablet_info tinfo;
    tinfo.replicas = {leaving, staying};

    const auto at = [&](tablet_transition_stage stage) {
        return tablet_transition_info(stage, tablet_transition_kind::migration,
                tablet_replica_set{staying, pending}, pending);
    };

    // No transition: the replica set is the whole answer.
    BOOST_CHECK(hosts_raft_group(tinfo, nullptr, leaving));
    BOOST_CHECK(!hosts_raft_group(tinfo, nullptr, pending));

    // Until the stage that ends a replica's hosting is published, both replicas host the group:
    // the leaving replica's vote can be needed to commit its own demotion, and the pending one
    // can be the leader. The sync of use_new or sc_remove_pending removes a replica from the
    // configuration, and the replica keeps its server until the next stage is published.
    for (const auto stage : {tablet_transition_stage::start_migration,
                             tablet_transition_stage::sc_add_nonvoter,
                             tablet_transition_stage::sc_snapshot_transfer,
                             tablet_transition_stage::sc_become_voter,
                             tablet_transition_stage::use_new,
                             tablet_transition_stage::sc_rollback,
                             tablet_transition_stage::sc_remove_pending}) {
        const auto trinfo = at(stage);
        BOOST_CHECK_MESSAGE(hosts_raft_group(tinfo, &trinfo, leaving), fmt::format("{}", stage));
        BOOST_CHECK_MESSAGE(hosts_raft_group(tinfo, &trinfo, pending), fmt::format("{}", stage));
    }

    // The leaving replica is out from cleanup on. Replay must agree, since the
    // teardown gives up its segment references from then.
    for (const auto stage : {tablet_transition_stage::cleanup,
                             tablet_transition_stage::end_migration}) {
        const auto trinfo = at(stage);
        BOOST_CHECK_MESSAGE(!hosts_raft_group(tinfo, &trinfo, leaving), fmt::format("{}", stage));
        BOOST_CHECK_MESSAGE(hosts_raft_group(tinfo, &trinfo, pending), fmt::format("{}", stage));
    }

    // The mirror case: a rolled-back migration drops the pending replica instead.
    for (const auto stage : {tablet_transition_stage::cleanup_target,
                             tablet_transition_stage::revert_migration}) {
        const auto trinfo = at(stage);
        BOOST_CHECK_MESSAGE(hosts_raft_group(tinfo, &trinfo, leaving), fmt::format("{}", stage));
        BOOST_CHECK_MESSAGE(!hosts_raft_group(tinfo, &trinfo, pending), fmt::format("{}", stage));
    }
}

// Test that replay skips a group whose tablet has no replica on this shard, even
// though the group is still present in tablet metadata because it lives on its other
// replicas. Applying its entries here resurrects data on a node that gave the
// range up. The replayer asks find_hosted_group() about every raft batch, and hands
// add_batch() only the batches of a group it returns.
SEASTAR_TEST_CASE(test_replay_discards_groups_without_local_replica) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const auto gid = make_group_id();
        const auto table = table_id(utils::UUID_gen::get_time_UUID());
        const auto my_id = env.local_db().get_token_metadata().get_my_id();

        // The group has a row here - the replica was a member, and its cleanup hasn't
        // erased the row yet - so only the ownership test can skip its batches.
        // Index 0, so nothing the batch carries counts as committed.
        service::strong_consistency::raft_groups_storage::store_descriptor(
                env.local_qp(), gid, this_shard_id(), raft::index_t(0), raft::term_t(0),
                raft::configuration{}).get();

        const auto batch = std::vector<raft::log_entry_ptr>{
            make_dummy_entry(raft::term_t(1), raft::index_t(1)),
            make_dummy_entry(raft::term_t(1), raft::index_t(2)),
        };

        // The tablet's only replica is on another host.
        set_sc_tablet_metadata(env, table, gid,
                locator::tablet_replica_set{{locator::host_id{utils::UUID_gen::get_time_UUID()}, 0}}).get();

        auto buffer = make_replay_buffer(env);
        BOOST_CHECK(!buffer.find_hosted_group(gid));
        auto logs = finalize(buffer);
        drop_sc_tablet_metadata(env, table).get();

        auto data = take_log(logs, gid);
        BOOST_CHECK(data.entries.empty());
        BOOST_CHECK(!data.ref);

        // The same group, now with a replica on this shard, is hosted, and its tablet
        // is the one tablet of the table's map.
        set_sc_tablet_metadata(env, table, gid,
                locator::tablet_replica_set{{my_id, this_shard_id()}}).get();

        auto owned_buffer = make_replay_buffer(env);
        const auto* hosted = owned_buffer.find_hosted_group(gid);
        BOOST_REQUIRE(hosted);
        BOOST_CHECK(hosted->tablet == (locator::global_tablet_id{table, locator::tablet_id(0)}));
        owned_buffer.add_batch(raft_commitlog_batch{gid, raft::index_t(0), batch}, *hosted).get();
        auto owned_logs = finalize(owned_buffer);

        // Nothing is committed - the row's index and the batch's header are both 0 - so
        // both entries are kept for the group's log, held by the record of the rewrite.
        auto owned_data = take_log(owned_logs, gid);
        BOOST_CHECK_EQUAL(owned_data.entries.size(), 2u);
        BOOST_CHECK(bool(owned_data.ref));
    }, sc_replay_config());
}

// Test: a batch of a group this shard hosts but has no row for is an internal error.
// The row is written before the group's first batch, and erased only after the shard
// stopped hosting the group, so no sequence of events leaves such a batch behind.
SEASTAR_TEST_CASE(test_replay_of_a_hosted_group_without_a_row_is_an_internal_error) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const auto gid = make_group_id();
        const auto table = table_id(utils::UUID_gen::get_time_UUID());
        const auto my_id = env.local_db().get_token_metadata().get_my_id();

        set_sc_tablet_metadata(env, table, gid,
                locator::tablet_replica_set{{my_id, this_shard_id()}}).get();
        BOOST_REQUIRE(!service::strong_consistency::raft_groups_storage::load_descriptor(
                env.local_qp(), gid, this_shard_id()).get().has_value());

        auto buffer = make_replay_buffer(env);
        {
            seastar::testing::scoped_no_abort_on_internal_error no_abort;
            BOOST_REQUIRE_EXCEPTION(
                    replay_batch(buffer, gid, raft::index_t(0), dummies(1, 1, 2)),
                    std::runtime_error,
                    [](const std::runtime_error& e) {
                        return sstring(e.what()).find("no row in system.raft_groups") != sstring::npos;
                    });
        }
    }, sc_replay_config());
}

// Test: a second replay of the same old segments recovers the same uncommitted
// tail, and does not take the index the first pass wrote to the row as covering it.
//
// finalize() writes the row before it rewrites the uncommitted tail, and
// main.cc deletes the old segments later still. In that window the row is
// durable while the rewritten tail is held by nothing a group has claimed.
// Losing the rewrite is safe only because the old segments still hold the same
// entries.
//
// The invariant: the index replay writes to the row is the commit index it read from
// the batch headers, and replay applies an entry only when a header's commit index or
// the row's index covers it. Get either rule wrong and the second pass takes the tail
// for committed, hands the group a short log, and drops entries a leader counted
// toward a quorum. Rows cannot show the loss, so the assertions are on the recovered
// log and the row.
SEASTAR_TEST_CASE(test_second_replay_recovers_the_rewritten_tail) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        // Everything runs on shard 0, which the fabricated replica and the row
        // finalize() writes both name, so the shard count does not matter.
        env.execute_cql("create table ks.cf (pk int primary key)").get();
        const auto table = env.local_db().find_schema("ks", "cf")->id();
        const auto gid = make_group_id();
        // The row is the one bootstrap() writes before the group's first batch.
        seed_hosted_group(env, table, gid, raft::index_t(0), raft::term_t(0));

        const auto persisted = [&] {
            return service::strong_consistency::raft_groups_storage::load_descriptor(
                    env.local_qp(), gid, this_shard_id()).get();
        };

        const auto tail = index_range(replay_floor + raft::index_t{1}, replay_tail_end);
        const std::vector<replayed_batch> old_segments = {
            {raft::index_t{0}, index_range(raft::index_t{1}, replay_floor)},
            {raft::index_t{0}, index_range(replay_floor + raft::index_t{1}, raft::index_t{8})},
            {replay_floor, index_range(raft::index_t{9}, replay_tail_end)},
        };
        const auto expected_tail = log_shape(tail);

        // First pass: recovers the tail, rewrites it, and moves the row to the commit index.
        const auto first = replay_pass(env, gid, old_segments);
        BOOST_REQUIRE_EQUAL(log_shape(first.entries), expected_tail);
        // Without a rewrite there is nothing for a second pass to lose.
        BOOST_REQUIRE(bool(first.ref));
        BOOST_REQUIRE(persisted().has_value());
        BOOST_REQUIRE_EQUAL(persisted()->idx, replay_floor);
        BOOST_REQUIRE_EQUAL(persisted()->term, replay_term);

        // Second pass with that row durable and the rewrite gone.
        const auto second = replay_pass(env, gid, old_segments);
        BOOST_REQUIRE_EQUAL(log_shape(second.entries), expected_tail);
        BOOST_REQUIRE(bool(second.ref));
        BOOST_REQUIRE_EQUAL(persisted()->idx, replay_floor);
        BOOST_REQUIRE_EQUAL(persisted()->term, replay_term);

        // The same with the rewrite still on disk, which is what a crash in that window
        // leaves: the rewrite is force-synced into a segment main.cc never deletes. Both
        // the old segments and the rewrite carry 6..10, and the rewrite's batch is read
        // last: it replaces the buffered 6..10 with the same entries.
        auto old_segments_and_rewrite = old_segments;
        old_segments_and_rewrite.push_back({replay_floor,
                index_range(replay_floor + raft::index_t{1}, replay_tail_end)});
        const auto third = replay_pass(env, gid, old_segments_and_rewrite);
        BOOST_REQUIRE_EQUAL(log_shape(third.entries), expected_tail);
        BOOST_REQUIRE(bool(third.ref));
        BOOST_REQUIRE_EQUAL(persisted()->idx, replay_floor);
        BOOST_REQUIRE_EQUAL(persisted()->term, replay_term);
    }, sc_replay_config());
}

// Test: a second replay does not apply the copies a leader change replaced, although
// the row the first replay wrote is past them.
//
// The failure here is data reaching the tables that no leader committed, which
// leaves the recovered log and the row exactly as they should be. So this test
// carries commands with real mutations and reads the rows back; a dummy leaves
// nothing behind whether it is dropped or applied.
//
// The setup is one leader change with reused indexes:
//   * the term-1 leader appended 1..8 and committed none of it;
//   * the term-2 leader's first batch holds 6..10, and its next one holds 11 with a
//     header saying 10 was committed.
// So replay's commit index ends at 10, the current copies of 6..8 are the term-2 ones,
// and the term-1 copies of 6..8 are entries no leader ever committed.
//
// In both passes the term-1 copies are still buffered when the term-2 batch is read,
// and that batch replaces them before any header commits their indexes. The second pass
// differs in one thing: the row already says 10. Replay must not take that for its
// commit index: the term-1 copies of 6..8 are below 10, and would be applied as they
// are read.
//
// The timestamps are inverted on purpose. Applying a mutation reconciles per cell
// (compare_atomic_cell_for_merge), so a resurrected copy must be the one that
// wins: measured, with the timestamps equal the term-2 value 206 wins the
// tie-break and this test passes even when the term-1 copies are applied.
//
// The ordering is realistic: a new leader seeds last_timestamp from
// table::get_max_timestamp_for_tablet(), which covers applied data only, so an
// entry that was appended and never applied bounds nothing it does.
SEASTAR_TEST_CASE(test_second_replay_does_not_apply_the_replaced_copies) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        replayed_writes_fixture fx(env);
        const auto gid = make_group_id();
        // The row is the one bootstrap() writes before the group's first batch.
        seed_hosted_group(env, fx.group_table, gid, raft::index_t(0), raft::term_t(0));

        const auto term1 = raft::term_t{1};
        const auto term2 = raft::term_t{2};
        const auto committed_up_to = raft::index_t{10};
        // Inverted on purpose, see the note above.
        constexpr api::timestamp_type ts_term1 = 2000;
        constexpr api::timestamp_type ts_term2 = 1000;
        // Entry at index i writes pk=i, so a resurrected copy shows as a wrong value.
        constexpr int32_t term1_value_base = 100;
        constexpr int32_t term2_value_base = 200;

        const auto entries = [&] (raft::term_t term, int from, int to) {
            const auto [value_base, timestamp] = term == term1
                    ? std::pair(term1_value_base, ts_term1)
                    : std::pair(term2_value_base, ts_term2);
            std::vector<raft::log_entry_ptr> batch;
            for (int i = from; i <= to; ++i) {
                batch.push_back(fx.write(term, raft::index_t(i), i, value_base + i, timestamp));
            }
            return batch;
        };

        // Fresh entry objects per call, so two calls stand for two passes.
        const auto old_segments = [&] {
            return std::vector<replayed_batch>{
                {raft::index_t{0}, entries(term1, 1, 8)},
                {raft::index_t{0}, entries(term2, 6, 10)},
                {committed_up_to, entries(term2, 11, 11)},
            };
        };
        const auto persisted = [&] {
            return service::strong_consistency::raft_groups_storage::load_descriptor(
                    env.local_qp(), gid, this_shard_id()).get();
        };

        // 1..5 stay the term-1 copies, 6..10 the term-2 ones. 11 is uncommitted:
        // require_rows() rejects extra rows, so its absence is checked too.
        std::vector<std::pair<int32_t, int32_t>> committed_rows;
        for (int i = 1; i <= 10; ++i) {
            committed_rows.emplace_back(i, i <= 5 ? term1_value_base + i : term2_value_base + i);
        }
        // The uncommitted tail, as the group must get it back from either pass.
        const auto expected_tail = sstring("2:11");

        // First pass, with the row at 0.
        const auto first = replay_pass(env, gid, old_segments());
        BOOST_REQUIRE_EQUAL(log_shape(first.entries), expected_tail);
        BOOST_REQUIRE_EQUAL(persisted()->idx, committed_up_to);
        BOOST_REQUIRE_EQUAL(persisted()->term, term2);
        fx.require_rows(committed_rows);

        // Second pass, with the row at 10. Every committed entry is applied again, and
        // a term-1 copy of 6..8 among them would win by its higher timestamp.
        const auto second = replay_pass(env, gid, old_segments());
        BOOST_REQUIRE_EQUAL(log_shape(second.entries), expected_tail);
        BOOST_REQUIRE_EQUAL(persisted()->idx, committed_up_to);
        BOOST_REQUIRE_EQUAL(persisted()->term, term2);
        fx.require_rows(committed_rows);
    }, sc_replay_config());
}

// Test: replay persists the configuration a committed entry carried (SCYLLADB-3842).
//
// Replay remembers the configuration of a configuration entry as it applies the entry,
// and finalize() writes the newest one with the row. So a replica that restarts
// after a membership change comes back on the membership raft committed, not the one the
// row was last written with. A configuration above the commit index is not committed, so
// it waits in the recovered tail.
SEASTAR_TEST_CASE(test_replay_persists_the_committed_configuration) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const auto table = table_id(utils::UUID_gen::get_time_UUID());
        const auto gid = make_group_id();
        seed_hosted_group(env, table, gid, raft::index_t(0), raft::term_t(0));

        const auto committed_config = make_config_entry(raft::term_t(1), raft::index_t(2));
        const auto uncommitted_config = make_config_entry(raft::term_t(1), raft::index_t(5));

        auto buffer = make_replay_buffer(env);
        replay_batch(buffer, gid, raft::index_t(0),
                std::vector<raft::log_entry_ptr>{
                        make_dummy_entry(raft::term_t(1), raft::index_t(1)),
                        committed_config,
                        make_dummy_entry(raft::term_t(1), raft::index_t(3))});
        // This batch's header says 1..3 are committed, so the configuration at 2 is the
        // one raft agreed on.
        replay_batch(buffer, gid, raft::index_t(3),
                std::vector<raft::log_entry_ptr>{
                        make_dummy_entry(raft::term_t(1), raft::index_t(4)),
                        uncommitted_config});
        auto logs = finalize(buffer);

        const auto persisted = service::strong_consistency::raft_groups_storage::load_descriptor(
                env.local_qp(), gid, this_shard_id()).get();
        BOOST_REQUIRE_EQUAL(persisted->idx, raft::index_t(3));
        BOOST_REQUIRE(persisted->config.current
                == std::get<raft::configuration>(committed_config->data).current);
        BOOST_REQUIRE(persisted->config.current
                != std::get<raft::configuration>(uncommitted_config->data).current);
        // The uncommitted configuration is in the tail the group restarts on.
        auto data = take_log(logs, gid);
        BOOST_REQUIRE_EQUAL(log_shape(data.entries), "1:4,1:5");
    }, sc_replay_config());
}

// Test: a committed configuration entry below the row's index leaves the row's own
// configuration in place. The row carries the configuration raft had agreed on at the
// row's index, so an older configuration entry, which replay applies again like every
// committed entry it reads, must not replace it.
SEASTAR_TEST_CASE(test_replay_keeps_the_floors_configuration_over_an_older_copy) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const auto table = table_id(utils::UUID_gen::get_time_UUID());
        const auto gid = make_group_id();
        const auto floor_config = raft::configuration{{raft::config_member{
                raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes}}};
        seed_hosted_group(env, table, gid, raft::index_t(10), raft::term_t(1), floor_config);

        // The oldest segment left holds the group's log from the configuration at 5 on.
        const auto older_config = make_config_entry(raft::term_t(1), raft::index_t(5));
        std::vector<raft::log_entry_ptr> from_the_older_config{older_config};
        for (const auto& entry : dummies(1, 6, 10)) {
            from_the_older_config.push_back(entry);
        }

        auto buffer = make_replay_buffer(env);
        replay_batch(buffer, gid, raft::index_t(4), from_the_older_config);
        // The header of this batch commits 5..10, and the configuration at 5 is applied.
        replay_batch(buffer, gid, raft::index_t(10), dummies(1, 11, 12));
        // 11 and 12 are committed by the header of the batch after them. That puts the
        // commit index at 12, above the row's 10, so that the row is written at all.
        replay_batch(buffer, gid, raft::index_t(12), dummies(1, 13, 14));
        finalize(buffer);

        const auto persisted = service::strong_consistency::raft_groups_storage::load_descriptor(
                env.local_qp(), gid, this_shard_id()).get();
        BOOST_REQUIRE_EQUAL(persisted->idx, raft::index_t(12));
        BOOST_REQUIRE(persisted->config.current == floor_config.current);
        BOOST_REQUIRE(persisted->config.current
                != std::get<raft::configuration>(older_config->data).current);
    }, sc_replay_config());
}

// Test: the row replay writes carries the term of the entry at the row's index. raft
// reads snapshot_term as the term at snapshot_idx, for the election check and for log
// matching at the snapshot boundary, so another entry's term paired with that index
// makes both answer on the wrong term. The log here has other terms all around index
// 10: a term-2 entry below it, a term-2 copy of 7 that the term-3 leader replaced, and
// a term-4 entry above it, in the uncommitted tail.
SEASTAR_TEST_CASE(test_replay_writes_the_row_with_the_term_of_the_entry_at_its_index) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const auto table = table_id(utils::UUID_gen::get_time_UUID());
        const auto gid = make_group_id();
        seed_hosted_group(env, table, gid, raft::index_t(5), raft::term_t(1));

        auto buffer = make_replay_buffer(env);
        replay_batch(buffer, gid, raft::index_t(5), dummies(2, 6, 7));
        // The term-3 leader's batch starts at 7 and replaces the term-2 copy of it.
        replay_batch(buffer, gid, raft::index_t(5), dummies(3, 7, 10));
        // The header commits 6..10, which moves the row from 5 to 10.
        replay_batch(buffer, gid, raft::index_t(10), dummies(4, 11, 11));
        auto logs = finalize(buffer);

        const auto persisted = service::strong_consistency::raft_groups_storage::load_descriptor(
                env.local_qp(), gid, this_shard_id()).get();
        BOOST_REQUIRE_EQUAL(persisted->idx, raft::index_t(10));
        BOOST_REQUIRE_EQUAL(persisted->term, raft::term_t(3));
        auto data = take_log(logs, gid);
        BOOST_REQUIRE_EQUAL(log_shape(data.entries), "4:11");
    }, sc_replay_config());
}

// Test: a batch that starts at or below the newest buffered index replaces the buffered
// entries from its first index on. Raft truncated its log there and wrote new entries
// at the same indexes. Nothing on disk marks the old copies as stale: the later batch is
// the current one because it was written later, and terms are not compared.
SEASTAR_TEST_CASE(test_replay_a_later_batch_replaces_the_buffered_entries) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const auto table = table_id(utils::UUID_gen::get_time_UUID());

        // One pass over `batches` for a new group whose row says 4. Every header says 4
        // too, so nothing is applied and what comes back is all that replay kept.
        const auto recovered_log = [&](const std::vector<replayed_batch>& batches) {
            const auto gid = make_group_id();
            seed_hosted_group(env, table, gid, raft::index_t(4), raft::term_t(1));
            const auto data = replay_pass(env, gid, batches);
            BOOST_REQUIRE_EQUAL(service::strong_consistency::raft_groups_storage::load_descriptor(
                    env.local_qp(), gid, this_shard_id()).get()->idx, raft::index_t(4));
            return log_shape(data.entries);
        };
        const auto committed = raft::index_t(4);

        // A leader change with both copies on disk. The old leader wrote 5 and 6, and
        // the new leader's 5 and 6 came in a later batch.
        BOOST_REQUIRE_EQUAL(recovered_log({
                {committed, dummies(1, 5, 6)},
                {committed, dummies(2, 5, 6)}}), "2:5,2:6");

        // The new leader's batch starts in the middle of the old tail and is shorter
        // than it. Everything from its first index on goes, also the old 7, which it
        // has no entry for.
        BOOST_REQUIRE_EQUAL(recovered_log({
                {committed, dummies(1, 5, 7)},
                {committed, dummies(2, 6, 6)}}), "1:5,2:6");

        // The replacing copy can have the lower term: a term-4 leader sends its term-2
        // entry over a term-3 copy (Raft paper, Figure 8).
        BOOST_REQUIRE_EQUAL(recovered_log({
                {committed, dummies(3, 5, 5)},
                {committed, dummies(2, 5, 5)}}), "2:5");

        // A second copy of the same entries. A crash between finalize()'s rewrite of
        // the tail and the deletion of the old segments leaves one: the tail is in the
        // old segments and again in the rewrite. The log gets every index once.
        BOOST_REQUIRE_EQUAL(recovered_log({
                {committed, dummies(1, 5, 7)},
                {committed, dummies(1, 5, 7)}}), "1:5,1:6,1:7");
    }, sc_replay_config());
}

// Test: the index in the group's row is not where replay's commit index starts.
//
// A leader change, with the row past the replaced entries. The old leader wrote 5 and 6
// in a batch whose header says 4 was committed. A new leader replaced them with its own
// 5 and 6 in a later batch. Those were committed and applied and their record was
// released, so the row says 6. The old batch is still on disk, because another table
// holds its segment, and then so is everything written after it.
//
// The old 5 and 6 are at or below the row's index, and no leader ever committed them.
// Replay has to keep them buffered until the later batch replaces them. With a commit
// index that started at the row's 6, they would be applied the moment they are read.
//
// The entries carry real writes, and the stale ones carry the higher timestamp: applying
// a mutation reconciles per cell, so a stale copy that is applied wins and shows in the
// rows whatever is applied after it.
SEASTAR_TEST_CASE(test_replay_does_not_start_its_commit_index_at_the_row_index) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        replayed_writes_fixture fx(env);
        const auto gid = make_group_id();
        seed_hosted_group(env, fx.group_table, gid, raft::index_t(6), raft::term_t(2));

        constexpr api::timestamp_type ts_stale = 2000;
        constexpr api::timestamp_type ts_current = 1000;
        const auto header = raft::index_t(4);

        auto buffer = make_replay_buffer(env);
        replay_batch(buffer, gid, header, std::vector<raft::log_entry_ptr>{
                fx.write(raft::term_t(1), raft::index_t(5), 5, 105, ts_stale),
                fx.write(raft::term_t(1), raft::index_t(6), 6, 106, ts_stale)});
        // Read and buffered, not applied.
        fx.require_rows({});
        replay_batch(buffer, gid, header, std::vector<raft::log_entry_ptr>{
                fx.write(raft::term_t(2), raft::index_t(5), 5, 205, ts_current),
                fx.write(raft::term_t(2), raft::index_t(6), 6, 206, ts_current)});
        fx.require_rows({});

        // No header committed 5 and 6, but the row's index covers them. At the end of
        // the pass every replacement has been read, so what is buffered at or below the
        // row's index is current, and is applied.
        auto logs = finalize(buffer);
        fx.require_rows({{5, 205}, {6, 206}});

        // The row covers both entries already: it is not written again, and no tail is left.
        const auto persisted = service::strong_consistency::raft_groups_storage::load_descriptor(
                env.local_qp(), gid, this_shard_id()).get();
        BOOST_REQUIRE_EQUAL(persisted->idx, raft::index_t(6));
        BOOST_REQUIRE_EQUAL(persisted->term, raft::term_t(2));
        auto data = take_log(logs, gid);
        BOOST_REQUIRE(data.entries.empty());
        BOOST_REQUIRE(!data.ref);
    }, sc_replay_config());
}

// Test: committed entries at or below the row's index are applied again.
//
// The row says 3: the record holding 1..3 was released and the row reached an sstable.
// A record is released once its commands are in the tablet's memtable, not in an
// sstable, and here the crash lost that memtable. The memtable's reference kept the
// segment, so the batch is still on disk, and replay is the only way the writes come
// back.
SEASTAR_TEST_CASE(test_replay_applies_again_the_entries_at_or_below_the_row_index) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        replayed_writes_fixture fx(env);
        const auto term = raft::term_t(1);
        constexpr api::timestamp_type ts = 1000;

        // The header of a later batch commits 1..3: they are applied when it is read.
        {
            const auto gid = make_group_id();
            seed_hosted_group(env, fx.group_table, gid, raft::index_t(3), term);
            auto buffer = make_replay_buffer(env);
            replay_batch(buffer, gid, raft::index_t(0), std::vector<raft::log_entry_ptr>{
                    fx.write(term, raft::index_t(1), 1, 1, ts),
                    fx.write(term, raft::index_t(2), 2, 2, ts),
                    fx.write(term, raft::index_t(3), 3, 3, ts)});
            fx.require_rows({});
            replay_batch(buffer, gid, raft::index_t(3), std::vector<raft::log_entry_ptr>{
                    fx.write(term, raft::index_t(4), 4, 4, ts)});
            fx.require_rows({{1, 1}, {2, 2}, {3, 3}});
            auto logs = finalize(buffer);
            // 4 is above both the row's index and the last header, so it is not applied.
            fx.require_rows({{1, 1}, {2, 2}, {3, 3}});
            auto data = take_log(logs, gid);
            BOOST_REQUIRE_EQUAL(log_shape(data.entries), "1:4");
        }

        // No header read commits 1..3. The row's index does, and they are applied at the
        // end of the pass. These write pk 11..13, next to the rows of the block above.
        {
            const auto gid = make_group_id();
            seed_hosted_group(env, fx.group_table, gid, raft::index_t(3), term);
            auto buffer = make_replay_buffer(env);
            replay_batch(buffer, gid, raft::index_t(0), std::vector<raft::log_entry_ptr>{
                    fx.write(term, raft::index_t(1), 11, 11, ts),
                    fx.write(term, raft::index_t(2), 12, 12, ts),
                    fx.write(term, raft::index_t(3), 13, 13, ts)});
            fx.require_rows({{1, 1}, {2, 2}, {3, 3}});
            auto logs = finalize(buffer);
            fx.require_rows({{1, 1}, {2, 2}, {3, 3}, {11, 11}, {12, 12}, {13, 13}});
            auto data = take_log(logs, gid);
            BOOST_REQUIRE(data.entries.empty());
            BOOST_REQUIRE(!data.ref);
        }
    }, sc_replay_config());
}

// Test: a batch header that no run of the group can have written is an internal error,
// not a damaged log. A group's commit index never goes back, also across a restart:
// replay leaves the row at or above every commit index the old batches carried. And a
// batch is written after the entries its commit index covers, so it holds none of them.
SEASTAR_TEST_CASE(test_replay_treats_an_impossible_batch_header_as_an_internal_error) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const auto table = table_id(utils::UUID_gen::get_time_UUID());
        seastar::testing::scoped_no_abort_on_internal_error no_abort;

        const auto fails_with = [&](service::strong_consistency::raft_replay_consumer& buffer, raft::group_id gid,
                raft::index_t commit_idx, const std::vector<raft::log_entry_ptr>& entries,
                const sstring& detail) {
            BOOST_REQUIRE_EXCEPTION(
                    replay_batch(buffer, gid, commit_idx, entries),
                    std::runtime_error,
                    [&](const std::runtime_error& e) {
                        return sstring(e.what()).find(detail) != sstring::npos;
                    });
        };

        // The header goes down: 3 was committed when the first batch was written, and
        // only 2 when the second one was.
        {
            const auto gid = make_group_id();
            seed_hosted_group(env, table, gid, raft::index_t(3), raft::term_t(1));
            auto buffer = make_replay_buffer(env);
            replay_batch(buffer, gid, raft::index_t(3), dummies(1, 4, 5));
            fails_with(buffer, gid, raft::index_t(2), dummies(1, 6, 6),
                    "a raft batch of indexes 6 to 6 carries commit index 2, after one that carried 3");
        }

        // The commit index is not below the batch's first index: the header says 1 is
        // committed, and the batch holds 1.
        {
            const auto gid = make_group_id();
            seed_hosted_group(env, table, gid, raft::index_t(0), raft::term_t(0));
            auto buffer = make_replay_buffer(env);
            fails_with(buffer, gid, raft::index_t(1), dummies(1, 1, 2),
                    "a raft batch of indexes 1 to 2 carries commit index 1, after one that carried 0");
        }
    }, sc_replay_config());
}

// Test: finalize() writes the group's row only when the commit index read from the
// batch headers is above the row's index. Otherwise the row on disk already says at
// least as much as replay learned, and stays as it is.
//
// The row is seeded with a term that no entry carries. Replay writes the row with the
// term of the last entry it applied, so a write of the row shows as a changed term.
SEASTAR_TEST_CASE(test_finalize_writes_the_row_only_above_its_index) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const auto table = table_id(utils::UUID_gen::get_time_UUID());
        const auto row_idx = raft::index_t(5);
        const auto row_term = raft::term_t(7);
        const auto row_config = raft::configuration{{raft::config_member{
                raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes}}};

        const auto seed = [&] {
            const auto gid = make_group_id();
            seed_hosted_group(env, table, gid, row_idx, row_term, row_config);
            return gid;
        };
        const auto persisted = [&](raft::group_id gid) {
            return service::strong_consistency::raft_groups_storage::load_descriptor(
                    env.local_qp(), gid, this_shard_id()).get();
        };

        // The newest header read says 3 and the row says 5: a release moved the row after
        // the last batch was written. 4 and 5 are applied, because the row covers them,
        // and the row is left alone.
        {
            const auto gid = seed();
            const auto data = replay_pass(env, gid, {replayed_batch{raft::index_t(3), dummies(1, 4, 6)}});
            BOOST_REQUIRE_EQUAL(log_shape(data.entries), "1:6");
            const auto row = persisted(gid);
            BOOST_REQUIRE_EQUAL(row->idx, row_idx);
            BOOST_REQUIRE_EQUAL(row->term, row_term);
            BOOST_REQUIRE(row->config.current == row_config.current);
        }

        // The newest header says exactly what the row says: nothing to write.
        {
            const auto gid = seed();
            const auto data = replay_pass(env, gid, {replayed_batch{raft::index_t(5), dummies(1, 6, 6)}});
            BOOST_REQUIRE_EQUAL(log_shape(data.entries), "1:6");
            const auto row = persisted(gid);
            BOOST_REQUIRE_EQUAL(row->idx, row_idx);
            BOOST_REQUIRE_EQUAL(row->term, row_term);
        }

        // The headers reach 6, one above the row. The row moves to 6 with the term of
        // entry 6. No configuration entry was applied, so it keeps its configuration.
        {
            const auto gid = seed();
            const auto data = replay_pass(env, gid, {
                    replayed_batch{raft::index_t(5), dummies(1, 6, 7)},
                    replayed_batch{raft::index_t(6), dummies(1, 8, 8)}});
            BOOST_REQUIRE_EQUAL(log_shape(data.entries), "1:7,1:8");
            const auto row = persisted(gid);
            BOOST_REQUIRE_EQUAL(row->idx, raft::index_t(6));
            BOOST_REQUIRE_EQUAL(row->term, raft::term_t(1));
            BOOST_REQUIRE(row->config.current == row_config.current);
        }
    }, sc_replay_config());
}

// Test: finalize() rewrites the uncommitted tail into the new commitlog as one
// batch, whatever number of batches the tail was read from, and hands the group one
// record that covers the whole tail: its indexes, its terms and its configuration.
SEASTAR_TEST_CASE(test_finalize_rewrites_the_tail_as_one_batch) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const auto table = table_id(utils::UUID_gen::get_time_UUID());
        const auto gid = make_group_id();
        seed_hosted_group(env, table, gid, raft::index_t(0), raft::term_t(0));

        auto buffer = make_replay_buffer(env);
        replay_batch(buffer, gid, raft::index_t(0), dummies(1, 1, 2));
        replay_batch(buffer, gid, raft::index_t(0), dummies(1, 3, 4));
        // The header commits 1 and 2. The tail is 3..6: read from two batches, in two
        // terms, ending in a configuration.
        replay_batch(buffer, gid, raft::index_t(2), std::vector<raft::log_entry_ptr>{
                make_dummy_entry(raft::term_t(2), raft::index_t(5)),
                make_config_entry(raft::term_t(2), raft::index_t(6))});
        auto logs = finalize(buffer);

        auto data = take_log(logs, gid);
        BOOST_REQUIRE_EQUAL(log_shape(data.entries), "1:3,1:4,2:5,2:6");
        // The record a starting group makes of the rewritten batch.
        BOOST_REQUIRE(bool(data.ref));
        std::deque<service::strong_consistency::segment_record> queue;
        service::strong_consistency::account_batch(queue, std::move(data.ref).take(), data.entries);
        BOOST_REQUIRE_EQUAL(queue.size(), 1u);
        const auto& record = queue.front();
        BOOST_REQUIRE_EQUAL(record.first_index, raft::index_t(3));
        BOOST_REQUIRE_EQUAL(record.max_index, raft::index_t(6));
        BOOST_REQUIRE_EQUAL(record.terms.size(), 2u);
        BOOST_REQUIRE_EQUAL(record.terms.front().idx, raft::index_t(3));
        BOOST_REQUIRE_EQUAL(record.terms.front().term, raft::term_t(1));
        BOOST_REQUIRE_EQUAL(record.terms.back().idx, raft::index_t(5));
        BOOST_REQUIRE_EQUAL(record.max_term(), raft::term_t(2));
        BOOST_REQUIRE(record.last_conf() != nullptr);
        BOOST_REQUIRE_EQUAL(record.configs.back().first, raft::index_t(6));
        // Dummies and a configuration only, so no command of the tail waits to be applied.
        BOOST_REQUIRE(!record.last_cmd().has_value());

        // The row moved to the commit index, with the term of entry 2.
        const auto persisted = service::strong_consistency::raft_groups_storage::load_descriptor(
                env.local_qp(), gid, this_shard_id()).get();
        BOOST_REQUIRE_EQUAL(persisted->idx, raft::index_t(2));
        BOOST_REQUIRE_EQUAL(persisted->term, raft::term_t(1));
    }, sc_replay_config());
}

// Test: the truncate record tells an entry that is applied a second time from a retry
// of its request. The record holds the request id and the index of the truncate entry
// that was applied. The same request at the same index is that entry again, as a
// restart applies it again, and it truncates again. The same request at another index
// is the coordinator's retry, and is skipped: it would delete the writes made after the
// first attempt.
SEASTAR_TEST_CASE(test_apply_truncate_command_tells_an_entry_applied_again_from_a_retry) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        replayed_writes_fixture fx(env);
        const auto gid = make_group_id();
        service::strong_consistency::raft_groups_storage::store_descriptor(
                env.local_qp(), gid, this_shard_id(), raft::index_t(0), raft::term_t(0),
                raft::configuration{}).get();

        const service::strong_consistency::truncate_command request{
                .truncated_at = 1000, .request_id = utils::UUID_gen::get_time_UUID()};
        // The state machine's copy of the record, which apply_truncate_command() updates.
        service::strong_consistency::truncate_record record;
        const auto apply_at = [&](raft::index_t idx, const service::strong_consistency::truncate_command& tc) {
            // No segment reference, as in commitlog replay.
            service::strong_consistency::apply_truncate_command(env.local_db(), fx.data_tablet, gid,
                    idx, tc, record, db::rp_handle()).get();
        };
        const auto persisted = [&] {
            return service::strong_consistency::raft_groups_storage::load_truncate_record(
                    env.local_qp(), gid, this_shard_id()).get();
        };

        // A request seen for the first time: the entry at 7 truncates and is recorded.
        env.execute_cql("insert into ks.d (pk, v) values (1, 1)").get();
        apply_at(raft::index_t(7), request);
        fx.require_rows({});
        BOOST_REQUIRE(record.last_truncate_request_id == request.request_id);
        BOOST_REQUIRE_EQUAL(record.truncate_index, raft::index_t(7));
        BOOST_REQUIRE_EQUAL(record.truncated_at, request.truncated_at);
        BOOST_REQUIRE(persisted().last_truncate_request_id == request.request_id);
        BOOST_REQUIRE_EQUAL(persisted().truncate_index, raft::index_t(7));
        BOOST_REQUIRE_EQUAL(persisted().truncated_at, request.truncated_at);

        // A write made after the truncate, then the retry of the request at 9: skipped,
        // and the record still names the entry at 7.
        env.execute_cql("insert into ks.d (pk, v) values (2, 2)").get();
        apply_at(raft::index_t(9), request);
        fx.require_rows({{2, 2}});
        BOOST_REQUIRE_EQUAL(record.truncate_index, raft::index_t(7));
        BOOST_REQUIRE_EQUAL(persisted().truncate_index, raft::index_t(7));

        // The entry at 7 applied a second time: it truncates again.
        apply_at(raft::index_t(7), request);
        fx.require_rows({});
        BOOST_REQUIRE_EQUAL(persisted().truncate_index, raft::index_t(7));

        // Another request is a new truncate, at any index.
        env.execute_cql("insert into ks.d (pk, v) values (3, 3)").get();
        const service::strong_consistency::truncate_command other_request{
                .truncated_at = 2000, .request_id = utils::UUID_gen::get_time_UUID()};
        apply_at(raft::index_t(9), other_request);
        fx.require_rows({});
        BOOST_REQUIRE(persisted().last_truncate_request_id == other_request.request_id);
        BOOST_REQUIRE_EQUAL(persisted().truncate_index, raft::index_t(9));
        BOOST_REQUIRE_EQUAL(persisted().truncated_at, other_request.truncated_at);
    }, sc_replay_config());
}

// Test: replay tells a truncate entry from the coordinator's retry of it, with and without
// the record of the truncate in the group's row.
//
// The log: 5 and 6 are writes, 7 is a truncate by request R, 8 is a write, 9 is the
// coordinator's retry of R, and a later header says 9 is committed. Whatever the row
// says, the tablet must end with the write of 8 and nothing else:
//   * the writes of 5 and 6 must not stay in a tablet that was truncated after them;
//   * 9 has to be skipped, or it deletes the write of 8.
//
// The first pass starts with no record in the row, so replay applies 5 and 6, and 7 has to
// truncate again. The second pass reads the same segments with the record "R, index 7" in
// the row, which is what a crash leaves once the record reached an sstable while the
// segments are still on disk. Replay then applies none of 5, 6 and 7. A rule that skips
// only the truncate keeps 5 and 6 in the second pass. A rule that truncates on every entry
// loses 8 in the first.
SEASTAR_TEST_CASE(test_replay_truncates_again_and_skips_the_retry) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        replayed_writes_fixture fx(env);
        const auto gid = make_group_id();
        service::strong_consistency::raft_groups_storage::store_descriptor(
                env.local_qp(), gid, this_shard_id(), raft::index_t(4), raft::term_t(1),
                raft::configuration{}).get();
        // The group serves the tablet of `d`, so that its truncate drops the rows the test
        // reads. The tablet is handed to add_batch() directly: find_hosted_group() would
        // need `d`'s tablet map replaced by one with raft info, and the fixture keeps
        // that map as CQL made it.
        const service::strong_consistency::raft_replay_consumer::hosted_group hosted{
                .tablet = fx.data_tablet, .last_token = fx.data_tablet_last_token};

        const auto term = raft::term_t(1);
        constexpr api::timestamp_type ts = 1000;
        const auto request_id = utils::UUID_gen::get_time_UUID();
        // Fresh entry objects per call, so two calls stand for two passes.
        const auto segments = [&] {
            return std::vector<replayed_batch>{
                {raft::index_t(4), {
                        fx.write(term, raft::index_t(5), 5, 5, ts),
                        fx.write(term, raft::index_t(6), 6, 6, ts)}},
                {raft::index_t(6), {
                        make_truncate_entry(term, raft::index_t(7), request_id, ts + 1)}},
                {raft::index_t(7), {
                        fx.write(term, raft::index_t(8), 8, 8, ts + 2),
                        make_truncate_entry(term, raft::index_t(9), request_id, ts + 1)}},
                {raft::index_t(9), {
                        make_dummy_entry(term, raft::index_t(10))}},
            };
        };
        const auto replay = [&] {
            auto buffer = make_replay_buffer(env);
            for (const auto& batch : segments()) {
                buffer.add_batch(raft_commitlog_batch{gid, batch.commit_idx, batch.entries}, hosted).get();
            }
            auto logs = finalize(buffer);
            auto data = take_log(logs, gid);
            return data;
        };
        const auto persisted = [&] {
            return service::strong_consistency::raft_groups_storage::load_descriptor(
                    env.local_qp(), gid, this_shard_id()).get();
        };

        // A row from before the crash, which the truncate at 7 has to drop.
        env.execute_cql("insert into ks.d (pk, v) values (100, 100)").get();

        const auto first = replay();
        fx.require_rows({{8, 8}});
        BOOST_REQUIRE_EQUAL(log_shape(first.entries), "1:10");
        BOOST_REQUIRE_EQUAL(persisted()->idx, raft::index_t(9));
        BOOST_REQUIRE(persisted()->truncate.last_truncate_request_id == request_id);
        BOOST_REQUIRE_EQUAL(persisted()->truncate.truncate_index, raft::index_t(7));

        // The second pass, with the record in the row.
        const auto second = replay();
        fx.require_rows({{8, 8}});
        BOOST_REQUIRE_EQUAL(log_shape(second.entries), "1:10");
        BOOST_REQUIRE_EQUAL(persisted()->idx, raft::index_t(9));
        BOOST_REQUIRE(persisted()->truncate.last_truncate_request_id == request_id);
        BOOST_REQUIRE_EQUAL(persisted()->truncate.truncate_index, raft::index_t(7));
    }, sc_replay_config());
}

namespace {

// Records a truncate at `idx` in the row of `gid`, as a group which applied it before the
// restart has it.
void record_truncate(cql_test_env& env, raft::group_id gid, utils::UUID request_id, raft::index_t idx) {
    const auto m = service::strong_consistency::raft_groups_storage::make_truncate_record_mutation(gid, this_shard_id(),
            service::strong_consistency::truncate_record{
                    .truncated_at = api::new_timestamp(), .last_truncate_request_id = request_id, .truncate_index = idx});
    env.local_db().apply_in_memory(m, m.schema()->table(), db::rp_handle(), db::no_timeout).get();
}

} // anonymous namespace

// Test: replay does not run a truncate which the group's row records, and does not apply the
// writes before it. The row with pk 200 stands for a write of a child of a resize. It goes to
// the same tablet as the writes of the group, but it is in another log, and its segment can be
// deleted while the one of the truncate is still on disk. If the truncate ran again, the write
// would be lost.
SEASTAR_TEST_CASE(test_replay_does_not_run_a_recorded_truncate_again) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const replayed_writes_fixture f(env);
        const auto gid = make_group_id();
        const auto request_id = utils::UUID_gen::get_time_UUID();
        service::strong_consistency::raft_groups_storage::store_descriptor(
                env.local_qp(), gid, this_shard_id(), raft::index_t(4), replay_term, raft::configuration{}).get();
        record_truncate(env, gid, request_id, raft::index_t(7));
        env.execute_cql("insert into ks.d (pk, v) values (200, 200)").get();

        // The group serves the tablet of `d`, so that its truncate would drop the row above.
        const service::strong_consistency::raft_replay_consumer::hosted_group hosted{
                .tablet = f.data_tablet, .last_token = f.data_tablet_last_token};
        auto buffer = make_replay_buffer(env);
        for (const auto& batch : std::vector<replayed_batch>{
                {raft::index_t(4), {
                        f.write(replay_term, raft::index_t(5), 5, 5, api::new_timestamp()),
                        f.write(replay_term, raft::index_t(6), 6, 6, api::new_timestamp())}},
                {raft::index_t(6), {make_truncate_entry(replay_term, raft::index_t(7), request_id, api::new_timestamp())}},
                {raft::index_t(7), {f.write(replay_term, raft::index_t(8), 8, 8, api::new_timestamp())}},
                {raft::index_t(8), dummies(1, 9, 9)}}) {
            buffer.add_batch(raft_commitlog_batch{gid, batch.commit_idx, batch.entries}, hosted).get();
        }
        auto logs = finalize(buffer);

        BOOST_REQUIRE_EQUAL(log_shape(take_log(logs, gid).entries), "1:9");
        f.require_rows({{8, 8}, {200, 200}});
    }, sc_replay_config());
}

// Test: replay refuses a log which ends before the truncate which the group's row records. The
// group applied the truncate, so the segment which held it was lost outside of the commitlog.
SEASTAR_TEST_CASE(test_replay_refuses_a_log_without_the_recorded_truncate) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        env.execute_cql("create table ks.g (pk int primary key)").get();
        const auto table = env.local_db().find_schema("ks", "g")->id();
        const auto gid = make_group_id();
        seed_hosted_group(env, table, gid, raft::index_t(4), replay_term);
        record_truncate(env, gid, utils::UUID_gen::get_time_UUID(), raft::index_t(7));

        auto buffer = make_replay_buffer(env);
        replay_batch(buffer, gid, raft::index_t(4), dummies(1, 5, 6));
        require_refused_over_a_hole([&] { finalize(buffer); }, "is missing indexes 7 to 7");
    }, sc_replay_config());
}

namespace {

// A COMMAND entry carrying a resize marker, as the coordinator of a resize appends it.
raft::log_entry_ptr make_marker_entry(raft::term_t term, raft::index_t idx,
        service::strong_consistency::resize_marker_kind kind) {
    raft::command cmd;
    ser::serialize(cmd, service::strong_consistency::raft_command{
            .change = service::strong_consistency::resize_marker{.kind = kind, .timestamp = api::new_timestamp()}});
    return make_lw_shared<raft::log_entry>(raft::log_entry{
            .term = term, .idx = idx, .data = std::move(cmd)});
}

// Records both markers in the row of `parent`, as a parent which applied them before the
// restart has them.
void record_markers(cql_test_env& env, raft::group_id parent) {
    using enum service::strong_consistency::resize_marker_kind;
    for (const auto kind : {start_resize, end_resize}) {
        const auto m = service::strong_consistency::make_resize_marker_mutation(parent, this_shard_id(),
                service::strong_consistency::resize_marker{.kind = kind, .timestamp = api::new_timestamp()});
        env.local_db().apply_in_memory(m, m.schema()->table(), db::rp_handle(), db::no_timeout).get();
    }
}

// The groups of a tablet split in progress: `parent` is the group of the tablet being
// split, and `left` and `right` are the children which replace it.
struct split_groups {
    raft::group_id parent = make_group_id();
    raft::group_id left = make_group_id();
    raft::group_id right = make_group_id();
};

// Gives this shard the groups of a split of the only tablet of `table`, each with the row
// bootstrap() writes before the group's first batch.
split_groups seed_split(cql_test_env& env, table_id table) {
    const split_groups groups;
    const auto replicas = locator::tablet_replica_set{
            {env.local_db().get_token_metadata().get_my_id(), this_shard_id()}};
    // We record no resize decision, because replay reads only the ids of the children, and
    // a split decision would let the tablet load balancer finalize the split under the test.
    locator::shared_token_metadata::mutate_on_all_shards(env.shared_token_metadata(),
            [table, replicas, groups] (locator::token_metadata& tm) -> future<> {
        locator::tablet_map tmap(1, true /* with_raft_info */);
        const auto tid = *tmap.tablet_ids().begin();
        tmap.set_tablet(tid, locator::tablet_info{replicas});
        tmap.set_tablet_raft_info(tid, locator::tablet_raft_info{groups.parent});
        tmap.set_raft_resize_info(tid, locator::tablet_raft_resize_info{.new_gids = {groups.left, groups.right}});
        locator::tablet_metadata tmeta = co_await tm.tablets().copy();
        tmeta.set_tablet_map(table, std::move(tmap));
        tm.set_tablets(std::move(tmeta));
    }).get();
    for (const auto gid : {groups.parent, groups.left, groups.right}) {
        service::strong_consistency::raft_groups_storage::store_descriptor(
                env.local_qp(), gid, this_shard_id(), raft::index_t(0), raft::term_t(0), raft::configuration{}).get();
    }
    return groups;
}

// The writes of a child at indexes `from` to `to`. The write at index i puts 100 + i at pk i.
std::vector<raft::log_entry_ptr> child_writes(const replayed_writes_fixture& f, int from, int to) {
    std::vector<raft::log_entry_ptr> entries;
    for (int i = from; i <= to; ++i) {
        entries.push_back(f.write(replay_term, raft::index_t(i), i, 100 + i, api::new_timestamp()));
    }
    return entries;
}

// The rows child_writes() puts in the data table for indexes `from` to `to`.
std::vector<std::pair<int32_t, int32_t>> child_rows(int from, int to) {
    std::vector<std::pair<int32_t, int32_t>> rows;
    for (int i = from; i <= to; ++i) {
        rows.emplace_back(i, 100 + i);
    }
    return rows;
}

// The batches of a child in which indexes 1 to 3 are committed and 4 is not.
std::vector<replayed_batch> child_batches(const replayed_writes_fixture& f) {
    return {
        replayed_batch{raft::index_t(0), child_writes(f, 1, 3)},
        replayed_batch{raft::index_t(3), child_writes(f, 4, 4)},
    };
}

void replay_batches(service::strong_consistency::raft_replay_consumer& buffer, raft::group_id gid,
        const std::vector<replayed_batch>& batches) {
    for (const auto& batch : batches) {
        replay_batch(buffer, gid, batch.commit_idx, batch.entries);
    }
}

raft::index_t row_index(cql_test_env& env, raft::group_id gid) {
    return service::strong_consistency::raft_groups_storage::load_descriptor(env.local_qp(), gid, this_shard_id()).get()->idx;
}

// The only raft batch of `gid` in the commitlog of `env`, as finalize() wrote it.
raft_commitlog_batch read_rewritten_batch(cql_test_env& env, raft::group_id gid) {
    auto& log = *env.local_db().commitlog();
    log.sync_all_segments().get();
    std::optional<raft_commitlog_batch> found;
    for (const auto& segment : log.get_active_segment_names()) {
        db::commitlog::read_log_file(segment, db::commitlog::descriptor::FILENAME_PREFIX,
                [&] (db::commitlog::buffer_and_replay_position buf_rp) -> future<> {
            commitlog_entry_reader reader(buf_rp.buffer, detail::commitlog_entry_serialization_format::variant);
            const auto* batch = std::get_if<raft_commitlog_batch>(&reader.entry().item);
            if (batch && batch->group_id == gid) {
                BOOST_REQUIRE(!found);
                found = *batch;
            }
            return make_ready_future<>();
        }).get();
    }
    BOOST_REQUIRE(found);
    return std::move(*found);
}

} // anonymous namespace

// The tests below cover the replay of the children of a resize (SCYLLADB-6977).

// Test: replay leaves the committed entries of a child of a resize unapplied while its
// parent has not applied end_resize on this replica. Here the parent appended end_resize,
// but no batch declares it committed.
SEASTAR_TEST_CASE(test_replay_holds_back_a_child_whose_parent_has_not_applied_end_resize) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        using enum service::strong_consistency::resize_marker_kind;
        const replayed_writes_fixture f(env);
        const auto groups = seed_split(env, f.group_table);

        auto buffer = make_replay_buffer(env);
        replay_batch(buffer, groups.parent, raft::index_t(0), {make_marker_entry(replay_term, raft::index_t(1), start_resize)});
        replay_batch(buffer, groups.parent, raft::index_t(1), {make_marker_entry(replay_term, raft::index_t(2), end_resize)});
        replay_batches(buffer, groups.left, child_batches(f));
        auto logs = finalize(buffer);

        // Every entry goes back to raft, the committed ones too.
        BOOST_REQUIRE_EQUAL(log_shape(take_log(logs, groups.left).entries), "1:1,1:2,1:3,1:4");
        BOOST_REQUIRE_EQUAL(row_index(env, groups.left), raft::index_t(0));
        f.require_rows({});
    }, sc_replay_config());
}

// Test: replay applies the committed entries of a child of a resize once its parent has
// applied end_resize in the same replay, even though the child's batches come first.
SEASTAR_TEST_CASE(test_replay_applies_a_child_once_its_parent_applies_end_resize) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        using enum service::strong_consistency::resize_marker_kind;
        const replayed_writes_fixture f(env);
        const auto groups = seed_split(env, f.group_table);

        auto buffer = make_replay_buffer(env);
        replay_batch(buffer, groups.parent, raft::index_t(0), {
                make_marker_entry(replay_term, raft::index_t(1), start_resize),
                make_marker_entry(replay_term, raft::index_t(2), end_resize)});
        replay_batches(buffer, groups.left, child_batches(f));
        replay_batch(buffer, groups.right, raft::index_t(0), {f.write(replay_term, raft::index_t(1), 11, 111, api::new_timestamp())});
        replay_batch(buffer, groups.right, raft::index_t(1), dummies(1, 2, 2));
        // The batch which declares end_resize committed, after the batches of the children.
        replay_batch(buffer, groups.parent, raft::index_t(2), dummies(1, 3, 3));
        auto logs = finalize(buffer);

        BOOST_REQUIRE_EQUAL(log_shape(take_log(logs, groups.left).entries), "1:4");
        BOOST_REQUIRE_EQUAL(row_index(env, groups.left), raft::index_t(3));
        BOOST_REQUIRE_EQUAL(log_shape(take_log(logs, groups.right).entries), "1:2");
        BOOST_REQUIRE_EQUAL(row_index(env, groups.right), raft::index_t(1));
        auto rows = child_rows(1, 3);
        rows.emplace_back(11, 111);
        f.require_rows(rows);
    }, sc_replay_config());
}

// Test: replay applies the committed entries of a child of a resize when its parent applies
// end_resize only in finalize(), because no header covers it but the parent's row does.
SEASTAR_TEST_CASE(test_replay_applies_a_child_once_its_parent_applies_end_resize_below_its_row) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        using enum service::strong_consistency::resize_marker_kind;
        const replayed_writes_fixture f(env);
        const auto groups = seed_split(env, f.group_table);
        service::strong_consistency::raft_groups_storage::store_descriptor(
                env.local_qp(), groups.parent, this_shard_id(), raft::index_t(2), replay_term, raft::configuration{}).get();

        auto buffer = make_replay_buffer(env);
        replay_batch(buffer, groups.parent, raft::index_t(0), {
                make_marker_entry(replay_term, raft::index_t(1), start_resize),
                make_marker_entry(replay_term, raft::index_t(2), end_resize)});
        replay_batches(buffer, groups.left, child_batches(f));
        auto logs = finalize(buffer);

        BOOST_REQUIRE_EQUAL(log_shape(take_log(logs, groups.left).entries), "1:4");
        BOOST_REQUIRE_EQUAL(row_index(env, groups.left), raft::index_t(3));
        f.require_rows(child_rows(1, 3));
    }, sc_replay_config());
}

// Test: replay applies the committed entries of a child of a resize whose parent applied
// end_resize before the restart, when no batch of the parent is left to replay.
SEASTAR_TEST_CASE(test_replay_applies_a_child_whose_parent_applied_end_resize_before_the_restart) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const replayed_writes_fixture f(env);
        const auto groups = seed_split(env, f.group_table);
        record_markers(env, groups.parent);

        auto buffer = make_replay_buffer(env);
        replay_batches(buffer, groups.left, child_batches(f));
        auto logs = finalize(buffer);

        BOOST_REQUIRE_EQUAL(log_shape(take_log(logs, groups.left).entries), "1:4");
        BOOST_REQUIRE_EQUAL(row_index(env, groups.left), raft::index_t(3));
        f.require_rows(child_rows(1, 3));
    }, sc_replay_config());
}

// Test: replay does not give raft back a truncate which the parent's row records, although no
// header covers it. Applied after the start, the truncate would drop everything the child wrote.
// Here the child released its first two writes before the restart, so they are in the table but
// not in the replayed batches, and the index of the child's row covers them.
SEASTAR_TEST_CASE(test_replay_keeps_the_writes_of_a_child_from_a_recorded_truncate_of_its_parent) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        using enum service::strong_consistency::resize_marker_kind;
        const replayed_writes_fixture f(env);
        const auto groups = seed_split(env, f.group_table);
        const auto request_id = utils::UUID_gen::get_time_UUID();
        record_truncate(env, groups.parent, request_id, raft::index_t(2));
        record_markers(env, groups.parent);
        service::strong_consistency::raft_groups_storage::store_descriptor(
                env.local_qp(), groups.left, this_shard_id(), raft::index_t(2), replay_term, raft::configuration{}).get();
        env.execute_cql("insert into ks.d (pk, v) values (1, 101)").get();
        env.execute_cql("insert into ks.d (pk, v) values (2, 102)").get();

        auto buffer = make_replay_buffer(env);
        // The parent serves the tablet of `d`, so that its truncate would drop the rows above.
        const service::strong_consistency::raft_replay_consumer::hosted_group parent_tablet{
                .tablet = f.data_tablet, .last_token = f.data_tablet_last_token};
        buffer.add_batch(raft_commitlog_batch{groups.parent, raft::index_t(0), {
                f.write(replay_term, raft::index_t(1), 50, 50, api::new_timestamp()),
                make_truncate_entry(replay_term, raft::index_t(2), request_id, api::new_timestamp()),
                make_marker_entry(replay_term, raft::index_t(3), start_resize),
                make_marker_entry(replay_term, raft::index_t(4), end_resize)}}, parent_tablet).get();
        replay_batch(buffer, groups.left, raft::index_t(2), child_writes(f, 3, 3));
        replay_batch(buffer, groups.left, raft::index_t(3), child_writes(f, 4, 4));
        auto logs = finalize(buffer);

        BOOST_REQUIRE_EQUAL(log_shape(take_log(logs, groups.parent).entries), "1:3,1:4");
        BOOST_REQUIRE_EQUAL(row_index(env, groups.parent), raft::index_t(2));
        BOOST_REQUIRE_EQUAL(log_shape(take_log(logs, groups.left).entries), "1:4");
        BOOST_REQUIRE_EQUAL(row_index(env, groups.left), raft::index_t(3));
        f.require_rows(child_rows(1, 3));
    }, sc_replay_config());
}

// Test: a first replay rewrites the tail of a held-back child of a resize with the index of
// the child's row in the header, and a second replay accepts that batch, although it declares
// a lower commit index than the batches it copies. The node crashed after the first replay,
// before it deleted the replayed segments, so the second replay reads both.
SEASTAR_TEST_CASE(test_second_replay_reads_the_tail_of_a_held_back_child) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const replayed_writes_fixture f(env);
        const auto groups = seed_split(env, f.group_table);

        auto first = make_replay_buffer(env);
        replay_batches(first, groups.left, child_batches(f));
        // We hold the log, and with it the reference which keeps the rewritten batch on disk.
        const auto first_logs = finalize(first);
        const auto rewritten = read_rewritten_batch(env, groups.left);
        BOOST_REQUIRE_EQUAL(rewritten.commit_idx, raft::index_t(0));
        BOOST_REQUIRE_EQUAL(log_shape(rewritten.entries), "1:1,1:2,1:3,1:4");

        auto second = make_replay_buffer(env);
        replay_batches(second, groups.left, child_batches(f));
        replay_batch(second, groups.left, rewritten.commit_idx, rewritten.entries);
        auto second_logs = finalize(second);

        BOOST_REQUIRE_EQUAL(log_shape(take_log(second_logs, groups.left).entries), "1:1,1:2,1:3,1:4");
        BOOST_REQUIRE_EQUAL(row_index(env, groups.left), raft::index_t(0));
        f.require_rows({});
    }, sc_replay_config());
}

// Test that state_machine::apply() doesn't let the commitlog reclaim
// the segment of an entry it failed to apply.
//
// apply() hands the memtable a clone of the reference the entry's record holds,
// and the record keeps the segment until the entry is applied. A clone destroyed
// before a memtable takes it must leave the segment in place: the committed entry
// has never been applied and has to be replayed after a restart.
//
// Reproducer of SCYLLADB-5053.
SEASTAR_TEST_CASE(test_apply_keeps_segments_of_unapplied_entries) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    fmt::print("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n");
    return make_ready_future<>();
#else
    auto db_cfg_ptr = make_shared<db::config>();
    db_cfg_ptr->experimental_features({db::experimental_features_t::feature::STRONGLY_CONSISTENT_TABLES});

    return do_with_cql_env([] (cql_test_env& env) -> future<> {
        co_await env.execute_cql("CREATE KEYSPACE test_ks WITH replication = {'class': 'NetworkTopologyStrategy', "
                "'replication_factor': 1} AND tablets = {'enabled': true} AND consistency = 'global'");
        co_await env.execute_cql("CREATE TABLE test_ks.tbl (pk int PRIMARY KEY, c int)");

        auto& db = env.local_db();
        const auto schema = db.find_schema("test_ks", "tbl");
        mutation m(schema, partition_key::from_singular(*schema, 1));
        m.set_cell(clustering_key::make_empty(), "c", data_value(10), api::new_timestamp());

        raft::command cmd;
        ser::serialize(cmd, service::strong_consistency::raft_command{
                .change = service::strong_consistency::write_mutation{.mutation = freeze(m)}});

        auto entry = make_lw_shared<raft::log_entry>(raft::log_entry{
            .term = raft::term_t(1),
            .idx = raft::index_t(1),
            .data = std::move(cmd)
        });
        raft::log_entry_ptr_list entries{entry};

        // do_with_cql_env's own commitlog already registered the "commitlog" metrics.
        commitlog::config cl_cfg;
        cl_cfg.metrics_category_name = "raft_test_commitlog";
        co_await cl_test(std::move(cl_cfg), [&] (commitlog& log) {
            return seastar::async([&] {
                const auto gid = make_group_id();
                service::strong_consistency::raft_groups_storage storage(
                        env.local_qp(), env.local_db(), gid, raft::server_id::create_random_id(),
                        this_shard_id(), log, schema->id(),
                        service::strong_consistency::recovered_raft_log{});
                auto stop_storage = defer([&] noexcept { storage.abort().get(); });

                storage.store_log_entries(std::vector<raft::log_entry_ptr>{entry}).get();
                const auto segments_before = log.get_active_segment_names();
                BOOST_REQUIRE(!segments_before.empty());

                service::strong_consistency::raft_resize_tracker resize_tracker;
                auto state_machine = service::strong_consistency::make_state_machine(
                        locator::global_tablet_id{schema->id(), locator::tablet_id(0)}, gid, db,
                        env.migration_manager().local(), env.get_system_keyspace().local(), storage, resize_tracker,
                        make_lw_shared<service::strong_consistency::state_machine_stats>());
                auto stop_sm = defer([&] noexcept { state_machine->abort().get(); });

                // Abort the apply after the pin is taken and before the entry reaches a memtable.
                {
                    scoped_error_injection injection{"strong_consistency_state_machine_abort_before_apply_in_memory"};
                    BOOST_CHECK_THROW(state_machine->apply(std::move(entries)).get(), std::runtime_error);
                }

                // Close the active segment, so it is deleted if nothing keeps it.
                log.force_new_active_segment().get();
                const auto segments_after = log.get_active_segment_names();
                for (const auto& segment : segments_before) {
                    BOOST_REQUIRE_MESSAGE(std::ranges::contains(segments_after, segment),
                            "segment " << segment << " of an unapplied entry was reclaimed");
                }
            });
        });
    }, std::move(db_cfg_ptr));
#endif
}

// Test that the commitlog reclaims a segment holding only applied raft entries.
// Otherwise, every segment written by the table is kept, and the commitlog runs
// out of space.
SEASTAR_TEST_CASE(test_segment_of_applied_entries_is_reclaimed_strong_consistency) {
    auto db_cfg_ptr = make_shared<db::config>();
    db_cfg_ptr->experimental_features({db::experimental_features_t::feature::STRONGLY_CONSISTENT_TABLES});
    // A group's newest record holds its segment until a commitlog flush round
    // names the segment. With a one-second data lifetime, the commitlog timer,
    // here every 100 ms, runs that round for every segment older than a second.
    db_cfg_ptr->commitlog_max_data_lifetime_in_seconds(1);
    db_cfg_ptr->commitlog_sync_period_in_ms(100);

    return do_with_cql_env([] (cql_test_env& env) -> future<> {
        co_await env.get_storage_service().local().set_tablet_balancing_enabled(false);
        co_await env.execute_cql(
                "CREATE KEYSPACE test_ks "
                "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                "AND tablets = {'initial': 1} "
                "AND consistency = 'global'");
        co_await env.execute_cql("CREATE TABLE test_ks.tbl (pk int PRIMARY KEY, c int)");

        const auto table = env.local_db().find_schema("test_ks", "tbl")->id();
        const auto& replicas = env
                .local_token_metadata_ptr()->tablets()
                .get_tablet_map(table)
                .get_tablet_info(locator::tablet_id(0))
                .replicas;
        BOOST_REQUIRE_EQUAL(replicas.size(), 1);

        // The commitlog is per-shard, so we have to look at the one of the tablet's replica.
        const auto shard = replicas.front().shard;
        const auto get_active_segment_names = [&] {
            return env.db().invoke_on(shard, [] (replica::database& db) {
                return db.commitlog()->get_active_segment_names();
            });
        };
        const auto flush = [&env, shard] {
            return env.db().invoke_on(shard, [] (replica::database& db) {
                return db.flush_all_tables();
            });
        };
        const auto insert = [&env] (int pk) {
            return env.execute_cql(seastar::format("INSERT INTO test_ks.tbl (pk, c) VALUES ({0}, {0})", pk),
                    std::make_unique<cql3::query_options>(db::consistency_level::QUORUM, std::vector<cql3::raw_value>())).discard_result();
        };

        co_await insert(0);

        // Start a fresh segment so that the entries written below are not kept alive
        // by the earlier entries of the group (e.g. its configuration), which share
        // the current one.
        co_await flush();

        co_await coroutine::parallel_for_each(std::views::iota(1, 10), insert);

        // A write returns once its raft entry is committed, which may be before
        // the entry is applied. An entry which isn't applied yet still holds its
        // segment, and if it is applied only after the flush below, its memtable
        // does. So wait until all the entries are applied: a linearizable
        // (QUORUM) read does a read barrier, which waits for that.
        co_await env.execute_cql("SELECT c FROM test_ks.tbl WHERE pk = 0",
                std::make_unique<cql3::query_options>(db::consistency_level::QUORUM, std::vector<cql3::raw_value>()));

        // The active segment, i.e. the one with the highest id, holds the entries. Older
        // segments may still be kept alive by the group's own earlier entries, which
        // don't concern us here.
        const auto segments_before = co_await get_active_segment_names();
        BOOST_REQUIRE(!segments_before.empty());
        const auto segment = *std::ranges::max_element(segments_before, std::less<>{}, [] (const sstring& name) {
            return commitlog::descriptor(name).id;
        });

        // Flushing closes the active segment and flushes every memtable. The next
        // flush round releases the groups' records of the segment, and the segment
        // goes once the descriptors the release writes are flushed.
        co_await flush();
        const auto deadline = lowres_clock::now() + std::chrono::seconds(60);
        while (std::ranges::contains(co_await get_active_segment_names(), segment)) {
            BOOST_REQUIRE_MESSAGE(lowres_clock::now() < deadline,
                    "segment " << segment << " of applied entries was not reclaimed");
            co_await sleep(std::chrono::milliseconds(100));
        }

        // Reclaiming the segment must not have lost the applied rows.
        for (int pk = 0; pk < 10; ++pk) {
            auto msg = co_await env.execute_cql(seastar::format("SELECT c FROM test_ks.tbl WHERE pk = {}", pk));
            assert_that(msg).is_rows().with_rows({{int32_type->decompose(pk)}});
        }
    }, std::move(db_cfg_ptr));
}

// Test that state_machine::apply() counts each applied entry in the database's
// total_writes. It applies them with apply_in_memory(), which doesn't count them.
// The test does raft's part by hand and calls apply() directly: over CQL, other
// writes of the node are counted too, so the count isn't exact.
SEASTAR_TEST_CASE(test_apply_counts_database_writes) {
    auto db_cfg_ptr = make_shared<db::config>();
    db_cfg_ptr->experimental_features({db::experimental_features_t::feature::STRONGLY_CONSISTENT_TABLES});

    return do_with_cql_env([] (cql_test_env& env) -> future<> {
        // A table with a single tablet on a single replica. The load balancer is off,
        // so the tablet stays on the shard found below.
        co_await env.get_storage_service().local().set_tablet_balancing_enabled(false);
        co_await env.execute_cql("CREATE KEYSPACE test_ks WITH replication = {'class': 'NetworkTopologyStrategy', "
                "'replication_factor': 1} AND tablets = {'initial': 1} AND consistency = 'global'");
        co_await env.execute_cql("CREATE TABLE test_ks.tbl (pk int PRIMARY KEY, c int)");

        // Find the shard of the tablet's replica.
        const auto table = env.local_db().find_schema("test_ks", "tbl")->id();
        const auto& replicas = env.local_token_metadata_ptr()->tablets()
                .get_tablet_map(table)
                .get_tablet_info(locator::tablet_id(0))
                .replicas;
        BOOST_REQUIRE_EQUAL(replicas.size(), 1);

        // Only the shard of the tablet's replica holds the tablet's data.
        co_await env.db().invoke_on(replicas.front().shard, [&env, table] (replica::database& db) {
            return seastar::async([&env, &db, table] {
                const auto schema = db.find_schema(table);
                // 3 raft log entries, each writing its own partition.
                raft::log_entry_ptr_list entries;
                for (int pk = 1; pk <= 3; ++pk) {
                    mutation m(schema, partition_key::from_singular(*schema, pk));
                    m.set_cell(clustering_key::make_empty(), "c", data_value(pk), api::new_timestamp());
                    raft::command cmd;
                    ser::serialize(cmd, service::strong_consistency::raft_command{
                            .change = service::strong_consistency::write_mutation{.mutation = freeze(m)}});
                    entries.push_back(make_lw_shared<raft::log_entry>(raft::log_entry{
                        .term = raft::term_t(1),
                        .idx = raft::index_t(pk),
                        .data = std::move(cmd)
                    }));
                }

                // apply() pins the commitlog segment of each entry in the storage, so store the entries first.
                const auto gid = make_group_id();
                service::strong_consistency::raft_groups_storage storage(
                        env.qp().local(), db, gid, raft::server_id::create_random_id(),
                        this_shard_id(), *db.commitlog(), table,
                        service::strong_consistency::recovered_raft_log{});
                auto stop_storage = defer([&] noexcept { storage.abort().get(); });
                storage.store_log_entries(entries).get();

                // The tablet's state machine, with no raft server around it.
                service::strong_consistency::raft_resize_tracker resize_tracker;
                auto state_machine = service::strong_consistency::make_state_machine(
                        locator::global_tablet_id{table, locator::tablet_id(0)}, gid, db,
                        env.migration_manager().local(), env.get_system_keyspace().local(), storage, resize_tracker,
                        make_lw_shared<service::strong_consistency::state_machine_stats>());
                auto stop_sm = defer([&] noexcept { state_machine->abort().get(); });

                const auto writes_before = db.get_stats().total_writes;
                state_machine->apply(entries).get();
                BOOST_REQUIRE_EQUAL(db.get_stats().total_writes - writes_before, 3);
            });
        });
    }, std::move(db_cfg_ptr));
}

BOOST_AUTO_TEST_SUITE_END()
