/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <algorithm>
#include <deque>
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
#include "db/commitlog/raft_commitlog_replay_buffer.hh"
#include "test/lib/tmpdir.hh"
#include "test/lib/cql_test_env.hh"
#include "test/lib/cql_assertions.hh"
#include "test/lib/exception_utils.hh"
#include "transport/messages/result_message.hh"
#include "replica/database.hh"
#include "db/config.hh"
#include "db/object_storage_endpoint_param.hh"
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
#include "service/strong_consistency/snapshot_transfer.hh"
#include "service/strong_consistency/state_machine.hh"
#include "service/topology_state_machine.hh"
#include "idl/strong_consistency/groups_manager.dist.hh"
#include "idl/strong_consistency/state_machine.dist.hh"
#include "idl/strong_consistency/state_machine.dist.impl.hh"
#include "service/migration_manager.hh"
#include "db/system_keyspace.hh"
#include "test/lib/error_injection.hh"
#include "locator/tablets.hh"
#include "locator/token_metadata.hh"
#include "service/storage_service.hh"
#include "cql3/query_processor.hh"
#include "cql3/untyped_result_set.hh"
#include "dht/token.hh"
#include "idl/raft_storage.dist.hh"
#include "idl/raft_storage.dist.impl.hh"
#include "mutation/mutation.hh"

// A seam into raft_commitlog_replay_buffer's parked records: finish_replay()
// needs a database, a query processor and tablet metadata.
class raft_replay_buffer_tester {
public:
    static void seed(db::raft_commitlog_replay_buffer& buffer, raft::group_id gid,
            service::strong_consistency::replayed_data_per_group data) {
        buffer._per_group_data[gid] = std::move(data);
    }
};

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
                return do_with(std::move(log), [f = std::move(f)](commitlog& log) {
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

// Test: one batch becomes one record, and truncate_log() clamps that record. The
// entries stay on disk, since the commitlog is append-only, so the truncation
// record is the only thing that tells replay they were superseded.
SEASTAR_TEST_CASE(test_raft_batch_record_and_truncation) {
    return cl_test([](commitlog& log) -> future<> {
        auto gid = make_group_id();
        auto tid = make_table_id();
        auto rg_tid = make_table_id();

        raft::log_entry_ptr_list all_entries;
        for (int i = 1; i <= 10; ++i) {
            all_entries.push_back(make_command_entry(raft::term_t(1), raft::index_t(i)));
        }

        std::deque<service::strong_consistency::segment_record> segment_queue;
        // The whole batch is one commitlog entry, so one record.
        auto handle = co_await service::strong_consistency::write_raft_batch(
                log, tid, gid, raft::index_t(0), all_entries);
        service::strong_consistency::account_batch(segment_queue, rg_tid, std::move(handle), all_entries);
        BOOST_REQUIRE_EQUAL(segment_queue.size(), 1);
        BOOST_REQUIRE_EQUAL(segment_queue.front().first_index, raft::index_t(1));
        BOOST_REQUIRE_EQUAL(segment_queue.front().max_index, raft::index_t(10));
        BOOST_REQUIRE_EQUAL(segment_queue.front().max_term(), raft::term_t(1));
        BOOST_REQUIRE(segment_queue.front().last_cmd().has_value());
        BOOST_REQUIRE_EQUAL(*segment_queue.front().last_cmd(), raft::index_t(10));
        // Two references to the batch's segment: the group's own at the batch's
        // position and a clone under system.raft_groups.
        BOOST_REQUIRE(bool(segment_queue.front().pin_table));
        BOOST_REQUIRE(bool(segment_queue.front().pin_raft_groups));
        BOOST_REQUIRE(segment_queue.front().pin_raft_groups.rp()
                == db::replay_position(segment_queue.front().pin_table.rp().id, 0));

        // A leader change discards 6..10: max is clamped, the reference stays for 1..5.
        segment_queue.back().trim_from(raft::index_t(6));
        BOOST_REQUIRE_EQUAL(segment_queue.front().max_index, raft::index_t(5));
        BOOST_REQUIRE_EQUAL(*segment_queue.front().last_cmd(), raft::index_t(5));
        BOOST_REQUIRE(bool(segment_queue.front().pin_table));
    });
}

// Test: a truncation trims `max`, the term runs, the configurations and the
// non-command indexes. Entries a leader change discarded leave no trace in the
// record.
SEASTAR_TEST_CASE(test_trim_from_drops_terms_configs_and_noncmd_indexes) {
    return cl_test([](commitlog& log) -> future<> {
        auto gid = make_group_id();
        auto tid = make_table_id();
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
        service::strong_consistency::account_batch(segment_queue, rg_tid,
                co_await service::strong_consistency::write_raft_batch(
                        log, tid, gid, raft::index_t(0), entries), entries);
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
        BOOST_REQUIRE_EQUAL(record.last_conf()->first, raft::index_t(2));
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
        BOOST_REQUIRE(!record.last_conf().has_value());
        BOOST_REQUIRE_EQUAL(*record.last_cmd(), raft::index_t(1));
    });
}

// Test: the release gate is the record's last *command*. Dummy and configuration
// entries never reach apply(), so gating on them would hold the record forever.
SEASTAR_TEST_CASE(test_raft_batch_record_release_gate) {
    return cl_test([](commitlog& log) -> future<> {
        auto gid = make_group_id();
        auto tid = make_table_id();
        auto rg_tid = make_table_id();

        raft::log_entry_ptr_list mixed = {
            make_command_entry(raft::term_t(1), raft::index_t(1)),
            make_command_entry(raft::term_t(1), raft::index_t(2)),
            make_config_entry(raft::term_t(1), raft::index_t(3)),
            make_dummy_entry(raft::term_t(1), raft::index_t(4)),
        };
        std::deque<service::strong_consistency::segment_record> segment_queue;
        service::strong_consistency::account_batch(segment_queue, rg_tid,
                co_await service::strong_consistency::write_raft_batch(
                        log, tid, gid, raft::index_t(0), mixed), mixed);
        BOOST_REQUIRE_EQUAL(segment_queue.size(), 1);
        auto& record = segment_queue.front();
        BOOST_REQUIRE_EQUAL(record.max_index, raft::index_t(4));
        // The gate is command 2, not the dummy at 4.
        BOOST_REQUIRE_EQUAL(*record.last_cmd(), raft::index_t(2));
        BOOST_REQUIRE_EQUAL(record.noncmd_indexes.size(), 2);
        // The configuration is remembered so releasing the record can persist it.
        BOOST_REQUIRE(record.last_conf().has_value());
        BOOST_REQUIRE_EQUAL(record.last_conf()->first, raft::index_t(3));

        // A record of non-commands only has no gate: nothing will ever apply.
        raft::log_entry_ptr_list only_noncmd = {
            make_dummy_entry(raft::term_t(2), raft::index_t(5)),
            make_config_entry(raft::term_t(2), raft::index_t(6)),
        };
        std::deque<service::strong_consistency::segment_record> queue2;
        service::strong_consistency::account_batch(queue2, rg_tid,
                co_await service::strong_consistency::write_raft_batch(
                        log, tid, gid, raft::index_t(4), only_noncmd), only_noncmd);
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

// Test: one record per segment, each with its own reference pair, since records
// are the unit of retention. A truncation pops the records it invalidates whole
// and clamps the one it lands inside.
SEASTAR_TEST_CASE(test_raft_batch_records_across_segments) {
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    return cl_test(std::move(cfg), [](commitlog& log) -> future<> {
        auto gid = make_group_id();
        auto tid = make_table_id();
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
            service::strong_consistency::account_batch(segment_queue, rg_tid,
                co_await service::strong_consistency::write_raft_batch(
                        log, tid, gid, raft::index_t(0), batch), batch);
        }

        for (size_t i = 0; i + 1 < segment_queue.size(); ++i) {
            BOOST_REQUIRE_LT(segment_queue[i].segment(), segment_queue[i + 1].segment());
            BOOST_REQUIRE_LT(segment_queue[i].max_index, segment_queue[i + 1].first_index);
            BOOST_REQUIRE(bool(segment_queue[i].pin_table));
            BOOST_REQUIRE(bool(segment_queue[i].pin_raft_groups));
        }

        // Truncate inside the middle record: records at or above the cut go away
        // whole, the one it lands in is clamped and keeps its references.
        const auto cut = segment_queue[1].first_index + raft::index_t{1};
        std::deque<service::strong_consistency::truncation_record> truncations;
        while (!segment_queue.empty() && segment_queue.back().first_index >= cut) {
            truncations.push_back(service::strong_consistency::truncation_record{
                    .segment = segment_queue.back().segment(), .from = segment_queue.back().first_index, .to = segment_queue.back().max_index});
            segment_queue.pop_back();
        }
        BOOST_REQUIRE(!segment_queue.empty());
        if (segment_queue.back().max_index >= cut) {
            truncations.push_back(service::strong_consistency::truncation_record{
                    .segment = segment_queue.back().segment(), .from = cut, .to = segment_queue.back().max_index});
            segment_queue.back().trim_from(cut);
        }
        BOOST_REQUIRE(!truncations.empty());
        BOOST_REQUIRE_LT(segment_queue.back().max_index, cut);
        BOOST_REQUIRE(bool(segment_queue.back().pin_table));
    });
}

// Test: the boot check accepts the smallest segment the commitlog allows.
// commitlog_segment_size_in_mb is clamped to 1 and max_record_size() is half a
// segment, so raft_max_command_size has 512KB of room on any configuration a node
// can be given.
SEASTAR_TEST_CASE(test_boot_check_accepts_the_smallest_segment) {
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    return cl_test(std::move(cfg), [](commitlog& log) -> future<> {
        BOOST_REQUIRE_NO_THROW(
                service::strong_consistency::check_commitlog_can_hold_a_raft_entry(log));
        co_return;
    });
}

// Test: the boot check refuses a command the commitlog cannot hold, and the message
// carries the four numbers an operator needs. raft_max_command_size leaves 512KB of
// room on every real configuration, so the command size is a parameter to reach the
// refusal at all.
SEASTAR_TEST_CASE(test_boot_check_refuses_a_command_the_commitlog_cannot_hold) {
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    return cl_test(std::move(cfg), [](commitlog& log) -> future<> {
        // A command as large as a whole commitlog entry, so the envelope pushes it past.
        const auto too_large = log.max_record_size();
        const auto needed = service::strong_consistency::max_single_entry_batch_size(too_large);
        BOOST_REQUIRE_EXCEPTION(
                service::strong_consistency::check_commitlog_can_hold_a_raft_entry(log, too_large),
                std::runtime_error,
                [&](const std::runtime_error& e) {
                    const sstring what(e.what());
                    return what.find("commitlog_segment_size_in_mb=1") != sstring::npos
                            && what.find(format("({} bytes)", too_large)) != sstring::npos
                            && what.find(format("needs {} bytes", needed)) != sstring::npos
                            && what.find(format("at most {}", log.max_record_size())) != sstring::npos
                            && what.find("Raise the segment size") != sstring::npos;
                });
        co_return;
    });
}

// Test: max_single_entry_batch_size() tightly bounds what write_raft_batch()
// measures for one entry. The check it feeds at startup is worthless once the
// number stops tracking the format.
SEASTAR_TEST_CASE(test_max_single_entry_batch_size_bounds_the_writer) {
    return cl_test([](commitlog& log) -> future<> {
        auto gid = make_group_id();

        for (const size_t payload : {size_t(0), size_t(4096), size_t(100 * 1024)}) {
            auto plain = make_command_entry_sized(raft::term_t(1), raft::index_t(1), payload);
            const auto command_size = std::get<raft::command>(plain->data).size();
            const auto bound = service::strong_consistency::max_single_entry_batch_size(command_size);

            const std::vector<raft::log_entry_ptr> plain_batch{plain};
            commitlog_raft_batch_writer plain_writer(gid, raft::index_t{0}, plain_batch);
            BOOST_REQUIRE_LE(plain_writer.size(), bound);

            // The bound is derived from the lease-stamped form, so here it must
            // be exact. A loose bound like SIZE_MAX would pass the check above.
            auto stamped = make_lw_shared<const raft::log_entry>(raft::log_entry{
                    .term = raft::term_t(1), .idx = raft::index_t(1),
                    .data = std::get<raft::command>(plain->data),
                    .lease_time = raft::time_bounds{
                            raft::lease_clock::time_point(std::chrono::nanoseconds(lease_earliest_ns)),
                            raft::lease_clock::time_point(std::chrono::nanoseconds(lease_latest_ns))}});
            const std::vector<raft::log_entry_ptr> stamped_batch{stamped};
            commitlog_raft_batch_writer stamped_writer(gid, raft::index_t{0}, stamped_batch);
            BOOST_REQUIRE_EQUAL(stamped_writer.size(), bound);
        }
        co_return;
    });
}

// Test: a tail larger than one commitlog entry is split into runs that each fit, so a
// recovered log that no single entry can hold is still rewritten. The tail is
// bounded by raft_max_log_size, not by max_record_size(), so batches that each
// fitted when they were written can add up to one that does not - and an
// oversized rewrite would abort this replay and every one after it.
SEASTAR_TEST_CASE(test_split_raft_batch_keeps_every_batch_writable) {
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    return cl_test(std::move(cfg), [](commitlog& log) -> future<> {
        auto gid = make_group_id();
        auto tid = make_table_id();

        // 16 x 64KB is over the half-segment cap, so one batch cannot hold it.
        raft::log_entry_ptr_list tail;
        for (int i = 1; i <= 16; ++i) {
            tail.push_back(make_command_entry_sized(raft::term_t(1), raft::index_t(i), 64 * 1024));
        }
        BOOST_REQUIRE_GT(tail.size() * 64 * 1024, log.max_record_size());

        const auto batch_ends = service::strong_consistency::split_raft_batch(
                log, gid, raft::index_t(0), tail);
        BOOST_REQUIRE_GT(batch_ends.size(), 1u);
        BOOST_REQUIRE_EQUAL(batch_ends.back(), tail.size());

        // Every batch is writable, covers its share in order, and none is empty.
        size_t batch_begin = 0;
        for (const auto batch_end : batch_ends) {
            BOOST_REQUIRE_LT(batch_begin, batch_end);
            const raft::log_entry_ptr_list batch(tail.begin() + batch_begin, tail.begin() + batch_end);
            auto handle = co_await service::strong_consistency::write_raft_batch(
                    log, tid, gid, raft::index_t(0), batch);
            BOOST_REQUIRE(bool(handle));
            batch_begin = batch_end;
        }
        BOOST_REQUIRE_EQUAL(batch_begin, tail.size());
    });
}

// Test: a batch too large for one commitlog entry raises an internal error.
// Fragmenting it would put one copy of an entry in two segments; the records and
// the truncation records need a copy to live in exactly one segment (see
// write_raft_batch()). allow_fragmented_entries is on, as in production: there
// commitlog::add() fragments an oversized batch instead of rejecting it, so the
// check under test is all that stops it.
SEASTAR_TEST_CASE(test_raft_batch_too_large_is_an_internal_error) {
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    cfg.allow_fragmented_entries = true;
    return cl_test(std::move(cfg), [](commitlog& log) -> future<> {
        auto gid = make_group_id();
        auto tid = make_table_id();

        // A single commitlog entry is capped at half a segment, so 16 x 64KB is over.
        raft::log_entry_ptr_list big;
        for (int i = 1; i <= 16; ++i) {
            big.push_back(make_command_entry_sized(raft::term_t(1), raft::index_t(i), 64 * 1024));
        }
        BOOST_REQUIRE_GT(big.size() * 64 * 1024, log.max_record_size());

        seastar::testing::scoped_no_abort_on_internal_error no_abort;
        try {
            co_await service::strong_consistency::write_raft_batch(
                    log, tid, gid, raft::index_t(0), big);
            BOOST_FAIL("expected an oversized batch to be rejected");
        } catch (const std::runtime_error& e) {
            // on_internal_error's exception, not the commitlog's invalid_argument.
            BOOST_REQUIRE(sstring(e.what()).find("does not fit in one commitlog entry")
                    != sstring::npos);
        }
    });
}

// Test: records no group claimed are detached at stop(), not released, for the
// reason raft_commitlog_replay_buffer::stop() gives. The segments must stay dirty
// here, unlike in test_raft_commitlog_release_all_frees_the_segments.
SEASTAR_TEST_CASE(test_replay_buffer_stop_detaches_unclaimed_records) {
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    return cl_test(std::move(cfg), [](commitlog& log) -> future<> {
        auto gid = make_group_id();
        auto tid = make_table_id();
        auto rg_tid = make_table_id();

        // Build the records as finish_replay() does: write the tail as a batch
        // and account it. Fill past one segment: only sealed ones are dirty.
        service::strong_consistency::replayed_data_per_group data;
        raft::index_t next{1};
        while (log.get_num_dirty_segments() == 0) {
            raft::log_entry_ptr_list batch;
            for (int i = 0; i < 4; ++i) {
                batch.push_back(make_command_entry_sized(raft::term_t(1), next, 64 * 1024));
                next = next + raft::index_t{1};
            }
            auto handle = co_await service::strong_consistency::write_raft_batch(
                    log, tid, gid, raft::index_t(0), batch);
            service::strong_consistency::account_batch(data.records, rg_tid, std::move(handle), batch);
        }
        const auto dirty = log.get_num_dirty_segments();
        BOOST_REQUIRE_GT(dirty, 0);
        BOOST_REQUIRE(!data.records.empty());

        {
            db::raft_commitlog_replay_buffer buffer;
            raft_replay_buffer_tester::seed(buffer, gid, std::move(data));
            co_await buffer.stop();
        }
        // Asserted after the buffer is gone: a stop() that only cleared the map
        // leaves the destructor to decrement, and the segment goes clean.
        BOOST_REQUIRE_EQUAL(log.get_num_dirty_segments(), dirty);
    });
}

// Test: the records are also detached when stop() never runs, which only an allocation
// failure in sharded::stop() causes (see the destructor's comment). A destructor that
// decremented the pins retires the segments holding a rewritten tail.
SEASTAR_TEST_CASE(test_replay_buffer_destructor_detaches_unclaimed_records) {
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    return cl_test(std::move(cfg), [](commitlog& log) -> future<> {
        auto gid = make_group_id();
        auto tid = make_table_id();
        auto rg_tid = make_table_id();

        service::strong_consistency::replayed_data_per_group data;
        raft::index_t next{1};
        while (log.get_num_dirty_segments() == 0) {
            raft::log_entry_ptr_list batch;
            for (int i = 0; i < 4; ++i) {
                batch.push_back(make_command_entry_sized(raft::term_t(1), next, 64 * 1024));
                next = next + raft::index_t{1};
            }
            auto handle = co_await service::strong_consistency::write_raft_batch(
                    log, tid, gid, raft::index_t(0), batch);
            service::strong_consistency::account_batch(data.records, rg_tid, std::move(handle), batch);
        }
        const auto dirty = log.get_num_dirty_segments();
        BOOST_REQUIRE_GT(dirty, 0);
        BOOST_REQUIRE(!data.records.empty());

        {
            db::raft_commitlog_replay_buffer buffer;
            raft_replay_buffer_tester::seed(buffer, gid, std::move(data));
            // Deliberately no stop().
        }
        BOOST_REQUIRE_EQUAL(log.get_num_dirty_segments(), dirty);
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

// Test: a truncation record whose segment the commitlog has dropped is purged,
// and a record whose segment it still has survives. The history is ordered by
// time, so a stale record can sit behind a live one; a purge that stops at the
// first live record keeps the stale record.
SEASTAR_TEST_CASE(test_purge_stale_truncations_drops_only_the_dropped_segments) {
    return cl_test([](commitlog& log) -> future<> {
        auto gid = make_group_id();
        auto tid = make_table_id();
        auto rg_tid = make_table_id();

        service::strong_consistency::raft_commitlog rc(gid, log, tid, rg_tid, {});

        // Everything below this segment is gone from the commitlog.
        const auto oldest = log.min_position().id;
        BOOST_REQUIRE_GT(oldest, 0);

        // Stale last, so stopping at the first live record would keep it.
        rc.seed_truncations({
            {.segment = oldest - 1, .from = raft::index_t(5), .to = raft::index_t(9)},
            {.segment = oldest, .from = raft::index_t(10), .to = raft::index_t(14)},
            {.segment = oldest + 3, .from = raft::index_t(20), .to = raft::index_t(24)},
            // oldest can be 1, so a lower id would wrap around and look live.
            {.segment = oldest - 1, .from = raft::index_t(1), .to = raft::index_t(4)},
        });
        BOOST_REQUIRE_EQUAL(rc.truncations().size(), 4);

        rc.purge_stale_truncations();

        // The two live records, in the order they were seeded.
        BOOST_REQUIRE_EQUAL(rc.truncations().size(), 2);
        BOOST_REQUIRE_EQUAL(rc.truncations()[0].segment, oldest);
        BOOST_REQUIRE_EQUAL(rc.truncations()[0].from, raft::index_t(10));
        BOOST_REQUIRE_EQUAL(rc.truncations()[1].segment, oldest + 3);
        BOOST_REQUIRE_EQUAL(rc.truncations()[1].from, raft::index_t(20));

        // The record at min_position itself stays: that segment is still there.
        rc.purge_stale_truncations();
        BOOST_REQUIRE_EQUAL(rc.truncations().size(), 2);
        co_return;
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

// Test: the copies a truncation superseded are dropped, and only those. A
// truncation removes a suffix of the raft log, so the discarded copies are the
// batch's tail; the cursor walks the record as the copies are read.
BOOST_AUTO_TEST_CASE(test_replay_drop_truncated_copies) {
    using db::raft_buffer_detail::drop_truncated_copies;
    using db::raft_buffer_detail::segment_cursors;
    using db::raft_buffer_detail::truncation_cursor;

    const auto batch = [] {
        std::vector<raft::log_entry_ptr> v;
        for (int i = 1; i <= 5; ++i) {
            v.push_back(make_command_entry(raft::term_t(1), raft::index_t(i)));
        }
        return v;
    };

    // "indexes 3..5 of this segment were truncated": 1 and 2 survive.
    {
        segment_cursors cursors{truncation_cursor{
                .from = raft::index_t(3), .to = raft::index_t(5), .next = raft::index_t(3)}};
        auto rest = drop_truncated_copies(cursors, batch());
        BOOST_REQUIRE_EQUAL(rest.size(), 2);
        BOOST_REQUIRE_EQUAL(rest[0]->idx, raft::index_t(1));
        BOOST_REQUIRE_EQUAL(rest[1]->idx, raft::index_t(2));
        BOOST_REQUIRE(cursors.front().exhausted());
    }

    // A record for a range this batch does not reach leaves it untouched.
    {
        segment_cursors cursors{truncation_cursor{
                .from = raft::index_t(9), .to = raft::index_t(12), .next = raft::index_t(9)}};
        auto rest = drop_truncated_copies(cursors, batch());
        BOOST_REQUIRE_EQUAL(rest.size(), 5);
        BOOST_REQUIRE(!cursors.front().exhausted());
    }

    // No records at all: nothing is stale.
    {
        segment_cursors cursors;
        BOOST_REQUIRE_EQUAL(drop_truncated_copies(cursors, batch()).size(), 5);
    }
}

// Test: several truncations of one segment are matched oldest-first, so a
// segment that was truncated twice drops the right copy each time.
BOOST_AUTO_TEST_CASE(test_replay_drop_truncated_copies_multiple_truncations) {
    using db::raft_buffer_detail::drop_truncated_copies;
    using db::raft_buffer_detail::segment_cursors;
    using db::raft_buffer_detail::truncation_cursor;

    // The group wrote 4, 5 into this segment, was truncated from 4, wrote 4, 5
    // again, and was truncated from 4 once more. Two records, same range.
    segment_cursors cursors{
        truncation_cursor{.from = raft::index_t(4), .to = raft::index_t(5), .next = raft::index_t(4)},
        truncation_cursor{.from = raft::index_t(4), .to = raft::index_t(5), .next = raft::index_t(4)},
    };

    const auto pair = [] {
        std::vector<raft::log_entry_ptr> v;
        v.push_back(make_command_entry(raft::term_t(1), raft::index_t(4)));
        v.push_back(make_command_entry(raft::term_t(1), raft::index_t(5)));
        return v;
    };

    BOOST_REQUIRE(drop_truncated_copies(cursors, pair()).empty());
    BOOST_REQUIRE(cursors.front().exhausted());
    BOOST_REQUIRE(drop_truncated_copies(cursors, pair()).empty());
    BOOST_REQUIRE(cursors.back().exhausted());
    // Third copy: no record left, so this one is the current copy and survives.
    auto rest = drop_truncated_copies(cursors, pair());
    BOOST_REQUIRE_EQUAL(rest.size(), 2);
    BOOST_REQUIRE_EQUAL(rest[0]->idx, raft::index_t(4));
}

// Test: truncations of one segment that reach back past each other. Several
// cursors can be live at one index, so a match on only the oldest keeps a
// truncated copy and replay applies an entry no leader ever committed.
BOOST_AUTO_TEST_CASE(test_replay_drop_truncated_copies_overlapping_truncations) {
    using db::raft_buffer_detail::drop_truncated_copies;
    using db::raft_buffer_detail::segment_cursors;
    using db::raft_buffer_detail::truncation_cursor;

    // One segment. A leader wrote 5..9; the next truncated from 7 (clamping the
    // record to 5..6 and recording 7..9) and wrote 7',8' into the same segment;
    // a third truncated from 5, popping the record whole and recording 5..8.
    segment_cursors cursors{
        truncation_cursor{.from = raft::index_t(7), .to = raft::index_t(9), .next = raft::index_t(7)},
        truncation_cursor{.from = raft::index_t(5), .to = raft::index_t(8), .next = raft::index_t(5)},
    };

    const auto batch = [](int from, int to, raft::term_t term) {
        std::vector<raft::log_entry_ptr> v;
        for (int i = from; i <= to; ++i) {
            v.push_back(make_command_entry(term, raft::index_t(i)));
        }
        return v;
    };

    // The first leader's batch is all stale: 5,6 to the second record, 7..9 to the first.
    BOOST_REQUIRE(drop_truncated_copies(cursors, batch(5, 9, raft::term_t(1))).empty());
    // The second leader's 7',8' are stale against what is left of the second record.
    BOOST_REQUIRE(drop_truncated_copies(cursors, batch(7, 8, raft::term_t(2))).empty());
    // Every cursor is used up, so the third leader's copies stand.
    auto current = drop_truncated_copies(cursors, batch(5, 8, raft::term_t(3)));
    BOOST_REQUIRE_EQUAL(current.size(), 4);
    BOOST_REQUIRE_EQUAL(current.front()->idx, raft::index_t(5));
    BOOST_REQUIRE_EQUAL(current.front()->term, raft::term_t(3));
}

// Test: a later write at index N supersedes what is buffered at or above N.
// The supersede rule makes a leader change that reuses indexes come out right:
// the copy written later is the current copy.
BOOST_AUTO_TEST_CASE(test_replay_superseded_by) {
    using db::raft_buffer_detail::superseded_by;

    std::deque<db::raft_buffer_detail::buffered_entry> buf;
    for (int i = 3; i <= 7; ++i) {
        buf.push_back(db::raft_buffer_detail::buffered_entry{
                .entry = make_command_entry(raft::term_t(1), raft::index_t(i)), .segment = 1});
    }

    // A different term at the overlap is a truncation: the buffered copies at and
    // above the overlap go.
    const auto same = [](int idx) { return make_command_entry(raft::term_t(1), raft::index_t(idx)); };
    const auto newer = [](int idx) { return make_command_entry(raft::term_t(2), raft::index_t(idx)); };
    const auto no_commit = raft::index_t(0);
    BOOST_REQUIRE_EQUAL(superseded_by(buf, newer(8), no_commit), 0);
    BOOST_REQUIRE_EQUAL(superseded_by(buf, newer(6), no_commit), 2);
    BOOST_REQUIRE_EQUAL(superseded_by(buf, newer(3), no_commit), 5);
    BOOST_REQUIRE_EQUAL(superseded_by({}, newer(1), no_commit), 0);

    // Below the buffer at or under the commit index: copies of committed entries,
    // which are never replaced.
    BOOST_REQUIRE_EQUAL(superseded_by(buf, newer(1), raft::index_t(2)), 0);
    BOOST_REQUIRE_EQUAL(superseded_by(buf, newer(2), raft::index_t(2)), 0);

    // Below the buffer and above the commit index: raft got there by truncating at
    // that index, so the whole buffer is superseded whatever the terms say.
    BOOST_REQUIRE_EQUAL(superseded_by(buf, newer(2), raft::index_t(1)), buf.size());
    BOOST_REQUIRE_EQUAL(superseded_by(buf, same(2), raft::index_t(1)), buf.size());

    // The same term at the overlap is another copy of entries already buffered,
    // so nothing is superseded. A crash between the runs of a split rewrite
    // leaves such a duplicate, and dropping the tail above the run loses
    // entries this replica already acknowledged. same(7) overlaps the last
    // buffered entry only, which is the narrowest overlap the term check sees.
    BOOST_REQUIRE_EQUAL(superseded_by(buf, same(3), no_commit), 0);
    BOOST_REQUIRE_EQUAL(superseded_by(buf, same(6), no_commit), 0);
    BOOST_REQUIRE_EQUAL(superseded_by(buf, same(7), no_commit), 0);
    // The same overlap in another term supersedes that one entry.
    BOOST_REQUIRE_EQUAL(superseded_by(buf, newer(7), no_commit), 1);

    // The other term can be the lower one: a term-4 leader sends its term-2 entry
    // over a term-3 copy (Raft paper, Figure 8).
    std::deque<db::raft_buffer_detail::buffered_entry> term3_buf;
    term3_buf.push_back(db::raft_buffer_detail::buffered_entry{
            .entry = make_command_entry(raft::term_t(3), raft::index_t(2)), .segment = 1});
    const auto term2_copy = make_command_entry(raft::term_t(2), raft::index_t(2));
    BOOST_REQUIRE_EQUAL(superseded_by(term3_buf, term2_copy, no_commit), 1);

    // A batch continuing the log overlaps nothing, whatever its term.
    BOOST_REQUIRE_EQUAL(superseded_by(buf, same(8), no_commit), 0);
}

namespace {

// The old segments hold three batches: 1..5 and 6..8 with nothing committed yet,
// then 9..10 whose header says 5 was. So the floor is 5 and the tail is 6..10.
// The floor must arrive only after the tail is buffered: in one batch,
// drain_committed() has nothing buffered to get wrong.
constexpr db::segment_id_type old_segment_id = 1;
constexpr db::segment_id_type rewrite_segment_id = 2;
const auto replay_floor = raft::index_t{5};
const auto replay_tail_end = raft::index_t{10};
const auto replay_term = raft::term_t{1};

// One raft batch as replay hands it over, with the commit index from its header.
struct replayed_batch {
    db::segment_id_type segment;
    raft::index_t commit_idx;
    std::vector<raft::log_entry_ptr> entries;
};

// Dummies: only which indexes come back matters, and a dummy is never applied as
// a mutation. Fresh objects per call, so two calls stand for two copies on disk.
std::vector<raft::log_entry_ptr> index_range(raft::index_t from, raft::index_t to) {
    std::vector<raft::log_entry_ptr> entries;
    for (auto i = from; i <= to; ++i) {
        entries.push_back(make_dummy_entry(replay_term, i));
    }
    return entries;
}

// term:index of every entry, as a string, so a mismatch prints both sides.
sstring log_shape(const raft::log_entries& entries) {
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

// Hands one raft batch to the buffer the way commitlog_replayer does for a group this
// shard hosts. The group must be in tablet metadata before the buffer is asked about
// any group: the buffer builds its map of hosted groups once.
void replay_batch(cql_test_env& env, db::raft_commitlog_replay_buffer& buffer, raft::group_id gid,
        db::segment_id_type segment, raft::index_t commit_idx, const std::vector<raft::log_entry_ptr>& entries) {
    const auto* hosted = buffer.find_hosted_group(env.local_db(), gid);
    BOOST_REQUIRE(hosted);
    buffer.add_batch(env.local_db(), env.local_qp(), env.get_system_keyspace().local(),
            gid, *hosted, segment, commit_idx, entries).get();
}

} // anonymous namespace

// Replay persists a floor of commit_idx, so every index at or below it has to have been
// read. A gap there refuses the boot. Above commit_idx no header read here claims the
// entries were committed, so replay lets that tail go. No segment is reported damaged
// here: a segment file that is gone is enough to refuse.
SEASTAR_TEST_CASE(test_replay_refuses_a_gap_below_the_commit_index) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const auto table = table_id(utils::UUID_gen::get_time_UUID());
        const auto my_id = env.local_db().get_token_metadata().get_my_id();

        const auto seed_at = [&](raft::group_id gid, raft::index_t floor,
                std::vector<service::strong_consistency::truncation_record> truncations) {
            service::strong_consistency::raft_groups_storage::store_descriptor(
                    env.local_qp(), gid, this_shard_id(), floor, raft::term_t(1),
                    raft::configuration{}, truncations).get();
            set_sc_tablet_metadata(env, table, gid,
                    locator::tablet_replica_set{{my_id, this_shard_id()}}).get();
        };
        const auto seed = [&](raft::group_id gid,
                std::vector<service::strong_consistency::truncation_record> truncations) {
            seed_at(gid, raft::index_t(0), std::move(truncations));
        };
        const auto run = [&](raft::group_id gid, raft::index_t first, raft::index_t last,
                raft::index_t commit_idx, db::segment_id_type segment,
                db::raft_commitlog_replay_buffer& buffer) {
            std::vector<raft::log_entry_ptr> batch;
            for (auto i = first; i <= last; i = i + raft::index_t{1}) {
                batch.push_back(make_dummy_entry(raft::term_t(1), i));
            }
            replay_batch(env, buffer, gid, segment, commit_idx, batch);
        };
        const auto run_in_term = [&](raft::group_id gid, raft::term_t term, raft::index_t first,
                raft::index_t last, raft::index_t commit_idx, db::segment_id_type segment,
                db::raft_commitlog_replay_buffer& buffer) {
            std::vector<raft::log_entry_ptr> batch;
            for (auto i = first; i <= last; i = i + raft::index_t{1}) {
                batch.push_back(make_dummy_entry(term, i));
            }
            replay_batch(env, buffer, gid, segment, commit_idx, batch);
        };
        const auto refuses_with = [](db::raft_commitlog_replay_buffer& buffer, cql_test_env& env,
                const sstring& detail) {
            BOOST_REQUIRE_EXCEPTION(
                    buffer.finish_replay(env.local_db(), env.local_qp()).get(),
                    std::runtime_error,
                    [&](const std::runtime_error& e) {
                        const sstring what(e.what());
                        return what.find("committed entries are missing") != sstring::npos
                                && what.find(detail) != sstring::npos;
                    });
        };

        // Index 10 is committed while the run stopped at 3, so 4..10 are gone.
        {
            const auto gid = make_group_id();
            seed(gid, {});
            db::raft_commitlog_replay_buffer buffer;
            run(gid, raft::index_t(1), raft::index_t(3), raft::index_t(0), 1, buffer);
            run(gid, raft::index_t(11), raft::index_t(12), raft::index_t(10), 3, buffer);
            refuses_with(buffer, env, "read only to 3");
            buffer.stop().get();
        }

        // A superseded copy does not cover its index. The persisted truncation record
        // drops segment 1's copies of 2 and 3, the segment holding the current copies
        // is gone, so the run stops at 1 although a copy of 2 and 3 was read.
        {
            const auto gid = make_group_id();
            seed(gid, {service::strong_consistency::truncation_record{
                    .segment = 1, .from = raft::index_t(2), .to = raft::index_t(3)}});
            db::raft_commitlog_replay_buffer buffer;
            run(gid, raft::index_t(1), raft::index_t(3), raft::index_t(0), 1, buffer);
            run(gid, raft::index_t(5), raft::index_t(5), raft::index_t(4), 3, buffer);
            refuses_with(buffer, env, "read only to 1");
            buffer.stop().get();
        }

        // A batch under the buffered front, at one past the commit index. The truncation
        // that let it exist discarded everything at or above its index, so the buffer
        // goes and the batch stands. Nothing under it is missing, so the node starts.
        {
            const auto gid = make_group_id();
            seed(gid, {});
            db::raft_commitlog_replay_buffer buffer;
            run(gid, raft::index_t(3), raft::index_t(4), raft::index_t(0), 1, buffer);
            run(gid, raft::index_t(1), raft::index_t(4), raft::index_t(0), 2, buffer);
            run(gid, raft::index_t(5), raft::index_t(5), raft::index_t(2), 3, buffer);
            BOOST_REQUIRE_NO_THROW(buffer.finish_replay(env.local_db(), env.local_qp()).get());
            buffer.stop().get();
        }

        // The same shape one segment further along: truncate_log() popped the record for
        // 6 and the segment holding it was reclaimed, so replay meets 7 in the old term
        // first and the new leader's 6 second, both from the segment that survived.
        // A refusal here keeps a node down over a log that is whole.
        {
            const auto gid = make_group_id();
            seed_at(gid, raft::index_t(5), {});
            db::raft_commitlog_replay_buffer buffer;
            run_in_term(gid, raft::term_t(1), raft::index_t(7), raft::index_t(7),
                    raft::index_t(5), 1, buffer);
            run_in_term(gid, raft::term_t(2), raft::index_t(6), raft::index_t(6),
                    raft::index_t(5), 1, buffer);
            BOOST_REQUIRE_NO_THROW(buffer.finish_replay(env.local_db(), env.local_qp()).get());
            buffer.stop().get();
        }

        // A batch under the buffered front but above one past the commit index. The
        // truncation at 2 left index 1 alone, so 1 is still part of the log and replay
        // never read it.
        {
            const auto gid = make_group_id();
            seed(gid, {});
            db::raft_commitlog_replay_buffer buffer;
            run(gid, raft::index_t(3), raft::index_t(4), raft::index_t(0), 1, buffer);
            BOOST_REQUIRE_EXCEPTION(
                    run(gid, raft::index_t(2), raft::index_t(4), raft::index_t(0), 2, buffer),
                    std::runtime_error,
                    [](const std::runtime_error& e) {
                        const sstring what(e.what());
                        return what.find("is missing indexes 1 to 1") != sstring::npos;
                    });
            buffer.stop().get();
        }

        // A supersede takes back the indexes it pops. Segment 1's 1 and 2 are counted,
        // segment 2 replaces 1 in another term and pops both, and the segment holding
        // the new 2 is gone. The run has to drop to 1, so that the batch committing 2
        // finds it missing.
        {
            const auto gid = make_group_id();
            seed(gid, {});
            db::raft_commitlog_replay_buffer buffer;
            const auto batch = [&](raft::term_t term, raft::index_t first, raft::index_t last,
                    raft::index_t commit_idx, db::segment_id_type segment) {
                std::vector<raft::log_entry_ptr> entries;
                for (auto i = first; i <= last; i = i + raft::index_t{1}) {
                    entries.push_back(make_dummy_entry(term, i));
                }
                replay_batch(env, buffer, gid, segment, commit_idx, entries);
            };
            batch(raft::term_t(1), raft::index_t(1), raft::index_t(2), raft::index_t(0), 1);
            batch(raft::term_t(2), raft::index_t(1), raft::index_t(1), raft::index_t(0), 2);
            batch(raft::term_t(2), raft::index_t(3), raft::index_t(3), raft::index_t(2), 4);
            refuses_with(buffer, env, "read only to 1");
            buffer.stop().get();
        }
    }, sc_replay_config());
}

// The damage override starts a node over an unreadable segment. A gap below the commit
// index is a separate refusal that the override must not reach: finish_replay() throws for
// the missing entries and never reads the flag.
SEASTAR_TEST_CASE(test_the_damage_override_does_not_start_a_node_over_a_gap) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const auto table = table_id(utils::UUID_gen::get_time_UUID());
        const auto my_id = env.local_db().get_token_metadata().get_my_id();
        const auto gid = make_group_id();
        service::strong_consistency::raft_groups_storage::store_descriptor(
                env.local_qp(), gid, this_shard_id(), raft::index_t(0), raft::term_t(1),
                raft::configuration{}, {}).get();
        set_sc_tablet_metadata(env, table, gid,
                locator::tablet_replica_set{{my_id, this_shard_id()}}).get();

        const auto run = [&](raft::index_t first, raft::index_t last, raft::index_t commit_idx,
                db::segment_id_type segment, db::raft_commitlog_replay_buffer& buffer) {
            std::vector<raft::log_entry_ptr> batch;
            for (auto i = first; i <= last; i = i + raft::index_t{1}) {
                batch.push_back(make_dummy_entry(raft::term_t(1), i));
            }
            replay_batch(env, buffer, gid, segment, commit_idx, batch);
        };

        // The gap of the first case in test_replay_refuses_a_gap_below_the_commit_index:
        // index 10 is committed while the run of read indexes stopped at 3.
        db::raft_commitlog_replay_buffer buffer;
        run(raft::index_t(1), raft::index_t(3), raft::index_t(0), 1, buffer);
        run(raft::index_t(11), raft::index_t(12), raft::index_t(10), 3, buffer);
        buffer.on_unreadable_segment(env.local_db(), 2);
        BOOST_REQUIRE_EXCEPTION(
                buffer.finish_replay(env.local_db(), env.local_qp()).get(),
                std::runtime_error,
                [](const std::runtime_error& e) {
                    const sstring what(e.what());
                    return what.find("committed entries are missing") != sstring::npos
                            && what.find("read only to 3") != sstring::npos;
                });
        buffer.stop().get();
    }, sc_replay_config_starting_on_damage());
}

// A refused boot has to leave system.raft_groups alone, so that the next replay of the
// same segments starts from the floor it started from this time. The checks that refuse
// therefore run before the first store_descriptor().
SEASTAR_TEST_CASE(test_a_refused_replay_leaves_the_row_untouched) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const auto table = table_id(utils::UUID_gen::get_time_UUID());
        const auto my_id = env.local_db().get_token_metadata().get_my_id();

        const auto seed = [&](raft::group_id gid, raft::index_t floor) {
            service::strong_consistency::raft_groups_storage::store_descriptor(
                    env.local_qp(), gid, this_shard_id(), floor, raft::term_t(1),
                    raft::configuration{}, {}).get();
            set_sc_tablet_metadata(env, table, gid,
                    locator::tablet_replica_set{{my_id, this_shard_id()}}).get();
        };
        const auto run = [&](raft::group_id gid, raft::index_t first, raft::index_t last,
                raft::index_t commit_idx, db::segment_id_type segment,
                db::raft_commitlog_replay_buffer& buffer) {
            std::vector<raft::log_entry_ptr> batch;
            for (auto i = first; i <= last; i = i + raft::index_t{1}) {
                batch.push_back(make_dummy_entry(raft::term_t(1), i));
            }
            replay_batch(env, buffer, gid, segment, commit_idx, batch);
        };
        const auto refuses_with = [&](db::raft_commitlog_replay_buffer& buffer,
                const sstring& missing, const sstring& detail) {
            BOOST_REQUIRE_EXCEPTION(
                    buffer.finish_replay(env.local_db(), env.local_qp()).get(),
                    std::runtime_error,
                    [&](const std::runtime_error& e) {
                        const sstring what(e.what());
                        return what.find(missing) != sstring::npos
                                && what.find(detail) != sstring::npos;
                    });
        };
        const auto still_seeded_at = [&](raft::group_id gid, raft::index_t floor) {
            const auto persisted = service::strong_consistency::raft_groups_storage::load_descriptor(
                    env.local_qp(), gid, this_shard_id()).get();
            BOOST_REQUIRE(persisted.exists);
            BOOST_REQUIRE_EQUAL(persisted.idx, floor);
        };

        // The tail starts above the floor. 6..8 are at or below the commit index, so the
        // buffer keeps none of them and the run reaches 8. The tail then starts at 10,
        // one over the 9 the floor of 8 asks for.
        {
            const auto gid = make_group_id();
            seed(gid, raft::index_t(5));
            db::raft_commitlog_replay_buffer buffer;
            run(gid, raft::index_t(6), raft::index_t(8), raft::index_t(8), 1, buffer);
            run(gid, raft::index_t(10), raft::index_t(11), raft::index_t(8), 2, buffer);
            refuses_with(buffer, "is missing indexes 9 to 9", "starts at 10 over a floor of 8");
            still_seeded_at(gid, raft::index_t(5));
            buffer.stop().get();
        }

        // A hole inside the tail. The tail starts where the floor asks, so the front
        // check passes and the pairwise check is the one that sees 7 missing.
        {
            const auto gid = make_group_id();
            seed(gid, raft::index_t(5));
            db::raft_commitlog_replay_buffer buffer;
            run(gid, raft::index_t(6), raft::index_t(6), raft::index_t(5), 1, buffer);
            run(gid, raft::index_t(8), raft::index_t(8), raft::index_t(5), 2, buffer);
            refuses_with(buffer, "is missing indexes 7 to 7", "jumps from 6 to 8");
            still_seeded_at(gid, raft::index_t(5));
            buffer.stop().get();
        }
    }, sc_replay_config());
}

namespace {

// One group with a floor of 5 and one batch at 6, so the log replay read is whole.
struct damaged_segment_fixture {
    cql_test_env& env;
    table_id table = table_id(utils::UUID_gen::get_time_UUID());
    raft::group_id gid = make_group_id();

    void seed(locator::tablet_replica_set replicas) {
        service::strong_consistency::raft_groups_storage::store_descriptor(
                env.local_qp(), gid, this_shard_id(), raft::index_t(5), raft::term_t(1),
                raft::configuration{}, {}).get();
        set_sc_tablet_metadata(env, table, gid, std::move(replicas)).get();
    }

    void read_one_batch(db::raft_commitlog_replay_buffer& buffer) {
        const auto batch = std::vector<raft::log_entry_ptr>{
            make_dummy_entry(raft::term_t(1), raft::index_t(6)),
        };
        replay_batch(env, buffer, gid, 2, raft::index_t(5), batch);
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
            db::raft_commitlog_replay_buffer buffer;
            BOOST_REQUIRE(!buffer.find_hosted_group(env.local_db(), fixture.gid));
            BOOST_REQUIRE_NO_THROW(buffer.on_unreadable_segment(env.local_db(), 3));
            drop_sc_tablet_metadata(env, fixture.table).get();
            buffer.stop().get();
        }

        // Nothing is missing between the floor and the tail, and the segment that could
        // not be read still refuses.
        {
            damaged_segment_fixture fixture{env};
            fixture.seed(locator::tablet_replica_set{{my_id, this_shard_id()}});
            db::raft_commitlog_replay_buffer buffer;
            fixture.read_one_batch(buffer);
            BOOST_REQUIRE_EXCEPTION(
                    buffer.on_unreadable_segment(env.local_db(), 3),
                    std::runtime_error,
                    [](const std::runtime_error& e) {
                        const sstring what(e.what());
                        return what.find("could not be read in full") != sstring::npos
                                && what.find("hosts 1 strongly consistent raft group") != sstring::npos;
                    });
            // The refusal leaves the row at the floor it was seeded with.
            const auto persisted = service::strong_consistency::raft_groups_storage::load_descriptor(
                    env.local_qp(), fixture.gid, this_shard_id()).get();
            BOOST_REQUIRE(persisted.exists);
            BOOST_REQUIRE_EQUAL(persisted.idx, raft::index_t(5));
            buffer.stop().get();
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
        db::raft_commitlog_replay_buffer buffer;
        fixture.read_one_batch(buffer);
        BOOST_REQUIRE_NO_THROW(buffer.on_unreadable_segment(env.local_db(), 3));
        buffer.finish_replay(env.local_db(), env.local_qp()).get();
        // The tail replay recovered is handed over, so the group starts with index 6.
        auto data = buffer.take_replayed_group_entries(fixture.gid);
        BOOST_REQUIRE_EQUAL(data.entries.size(), 1u);
        BOOST_REQUIRE_EQUAL(data.entries.front()->idx, raft::index_t(6));
        buffer.stop().get();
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

        // The group has persisted state here - the replica used to be a member and its
        // cleanup hasn't erased it yet - so only the ownership test can skip its
        // batches. Index 0, so nothing the batch carries counts as committed.
        service::strong_consistency::raft_groups_storage::store_descriptor(
                env.local_qp(), gid, this_shard_id(), raft::index_t(0), raft::term_t(0),
                raft::configuration{}, {}).get();

        const auto batch = std::vector<raft::log_entry_ptr>{
            make_dummy_entry(raft::term_t(1), raft::index_t(1)),
            make_dummy_entry(raft::term_t(1), raft::index_t(2)),
        };

        // The tablet's only replica is on another host.
        set_sc_tablet_metadata(env, table, gid,
                locator::tablet_replica_set{{locator::host_id{utils::UUID_gen::get_time_UUID()}, 0}}).get();

        db::raft_commitlog_replay_buffer buffer;
        BOOST_CHECK(!buffer.find_hosted_group(env.local_db(), gid));
        buffer.finish_replay(env.local_db(), env.local_qp()).get();
        drop_sc_tablet_metadata(env, table).get();

        auto data = buffer.take_replayed_group_entries(gid);
        BOOST_CHECK(data.entries.empty());
        BOOST_CHECK(data.records.empty());
        buffer.stop().get();

        // The same group, now with a replica on this shard, is hosted, and its tablet
        // is the one tablet of the table's map.
        set_sc_tablet_metadata(env, table, gid,
                locator::tablet_replica_set{{my_id, this_shard_id()}}).get();

        db::raft_commitlog_replay_buffer owned_buffer;
        const auto* hosted = owned_buffer.find_hosted_group(env.local_db(), gid);
        BOOST_REQUIRE(hosted);
        BOOST_CHECK(hosted->tablet == (locator::global_tablet_id{table, locator::tablet_id(0)}));
        owned_buffer.add_batch(env.local_db(), env.local_qp(), env.get_system_keyspace().local(),
                gid, *hosted, 1, raft::index_t(0), batch).get();
        owned_buffer.finish_replay(env.local_db(), env.local_qp()).get();

        // Nothing is committed - the floor is 0 - so both entries are kept for the
        // group's log, each held by a record of the rewrite.
        auto owned_data = owned_buffer.take_replayed_group_entries(gid);
        BOOST_CHECK_EQUAL(owned_data.entries.size(), 2u);
        BOOST_CHECK(!owned_data.records.empty());
        owned_buffer.stop().get();
    }, sc_replay_config());
}

// Test: a batch of a group this shard hosts but has no row for is an internal error.
// The row is written before the group's first batch, and the replayer skips the
// batches of an earlier stay of the tablet by its commitlog cleanup record, so no
// batch reaches add_batch() without a row.
SEASTAR_TEST_CASE(test_replay_of_a_hosted_group_without_a_row_is_an_internal_error) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const auto gid = make_group_id();
        const auto table = table_id(utils::UUID_gen::get_time_UUID());
        const auto my_id = env.local_db().get_token_metadata().get_my_id();

        set_sc_tablet_metadata(env, table, gid,
                locator::tablet_replica_set{{my_id, this_shard_id()}}).get();
        BOOST_REQUIRE(!service::strong_consistency::raft_groups_storage::load_descriptor(
                env.local_qp(), gid, this_shard_id()).get().exists);

        db::raft_commitlog_replay_buffer buffer;
        {
            seastar::testing::scoped_no_abort_on_internal_error no_abort;
            BOOST_REQUIRE_EXCEPTION(
                    replay_batch(env, buffer, gid, 1, raft::index_t(0), std::vector<raft::log_entry_ptr>{
                            make_dummy_entry(raft::term_t(1), raft::index_t(1)),
                            make_dummy_entry(raft::term_t(1), raft::index_t(2))}),
                    std::runtime_error,
                    [](const std::runtime_error& e) {
                        return sstring(e.what()).find("no row in system.raft_groups") != sstring::npos;
                    });
        }
        buffer.stop().get();
    }, sc_replay_config());
}

// Test: a second replay of the same old segments recovers the same uncommitted
// tail, and does not take the floor the first pass persisted as covering the tail.
//
// finish_replay() persists the floor before it rewrites the uncommitted tail, and
// main.cc deletes the old segments later still. In that window the floor is
// durable while the rewritten tail is pinned by nothing a group has claimed.
// Losing the rewrite is safe only because the old segments still hold the same
// entries.
//
// The invariant: the floor is the group's commit index, and add_batch() applies
// a copy only at or below the floor. Get either rule wrong and the second pass
// takes the tail for committed, hands the group a short log, and drops entries a
// leader counted toward a quorum. Rows cannot show the loss, so the assertions
// are on the recovered log and the floor.
SEASTAR_TEST_CASE(test_second_replay_recovers_the_rewritten_tail) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        // Everything runs on shard 0, which the fabricated replica and the row
        // finish_replay() writes both name, so the shard count does not matter.
        env.execute_cql("create table ks.cf (pk int primary key)").get();
        const auto table = env.local_db().find_schema("ks", "cf")->id();
        const auto gid = make_group_id();
        set_sc_tablet_metadata(env, table, gid, locator::tablet_replica_set{
                {env.local_db().get_token_metadata().get_my_id(), this_shard_id()}}).get();

        // One replay pass, returning what a starting group gets. A
        // fresh buffer each time, as a fresh startup has.
        const auto replay = [&] (const std::vector<replayed_batch>& batches) {
            db::raft_commitlog_replay_buffer buffer;
            for (const auto& batch : batches) {
                replay_batch(env, buffer, gid, batch.segment, batch.commit_idx, batch.entries);
            }
            buffer.finish_replay(env.local_db(), env.local_qp()).get();
            auto data = buffer.take_replayed_group_entries(gid);
            buffer.stop().get();
            return data;
        };
        const auto persisted = [&] {
            return service::strong_consistency::raft_groups_storage::load_descriptor(
                    env.local_qp(), gid, this_shard_id()).get();
        };

        const auto tail = index_range(replay_floor + raft::index_t{1}, replay_tail_end);
        const std::vector<replayed_batch> old_segments = {
            {old_segment_id, raft::index_t{0}, index_range(raft::index_t{1}, replay_floor)},
            {old_segment_id, raft::index_t{0}, index_range(replay_floor + raft::index_t{1},
                    raft::index_t{8})},
            {old_segment_id, replay_floor, index_range(raft::index_t{9}, replay_tail_end)},
        };
        const auto expected_tail = log_shape(raft::log_entries(tail.begin(), tail.end()));

        // The row bootstrap() writes before the group's first batch. Replay discards a
        // group this shard persists nothing about, so without it there is nothing to
        // recover here.
        service::strong_consistency::raft_groups_storage::store_descriptor(
                env.local_qp(), gid, this_shard_id(), raft::index_t(0), raft::term_t(0),
                raft::configuration{}, {}).get();

        // First pass: recovers the tail, rewrites it, and persists the floor.
        const auto first = replay(old_segments);
        BOOST_REQUIRE_EQUAL(log_shape(first.entries), expected_tail);
        // Without a rewrite there is nothing for a second pass to lose.
        BOOST_REQUIRE(!first.records.empty());
        BOOST_REQUIRE(persisted().exists);
        BOOST_REQUIRE_EQUAL(persisted().idx, replay_floor);
        BOOST_REQUIRE_EQUAL(persisted().term, replay_term);

        // Second pass with the floor durable and the rewrite gone.
        const auto second = replay(old_segments);
        BOOST_REQUIRE_EQUAL(log_shape(second.entries), expected_tail);
        BOOST_REQUIRE(!second.records.empty());
        BOOST_REQUIRE_EQUAL(persisted().idx, replay_floor);
        BOOST_REQUIRE_EQUAL(persisted().term, replay_term);

        // The same with the rewrite still on disk, which is what a crash in that window
        // leaves: the rewrite is force-synced into a segment main.cc never deletes. Both
        // the old segments and the rewrite carry 6..10, and the rewrite's copies arrive
        // last: superseded_by() reads the equal terms as a second copy and keeps the
        // buffer, then the duplicate check drops the rewrite's copies.
        auto old_segments_and_rewrite = old_segments;
        old_segments_and_rewrite.push_back({rewrite_segment_id, replay_floor,
                index_range(replay_floor + raft::index_t{1}, replay_tail_end)});
        const auto third = replay(old_segments_and_rewrite);
        BOOST_REQUIRE_EQUAL(log_shape(third.entries), expected_tail);
        BOOST_REQUIRE(!third.records.empty());
        BOOST_REQUIRE_EQUAL(persisted().idx, replay_floor);
        BOOST_REQUIRE_EQUAL(persisted().term, replay_term);
    }, sc_replay_config());
}

// Test: a second replay drops the copies the first one superseded, instead of
// applying them as committed.
//
// The failure here is data reaching the tables that no leader committed, which
// leaves the recovered log and the floor exactly as they should be. So this test
// carries commands with real mutations and reads the rows back; a dummy leaves
// nothing behind whether it is dropped or applied.
//
// The setup is one leader change with reused indexes:
//   * the term-1 leader appended 1..8 into its segment and committed none of it;
//   * the term-2 leader reused 6..10 in a segment of its own, then wrote 11 with
//     a header saying 10 was committed.
// So the recovered floor is 10, the current copies of 6..8 are the term-2 ones,
// and the term-1 copies of 6..8 are entries no leader ever committed.
//
// The first pass needs no record: the term-1 copies are still buffered when the
// term-2 batch arrives, so they are popped as superseded before the floor reaches
// them, and it mints the truncation record from what it popped. The second pass
// starts with the floor at 10, so those copies arrive at or below it and the
// persisted record is the only thing that says they are stale.
//
// The timestamps are inverted on purpose. Applying a mutation reconciles per cell
// (compare_atomic_cell_for_merge), so a resurrected copy must be the one that
// wins: measured, with the timestamps equal the term-2 value 206 wins the
// tie-break and this test passes even with the drop deleted.
//
// The ordering is realistic: a new leader seeds last_timestamp from
// table::get_max_timestamp_for_tablet(), which covers applied data only, so an
// entry that was appended and never applied bounds nothing it does.
//
// Checked by deleting, in db/commitlog/raft_commitlog_replay_buffer.cc, the
// drop_truncated_copies() call in add_batch() or the cursor seeding in
// resolve_group(): the second pass then returns v=106..108 at pk 6..8. Deleting
// the truncation_record loop in add_batch() fails the first pass's assertion.
SEASTAR_TEST_CASE(test_second_replay_drops_the_copies_the_first_one_superseded) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        // Two tables: `d` carries the mutations and is read back through the
        // ordinary path, `g` only makes the group id resolve and takes the
        // rewritten tablet map, leaving `d`'s metadata as CQL made it.
        env.execute_cql("create table ks.d (pk int primary key, v int)").get();
        env.execute_cql("create table ks.g (pk int primary key)").get();
        const auto schema = env.local_db().find_schema("ks", "d");
        const auto gid = make_group_id();
        set_sc_tablet_metadata(env, env.local_db().find_schema("ks", "g")->id(), gid,
                locator::tablet_replica_set{
                        {env.local_db().get_token_metadata().get_my_id(), this_shard_id()}}).get();

        // `d`'s tablet must have a replica on this shard: apply_committed() writes
        // to the memtable of the shard replay runs on. Only the first tablet table
        // created here is sure of a replica on this shard, so `d` is created first.
        // Asserted, so reordering the CREATEs fails here, not in table::apply().
        const auto token_metadata = env.local_db().get_shared_token_metadata().get();
        const auto& tablets = token_metadata->tablets().get_tablet_map(schema->id());
        BOOST_REQUIRE(tablets.has_replica(*tablets.tablet_ids().begin(),
                locator::tablet_replica{.host = token_metadata->get_my_id(), .shard = this_shard_id()}));

        constexpr db::segment_id_type seg_term1 = 1;
        constexpr db::segment_id_type seg_term2 = 2;
        const auto term1 = raft::term_t{1};
        const auto term2 = raft::term_t{2};
        const auto recovered_floor = raft::index_t{10};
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
                batch.push_back(make_mutation_entry(schema, term, raft::index_t(i), i, value_base + i, timestamp));
            }
            return batch;
        };

        // Fresh entry objects per call, so two calls stand for two passes.
        const auto old_segments = [&] {
            return std::vector<replayed_batch>{
                {seg_term1, raft::index_t{0}, entries(term1, 1, 8)},
                {seg_term2, raft::index_t{0}, entries(term2, 6, 10)},
                {seg_term2, recovered_floor, entries(term2, 11, 11)},
            };
        };

        const auto replay = [&] (const std::vector<replayed_batch>& batches) {
            db::raft_commitlog_replay_buffer buffer;
            for (const auto& batch : batches) {
                replay_batch(env, buffer, gid, batch.segment, batch.commit_idx, batch.entries);
            }
            buffer.finish_replay(env.local_db(), env.local_qp()).get();
            auto data = buffer.take_replayed_group_entries(gid);
            buffer.stop().get();
            return data;
        };
        const auto persisted = [&] {
            return service::strong_consistency::raft_groups_storage::load_descriptor(
                    env.local_qp(), gid, this_shard_id()).get();
        };

        // 1..5 stay the term-1 copies, 6..10 the term-2 ones. 11 is uncommitted:
        // with_rows_ignore_order() rejects extra rows, so its absence is checked too.
        std::vector<std::vector<bytes_opt>> committed_rows;
        for (int i = 1; i <= 10; ++i) {
            committed_rows.push_back({int32_type->decompose(i),
                    int32_type->decompose(i <= 5 ? term1_value_base + i : term2_value_base + i)});
        }
        const auto require_committed_rows = [&] {
            assert_that(env.execute_cql("select pk, v from ks.d").get())
                    .is_rows().with_rows_ignore_order(committed_rows);
        };
        // The uncommitted tail, as the group must get it back from either pass.
        const auto expected_tail = sstring("2:11");
        // What the first pass must mint: the term-1 copies of 6..8, in their segment.
        const std::vector<service::strong_consistency::truncation_record> expected_truncations{
                {.segment = seg_term1, .from = raft::index_t{6}, .to = raft::index_t{8}}};

        // The row bootstrap() writes before the group's first batch. Replay discards a
        // group this shard persists nothing about, so without it there is nothing to
        // recover here.
        service::strong_consistency::raft_groups_storage::store_descriptor(
                env.local_qp(), gid, this_shard_id(), raft::index_t(0), raft::term_t(0),
                raft::configuration{}, {}).get();

        // First pass. Correct either way; it is here for the record it leaves behind.
        const auto first = replay(old_segments());
        BOOST_REQUIRE_EQUAL(log_shape(first.entries), expected_tail);
        BOOST_REQUIRE_EQUAL(persisted().idx, recovered_floor);
        BOOST_REQUIRE_EQUAL(persisted().term, term2);
        BOOST_REQUIRE(persisted().truncations == expected_truncations);
        require_committed_rows();

        // Second pass, with that floor and record durable. Without the record the
        // term-1 copies of 6..8 apply as committed and their higher timestamp wins.
        const auto second = replay(old_segments());
        BOOST_REQUIRE_EQUAL(log_shape(second.entries), expected_tail);
        BOOST_REQUIRE_EQUAL(persisted().idx, recovered_floor);
        BOOST_REQUIRE_EQUAL(persisted().term, term2);
        // The row still holds the record, so a third pass would drop those copies
        // too. Weak: store_descriptor() returns early at an equal index.
        BOOST_REQUIRE(persisted().truncations == expected_truncations);
        require_committed_rows();
    }, sc_replay_config());
}

// Test: replay persists the configuration a committed entry carried (SCYLLADB-3842).
//
// The configuration reaches the row through note_committed(), so a replica that restarts
// after a membership change comes back on the membership raft committed, not the one the
// row was last written with. A configuration above the commit index is not committed, so
// it waits in the recovered tail.
SEASTAR_TEST_CASE(test_replay_persists_the_committed_configuration) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const auto table = table_id(utils::UUID_gen::get_time_UUID());
        const auto my_id = env.local_db().get_token_metadata().get_my_id();
        const auto gid = make_group_id();
        service::strong_consistency::raft_groups_storage::store_descriptor(
                env.local_qp(), gid, this_shard_id(), raft::index_t(0), raft::term_t(0),
                raft::configuration{}, {}).get();
        set_sc_tablet_metadata(env, table, gid,
                locator::tablet_replica_set{{my_id, this_shard_id()}}).get();

        const auto committed_config = make_config_entry(raft::term_t(1), raft::index_t(2));
        const auto uncommitted_config = make_config_entry(raft::term_t(1), raft::index_t(5));

        db::raft_commitlog_replay_buffer buffer;
        // 1..3 are committed, so the configuration at 2 is the one raft agreed on.
        replay_batch(env, buffer, gid, 1, raft::index_t(3),
                std::vector<raft::log_entry_ptr>{
                        make_dummy_entry(raft::term_t(1), raft::index_t(1)),
                        committed_config,
                        make_dummy_entry(raft::term_t(1), raft::index_t(3))});
        replay_batch(env, buffer, gid, 2, raft::index_t(3),
                std::vector<raft::log_entry_ptr>{
                        make_dummy_entry(raft::term_t(1), raft::index_t(4)),
                        uncommitted_config});
        buffer.finish_replay(env.local_db(), env.local_qp()).get();

        const auto persisted = service::strong_consistency::raft_groups_storage::load_descriptor(
                env.local_qp(), gid, this_shard_id()).get();
        BOOST_REQUIRE_EQUAL(persisted.idx, raft::index_t(3));
        BOOST_REQUIRE(persisted.config.current
                == std::get<raft::configuration>(committed_config->data).current);
        BOOST_REQUIRE(persisted.config.current
                != std::get<raft::configuration>(uncommitted_config->data).current);
        // The uncommitted configuration is in the tail the group restarts on.
        auto data = buffer.take_replayed_group_entries(gid);
        BOOST_REQUIRE_EQUAL(log_shape(data.entries), "1:4,1:5");
        buffer.stop().get();
    }, sc_replay_config());
}

// Test: a committed configuration below the floor leaves the floor's own configuration
// in place. The floor carries the configuration raft had agreed on when the descriptor
// was written, so an older copy still on disk must not replace it.
SEASTAR_TEST_CASE(test_replay_keeps_the_floors_configuration_over_an_older_copy) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const auto table = table_id(utils::UUID_gen::get_time_UUID());
        const auto my_id = env.local_db().get_token_metadata().get_my_id();
        const auto gid = make_group_id();
        const auto floor_config = raft::configuration{{raft::config_member{
                raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes}}};
        service::strong_consistency::raft_groups_storage::store_descriptor(
                env.local_qp(), gid, this_shard_id(), raft::index_t(10), raft::term_t(1),
                floor_config, {}).get();
        set_sc_tablet_metadata(env, table, gid,
                locator::tablet_replica_set{{my_id, this_shard_id()}}).get();

        const auto older_config = make_config_entry(raft::term_t(1), raft::index_t(5));
        const auto add = [&](db::segment_id_type segment, raft::index_t commit_idx,
                std::vector<raft::log_entry_ptr> entries, db::raft_commitlog_replay_buffer& buffer) {
            replay_batch(env, buffer, gid, segment, commit_idx, entries);
        };

        db::raft_commitlog_replay_buffer buffer;
        // A segment older than the floor still holds the configuration at 5.
        add(1, raft::index_t(0), {older_config}, buffer);
        // 11 and 12 are committed by the header of the batch after them, which raises the
        // floor to 12 so that the descriptor is written at all.
        add(2, raft::index_t(10), {make_dummy_entry(raft::term_t(1), raft::index_t(11)),
                make_dummy_entry(raft::term_t(1), raft::index_t(12))}, buffer);
        add(3, raft::index_t(12), {make_dummy_entry(raft::term_t(1), raft::index_t(13)),
                make_dummy_entry(raft::term_t(1), raft::index_t(14))}, buffer);
        buffer.finish_replay(env.local_db(), env.local_qp()).get();

        const auto persisted = service::strong_consistency::raft_groups_storage::load_descriptor(
                env.local_qp(), gid, this_shard_id()).get();
        BOOST_REQUIRE_EQUAL(persisted.idx, raft::index_t(12));
        BOOST_REQUIRE(persisted.config.current == floor_config.current);
        BOOST_REQUIRE(persisted.config.current
                != std::get<raft::configuration>(older_config->data).current);
        buffer.stop().get();
    }, sc_replay_config());
}

// Test: commit_term is the term of the entry at the floor, even when a copy of a lower
// committed index is read after it. raft reads snapshot_term as the term at snapshot_idx,
// for the election check and for log matching at the snapshot boundary, so a lower index's
// term paired with the floor's index makes both answer on the wrong term.
SEASTAR_TEST_CASE(test_replay_takes_the_commit_term_from_the_entry_at_the_floor) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        const auto table = table_id(utils::UUID_gen::get_time_UUID());
        const auto my_id = env.local_db().get_token_metadata().get_my_id();
        const auto gid = make_group_id();
        const auto floor_config = raft::configuration{{raft::config_member{
                raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes}}};
        service::strong_consistency::raft_groups_storage::store_descriptor(
                env.local_qp(), gid, this_shard_id(), raft::index_t(5), raft::term_t(1),
                floor_config, {}).get();
        set_sc_tablet_metadata(env, table, gid,
                locator::tablet_replica_set{{my_id, this_shard_id()}}).get();

        const auto add = [&](db::segment_id_type segment, raft::index_t commit_idx,
                std::vector<raft::log_entry_ptr> entries, db::raft_commitlog_replay_buffer& buffer) {
            replay_batch(env, buffer, gid, segment, commit_idx, entries);
        };

        db::raft_commitlog_replay_buffer buffer;
        // 6 to 10 in term 3 raise the floor from 5 to 10, so term 3 is the term at the floor.
        add(1, raft::index_t(10), {make_dummy_entry(raft::term_t(3), raft::index_t(6)),
                make_dummy_entry(raft::term_t(3), raft::index_t(7)),
                make_dummy_entry(raft::term_t(3), raft::index_t(8)),
                make_dummy_entry(raft::term_t(3), raft::index_t(9)),
                make_dummy_entry(raft::term_t(3), raft::index_t(10))}, buffer);
        // A later segment still holds the copy of 7 that term 2 wrote. The batch before it
        // was applied as read, never buffered, so the dedupe against the buffered tail
        // does not run. The copy reaches note_committed().
        add(2, raft::index_t(10), {make_dummy_entry(raft::term_t(2), raft::index_t(7))}, buffer);
        buffer.finish_replay(env.local_db(), env.local_qp()).get();

        const auto persisted = service::strong_consistency::raft_groups_storage::load_descriptor(
                env.local_qp(), gid, this_shard_id()).get();
        BOOST_REQUIRE_EQUAL(persisted.idx, raft::index_t(10));
        BOOST_REQUIRE_EQUAL(persisted.term, raft::term_t(3));
        buffer.stop().get();
    }, sc_replay_config());
}

namespace {

// A snapshot sender for state machine tests. prepare() answers with `replies` in order and
// repeats the last one; stream() runs `copy`, which writes into the local tablet directly.
class fake_transfer_source : public service::strong_consistency::snapshot_transfer_source {
public:
    std::deque<service::strong_consistency::snapshot_transfer_metadata> replies;
    std::function<future<>()> copy = [] { return make_ready_future<>(); };
    // When set, stream() waits until its abort source fires.
    bool block_stream = false;
    size_t streams = 0;
    size_t failures = 0;
    semaphore slots{1};
    // The free units of `slots` when the last stream() started.
    std::optional<ssize_t> free_slots_during_stream;
    // Called by prepare() before it replies.
    std::function<void()> on_prepare = [] {};

    void check_can_transfer() override {
    }
    future<service::strong_consistency::snapshot_transfer_metadata> prepare(raft::server_id, raft::index_t, abort_source&) override {
        BOOST_REQUIRE(!replies.empty());
        on_prepare();
        auto reply = replies.front();
        if (replies.size() > 1) {
            replies.pop_front();
        }
        co_return reply;
    }
    future<> stream(raft::server_id, abort_source& as) override {
        ++streams;
        free_slots_during_stream = slots.available_units();
        if (block_stream) {
            co_await sleep_abortable(std::chrono::hours(1), as);
        }
        co_await copy();
    }
    std::optional<semaphore_units<>> try_acquire_transfer_slot() override {
        return try_get_units(slots, 1);
    }
    void transfer_failed(std::exception_ptr) noexcept override {
        ++failures;
    }
};

} // anonymous namespace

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
                        service::strong_consistency::replayed_data_per_group{});
                auto stop_storage = defer([&] noexcept { storage.abort().get(); });

                storage.store_log_entries(std::vector<raft::log_entry_ptr>{entry}).get();
                const auto segments_before = log.get_active_segment_names();
                BOOST_REQUIRE(!segments_before.empty());

                service::strong_consistency::raft_resize_tracker resize_tracker;
                fake_transfer_source transfer_source;
                auto state_machine = service::strong_consistency::make_state_machine(
                        locator::global_tablet_id{schema->id(), locator::tablet_id(0)}, gid, db,
                        env.migration_manager().local(), env.get_system_keyspace().local(), storage, resize_tracker,
                        transfer_source, make_lw_shared<service::strong_consistency::state_machine_stats>());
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
                        service::strong_consistency::replayed_data_per_group{});
                auto stop_storage = defer([&] noexcept { storage.abort().get(); });
                storage.store_log_entries(entries).get();

                // The tablet's state machine, with no raft server around it.
                service::strong_consistency::raft_resize_tracker resize_tracker;
                fake_transfer_source transfer_source;
                auto state_machine = service::strong_consistency::make_state_machine(
                        locator::global_tablet_id{table, locator::tablet_id(0)}, gid, db,
                        env.migration_manager().local(), env.get_system_keyspace().local(), storage, resize_tracker,
                        transfer_source, make_lw_shared<service::strong_consistency::state_machine_stats>());
                auto stop_sm = defer([&] noexcept { state_machine->abort().get(); });

                const auto writes_before = db.get_stats().total_writes;
                state_machine->apply(entries).get();
                BOOST_REQUIRE_EQUAL(db.get_stats().total_writes - writes_before, 3);
            });
        });
    }, std::move(db_cfg_ptr));
}

namespace {

// Hands every raft batch of `gid` in `log`'s segments to `buffer`, oldest segment first and
// tagged with the segment it was read from, as commitlog_replayer does. The truncation records
// a storage persists name real segments, so the batches have to come from disk.
void replay_from_segments(cql_test_env& env, db::raft_commitlog_replay_buffer& buffer,
        raft::group_id gid, commitlog& log) {
    log.sync_all_segments().get();
    auto segments = log.get_active_segment_names();
    std::ranges::sort(segments, std::less<>{}, [] (const sstring& name) {
        return commitlog::descriptor(name).id;
    });
    for (const auto& segment : segments) {
        commitlog::read_log_file(segment, commitlog::descriptor::FILENAME_PREFIX,
                [&] (commitlog::buffer_and_replay_position buf_rp) -> future<> {
            commitlog_entry_reader reader(buf_rp.buffer, detail::commitlog_entry_serialization_format::variant);
            const auto* batch = std::get_if<raft_commitlog_batch>(&reader.entry().item);
            if (!batch || batch->group_id != gid) {
                co_return;
            }
            const auto* hosted = buffer.find_hosted_group(env.local_db(), gid);
            BOOST_REQUIRE(hosted);
            co_await buffer.add_batch(env.local_db(), env.local_qp(), env.get_system_keyspace().local(),
                    gid, *hosted, buf_rp.position.id, batch->commit_idx, batch->entries);
        }).get();
    }
}

// One replay pass over `log`, as a restart runs it, returning what the starting group gets.
service::strong_consistency::replayed_data_per_group replay_group(cql_test_env& env, raft::group_id gid, commitlog& log) {
    db::raft_commitlog_replay_buffer buffer;
    auto stop_buffer = defer([&] noexcept { buffer.stop().get(); });
    replay_from_segments(env, buffer, gid, log);
    buffer.finish_replay(env.local_db(), env.local_qp()).get();
    return buffer.take_replayed_group_entries(gid);
}

raft::configuration make_single_member_config() {
    return raft::configuration{{raft::config_member{
            raft::server_address{raft::server_id::create_random_id(), {}}, raft::is_voter::yes}}};
}

std::vector<raft::log_entry_ptr> dummy_range(raft::term_t term, int from, int last) {
    std::vector<raft::log_entry_ptr> entries;
    for (int i = from; i <= last; ++i) {
        entries.push_back(make_dummy_entry(term, raft::index_t(i)));
    }
    return entries;
}

// Writes of row pk = v = i for every index i from `from` to `last`.
std::vector<raft::log_entry_ptr> mutation_range(const schema_ptr& schema, raft::term_t term, int from, int last) {
    constexpr api::timestamp_type timestamp = 1000;
    std::vector<raft::log_entry_ptr> entries;
    for (int i = from; i <= last; ++i) {
        entries.push_back(make_mutation_entry(schema, term, raft::index_t(i), i, i, timestamp));
    }
    return entries;
}

using service::strong_consistency::truncate_record;

// The sender's record of a truncate committed at `idx`, as the state machine announces it:
// written_at is the receiver's own record's, left at the default because these tests store none.
truncate_record sender_truncate(raft::index_t idx) {
    return truncate_record{.truncated_at = 1500, .last_truncate_request_id = utils::make_random_uuid(), .truncate_index = idx};
}

// A storage over the node's own commitlog: a release hands a segment reference to the
// system.raft_groups memtable, which must come from the commitlog that memtable flushes to.
struct received_snapshot_fixture {
    cql_test_env& env;
    raft::group_id gid = make_group_id();
    service::strong_consistency::raft_groups_storage storage;

    received_snapshot_fixture(cql_test_env& env, table_id target_table, table_id group_table)
        : env(env)
        , storage(env.local_qp(), env.local_db(), gid, raft::server_id::create_random_id(),
                this_shard_id(), *env.local_db().commitlog(), target_table,
                service::strong_consistency::replayed_data_per_group{}) {
        set_sc_tablet_metadata(env, group_table, gid, locator::tablet_replica_set{
                {env.local_db().get_token_metadata().get_my_id(), this_shard_id()}}).get();
        storage.bootstrap(raft::configuration{}, false).get();
    }

    ~received_snapshot_fixture() {
        storage.abort().get();
    }

    void store(std::vector<raft::log_entry_ptr> entries) {
        storage.store_log_entries(entries).get();
    }

    // What raft's io_fiber does with a snapshot the leader sent.
    void receive_snapshot(raft::index_t idx, raft::term_t term, const raft::configuration& config) {
        const auto id = raft::snapshot_id(utils::make_random_uuid());
        storage.note_transferred_snapshot(id, std::nullopt);
        storage.store_snapshot_descriptor(raft::snapshot_descriptor{
                .idx = idx, .term = term, .config = config, .id = id}, 0).get();
    }

    // What the applier fiber does next, through state_machine::load_snapshot(). These
    // snapshots carry no truncate record.
    void load_snapshot() {
        BOOST_REQUIRE(!storage.on_snapshot_loaded());
    }

    service::strong_consistency::raft_groups_storage::persisted_descriptor persisted() {
        return service::strong_consistency::raft_groups_storage::load_descriptor(
                env.local_qp(), gid, this_shard_id()).get();
    }

    service::strong_consistency::replayed_data_per_group replay() {
        return replay_group(env, gid, *env.local_db().commitlog());
    }
};

} // anonymous namespace

// Test: a node boots after it stored a snapshot received from the leader and wrote the
// entries above it (SCYLLADB-2565).
//
// The follower holds 1..3, the leader's snapshot is at 10, and the leader then sends
// 11.. and commits 12. Nothing was ever written for 4..10, so replay's contiguity run
// must start at the snapshot. Without the received descriptor the row's floor stays at
// 0 and replay refuses the boot with "committed entries are missing".
SEASTAR_TEST_CASE(test_replay_boots_after_a_snapshot_received_from_the_leader) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        env.execute_cql("create table ks.cf (pk int primary key)").get();
        const auto table = env.local_db().find_schema("ks", "cf")->id();
        received_snapshot_fixture fixture(env, table, table);
        const auto term1 = raft::term_t{1};
        const auto term2 = raft::term_t{2};
        const auto snapshot_idx = raft::index_t{10};
        const auto snapshot_config = make_single_member_config();

        fixture.store(dummy_range(term1, 1, 3));
        fixture.storage.store_commit_idx(raft::index_t{3}).get();
        fixture.receive_snapshot(snapshot_idx, term2, snapshot_config);
        fixture.load_snapshot();

        const auto stored = fixture.persisted();
        BOOST_REQUIRE_EQUAL(stored.idx, snapshot_idx);
        BOOST_REQUIRE_EQUAL(stored.term, term2);
        BOOST_REQUIRE(stored.config.current == snapshot_config.current);

        fixture.store(dummy_range(term2, 11, 12));
        fixture.storage.store_commit_idx(raft::index_t{12}).get();
        // The batch of 13 carries commit index 12 in its header, above everything replay can read below 11.
        fixture.store(dummy_range(term2, 13, 13));

        const auto replayed = fixture.replay();
        BOOST_REQUIRE_EQUAL(log_shape(replayed.entries), "2:13");
        BOOST_REQUIRE_EQUAL(fixture.persisted().idx, raft::index_t{12});
        BOOST_REQUIRE_EQUAL(fixture.persisted().term, term2);
    }, sc_replay_config());
}

// Test: an unapplied copy below a received snapshot is not applied by replay.
//
// The follower appended 3..5 in term 1, and they never committed: the term-2 leader's
// snapshot at 6 replaced them. Raft drops them from its log without truncate_log(), and
// with the floor at 6 replay would apply them as committed. The truncation record that
// store_snapshot_descriptor() adds is what drops them.
SEASTAR_TEST_CASE(test_replay_drops_the_unapplied_copies_below_a_received_snapshot) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        // `d` first: only the first tablet table created here is sure of a replica on
        // this shard, and replay applies the mutations to this shard's memtable.
        env.execute_cql("create table ks.d (pk int primary key, v int)").get();
        env.execute_cql("create table ks.g (pk int primary key)").get();
        const auto schema = env.local_db().find_schema("ks", "d");
        received_snapshot_fixture fixture(env, schema->id(), env.local_db().find_schema("ks", "g")->id());
        const auto term1 = raft::term_t{1};
        const auto term2 = raft::term_t{2};

        fixture.store(mutation_range(schema, term1, 1, 2));
        fixture.storage.store_commit_idx(raft::index_t{2}).get();
        fixture.storage.note_applied(raft::index_t{2});
        fixture.store(mutation_range(schema, term1, 3, 5));
        fixture.receive_snapshot(raft::index_t{6}, term2, make_single_member_config());
        fixture.load_snapshot();
        fixture.store(mutation_range(schema, term2, 7, 8));
        fixture.storage.store_commit_idx(raft::index_t{8}).get();
        fixture.store(mutation_range(schema, term2, 9, 9));

        const auto replayed = fixture.replay();
        BOOST_REQUIRE_EQUAL(log_shape(replayed.entries), "2:9");
        // 1, 2 are committed copies, 7, 8 committed above the snapshot. 3..5 must not come
        // back; the snapshot's own data for 3..6 is not part of this test.
        assert_that(env.execute_cql("select pk, v from ks.d").get()).is_rows().with_rows_ignore_order({
                {int32_type->decompose(1), int32_type->decompose(1)},
                {int32_type->decompose(2), int32_type->decompose(2)},
                {int32_type->decompose(7), int32_type->decompose(7)},
                {int32_type->decompose(8), int32_type->decompose(8)}});
    }, sc_replay_config());
}

// Test: releasing a record from before a received snapshot does not move the row back.
//
// Record A (1..3) and the term-1 copies of record B (4..5) are below the snapshot at 8,
// and both carry a configuration. A's release must not write snapshot_idx 3 over 8, and
// B's release, after B also holds 9..10, must not persist B's configuration at 5 over the
// snapshot's.
SEASTAR_TEST_CASE(test_release_after_a_received_snapshot_keeps_its_descriptor) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        env.execute_cql("create table ks.cf (pk int primary key)").get();
        const auto table = env.local_db().find_schema("ks", "cf")->id();
        received_snapshot_fixture fixture(env, table, table);
        auto& log = *env.local_db().commitlog();
        const auto term1 = raft::term_t{1};
        const auto term2 = raft::term_t{2};
        const auto snapshot_idx = raft::index_t{8};
        const auto snapshot_config = make_single_member_config();

        fixture.store({make_dummy_entry(term1, raft::index_t{1}), make_config_entry(term1, raft::index_t{2}),
                make_dummy_entry(term1, raft::index_t{3})});
        // A record is final once a later one exists, so each segment switch lets the
        // older record go.
        log.force_new_active_segment().get();
        fixture.store({make_dummy_entry(term1, raft::index_t{4}), make_config_entry(term1, raft::index_t{5})});

        // The snapshot commits 8, which releases A. B's range now has a hole at 6..8, which
        // B's release counts as commands until the loaded snapshot marks them applied.
        fixture.receive_snapshot(snapshot_idx, term2, snapshot_config);
        fixture.load_snapshot();
        BOOST_REQUIRE_EQUAL(fixture.persisted().idx, snapshot_idx);
        BOOST_REQUIRE_EQUAL(fixture.persisted().term, term2);
        BOOST_REQUIRE(fixture.persisted().config.current == snapshot_config.current);

        fixture.store(dummy_range(term2, 9, 10));
        log.force_new_active_segment().get();
        fixture.store(dummy_range(term2, 11, 11));
        fixture.storage.store_commit_idx(raft::index_t{10}).get();

        BOOST_REQUIRE_EQUAL(fixture.persisted().idx, raft::index_t{10});
        BOOST_REQUIRE_EQUAL(fixture.persisted().term, term2);
        BOOST_REQUIRE(fixture.persisted().config.current == snapshot_config.current);
    }, sc_replay_config());
}

// Test: a local snapshot writes nothing to the group's system.raft_groups row, also at a
// dummy entry above the last applied command. Raft can take a local snapshot after any
// applied batch, and the io fiber stores its descriptor between log writes, so
// store_snapshot_descriptor() must do no IO for a local snapshot.
SEASTAR_TEST_CASE(test_local_snapshot_writes_no_descriptor) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        env.execute_cql("create table ks.cf (pk int primary key)").get();
        const auto table = env.local_db().find_schema("ks", "cf")->id();
        received_snapshot_fixture fixture(env, table, table);
        const auto term = raft::term_t{1};
        const auto row_write_time = [&] {
            const auto result = env.local_qp().execute_internal(
                    "select writetime(snapshot_idx) as written_at from system.raft_groups where shard = ? and group_id = ?",
                    {int16_t(this_shard_id()), fixture.gid.id}, cql3::query_processor::cache_internal::no).get();
            return result->one().get_as<int64_t>("written_at");
        };

        // Commands at 1, 2, applied; a new leader's dummy at 3, which apply() never sees.
        fixture.store({make_command_entry(term, raft::index_t{1}), make_command_entry(term, raft::index_t{2}),
                make_dummy_entry(term, raft::index_t{3})});
        fixture.storage.store_commit_idx(raft::index_t{3}).get();
        fixture.storage.note_applied(raft::index_t{2});
        const auto before = fixture.persisted();
        const auto write_time_before = row_write_time();

        const auto at_command = raft::snapshot_id(utils::make_random_uuid());
        fixture.storage.store_snapshot_descriptor(raft::snapshot_descriptor{
                .idx = raft::index_t{2}, .term = term, .config = make_single_member_config(), .id = at_command}, 0).get();
        const auto at_dummy = raft::snapshot_id(utils::make_random_uuid());
        fixture.storage.store_snapshot_descriptor(raft::snapshot_descriptor{
                .idx = raft::index_t{3}, .term = term, .config = make_single_member_config(), .id = at_dummy}, 0).get();

        const auto after = fixture.persisted();
        BOOST_REQUIRE_EQUAL(after.idx, before.idx);
        BOOST_REQUIRE(after.truncations == before.truncations);
        BOOST_REQUIRE_EQUAL(after.truncate.truncate_index, before.truncate.truncate_index);
        BOOST_REQUIRE_EQUAL(row_write_time(), write_time_before);
    }, sc_replay_config());
}

// Test: the sender's truncate record goes into the received descriptor's mutation only when
// it is at or below the snapshot, and only for the snapshot it was announced with. Above
// the snapshot, the row's truncate_index would pass the locally stored log and the next
// replay would refuse to boot.
SEASTAR_TEST_CASE(test_received_snapshot_stores_the_truncate_record) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        env.execute_cql("create table ks.cf (pk int primary key)").get();
        const auto table = env.local_db().find_schema("ks", "cf")->id();
        received_snapshot_fixture fixture(env, table, table);
        auto& storage = fixture.storage;
        const auto term = raft::term_t{2};
        const auto store_descriptor = [&] (raft::snapshot_id id, raft::index_t idx) {
            storage.store_snapshot_descriptor(raft::snapshot_descriptor{
                    .idx = idx, .term = term, .config = make_single_member_config(), .id = id}, 0).get();
        };
        fixture.store(dummy_range(raft::term_t{1}, 1, 3));

        // At or below the snapshot: stored with it, handed over once by the load.
        const auto stored_id = raft::snapshot_id(utils::make_random_uuid());
        const auto stored_record = sender_truncate(raft::index_t{4});
        storage.note_transferred_snapshot(stored_id, stored_record);
        store_descriptor(stored_id, raft::index_t{5});
        const auto on_disk = fixture.persisted().truncate;
        BOOST_REQUIRE_EQUAL(on_disk.truncate_index, stored_record.truncate_index);
        BOOST_REQUIRE_EQUAL(on_disk.truncated_at, stored_record.truncated_at);
        BOOST_REQUIRE_EQUAL(on_disk.last_truncate_request_id, stored_record.last_truncate_request_id);
        BOOST_REQUIRE(on_disk.written_at > stored_record.written_at);
        const auto loaded = storage.on_snapshot_loaded();
        BOOST_REQUIRE(loaded);
        BOOST_REQUIRE_EQUAL(loaded->truncate_index, stored_record.truncate_index);
        BOOST_REQUIRE_EQUAL(loaded->written_at, on_disk.written_at);
        BOOST_REQUIRE(!storage.on_snapshot_loaded());

        const auto require_truncate_unchanged = [&] {
            const auto now = fixture.persisted().truncate;
            BOOST_REQUIRE_EQUAL(now.truncate_index, on_disk.truncate_index);
            BOOST_REQUIRE_EQUAL(now.written_at, on_disk.written_at);
        };

        // Above the snapshot: the descriptor is stored without it.
        const auto above_id = raft::snapshot_id(utils::make_random_uuid());
        storage.note_transferred_snapshot(above_id, sender_truncate(raft::index_t{9}));
        store_descriptor(above_id, raft::index_t{7});
        BOOST_REQUIRE_EQUAL(fixture.persisted().idx, raft::index_t{7});
        require_truncate_unchanged();
        BOOST_REQUIRE(!storage.on_snapshot_loaded());

        // Announced, then dropped by raft: a later store under that id carries no record.
        const auto dropped_id = raft::snapshot_id(utils::make_random_uuid());
        storage.note_transferred_snapshot(dropped_id, sender_truncate(raft::index_t{8}));
        storage.forget_transferred_snapshot(dropped_id);
        store_descriptor(dropped_id, raft::index_t{10});
        BOOST_REQUIRE_EQUAL(fixture.persisted().idx, raft::index_t{10});
        require_truncate_unchanged();
        BOOST_REQUIRE(!storage.on_snapshot_loaded());
    }, sc_replay_config());
}

// Test: a truncate record stored with a received snapshot stays the newest until the applier
// loads a snapshot. A later received snapshot without a record keeps it, and one with a record
// stamps its cells above it.
//
// The first record is stamped an hour ahead of the clock, as after the clock stepped back. The
// state machine announces the newer record with its own older written_at, so only the stored
// record's written_at can put the newer record's cells above the first's.
SEASTAR_TEST_CASE(test_received_snapshot_stamps_its_truncate_record_above_an_unloaded_one) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        env.execute_cql("create table ks.cf (pk int primary key)").get();
        const auto table = env.local_db().find_schema("ks", "cf")->id();
        received_snapshot_fixture fixture(env, table, table);
        auto& storage = fixture.storage;
        const auto term = raft::term_t{2};
        const auto store_descriptor = [&] (raft::index_t idx, std::optional<truncate_record> truncate) {
            const auto id = raft::snapshot_id(utils::make_random_uuid());
            storage.note_transferred_snapshot(id, std::move(truncate));
            storage.store_snapshot_descriptor(raft::snapshot_descriptor{
                    .idx = idx, .term = term, .config = make_single_member_config(), .id = id}, 0).get();
        };
        fixture.store(dummy_range(raft::term_t{1}, 1, 3));

        auto stored_record = sender_truncate(raft::index_t{4});
        stored_record.written_at = api::new_timestamp() + std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::hours(1)).count();
        store_descriptor(raft::index_t{5}, stored_record);
        const auto stored_written_at = fixture.persisted().truncate.written_at;
        BOOST_REQUIRE(stored_written_at > stored_record.written_at);

        store_descriptor(raft::index_t{7}, std::nullopt);
        const auto newer_record = sender_truncate(raft::index_t{8});
        store_descriptor(raft::index_t{9}, newer_record);

        const auto on_disk = fixture.persisted().truncate;
        BOOST_REQUIRE_EQUAL(on_disk.truncate_index, newer_record.truncate_index);
        BOOST_REQUIRE_EQUAL(on_disk.last_truncate_request_id, newer_record.last_truncate_request_id);
        BOOST_REQUIRE(on_disk.written_at > stored_written_at);
        const auto loaded = storage.on_snapshot_loaded();
        BOOST_REQUIRE(loaded);
        BOOST_REQUIRE_EQUAL(loaded->truncate_index, newer_record.truncate_index);
        BOOST_REQUIRE_EQUAL(loaded->written_at, on_disk.written_at);
    }, sc_replay_config());
}

// Test: a received snapshot's descriptor prunes the truncation records of segments the
// commitlog has removed. A release that the snapshot covers writes nothing, so without the
// pruning the descriptor would persist those records forever.
SEASTAR_TEST_CASE(test_received_snapshot_prunes_the_records_of_removed_segments) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        env.execute_cql("create table ks.cf (pk int primary key)").get();
        const auto table = env.local_db().find_schema("ks", "cf")->id();
        received_snapshot_fixture fixture(env, table, table);
        const auto removed_segment = env.local_db().commitlog()->min_position().id - 1;
        env.local_qp().execute_internal(
                format("UPDATE system.{} SET truncations = [({}, 1, 2)] WHERE shard = ? AND group_id = ?",
                        db::system_keyspace::RAFT_GROUPS, removed_segment),
                {int16_t(this_shard_id()), fixture.gid.id}, cql3::query_processor::cache_internal::no).get();
        // Seeds the record, as at a restart.
        fixture.storage.load_snapshot_descriptor().get();
        BOOST_REQUIRE_EQUAL(fixture.persisted().truncations.size(), 1);

        fixture.store(dummy_range(raft::term_t{1}, 1, 3));
        fixture.receive_snapshot(raft::index_t{5}, raft::term_t{2}, make_single_member_config());

        // The snapshot adds a record for the copies of 1..3; the seeded one must be gone.
        const auto truncations = fixture.persisted().truncations;
        BOOST_REQUIRE(!truncations.empty());
        for (const auto& truncation : truncations) {
            BOOST_REQUIRE_NE(truncation.segment, removed_segment);
        }
    }, sc_replay_config());
}

// Test: a second received snapshot, stored before the applier loaded the first, drops the
// copies written between them.
//
// After the snapshot at 5 the term-2 leader sent 6..7, which never committed: the term-3
// leader's snapshot at 9 replaced them. The first snapshot's truncation record already
// claims 1..2 in that segment, and replay's cursors claim copies in order, so a second
// record starting at 1 would wait there and never reach 6.
SEASTAR_TEST_CASE(test_second_received_snapshot_drops_the_copies_above_the_first) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        env.execute_cql("create table ks.d (pk int primary key, v int)").get();
        env.execute_cql("create table ks.g (pk int primary key)").get();
        const auto schema = env.local_db().find_schema("ks", "d");
        received_snapshot_fixture fixture(env, schema->id(), env.local_db().find_schema("ks", "g")->id());

        fixture.store(mutation_range(schema, raft::term_t{1}, 1, 2));
        fixture.receive_snapshot(raft::index_t{5}, raft::term_t{2}, make_single_member_config());
        fixture.store(mutation_range(schema, raft::term_t{2}, 6, 7));
        fixture.receive_snapshot(raft::index_t{9}, raft::term_t{3}, make_single_member_config());
        fixture.load_snapshot();
        fixture.store(mutation_range(schema, raft::term_t{3}, 10, 11));
        fixture.storage.store_commit_idx(raft::index_t{11}).get();
        fixture.store(mutation_range(schema, raft::term_t{3}, 12, 12));

        const auto replayed = fixture.replay();
        BOOST_REQUIRE_EQUAL(log_shape(replayed.entries), "3:12");
        assert_that(env.execute_cql("select pk, v from ks.d").get()).is_rows().with_rows_ignore_order({
                {int32_type->decompose(10), int32_type->decompose(10)},
                {int32_type->decompose(11), int32_type->decompose(11)}});
    }, sc_replay_config());
}

namespace {

raft::log_entry_ptr make_truncate_entry(raft::term_t term, raft::index_t idx, const truncate_record& truncate) {
    raft::command cmd;
    ser::serialize(cmd, service::strong_consistency::raft_command{
            .change = service::strong_consistency::truncate_command{
                    .truncated_at = truncate.truncated_at, .request_id = truncate.last_truncate_request_id}});
    return make_lw_shared<raft::log_entry>(raft::log_entry{.term = term, .idx = idx, .data = std::move(cmd)});
}

// Write timestamps below and above sender_truncate()'s truncated_at (1500).
constexpr api::timestamp_type before_truncate_timestamp = 1000;
constexpr api::timestamp_type after_truncate_timestamp = 2000;

// The tablet's state machine over received_snapshot_fixture's storage, receiving snapshots
// from a fake sender. Data goes to table `d`, as in the received snapshot tests above.
struct snapshot_transfer_fixture : received_snapshot_fixture {
    schema_ptr schema;
    fake_transfer_source source;
    service::strong_consistency::raft_resize_tracker resize_tracker;
    lw_shared_ptr<service::strong_consistency::state_machine_stats> stats =
            make_lw_shared<service::strong_consistency::state_machine_stats>();
    std::unique_ptr<service::raft_state_machine> state_machine;
    const raft::server_id sender = raft::server_id::create_random_id();
    const raft::term_t term{1};
    service::strong_consistency::raft_group_incarnation_id sender_incarnation =
            service::strong_consistency::raft_group_incarnation_id::create_random_id();

    snapshot_transfer_fixture(cql_test_env& env, schema_ptr data_schema, table_id group_table)
        : received_snapshot_fixture(env, data_schema->id(), group_table)
        , schema(std::move(data_schema))
        , state_machine(service::strong_consistency::make_state_machine(
                locator::global_tablet_id{schema->id(), locator::tablet_id(0)}, gid, env.local_db(),
                env.migration_manager().local(), env.get_system_keyspace().local(), storage, resize_tracker,
                source, stats)) {
    }

    ~snapshot_transfer_fixture() {
        state_machine->abort().get();
    }

    raft::log_entry_ptr write(int idx) {
        return make_mutation_entry(schema, term, raft::index_t(idx), idx, idx, before_truncate_timestamp);
    }

    // What raft does with committed entries: store, commit, apply.
    void apply(std::vector<raft::log_entry_ptr> entries) {
        store(entries);
        storage.store_commit_idx(entries.back()->idx).get();
        state_machine->apply(entries).get();
    }

    service::strong_consistency::snapshot_transfer_metadata reply(raft::index_t applied_idx, truncate_record truncate) {
        return {.incarnation = sender_incarnation, .applied_idx = applied_idx, .truncate = std::move(truncate),
                .schema_version = schema->version()};
    }

    // The sender's copy holds the rows `pks`, written after every truncate.
    void copy_rows(std::vector<int> pks) {
        source.copy = [this, pks = std::move(pks)] () -> future<> {
            for (const auto pk : pks) {
                mutation row(schema, partition_key::from_single_value(*schema, int32_type->decompose(pk)));
                const auto ckey = clustering_key::make_empty();
                row.set_clustered_cell(ckey, to_bytes("v"), data_value(pk), after_truncate_timestamp);
                row.partition().clustered_row(*schema, ckey).apply(row_marker(after_truncate_timestamp));
                co_await env.local_db().apply(schema, freeze(row), tracing::trace_state_ptr(), db::commitlog_force_sync::no, db::no_timeout);
            }
        };
    }

    // What raft_rpc does with a snapshot the leader sent: transfer it, then hand it to the fsm.
    raft::snapshot_descriptor transfer(raft::index_t idx) {
        auto snapshot = raft::snapshot_descriptor{.idx = idx, .term = term, .config = make_single_member_config(),
                .id = raft::snapshot_id(utils::make_random_uuid())};
        state_machine->transfer_snapshot(sender, snapshot).get();
        return snapshot;
    }

    // The fsm accepted the snapshot: io_fiber stores it, the applier loads it.
    void accept(const raft::snapshot_descriptor& snapshot) {
        storage.store_snapshot_descriptor(snapshot, 0).get();
        state_machine->load_snapshot(snapshot.id).get();
    }

    void reject(const raft::snapshot_descriptor& snapshot) {
        state_machine->drop_snapshot(snapshot.id);
    }

    std::vector<int32_t> rows() {
        const auto result = dynamic_pointer_cast<cql_transport::messages::result_message::rows>(
                env.execute_cql("select pk from ks.d").get());
        BOOST_REQUIRE(result);
        std::vector<int32_t> pks;
        for (const auto& row : result->rs().result_set().rows()) {
            pks.push_back(value_cast<int32_t>(int32_type->deserialize(*row[0])));
        }
        std::ranges::sort(pks);
        return pks;
    }
};

future<> with_transfer_fixture(std::function<void(snapshot_transfer_fixture&)> body) {
    return do_with_cql_env_thread([body = std::move(body)] (cql_test_env& env) {
        // `d` first: only the first tablet table created here is sure of a replica on
        // this shard, and the tests read it back.
        env.execute_cql("create table ks.d (pk int primary key, v int)").get();
        env.execute_cql("create table ks.g (pk int primary key)").get();
        snapshot_transfer_fixture fixture(env, env.local_db().find_schema("ks", "d"),
                env.local_db().find_schema("ks", "g")->id());
        body(fixture);
    }, sc_replay_config());
}

} // anonymous namespace

using row_keys = std::vector<int32_t>;

// Test: a sender that applied a truncate the receiver has not, at or below the snapshot,
// makes the receiver drop its rows, and the truncate record is stored with the snapshot
// (SCYLLADB-2565). Without the drop, rows 1..3 survive the merge. Without the record on
// disk, replay applies their copies again.
SEASTAR_TEST_CASE(test_transfer_adopts_a_sender_truncate_below_the_snapshot) {
    return with_transfer_fixture([] (snapshot_transfer_fixture& fixture) {
        fixture.apply({fixture.write(1), fixture.write(2), fixture.write(3)});
        BOOST_REQUIRE(fixture.rows() == row_keys({1, 2, 3}));

        const auto truncate = sender_truncate(raft::index_t{5});
        fixture.source.replies = {fixture.reply(raft::index_t{8}, truncate)};
        fixture.copy_rows({10, 11});
        const auto snapshot = fixture.transfer(raft::index_t{6});
        BOOST_REQUIRE(fixture.rows() == row_keys({10, 11}));

        fixture.accept(snapshot);
        const auto on_disk = fixture.persisted().truncate;
        BOOST_REQUIRE_EQUAL(on_disk.truncate_index, truncate.truncate_index);
        BOOST_REQUIRE_EQUAL(on_disk.last_truncate_request_id, truncate.last_truncate_request_id);

        // Raft writes the entries above the snapshot, then the node restarts.
        fixture.store({fixture.write(7), fixture.write(8)});
        fixture.storage.store_commit_idx(raft::index_t{8}).get();
        fixture.store({fixture.write(9)});
        fixture.replay();
        BOOST_REQUIRE(fixture.rows() == row_keys({7, 8, 10, 11}));
    });
}

// Test: an adopted truncate stays in memory when raft rejects the snapshot, so a restart
// with a log that ends below the truncate still boots. A record written at the drop would
// put truncate_index above the local log, and replay would refuse the boot.
SEASTAR_TEST_CASE(test_rejected_snapshot_leaves_the_adopted_truncate_unpersisted) {
    return with_transfer_fixture([] (snapshot_transfer_fixture& fixture) {
        fixture.apply({fixture.write(1), fixture.write(2), fixture.write(3)});
        fixture.source.replies = {fixture.reply(raft::index_t{8}, sender_truncate(raft::index_t{5}))};
        fixture.copy_rows({10, 11});
        const auto snapshot = fixture.transfer(raft::index_t{6});
        BOOST_REQUIRE(fixture.rows() == row_keys({10, 11}));
        fixture.reject(snapshot);

        // The log ends at 4, below the sender's truncate at 5.
        fixture.store({fixture.write(4)});
        fixture.replay();
        BOOST_REQUIRE_EQUAL(fixture.persisted().truncate.truncate_index, raft::index_t{0});
    });
}

// Test: a retry after raft rejected the snapshot skips the copy, and still stores the
// adopted truncate with the next snapshot it covers.
SEASTAR_TEST_CASE(test_retry_after_a_rejected_snapshot_carries_the_adopted_truncate) {
    return with_transfer_fixture([] (snapshot_transfer_fixture& fixture) {
        fixture.apply({fixture.write(1), fixture.write(2), fixture.write(3)});
        const auto truncate = sender_truncate(raft::index_t{5});
        fixture.source.replies = {fixture.reply(raft::index_t{8}, truncate)};
        fixture.copy_rows({10, 11});
        fixture.reject(fixture.transfer(raft::index_t{6}));

        const auto retried = fixture.transfer(raft::index_t{6});
        BOOST_REQUIRE_EQUAL(fixture.source.streams, 1);
        BOOST_REQUIRE_EQUAL(fixture.stats->snapshot_transfer_copies, 1);
        BOOST_REQUIRE_EQUAL(fixture.stats->snapshot_transfer_skipped_copies, 1);
        fixture.accept(retried);
        BOOST_REQUIRE_EQUAL(fixture.persisted().truncate.truncate_index, truncate.truncate_index);
        BOOST_REQUIRE(fixture.rows() == row_keys({10, 11}));
    });
}

// Test: with the sender's truncate above the snapshot, apply() skips the writes up to it and
// stores the record at the truncate entry without dropping the copied rows.
SEASTAR_TEST_CASE(test_apply_skips_the_entries_up_to_an_adopted_truncate) {
    return with_transfer_fixture([] (snapshot_transfer_fixture& fixture) {
        fixture.apply({fixture.write(1), fixture.write(2)});
        const auto truncate = sender_truncate(raft::index_t{6});
        fixture.source.replies = {fixture.reply(raft::index_t{8}, truncate)};
        fixture.copy_rows({10});
        const auto snapshot = fixture.transfer(raft::index_t{4});
        fixture.accept(snapshot);
        BOOST_REQUIRE_EQUAL(fixture.persisted().truncate.truncate_index, raft::index_t{0});

        // 5 is a write the truncate at 6 removed on the sender. 7 is stamped after it.
        auto after_truncate = make_mutation_entry(fixture.schema, fixture.term, raft::index_t{7}, 7, 7,
                after_truncate_timestamp);
        fixture.apply({fixture.write(5), make_truncate_entry(fixture.term, raft::index_t{6}, truncate),
                std::move(after_truncate)});
        BOOST_REQUIRE(fixture.rows() == row_keys({7, 10}));
        const auto on_disk = fixture.persisted().truncate;
        BOOST_REQUIRE_EQUAL(on_disk.truncate_index, truncate.truncate_index);
        BOOST_REQUIRE_EQUAL(on_disk.last_truncate_request_id, truncate.last_truncate_request_id);
    });
}

// Test: a sender behind the receiver's truncate is refused before anything is copied.
// Its sstables would bring back the rows the receiver's truncate dropped.
SEASTAR_TEST_CASE(test_transfer_refuses_a_sender_behind_the_local_truncate) {
    return with_transfer_fixture([] (snapshot_transfer_fixture& fixture) {
        auto after_truncate = make_mutation_entry(fixture.schema, fixture.term, raft::index_t{4}, 4, 4,
                after_truncate_timestamp);
        fixture.apply({fixture.write(1), fixture.write(2),
                make_truncate_entry(fixture.term, raft::index_t{3}, sender_truncate(raft::index_t{3})),
                std::move(after_truncate)});
        BOOST_REQUIRE(fixture.rows() == row_keys({4}));

        fixture.source.replies = {fixture.reply(raft::index_t{8}, truncate_record{})};
        fixture.copy_rows({1, 2});
        BOOST_REQUIRE_THROW(fixture.transfer(raft::index_t{6}), std::runtime_error);
        BOOST_REQUIRE_EQUAL(fixture.source.streams, 0);
        BOOST_REQUIRE_EQUAL(fixture.source.failures, 1);
        BOOST_REQUIRE_EQUAL(fixture.stats->snapshot_transfer_failures, 1);
        BOOST_REQUIRE(fixture.rows() == row_keys({4}));
    });
}

// Test: a request the last copy covers skips the copy, until a truncate applied from the log
// drops the copied data.
//
// The fake sender's replies are not consistent: a real sender would have reported the truncate
// applied from the log, since that truncate is below every copy's applied index. The test
// covers the reset of _transferred_up_to on a local drop, a safety net that a consistent
// sender never triggers.
SEASTAR_TEST_CASE(test_truncate_from_the_log_makes_the_next_transfer_copy) {
    return with_transfer_fixture([] (snapshot_transfer_fixture& fixture) {
        fixture.apply({fixture.write(1)});
        fixture.source.replies = {fixture.reply(raft::index_t{8}, truncate_record{})};
        fixture.reject(fixture.transfer(raft::index_t{5}));
        BOOST_REQUIRE_EQUAL(fixture.source.streams, 1);
        fixture.reject(fixture.transfer(raft::index_t{6}));
        BOOST_REQUIRE_EQUAL(fixture.source.streams, 1);

        const auto truncate = sender_truncate(raft::index_t{2});
        fixture.apply({make_truncate_entry(fixture.term, raft::index_t{2}, truncate)});
        fixture.source.replies = {fixture.reply(raft::index_t{8}, truncate)};
        fixture.reject(fixture.transfer(raft::index_t{6}));
        BOOST_REQUIRE_EQUAL(fixture.source.streams, 2);
    });
}

// Test: the transfer fails when the sender's group restarted or applied a truncate during
// the copy. The copy then may lack data below the sender's applied index.
SEASTAR_TEST_CASE(test_transfer_fails_when_the_sender_changed_during_the_copy) {
    return with_transfer_fixture([] (snapshot_transfer_fixture& fixture) {
        fixture.apply({fixture.write(1)});
        const auto before = fixture.reply(raft::index_t{8}, truncate_record{});

        auto truncated = fixture.reply(raft::index_t{8}, sender_truncate(raft::index_t{7}));
        fixture.source.replies = {before, truncated};
        BOOST_REQUIRE_THROW(fixture.transfer(raft::index_t{5}), std::runtime_error);
        BOOST_REQUIRE_EQUAL(fixture.source.failures, 1);

        auto restarted = before;
        restarted.incarnation = service::strong_consistency::raft_group_incarnation_id::create_random_id();
        fixture.source.replies = {before, restarted};
        BOOST_REQUIRE_THROW(fixture.transfer(raft::index_t{5}), std::runtime_error);
        BOOST_REQUIRE_EQUAL(fixture.source.failures, 2);

        // A failed copy covers nothing, so the next request copies again.
        fixture.source.replies = {before};
        fixture.transfer(raft::index_t{5});
        BOOST_REQUIRE_EQUAL(fixture.source.streams, 3);
    });
}

// Test: a copy holds one of the shard's transfer slots, which cap the concurrent copies.
SEASTAR_TEST_CASE(test_transfer_holds_a_slot_during_the_copy) {
    return with_transfer_fixture([] (snapshot_transfer_fixture& fixture) {
        fixture.source.replies = {fixture.reply(raft::index_t{8}, truncate_record{})};
        fixture.transfer(raft::index_t{5});
        BOOST_REQUIRE_EQUAL(fixture.source.streams, 1);
        BOOST_REQUIRE(fixture.source.free_slots_during_stream == 0);
        BOOST_REQUIRE_EQUAL(fixture.source.slots.available_units(), 1);
    });
}

// Test: a transfer that finds every transfer slot of the shard taken is refused at once with
// snapshot_transfer_busy, before the prepare. The leader picked the snapshot when it sent it,
// so a wait would use up the leader's log above the snapshot. The refusal reaches neither
// snapshot_transfer_failures nor transfer_failed(). A later request copies the tablet once the
// slot is free.
SEASTAR_TEST_CASE(test_transfer_refuses_at_once_when_every_slot_is_taken) {
    return with_transfer_fixture([] (snapshot_transfer_fixture& fixture) {
        fixture.source.replies = {fixture.reply(raft::index_t{8}, truncate_record{})};
        size_t prepares = 0;
        fixture.source.on_prepare = [&] {
            ++prepares;
        };
        auto other_copy_slot = get_units(fixture.source.slots, 1).get();
        auto transfer = fixture.state_machine->transfer_snapshot(fixture.sender, raft::snapshot_descriptor{
                .idx = raft::index_t{5}, .term = fixture.term, .id = raft::snapshot_id(utils::make_random_uuid())});
        for (int i = 0; i < 1000 && !transfer.available(); ++i) {
            seastar::sleep(std::chrono::milliseconds(10)).get();
        }
        if (!transfer.available()) {
            // The transfer waits for the slot. End it before the test fails.
            fixture.state_machine->abort().get();
            transfer.wait();
            transfer.ignore_ready_future();
            BOOST_FAIL("the transfer waited for a transfer slot");
        }
        BOOST_REQUIRE_THROW(transfer.get(), service::snapshot_transfer_busy);
        BOOST_REQUIRE_EQUAL(prepares, 0);
        BOOST_REQUIRE_EQUAL(fixture.source.streams, 0);
        BOOST_REQUIRE(!fixture.source.tablet_rewrite_running());
        BOOST_REQUIRE_EQUAL(fixture.source.failures, 0);
        BOOST_REQUIRE_EQUAL(fixture.stats->snapshot_transfer_failures, 0);
        BOOST_REQUIRE_EQUAL(fixture.stats->snapshot_transfer_busy_refusals, 1);

        // A later request, once the other copy ended, copies the tablet.
        other_copy_slot.return_all();
        fixture.transfer(raft::index_t{5});
        BOOST_REQUIRE_EQUAL(fixture.source.streams, 1);
    });
}

// Test: a transfer that an earlier copy covers takes no slot, so a shard with every slot taken
// does not refuse it. Raft sends such a request after its fsm rejected the copied snapshot.
SEASTAR_TEST_CASE(test_transfer_covered_by_an_earlier_copy_takes_no_slot) {
    return with_transfer_fixture([] (snapshot_transfer_fixture& fixture) {
        fixture.source.replies = {fixture.reply(raft::index_t{8}, truncate_record{})};
        fixture.reject(fixture.transfer(raft::index_t{5}));
        BOOST_REQUIRE_EQUAL(fixture.source.streams, 1);

        const auto other_copy_slot = get_units(fixture.source.slots, 1).get();
        fixture.transfer(raft::index_t{6});
        BOOST_REQUIRE_EQUAL(fixture.source.streams, 1);
        BOOST_REQUIRE_EQUAL(fixture.stats->snapshot_transfer_skipped_copies, 1);
        BOOST_REQUIRE_EQUAL(fixture.stats->snapshot_transfer_busy_refusals, 0);
    });
}

// Test: an adoption over an earlier copy that covers the snapshot takes its slot after the
// prepare, the first step that shows the sender's truncate. A shard with every slot taken
// refuses the transfer before the drop, and a later request holds a slot while it copies.
SEASTAR_TEST_CASE(test_adoption_over_an_earlier_copy_takes_a_slot_after_the_prepare) {
    return with_transfer_fixture([] (snapshot_transfer_fixture& fixture) {
        fixture.apply({fixture.write(1)});
        fixture.source.replies = {fixture.reply(raft::index_t{8}, truncate_record{})};
        fixture.reject(fixture.transfer(raft::index_t{5}));
        BOOST_REQUIRE_EQUAL(fixture.source.streams, 1);

        fixture.source.replies = {fixture.reply(raft::index_t{8}, sender_truncate(raft::index_t{4}))};
        size_t prepares = 0;
        fixture.source.on_prepare = [&] {
            ++prepares;
        };
        {
            const auto other_copy_slot = get_units(fixture.source.slots, 1).get();
            BOOST_REQUIRE_THROW(fixture.transfer(raft::index_t{6}), service::snapshot_transfer_busy);
        }
        BOOST_REQUIRE_EQUAL(prepares, 1);
        BOOST_REQUIRE_EQUAL(fixture.source.streams, 1);
        BOOST_REQUIRE_EQUAL(fixture.source.tablet_rewrites_started(), 1);
        BOOST_REQUIRE(fixture.rows() == row_keys({1}));
        BOOST_REQUIRE_EQUAL(fixture.source.failures, 0);
        BOOST_REQUIRE_EQUAL(fixture.stats->snapshot_transfer_busy_refusals, 1);

        fixture.source.free_slots_during_stream.reset();
        fixture.transfer(raft::index_t{6});
        BOOST_REQUIRE_EQUAL(fixture.source.streams, 2);
        BOOST_REQUIRE(fixture.source.free_slots_during_stream == 0);
        BOOST_REQUIRE_EQUAL(fixture.source.slots.available_units(), 1);
        BOOST_REQUIRE(fixture.rows().empty());
    });
}

// Test: a sender whose schema changed during the copy makes the receiver run a group0 read
// barrier before the transfer completes. The sender may have streamed cells of a column added
// by the ALTER, and a compaction on a receiver that does not know the column drops them.
SEASTAR_TEST_CASE(test_transfer_runs_a_schema_barrier_when_the_sender_altered_during_the_copy) {
    return with_transfer_fixture([] (snapshot_transfer_fixture& fixture) {
        const auto before = fixture.reply(raft::index_t{8}, truncate_record{});
        auto altered = before;
        altered.schema_version = table_schema_version(utils::make_random_uuid());
        fixture.source.replies = {before, altered};
        fixture.transfer(raft::index_t{5});
        BOOST_REQUIRE_EQUAL(fixture.source.streams, 1);
        BOOST_REQUIRE_EQUAL(fixture.stats->snapshot_transfer_schema_barrier_waits, 1);
        BOOST_REQUIRE_EQUAL(fixture.stats->schema_barrier_waits, 0);
        BOOST_REQUIRE_EQUAL(fixture.stats->snapshot_transfer_copies, 1);
    });
}

// Test: aborting the state machine ends a transfer with raft::request_aborted, and the
// abort is not reported as a failed transfer.
SEASTAR_TEST_CASE(test_transfer_ends_on_abort) {
    return with_transfer_fixture([] (snapshot_transfer_fixture& fixture) {
        fixture.source.replies = {fixture.reply(raft::index_t{8}, truncate_record{})};
        fixture.source.block_stream = true;
        auto transfer = fixture.state_machine->transfer_snapshot(fixture.sender, raft::snapshot_descriptor{
                .idx = raft::index_t{5}, .term = fixture.term, .id = raft::snapshot_id(utils::make_random_uuid())});
        // A transfer that ends before the copy must fail the test, not spin here forever.
        while (fixture.source.streams == 0 && !transfer.available()) {
            seastar::thread::yield();
        }
        BOOST_REQUIRE_EQUAL(fixture.source.streams, 1);
        fixture.state_machine->abort().get();
        BOOST_REQUIRE_THROW(transfer.get(), raft::request_aborted);
        BOOST_REQUIRE_EQUAL(fixture.source.failures, 0);
        BOOST_REQUIRE_EQUAL(fixture.stats->snapshot_transfer_failures, 0);
    });
}

// Test: a transfer aborted while its first prepare is in flight stops before the copy and
// frees its slot. The fake prepare still replies, as a real one whose reply raced the abort.
SEASTAR_TEST_CASE(test_transfer_aborted_during_prepare_does_not_copy) {
    return with_transfer_fixture([] (snapshot_transfer_fixture& fixture) {
        fixture.source.replies = {fixture.reply(raft::index_t{8}, truncate_record{})};
        fixture.source.on_prepare = [&] {
            fixture.state_machine->abort().get();
        };
        BOOST_REQUIRE_THROW(fixture.state_machine->transfer_snapshot(fixture.sender, raft::snapshot_descriptor{
                .idx = raft::index_t{5}, .term = fixture.term, .id = raft::snapshot_id(utils::make_random_uuid())}).get(),
                raft::request_aborted);
        BOOST_REQUIRE_EQUAL(fixture.source.streams, 0);
        BOOST_REQUIRE_EQUAL(fixture.source.slots.available_units(), 1);
        BOOST_REQUIRE_EQUAL(fixture.source.failures, 0);
        BOOST_REQUIRE_EQUAL(fixture.stats->snapshot_transfer_failures, 0);
    });
}

// Test: a receiver marks its tablet as rewritten from before its copy starts until the copy
// ends or fails, so the receiver serves no copy of a torn tablet as a sender meanwhile.
SEASTAR_TEST_CASE(test_transfer_marks_the_tablet_rewritten_during_the_copy) {
    return with_transfer_fixture([] (snapshot_transfer_fixture& fixture) {
        fixture.source.replies = {fixture.reply(raft::index_t{8}, truncate_record{})};
        std::vector<bool> running_at_prepare;
        fixture.source.on_prepare = [&] {
            running_at_prepare.push_back(fixture.source.tablet_rewrite_running());
        };
        std::optional<bool> running_during_stream;
        fixture.source.copy = [&] {
            running_during_stream = fixture.source.tablet_rewrite_running();
            return make_ready_future<>();
        };
        fixture.transfer(raft::index_t{5});
        BOOST_REQUIRE(running_at_prepare == std::vector<bool>({false, true}));
        BOOST_REQUIRE(running_during_stream == true);
        BOOST_REQUIRE(!fixture.source.tablet_rewrite_running());
        BOOST_REQUIRE_EQUAL(fixture.source.tablet_rewrites_started(), 1);

        fixture.source.copy = [] () -> future<> {
            return make_exception_future<>(std::runtime_error("stream failed"));
        };
        BOOST_REQUIRE_THROW(fixture.transfer(raft::index_t{9}), std::runtime_error);
        BOOST_REQUIRE(!fixture.source.tablet_rewrite_running());
        BOOST_REQUIRE_EQUAL(fixture.source.tablet_rewrites_started(), 2);
    });
}

// Test: an adopted truncate above the snapshot keeps the tablet marked as rewritten after the
// copy, until apply() reaches the truncate entry and stores its record. Until then the
// tablet lacks rows that the stored record and the applied index say it holds.
SEASTAR_TEST_CASE(test_adopted_truncate_marks_the_tablet_rewritten_until_its_entry_applies) {
    return with_transfer_fixture([] (snapshot_transfer_fixture& fixture) {
        fixture.apply({fixture.write(1), fixture.write(2)});
        const auto truncate = sender_truncate(raft::index_t{6});
        fixture.source.replies = {fixture.reply(raft::index_t{8}, truncate)};
        fixture.copy_rows({10});
        fixture.accept(fixture.transfer(raft::index_t{4}));
        BOOST_REQUIRE(fixture.source.tablet_rewrite_running());

        fixture.apply({fixture.write(5)});
        BOOST_REQUIRE(fixture.source.tablet_rewrite_running());
        fixture.apply({make_truncate_entry(fixture.term, raft::index_t{6}, truncate)});
        BOOST_REQUIRE(!fixture.source.tablet_rewrite_running());
        BOOST_REQUIRE_EQUAL(fixture.persisted().truncate.truncate_index, truncate.truncate_index);
    });
}

// Test: an adopted truncate at or below the snapshot keeps the tablet marked as rewritten
// until load_snapshot() takes over the record stored with the snapshot.
SEASTAR_TEST_CASE(test_adopted_truncate_marks_the_tablet_rewritten_until_the_snapshot_loads) {
    return with_transfer_fixture([] (snapshot_transfer_fixture& fixture) {
        fixture.apply({fixture.write(1), fixture.write(2), fixture.write(3)});
        const auto truncate = sender_truncate(raft::index_t{5});
        fixture.source.replies = {fixture.reply(raft::index_t{8}, truncate)};
        fixture.copy_rows({10, 11});
        const auto snapshot = fixture.transfer(raft::index_t{6});
        BOOST_REQUIRE(fixture.source.tablet_rewrite_running());

        fixture.accept(snapshot);
        BOOST_REQUIRE(!fixture.source.tablet_rewrite_running());
        BOOST_REQUIRE_EQUAL(fixture.persisted().truncate.truncate_index, truncate.truncate_index);
    });
}

// Test: a truncate applied from the log marks the tablet as rewritten between its drop and
// the store of its record. The tablet then lacks rows the stored record does not explain.
SEASTAR_TEST_CASE(test_truncate_from_the_log_marks_the_tablet_rewritten_until_its_record_is_stored) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    fmt::print("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n");
    return make_ready_future<>();
#else
    return with_transfer_fixture([] (snapshot_transfer_fixture& fixture) {
        fixture.apply({fixture.write(1)});
        scoped_error_injection injection{"truncate_apply_before_record"};
        std::vector<raft::log_entry_ptr> entries{make_truncate_entry(fixture.term, raft::index_t{2},
                sender_truncate(raft::index_t{2}))};
        fixture.store(entries);
        fixture.storage.store_commit_idx(raft::index_t{2}).get();
        auto applying = fixture.state_machine->apply(entries);
        // An apply that ends before the pause must fail the test, not spin here forever.
        while (utils::get_local_injector().waiters("truncate_apply_before_record") == 0 && !applying.available()) {
            seastar::thread::yield();
        }
        BOOST_REQUIRE(!applying.available());
        BOOST_REQUIRE(fixture.rows().empty());
        BOOST_REQUIRE(fixture.source.tablet_rewrite_running());

        utils::get_local_injector().receive_message("truncate_apply_before_record");
        applying.get();
        BOOST_REQUIRE(!fixture.source.tablet_rewrite_running());
        BOOST_REQUIRE_EQUAL(fixture.source.tablet_rewrites_started(), 1);
    });
#endif
}

// Test: the transfer fails when the sender started to drop or copy its tablet after the first
// prepare, and the failed copy covers nothing. Such a copy can hold a torn sender tablet.
SEASTAR_TEST_CASE(test_transfer_fails_when_the_sender_rewrote_its_tablet_during_the_copy) {
    return with_transfer_fixture([] (snapshot_transfer_fixture& fixture) {
        const auto before = fixture.reply(raft::index_t{8}, truncate_record{});
        auto rewritten = before;
        ++rewritten.tablet_rewrites_started;
        fixture.source.replies = {before, rewritten};
        BOOST_REQUIRE_THROW(fixture.transfer(raft::index_t{5}), std::runtime_error);
        BOOST_REQUIRE_EQUAL(fixture.source.streams, 1);
        BOOST_REQUIRE_EQUAL(fixture.source.failures, 1);
        BOOST_REQUIRE_EQUAL(fixture.stats->snapshot_transfer_copies, 0);

        // A failed copy covers nothing, so the next request copies again.
        fixture.source.replies = {before};
        fixture.transfer(raft::index_t{5});
        BOOST_REQUIRE_EQUAL(fixture.source.streams, 2);
    });
}

// Test: an adoption drop that fails keeps the tablet marked as rewritten after the transfer
// failed. The tablet is partly dropped then, and no adopted truncate says so. The next copy
// drops the tablet again, and the mark ends when its truncate is stored.
SEASTAR_TEST_CASE(test_failed_adoption_drop_keeps_the_tablet_marked_rewritten) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    fmt::print("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n");
    return make_ready_future<>();
#else
    return with_transfer_fixture([] (snapshot_transfer_fixture& fixture) {
        fixture.apply({fixture.write(1), fixture.write(2), fixture.write(3)});
        const auto truncate = sender_truncate(raft::index_t{5});
        fixture.source.replies = {fixture.reply(raft::index_t{8}, truncate)};
        fixture.copy_rows({10, 11});
        {
            scoped_error_injection injection{"sc_snapshot_transfer_adoption_drop_fail"};
            BOOST_REQUIRE_THROW(fixture.transfer(raft::index_t{6}), std::runtime_error);
        }
        BOOST_REQUIRE_EQUAL(fixture.source.streams, 0);
        BOOST_REQUIRE(fixture.source.tablet_rewrite_running());

        // Row 4 stands for a row the failed drop left behind. The failed drop adopted
        // nothing, so the retry drops again before it copies.
        fixture.apply({fixture.write(4)});
        BOOST_REQUIRE(fixture.source.tablet_rewrite_running());
        const auto snapshot = fixture.transfer(raft::index_t{6});
        BOOST_REQUIRE(fixture.rows() == row_keys({10, 11}));
        BOOST_REQUIRE(fixture.source.tablet_rewrite_running());
        fixture.accept(snapshot);
        BOOST_REQUIRE(!fixture.source.tablet_rewrite_running());
        BOOST_REQUIRE_EQUAL(fixture.persisted().truncate.truncate_index, truncate.truncate_index);
    });
#endif
}

// Test: after a failed adoption drop, the truncate entry applied from the log drops the
// tablet again and stores its record, which ends the mark. A replica that catches up from
// the log, without another copy, must not refuse to be a snapshot sender for good.
SEASTAR_TEST_CASE(test_truncate_from_the_log_ends_the_mark_of_a_failed_adoption_drop) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    fmt::print("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n");
    return make_ready_future<>();
#else
    return with_transfer_fixture([] (snapshot_transfer_fixture& fixture) {
        fixture.apply({fixture.write(1), fixture.write(2)});
        const auto truncate = sender_truncate(raft::index_t{4});
        fixture.source.replies = {fixture.reply(raft::index_t{8}, truncate)};
        {
            scoped_error_injection injection{"sc_snapshot_transfer_adoption_drop_fail"};
            BOOST_REQUIRE_THROW(fixture.transfer(raft::index_t{6}), std::runtime_error);
        }
        BOOST_REQUIRE(fixture.source.tablet_rewrite_running());

        // A write below the truncate leaves the mark set. The drop at the truncate entry ends it.
        fixture.apply({fixture.write(3)});
        BOOST_REQUIRE(fixture.source.tablet_rewrite_running());
        fixture.apply({make_truncate_entry(fixture.term, raft::index_t{4}, truncate)});
        BOOST_REQUIRE(!fixture.source.tablet_rewrite_running());
        BOOST_REQUIRE(fixture.rows().empty());
        BOOST_REQUIRE_EQUAL(fixture.persisted().truncate.truncate_index, truncate.truncate_index);
    });
#endif
}

// Test: a copy that fails after its adoption drop leaves the tablet marked as rewritten. The
// adopted truncate holds the mark until its record is stored, and the tablet holds at most a
// part of the copy meanwhile. The next transfer copies again.
SEASTAR_TEST_CASE(test_failed_copy_after_an_adoption_drop_keeps_the_tablet_marked_rewritten) {
    return with_transfer_fixture([] (snapshot_transfer_fixture& fixture) {
        fixture.apply({fixture.write(1), fixture.write(2), fixture.write(3)});
        const auto truncate = sender_truncate(raft::index_t{5});
        fixture.source.replies = {fixture.reply(raft::index_t{8}, truncate)};
        fixture.source.copy = [] () -> future<> {
            return make_exception_future<>(std::runtime_error("stream failed"));
        };
        BOOST_REQUIRE_THROW(fixture.transfer(raft::index_t{6}), std::runtime_error);
        BOOST_REQUIRE(fixture.rows().empty());
        BOOST_REQUIRE(fixture.source.tablet_rewrite_running());

        fixture.copy_rows({10, 11});
        const auto snapshot = fixture.transfer(raft::index_t{6});
        BOOST_REQUIRE_EQUAL(fixture.source.streams, 2);
        BOOST_REQUIRE(fixture.source.tablet_rewrite_running());
        fixture.accept(snapshot);
        BOOST_REQUIRE(!fixture.source.tablet_rewrite_running());
        BOOST_REQUIRE(fixture.rows() == row_keys({10, 11}));
    });
}

// Test: a truncate from the log that fails after its drop keeps the tablet marked as
// rewritten, also across a later copy. Raft's applier stops on the failure, so nothing stores
// a record, and the tablet lacks rows that the applied index and the stored record say it holds.
SEASTAR_TEST_CASE(test_failed_truncate_apply_keeps_the_tablet_marked_rewritten) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    fmt::print("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n");
    return make_ready_future<>();
#else
    return with_transfer_fixture([] (snapshot_transfer_fixture& fixture) {
        fixture.apply({fixture.write(1)});
        std::vector<raft::log_entry_ptr> entries{make_truncate_entry(fixture.term, raft::index_t{2},
                sender_truncate(raft::index_t{2}))};
        fixture.store(entries);
        fixture.storage.store_commit_idx(raft::index_t{2}).get();
        {
            scoped_error_injection injection{"truncate_apply_fail_after_drop"};
            BOOST_REQUIRE_THROW(fixture.state_machine->apply(entries).get(), std::runtime_error);
        }
        BOOST_REQUIRE(fixture.rows().empty());
        BOOST_REQUIRE_EQUAL(fixture.persisted().truncate.truncate_index, raft::index_t{0});
        BOOST_REQUIRE(fixture.source.tablet_rewrite_running());

        // A later copy adopts a truncate. Only the applier ends an adopted truncate's mark,
        // in apply() or load_snapshot(), and the applier stopped, so the mark stays.
        fixture.source.replies = {fixture.reply(raft::index_t{8}, sender_truncate(raft::index_t{5}))};
        fixture.transfer(raft::index_t{6});
        BOOST_REQUIRE(fixture.source.tablet_rewrite_running());
    });
#endif
}

// Test: the prepare handler refuses to serve as a snapshot sender while its state machine
// applies a truncate between the drop and the store of the record, and the truncate counts
// as one more rewrite. A copy taken then would lack rows that the stored truncate record says still exist.
SEASTAR_TEST_CASE(test_prepare_refuses_while_the_sender_applies_a_truncate) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    fmt::print("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n");
    return make_ready_future<>();
#else
    return do_with_cql_env_thread([] (cql_test_env& env) {
        env.execute_cql("create keyspace ks_sc with replication = {'class': 'NetworkTopologyStrategy', "
                "'replication_factor': 1} and tablets = {'initial': 1} and consistency = 'global'").get();
        env.execute_cql("create table ks_sc.t (pk int primary key, v int)").get();
        const auto table = env.local_db().find_schema("ks_sc", "t")->id();
        const auto tablet = locator::global_tablet_id{table, locator::tablet_id(0)};
        const auto [gid, shard] = std::invoke([&] {
            const auto& tablet_map = env.local_db().get_token_metadata().tablets().get_tablet_map(table);
            return std::make_pair(tablet_map.get_tablet_raft_info(tablet.tablet).group_id,
                    tablet_map.get_tablet_info(tablet.tablet).replicas.front().shard);
        });
        const auto my_host = env.local_db().get_token_metadata().get_my_id();
        abort_source as;
        const auto prepare = [&] {
            return ser::groups_manager_rpc_verbs::send_prepare_snapshot_transfer(&env.get_messaging_service().local(),
                    my_host, netw::messaging_service::clock_type::now() + std::chrono::seconds(60), as,
                    raft::server_id(my_host.uuid()), tablet, gid, raft::index_t{1}).get();
        };
        const auto before = prepare();

        scoped_error_injection injection{"truncate_apply_before_record"};
        const auto waiters = [shard] {
            return smp::submit_to(shard, [] {
                return utils::get_local_injector().waiters("truncate_apply_before_record");
            }).get();
        };
        auto truncating = env.execute_cql("truncate ks_sc.t");
        // A truncate that ends before the pause must fail the test, not spin here forever.
        while (waiters() == 0 && !truncating.available()) {
            seastar::thread::yield();
        }
        BOOST_REQUIRE(!truncating.available());
        BOOST_REQUIRE_EXCEPTION(prepare(), std::exception,
                exception_predicate::message_contains("the tablet is being dropped or copied here"));

        smp::submit_to(shard, [] {
            utils::get_local_injector().receive_message("truncate_apply_before_record");
        }).get();
        truncating.get();
        BOOST_REQUIRE_EQUAL(prepare().tablet_rewrites_started, before.tablet_rewrites_started + 1);
    }, std::invoke([] {
        auto cfg = sc_replay_config();
        // The prepare RPC goes to this node's own messaging service, and TRUNCATE needs the
        // remote part of storage_proxy.
        cfg.ms_listen = true;
        cfg.need_remote_proxy = true;
        return cfg;
    }));
#endif
}

namespace {

// The services a real tablet_snapshot_transfer checks before a copy. check_can_transfer() is
// called directly: through the state machine, a check that passes goes on to a prepare RPC.
struct transfer_check_fixture {
    service::strong_consistency::raft_resize_tracker resize_tracker;
    service::strong_consistency::snapshot_transfer_context context;

    explicit transfer_check_fixture(cql_test_env& env)
        : context{.ms = env.get_messaging_service().local(), .db = env.local_db(),
                .features = env.get_feature_service().local(), .resize_tracker = resize_tracker,
                .streaming_sg = default_scheduling_group()} {
    }

    void check(table_id table, raft::group_id gid) {
        service::strong_consistency::tablet_snapshot_transfer transfer(context,
                locator::global_tablet_id{table, locator::tablet_id(0)}, gid);
        transfer.check_can_transfer();
    }
};

} // anonymous namespace

// Test: a transfer to the parent or a child of a resize is refused, and allowed again once
// the resize state is gone (SCYLLADB-2565). The copy does not carry the resize markers that
// system.raft_groups holds, see the FIXME at state_machine::transfer_snapshot().
SEASTAR_TEST_CASE(test_transfer_refuses_a_group_in_a_resize) {
    return do_with_cql_env_thread([] (cql_test_env& env) {
        env.execute_cql("create table ks.d (pk int primary key, v int)").get();
        const auto table = env.local_db().find_schema("ks", "d")->id();
        transfer_check_fixture fixture(env);
        const auto parent = make_group_id();
        const auto left_child = make_group_id();
        const auto right_child = make_group_id();
        // Also shows that the env has every feature the check needs.
        fixture.check(table, parent);

        fixture.resize_tracker.set_children(parent, {left_child, right_child});
        for (const auto gid : {parent, left_child, right_child}) {
            BOOST_REQUIRE_EXCEPTION(fixture.check(table, gid), std::runtime_error,
                    exception_predicate::message_contains(
                            fmt::format("group {}: a snapshot transfer to a group in a resize is not supported", gid)));
        }

        fixture.resize_tracker.erase_group(parent);
        fixture.resize_tracker.erase_group(left_child);
        fixture.resize_tracker.erase_group(right_child);
        for (const auto gid : {parent, left_child, right_child}) {
            fixture.check(table, gid);
        }
    }, sc_replay_config());
}

// Test: a transfer is refused while the FILE_STREAM cluster feature is off (SCYLLADB-2565). The
// copy uses tablet file streaming and has no fallback to mutation-based streaming.
// test_transfer_refused_without_file_streaming in test/cluster covers enable_file_stream.
SEASTAR_TEST_CASE(test_transfer_refuses_without_the_file_stream_feature) {
    auto cfg = sc_replay_config();
    cfg.disabled_features = {"FILE_STREAM"};
    return do_with_cql_env_thread([] (cql_test_env& env) {
        BOOST_REQUIRE(!env.get_feature_service().local().file_stream);
        env.execute_cql("create table ks.d (pk int primary key, v int)").get();
        transfer_check_fixture fixture(env);
        const auto gid = make_group_id();
        BOOST_REQUIRE_EXCEPTION(fixture.check(env.local_db().find_schema("ks", "d")->id(), gid), std::runtime_error,
                exception_predicate::message_contains(fmt::format("group {}: snapshot transfer copies the tablet "
                        "with file streaming, which needs the FILE_STREAM cluster feature", gid)));
    }, cfg);
}

// Test: a transfer of a tablet of a strongly consistent table on object storage is refused
// (SCYLLADB-2565). Its copy would use CLONE_SSTABLE, whose handlers the end of the stream does
// not wait for, so a clone could land after the transfer ended.
//
// The endpoint is never contacted: nothing is written to the table, so nothing is flushed.
SEASTAR_TEST_CASE(test_transfer_refuses_a_table_on_object_storage) {
    auto cfg = sc_replay_config();
    const db::object_storage_endpoint_param endpoint("127.0.0.1",
            s3::endpoint_config{.port = 9, .use_https = false, .region = "local"});
    cfg.db_config->object_storage_endpoints({endpoint});
    // Allows on_s3 next to the env's ks on local storage, which restrict_mixed_storage_clusters
    // refuses by default.
    cfg.db_config->restrict_mixed_storage_clusters(db::tri_mode_restriction_t::mode::FALSE);
    return do_with_cql_env_thread([endpoint] (cql_test_env& env) {
        env.execute_cql(fmt::format("create keyspace on_s3 with replication = "
                "{{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} and consistency = 'global' "
                "and storage = {{'type': 'S3', 'endpoint': '{}', 'bucket': 'unused'}}", endpoint.key())).get();
        env.execute_cql("create table on_s3.d (pk int primary key, v int)").get();
        env.execute_cql("create keyspace on_disk with replication = "
                "{'class': 'NetworkTopologyStrategy', 'replication_factor': 1} and consistency = 'global'").get();
        env.execute_cql("create table on_disk.d (pk int primary key, v int)").get();
        transfer_check_fixture fixture(env);
        const auto gid = make_group_id();

        // The same check passes for a table on local storage.
        fixture.check(env.local_db().find_schema("on_disk", "d")->id(), gid);
        BOOST_REQUIRE_EXCEPTION(fixture.check(env.local_db().find_schema("on_s3", "d")->id(), gid), std::runtime_error,
                exception_predicate::message_contains(
                        fmt::format("group {}: snapshot transfer of a table on object storage is not supported", gid)));
    }, cfg);
}

BOOST_AUTO_TEST_SUITE_END()
