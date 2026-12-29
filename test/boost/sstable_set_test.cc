/*
 * Copyright (C) 2021-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */


#undef SEASTAR_TESTING_MAIN
#include <seastar/testing/test_case.hh>
#include <seastar/core/abort_source.hh>
#include <seastar/core/loop.hh>
#include <seastar/core/metrics_api.hh>

#include <fmt/ranges.h>
#include "db/config.hh"
#include "locator/tablets.hh"
#include "replica/tablets.hh"
#include "sstables/sstable_set_impl.hh"
#include "sstables/shared_sstable.hh"
#include "sstables/sstable_set.hh"
#include "sstables/sstables.hh"
#include "sstable_test.hh"
#include "test/lib/cql_test_env.hh"
#include "test/lib/eventually.hh"
#include "test/lib/random_utils.hh"
#include "test/lib/simple_schema.hh"
#include "test/lib/sstable_utils.hh"
#include "utils/error_injection.hh"
#include "readers/from_mutations.hh"
#include "service/storage_service.hh"

BOOST_AUTO_TEST_SUITE(sstable_set_test)

using namespace sstables;

static sstables::sstable_set make_sstable_set(schema_ptr schema, lw_shared_ptr<sstable_list> all = {}) {
    auto ret = sstables::sstable_set(std::make_unique<partitioned_sstable_set>(schema));
    for (auto& sst : *all) {
        ret.insert(sst);
    }
    return ret;
}

SEASTAR_TEST_CASE(test_sstables_sstable_set_read_modify_write) {
    return test_env::do_with_async([] (test_env& env) {
        simple_schema ss;
        auto s = ss.schema();

        auto pk = tests::generate_partition_key(s);
        auto mut = mutation(s, pk);
        ss.add_row(mut, ss.make_ckey(0), "val");

        auto mr = make_mutation_reader_from_mutations(s, env.make_reader_permit(), mut);
        sstable_writer_config cfg = env.manager().configure_writer("");
        auto sst1 = make_sstable_easy(env, std::move(mr), cfg);

        auto ss1 = make_lw_shared<sstables::sstable_set>(make_sstable_set(ss.schema(), make_lw_shared<sstable_list>({sst1})));
        BOOST_REQUIRE_EQUAL(ss1->all()->size(), 1);

        // Test that a random sstable_origin is stored and retrieved properly.
        mr = make_mutation_reader_from_mutations(s, env.make_reader_permit(), mut);
        auto sst2 = make_sstable_easy(env, std::move(mr), cfg);

        auto ss2 = make_lw_shared<sstables::sstable_set>(*ss1);
        ss2->insert(sst2);
        BOOST_REQUIRE_EQUAL(ss2->all()->size(), 2);
        BOOST_REQUIRE_EQUAL(ss1->all()->size(), 1);
    });
}

SEASTAR_TEST_CASE(test_time_series_sstable_set_read_modify_write) {
    return test_env::do_with_async([] (test_env& env) {
        simple_schema ss;
        auto s = ss.schema();

        auto pk = tests::generate_partition_key(s);
        auto mut = mutation(s, pk);
        ss.add_row(mut, ss.make_ckey(0), "val");
        sstable_writer_config cfg = env.manager().configure_writer("");

        auto mr = make_mutation_reader_from_mutations(s, env.make_reader_permit(), mut);
        auto sst1 = make_sstable_easy(env, std::move(mr), cfg);

        auto ss1 = make_lw_shared<time_series_sstable_set>(ss.schema(), true);
        ss1->insert(sst1);
        BOOST_REQUIRE_EQUAL(ss1->all()->size(), 1);

        // Test that a random sstable_origin is stored and retrieved properly.
        mr = make_mutation_reader_from_mutations(s, env.make_reader_permit(), mut);
        auto sst2 = make_sstable_easy(env, std::move(mr), cfg);

        auto ss2 = make_lw_shared<time_series_sstable_set>(*ss1);
        ss2->insert(sst2);
        BOOST_REQUIRE_EQUAL(ss2->all()->size(), 2);
        BOOST_REQUIRE_EQUAL(ss1->all()->size(), 1);

        std::set<sstables::shared_sstable> in_set;
        ss2->for_each_sstable_gently_until([&] (sstables::shared_sstable sst) {
            in_set.insert(sst);
            return make_ready_future<stop_iteration>(false);
        }).get();
        BOOST_REQUIRE(in_set == std::set<sstables::shared_sstable>({sst1, sst2}));

        auto lookup_sst = [&] (sstables::shared_sstable sst) {
            bool found = false;
            ss2->for_each_sstable_gently_until([&] (sstables::shared_sstable cur) {
                found = (cur == sst);
                return make_ready_future<stop_iteration>(found);
            }).get();
            return found;
        };
        BOOST_REQUIRE(lookup_sst(sst1));
        BOOST_REQUIRE(lookup_sst(sst2));
    });
}

SEASTAR_TEST_CASE(test_time_series_sstable_set_bytes_on_disk) {
    return test_env::do_with_async([] (test_env& env) {
        simple_schema ss;
        auto s = ss.schema();

        auto pk = tests::generate_partition_key(s);
        auto mut = mutation(s, pk);
        ss.add_row(mut, ss.make_ckey(0), "val");
        sstable_writer_config cfg = env.manager().configure_writer("");

        auto mr = make_mutation_reader_from_mutations(s, env.make_reader_permit(), mut);
        auto sst1 = make_sstable_easy(env, std::move(mr), cfg);
        auto size1 = sst1->bytes_on_disk();

        auto ss1 = make_lw_shared<sstable_set>(std::make_unique<time_series_sstable_set>(ss.schema(), true));
        ss1->insert(sst1);
        BOOST_REQUIRE_EQUAL(ss1->bytes_on_disk(), size1);

        // Test that a random sstable_origin is stored and retrieved properly.
        mr = make_mutation_reader_from_mutations(s, env.make_reader_permit(), mut);
        auto sst2 = make_sstable_easy(env, std::move(mr), cfg);
        auto size2 = sst2->bytes_on_disk();

        auto ss2 = make_lw_shared<sstable_set>(*ss1);
        BOOST_REQUIRE_EQUAL(ss2->bytes_on_disk(), ss1->bytes_on_disk());
        ss2->insert(sst2);
        BOOST_REQUIRE_EQUAL(ss2->bytes_on_disk(), size1 + size2);

        std::vector<lw_shared_ptr<sstable_set>> sets = {ss1, ss2};
        auto sst_set = make_lw_shared<sstable_set>(std::make_unique<compound_sstable_set>(s, std::move(sets)));
        BOOST_REQUIRE_EQUAL(sst_set->bytes_on_disk(), ss1->bytes_on_disk() + ss2->bytes_on_disk());
    });
}

// A partition range read from a time_series_sstable_set must select the sstables by token,
// like partitioned_sstable_set does, rather than all of them: otherwise a scan, or a
// compaction, of an sstable run opens all of its fragments at once.
SEASTAR_TEST_CASE(test_time_series_sstable_set_selects_run_fragments_by_token) {
    return test_env::do_with_async([] (test_env& env) {
        simple_schema ss;
        auto s = ss.schema();

        auto pks = tests::generate_partition_keys(4, s);
        sstable_writer_config cfg = env.manager().configure_writer("");
        auto run = sstables::run_id::create_random_id();

        // A run of one fragment per partition.
        std::vector<shared_sstable> fragments;
        for (auto& pk : pks) {
            auto mut = mutation(s, pk);
            ss.add_row(mut, ss.make_ckey(0), "val");
            auto sst = make_sstable_easy(env, make_mutation_reader_from_mutations(s, env.make_reader_permit(), std::move(mut)), cfg);
            sstables::test(sst).set_run_identifier(run);
            fragments.push_back(std::move(sst));
        }

        auto set = sstable_set(std::make_unique<time_series_sstable_set>(s, true));
        for (auto& sst : fragments) {
            BOOST_REQUIRE(set.insert(sst));
        }
        // Inserting an sstable already in the set doesn't add it again.
        BOOST_REQUIRE(!set.insert(fragments[0]));
        BOOST_REQUIRE_EQUAL(set.size(), fragments.size());

        auto runs = set.all_sstable_runs();
        BOOST_REQUIRE_EQUAL(runs.size(), 1);
        BOOST_REQUIRE_EQUAL(runs.front()->all().size(), fragments.size());

        for (size_t i = 0; i < pks.size(); i++) {
            auto selected = set.select(dht::partition_range::make_singular(pks[i]));
            BOOST_REQUIRE(selected == std::vector<shared_sstable>({fragments[i]}));
        }

        auto selector = set.make_incremental_selector();
        for (size_t i = 0; i < pks.size(); i++) {
            auto selection = selector.select(dht::ring_position_view(pks[i]));
            BOOST_REQUIRE(selection.sstables == std::vector<shared_sstable>({fragments[i]}));
        }

        // A clone selects the same, and is independent of the set it was cloned from.
        auto clone = make_lw_shared<sstable_set>(set);
        BOOST_REQUIRE(set.erase(fragments[0]));
        BOOST_REQUIRE(set.select(dht::partition_range::make_singular(pks[0])).empty());
        BOOST_REQUIRE(clone->select(dht::partition_range::make_singular(pks[0])) == std::vector<shared_sstable>({fragments[0]}));
        BOOST_REQUIRE_EQUAL(set.size(), fragments.size() - 1);
        BOOST_REQUIRE_EQUAL(clone->size(), fragments.size());

        // A scan still reads every partition.
        auto reader = clone->make_range_sstable_reader(s, env.make_reader_permit(), query::full_partition_range, s->full_slice(),
                nullptr, ::streamed_mutation::forwarding::no, ::mutation_reader::forwarding::no);
        auto close_reader = deferred_close(reader);
        for (auto& pk : pks) {
            auto mopt = read_mutation_from_mutation_reader(reader).get();
            BOOST_REQUIRE(mopt && mopt->decorated_key().equal(*s, pk));
        }
        BOOST_REQUIRE(!read_mutation_from_mutation_reader(reader).get());
    });
}

SEASTAR_TEST_CASE(test_partitioned_sstable_set_bytes_on_disk) {
    return test_env::do_with_async([] (test_env& env) {
        simple_schema ss;
        auto s = ss.schema();

        auto pk = tests::generate_partition_key(s);
        auto mut = mutation(s, pk);
        ss.add_row(mut, ss.make_ckey(0), "val");
        sstable_writer_config cfg = env.manager().configure_writer("");

        auto mr = make_mutation_reader_from_mutations(s, env.make_reader_permit(), mut);
        auto sst1 = make_sstable_easy(env, std::move(mr), cfg);
        auto size1 = sst1->bytes_on_disk();

        auto ss1 = make_lw_shared<sstable_set>(std::make_unique<partitioned_sstable_set>(ss.schema()));
        ss1->insert(sst1);
        BOOST_REQUIRE_EQUAL(ss1->bytes_on_disk(), size1);

        // Test that a random sstable_origin is stored and retrieved properly.
        mr = make_mutation_reader_from_mutations(s, env.make_reader_permit(), mut);
        auto sst2 = make_sstable_easy(env, std::move(mr), cfg);
        auto size2 = sst2->bytes_on_disk();

        auto ss2 = make_lw_shared<sstable_set>(*ss1);
        BOOST_REQUIRE_EQUAL(ss2->bytes_on_disk(), ss1->bytes_on_disk());
        ss2->insert(sst2);
        BOOST_REQUIRE_EQUAL(ss2->bytes_on_disk(), size1 + size2);

        std::vector<lw_shared_ptr<sstable_set>> sets = {ss1, ss2};
        auto sst_set = make_lw_shared<sstable_set>(std::make_unique<compound_sstable_set>(s, std::move(sets)));
        BOOST_REQUIRE_EQUAL(sst_set->bytes_on_disk(), ss1->bytes_on_disk() + ss2->bytes_on_disk());
    });
}

// Sstables which share a run identifier but overlap are kept in separate runs, and inserting
// them into one set mustn't change their run identifier, by which other sets index them.
SEASTAR_TEST_CASE(test_partitioned_sstable_set_overlapping_sstables_of_one_run) {
    return test_env::do_with_async([] (test_env& env) {
        simple_schema ss;
        auto s = ss.schema();

        auto pk = tests::generate_partition_key(s);
        auto mut = mutation(s, pk);
        ss.add_row(mut, ss.make_ckey(0), "val");
        sstable_writer_config cfg = env.manager().configure_writer("");
        auto sst1 = make_sstable_easy(env, make_mutation_reader_from_mutations(s, env.make_reader_permit(), mut), cfg);
        auto sst2 = make_sstable_easy(env, make_mutation_reader_from_mutations(s, env.make_reader_permit(), mut), cfg);
        auto run = run_id::create_random_id();
        sstables::test(sst1).set_run_identifier(run);
        sstables::test(sst2).set_run_identifier(run);

        auto set1 = make_sstable_set(s, make_lw_shared<sstable_list>({sst2}));
        auto set2 = make_sstable_set(s, make_lw_shared<sstable_list>({sst1, sst2}));
        BOOST_REQUIRE_EQUAL(sst1->run_identifier(), run);
        BOOST_REQUIRE_EQUAL(sst2->run_identifier(), run);
        auto runs = set2.all_sstable_runs();
        BOOST_REQUIRE_EQUAL(runs.size(), 2);
        for (auto& r : runs) {
            BOOST_REQUIRE_EQUAL(r->all().size(), 1);
            BOOST_REQUIRE_EQUAL(r->run_identifier(), run);
        }

        set1.erase(sst2);
        BOOST_REQUIRE(set1.all_sstable_runs().empty());

        set2.erase(sst2);
        runs = set2.all_sstable_runs();
        BOOST_REQUIRE_EQUAL(runs.size(), 1);
        BOOST_REQUIRE(runs.front()->contains(sst1));
    });
}

SEASTAR_TEST_CASE(test_tablet_sstable_set_copy_ctor) {
    // enable tablets, to get access to tablet_storage_group_manager
    cql_test_config cfg;
    cfg.db_config->tablets_mode_for_new_keyspaces(db::tablets_mode_t::mode::enabled);

    return do_with_cql_env_thread([&](cql_test_env& env) {
        env.execute_cql("CREATE KEYSPACE test_tablet_sstable_set_copy_ctor"
                " WITH REPLICATION = {'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1};").get();
        env.execute_cql("CREATE TABLE test_tablet_sstable_set_copy_ctor.test (pk int PRIMARY KEY);").get();
        for (int i = 0; i < 10; i++) {
            env.execute_cql(fmt::format("INSERT INTO test_tablet_sstable_set_copy_ctor.test (pk) VALUES ({})", i)).get();
        }
        auto& cf = env.local_db().find_column_family("test_tablet_sstable_set_copy_ctor", "test");
        auto& sgm = column_family_test::get_storage_group_manager(cf);
        sgm->split_all_storage_groups(tasks::make_empty_task_info()).get();

        auto tablet_sstable_set = replica::make_tablet_sstable_set(cf.schema(), *sgm.get(), locator::tablet_map(8));
        auto tablet_sstable_set_copy = *tablet_sstable_set.get();
        BOOST_REQUIRE(*tablet_sstable_set->all() == *tablet_sstable_set_copy.all());
        BOOST_REQUIRE_EQUAL(tablet_sstable_set->size(), tablet_sstable_set_copy.size());
        BOOST_REQUIRE_EQUAL(tablet_sstable_set->bytes_on_disk(), tablet_sstable_set_copy.bytes_on_disk());

    }, std::move(cfg));
}

SEASTAR_TEST_CASE(test_split_compaction_group_inherits_tombstone_gc_enabled) {
    // enable tablets, to get access to tablet_storage_group_manager
    cql_test_config cfg;
    cfg.db_config->tablets_mode_for_new_keyspaces(db::tablets_mode_t::mode::enabled);

    return do_with_cql_env_thread([&](cql_test_env& env) {
        env.execute_cql("CREATE KEYSPACE test_split_compaction_group_inherits_tombstone_gc_enabled"
                " WITH REPLICATION = {'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1};").get();
        env.execute_cql("CREATE TABLE test_split_compaction_group_inherits_tombstone_gc_enabled.test (pk int PRIMARY KEY);").get();
        for (int i = 0; i < 10; i++) {
            env.execute_cql(fmt::format("INSERT INTO test_split_compaction_group_inherits_tombstone_gc_enabled.test (pk) VALUES ({})", i)).get();
        }
        auto& cf = env.local_db().find_column_family("test_split_compaction_group_inherits_tombstone_gc_enabled", "test");
        auto& sgm = column_family_test::get_storage_group_manager(cf);

        // SCYLLADB-3773: Simulate a pending replica mid-migration: tombstone GC must stay disabled so
        // regular compaction on split-ready groups can't resurrect data still being streamed in.
        sgm->for_each_storage_group([] (size_t, replica::storage_group& sg) {
            sg.main_compaction_group()->set_tombstone_gc_enabled(false);
        });

        sgm->split_all_storage_groups(tasks::make_empty_task_info()).get();

        bool checked_any = false;
        sgm->for_each_storage_group([&checked_any] (size_t, replica::storage_group& sg) {
            for (auto& cg : sg.split_ready_compaction_groups()) {
                checked_any = true;
                BOOST_REQUIRE(!cg->tombstone_gc_enabled());
            }
        });
        BOOST_REQUIRE(checked_any);
    }, std::move(cfg));
}

// Drives the incremental selector across the ring and checks, at every
// position, that the selection holds the sstables covering the position, and
// that the range the selector reports the selection for contains the position.
SEASTAR_TEST_CASE(test_partitioned_sstable_set_incremental_selector_randomized) {
    return test_env::do_with_async([] (test_env& env) {
        simple_schema ss;
        auto s = ss.schema();
        // Ring-ordered, so that an sstable can be given a range of them.
        const auto keys = tests::generate_partition_keys(16, s);

        auto make_sstable = [&] (size_t first, size_t last) {
            auto sst = env.make_sstable(s);
            sstables::test(sst).set_values(keys[first].key(), keys[last].key(), {});
            return sst;
        };

        auto& rnd = tests::random::gen();

        for (unsigned iteration = 0; iteration < 100; iteration++) {
            auto set = sstables::sstable_set(std::make_unique<partitioned_sstable_set>(s));
            std::vector<shared_sstable> ssts;
            auto count = std::uniform_int_distribution<size_t>(0, 12)(rnd);
            for (size_t i = 0; i < count; i++) {
                auto first = std::uniform_int_distribution<size_t>(0, keys.size() - 1)(rnd);
                auto last = std::uniform_int_distribution<size_t>(first, keys.size() - 1)(rnd);
                auto sst = make_sstable(first, last);
                ssts.push_back(sst);
                set.insert(sst);
            }

            // The positions of interest across the ring, in order: the
            // minimum, then for every key the token before its keys, the key
            // itself and the position after it, then the maximum.
            std::vector<dht::ring_position> positions;
            positions.push_back(dht::ring_position::min());
            for (auto& key : keys) {
                positions.push_back(dht::ring_position::starting_at(key.token()));
                positions.push_back(dht::ring_position(key));
                positions.push_back(dht::ring_position::ending_at(key.token()));
            }
            positions.push_back(dht::ring_position::max());

            // Half of the iterations walk every position, the other half
            // jump over some of them: the selection is only advanced forward,
            // but the caller may skip positions, which is how sstables whose
            // range is already behind reach the selection.
            if (iteration % 2) {
                std::vector<dht::ring_position> jumps;
                for (size_t i = 0; i < positions.size(); i++) {
                    if (i == 0 || std::uniform_int_distribution<int>(0, 2)(rnd) == 0) {
                        jumps.push_back(positions[i]);
                    }
                }
                positions = std::move(jumps);
            }

            auto selector = set.make_incremental_selector();
            for (auto& position : positions) {
                auto pos = dht::ring_position_view(position);
                auto selection = selector.select(pos);
                // The sstables covering the position, which the index knows by
                // token, so the position's key doesn't take part.
                std::unordered_set<shared_sstable> expected;
                for (auto& sst : ssts) {
                    if (sst->get_first_decorated_key().token() <= position.token()
                            && position.token() <= sst->get_last_decorated_key().token()) {
                        expected.insert(sst);
                    }
                }
                std::unordered_set<shared_sstable> selected(selection.sstables.begin(), selection.sstables.end());
                if (selected != expected) {
                    BOOST_FAIL(fmt::format("iteration {}: at {} selected {} sstables, expected {}",
                            iteration, position, selected.size(), expected.size()));
                }
                // The selector must not report a position it has already passed.
                BOOST_REQUIRE(dht::ring_position_tri_compare(*s, selection.next_position, pos) > 0
                        || selection.next_position.is_max());
            }
        }
    });
}

SEASTAR_TEST_CASE(test_split_compaction_group_inherits_counter_id) {
    cql_test_config cfg;
    cfg.db_config->tablets_mode_for_new_keyspaces(db::tablets_mode_t::mode::enabled);

    return do_with_cql_env_thread([&](cql_test_env& env) {
        env.execute_cql("CREATE KEYSPACE test_split_compaction_group_inherits_counter_id"
                " WITH REPLICATION = {'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1};").get();
        env.execute_cql("CREATE TABLE test_split_compaction_group_inherits_counter_id.test (pk int PRIMARY KEY);").get();
        auto& cf = env.local_db().find_column_family("test_split_compaction_group_inherits_counter_id", "test");
        auto& sgm = column_family_test::get_storage_group_manager(cf);

        // Split-ready groups appear outside of any effective_replication_map update, so they
        // must take the counter id of the group they split from.
        const counter_id cid(utils::make_random_uuid());
        sgm->for_each_storage_group([&] (size_t, replica::storage_group& sg) {
            sg.main_compaction_group()->set_counter_id(cid);
        });

        sgm->split_all_storage_groups(tasks::make_empty_task_info()).get();

        bool checked_any = false;
        sgm->for_each_storage_group([&] (size_t, replica::storage_group& sg) {
            for (auto& cg : sg.split_ready_compaction_groups()) {
                checked_any = true;
                BOOST_REQUIRE(cg->get_counter_id() == cid);
            }
        });
        BOOST_REQUIRE(checked_any);
    }, std::move(cfg));
}

SEASTAR_TEST_CASE(test_sstable_set_fast_forward_by_cache_reader_simulation) {
    return test_env::do_with_async([] (test_env& env) {
        simple_schema ss;
        auto s = ss.schema();

        auto pks = tests::generate_partition_keys(6, s);
        std::vector<mutation> muts;
        for (auto pk : pks) {
            auto mut = mutation(s, pk);
            ss.add_row(mut, ss.make_ckey(0), "val");
            muts.push_back(std::move(mut));
        }

        sstable_writer_config cfg = env.manager().configure_writer("");

        std::vector<sstables::shared_sstable> ssts;

        {
            auto mr = make_mutation_reader_from_mutations(s, env.make_reader_permit(), {muts[0], muts[1], muts[2]});
            auto sst = make_sstable_easy(env, std::move(mr), cfg);
            testlog.info("sstable [{}, {}]", sst->get_first_decorated_key().token(), sst->get_last_decorated_key().token());
            ssts.push_back(std::move(sst));
        }

        {
            auto mr = make_mutation_reader_from_mutations(s, env.make_reader_permit(), {muts[4], muts[5]});
            auto sst = make_sstable_easy(env, std::move(mr), cfg);
            testlog.info("sstable [{}, {}]", sst->get_first_decorated_key().token(), sst->get_last_decorated_key().token());
            ssts.push_back(std::move(sst));
        }
        auto set = make_lw_shared<sstable_set>(std::make_unique<partitioned_sstable_set>(ss.schema()));
        for (auto& sst : ssts) {
            set->insert(sst);
        }

        // simulation of full scan on range [0, 5]
        // cache reader fetches [0, 1] -> next [4]
        // [2] consumed from cache
        // fast forward to [3, 5]

        auto first_range = dht::partition_range::make({pks[0]}, {pks[1]});
        auto reader = set->make_range_sstable_reader(s, env.make_reader_permit(),
                                                     first_range,
                                                     s->full_slice(),
                                                     nullptr,
                                                     ::streamed_mutation::forwarding::no,
                                                     ::mutation_reader::forwarding::yes);
        auto close_r = deferred_close(reader);

        auto mopt = read_mutation_from_mutation_reader(reader).get();
        BOOST_REQUIRE(mopt && mopt->decorated_key().equal(*s, pks[0]));

        mopt = read_mutation_from_mutation_reader(reader).get();
        BOOST_REQUIRE(mopt && mopt->decorated_key().equal(*s, pks[1]));

        auto second_range = dht::partition_range::make({pks[3]}, {pks[5]});

        reader.fast_forward_to(second_range).get();

        mopt = read_mutation_from_mutation_reader(reader).get();
        BOOST_REQUIRE(mopt && mopt->decorated_key().equal(*s, pks[4]));

        mopt = read_mutation_from_mutation_reader(reader).get();
        BOOST_REQUIRE(mopt && mopt->decorated_key().equal(*s, pks[5]));
        // EOS
        BOOST_REQUIRE(!read_mutation_from_mutation_reader(reader).get());
    });
}

static future<> guarantee_all_tablet_replicas_on_shard0(cql_test_env& env) {
    auto& ss = env.get_storage_service().local();
    auto& stm = env.shared_token_metadata().local();
    auto my_host_id = ss.get_token_metadata_ptr()->get_topology().my_host_id();

    co_await ss.set_tablet_balancing_enabled(false);
    co_await stm.mutate_token_metadata([&] (locator::token_metadata& tm) -> future<> {
        tm.update_topology(my_host_id, locator::endpoint_dc_rack::default_location, locator::node::state::normal, 1);
        return make_ready_future<>();
    });
}

// Run in a seastar thread.
static void mutate_tablet_map(cql_test_env& env,
                              table_id table,
                              seastar::noncopyable_function<future<>(locator::tablet_map&)> updater) {
    seastar::abort_source as;
    auto guard = env.get_raft_group0_client().start_operation(as).get();
    auto& stm = env.shared_token_metadata().local();
    stm.mutate_token_metadata([table, updater = std::move(updater)] (auto& tm) mutable -> future<> {
        return tm.tablets().mutate_tablet_map_async(table, std::move(updater));
    }).get();
    save_tablet_metadata(env.local_db(), stm.get()->tablets(), guard.write_timestamp()).get();
    env.get_storage_service().local().update_tablet_metadata({}).get();
}

SEASTAR_TEST_CASE(test_tablet_sstable_set_fast_forward_across_tablet_ranges) {
    // enable tablets, to get access to tablet_storage_group_manager
    cql_test_config cfg;
    cfg.db_config->tablets_mode_for_new_keyspaces(db::tablets_mode_t::mode::enabled);

    return do_with_cql_env_thread([&](cql_test_env& env) {
        guarantee_all_tablet_replicas_on_shard0(env).get();

        env.execute_cql("CREATE KEYSPACE test_tablet_sstable_set"
                        " WITH REPLICATION = {'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1} AND TABLETS = {'enabled': true, 'initial': 2};").get();
        env.execute_cql("CREATE TABLE test_tablet_sstable_set.test (pk int PRIMARY KEY)").get();

        auto& table = env.local_db().find_column_family("test_tablet_sstable_set", "test");
        auto s = table.schema();
        auto& sgm = column_family_test::get_storage_group_manager(table);
        auto erm = table.get_effective_replication_map();
        auto& tmap = erm->get_token_metadata().tablets().get_tablet_map(s->id());

        std::unordered_map<locator::tablet_id, std::vector<dht::decorated_key>> keys_per_tablet;

        table.disable_auto_compaction().get();
        for (int i = 0; i < 10
                || keys_per_tablet.size() < 2
                || keys_per_tablet.at(locator::tablet_id(0)).size() < 2
                || keys_per_tablet.at(locator::tablet_id(1)).size() < 2;
                i++) {
            auto val = tests::random::get_int<int32_t>();
            env.execute_cql(fmt::format("INSERT INTO test_tablet_sstable_set.test (pk) VALUES ({})", val)).get();
            auto key = dht::decorate_key(*s, partition_key::from_singular(*s, val));
            keys_per_tablet[tmap.get_tablet_id(key.token())].push_back(key);
            // produces single-partition sstables, to stress incremental selector.
            table.flush().get();
        }

        for (auto& [_, keys] : keys_per_tablet) {
            auto cmp = dht::decorated_key::less_comparator(s);
            std::ranges::sort(keys, cmp);
        }

        auto set = replica::make_tablet_sstable_set(s, *sgm.get(), tmap);

        utils::get_local_injector().enable("enable_read_debug_log");
        testlog.info("first tablet range: {}: keys={}", tmap.get_token_range(locator::tablet_id(0)), keys_per_tablet.at(locator::tablet_id(0)).size());
        testlog.info("second tablet range: {}: keys={}", tmap.get_token_range(locator::tablet_id(1)), keys_per_tablet.at(locator::tablet_id(1)).size());

        auto& keys_for_first_tablet = keys_per_tablet.at(locator::tablet_id(0));
        auto& keys_for_second_tablet = keys_per_tablet.at(locator::tablet_id(1));

        auto create_reader = [&] (const dht::partition_range& range) {
            return set->make_range_sstable_reader(s, make_reader_permit(env),
                                           range,
                                           s->full_slice(),
                                           nullptr,
                                           ::streamed_mutation::forwarding::no,
                                           ::mutation_reader::forwarding::yes);
        };

        auto read_and_check = [&] (auto& reader, const dht::decorated_key& expected) {
            auto mopt = read_mutation_from_mutation_reader(reader).get();
            BOOST_REQUIRE(mopt);
            if (!mopt->decorated_key().equal(*s, expected)) {
                testlog.error("Expected key: {}, got {}", expected, mopt->decorated_key());
            }
            BOOST_REQUIRE(mopt->decorated_key().equal(*s, expected));
        };
        auto end_of_stream_check = [&] (auto& reader) {
            BOOST_REQUIRE(!read_mutation_from_mutation_reader(reader).get());
        };

        // simulation of full scan on tablet ranges
        // cache reader fetches range of first tablet
        // fast forward to range of second tablet
        {
            auto first_range = dht::partition_range::make({keys_for_first_tablet.front()}, {keys_for_first_tablet.back()});
            auto reader = create_reader(first_range);
            auto close_r = deferred_close(reader);

            for (auto& k : keys_for_first_tablet) {
                read_and_check(reader, k);
            }

            auto second_range = dht::partition_range::make({keys_for_second_tablet.front()}, {keys_for_second_tablet.back()});
            reader.fast_forward_to(second_range).get();

            for (auto& k: keys_for_second_tablet) {
                read_and_check(reader, k);
            }
            end_of_stream_check(reader);
        }

        // verify that fast forward will be able to create reader when the new range goes across tablet boundaries.
        {
            auto first_range = dht::partition_range::make({keys_for_first_tablet[0]}, {keys_for_first_tablet[0]});
            auto reader = create_reader(first_range);
            auto close_r = deferred_close(reader);

            for (auto& k : std::span{keys_for_first_tablet.begin(), 1}) {
                read_and_check(reader, k);
            }

            auto second_range = dht::partition_range::make({keys_for_first_tablet[1]}, {keys_for_second_tablet.back()});
            reader.fast_forward_to(second_range).get();

            for (auto& k : std::span{keys_for_first_tablet.begin() + 1, keys_for_first_tablet.size() - 1}) {
                read_and_check(reader, k);
            }
            for (auto& k: keys_for_second_tablet) {
                read_and_check(reader, k);
            }
            end_of_stream_check(reader);
        }

        // Reproduces a scenario of range scan where fast forward will overlap with next position returned by selector
        // full scan: [0, 20]
        // 1) cache reader emits [0, 10) (position 10 is cached)
        // 2) incremental selector returns 0 sstables, next position of 16 (the start of a sstable)
        // 3) fast forward to range [14, 20]
        // fast forward might expect new range to be after next position (16), but [14, 20] is before and overlaps with next position.
        // the incremental selector must be called also when new range overlaps with next position. otherwise, there's chance of
        // missing data.
        {
            auto first_token = tmap.get_first_token(locator::tablet_id(0));
            auto first_range = dht::partition_range::make({dht::ring_position::starting_at(first_token)},
                                                          {dht::ring_position::ending_at(first_token)});
            auto reader = create_reader(first_range);
            auto close_r = deferred_close(reader);

            end_of_stream_check(reader);

            auto& keys_for_second_tablet = keys_per_tablet.at(locator::tablet_id(1));
            auto second_range = dht::partition_range::make({dht::ring_position::starting_at(dht::next_token(first_token))},
                                                           {keys_for_second_tablet.back()});

            reader.fast_forward_to(second_range).get();

            for (auto& k : keys_for_first_tablet) {
                read_and_check(reader, k);
            }
            for (auto& k: keys_for_second_tablet) {
                read_and_check(reader, k);
            }
            end_of_stream_check(reader);
        }

    }, std::move(cfg));
}

// Reproduces a bug where fast forward returns no sstable readers although the
// new range has sstables:
// 1) the test creates a reader on the range of the 1st tablet, which is empty,
//    so the reader selector returns no sstable readers to the merging reader
//    and advances the selector position (`incremental_reader_selector::_selector_position`)
//    to the 1st token of the 2nd tablet (see `tablet_incremental_selector::find_lowest_next_token`),
//    which is empty too
// 2) the test then fast forwards the reader to the range of the 3rd tablet,
//    which has sstables
// 3) as part of the fast-forward call, the reader selector scans for sstables
//    from the current selector position, finds none in the 2nd tablet and
//    advances the selector position to the 1st token of the 3rd tablet
// `incremental_reader_selector::fast_forward_to` used to restrict `create_new_readers`
// by the new range's start position. The scan stopped as soon as the selector
// position moved past it and returned no readers to the merging reader (`mutation_reader_merger`).
// The merging reader cannot recover from that, as it never creates new readers
// if it has none in its cache, so it reported end of stream and missed the 3rd
// tablet's data.
SEASTAR_TEST_CASE(test_tablet_sstable_set_fast_forward_across_empty_tablet) {
    // enable tablets, to get access to tablet_storage_group_manager
    cql_test_config cfg;
    cfg.db_config->tablets_mode_for_new_keyspaces(db::tablets_mode_t::mode::enabled);

    return do_with_cql_env_thread([&](cql_test_env& env) {
        guarantee_all_tablet_replicas_on_shard0(env).get();

        env.execute_cql("CREATE KEYSPACE test_tablet_sstable_set_empty_tablet"
                        " WITH REPLICATION = {'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1} AND TABLETS = {'enabled': true, 'initial': 4};").get();
        env.execute_cql("CREATE TABLE test_tablet_sstable_set_empty_tablet.test (pk int PRIMARY KEY)").get();

        auto& table = env.local_db().find_column_family("test_tablet_sstable_set_empty_tablet", "test");
        auto s = table.schema();
        auto& sgm = column_family_test::get_storage_group_manager(table);
        auto erm = table.get_effective_replication_map();
        auto& tmap = erm->get_token_metadata().tablets().get_tablet_map(s->id());

        // Populate the third tablet only, leaving the first two empty.
        const auto populated_tablet = locator::tablet_id(2);
        std::optional<dht::decorated_key> key;
        for (int val = 0; !key; val++) {
            auto dk = dht::decorate_key(*s, partition_key::from_singular(*s, val));
            if (tmap.get_tablet_id(dk.token()) != populated_tablet) {
                continue;
            }
            env.execute_cql(fmt::format("INSERT INTO test_tablet_sstable_set_empty_tablet.test (pk) VALUES ({})", val)).get();
            table.flush().get();
            key = std::move(dk);
        }

        auto set = replica::make_tablet_sstable_set(s, *sgm.get(), tmap);

        auto empty_tablet_range = dht::to_partition_range(tmap.get_token_range(locator::tablet_id(0)));
        auto populated_tablet_range = dht::to_partition_range(tmap.get_token_range(populated_tablet));

        auto reader = set->make_range_sstable_reader(s, make_reader_permit(env),
                                                     empty_tablet_range,
                                                     s->full_slice(),
                                                     nullptr,
                                                     ::streamed_mutation::forwarding::no,
                                                     ::mutation_reader::forwarding::yes);
        auto close_r = deferred_close(reader);

        BOOST_REQUIRE_MESSAGE(!read_mutation_from_mutation_reader(reader).get(),
                "the first tablet is expected to be empty");

        reader.fast_forward_to(populated_tablet_range).get();

        auto mopt = read_mutation_from_mutation_reader(reader).get();
        BOOST_REQUIRE_MESSAGE(mopt, "no data was read from the fast forwarded tablet");
        BOOST_REQUIRE_MESSAGE(mopt->decorated_key().equal(*s, *key),
                format("expected key: {}, got: {}", *key, mopt->decorated_key()));
        BOOST_REQUIRE_MESSAGE(!read_mutation_from_mutation_reader(reader).get(),
                "unexpected data past the fast forwarded tablet");
    }, std::move(cfg));
}

// Test that tablet_sstable_set respects arbitrary tablet boundaries when selecting sstables
// overlapping with a given token range.
SEASTAR_TEST_CASE(test_tablet_sstable_set_preserves_arbitrary_boundaries) {
    cql_test_config cfg;
    cfg.db_config->tablets_mode_for_new_keyspaces(db::tablets_mode_t::mode::enabled);

    return do_with_cql_env_thread([&](cql_test_env& env) {
        guarantee_all_tablet_replicas_on_shard0(env).get();

        env.execute_cql("CREATE KEYSPACE test_tablet_sstable_set_arbitrary"
                        " WITH REPLICATION = {'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1}"
                        " AND TABLETS = {'enabled': true, 'initial': 5};").get();
        env.execute_cql("CREATE TABLE test_tablet_sstable_set_arbitrary.test (pk int PRIMARY KEY) WITH TABLETS = {'pow2_count': false}").get();

        auto& table = env.local_db().find_column_family("test_tablet_sstable_set_arbitrary", "test");
        auto s = table.schema();
        std::vector<dht::decorated_key> emitted_keys;

        // One sstable per key, so that selection of sstables
        // based on tablet ranges will differ after marge with
        // sub-tablet granularity.
        for (int i = 0; i < 32; ++i) {
            env.execute_cql(fmt::format("INSERT INTO test_tablet_sstable_set_arbitrary.test (pk) VALUES ({})", i)).discard_result().get();
            emitted_keys.push_back(dht::decorate_key(*s, partition_key::from_singular(*s, i)));
            table.flush().get();
        }

        // So that sstable set is stable during checks at the end,
        // and so that sstables don't get merged into larger ones with different boundaries making
        // the test weak. The test relies on the fact that with uniform distribution of tokens,
        // the selection of sstables will be different from using actual arbitrary boundaries.
        // The test relies on the fact that shifting last token of tablet 2 (post merge) to a greater value
        // than in the uniform distribution will select different sstables than without the boundary shifted.
        table.disable_auto_compaction().get();

        auto& sgm = column_family_test::get_storage_group_manager(table);
        std::ranges::sort(emitted_keys, dht::decorated_key::less_comparator(s));

        auto original_tmap = env.local_token_metadata_ptr()->tablets().get_tablet_map(s->id()).clone();
        auto last_tokens = original_tmap.get_sorted_tokens().get();
        auto raw_last_tokens = last_tokens
                | std::views::transform([] (dht::token t) { return dht::raw_token(t); })
                | std::ranges::to<utils::chunked_vector<dht::raw_token>>();
        BOOST_REQUIRE_EQUAL(last_tokens.size(), 5);

        // Create non-uniform boundaries by merging tablets with one tablet being isolated (not merged).
        // Merge [0,1] and [2,3], isolating the last tablet.
        utils::chunked_vector<dht::raw_token> merged_last_tokens;
        merged_last_tokens.push_back(raw_last_tokens[1]);
        merged_last_tokens.push_back(raw_last_tokens[3]);
        merged_last_tokens.push_back(raw_last_tokens[4]);

        locator::tablet_map merged_tmap(std::move(merged_last_tokens), false);
        merged_tmap.set_tablet(locator::tablet_id(0), original_tmap.get_tablet_info(locator::tablet_id(1)));
        merged_tmap.set_tablet(locator::tablet_id(1), original_tmap.get_tablet_info(locator::tablet_id(3)));
        merged_tmap.set_tablet(locator::tablet_id(2), original_tmap.get_tablet_info(locator::tablet_id(4)));

        mutate_tablet_map(env, s->id(), [merged_tmap = std::move(merged_tmap)] (locator::tablet_map& tmap) mutable -> future<> {
            tmap = std::move(merged_tmap);
            return make_ready_future<>();
        });

        auto& tmap = table.get_effective_replication_map()->get_token_metadata().tablets().get_tablet_map(s->id());
        BOOST_REQUIRE(tmap.get_layout() == locator::tablet_layout::arbitrary);

        sgm->split_all_storage_groups(tasks::make_empty_task_info()).get();

        auto tablet_sstable_set = replica::make_tablet_sstable_set(s, *sgm.get(), tmap);

        // Validate later that a copy works the same as the original.
        auto tablet_sstable_set_copy = *tablet_sstable_set.get();

        // Compare against a token-partitioned oracle for every [sorted_tokens[i], sorted_tokens[j]] range.
        auto oracle_set = make_lw_shared<sstables::sstable_set>(std::make_unique<partitioned_sstable_set>(s));
        for (const auto& sst : *tablet_sstable_set->all()) {
            oracle_set->insert(sst);
        }

        auto to_set = [] (std::vector<sstables::shared_sstable> ssts) {
            return std::set<sstables::shared_sstable>(ssts.begin(), ssts.end());
        };

        for (size_t i = 0; i < emitted_keys.size(); ++i) {
            auto range = dht::partition_range::make({emitted_keys[i]}, {emitted_keys[i]});

            auto expected = to_set(oracle_set->select(range));
            auto selected = to_set(tablet_sstable_set->select(range));
            auto selected_from_copy = to_set(tablet_sstable_set_copy.select(range));
            BOOST_REQUIRE_MESSAGE(selected == expected,
                                  fmt::format("select() mismatch for single-key range i={}", i));
            BOOST_REQUIRE_MESSAGE(selected_from_copy == expected,
                                  fmt::format("select() mismatch for single-key range i={}", i));
        }
    }, std::move(cfg));
}

// table_stats::pending_compactions (replica/database.hh) backs the "pending_compaction"
// gauge (replica/table.cc); it must be refreshed on flush and truncate so the gauge tracks
// table::estimate_pending_compactions().
SEASTAR_TEST_CASE(test_pending_compaction_gauge_is_updated) {
    cql_test_config cfg;
    cfg.db_config->enable_keyspace_column_family_metrics(true);
    return do_with_cql_env_thread([](cql_test_env& env) {
        // Pin all tablets to shard 0 so the 4 flushed sstables land in one
        // table's local view, regardless of the test binary's smp::count.
        guarantee_all_tablet_replicas_on_shard0(env).get();

        env.execute_cql("CREATE KEYSPACE pcg_ks WITH REPLICATION = "
                         "{'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                         "AND TABLETS = {'enabled': true, 'initial': 1}").get();
        env.execute_cql("CREATE TABLE pcg_ks.pcg_cf (pk int PRIMARY KEY, v int) "
                        "WITH compaction = {'class': 'SizeTieredCompactionStrategy'}")
                .get();

        auto& table = env.local_db().find_column_family("pcg_ks", "pcg_cf");
        table.disable_auto_compaction().get();

        // Flush enough similarly-sized sstables to exceed min_threshold, so STCS
        // reports a real pending-compaction backlog.
        for (int i = 0; i < 4; i++) {
            env.execute_cql(fmt::format("INSERT INTO pcg_ks.pcg_cf (pk, v) VALUES ({}, {})", i, i)).get();
            table.flush().get();
        }

        auto real_backlog = table.estimate_pending_compactions().get();
        BOOST_REQUIRE_GT(real_backlog, 0u);

        auto scrape_gauge = [] {
            const auto& value_map = seastar::metrics::impl::get_value_map();
            const auto& metric_family = value_map.at("column_family_pending_compaction");
            auto gauge_value = std::numeric_limits<double>::quiet_NaN();
            for (const auto& [labels, reg] : metric_family) {
                if (labels.labels().at("cf").value() == "pcg_cf" && labels.labels().at("ks").value() == "pcg_ks") {
                    gauge_value = (*reg)().d();
                    break;
                }
            }
            return gauge_value;
        };

        // The refresh triggered by the last flush runs detached, so give it a chance to land.
        BOOST_REQUIRE(eventually_true([&] {
            auto gauge_value = scrape_gauge();
            testlog.info("real estimated backlog={}, scraped gauge={}", real_backlog, gauge_value);
            return gauge_value == double(real_backlog);
        }));

        // Truncate drops every sstable without flush or compaction; the gauge must follow.
        replica::database::truncate_table_on_all_shards(env.db(), env.get_system_keyspace(), "pcg_ks", "pcg_cf", db_clock::now(), false /* with_snapshot */).get();
        BOOST_REQUIRE(eventually_true([&] { return scrape_gauge() == 0.0; }));
    }, std::move(cfg));
}

// An ALTER between two views of the estimate replaces the group's strategy state; the estimate
// must use the strategy that matches it, not one copied before the ALTER (TWCS reads its own state).
SEASTAR_TEST_CASE(test_estimate_pending_compactions_survives_strategy_change) {
#ifdef SCYLLA_ENABLE_ERROR_INJECTION
    return do_with_cql_env_thread([](cql_test_env& env) {
        guarantee_all_tablet_replicas_on_shard0(env).get();
        env.execute_cql("CREATE KEYSPACE epc_ks WITH REPLICATION = "
                        "{'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                        "AND TABLETS = {'enabled': true, 'initial': 1}").get();
        env.execute_cql("CREATE TABLE epc_ks.epc_cf (pk int PRIMARY KEY, v int) "
                        "WITH compaction = {'class': 'TimeWindowCompactionStrategy'}").get();
        auto& table = env.local_db().find_column_family("epc_ks", "epc_cf");

        auto& injector = utils::get_local_injector();
        injector.enable("estimate_pending_compactions_between_views", true);
        auto estimate = table.estimate_pending_compactions();
        BOOST_REQUIRE(!estimate.available());

        env.execute_cql("ALTER TABLE epc_ks.epc_cf WITH compaction = {'class': 'LeveledCompactionStrategy'}").get();
        injector.receive_message("estimate_pending_compactions_between_views");
        estimate.get();
    });
#else
    std::cerr << "Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n";
    return make_ready_future<>();
#endif
}

BOOST_AUTO_TEST_SUITE_END()
