/*
 * Copyright (C) 2020-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */


#include <fmt/format.h>
#include <deque>
#include <functional>
#include <set>
#include <seastar/core/smp.hh>
#include <seastar/core/sstring.hh>
#include <seastar/util/file.hh>
#include "dht/token.hh"
#include "sstables/generation_type.hh"
#undef SEASTAR_TESTING_MAIN
#include <seastar/testing/test_case.hh>
#include <seastar/testing/thread_test_case.hh>
#include <seastar/testing/test_fixture.hh>
#include "sstables/shared_sstable.hh"
#include "sstables/sstable_directory.hh"
#include "compaction/resharding.hh"
#include "replica/distributed_loader.hh"
#include "replica/global_table_ptr.hh"
#include "compaction/time_window_compaction_strategy.hh"
#include "test/lib/sstable_utils.hh"
#include "test/lib/cql_test_env.hh"
#include "test/lib/tmpdir.hh"
#include "test/lib/key_utils.hh"
#include "test/lib/test_utils.hh"
#include "test/lib/random_utils.hh"
#include "test/lib/s3_fixture.hh"
#include "test/lib/gcs_fixture.hh"
#include "test/lib/cql_assertions.hh"
#include "utils/lister.hh"
#include "db/config.hh"
#include "sstables/exceptions.hh"
#include <fmt/ranges.h>
#include <boost/algorithm/string/erase.hpp>

class distributed_loader_for_tests {
public:
    static future<> process_sstable_dir(sharded<sstables::sstable_directory>& dir, sstable_directory::process_flags flags) {
        return replica::distributed_loader::process_sstable_dir(dir, flags);
    }
    static future<> lock_table(sharded<sstables::sstable_directory>& dir, sharded<replica::database>& db, sstring ks_name, sstring cf_name) {
        auto gtable = co_await replica::get_table_on_all_shards(db, ks_name, cf_name);
        co_await replica::distributed_loader::lock_table(gtable, dir);
    }
    static future<> reshard(sharded<sstables::sstable_directory>& dir, sharded<replica::database>& db, sstring ks_name, sstring table_name, compaction::compaction_sstable_creator_fn creator, compaction::owned_ranges_ptr owned_ranges_ptr = nullptr, bool vnodes_resharding = false) {
        return replica::distributed_loader::reshard(dir, db, std::move(ks_name), std::move(table_name), std::move(creator), std::move(owned_ranges_ptr), vnodes_resharding);
    }
};

schema_ptr test_table_schema() {
    static thread_local auto s = [] {
        schema_builder builder(this_smp_shard_count(), "ks", "cf", generate_legacy_id("ks", "cf"), bytes_type);
        builder.with_column("p", bytes_type, column_kind::partition_key);
        builder.with_column("c", int32_type);
        return builder.build(schema_builder::compact_storage::no);
    }();
    return s;
}

using namespace sstables;

// Must be called from a seastar thread.
sstables::shared_sstable
make_sstable_for_this_shard(std::function<sstables::shared_sstable()> sst_factory) {
    auto s = test_table_schema();
    auto key = tests::generate_partition_key(s);
    mutation m(s, key);
    m.set_clustered_cell(clustering_key::make_empty(), bytes("c"), data_value(int32_t(0)), api::timestamp_type(0));
    return make_sstable_containing(sst_factory, {m}).get();
}

/// Create a shared SSTable belonging to all shards for the following schema: "create table cf (p text PRIMARY KEY, c int)",
/// or for one where c has the type of value. The SSTable has partitions_per_shard partitions of each shard, whose cells
/// are written with the given timestamp.
///
/// Arguments passed to the function are passed to table::make_sstable
template <typename... Args>
sstables::shared_sstable
make_sstable_for_all_shards(replica::table& table, sstables::sstable_state state, sstables::generation_type generation, unsigned num_shards = this_smp_shard_count(),
        unsigned partitions_per_shard = 1, api::timestamp_type timestamp = 0, data_value value = data_value(int32_t(0))) {
    // Unlike the previous helper, we'll assume we're in a thread here. It's less flexible
    // but the users are usually in a thread, and rewrite_toc_without_component requires
    // a thread. We could fix that, but deferring that for now.
    auto s = table.schema();
    cache_tracker tracker;
    auto mt = make_lw_shared<replica::memtable>(s);
    for (shard_id shard = 0; shard < num_shards; ++shard) {
        for (auto& key : tests::generate_partition_keys(partitions_per_shard, s, shard)) {
            mutation m(s, key);
            m.set_clustered_cell(clustering_key::make_empty(), bytes("c"), value, timestamp);
            mt->apply(std::move(m));
        }
    }
    auto sst = table.get_sstables_manager().make_sstable(s, table.get_table_storage(), generation, state);
    write_memtable_to_sstable(*mt, sst).get();
    mt->clear_gently(tracker).get();
    // We can't write an SSTable with bad sharding, so pretend
    // it came from Cassandra
    testlog.debug("make_sstable_for_all_shards: {}: rewriting TOC", sst->get_filename());
    sstables::test(sst).remove_component(sstables::component_type::Scylla).get();
    sstables::test(sst).rewrite_toc_without_component(sstables::component_type::Scylla);
    return sst;
}

sstables::shared_sstable new_sstable(sstables::test_env& env, sstables::generation_type gen) {
    testlog.debug("new_sstable: dir={} gen={}", env.tempdir().path(), gen);
    return env.make_sstable(test_table_schema(), gen);
}

sstables::shared_sstable new_env_sstable(sstables::test_env& env) {
    testlog.debug("new_env_sstable: dir={}", env.tempdir().path());
    return env.make_sstable(test_table_schema());
}

class wrapped_test_env {
    std::function<sstables::sstables_manager* ()> _get_mgr;
    std::optional<tmpdir> tmpdir_opt;
    fs::path _tmpdir_path;
public:
    wrapped_test_env(sstables::test_env& env)
        : _get_mgr([m = &env.manager()] { return m; })
        , _tmpdir_path(env.tempdir().path())
    {}
    // This variant this transportable across shards
    wrapped_test_env(sharded<sstables::test_env>& env)
        : _get_mgr([s = &env] { return &s->local().manager(); })
        , _tmpdir_path(env.local().tempdir().path())
    {}
    sstables_manager& get_manager() { return *_get_mgr(); }
    const fs::path& tmpdir_path() noexcept { return _tmpdir_path; }
};

// Called from a seastar thread
static void with_sstable_directory(
    fs::path path,
    sstables::sstable_state state,
    wrapped_test_env env_wrap,
    noncopyable_function<void (sharded<sstable_directory>&)> func) {

    testlog.debug("with_sstable_directory: {}/{}", path, state);

    sharded<sstable_directory> sstdir;
    auto stop_sstdir = defer([&sstdir] noexcept {
        // The func is allowed to stop sstdir, and some tests actually do it
        if (sstdir.local_is_initialized()) {
            sstdir.stop().get();
        }
    });

    sstdir.start(seastar::sharded_parameter([&env_wrap] { return std::ref(env_wrap.get_manager()); }),
            seastar::sharded_parameter([] { return test_table_schema(); }),
            seastar::sharded_parameter([] { return std::ref(test_table_schema()->get_sharder()); }),
            path.native(), state, default_io_error_handler_gen()).get();

    func(sstdir);
}

static void with_sstable_directory(
        wrapped_test_env env_wrap,
        noncopyable_function<void (sharded<sstable_directory>&)> func) {
    with_sstable_directory(env_wrap.tmpdir_path(), sstables::sstable_state::normal, std::move(env_wrap), std::move(func));
}

static void with_sstable_directory(sharded<replica::database>& db,
        sstring ks, sstring cf, sstables::sstable_state state,
        noncopyable_function<void (sharded<sstable_directory>&)> func) {
    sharded<sstable_directory> sstdir;
    auto gtable = replica::get_table_on_all_shards(db, ks, cf).get();
    sstdir.start(gtable.as_sharded_parameter(), state, default_io_error_handler_gen()).get();
    auto stop_sstdir = defer([&sstdir] noexcept { sstdir.stop().get(); });
    func(sstdir);
}

BOOST_AUTO_TEST_SUITE(sstable_directory_test)

SEASTAR_TEST_CASE(sstable_directory_test_table_simple_empty_directory_scan) {
    return sstables::test_env::do_with_async([] (test_env& env) {
        auto& dir = env.tempdir();

        // Write a manifest file to make sure it's ignored
        auto manifest = dir.path() / "manifest.json";
        tests::touch_file(manifest.native()).get();

        with_sstable_directory(env, [] (sharded<sstables::sstable_directory>& sstdir) {
            distributed_loader_for_tests::process_sstable_dir(sstdir, {}).get();
            sstdir.invoke_on_all([] (sstables::sstable_directory& d) {
                BOOST_REQUIRE(d.empty());
            }).get();
        });
    });
}

// Test unrecoverable SSTable: missing a file that is expected in the TOC.
SEASTAR_TEST_CASE(sstable_directory_test_table_scan_incomplete_sstables) {
    return sstables::test_env::do_with_async([] (test_env& env) {
        sstables::scoped_no_abort_on_malformed_sstable_error no_abort;
        auto sst = make_sstable_for_this_shard(std::bind(new_sstable, std::ref(env), generation_type(this_shard_id())));

        // Now there is one sstable to the upload directory, but it is incomplete and one component is missing.
        // We should fail validation and leave the directory untouched
        remove_file(test(sst).filename(sstables::component_type::Statistics).native()).get();

        with_sstable_directory(env, [] (sharded<sstables::sstable_directory>& sstdir) {
            auto expect_malformed_sstable = distributed_loader_for_tests::process_sstable_dir(sstdir, {});
            BOOST_REQUIRE_THROW(expect_malformed_sstable.get(), sstables::malformed_sstable_exception);
        });
    });
}

// Test scanning a directory with unrecognized file
// reproducing https://github.com/scylladb/scylla/issues/10697
SEASTAR_TEST_CASE(sstable_directory_test_table_scan_invalid_file) {
    return sstables::test_env::do_with_async([] (test_env& env) {
        sstables::scoped_no_abort_on_malformed_sstable_error no_abort;
        auto& dir = env.tempdir();
        auto sst = make_sstable_for_this_shard(std::bind(new_env_sstable, std::ref(env)));

        // Add a bogus file in the sstables directory
        auto name = dir.path() / "bogus";
        tests::touch_file(name.native()).get();

        with_sstable_directory(env, [] (sharded<sstables::sstable_directory>& sstdir) {
                auto expect_malformed_sstable = distributed_loader_for_tests::process_sstable_dir(sstdir, {});
                BOOST_REQUIRE_THROW(expect_malformed_sstable.get(), sstables::malformed_sstable_exception);
        });
    });
}

// Test always-benign incomplete SSTable: temporaryTOC found
SEASTAR_TEST_CASE(sstable_directory_test_table_temporary_toc) {
    return sstables::test_env::do_with_async([] (test_env& env) {
        auto sst = make_sstable_for_this_shard(std::bind(new_env_sstable, std::ref(env)));
        rename_file(test(sst).filename(sstables::component_type::TOC).native(), test(sst).filename(sstables::component_type::TemporaryTOC).native()).get();

        with_sstable_directory(env, [] (sharded<sstables::sstable_directory>& sstdir) {
            auto expect_ok = distributed_loader_for_tests::process_sstable_dir(sstdir, { .throw_on_missing_toc = true });
            BOOST_REQUIRE_NO_THROW(expect_ok.get());
        });
    });
}

// Test always-benign incomplete SSTable: with extraneous temporaryTOC found
SEASTAR_TEST_CASE(sstable_directory_test_table_extra_temporary_toc) {
    return sstables::test_env::do_with_async([] (test_env& env) {
        auto sst = make_sstable_for_this_shard(std::bind(new_env_sstable, std::ref(env)));
        link_file(test(sst).filename(sstables::component_type::TOC).native(), test(sst).filename(sstables::component_type::TemporaryTOC).native()).get();

        with_sstable_directory(env, [] (sharded<sstables::sstable_directory>& sstdir) {
            auto expect_ok = distributed_loader_for_tests::process_sstable_dir(sstdir, { .throw_on_missing_toc = true });
            BOOST_REQUIRE_NO_THROW(expect_ok.get());
        });
    });
}

// Reproducer for SCYLLADB-1697
SEASTAR_TEST_CASE(sstable_directory_test_unlink_sstable_leaves_no_orphans) {
    return sstables::test_env::do_with_async([] (test_env& env) {
        for (const auto version : {sstable_version_types::me, sstable_version_types::ms}) {
            testlog.info("Testing sstable version: {}", version);
            auto sst = make_sstable_for_this_shard([&env, version] {
                return env.make_sstable(test_table_schema(), version);
            });

            // Sanity: the TOC was written, otherwise the assertion below would be vacuous.
            BOOST_REQUIRE(file_exists(test(sst).filename(sstables::component_type::TOC).native()).get());

            sst->unlink().get();

            std::vector<sstring> remaining;
            lister::scan_dir(env.tempdir().path(), lister::dir_entry_types::of<directory_entry_type::regular>(),
                    [&remaining] (fs::path, directory_entry de) {
                remaining.push_back(de.name);
                return make_ready_future<>();
            }).get();

            BOOST_REQUIRE_MESSAGE(remaining.empty(),
                    fmt::format("Expected empty sstable dir after unlink for version {}, found: {}", version, remaining));
        }
    });
}

// Test the absence of TOC. Behavior is controllable by a flag
SEASTAR_TEST_CASE(sstable_directory_test_table_missing_toc) {
    return sstables::test_env::do_with_async([] (test_env& env) {
        sstables::scoped_no_abort_on_malformed_sstable_error no_abort;
        auto sst = make_sstable_for_this_shard(std::bind(new_env_sstable, std::ref(env)));
        remove_file(test(sst).filename(sstables::component_type::TOC).native()).get();

        with_sstable_directory(env, [] (sharded<sstables::sstable_directory>& sstdir_fatal) {
            auto expect_malformed_sstable  = distributed_loader_for_tests::process_sstable_dir(sstdir_fatal, { .throw_on_missing_toc = true });
            BOOST_REQUIRE_THROW(expect_malformed_sstable.get(), sstables::malformed_sstable_exception);
        });

        with_sstable_directory(env, [] (sharded<sstables::sstable_directory>& sstdir_ok) {
            auto expect_ok = distributed_loader_for_tests::process_sstable_dir(sstdir_ok, {});
            BOOST_REQUIRE_NO_THROW(expect_ok.get());
        });
    });
}

// Test the presence of TemporaryStatistics. If the old Statistics file is around
// this is benign and we'll just delete it and move on. If the old Statistics file
// is not around (but mentioned in the TOC), then this is an error.
SEASTAR_THREAD_TEST_CASE(sstable_directory_test_temporary_statistics) {
    sstables::test_env::do_with_sharded_async([] (sharded<test_env>& env) {
        sstables::scoped_no_abort_on_malformed_sstable_error no_abort;
        auto sst = make_sstable_for_this_shard(std::bind(new_env_sstable, std::ref(env.local())));
        auto tempstr = test(sst).filename(component_type::TemporaryStatistics);
        tests::touch_file(tempstr.native()).get();
        auto statstr = test(sst).filename(component_type::Statistics);

        with_sstable_directory(env, [&] (sharded<sstables::sstable_directory>& sstdir_ok) {
            auto expect_ok = distributed_loader_for_tests::process_sstable_dir(sstdir_ok, {});
            BOOST_REQUIRE_NO_THROW(expect_ok.get());
            BOOST_REQUIRE(!file_exists(tempstr.native()).get());
            BOOST_REQUIRE(file_exists(statstr.native()).get()); // sanity check that we didn't miss the directory itself
        });

        remove_file(statstr.native()).get();

        with_sstable_directory(env, [] (sharded<sstables::sstable_directory>& sstdir_fatal) {
            auto expect_malformed_sstable  = distributed_loader_for_tests::process_sstable_dir(sstdir_fatal, {});
            BOOST_REQUIRE_THROW(expect_malformed_sstable.get(), sstables::malformed_sstable_exception);
        });
    }).get();
}

// Test that we see the right generation during the scan. Temporary files are skipped
SEASTAR_THREAD_TEST_CASE(sstable_directory_test_generation_sanity) {
    sstables::test_env::do_with_sharded_async([] (sharded<test_env>& env) {
        auto sst1 = make_sstable_for_this_shard(std::bind(new_env_sstable, std::ref(env.local())));
        auto sst2 = make_sstable_for_this_shard(std::bind(new_env_sstable, std::ref(env.local())));
        rename_file(test(sst2).filename(sstables::component_type::TOC).native(), test(sst2).filename(sstables::component_type::TemporaryTOC).native()).get();

        std::vector<bool> gen1_seen;
        gen1_seen.resize(this_smp_shard_count());
        with_sstable_directory(env, [&] (sharded<sstables::sstable_directory>& sstdir) {
            distributed_loader_for_tests::process_sstable_dir(sstdir, { .throw_on_missing_toc = true }).get();
            sstdir.invoke_on_all([&] (sstables::sstable_directory& sstdir) {
                return seastar::async([&] {
                    sstdir.do_for_each_sstable([&] (const shared_sstable& sst) {
                        THREADSAFE_BOOST_REQUIRE_EQUAL(sst->generation(), sst1->generation());
                        THREADSAFE_BOOST_REQUIRE(!gen1_seen[this_shard_id()]);
                        gen1_seen[this_shard_id()] = true;
                        return make_ready_future<>();
                    }).get();
                });
            }).get();
        });
        BOOST_REQUIRE_EQUAL(std::count(gen1_seen.begin(), gen1_seen.end(), true), 1);
    }).get();
}

future<> verify_that_all_sstables_are_local(sharded<sstable_directory>& sstdir, unsigned expected_sstables) {
        unsigned count = co_await sstdir.map_reduce0([] (sstable_directory& d) -> future<unsigned> {
            unsigned ret = 0;
            co_await d.do_for_each_sstable([&ret] (sstables::shared_sstable sst) {
                ret++;
                auto shards = sst->get_shards_for_this_sstable();
                THREADSAFE_BOOST_REQUIRE_EQUAL(shards.size(), 1);
                THREADSAFE_BOOST_REQUIRE_EQUAL(shards[0], this_shard_id());
                return make_ready_future<>();
            });
            co_return ret;
        }, 0, std::plus<unsigned>());
        THREADSAFE_BOOST_REQUIRE_EQUAL(count, expected_sstables);
}

future<> verify_that_all_sstables_are_contained_in_ranges(sharded<sstable_directory>& sstdir, compaction::owned_ranges_ptr owned_ranges) {
        auto all_ok = co_await sstdir.map_reduce0([owned_ranges] (sstable_directory& d) -> future<bool> {
            bool ret = true;
            co_await d.do_for_each_sstable([&ret, &owned_ranges] (sstables::shared_sstable sst) {
                dht::token_range sst_range(sst->get_first_decorated_key().token(), sst->get_last_decorated_key().token());
                bool found = false;
                for (const auto& r : *owned_ranges) {
                    if (r.contains(sst_range, dht::token_comparator{})) {
                        found = true;
                        break;
                    }
                }
                ret &= found;
                return make_ready_future<>();
            });
            co_return ret;
        }, true, std::logical_and<>{});
        THREADSAFE_BOOST_REQUIRE(all_ok);
}

// Test that all SSTables are seen as unshared, if the generation numbers match what their
// shard-assignments expect
SEASTAR_THREAD_TEST_CASE(sstable_directory_unshared_sstables_sanity_matched_generations) {
    sstables::test_env::do_with_sharded_async([] (sharded<test_env>& env) {
        sharded<sstables::sstable_generation_generator> sharded_gen;
        sharded_gen.start().get();
        auto stop_generator = deferred_stop(sharded_gen);

        for (shard_id i = 0; i < this_smp_shard_count(); ++i) {
            env.invoke_on(i, [&sharded_gen] (sstables::test_env& env) {
                auto generation = std::invoke(sharded_gen.local());
                // this is why it is annoying for the internal functions in the test infrastructure to
                // assume threaded execution
                return seastar::async([generation, &env] {
                    make_sstable_for_this_shard(std::bind(new_sstable, std::ref(env), generation));
                });
            }).get();
        }

        with_sstable_directory(env, [] (sharded<sstables::sstable_directory>& sstdir) {
            distributed_loader_for_tests::process_sstable_dir(sstdir, { .throw_on_missing_toc = true }).get();
            verify_that_all_sstables_are_local(sstdir, this_smp_shard_count()).get();
        });
    }).get();
}

// Test that all SSTables are seen as unshared, even if the generation numbers do not match what their
// shard-assignments expect
SEASTAR_THREAD_TEST_CASE(sstable_directory_unshared_sstables_sanity_unmatched_generations) {
    sstables::test_env::do_with_sharded_async([] (sharded<test_env>& env) {
        sharded<sstables::sstable_generation_generator> sharded_gen;
        sharded_gen.start().get();
        auto stop_generator = deferred_stop(sharded_gen);

        for (shard_id i = 0; i < this_smp_shard_count(); ++i) {
            env.invoke_on(i, [&sharded_gen] (sstables::test_env& env) -> future<> {
                // intentionally generate the generation on a different shard
                auto generation = co_await sharded_gen.invoke_on((this_shard_id() + 1) % this_smp_shard_count(), [] (auto& gen) {
                    return gen();
                });
                // this is why it is annoying for the internal functions in the test infrastructure to
                // assume threaded execution
                co_return co_await seastar::async([generation, &env] {
                    make_sstable_for_this_shard(std::bind(new_sstable, std::ref(env), generation));
                });
            }).get();
        }

        with_sstable_directory(env, [] (sharded<sstables::sstable_directory>& sstdir) {
            distributed_loader_for_tests::process_sstable_dir(sstdir, { .throw_on_missing_toc = true }).get();
            verify_that_all_sstables_are_local(sstdir, this_smp_shard_count()).get();
        });
    }).get();
}

SEASTAR_THREAD_TEST_CASE(sstable_directory_foreign_sstable_should_not_load_locally) {
    if (this_smp_shard_count() == 1) {
        fmt::print("Skipping sstable_directory_shared_sstables_reshard_correctly, smp == 1\n");
        return;
    }
    sstables::test_env::do_with_sharded_async([] (sharded<test_env>& env) {
        auto sstables_opened_for_reading = [&env] () {
            return env.map_reduce0([] (sstables::test_env& env) {
                return sstables_stats::get_shard_stats().open_for_reading;
            }, 0, [] (auto res, auto gen) {return res + gen;}).get();
        };
        for (shard_id i = 0; i < this_smp_shard_count(); ++i) {
            env.invoke_on(i, [] (sstables::test_env& env) -> future<> {
                co_return co_await seastar::async([&env] {
                    make_sstable_for_this_shard(std::bind(new_sstable, std::ref(env), generation_type((this_shard_id() + 1) % this_smp_shard_count())));
                });
            }).get();
        }

        auto sstables_open_before_process = sstables_opened_for_reading();
        with_sstable_directory(env, [](sharded<sstables::sstable_directory>& sstdir) {
            distributed_loader_for_tests::process_sstable_dir(sstdir, { .throw_on_missing_toc = true, .allow_numerical_generations = true }).get();
        });

        // verify that all the sstables were loaded only once
        BOOST_REQUIRE_EQUAL(sstables_opened_for_reading(), sstables_open_before_process + this_smp_shard_count());
    }).get();
}

SEASTAR_THREAD_TEST_CASE(sstable_directory_numerical_generation_can_be_rejected) {
    sstables::test_env::do_with_sharded_async([] (sharded<test_env>& env) {
        env.invoke_on(0, [] (sstables::test_env& env) -> future<> {
            co_return co_await seastar::async([&env] {
                make_sstable_for_this_shard(std::bind(new_sstable, std::ref(env), generation_type(1)));
            });
        }).get();

        sstables::scoped_no_abort_on_malformed_sstable_error no_abort;
        with_sstable_directory(env, [](sharded<sstables::sstable_directory>& sstdir) {
            BOOST_REQUIRE_NO_THROW(distributed_loader_for_tests::process_sstable_dir(sstdir, { .throw_on_missing_toc = true }).get());
        });

        with_sstable_directory(env, [](sharded<sstables::sstable_directory>& sstdir) {
            auto expect_malformed_sstable = distributed_loader_for_tests::process_sstable_dir(sstdir, { .throw_on_missing_toc = true, .allow_numerical_generations = false });
            BOOST_REQUIRE_THROW(expect_malformed_sstable.get(), sstables::malformed_sstable_exception);
        });
    }).get();
}

// Test that the sstable_dir object can keep the table alive against a drop
SEASTAR_TEST_CASE(sstable_directory_test_table_lock_works) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("create table cf (p text PRIMARY KEY, c int)").get();
        auto ks_name = "ks";
        auto cf_name = "cf";
        std::unordered_map<unsigned, std::vector<sstring>> sstables;

        testlog.debug("Inserting into cf");
        e.execute_cql("insert into cf (p, c) values ('one', 1)").get();

        testlog.debug("Flushing cf");
        e.db().invoke_on_all([&] (replica::database& db) {
            auto& cf = db.find_column_family(ks_name, cf_name);
            return cf.flush();
        }).get();
        auto id = e.local_db().find_column_family(ks_name, cf_name).schema()->id();

        with_sstable_directory(e.db(), "ks", "cf", sstables::sstable_state::normal, [&] (sharded<sstable_directory>& sstdir) {
            distributed_loader_for_tests::process_sstable_dir(sstdir, {}).get();

            // Collect all sstable file names
            sstdir.invoke_on_all([&] (sstable_directory& d) {
                return d.do_for_each_sstable([&] (sstables::shared_sstable sst) {
                    sstables[this_shard_id()].push_back(test(sst).filename(sstables::component_type::Data).native());
                    return make_ready_future<>();
                });
            }).get();
            BOOST_REQUIRE_NE(sstables.size(), 0);

            distributed_loader_for_tests::lock_table(sstdir, e.db(), ks_name, cf_name).get();

            auto drop = e.execute_cql("drop table cf");

            auto table_exists = [&] () {
                try {
                    e.db().invoke_on_all([ks_name, cf_name] (replica::database& db) {
                        db.find_column_family(ks_name, cf_name);
                    }).get();
                    return true;
                } catch (replica::no_such_column_family&) {
                    return false;
                }
            };

            testlog.debug("Waiting until {}.{} is unlisted from the database", ks_name, cf_name);
            while (table_exists()) {
                yield().get();
            }

            auto all_sstables_exist = [&] () {
                std::unordered_map<bool, size_t> res;
                for (const auto& [shard, files] : sstables) {
                    for (const auto& f : files) {
                        res[file_exists(f).get()]++;
                    }
                }
                return res;
            };

            auto res = all_sstables_exist();
            BOOST_REQUIRE_EQUAL(res[false], 0);
            BOOST_REQUIRE_EQUAL(res[true], sstables.size());

            // Stop manually now, to allow for the object to be destroyed and take the
            // phaser with it.
            sstdir.stop().get();
            drop.get();
            // The files of the deleted sstables are removed when the sstables
            // are destroyed, in the background.
            e.local_db().await_table_directories_unused(ks_name, id).get();

            BOOST_REQUIRE(!table_exists());

            res = all_sstables_exist();
            BOOST_REQUIRE_EQUAL(res[false], sstables.size());
            BOOST_REQUIRE_EQUAL(res[true], 0);
        });
    });
}

// Regression test for the sstable::_features desync that resharding hits on
// shared sstables.
//
// During resharding, process_sstable_dir() snapshots each shared sstable as a
// foreign_sstable_open_info (via sstable::get_open_info()), and
// run_resharding_jobs() later rebuilds an sstable object from that snapshot via
// sstable_directory::load_foreign_sstable() -> sstable::load(open_info).
//
// sstable::_features is a cached copy of the Scylla metadata's Features tag that
// lives outside _components; get_open_info()/load(open_info) neither carry nor
// set it. If it is left zeroed, the rebuilt sstable reports no features (e.g.
// losing ShadowableTombstones, which causes readers of materialized views to error out).
SEASTAR_TEST_CASE(sstable_open_info_preserves_features) {
    return sstables::test_env::do_with_async([] (test_env& env) {
        auto s = test_table_schema();

        auto src = make_sstable_for_this_shard(std::bind(new_sstable, std::ref(env), generation_type(1)));
        BOOST_REQUIRE(src->features().enabled_features != 0);

        // Rebuild the sstable object from an open-info snapshot, exactly like
        // sstable_directory::load_foreign_sstable() does for a shared sstable
        // during resharding. The new object reuses the source's on-disk files, so
        // it must be created with the source's generation.
        auto info = src->get_open_info().get();
        auto dst = env.make_sstable(s, src->generation());
        dst->load(std::move(info)).get();

        // The rebuilt sstable must keep the source's features. Without the fix
        // _features is zeroed here.
        BOOST_REQUIRE_EQUAL(dst->features().enabled_features, src->features().enabled_features);
    });
}

SEASTAR_TEST_CASE(sstable_directory_shared_sstables_reshard_correctly) {
    if (this_smp_shard_count() == 1) {
        fmt::print("Skipping sstable_directory_shared_sstables_reshard_correctly, smp == 1\n");
        return make_ready_future<>();
    }

    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("create table cf (p text PRIMARY KEY, c int)").get();
        auto& cf = e.local_db().find_column_family("ks", "cf");

        e.db().invoke_on_all([] (replica::database& db) {
            auto& cf = db.find_column_family("ks", "cf");
            return cf.disable_auto_compaction();
        }).get();

        unsigned num_sstables = 10 * this_smp_shard_count();

        sharded<sstables::sstable_generation_generator> sharded_gen;
        sharded_gen.start().get();
        auto stop_generator = deferred_stop(sharded_gen);

        for (unsigned nr = 0; nr < num_sstables; ++nr) {
            auto generation = sharded_gen.invoke_on(nr % this_smp_shard_count(), [] (auto& gen) {
                return gen();
            }).get();
            make_sstable_for_all_shards(cf, sstables::sstable_state::upload, generation);
        }

      with_sstable_directory(e.db(), "ks", "cf", sstables::sstable_state::upload, [&] (sharded<sstables::sstable_directory>& sstdir) {
        distributed_loader_for_tests::process_sstable_dir(sstdir, { .throw_on_missing_toc = true }).get();
        verify_that_all_sstables_are_local(sstdir, 0).get();

        sharded<sstables::sstable_generation_generator> sharded_gen;
        sharded_gen.start().get();
        auto stop_generator = deferred_stop(sharded_gen);

        auto make_sstable = [&e, &sharded_gen] (shard_id shard) {
            auto generation = sharded_gen.invoke_on(shard, [] (auto& gen) {
                return gen();
            }).get();
            auto& cf = e.local_db().find_column_family("ks", "cf");
            return cf.get_sstables_manager().make_sstable(cf.schema(), cf.get_table_storage(), generation, sstables::sstable_state::upload);
        };
        distributed_loader_for_tests::reshard(sstdir, e.db(), "ks", "cf", std::move(make_sstable)).get();
        verify_that_all_sstables_are_local(sstdir, this_smp_shard_count() * this_smp_shard_count()).get();
      });
    });
}

// Regression test for #14618 - resharding with non-empty owned_ranges_ptr.
SEASTAR_TEST_CASE(sstable_directory_shared_sstables_reshard_correctly_with_owned_ranges) {
    if (this_smp_shard_count() == 1) {
        fmt::print("Skipping sstable_directory_shared_sstables_reshard_correctly, smp == 1\n");
        return make_ready_future<>();
    }

    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("create table cf (p text PRIMARY KEY, c int)").get();
        auto& cf = e.local_db().find_column_family("ks", "cf");

        e.db().invoke_on_all([] (replica::database& db) {
            auto& cf = db.find_column_family("ks", "cf");
            return cf.disable_auto_compaction();
        }).get();

        unsigned num_sstables = 10 * this_smp_shard_count();

        sharded<sstables::sstable_generation_generator> sharded_gen;
        sharded_gen.start().get();
        auto stop_generator = deferred_stop(sharded_gen);

        for (unsigned nr = 0; nr < num_sstables; ++nr) {
            auto generation = sharded_gen.invoke_on(nr % this_smp_shard_count(), [] (auto& gen) {
                return gen();
            }).get();
            make_sstable_for_all_shards(cf, sstables::sstable_state::upload, generation);
        }

      with_sstable_directory(e.db(), "ks", "cf", sstables::sstable_state::upload, [&] (sharded<sstables::sstable_directory>& sstdir) {
        distributed_loader_for_tests::process_sstable_dir(sstdir, { .throw_on_missing_toc = true }).get();
        verify_that_all_sstables_are_local(sstdir, 0).get();

        sharded<sstables::sstable_generation_generator> sharded_gen;
        sharded_gen.start().get();
        auto stop_generator = deferred_stop(sharded_gen);

        auto make_sstable = [&e, &sharded_gen] (shard_id shard) {
            auto generation = sharded_gen.invoke_on(shard, [] (auto& gen) {
                return gen();
            }).get();
            auto& cf = e.local_db().find_column_family("ks", "cf");
            return cf.get_sstables_manager().make_sstable(cf.schema(), cf.get_table_storage(), generation, sstables::sstable_state::upload);
        };
        const auto& erm = e.db().local().find_keyspace("ks").get_static_effective_replication_map();
        auto owned_ranges_ptr = compaction::make_owned_ranges_ptr(e.db().local().get_keyspace_local_ranges(erm).get());
        distributed_loader_for_tests::reshard(sstdir, e.db(), "ks", "cf", std::move(make_sstable), std::move(owned_ranges_ptr)).get();
        verify_that_all_sstables_are_local(sstdir, this_smp_shard_count() * this_smp_shard_count()).get();
      });
    });
}

SEASTAR_TEST_CASE(sstable_directory_shared_sstables_reshard_distributes_well_even_if_files_are_not_well_distributed) {
    if (this_smp_shard_count() == 1) {
        fmt::print("Skipping sstable_directory_shared_sstables_reshard_correctly, smp == 1\n");
        return make_ready_future<>();
    }

    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("create table cf (p text PRIMARY KEY, c int)").get();
        auto& cf = e.local_db().find_column_family("ks", "cf");

        e.db().invoke_on_all([] (replica::database& db) {
            auto& cf = db.find_column_family("ks", "cf");
            return cf.disable_auto_compaction();
        }).get();

        unsigned num_sstables = 10 * this_smp_shard_count();

        sharded<sstables::sstable_generation_generator> sharded_gen;
        sharded_gen.start().get();
        auto stop_generator = deferred_stop(sharded_gen);

        for (unsigned nr = 0; nr < num_sstables; ++nr) {
            // always generate the generation on shard#0
            auto generation = sharded_gen.invoke_on(0, [] (auto& gen) {
                return gen();
            }).get();
            make_sstable_for_all_shards(cf, sstables::sstable_state::upload, generation);
        }

      with_sstable_directory(e.db(), "ks", "cf", sstables::sstable_state::upload, [&e] (sharded<sstables::sstable_directory>& sstdir) {
        distributed_loader_for_tests::process_sstable_dir(sstdir, { .throw_on_missing_toc = true }).get();
        verify_that_all_sstables_are_local(sstdir, 0).get();

        sharded<sstables::sstable_generation_generator> sharded_gen;
        sharded_gen.start().get();
        auto stop_generator = deferred_stop(sharded_gen);

        auto make_sstable = [&e, &sharded_gen] (shard_id shard) {
            auto generation = sharded_gen.invoke_on(shard, [] (auto& gen) {
                return gen();
            }).get();
            auto& cf = e.local_db().find_column_family("ks", "cf");
            return cf.get_sstables_manager().make_sstable(cf.schema(), cf.get_table_storage(), generation, sstables::sstable_state::upload);
        };
        distributed_loader_for_tests::reshard(sstdir, e.db(), "ks", "cf", std::move(make_sstable)).get();
        verify_that_all_sstables_are_local(sstdir, this_smp_shard_count() * this_smp_shard_count()).get();
      });
    });
}

SEASTAR_TEST_CASE(sstable_directory_shared_sstables_reshard_respect_max_threshold) {
    if (this_smp_shard_count() == 1) {
        fmt::print("Skipping sstable_directory_shared_sstables_reshard_correctly, smp == 1\n");
        return make_ready_future<>();
    }

    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("create table cf (p text PRIMARY KEY, c int)").get();
        auto& cf = e.local_db().find_column_family("ks", "cf");

        e.db().invoke_on_all([] (replica::database& db) {
            auto& cf = db.find_column_family("ks", "cf");
            return cf.disable_auto_compaction();
        }).get();

        unsigned num_sstables = (cf.schema()->max_compaction_threshold() + 1) * this_smp_shard_count();

        sharded<sstables::sstable_generation_generator> sharded_gen;
        sharded_gen.start().get();
        auto stop_generator = deferred_stop(sharded_gen);

        for (unsigned nr = 0; nr < num_sstables; ++nr) {
            auto generation = sharded_gen.invoke_on(nr % this_smp_shard_count(), [] (auto& gen) {
                return gen();
            }).get();
            make_sstable_for_all_shards(cf, sstables::sstable_state::upload, generation);
        }

      with_sstable_directory(e.db(), "ks", "cf", sstables::sstable_state::upload, [&] (sharded<sstables::sstable_directory>& sstdir) {
        distributed_loader_for_tests::process_sstable_dir(sstdir, { .throw_on_missing_toc = true }).get();
        verify_that_all_sstables_are_local(sstdir, 0).get();

        sharded<sstables::sstable_generation_generator> sharded_gen;
        sharded_gen.start().get();
        auto stop_generator = deferred_stop(sharded_gen);

        auto make_sstable = [&e, &sharded_gen] (shard_id shard) {
            auto generation = sharded_gen.invoke_on(shard, [] (auto& gen) {
                return gen();
            }).get();
            auto& cf = e.local_db().find_column_family("ks", "cf");
            return cf.get_sstables_manager().make_sstable(cf.schema(), cf.get_table_storage(), generation, sstables::sstable_state::upload);
        };
        distributed_loader_for_tests::reshard(sstdir, e.db(), "ks", "cf", std::move(make_sstable)).get();
        // The sstables are about the same size, and there's plenty of free space, so the jobs are only limited by
        // max_threshold, and each writes an sstable to every shard.
        auto max_threshold = cf.schema()->max_compaction_threshold();
        auto jobs = (num_sstables + max_threshold - 1) / max_threshold;
        verify_that_all_sstables_are_local(sstdir, jobs * this_smp_shard_count()).get();
      });
    });
}

// Reshards num_sstables shared sstables of table ks.cf, made by make_shared_sstable, and calls verify on every
// shard, with the resharded sstables the shard owns.
static void reshard_shared_sstables(cql_test_env& e, unsigned num_sstables,
        std::function<void (replica::table&, sstables::generation_type, unsigned)> make_shared_sstable,
        std::function<void (std::vector<sstables::shared_sstable>)> verify) {
    e.db().invoke_on_all([] (replica::database& db) {
        return db.find_column_family("ks", "cf").disable_auto_compaction();
    }).get();
    auto& cf = e.local_db().find_column_family("ks", "cf");

    sharded<sstables::sstable_generation_generator> sharded_gen;
    sharded_gen.start().get();
    auto stop_generator = deferred_stop(sharded_gen);

    for (unsigned nr = 0; nr < num_sstables; ++nr) {
        auto generation = sharded_gen.invoke_on(nr % this_smp_shard_count(), [] (auto& gen) {
            return gen();
        }).get();
        make_shared_sstable(cf, generation, nr);
    }

    with_sstable_directory(e.db(), "ks", "cf", sstables::sstable_state::upload, [&] (sharded<sstables::sstable_directory>& sstdir) {
        distributed_loader_for_tests::process_sstable_dir(sstdir, { .throw_on_missing_toc = true }).get();
        verify_that_all_sstables_are_local(sstdir, 0).get();

        auto make_sstable = [&e, &sharded_gen] (shard_id shard) {
            auto generation = sharded_gen.invoke_on(shard, [] (auto& gen) {
                return gen();
            }).get();
            auto& cf = e.local_db().find_column_family("ks", "cf");
            return cf.get_sstables_manager().make_sstable(cf.schema(), cf.get_table_storage(), generation, sstables::sstable_state::upload);
        };
        distributed_loader_for_tests::reshard(sstdir, e.db(), "ks", "cf", std::move(make_sstable)).get();

        sstdir.invoke_on_all([&] (sstables::sstable_directory& d) -> future<> {
            std::vector<sstables::shared_sstable> sstables;
            co_await d.do_for_each_sstable([&] (sstables::shared_sstable sst) {
                sstables.push_back(std::move(sst));
                return make_ready_future<>();
            });
            verify(std::move(sstables));
        }).get();
    });
}

SEASTAR_TEST_CASE(sstable_directory_reshard_job_builder) {
    return sstables::test_env::do_with_async([] (test_env& env) {
        auto sst = make_sstable_for_this_shard(std::bind(new_env_sstable, std::ref(env)));

        constexpr uint64_t MB = 1024 * 1024;
        constexpr unsigned shard_count = 8;
        constexpr size_t max_sstables_per_job = 32;

        // Open infos of sstables of the given sizes, and resharding groups and first tokens if given. Each is told
        // apart by its generation, which is its index, counted from 1.
        auto make_infos = [&] (const std::vector<uint64_t>& sizes, const std::vector<int64_t>& groups = {}, const std::vector<int64_t>& first_tokens = {}) {
            compaction::reshard_candidates infos;
            for (size_t i = 0; i < sizes.size(); ++i) {
                auto info = sst->get_open_info().get();
                info.bytes_on_disk = sizes[i];
                info.generation = sstables::generation_type(i + 1);
                info.first_token = dht::token(first_tokens.empty() ? int64_t(i) : first_tokens[i]);
                infos.push_back(compaction::reshard_candidate{.group = groups.empty() ? 0 : groups[i], .info = std::move(info)});
            }
            return infos;
        };
        auto job_size = [] (const compaction::reshard_job& job) {
            auto size = std::ranges::fold_left(job.info_vec | std::views::transform(&sstables::foreign_sstable_open_info::bytes_on_disk), uint64_t(0), std::plus{});
            BOOST_REQUIRE_EQUAL(job.bytes_on_disk, size);
            return size;
        };
        auto generations = [] (const compaction::reshard_job& job) {
            return job.info_vec | std::views::transform([] (const auto& info) { return info.generation.as_int(); }) | std::ranges::to<std::vector>();
        };

        // Plenty of space: every shard gets a job, of max_threshold sstables at most, which stops once it reaches
        // its fair share of the work, and the jobs take the sstables in order.
        {
            std::vector<uint64_t> sizes(100, 10 * MB);
            auto total = std::ranges::fold_left(sizes, uint64_t(0), std::plus{});
            auto builder = compaction::reshard_job_builder(make_infos(sizes), max_sstables_per_job, shard_count);
            int64_t next_generation = 1;
            for (unsigned shard = 0; shard < shard_count; ++shard) {
                auto job = builder.next_job(std::numeric_limits<uint64_t>::max());
                BOOST_REQUIRE(job);
                BOOST_REQUIRE(!job->info_vec.empty());
                BOOST_REQUIRE_LE(job->info_vec.size(), max_sstables_per_job);
                // 100 sstables of 10MB on 8 shards: 13 sstables reach the fair share of 125MB.
                BOOST_REQUIRE_EQUAL(job->info_vec.size(), std::min<size_t>(13, sizes.size() + 1 - next_generation));
                BOOST_REQUIRE_LT(job_size(*job) - 10 * MB, (total + shard_count - 1) / shard_count);
                for (auto generation : generations(*job)) {
                    BOOST_REQUIRE_EQUAL(generation, next_generation++);
                }
            }
        }

        // Space for 2 sstables per shard: the space is shared equally, so every shard gets a job of 2 sstables, and
        // they all run in parallel, rather than the first shards taking it all up to their fair share.
        {
            std::vector<uint64_t> sizes(100, 10 * MB);
            auto builder = compaction::reshard_job_builder(make_infos(sizes), max_sstables_per_job, shard_count);
            uint64_t reserved = 0;
            for (unsigned shard = 0; shard < shard_count; ++shard) {
                auto job = builder.next_job(160 * MB);
                BOOST_REQUIRE(job);
                BOOST_REQUIRE_EQUAL(job->info_vec.size(), 2);
                reserved += job_size(*job);
            }
            BOOST_REQUIRE_EQUAL(reserved, 160 * MB);
        }

        // An sstable bigger than the budget is resharded alone when no job is running, and blocks others meanwhile.
        {
            auto builder = compaction::reshard_job_builder(make_infos({300 * MB, 10 * MB}), max_sstables_per_job, shard_count);
            auto job = builder.next_job(200 * MB);
            BOOST_REQUIRE(job);
            BOOST_REQUIRE_EQUAL(generations(*job), std::vector<int64_t>({1}));
            BOOST_REQUIRE(!builder.next_job(200 * MB));
            builder.job_done(job->bytes_on_disk);
            job = builder.next_job(200 * MB);
            BOOST_REQUIRE(job);
            BOOST_REQUIRE_EQUAL(generations(*job), std::vector<int64_t>({2}));
            BOOST_REQUIRE(builder.empty());
        }

        // Space for 4 sstables at a time: they run on 4 shards, each alone, as the space shared by the 8 shards
        // is smaller than an sstable, and the others wait until a job is done.
        {
            std::vector<uint64_t> sizes(20, 10 * MB);
            auto builder = compaction::reshard_job_builder(make_infos(sizes), max_sstables_per_job, shard_count);
            std::vector<compaction::reshard_job> running;
            for (unsigned shard = 0; shard < 4; ++shard) {
                auto job = builder.next_job(40 * MB);
                BOOST_REQUIRE(job);
                BOOST_REQUIRE_EQUAL(job->info_vec.size(), 1);
                running.push_back(std::move(*job));
            }
            BOOST_REQUIRE(!builder.next_job(40 * MB));
            // The budget is measured again for every job, so space freed by deletions is reused right away.
            BOOST_REQUIRE(builder.next_job(50 * MB));
            builder.job_done(running.back().bytes_on_disk);
            BOOST_REQUIRE(builder.next_job(50 * MB));
        }

        // Sstables of different groups are never resharded together, and the groups are resharded in order.
        {
            auto builder = compaction::reshard_job_builder(make_infos(std::vector<uint64_t>(6, 10 * MB), {1, 0, 1, 0, 1, 0}), max_sstables_per_job, 1);
            auto job = builder.next_job(std::numeric_limits<uint64_t>::max());
            BOOST_REQUIRE(job);
            BOOST_REQUIRE_EQUAL(generations(*job), std::vector<int64_t>({2, 4, 6}));
            builder.job_done(job->bytes_on_disk);
            job = builder.next_job(std::numeric_limits<uint64_t>::max());
            BOOST_REQUIRE(job);
            BOOST_REQUIRE_EQUAL(generations(*job), std::vector<int64_t>({1, 3, 5}));
            BOOST_REQUIRE(builder.empty());
        }

        // Within a group, sstables are resharded in the order of their first token.
        {
            auto builder = compaction::reshard_job_builder(make_infos(std::vector<uint64_t>(6, 10 * MB), {0, 0, 0, 1, 1, 1}, {30, 10, 20, 5, -5, 0}), 2, 1);
            std::vector<std::vector<int64_t>> jobs;
            while (!builder.empty()) {
                auto job = builder.next_job(std::numeric_limits<uint64_t>::max());
                BOOST_REQUIRE(job);
                jobs.push_back(generations(*job));
                builder.job_done(job->bytes_on_disk);
            }
            BOOST_REQUIRE_EQUAL(jobs, std::vector<std::vector<int64_t>>({{2, 3}, {1}, {5, 6}, {4}}));
        }

        // Shards take turns: a shard's job is done when its turn comes, and it asks for another. When it has to
        // wait, the oldest running job is done. For random sstable sizes, groups and budgets, every sstable is
        // resharded exactly once, with sstables of its group only, the running jobs never need more than the
        // budget, unless a single job runs, and with enough budget for all sstables at once, every shard gets a job.
        for (auto budget : {50 * MB, 500 * MB, 5000 * MB, std::numeric_limits<uint64_t>::max()}) {
            std::vector<uint64_t> sizes;
            std::vector<int64_t> groups;
            for (unsigned i = 0; i < 300; ++i) {
                sizes.push_back(tests::random::get_int<uint64_t>(1, 100 * MB));
                groups.push_back(tests::random::get_int<int64_t>(0, 2));
            }
            auto total = std::ranges::fold_left(sizes, uint64_t(0), std::plus{});
            auto builder = compaction::reshard_job_builder(make_infos(sizes, groups), max_sstables_per_job, shard_count);
            std::vector<std::optional<compaction::reshard_job>> running(shard_count);
            std::deque<unsigned> running_order;
            std::vector<unsigned> jobs_per_shard(shard_count);
            std::set<int64_t> resharded;
            uint64_t running_size = 0;
            auto finish = [&] (unsigned shard) {
                builder.job_done(running[shard]->bytes_on_disk);
                running_size -= running[shard]->bytes_on_disk;
                running[shard].reset();
                std::erase(running_order, shard);
            };
            for (unsigned shard = 0; !builder.empty(); shard = (shard + 1) % shard_count) {
                if (running[shard]) {
                    finish(shard);
                }
                auto job = builder.next_job(budget);
                if (!job) {
                    BOOST_REQUIRE(!running_order.empty());
                    finish(running_order.front());
                    continue;
                }
                BOOST_REQUIRE(!job->info_vec.empty());
                BOOST_REQUIRE_LE(job->info_vec.size(), max_sstables_per_job);
                for (auto generation : generations(*job)) {
                    BOOST_REQUIRE(resharded.insert(generation).second);
                    BOOST_REQUIRE_EQUAL(groups[generation - 1], groups[generations(*job).front() - 1]);
                }
                running_size += job_size(*job);
                BOOST_REQUIRE(running_size <= budget || running_order.empty());
                running[shard] = std::move(job);
                running_order.push_back(shard);
                ++jobs_per_shard[shard];
            }
            BOOST_REQUIRE_EQUAL(resharded.size(), sizes.size());
            if (budget >= total) {
                BOOST_REQUIRE(std::ranges::all_of(jobs_per_shard, [] (unsigned jobs) { return jobs > 0; }));
            }
        }
    });
}

// Resharding a TWCS table writes each time window to sstables of its own.
SEASTAR_TEST_CASE(sstable_directory_reshard_twcs_keeps_windows_apart) {
    if (this_smp_shard_count() == 1) {
        fmt::print("Skipping sstable_directory_reshard_twcs_keeps_windows_apart, smp == 1\n");
        return make_ready_future<>();
    }

    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("create table cf (p text PRIMARY KEY, c int) with compaction = "
                "{'class': 'TimeWindowCompactionStrategy', 'compaction_window_unit': 'HOURS', 'compaction_window_size': '1'}").get();

        constexpr unsigned windows = 3;
        constexpr api::timestamp_type window_size = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::hours(1)).count();
        auto window_of = [] (api::timestamp_type ts) {
            return ts / window_size;
        };

        // Windows found in the resharded sstables of every shard.
        std::vector<std::array<bool, windows>> windows_per_shard(this_smp_shard_count());
        reshard_shared_sstables(e, windows * 2 * this_smp_shard_count(), [] (replica::table& cf, sstables::generation_type generation, unsigned nr) {
            auto timestamp = (nr % windows) * window_size + nr;
            make_sstable_for_all_shards(cf, sstables::sstable_state::upload, generation, this_smp_shard_count(), 1, timestamp);
        }, [&] (std::vector<sstables::shared_sstable> sstables) {
            for (const auto& sst : sstables) {
                const auto& stats = sst->get_stats_metadata();
                THREADSAFE_BOOST_REQUIRE_EQUAL(window_of(stats.min_timestamp), window_of(stats.max_timestamp));
                THREADSAFE_BOOST_REQUIRE(window_of(stats.min_timestamp) < windows);
                windows_per_shard[this_shard_id()][window_of(stats.min_timestamp)] = true;
            }
        });

        for (const auto& shard_windows : windows_per_shard) {
            BOOST_REQUIRE(std::ranges::all_of(shard_windows, std::identity{}));
        }
    });
}

// Resharding writes the output of each job on a shard as a run of sstables no bigger than
// the strategy's maximum sstable size.
static void test_reshard_respects_max_sstable_size(sstring compaction_class) {
    if (this_smp_shard_count() == 1) {
        fmt::print("Skipping test_reshard_respects_max_sstable_size, smp == 1\n");
        return;
    }

    do_with_cql_env_thread([&] (cql_test_env& e) {
        e.execute_cql(seastar::format("create table cf (p text PRIMARY KEY, c blob) with compaction = "
                "{{'class': '{}', 'sstable_size_in_mb': '1'}}", compaction_class)).get();
        constexpr uint64_t max_sstable_size = 1024 * 1024;
        constexpr size_t value_size = 8 * 1024;
        // Every shard gets about 3MB from every input sstable.
        constexpr unsigned partitions_per_shard = 3 * max_sstable_size / value_size;

        // Whether every shard has a run of more than one resharded sstable.
        std::vector<char> found_multi_sstable_run(this_smp_shard_count(), false);
        reshard_shared_sstables(e, 2 * this_smp_shard_count(), [] (replica::table& cf, sstables::generation_type generation, unsigned) {
            make_sstable_for_all_shards(cf, sstables::sstable_state::upload, generation, this_smp_shard_count(), partitions_per_shard, 0,
                    data_value(tests::random::get_bytes(value_size)));
        }, [&] (std::vector<sstables::shared_sstable> sstables) {
            std::map<sstables::run_id, std::vector<sstables::shared_sstable>> runs;
            for (auto& sst : sstables) {
                // The writer stops at the first partition boundary past the limit.
                THREADSAFE_BOOST_REQUIRE(sst->data_size() <= max_sstable_size + 2 * value_size);
                runs[sst->run_identifier()].push_back(std::move(sst));
            }
            for (auto& [_, run] : runs) {
                // The sstables of a run must not overlap.
                const auto& s = *run.front()->get_schema();
                std::ranges::sort(run, [&] (const auto& a, const auto& b) {
                    return a->get_first_decorated_key().tri_compare(s, b->get_first_decorated_key()) < 0;
                });
                for (size_t i = 1; i < run.size(); ++i) {
                    THREADSAFE_BOOST_REQUIRE(run[i - 1]->get_last_decorated_key().tri_compare(s, run[i]->get_first_decorated_key()) < 0);
                }
                found_multi_sstable_run[this_shard_id()] |= run.size() > 1;
            }
        });

        BOOST_REQUIRE(std::ranges::all_of(found_multi_sstable_run, std::identity{}));
    }).get();
}

SEASTAR_THREAD_TEST_CASE(sstable_directory_reshard_ics_respects_fragment_size) {
    test_reshard_respects_max_sstable_size("IncrementalCompactionStrategy");
}

SEASTAR_THREAD_TEST_CASE(test_multiple_data_dirs) {
    std::vector<tmpdir> data_dirs;
    data_dirs.resize(2);
    sstring ks_name = "ks";
    sstring tbl_name = "test";
    sstring uuid_sstring;
    cql_test_config cfg;
    cfg.db_config->data_file_directories({
        data_dirs[0].path().native(),
        data_dirs[1].path().native()
    }, db::config::config_source::CommandLine);
    do_with_cql_env_thread([&] (cql_test_env& e) {
        e.execute_cql(format("create table {}.{} (p text PRIMARY KEY, c int)", ks_name, tbl_name)).get();
        auto id = e.local_db().find_uuid(ks_name, tbl_name);
        uuid_sstring = id.to_sstring();
        boost::erase_all(uuid_sstring, "-");
        e.execute_cql(format("insert into {}.{} (p, c) values ('one', 1)", ks_name, tbl_name)).get();
        e.execute_cql(format("insert into {}.{} (p, c) values ('two', 2)", ks_name, tbl_name)).get();
    }, cfg).get();

    sstring tbl_dirname = tbl_name + "-" + uuid_sstring;
    BOOST_REQUIRE(file_exists((data_dirs[0].path() / ks_name / tbl_dirname).native()).get());
    BOOST_REQUIRE(file_exists((data_dirs[1].path() / ks_name / tbl_dirname).native()).get());

    // All sstables are now in dir-0, because tables flush their sstables
    // into this dir only. Move all sstables from dir-0 to dir-1 to check
    // how populator picks sstables from it, not only from "default" dir-0
    std::vector<sstring> filenames;
    lister::scan_dir(data_dirs[0].path() / ks_name / tbl_dirname, lister::dir_entry_types::of<directory_entry_type::regular>(), [&filenames] (fs::path dir, directory_entry de) {
        filenames.push_back(de.name);
        return make_ready_future<>();
    }).get();
    for (auto&& name : filenames) {
        rename_file((data_dirs[0].path() / ks_name / tbl_dirname / name).native(), (data_dirs[1].path() / ks_name / tbl_dirname / name).native()).get();
    }

    do_with_cql_env_thread([&] (cql_test_env& e) {
        auto res = e.execute_cql(format("select * from {}.{}", ks_name, tbl_name)).get();
        assert_that(res).is_rows().with_size(2).with_rows({
            { utf8_type->decompose("one"), int32_type->decompose(1) },
            { utf8_type->decompose("two"), int32_type->decompose(2) }
        });
    }, cfg).get();
}

fs::path table_dirname(cql_test_env& e, const fs::path& root, sstring ks, sstring cf) {
    auto id = e.local_db().find_uuid(ks, cf);
    sstring uuid_sstring = id.to_sstring();
    boost::erase_all(uuid_sstring, "-");
    return root / ks / (cf + "-" + uuid_sstring);
}

SEASTAR_THREAD_TEST_CASE(test_user_datadir_layout) {
    sstring ks = "ks";
    sstring cf = "test";
    tmpdir data_dir;
    fs::path tbl_dirname;
    cql_test_config cfg;
    cfg.db_config->data_file_directories({
        data_dir.path().native(),
    }, db::config::config_source::CommandLine);

    do_with_cql_env_thread([&] (cql_test_env& e) {
        e.execute_cql(format("create table {}.{} (p text PRIMARY KEY, c int)", ks, cf)).get();
        tbl_dirname = table_dirname(e, data_dir.path(), ks, cf);
        testlog.info("Checking {}.{}: {}", ks, cf, tbl_dirname);
    }, cfg).get();

    BOOST_REQUIRE(file_exists(tbl_dirname.native()).get());
    BOOST_REQUIRE(file_exists((tbl_dirname / sstables::upload_dir).native()).get());
    BOOST_REQUIRE(file_exists((tbl_dirname / sstables::staging_dir).native()).get());

    seastar::recursive_remove_directory(tbl_dirname.native()).get();
    do_with_cql_env_thread([&] (cql_test_env& e) { /* nothing -- just populate */ }, cfg).get();

    BOOST_REQUIRE(file_exists(tbl_dirname.native()).get());
    BOOST_REQUIRE(file_exists((tbl_dirname / sstables::upload_dir).native()).get());
    BOOST_REQUIRE(file_exists((tbl_dirname / sstables::staging_dir).native()).get());
}

SEASTAR_THREAD_TEST_CASE(test_system_datadir_layout) {
    tmpdir data_dir;
    cql_test_config cfg;
    cfg.db_config->data_file_directories({
        data_dir.path().native(),
    }, db::config::config_source::CommandLine);

    do_with_cql_env_thread([&] (cql_test_env& e) {
        auto tbl_dirname = table_dirname(e, data_dir.path(), "system", "local");
        testlog.info("Checking system.local: {}", tbl_dirname);

        BOOST_REQUIRE(file_exists(tbl_dirname.native()).get());
        BOOST_REQUIRE(file_exists((tbl_dirname / sstables::upload_dir).native()).get());
        BOOST_REQUIRE(file_exists((tbl_dirname / sstables::staging_dir).native()).get());

        tbl_dirname = table_dirname(e, data_dir.path(), "system", "config");
        testlog.info("Checking system.config: {}", tbl_dirname);

        BOOST_REQUIRE(!file_exists(tbl_dirname.native()).get());
    }, cfg).get();
}

SEASTAR_TEST_CASE(test_pending_log_garbage_collection) {
    return sstables::test_env::do_with_sharded_async([] (auto& env) {
      for (auto state : {sstables::sstable_state::normal, sstables::sstable_state::staging}) {
        auto base = env.local().tempdir().path() / fmt::to_string(table_id::create_random_id());
        auto dir = base / fmt::to_string(state);
        recursive_touch_directory(dir.native()).get();

        auto new_sstable = [&] {
            return env.local().make_sstable(test_table_schema(), dir.native());
        };
        std::vector<shared_sstable> ssts_to_keep;
        for (int i = 0; i < 2; i++) {
            ssts_to_keep.emplace_back(make_sstable_for_this_shard(new_sstable));
        }
        testlog.debug("SSTables to keep: {}", ssts_to_keep);
        std::vector<shared_sstable> ssts_to_remove;
        for (int i = 0; i < 3; i++) {
            ssts_to_remove.emplace_back(make_sstable_for_this_shard(new_sstable));
        }
        testlog.debug("SSTables to remove: {}", ssts_to_remove);

        // Now start atomic deletion -- create the pending deletion log for all
        // three sstables, move TOC file for one of them into temporary-TOC, and 
        // partially delete another
        auto base_opened_dir = opened_directory(base);
        sstable_directory::create_pending_deletion_log(base_opened_dir, ssts_to_remove).get();
        rename_file(test(ssts_to_remove[1]).filename(sstables::component_type::TOC).native(), test(ssts_to_remove[1]).filename(sstables::component_type::TemporaryTOC).native()).get();
        rename_file(test(ssts_to_remove[2]).filename(sstables::component_type::TOC).native(), test(ssts_to_remove[2]).filename(sstables::component_type::TemporaryTOC).native()).get();
        remove_file(test(ssts_to_remove[2]).filename(sstables::component_type::Data).native()).get();

        // mimic distributed_loader table_populator::start order
        // as the pending_delete_dir is now shared, at the table base directory
        if (state != sstables::sstable_state::normal) {
            with_sstable_directory(base, sstables::sstable_state::normal, env, [&] (sharded<sstables::sstable_directory>& sstdir) {
                auto expect_ok = distributed_loader_for_tests::process_sstable_dir(sstdir, { .throw_on_missing_toc = true, .garbage_collect = true });
                BOOST_REQUIRE_NO_THROW(expect_ok.get());
            });
        }

        with_sstable_directory(base, state, env, [&] (sharded<sstables::sstable_directory>& sstdir) {
            auto expect_ok = distributed_loader_for_tests::process_sstable_dir(sstdir, { .throw_on_missing_toc = true, .garbage_collect = true });
            BOOST_REQUIRE_NO_THROW(expect_ok.get());

            auto collected = sstdir.map_reduce0(
                [] (auto& sstdir) {
                    return do_with(std::set<sstables::generation_type>(), [&sstdir] (auto& gens) {
                        return sstdir.do_for_each_sstable([&] (const shared_sstable& sst) {
                            gens.emplace(sst->generation());
                            return make_ready_future<>();
                        }).then([&gens] () mutable -> future<std::set<sstables::generation_type>> {
                            return make_ready_future<std::set<sstables::generation_type>>(std::move(gens));;
                        });
                    });
                }, std::set<sstables::generation_type>(),
                [] (auto&& res, auto&& gens) {
                    res.merge(gens);
                    return std::move(res);
                }
            ).get();

            std::set<sstables::generation_type> expected;
            for (auto& sst : ssts_to_keep) {
                expected.insert(sst->generation());
            }

            BOOST_REQUIRE_EQUAL(expected, collected);
        });
      }
    });
}

// Reproducer for SCYLLADB-5328: an sstable that survives an atomic deletion
// must keep the pending-delete log, or a restart loads it alone.
SEASTAR_TEST_CASE(test_atomic_deletion_keeps_log_when_unlink_fails) {
    return sstables::test_env::do_with_sharded_async([] (auto& env) {
        auto base = env.local().tempdir().path() / fmt::to_string(table_id::create_random_id());
        recursive_touch_directory(base.native()).get();

        auto new_sstable = [&] {
            return env.local().make_sstable(test_table_schema(), base.native());
        };
        std::vector<shared_sstable> ssts;
        for (int i = 0; i < 2; i++) {
            ssts.emplace_back(make_sstable_for_this_shard(new_sstable));
        }
        auto survivor_toc = test(ssts[0]).filename(sstables::component_type::TOC).native();
        auto deleted_toc = test(ssts[1]).filename(sstables::component_type::TOC).native();

        // A directory where the TOC is renamed to makes that rename fail with
        // EISDIR, before any component of the first sstable is removed.
        auto blocker = test(ssts[0]).filename(sstables::component_type::TemporaryTOC).native();
        touch_directory(blocker).get();

        {
            auto deletion = env.local().manager().make_atomic_deletion(ssts);
            deletion.commit().get();
            deletion.execute().get();
        }

        BOOST_REQUIRE(file_exists(survivor_toc).get());
        BOOST_REQUIRE(!file_exists(deleted_toc).get());

        auto pending_delete_dir = base / sstables::pending_delete_dir;
        auto list_logs = [&] {
            std::vector<sstring> logs;
            lister::scan_dir(pending_delete_dir, lister::dir_entry_types::of<directory_entry_type::regular>(),
                    [&logs] (fs::path, directory_entry de) {
                logs.push_back(de.name);
                return make_ready_future<>();
            }).get();
            return logs;
        };
        BOOST_REQUIRE_EQUAL(list_logs().size(), 1);

        // With the failure gone, the replay on startup finishes the deletion.
        remove_file(blocker).get();
        ssts.clear();
        // The files of the deleted sstable are removed in the background. Let
        // that finish, so that it doesn't race with the scan.
        env.local().manager().await_destroyed_sstables().get();
        with_sstable_directory(base, sstables::sstable_state::normal, env, [&] (sharded<sstables::sstable_directory>& sstdir) {
            auto expect_ok = distributed_loader_for_tests::process_sstable_dir(sstdir, { .throw_on_missing_toc = true, .garbage_collect = true });
            BOOST_REQUIRE_NO_THROW(expect_ok.get());
        });
        BOOST_REQUIRE(!file_exists(survivor_toc).get());
        BOOST_REQUIRE(list_logs().empty());
    });
}

// Checks that an atomic deletion keeps the files or objects of an sstable until
// the last reference to it is dropped, so that readers that still hold the
// sstable can open its components by name. Checks also unlink() outside of an
// atomic deletion. On a local filesystem, it removes the files right away. On
// object storage, it also keeps the objects until the last reference is
// dropped.
static void test_atomic_deletion_defers_file_removal_fn(test_env& env) {
    const bool local = env.get_storage_options().is_local_type();
    // Without compression, the sstable has CRC.db, which read_checksum()
    // opens by name.
    auto s = schema_builder(this_smp_shard_count(), "ks", "cf")
            .with_column("p", bytes_type, column_kind::partition_key)
            .with_column("c", int32_type)
            .set_compressor_params(compression_parameters::no_compression())
            .build();
    auto make_sst = [&] {
        mutation m(s, tests::generate_partition_key(s));
        m.set_clustered_cell(clustering_key::make_empty(), bytes("c"), data_value(int32_t(0)), api::timestamp_type(0));
        return make_sstable_containing(env.make_sstable(s), {m}).get();
    };
    // A storage of its own looks the components up after the sstable is
    // destroyed.
    auto storage = env.make_storage(s);
    // The locations of all components of the sstable, except the TOC.
    auto component_locations = [&] (const shared_sstable& sst) {
        std::vector<sstring> locations;
        for (const auto& [type, name] : sst->all_components()) {
            if (type != component_type::TOC) {
                locations.push_back(storage->component_fqn(*sst, type));
            }
        }
        return locations;
    };
    // The locations that exist, or that don't exist if `exist` is false.
    auto filter_existing = [&] (const std::vector<sstring>& locations, bool exist = true) {
        std::vector<sstring> found;
        for (const auto& location : locations) {
            if (storage->exists(location).get() == exist) {
                found.push_back(location);
            }
        }
        return found;
    };
    auto list_dir = [&] {
        std::vector<sstring> files;
        lister::scan_dir(env.tempdir().path(), lister::dir_entry_types::of<directory_entry_type::regular>(),
                [&files] (fs::path, directory_entry de) {
            files.push_back(de.name);
            return make_ready_future<>();
        }).get();
        return files;
    };
    // Releases the sstable, and checks that its files or objects are removed
    // then.
    auto release = [&] (shared_sstable& sst, std::vector<sstring> locations, sstring toc) {
        sst = {};
        env.manager().await_destroyed_sstables().get();
        locations.push_back(std::move(toc));
        auto remaining = filter_existing(locations);
        BOOST_REQUIRE_MESSAGE(remaining.empty(), fmt::format("Expected no components after destroy, found: {}", remaining));
        if (local) {
            remaining = list_dir();
            BOOST_REQUIRE_MESSAGE(remaining.empty(), fmt::format("Expected empty sstable dir after destroy, found: {}", remaining));
        }
    };

    auto sst = make_sst();
    BOOST_REQUIRE(sst->has_component(component_type::CRC));
    auto locations = component_locations(sst);
    auto toc = storage->component_fqn(*sst, component_type::TOC);
    {
        auto deletion = env.manager().make_atomic_deletion({sst});
        deletion.commit().get();
        deletion.execute().get();
    }
    auto missing = filter_existing(locations, false);
    BOOST_REQUIRE_MESSAGE(missing.empty(), fmt::format("Expected all components after atomic deletion, missing: {}", missing));
    if (local) {
        // The TOC is renamed, so that a restart removes the sstable.
        BOOST_REQUIRE(!storage->exists(toc).get());
        BOOST_REQUIRE(storage->exists(storage->component_fqn(*sst, component_type::TemporaryTOC)).get());
    } else {
        // The TOC object stays. The registry entry records the deletion, so
        // that a restart removes the sstable.
        BOOST_REQUIRE(storage->exists(toc).get());
    }
    BOOST_REQUIRE(sst->read_checksum().get());
    release(sst, std::move(locations), std::move(toc));

    sst = make_sst();
    locations = component_locations(sst);
    toc = storage->component_fqn(*sst, component_type::TOC);
    sst->unlink().get();
    if (local) {
        auto remaining = list_dir();
        BOOST_REQUIRE_MESSAGE(remaining.empty(), fmt::format("Expected empty sstable dir after unlink, found: {}", remaining));
        BOOST_REQUIRE(!sst->read_checksum().get());
    } else {
        missing = filter_existing(locations, false);
        BOOST_REQUIRE_MESSAGE(missing.empty(), fmt::format("Expected all components after unlink, missing: {}", missing));
        BOOST_REQUIRE(sst->read_checksum().get());
    }
    release(sst, std::move(locations), std::move(toc));
}

SEASTAR_TEST_CASE(test_atomic_deletion_defers_file_removal) {
    return test_env::do_with_async([] (test_env& env) { test_atomic_deletion_defers_file_removal_fn(env); });
}

SEASTAR_TEST_CASE(test_atomic_deletion_defers_file_removal_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([] (test_env& env) { test_atomic_deletion_defers_file_removal_fn(env); },
            test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(test_atomic_deletion_defers_file_removal_gcs, gcs_fixture,
        *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([] (test_env& env) { test_atomic_deletion_defers_file_removal_fn(env); },
            test_env_config{.storage = make_test_object_storage_options("GS")});
}

// Checks that an unlink() outside of an atomic deletion that fails to remove
// some of the files doesn't leave the sstable marked as one whose files are all
// there. Otherwise, read_checksum() would open CRC.db, which is gone.
SEASTAR_TEST_CASE(test_unlink_partial_failure_skips_checksum_read) {
    return test_env::do_with_async([] (test_env& env) {
        // Without compression, the sstable has CRC.db, which read_checksum()
        // opens by name.
        auto s = schema_builder(this_smp_shard_count(), "ks", "cf")
                .with_column("p", bytes_type, column_kind::partition_key)
                .with_column("c", int32_type)
                .set_compressor_params(compression_parameters::no_compression())
                .build();
        mutation m(s, tests::generate_partition_key(s));
        m.set_clustered_cell(clustering_key::make_empty(), bytes("c"), data_value(int32_t(0)), api::timestamp_type(0));
        auto sst = make_sstable_containing(env.make_sstable(s), {m}).get();
        BOOST_REQUIRE(sst->has_component(component_type::CRC));
        auto crc = test(sst).filename(component_type::CRC).native();
        auto temp_toc = test(sst).filename(component_type::TemporaryTOC).native();

        // A non-empty directory in place of Statistics.db makes its removal
        // fail with ENOTEMPTY, while the other components are removed.
        auto blocker = test(sst).filename(component_type::Statistics).native();
        remove_file(blocker).get();
        touch_directory(blocker).get();
        touch_directory(blocker + "/x").get();

        sst->unlink().get();
        BOOST_REQUIRE(!file_exists(crc).get());
        // The temporary TOC makes a restart remove the rest.
        BOOST_REQUIRE(file_exists(temp_toc).get());
        BOOST_REQUIRE(!sst->read_checksum().get());

        // The removal isn't tried again when the sstable is released.
        sst = {};
        env.manager().await_destroyed_sstables().get();
        BOOST_REQUIRE(file_exists(temp_toc).get());
    });
}

SEASTAR_TEST_CASE(sstable_directory_test_reshard_vnodes) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("create table cf (p text PRIMARY KEY, c int)").get();
        auto& cf = e.local_db().find_column_family("ks", "cf");

        e.db().invoke_on_all([] (replica::database& db) {
            auto& cf = db.find_column_family("ks", "cf");
            return cf.disable_auto_compaction();
        }).get();

        unsigned num_sstables = 10 * this_smp_shard_count();

        sharded<sstables::sstable_generation_generator> sharded_gen;
        sharded_gen.start().get();
        auto stop_generator = deferred_stop(sharded_gen);

        for (unsigned nr = 0; nr < num_sstables; ++nr) {
            auto generation = sharded_gen.invoke_on(nr % this_smp_shard_count(), [] (auto& gen) {
                return gen();
            }).get();
            make_sstable_for_all_shards(cf, sstables::sstable_state::upload, generation, this_smp_shard_count());
        }

        with_sstable_directory(e.db(), "ks", "cf", sstables::sstable_state::upload, [&] (sharded<sstables::sstable_directory>& sstdir) {
            distributed_loader_for_tests::process_sstable_dir(sstdir, { .throw_on_missing_toc = true }).get();

            sharded<sstables::sstable_generation_generator> sharded_gen;
            sharded_gen.start().get();
            auto stop_generator = deferred_stop(sharded_gen);

            auto make_sstable = [&e, &sharded_gen] (shard_id shard) {
                auto generation = sharded_gen.invoke_on(shard, [] (auto& gen) {
                    return gen();
                }).get();
                auto& cf = e.local_db().find_column_family("ks", "cf");
                return cf.get_sstables_manager().make_sstable(cf.schema(), cf.get_table_storage(), generation, sstables::sstable_state::upload);
            };

            const auto& erm = e.local_db().find_keyspace("ks").get_static_effective_replication_map();
            auto owned_ranges_ptr = compaction::make_owned_ranges_ptr(e.local_db().get_keyspace_local_ranges(erm).get());
            bool vnodes_resharding = true;
            distributed_loader_for_tests::reshard(sstdir, e.db(), "ks", "cf", std::move(make_sstable), owned_ranges_ptr, vnodes_resharding).get();
            verify_that_all_sstables_are_contained_in_ranges(sstdir, owned_ranges_ptr).get();
        });
    });
}

BOOST_AUTO_TEST_SUITE_END()
