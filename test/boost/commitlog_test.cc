/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */


#include <boost/test/unit_test.hpp>

#include <stdlib.h>
#include <cstring>
#include <sstream>
#include <regex>
#include <iostream>
#include <unordered_map>
#include <unordered_set>
#include <set>
#include <deque>
#include <limits>

#include <fmt/ranges.h>

#undef SEASTAR_TESTING_MAIN
#include <seastar/testing/test_case.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/core/future-util.hh>
#include <seastar/core/do_with.hh>
#include <seastar/core/metrics_api.hh>
#include <seastar/core/file.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/sleep.hh>
#include <seastar/util/noncopyable_function.hh>
#include <seastar/util/closeable.hh>
#include <seastar/util/file.hh>
#include <seastar/core/byteorder.hh>

#include "utils/assert.hh"
#include "utils/UUID_gen.hh"
#include "test/lib/log.hh"
#include "test/lib/tmpdir.hh"
#include "db/commitlog/commitlog.hh"
#include "db/commitlog/commitlog_replayer.hh"
#include "db/commitlog/commitlog_extensions.hh"
#include "db/commitlog/rp_set.hh"
#include "db/extensions.hh"
#include "readers/combined.hh"
#include "utils/log.hh"
#include "test/lib/exception_utils.hh"
#include "test/lib/cql_test_env.hh"
#include "test/lib/data_model.hh"
#include "test/lib/sstable_utils.hh"
#include "test/lib/mutation_source_test.hh"
#include "test/lib/key_utils.hh"
#include "test/lib/test_utils.hh"
#include "utils/checked-file-impl.hh"
#include "utils/disk-error-handler.hh"
#include "idl/commitlog.dist.impl.hh"
#include "locator/abstract_replication_strategy.hh"

BOOST_AUTO_TEST_SUITE(commitlog_test)

using namespace db;

static future<> cl_test(commitlog::config cfg, noncopyable_function<future<> (commitlog&)> f) {
    // enable as needed.
    // moved from static init because static init fiasco.
#if 0
    logging::logger_registry().set_logger_level("commitlog", logging::log_level::trace);
#endif
    tmpdir tmp;
    cfg.commit_log_location = tmp.path().string();
    return commitlog::create_commitlog(cfg).then([f = std::move(f)](commitlog log) mutable {
        return do_with(std::move(log), [f = std::move(f)](commitlog& log) {
            return futurize_invoke(f, log).finally([&log] {
                return log.shutdown().then([&log] {
                    return log.clear();
                });
            });
        });
    }).finally([tmp = std::move(tmp)] {
    });
}

static future<> cl_test(noncopyable_function<future<> (commitlog&)> f) {
    commitlog::config cfg;
    cfg.metrics_category_name = "commitlog";
    return cl_test(cfg, std::move(f));
}

static table_id make_table_id() {
    return table_id(utils::UUID_gen::get_time_UUID());
}

// just write in-memory...
SEASTAR_TEST_CASE(test_create_commitlog){
    return cl_test([](commitlog& log) {
            sstring tmp = "hej bubba cow";
            return log.add_mutation(make_table_id(), tmp.size(), db::commitlog::force_sync::no, [tmp](db::commitlog::output& dst) {
                        dst.write(tmp.data(), tmp.size());
                    }).then([](db::replay_position rp) {
                        BOOST_CHECK_NE(rp, db::replay_position());
                    });
        });
}

// check we
SEASTAR_TEST_CASE(test_commitlog_written_to_disk_batch){
    commitlog::config cfg;
    cfg.mode = commitlog::sync_mode::BATCH;
    return cl_test(cfg, [](commitlog& log) {
            sstring tmp = "hej bubba cow";
            return log.add_mutation(make_table_id(), tmp.size(), db::commitlog::force_sync::no, [tmp](db::commitlog::output& dst) {
                        dst.write(tmp.data(), tmp.size());
                    }).then([&log](replay_position rp) {
                        BOOST_CHECK_NE(rp, db::replay_position());
                        auto n = log.get_flush_count();
                        BOOST_REQUIRE(n > 0);
                    });
        });
}

// check that an entry marked as sync is immediately flushed to a storage
SEASTAR_TEST_CASE(test_commitlog_written_to_disk_sync){
    commitlog::config cfg;
    return cl_test(cfg, [](commitlog& log) {
            sstring tmp = "hej bubba cow";
            return log.add_mutation(make_table_id(), tmp.size(), db::commitlog::force_sync::yes, [tmp](db::commitlog::output& dst) {
                        dst.write(tmp.data(), tmp.size());
                    }).then([&log](replay_position rp) {
                        BOOST_CHECK_NE(rp, db::replay_position());
                        auto n = log.get_flush_count();
                        BOOST_REQUIRE(n > 0);
                    });
        });
}

// check that an entry marked as sync is immediately flushed to a storage
SEASTAR_TEST_CASE(test_commitlog_written_to_disk_no_sync){
    commitlog::config cfg;
    cfg.commitlog_sync_period_in_ms = 10000000000;
    return cl_test(cfg, [](commitlog& log) {
            sstring tmp = "hej bubba cow";
            return log.add_mutation(make_table_id(), tmp.size(), db::commitlog::force_sync::no, [tmp](db::commitlog::output& dst) {
                        dst.write(tmp.data(), tmp.size());
                    }).then([&log](replay_position rp) {
                        BOOST_CHECK_NE(rp, db::replay_position());
                        auto n = log.get_flush_count();
                        BOOST_REQUIRE(n == 0);
                    });
        });
}

// check that a sync entry whose wait for the flush times out doesn't close the
// segment, since the write itself goes on in the background
SEASTAR_TEST_CASE(test_commitlog_sync_timeout_keeps_segment){
    commitlog::config cfg;
    return cl_test(cfg, [](commitlog& log) -> future<> {
        auto uuid = make_table_id();
        sstring tmp = "hej bubba cow";
        auto add = [&] (db::timeout_clock::time_point timeout) {
            return log.add_mutation(uuid, tmp.size(), timeout, db::commitlog::force_sync::yes, [&tmp](db::commitlog::output& dst) {
                dst.write(tmp.data(), tmp.size());
            });
        };

        auto h1 = co_await add(db::timeout_clock::time_point::max());
        // The deadline has passed already, so the entry is added but waiting
        // for its flush times out.
        auto f = co_await coroutine::as_future(add(db::timeout_clock::now() - std::chrono::seconds(1)));
        BOOST_REQUIRE_THROW(f.get(), timed_out_error);
        auto h2 = co_await add(db::timeout_clock::time_point::max());
        BOOST_REQUIRE_EQUAL(h1.rp().id, h2.rp().id);
    });
}

SEASTAR_TEST_CASE(test_commitlog_written_to_disk_periodic){
    return cl_test([](commitlog& log) {
            auto state = make_lw_shared<bool>(false);
            auto uuid = make_table_id();
            return do_until([state]() {return *state;},
                    [&log, state, uuid]() {
                        sstring tmp = "hej bubba cow";
                        return log.add_mutation(uuid, tmp.size(), db::commitlog::force_sync::no, [tmp](db::commitlog::output& dst) {
                                    dst.write(tmp.data(), tmp.size());
                                }).then([&log, state](replay_position rp) {
                                    BOOST_CHECK_NE(rp, db::replay_position());
                                    auto n = log.get_flush_count();
                                    *state = n > 0;
                                });

                    });
        });
}

SEASTAR_TEST_CASE(test_commitlog_new_segment){
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    return cl_test(cfg, [](commitlog& log) {
        return do_with(rp_set(), [&log](auto& set) {
            auto uuid = make_table_id();
            return do_until([&set]() { return set.size() > 1; }, [&log, &set, uuid]() {
                sstring tmp = "hej bubba cow";
                return log.add_mutation(uuid, tmp.size(), db::commitlog::force_sync::no, [tmp](db::commitlog::output& dst) {
                    dst.write(tmp.data(), tmp.size());
                }).then([&set](rp_handle h) {
                    BOOST_CHECK_NE(h.rp(), db::replay_position());
                    set.put(std::move(h));
                });
            });
        }).then([&log] {
            auto n = log.get_active_segment_names().size();
            BOOST_REQUIRE(n > 1);
        });
    });
}

typedef std::vector<sstring> segment_names;

static segment_names segment_diff(commitlog& log, segment_names prev = {}) {
    segment_names now = log.get_active_segment_names();
    segment_names diff;
    // safety fix. We should always get segment names in alphabetical order, but
    // we're not explicitly guaranteed it. Lets sort the sets just to be sure.
    std::sort(now.begin(), now.end());
    std::sort(prev.begin(), prev.end());
    std::set_difference(prev.begin(), prev.end(), now.begin(), now.end(), std::back_inserter(diff));
    return diff;
}

SEASTAR_TEST_CASE(test_commitlog_discard_completed_segments){
    //logging::logger_registry().set_logger_level("commitlog", logging::log_level::trace);
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    return cl_test(cfg, [](commitlog& log) {
            struct state_type {
                std::vector<table_id> uuids;
                std::unordered_map<table_id, db::rp_set> rps;

                mutable size_t index = 0;

                state_type() {
                    for (int i = 0; i < 10; ++i) {
                        uuids.push_back(make_table_id());
                    }
                }
                const table_id& next_uuid() const {
                    return uuids[index++ % uuids.size()];
                }
                bool done() const {
                    return std::any_of(rps.begin(), rps.end(), [](auto& rps) {
                        return rps.second.size() > 1;
                    });
                }
            };

            auto state = make_lw_shared<state_type>();
            return do_until([state]() { return state->done(); },
                    [&log, state]() {
                        sstring tmp = "hej bubba cow";
                        auto uuid = state->next_uuid();
                        return log.add_mutation(uuid, tmp.size(), db::commitlog::force_sync::no, [tmp](db::commitlog::output& dst) {
                                    dst.write(tmp.data(), tmp.size());
                                }).then([state, uuid](db::rp_handle h) {
                                    state->rps[uuid].put(std::move(h));
                                });
                    }).then([&log, state]() {
                        auto names = log.get_active_segment_names();
                        BOOST_REQUIRE(names.size() > 1);
                        // sync all so we have no outstanding async sync ops that
                        // might prevent discard_completed_segments to actually dispose
                        // of clean segments (shared_ptr in task)
                        return log.sync_all_segments().then([&log, state, names] {
                            for (auto & p : state->rps) {
                                log.discard_completed_segments(p.first, p.second);
                            }
                            auto diff = segment_diff(log, names);
                            auto nn = diff.size();
                            auto dn = log.get_num_segments_destroyed();

                            BOOST_REQUIRE(nn > 0);
                            BOOST_REQUIRE(nn <= names.size());
                            BOOST_REQUIRE(dn <= nn);
                        });
                    }).then([&log] {
                        return log.shutdown().then([&log] {
                            return log.list_existing_segments().then([] (auto descs) {
                                BOOST_CHECK_EQUAL(descs, decltype(descs){});
                            });
                        });
                    });
        });
}

namespace {

struct record_deletes_extension : public db::commitlog_file_extension {
    std::vector<std::string> deleted;
    // Number of before_delete() calls to fail with an I/O error.
    int fail = 0;
    // When set, before_delete() fails with an I/O error for the files it
    // returns true for.
    std::function<bool(const sstring&)> fail_file;
    // When set, the next before_delete() waits for it first.
    std::optional<shared_future<>> hold;

    seastar::future<seastar::file> wrap_file(const seastar::sstring& filename, seastar::file f, seastar::open_flags flags) override {
        co_return f;
    }
    seastar::future<> before_delete(const seastar::sstring& filename) override {
        if (auto h = std::exchange(hold, std::nullopt)) {
            co_await h->get_future();
        }
        if (fail > 0 || (fail_file && fail_file(filename))) {
            fail = std::max(fail - 1, 0);
            throw std::system_error(EIO, std::system_category(), "injected before_delete failure");
        }
        deleted.emplace_back(filename);
        co_return;
    }
    seastar::future<> before_rename(const seastar::sstring&, const seastar::sstring&) override {
        co_return;
    }
    seastar::future<> after_rename(const seastar::sstring&, const seastar::sstring&) override {
        co_return;
    }
};

// Waits until `n` files went through before_delete(), and for the round that
// disposed of the last one. A file whose segment is destroyed after the round
// started by its release goes in a later one, such as the timer's.
future<> wait_for_deleted(commitlog& log, record_deletes_extension& ex, size_t n) {
    for (int i = 0; i < 1000 && ex.deleted.size() < n; ++i) {
        co_await seastar::sleep(std::chrono::milliseconds(10));
    }
    co_await log.wait_for_pending_deletes();
    BOOST_REQUIRE_EQUAL(ex.deleted.size(), n);
}

future<> released_segment_bounds_min_position(commitlog& log, record_deletes_extension& ex) {
    sstring data(100 * 1024, 'x');
    auto uuid = make_table_id();
    rp_set rps;
    replay_position released;
    {
        // A handle holds its segment, so it goes out of scope here.
        auto h = co_await log.add_mutation(uuid, data.size(), db::commitlog::force_sync::no, [&] (db::commitlog::output& dst) {
            dst.write(data.data(), data.size());
        });
        released = replay_position(h.rp().id, 0);
        rps.put(std::move(h));
    }
    BOOST_REQUIRE(log.min_position() <= released);

    promise<> hold;
    ex.hold = hold.get_future();
    co_await log.force_new_active_segment();
    co_await log.sync_all_segments();
    log.discard_completed_segments(uuid, rps);

    // The segment is released, but its file is still on disk.
    BOOST_REQUIRE(log.get_active_segment_names().empty());
    BOOST_REQUIRE(log.min_position() <= released);

    hold.set_value();
    co_await wait_for_deleted(log, ex, 1);
    BOOST_REQUIRE(log.min_position() > released);
}

future<std::vector<sstring>> create_fake_segments(sstring dir, std::vector<segment_id_type> ids) {
    std::vector<sstring> files;
    for (auto id : ids) {
        files.push_back(dir + "/" + commitlog::descriptor(id, commitlog::descriptor::FILENAME_PREFIX).filename());
        auto f = co_await open_file_dma(files.back(), open_flags::wo | open_flags::create);
        co_await f.truncate(4096);
        co_await f.close();
    }
    co_return files;
}

// Writes until the log has `n` segments, makes them all deletable, and
// returns their names.
future<std::vector<sstring>> release_segments(commitlog& log, size_t n) {
    sstring data(100 * 1024, 'x');
    auto uuid = make_table_id();
    rp_set rps;
    while (log.get_active_segment_names().size() < n) {
        rps.put(co_await log.add_mutation(uuid, data.size(), db::commitlog::force_sync::no, [&] (db::commitlog::output& dst) {
            dst.write(data.data(), data.size());
        }));
    }
    co_await log.force_new_active_segment();
    co_await log.sync_all_segments();
    auto names = log.get_active_segment_names();
    log.discard_completed_segments(uuid, rps);
    co_return std::vector<sstring>(names.begin(), names.end());
}

std::vector<segment_id_type> segment_ids(const std::vector<std::string>& names) {
    return names | std::views::transform([] (const std::string& name) {
        return commitlog::descriptor(name).id;
    }) | std::ranges::to<std::vector>();
}

future<> deletes_segments_in_order(commitlog& log, record_deletes_extension& ex) {
    sstring data(100 * 1024, 'x');
    auto write = [&] (table_id id) {
        return log.add_mutation(id, data.size(), db::commitlog::force_sync::no, [&] (db::commitlog::output& dst) {
            dst.write(data.data(), data.size());
        });
    };

    auto old_uuid = make_table_id();
    auto uuid = make_table_id();
    rp_set old_rps, rps;
    old_rps.put(co_await write(old_uuid));
    while (log.get_active_segment_names().size() < 4) {
        rps.put(co_await write(uuid));
    }
    co_await log.force_new_active_segment();
    co_await log.sync_all_segments();
    auto names = log.get_active_segment_names();

    // The oldest segment is still dirty, so nothing may be deleted.
    log.discard_completed_segments(uuid, rps);
    co_await log.wait_for_pending_deletes();
    BOOST_REQUIRE(ex.deleted.empty());

    log.discard_completed_segments(old_uuid, old_rps);
    co_await log.wait_for_pending_deletes();
    BOOST_REQUIRE(log.get_active_segment_names().empty());
    BOOST_REQUIRE_EQUAL(ex.deleted.size(), names.size());
    BOOST_REQUIRE(std::ranges::is_sorted(segment_ids(ex.deleted)));
}

future<> released_segment_counts_until_deleted(commitlog& log, record_deletes_extension& ex) {
    constexpr auto never = gc_clock::time_point::max();
    sstring data(100 * 1024, 'x');
    auto uuid = make_table_id();
    rp_set rps;
    rps.put(co_await log.add_mutation(uuid, data.size(), db::commitlog::force_sync::no, [&] (db::commitlog::output& dst) {
        dst.write(data.data(), data.size());
    }));
    const auto written_at = log.min_gc_time(uuid);
    BOOST_REQUIRE(written_at != never);

    promise<> hold;
    ex.hold = hold.get_future();
    co_await log.force_new_active_segment();
    co_await log.sync_all_segments();
    log.discard_completed_segments(uuid, rps);

    // The segment is released, but its file is still on disk.
    BOOST_REQUIRE(log.get_active_segment_names().empty());
    BOOST_REQUIRE(log.min_gc_time(uuid) == written_at);
    // A replay position past the segment's end exempts it.
    BOOST_REQUIRE(log.min_gc_time(uuid, db::replay_position::max) == never);

    hold.set_value();
    co_await wait_for_deleted(log, ex, 1);
    BOOST_REQUIRE(log.min_gc_time(uuid) == never);
}

future<> retries_failed_delete_in_order(commitlog& log, record_deletes_extension& ex) {
    int errors = 0;
    bs2::scoped_connection c = commit_error.connect([&errors] { ++errors; });

    // The first delete waits until newer segments are released as well,
    // then fails.
    promise<> unblock;
    ex.hold = unblock.get_future();
    ex.fail = 1;
    auto names = co_await release_segments(log, 3);
    auto newer = co_await release_segments(log, 3);
    names.insert(names.end(), newer.begin(), newer.end());
    unblock.set_value();

    // The timer retries the failed oldest segment. Once every file is
    // counted, wait_for_pending_deletes() waits for the round that deleted
    // the last one.
    for (int i = 0; i < 1000 && ex.deleted.size() < names.size(); ++i) {
        co_await seastar::sleep(std::chrono::milliseconds(10));
    }
    BOOST_REQUIRE_EQUAL(ex.deleted.size(), names.size());
    co_await log.wait_for_pending_deletes();
    BOOST_REQUIRE_EQUAL(ex.fail, 0);
    BOOST_REQUIRE_EQUAL(errors, 1);
    BOOST_REQUIRE_EQUAL(ex.deleted.size(), names.size());
    BOOST_REQUIRE(std::ranges::is_sorted(segment_ids(ex.deleted)));
}

future<> delete_segments_leaves_failed_file_queued(commitlog& log, record_deletes_extension& ex) {
    int errors = 0;
    bs2::scoped_connection c = commit_error.connect([&errors] { ++errors; });

    auto files = co_await create_fake_segments(log.active_config().commit_log_location, {1001, 1003, 1005});

    // The call reports the failure, but does not fail: the file stays queued.
    // The timer's rounds fail as well until the checks are done.
    ex.fail = std::numeric_limits<int>::max();
    co_await log.delete_segments(files);
    BOOST_REQUIRE_GT(errors, 0);
    BOOST_REQUIRE(ex.deleted.empty());

    // The timer's round retries it, then deletes the newer files.
    ex.fail = 0;
    co_await wait_for_deleted(log, ex, files.size());
    BOOST_REQUIRE(std::ranges::is_sorted(segment_ids(ex.deleted)));
}

future<> wait_for_pending_deletes_fails_on_failed_delete(commitlog& log, record_deletes_extension& ex) {
    int errors = 0;
    bs2::scoped_connection c = commit_error.connect([&errors] { ++errors; });

    ex.fail = std::numeric_limits<int>::max();
    auto names = co_await release_segments(log, 3);
    auto f = co_await coroutine::as_future(log.wait_for_pending_deletes());
    BOOST_REQUIRE(f.failed());
    f.ignore_ready_future();
    BOOST_REQUIRE(ex.deleted.empty());

    // The rounds started by the release are done, so the failure of the
    // call's own round is reported as a commitlog I/O error as well.
    auto errors_before = errors;
    f = co_await coroutine::as_future(log.wait_for_pending_deletes());
    BOOST_REQUIRE(f.failed());
    f.ignore_ready_future();
    BOOST_REQUIRE_GT(errors, errors_before);

    ex.fail = 0;
    co_await log.wait_for_pending_deletes();
    BOOST_REQUIRE_EQUAL(ex.deleted.size(), names.size());
    BOOST_REQUIRE(std::ranges::is_sorted(segment_ids(ex.deleted)));

    // After shutdown it runs a round too, which fails on the same file.
    ex.fail = std::numeric_limits<int>::max();
    co_await release_segments(log, 3);
    co_await log.shutdown();
    f = co_await coroutine::as_future(log.wait_for_pending_deletes());
    BOOST_REQUIRE(f.failed());
    f.ignore_ready_future();
    BOOST_REQUIRE_EQUAL(ex.deleted.size(), names.size());
    ex.fail = 0;
}

future<> delete_replayed_segments_in_order(commitlog& log, record_deletes_extension& ex) {
    // Ids below those of the live segments.
    auto files = co_await create_fake_segments(log.active_config().commit_log_location, {1005, 1003, 1009, 1001, 1007});

    co_await log.delete_segments(files);

    BOOST_REQUIRE_EQUAL(ex.deleted.size(), files.size());
    BOOST_REQUIRE(std::ranges::is_sorted(segment_ids(ex.deleted)));
}

}

// A clean segment must not be deleted while an older segment is still dirty,
// and segments must be deleted in id order.
SEASTAR_TEST_CASE(test_commitlog_deletes_segments_in_order) {
    auto ep = std::make_unique<record_deletes_extension>();
    auto& ex = *ep;
    db::extensions myexts;
    myexts.add_commitlog_file_extension("record_deletes", std::move(ep));

    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    cfg.extensions = &myexts;

    co_await cl_test(cfg, [&ex] (commitlog& log) {
        return deletes_segments_in_order(log, ex);
    });
}

// A released segment bounds the replay positions from below until its file is
// gone, since a crash replays the file until then.
SEASTAR_TEST_CASE(test_commitlog_released_segment_bounds_min_position) {
    auto ep = std::make_unique<record_deletes_extension>();
    auto& ex = *ep;
    db::extensions myexts;
    myexts.add_commitlog_file_extension("record_deletes", std::move(ep));

    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    cfg.commitlog_sync_period_in_ms = 10;
    cfg.extensions = &myexts;

    co_await cl_test(cfg, [&ex] (commitlog& log) {
        return released_segment_bounds_min_position(log, ex);
    });
}

// A released segment limits tombstone gc until its file is gone, since a
// crash replays the file until then.
SEASTAR_TEST_CASE(test_commitlog_released_segment_counts_until_deleted) {
    auto ep = std::make_unique<record_deletes_extension>();
    auto& ex = *ep;
    db::extensions myexts;
    myexts.add_commitlog_file_extension("record_deletes", std::move(ep));

    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    cfg.commitlog_sync_period_in_ms = 10;
    cfg.extensions = &myexts;

    co_await cl_test(cfg, [&ex] (commitlog& log) {
        return released_segment_counts_until_deleted(log, ex);
    });
}

// A segment that fails to be deleted is reported as a commitlog I/O error and
// retried, and no newer segment is deleted before it.
SEASTAR_TEST_CASE(test_commitlog_retries_failed_delete_in_order) {
    auto ep = std::make_unique<record_deletes_extension>();
    auto& ex = *ep;
    db::extensions myexts;
    myexts.add_commitlog_file_extension("record_deletes", std::move(ep));

    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    cfg.commitlog_sync_period_in_ms = 10;
    cfg.extensions = &myexts;

    co_await cl_test(cfg, [&ex] (commitlog& log) {
        return retries_failed_delete_in_order(log, ex);
    });
}

// A failed delete of a replayed segment is reported, and the file is deleted
// by a later round, before the newer ones.
SEASTAR_TEST_CASE(test_commitlog_delete_segments_leaves_failed_file_queued) {
    auto ep = std::make_unique<record_deletes_extension>();
    auto& ex = *ep;
    db::extensions myexts;
    myexts.add_commitlog_file_extension("record_deletes", std::move(ep));

    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    cfg.commitlog_sync_period_in_ms = 10;
    cfg.extensions = &myexts;

    co_await cl_test(cfg, [&ex] (commitlog& log) {
        return delete_segments_leaves_failed_file_queued(log, ex);
    });
}

// Live segments are not deleted before the segments of this shard found on
// disk at start, and those are deleted in id order first.
SEASTAR_TEST_CASE(test_commitlog_live_segments_wait_for_replay_cleanup) {
    auto ep = std::make_unique<record_deletes_extension>();
    auto& ex = *ep;
    db::extensions myexts;
    myexts.add_commitlog_file_extension("record_deletes", std::move(ep));

    tmpdir tmp;
    commitlog::config cfg;
    cfg.commit_log_location = tmp.path().string();
    cfg.commitlog_segment_size_in_mb = 1;
    cfg.extensions = &myexts;
    cfg.wait_for_replay_cleanup = true;

    // Segments from a previous run of this shard.
    auto old_ids = std::vector<segment_id_type>{1003, 1001};
    for (auto& id : old_ids) {
        id = replay_position(this_shard_id(), id).id;
    }
    auto old_files = co_await create_fake_segments(cfg.commit_log_location, old_ids);

    auto log = co_await commitlog::create_commitlog(cfg);
    std::exception_ptr ep2;
    try {
        auto names = co_await release_segments(log, 3);
        co_await log.wait_for_pending_deletes();
        BOOST_REQUIRE(ex.deleted.empty());
        // A crash replays the segments from before start until they are
        // deleted.
        auto oldest = replay_position(std::ranges::min(old_ids), 0);
        BOOST_REQUIRE(log.min_position() == oldest);

        co_await log.delete_segments(old_files);
        co_await log.wait_for_pending_deletes();
        BOOST_REQUIRE_EQUAL(ex.deleted.size(), old_files.size() + names.size());
        BOOST_REQUIRE(std::ranges::is_sorted(segment_ids(ex.deleted)));
        BOOST_REQUIRE(log.min_position() > replay_position(std::ranges::max(old_ids), 0));
    } catch (...) {
        ep2 = std::current_exception();
    }
    co_await log.shutdown();
    co_await log.clear();
    if (ep2) {
        std::rethrow_exception(ep2);
    }
}

// With the segments from before start in slots, delete_segments() fails if a
// file passed, or a live segment that waited for them, is not disposed of.
future<> delete_segments_in_slots_fails_on_failed_file(bool fail_passed) {
    auto ep = std::make_unique<record_deletes_extension>();
    auto& ex = *ep;
    db::extensions myexts;
    myexts.add_commitlog_file_extension("record_deletes", std::move(ep));

    tmpdir tmp;
    commitlog::config cfg;
    cfg.commit_log_location = tmp.path().string();
    cfg.commitlog_segment_size_in_mb = 1;
    cfg.commitlog_sync_period_in_ms = 10;
    cfg.extensions = &myexts;
    cfg.wait_for_replay_cleanup = true;

    // Segments from a previous run of this shard.
    auto old_ids = std::vector<segment_id_type>{1001, 1003};
    for (auto& id : old_ids) {
        id = replay_position(this_shard_id(), id).id;
    }
    auto old_files = co_await create_fake_segments(cfg.commit_log_location, old_ids);

    auto log = co_await commitlog::create_commitlog(cfg);
    std::exception_ptr ep2;
    try {
        ex.fail_file = [&] (const sstring& name) {
            auto passed = std::ranges::find(old_files, name) != old_files.end();
            return passed == fail_passed;
        };
        auto names = co_await release_segments(log, 3);
        auto f = co_await coroutine::as_future(log.delete_segments(old_files));
        BOOST_REQUIRE(f.failed());
        f.ignore_ready_future();
        BOOST_REQUIRE_EQUAL(ex.deleted.size(), fail_passed ? 0 : old_files.size());

        ex.fail_file = {};
        co_await wait_for_deleted(log, ex, old_files.size() + names.size());
        BOOST_REQUIRE(std::ranges::is_sorted(segment_ids(ex.deleted)));
    } catch (...) {
        ep2 = std::current_exception();
    }
    co_await log.shutdown();
    co_await log.clear();
    if (ep2) {
        std::rethrow_exception(ep2);
    }
}

SEASTAR_TEST_CASE(test_commitlog_delete_segments_in_slots_fails_on_failed_file_passed) {
    return delete_segments_in_slots_fails_on_failed_file(true);
}

SEASTAR_TEST_CASE(test_commitlog_delete_segments_in_slots_fails_on_failed_live_segment) {
    return delete_segments_in_slots_fails_on_failed_file(false);
}

// Writes past the disk limit must not wait for space while the segments from
// before start are not deleted yet: nothing can be recycled until then.
SEASTAR_TEST_CASE(test_commitlog_does_not_wait_for_space_before_replay_cleanup) {
    auto ep = std::make_unique<record_deletes_extension>();
    auto& ex = *ep;
    db::extensions myexts;
    myexts.add_commitlog_file_extension("record_deletes", std::move(ep));

    constexpr auto max_size_mb = 1;

    tmpdir tmp;
    commitlog::config cfg;
    cfg.commit_log_location = tmp.path().string();
    cfg.commitlog_segment_size_in_mb = max_size_mb;
    cfg.commitlog_total_space_in_mb = 2 * max_size_mb * this_smp_shard_count();
    cfg.commitlog_sync_period_in_ms = 10;
    cfg.allow_going_over_size_limit = false;
    cfg.use_o_dsync = true; // make sure we pre-allocate.
    cfg.extensions = &myexts;
    cfg.wait_for_replay_cleanup = true;

    // Segments from a previous run of this shard.
    auto old_ids = std::vector<segment_id_type>{1001, 1003};
    for (auto& id : old_ids) {
        id = replay_position(this_shard_id(), id).id;
    }
    auto old_files = co_await create_fake_segments(cfg.commit_log_location, old_ids);

    auto log = co_await commitlog::create_commitlog(cfg);
    // Outlives the shutdown below, which waits for the writes in flight.
    sstring data(100 * 1024, 'x');
    std::exception_ptr ep2;
    try {
        auto uuid = make_table_id();
        rp_set rps;
        auto r = log.add_flush_handler([&](cf_id_type id, replay_position pos) {
            log.discard_completed_segments(id, std::exchange(rps, {}));
        });

        // Several times the disk limit.
        for (int i = 0; i < 4 * 10 * max_size_mb; ++i) {
            rps.put(co_await log.add_mutation(uuid, data.size(), timeout_clock::now() + 30s, db::commitlog::force_sync::no, [&] (db::commitlog::output& dst) {
                dst.write(data.data(), data.size());
            }));
        }
        log.discard_completed_segments(uuid, std::exchange(rps, {}));
        co_await log.wait_for_pending_deletes();
        BOOST_REQUIRE(ex.deleted.empty());

        co_await log.delete_segments(old_files);
        co_await log.wait_for_pending_deletes();
        BOOST_REQUIRE_GT(ex.deleted.size(), old_files.size());
        BOOST_REQUIRE(std::ranges::is_sorted(segment_ids(ex.deleted)));
    } catch (...) {
        ep2 = std::current_exception();
    }
    co_await log.shutdown();
    co_await log.clear();
    if (ep2) {
        std::rethrow_exception(ep2);
    }
}

// Each shard's segments are deleted by one shard.
SEASTAR_TEST_CASE(test_commitlog_split_segments_for_delete) {
    std::vector<sstring> paths;
    std::unordered_map<sstring, unsigned> origin;
    for (unsigned shard : {3, 0, 2, 1, 0, 3, 2, 1}) {
        auto id = replay_position(shard, 1000 + paths.size()).id;
        paths.push_back("/dir/" + commitlog::descriptor(id, commitlog::descriptor::FILENAME_PREFIX).filename());
        origin[paths.back()] = shard;
    }
    paths.push_back("/dir/not-a-segment");

    for (unsigned shards : {1, 2, 4, 5}) {
        auto groups = commitlog::split_segments_for_delete(paths, shards);
        BOOST_REQUIRE_EQUAL(groups.size(), shards);
        size_t total = 0;
        for (unsigned g = 0; g < shards; ++g) {
            total += groups[g].size();
            for (auto& p : groups[g]) {
                auto it = origin.find(p);
                BOOST_REQUIRE_EQUAL(it == origin.end() ? 0 : it->second % shards, g);
            }
        }
        BOOST_REQUIRE_EQUAL(total, paths.size());
    }
    co_return;
}

// wait_for_pending_deletes() fails while a released segment cannot be deleted.
SEASTAR_TEST_CASE(test_commitlog_wait_for_pending_deletes_fails_on_failed_delete) {
    auto ep = std::make_unique<record_deletes_extension>();
    auto& ex = *ep;
    db::extensions myexts;
    myexts.add_commitlog_file_extension("record_deletes", std::move(ep));

    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    cfg.extensions = &myexts;

    co_await cl_test(cfg, [&ex] (commitlog& log) {
        return wait_for_pending_deletes_fails_on_failed_delete(log, ex);
    });
}

// Replayed segments passed to delete_segments() must be deleted in id order.
SEASTAR_TEST_CASE(test_commitlog_delete_replayed_segments_in_order) {
    auto ep = std::make_unique<record_deletes_extension>();
    auto& ex = *ep;
    db::extensions myexts;
    myexts.add_commitlog_file_extension("record_deletes", std::move(ep));

    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    cfg.extensions = &myexts;

    co_await cl_test(cfg, [&ex] (commitlog& log) {
        return delete_replayed_segments_in_order(log, ex);
    });
}

SEASTAR_TEST_CASE(test_equal_record_limit){
    return cl_test([](commitlog& log) {
            auto size = log.max_record_size();
            return log.add_mutation(make_table_id(), size, db::commitlog::force_sync::no, [size](db::commitlog::output& dst) {
                        dst.fill(char(1), size);
                    }).then([](db::replay_position rp) {
                        BOOST_CHECK_NE(rp, db::replay_position());
                    });
        });
}

SEASTAR_TEST_CASE(test_exceed_record_limit){
    return cl_test([](commitlog& log) {
            auto size = log.max_record_size() + 1;
            return log.add_mutation(make_table_id(), size, db::commitlog::force_sync::no, [size](db::commitlog::output& dst) {
                        dst.fill(char(1), size);
                    }).then_wrapped([](future<db::rp_handle> f) {
                        try {
                            f.get();
                        } catch (...) {
                            // ok.
                            return make_ready_future();
                        }
                        throw std::runtime_error("Did not get expected exception from writing too large record");
                    });
        });
}

SEASTAR_TEST_CASE(test_commitlog_closed) {
    commitlog::config cfg;
    return cl_test(cfg, [](commitlog& log) {
        return log.shutdown().then([&log] {
            sstring tmp = "test321";
            auto uuid = make_table_id();
            return log.add_mutation(uuid, tmp.size(), db::commitlog::force_sync::no, [tmp](db::commitlog::output& dst) {
                dst.write(tmp.data(), tmp.size());
            }).then_wrapped([] (future<db::rp_handle> f) {
                BOOST_REQUIRE_EXCEPTION(f.get(), gate_closed_exception, exception_predicate::message_contains("gate closed"));
            });
        });
    });
}

SEASTAR_TEST_CASE(test_commitlog_delete_when_over_disk_limit) {
    commitlog::config cfg;

    constexpr auto max_size_mb = 2;
    cfg.commitlog_segment_size_in_mb = max_size_mb;
    cfg.commitlog_total_space_in_mb = 1;
    cfg.commitlog_sync_period_in_ms = 1;
    cfg.allow_going_over_size_limit = true;
    return cl_test(cfg, [](commitlog& log) {
            auto sem = make_lw_shared<semaphore>(0);
            auto segments = make_lw_shared<std::set<sstring>>();
            auto rps = make_lw_shared<rp_set>();

            // add a flush handler that simply says we're done with the range.
            auto r = log.add_flush_handler([&log, sem, segments, rps](cf_id_type id, replay_position pos) {
                auto active_segments = log.get_active_segment_names();
                for (auto&& s : active_segments) {
                    segments->insert(s);
                }

                // Verify #5899 - file size should not exceed the config max.
                return parallel_for_each(active_segments, [](sstring filename) {
                    return file_size(filename).then([](uint64_t size) {
                        BOOST_REQUIRE_LE(size, max_size_mb * 1024 * 1024);
                    });
                }).then([&log, sem, id, rps] {
                    log.discard_completed_segments(id, std::exchange(*rps, {}));
                    sem->signal();
                });
            });

            auto set = make_lw_shared<std::set<segment_id_type>>();
            auto uuid = make_table_id();
            return do_until([set, sem]() {return set->size() > 2 && sem->try_wait();},
                    [&log, set, uuid, rps]() {
                        sstring tmp = "hej bubba cow";
                        return log.add_mutation(uuid, tmp.size(), db::commitlog::force_sync::no, [tmp](db::commitlog::output& dst) {
                                    dst.write(tmp.data(), tmp.size());
                                }).then([set, rps](rp_handle h) {
                                    BOOST_CHECK_NE(h.rp(), db::replay_position());
                                    set->insert(h.rp().id);
                                    rps->put(std::move(h));
                                });
                    }).then([&log, segments]() {
                        segment_names names(segments->begin(), segments->end());
                        auto diff = segment_diff(log, names);
                        auto nn = diff.size();
                        auto dn = log.get_num_segments_destroyed();

                        BOOST_REQUIRE(nn > 0);
                        BOOST_REQUIRE(nn <= segments->size());
                        BOOST_REQUIRE(dn <= nn);
                    }).finally([r = std::move(r)] {
                    });
        });
}

SEASTAR_TEST_CASE(test_commitlog_reader){
    static auto count_mutations_in_segment = [] (sstring path) -> future<size_t> {
        size_t count = 0;
        try {
            co_await db::commitlog::read_log_file(path, db::commitlog::descriptor::FILENAME_PREFIX, [&count](db::commitlog::buffer_and_replay_position buf_rp) -> future<> {
                auto&& [buf, rp] = buf_rp;
                auto linearization_buffer = bytes_ostream();
                auto in = buf.get_istream();
                auto str = to_string_view(in.read_bytes_view(buf.size_bytes(), linearization_buffer).value());
                BOOST_CHECK_EQUAL(str, "hej bubba cow");
                count++;
                co_return;
            });
        } catch (commitlog::segment_truncation&) {
            // ok. this does not ensure to have fully synced segments
            // before reading them in all code paths. We can end up
            // hitting (premature) eof or even half-written page.
        }
        co_return count;
    };

    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    return cl_test(cfg, [](commitlog& log) -> future<> {
        rp_set set;
        size_t count = 0;
        auto uuid = make_table_id();
        sstring tmp = "hej bubba cow";

        while (set.size() < 2) {
            auto h = co_await log.add_mutation(uuid, tmp.size(), db::commitlog::force_sync::no, [&tmp](db::commitlog::output& dst) {
                dst.write(tmp.data(), tmp.size());
            });
            BOOST_CHECK_NE(db::replay_position(), h.rp());
            set.put(std::move(h));
            if (set.size() == 1) {
                ++count;
            }
        }

        auto segments = log.get_active_segment_names();
        BOOST_REQUIRE(segments.size() > 1);

        auto ids = set.usage() | std::views::keys | std::ranges::to<std::vector>();
        std::sort(ids.begin(), ids.end());
        auto id = ids.front();
        auto i = std::find_if(segments.begin(), segments.end(), [id](sstring filename) {
            commitlog::descriptor desc(filename, db::commitlog::descriptor::FILENAME_PREFIX);
            return desc.id == id;
        });
        if (i == segments.end()) {
            throw std::runtime_error("Did not find expected log file");
        }
        sstring segment_path = *i;

        // Check reading from an unsynced segment
        auto replay_count = co_await count_mutations_in_segment(segment_path);
        BOOST_CHECK_GE(count, replay_count);

        co_await log.sync_all_segments();
        // Check reading from a synced segment
        auto replay_count2 = co_await count_mutations_in_segment(segment_path);
        BOOST_CHECK_EQUAL(count, replay_count2);
    });
}

static future<> corrupt_segment(sstring seg, uint64_t off, uint32_t value) {
    return open_file_dma(seg, open_flags::rw).then([off, value](file f) {
        size_t size = align_up<size_t>(off, 4096);
        return do_with(std::move(f), [size, off, value](file& f) {
            return f.dma_read_exactly<char>(0, size).then([&f, off, value](auto buf) {
                std::copy_n(reinterpret_cast<const char*>(&value), sizeof(value), buf.get_write() + off);
                auto dst = buf.get();
                auto size = buf.size();
                return f.dma_write(0, dst, size).then([buf = std::move(buf)](size_t) {});
            }).finally([&f] {
                return f.close();
            });
        });
    });
}

SEASTAR_TEST_CASE(test_commitlog_entry_corruption){
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    return cl_test(cfg, [](commitlog& log) {
        auto rps = make_lw_shared<std::vector<db::replay_position>>();
        return do_until([rps]() {return rps->size() > 1;},
                    [&log, rps]() {
                        auto uuid = make_table_id();
                        sstring tmp = "hej bubba cow";
                        return log.add_mutation(uuid, tmp.size(), db::commitlog::force_sync::no, [tmp](db::commitlog::output& dst) {
                                    dst.write(tmp.data(), tmp.size());
                                }).then([rps](rp_handle h) {
                                    BOOST_CHECK_NE(h.rp(), db::replay_position());
                                    rps->push_back(h.release());
                                });
                    }).then([&log]() {
                        return log.sync_all_segments();
                    }).then([&log, rps] {
                        auto segments = log.get_active_segment_names();
                        BOOST_REQUIRE(!segments.empty());
                        auto seg = segments[0];
                        return corrupt_segment(seg, rps->at(1).pos + 4, 0x451234ab).then([seg, rps] {
                            return db::commitlog::read_log_file(seg, db::commitlog::descriptor::FILENAME_PREFIX, [rps](db::commitlog::buffer_and_replay_position buf_rp) {
                                auto&& [buf, rp] = buf_rp;
                                BOOST_CHECK_EQUAL(rp, rps->at(0));
                                return make_ready_future<>();
                            }).then_wrapped([](auto&& f) {
                                try {
                                    f.get();
                                    BOOST_FAIL("Expected exception");
                                } catch (commitlog::segment_data_corruption_error& e) {
                                    // ok.
                                    BOOST_REQUIRE(e.bytes() > 0);
                                }
                            });
                        });
                    });
        });
}

SEASTAR_TEST_CASE(test_commitlog_chunk_corruption){
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    return cl_test(cfg, [](commitlog& log) {
        auto rps = make_lw_shared<std::vector<db::replay_position>>();
        return do_until([rps]() {return rps->size() > 1;},
                    [&log, rps]() {
                        auto uuid = make_table_id();
                        sstring tmp = "hej bubba cow";
                        return log.add_mutation(uuid, tmp.size(), db::commitlog::force_sync::no, [tmp](db::commitlog::output& dst) {
                                    dst.write(tmp.data(), tmp.size());
                                }).then([rps](rp_handle h) {
                                    BOOST_CHECK_NE(h.rp(), db::replay_position());
                                    rps->push_back(h.release());
                                });
                    }).then([&log]() {
                        return log.sync_all_segments();
                    }).then([&log, rps] {
                        auto segments = log.get_active_segment_names();
                        BOOST_REQUIRE(!segments.empty());
                        auto seg = segments[0];
                        auto cpos = rps->at(0).pos - 4;
                        return corrupt_segment(seg, cpos, 0x451234ab).then([seg, rps] {
                            return db::commitlog::read_log_file(seg, db::commitlog::descriptor::FILENAME_PREFIX, [rps](db::commitlog::buffer_and_replay_position buf_rp) {
                                BOOST_FAIL("Should not reach");
                                return make_ready_future<>();
                            }).then_wrapped([](auto&& f) {
                                try {
                                    f.get();
                                    BOOST_FAIL("Expected exception");
                                } catch (commitlog::segment_data_corruption_error& e) {
                                    // ok.
                                    BOOST_REQUIRE(e.bytes() > 0);
                                }
                            });
                        });
                    });
        });
}


SEASTAR_TEST_CASE(test_commitlog_chunk_corruption2){
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    return cl_test(cfg, [](commitlog& log) {
        auto rps = make_lw_shared<std::vector<db::replay_position>>();
        // write enough entries to fill more than one chunk
        return do_until([rps]() {return rps->size() > (128*1024/8);},
                    [&log, rps]() {
                        auto uuid = make_table_id();
                        sstring tmp = "hej bubba cow";
                        return log.add_mutation(uuid, tmp.size(), db::commitlog::force_sync::no, [tmp](db::commitlog::output& dst) {
                                    dst.write(tmp.data(), tmp.size());
                                }).then([rps](rp_handle h) {
                                    BOOST_CHECK_NE(h.rp(), db::replay_position());
                                    rps->push_back(h.release());
                                });
                    }).then([&log]() {
                        return log.sync_all_segments();
                    }).then([&log, rps] {
                        auto segments = log.get_active_segment_names();
                        BOOST_REQUIRE(!segments.empty());
                        auto seg = segments[0];
                        auto desc = commitlog::descriptor(seg);
                        auto e = std::find_if(rps->begin(), rps->end(), [desc](auto& rp) {
                            return rp.id != desc.id;
                        });
                        auto idx = std::distance(rps->begin(), e);
                        auto cpos = rps->at(idx/2).pos;

                        return corrupt_segment(seg, cpos, 0x451234ab).then([seg, rps, cpos] {
                            return db::commitlog::read_log_file(seg, db::commitlog::descriptor::FILENAME_PREFIX, [rps, cpos](db::commitlog::buffer_and_replay_position buf_rp) {
                                BOOST_CHECK_NE(buf_rp.position.pos, cpos);
                                return make_ready_future<>();
                            }).then_wrapped([](auto&& f) {
                                try {
                                    f.get();
                                    BOOST_FAIL("Expected exception");
                                } catch (commitlog::segment_data_corruption_error& e) {
                                    // ok.
                                    BOOST_REQUIRE(e.bytes() > 0);
                                }
                            });
                        });
                    });
        });
}


SEASTAR_TEST_CASE(test_commitlog_chunk_corruption3){
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    cfg.commitlog_total_space_in_mb = 2 * this_smp_shard_count();
    cfg.allow_going_over_size_limit = false;

    return cl_test(cfg, [](commitlog& log) -> future<> {
        auto uuid = make_table_id();
        sstring tmp = "hej bubba cow";

        std::optional<db::segment_id_type> last;
        db::replay_position last_rp;

        int n = 0;

        for (;;) {
            auto h = co_await log.add_mutation(uuid, tmp.size(), db::commitlog::force_sync::no, [&](db::commitlog::output& dst) {
                dst.write(tmp.data(), tmp.size());
            });
            BOOST_CHECK_NE(h.rp(), db::replay_position());

            // release data immediately
            auto rp = h.rp();
            auto id = rp.id;

            if (last && last != id) {
                // this should mean we are in a recycled segment.
                if (++n > 3) {
                    last_rp = h.release(); // prevent removal for now.
                    break;
                }
            }
            last = id;
        }

        co_await log.sync_all_segments();

        auto segments = log.get_active_segment_names();
        BOOST_REQUIRE(!segments.empty());

        for (auto& seg : segments) {
            auto desc = commitlog::descriptor(seg);
            if (desc.id == last_rp.id) {
                try {
                    co_await db::commitlog::read_log_file(seg, db::commitlog::descriptor::FILENAME_PREFIX, [&](db::commitlog::buffer_and_replay_position buf_rp) {
                        BOOST_CHECK_LE(buf_rp.position, last_rp);
                        return make_ready_future<>();
                    });
                    BOOST_FAIL("Expected exception");
                } catch (commitlog::segment_truncation& e) {
                    // ok.
                }
                co_return;
            }
        }

        BOOST_FAIL("Did not find segment");
    });
}

SEASTAR_TEST_CASE(test_commitlog_replay_single_large_mutation){
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 4;
    cfg.commitlog_total_space_in_mb = 2 * cfg.commitlog_segment_size_in_mb * this_smp_shard_count();
    cfg.allow_going_over_size_limit = false;

    return cl_test(cfg, [](commitlog& log) -> future<> {
        auto uuid = make_table_id();
        auto size = log.max_record_size();

        auto buf = fragmented_temporary_buffer::allocate_to_fit(size);
        std::random_device rd;
        std::mt19937 gen(rd());
        std::uniform_int_distribution<char> dist;

        auto out = buf.get_ostream();
        for (size_t i = 0; i < size; ++i) {
            auto c = dist(gen);
            out.write(&c, 1);
        }

        auto h = co_await log.add_mutation(uuid, size, db::commitlog::force_sync::no, [&](db::commitlog::output& dst) {
            for (auto& tmp : buf) {
                dst.write(tmp.get(), tmp.size());
            }
        });

        auto rp = h.release();

        co_await log.sync_all_segments();

        auto segments = log.get_active_segment_names();
        BOOST_REQUIRE(!segments.empty());

        for (auto& seg : segments) {
            auto desc = commitlog::descriptor(seg);
            if (desc.id == rp.id) {
                co_await db::commitlog::read_log_file(seg, db::commitlog::descriptor::FILENAME_PREFIX, [&](db::commitlog::buffer_and_replay_position buf_rp) {
                    BOOST_CHECK_EQUAL(buf_rp.position, rp);
                    auto& rp_buf = buf_rp.buffer;
                    auto in1 = buf.get_istream();
                    auto in2 = rp_buf.get_istream();
                    for (size_t i = 0; i < size; ++i) {
                        auto c1 = in1.read<char>();
                        BOOST_REQUIRE(c1);
                        auto c2 = in2.read<char>();
                        BOOST_REQUIRE(c2);
                        BOOST_CHECK_EQUAL(c1.value(), c2.value());
                    }
                    return make_ready_future<>();
                });
                co_return;
            }
        }

        BOOST_FAIL("Did not find segment");
    });
}

/**
 * Checks same thing as above, but will also ensure the seek mechanism in 
 * replayer is working, since we will span multiple chunks.
 */
SEASTAR_TEST_CASE(test_commitlog_replay_large_mutations){
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 14;
    cfg.commitlog_total_space_in_mb = 2 * cfg.commitlog_segment_size_in_mb * this_smp_shard_count();
    cfg.allow_going_over_size_limit = false;

    return cl_test(cfg, [](commitlog& log) -> future<> {
        auto uuid = make_table_id();
        auto size = log.max_record_size() / 2;

        std::unordered_map<replay_position, fragmented_temporary_buffer> buffers;

        for (size_t i = 0; i < 4; ++i) {
            auto buf = fragmented_temporary_buffer::allocate_to_fit(size);
            std::random_device rd;
            std::mt19937 gen(rd());
            std::uniform_int_distribution<char> dist;

            auto out = buf.get_ostream();
            for (size_t i = 0; i < size; ++i) {
                auto c = dist(gen);
                out.write(&c, 1);
            }

            auto h = co_await log.add_mutation(uuid, size, db::commitlog::force_sync::no, [&](db::commitlog::output& dst) {
                for (auto& tmp : buf) {
                    dst.write(tmp.get(), tmp.size());
                }
            });

            auto rp = h.release();

            buffers.emplace(rp, std::move(buf));
        }

        co_await log.sync_all_segments();

        auto segments = log.get_active_segment_names();
        BOOST_REQUIRE(!segments.empty());

        size_t n = 0;

        for (auto& seg : segments) {
            auto desc = commitlog::descriptor(seg);
            if (std::any_of(buffers.begin(), buffers.end(), [&](auto& p) { return p.first.id == desc.id; })) {
                co_await db::commitlog::read_log_file(seg, db::commitlog::descriptor::FILENAME_PREFIX, [&](db::commitlog::buffer_and_replay_position buf_rp) {
                    auto& buf = buffers.at(buf_rp.position);
                    auto& rp_buf = buf_rp.buffer;
                    auto in1 = buf.get_istream();
                    auto in2 = rp_buf.get_istream();
                    for (size_t i = 0; i < size; ++i) {
                        auto c1 = in1.read<char>();
                        BOOST_REQUIRE(c1);
                        auto c2 = in2.read<char>();
                        BOOST_REQUIRE(c2);
                        BOOST_CHECK_EQUAL(c1.value(), c2.value());
                    }
                    ++n;
                    return make_ready_future<>();
                });
            }
        }

        BOOST_CHECK_EQUAL(n, buffers.size());
    });
}

// Tests #15269 - skipping past EOF
SEASTAR_TEST_CASE(test_commitlog_chunk_truncation) {
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    return cl_test(cfg, [](commitlog& log) -> future<> {
        auto uuid = make_table_id();
        sstring tmp = "hej bubba cow";
        db::replay_position rp, corrupt;

        // we want to corrupt somewhere in second chunk, before 
        // middle of it. I.e. between 128k and 192k
        constexpr auto min_corrupt_pos = 128*1024;
        constexpr auto max_corrupt_pos = 128*1024 + 64 * 1024;

        // fill one full segment.
        for (;;) {
            auto h = co_await log.add_mutation(uuid, tmp.size(), db::commitlog::force_sync::no, [tmp](db::commitlog::output& dst) {
                dst.write(tmp.data(), tmp.size());
            });
            auto nrp = h.release();
            if (rp != db::replay_position() && nrp.base_id() != rp.base_id()) {
                break;
            }
            rp = nrp;
            if (rp.pos > min_corrupt_pos && (rp.pos + tmp.size() + 12) < max_corrupt_pos) {
                corrupt = rp;
            }
        }

        co_await log.sync_all_segments();

        auto segments = log.get_active_segment_names();

        BOOST_REQUIRE(!segments.empty());
        BOOST_CHECK_NE(rp, db::replay_position());
        BOOST_CHECK_NE(corrupt, db::replay_position());

        BOOST_CHECK_EQUAL(rp.base_id(), corrupt.base_id());

        for (auto& seg : segments) {
            commitlog::descriptor d(seg);
            if (d.id == rp.base_id()) {
                // Corrupt the entry so we skip the rest of the chunk.
                co_await corrupt_segment(seg, corrupt.pos + 4, 'bose');
                auto f = co_await open_file_dma(seg, open_flags::rw);
                // then truncate the file so skipping the chunk will
                // cause EOF.
                co_await f.truncate(max_corrupt_pos);
                co_await f.close();

                // Reading this segment will now get corruption at the above position,
                // right before where we have truncated the file. It will try to skip
                // to next chunk, which is past actual EOF. If #15269 is broken, this
                // will SCYLLA_ASSERT and crash in file_data_source_impl. If not, we should 
                // get a corruption exception and no more entries past the corrupt one.
                db::position_type pos = 0;
                try {
                    co_await db::commitlog::read_log_file(seg, db::commitlog::descriptor::FILENAME_PREFIX, [&](db::commitlog::buffer_and_replay_position buf_rp) {
                        pos = buf_rp.position.pos; // keep track of how far we reach in the segment.
                        return make_ready_future<>();
                    });
                } catch (commitlog::segment_data_corruption_error& e) {
                    // ok.
                    BOOST_CHECK_GT(e.bytes(), 0);
                }
                BOOST_CHECK_GT(pos, min_corrupt_pos);
                BOOST_CHECK_LT(pos, max_corrupt_pos);

                co_return;
            }
        }
        BOOST_FAIL("Should not reach");
    });
}

SEASTAR_TEST_CASE(test_commitlog_reader_produce_exception){
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    return cl_test(cfg, [](commitlog& log) {
        auto rps = make_lw_shared<std::vector<db::replay_position>>();
        return do_until([rps]() {return rps->size() > 1;},
                    [&log, rps]() {
                        auto uuid = make_table_id();
                        sstring tmp = "hej bubba cow";
                        return log.add_mutation(uuid, tmp.size(), db::commitlog::force_sync::no, [tmp](db::commitlog::output& dst) {
                                    dst.write(tmp.data(), tmp.size());
                                }).then([rps](rp_handle h) {
                                    BOOST_CHECK_NE(h.rp(), db::replay_position());
                                    rps->push_back(h.release());
                                });
                    }).then([&log]() {
                        return log.sync_all_segments();
                    }).then([&log] {
                        auto segments = log.get_active_segment_names();
                        BOOST_REQUIRE(!segments.empty());
                        auto seg = segments[0];
                        return db::commitlog::read_log_file(seg, db::commitlog::descriptor::FILENAME_PREFIX, [](db::commitlog::buffer_and_replay_position buf_rp) {
                            return make_exception_future(std::runtime_error("I am in a throwing mode"));
                        }).then_wrapped([](auto&& f) {
                            try {
                                f.get();
                                BOOST_FAIL("Expected exception");
                            } catch (std::runtime_error&) {
                                // Ok
                            } catch (...) {
                                // ok.
                                BOOST_FAIL("Wrong exception");
                            }
                        });
                    });
        });
}

SEASTAR_TEST_CASE(test_commitlog_counters) {
    auto count_cl_counters = []() -> size_t {
        size_t count = 0;
        for (const auto& [name, family] : seastar::metrics::impl::get_value_map()) {
            for (const auto& [labels, metric] : family) {
                // Need to check for a null registered_metric, since unregistration
                // is two-stage, and we want only the currently active metrics.
                if (metric && metric->get_id().group_name() == "commitlog") {
                    ++count;
                }
            }
        }
        return count;
    };
    BOOST_CHECK_EQUAL(count_cl_counters(), 0);
    return cl_test([count_cl_counters](commitlog& log) {
        BOOST_CHECK_GT(count_cl_counters(), 0);
        return make_ready_future<>();
    }).finally([count_cl_counters] {
        BOOST_CHECK_EQUAL(count_cl_counters(), 0);
    });
}

#ifndef SEASTAR_DEFAULT_ALLOCATOR

SEASTAR_TEST_CASE(test_allocation_failure){
    return cl_test([](commitlog& log) {
            auto size = log.max_record_size() - 1;

            auto junk = make_lw_shared<std::list<std::unique_ptr<char[]>>>();

            // Use us loads of memory so we can OOM at the appropriate place
            try {
                SCYLLA_ASSERT(fragmented_temporary_buffer::default_fragment_size < size);
                for (;;) {
                    junk->emplace_back(new char[fragmented_temporary_buffer::default_fragment_size]);
                }
            } catch (std::bad_alloc&) {
            }
            auto last = junk->end();
            junk->erase(--last);
            return log.add_mutation(make_table_id(), size, db::commitlog::force_sync::no, [size](db::commitlog::output& dst) {
                        dst.fill(char(1), size);
                    }).then_wrapped([junk, size](future<db::rp_handle> f) {
                        std::exception_ptr ep;
                        try {
                            f.get();
                            throw std::runtime_error(format("Adding mutation of size {} succeeded unexpectedly", size));
                        } catch (std::bad_alloc&) {
                            // ok. this is what we expected
                            junk->clear();
                            return make_ready_future();
                        } catch (...) {
                            ep = std::current_exception();
                        }
                        throw std::runtime_error(format("Got an unexpected exception from writing too large record: {}", ep));
                    });
        });
}

#endif

SEASTAR_TEST_CASE(test_commitlog_replay_invalid_key){
    return do_with_cql_env_thread([] (cql_test_env& env) {
        env.execute_cql("create table t (pk text primary key, v text)").get();

        auto& db = env.local_db();
        auto& table = db.find_column_family("ks", "t");
        auto& cl = *table.commitlog();
        auto s = table.schema();
        auto& sharder = table.get_effective_replication_map()->get_sharder(*table.schema());
        auto memtables = active_memtables(table);

        auto add_entry = [&cl, s, &sharder] (const partition_key& key) mutable {
            auto md = tests::data_model::mutation_description(key.explode());
            md.add_clustered_cell({}, "v", to_bytes("val"));
            auto m = md.build(s);

            auto fm = freeze(m);
            commitlog_mutation_entry_writer cew(s, fm, db::commitlog::force_sync::yes);
            cl.add_entry(m.column_family_id(), cew, db::no_timeout).get();
            return sharder.shard_for_reads(m.token());
        };

        const auto shard = add_entry(partition_key::make_empty());
        auto dk = tests::generate_partition_key(s, shard);

        add_entry(std::move(dk.key()));

        BOOST_REQUIRE(std::ranges::all_of(memtables, std::mem_fn(&replica::memtable::empty)));

        {
            auto paths = cl.get_active_segment_names();
            BOOST_REQUIRE(!paths.empty());
            auto rp = db::commitlog_replayer::create_replayer(env.db(), env.get_system_keyspace()).get();
            rp.recover(paths, db::commitlog::descriptor::FILENAME_PREFIX).get();
        }

        {
            std::vector<mutation_reader> readers;
            readers.reserve(memtables.size());
            auto permit = db.get_reader_concurrency_semaphore().make_tracking_only_permit(s, "test", db::no_timeout, {});
            for (auto mt : memtables) {
                readers.push_back(mt->make_mutation_reader(s, permit));
            }
            auto rd = make_combined_reader(s, permit, std::move(readers));
            auto close_rd = deferred_close(rd);
            auto mopt = read_mutation_from_mutation_reader(rd).get();
            BOOST_REQUIRE(mopt);

            mopt = {};
            mopt = read_mutation_from_mutation_reader(rd).get();
            BOOST_REQUIRE(!mopt);
        }
    });
}

using namespace std::chrono_literals;

SEASTAR_TEST_CASE(test_commitlog_add_entry) {
    return cl_test([](commitlog& log) {
        return seastar::async([&] {
            using force_sync = commitlog_mutation_entry_writer::force_sync;

            constexpr auto n = 10;
            for (auto fs : { force_sync(false), force_sync(true) }) {
                std::vector<commitlog_mutation_entry_writer> writers;
                utils::chunked_vector<frozen_mutation> mutations;
                std::vector<replay_position> rps;

                writers.reserve(n);
                mutations.reserve(n);

                for (auto i = 0; i < n; ++i) {
                    random_mutation_generator gen(random_mutation_generator::generate_counters(false));
                    mutations.emplace_back(gen(1).front());
                    writers.emplace_back(gen.schema(), mutations.back(), fs);
                }

                std::set<segment_id_type> ids;

                for (auto& w : writers) {
                    auto h = log.add_entry(w.schema()->id(), w, db::timeout_clock::now() + 60s).get();
                    ids.emplace(h.rp().id);
                    rps.emplace_back(h.rp());
                }

                BOOST_CHECK_EQUAL(ids.size(), 1);

                log.sync_all_segments().get();
                auto segments = log.get_active_segment_names();
                BOOST_REQUIRE(!segments.empty());

                std::unordered_set<replay_position> result;

                for (auto& seg : segments) {
                    db::commitlog::read_log_file(seg, db::commitlog::descriptor::FILENAME_PREFIX, [&](db::commitlog::buffer_and_replay_position buf_rp) {
                        auto i = std::find(rps.begin(), rps.end(), buf_rp.position);

                        commitlog_entry_reader r(buf_rp.buffer);
                        if (!std::holds_alternative<mutation_entry>(r.entry().item)) {
                            BOOST_FAIL(format("Unexpected commitlog entry variant {} at {} while reading {} (in_rps={})",
                                    r.entry().item.index(), buf_rp.position, seg, i != rps.end()));
                        }
                        const auto& mut_entry = std::get<mutation_entry>(r.entry().item);
                        auto& rp = buf_rp.position;
                        // since we are looping, we can be reading last test cases 
                        // segment (force_sync permutations)
                        if (i != rps.end()) {
                            auto n = std::distance(rps.begin(), i);
                            auto& fm1 = mutations.at(n);
                            auto& fm2 = mut_entry.mutation();
                            auto s = writers.at(n).schema();
                            auto m1 = fm1.unfreeze(s);
                            auto m2 = fm2.unfreeze(s);
                            BOOST_CHECK_EQUAL(m1, m2);
                            result.emplace(rp);
                        }
                        return make_ready_future<>();
                    }).get();
                }

                BOOST_CHECK_EQUAL(result.size(), rps.size());
            }
        });
    });
}

SEASTAR_TEST_CASE(test_commitlog_add_entries) {
    return cl_test([](commitlog& log) {
        return seastar::async([&] {
            using force_sync = commitlog_mutation_entry_writer::force_sync;

            constexpr auto n = 10;
            for (auto fs : { force_sync(false), force_sync(true) }) {
                utils::chunked_vector<commitlog_mutation_entry_writer> writers;
                utils::chunked_vector<frozen_mutation> mutations;
                std::vector<replay_position> rps;

                writers.reserve(n);
                mutations.reserve(n);

                for (auto i = 0; i < n; ++i) {
                    random_mutation_generator gen(random_mutation_generator::generate_counters(false));
                    mutations.emplace_back(gen(1).front());
                    writers.emplace_back(gen.schema(), mutations.back(), fs);
                }

                auto res = log.add_entries(writers, db::timeout_clock::now() + 60s).get();

                std::set<segment_id_type> ids;
                for (auto& h : res) {
                    ids.emplace(h.rp().id);
                    rps.emplace_back(h.rp());
                }
                BOOST_CHECK_EQUAL(ids.size(), 1);

                log.sync_all_segments().get();
                auto segments = log.get_active_segment_names();
                BOOST_REQUIRE(!segments.empty());

                std::unordered_set<replay_position> result;

                for (auto& seg : segments) {
                    db::commitlog::read_log_file(seg, db::commitlog::descriptor::FILENAME_PREFIX, [&](db::commitlog::buffer_and_replay_position buf_rp) {
                        commitlog_entry_reader r(buf_rp.buffer);
                        SCYLLA_ASSERT(std::holds_alternative<mutation_entry>(r.entry().item));
                        const auto& mut_entry = std::get<mutation_entry>(r.entry().item);
                        auto& rp = buf_rp.position;
                        auto i = std::find(rps.begin(), rps.end(), rp);
                        // since we are looping, we can be reading last test cases 
                        // segment (force_sync permutations)
                        if (i != rps.end()) {
                            auto n = std::distance(rps.begin(), i);
                            auto& fm1 = mutations.at(n);
                            auto& fm2 = mut_entry.mutation();
                            auto s = writers.at(n).schema();
                            auto m1 = fm1.unfreeze(s);
                            auto m2 = fm2.unfreeze(s);
                            BOOST_CHECK_EQUAL(m1, m2);
                            result.emplace(rp);
                        }
                        return make_ready_future<>();
                    }).get();
                }

                BOOST_CHECK_EQUAL(result.size(), rps.size());
            }
        });
    });
}

// Test add_entry with commitlog_mutation_entry_writer (mutation_entry format,
// used for hints). Verifies that mutations written as mutation_entry can be read
// back using commitlog_mutation_entry_reader.
SEASTAR_TEST_CASE(test_commitlog_add_mutation_entry) {
    return cl_test([](commitlog& log) {
        return seastar::async([&] {
            using force_sync = commitlog_mutation_entry_writer::force_sync;

            constexpr auto n = 10;
            for (auto fs : { force_sync(false), force_sync(true) }) {
                std::vector<commitlog_mutation_entry_writer> writers;
                utils::chunked_vector<frozen_mutation> mutations;
                std::vector<replay_position> rps;

                writers.reserve(n);
                mutations.reserve(n);

                for (auto i = 0; i < n; ++i) {
                    random_mutation_generator gen(random_mutation_generator::generate_counters(false));
                    mutations.emplace_back(gen(1).front());
                    writers.emplace_back(gen.schema(), mutations.back(), fs);
                }

                std::set<segment_id_type> ids;

                for (auto& w : writers) {
                    auto h = log.add_entry(w.schema()->id(), w, db::timeout_clock::now() + 60s).get();
                    ids.emplace(h.rp().id);
                    rps.emplace_back(h.rp());
                }

                BOOST_CHECK_EQUAL(ids.size(), 1);

                log.sync_all_segments().get();
                auto segments = log.get_active_segment_names();
                BOOST_REQUIRE(!segments.empty());

                std::unordered_set<replay_position> result;

                for (auto& seg : segments) {
                    db::commitlog::read_log_file(seg, db::commitlog::descriptor::FILENAME_PREFIX, [&](db::commitlog::buffer_and_replay_position buf_rp) {
                        auto i = std::find(rps.begin(), rps.end(), buf_rp.position);

                        // Read back using commitlog_mutation_entry_reader (mutation_entry format)
                        commitlog_mutation_entry_reader r(buf_rp.buffer);
                        auto& rp = buf_rp.position;
                        if (i != rps.end()) {
                            auto n = std::distance(rps.begin(), i);
                            auto& fm1 = mutations.at(n);
                            auto& fm2 = r.mutation();
                            auto s = writers.at(n).schema();
                            auto m1 = fm1.unfreeze(s);
                            auto m2 = fm2.unfreeze(s);
                            BOOST_CHECK_EQUAL(m1, m2);
                            result.emplace(rp);
                        }
                        return make_ready_future<>();
                    }).get();
                }

                BOOST_CHECK_EQUAL(result.size(), rps.size());
            }
        });
    });
}

// Test add_entries (batch) with commitlog_mutation_entry_writer (mutation_entry format).
SEASTAR_TEST_CASE(test_commitlog_add_mutation_entries) {
    return cl_test([](commitlog& log) {
        return seastar::async([&] {
            using force_sync = commitlog_mutation_entry_writer::force_sync;

            constexpr auto n = 10;
            for (auto fs : { force_sync(false), force_sync(true) }) {
                utils::chunked_vector<commitlog_mutation_entry_writer> writers;
                utils::chunked_vector<frozen_mutation> mutations;
                std::vector<replay_position> rps;

                writers.reserve(n);
                mutations.reserve(n);

                for (auto i = 0; i < n; ++i) {
                    random_mutation_generator gen(random_mutation_generator::generate_counters(false));
                    mutations.emplace_back(gen(1).front());
                    writers.emplace_back(gen.schema(), mutations.back(), fs);
                }

                auto res = log.add_entries(writers, db::timeout_clock::now() + 60s).get();

                std::set<segment_id_type> ids;
                for (auto& h : res) {
                    ids.emplace(h.rp().id);
                    rps.emplace_back(h.rp());
                }
                BOOST_CHECK_EQUAL(ids.size(), 1);

                log.sync_all_segments().get();
                auto segments = log.get_active_segment_names();
                BOOST_REQUIRE(!segments.empty());

                std::unordered_set<replay_position> result;

                for (auto& seg : segments) {
                    db::commitlog::read_log_file(seg, db::commitlog::descriptor::FILENAME_PREFIX, [&](db::commitlog::buffer_and_replay_position buf_rp) {
                        commitlog_mutation_entry_reader r(buf_rp.buffer);
                        auto& rp = buf_rp.position;
                        auto i = std::find(rps.begin(), rps.end(), rp);
                        if (i != rps.end()) {
                            auto n = std::distance(rps.begin(), i);
                            auto& fm1 = mutations.at(n);
                            auto& fm2 = r.mutation();
                            auto s = writers.at(n).schema();
                            auto m1 = fm1.unfreeze(s);
                            auto m2 = fm2.unfreeze(s);
                            BOOST_CHECK_EQUAL(m1, m2);
                            result.emplace(rp);
                        }
                        return make_ready_future<>();
                    }).get();
                }

                BOOST_CHECK_EQUAL(result.size(), rps.size());
            }
        });
    });
}

// #16298 - check entry offsets so that we report the correct file positions both
// when reading and writing CL data.
SEASTAR_TEST_CASE(test_commitlog_entry_offsets) {
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    cfg.commitlog_total_space_in_mb = 2 * this_smp_shard_count();
    cfg.allow_going_over_size_limit = false;

    return cl_test(cfg, [](commitlog& log) -> future<> {
        auto uuid = make_table_id();
        sstring tmp = "hej bubba cow";

        auto h = co_await log.add_mutation(uuid, tmp.size(), db::commitlog::force_sync::no, [&](db::commitlog::output& dst) {
            dst.write(tmp.data(), tmp.size());
        });

        auto rp = h.release();

        // verify the first rp is at file offset 32 (file header + chunk header)
        BOOST_CHECK_EQUAL(rp.pos, 24 + 8); // TODO: export these sizes for tests. 

        co_await log.sync_all_segments();

        auto segments = log.get_active_segment_names();
        BOOST_REQUIRE(!segments.empty());

        for (auto& seg : segments) {
            auto desc = commitlog::descriptor(seg);
            if (desc.id == rp.id) {
                bool found = false;
                co_await db::commitlog::read_log_file(seg, db::commitlog::descriptor::FILENAME_PREFIX, [&](db::commitlog::buffer_and_replay_position buf_rp) {
                    BOOST_CHECK_EQUAL(buf_rp.position, rp);
                    found = true;
                    return make_ready_future<>();
                });
                BOOST_REQUIRE(found);
                co_return;
            }
        }

        BOOST_FAIL("Did not find segment");
    });
}

SEASTAR_TEST_CASE(test_commitlog_max_segment_size) {
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    cfg.commitlog_total_space_in_mb = 2 * this_smp_shard_count();
    cfg.allow_going_over_size_limit = false;

    return cl_test(cfg, [max_size = cfg.commitlog_segment_size_in_mb](commitlog& log) -> future<> {
        auto uuid = make_table_id();
        sstring tmp = "hej bubba cow";
        db::replay_position last_rp;
        std::optional<db::segment_id_type> last;
        auto max_size_bytes = max_size * 1024 * 1024;

        for (;;) {
            auto h = co_await log.add_mutation(uuid, tmp.size(), db::commitlog::force_sync::no, [&](db::commitlog::output& dst) {
                dst.write(tmp.data(), tmp.size());
            });

            auto rp = h.release();

            if (last && last != rp.id) {
                break;
            }
            last = rp.id;
        }

        co_await log.sync_all_segments();

        auto segments = log.get_active_segment_names();
        BOOST_REQUIRE(!segments.empty());

        for (auto& seg : segments) {
            auto desc = commitlog::descriptor(seg);
            if (last == desc.id) {
                auto size = co_await file_size(seg);
                BOOST_REQUIRE_LE(size, max_size_bytes);
                co_return;
            }
        }

        BOOST_FAIL("Did not find segment");
    });
}

SEASTAR_TEST_CASE(test_commitlog_new_segment_odsync){
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    cfg.use_o_dsync = true;

    return cl_test(cfg, [](commitlog& log) -> future<> {
        auto uuid = make_table_id();
        rp_set set;
        while (set.size() <= 1) {
            sstring tmp = "hej bubba cow";
            rp_handle h = co_await log.add_mutation(uuid, tmp.size(), db::commitlog::force_sync::no, [tmp](db::commitlog::output& dst) {
                dst.write(tmp.data(), tmp.size());
            });
            set.put(std::move(h));
        }

        auto names = log.get_active_segment_names();
        BOOST_REQUIRE(names.size() > 1);

        // check that all the segments are pre-allocated.
        for (auto& name : names) {
            auto f = co_await seastar::open_file_dma(name, seastar::open_flags::ro);
            auto s = co_await f.size();
            co_await f.close();
            BOOST_CHECK_EQUAL(s, 1024u*1024u);
        }
    });
}

// Write a few entries into a segment that reuses a recycled file, then read it back
// as replay would after a crash: past the write frontier the file still holds the
// sectors of the segment it was recycled from. Replay must see those as the end of
// the written data, not as corruption. With O_DSYNC, a fresh segment is written with
// the overwrite alignment, so the recycled one must use it too. The two alignments
// differ only on some file systems (XFS with 512-byte sectors), so only there does
// the test catch a mismatch.
static future<> test_read_back_recycled_segment(bool use_o_dsync) {
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    // Small enough that the commitlog keeps reusing files instead of creating new ones.
    cfg.commitlog_total_space_in_mb = 4 * this_smp_shard_count();
    cfg.allow_going_over_size_limit = false;
    cfg.commitlog_sync_period_in_ms = 1;
    cfg.use_o_dsync = use_o_dsync;

    tmpdir tmp;
    cfg.commit_log_location = tmp.path().string();
    auto log = co_await commitlog::create_commitlog(cfg);
    const auto uuid = make_table_id();
    const auto path_of = [&] (segment_id_type id) {
        return (tmp.path() / commitlog::descriptor(id, commitlog::descriptor::FILENAME_PREFIX).filename()).string();
    };
    const auto header_alignment = [] (sstring path) -> future<uint32_t> {
        auto f = co_await open_file_dma(path, open_flags::ro);
        auto header = co_await f.dma_read_exactly<char>(0, f.disk_read_dma_alignment());
        co_await f.close();
        // magic, version and id precede the alignment
        co_return read_be<uint32_t>(header.get() + 16);
    };

    struct segment_file {
        uint64_t inode;
        uint32_t alignment;
    };
    std::map<segment_id_type, segment_file> segments;
    segment_id_type current = 0;
    rp_set current_handles;
    size_t entries_in_current = 0;
    std::optional<segment_id_type> recycled_from;
    constexpr size_t entries_to_read_back = 3;
    for (int i = 0; i < 100000 && !(recycled_from && entries_in_current == entries_to_read_back); ++i) {
        rp_handle h = co_await with_timeout(timeout_clock::now() + 30s, log.add_mutation(uuid, 1000, db::commitlog::force_sync::yes,
                [] (db::commitlog::output& dst) {
            dst.fill('1', 1000);
        }));
        const segment_id_type id = h.rp().id;
        if (id != current) {
            // Release the previous segment, so that the commitlog recycles its file.
            log.discard_completed_segments(uuid, current_handles);
            current_handles = rp_set{};
            current = id;
            entries_in_current = 0;
            const segment_file file{(co_await file_stat(path_of(id))).inode_number, co_await header_alignment(path_of(id))};
            // A recycled file is renamed, so it keeps the inode of the segment it served.
            for (const auto& [old_id, old_file] : segments) {
                if (old_file.inode == file.inode) {
                    recycled_from = old_id;
                }
            }
            segments.emplace(id, file);
        }
        current_handles.put(std::move(h));
        ++entries_in_current;
    }
    BOOST_REQUIRE_MESSAGE(recycled_from, "no segment reused a recycled file");
    BOOST_TEST_MESSAGE(fmt::format("use_o_dsync={}: segment {} (alignment {}) reuses the file of segment {} (alignment {})",
            use_o_dsync, current, segments[current].alignment, *recycled_from, segments[*recycled_from].alignment));

    size_t read_entries = 0;
    try {
        co_await db::commitlog::read_log_file(path_of(current), db::commitlog::descriptor::FILENAME_PREFIX,
                [&] (db::commitlog::buffer_and_replay_position) -> future<> {
            ++read_entries;
            co_return;
        });
    } catch (commitlog::segment_truncation&) {
        // Where the writing stopped: the recycled file's old sectors carry another segment id.
    }
    BOOST_REQUIRE_EQUAL(read_entries, entries_to_read_back);
    BOOST_REQUIRE_EQUAL(segments[current].alignment, segments[*recycled_from].alignment);

    current_handles = rp_set{};
    co_await log.shutdown();
    co_await log.clear();
}

SEASTAR_TEST_CASE(test_commitlog_read_back_recycled_segment) {
    return test_read_back_recycled_segment(false);
}

SEASTAR_TEST_CASE(test_commitlog_read_back_recycled_segment_odsync) {
    return test_read_back_recycled_segment(true);
}

// Test for #8363
// try to provoke edge case where we race segment deletion
// and waiting for recycled to be replenished.
SEASTAR_TEST_CASE(test_commitlog_deadlock_in_recycle) {
    commitlog::config cfg;

    constexpr auto max_size_mb = 2;
    cfg.commitlog_segment_size_in_mb = max_size_mb;
    // ensure total size per shard is not multiple of segment size.
    cfg.commitlog_total_space_in_mb = 5 * this_smp_shard_count();
    cfg.commitlog_sync_period_in_ms = 10;
    cfg.allow_going_over_size_limit = false;
    cfg.use_o_dsync = true; // make sure we pre-allocate.

    // not using cl_test, because we need to be able to abandon
    // the log.

    tmpdir tmp;
    cfg.commit_log_location = tmp.path().string();
    auto log = co_await commitlog::create_commitlog(cfg);

    rp_set rps;
    std::deque<rp_set> queue;
    size_t n = 0;

    // uncomment for verbosity
    // logging::logger_registry().set_logger_level("commitlog", logging::log_level::debug);

    auto uuid = make_table_id();
    auto size = log.max_record_size() / 2;

    timer<> t;
    t.set_callback([&] {
        while (!queue.empty()) {
            auto flush = std::move(queue.front());
            queue.pop_front();
            log.discard_completed_segments(uuid, flush);
            ++n;
        };
    });

    uint64_t num_active_allocations = 0, num_blocked_on_new_segment = 0;

    // add a flush handler that delays releasing things until disk threshold is reached.
    auto r = log.add_flush_handler([&](cf_id_type, replay_position pos) {
        auto old = std::exchange(rps, rp_set{});
        queue.emplace_back(std::move(old));
        if (log.disk_footprint() >= log.disk_limit()) {
            num_active_allocations += log.get_num_active_allocations();
            num_blocked_on_new_segment += log.get_num_blocked_on_new_segment();
            if (!t.armed()) {
                t.arm(5s);
            }
        }
    });

    try {
        while (n < 10 || !num_active_allocations || !num_blocked_on_new_segment) {
            auto now = timeout_clock::now();            
            rp_handle h = co_await with_timeout(now + 30s, log.add_mutation(uuid, size, db::commitlog::force_sync::no, [&](db::commitlog::output& dst) {
                dst.fill('1', size);
            }));
            rps.put(std::move(h));
        }
    } catch (timed_out_error&) {
        BOOST_ERROR("log write timed out. maybe it is deadlocked... Will not free log. ASAN errors and leaks will follow...");
        abort();
    }

    co_await log.shutdown();
    co_await log.clear();

    BOOST_REQUIRE_GT(num_active_allocations, 0);
    BOOST_REQUIRE_GT(num_blocked_on_new_segment, 0);
}

// Test for #8438 - ensure we can shut down (in orderly fashion)
// even if CL write is stuck waiting for segment recycle/alloc
SEASTAR_TEST_CASE(test_commitlog_shutdown_during_wait) {
    commitlog::config cfg;

    constexpr auto max_size_mb = 2;
    cfg.commitlog_segment_size_in_mb = max_size_mb;
    // ensure total size per shard is not multiple of segment size.
    cfg.commitlog_total_space_in_mb = 5 * this_smp_shard_count();
    cfg.commitlog_sync_period_in_ms = 10;
    cfg.allow_going_over_size_limit = false;
    cfg.use_o_dsync = true; // make sure we pre-allocate.

    // not using cl_test, because we need to be able to abandon
    // the log.

    tmpdir tmp;
    cfg.commit_log_location = tmp.path().string();
    auto log = co_await commitlog::create_commitlog(cfg);

    rp_set rps;
    std::deque<rp_set> queue;

    // uncomment for verbosity
    //logging::logger_registry().set_logger_level("commitlog", logging::log_level::debug);

    auto uuid = make_table_id();
    auto size = log.max_record_size() / 2;

    // add a flush handler that does not.
    auto r = log.add_flush_handler([&](cf_id_type, replay_position pos) {
        auto old = std::exchange(rps, rp_set{});
        queue.emplace_back(std::move(old));
    });

    for (;;) {
        try {
            auto now = timeout_clock::now();
            rp_handle h = co_await with_timeout(now + 10s, log.add_mutation(uuid, size, db::commitlog::force_sync::no, [&](db::commitlog::output& dst) {
                dst.fill('1', size);
            }));
            rps.put(std::move(h));
        } catch (timed_out_error&) {
            if (log.disk_footprint() >= log.disk_limit()) {
                // now a segment alloc is waiting.
                break;
            }
        }
    }

    // shut down is assumed to 
    // a.) stop allocating
    // b.) ensure all segments get freed
    while (!queue.empty()) {
        auto flush = std::move(queue.front());
        queue.pop_front();
        log.discard_completed_segments(uuid, flush);
    }

    try {
        auto now = timeout_clock::now();
        co_await with_timeout(now + 30s, log.shutdown());
        co_await log.clear();
    } catch (timed_out_error&) {
        BOOST_ERROR("log shutdown timed out. maybe it is deadlocked... Will not free log. ASAN errors and leaks will follow...");
        abort();
    }
}

SEASTAR_TEST_CASE(test_commitlog_deadlock_with_flush_threshold) {
    commitlog::config cfg;

    constexpr auto max_size_mb = 1;

    cfg.commitlog_segment_size_in_mb = max_size_mb;
    cfg.commitlog_total_space_in_mb = 2 * max_size_mb * this_smp_shard_count();
    cfg.commitlog_sync_period_in_ms = 10;
    cfg.allow_going_over_size_limit = false;
    cfg.use_o_dsync = true; // make sure we pre-allocate.

    // not using cl_test, because we need to be able to abandon
    // the log.

    tmpdir tmp;
    cfg.commit_log_location = tmp.path().string();
    auto log = co_await commitlog::create_commitlog(cfg);

    rp_set rps;
    // uncomment for verbosity
    // logging::logger_registry().set_logger_level("commitlog", logging::log_level::debug);

    auto uuid = make_table_id();
    auto size = log.max_record_size();

    bool done = false;

    auto r = log.add_flush_handler([&](cf_id_type id, replay_position pos) {
        log.discard_completed_segments(id, rps);
        done = true;
    });

    try {
        while (!done) {
            auto now = timeout_clock::now();
            rp_handle h = co_await with_timeout(now + 30s, log.add_mutation(uuid, size, db::commitlog::force_sync::no, [&](db::commitlog::output& dst) {
                dst.fill('1', size);
            }));
            rps.put(std::move(h));
        }
    } catch (timed_out_error&) {
        BOOST_ERROR("log write timed out. maybe it is deadlocked... Will not free log. ASAN errors and leaks will follow...");
        abort();
    }

    co_await log.shutdown();
    co_await log.clear();
}

// A dirty front segment holds back every newer segment. If its table ignores
// the first flush request, the flush must be requested again, or writes stall
// once the disk limit is reached.
static future<> do_test_rerequests_flush_of_front_segment(std::optional<uint64_t> flush_threshold_in_mb) {
    commitlog::config cfg;
    cfg.commitlog_flush_threshold_in_mb = flush_threshold_in_mb;

    constexpr auto max_size_mb = 1;

    cfg.commitlog_segment_size_in_mb = max_size_mb;
    cfg.commitlog_total_space_in_mb = 4 * max_size_mb * this_smp_shard_count();
    cfg.commitlog_sync_period_in_ms = 10;
    cfg.allow_going_over_size_limit = false;
    cfg.use_o_dsync = true; // make sure we pre-allocate.

    // not using cl_test, because we need to be able to abandon
    // the log.

    tmpdir tmp;
    cfg.commit_log_location = tmp.path().string();
    auto log = co_await commitlog::create_commitlog(cfg);

    sstring data(100 * 1024, 'x');
    auto write = [&] (table_id id) {
        return log.add_mutation(id, data.size(), timeout_clock::now() + 30s, db::commitlog::force_sync::no, [&] (db::commitlog::output& dst) {
            dst.write(data.data(), data.size());
        });
    };

    auto cold_uuid = make_table_id();
    auto hot_uuid = make_table_id();
    rp_set cold_rps, hot_rps;
    int cold_requests = 0;

    auto r = log.add_flush_handler([&](cf_id_type id, replay_position pos) {
        if (id == hot_uuid) {
            log.discard_completed_segments(id, std::exchange(hot_rps, {}));
        } else if (id == cold_uuid && ++cold_requests > 1) {
            log.discard_completed_segments(id, std::exchange(cold_rps, {}));
        }
    });

    try {
        cold_rps.put(co_await write(cold_uuid));
        // Write enough to fill the disk limit several times over.
        for (uint64_t i = 0; i < 4 * 10 * cfg.commitlog_total_space_in_mb / this_smp_shard_count(); ++i) {
            hot_rps.put(co_await write(hot_uuid));
        }
    } catch (timed_out_error&) {
        BOOST_ERROR("log write timed out. front segment flush was not requested again? Will not free log. ASAN errors and leaks will follow...");
        abort();
    }

    BOOST_REQUIRE_GT(cold_requests, 1);

    co_await log.shutdown();
    co_await log.clear();
}

SEASTAR_TEST_CASE(test_commitlog_rerequests_flush_of_front_segment) {
    return do_test_rerequests_flush_of_front_segment(std::nullopt);
}

// With a threshold of 0 the timer requests no flush for disk usage, so the
// flush is requested again for the allocation that waits at the disk limit.
SEASTAR_TEST_CASE(test_commitlog_rerequests_flush_of_front_segment_without_threshold) {
    return do_test_rerequests_flush_of_front_segment(0);
}

static future<> do_test_exception_in_allocate_ex(bool do_file_delete) {
    commitlog::config cfg;

    constexpr auto max_size_mb = 1;

    cfg.commitlog_segment_size_in_mb = max_size_mb;
    cfg.commitlog_total_space_in_mb = 2 * max_size_mb * this_smp_shard_count();
    cfg.commitlog_sync_period_in_ms = 10;
    cfg.allow_going_over_size_limit = false; // #9348 - now can enforce size limit always
    cfg.use_o_dsync = true; // make sure we pre-allocate.

    // not using cl_test, because we need to be able to abandon
    // the log.

    tmpdir tmp;
    cfg.commit_log_location = tmp.path().string();

    class myfail : public std::exception {
    public:
        using std::exception::exception;
    };

    struct myext: public db::commitlog_file_extension {
    public:
        bool fail = false;
        bool thrown = false;
        bool do_file_delete;

        myext(bool dd)
            : do_file_delete(dd)
        {}

        seastar::future<seastar::file> wrap_file(const seastar::sstring& filename, seastar::file f, seastar::open_flags flags) override {
            if (fail && !thrown) {
                thrown = true;
                if (do_file_delete) {
                    co_await f.close();
                    co_await seastar::remove_file(filename);
                }
                throw myfail{};
            }
            co_return f;
        }
        seastar::future<> before_delete(const seastar::sstring&) override {
            co_return;
        }
        seastar::future<> before_rename(const seastar::sstring&, const seastar::sstring&) override {
            co_return;
        }
        seastar::future<> after_rename(const seastar::sstring&, const seastar::sstring&) override {
            co_return;
        }
    };

    auto ep = std::make_unique<myext>(do_file_delete);
    auto& mx = *ep;

    db::extensions myexts;
    myexts.add_commitlog_file_extension("hufflepuff", std::move(ep));

    cfg.extensions = &myexts;

    auto log = co_await commitlog::create_commitlog(cfg);

    rp_set rps;
    // uncomment for verbosity
    // logging::logger_registry().set_logger_level("commitlog", logging::log_level::debug);

    auto uuid = make_table_id();
    auto size = log.max_record_size();

    auto r = log.add_flush_handler([&](cf_id_type id, replay_position pos) {
        log.discard_completed_segments(id, rps);
        mx.fail = true;
    });

    try {
        while (!mx.thrown) {
            rp_handle h = co_await log.add_mutation(uuid, size, db::commitlog::force_sync::no, [&](db::commitlog::output& dst) {
                dst.fill('1', size);
            });
            rps.put(std::move(h));
        }
    } catch (...) {
        BOOST_ERROR("log write timed out. maybe it is deadlocked... Will not free log. ASAN errors and leaks will follow...");
        abort();
    }

    co_await log.shutdown();
    co_await log.clear();
}

/**
 * Test generating an exception in segment file allocation
 */
SEASTAR_TEST_CASE(test_commitlog_exceptions_in_allocate_ex) {
    co_await do_test_exception_in_allocate_ex(false);
}

/**
 * Test generating an exception in segment file allocation, but also 
 * delete the file, which in turn should cause follow-up exceptions
 * in cleanup delete. Which CL should handle
 */

SEASTAR_TEST_CASE(test_commitlog_exceptions_in_allocate_ex_deleted_file_no_recycle) {
    co_await do_test_exception_in_allocate_ex(true);
}

using namespace std::string_literals;

BOOST_AUTO_TEST_CASE(test_commitlog_segment_descriptor) {
    for (auto& prefix : { "tuta"s, "ninja"s, "Commitlog"s, "Schemalog"s, "bamboo"s }) {
        // create a descriptor without given filename
        commitlog::descriptor d(db::replay_position(), prefix + commitlog::descriptor::SEPARATOR);

        for (auto& add : { ""s, "Recycled-"s }) {
            auto filename = "/some/path/we/dont/open/"s + add + std::string(d.filename());

            // ensure we only allow same prefix
            for (auto& wrong_prefix : { "fisk"s, "notter"s, "blazer"s }) {
                try {
                    commitlog::descriptor d2(filename, wrong_prefix + commitlog::descriptor::SEPARATOR);
                } catch (std::domain_error&) {
                    // ok
                    continue;
                }
                BOOST_FAIL("Should not reach");
            }

            commitlog::descriptor d3(filename, prefix + commitlog::descriptor::SEPARATOR);

            try {
                // check we require id
                commitlog::descriptor d3("/tmp/" + add + prefix + commitlog::descriptor::SEPARATOR + ".log", prefix);
                BOOST_FAIL("Should not reach");
            } catch (std::domain_error&) {
                // ok
            } 
            try {
                // check we require ver
                commitlog::descriptor d3("/tmp/" + add + prefix + commitlog::descriptor::SEPARATOR + "12.log", prefix);
                BOOST_FAIL("Should not reach");
            } catch (std::domain_error&) {
                // ok
            } 
        }
    }
}

// Test for #16207 - files deleted after recycle does not have size updated
// and when deleting does not actual decrease footprint.
SEASTAR_TEST_CASE(test_delete_recycled_segment_removes_size) {
    commitlog::config cfg;

    constexpr auto max_size_mb = 1;

    cfg.commitlog_segment_size_in_mb = max_size_mb;
    cfg.commitlog_total_space_in_mb = 2 * max_size_mb * this_smp_shard_count();
    cfg.allow_going_over_size_limit = false; // #9348 - now can enforce size limit always
    cfg.use_o_dsync = true; // make sure we pre-allocate.

    // not using cl_test, because we need to be able to abandon
    // the log.

    tmpdir tmp;
    cfg.commit_log_location = tmp.path().string();

    std::vector<sstring> fakes;

    struct myext: public db::commitlog_file_extension {
    public:
        std::vector<std::string> deleted;

        seastar::future<seastar::file> wrap_file(const seastar::sstring& filename, seastar::file f, seastar::open_flags flags) override {
            co_return f;
        }
        seastar::future<> before_delete(const seastar::sstring& filename) override {
            deleted.emplace_back(filename);
            co_return;
        }
        seastar::future<> before_rename(const seastar::sstring&, const seastar::sstring&) override {
            co_return;
        }
        seastar::future<> after_rename(const seastar::sstring&, const seastar::sstring&) override {
            co_return;
        }
    };

    auto ep = std::make_unique<myext>();
    auto& ex = *ep;

    db::extensions myexts;
    myexts.add_commitlog_file_extension("hufflepuff", std::move(ep));

    cfg.extensions = &myexts;

    auto log = co_await commitlog::create_commitlog(cfg);

    auto max_file_size_bytes = (max_size_mb * 1024 * 1024);
    // Reserve pre-alloc accounts its size only when done; racing delete_segments() skews recycling.
    while (log.disk_footprint() < uint64_t(max_file_size_bytes)) {
        co_await sleep(1ms);
    }

    // we might be one segment over disk threshold. 
    auto max_shard_size_bytes = max_file_size_bytes + (cfg.commitlog_total_space_in_mb * 1024 * 1024) / this_smp_shard_count();

    // Add a bunch of fake segments (pretending replayed). The total footprint will be much 
    // more than above limit.
    for (int i = 0; i < 20; ++i) {
        fakes.emplace_back(seastar::format("{}/fake{}.log", cfg.commit_log_location, i));

        auto f = co_await open_file_dma(fakes.back(), open_flags::wo|open_flags::create);
        co_await f.truncate(max_file_size_bytes);
        auto size = co_await f.size();
        co_await f.close();
        BOOST_CHECK_EQUAL(size, max_file_size_bytes);
    }

    // this will add the size of all the files, and if the buf is fixed
    // also ensure actual delete _drops_ footprint.
    co_await log.delete_segments(fakes);

    // Must have deleted.
    BOOST_REQUIRE_GT(ex.deleted.size(), 0);
    // Must have footprint less than effective limit (limit + crossover segment size)
    BOOST_REQUIRE_LE(log.disk_footprint(), max_shard_size_bytes);
    // All our fake files should have been either deleted or recycled, in any case 
    // they should pass through the above extension.
    BOOST_REQUIRE(std::all_of(fakes.begin(), fakes.end(), [&](const std::string& name) {
        return std::find(ex.deleted.begin(), ex.deleted.end(), name) != ex.deleted.end();
    }));

    co_await log.shutdown();
    co_await log.clear();
}

SEASTAR_TEST_CASE(test_wait_for_delete) {
    commitlog::config cfg;

    constexpr auto max_size_mb = 1;

    cfg.commitlog_segment_size_in_mb = max_size_mb;
    cfg.commitlog_total_space_in_mb = 8 * max_size_mb * this_smp_shard_count();
    cfg.allow_going_over_size_limit = false; // #9348 - now can enforce size limit always
    cfg.use_o_dsync = true; // make sure we pre-allocate.

    // not using cl_test, because we need to be able to abandon
    // the log.

    tmpdir tmp;
    cfg.commit_log_location = tmp.path().string();

    std::vector<sstring> fakes;

    struct myext: public db::commitlog_file_extension {
    public:
        commitlog* log = nullptr;
        std::vector<future<>> waiters;
        bool done = false;

        seastar::future<seastar::file> wrap_file(const seastar::sstring& filename, seastar::file f, seastar::open_flags flags) override {
            co_return f;
        }
        seastar::future<> before_delete(const seastar::sstring& filename) override {
            if (!done) {
                auto f = log->wait_for_pending_deletes();
                BOOST_REQUIRE(!f.available());
                waiters.emplace_back(std::move(f));
            }
            co_return;
        }
        seastar::future<> before_rename(const seastar::sstring&, const seastar::sstring&) override {
            co_return;
        }
        seastar::future<> after_rename(const seastar::sstring&, const seastar::sstring&) override {
            co_return;
        }
    };

    auto ep = std::make_unique<myext>();
    auto& ex = *ep;

    db::extensions myexts;
    myexts.add_commitlog_file_extension("hufflepuff", std::move(ep));

    cfg.extensions = &myexts;

    auto log = co_await commitlog::create_commitlog(cfg);
    ex.log = &log;

    rp_set rps;
    auto r = log.add_flush_handler([&](cf_id_type id, replay_position pos) {
        log.discard_completed_segments(id, std::exchange(rps, {}));
    });

    // uncomment for verbosity
    // logging::logger_registry().set_logger_level("commitlog", logging::log_level::debug);

    auto uuid = make_table_id();
    auto size = log.max_record_size();

    while (ex.waiters.size() < 5) {
        rps.put(co_await log.add_mutation(uuid, size, db::commitlog::force_sync::no, [&](db::commitlog::output& dst) {
            dst.fill('1', size);
        }));
    }

    ex.done = true; // stop adding futures

    for (auto&& f : ex.waiters) {
        co_await std::move(f);
    }

    co_await log.shutdown();
    co_await log.clear();
}

SEASTAR_TEST_CASE(test_commitlog_max_data_lifetime) {
    commitlog::config cfg;

    constexpr auto max_size_mb = 1;

    cfg.commitlog_segment_size_in_mb = max_size_mb;
    cfg.commitlog_total_space_in_mb = 2 * max_size_mb * this_smp_shard_count();
    cfg.commitlog_sync_period_in_ms = 10;
    cfg.commitlog_data_max_lifetime_in_seconds = 2;
    cfg.allow_going_over_size_limit = false;
    cfg.use_o_dsync = true; // make sure we pre-allocate.

    tmpdir tmp;
    cfg.commit_log_location = tmp.path().string();
    auto log = co_await commitlog::create_commitlog(cfg);

    rp_set rps;
    // uncomment for verbosity
    // logging::logger_registry().set_logger_level("commitlog", logging::log_level::debug);

    auto uuid = make_table_id();
    auto size = log.max_record_size();

    std::unordered_set<cf_id_type> ids;

    condition_variable cond;

    auto r = log.add_flush_handler([&](cf_id_type id, replay_position pos) {
        log.discard_completed_segments(id, rps);
        ids.insert(id);
        cond.signal();
    });

    rp_handle h = co_await log.add_mutation(uuid, size, db::commitlog::force_sync::no, [&](db::commitlog::output& dst) {
        dst.fill('1', size);
    });
    h.release();

    // should not be signaled yet. 
    BOOST_REQUIRE(!ids.contains(uuid));

    int n = 0; 
    while (!ids.contains(uuid) && n++ < 3) {
        // way long, but lets give it some leeway on slow test cluster.
        co_await cond.wait(20s);
    }

    // but now it must
    BOOST_REQUIRE(ids.contains(uuid));

    co_await log.shutdown();
    co_await log.clear();
}

SEASTAR_TEST_CASE(test_commitlog_update_max_data_lifetime) {
    commitlog::config cfg;

    constexpr auto max_size_mb = 1;

    cfg.commitlog_segment_size_in_mb = max_size_mb;
    cfg.commitlog_total_space_in_mb = 2 * max_size_mb * this_smp_shard_count();
    cfg.commitlog_sync_period_in_ms = 10;
    cfg.commitlog_data_max_lifetime_in_seconds = std::nullopt;
    cfg.allow_going_over_size_limit = false;
    cfg.use_o_dsync = true; // make sure we pre-allocate.

    tmpdir tmp;
    cfg.commit_log_location = tmp.path().string();
    auto log = co_await commitlog::create_commitlog(cfg);

    rp_set rps;
    // uncomment for verbosity
    // logging::logger_registry().set_logger_level("commitlog", logging::log_level::debug);

    auto uuid = make_table_id();
    auto size = log.max_record_size();

    std::unordered_set<cf_id_type> ids;

    condition_variable cond;

    auto r = log.add_flush_handler([&](cf_id_type id, replay_position pos) {
        log.discard_completed_segments(id, rps);
        ids.insert(id);
        cond.signal();
    });

    rp_handle h = co_await log.add_mutation(uuid, size, db::commitlog::force_sync::no, [&](db::commitlog::output& dst) {
        dst.fill('1', size);
    });
    h.release();

    try {
        co_await cond.wait(10s);
        BOOST_FAIL("should not reach");
    } catch (condition_variable_timed_out&) {
    }

    // should not be signaled yet. 
    BOOST_REQUIRE(!ids.contains(uuid));

    log.update_max_data_lifetime(2);

    int n = 0; 
    while (!ids.contains(uuid) && n++ < 3) {
        // way long, but lets give it some leeway on slow test cluster.
        co_await cond.wait(10s);
    }

    // but now it must
    BOOST_REQUIRE(ids.contains(uuid));

    co_await log.shutdown();
    co_await log.clear();
}

// A front segment whose data outlived the max lifetime must have its flush
// requested again if its table ignored the first request, even with no disk
// pressure.
SEASTAR_TEST_CASE(test_commitlog_rerequests_flush_of_old_front_segment) {
    commitlog::config cfg;

    constexpr auto max_size_mb = 1;

    cfg.commitlog_segment_size_in_mb = max_size_mb;
    cfg.commitlog_total_space_in_mb = 100 * max_size_mb * this_smp_shard_count();
    cfg.commitlog_sync_period_in_ms = 10;
    cfg.commitlog_data_max_lifetime_in_seconds = 1;
    cfg.use_o_dsync = true; // make sure we pre-allocate.

    tmpdir tmp;
    cfg.commit_log_location = tmp.path().string();
    auto log = co_await commitlog::create_commitlog(cfg);

    auto cold_uuid = make_table_id();
    auto hot_uuid = make_table_id();
    rp_set cold_rps, hot_rps;
    int cold_requests = 0;
    condition_variable cond;

    auto r = log.add_flush_handler([&](cf_id_type id, replay_position pos) {
        if (id == hot_uuid) {
            log.discard_completed_segments(id, std::exchange(hot_rps, {}));
        } else if (id == cold_uuid && ++cold_requests > 1) {
            log.discard_completed_segments(id, std::exchange(cold_rps, {}));
            cond.signal();
        }
    });

    auto size = log.max_record_size();
    auto write = [&] (table_id id) {
        return log.add_mutation(id, size, db::commitlog::force_sync::no, [&] (db::commitlog::output& dst) {
            dst.fill('1', size);
        });
    };

    // A full record each, so the hot data closes the front segment.
    cold_rps.put(co_await write(cold_uuid));
    hot_rps.put(co_await write(hot_uuid));

    int n = 0;
    while (cold_requests < 2 && n++ < 3) {
        try {
            co_await cond.wait(10s);
        } catch (condition_variable_timed_out&) {
        }
    }

    BOOST_REQUIRE_GE(cold_requests, 2);

    co_await log.shutdown();
    co_await log.clear();
}

/**
 * Test allocating oversized multi-entry
*/
static future<> do_test_oversized_entry(size_t max_size_mb) {
    commitlog::config cfg;

    cfg.commitlog_segment_size_in_mb = max_size_mb;
    cfg.commitlog_total_space_in_mb = 8 * max_size_mb * this_smp_shard_count();
    cfg.allow_going_over_size_limit = false;
    cfg.allow_fragmented_entries = true;
    cfg.use_o_dsync = false; 

    // not using cl_test, because we need to be able to abandon
    // the log.
    tmpdir tmp;
    cfg.commit_log_location = tmp.path().string();
    std::unordered_map<replay_position, frozen_mutation> rp2mut;
    random_mutation_generator gen(random_mutation_generator::generate_counters(false));

    {
        auto log = co_await commitlog::create_commitlog(cfg);
        auto size = log.max_record_size() * 2;

        utils::chunked_vector<commitlog_mutation_entry_writer> writers;
        utils::chunked_vector<frozen_mutation> mutations;

        size_t tot = 0; 
        // generate a bunch of mutation until we have more data than allowed.
        while (tot <= size) {
            mutations.emplace_back(gen(1).front());
            tot += mutations.back().representation().size();
        }
        for (auto& fm : mutations) {
            writers.emplace_back(gen.schema(), fm, commitlog::force_sync::no);
        }

        // this will create an oversized entry set.
        auto res = co_await log.add_entries(writers, db::timeout_clock::now() + 200s);

        auto i = mutations.begin();
        for (auto& h : res) {
            rp2mut.emplace(h.release(), *i++);
        }
        co_await log.sync_all_segments();
        // as if we crashed -> segment left on disk
        co_await log.release();
        co_await log.shutdown();
    }

    // new log, for replay.
    auto log = co_await commitlog::create_commitlog(cfg);
    std::exception_ptr e;
    size_t n = 0;

    auto replay_set = co_await log.get_segments_to_replay();
    // Now replay the old commitlog and ensure we match all data.

    commitlog::replay_state state;
    for (auto& f : replay_set) {
        try {
            bool first = true;
            co_await commitlog::read_log_file(state, f, cfg.fname_prefix, [&](commitlog::buffer_and_replay_position buf_rp) -> future<> {
                auto&& buf = buf_rp.buffer;
                auto&& rp = buf_rp.position;

                BOOST_CHECK(rp2mut.count(rp));
                commitlog_entry_reader cer(buf);
                SCYLLA_ASSERT(std::holds_alternative<mutation_entry>(cer.entry().item));
                const auto& mut_entry = std::get<mutation_entry>(cer.entry().item);
                auto& fm = mut_entry.mutation();
                auto m1 = fm.unfreeze(gen.schema());
                auto m2 = rp2mut.at(rp).unfreeze(gen.schema());

                BOOST_CHECK_EQUAL(m1, m2);
                // Schema mappings must be written at least once per segment
                // (in the first entry when the schema is new). Additional
                // entries may also carry the mapping because
                // forget_schema_versions() is called on each chunk flush,
                // so the invariant is: first entry must have it, others may.
                bool has_mapping = mut_entry.mapping().has_value();
                if (first) {
                    BOOST_CHECK(has_mapping);
                    first = false;
                }
                ++n;
                co_return;
            });
        } catch (commitlog::segment_truncation&) {
            e = std::current_exception();
        }
    }

    BOOST_CHECK_EQUAL(n, rp2mut.size());

    co_await log.shutdown();
    co_await log.clear();

    if (n != rp2mut.size() && e) {
        std::rethrow_exception(e);
    }
}

SEASTAR_TEST_CASE(test_oversized_entry_small) {
    co_await do_test_oversized_entry(1); // small segments
}

SEASTAR_TEST_CASE(test_oversized_entry_normal) {
    co_await do_test_oversized_entry(32); // normal segments
}

SEASTAR_TEST_CASE(test_oversized_entry_large) {
    co_await do_test_oversized_entry(32*3); // bigger segments
}

static future<> test_oversized(size_t n_entries, size_t max_size_mb, std::function<future<>(commitlog&)> pre_test = {}, db::extensions* exts = nullptr) {
    commitlog::config cfg;

    cfg.commitlog_segment_size_in_mb = max_size_mb;
    cfg.commitlog_total_space_in_mb = 8 * n_entries * max_size_mb * this_smp_shard_count();
    cfg.allow_going_over_size_limit = false;
    cfg.allow_fragmented_entries = true;
    cfg.use_o_dsync = false; 
    cfg.extensions = exts;

    // not using cl_test, because we need to be able to abandon
    // the log.
    tmpdir tmp;
    cfg.commit_log_location = tmp.path().string();

    auto uuid = make_table_id();
    std::unordered_map<replay_position, fragmented_temporary_buffer> rp2buf;
    {
        std::random_device rd;
        std::mt19937 gen(rd());
        std::uniform_int_distribution<unsigned> dist(0u, 255u);

        auto log = co_await commitlog::create_commitlog(cfg);
        auto size = log.max_record_size() * 2 + dist(gen) * 1024 + dist(gen) * 64;

        if (pre_test) {
            co_await pre_test(log);
        }

        // TODO: we can't create multi-entries using current API.
        for (size_t i = 0; i < n_entries; ++i) {
            auto buf = fragmented_temporary_buffer::allocate_to_fit(size);

            auto out = buf.get_ostream();
            for (size_t i = 0; i < size; ++i) {
                auto c = static_cast<char>(dist(gen));
                out.write(&c, 1);
            }

            auto h = co_await log.add_mutation(uuid, size, db::commitlog::force_sync::no, [&](db::commitlog::output& dst) {
                for (auto& tmp : buf) {
                    dst.write(tmp.get(), tmp.size());
                }
            });
            rp2buf.emplace(h.release(), std::move(buf)); // no freeing for you
        }

        co_await log.sync_all_segments();
        // as if we crashed -> segment left on disk
        co_await log.release();
        co_await log.shutdown();
    }

    // new log, for replay.
    auto log = co_await commitlog::create_commitlog(cfg);
    auto replay_set = co_await log.get_segments_to_replay();
    size_t n_found = 0;
    std::exception_ptr e;
    commitlog::replay_state state;

    // Now replay the old commitlog and ensure we match all data.
    for (auto& f : replay_set) {
        try {
            co_await commitlog::read_log_file(state, f, cfg.fname_prefix, [&](commitlog::buffer_and_replay_position buf_rp) -> future<> {
                auto&& buf_in = buf_rp.buffer;
                auto&& rp_in = buf_rp.position;

                if (!rp2buf.count(rp_in)) {
                    co_return;
                }

                auto& buf = rp2buf.at(rp_in);
                BOOST_CHECK_EQUAL(buf.size_bytes(), buf_in.size_bytes());
                fragmented_temporary_buffer::view v1(buf); 
                fragmented_temporary_buffer::view v2(buf_in); 
                BOOST_CHECK_EQUAL(v1, v2);
                ++n_found;
                co_return;
            });
        } catch (commitlog::segment_truncation&) {
            e = std::current_exception();
        }
    }

    BOOST_CHECK_EQUAL(n_found, rp2buf.size());

    co_await log.shutdown();
    co_await log.clear();

    if (n_found != rp2buf.size() && e) {
        std::rethrow_exception(e);
    }
}

SEASTAR_TEST_CASE(test_oversized_single_entry) {
    co_await test_oversized(1, 1);
}

SEASTAR_TEST_CASE(test_oversized_several_small) {
    co_await test_oversized(8, 1);
}

SEASTAR_TEST_CASE(test_oversized_many_small) {
    co_await test_oversized(32, 1);
}

SEASTAR_TEST_CASE(test_oversized_several_medium) {
    co_await test_oversized(8, 8);
}

SEASTAR_TEST_CASE(test_oversized_many_medium) {
    co_await test_oversized(32, 8);
}

SEASTAR_TEST_CASE(test_oversized_several_large) {
    co_await test_oversized(8, 32);
}

// Test for #27992.
// Does whiteboxing to provoke/fake the race condition when
// the semaphore wait in oversized_alloc has in fact acquired
// all units, bringing the sem count to zero, but task reordering
// causes a segment::terminate() call to allocate a new buffer
// before we do the sanity asserts -> crash
SEASTAR_TEST_CASE(test_oversized_with_terminate_in_buffer_wait) {
    auto exts = std::make_unique<db::extensions>();
    static auto nada = [](std::exception_ptr) {};

    // use a file wrapper to enable us to block file writing 
    // and simulate task reordering like above
    class my_file_impl : public checked_file_impl {
    public:
        promise<> **_promise, **_signal;
        my_file_impl(file f, promise<> **p, promise<> **s)
            : checked_file_impl(nada, std::move(f))
            , _promise(p)
            , _signal(s)
        {}
        future<size_t> write_dma(uint64_t pos, const void* buffer, size_t len, io_intent* intent) override {
            if (auto p = std::exchange(*_promise, nullptr)) {
                if (auto s = std::exchange(*_signal, nullptr)) {
                    s->set_value();
                }
                co_await p->get_future();
            }
            co_return co_await checked_file_impl::write_dma(pos, buffer, len, intent);
        }
    };
    // use extensions to wrap all cl files for this
    class my_cl_ext : public commitlog_file_extension {
    public:
        promise<> **_promise, **_signal;
        my_cl_ext(promise<> **p, promise<> **s)
            : _promise(p)
            , _signal(s)
        {}
        seastar::future<seastar::file> wrap_file(const seastar::sstring&, seastar::file f, seastar::open_flags) override {
            co_return seastar::file(make_shared<my_file_impl>(std::move(f), _promise, _signal));
        }
        seastar::future<> before_delete(const seastar::sstring& filename) override {
            return make_ready_future<>();
        }
        seastar::future<> before_rename(const seastar::sstring&, const seastar::sstring&) override {
            return make_ready_future<>();
        }
        seastar::future<> after_rename(const seastar::sstring&, const seastar::sstring&) override {
            return make_ready_future<>();
        }
    };
    // our signals
    promise<> *waiter = nullptr;
    promise<> *signal = nullptr;
    exts->add_commitlog_file_extension("delay_files", std::make_unique<my_cl_ext>(&waiter, &signal));

    co_await test_oversized(1, 32, [&](commitlog& log) -> future<> {
        // use whitebox callback interface. No other way to do this
        // in any reliable way
        log.set_oversized_pre_wait_memory_func([&] -> future<> {
            //co_await log.sync_all_segments();
            // set up signals
            promise<> p, s;
            waiter = &p;
            signal = &s;
            auto f = s.get_future();
            // this will call segment::terminate(), which 
            // will find active segment has data but is 
            // not max size, so will try to write
            // a terminating buffer to the file.
            // This causes a buffer allocation, which,
            // since current count now is zero (no waiters)
            // will force _request_controller to negative
            (void)log.force_new_active_segment();
            // wait for IO block
            co_await std::move(f);
            // release IO block. It will not run until next
            // co_await.
            p.set_value();
            waiter = nullptr;
            signal = nullptr;
        });

        // ensure we have a small entry in the first segment
        // so that the sync_all_segments above will actually do
        // something.
        static const char buster[] = "womprats";
        auto h = co_await log.add_mutation(make_table_id(), sizeof(buster), db::commitlog::force_sync::no, [&](db::commitlog::output& dst) {
            dst.write(buster, sizeof(buster));
        });
        h.release();

        // write all data to disk so only terminate
        // will actually do IO
        co_await log.sync_all_segments();
    }, exts.get());
}


SEASTAR_TEST_CASE(test_oversized_at_segment_boundary) {
    co_await test_oversized(1, 1, [&](commitlog& log) -> future<> {
        // Add an entry that is exactly segment_size - chunk+entry overhead.
        // provoking segment overflow.
        auto uuid = make_table_id();
        auto max_size = log.max_record_size();
        auto buf = fragmented_temporary_buffer::allocate_to_fit(max_size);
        auto h = co_await log.add_mutation(uuid, buf.size_bytes(), db::commitlog::force_sync::no, [&](db::commitlog::output& dst) {
            for (auto& tmp : buf) {
                dst.write(tmp.get(), tmp.size());
            }
        });

        co_await log.sync_all_segments();
        auto pos = log.current_position();

        BOOST_CHECK_EQUAL(h.rp().id, pos.id);
        BOOST_CHECK_LT(h.rp().pos, pos.pos);

        // TODO: maybe export this so we don't know it here as well...
        auto overhead = 2 * sizeof(uint32_t);
        auto base_size = 1024*1024 - pos.pos - overhead;
        auto sector_overhead = log.sector_overhead(pos.id, base_size);

        BOOST_CHECK_GT(sector_overhead, 0);

        // With bug, we get to write this in same segment as above, even though we overshoot position now
        buf = fragmented_temporary_buffer::allocate_to_fit(base_size - sector_overhead);
        auto h2 = co_await log.add_mutation(uuid, buf.size_bytes(), db::commitlog::force_sync::no, [&](db::commitlog::output& dst) {
            for (auto& tmp : buf) {
                dst.write(tmp.get(), tmp.size());
            }
        });

        // Should have gone to new segment.
        BOOST_CHECK_NE(h2.rp().id, pos.id);

        h.release();
        h2.release();

        // Now, if bugged, oversized test will overflow size calc and crash.
        // With test, it will not.
    });
}

// tests #20862 - buffer usage counter not being updated correctly
SEASTAR_TEST_CASE(test_commitlog_buffer_size_counter) {
    commitlog::config cfg;
    tmpdir tmp;
    cfg.commit_log_location = tmp.path().string();
    auto log = co_await commitlog::create_commitlog(cfg);

    rp_set rps;
    // uncomment for verbosity
    // logging::logger_registry().set_logger_level("commitlog", logging::log_level::debug);

    auto uuid = make_table_id();
    auto size = 1024;

    auto size_before_alloc = log.get_buffer_size();

    rp_handle h = co_await log.add_mutation(uuid, size, db::commitlog::force_sync::no, [&](db::commitlog::output& dst) {
        dst.fill('1', size);
    });
    h.release();

    auto size_after_alloc = log.get_buffer_size();
    co_await log.sync_all_segments();
    auto size_after_sync = log.get_buffer_size();

    BOOST_CHECK_LE(size_before_alloc, size_after_alloc);
    BOOST_CHECK_LE(size_after_sync, size_before_alloc);

    co_await log.shutdown();
    co_await log.clear();
}

SEASTAR_TEST_CASE(test_commitlog_handle_replayed_segments) {
    commitlog::config cfg;

    // Keep max_size_mb small: the test creates (4 + max_size_mb/seg_size) files
    // of seg_size each per iteration. With a large value (e.g. 8*1024) this
    // results in hundreds of 32 MB fallocate calls per iteration which can
    // easily exceed the CI timeout of 15 minutes (SCYLLADB-1496).
    constexpr uint64_t max_size_mb = 128;

    cfg.commitlog_total_space_in_mb = max_size_mb * this_smp_shard_count();
    cfg.allow_going_over_size_limit = false;
    cfg.commitlog_sync_period_in_ms = 1;

    for (size_t k = 0; k < 10; ++k) {
        tmpdir tmp;
        cfg.commit_log_location = tmp.path().string();

        auto log = co_await commitlog::create_commitlog(cfg);

        auto shard_size = max_size_mb * 1024 * 1024;
        auto seg_size = cfg.commitlog_segment_size_in_mb * 1024 * 1024;
        auto n = 4 + (max_size_mb / cfg.commitlog_segment_size_in_mb);
        std::vector<sstring> files;
        for (size_t i = 0; i < n; ++i) {
            auto name = (tmp.path() / ("tuta" + std::to_string(i) + ".log")).string();
            auto f = co_await open_file_dma(name, open_flags::create|open_flags::wo, {});
            co_await f.allocate(0, seg_size);
            co_await f.truncate(seg_size);
            co_await f.close();
            files.emplace_back(std::move(name));
        }

        BOOST_REQUIRE_GE(files.size() * seg_size, shard_size + seg_size);

        co_await log.delete_segments(std::move(files));

        auto footprint = log.disk_footprint();

        BOOST_REQUIRE_LE(footprint, shard_size + seg_size);
        BOOST_REQUIRE_GE(footprint, shard_size);

        co_await log.shutdown();
        co_await log.clear();
    }
}

// #25709 
// Test that creating large mutation entries (cross more than one 
// segment) and releasing them the memtable way (ref count, not rp)
// does not crash.
// When releasing such a segment, we will get recursion in segment
// pruning, and need to handle this in both discard_unused_segments
// as well as (for tests anyway) orphan_all.
// Note: this test is not perfect. It does not really force a crash
// in actual discard_unused_segments per se, but the orphan_all call
// in cl_test will in fact cause a recursion that, without the fix,
// will do a double free -> boom.
SEASTAR_TEST_CASE(test_commitlog_release_large_mutation_segments) {
    commitlog::config cfg;

    constexpr uint64_t max_size_mb = 8;

    cfg.commitlog_segment_size_in_mb = max_size_mb;
    cfg.commitlog_total_space_in_mb = 8 * 4 * max_size_mb * this_smp_shard_count();
    cfg.allow_going_over_size_limit = false;
    cfg.allow_fragmented_entries = true;
    cfg.use_o_dsync = false; 

    return cl_test(cfg, [](commitlog& log) -> future<> {
        auto uuid = make_table_id();
        {
            db::rp_set handles;
            auto size = log.max_record_size() * 2 - log.max_record_size() / 2;
            auto buf = fragmented_temporary_buffer::allocate_to_fit(size);

            for (size_t i = 0; i < 6; ++i) {
                auto h = co_await log.add_mutation(uuid, size, db::commitlog::force_sync::no, [&](db::commitlog::output& dst) {
                    for (auto& tmp : buf) {
                        dst.write(tmp.get(), tmp.size());
                    }
                });
                handles.put(std::move(h));
            }

            co_await log.force_new_active_segment();
            co_await log.sync_all_segments();
        }
        // now handles will release
    });
}

// An oversized entry takes all of the commitlog's memory units, and an entry
// waiting in a segment buffer holds some until the buffer is written. In periodic
// mode only the sync timer writes it, so an oversized entry has to write the
// buffers out itself rather than wait for the timer, synced or not: every later
// write queues behind it.
SEASTAR_TEST_CASE(test_oversized_entry_does_not_wait_for_sync_timer) {
    commitlog::config cfg;

    constexpr uint64_t max_size_mb = 1;

    cfg.commitlog_segment_size_in_mb = max_size_mb;
    cfg.commitlog_total_space_in_mb = 8 * max_size_mb * this_smp_shard_count();
    cfg.commitlog_sync_period_in_ms = 3600 * 1000;
    cfg.allow_fragmented_entries = true;
    cfg.use_o_dsync = false;

    return cl_test(cfg, [](commitlog& log) -> future<> {
        auto uuid = make_table_id();

        for (auto sync : {db::commitlog::force_sync::yes, db::commitlog::force_sync::no}) {
            testlog.info("oversized entry, sync={}", bool(sync));

            // Not synced, so it stays in the segment buffer until the timer fires.
            auto small = co_await log.add_mutation(uuid, 1, db::commitlog::force_sync::no, [](db::commitlog::output& dst) {
                dst.write("A", 1);
            });

            const auto size = log.max_record_size() * 2;
            auto buf = fragmented_temporary_buffer::allocate_to_fit(size);
            // Far below the sync period: without the write-out this times out.
            auto large = log.add_mutation(uuid, size, db::timeout_clock::now() + 60s, sync,
                    [&](db::commitlog::output& dst) {
                for (auto& tmp : buf) {
                    dst.write(tmp.get(), tmp.size());
                }
            });
            // A regular synced entry queues behind the oversized one, so it waits
            // for as long as the oversized one does.
            auto synced = log.add_mutation(uuid, 1, db::timeout_clock::now() + 60s, db::commitlog::force_sync::yes,
                    [](db::commitlog::output& dst) {
                dst.write("B", 1);
            });
            BOOST_REQUIRE(!large.available());
            BOOST_REQUIRE(!synced.available());
            co_await when_all_succeed(std::move(large), std::move(synced)).discard_result();
        }
    });
}

// An unsynced entry can be queued for memory units ahead of an oversized entry. It
// reaches a segment buffer only after the oversized entry has written the buffers
// out, and must not leave the oversized entry waiting for the sync timer.
SEASTAR_TEST_CASE(test_oversized_entry_does_not_wait_for_an_entry_queued_before_it) {
    commitlog::config cfg;

    constexpr uint64_t max_size_mb = 1;

    cfg.commitlog_segment_size_in_mb = max_size_mb;
    cfg.commitlog_total_space_in_mb = 8 * max_size_mb * this_smp_shard_count();
    cfg.commitlog_sync_period_in_ms = 3600 * 1000;
    cfg.allow_fragmented_entries = true;
    cfg.use_o_dsync = false;

    return cl_test(cfg, [](commitlog& log) -> future<> {
        auto uuid = make_table_id();

        const auto size = log.max_record_size() * 2;
        auto buf = fragmented_temporary_buffer::allocate_to_fit(size);
        auto add_oversized = [&] {
            // Far below the sync period.
            return log.add_mutation(uuid, size, db::timeout_clock::now() + 60s, db::commitlog::force_sync::no,
                    [&](db::commitlog::output& dst) {
                for (auto& tmp : buf) {
                    dst.write(tmp.get(), tmp.size());
                }
            });
        };

        // The first entry holds all units while it is written, so the others queue.
        auto first = add_oversized();
        auto small = log.add_mutation(uuid, 1, db::commitlog::force_sync::no, [](db::commitlog::output& dst) {
            dst.write("A", 1);
        });
        auto second = add_oversized();
        BOOST_REQUIRE(!small.available());

        auto h1 = co_await std::move(first);
        auto h2 = co_await std::move(small);
        auto h3 = co_await std::move(second);
    });
}

// Test SCYLLADB-4443
SEASTAR_TEST_CASE(test_commitlog_large_mutation_timeout) {
    commitlog::config cfg;

    constexpr uint64_t max_size_mb = 2;

    cfg.commitlog_segment_size_in_mb = max_size_mb;
    cfg.commitlog_total_space_in_mb = 4 * max_size_mb * this_smp_shard_count();
    cfg.allow_going_over_size_limit = false;
    cfg.allow_fragmented_entries = true;
    cfg.use_o_dsync = false; 

    return cl_test(cfg, [](commitlog& log) -> future<> {
        // How long the provoking allocation below is allowed to run before it
        // is abandoned. See its use site for why this cannot be tiny.
        constexpr auto provoke_timeout = 2s;

        auto uuid = make_table_id();
        {
            db::rp_set handles;
            auto size = log.max_record_size();
            size_t tot = 0;
            std::unordered_set<db::segment_id_type> segs;

            // Fill commitlog (partially) with normal allocations.
            for (;;) {
                auto h = co_await log.add_mutation(uuid, size, db::commitlog::force_sync::no, [&](db::commitlog::output& dst) {
                    for (size_t i = 0; i < size; ++i) {
                        dst.write("A", 1);
                    }
                });
                tot += size + log.sector_overhead(h.rp().base_id(), size);
                // count actual segments used, this deals with chunks etc.
                segs.emplace(h.rp().base_id());
                handles.put(std::move(h));
                if (segs.size() >= 3) { // we now hold to much/enough of space hostage
                    break;
                }
                BOOST_TEST_MESSAGE(fmt::format("Wrote {} ({}: {}) bytes", tot, size, segs));
            }

            BOOST_TEST_MESSAGE("Provoke timeout failure");

            // Now make a large allocation that is legal, but which cannot 
            // finish due to us holding available space. This will time out
            // regardless of how long we wait, since nothing frees space until
            // we drop the handles below.
            //
            // The timeout must however be comfortably longer than the setup an
            // oversized allocation does before it can block on a new segment:
            // it first waits for _all_ request controller units, which takes
            // ~100ms here (syncing the segments we just filled). If the timeout
            // expires during that wait, we never reach new_segment(), there is
            // no abandoned call to abandon, and the whitebox wait below can
            // never be satisfied. That is what made this test flaky in debug.
            BOOST_REQUIRE_THROW(
                size = 2 * max_size_mb * 1024 * 1024;
                auto h = co_await log.add_mutation(uuid, size, db::timeout_clock::now() + provoke_timeout, db::commitlog::force_sync::no, [&](db::commitlog::output& dst) {
                    for (size_t i = 0; i < size; ++i) {
                        dst.write("A", 1);
                    }
                });
            , timed_out_error);

            BOOST_TEST_MESSAGE("Release allocated space");

            utils::get_local_injector().enable("commitlog_new_segment");

            // Now clear out data we previously allocated
            log.discard_completed_segments(uuid, std::exchange(handles, {}));
            co_await log.delete_segments({}); // will sync the recycling
            // Get the segments we held deleted
            co_await log.wait_for_pending_deletes();

            // wait for whitebox message. Generous timeout: on success this
            // returns as soon as the abandoned new_segment() finishes.
            co_await utils::get_local_injector().inject("commitlog_new_segment", utils::wait_for_message{60s});

            BOOST_TEST_MESSAGE("Do large allocation with space available");
            // should work now. will time out otherwise.
            auto h = co_await log.add_mutation(uuid, size, db::timeout_clock::now() + 10s, db::commitlog::force_sync::no, [&](db::commitlog::output& dst) {
                for (size_t i = 0; i < size; ++i) {
                    dst.write("A", 1);
                }
            });

            // We release more than one segment. Ensure that timeouted new_segment et all maintain segment order.
            BOOST_TEST_MESSAGE("Ensure segment order");
            auto segments = log.get_active_segment_names() | std::views::transform([](auto& name) {
                return commitlog::descriptor(name);
            }) | std::ranges::to<std::vector>();

            BOOST_REQUIRE_GT(segments.size(), 1); 

            auto id = segments.front().id;
            for (auto& dd : segments | std::views::drop(1)) {
                BOOST_REQUIRE_GT(dd.id, id);
                id = dd.id;
            }

            BOOST_TEST_MESSAGE("Clean up");
            h = {};

            co_await log.force_new_active_segment();
            co_await log.wait_for_pending_deletes();
            auto n = log.get_num_active_segments();

            BOOST_REQUIRE_LE(n, 1);


        }
    });
}

SEASTAR_TEST_CASE(test_commitlog_broken_large_mutation_on_multiple_shards) {
    tmpdir tmp;
    commitlog::config cfg;

    constexpr uint64_t max_size_mb = 2;

    auto shard_count = this_smp().shard_count();
    BOOST_REQUIRE_GT(shard_count, 1);

    cfg.commit_log_location = tmp.path().string();
    cfg.commitlog_segment_size_in_mb = max_size_mb;
    cfg.commitlog_total_space_in_mb = 4 * max_size_mb * this_smp_shard_count();
    cfg.allow_going_over_size_limit = false;
    cfg.allow_fragmented_entries = true;
    cfg.use_o_dsync = false; 

    auto uuid = make_table_id();
    auto size = 2 * max_size_mb * 1024 * 1024;

    std::vector<std::unique_ptr<db::commitlog>> logs(shard_count);
    std::vector<rp_handle> handles(shard_count);

    co_await smp::invoke_on_all([&]() -> future<> {
        auto log = co_await commitlog::create_commitlog(cfg);
        auto h = co_await log.add_mutation(uuid, size, db::commitlog::force_sync::no, [&](db::commitlog::output& dst) {
            char c = '0' + this_shard_id();
            for (size_t i = 0; i < size; ++i) {
                dst.write(&c, 1);
            }
        });
        co_await log.force_new_active_segment();
        co_await log.sync_all_segments();
        // don't shut down. leave it unclean
        logs[this_shard_id()] = std::make_unique<db::commitlog>(std::move(log));
        handles[this_shard_id()] = std::move(h);
    });

    auto log = co_await commitlog::create_commitlog(cfg);
    auto files = co_await log.get_segments_to_replay();

    auto cmp = [](auto& d1, auto& d2) { return d1.id < d2.id; };
    std::set<commitlog::descriptor, decltype(cmp)> segments(files.begin(), files.end());

    BOOST_REQUIRE_GE(segments.size(), shard_count * 2);

    auto shard_to_wreck = shard_count - 1;

    // remove a segment holding the data for all but shard 0. this is equivalent to
    // actually corrupting the file, and much quicker. 
    do {
        auto rp = handles[shard_to_wreck].rp();
        auto i = std::find_if(segments.begin(), segments.end(), [&](auto& d) {
            return db::replay_position(d.id, 0).shard_id() == shard_to_wreck
                && rp.base_id() != d.id
                ;
        });
        if (i == segments.end()) {
            throw std::runtime_error(fmt::format("Could not find segments for shard {}", shard_to_wreck));
        }
        segments.erase(i);
    } while (--shard_to_wreck > 0);

    db::commitlog::replay_state rstate;
    size_t n_replays = 0;

    for (auto& d : segments) {
        db::replay_position rp(d.id, 0);
        co_await db::commitlog::read_log_file(rstate, d.filename(), d.filename_prefix, [&](db::commitlog::buffer_and_replay_position buf_rp) {
            auto&& [buf, rp] = buf_rp;
            BOOST_CHECK_EQUAL(rp.shard_id(), 0);
            BOOST_CHECK_EQUAL(buf.size_bytes(), size);
            auto in = buf.get_istream();
            for (size_t i = 0; i < size; ++i) {
                auto c = in.read<char>();
                BOOST_REQUIRE(c);
                BOOST_CHECK_EQUAL(c.value(), '0');
                if (c.value() != '0') {
                    break;
                }
            }
            ++n_replays;
            return make_ready_future<>();
        });
    }
    BOOST_CHECK_EQUAL(n_replays, 1);

    co_await log.shutdown();
    co_await smp::invoke_on_all([&]() -> future<> {
        handles[this_shard_id()] = {};
        co_await std::exchange(logs[this_shard_id()], {})->shutdown();
    });
}

// Fragment ids restart in every commitlog instance, so the fragments an earlier
// instance left on disk can have the id of an entry a later instance wrote. Here the
// first segment of the earlier entry is gone, as when it was deleted before a crash:
// its remaining fragments can never be put together. They must not be mixed with the
// later entry, which replay has to deliver whole. Reproduces SCYLLADB-6201.
SEASTAR_TEST_CASE(test_commitlog_replay_fragment_id_reused_by_a_later_instance) {
    commitlog::config cfg;

    constexpr uint64_t max_size_mb = 1;

    cfg.commitlog_segment_size_in_mb = max_size_mb;
    cfg.commitlog_total_space_in_mb = 16 * max_size_mb * this_smp_shard_count();
    cfg.allow_going_over_size_limit = false;
    cfg.allow_fragmented_entries = true;
    cfg.use_o_dsync = false;

    tmpdir tmp;
    cfg.commit_log_location = tmp.path().string();

    auto uuid = make_table_id();
    size_t size = 0;
    // Where each instance's entry starts. Each instance writes one fragmented entry,
    // its first, so both entries get the same fragment id.
    std::vector<replay_position> written;

    for (int instance = 0; instance < 2; ++instance) {
        auto log = co_await commitlog::create_commitlog(cfg);
        // Three times the largest record: more than a segment holds, so the entry has
        // fragments in at least two segments.
        size = log.max_record_size() * 3;
        const char fill = 'a' + instance;
        auto h = co_await log.add_mutation(uuid, size, db::commitlog::force_sync::no, [&](db::commitlog::output& dst) {
            for (size_t i = 0; i < size; ++i) {
                dst.write(&fill, 1);
            }
        });
        written.push_back(h.release()); // no freeing for you

        co_await log.sync_all_segments();
        // as if we crashed -> segments left on disk
        co_await log.release();
        co_await log.shutdown();
    }

    // new log, for replay.
    auto log = co_await commitlog::create_commitlog(cfg);
    auto replay_set = co_await log.get_segments_to_replay();

    // A shard's segments are replayed in the order they were written, which is id order.
    auto cmp = [](auto& d1, auto& d2) { return d1.id < d2.id; };
    std::set<commitlog::descriptor, decltype(cmp)> segments(replay_set.begin(), replay_set.end());

    auto first_segment = std::find_if(segments.begin(), segments.end(), [&](auto& d) {
        return d.id == written[0].id;
    });
    BOOST_REQUIRE(first_segment != segments.end());
    segments.erase(first_segment);

    commitlog::replay_state state;
    size_t n_replays = 0;

    for (auto& d : segments) {
        try {
            co_await commitlog::read_log_file(state, d.filename(), d.filename_prefix, [&](commitlog::buffer_and_replay_position buf_rp) {
                auto&& [buf, rp] = buf_rp;
                BOOST_CHECK_EQUAL(rp, written[1]);
                BOOST_CHECK_EQUAL(buf.size_bytes(), size);
                auto in = buf.get_istream();
                for (size_t i = 0; i < size; ++i) {
                    auto c = in.read<char>();
                    BOOST_REQUIRE(c);
                    if (c.value() != 'b') {
                        BOOST_CHECK_EQUAL(c.value(), 'b');
                        break;
                    }
                }
                ++n_replays;
                return make_ready_future<>();
            });
        } catch (commitlog::segment_truncation&) {
            // The segments were abandoned, not closed. The count below tells whether
            // the entry was read.
        }
    }
    BOOST_CHECK_EQUAL(n_replays, 1);

    co_await log.shutdown();
    co_await log.clear();
}

// last_written_position() is the end of the newest entry added on this shard: the
// entries added so far are at or below it, and the ones added later are above it. Tablet
// cleanup records it as the position up to which commitlog replay skips what the cleaned
// tablet wrote.
SEASTAR_TEST_CASE(test_commitlog_last_written_position) {
    return cl_test([](commitlog& log) -> future<> {
        BOOST_CHECK(!log.last_written_position().valid());

        auto uuid = make_table_id();
        const sstring tmp = "hej bubba cow";
        replay_position previous;
        for (int i = 0; i < 3; ++i) {
            auto h = co_await log.add_mutation(uuid, tmp.size(), db::commitlog::force_sync::no, [&tmp](db::commitlog::output& dst) {
                dst.write(tmp.data(), tmp.size());
            });
            BOOST_CHECK(h.rp().valid());
            BOOST_CHECK_GT(h.rp(), previous);
            BOOST_CHECK_GE(log.last_written_position(), h.rp());
            previous = log.last_written_position();
        }

        // The position follows the entries into a new segment.
        co_await log.force_new_active_segment();
        auto h = co_await log.add_mutation(uuid, tmp.size(), db::commitlog::force_sync::no, [&tmp](db::commitlog::output& dst) {
            dst.write(tmp.data(), tmp.size());
        });
        BOOST_CHECK_GE(log.last_written_position(), h.rp());
        BOOST_CHECK_GT(h.rp().id, previous.id);
    });
}

// cut_position() separates the entries added before it from those added after it,
// also before anything was added in this run. After never_reuse_ids(), this is so
// also after a restart with a clock that was set back.
SEASTAR_TEST_CASE(test_commitlog_cut_position) {
    tmpdir tmp;
    commitlog::config cfg;
    cfg.metrics_category_name = "commitlog";
    cfg.commit_log_location = tmp.path().string();
    cfg.commitlog_segment_size_in_mb = 1;
    cfg.base_segment_id = 1000;
    auto add = [] (commitlog& log) {
        return log.add_mutation(make_table_id(), 1, db::commitlog::force_sync::no, [] (db::commitlog::output& dst) {
            dst.write("a", 1);
        });
    };
    // Runs f in a new run of the commitlog, that begins with no segment files.
    auto run = [&] (noncopyable_function<future<> (commitlog&)> f) -> future<> {
        auto log = co_await commitlog::create_commitlog(cfg);
        std::exception_ptr ex;
        try {
            co_await f(log);
        } catch (...) {
            ex = std::current_exception();
        }
        co_await log.shutdown();
        co_await log.clear();
        if (ex) {
            std::rethrow_exception(ex);
        }
    };
    replay_position last;
    co_await run([&] (commitlog& log) -> future<> {
        const auto first_cut = log.cut_position();
        BOOST_CHECK_EQUAL(first_cut.shard_id(), this_shard_id());
        auto h1 = co_await add(log);
        BOOST_CHECK_GT(h1.rp(), first_cut);
        co_await log.force_new_active_segment();
        auto h2 = co_await add(log);
        const auto cut = log.cut_position();
        BOOST_CHECK_LE(h2.rp(), cut);
        auto h3 = co_await add(log);
        BOOST_CHECK_GT(h3.rp(), cut);
        last = h3.rp();
    });
    // The clock was set back.
    cfg.base_segment_id = 10;
    // The number of segments that each run creates after never_reuse_ids(). They
    // must not be reused either, also when there are many of them.
    bool reserved = false;
    for (int segments : {0, 3, 150, 0}) {
        co_await run([&] (commitlog& log) -> future<> {
            if (std::exchange(reserved, true)) {
                BOOST_CHECK_GT(log.cut_position(), last);
            }
            co_await log.never_reuse_ids();
            // Calling it again changes nothing.
            co_await log.never_reuse_ids();
            for (int i = 0; i <= segments; ++i) {
                const auto cut = log.cut_position();
                auto h = co_await add(log);
                BOOST_CHECK_GT(h.rp(), cut);
                last = h.rp();
                co_await log.force_new_active_segment();
            }
            // Only one file is left for each shard.
            BOOST_CHECK_EQUAL(std::ranges::distance(std::filesystem::directory_iterator(std::string(log.archive_directory()))), 1);
        });
    }
}

// An entry spread over several segments reports the position of its first fragment,
// while last_written_position() is in the segment of its last one, so that everything
// the entry wrote is at or below it.
SEASTAR_TEST_CASE(test_commitlog_last_written_position_of_a_fragmented_entry) {
    commitlog::config cfg;

    constexpr uint64_t max_size_mb = 1;

    cfg.commitlog_segment_size_in_mb = max_size_mb;
    cfg.commitlog_total_space_in_mb = 16 * max_size_mb * this_smp_shard_count();
    cfg.allow_going_over_size_limit = false;
    cfg.allow_fragmented_entries = true;
    cfg.use_o_dsync = false;

    return cl_test(cfg, [](commitlog& log) -> future<> {
        auto uuid = make_table_id();
        // Three times the largest record: more than a segment holds, so the last
        // fragment is in a later segment than the first.
        auto size = log.max_record_size() * 3;
        auto h = co_await log.add_mutation(uuid, size, db::commitlog::force_sync::no, [size](db::commitlog::output& dst) {
            for (size_t i = 0; i < size; ++i) {
                dst.write("A", 1);
            }
        });
        BOOST_CHECK_GT(log.last_written_position().id, h.rp().id);
    });
}

namespace {

// Reads the commitlog as an archiver does: each call to read_new() reads the
// part of every segment that was synced since the previous call.
class synced_reader {
    commitlog& _log;
    std::map<segment_id_type, uint64_t> _read;
public:
    // What was read: the position and the contents of each entry, in order.
    std::vector<std::pair<replay_position, std::string>> entries;

    explicit synced_reader(commitlog& log) : _log(log) {}

    future<> read_new() {
        // An entry never has parts in the results of two calls, so nothing in
        // the state is needed for the next one.
        commitlog::replay_state state;
        for (auto& s : _log.synced_segments()) {
            auto& read = _read[s.id];
            BOOST_REQUIRE_LE(read, s.synced_size);
            if (read == s.synced_size) {
                continue;
            }
            co_await commitlog::read_log_file_range(state, s.path, commitlog::descriptor::FILENAME_PREFIX,
                    [this] (commitlog::buffer_and_replay_position entry) -> future<> {
                std::string data;
                for (auto& frag : entry.buffer) {
                    data.append(frag.get(), frag.size());
                }
                // Check that a new entry is never before one that was already
                // read, not even in another segment.
                BOOST_REQUIRE(entries.empty() || entries.back().first < entry.position);
                entries.emplace_back(entry.position, std::move(data));
                co_return;
            }, read, s.synced_size);
            read = s.synced_size;
        }
    }
};

// The contents of the i'th entry.
std::string entry_data(int i, size_t size) {
    auto s = fmt::format("{}-", i);
    std::string ret;
    ret.reserve(size + s.size());
    while (ret.size() < size) {
        ret += s;
    }
    ret.resize(size);
    return ret;
}

future<rp_handle> add_data(commitlog& log, table_id id, const std::string& data, commitlog::force_sync sync = commitlog::force_sync::no,
        db::timeout_clock::time_point timeout = db::timeout_clock::time_point::max()) {
    return log.add_mutation(id, data.size(), timeout, sync, [&data] (commitlog::output& dst) {
        dst.write(data.data(), data.size());
    });
}

// Checks that every entry is read exactly once, by a reader that follows the
// writer, whether the segments are new files or recycled ones.
future<> test_read_synced_ranges(bool use_o_dsync) {
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    // Small enough that the commitlog has to recycle files.
    cfg.commitlog_total_space_in_mb = 4 * this_smp_shard_count();
    cfg.allow_going_over_size_limit = false;
    // Only the calls below sync.
    cfg.commitlog_sync_period_in_ms = 1000'000;
    cfg.use_o_dsync = use_o_dsync;

    return cl_test(cfg, [] (commitlog& log) -> future<> {
        const auto uuid = make_table_id();
        synced_reader reader(log);
        std::vector<std::string> written;
        std::map<segment_id_type, rp_set> handles;
        // The files are kept open so that the inode number of a deleted file
        // isn't used again. So if it is seen again, the file was recycled.
        std::map<uint64_t, file> files;
        bool recycled = false;

        for (int i = 0; i < 1000; ++i) {
            // Of various sizes, below and above a sector and a buffer.
            const auto data = entry_data(i, i % 100 ? 1 + i * 7 : 200'000);
            auto h = co_await add_data(log, uuid, data);
            const auto id = h.rp().id;
            written.push_back(data);
            const bool new_segment = handles[id].empty();
            handles[id].put(std::move(h));
            if (i % 10 && !new_segment) {
                continue;
            }

            // The last entry isn't synced yet, so it isn't read.
            co_await reader.read_new();
            BOOST_REQUIRE_LT(reader.entries.size(), written.size());

            // Read while another entry is written to the disk.
            co_await log.sync_all_segments();
            auto another = add_data(log, uuid, data, commitlog::force_sync::yes);
            co_await reader.read_new();
            BOOST_REQUIRE_GE(reader.entries.size(), written.size());
            auto another_h = co_await std::move(another);
            written.push_back(data);
            handles[another_h.rp().id].put(std::move(another_h));
            co_await reader.read_new();
            BOOST_REQUIRE_EQUAL(reader.entries.size(), written.size());

            if (new_segment) {
                auto path = log.synced_segments().back().path;
                const auto inode = (co_await file_stat(path)).inode_number;
                if (files.contains(inode)) {
                    recycled = true;
                } else {
                    files.emplace(inode, co_await open_file_dma(path, open_flags::ro));
                }
                // Read the previous segments to the end, and release them so
                // that they are recycled.
                co_await log.sync_all_segments();
                co_await reader.read_new();
                while (handles.size() > 1) {
                    log.discard_completed_segments(uuid, handles.begin()->second);
                    handles.erase(handles.begin());
                }
                co_await log.wait_for_pending_deletes();
            }
        }
        for (auto& [inode, f] : files) {
            co_await f.close();
        }
        BOOST_REQUIRE(recycled);

        co_await log.sync_all_segments();
        co_await reader.read_new();
        BOOST_REQUIRE_EQUAL(reader.entries.size(), written.size());
        for (size_t i = 0; i < written.size(); ++i) {
            BOOST_REQUIRE(reader.entries[i].second == written[i]);
        }
    });
}

} // anonymous namespace

SEASTAR_TEST_CASE(test_commitlog_read_synced_ranges) {
    return test_read_synced_ranges(false);
}

SEASTAR_TEST_CASE(test_commitlog_read_synced_ranges_odsync) {
    return test_read_synced_ranges(true);
}

// Check that reading a synced range of a file that isn't the right segment is
// an error, and doesn't look as if nothing was written there.
SEASTAR_TEST_CASE(test_commitlog_read_synced_range_wrong_header) {
    // The test reads the whole file to memory.
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    return cl_test(cfg, [] (commitlog& log) -> future<> {
        auto h = co_await add_data(log, make_table_id(), entry_data(1, 100), commitlog::force_sync::yes);
        const auto segment = log.synced_segments().front();
        const auto contents = co_await seastar::util::read_entire_file_contiguous(std::filesystem::path(segment.path));
        // The file has the ID of the segment in bytes 8 to 15. When all the
        // header is zeros, this is a new file that wasn't written yet.
        for (const size_t size : {8, 24}) {
            auto changed = contents;
            std::fill_n(changed.begin() + (size == 8 ? 8 : 0), size, 0);
            tmpdir dir;
            const auto path = (dir.path() / std::filesystem::path(segment.path).filename()).native();
            auto out = co_await make_file_output_stream(co_await open_file_dma(path, open_flags::wo | open_flags::create));
            co_await out.write(changed);
            co_await out.close();
            bool failed = false;
            try {
                co_await commitlog::read_log_file_range({}, path, commitlog::descriptor::FILENAME_PREFIX,
                        [] (commitlog::buffer_and_replay_position) { return make_ready_future<>(); }, 0, segment.synced_size);
            } catch (const commitlog::segment_error&) {
                failed = true;
            }
            BOOST_REQUIRE(failed);
        }
    });
}

// Check that when an entry in a new segment is synced before the end of the
// previous segment, it isn't read before it.
SEASTAR_TEST_CASE(test_commitlog_read_synced_ranges_in_order) {
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    cfg.commitlog_total_space_in_mb = 8 * this_smp_shard_count();
    cfg.commitlog_sync_period_in_ms = 1000'000;
    cfg.use_o_dsync = false;

    return cl_test(cfg, [] (commitlog& log) -> future<> {
        const auto uuid = make_table_id();
        synced_reader reader(log);
        const auto large = entry_data(1, 100'000);
        const auto small = entry_data(2, 100);
        size_t written = 0;
        for (int i = 0; i < 50; ++i) {
            rp_set handles;
            // Fill a segment without syncing it. The entry that doesn't fit in
            // it begins another one, while the first is written in the
            // background.
            segment_id_type first = 0;
            while (true) {
                auto h = co_await add_data(log, uuid, large);
                ++written;
                const auto id = h.rp().id;
                handles.put(std::move(h));
                if (!first) {
                    first = id;
                } else if (id != first) {
                    break;
                }
            }
            // The order is checked by the reader.
            auto synced = add_data(log, uuid, small, commitlog::force_sync::yes);
            ++written;
            while (!synced.available()) {
                co_await reader.read_new();
                co_await coroutine::maybe_yield();
            }
            handles.put(co_await std::move(synced));
            co_await reader.read_new();

            // Check that after sync_all_segments() everything is read.
            co_await log.sync_all_segments();
            co_await reader.read_new();
            BOOST_REQUIRE_EQUAL(reader.entries.size(), written);
            reader.entries.erase(reader.entries.begin(), reader.entries.end() - 1);
            written = 1;
            log.discard_completed_segments(uuid, handles);
            co_await log.wait_for_pending_deletes();
        }
    });
}

// Check that an entry which is spread over several segments isn't in their
// synced part until all of it is written, and is then read once. If it fails,
// it is never in the synced part, and the entries written over it are read.
SEASTAR_TEST_CASE(test_commitlog_read_synced_ranges_of_a_fragmented_entry) {
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    cfg.commitlog_total_space_in_mb = 8 * this_smp_shard_count();
    cfg.allow_going_over_size_limit = false;
    cfg.allow_fragmented_entries = true;
    cfg.commitlog_sync_period_in_ms = 10;
    cfg.use_o_dsync = false;

    return cl_test(cfg, [] (commitlog& log) -> future<> {
        const auto uuid = make_table_id();
        synced_reader reader(log);
        const auto small = entry_data(1, 1000);
        const auto large = entry_data(2, 10 * log.max_record_size());

        // Dirty segments take most of the space, so only a part of the large
        // entry can be written, and then it waits for space and times out.
        rp_set handles;
        for (int i = 0; i < 5; ++i) {
            co_await log.force_new_active_segment();
            handles.put(co_await add_data(log, uuid, small, commitlog::force_sync::yes));
        }
        co_await reader.read_new();
        BOOST_REQUIRE_EQUAL(reader.entries.size(), 5);

        const auto written_before = log.get_flush_count();
        auto failing = add_data(log, uuid, large, commitlog::force_sync::no, db::timeout_clock::now() + 1s);
        bool synced_a_part = false;
        while (!failing.available()) {
            synced_a_part |= log.get_flush_count() > written_before;
            for (auto& s : log.synced_segments()) {
                BOOST_REQUIRE_LE(s.id, log.last_written_position().id);
            }
            co_await reader.read_new();
            co_await seastar::sleep(1ms);
        }
        BOOST_REQUIRE_THROW(failing.get(), timed_out_error);
        BOOST_REQUIRE(synced_a_part);
        co_await reader.read_new();
        BOOST_REQUIRE_EQUAL(reader.entries.size(), 5);


        // Check that an entry written over the failed one is read.
        const auto failed_at = log.last_written_position().id;
        const auto other = entry_data(3, 2000);
        handles.put(co_await add_data(log, uuid, other, commitlog::force_sync::yes));
        co_await reader.read_new();
        BOOST_REQUIRE_EQUAL(reader.entries.size(), 6);
        BOOST_REQUIRE_LE(reader.entries[5].first.id, failed_at);
        BOOST_REQUIRE(reader.entries[5].second == other);

        // Free the space, and check that the large entry is now read.
        co_await log.force_new_active_segment();
        log.discard_completed_segments(uuid, std::exchange(handles, {}));
        co_await log.wait_for_pending_deletes();
        handles.put(co_await add_data(log, uuid, large, commitlog::force_sync::no, db::timeout_clock::now() + 10s));
        handles.put(co_await add_data(log, uuid, small, commitlog::force_sync::yes));
        co_await log.sync_all_segments();
        co_await reader.read_new();
        BOOST_REQUIRE_EQUAL(reader.entries.size(), 8);
        BOOST_REQUIRE(reader.entries[6].second == large);
        BOOST_REQUIRE(reader.entries[7].second == small);
    });
}

// Test for #24346. Writing last entry, of last chunk at exactly segment EOF boundary
SEASTAR_TEST_CASE(test_segment_end_on_entry_end) {
    static auto replay_segment = [] (sstring path) -> future<> {
        co_await db::commitlog::read_log_file(path, db::commitlog::descriptor::FILENAME_PREFIX, [](db::commitlog::buffer_and_replay_position buf_rp) -> future<> {
            auto&& [buf, rp] = buf_rp;
            auto linearization_buffer = bytes_ostream();
            auto in = buf.get_istream();
            auto str = to_string_view(in.read_bytes_view(buf.size_bytes(), linearization_buffer).value());
            BOOST_CHECK_LE(str.size(), 512);
            BOOST_CHECK_EQUAL(str, std::string(str.size(), '1'));
            co_return;
        });
    };

    constexpr size_t file_size_in_mb = 1;
    constexpr size_t file_size = 1024*1024;

    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = file_size_in_mb;
    return cl_test(cfg, [](commitlog& log) -> future<> {
        rp_set set;
        auto uuid = make_table_id();

        // write small entries until we reach the guaranteed last sector of the segment
        for (;;) {
            size_t size = 64;
            auto h = co_await log.add_mutation(uuid, size, db::commitlog::force_sync::no, [&](db::commitlog::output& dst) {
                dst.fill('1', size);
            });

            auto rp = h.rp();
            set.put(std::move(h));

            auto rem = file_size - rp.pos;
            if (rem < 512) {
                // Sector will be 512 or larger, so we now we are now at the end stretch, and can calculate the 
                // size to write to reach exact EOF.
                // Adjust for size written, entry overhead (of prev and next) and sector overhead.
                size = rem - 2*2*sizeof(uint32_t) /*entry overhead*/ - 3*sizeof(uint32_t) /* sector overhead */ - size;

                auto h = co_await log.add_mutation(uuid, size, db::commitlog::force_sync::no, [&](db::commitlog::output& dst) {
                    dst.fill('1', size);
                });

                auto new_rp = h.rp();
                set.put(std::move(h));

                BOOST_CHECK_EQUAL(rp.id, new_rp.id);
                break;
            }
        }

        // Now get us our segment and replay.
        auto segments = log.get_active_segment_names();
        BOOST_REQUIRE(segments.size() >= 1);

        auto ids = set.usage() | std::views::keys | std::ranges::to<std::vector>();
        std::sort(ids.begin(), ids.end());
        auto id = ids.front();
        auto i = std::find_if(segments.begin(), segments.end(), [id](sstring filename) {
            commitlog::descriptor desc(filename, db::commitlog::descriptor::FILENAME_PREFIX);
            return desc.id == id;
        });
        if (i == segments.end()) {
            throw std::runtime_error("Did not find expected log file");
        }
        sstring segment_path = *i;

        co_await log.sync_all_segments();
        // Without the fix, this will throw.
        co_await replay_segment(segment_path);
    });
}

// Verify that commitlog segments are replayed in ascending segment ID
// order within each shard. The replayer distributes segments by shard and
// iterates them per-shard; this test captures the "Replaying" debug log
// messages and checks that segment IDs appear in strictly ascending order.
//
SEASTAR_TEST_CASE(test_commitlog_replay_segment_order) {
    return do_with_cql_env_thread([](cql_test_env& env) {
        env.execute_cql("create table t (pk text primary key, v text)").get();

        auto& db = env.local_db();
        auto& table = db.find_column_family("ks", "t");
        auto& cl = *table.commitlog();
        auto s = table.schema();

        // Write a mutation and force a new segment, repeat several
        // times to produce multiple segments on the current shard.
        // Keep rp_handles alive so segments are not recycled.
        constexpr int num_segments = 4;
        auto uuid = s->id();
        sstring tmp = "test mutation data";
        std::vector<rp_handle> handles;
        for (int i = 0; i < num_segments; ++i) {
            auto h = cl.add_mutation(uuid, tmp.size(), db::commitlog::force_sync::yes, [&tmp](db::commitlog::output& dst) {
                           dst.write(tmp.data(), tmp.size());
                       }).get();
            handles.push_back(std::move(h));
            cl.force_new_active_segment().get();
        }

        cl.sync_all_segments().get();
        auto paths = cl.get_active_segment_names();
        BOOST_REQUIRE_GE(paths.size(), num_segments);

        // Enable debug logging for the replayer and capture output.
        auto prev_level = logging::logger_registry().get_logger_level("commitlog_replayer");
        logging::logger_registry().set_logger_level("commitlog_replayer", logging::log_level::debug);

        std::ostringstream captured;
        seastar::logger::set_ostream(captured);

        auto rp = db::commitlog_replayer::create_replayer(env.db(), env.get_system_keyspace()).get();
        rp.recover(paths, db::commitlog::descriptor::FILENAME_PREFIX).get();

        // Restore logger state.
        seastar::logger::set_ostream(std::cerr);
        logging::logger_registry().set_logger_level("commitlog_replayer", prev_level);

        // Parse captured log lines for per-segment "Replaying <path>"
        // debug messages and extract segment IDs.
        auto log_output = captured.str();
        std::vector<segment_id_type> replayed_ids;
        std::regex re(R"(DEBUG.*Replaying (\S+))");
        std::sregex_iterator it(log_output.begin(), log_output.end(), re);
        std::sregex_iterator end;
        for (; it != end; ++it) {
            auto fname = (*it)[1].str();
            commitlog::descriptor desc(fname, db::commitlog::descriptor::FILENAME_PREFIX);
            replayed_ids.push_back(desc.id);
        }

        BOOST_REQUIRE_GE(replayed_ids.size(), num_segments);

        // Check strictly ascending order.
        for (size_t i = 1; i < replayed_ids.size(); ++i) {
            BOOST_CHECK_GT(replayed_ids[i], replayed_ids[i - 1]);
        }
    });
}

// Helper: verify column mapping is included in the first entry for a schema
// version within a chunk, and omitted in subsequent entries.
// `use_variant_format`: if true, use variant entry format with descriptor_tag;
//                        if false, use legacy/non-variant format.
static future<> do_test_schema_mapping_included_when_unknown(bool use_variant_format) {
    commitlog::config cfg;
    cfg.metrics_category_name = "commitlog";
    if (use_variant_format) {
        cfg.descriptor_tag = "variant";
    }

    return cl_test(cfg, [use_variant_format](commitlog& log) {
        return seastar::async([&, use_variant_format] {
            random_mutation_generator gen(random_mutation_generator::generate_counters(false));
            auto s = gen.schema();

            constexpr int n = 3;
            utils::chunked_vector<frozen_mutation> mutations;
            utils::chunked_vector<commitlog_mutation_entry_writer> writers;

            for (int i = 0; i < n; ++i) {
                mutations.emplace_back(freeze(gen(1).front()));
                writers.emplace_back(s, mutations.back(), commitlog::force_sync::no);
            }

            auto handles = log.add_entries(std::move(writers), db::timeout_clock::now() + 60s).get();
            std::vector<replay_position> rps;
            for (auto& h : handles) {
                rps.emplace_back(h.rp());
            }

            log.sync_all_segments().get();

            auto segments = log.get_active_segment_names();
            BOOST_REQUIRE(!segments.empty());

            size_t entry_idx = 0;
            for (auto& seg : segments) {
                db::commitlog::read_log_file(seg, db::commitlog::descriptor::FILENAME_PREFIX, [&](db::commitlog::buffer_and_replay_position buf_rp) {
                    auto it = std::find(rps.begin(), rps.end(), buf_rp.position);
                    if (it == rps.end()) {
                        return make_ready_future<>();
                    }

                    std::optional<column_mapping> mapping;
                    if (use_variant_format) {
                        commitlog_entry_reader cer(buf_rp.buffer, detail::commitlog_entry_serialization_format::variant);
                        BOOST_REQUIRE(std::holds_alternative<mutation_entry>(cer.entry().item));
                        mapping = std::get<mutation_entry>(cer.entry().item).mapping();
                    } else {
                        commitlog_mutation_entry_reader cer(buf_rp.buffer);
                        mapping = cer.get_column_mapping();
                    }

                    if (entry_idx == 0) {
                        BOOST_CHECK_MESSAGE(mapping.has_value(),
                            "First entry should include column mapping");
                    } else {
                        BOOST_CHECK_MESSAGE(!mapping.has_value(),
                            fmt::format("Entry {} should not include column mapping", entry_idx));
                    }
                    ++entry_idx;
                    return make_ready_future<>();
                }).get();
            }
            BOOST_CHECK_EQUAL(entry_idx, size_t(n));
        });
    });
}

// Helper: verify that after a sync boundary the column mapping is re-included.
static future<> do_test_schema_mapping_reincluded_after_sync(bool use_variant_format) {
    commitlog::config cfg;
    cfg.metrics_category_name = "commitlog";
    if (use_variant_format) {
        cfg.descriptor_tag = "variant";
    }

    return cl_test(cfg, [use_variant_format](commitlog& log) {
        return seastar::async([&, use_variant_format] {
            random_mutation_generator gen(random_mutation_generator::generate_counters(false));
            auto s = gen.schema();

            // First batch: 2 entries.
            utils::chunked_vector<frozen_mutation> mutations1;
            utils::chunked_vector<commitlog_mutation_entry_writer> writers1;
            for (int i = 0; i < 2; ++i) {
                mutations1.emplace_back(freeze(gen(1).front()));
                writers1.emplace_back(s, mutations1.back(), commitlog::force_sync::no);
            }
            auto handles1 = log.add_entries(std::move(writers1), db::timeout_clock::now() + 60s).get();

            log.sync_all_segments().get();

            // Second batch: 2 entries after sync boundary.
            utils::chunked_vector<frozen_mutation> mutations2;
            utils::chunked_vector<commitlog_mutation_entry_writer> writers2;
            for (int i = 0; i < 2; ++i) {
                mutations2.emplace_back(freeze(gen(1).front()));
                writers2.emplace_back(s, mutations2.back(), commitlog::force_sync::no);
            }
            auto handles2 = log.add_entries(std::move(writers2), db::timeout_clock::now() + 60s).get();

            log.sync_all_segments().get();

            std::vector<replay_position> rps;
            for (auto& h : handles1) { rps.emplace_back(h.rp()); }
            for (auto& h : handles2) { rps.emplace_back(h.rp()); }

            auto segments = log.get_active_segment_names();
            BOOST_REQUIRE(!segments.empty());

            std::vector<bool> has_mapping;
            for (auto& seg : segments) {
                db::commitlog::read_log_file(seg, db::commitlog::descriptor::FILENAME_PREFIX, [&](db::commitlog::buffer_and_replay_position buf_rp) {
                    auto it = std::find(rps.begin(), rps.end(), buf_rp.position);
                    if (it == rps.end()) {
                        return make_ready_future<>();
                    }

                    if (use_variant_format) {
                        commitlog_entry_reader cer(buf_rp.buffer, detail::commitlog_entry_serialization_format::variant);
                        BOOST_REQUIRE(std::holds_alternative<mutation_entry>(cer.entry().item));
                        has_mapping.push_back(std::get<mutation_entry>(cer.entry().item).mapping().has_value());
                    } else {
                        commitlog_mutation_entry_reader cer(buf_rp.buffer);
                        has_mapping.push_back(cer.get_column_mapping().has_value());
                    }
                    return make_ready_future<>();
                }).get();
            }

            BOOST_REQUIRE_EQUAL(has_mapping.size(), 4u);
            BOOST_CHECK_MESSAGE(has_mapping[0], "First entry in batch 1 should include column mapping");
            BOOST_CHECK_MESSAGE(!has_mapping[1], "Second entry in batch 1 should not include column mapping");
            BOOST_CHECK_MESSAGE(has_mapping[2], "First entry in batch 2 should re-include column mapping");
            BOOST_CHECK_MESSAGE(!has_mapping[3], "Second entry in batch 2 should not include column mapping");
        });
    });
}

SEASTAR_TEST_CASE(test_commitlog_mutation_entry_schema_mapping_included_when_unknown) {
    return do_test_schema_mapping_included_when_unknown(false);
}

SEASTAR_TEST_CASE(test_commitlog_mutation_entry_schema_mapping_reincluded_after_sync) {
    return do_test_schema_mapping_reincluded_after_sync(false);
}

SEASTAR_TEST_CASE(test_commitlog_schema_mapping_included_when_unknown) {
    return do_test_schema_mapping_included_when_unknown(true);
}

SEASTAR_TEST_CASE(test_commitlog_schema_mapping_reincluded_after_sync) {
    return do_test_schema_mapping_reincluded_after_sync(true);
}

SEASTAR_TEST_CASE(test_descriptor_parse_standard_format) {
    // Standard format without tag: CommitLog-<ver>-<id>.log
    using descriptor = db::commitlog::descriptor;

    // Standard format without tag: CommitLog-4-12345.log
    {
        descriptor d("CommitLog-4-12345.log");
        BOOST_CHECK_EQUAL(d.id, 12345);
        BOOST_CHECK_EQUAL(d.ver, 4);
        BOOST_CHECK_EQUAL(d.descriptor_tag, "");
    }

    // Older version
    {
        descriptor d("CommitLog-2-99999.log");
        BOOST_CHECK_EQUAL(d.id, 99999);
        BOOST_CHECK_EQUAL(d.ver, 2);
        BOOST_CHECK_EQUAL(d.descriptor_tag, "");
    }

    // With full path
    {
        descriptor d("/var/lib/scylla/commitlog/CommitLog-4-67890.log");
        BOOST_CHECK_EQUAL(d.id, 67890);
        BOOST_CHECK_EQUAL(d.ver, 4);
        BOOST_CHECK_EQUAL(d.descriptor_tag, "");
    }

    return make_ready_future<>();
}

SEASTAR_TEST_CASE(test_descriptor_parse_tagged_format) {
    using descriptor = db::commitlog::descriptor;

    // Tagged format: CommitLog-4-12345.variant.log
    {
        descriptor d("CommitLog-4-12345.variant.log");
        BOOST_CHECK_EQUAL(d.id, 12345);
        BOOST_CHECK_EQUAL(d.ver, 4);
        BOOST_CHECK_EQUAL(d.descriptor_tag, "variant");
    }

    // Different tag
    {
        descriptor d("CommitLog-4-12345.custom.log");
        BOOST_CHECK_EQUAL(d.id, 12345);
        BOOST_CHECK_EQUAL(d.ver, 4);
        BOOST_CHECK_EQUAL(d.descriptor_tag, "custom");
    }

    // Tagged with full path
    {
        descriptor d("/var/lib/scylla/commitlog/CommitLog-4-67890.variant.log");
        BOOST_CHECK_EQUAL(d.id, 67890);
        BOOST_CHECK_EQUAL(d.ver, 4);
        BOOST_CHECK_EQUAL(d.descriptor_tag, "variant");
    }

    return make_ready_future<>();
}

SEASTAR_TEST_CASE(test_descriptor_parse_recycled_format) {
    using descriptor = db::commitlog::descriptor;

    // Recycled without tag
    {
        descriptor d("Recycled-CommitLog-4-12345.log");
        BOOST_CHECK_EQUAL(d.id, 12345);
        BOOST_CHECK_EQUAL(d.ver, 4);
        BOOST_CHECK_EQUAL(d.descriptor_tag, "");
    }

    // Recycled with tag
    {
        descriptor d("Recycled-CommitLog-4-12345.variant.log");
        BOOST_CHECK_EQUAL(d.id, 12345);
        BOOST_CHECK_EQUAL(d.ver, 4);
        BOOST_CHECK_EQUAL(d.descriptor_tag, "variant");
    }

    return make_ready_future<>();
}

SEASTAR_TEST_CASE(test_descriptor_parse_invalid_format) {
    using descriptor = db::commitlog::descriptor;

    // Missing .log extension
    BOOST_CHECK_THROW(descriptor("CommitLog-4-12345"), std::domain_error);

    // Wrong prefix
    BOOST_CHECK_THROW(descriptor("WrongPrefix-4-12345.log"), std::domain_error);

    // Numeric tag (tags must be alphabetic)
    BOOST_CHECK_THROW(descriptor("CommitLog-4-12345.123.log"), std::domain_error);

    return make_ready_future<>();
}

SEASTAR_TEST_CASE(test_descriptor_filename_generation) {
    using descriptor = db::commitlog::descriptor;

    // Without tag
    {
        descriptor d(12345, descriptor::FILENAME_PREFIX, 4, {}, {});
        BOOST_CHECK_EQUAL(d.filename(), "CommitLog-4-12345.log");
    }

    // With tag
    {
        descriptor d(12345, descriptor::FILENAME_PREFIX, 4, {}, "variant");
        BOOST_CHECK_EQUAL(d.filename(), "CommitLog-4-12345.variant.log");
    }

    return make_ready_future<>();
}

SEASTAR_TEST_CASE(test_descriptor_roundtrip) {
    using descriptor = db::commitlog::descriptor;

    // Generate filename with tag, parse it back
    {
        descriptor d1(12345, descriptor::FILENAME_PREFIX, 4, {}, "variant");
        auto fname = d1.filename();
        auto d2 = descriptor(std::string(fname));
        BOOST_CHECK_EQUAL(d2.id, 12345);
        BOOST_CHECK_EQUAL(d2.ver, 4);
        BOOST_CHECK_EQUAL(d2.descriptor_tag, "variant");
    }

    // Generate filename without tag, parse it back
    {
        descriptor d1(67890, descriptor::FILENAME_PREFIX, 4, {}, {});
        auto fname = d1.filename();
        auto d2 = descriptor(std::string(fname));
        BOOST_CHECK_EQUAL(d2.id, 67890);
        BOOST_CHECK_EQUAL(d2.ver, 4);
        BOOST_CHECK_EQUAL(d2.descriptor_tag, "");
    }

    return make_ready_future<>();
}

#ifdef SCYLLA_ENABLE_ERROR_INJECTION

SEASTAR_TEST_CASE(test_oversized_entry_forced_sync_retry) {
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    cfg.commitlog_total_space_in_mb = 512 * this_smp_shard_count();
    cfg.commitlog_sync_period_in_ms = 5;
    cfg.allow_going_over_size_limit = false;
    cfg.allow_fragmented_entries = true;
    cfg.use_o_dsync = false;

    tmpdir tmp;
    cfg.commit_log_location = tmp.path().string();
    std::unordered_map<db::replay_position, fragmented_temporary_buffer> rp2buf;
    sstring write_error;

    utils::get_local_injector().enable("commitlog_segment_force_oversized_sync");
    utils::get_local_injector().set_parameter("commitlog_segment_force_oversized_sync", "param", "true");

    {
        auto log = co_await commitlog::create_commitlog(cfg);
        auto uuid = make_table_id();
        const auto size = log.max_record_size() * 6;

        for (size_t n = 0; n < 3; ++n) {
            // Position dependent bytes, so a shifted fragment is visible.
            auto buf = fragmented_temporary_buffer::allocate_to_fit(size);
            auto out = buf.get_ostream();
            for (size_t i = 0; i < size; ++i) {
                auto c = static_cast<char>((i * 31 + n * 7) & 0xff);
                out.write(&c, 1);
            }
            try {
                auto h = co_await log.add_mutation(uuid, size, db::commitlog::force_sync::no,
                        [&buf](db::commitlog::output& dst) {
                            for (auto& tmp : buf) {
                                dst.write(tmp.get(), tmp.size());
                            }
                        });
                rp2buf.emplace(h.release(), std::move(buf));
            } catch (const std::exception& e) {
                write_error = e.what();
                BOOST_TEST_MESSAGE(fmt::format("add_mutation of entry {} failed: {}", n, write_error));
                break;
            }
        }
        co_await log.sync_all_segments();
        co_await log.release();
        co_await log.shutdown();
    }

    utils::get_local_injector().disable("commitlog_segment_force_oversized_sync");

    auto log = co_await commitlog::create_commitlog(cfg);
    auto replay_set = co_await log.get_segments_to_replay();
    commitlog::replay_state state;
    size_t found = 0;
    size_t mismatched = 0;

    for (auto& f : replay_set) {
        co_await commitlog::read_log_file(state, f, cfg.fname_prefix, [&](commitlog::buffer_and_replay_position buf_rp) -> future<> {
            auto it = rp2buf.find(buf_rp.position);
            if (it == rp2buf.end()) {
                co_return;
            }
            ++found;
            fragmented_temporary_buffer::view expected(it->second);
            fragmented_temporary_buffer::view actual(buf_rp.buffer);
            if (expected != actual) {
                ++mismatched;
                BOOST_TEST_MESSAGE(fmt::format("entry at {} read back corrupted ({} vs {} bytes)",
                        buf_rp.position, actual.size_bytes(), expected.size_bytes()));
            }
            co_return;
        });
    }

    BOOST_TEST_MESSAGE(fmt::format("wrote {}, replayed {}, corrupted {}", rp2buf.size(), found, mismatched));

    co_await log.shutdown();
    co_await log.clear();

    BOOST_REQUIRE_EQUAL(write_error, sstring());
    BOOST_REQUIRE_EQUAL(mismatched, 0u);
    BOOST_REQUIRE_EQUAL(found, rp2buf.size());
}

#endif // SCYLLA_ENABLE_ERROR_INJECTION

namespace {

// Records the calls to its rename hooks.
struct rename_hooks_recorder : public commitlog_file_extension {
    std::vector<std::string> calls;

    future<file> wrap_file(const sstring&, file f, open_flags) override {
        co_return f;
    }
    future<> before_delete(const sstring&) override {
        co_return;
    }
    future<> before_rename(const sstring& from, const sstring& to) override {
        // The segment hasn't been renamed yet.
        BOOST_REQUIRE(co_await file_exists(from));
        BOOST_REQUIRE(!co_await file_exists(to));
        calls.push_back(fmt::format("before_rename({}, {})", from, to));
    }
    future<> after_rename(const sstring& from, const sstring& to) override {
        // The segment has already been renamed.
        BOOST_REQUIRE(!co_await file_exists(from));
        BOOST_REQUIRE(co_await file_exists(to));
        calls.push_back(fmt::format("after_rename({}, {})", from, to));
    }
};

future<> create_empty_file(std::string_view path) {
    auto f = co_await open_file_dma(path, open_flags::wo | open_flags::create);
    co_await f.close();
}

} // anonymous namespace

SEASTAR_TEST_CASE(test_rename_segment_calls_rename_hooks) {
    tmpdir tmp;
    const sstring from = (tmp.path() / "CommitLog-4-1.log").native();
    const sstring to = (tmp.path() / "other" / "CommitLog-4-1.log").native();
    co_await touch_directory((tmp.path() / "other").native());
    co_await create_empty_file(from);

    auto recorder = std::make_unique<rename_hooks_recorder>();
    const auto& calls = recorder->calls;
    db::extensions exts;
    exts.add_commitlog_file_extension("recorder", std::move(recorder));

    co_await commitlog::rename_segment(from, to, &exts);

    BOOST_REQUIRE(!co_await file_exists(from));
    BOOST_REQUIRE(co_await file_exists(to));
    const std::vector<std::string> expected = {
        fmt::format("before_rename({}, {})", from, to),
        fmt::format("after_rename({}, {})", from, to),
    };
    BOOST_REQUIRE_MESSAGE(calls == expected,
            fmt::format("Calls: {}, expected: {}", calls, expected));
}

// Check that moving a segment to another directory syncs both directories, and
// does it before after_rename(), where an extension may delete what it kept for
// the old name. Otherwise the segment could be lost, or come back at its old
// place, after a power failure.
SEASTAR_TEST_CASE(test_rename_segment_syncs_directories) {
    struct sync_counter : public rename_hooks_recorder {
        uint64_t before = 0;
        uint64_t after = 0;

        future<> before_rename(const sstring&, const sstring&) override {
            before = engine().get_io_stats().fsyncs;
            co_return;
        }
        future<> after_rename(const sstring&, const sstring&) override {
            after = engine().get_io_stats().fsyncs;
            co_return;
        }
    };

    tmpdir tmp;
    const auto name = [&] (const char* dir) -> sstring { return (tmp.path() / dir / "CommitLog-4-1.log").native(); };
    co_await touch_directory((tmp.path() / "other").native());
    co_await create_empty_file(name("."));

    auto ep = std::make_unique<sync_counter>();
    const auto& counter = *ep;
    db::extensions exts;
    exts.add_commitlog_file_extension("sync_counter", std::move(ep));

    // The tests usually run with --unsafe-bypass-fsync, which skips the syncs.
    // See if this one does, to restore it at the end.
    const auto syncs = engine().get_io_stats().fsyncs;
    co_await sync_directory(tmp.path().native());
    const bool bypassed = engine().get_io_stats().fsyncs == syncs;
    engine().set_bypass_fsync(false);
    auto restore = defer([bypassed] () noexcept { engine().set_bypass_fsync(bypassed); });

    co_await commitlog::rename_segment(name("."), name("other"), &exts);
    BOOST_REQUIRE_EQUAL(counter.after - counter.before, 2);
}

SEASTAR_TEST_CASE(test_rename_segment_calls_all_rename_hooks) {
    tmpdir tmp;
    const sstring from = (tmp.path() / "CommitLog-4-1.log").native();
    const sstring to = (tmp.path() / "other" / "CommitLog-4-1.log").native();
    co_await touch_directory((tmp.path() / "other").native());
    co_await create_empty_file(from);

    auto recorder1 = std::make_unique<rename_hooks_recorder>();
    auto recorder2 = std::make_unique<rename_hooks_recorder>();
    const auto& calls1 = recorder1->calls;
    const auto& calls2 = recorder2->calls;
    db::extensions exts;
    exts.add_commitlog_file_extension("recorder1", std::move(recorder1));
    exts.add_commitlog_file_extension("recorder2", std::move(recorder2));

    co_await commitlog::rename_segment(from, to, &exts);

    BOOST_REQUIRE(!co_await file_exists(from));
    BOOST_REQUIRE(co_await file_exists(to));
    const std::vector<std::string> expected = {
        fmt::format("before_rename({}, {})", from, to),
        fmt::format("after_rename({}, {})", from, to),
    };
    BOOST_REQUIRE_MESSAGE(calls1 == expected,
            fmt::format("Calls 1: {}, expected: {}", calls1, expected));
    BOOST_REQUIRE_MESSAGE(calls2 == expected,
            fmt::format("Calls 2: {}, expected: {}", calls2, expected));
}

// The rename hooks of an extension are only called if the extension is among the given ones.
SEASTAR_TEST_CASE(test_rename_segment_calls_rename_hooks_of_given_extensions_only) {
    tmpdir tmp;
    const auto path = [&tmp] (unsigned i) {
        return sstring((tmp.path() / fmt::format("CommitLog-4-{}.log", i)).native());
    };
    co_await create_empty_file(path(0));

    auto move_segment = [&] (const sstring& from, const sstring& to, const db::extensions* exts) -> future<> {
        co_await commitlog::rename_segment(from, to, exts);
        BOOST_REQUIRE(!co_await file_exists(from));
        BOOST_REQUIRE(co_await file_exists(to));
    };

    auto recorder = std::make_unique<rename_hooks_recorder>();
    const auto& calls = recorder->calls;
    db::extensions exts;
    exts.add_commitlog_file_extension("recorder", std::move(recorder));

    // No extensions.
    co_await move_segment(path(0), path(1), nullptr);

    // No commitlog file extensions.
    db::extensions no_exts;
    co_await move_segment(path(1), path(2), &no_exts);

    // Other commitlog file extensions.
    auto other_recorder = std::make_unique<rename_hooks_recorder>();
    const auto& other_calls = other_recorder->calls;
    db::extensions other_exts;
    other_exts.add_commitlog_file_extension("other_recorder", std::move(other_recorder));
    co_await move_segment(path(2), path(3), &other_exts);
    BOOST_REQUIRE_MESSAGE(calls.empty(), fmt::format("Unexpected calls: {}", calls));
    BOOST_REQUIRE_EQUAL(other_calls.size(), 2);

    // Attach the previously created extensions.
    co_await move_segment(path(3), path(4), &exts);
    BOOST_REQUIRE_EQUAL(calls.size(), 2);
}

namespace {

// Answers what `answer` returns, and records the calls.
struct recording_archiver : public commitlog::segment_archiver {
    struct moved_segment {
        segment_id_type id;
        sstring path;
        uint64_t size;
    };
    std::function<action(segment_id_type)> answer;
    std::vector<segment_id_type> asked;
    std::vector<moved_segment> moved;
    std::vector<segment_id_type> failed;

    explicit recording_archiver(action a) : answer([a] (segment_id_type) { return a; }) {}

    action on_segment_released(segment_id_type id, uint64_t synced_size) noexcept override {
        BOOST_CHECK_GT(synced_size, 0);
        asked.push_back(id);
        return answer(id);
    }
    void on_segment_moved(segment_id_type id, const sstring& path, uint64_t size) noexcept override {
        moved.emplace_back(id, path, size);
    }
    void on_segment_move_failed(segment_id_type id) noexcept override {
        failed.push_back(id);
    }
    std::vector<segment_id_type> moved_ids() const {
        return moved | std::views::transform(&moved_segment::id) | std::ranges::to<std::vector>();
    }
};

using archiver_action = commitlog::segment_archiver::action;

commitlog::config archiver_test_config(uint64_t total_space_in_mb) {
    commitlog::config cfg;
    cfg.commitlog_segment_size_in_mb = 1;
    cfg.commitlog_total_space_in_mb = total_space_in_mb * this_smp_shard_count();
    cfg.allow_going_over_size_limit = false;
    // The tests don't depend on the timer.
    cfg.commitlog_sync_period_in_ms = 1000'000;
    cfg.use_o_dsync = false;
    return cfg;
}

future<std::vector<std::string>> read_all_entries(sstring path) {
    std::vector<std::string> ret;
    co_await commitlog::read_log_file(path, commitlog::descriptor::FILENAME_PREFIX, [&] (commitlog::buffer_and_replay_position entry) -> future<> {
        std::string data;
        for (auto& frag : entry.buffer) {
            data.append(frag.get(), frag.size());
        }
        ret.push_back(std::move(data));
        co_return;
    });
    co_return ret;
}

// Writes `n` segments with one entry in each, and leaves another one active.
// The i'th entry is entry_data(i, 1000).
struct written_segments {
    table_id table = make_table_id();
    std::vector<segment_id_type> ids;
    std::vector<rp_set> handles;

    void release(commitlog& log) {
        for (auto& h : std::exchange(handles, {})) {
            log.discard_completed_segments(table, h);
        }
    }
};

future<written_segments> write_segments(commitlog& log, int n) {
    written_segments ret;
    for (int i = 0; i < n; ++i) {
        const auto data = entry_data(i, 1000);
        auto h = co_await add_data(log, ret.table, data);
        ret.ids.push_back(h.rp().id);
        ret.handles.emplace_back().put(std::move(h));
        co_await log.force_new_active_segment();
    }
    co_return ret;
}

} // anonymous namespace

namespace {

future<> archiver_moves_segments(commitlog& log, const std::vector<std::string>& hook_calls) {
    recording_archiver archiver(archiver_action::move);
    log.set_archiver(&archiver);
    auto unset_archiver = defer([&log] () noexcept { log.set_archiver(nullptr); });
    auto segments = co_await write_segments(log, 3);
    const auto synced = log.synced_segments();
    BOOST_REQUIRE_GE(synced.size(), 3);
    // Nothing is moved while the commitlog needs the segments.
    BOOST_REQUIRE(archiver.asked.empty());

    segments.release(log);
    co_await log.wait_for_pending_deletes();
    BOOST_REQUIRE_EQUAL(archiver.asked, segments.ids);
    BOOST_REQUIRE_EQUAL(archiver.moved_ids(), segments.ids);

    for (int i = 0; i < 3; ++i) {
        const auto& moved = archiver.moved[i];
        const auto name = std::filesystem::path(std::string_view(synced[i].path)).filename().native();
        BOOST_REQUIRE_EQUAL(moved.path, log.archive_directory() + "/" + name);
        BOOST_REQUIRE(!co_await file_exists(synced[i].path));
        BOOST_REQUIRE_EQUAL(co_await file_size(moved.path), moved.size);
        BOOST_REQUIRE_GE(moved.size, synced[i].synced_size);
        const auto entries = co_await read_all_entries(moved.path);
        BOOST_REQUIRE_EQUAL(entries.size(), 1);
        BOOST_REQUIRE(entries[0] == entry_data(i, 1000));
        // The extensions were told, so that they move their files too.
        BOOST_REQUIRE_EQUAL(std::ranges::count(hook_calls, fmt::format("after_rename({}, {})", synced[i].path, moved.path)), 1);
    }
    // The moved segments no longer count as disk space of the commitlog. It may
    // be allocating a spare segment in the background, so this can take a while.
    const auto files_size = [dir = std::filesystem::path(std::string_view(log.archive_directory())).parent_path()] {
        uint64_t ret = 0;
        for (const auto& entry : std::filesystem::directory_iterator(dir)) {
            ret += entry.is_regular_file() ? entry.file_size() : 0;
        }
        return ret;
    };
    for (int i = 0; i < 1000 && log.disk_footprint() != files_size(); ++i) {
        co_await seastar::sleep(10ms);
    }
    BOOST_REQUIRE_EQUAL(log.disk_footprint(), files_size());
    BOOST_REQUIRE_GT(log.min_position().id, segments.ids.back());
    for (auto& s : log.synced_segments()) {
        BOOST_REQUIRE_GT(s.id, segments.ids.back());
    }
}

} // anonymous namespace

// Check that a segment which the archiver wants moved is moved to the archive
// directory with its contents, and is gone from the commitlog.
SEASTAR_TEST_CASE(test_commitlog_archiver_moves_segments) {
    auto cfg = archiver_test_config(100);
    auto recorder = std::make_unique<rename_hooks_recorder>();
    const auto& hook_calls = recorder->calls;
    db::extensions exts;
    exts.add_commitlog_file_extension("recorder", std::move(recorder));
    cfg.extensions = &exts;

    co_await cl_test(cfg, [&] (commitlog& log) {
        return archiver_moves_segments(log, hook_calls);
    });
}

// Check that a segment which the archiver doesn't need is deleted as usual.
SEASTAR_TEST_CASE(test_commitlog_archiver_releases_segments) {
    return cl_test(archiver_test_config(100), [] (commitlog& log) -> future<> {
        recording_archiver archiver(archiver_action::release);
        log.set_archiver(&archiver);
        auto unset_archiver = defer([&log] () noexcept { log.set_archiver(nullptr); });
        auto segments = co_await write_segments(log, 3);
        segments.release(log);
        co_await log.wait_for_pending_deletes();
        BOOST_REQUIRE_EQUAL(archiver.asked, segments.ids);
        BOOST_REQUIRE(archiver.moved.empty());
        BOOST_REQUIRE_GT(log.min_position().id, segments.ids.back());
        BOOST_REQUIRE(!co_await file_exists(log.archive_directory()));
    });
}

// Check that a segment which waits for the archiver stays where it is and
// keeps all the newer ones, until the archiver gives another answer.
SEASTAR_TEST_CASE(test_commitlog_archiver_keeps_segments_waiting) {
    return cl_test(archiver_test_config(100), [] (commitlog& log) -> future<> {
        recording_archiver archiver(archiver_action::release);
        log.set_archiver(&archiver);
        auto unset_archiver = defer([&log] () noexcept { log.set_archiver(nullptr); });
        auto segments = co_await write_segments(log, 4);
        const auto synced = log.synced_segments();
        archiver.answer = [&] (segment_id_type id) {
            return id == segments.ids[1] ? archiver_action::wait : archiver_action::release;
        };
        segments.release(log);
        co_await log.wait_for_pending_deletes();
        // The first is released, the second waits (and may be asked about
        // more than once), and the rest aren't asked about.
        const auto repeated = std::ranges::unique(archiver.asked);
        archiver.asked.erase(repeated.begin(), repeated.end());
        BOOST_REQUIRE_EQUAL(archiver.asked, std::vector(segments.ids.begin(), segments.ids.begin() + 2));
        BOOST_REQUIRE(!co_await file_exists(synced[0].path));
        for (int i = 1; i < 4; ++i) {
            BOOST_REQUIRE(co_await file_exists(synced[i].path));
            BOOST_REQUIRE_EQUAL(log.synced_segments()[i - 1].id, segments.ids[i]);
        }
        // They would be replayed after a crash.
        BOOST_REQUIRE_EQUAL(log.min_position().id, segments.ids[1]);

        archiver.asked.clear();
        archiver.answer = [] (segment_id_type) { return archiver_action::release; };
        co_await log.wait_for_pending_deletes();
        BOOST_REQUIRE_EQUAL(archiver.asked, std::vector(segments.ids.begin() + 1, segments.ids.end()));
        for (int i = 1; i < 4; ++i) {
            BOOST_REQUIRE(!co_await file_exists(synced[i].path));
        }
    });
}

// Check that writes which wait at the disk limit continue when segments are
// moved to the archive directory. No file is recycled for them in this case.
SEASTAR_TEST_CASE(test_commitlog_archiver_move_frees_space_for_writes) {
    return cl_test(archiver_test_config(4), [] (commitlog& log) -> future<> {
        recording_archiver archiver(archiver_action::move);
        log.set_archiver(&archiver);
        auto unset_archiver = defer([&log] () noexcept { log.set_archiver(nullptr); });
        const auto uuid = make_table_id();
        const auto data = entry_data(0, 100'000);
        rp_set handles;
        // Segments are only released when a write already waits for space.
        uint64_t waited = 0;
        auto r = log.add_flush_handler([&] (cf_id_type id, replay_position) {
            if (log.disk_footprint() >= log.disk_limit()) {
                ++waited;
                log.discard_completed_segments(id, std::exchange(handles, {}));
            }
        });
        // Several times the disk limit.
        for (int i = 0; i < 200; ++i) {
            handles.put(co_await add_data(log, uuid, data, commitlog::force_sync::no, db::timeout_clock::now() + 30s));
        }
        BOOST_REQUIRE_GT(waited, 0);
        BOOST_REQUIRE_GE(archiver.moved.size(), 10);
        BOOST_REQUIRE(std::ranges::is_sorted(archiver.moved_ids()));
        log.discard_completed_segments(uuid, std::exchange(handles, {}));
        co_await log.wait_for_pending_deletes();
    });
}

// Check that when released segments wait for the archiver, writes wait at the
// disk limit, and continue when the archiver lets the segments go.
SEASTAR_TEST_CASE(test_commitlog_archiver_wait_blocks_writes_at_disk_limit) {
    return cl_test(archiver_test_config(4), [] (commitlog& log) -> future<> {
        recording_archiver archiver(archiver_action::wait);
        log.set_archiver(&archiver);
        auto unset_archiver = defer([&log] () noexcept { log.set_archiver(nullptr); });
        const auto uuid = make_table_id();
        const auto data = entry_data(0, 100'000);
        auto write = [&] (db::timeout_clock::duration timeout) -> future<> {
            rp_set handles;
            handles.put(co_await add_data(log, uuid, data, commitlog::force_sync::no, db::timeout_clock::now() + timeout));
            log.discard_completed_segments(uuid, handles);
        };
        auto write_until_blocked = [&] () -> future<> {
            // Several times the disk limit.
            for (int i = 0; i < 200; ++i) {
                try {
                    co_await write(100ms);
                } catch (timed_out_error&) {
                    // Below the limit it was only slow.
                    if (log.disk_footprint() >= log.disk_limit()) {
                        co_return;
                    }
                }
            }
            BOOST_FAIL("Writes were not blocked");
        };
        co_await write_until_blocked();

        for (auto action : {archiver_action::move, archiver_action::release}) {
            auto blocked = write(30s);
            archiver.answer = [action] (segment_id_type) { return action; };
            co_await log.wait_for_pending_deletes();
            co_await std::move(blocked);
            archiver.answer = [] (segment_id_type) { return archiver_action::wait; };
            co_await write_until_blocked();
        }
        BOOST_REQUIRE(!archiver.moved.empty());
        log.set_archiver(nullptr);
        co_await log.wait_for_pending_deletes();
    });
}

namespace {

// Fails the move of a segment before anything is changed.
struct fail_rename_extension : public rename_hooks_recorder {
    int error = 0;

    future<> before_rename(const sstring&, const sstring&) override {
        if (error) {
            throw std::system_error(error, std::system_category(), "injected before_rename failure");
        }
        co_return;
    }
};

future<> archiver_failed_move(commitlog& log, fail_rename_extension& ext, int error, bool retried) {
    recording_archiver archiver(archiver_action::move);
    log.set_archiver(&archiver);
    auto unset_archiver = defer([&log] () noexcept { log.set_archiver(nullptr); });
    auto segments = co_await write_segments(log, 3);
    ext.error = error;
    segments.release(log);
    BOOST_REQUIRE_THROW(co_await log.wait_for_pending_deletes(), std::system_error);
    BOOST_REQUIRE(archiver.moved.empty());
    // The archiver was told that the first segment wasn't moved, and it can
    // still read it. The newer ones weren't tried.
    BOOST_REQUIRE(!archiver.failed.empty());
    BOOST_REQUIRE_EQUAL(std::ranges::count(archiver.failed, segments.ids[0]), archiver.failed.size());
    const auto synced = log.synced_segments();
    BOOST_REQUIRE_EQUAL(synced.at(0).id, segments.ids[0]);
    BOOST_REQUIRE_EQUAL((co_await read_all_entries(synced[0].path)).size(), 1);
    BOOST_REQUIRE_EQUAL(log.min_position().id, segments.ids[0]);

    ext.error = 0;
    if (retried) {
        co_await log.wait_for_pending_deletes();
        BOOST_REQUIRE_EQUAL(archiver.moved_ids(), segments.ids);
    } else {
        BOOST_REQUIRE_THROW(co_await log.wait_for_pending_deletes(), std::system_error);
        BOOST_REQUIRE(archiver.moved.empty());
        BOOST_REQUIRE_EQUAL(log.min_position().id, segments.ids[0]);
    }
}

future<> test_archiver_failed_move(int error, bool retried) {
    auto cfg = archiver_test_config(100);
    auto ep = std::make_unique<fail_rename_extension>();
    auto& ext = *ep;
    db::extensions exts;
    exts.add_commitlog_file_extension("fail_rename", std::move(ep));
    cfg.extensions = &exts;

    co_await cl_test(cfg, [&] (commitlog& log) {
        return archiver_failed_move(log, ext, error, retried);
    });
}

} // anonymous namespace

// Check that a move which failed, and is known to have left the segment in
// place, is retried, and that newer segments don't go before it.
SEASTAR_TEST_CASE(test_commitlog_archiver_failed_move_is_retried) {
    return test_archiver_failed_move(EACCES, true);
}

// Check that after an I/O error in a move, when it isn't known what is on
// disk, no segment is moved or deleted any more.
SEASTAR_TEST_CASE(test_commitlog_archiver_move_with_unknown_result_stops_disposal) {
    return test_archiver_failed_move(EIO, false);
}

// Check that segments which are left on disk go to the archiver after a
// restart, that they never wait (after the replay they must not be replayed
// again), and that a new segment never gets the id of a segment in the archive
// directory.
SEASTAR_TEST_CASE(test_commitlog_archiver_after_restart) {
    tmpdir tmp;
    auto cfg = archiver_test_config(100);
    cfg.commit_log_location = tmp.path().string();
    cfg.wait_for_replay_cleanup = true;

    std::vector<segment_id_type> ids;
    {
        auto log = co_await commitlog::create_commitlog(cfg);
        co_await log.delete_segments({});
        auto segments = co_await write_segments(log, 3);
        ids = segments.ids;
        co_await log.sync_all_segments();
        // As if we crashed: the segments are left on disk.
        co_await log.release();
        co_await log.shutdown();
    }

    recording_archiver archiver(archiver_action::wait);
    segment_id_type last_id;
    {
        auto log = co_await commitlog::create_commitlog(cfg);
        log.set_archiver(&archiver);
        auto files = co_await log.get_segments_to_replay();
        BOOST_REQUIRE_EQUAL(files.size(), 3);
        co_await log.delete_segments(files);
        BOOST_REQUIRE_EQUAL(archiver.moved_ids(), ids);
        for (int i = 0; i < 3; ++i) {
            const auto entries = co_await read_all_entries(archiver.moved[i].path);
            BOOST_REQUIRE_EQUAL(entries.size(), 1);
            BOOST_REQUIRE(entries[0] == entry_data(i, 1000));
        }

        // Check that a segment released by a clean shutdown also goes to the
        // archiver.
        archiver.answer = [] (segment_id_type) { return archiver_action::move; };
        auto segments = co_await write_segments(log, 1);
        last_id = segments.ids[0];
        co_await log.shutdown();
        segments.release(log);
        co_await log.clear();
        BOOST_REQUIRE_EQUAL(archiver.moved.back().id, last_id);
    }

    // Nothing is left to replay, and new ids are above the archived ones even
    // if the clock is set back.
    cfg.base_segment_id = 1;
    auto log = co_await commitlog::create_commitlog(cfg);
    BOOST_REQUIRE((co_await log.get_segments_to_replay()).empty());
    co_await log.delete_segments({});
    auto segments = co_await write_segments(log, 1);
    BOOST_REQUIRE_GT(segments.ids[0], last_id);
    segments.release(log);
    co_await log.shutdown();
    co_await log.clear();
}

SEASTAR_TEST_CASE(test_commitlog_add_entries_retain_schemas) {
    commitlog::config cfg;
    // add_entries() below writes a batch of 10 random mutations, which is
    // typically around 2MB in total, and must fit in one entry - at most
    // half a segment. So use 32MB segments.
    cfg.commitlog_segment_size_in_mb = 32;

    co_await cl_test(cfg, [](commitlog& log) -> future<> {
        using force_sync = commitlog_mutation_entry_writer::force_sync;

        constexpr auto n = 10;

        utils::chunked_vector<commitlog_mutation_entry_writer> writers;
        utils::chunked_vector<frozen_mutation> mutations;
        std::vector<replay_position> rps;

        writers.reserve(n);
        mutations.reserve(n);

        // create multiple actual mutation writers
        for (auto i = 0; i < n; ++i) {
            random_mutation_generator gen(random_mutation_generator::generate_counters(false));
            mutations.emplace_back(gen(1).front());
            writers.emplace_back(gen.schema(), mutations.back(), force_sync(false));
        }

        db::replay_position first_rp, check_rp;
        for (;;) {
            auto res = co_await log.add_entries(writers, db::timeout_clock::now() + 60s);
            // we assume all entries goes into one single segment (no large entries)
            auto i = std::ranges::adjacent_find(res, [](const db::replay_position& rp1, const db::replay_position& rp2) {
                return rp1.base_id() != rp2.base_id();
            });
            if (i != res.end()) {
                BOOST_ERROR("All entries should be in same segment");
            }
            db::replay_position new_rp;
            for (auto& h : res) {
                new_rp = h.release(); // keep data
            }
            if (first_rp == db::replay_position{}) {
                first_rp = new_rp;
            } else if (first_rp.base_id() != new_rp.base_id()) {
                // we wrote into a new segment. This will almost
                // certainly mean we first did a check into the previous one
                BOOST_TEST_MESSAGE("Reached new segment");
                check_rp = new_rp;
                break;
            }
        }

        co_await log.sync_all_segments();
        auto segments = log.get_active_segment_names();
        BOOST_REQUIRE(!segments.empty());

        bool found = false;
        for (auto& seg : segments) {
            co_await db::commitlog::read_log_file(seg, db::commitlog::descriptor::FILENAME_PREFIX, [&](db::commitlog::buffer_and_replay_position buf_rp) -> future<> {
                commitlog_entry_reader r(buf_rp.buffer);
                BOOST_REQUIRE(std::holds_alternative<mutation_entry>(r.entry().item));
                const auto& mut_entry = std::get<mutation_entry>(r.entry().item);
                auto& rp = buf_rp.position;
                if (rp == check_rp) {
                    // our (last) mutation entry in the new segment must have schema
                    BOOST_REQUIRE(mut_entry.mapping().has_value());
                    found = true;
                }
                co_return;
            });
        }
        BOOST_REQUIRE(found);

    });
}

// Fill and free blocks of the pre-write buffer's size and alignment, which follow
// buf_size and align in segment_manager::allocate_segment_ex(), so that the
// pre-write of the next new segment in dir very likely reuses one of them.
static future<> dirty_prewrite_buffer_size_class(const std::filesystem::path& dir, unsigned char marker) {
    const auto probe = (dir / "alignment-probe").string();
    auto f = co_await open_file_dma(probe, open_flags::rw | open_flags::create);
    const size_t align = f.disk_write_dma_alignment();
    co_await f.close();
    co_await remove_file(probe);

    const size_t buf_size = align_up<size_t>(16 * 1024, align);
    std::vector<temporary_buffer<char>> junk;
    junk.reserve(512);
    for (int i = 0; i < 512; ++i) {
        auto b = temporary_buffer<char>::aligned(align, buf_size);
        std::memset(b.get_write(), marker, buf_size);
        junk.emplace_back(std::move(b));
    }
}

// Test that the pre-written tail of a new O_DSYNC segment is zero-filled.
//
// segment_manager::allocate_segment_ex() pre-writes the tail of a new segment
// from an allocate_single_buffer() buffer, which is uninitialized. Stale heap
// bytes written there leak process memory into the file, and replay takes a
// non-zero tail sector for data, so a healthy segment reads as corrupt:
//
//   Segment data corruption: checksums do not match: <stale bytes> vs. <crc> ...
//
// Fresh pages are usually zero, which hides the bug. Dirtying the allocator with
// a marker pattern in the pre-write buffer's size class makes the pre-write very
// likely to reuse a marked block.
SEASTAR_TEST_CASE(test_odsync_preallocated_tail_is_zeroed) {
    constexpr size_t segment_size = 1024 * 1024;
    constexpr unsigned char marker = 0xAB;
    commitlog::config cfg;
    tmpdir tmp;
    co_await dirty_prewrite_buffer_size_class(tmp.path(), marker);
    cfg.commit_log_location = tmp.path().string();
    cfg.commitlog_segment_size_in_mb = 1;
    cfg.commitlog_total_space_in_mb = 64 * this_smp_shard_count();
    cfg.allow_going_over_size_limit = false;
    cfg.use_o_dsync = true; // forces the pre-write path

    auto log = co_await commitlog::create_commitlog(cfg);
    auto uuid = make_table_id();

    // A single tiny entry, so only the very start of the segment holds real data
    // and the rest of the file is preallocated tail.
    sstring tmp_data = "hej bubba cow";
    auto h = co_await log.add_mutation(uuid, tmp_data.size(), db::commitlog::force_sync::yes, [&](db::commitlog::output& dst) {
        dst.write(tmp_data.data(), tmp_data.size());
    });
    auto rp = h.release();
    co_await log.sync_all_segments();

    sstring victim;
    for (auto& name : log.get_active_segment_names()) {
        if (commitlog::descriptor(name).id == rp.id) {
            victim = name;
            break;
        }
    }
    BOOST_REQUIRE(!victim.empty());

    auto f = co_await open_file_dma(victim, open_flags::ro);
    auto file_size = co_await f.size();
    BOOST_REQUIRE_EQUAL(file_size, segment_size);
    auto raw = co_await f.dma_read_exactly<char>(0, segment_size);
    co_await f.close();

    // Everything past the first 64k is preallocated tail - the entry is a handful
    // of bytes, so nothing legitimate is written there.
    constexpr size_t skip = 64 * 1024;
    size_t nonzero = 0, markers = 0, first_bad = 0;
    for (size_t i = skip; i < raw.size(); ++i) {
        if (raw[i] != 0) {
            if (!nonzero) {
                first_bad = i;
            }
            ++nonzero;
            if (static_cast<unsigned char>(raw[i]) == marker) {
                ++markers;
            }
        }
    }

    BOOST_CHECK_MESSAGE(nonzero == 0,
            format("preallocated tail of {} holds {} non-zero bytes ({} equal to the 0x{:02x} heap marker), first at offset {}: "
                   "uninitialized memory is being written into the segment file",
                   victim, nonzero, markers, marker, first_bad));

    co_await log.shutdown();
    co_await log.clear();
}

// Read back a newly created O_DSYNC segment as replay would after a crash. Past the
// write frontier the file holds what the pre-write put there, and there is no
// terminating zero sector. Replay must see the end of the written data, not
// corruption. A recycled file is covered by test_commitlog_read_back_recycled_segment_odsync.
SEASTAR_TEST_CASE(test_commitlog_read_back_new_odsync_segment) {
    commitlog::config cfg;
    tmpdir tmp;
    co_await dirty_prewrite_buffer_size_class(tmp.path(), 0xAB);
    cfg.commit_log_location = tmp.path().string();
    cfg.commitlog_segment_size_in_mb = 1;
    cfg.commitlog_total_space_in_mb = 64 * this_smp_shard_count();
    cfg.use_o_dsync = true;

    auto log = co_await commitlog::create_commitlog(cfg);
    const auto uuid = make_table_id();

    // The directory starts empty, so the first segment is a new file.
    constexpr size_t entries_written = 3;
    std::optional<segment_id_type> id;
    rp_set handles;
    for (size_t i = 0; i < entries_written; ++i) {
        rp_handle h = co_await log.add_mutation(uuid, 1000, db::commitlog::force_sync::yes, [] (db::commitlog::output& dst) {
            dst.fill('1', 1000);
        });
        BOOST_REQUIRE_EQUAL(h.rp().id, id.value_or(h.rp().id));
        id = h.rp().id;
        handles.put(std::move(h));
    }

    // The segment is still open, so it has no terminating zero sector, as after a crash.
    // A zero pre-write ends the read at the first zero chunk header. Nothing in a new,
    // fully pre-written file can raise segment_truncation, so any segment_error is a failure.
    const auto path = (tmp.path() / commitlog::descriptor(*id, commitlog::descriptor::FILENAME_PREFIX).filename()).string();
    size_t read_entries = 0;
    std::optional<sstring> error;
    try {
        co_await db::commitlog::read_log_file(path, db::commitlog::descriptor::FILENAME_PREFIX,
                [&] (db::commitlog::buffer_and_replay_position) -> future<> {
            ++read_entries;
            co_return;
        });
    } catch (commitlog::segment_error& e) {
        error = e.what();
    }

    handles = rp_set{};
    co_await log.shutdown();
    co_await log.clear();

    BOOST_REQUIRE_MESSAGE(!error, fmt::format("the pre-written tail of a new segment does not read as the end of data: {}", error.value_or("")));
    BOOST_REQUIRE_EQUAL(read_entries, entries_written);
}

BOOST_AUTO_TEST_SUITE_END()
