/*
 * Copyright (C) 2020-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <filesystem>
#include "test/lib/scylla_test_case.hh"
#include <seastar/testing/thread_test_case.hh>

#include "utils/lister.hh"
#include "test/lib/tmpdir.hh"
#include "test/lib/sstable_test_env.hh"
#include "test/lib/sstable_utils.hh"
#include "test/lib/simple_schema.hh"
#include "test/lib/error_injection.hh"
#include "sstable_test.hh"
#include "sstables/exceptions.hh"

using namespace sstables;
namespace fs = std::filesystem;

// Must be called from a seastar thread
static auto copy_sst_to_tmpdir(fs::path tmp_path, test_env& env, sstables::schema_ptr schema_ptr, fs::path src_path, sstables::generation_type gen) {
    auto sst = env.reusable_sst(schema_ptr, src_path.native(), gen).get();
    auto dst_path = tmp_path / src_path.filename() / format("gen-{}", gen);
    recursive_touch_directory(dst_path.native()).get();
    for (auto p : sst->all_components()) {
        auto src_path = test(sst).filename(p.first);
        copy_file(src_path, dst_path / src_path.filename());
    }
    return std::make_pair(env.reusable_sst(schema_ptr, dst_path.native(), gen).get(), dst_path.native());
}

SEASTAR_THREAD_TEST_CASE(test_sstable_move) {
    tmpdir tmp;

    auto scf = make_sstable_compressor_factory_for_tests_in_thread();
    auto env = test_env({}, *scf);
    auto stop_env = defer([&env] noexcept { env.stop().get(); });

    sstables::sstable_generation_generator gen_generator;
    auto [ sst, cur_dir ] = copy_sst_to_tmpdir(tmp.path(), env, uncompressed_schema(), fs::path(uncompressed_dir()), sstables::generation_type(1));

    generation_type gen{0};
    for (auto i = 0; i < 2; i++) {
        gen = gen_generator();
        auto new_dir = seastar::format("{}/gen-{}", fs::path(cur_dir).parent_path().native(), gen);
        touch_directory(new_dir).get();
        test(sst).move_to_new_dir(new_dir, gen).get();
        // the source directory must be empty now
        remove_file(cur_dir).get();
        cur_dir = new_dir;
    }

    // close  the sst and make we can load it from the new directory.
    sst->close_files().get();
    sst = env.reusable_sst(uncompressed_schema(), cur_dir, gen).get();
}

SEASTAR_THREAD_TEST_CASE(test_sstable_move_idempotent) {
    tmpdir tmp;

    auto scf = make_sstable_compressor_factory_for_tests_in_thread();
    auto env = test_env({}, *scf);
    auto stop_env = defer([&env] noexcept { env.stop().get(); });

    auto [ sst, cur_dir ] = copy_sst_to_tmpdir(tmp.path(), env, uncompressed_schema(), fs::path(uncompressed_dir()), sstables::generation_type(1));
    auto old_path = sstring(sst->get_storage().prefix());
    touch_directory(format("{}/{}", old_path, sstables::staging_dir)).get();
    sst->change_state(sstables::sstable_state::staging).get();
    sst->change_state(sstables::sstable_state::normal).get();
    if (!sstable_directory::compare_sstable_storage_prefix(old_path, sst->get_storage().prefix())) {
        BOOST_FAIL(fmt::format("Expected prefix={}, but got {}", old_path, sst->get_storage().prefix()));
    }

    sst->close_files().get();
}

// Simulate a crashed create_links.
// This implementation simulates create_links;
// ideally, we should have error injection points in create_links
// to cause it to return mid-way.
//
// Returns true when done
//
// Must be called from a seastar thread
static bool partial_create_links(sstable_ptr sst, fs::path dst_path, sstables::generation_type gen, int count) {
    auto schema = sst->get_schema();
    auto tmp_toc = sstable::filename(dst_path.native(), schema->ks_name(), schema->cf_name(), sst->get_version(), gen, sstable_format_types::big, component_type::TemporaryTOC);
    link_file(test(sst).filename(component_type::TOC).native(), tmp_toc).get();
    for (auto& [c, s] : sst->all_components()) {
        if (count-- <= 0) {
            return false;
        }
        auto src = test(sst).filename(c);
        auto dst = sstable::filename(dst_path.native(), schema->ks_name(), schema->cf_name(), sst->get_version(), gen, sstable_format_types::big, c);
        link_file(src.native(), dst).get();
    }
    if (count-- <= 0) {
        return false;
    }
    auto dst = sstable::filename(dst_path.native(), schema->ks_name(), schema->cf_name(), sst->get_version(), gen, sstable_format_types::big, component_type::TOC);
    remove_file(tmp_toc).get();
    return true;
}

SEASTAR_THREAD_TEST_CASE(test_sstable_move_replay) {
    tmpdir tmp;
    auto scf = make_sstable_compressor_factory_for_tests_in_thread();
    auto env = test_env({}, *scf);
    auto stop_env = defer([&env] noexcept { env.stop().get(); });

    sstables::sstable_generation_generator gen_generator;
    auto [ sst, cur_dir ] = copy_sst_to_tmpdir(tmp.path(), env, uncompressed_schema(), fs::path(uncompressed_dir()), sstables::generation_type(1));

    bool done;
    int count = 0;
    do {
        auto gen = gen_generator();
        auto new_dir = seastar::format("{}/gen-{}", fs::path(cur_dir).parent_path().native(), gen);
        touch_directory(new_dir).get();
        done = partial_create_links(sst, fs::path(new_dir), gen, count++);
        test(sst).move_to_new_dir(new_dir, gen).get();
        remove_file(cur_dir).get();
        cur_dir = new_dir;
    } while (!done);
}

SEASTAR_THREAD_TEST_CASE(test_sstable_move_exists_failure) {
    tmpdir tmp;

    auto scf = make_sstable_compressor_factory_for_tests_in_thread();
    auto env = test_env({}, *scf);
    auto stop_env = defer([&env] noexcept { env.stop().get(); });
    sstables::scoped_no_abort_on_malformed_sstable_error no_abort;

    // please note, the SSTables used by this test are stored under
    // get_test_dir("uncompressed", "ks", fs::path(uncompressed_dir())), so the
    // gen_1 and gen_2 have to match with the these SSTables under that directory.
    sstables::generation_type gen_1{1};
    auto [ src_sst, cur_dir ] = copy_sst_to_tmpdir(tmp.path(), env, uncompressed_schema(), fs::path(uncompressed_dir()), gen_1);
    sstables::generation_type gen_2{2};
    auto [ dst_sst, new_dir ] = copy_sst_to_tmpdir(tmp.path(), env, uncompressed_schema(), fs::path(uncompressed_dir()), gen_2);
    dst_sst->close_files().get();
    BOOST_REQUIRE_THROW(test(src_sst).move_to_new_dir(new_dir, gen_2).get(), malformed_sstable_exception);
}

// Test that filesystem_storage::clone preserves the input sstable state.
// An sstable in staging is cloned and re-loaded; the re-loaded clone should still
// be in staging (i.e. state() == staging and requires_view_building() == true).
SEASTAR_THREAD_TEST_CASE(test_sstable_clone_preserves_staging_state) {
    auto scf = make_sstable_compressor_factory_for_tests_in_thread();
    test_env env({}, *scf);
    auto stop_env = defer([&env] noexcept { env.stop().get(); });

    simple_schema ss;
    auto schema = ss.schema();

    // Create an sstable in normal state.
    auto sst = make_sstable_containing(env.make_sst_factory(schema), {ss.new_mutation("key1")}).get();

    // Move it to staging state.
    sst->change_state(sstable_state::staging).get();
    BOOST_REQUIRE(sst->state() == sstable_state::staging);

    // Clone the staging sstable to a new generation.  The clone should land in the
    // same (staging) directory as the source.
    auto clone_gen = env.new_generation();
    sst->clone(clone_gen).get();

    // Load the cloned sstable from the staging directory.  We use the storage
    // prefix of the source (which is the staging sub-directory) so that the
    // loader can find the files, mirroring what distributed_loader does.
    auto staging_dir = sstring(sst->get_storage().prefix());
    auto cloned_sst = env.reusable_sst(schema, staging_dir, clone_gen).get();

    // Assert that the cloned sstable preserves the staging state.
    BOOST_REQUIRE(cloned_sst->state() == sstable_state::staging);
    BOOST_REQUIRE(cloned_sst->requires_view_building());
}

// Reproducer for SCYLLADB-4526: an integrity-checking reader lazily opens Digest/CRC by
// name while the view update generator moves the sstable out of staging. The read must
// wait for the move (or the move for the read) instead of failing with "file not found".
SEASTAR_THREAD_TEST_CASE(test_read_digest_during_change_state) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    return;
#endif
    auto scf = make_sstable_compressor_factory_for_tests_in_thread();
    test_env env({}, *scf);
    auto stop_env = defer([&env] noexcept { env.stop().get(); });

    simple_schema ss;
    auto schema = ss.schema();
    auto sst = make_sstable_containing(env.make_sst_factory(schema), {ss.new_mutation("key1")}).get();
    sst->change_state(sstable_state::staging).get();
    BOOST_REQUIRE(sst->has_component(component_type::Digest));

    const auto injection = "sstable_open_component/pause_after_path";
    const auto move_entered = "filesystem_storage_move/entered";
    scoped_error_injection pause(injection);
    scoped_error_injection count_moves(move_entered);

    // Park the digest read after it has resolved the (staging) path, before the open.
    auto digest_f = sst->read_digest();
    wait_for_injection_enter(injection).get();

    // The move must not start while the read holds the resolved path. Yield first: without
    // the lock change_state() may still be preempted before it reaches move().
    auto move_f = sst->change_state(sstable_state::normal);
    thread::yield();
    BOOST_REQUIRE_EQUAL(utils::get_local_injector().enter_count(move_entered), 0);

    utils::get_local_injector().receive_message(injection);
    BOOST_REQUIRE(digest_f.get().has_value());
    move_f.get();
    BOOST_REQUIRE(sst->state() == sstable_state::normal);
}

// unlink() proceeds without the lock if it can't allocate the mutate semaphore. A
// change_state() during its wipe must not link the components into the new state directory.
SEASTAR_THREAD_TEST_CASE(test_change_state_during_unlocked_unlink) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    return;
#endif
    auto scf = make_sstable_compressor_factory_for_tests_in_thread();
    test_env env({}, *scf);
    auto stop_env = defer([&env] noexcept { env.stop().get(); });

    simple_schema ss;
    auto sst = make_sstable_containing(env.make_sst_factory(ss.schema()), {ss.new_mutation("key1")}).get();
    auto staging = std::filesystem::path(std::string(sst->get_storage().prefix())) / sstables::staging_dir;
    touch_directory(staging.native()).get();

    scoped_error_injection alloc_fail("sstable_unlink_mutate_sem_alloc_fail", true, {});
    scoped_error_injection wipe_delay("sstable_unlink_before_wipe_delay", true, {});
    auto unlink_f = sst->unlink();
    BOOST_REQUIRE_THROW(sst->change_state(sstable_state::staging).get(), std::system_error);
    unlink_f.get();
    BOOST_REQUIRE(std::filesystem::is_empty(staging));
}
