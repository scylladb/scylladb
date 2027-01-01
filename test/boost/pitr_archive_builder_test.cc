/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#undef SEASTAR_TESTING_MAIN
#include <boost/test/unit_test.hpp>
#include <fmt/ranges.h>
#include <seastar/testing/thread_test_case.hh>

#include <seastar/core/seastar.hh>
#include <seastar/util/defer.hh>
#include <seastar/util/memory-data-source.hh>

#include "db/commitlog/commitlog.hh"
#include "db/commitlog/commitlog_entry.hh"
#include "db/commitlog/rp_set.hh"
#include "db/pitr/archive_builder.hh"
#include "mutation/frozen_mutation.hh"
#include "mutation/mutation.hh"
#include "schema/schema_builder.hh"
#include "test/lib/tmpdir.hh"

BOOST_AUTO_TEST_SUITE(pitr_archive_builder_test)

using namespace db;
using namespace db::pitr;

namespace {

schema_ptr make_schema(std::string_view name) {
    return schema_builder(this_smp_shard_count(), "ks", name)
            .with_column("p", utf8_type, column_kind::partition_key)
            .with_column("v", utf8_type)
            .build();
}

frozen_mutation make_write(const schema_ptr& s, int i, size_t size) {
    mutation m(s, partition_key::from_single_value(*s, utf8_type->decompose(fmt::format("{}", i))));
    m.set_clustered_cell(clustering_key::make_empty(), "v", data_value(sstring(size, 'a' + i % 26)), i + 1);
    return freeze(m);
}

// A commitlog, what was written to it, and what was archived from it.
struct test_env {
    tmpdir dir;
    std::optional<commitlog> log;
    // The writes to archived tables, in order.
    std::vector<std::pair<table_id, frozen_mutation>> expected;
    // In the order of the commitlog. Without those that have no writes.
    std::vector<archive_part> parts;
    std::set<table_id> archived;
    archive_builder_config config;
    // How much of each segment was archived.
    std::map<segment_id_type, uint64_t> done;
    rp_set handles;

    explicit test_env(commitlog::config cfg = {}) {
        cfg.commit_log_location = dir.path().string();
        // Only the test syncs, except where it waits for an oversized entry.
        cfg.commitlog_segment_size_in_mb = 1;
        cfg.use_o_dsync = false;
        log.emplace(commitlog::create_commitlog(cfg).get());
        config.archive_before = [this] (table_id id) { return archived.contains(id) ? std::make_optional(api::max_timestamp) : std::nullopt; };
        config.find_key = [] (table_id) { return make_ready_future<std::optional<section_key>>(section_key()); };
        config.segment_path = [this] (segment_id_type id) { return make_ready_future<sstring>(path(id)); };
        config.store = [this] (archive_part part) {
            add_part(std::move(part));
            return make_ready_future<>();
        };
    }

    void add_part(archive_part part) {
        if (!part.sections.empty()) {
            parts.push_back(std::move(part));
        }
    }

    ~test_env() {
        if (log) {
            log->shutdown().get();
            log->clear().get();
        }
    }

    sstring path(segment_id_type id) const {
        for (auto& s : log->synced_segments()) {
            if (s.id == id) {
                return s.path;
            }
        }
        BOOST_FAIL("the segment does not exist");
        return {};
    }

    void write(const schema_ptr& s, frozen_mutation fm) {
        auto h = log->add_entry(s->id(), commitlog_mutation_entry_writer(s, fm, commitlog::force_sync::no), db::no_timeout).get();
        handles.put(std::move(h));
        if (archived.contains(s->id())) {
            expected.emplace_back(s->id(), std::move(fm));
        }
    }

    std::vector<commitlog_range> new_ranges() {
        log->sync_all_segments().get();
        std::vector<commitlog_range> ranges;
        for (auto& s : log->synced_segments()) {
            if (done[s.id] < s.synced_size) {
                ranges.push_back({.segment = s.id, .begin = done[s.id], .end = s.synced_size});
            }
        }
        return ranges;
    }

    // Archives everything that was written, and returns the number of steps.
    size_t archive() {
        const auto ranges = new_ranges();
        std::span<const commitlog_range> left(ranges);
        size_t steps = 0;
        while (!left.empty()) {
            auto [n, rest] = build_archive_parts(config, left).get();
            BOOST_REQUIRE_GT(n, 0);
            const auto& last = left[n - 1];
            BOOST_REQUIRE(rest.archived_until == replay_position(last.segment, position_type(last.end)));
            add_part(std::move(rest));
            for (auto& r : left.first(n)) {
                done[r.segment] = r.end;
            }
            left = left.subspan(n);
            ++steps;
        }
        return steps;
    }

    // Checks that the parts have exactly the expected writes, once and in
    // order, and that each part is after the previous one.
    void check() {
        std::map<table_id, std::vector<frozen_mutation>> writes;
        replay_position previous_end;
        for (auto& part : parts) {
            BOOST_REQUIRE(previous_end < part.archived_until);
            size_t size = 0;
            for (auto& section : part.sections) {
                BOOST_REQUIRE(archived.contains(section.info.table));
                BOOST_REQUIRE_EQUAL(section.info.shard, part.archived_until.shard_id());
                size += section.info.size;
                section_reader reader(section_stream(section), section.info, std::nullopt);
                auto close = defer([&] () noexcept { reader.close().get(); });
                while (auto w = reader.next().get()) {
                    BOOST_REQUIRE(previous_end <= w->position);
                    BOOST_REQUIRE(w->position < part.archived_until);
                    writes[section.info.table].push_back(std::move(w->mutation));
                }
            }
            BOOST_REQUIRE_EQUAL(part.size, size);
            previous_end = part.archived_until;
        }
        std::map<table_id, std::vector<frozen_mutation>> expected_writes;
        for (auto& [id, fm] : expected) {
            expected_writes[id].push_back(fm);
        }
        BOOST_REQUIRE_EQUAL(writes.size(), expected_writes.size());
        for (auto& [id, list] : expected_writes) {
            BOOST_REQUIRE_EQUAL(writes[id].size(), list.size());
            for (size_t i = 0; i < list.size(); ++i) {
                BOOST_REQUIRE(writes[id][i].representation() == list[i].representation());
            }
        }
    }

private:
    static input_stream<char> section_stream(const archive_part::section& section) {
        std::string all;
        for (auto& buf : section.blocks) {
            all.append(buf.get(), buf.size());
        }
        return seastar::util::as_input_stream(temporary_buffer<char>::copy_of(all));
    }
};

}

// Check that if only the writes to a table from before some time are archived,
// the later ones aren't, whatever their order in the commitlog. The first write
// is the only one that the commitlog keeps with the schema, and isn't archived.
SEASTAR_THREAD_TEST_CASE(test_writes_before_a_time) {
    test_env env;
    const auto t = make_schema("t");
    env.config.archive_before = [] (table_id) { return std::make_optional<api::timestamp_type>(11); };
    for (int i : {20, 3, 10, 9, 11}) {
        // The timestamp is i + 1.
        auto fm = make_write(t, i, 100);
        if (i + 1 < 11) {
            env.expected.emplace_back(t->id(), fm);
        }
        env.write(t, std::move(fm));
    }
    env.archive();
    env.archived = {t->id()};
    env.check();
}

// Check that only the writes of the archived tables are in the part, although
// all the tables share the same segments, and that one part can have writes
// from several segments.
SEASTAR_THREAD_TEST_CASE(test_tables_that_share_segments) {
    test_env env;
    const auto t1 = make_schema("t1");
    const auto t2 = make_schema("t2");
    const auto other = make_schema("other");
    env.archived = {t1->id(), t2->id()};
    int i = 0;
    for (; i < 300; ++i) {
        env.write(std::array{t1, other, t2, other}[i % 4], make_write(std::array{t1, other, t2, other}[i % 4], i, 10'000));
    }
    BOOST_REQUIRE_GT(env.new_ranges().size(), 1);
    BOOST_REQUIRE_EQUAL(env.archive(), 1);
    BOOST_REQUIRE_EQUAL(env.parts.size(), 1);
    BOOST_REQUIRE_EQUAL(env.parts[0].sections.size(), 2);
    env.check();

    // Check that there is nothing if none of the new writes is archived.
    env.write(other, make_write(other, i++, 100));
    env.archive();
    BOOST_REQUIRE_EQUAL(env.parts.size(), 1);

    // Check that a change in which tables are archived applies to what is
    // archived after it.
    env.archived = {t2->id(), other->id()};
    std::erase_if(env.expected, [&] (auto& w) { return w.first == t1->id(); });
    env.parts.clear();
    env.expected.clear();
    for (auto& s : {t1, t2, other}) {
        env.write(s, make_write(s, i++, 100));
    }
    env.archive();
    BOOST_REQUIRE_EQUAL(env.parts.size(), 1);
    env.check();
}

// Check that following a segment while it is being written archives every write
// once, also when the schema changes.
SEASTAR_THREAD_TEST_CASE(test_archive_new_writes) {
    test_env env;
    auto s = make_schema("t");
    env.archived = {s->id()};
    for (int i = 0; i < 40; ++i) {
        if (i == 20) {
            s = schema_builder(s).with_column("w", int32_type).build();
        }
        env.write(s, make_write(s, i, 1 + i * 2000));
        if (i % 3 == 0) {
            env.archive();
        }
    }
    env.archive();
    BOOST_REQUIRE_GT(env.parts.size(), 10);
    env.check();
}

// Check that the size of a part is limited, and that a long backlog is done
// in several steps.
SEASTAR_THREAD_TEST_CASE(test_limits) {
    test_env env;
    const auto s = make_schema("t");
    env.archived = {s->id()};
    for (int i = 0; i < 400; ++i) {
        env.write(s, make_write(s, i, 10'000));
    }
    const auto segments = env.new_ranges().size();
    BOOST_REQUIRE_GT(segments, 3);
    // The writes compress well, so this is many of them.
    env.config.max_part_size = 20'000;
    BOOST_REQUIRE_EQUAL(env.archive(), 1);
    BOOST_REQUIRE_GT(env.parts.size(), 1);
    env.check();

    env.parts.clear();
    env.done.clear();
    env.config.max_part_size = 1 << 30;
    env.config.max_read = 1;
    BOOST_REQUIRE_EQUAL(env.archive(), segments);
    BOOST_REQUIRE_EQUAL(env.parts.size(), segments);
    env.check();
}

// Check that a part doesn't have so many tables that the footer of its object is
// very large.
SEASTAR_THREAD_TEST_CASE(test_many_tables) {
    test_env env;
    for (int i = 0; i < 10'000; ++i) {
        const auto s = make_schema("t");
        env.archived.insert(s->id());
        env.write(s, make_write(s, i, 1));
    }
    env.archive();
    BOOST_REQUIRE_EQUAL(env.parts.size(), 2);
    for (const auto& part : env.parts) {
        BOOST_REQUIRE_LE(part.footer_size, enough_footer_bytes + 100);
    }
    env.check();
}

// Check that a step doesn't end in the middle of an entry that is spread over
// several segments.
SEASTAR_THREAD_TEST_CASE(test_fragmented_entry) {
    commitlog::config cfg;
    cfg.allow_fragmented_entries = true;
    cfg.commitlog_total_space_in_mb = 64 * this_smp_shard_count();
    test_env env(cfg);
    const auto s = make_schema("t");
    env.archived = {s->id()};
    env.write(s, make_write(s, 0, 100));
    env.write(s, make_write(s, 1, 5'000'000));
    env.write(s, make_write(s, 2, 100));
    BOOST_REQUIRE_GE(env.new_ranges().size(), 5);
    env.config.max_read = 1;
    env.archive();
    env.check();
}

// Check that nothing is done if storing an object fails, and that everything is
// archived when it is tried again.
SEASTAR_THREAD_TEST_CASE(test_store_failure) {
    test_env env;
    const auto s = make_schema("t");
    env.archived = {s->id()};
    // Only a part that isn't the last one is stored by this function.
    env.config.max_part_size = 1;
    env.write(s, make_write(s, 0, 100));
    env.write(s, make_write(s, 1, 100));
    auto store = std::exchange(env.config.store, [] (archive_part) {
        return make_exception_future<>(std::runtime_error("failed"));
    });
    BOOST_REQUIRE_EXCEPTION(env.archive(), std::runtime_error, [] (auto& e) { return e.what() == std::string("failed"); });
    env.config.store = std::move(store);
    env.archive();
    env.check();
}

// Check that it is not an error if the file is moved just before it is opened,
// but that a missing file is.
SEASTAR_THREAD_TEST_CASE(test_moved_segment) {
    test_env env;
    const auto s = make_schema("t");
    env.archived = {s->id()};
    env.write(s, make_write(s, 0, 100));
    auto missing_path = [&] (segment_id_type id) {
        return sstring("/nonexistent/") + fs::path(std::string_view(env.path(id))).filename().native();
    };
    int calls = 0;
    auto segment_path = std::exchange(env.config.segment_path, [&] (segment_id_type id) {
        return make_ready_future<sstring>(calls++ ? env.path(id) : missing_path(id));
    });
    env.archive();
    BOOST_REQUIRE_EQUAL(calls, 2);
    env.check();

    env.config.segment_path = [&] (segment_id_type id) {
        return make_ready_future<sstring>(missing_path(id));
    };
    env.write(s, make_write(s, 1, 100));
    BOOST_REQUIRE_THROW(env.archive(), std::system_error);
}

// Check that what was already archived of a segment isn't archived again when the
// segment is read from its beginning, although the later writes need the schema
// that only the first one has.
SEASTAR_THREAD_TEST_CASE(test_skip_archived) {
    test_env env;
    const auto s = make_schema("t");
    env.archived = {s->id()};
    for (int i = 0; i < 5; ++i) {
        env.write(s, make_write(s, i, 1000));
    }
    env.archive();
    for (int i = 5; i < 10; ++i) {
        env.write(s, make_write(s, i, 1000));
    }
    auto ranges = env.new_ranges();
    BOOST_REQUIRE_EQUAL(ranges.size(), 1);
    ranges[0].archived_until = std::exchange(ranges[0].begin, 0);
    env.add_part(build_archive_parts(env.config, ranges).get().rest);
    env.check();
}

// Check a segment whose synced size isn't known: everything in the file is
// archived, although it ends with something that isn't an entry.
SEASTAR_THREAD_TEST_CASE(test_unknown_end) {
    test_env env;
    const auto s = make_schema("t");
    env.archived = {s->id()};
    for (int i = 0; i < 5; ++i) {
        env.write(s, make_write(s, i, 1000));
        env.log->sync_all_segments().get();
    }
    const auto id = env.log->synced_segments().front().id;
    const auto path = env.path(id);
    const auto size = file_size(path).get();
    BOOST_REQUIRE_GT(size, env.log->synced_segments().front().synced_size);
    const std::array ranges{commitlog_range{.segment = id, .begin = 0, .end = size, .unknown_end = true}};
    auto result = build_archive_parts(env.config, ranges).get();
    BOOST_REQUIRE_EQUAL(result.done, 1);
    env.add_part(std::move(result.rest));
    env.check();
}

// Check that if it isn't known whether a table is encrypted, its writes aren't
// archived, and that if its key isn't available, nothing is stored.
SEASTAR_THREAD_TEST_CASE(test_archive_builder_without_key) {
    test_env env;
    const auto known = make_schema("known");
    const auto unknown = make_schema("unknown");
    env.archived = {known->id()};
    env.config.archive_before = [] (table_id) { return std::make_optional(api::max_timestamp); };
    bool fail = true;
    env.config.find_key = [&] (table_id id) -> future<std::optional<section_key>> {
        if (fail && id == known->id()) {
            throw std::runtime_error("no key");
        }
        co_return id == known->id() ? std::make_optional(section_key()) : std::nullopt;
    };
    for (int i = 0; i < 10; ++i) {
        env.write(i % 2 ? known : unknown, make_write(i % 2 ? known : unknown, i, 100));
    }
    BOOST_REQUIRE_THROW(env.archive(), std::runtime_error);
    BOOST_REQUIRE(env.parts.empty());
    fail = false;
    env.archive();
    env.check();
}

BOOST_AUTO_TEST_SUITE_END()
