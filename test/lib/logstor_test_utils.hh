/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#pragma once

#include <algorithm>
#include <filesystem>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <boost/test/unit_test.hpp>
#include <fmt/format.h>
#include <seastar/core/coroutine.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/metrics_api.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/coroutine/as_future.hh>

#include "db/cache_tracker.hh"
#include "dht/i_partitioner_fwd.hh"
#include "mutation/mutation.hh"
#include "reader_concurrency_semaphore.hh"
#include "readers/mutation_reader.hh"
#include "replica/logstor/cache.hh"
#include "replica/logstor/compaction.hh"
#include "replica/logstor/index.hh"
#include "replica/logstor/logstor.hh"
#include "replica/logstor/segment_manager.hh"
#include "replica/logstor/single_row_partition.hh"
#include "replica/logstor/table_catalog.hh"
#include "replica/logstor/write_buffer.hh"
#include "schema/schema_fwd.hh"
#include "utils/updateable_value.hh"

// What a test needs around a logstor instance to write to it and read from it: the cache it shares
// with the row cache of a database, and a compaction group to write into. A test has neither a
// database nor a table, which is what owns those in a running node.
namespace tests::logstor {

// Gives the tests the functions of the segment manager that the store does not use outside the
// segment manager.
class segment_manager_test_access {
    replica::logstor::segment_manager& _sm;
public:
    explicit segment_manager_test_access(replica::logstor::segment_manager& sm) noexcept : _sm(sm) {}

    future<utils::chunked_vector<replica::logstor::log_segment_id>> segment_ids(replica::logstor::logstor_group& group) {
        return _sm.segment_ids(group);
    }

    replica::logstor::segment_ref make_segment_ref(replica::logstor::log_segment_id segment_id) {
        return _sm.make_segment_ref(segment_id);
    }

    future<> read_chunks(replica::logstor::log_segment_id segment_id,
            noncopyable_function<future<>(const replica::logstor::scanned_chunk&)> fn) {
        return _sm.read_chunks(segment_id, std::move(fn));
    }
};

struct noop_space_accounting_subscriber final : replica::logstor::space_accounting_subscriber {
    void on_add_record(replica::logstor::record_location) noexcept override {}
    void on_free_record(replica::logstor::record_location) noexcept override {}
    void on_move_record(replica::logstor::record_location, replica::logstor::record_location) noexcept override {}
};

inline noop_space_accounting_subscriber noop_space_accounting{};

// Returns the value of the counter or gauge `name` in the metric group `group` of this shard.
inline double read_metric(std::string_view group, std::string_view name) {
    const auto& family = seastar::metrics::impl::get_value_map().at(sstring(fmt::format("{}_{}", group, name)));
    std::optional<double> value;
    for (const auto& [labels, metric] : family) {
        // The unregistration of a metric has two stages, so the family can hold a null metric.
        if (metric) {
            BOOST_REQUIRE(!value);
            value = (*metric)().d();
        }
    }
    BOOST_REQUIRE(value);
    return *value;
}

// Returns the value of the counter or gauge `name` of the segment manager of this shard.
inline double read_segment_manager_metric(std::string_view name) {
    return read_metric("logstor_sm", name);
}

// Returns the location of the record of a key with its read guard, or nullopt when the index does
// not have the key. It looks the key up the way a read that bypasses the cache does.
inline std::optional<replica::logstor::primary_index::guarded_location> lookup_guarded_location(
        const replica::logstor::primary_index& index, const replica::logstor::primary_index_key& key, const schema& s) {
    auto result = index.lookup_for_read(key, s, replica::logstor::use_cache::no);
    if (!result) {
        return std::nullopt;
    }
    return std::get<replica::logstor::primary_index::guarded_location>(std::move(*result));
}

// Returns the location of the record of a key, or nullopt when the index does not have the key.
inline std::optional<replica::logstor::record_location> lookup_location(const replica::logstor::primary_index& index,
        const replica::logstor::primary_index_key& key, const schema& s) {
    return lookup_guarded_location(index, key, s).transform([] (const auto& where) { return where.location; });
}

// Returns the ids of the segments that the group owns. Call it in a seastar thread.
// The tests take the segment ids of a group only through this function, so a change of the way that
// the tests list the segments changes only this function.
inline std::set<replica::logstor::log_segment_id> segment_ids(replica::logstor::logstor& ls, replica::logstor::logstor_group& cg) {
    const auto ids = segment_manager_test_access(ls.get_segment_manager()).segment_ids(cg).get();
    return std::set<replica::logstor::log_segment_id>(ids.begin(), ids.end());
}

// Returns the value of the segment manager metric `name` on this shard.
inline uint64_t segment_manager_metric(std::string_view name) {
    uint64_t value = 0;
    for (const auto& [family_name, family] : seastar::metrics::impl::get_value_map()) {
        for (const auto& [labels, metric] : family) {
            if (metric && metric->get_id().group_name() == "logstor_sm" && metric->get_id().name() == name) {
                value += metric->get_function()().ui();
            }
        }
    }
    return value;
}

struct shared_logstor_cache {
    ::cache_tracker shared_tracker;
    replica::logstor::cache_tracker logstor_tracker;

    shared_logstor_cache()
        : shared_tracker(utils::updateable_value<double>(1.0), ::cache_tracker::register_metrics::no)
        , logstor_tracker(shared_tracker) {
    }
};

// The defaults are a logstor small enough for a unit test: a disk of four files of 32 segments
// each, created sparse so that formatting them costs neither disk space nor IO. A perf test wants
// a larger pool and real files, and says so.
struct logstor_params {
    size_t segment_size = 128 * 1024;
    size_t file_size = 32 * 128 * 1024;
    size_t disk_size = 4 * 32 * 128 * 1024;
    bool format_on_startup = true;
    bool sparse_files = true;
    // The interval is short, so that a test of a failed format does not wait long for the retry.
    std::chrono::milliseconds format_retry_interval = std::chrono::milliseconds(100);
    bool compaction_enabled = true;
    // The default threshold. A minimum at the threshold keeps the threshold constant above the
    // anchor, so that a small test disk does not reach the minimum threshold one segment above the
    // anchor.
    double compaction_min_utilization_threshold = 0.5;
    // The space level of 1 disables the check, so that a test that fills the store does not fail
    // its writes. A test of the level gives a value of an updateable_value_source, to change it.
    utils::updateable_value<double> critical_disk_utilization_level{1.0};
    // The memory level of 1 disables the check. A test of the level gives the shard memory that
    // the level is a fraction of, and a value of an updateable_value_source, to change the level.
    size_t available_memory = 0;
    utils::updateable_value<double> critical_memory_utilization_level{1.0};
};

inline replica::logstor::logstor_config make_test_logstor_config(const std::filesystem::path& base_dir, logstor_params params = {}) {
    return replica::logstor::logstor_config{
        .segment_manager_cfg = {
            .base_dir = base_dir,
            .segment_size = params.segment_size,
            .file_size = params.file_size,
            .disk_size = params.disk_size,
            .format_on_startup = params.format_on_startup,
            .sparse_files = params.sparse_files,
            .format_retry_interval = params.format_retry_interval,
            .compaction_enabled = params.compaction_enabled,
            .compaction_min_utilization_threshold = utils::updateable_value<double>(params.compaction_min_utilization_threshold),
            .compaction_sg = seastar::current_scheduling_group(),
            .compaction_static_shares = utils::updateable_value<float>(0.0f),
            .compaction_max_shares = utils::updateable_value<float>(2000.0f),
            .separator_sg = seastar::current_scheduling_group(),
            .split_compaction_sg = seastar::current_scheduling_group(),
        },
        .flush_sg = seastar::current_scheduling_group(),
        .critical_disk_utilization_level = params.critical_disk_utilization_level,
        .available_memory = params.available_memory,
        .critical_memory_utilization_level = params.critical_memory_utilization_level,
    };
}

// A compaction group of a table, which is what the separator and compaction work on. Registers
// itself with the compaction manager, so it must be destroyed in a seastar thread.
//
// A write to the group must use target(), which keeps the group alive until the separator has the
// record of the write, as the group of a table does. The write returns before the separator gets
// the record, so without the target a test that ends the group right after a write destroys a
// group that the separator uses later.
class test_logstor_group final : public replica::logstor::logstor_group {
    ::table_id _table_id;
    std::unique_ptr<replica::logstor::primary_index> _owned_index;
    replica::logstor::primary_index& _index;
    replica::logstor::compaction_manager& _cm;
    // A write to the group holds these gates, as a write to a compaction_group holds
    // sstable_add_gate() and async_gate().
    seastar::gate _non_empty_gate;
    seastar::gate _alive_gate;
    seastar::gate _write_targets;
    bool _table_stopped{false};
public:
    test_logstor_group(schema_ptr schema, replica::logstor::logstor& ls, bool cache_enabled = false)
        : logstor_group(ls.get_segment_manager().get_segment_size(), &ls.get_segment_manager().shard_segment_stats())
        , _table_id(schema->id())
        , _owned_index(ls.make_primary_index(schema, cache_enabled, cache_enabled))
        , _index(*_owned_index)
        , _cm(ls.get_compaction_manager()) {
        _cm.add(*this);
    }

    // A group of a table that already has an index: the index is per table, and all the groups of
    // a table share it. This is what the groups of a split have.
    test_logstor_group(schema_ptr schema, replica::logstor::logstor& ls, replica::logstor::primary_index& index)
        : logstor_group(ls.get_segment_manager().get_segment_size(), &ls.get_segment_manager().shard_segment_stats())
        , _table_id(schema->id())
        , _index(index)
        , _cm(ls.get_compaction_manager()) {
        _cm.add(*this);
    }

    ~test_logstor_group() override {
        _write_targets.close().get();
        _cm.remove(*this).get();
    }

    // Returns the target of a write to this group.
    replica::logstor::write_target target() {
        return replica::logstor::write_target(this, {}, _write_targets.hold());
    }

    ::table_id table_id() const noexcept override {
        return _table_id;
    }

    bool table_stopped() const noexcept override {
        return _table_stopped;
    }

    // Makes the group answer as the group of a table whose stop started.
    void set_table_stopped() noexcept {
        _table_stopped = true;
    }

    // A test group holds the whole ring.
    const dht::token_range& token_range() const noexcept override {
        static const dht::token_range full_ring;
        return full_ring;
    }

    replica::logstor::primary_index& logstor_index() noexcept override {
        return _index;
    }

    const replica::logstor::primary_index& logstor_index() const noexcept override {
        return _index;
    }

    seastar::gate& non_empty_gate() noexcept {
        return _non_empty_gate;
    }

    seastar::gate& alive_gate() noexcept {
        return _alive_gate;
    }

    // Closes the gates in the order of the stop of a compaction group, and waits for the holders
    // of each gate. A test calls close_gates() at the end of the test, so that a holder that was
    // not released makes the test hang.
    future<> close_gates() {
        co_await _alive_gate.close();
        co_await _non_empty_gate.close();
    }

protected:
    replica::logstor::compaction_manager& logstor_compaction_manager() noexcept override {
        return _cm;
    }
};

// The partition of a consumed mutation: the row is moved out of it, no cell is copied. Tests build
// a partition from a mutation; logstor itself decodes one from a record.
inline replica::logstor::single_row_partition to_single_row_partition(mutation&& m) {
    return replica::logstor::to_single_row_partition(std::move(m.partition()), *m.schema(), m.key());
}

// Reads the partition of a key the way a query does, through the reader logstor::make_reader()
// makes, and builds the mutation from what the reader emits: nullopt when the index does not hold
// the key.
inline future<mutation_opt> read_mutation(replica::logstor::logstor& ls, schema_ptr s, const replica::logstor::primary_index& index,
        reader_permit permit, const dht::decorated_key& dk, const query::partition_slice& slice) {
    const auto pr = dht::partition_range::make_singular(dk);
    auto reader = ls.make_reader(std::move(s), index, std::move(permit), pr, slice);
    auto m = co_await coroutine::as_future(read_mutation_from_mutation_reader(reader));
    co_await reader.close();
    co_return co_await std::move(m);
}

// Like the above, for a test that has no permit to read with: each read takes one from a semaphore
// of its own. The semaphore is stopped however the read ends, since it holds a permit by then.
inline future<mutation_opt> read_mutation(replica::logstor::logstor& ls, schema_ptr s, const replica::logstor::primary_index& index,
        const dht::decorated_key& dk, const query::partition_slice& slice) {
    reader_concurrency_semaphore semaphore(reader_concurrency_semaphore::no_limits{}, "logstor_read_mutation",
            reader_concurrency_semaphore::register_metrics::no);
    auto permit = semaphore.make_tracking_only_permit(s, "read_mutation", db::no_timeout, {});
    auto m = co_await coroutine::as_future(read_mutation(ls, std::move(s), index, std::move(permit), dk, slice));
    co_await semaphore.stop();
    co_return co_await std::move(m);
}

// test_table_catalog holds the groups that a test adds, each with the token range that the group
// owns. The catalog has a table only if the test added a group of the table, and it gives the index
// of that group as the index of the table.
class test_table_catalog final : public replica::logstor::table_catalog {
    struct table_groups {
        replica::logstor::primary_index* index;
        std::vector<std::pair<dht::token_range, test_logstor_group*>> groups;
    };
    std::map<::table_id, table_groups> _tables;

    // Returns the group that owns the whole token range, or null.
    test_logstor_group* find_group(::table_id table, dht::token first, dht::token last) {
        auto it = _tables.find(table);
        if (it == _tables.end()) {
            return nullptr;
        }
        for (auto& [range, group] : it->second.groups) {
            if (range.contains(first, dht::token_comparator()) && range.contains(last, dht::token_comparator())) {
                return group;
            }
        }
        return nullptr;
    }
public:
    void add(test_logstor_group& group, dht::token_range range = dht::token_range::make_open_ended_both_sides()) {
        auto& table = _tables[group.table_id()];
        if (table.index && table.index != &group.logstor_index()) {
            throw std::invalid_argument("test_table_catalog: the groups of a table must share one index");
        }
        for (const auto& [other_range, other_group] : table.groups) {
            if (other_range.overlaps(range, dht::token_comparator())) {
                throw std::invalid_argument(fmt::format("test_table_catalog: the range {} overlaps the range {} of another group", range, other_range));
            }
        }
        table.index = &group.logstor_index();
        table.groups.emplace_back(std::move(range), &group);
    }

    // Removes the group from the catalog. The table stays in the catalog, with its index.
    void remove(test_logstor_group& group) {
        std::erase_if(_tables.at(group.table_id()).groups, [&] (const auto& entry) { return entry.second == &group; });
    }

    replica::logstor::primary_index* index(::table_id table) override {
        auto it = _tables.find(table);
        return it != _tables.end() ? it->second.index : nullptr;
    }

    target find(::table_id table, dht::token token) override {
        return find(table, token, token);
    }

    target find(::table_id table, dht::token first, dht::token last) override {
        return {index(table), find_group(table, first, last)};
    }

    // Holds the gates of the group with a try-hold, so a group whose gates are closed gives a
    // target with no group, as a compaction group that stops does.
    replica::logstor::write_target find_for_write(::table_id table, dht::token token) override {
        auto* group = find_group(table, token, token);
        if (!group) {
            return {};
        }
        auto alive_holder = group->alive_gate().try_hold();
        auto non_empty_holder = group->non_empty_gate().try_hold();
        if (!alive_holder || !non_empty_holder) {
            return {};
        }
        return {.cg = group, .non_empty_holder = std::move(*non_empty_holder), .alive_holder = std::move(*alive_holder)};
    }

    sstring table_name(::table_id table) override {
        return fmt::format("{}", table);
    }
};

// Space accounting that keeps no account, for an index a test rebuilds from disk next to the live
// one: the records are already charged to their segments through the live index.
struct null_space_accounting final : replica::logstor::space_accounting_subscriber {
    void on_add_record(replica::logstor::record_location) noexcept override {}
    void on_free_record(replica::logstor::record_location) noexcept override {}
    void on_move_record(replica::logstor::record_location, replica::logstor::record_location) noexcept override {}
};

using index_entries = std::vector<std::pair<replica::logstor::primary_index_key, replica::logstor::index_entry>>;

inline index_entries entries_of(const replica::logstor::primary_index& index) {
    index_entries out;
    out.reserve(index.get_usage().key_count);
    auto scan = index.scan();
    while (scan.next_batch(replica::logstor::primary_index::default_scan_batch_size, [&] (const replica::logstor::primary_index::scanned_entry& e) {
        out.emplace_back(e.key(), e.entry());
    })) {
    }
    return out;
}

// Rebuilds the index of one table from disk through recovery's own routine. Nothing may be writing,
// separating or compacting while it runs: it reads the segments as they are.
inline std::unique_ptr<replica::logstor::primary_index> rebuild_index_from_disk(replica::logstor::logstor& ls, schema_ptr schema,
        null_space_accounting& accounting) {
    const auto table = schema->id();
    auto index = std::make_unique<replica::logstor::primary_index>(std::move(schema), accounting, nullptr, false);
    ls.get_segment_manager().rebuild_index_from_disk([&] (const replica::logstor::record_header& h) -> replica::logstor::primary_index* {
        return h.table == table ? index.get() : nullptr;
    }).get();
    return index;
}

// Requires that the two indexes hold the same entries. If they do not, the failure message lists
// the entries that only one of the indexes holds, up to five for each index.
inline void require_equal_indexes(const replica::logstor::primary_index& expected, const replica::logstor::primary_index& actual) {
    const auto expected_entries = entries_of(expected);
    const auto actual_entries = entries_of(actual);
    if (expected_entries == actual_entries) {
        return;
    }
    static constexpr size_t max_reported = 5;
    auto describe = [] (const index_entries& only_in, const index_entries& other, std::string_view what) {
        std::string out;
        size_t reported = 0;
        for (const auto& [key, entry] : only_in) {
            if (std::ranges::find(other, std::pair(key, entry)) != other.end()) {
                continue;
            }
            if (reported++ < max_reported) {
                out += fmt::format("\n  {} only: {} at {} ts {}", what, key, entry.location, entry.timestamp);
            }
        }
        if (reported > max_reported) {
            out += fmt::format("\n  ... {} more {} only", reported - max_reported, what);
        }
        return out;
    };
    BOOST_FAIL(fmt::format("the expected index has {} entries, the actual index has {}:{}{}", expected_entries.size(), actual_entries.size(),
            describe(expected_entries, actual_entries, "expected"), describe(actual_entries, expected_entries, "actual")));
}

// Returns a lister that gives the same `groups` to an erase at each call.
inline replica::logstor::erase_group_lister list_of(utils::chunked_vector<replica::logstor::logstor_group*> groups) {
    return [groups = std::move(groups)] {
        return groups;
    };
}

// Requires that the index that recovery rebuilds from disk for the table of `schema` holds the
// entries of the `live` index.
// The same rules as for rebuild_index_from_disk() apply, so nothing may write, separate or compact
// while it runs.
inline void require_recovery_matches(replica::logstor::logstor& ls, schema_ptr schema, const replica::logstor::primary_index& live) {
    null_space_accounting accounting;
    require_equal_indexes(live, *rebuild_index_from_disk(ls, std::move(schema), accounting));
}

} // namespace tests::logstor
