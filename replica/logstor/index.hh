/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#pragma once

#include "dht/i_partitioner.hh"
#include <functional>
#include <limits>
#include <seastar/coroutine/maybe_yield.hh>
#include <optional>
#include "dht/token.hh"
#include "types.hh"
#include "utils/abstract_formatter.hh"
#include "utils/assert.hh"
#include "utils/estimated_histogram.hh"
#include "utils/logalloc.hh"
#include "utils/on_internal_error.hh"
#include "utils/phased_barrier.hh"
#include <utility>
#include <variant>
#include <seastar/util/bool_class.hh>
#include "replica/logstor/cache.hh"
#include "replica/logstor/index_tree.hh"

namespace replica::logstor {

extern seastar::logger logstor_logger;

// Holds the first and the last raw token of a token range. Both bounds are inclusive. The index
// orders its entries by raw token, so these are the bounds of the entries in the range.
struct raw_token_bounds {
    int64_t first;
    int64_t last;

    // Returns the bounds of `range`, or nullopt when the range holds no token.
    static std::optional<raw_token_bounds> of(const dht::token_range& range) noexcept {
        raw_token_bounds bounds{std::numeric_limits<int64_t>::min(), std::numeric_limits<int64_t>::max()};
        if (range.start()) {
            const auto raw = range.start()->value().raw();
            if (range.start()->is_inclusive()) {
                bounds.first = raw;
            } else if (raw == std::numeric_limits<int64_t>::max()) {
                return std::nullopt;
            } else {
                bounds.first = raw + 1;
            }
        }
        if (range.end()) {
            const auto raw = range.end()->value().raw();
            if (range.end()->is_inclusive()) {
                bounds.last = raw;
            } else if (raw == std::numeric_limits<int64_t>::min()) {
                return std::nullopt;
            } else {
                bounds.last = raw - 1;
            }
        }
        if (bounds.first > bounds.last) {
            return std::nullopt;
        }
        return bounds;
    }
};

// One entry in the primary index B+tree. The leaf of the tree keeps the index key of the entry next
// to the entry, so the entry holds only the index value and the link to the cached partition.
//
// In addition to the on-disk location (index_entry), each entry can have a
// cached partition: a cached_partition_entry in the LSA region of the shared
// cache tracker. _cached_entry links the entry to it. It is a cached_entry_slot,
// paired with the _slot_link of the cached_partition_entry. When the cache
// evicts the cached partition, it destroys the cached_partition_entry. This
// breaks the pair, and _cached_entry becomes empty.
class primary_index_entry {
    // The location is packed into one word; the segment geometry (segment_types.hh limits) keeps
    // every location within these widths.
    struct {
        uint64_t _segment : indexed_segment_bits;
        uint64_t _offset : indexed_offset_bits; // in indexed_offset_unit; every record frame starts aligned
        uint64_t _size : indexed_size_bits;
    } _packed{};
    api::timestamp_type _timestamp;
    // Non-owning slot pointing into the shared cache region.
    // Empty when no cached partition exists for this key.
    mutable cached_entry_slot _cached_entry;

    void set_location(const record_location& l) noexcept {
        _packed._segment = l.segment.value;
        _packed._offset = l.offset / indexed_offset_unit;
        _packed._size = l.size;
    }

    record_location location() const noexcept {
        return {log_segment_id(uint32_t(_packed._segment)), uint32_t(_packed._offset) * indexed_offset_unit, uint32_t(_packed._size)};
    }

    void set_entry(const index_entry& e) noexcept {
        set_location(e.location);
        _timestamp = e.timestamp;
    }
public:
    explicit primary_index_entry(index_entry e)
        : _timestamp(e.timestamp)
    {
        set_location(e.location);
    }

    ~primary_index_entry() {
        if (_cached_entry) {
            on_fatal_internal_error(logstor_logger, "primary_index_entry destroyed while having a cache entry");
        }
    }

    primary_index_entry(primary_index_entry&& other) noexcept
        : _packed(other._packed)
        , _timestamp(other._timestamp)
        , _cached_entry(std::move(other._cached_entry))
    {}

    primary_index_entry& operator=(primary_index_entry&& other) noexcept {
        if (this == &other) {
            return *this;
        }
        if (_cached_entry) {
            on_fatal_internal_error(logstor_logger, "primary_index_entry move-assignment overwrote a live cached entry");
        }
        _timestamp = other._timestamp;
        _cached_entry = std::move(other._cached_entry);
        _packed = other._packed;
        return *this;
    }

    index_entry entry() const noexcept { return {location(), _timestamp}; }

    friend class cache_tracker;
    friend class primary_index;
};

// The index holds one entry per key, so a byte here is a byte per key.
static_assert(sizeof(primary_index_entry) == 24);

// The segments of the locations that came with this guard stay allocated while the guard exists.
// Compaction and the separator move the records out of a segment and update the index. Then they
// wait for all guards that exist, and then they free the segment. Only the index makes a guard. It
// gives one with each location from a lookup or a scan. segment_manager::read() requires one.
class index_read_guard {
    utils::phased_barrier::operation _op;

    explicit index_read_guard(utils::phased_barrier::operation op) noexcept : _op(std::move(op)) {}

    friend class primary_index;
};

// Whether a read looks the cache up, and admits what it reads from a segment. A reader decides it
// once, from its slice: a slice with the bypass_cache option does neither.
using use_cache = bool_class<class use_cache_tag>;

// The counts of one primary index at the time of a call. The sizes are in bytes.
struct primary_index_usage {
    // The number of keys that the index holds.
    size_t key_count{0};
    // The memory of the entries alone, without the index keys and the rest of the nodes of the
    // B+tree.
    size_t entries_memory_usage{0};
    // The space that the nodes and entries of the B+tree take in the index region.
    size_t memory_usage{0};
    // The sum of the sizes of the records that the index points at.
    uint64_t live_record_bytes{0};
};

// Gives the number of bucket offsets of record_size_histogram, which is the same number that the
// histogram of the partition sizes of an sstable has, so that the column_family API gives the same
// buckets for a logstor table and for a table with sstables.
// With this number, the last offset (1414838745986) is larger than the largest frame size that
// `record_location::size` can hold, so the bucket of the values above the last offset stays empty,
// and max() never returns INT64_MAX.
inline constexpr int record_size_bucket_count = 150;

// Counts the live records of an index by frame size. The index adds the frame size of a record
// when the record becomes live, and removes it when the record becomes dead.
class record_size_histogram {
    utils::estimated_histogram _histogram{record_size_bucket_count};
    // Is true after remove() reported a mismatch, so that the mismatch, which nothing corrects,
    // does not log an error at each later remove().
    bool _mismatch_reported = false;

public:
    void add(uint32_t frame_size) noexcept {
        _histogram.add(frame_size);
    }

    // Removes `frame_size` from the histogram.
    // When the bucket of `frame_size` is empty, the function changes nothing, so that the bucket
    // does not go below 0, and it reports an internal error for the first such remove only. The
    // error stops the node only when the node is set to abort on an internal error, because the
    // histogram gives statistics only.
    void remove(uint32_t frame_size) noexcept {
        if (!_histogram.remove(frame_size) && !std::exchange(_mismatch_reported, true)) {
            on_internal_error_noexcept(logstor_logger, fmt::format("Removing a record of {} bytes from an empty record size bucket", frame_size));
        }
    }

    const utils::estimated_histogram& histogram() const noexcept {
        return _histogram;
    }
};

// The primary_index class maps each key of one table on one shard to the location and the
// timestamp of the newest record of the key, and it keeps the entries in a B+tree in index key
// order. An entry can also link to the cached partition of its key in the logstor cache.
//
// The index keeps two rules:
// - Every change of a location goes to the space accounting, so that the live record bytes of
//   each segment follow the index.
// - A location from a lookup or a scan stays readable while the read guard that came with the
//   location exists.
//
// The tree is in an LSA region of its own. The region is not evictable, because an entry is the
// only pointer to its record. LSA can compact the region inside any allocation on the shard, and
// compaction moves the entries, so the index uses a reference or an iterator into its tree only
// while the region is reclaim-locked. The tree does not change while a reader holds the lock, so
// the iterators of the reader stay valid.
class primary_index final {
    using tree_type = index_tree<primary_index_entry>;
    using iterator = typename tree_type::iterator;

    mutable logalloc::region _region;
    logalloc::allocating_section _insert_section;
    tree_type _entries;
    size_t _key_count = 0;
    uint64_t _live_record_bytes = 0;
    record_size_histogram _record_sizes;

    // Each read guard holds an operation of this phaser, so that await_read_guards() can wait
    // for the guards that exist.
    mutable utils::phased_barrier _reads_phaser{"logstor_primary_index"};

    // The current schema of the table.
    schema_ptr _table_schema;
    // Non-owning pointer to the cache tracker, which is null when the cache is not set up.
    cache_tracker* _cache_tracker = nullptr;
    // The caching option of the table, which controls only lookups and populates. Evicts depend
    // only on `_cache_tracker`, so a partition that stays cached while this is false stays correct.
    bool _cache_enabled = false;
    // Set by the first populate, so that drain_cache() does not scan an index that never had a
    // cached partition. When it is true, `_cache_tracker` is set.
    mutable bool _cache_used = false;

    // Gets the record added, record freed and record moved events of the index. The segment
    // manager is the only subscriber.
    space_accounting_subscriber& _space_accounting;

    void assert_locked() const noexcept {
        SCYLLA_ASSERT(!_region.reclaiming_enabled());
    }

    void assert_unlocked() const noexcept {
        SCYLLA_ASSERT(_region.reclaiming_enabled());
    }

    // Returns a reference to the entry of the key in the tree, or nullopt if the index does not
    // have the key. The reference is valid until the next insert into or erase from the tree, and
    // only while the region is reclaim-locked.
    auto find_entry(this auto& self, const primary_index_key& key) -> std::optional<decltype(*self._entries.begin())> {
        self.assert_locked();
        auto it = self._entries.find(key);
        if (it == self._entries.end()) {
            return std::nullopt;
        }
        return *it;
    }

    // Returns a reference to the entry of the key only if the entry still holds `location`, or
    // nullopt. The reference has the same lifetime as the reference that find_entry() returns.
    auto find_entry_at(this auto& self, const primary_index_key& key, record_location location) -> decltype(self.find_entry(key)) {
        auto e = self.find_entry(key);
        if (!e || e->location() != location) {
            return std::nullopt;
        }
        return e;
    }

    bool reads_cache() const noexcept {
        return _cache_tracker && _cache_enabled;
    }

    index_read_guard make_read_guard() const {
        return index_read_guard(_reads_phaser.start());
    }

public:
    primary_index(schema_ptr table_schema, space_accounting_subscriber& space_accounting, cache_tracker* ct, bool cache_enabled)
        : _insert_section(abstract_formatter([] (fmt::format_context& ctx) {
            fmt::format_to(ctx.out(), "logstor_index.insert");
        }))
        , _table_schema(std::move(table_schema))
        , _cache_tracker(ct)
        , _cache_enabled(cache_enabled)
        , _space_accounting(space_accounting)
        {}

    // Evicts the cached partition of each entry, because an entry must not be destroyed while it
    // links to a cached partition. Does not report the records of the entries to the space
    // accounting.
    ~primary_index() {
        with_allocator(_region.allocator(), [this] {
            _entries.clear_and_dispose([this] (primary_index_entry* e) noexcept {
                evict_cached_partition(*e);
            });
        });
    }

    enum class insert_result {
        // The index now holds the new entry, either under a new key or over an older entry.
        inserted,
        // The index already holds a newer entry for this key; nothing changed.
        superseded,
        // The index already holds an entry for this key with the same timestamp; nothing changed.
        tied,
    };

    struct insert_outcome {
        insert_result result;
        // The entry the index held for this key before the call, if it held one.
        std::optional<index_entry> previous_entry;

        bool inserted() const noexcept { return result == insert_result::inserted; }
    };

    // Inserts the entry of a key, or overwrites the entry that the index holds for the key when the
    // new entry has a higher timestamp. insert_result::inserted covers both cases.
    // When the two entries have the same timestamp, the timestamps do not show which record to keep,
    // so the function changes nothing and returns insert_result::tied. The caller decides which
    // record to keep, and installs the decision with replace_if().
    //
    // An overwrite allocates nothing, so it runs under the lock alone, and it cannot fail. The insert
    // of a new key runs in the allocating section, which can compact the region before it runs its
    // function, and again before a retry after an allocation failure. So the function reuses the
    // position that the first seek found only when the reclaim counter of the region did not change
    // after that seek, and seeks the key again when it did.
    // The caller must not hold the lock of the index, because the section needs the region unlocked.
    [[nodiscard]] insert_outcome insert(const primary_index_key& key, index_entry new_entry) {
        assert_unlocked();
        tree_type::position pos;
        uint64_t reclaim_counter;
        {
            logalloc::reclaim_lock lock(_region);
            pos = _entries.locate(key);
            if (pos.match) {
                auto i = _entries.at(pos);
                const auto old_entry = i->entry();
                if (old_entry.timestamp > new_entry.timestamp) {
                    return {insert_result::superseded, old_entry};
                }
                if (old_entry.timestamp == new_entry.timestamp) {
                    return {insert_result::tied, old_entry};
                }
                // Overwriting with newer data: evict the stale cached partition.
                evict_cached_partition(*i);
                i->set_entry(new_entry);
                space_accounting_on_record_freed(old_entry.location);
                space_accounting_on_record_added(new_entry.location);
                return {insert_result::inserted, old_entry};
            }
            reclaim_counter = _region.reclaim_counter();
        }

        // The key is new, so the tree gets a new entry.
        _insert_section(_region, [&] {
            with_allocator(_region.allocator(), [&] {
                if (_region.reclaim_counter() != reclaim_counter) {
                    pos = _entries.locate(key);
                }
                _entries.emplace(pos, key, new_entry);
            });
        });
        ++_key_count;
        space_accounting_on_record_added(new_entry.location);
        return {insert_result::inserted, std::nullopt};
    }

    // Replaces the index value of `key` with `new_entry` only if the index still holds `expected` for
    // the key. Returns false, and changes nothing, if the index holds another value or does not have
    // the key.
    // Evicts the cached partition and moves the space accounting, as insert() does when it replaces.
    bool replace_if(const primary_index_key& key, const index_entry& expected, index_entry new_entry) {
        logalloc::reclaim_lock lock(_region);
        auto e = find_entry(key);
        if (!e || e->entry() != expected) {
            return false;
        }
        evict_cached_partition(*e);
        e->set_entry(new_entry);
        space_accounting_on_record_freed(expected.location);
        space_accounting_on_record_added(new_entry.location);
        return true;
    }

    bool update_record_location(const primary_index_key& key, record_location old_location, record_location new_location) {
        logalloc::reclaim_lock lock(_region);
        auto e = find_entry_at(key, old_location);
        if (!e) {
            return false;
        }
        e->set_location(new_location);
        space_accounting_on_record_moved(old_location, new_location);
        // The cached partition is still valid (same data, new location on
        // disk after compaction moved it) — do not evict the cache here.
        return true;
    }

    bool erase(const primary_index_key& key, record_location location) {
        assert_unlocked();
        logalloc::reclaim_lock lock(_region);
        auto it = _entries.find(key);
        if (it == _entries.end() || it->location() != location) {
            return false;
        }
        with_allocator(_region.allocator(), [&] {
            _entries.erase_and_dispose(it, [this] (primary_index_entry* erased) noexcept { dispose_entry(erased); });
        });
        return true;
    }

    // Erases the entries of the token range a page at a time, with a yield between the pages.
    //
    // Each page seeks its ends again under the lock, because the region can compact during the
    // yield. An erase frees and never allocates, so the lock alone is enough.
    future<> erase(dht::token_range tr) {
        assert_unlocked();
        static constexpr size_t page_size = default_scan_batch_size;
        auto dispose = [this] (primary_index_entry* e) noexcept { dispose_entry(e); };
        std::optional<primary_index_key> next_key;
        while (true) {
            const bool done = with_allocator(_region.allocator(), [&] {
                logalloc::reclaim_lock lock(_region);
                auto [begin, end] = range_positions(tr);
                if (next_key) {
                    begin = _entries.lower_bound(*next_key);
                }

                auto page_end = begin;
                for (size_t i = 0; i < page_size && page_end != end; ++i, ++page_end);

                const bool last_page = page_end == end;
                if (!last_page) {
                    next_key = page_end.key();
                }
                _entries.erase_and_dispose(begin, page_end, dispose);
                return last_page;
            });
            if (done) {
                co_return;
            }
            co_await coroutine::maybe_yield();
        }
    }

    future<> clear() {
        return erase(dht::token_range());
    }

    // An index value and the guard that keeps its location readable.
    struct guarded_entry {
        index_entry entry;
        index_read_guard guard;
    };

    // Returns the index value of `key` with a guard for its location, or nullopt if the index does
    // not have the key. The lookup does not read the cache.
    std::optional<guarded_entry> find_guarded(const primary_index_key& key) const {
        logalloc::reclaim_lock lock(_region);
        return find_entry(key).transform([this] (const primary_index_entry& e) {
            return guarded_entry{.entry = e.entry(), .guard = make_read_guard()};
        });
    }

    // A record location and the guard that keeps the location readable.
    struct guarded_location {
        record_location location;
        index_read_guard guard;
    };

    // The result of a point lookup: the cached partition with its key, or the location of the
    // record if the cache does not have it.
    using read_lookup_result = std::variant<keyed_single_row_partition, guarded_location>;

    // Finds a key for a point read. Returns nullopt if the index does not have the key. If the
    // read uses the cache and the cache has the key, returns the cached partition with its key. If
    // not, returns the location of the record with a guard. The entry has only the hash of the key,
    // so the caller compares the key of a cached partition with its own.
    std::optional<read_lookup_result> lookup_for_read(const primary_index_key& key, const schema& target_schema, use_cache uses_cache) const {
        logalloc::reclaim_lock lock(_region);
        return find_entry(key).transform([&] (const primary_index_entry& e) -> read_lookup_result {
            if (reads_cache() && uses_cache) {
                if (auto cached = _cache_tracker->read_partition(e, key.token(), target_schema)) {
                    return std::move(*cached);
                }
            }
            return guarded_location{.location = e.entry().location, .guard = make_read_guard()};
        });
    }

    struct dump_lookup_result {
        index_entry entry;
        std::optional<mutation> cached_mutation;
    };

    // Looks up a key for MUTATION_FRAGMENTS(): returns its index entry and, when the key
    // is cached, a snapshot of the cached mutation. Unlike the read path this neither
    // touches the cache's LRU nor counts a cache hit or miss, so that inspecting a table
    // does not perturb its cache.
    std::optional<dump_lookup_result> lookup_for_dump(const primary_index_key& key, schema_ptr target_schema) const {
        logalloc::reclaim_lock lock(_region);
        return find_entry(key).transform([&] (const primary_index_entry& e) {
            return dump_lookup_result{
                .entry = e.entry(),
                .cached_mutation = _cache_tracker ? _cache_tracker->peek(e, key.token(), std::move(target_schema)) : std::nullopt,
            };
        });
    }

    // Returns the index value of `key`, or nullopt if the index does not have the key.
    // The location comes without a guard, so the caller must not read the record from it.
    std::optional<index_entry> find(const primary_index_key& key) const {
        logalloc::reclaim_lock lock(_region);
        return find_entry(key).transform([] (const primary_index_entry& e) { return e.entry(); });
    }

    bool is_record_live(const primary_index_key& key, record_location location) const {
        logalloc::reclaim_lock lock(_region);
        return find_entry_at(key, location).has_value();
    }

    // Admits `partition`, which the caller read from `location`, to the cache, if the entry of `key`
    // still holds `location`. Returns false if the index does not read the cache or the entry holds
    // another location. The caller must hold a read guard from before the lookup that gave `location`.
    // Without the guard, the segment of `location` can be freed, and a newer record of the key can
    // get the same location, so that the cache would link the older partition to the newer record.
    bool populate_cache(const index_read_guard&, const primary_index_key& key, record_location location, const schema_ptr& schema,
            const partition_key& pk, const single_row_partition& partition) const {
        if (!reads_cache()) {
            return false;
        }

        logalloc::reclaim_lock lock(_region);
        auto e = find_entry_at(key, location);
        if (!e) {
            return false;
        }
        _cache_used = true;
        _cache_tracker->populate(*e, schema, pk, partition);
        return true;
    }

    // Waits until the read guards that exist now are destroyed. A guard made later does not delay
    // the wait.
    future<> await_read_guards() {
        return _reads_phaser.advance_and_await();
    }

    // The number of entries in one batch of a scan whose caller has no reason to choose another
    // number, and in one page of a range erase. A batch or a page runs without a yield, so this
    // number also limits the time of one batch or page.
    static constexpr size_t default_scan_batch_size = 1024;

    class token_range_scan;

    // A scanned_entry gives the visit of a scan access to one entry of the index. The entry is
    // valid only inside the visit, so a scanned_entry cannot be copied or moved, and only the scan
    // can create one. It returns the key and the index entry as copies, and it reads the cached
    // partition through the index that holds the entry.
    class scanned_entry {
        const primary_index& _index;
        primary_index_key _key;
        const primary_index_entry& _e;

        scanned_entry(const primary_index& index, const primary_index_key& key, const primary_index_entry& e) noexcept
            : _index(index), _key(key), _e(e) {}

        friend class token_range_scan;
        friend class primary_index;
    public:
        scanned_entry(const scanned_entry&) = delete;
        scanned_entry& operator=(const scanned_entry&) = delete;

        primary_index_key key() const noexcept { return _key; }
        index_entry entry() const noexcept { return _e.entry(); }

        // Returns the cached partition of the entry, with its key. Returns nullopt when the cache
        // does not hold the entry or when the index does not read the cache. Counts a hit or a miss
        // and touches the LRU, like a point read does.
        std::optional<keyed_single_row_partition> read_cached(const schema& target_schema) const {
            _index.assert_locked();
            if (!_index.reads_cache()) {
                return std::nullopt;
            }
            return _index._cache_tracker->read_partition(_e, _key.token(), target_schema);
        }
    };

    // A cursor over the entries of a token range, in index key order: by token, then by key hash.
    // Each call of `next_batch()` seeks its first entry again, because an iterator into the tree is
    // not valid after the region is unlocked:
    // - After a batch that ends inside a token run, the next batch starts after the last key that
    //   the scan visited.
    // - After a batch that ends with a whole token run, the next batch starts after the token of
    //   that run, so that it does not visit a key that was inserted into the run after the batch.
    //   A reader sorts the keys of a token run only as a whole, so such a key would come out of
    //   ring order.
    // The scan is not a snapshot, so a batch sees the index as it is at the time of the call.
    class token_range_scan {
        const primary_index* _index;
        dht::token_range _range;
        std::optional<primary_index_key> _last_key;
        bool _exhausted = false;

    public:
        // A batch describes the entries that one call of `next_batch()` visited.
        //
        // `guard` keeps the locations of the visited entries readable. Hold it until all reads
        // of the records are complete.
        //
        // A batch holds whole token runs, so it stops before a token run that does not fit in
        // `max_entries`. A batch whose first token run alone is longer than `max_entries` holds
        // only the first `max_entries` entries of that run, and then `ends_inside_run` is true.
        // The next batch starts with the rest of the run, which it handles like a whole run.
        struct batch {
            index_read_guard guard;
            dht::token first_token;
            dht::token last_token;
            bool ends_inside_run;
        };

        token_range_scan(const primary_index& index, dht::token_range range) noexcept
            : _index(&index)
            , _range(std::move(range)) {
        }

        // Visits the entries of the next batch in index order, with `visit(const scanned_entry&)`,
        // and returns what the batch covered, or nullopt at the end of the range. The index region is
        // reclaim-locked around the visits, so an entry is valid inside `visit` and not after it.
        // A batch visits at most `max_entries` entries, and it looks at most at one entry more.
        // `visit` must not yield and must not insert into or erase from the index.
        // The caller must give a `max_entries` that is not 0.
        template <typename Visit>
        requires std::invocable<Visit, const scanned_entry&>
                && std::is_void_v<std::invoke_result_t<Visit, const scanned_entry&>>
        std::optional<batch> next_batch(size_t max_entries, Visit&& visit) {
            if (_exhausted) {
                return std::nullopt;
            }

            logalloc::reclaim_lock lock(_index->_region);
            auto [current, end] = _index->range_positions(_range);
            if (_last_key) {
                current = _index->_entries.upper_bound(*_last_key);
            }
            if (current == end) {
                _exhausted = true;
                _last_key.reset();
                return std::nullopt;
            }

            const auto first_token = current.key().token();
            batch next{
                .guard = _index->make_read_guard(),
                .first_token = first_token,
                .last_token = first_token,
                .ends_inside_run = false,
            };

            size_t entry_count = 0;
            primary_index_key last_key = current.key();
            while (current != end) {
                // The count stops one entry after the room of the batch, so that a long run
                // costs no more than a batch.
                const auto token = current.key().token();
                const size_t room = max_entries - entry_count;
                auto run_end = current;
                size_t run_count = 0;
                while (run_end != end && run_count <= room && run_end.key().token() == token) {
                    ++run_end;
                    ++run_count;
                }
                const bool run_fits = run_count <= room;
                if (!run_fits && entry_count != 0) {
                    break;
                }

                next.last_token = token;
                const size_t visit_count = std::min(run_count, room);
                for (size_t i = 0; i < visit_count; ++i, ++current) {
                    last_key = current.key();
                    visit(scanned_entry(*_index, last_key, *current));
                }
                entry_count += visit_count;
                if (!run_fits) {
                    next.ends_inside_run = true;
                    break;
                }
            }

            if (current == end) {
                _exhausted = true;
                _last_key.reset();
            } else if (next.ends_inside_run) {
                _last_key = last_key;
            } else {
                _last_key = primary_index_key(last_key.raw_token(), key_hash::max());
            }

            return next;
        }
    };

    token_range_scan scan(const dht::token_range& tr = dht::token_range()) const {
        return token_range_scan(*this, tr);
    }

    const schema_ptr& table_schema() const noexcept {
        return _table_schema;
    }

    // Makes `schema` the current schema of the table. The caller must not give a schema that is older
    // than the current one.
    void set_table_schema(schema_ptr schema) noexcept {
        _table_schema = std::move(schema);
    }

    void set_cache_enabled(bool enabled) noexcept {
        _cache_enabled = enabled;
    }

    future<> drain_cache() {
        if (_cache_used) {
            auto scan = this->scan();
            while (scan.next_batch(default_scan_batch_size, [this] (const scanned_entry& e) { evict_cached_partition(e._e); })) {
                co_await coroutine::maybe_yield();
            }
        }
    }

    // Returns the number of keys whose token is in the range, or nullopt when the range holds more
    // than `limit` keys. The count visits at most `limit` + 1 entries and does not yield.
    std::optional<uint64_t> count_keys_in_token_range(const dht::token_range& tr, uint64_t limit) const {
        logalloc::reclaim_lock lock(_region);
        auto [current, end] = range_positions(tr);
        uint64_t count = 0;
        for (; current != end; ++current) {
            if (count == limit) {
                return std::nullopt;
            }
            ++count;
        }
        return count;
    }

    // Returns what the index holds now.
    primary_index_usage get_usage() const noexcept {
        return {
            .key_count = _key_count,
            .entries_memory_usage = _key_count * sizeof(primary_index_entry),
            .memory_usage = _region.occupancy().used_space(),
            .live_record_bytes = _live_record_bytes,
        };
    }

    // Returns the occupancy of the index region, which also counts the free space in its segments.
    logalloc::occupancy_stats region_occupancy() const noexcept {
        return _region.occupancy();
    }

    // Returns the live records of the index counted by frame size.
    const utils::estimated_histogram& record_sizes() const noexcept {
        return _record_sizes.histogram();
    }

private:
    void evict_cached_partition(const primary_index_entry& e) noexcept {
        if (e._cached_entry) {
            _cache_tracker->evict(e);
        }
    }

    void space_accounting_on_record_added(record_location location) noexcept {
        _space_accounting.on_add_record(location);
        _live_record_bytes += location.size;
        _record_sizes.add(location.size);
    }

    void space_accounting_on_record_freed(record_location location) noexcept {
        if (location.size > _live_record_bytes) {
            on_fatal_internal_error(logstor_logger, fmt::format("freeing a record of {} bytes from an index holding {} live record bytes",
                    location.size, _live_record_bytes));
        }
        _space_accounting.on_free_record(location);
        _live_record_bytes -= location.size;
        _record_sizes.remove(location.size);
    }

    void space_accounting_on_record_moved(record_location from, record_location to) noexcept {
        if (from.size > _live_record_bytes) {
            on_fatal_internal_error(logstor_logger, fmt::format("moving a record of {} bytes in an index holding {} live record bytes",
                    from.size, _live_record_bytes));
        }
        _space_accounting.on_move_record(from, to);
        if (from.size != to.size) {
            _live_record_bytes += to.size;
            _live_record_bytes -= from.size;
            _record_sizes.remove(from.size);
            _record_sizes.add(to.size);
        }
    }

    // Evicts the cached partition of an entry that the tree erases, and frees its record in the
    // accounting.
    void dispose_entry(primary_index_entry* e) noexcept {
        evict_cached_partition(*e);
        space_accounting_on_record_freed(e->location());
        --_key_count;
    }

    // Returns the first entry in `tr` and the entry after the last entry in `tr`, or end() for both
    // when the range holds no token.
    auto range_positions(this auto& self, const dht::token_range& tr)
            -> std::pair<decltype(self._entries.begin()), decltype(self._entries.end())> {
        self.assert_locked();
        const auto bounds = raw_token_bounds::of(tr);
        if (!bounds) {
            return {self._entries.end(), self._entries.end()};
        }
        const primary_index_key first_key(dht::raw_token(bounds->first), key_hash::min());
        const primary_index_key last_key(dht::raw_token(bounds->last), key_hash::max());
        return {self._entries.lower_bound(first_key), self._entries.upper_bound(last_key)};
    }
};

}
