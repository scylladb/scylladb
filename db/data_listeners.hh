/*
 * Copyright (C) 2018-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <seastar/core/sharded.hh>
#include <seastar/core/future.hh>  // IWYU pragma: keep
#include <seastar/core/semaphore.hh>
#include <seastar/core/weak_ptr.hh>

#include "utils/hash.hh"
#include "schema/schema_fwd.hh"
#include "readers/mutation_reader.hh"
#include "utils/top_k.hh"
#include "schema/schema_registry.hh"

#include <set>

class frozen_mutation;

namespace db {

class data_listener {
public:
    virtual ~data_listener() = default;
    // Invoked for each write, with partition granularity.
    // The schema_ptr passed is the one which corresponds to the incoming mutation, not the current schema of the table.
    virtual void on_write(const schema_ptr&, const frozen_mutation&) { }

    // Invoked for each query (both data query and mutation query) when a mutation reader is created.
    // Paging queries may invoke this once for a page, or less often, depending on whether they hit in the querier cache or not.
    //
    // The mutation_reader passed to this method is the reader from which the query results are built (uncompacted).
    // This method replaces that reader with the one returned from this method.
    // This allows the listener to install on-the-fly processing for the mutation stream.
    //
    // The schema_ptr passed is the one which corresponds to the reader, not the current schema of the table.
    virtual mutation_reader on_read(const schema_ptr& s, const dht::partition_range& range,
            const query::partition_slice& slice, mutation_reader&& rd) {
        return std::move(rd);
    }
};

class data_listeners {
    std::set<data_listener*> _listeners;

public:
    void install(data_listener* listener);
    void uninstall(data_listener* listener);

    mutation_reader on_read(const schema_ptr& s, const dht::partition_range& range,
            const query::partition_slice& slice, mutation_reader&& rd);
    void on_write(const schema_ptr& s, const frozen_mutation& m);

    bool exists(data_listener* listener) const;
    bool empty() const { return _listeners.empty(); }
};


struct toppartitions_item_key {
    schema_ptr schema;
    dht::decorated_key key;

    toppartitions_item_key(const schema_ptr& schema, const dht::decorated_key& key) : schema(schema), key(key) {}
    // Copying the key allocates, so it is not noexcept: an allocation failure must fail the sample, not terminate.
    toppartitions_item_key(const toppartitions_item_key&) = default;
    // Containers such as chunked_vector need a noexcept move, which the copy no longer provides.
    toppartitions_item_key(toppartitions_item_key&&) noexcept = default;
    toppartitions_item_key& operator=(const toppartitions_item_key&) = default;
    toppartitions_item_key& operator=(toppartitions_item_key&&) noexcept = default;

    struct hash {
        size_t operator()(const toppartitions_item_key& k) const {
            return std::hash<dht::token>()(k.key.token());
        }
    };

    struct comp {
        bool operator()(const toppartitions_item_key& k1, const toppartitions_item_key& k2) const {
            return k1.schema->id() == k2.schema->id() && k1.key.equal(*k2.schema, k2.key);
        }
    };

    // The bytes a sampler holds for the key, beyond its fixed-size entry.
    struct weight {
        size_t operator()(const toppartitions_item_key& k) const {
            return k.key.key().representation().size();
        }
    };

    explicit operator sstring() const;
};

// Like toppartitions_item_key, but uses global_schema_ptr, so can be safely transported across shards
struct toppartitions_global_item_key {
    global_schema_ptr schema;
    dht::decorated_key key;

    toppartitions_global_item_key(toppartitions_item_key&& tik) : schema(std::move(tik.schema)), key(std::move(tik.key)) {}
};

class toppartitions_data_listener : public data_listener, public weakly_referencable<toppartitions_data_listener> {
    friend class toppartitions_query;

    replica::database& _db;
    // Resolved once, so the read and write paths do not build a name tuple per operation.
    std::unordered_set<table_id> _table_filters;
    std::unordered_set<sstring> _keyspace_filters;
    bool _include_all;

    bool includes(const schema& s) const;

public:
    using top_k = utils::space_saving_top_k<toppartitions_item_key, toppartitions_item_key::hash, toppartitions_item_key::comp,
            toppartitions_item_key::weight>;
    // Like top_k::results, but can be transported across shards.
    struct global_top_k_result {
        toppartitions_global_item_key item;
        unsigned count;
        unsigned error;
    };
    using global_top_k_results = utils::chunked_vector<global_top_k_result>;
public:
    static future<global_top_k_results> globalize(top_k::results r);
private:
    top_k _top_k_read;
    top_k _top_k_write;

public:
    toppartitions_data_listener(replica::database& db, std::unordered_set<std::tuple<sstring, sstring>, utils::tuple_hash> table_filters, std::unordered_set<sstring> keyspace_filters, size_t capacity);
    ~toppartitions_data_listener();

    virtual mutation_reader on_read(const schema_ptr& s, const dht::partition_range& range,
            const query::partition_slice& slice, mutation_reader&& rd) override;

    virtual void on_write(const schema_ptr& s, const frozen_mutation& m) override;

    future<> stop();
};

class toppartitions_query {
    sharded<replica::database>& _xdb;
    std::unordered_set<std::tuple<sstring, sstring>, utils::tuple_hash> _table_filters;
    std::unordered_set<sstring> _keyspace_filters;
    std::chrono::milliseconds _duration;
    size_t _list_size;
    size_t _capacity;
    std::unique_ptr<sharded<toppartitions_data_listener>> _query;

    // Only used on shard 0.
    static thread_local semaphore _run_slots;

public:
    // Each shard keeps up to this many read and write entries for the whole window.
    static constexpr size_t max_capacity = 10000;
    // ...and up to this many bytes of partition keys in each, which bounds a sampler whatever its
    // capacity and keys: 10000 keys of up to ~200 bytes fit, so with typical keys only the capacity
    // binds, while large keys make a sampler track fewer of them (with larger errors) rather than
    // take up to 10000 x 64 KiB. gather() copies each sampler at most once more, and the merged
    // result and the response rendered from it hold at most this many key bytes per kind.
    static constexpr size_t max_sampler_key_bytes = 2 << 20;
    // A single-component key of the largest size (64 KiB) fits. A compound key can be larger;
    // one larger than this is not sampled.
    static_assert(max_sampler_key_bytes >= std::numeric_limits<uint16_t>::max());
    // Bounds how long a REST run holds its slot; a longer duration is reduced to it.
    // EXECUTE COMMAND toppartitions rejects a duration above its own, lower limit.
    static constexpr std::chrono::milliseconds max_duration = std::chrono::hours(1);
    // Each run installs listeners on every shard, so the bound is node-wide.
    static constexpr size_t max_concurrent_runs = 4;

    // Released when destroyed, on shard 0, whatever happens to the run. Null when no slot was free.
    using run_slot = foreign_ptr<std::unique_ptr<semaphore_units<>>>;
    // The REST API (and so nodetool) can take all slots but one, which is left for superuser CQL
    // runs. Never waits, so a run in a starved service level cannot hold up a waiting one.
    enum class run_priority { rest_api, superuser };
    static future<run_slot> try_reserve_run(run_priority priority);
    // How many runs of this priority can be in progress at once.
    static size_t run_limit(run_priority priority);

    toppartitions_query(seastar::sharded<replica::database>& xdb, std::unordered_set<std::tuple<sstring, sstring>, utils::tuple_hash>&& table_filters,
        std::unordered_set<sstring>&& keyspace_filters, std::chrono::milliseconds duration, size_t list_size, size_t capacity);

    struct results {
        toppartitions_data_listener::top_k read;
        toppartitions_data_listener::top_k write;

        results(size_t capacity) : read(capacity, max_sampler_key_bytes), write(capacity, max_sampler_key_bytes) {}
    };

    std::chrono::milliseconds duration() const { return _duration; }
    size_t list_size() const { return _list_size; }
    size_t capacity() const { return _capacity; }

    future<> scatter();
    future<results> gather(unsigned results_size = 256);
    // Stops the listeners if gather() could not; a no-op after it did.
    future<> stop() noexcept;
};

} // namespace db
