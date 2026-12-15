/*
 * Copyright (C) 2018-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/data_listeners.hh"
#include "replica/database.hh"
#include "readers/filtering.hh"
#include "utils/error_injection.hh"

#include <seastar/coroutine/as_future.hh>
#include <seastar/coroutine/exception.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/core/smp.hh>

#include <queue>
#include <tuple>
#include <utility>
#include <vector>

extern logging::logger dblog;

namespace db {

void data_listeners::install(data_listener* listener) {
    _listeners.emplace(listener);
    dblog.debug("data_listeners: install listener {}", fmt::ptr(listener));
}

void data_listeners::uninstall(data_listener* listener) {
    dblog.debug("data_listeners: uninstall listener {}", fmt::ptr(listener));
    _listeners.erase(listener);
}

bool data_listeners::exists(data_listener* listener) const {
    return _listeners.contains(listener);
}

mutation_reader data_listeners::on_read(const schema_ptr& s, const dht::partition_range& range,
        const query::partition_slice& slice, mutation_reader&& rd) {
    for (auto&& li : _listeners) {
        rd = li->on_read(s, range, slice, std::move(rd));
    }
    return std::move(rd);
}

void data_listeners::on_write(const schema_ptr& s, const frozen_mutation& m) {
    for (auto&& li : _listeners) {
        li->on_write(s, m);
    }
}

toppartitions_item_key::operator sstring() const {
    return fmt::to_string(key.key().with_schema(*schema));
}

toppartitions_data_listener::toppartitions_data_listener(replica::database& db, std::unordered_set<std::tuple<sstring, sstring>, utils::tuple_hash> table_filters,
        std::unordered_set<sstring> keyspace_filters, size_t capacity)
        : _db(db), _keyspace_filters(std::move(keyspace_filters)), _include_all(table_filters.empty() && _keyspace_filters.empty())
        , _top_k_read(capacity, toppartitions_query::max_sampler_key_bytes)
        , _top_k_write(capacity, toppartitions_query::max_sampler_key_bytes) {
    // A table missing now matches nothing, as does one created later under the same name.
    for (auto& [ks, cf] : table_filters) {
        if (_db.has_schema(ks, cf)) {
            _table_filters.insert(_db.find_uuid(ks, cf));
        }
    }
    dblog.debug("toppartitions_data_listener: installing {}", fmt::ptr(this));
    _db.data_listeners().install(this);
}

toppartitions_data_listener::~toppartitions_data_listener() {
    dblog.debug("toppartitions_data_listener: uninstalling {}", fmt::ptr(this));
    _db.data_listeners().uninstall(this);
}

future<> toppartitions_data_listener::stop() {
    dblog.debug("toppartitions_data_listener: stopping {}", fmt::ptr(this));
    return make_ready_future<>();
}

bool toppartitions_data_listener::includes(const schema& s) const {
    return _include_all || _table_filters.contains(s.id()) || _keyspace_filters.contains(s.ks_name());
}

mutation_reader toppartitions_data_listener::on_read(const schema_ptr& s, const dht::partition_range& range,
        const query::partition_slice& slice, mutation_reader&& rd) {
    if (includes(*s)) {
        dblog.trace("toppartitions_data_listener::on_read: {}.{}", s->ks_name(), s->cf_name());
        return make_filtering_reader(std::move(rd), [zis = this->weak_from_this(), s = std::move(s)] (const dht::decorated_key& dk) {
            // The data query may be executing after the toppartitions_data_listener object has been removed, so check
            if (zis && zis->_top_k_read.valid()) {
                try {
                    utils::get_local_injector().inject("toppartitions_sample_fail", [] { throw std::runtime_error("toppartitions_sample_fail"); });
                    zis->_top_k_read.append(toppartitions_item_key{s, dk});
                } catch (...) {
                    // A failed sample must not fail the read; invalidating the sampler makes the run report it.
                    dblog.warn("toppartitions: sampling a read failed, the run will fail: {}", std::current_exception());
                    zis->_top_k_read.invalidate();
                }
            }
            return true;
        });
    }

    return std::move(rd);
}

void toppartitions_data_listener::on_write(const schema_ptr& s, const frozen_mutation& m) {
    if (includes(*s)) {
        dblog.trace("toppartitions_data_listener::on_write: {}.{}", s->ks_name(), s->cf_name());
        if (!_top_k_write.valid()) {
            return;
        }
        try {
            utils::get_local_injector().inject("toppartitions_sample_fail", [] { throw std::runtime_error("toppartitions_sample_fail"); });
            _top_k_write.append(toppartitions_item_key{s, m.decorated_key(*s)});
        } catch (...) {
            // A failed sample must not fail the write, which is already in the commitlog;
            // invalidating the sampler makes the run report it.
            dblog.warn("toppartitions: sampling a write failed, the run will fail: {}", std::current_exception());
            _top_k_write.invalidate();
        }
    }
}

future<toppartitions_data_listener::global_top_k_results>
toppartitions_data_listener::globalize(top_k::results r) {
    toppartitions_data_listener::global_top_k_results n;
    n.reserve(r.size());
    for (auto&& e : r) {
        n.emplace_back(global_top_k_result{toppartitions_global_item_key(std::move(e.item)), e.count, e.error});
        co_await coroutine::maybe_yield();
    }
    co_return n;
}

toppartitions_query::toppartitions_query(sharded<replica::database>& xdb, std::unordered_set<std::tuple<sstring, sstring>, utils::tuple_hash>&& table_filters,
        std::unordered_set<sstring>&& keyspace_filters, std::chrono::milliseconds duration, size_t list_size, size_t capacity)
        : _xdb(xdb), _table_filters(std::move(table_filters)), _keyspace_filters(std::move(keyspace_filters))
        , _duration(std::min(duration, max_duration)), _list_size(list_size), _capacity(capacity),
          _query(std::make_unique<sharded<toppartitions_data_listener>>()) {
    // Each shard's samplers are sized by capacity, and a zero-capacity one asserts on its first key.
    // The REST API and EXECUTE COMMAND reject 0 with their own errors before getting here.
    if (capacity == 0) {
        throw std::invalid_argument("toppartitions capacity must be positive");
    }
    if (duration > max_duration) {
        dblog.warn("toppartitions_query: duration {} is above the maximum, using {}", duration, max_duration);
    }
    dblog.debug("toppartitions_query on {} column families and {} keyspaces", !_table_filters.empty() ? std::to_string(_table_filters.size()) : "all",
                !_keyspace_filters.empty() ? std::to_string(_keyspace_filters.size()) : "all");
}

future<> toppartitions_query::scatter() {
    // start() can fail before it sets up its own cleanup, leaving instances that ~sharded() asserts on.
    auto f = co_await coroutine::as_future(_query->start(std::ref(_xdb), _table_filters, _keyspace_filters, _capacity));
    if (f.failed()) {
        co_await _query->stop();
        co_await coroutine::return_exception_ptr(f.get_exception());
    }
}

thread_local semaphore toppartitions_query::_run_slots{toppartitions_query::max_concurrent_runs};

size_t toppartitions_query::run_limit(run_priority priority) {
    switch (priority) {
    case run_priority::rest_api: return max_concurrent_runs - 1;
    case run_priority::superuser: return max_concurrent_runs;
    }
    std::abort();
}

future<toppartitions_query::run_slot> toppartitions_query::try_reserve_run(run_priority priority) {
    return smp::submit_to(0, [priority] {
        auto reserved = ssize_t(max_concurrent_runs - run_limit(priority));
        if (_run_slots.available_units() <= reserved) {
            return run_slot();
        }
        return make_foreign(std::make_unique<semaphore_units<>>(consume_units(_run_slots, 1)));
    });
}

using top_t = toppartitions_data_listener::global_top_k_results;
using shard_tops = std::vector<foreign_ptr<std::unique_ptr<std::tuple<top_t, top_t>>>>;

// Merges the per-shard lists std::get<Kind> of `tops`, each in descending count order, into `into`.
// Taking entries in descending count order across all lists puts each new key at the low end of
// `into` in O(1), where appending in any other order walks `into`'s count buckets on every insert.
// Once a key does not fit in `into` (by capacity or key bytes), it and every later key not yet
// in `into` are skipped rather than evicting one: their counts are at most the lowest one kept,
// so they could only rank by adding up counts from several shards, which happens only when a
// partition moved between shards during the window.
// Entries are read where their shard left them and only the kept ones are stored here, so this
// shard holds at most `into`'s capacity and key bytes, not every shard's.
template <size_t Kind>
static future<> merge_by_count(toppartitions_data_listener::top_k& into, const shard_tops& tops) {
    auto list = [&] (size_t i) -> const top_t& { return std::get<Kind>(*tops[i]); };
    // (count of the list's next entry, list index)
    std::priority_queue<std::pair<unsigned, size_t>> next;
    std::vector<size_t> pos(tops.size(), 0);
    bool full = false;
    for (size_t i = 0; i < tops.size(); ++i) {
        if (!list(i).empty()) {
            next.emplace(list(i)[0].count, i);
        }
    }
    while (!next.empty()) {
        auto i = next.top().second;
        next.pop();
        auto& r = list(i)[pos[i]];
        // Localized here, rather than in a map_reduce reducer, since it may have to wait for
        // this shard to catch up with the schema of the other shards.
        toppartitions_item_key key(co_await r.item.schema.get(db::no_timeout), r.item.key);
        bool held = into.contains(key);
        // Later keys, with lower counts, must not take the place of one that did not fit.
        full = full || (!held && !into.fits(key));
        if (held || !full) {
            into.append(std::move(key), r.count, r.error);
        }
        if (++pos[i] < list(i).size()) {
            next.emplace(list(i)[pos[i]].count, i);
        }
        co_await coroutine::maybe_yield();
    }
}

future<> toppartitions_query::stop() noexcept {
    return _query->stop();
}

future<toppartitions_query::results> toppartitions_query::gather(unsigned res_size) {
    dblog.debug("toppartitions_query::gather");

    auto map = [res_size] (toppartitions_data_listener& listener) -> future<foreign_ptr<std::unique_ptr<std::tuple<top_t, top_t>>>> {
        dblog.trace("toppartitions_query::map_reduce with listener {}", fmt::ptr(&listener));
        // End the window on this shard: stop sampling new operations and take both samplers at
        // the same moment. Readers started earlier keep appending to the listener, now into fresh
        // samplers, so these can be read with yields.
        listener._db.data_listeners().uninstall(&listener);
        auto rd_k = std::exchange(listener._top_k_read, toppartitions_data_listener::top_k(listener._top_k_read.capacity(), max_sampler_key_bytes));
        auto wr_k = std::exchange(listener._top_k_write, toppartitions_data_listener::top_k(listener._top_k_write.capacity(), max_sampler_key_bytes));
        top_t rd = co_await toppartitions_data_listener::globalize(co_await rd_k.top_gently(res_size));
        top_t wr = co_await toppartitions_data_listener::globalize(co_await wr_k.top_gently(res_size));
        co_return make_foreign(std::make_unique<std::tuple<top_t, top_t>>(std::move(rd), std::move(wr)));
    };
    results res{res_size};
    std::exception_ptr ex;
    try {
        auto tops = co_await _query->map(map);
        co_await merge_by_count<0>(res.read, tops);
        co_await merge_by_count<1>(res.write, tops);
    } catch (...) {
        ex = std::current_exception();
        dblog.error("toppartitions_query::gather: {}", ex);
    }
    dblog.debug("toppartitions_query::gather: stopping query");
    co_await _query->stop();
    dblog.debug("toppartitions_query::gather: query stopped");
    if (ex) {
        co_return coroutine::exception(std::move(ex));
    }
    co_return res;
}

} // namespace db
