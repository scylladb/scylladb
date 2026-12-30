/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <memory>
#include <utility>

#include <boost/intrusive/list.hpp>
#include <boost/intrusive/set.hpp>

#include "utils/bloom_filter.hh"
#include "utils/i_filter.hh"

namespace sstables {

class sstable;
class pooled_bloom_filter;

// The use of a Bloom filter by an sstable. A filter exists as long as it has users.
class bloom_filter_user {
    using link_type = boost::intrusive::list_member_hook<boost::intrusive::link_mode<boost::intrusive::auto_unlink>>;

    sstable& _sstable;
    pooled_bloom_filter* _filter = nullptr;
    link_type _link;
public:
    using list_type = boost::intrusive::list<bloom_filter_user,
            boost::intrusive::member_hook<bloom_filter_user, link_type, &bloom_filter_user::_link>,
            boost::intrusive::constant_time_size<false>>;

    explicit bloom_filter_user(sstable& sst) noexcept : _sstable(sst) {}
    bloom_filter_user(bloom_filter_user&&) = delete;
    ~bloom_filter_user() { stop_using(); }

    sstable& get_sstable() const noexcept { return _sstable; }
    // Null before the filter is loaded or created, and after stop_using().
    pooled_bloom_filter* get() const noexcept { return _filter; }
    bool is_only_user() const noexcept;
    void use(std::unique_ptr<pooled_bloom_filter> filter) noexcept;
    // Uses the filter that `other` uses.
    void share(const bloom_filter_user& other) noexcept;
    // Deletes the filter if it has no other user.
    void stop_using() noexcept;
    // Whether the key, or hashed key, passes the filter.
    bool is_present(const auto& key) const;
};

// A Bloom filter in memory, and the sstables which use it. The sstables manager has
// a pool of them, and reclaims and reloads their memory.
class pooled_bloom_filter {
    using pool_link_type = boost::intrusive::list_member_hook<boost::intrusive::link_mode<boost::intrusive::auto_unlink>>;
    using reclaimed_link_type = boost::intrusive::set_member_hook<boost::intrusive::link_mode<boost::intrusive::auto_unlink>>;

    // Never null.
    utils::filter_ptr _filter;
    // The memory that reloading the filter takes, if it was reclaimed.
    size_t _reclaimed_memory = 0;
    bloom_filter_user::list_type _users;
    pool_link_type _pool_link;
    reclaimed_link_type _reclaimed_link;

    friend class bloom_filter_user;

    struct less_reclaimed_memory {
        bool operator()(const pooled_bloom_filter& a, const pooled_bloom_filter& b) const noexcept {
            return a._reclaimed_memory < b._reclaimed_memory;
        }
    };
public:
    using pool_type = boost::intrusive::list<pooled_bloom_filter,
            boost::intrusive::member_hook<pooled_bloom_filter, pool_link_type, &pooled_bloom_filter::_pool_link>,
            boost::intrusive::constant_time_size<false>>;
    // Those which were reclaimed, the smallest first.
    using reclaimed_set_type = boost::intrusive::multiset<pooled_bloom_filter,
            boost::intrusive::member_hook<pooled_bloom_filter, reclaimed_link_type, &pooled_bloom_filter::_reclaimed_link>,
            boost::intrusive::constant_time_size<false>,
            boost::intrusive::compare<less_reclaimed_memory>>;

    explicit pooled_bloom_filter(utils::filter_ptr filter) noexcept : _filter(std::move(filter)) {}
    pooled_bloom_filter(pooled_bloom_filter&&) = delete;

    utils::i_filter& filter() const noexcept { return *_filter; }
    size_t memory_size() const { return _filter->memory_size(); }
    size_t reclaimed_memory() const noexcept { return _reclaimed_memory; }
    const bloom_filter_user::list_type& users() const noexcept { return _users; }
    bool is_in_pool() const noexcept { return _pool_link.is_linked(); }

    // Replaces the filter with one that passes all keys. Returns the size of the
    // freed memory.
    size_t reclaim() {
        auto size = memory_size();
        if (size) {
            _filter = std::make_unique<utils::filter::always_present_filter>();
            _reclaimed_memory = size;
        }
        return size;
    }
    void set_reloaded(utils::filter_ptr filter) noexcept {
        _filter = std::move(filter);
        _reclaimed_memory = 0;
    }
};

inline bool bloom_filter_user::is_only_user() const noexcept {
    return _filter && &_filter->_users.front() == this && &_filter->_users.back() == this;
}

inline void bloom_filter_user::use(std::unique_ptr<pooled_bloom_filter> filter) noexcept {
    stop_using();
    _filter = filter.release();
    _filter->_users.push_back(*this);
}

inline void bloom_filter_user::share(const bloom_filter_user& other) noexcept {
    if (_filter == other._filter) {
        return;
    }
    stop_using();
    _filter = other._filter;
    if (_filter) {
        _filter->_users.push_back(*this);
    }
}

inline void bloom_filter_user::stop_using() noexcept {
    _link.unlink();
    auto filter = std::exchange(_filter, nullptr);
    if (filter && filter->_users.empty()) {
        delete filter;
    }
}

inline bool bloom_filter_user::is_present(const auto& key) const {
    return !_filter || _filter->filter().is_present(key);
}

}
