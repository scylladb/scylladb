/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#pragma once

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>

#include "replica/logstor/types.hh"
#include "utils/allocation_strategy.hh"
#include "utils/array-search.hh"
#include "utils/assert.hh"

namespace replica::logstor {

// A B+tree that maps each index key to a value, and keeps the values in its leaves, so that a key
// costs no allocation and no pointer of its own. The primary index keeps its entries in it.
//
// A node splits each key into the token and the hash, and keeps the tokens in one array and the
// hashes in another array. A search scans the tokens with SIMD instructions, and compares the hash
// only for a key with the token of the search key. A leaf keeps the values in a third array, in
// the order of their keys.
//
// The nodes live in the LSA region of the current allocator. LSA moves a node with its move
// constructor, which repairs every pointer to the node: the kid pointer in the parent or the root
// pointer of the tree, the links of the neighbour leaves and the parent pointers of the kids. A
// value moves with its own move constructor, so a value can hold an entangled link.
//
// An iterator and a position are valid only while the tree does not change and the region does
// not move its objects, that is under a reclaim lock of the region.
//
// The capacities are template parameters only for tests, which use small nodes to make the tree
// deep.
template <typename Value, size_t LeafCapacity = 32, size_t InnerCapacity = 32>
class index_tree {
    struct node_base;
    struct inner;
    struct leaf;

public:
    static_assert(LeafCapacity % 4 == 0 && InnerCapacity % 4 == 0, "array_search_gt() needs a capacity that is a multiple of 4");
    static_assert(LeafCapacity >= 8 && InnerCapacity >= 4);
    static_assert(LeafCapacity < 65536 && InnerCapacity < 65536);
    static_assert(std::is_nothrow_move_constructible_v<Value> && std::is_nothrow_destructible_v<Value>);

    // Where a key is, or where an insert puts it: a leaf, an index in the leaf, and whether the
    // key is there.
    struct position {
        leaf* l = nullptr;
        size_t index = 0;
        bool match = false;
    };

    class iterator {
        leaf* _leaf = nullptr;
        size_t _index = 0;

        iterator(leaf* l, size_t index) noexcept : _leaf(l), _index(index) {
            if (_leaf && _index == _leaf->count) {
                _leaf = _leaf->next;
                _index = 0;
            }
        }

        friend class index_tree;
    public:
        iterator() noexcept = default;

        Value& operator*() const noexcept { return _leaf->value(_index); }
        Value* operator->() const noexcept { return _leaf->value_ptr(_index); }
        primary_index_key key() const noexcept { return make_key(_leaf->tokens[_index], _leaf->hashes[_index]); }

        iterator& operator++() noexcept {
            if (++_index == _leaf->count) {
                _leaf = _leaf->next;
                _index = 0;
            }
            return *this;
        }
        bool operator==(const iterator&) const noexcept = default;
    };

    index_tree() noexcept = default;
    index_tree(const index_tree&) = delete;
    index_tree& operator=(const index_tree&) = delete;

    index_tree(index_tree&& o) noexcept : _root(std::exchange(o._root, nullptr)) {
        if (_root) {
            _root->up = this;
        }
    }

    // The caller must clear the tree before it destroys the tree, because only the caller knows
    // how to dispose of the values.
    ~index_tree() {
        SCYLLA_ASSERT(!_root);
    }

    bool empty() const noexcept { return !_root; }

    iterator begin() const noexcept {
        if (!_root) {
            return end();
        }
        node_base* n = _root;
        while (!n->is_leaf()) {
            n = static_cast<inner*>(n)->kids[0];
        }
        return iterator(static_cast<leaf*>(n), 0);
    }

    iterator end() const noexcept { return iterator(); }

    position locate(const primary_index_key& key) const noexcept {
        if (!_root) {
            return {};
        }
        const int64_t token = key.raw_token().value;
        const key_hash& hash = key.hash();
        node_base* n = _root;
        while (!n->is_leaf()) {
            auto* in = static_cast<inner*>(n);
            n = in->kids[upper_index<InnerCapacity>(in->tokens, in->hashes, in->count, token, hash)];
        }
        auto* l = static_cast<leaf*>(n);
        const size_t i = upper_index<LeafCapacity>(l->tokens, l->hashes, l->count, token, hash);
        if (i > 0 && l->tokens[i - 1] == token && l->hashes[i - 1] == hash) {
            return {l, i - 1, true};
        }
        return {l, i, false};
    }

    // Returns the iterator of the key at `pos`, or of the first key after `pos` when `pos` has no
    // match.
    iterator at(const position& pos) const noexcept {
        return iterator(pos.l, pos.index);
    }

    iterator find(const primary_index_key& key) const noexcept {
        const auto pos = locate(key);
        return pos.match ? at(pos) : end();
    }

    iterator lower_bound(const primary_index_key& key) const noexcept {
        return at(locate(key));
    }

    iterator upper_bound(const primary_index_key& key) const noexcept {
        const auto pos = locate(key);
        return iterator(pos.l, pos.index + pos.match);
    }

    // Inserts `key` with a value made of `args` at the position that locate() gave for the key.
    // Allocates nodes only when a leaf splits, and allocates all of them before it changes the
    // tree, so a throw leaves the tree as it was.
    // The caller must make sure that the key is not in the tree and that the tree did not change
    // after the call of locate().
    template <typename... Args>
    iterator emplace(position pos, const primary_index_key& key, Args&&... args) {
        SCYLLA_ASSERT(!pos.match);
        Value v(std::forward<Args>(args)...);
        const int64_t token = key.raw_token().value;
        const key_hash& hash = key.hash();

        if (!_root) {
            auto* l = current_allocator().construct<leaf>();
            l->flags |= flag_root;
            l->up = this;
            _root = l;
            put(*l, 0, token, hash, std::move(v));
            return iterator(l, 0);
        }

        leaf* l = pos.l;
        size_t i = pos.index;
        if (l->count == LeafCapacity && !try_push(l, i, token, hash)) {
            return split_and_put(l, i, token, hash, std::move(v));
        }
        put(*l, i, token, hash, std::move(v));
        return iterator(l, i);
    }

    // Erases the key of `it`, and calls `dispose(Value*)` before it destroys the value. Never
    // allocates.
    template <typename Disposer>
    void erase_and_dispose(iterator it, Disposer&& dispose) noexcept {
        erase_in_leaf(it._leaf, it._index, it._index + 1, dispose);
        fix_leaf(it._leaf);
    }

    // Erases the keys from `first` to the key before `last`, and calls `dispose(Value*)` before
    // it destroys each value. Never allocates.
    // The erase closes the gap in each leaf with one move of the keys after the gap, and frees a
    // leaf whose keys it erases all, so it moves few values.
    template <typename Disposer>
    void erase_and_dispose(iterator first, iterator last, Disposer&& dispose) noexcept {
        // The fix of a leaf moves keys between the leaves, so the erase finds its place again by
        // key after each leaf.
        const std::optional<primary_index_key> end_key = last == end() ? std::nullopt : std::make_optional(last.key());
        auto before_end = [&] (const leaf& l, size_t i) {
            return !end_key || less(l.tokens[i], l.hashes[i], end_key->raw_token().value, end_key->hash());
        };
        iterator it = first;
        while (it != end() && before_end(*it._leaf, it._index)) {
            leaf* l = it._leaf;
            size_t to = it._index + 1;
            while (to < l->count && before_end(*l, to)) {
                ++to;
            }
            const auto next = to == l->count && l->next ? std::make_optional(make_key(l->next->tokens[0], l->next->hashes[0])) : std::nullopt;
            erase_in_leaf(l, it._index, to, dispose);
            fix_leaf(l);
            if (!next) {
                return;
            }
            it = lower_bound(*next);
        }
    }

    // Erases all keys, and calls `dispose(Value*)` before it destroys each value.
    template <typename Disposer>
    void clear_and_dispose(Disposer&& dispose) noexcept {
        if (_root) {
            destroy_subtree(_root, dispose);
            _root = nullptr;
        }
    }

    // Checks every invariant of the tree, and returns the number of keys. Aborts at a broken
    // invariant.
    size_t check() const;

private:
    static constexpr int64_t unused_token = utils::simple_key_unused_value;
    static constexpr size_t leaf_min = LeafCapacity / 2;
    static constexpr size_t inner_min = InnerCapacity / 2;

    static constexpr uint16_t flag_leaf = 1;
    static constexpr uint16_t flag_root = 2;

    struct node_base {
        uint16_t count = 0;
        uint16_t flags;
        // The parent inner node, or the tree for the root.
        void* up = nullptr;

        explicit node_base(uint16_t f) noexcept : flags(f) {}

        bool is_leaf() const noexcept { return flags & flag_leaf; }
        bool is_root() const noexcept { return flags & flag_root; }
        inner* parent() const noexcept { return static_cast<inner*>(up); }
        index_tree* owner() const noexcept { return static_cast<index_tree*>(up); }

        // Makes the parent or the tree point to this node instead of `old`.
        void repair_up(const node_base* old) noexcept {
            if (is_root()) {
                owner()->_root = this;
            } else {
                parent()->kids[parent()->kid_index(old)] = this;
            }
        }
    };

    // An inner node. kids[i] holds the keys that are less than key i, and kids[i + 1] holds the
    // keys that are not less than key i.
    struct inner : node_base {
        int64_t tokens[InnerCapacity];
        key_hash hashes[InnerCapacity];
        node_base* kids[InnerCapacity + 1];

        inner() noexcept : node_base(0) {
            std::fill_n(tokens, InnerCapacity, unused_token);
        }

        inner(inner&& o) noexcept : node_base(o.flags) {
            this->count = o.count;
            this->up = o.up;
            std::memcpy(tokens, o.tokens, sizeof(tokens));
            std::memcpy(hashes, o.hashes, sizeof(key_hash) * o.count);
            std::memcpy(kids, o.kids, sizeof(node_base*) * (o.count + 1));
            for (size_t i = 0; i <= this->count; ++i) {
                kids[i]->up = this;
            }
            this->repair_up(&o);
        }

        size_t kid_index(const node_base* n) const noexcept {
            for (size_t i = 0; i <= this->count; ++i) {
                if (kids[i] == n) {
                    return i;
                }
            }
            SCYLLA_ASSERT(false && "a node is not a kid of its parent");
            __builtin_unreachable();
        }

        // Inserts the key (token, hash) at index i, and the kid `n` right of it.
        void insert_at(size_t i, int64_t token, const key_hash& hash, node_base* n) noexcept {
            const size_t c = this->count;
            std::memmove(tokens + i + 1, tokens + i, sizeof(int64_t) * (c - i));
            std::memmove(hashes + i + 1, hashes + i, sizeof(key_hash) * (c - i));
            std::memmove(kids + i + 2, kids + i + 1, sizeof(node_base*) * (c - i));
            tokens[i] = token;
            hashes[i] = hash;
            kids[i + 1] = n;
            n->up = this;
            this->count = c + 1;
        }

        // Removes kid j and one key next to it: the key left of the kid, or key 0 for kid 0.
        void remove_kid(size_t j) noexcept {
            const size_t c = this->count;
            const size_t k = j > 0 ? j - 1 : 0;
            std::memmove(tokens + k, tokens + k + 1, sizeof(int64_t) * (c - k - 1));
            std::memmove(hashes + k, hashes + k + 1, sizeof(key_hash) * (c - k - 1));
            std::memmove(kids + j, kids + j + 1, sizeof(node_base*) * (c - j));
            tokens[c - 1] = unused_token;
            this->count = c - 1;
        }
    };

    struct leaf : node_base {
        leaf* prev = nullptr;
        leaf* next = nullptr;
        int64_t tokens[LeafCapacity];
        key_hash hashes[LeafCapacity];
        alignas(Value) std::byte storage[sizeof(Value) * LeafCapacity];

        leaf() noexcept : node_base(flag_leaf) {
            std::fill_n(tokens, LeafCapacity, unused_token);
        }

        leaf(leaf&& o) noexcept : node_base(o.flags), prev(o.prev), next(o.next) {
            this->count = o.count;
            this->up = o.up;
            std::memcpy(tokens, o.tokens, sizeof(tokens));
            std::memcpy(hashes, o.hashes, sizeof(key_hash) * o.count);
            for (size_t i = 0; i < this->count; ++i) {
                relocate(value_address(i), o.value_ptr(i));
            }
            o.count = 0;
            this->repair_up(&o);
            if (prev) {
                prev->next = this;
            }
            if (next) {
                next->prev = this;
            }
        }

        ~leaf() {
            SCYLLA_ASSERT(this->count == 0);
        }

        // Returns the address of the value at index i, where no value has to live. std::launder()
        // needs a live value at the address, so a new value is constructed at this address.
        Value* value_address(size_t i) noexcept {
            return reinterpret_cast<Value*>(storage + i * sizeof(Value));
        }
        // Returns a pointer to the value at index i.
        // The caller must make sure that a value lives at index i.
        Value* value_ptr(size_t i) noexcept {
            return std::launder(value_address(i));
        }
        Value& value(size_t i) noexcept {
            return *value_ptr(i);
        }

        // Makes room at index i: moves the keys and the values from index i on one place right.
        void open_at(size_t i) noexcept {
            const size_t c = this->count;
            std::memmove(tokens + i + 1, tokens + i, sizeof(int64_t) * (c - i));
            std::memmove(hashes + i + 1, hashes + i, sizeof(key_hash) * (c - i));
            for (size_t j = c; j > i; --j) {
                relocate(value_address(j), value_ptr(j - 1));
            }
            this->count = c + 1;
        }

        // Closes the gap of the keys from index `from` to the key before index `to`, whose values
        // are destroyed already.
        void close(size_t from, size_t to) noexcept {
            const size_t c = this->count;
            const size_t n = to - from;
            std::memmove(tokens + from, tokens + to, sizeof(int64_t) * (c - to));
            std::memmove(hashes + from, hashes + to, sizeof(key_hash) * (c - to));
            for (size_t j = to; j < c; ++j) {
                relocate(value_address(j - n), value_ptr(j));
            }
            std::fill_n(tokens + c - n, n, unused_token);
            this->count = c - n;
        }

        // Moves the keys from index `from` to the end of this leaf to the end of leaf `to`.
        void move_tail_to(size_t from, leaf& to) noexcept {
            const size_t n = this->count - from;
            const size_t t = to.count;
            std::memcpy(to.tokens + t, tokens + from, sizeof(int64_t) * n);
            std::memcpy(to.hashes + t, hashes + from, sizeof(key_hash) * n);
            for (size_t j = 0; j < n; ++j) {
                relocate(to.value_address(t + j), value_ptr(from + j));
            }
            std::fill_n(tokens + from, n, unused_token);
            this->count = from;
            to.count = t + n;
        }

        // Moves the first `n` keys of leaf `from` to the end of this leaf.
        void take_head_of(leaf& from, size_t n) noexcept {
            const size_t t = this->count;
            const size_t c = from.count;
            std::memcpy(tokens + t, from.tokens, sizeof(int64_t) * n);
            std::memcpy(hashes + t, from.hashes, sizeof(key_hash) * n);
            for (size_t j = 0; j < n; ++j) {
                relocate(value_address(t + j), from.value_ptr(j));
            }
            std::memmove(from.tokens, from.tokens + n, sizeof(int64_t) * (c - n));
            std::memmove(from.hashes, from.hashes + n, sizeof(key_hash) * (c - n));
            for (size_t j = n; j < c; ++j) {
                relocate(from.value_address(j - n), from.value_ptr(j));
            }
            std::fill_n(from.tokens + c - n, n, unused_token);
            this->count = t + n;
            from.count = c - n;
        }

        // Moves the last `n` keys of leaf `from` to the front of this leaf.
        void take_tail_of(leaf& from, size_t n) noexcept {
            const size_t t = this->count;
            const size_t c = from.count;
            std::memmove(tokens + n, tokens, sizeof(int64_t) * t);
            std::memmove(hashes + n, hashes, sizeof(key_hash) * t);
            for (size_t j = t; j > 0; --j) {
                relocate(value_address(j - 1 + n), value_ptr(j - 1));
            }
            std::memcpy(tokens, from.tokens + c - n, sizeof(int64_t) * n);
            std::memcpy(hashes, from.hashes + c - n, sizeof(key_hash) * n);
            for (size_t j = 0; j < n; ++j) {
                relocate(value_address(j), from.value_ptr(c - n + j));
            }
            std::fill_n(from.tokens + c - n, n, unused_token);
            this->count = t + n;
            from.count = c - n;
        }
    };

    // The most nodes that one split allocates: a leaf, the inner nodes of the path and a new
    // root. A tree of 32 levels does not fit in memory.
    static constexpr size_t max_new_nodes = 32;

    // The nodes that a split allocates before it changes the tree. The destructor frees the nodes
    // that the split did not use, which are all of them after a throw.
    struct new_nodes {
        leaf* l = nullptr;
        std::array<inner*, max_new_nodes> inners{};
        size_t inner_count = 0;

        inner* pop() noexcept {
            SCYLLA_ASSERT(inner_count > 0);
            return inners[--inner_count];
        }

        ~new_nodes() {
            if (l) {
                current_allocator().destroy(l);
            }
            for (size_t k = 0; k < inner_count; ++k) {
                current_allocator().destroy(inners[k]);
            }
        }
    };

    node_base* _root = nullptr;

    static primary_index_key make_key(int64_t token, const key_hash& hash) noexcept {
        return primary_index_key(dht::raw_token(token), hash);
    }

    static bool less(int64_t token1, const key_hash& hash1, int64_t token2, const key_hash& hash2) noexcept {
        return token1 < token2 || (token1 == token2 && hash1 < hash2);
    }

    // Returns the index of the first of the `count` keys that is greater than (token, hash).
    // The keys of one token are next to each other, so the search finds the first greater token
    // with the SIMD search, and then steps back over the keys of the same token whose hash is
    // greater.
    template <size_t Capacity>
    static size_t upper_index(const int64_t* tokens, const key_hash* hashes, size_t count, int64_t token, const key_hash& hash) noexcept {
        size_t i = utils::array_search_gt(token, tokens, Capacity, count);
        while (i > 0 && tokens[i - 1] == token && hash < hashes[i - 1]) {
            --i;
        }
        return i;
    }

    // Moves the value at `src` to `dst`, where no value lives, and destroys the value at `src`.
    static void relocate(Value* dst, Value* src) noexcept {
        std::construct_at(dst, std::move(*src));
        std::destroy_at(src);
    }

    static void put(leaf& l, size_t i, int64_t token, const key_hash& hash, Value&& v) noexcept {
        l.open_at(i);
        l.tokens[i] = token;
        l.hashes[i] = hash;
        std::construct_at(l.value_address(i), std::move(v));
    }

    size_t check_node(const node_base* n, size_t depth, size_t& leaf_depth, const primary_index_key* low, const primary_index_key* high,
            const leaf*& prev_leaf) const;

    template <typename Disposer>
    static void destroy_subtree(node_base* n, Disposer& dispose) noexcept {
        if (n->is_leaf()) {
            auto* l = static_cast<leaf*>(n);
            for (size_t i = 0; i < l->count; ++i) {
                dispose(l->value_ptr(i));
                std::destroy_at(l->value_ptr(i));
            }
            l->count = 0;
            current_allocator().destroy(l);
            return;
        }
        auto* in = static_cast<inner*>(n);
        for (size_t i = 0; i <= in->count; ++i) {
            destroy_subtree(in->kids[i], dispose);
        }
        current_allocator().destroy(in);
    }

    // Moves keys of the full leaf `l` to a neighbour leaf with the same parent, until the two
    // leaves hold about the same number of keys, so that `l` has room for the new key (token,
    // hash) at index i. Updates i.
    // Returns false when no neighbour has room.
    bool try_push(leaf* l, size_t& i, int64_t token, const key_hash& hash) noexcept;

    // Splits the full leaf `l` in two halves and puts the new key in one of them.
    iterator split_and_put(leaf* l, size_t i, int64_t token, const key_hash& hash, Value&& v);

    // Puts the node `right` right of `left` in the parent of `left`, with the separator key
    // (token, hash). Splits a full parent, with the inner nodes of `nodes`.
    void insert_separator(node_base* left, node_base* right, int64_t token, key_hash hash, new_nodes& nodes) noexcept;

    // Disposes of and destroys the values from index `from` to the value before index `to`, and
    // closes their gap.
    template <typename Disposer>
    static void erase_in_leaf(leaf* l, size_t from, size_t to, Disposer& dispose) noexcept {
        for (size_t i = from; i < to; ++i) {
            dispose(l->value_ptr(i));
            std::destroy_at(l->value_ptr(i));
        }
        l->close(from, to);
    }

    // Restores the minimum fill of the leaf `l` after an erase, and frees `l` when it is empty.
    void fix_leaf(leaf* l) noexcept;

    // Moves keys into the leaf `l`, which holds less than the minimum, from a neighbour leaf, or
    // merges the two leaves.
    void rebalance_leaf(leaf* l) noexcept;

    // Moves all keys of the leaf `r` to the end of its left neighbour `l`, and frees `r`.
    static void merge_leaves(leaf* l, leaf* r) noexcept;

    // Restores the minimum fill of the inner node `n` after the removal of a kid, and replaces
    // a root that has one kid by the kid.
    void fix_inner(inner* n) noexcept;

    // Moves the separator i of `par` and all keys and kids of `r` to its left neighbour `l`, and
    // frees `r`.
    static void merge_inners(inner* l, inner* r, inner* par, size_t i) noexcept;
};

template <typename Value, size_t LeafCapacity, size_t InnerCapacity>
size_t index_tree<Value, LeafCapacity, InnerCapacity>::check() const {
    if (!_root) {
        return 0;
    }
    SCYLLA_ASSERT(_root->is_root() && _root->owner() == this);
    size_t leaf_depth = 0;
    const leaf* prev_leaf = nullptr;
    const size_t n = check_node(_root, 1, leaf_depth, nullptr, nullptr, prev_leaf);
    SCYLLA_ASSERT(prev_leaf->next == nullptr);
    return n;
}

template <typename Value, size_t LeafCapacity, size_t InnerCapacity>
size_t index_tree<Value, LeafCapacity, InnerCapacity>::check_node(const node_base* n, size_t depth, size_t& leaf_depth,
        const primary_index_key* low, const primary_index_key* high, const leaf*& prev_leaf) const {
    SCYLLA_ASSERT(n->is_root() == (n == _root));
    auto in_bounds = [&] (int64_t token, const key_hash& hash) {
        const auto key = make_key(token, hash);
        return (!low || !(key < *low)) && (!high || key < *high);
    };
    if (n->is_leaf()) {
        auto* l = static_cast<const leaf*>(n);
        if (leaf_depth == 0) {
            leaf_depth = depth;
        }
        SCYLLA_ASSERT(leaf_depth == depth);
        SCYLLA_ASSERT(l->count > 0 && l->count <= LeafCapacity);
        SCYLLA_ASSERT(n->is_root() || l->count >= leaf_min);
        SCYLLA_ASSERT(l->prev == prev_leaf);
        SCYLLA_ASSERT(!prev_leaf || prev_leaf->next == l);
        prev_leaf = l;
        for (size_t i = 0; i < LeafCapacity; ++i) {
            if (i >= l->count) {
                SCYLLA_ASSERT(l->tokens[i] == unused_token);
                continue;
            }
            SCYLLA_ASSERT(l->tokens[i] != unused_token);
            SCYLLA_ASSERT(i == 0 || less(l->tokens[i - 1], l->hashes[i - 1], l->tokens[i], l->hashes[i]));
            SCYLLA_ASSERT(in_bounds(l->tokens[i], l->hashes[i]));
        }
        return l->count;
    }
    auto* in = static_cast<const inner*>(n);
    SCYLLA_ASSERT(in->count > 0 && in->count <= InnerCapacity);
    SCYLLA_ASSERT(n->is_root() || in->count >= inner_min);
    for (size_t i = 0; i < InnerCapacity; ++i) {
        if (i >= in->count) {
            SCYLLA_ASSERT(in->tokens[i] == unused_token);
            continue;
        }
        SCYLLA_ASSERT(i == 0 || less(in->tokens[i - 1], in->hashes[i - 1], in->tokens[i], in->hashes[i]));
        SCYLLA_ASSERT(in_bounds(in->tokens[i], in->hashes[i]));
    }
    size_t keys = 0;
    for (size_t i = 0; i <= in->count; ++i) {
        SCYLLA_ASSERT(in->kids[i]->up == in);
        const auto kid_low = i > 0 ? std::make_optional(make_key(in->tokens[i - 1], in->hashes[i - 1])) : std::nullopt;
        const auto kid_high = i < in->count ? std::make_optional(make_key(in->tokens[i], in->hashes[i])) : std::nullopt;
        keys += check_node(in->kids[i], depth + 1, leaf_depth, kid_low ? &*kid_low : low, kid_high ? &*kid_high : high, prev_leaf);
    }
    return keys;
}

template <typename Value, size_t LeafCapacity, size_t InnerCapacity>
bool index_tree<Value, LeafCapacity, InnerCapacity>::try_push(leaf* l, size_t& i, int64_t token, const key_hash& hash) noexcept {
    if (l->is_root()) {
        return false;
    }
    inner* par = l->parent();
    const size_t j = par->kid_index(l);
    // A new key at index 0 cannot go left, because it is not less than the separator of `l`.
    if (i > 0 && j > 0) {
        auto* left = static_cast<leaf*>(par->kids[j - 1]);
        if (left->count < LeafCapacity) {
            const size_t n = std::min(std::max<size_t>(1, (LeafCapacity - left->count) / 2), i);
            left->take_head_of(*l, n);
            i -= n;
            // The new key is greater than the keys that went left. At index 0 it becomes the
            // first key of `l`.
            par->tokens[j - 1] = i == 0 ? token : l->tokens[0];
            par->hashes[j - 1] = i == 0 ? hash : l->hashes[0];
            return true;
        }
    }
    if (i < l->count && j < par->count) {
        auto* right = static_cast<leaf*>(par->kids[j + 1]);
        if (right->count < LeafCapacity) {
            const size_t n = std::min(std::max<size_t>(1, (LeafCapacity - right->count) / 2), l->count - i);
            right->take_tail_of(*l, n);
            par->tokens[j] = right->tokens[0];
            par->hashes[j] = right->hashes[0];
            return true;
        }
    }
    return false;
}

template <typename Value, size_t LeafCapacity, size_t InnerCapacity>
auto index_tree<Value, LeafCapacity, InnerCapacity>::split_and_put(leaf* l, size_t i, int64_t token, const key_hash& hash, Value&& v) -> iterator {
    new_nodes nodes;
    nodes.l = current_allocator().construct<leaf>();
    for (node_base* n = l; ; ) {
        if (n->is_root()) {
            nodes.inners[nodes.inner_count++] = current_allocator().construct<inner>();
            break;
        }
        n = n->parent();
        if (n->count < InnerCapacity) {
            break;
        }
        nodes.inners[nodes.inner_count++] = current_allocator().construct<inner>();
    }

    // Nothing throws from here on.
    leaf* nl = std::exchange(nodes.l, nullptr);
    constexpr size_t mid = (LeafCapacity + 1) / 2;
    iterator ret;
    if (i < mid) {
        l->move_tail_to(mid - 1, *nl);
        put(*l, i, token, hash, std::move(v));
        ret = iterator(l, i);
    } else {
        l->move_tail_to(mid, *nl);
        put(*nl, i - mid, token, hash, std::move(v));
        ret = iterator(nl, i - mid);
    }
    nl->prev = l;
    nl->next = l->next;
    if (nl->next) {
        nl->next->prev = nl;
    }
    l->next = nl;
    insert_separator(l, nl, nl->tokens[0], nl->hashes[0], nodes);
    SCYLLA_ASSERT(nodes.inner_count == 0);
    return ret;
}

template <typename Value, size_t LeafCapacity, size_t InnerCapacity>
void index_tree<Value, LeafCapacity, InnerCapacity>::insert_separator(node_base* left, node_base* right, int64_t token, key_hash hash,
        new_nodes& nodes) noexcept {
    if (left->is_root()) {
        inner* root = nodes.pop();
        root->count = 1;
        root->tokens[0] = token;
        root->hashes[0] = hash;
        root->kids[0] = left;
        root->kids[1] = right;
        left->flags &= ~flag_root;
        left->up = root;
        right->up = root;
        root->flags |= flag_root;
        root->up = this;
        _root = root;
        return;
    }
    inner* par = left->parent();
    const size_t j = par->kid_index(left);
    if (par->count < InnerCapacity) {
        par->insert_at(j, token, hash, right);
        return;
    }

    // The keys and the kids of the full parent with the new ones, which two nodes then share.
    int64_t ts[InnerCapacity + 1];
    key_hash hs[InnerCapacity + 1];
    node_base* ks[InnerCapacity + 2];
    std::memcpy(ts, par->tokens, sizeof(int64_t) * j);
    std::memcpy(hs, par->hashes, sizeof(key_hash) * j);
    ts[j] = token;
    hs[j] = hash;
    std::memcpy(ts + j + 1, par->tokens + j, sizeof(int64_t) * (InnerCapacity - j));
    std::memcpy(hs + j + 1, par->hashes + j, sizeof(key_hash) * (InnerCapacity - j));
    std::memcpy(ks, par->kids, sizeof(node_base*) * (j + 1));
    ks[j + 1] = right;
    std::memcpy(ks + j + 2, par->kids + j + 1, sizeof(node_base*) * (InnerCapacity - j));

    constexpr size_t m = (InnerCapacity + 1) / 2;
    inner* np = nodes.pop();
    std::fill_n(par->tokens, InnerCapacity, unused_token);
    std::memcpy(par->tokens, ts, sizeof(int64_t) * m);
    std::memcpy(par->hashes, hs, sizeof(key_hash) * m);
    std::memcpy(par->kids, ks, sizeof(node_base*) * (m + 1));
    par->count = m;
    for (size_t k = 0; k <= m; ++k) {
        par->kids[k]->up = par;
    }
    const size_t rn = InnerCapacity - m;
    std::memcpy(np->tokens, ts + m + 1, sizeof(int64_t) * rn);
    std::memcpy(np->hashes, hs + m + 1, sizeof(key_hash) * rn);
    std::memcpy(np->kids, ks + m + 1, sizeof(node_base*) * (rn + 1));
    np->count = rn;
    for (size_t k = 0; k <= rn; ++k) {
        np->kids[k]->up = np;
    }
    insert_separator(par, np, ts[m], hs[m], nodes);
}

template <typename Value, size_t LeafCapacity, size_t InnerCapacity>
void index_tree<Value, LeafCapacity, InnerCapacity>::fix_leaf(leaf* l) noexcept {
    if (l->count >= leaf_min) {
        return;
    }
    if (l->is_root()) {
        if (l->count == 0) {
            _root = nullptr;
            current_allocator().destroy(l);
        }
        return;
    }
    if (l->count > 0) {
        rebalance_leaf(l);
        return;
    }
    // An empty leaf goes away with no move of a value.
    if (l->prev) {
        l->prev->next = l->next;
    }
    if (l->next) {
        l->next->prev = l->prev;
    }
    inner* par = l->parent();
    par->remove_kid(par->kid_index(l));
    current_allocator().destroy(l);
    fix_inner(par);
}

template <typename Value, size_t LeafCapacity, size_t InnerCapacity>
void index_tree<Value, LeafCapacity, InnerCapacity>::rebalance_leaf(leaf* l) noexcept {
    inner* par = l->parent();
    const size_t j = par->kid_index(l);
    // The merge moves the keys of the right leaf, so the left neighbour is the better one: the
    // merge then moves only the few keys of `l`.
    // Two leaves merge only when the result has a free place, so that the next insert does not
    // split the leaf again. Otherwise the leaves share their keys evenly, and both get at least
    // the minimum.
    if (j > 0) {
        auto* left = static_cast<leaf*>(par->kids[j - 1]);
        if (left->count + l->count < LeafCapacity) {
            merge_leaves(left, l);
            par->remove_kid(j);
            fix_inner(par);
            return;
        }
        l->take_tail_of(*left, (left->count - l->count) / 2);
        par->tokens[j - 1] = l->tokens[0];
        par->hashes[j - 1] = l->hashes[0];
        return;
    }
    auto* right = static_cast<leaf*>(par->kids[1]);
    if (l->count + right->count < LeafCapacity) {
        merge_leaves(l, right);
        par->remove_kid(1);
        fix_inner(par);
        return;
    }
    l->take_head_of(*right, (right->count - l->count) / 2);
    par->tokens[0] = right->tokens[0];
    par->hashes[0] = right->hashes[0];
}

template <typename Value, size_t LeafCapacity, size_t InnerCapacity>
void index_tree<Value, LeafCapacity, InnerCapacity>::merge_leaves(leaf* l, leaf* r) noexcept {
    r->move_tail_to(0, *l);
    l->next = r->next;
    if (l->next) {
        l->next->prev = l;
    }
    current_allocator().destroy(r);
}

template <typename Value, size_t LeafCapacity, size_t InnerCapacity>
void index_tree<Value, LeafCapacity, InnerCapacity>::fix_inner(inner* n) noexcept {
    if (n->is_root()) {
        if (n->count == 0) {
            node_base* kid = n->kids[0];
            kid->flags |= flag_root;
            kid->up = this;
            _root = kid;
            current_allocator().destroy(n);
        }
        return;
    }
    if (n->count >= inner_min) {
        return;
    }
    inner* par = n->parent();
    const size_t j = par->kid_index(n);
    auto* left = j > 0 ? static_cast<inner*>(par->kids[j - 1]) : nullptr;
    auto* right = j < par->count ? static_cast<inner*>(par->kids[j + 1]) : nullptr;
    if (left && left->count > inner_min) {
        // The last kid of `left` becomes the first kid of `n`.
        const size_t c = n->count;
        std::memmove(n->tokens + 1, n->tokens, sizeof(int64_t) * c);
        std::memmove(n->hashes + 1, n->hashes, sizeof(key_hash) * c);
        std::memmove(n->kids + 1, n->kids, sizeof(node_base*) * (c + 1));
        n->tokens[0] = par->tokens[j - 1];
        n->hashes[0] = par->hashes[j - 1];
        n->kids[0] = left->kids[left->count];
        n->kids[0]->up = n;
        n->count = c + 1;
        par->tokens[j - 1] = left->tokens[left->count - 1];
        par->hashes[j - 1] = left->hashes[left->count - 1];
        left->tokens[left->count - 1] = unused_token;
        left->count--;
        return;
    }
    if (right && right->count > inner_min) {
        // The first kid of `right` becomes the last kid of `n`.
        const size_t c = n->count;
        n->tokens[c] = par->tokens[j];
        n->hashes[c] = par->hashes[j];
        n->kids[c + 1] = right->kids[0];
        n->kids[c + 1]->up = n;
        n->count = c + 1;
        par->tokens[j] = right->tokens[0];
        par->hashes[j] = right->hashes[0];
        const size_t rc = right->count;
        std::memmove(right->tokens, right->tokens + 1, sizeof(int64_t) * (rc - 1));
        std::memmove(right->hashes, right->hashes + 1, sizeof(key_hash) * (rc - 1));
        std::memmove(right->kids, right->kids + 1, sizeof(node_base*) * rc);
        right->tokens[rc - 1] = unused_token;
        right->count = rc - 1;
        return;
    }
    if (left) {
        merge_inners(left, n, par, j - 1);
    } else {
        merge_inners(n, right, par, j);
    }
    fix_inner(par);
}

template <typename Value, size_t LeafCapacity, size_t InnerCapacity>
void index_tree<Value, LeafCapacity, InnerCapacity>::merge_inners(inner* l, inner* r, inner* par, size_t i) noexcept {
    const size_t c = l->count;
    const size_t rc = r->count;
    l->tokens[c] = par->tokens[i];
    l->hashes[c] = par->hashes[i];
    std::memcpy(l->tokens + c + 1, r->tokens, sizeof(int64_t) * rc);
    std::memcpy(l->hashes + c + 1, r->hashes, sizeof(key_hash) * rc);
    std::memcpy(l->kids + c + 1, r->kids, sizeof(node_base*) * (rc + 1));
    for (size_t k = c + 1; k <= c + 1 + rc; ++k) {
        l->kids[k]->up = l;
    }
    l->count = c + 1 + rc;
    r->count = 0;
    par->remove_kid(i + 1);
    current_allocator().destroy(r);
}

}
