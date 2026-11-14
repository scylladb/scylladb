/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "mutation/atomic_cell_or_collection_block.hh"

#include <cstring>
#include <limits>
#include <memory>

#include "utils/assert.hh"

static_assert(std::has_single_bit(atomic_cell_or_collection_block_nr_cells));
static_assert(sizeof(atomic_cell_or_collection_block) == 16);
static_assert(atomic_cell_or_collection_block::storage_size_for(atomic_cell_or_collection_block::nr_cells, atomic_cell_or_collection_block::nr_cells - 1,
                      atomic_cell_or_collection_block::nr_cells, atomic_cell_or_collection_block::nr_cells,
                      atomic_cell_or_collection_block_builder::inline_budget) <= std::numeric_limits<uint16_t>::max());
static_assert(sizeof(atomic_cell_or_collection_block) % atomic_cell_or_collection_block::external_cells_alignment == 0);
static_assert(alignof(atomic_cell_or_collection_block) >= atomic_cell_or_collection_block::external_cells_alignment);
static_assert(sizeof(managed_bytes) % alignof(cell_hash_opt) == 0);
static_assert(sizeof(cell_hash_opt) % alignof(atomic_cell_or_collection_block::offset_type) == 0);
static_assert(alignof(atomic_cell_or_collection_block) >= alignof(api::timestamp_type));
static_assert(std::is_trivially_copyable_v<cell_hash_opt>);

static void copy_view_to(bytes::value_type* dst, managed_bytes_view src) noexcept {
    while (!src.empty()) {
        auto frag = src.current_fragment();
        std::memcpy(dst, frag.data(), frag.size());
        dst += frag.size();
        src.remove_current();
    }
}

atomic_cell_or_collection_block::atomic_cell_or_collection_block(atomic_cell_or_collection_block&& o) noexcept
    : atomic_cell_or_collection_block_tree_node_header{o._backref}
    , _present(o._present)
    , _external(o._external)
    , _inline_size(o._inline_size)
    , _hashed(o._hashed)
    , _timestamped(o._timestamped)
    , _storage_size(o._storage_size)
{
    std::uninitialized_move_n(o.external_cells(), nr_external(), external_cells());
    // everything from hashes to the end of the storage is trivially copyable
    std::memcpy(hashes(), o.hashes(), trivial_tail_size());
    relocated_to(this);
}

atomic_cell_or_collection_block::~atomic_cell_or_collection_block() {
    std::destroy_n(external_cells(), nr_external());
}

atomic_cell_or_collection_block::ptr atomic_cell_or_collection_block::clone() const {
    // Copy the external cells before allocating the block, so that the block is
    // fully constructed as soon as it is allocated.
    std::array<managed_bytes, nr_cells> external_copies;
    auto ext = external_cells();
    for (unsigned i = 0; i < nr_external(); ++i) {
        external_copies[i] = managed_bytes(ext[i]);
    }
    auto size = storage_size();
    void* storage = current_allocator().alloc<atomic_cell_or_collection_block>(size);
    // Nothrow from here on.
    auto* block = new (storage) atomic_cell_or_collection_block(_present, _external, _hashed, _timestamped, _inline_size);
    std::uninitialized_move_n(external_copies.begin(), nr_external(), block->external_cells());
    std::memcpy(block->hashes(), hashes(), trivial_tail_size());
    return ptr(block);
}

size_t atomic_cell_or_collection_block::representation_independent_data_size() const noexcept {
    // The inline cells are stored back to back.
    size_t size = _inline_size;
    auto ext = external_cells();
    for (unsigned i = 0; i < nr_external(); ++i) {
        size += ext[i].size();
    }
    return size;
}

size_t atomic_cell_or_collection_block::memory_usage() const noexcept {
    size_t usage = storage_size();
    auto ext = external_cells();
    for (unsigned i = 0; i < nr_external(); ++i) {
        usage += ext[i].external_memory_usage();
    }
    return usage;
}

managed_bytes_mutable_view atomic_cell_or_collection_block::mutable_cell(unsigned slot) noexcept {
    unsigned rank = bitmask::rank(_present, slot);
    unsigned external_rank = bitmask::rank(_external, slot);
    if (is_external(slot)) {
        return managed_bytes_mutable_view(external_cells()[external_rank]);
    }
    auto internal_rank = rank - external_rank;
    auto offs = offsets();
    return managed_bytes_mutable_view(bytes_mutable_view(data() + offs[internal_rank], offs[internal_rank + 1] - offs[internal_rank]));
}

static_assert(atomic_cell_or_collection_block_builder::inline_budget < std::numeric_limits<atomic_cell_or_collection_block::offset_type>::max());

atomic_cell_or_collection_block_builder::entry&
atomic_cell_or_collection_block_builder::new_entry(unsigned slot, size_t size, cell_hash_opt hash, bool collection) {
    SCYLLA_ASSERT(slot < atomic_cell_or_collection_block_nr_cells);
    SCYLLA_ASSERT(!(_slots & bitmask::bit<mask_type>(slot)));
    auto& e = *new (&_entries[slot].e) entry();
    e.size = size;
    e.hash = hash;
    e.collection = collection;
    _slots |= bitmask::bit<mask_type>(slot);
    return e;
}

managed_bytes_mutable_view atomic_cell_or_collection_block_builder::reserve(entry& e, size_t size) {
    if (size <= _scratch.size() - _scratch_size) {
        e.kind = source_kind::scratch;
        e.scratch_offset = _scratch_size;
        _scratch_size += size;
        return managed_bytes_mutable_view(bytes_mutable_view(_scratch.data() + e.scratch_offset, size));
    }
    // A cell this large will likely be external anyway.
    e.owned = managed_bytes(managed_bytes::initialized_later(), size);
    e.kind = source_kind::owned;
    return managed_bytes_mutable_view(e.owned);
}

void atomic_cell_or_collection_block_builder::add_copy(unsigned slot, const managed_bytes_view& cell, cell_hash_opt hash, bool collection) {
    if (cell.empty()) {
        return;
    }
    auto& e = new_entry(slot, cell.size(), hash, collection);
    try {
        auto out = reserve(e, cell.size());
        copy_fragmented_view(out, cell);
    } catch (...) {
        std::destroy_at(&e);
        _slots &= ~bitmask::bit<mask_type>(slot);
        throw;
    }
}

managed_bytes_mutable_view atomic_cell_or_collection_block_builder::add_uninitialized(unsigned slot, size_t size, cell_hash_opt hash, bool collection) {
    SCYLLA_ASSERT(size);
    auto& e = new_entry(slot, size, hash, collection);
    try {
        return reserve(e, size);
    } catch (...) {
        std::destroy_at(&e);
        _slots &= ~bitmask::bit<mask_type>(slot);
        throw;
    }
}

void atomic_cell_or_collection_block_builder::add_borrowed(
        unsigned slot, const managed_bytes_view& cell, cell_hash_opt hash, managed_bytes* stealable, bool collection) noexcept {
    if (cell.empty()) {
        return;
    }
    auto& e = new_entry(slot, cell.size(), hash, collection);
    e.kind = source_kind::borrowed;
    e.borrowed = cell;
    e.stealable = stealable;
}

void atomic_cell_or_collection_block_builder::add_borrowed(const atomic_cell_or_collection_block& from,
        const atomic_cell_or_collection_block::cell_entry& c, bool steal) noexcept {
    // The cell keeps its size, hence whether it is hashed; only hashed collections have a timestamp slot.
    auto* ts = from.max_timestamp(c.slot);
    add_borrowed(c.slot, c.cell, c.hash_value(), steal ? c.external_storage : nullptr, ts != nullptr);
    if (ts) {
        entry_of(c.slot).max_ts = *ts;
    }
}

void atomic_cell_or_collection_block_builder::add_owned(unsigned slot, managed_bytes&& cell, cell_hash_opt hash, bool collection) noexcept {
    if (cell.empty()) {
        return;
    }
    auto& e = new_entry(slot, cell.size(), hash, collection);
    e.kind = source_kind::owned;
    e.owned = std::move(cell);
}

managed_bytes_view atomic_cell_or_collection_block_builder::entry_view(const entry& e) const noexcept {
    switch (e.kind) {
    case source_kind::scratch:
        return managed_bytes_view(bytes_view(_scratch.data() + e.scratch_offset, e.size));
    case source_kind::borrowed:
        return e.borrowed;
    case source_kind::owned:
        return managed_bytes_view(e.owned);
    }
    std::abort();
}

atomic_cell_or_collection_block_builder::block_ptr atomic_cell_or_collection_block_builder::build() {
    SCYLLA_ASSERT(_slots);

    // Decide which cells are external. Depends only on the cell sizes. Cells are
    // visited in slot order, so ties are broken by the lowest slot.
    size_t inline_size = 0;
    mask_type hashed = 0;
    mask_type timestamped = 0;
    bitmask::for_each_set(_slots, [&] (unsigned slot) {
        auto& e = entry_of(slot);
        inline_size += e.size;
        if (e.size >= atomic_cell_or_collection_block::hashed_cell_min_size) {
            hashed |= bitmask::bit<mask_type>(slot);
            if (e.collection) {
                timestamped |= bitmask::bit<mask_type>(slot);
            }
        }
    });
    mask_type external = 0;
    while (inline_size > inline_budget) {
        unsigned largest = 0;
        size_t largest_size = 0;
        bitmask::for_each_set(mask_type(_slots & ~external), [&] (unsigned slot) {
            if (entry_of(slot).size > largest_size) {
                largest = slot;
                largest_size = entry_of(slot).size;
            }
        });
        inline_size -= largest_size;
        external |= bitmask::bit<mask_type>(largest);
    }

    // External cells which we can neither steal nor already own are copied into
    // managed_bytes of their own. This and the block allocation are the only
    // steps which may throw.
    bitmask::for_each_set(external, [&] (unsigned slot) {
        auto& e = entry_of(slot);
        if (e.kind != source_kind::owned && !e.stealable) {
            e.owned = managed_bytes(entry_view(e));
            e.kind = source_kind::owned;
        }
    });

    auto size = atomic_cell_or_collection_block::storage_size_for(
            std::popcount(_slots), std::popcount(external), std::popcount(hashed), std::popcount(timestamped), inline_size);
    void* storage = current_allocator().alloc<atomic_cell_or_collection_block>(size);

    // Nothrow from here on.
    auto* block = new (storage) atomic_cell_or_collection_block(_slots, external, hashed, timestamped, inline_size);
    auto ext = block->external_cells();
    auto hashes = block->hashes();
    // Without timestamps, the aligned-up address may lie past the allocation.
    auto max_timestamps = timestamped ? block->max_timestamps() : nullptr;
    auto offsets = block->offsets();
    auto data = block->data();
    unsigned hashed_rank = 0;
    unsigned timestamped_rank = 0;
    unsigned external_rank = 0;
    unsigned internal_rank = 0;
    offsets[0] = 0;
    bitmask::for_each_set(_slots, [&] (unsigned slot) {
        auto& e = entry_of(slot);
        if (hashed & bitmask::bit<mask_type>(slot)) {
            new (&hashes[hashed_rank++]) cell_hash_opt(e.hash);
        }
        if (timestamped & bitmask::bit<mask_type>(slot)) {
            max_timestamps[timestamped_rank++] = e.max_ts;
        }
        if (external & bitmask::bit<mask_type>(slot)) {
            if (e.kind == source_kind::owned) {
                new (&ext[external_rank]) managed_bytes(std::move(e.owned));
            } else {
                new (&ext[external_rank]) managed_bytes(std::move(*e.stealable));
            }
            ++external_rank;
        } else {
            auto start = offsets[internal_rank];
            copy_view_to(data + start, entry_view(e));
            offsets[++internal_rank] = start + e.size;
        }
    });
    return block_ptr(block);
}

void atomic_cell_or_collection_block_builder::roll_back(block_ptr block) noexcept {
    // build() moved the external cells from the stealable sources of the entries
    // it didn't own (copying the others into owned ones first).
    auto ext = block->external_cells();
    bitmask::for_each_set_with_rank(block->external(), [&] (unsigned slot, unsigned external_rank) {
        auto& e = entry_of(slot);
        if (e.kind != source_kind::owned) {
            *e.stealable = std::move(ext[external_rank]);
        }
    });
}

void atomic_cell_or_collection_block_builder::clear() noexcept {
    bitmask::for_each_set(_slots, [&] (unsigned slot) {
        std::destroy_at(&entry_of(slot));
    });
    _slots = 0;
    _scratch_size = 0;
}

static_assert(std::has_single_bit(atomic_cell_or_collection_block_vector_fanout));
static_assert(sizeof(atomic_cell_or_collection_block_vector) == 24);
static_assert(std::forward_iterator<atomic_cell_or_collection_block_tree::const_iterator>);
static_assert(std::sentinel_for<std::default_sentinel_t, atomic_cell_or_collection_block_tree::const_iterator>);
static_assert(sizeof(atomic_cell_or_collection_block_vector) % alignof(atomic_cell_or_collection_block_tree_node_ptr) == 0);
static_assert(sizeof(atomic_cell_or_collection_block_tree) == 16);

atomic_cell_or_collection_block_vector::atomic_cell_or_collection_block_vector(atomic_cell_or_collection_block_vector&& o) noexcept
    : atomic_cell_or_collection_block_tree_node_header{o._backref}
    , _present(o._present)
    , _capacity(o._capacity)
{
    auto* src = o.children();
    auto* dst = children();
    for (unsigned i = 0; i < nr_children(); ++i) {
        new (&dst[i]) node_ptr(src[i]);
        dst[i].set_owner(&dst[i]);
    }
    relocated_to(this);
}

void atomic_cell_or_collection_block_tree::destroy_subtree(node_ptr p, unsigned height) noexcept {
    if (height == 0) {
        current_allocator().destroy(p.block());
        return;
    }
    auto* v = p.vector();
    auto* children = v->children();
    for (unsigned i = 0; i < v->nr_children(); ++i) {
        destroy_subtree(children[i], height - 1);
    }
    current_allocator().destroy(v);
}

void atomic_cell_or_collection_block_tree::clear() noexcept {
    if (_root) {
        destroy_subtree(_root, _height);
    }
    _root = {};
    _size = 0;
    _height = 0;
}

size_t atomic_cell_or_collection_block_tree::subtree_memory_usage(node_ptr p, unsigned height) noexcept {
    if (height == 0) {
        return p.block()->memory_usage();
    }
    auto* v = p.vector();
    size_t usage = v->storage_size();
    auto* children = v->children();
    for (unsigned i = 0; i < v->nr_children(); ++i) {
        usage += subtree_memory_usage(children[i], height - 1);
    }
    return usage;
}

size_t atomic_cell_or_collection_block_tree::memory_usage() const noexcept {
    return _root ? subtree_memory_usage(_root, _height) : 0;
}

atomic_cell_or_collection_block_tree::node_ptr
atomic_cell_or_collection_block_tree::make_vector(atomic_cell_or_collection_block_vector::mask_type present, const node_ptr* children, unsigned capacity) {
    auto nr = std::popcount(present);
    SCYLLA_ASSERT(unsigned(nr) <= capacity);
    void* storage = current_allocator().alloc<atomic_cell_or_collection_block_vector>(atomic_cell_or_collection_block_vector::storage_size_for(capacity));
    auto* v = new (storage) atomic_cell_or_collection_block_vector(present, capacity);
    auto* dst = v->children();
    for (int i = 0; i < nr; ++i) {
        new (&dst[i]) node_ptr(children[i]);
        dst[i].set_owner(&dst[i]);
    }
    return node_ptr(v);
}

unsigned atomic_cell_or_collection_block_tree::vector_capacity(unsigned height, atomic_cell_or_collection_block_vector::mask_type present,
        std::optional<unsigned> blocks_to_follow) noexcept {
    constexpr unsigned fanout = atomic_cell_or_collection_block_vector::fanout;
    const unsigned nr = std::popcount(present);
    if (blocks_to_follow == 0u) {
        // No vector will get more children.
        return nr;
    }
    if (height == 1 && blocks_to_follow) {
        // Blocks are expected in increasing index order, so only the indexes above the
        // highest present one can still be filled.
        const unsigned highest = std::bit_width(present) - 1;
        return nr + std::min(*blocks_to_follow, fanout - 1 - highest);
    }
    return std::max(nr, std::min(fanout, std::max(min_vector_capacity, std::bit_ceil(nr))));
}

atomic_cell_or_collection_block_tree::node_ptr
atomic_cell_or_collection_block_tree::make_chain(node_ptr node, unsigned node_height, unsigned height, block_index_type block_index,
        std::optional<unsigned> blocks_to_follow) {
    node_ptr top = node;
    unsigned top_height = node_height;
    try {
        for (; top_height < height; ++top_height) {
            auto present = bitmask::bit<atomic_cell_or_collection_block_vector::mask_type>(child_index(block_index, top_height + 1));
            top = make_vector(present, &top, vector_capacity(top_height + 1, present, blocks_to_follow));
        }
    } catch (...) {
        destroy_chain(top, top_height, node_height);
        node.set_owner(nullptr);
        throw;
    }
    return top;
}

void atomic_cell_or_collection_block_tree::destroy_chain(node_ptr chain, unsigned height, unsigned node_height) noexcept {
    // Destroys the single-child vectors above node_height, but not the node below them.
    for (; height > node_height; --height) {
        auto* v = chain.vector();
        auto child = v->children()[0];
        current_allocator().destroy(v);
        chain = child;
    }
}

void atomic_cell_or_collection_block_tree::remove_cleared_children(node_ptr& slot, unsigned height) noexcept {
    if (height == 0 || !slot) {
        return;
    }
    auto* v = slot.vector();
    auto* children = v->children();
    auto present = v->_present;
    unsigned kept = 0;
    bitmask::for_each_set_with_rank(v->_present, [&] (unsigned position, unsigned rank) {
        remove_cleared_children(children[rank], height - 1);
        if (children[rank]) {
            if (kept != rank) {
                install(children[kept], children[rank]);
            }
            ++kept;
        } else {
            present &= ~bitmask::bit<atomic_cell_or_collection_block_vector::mask_type>(position);
        }
    });
    v->_present = present;
    if (!present) {
        current_allocator().destroy(v);
        slot = {};
    }
}

atomic_cell_or_collection_block_tree::node_ptr* atomic_cell_or_collection_block_tree::find_slot(block_index_type block_index) noexcept {
    if (!_root || height_for(block_index) > _height) {
        return nullptr;
    }
    node_ptr* slot = &_root;
    for (auto h = _height; h > 0; --h) {
        slot = slot->vector()->child(child_index(block_index, h));
        if (!slot) {
            return nullptr;
        }
    }
    return slot;
}

const atomic_cell_or_collection_block* atomic_cell_or_collection_block_tree::find_block(block_index_type block_index) const noexcept {
    auto p = _root;
    if (!p || height_for(block_index) > _height) {
        return nullptr;
    }
    for (auto h = _height; h > 0; --h) {
        auto* slot = p.vector()->child(child_index(block_index, h));
        if (!slot) {
            return nullptr;
        }
        p = *slot;
    }
    return p.block();
}

const atomic_cell_or_collection_block*
atomic_cell_or_collection_block_tree::find_block_at_or_after_in(node_ptr p, unsigned height, block_index_type base,
        block_index_type block_index, block_index_type& found_index) noexcept {
    if (height == 0) {
        found_index = base;
        return p.block();
    }
    auto* v = p.vector();
    auto candidates = v->present();
    if (block_index > base) {
        // Skip the children wholly below block_index.
        candidates &= ~atomic_cell_or_collection_block_vector::mask_type(0) << child_index(block_index, height);
    }
    for (; candidates; candidates &= candidates - 1) {
        unsigned index = std::countr_zero(candidates);
        auto child = v->children()[bitmask::rank(v->present(), index)];
        if (auto* b = find_block_at_or_after_in(child, height - 1, child_base(base, index, height), block_index, found_index)) {
            return b;
        }
    }
    return nullptr;
}

const atomic_cell_or_collection_block*
atomic_cell_or_collection_block_tree::find_block_at_or_after(block_index_type block_index, block_index_type& found_index) const noexcept {
    if (!_root || height_for(block_index) > _height) {
        return nullptr;
    }
    return find_block_at_or_after_in(_root, _height, 0, block_index, found_index);
}

void atomic_cell_or_collection_block_tree::set_block(unsigned height, block_index_type block_index, block_ptr&& block, std::optional<unsigned> blocks_to_follow) {
    throwing_assert(height_for(block_index) <= height);
    auto block_node = node_ptr(block.get());
    const auto block_count = block->nr_present();
    if (!_root) {
        install(_root, make_chain(block_node, 0, height, block_index, blocks_to_follow));
        _height = height;
        _size = block_count;
        (void)block.release();
        return;
    }
    throwing_assert(height == _height);
    node_ptr* slot = &_root;
    for (auto h = _height; h > 0; --h) {
        auto* v = slot->vector();
        auto idx = child_index(block_index, h);
        if (auto* child = v->child(idx)) {
            slot = child;
            continue;
        }
        // Insert a new child into v, through a chain of new vectors down to the block.
        node_ptr chain;
        try {
            chain = make_chain(block_node, 0, h - 1, block_index, blocks_to_follow);
            auto present = v->_present | bitmask::bit<atomic_cell_or_collection_block_vector::mask_type>(idx);
            auto rank = bitmask::rank(present, idx);
            auto nr = v->nr_children();
            if (nr < v->_capacity) {
                // Fits in place.
                auto* children = v->children();
                for (unsigned i = nr; i > rank; --i) {
                    install(children[i], children[i - 1]);
                }
                install(children[rank], chain);
                v->_present = present;
            } else {
                std::array<node_ptr, atomic_cell_or_collection_block_vector_fanout> children;
                std::copy_n(v->children(), rank, children.begin());
                children[rank] = chain;
                std::copy_n(v->children() + rank, nr - rank, children.begin() + rank + 1);
                auto nv = make_vector(present, children.data(), vector_capacity(h, present, blocks_to_follow));
                current_allocator().destroy(v);
                install(*slot, nv);
            }
        } catch (...) {
            if (chain) {
                destroy_chain(chain, h - 1, 0);
            }
            block_node.set_owner(nullptr);
            throw;
        }
        _size += block_count;
        (void)block.release();
        return;
    }
    // Replace the existing block.
    auto* old = slot->block();
    _size = _size - old->nr_present() + block_count;
    current_allocator().destroy(old);
    install(*slot, block_node);
    (void)block.release();
}

atomic_cell_or_collection_block_vector::mask_type
atomic_cell_or_collection_block_tree::group_present(block_index_type block_index) const noexcept {
    if (!_root || height_for(block_index) > _height) {
        return 0;
    }
    if (_height == 0) {
        // The only block is block 0.
        return block_index < atomic_cell_or_collection_block_vector_fanout ? 1 : 0;
    }
    auto p = _root;
    for (auto h = _height; h > 1; --h) {
        auto* slot = p.vector()->child(child_index(block_index, h));
        if (!slot) {
            return 0;
        }
        p = *slot;
    }
    return p.vector()->present();
}

void atomic_cell_or_collection_block_tree::loader::set_owners(size_t first) noexcept {
    for (size_t i = first; i < _blocks.size(); ++i) {
        _blocks[i].block.set_owner(&_blocks[i].block);
    }
}

size_t atomic_cell_or_collection_block_tree::loader::lower_bound(block_index_type block_index) const noexcept {
    // Blocks usually come in increasing index order.
    if (_blocks.empty() || _blocks.back().index < block_index) {
        return _blocks.size();
    }
    return std::ranges::lower_bound(_blocks, block_index, std::less<>(), &entry::index) - _blocks.begin();
}

atomic_cell_or_collection_block*
atomic_cell_or_collection_block_tree::loader::find_block(block_index_type block_index) noexcept {
    const auto pos = lower_bound(block_index);
    return pos < _blocks.size() && _blocks[pos].index == block_index ? _blocks[pos].block.block() : nullptr;
}

void atomic_cell_or_collection_block_tree::loader::set_block(block_index_type block_index, block_ptr&& block) {
    const auto pos = lower_bound(block_index);
    if (pos < _blocks.size() && _blocks[pos].index == block_index) {
        auto& slot = _blocks[pos].block;
        _size -= slot.block()->nr_present();
        current_allocator().destroy(slot.block());
        _size += block->nr_present();
        install(slot, node_ptr(block.release()));
        return;
    }
    if (_blocks.size() == _blocks.capacity()) {
        // Allocates at most once if no more than _max_blocks blocks are set.
        // The entries move, so their blocks need to be told.
        _blocks.reserve(std::max(_max_blocks, _blocks.size() * 2));
        set_owners(0);
    }
    // Doesn't allocate; the entries after pos move.
    _blocks.insert(_blocks.begin() + pos, entry{block_index, {}});
    _size += block->nr_present();
    install(_blocks[pos].block, node_ptr(block.release()));
    set_owners(pos + 1);
}

void atomic_cell_or_collection_block_tree::loader::load_nonempty_into(atomic_cell_or_collection_block_tree& tree) {
    SCYLLA_ASSERT(tree.empty());
    constexpr unsigned bits = atomic_cell_or_collection_block_vector_index_bits;
    const unsigned height = _height;
    throwing_assert(height_for(_blocks.back().index) <= height);
    if (height == 0) {
        // A single block, with index 0.
        install(tree._root, _blocks.front().block);
    } else {
        // The nodes of height h are identified by the distinct `index >> (h * bits)`
        // of the blocks they hold; the vectors of height h are the parents of the
        // nodes of height h - 1, grouped by their identifiers `>> bits`. Calls
        // on_child(child, identifier) for each node of height h - 1, numbered in
        // index order, and on_vector() before the first child of each vector of
        // height h.
        auto for_each_child = [&] (unsigned h, std::invocable<size_t, block_index_type> auto&& on_child, std::invocable<> auto&& on_vector) {
            const unsigned child_shift = (h - 1) * bits;
            size_t child = 0;
            for (size_t i = 0; i < _blocks.size(); ++i) {
                const auto key = _blocks[i].index >> child_shift;
                if (i > 0 && (_blocks[i - 1].index >> child_shift) == key) {
                    continue;
                }
                if (i == 0 || (_blocks[i - 1].index >> child_shift >> bits) != key >> bits) {
                    on_vector();
                }
                on_child(child++, key);
            }
        };
        // Allocate all vectors first, empty but with their final capacity, in order
        // of height and then index. vectors[level_begin[h]] is the first vector of
        // height h; the last vector is the root.
        std::array<size_t, max_height + 1> level_begin;
        size_t nr_vectors = 0;
        for (unsigned h = 1; h <= height; ++h) {
            level_begin[h] = nr_vectors;
            for_each_child(h, [] (size_t, block_index_type) {}, [&] { ++nr_vectors; });
        }
        utils::small_vector<node_ptr, 4> vectors;
        vectors.reserve(nr_vectors);
        try {
            for (unsigned h = 1; h <= height; ++h) {
                unsigned capacity = 0;
                auto add_vector = [&] {
                    if (capacity) {
                        vectors.push_back(make_vector(0, nullptr, capacity));
                        vectors.back().set_owner(&vectors.back());
                    }
                    capacity = 0;
                };
                for_each_child(h, [&] (size_t, block_index_type) { ++capacity; }, add_vector);
                add_vector();
            }
        } catch (...) {
            for (auto& v : vectors) {
                current_allocator().destroy(v.vector());
            }
            throw;
        }
        // Link the vectors, bottom-up; this doesn't allocate.
        for (unsigned h = 1; h <= height; ++h) {
            size_t next_parent = level_begin[h];
            size_t parent = 0;
            for_each_child(h, [&] (size_t child, block_index_type key) {
                auto* v = vectors[parent].vector();
                const auto child_node = h == 1 ? _blocks[child].block : vectors[level_begin[h - 1] + child];
                // Children come in index order, so each goes after those before it.
                auto* slot = new (&v->children()[v->nr_children()]) node_ptr();
                install(*slot, child_node);
                v->_present |= bitmask::bit<atomic_cell_or_collection_block_vector::mask_type>(key & (atomic_cell_or_collection_block_vector::fanout - 1));
            }, [&] { parent = next_parent++; });
        }
        install(tree._root, vectors.back());
    }
    tree._height = height;
    tree._size = _size;
    _blocks.clear();
    _size = 0;
}

void atomic_cell_or_collection_block_tree::loader::clear() noexcept {
    for (auto& e : _blocks) {
        current_allocator().destroy(e.block.block());
    }
    _blocks.clear();
    _size = 0;
}

