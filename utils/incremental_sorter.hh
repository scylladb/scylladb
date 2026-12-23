/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <functional>
#include <iterator>
#include <utility>

namespace utils {

/// Sorts a random-access range in place, a bounded amount of work at a time.
///
/// Sorting a large range using std::sort may take long. This class allows
/// breaking the work into steps, so that the caller can do something else
/// (e.g. yield) between them:
///
///     utils::incremental_sorter sorter(v.begin(), v.end());
///     while (!sorter.step()) {
///         // yield
///     }
///
/// The recommended way to use this class in seastar code is by calling
/// utils::sort_gently() from stall_free.hh, which yields between steps
/// when necessary.
///
/// The sort is not stable. It runs in place, in O(n log n) comparisons:
/// it is a quicksort (median-of-three pivot, explicit stack) that sorts
/// small sub-ranges using std::sort, and that falls back to heapsort for
/// a sub-range that is reached via too many unbalanced partitions.
///
/// The range must stay valid, and must not be accessed by others, until
/// step() returns true.
///
/// If the comparator, or moving or swapping the elements, throws, the range
/// is left in a valid but unspecified state, as with std::sort, and step()
/// must not be called again.
template <std::random_access_iterator Iterator, typename Compare = std::ranges::less>
requires std::sortable<Iterator, Compare>
class incremental_sorter {
public:
    /// Sub-ranges of up to this number of elements are sorted in one go, using std::sort.
    static constexpr size_t leaf_size = 256;
    /// The default amount of work done by step(),
    /// counted, approximately, in comparisons.
    static constexpr size_t default_step_budget = 2048;
private:
    using difference_type = std::iter_difference_t<Iterator>;

    // A sub-range to sort. hi is inclusive.
    struct range {
        size_t lo;
        size_t hi;
        // The number of partitioning levels allowed
        // below this range before falling back to heapsort.
        unsigned depth_limit;

        size_t size() const noexcept {
            return hi - lo + 1;
        }
    };

    enum class state {
        idle,
        // Partitioning _cur: looking up from _i for an element that isn't less than the pivot,
        scan_up,
        // then looking down from _j for an element that isn't greater than the pivot.
        scan_down,
        // Heap-sorting _cur: turning it into a max-heap, an element at a time,
        heap_build,
        // then repeatedly moving the maximum to the end of the shrinking heap.
        heap_extract,
    };

    Iterator _first;
    [[no_unique_address]] Compare _comp;
    // Sub-ranges that are pending sorting.
    // The larger part of a partitioned range is pushed first, and the smaller part,
    // that is at most half of the range, is pushed (and so popped) last,
    // so there is at most one pending range per halving of the range size.
    std::array<range, 8 * sizeof(size_t) + 1> _stack;
    unsigned _stack_size = 0;
    state _state = state::idle;
    range _cur;
    size_t _i = 0;
    size_t _j = 0;
private:
    decltype(auto) at(size_t i) const {
        return _first[difference_type(i)];
    }
    void swap_at(size_t a, size_t b) {
        std::ranges::iter_swap(_first + difference_type(a), _first + difference_type(b));
    }
    bool less(size_t a, size_t b) {
        return std::invoke(_comp, at(a), at(b));
    }
    void push(range r) noexcept {
        if (r.hi > r.lo && r.hi != size_t(-1)) {
            _stack[_stack_size++] = r;
        }
    }

    // Moves the median of the first, middle and last elements of _cur to its beginning,
    // leaving an element that isn't less than it in its end.
    void choose_pivot() {
        const size_t lo = _cur.lo;
        const size_t hi = _cur.hi;
        const size_t mid = lo + (hi - lo) / 2;
        if (less(mid, lo)) {
            swap_at(lo, mid);
        }
        if (less(hi, mid)) {
            swap_at(mid, hi);
            if (less(mid, lo)) {
                swap_at(lo, mid);
            }
        }
        swap_at(lo, mid);
    }

    // Continues partitioning _cur around the pivot, that is its first element.
    // Returns the remaining budget, that is positive only if partitioning is done.
    std::ptrdiff_t partition_some(std::ptrdiff_t budget) {
        const size_t lo = _cur.lo;
        const size_t hi = _cur.hi;
        auto&& pivot = at(lo);
        for (;;) {
            if (_state == state::scan_up) {
                for (;;) {
                    ++_i;
                    // The last element isn't less than the pivot, see choose_pivot().
                    if (_i >= hi || !std::invoke(_comp, at(_i), pivot)) {
                        break;
                    }
                    if (--budget <= 0) {
                        return budget;
                    }
                }
                _state = state::scan_down;
            }
            for (;;) {
                --_j;
                if (_j <= lo || !std::invoke(_comp, pivot, at(_j))) {
                    break;
                }
                if (--budget <= 0) {
                    return budget;
                }
            }
            _state = state::scan_up;
            if (_i >= _j) {
                break;
            }
            swap_at(_i, _j);
            if (--budget <= 0) {
                return budget;
            }
        }
        // Put the pivot in its final place, between the two parts.
        if (_j != lo) {
            swap_at(lo, _j);
        }
        const unsigned depth_limit = _cur.depth_limit - 1;
        const range left{lo, _j - 1, depth_limit};
        const range right{_j + 1, hi, depth_limit};
        if (_j - lo < hi - _j) {
            push(right);
            push(left);
        } else {
            push(left);
            push(right);
        }
        _state = state::idle;
        return budget - 1;
    }

    // Continues heap-sorting _cur, an element at a time,
    // using std::push_heap and std::pop_heap, that take O(log(size)) each.
    // std::make_heap is not used since it can't be done in bounded steps.
    // Returns the remaining budget, that is positive only if sorting _cur is done.
    std::ptrdiff_t heapsort_some(std::ptrdiff_t budget) {
        const size_t size = _cur.size();
        const auto begin = _first + difference_type(_cur.lo);
        // The number of levels in the heap
        const std::ptrdiff_t height = std::bit_width(size);
        if (_state == state::heap_build) {
            // The first _i elements of _cur are a max-heap
            while (_i < size) {
                ++_i;
                std::push_heap(begin, begin + difference_type(_i), std::ref(_comp));
                // up to 1 comparison per level of the heap
                if ((budget -= height) <= 0) {
                    return budget;
                }
            }
            _state = state::heap_extract;
            _j = size;
        }
        // The first _j elements of _cur are a max-heap, and the rest are in their final place
        while (_j > 1) {
            std::pop_heap(begin, begin + difference_type(_j), std::ref(_comp));
            --_j;
            // up to 2 comparisons per level of the heap
            if ((budget -= 2 * height) <= 0) {
                return budget;
            }
        }
        _state = state::idle;
        return budget - 1;
    }

    // Starts sorting the next pending sub-range.
    // Returns the remaining budget.
    std::ptrdiff_t start_next(std::ptrdiff_t budget) {
        _cur = _stack[--_stack_size];
        const size_t size = _cur.size();
        if (size <= leaf_size) {
            std::sort(_first + difference_type(_cur.lo), _first + difference_type(_cur.hi + 1), std::ref(_comp));
            return budget - std::ptrdiff_t(size * std::bit_width(size));
        }
        if (_cur.depth_limit == 0) {
            _state = state::heap_build;
            _i = 1;
            return budget - 1;
        }
        choose_pivot();
        _state = state::scan_up;
        _i = _cur.lo;
        _j = _cur.hi + 1;
        return budget - 4;
    }
public:
    /// Constructs a sorter of the range [first, last).
    ///
    /// \param depth_limit the number of partitioning levels allowed before falling
    ///        back to heapsort. Exposed for testing the fallback.
    incremental_sorter(Iterator first, Iterator last, Compare comp, unsigned depth_limit)
            : _first(std::move(first))
            , _comp(std::move(comp)) {
        const size_t size = last - _first;
        if (size > 1) {
            _stack[_stack_size++] = range{0, size - 1, depth_limit};
        }
    }
    incremental_sorter(Iterator first, Iterator last, Compare comp = Compare())
            // Perfectly balanced partitioning takes about log2(size) levels.
            // Allow twice as much, as std::sort implementations commonly do.
            : incremental_sorter(first, last, std::move(comp), 2 * std::bit_width(size_t(last - first))) {
    }

    /// Does some of the sorting work.
    ///
    /// \param budget the amount of work to do, counted, approximately, in comparisons.
    ///        A step may exceed it by the work it takes to sort leaf_size elements.
    /// \return true if the range is sorted, false if step() needs to be called again.
    bool step(size_t budget = default_step_budget) {
        std::ptrdiff_t remaining = std::max<std::ptrdiff_t>(budget, 1);
        while (remaining > 0) {
            switch (_state) {
            case state::idle:
                if (!_stack_size) {
                    return true;
                }
                remaining = start_next(remaining);
                break;
            case state::scan_up:
            case state::scan_down:
                remaining = partition_some(remaining);
                break;
            case state::heap_build:
            case state::heap_extract:
                remaining = heapsort_some(remaining);
                break;
            }
        }
        return _state == state::idle && !_stack_size;
    }
};

}
