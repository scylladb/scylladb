/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "sstables/parquet/fetcher.hh"

#include <algorithm>
#include <limits>

#include <seastar/core/align.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/on_internal_error.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/coroutine/exception.hh>
#include <seastar/coroutine/try_future.hh>
#include <seastar/util/defer.hh>

#include "sstables/exceptions.hh"
#include "utils/exceptions.hh"
#include "utils/log.hh"

namespace sstables::parquet {

static logging::logger fetcher_logger("parquet_fetcher");

static constexpr std::pair<uint32_t, uint32_t> no_page{std::numeric_limits<uint32_t>::max(), std::numeric_limits<uint32_t>::max()};
// The most row groups without data in the projection that one extension
// of the window passes. Each costs a check per projected column. Read-ahead
// is optional, so the window stops there, and goes on at the next
// extension or restarts at the next miss.
static constexpr uint64_t max_skipped_row_groups = 64;

// Whether a read failed with std::bad_alloc, which is also how the reader
// concurrency semaphore fails the memory requests of a read that it
// registers as inactive. Such a read is retried once when a caller asks
// for its data.
static bool failed_for_memory(std::exception_ptr e) noexcept {
    return try_catch<std::bad_alloc>(e) != nullptr;
}

// The error of a promise that failed, or null.
static std::exception_ptr error_of(const shared_promise<>& p) noexcept {
    return p.failed() ? p.get_shared_future().get_exception() : nullptr;
}

fetcher::fetcher(file f, const file_summary& s, metadata_cache& cache, std::vector<leaf_index> columns,
        read_direction direction, read_hint hint, fetch_policy policy, std::optional<reader_permit> permit,
        stream_opener open_stream, bool populate_cache)
    : _file(std::move(f))
    , _summary(s)
    , _cache(cache)
    , _permit(std::move(permit))
    , _columns(std::move(columns))
    , _direction(direction)
    , _policy(policy)
    , _alignment(std::max<uint64_t>(_file.disk_read_dma_alignment(), 1))
    , _range_end(s.rows())
    , _open_stream(std::move(open_stream))
    , _sequential(hint == read_hint::sequential && direction == read_direction::forward && bool(_open_stream))
    , _full_budget(hint == read_hint::sequential)
    , _populate_cache(populate_cache)
{
    std::ranges::sort(_columns);
    if (std::ranges::adjacent_find(_columns) != _columns.end()) {
        on_internal_error(fetcher_logger, "Parquet fetcher: a column is projected twice");
    }
    for (auto c : _columns) {
        if (c >= s.columns().size()) {
            on_internal_error(fetcher_logger, seastar::format("Parquet fetcher: column {} is not in the file", c));
        }
    }
    if (!std::has_single_bit(_alignment)) {
        on_internal_error(fetcher_logger, seastar::format("Parquet fetcher: the read alignment {} is not a power of two", _alignment));
    }
    _policy.max_request_size = std::max(align_down(_policy.max_request_size, _alignment), _alignment);
    _next_page.resize(_columns.size(), -1);
    _taken.resize(_columns.size(), no_page);
}

fetcher::~fetcher() {
    if (_gate.get_count()) {
        on_internal_error_noexcept(fetcher_logger, "Parquet fetcher destroyed without close()");
    }
}

std::optional<size_t> fetcher::column_position(leaf_index c) const noexcept {
    auto it = std::ranges::lower_bound(_columns, c);
    if (it == _columns.end() || *it != c) {
        return std::nullopt;
    }
    return it - _columns.begin();
}

bool fetcher::has_data(uint32_t g, leaf_index c) const noexcept {
    return _summary.in_place(g, c) && !_summary.all_null(g, c);
}

uint64_t fetcher::budget(uint32_t g) const noexcept {
    uint64_t n = 0;
    for (auto c : _columns) {
        n += has_data(g, c);
    }
    return std::min(std::max(n * _policy.budget_per_column, _policy.min_budget), _summary.region_size(g));
}

void fetcher::note_use(uint64_t total, uint64_t unused) noexcept {
    _current_use.total += total;
    _current_use.unused += unused;
    if (_current_use.total >= history_window()) {
        _previous_use = _current_use;
        _current_use = {};
    }
}

void fetcher::note_taken(uint64_t bytes) noexcept {
    _stats.taken_bytes += bytes;
    note_use(bytes, 0);
}

void fetcher::note_dropped(uint64_t bytes) noexcept {
    _stats.dropped_bytes += bytes;
    note_use(bytes, bytes);
    _ramping &= bytes == 0;
}

uint64_t fetcher::history_window() const noexcept {
    const uint64_t p = _policy.max_unused_percent;
    if (p == 0 || p >= 100) {
        return _policy.history_window;
    }
    // With h bytes counted and none dropped, the target is h * p / (100 - p).
    // The counts cover at least one window, so a window of this size lets
    // the target reach the budget.
    return std::max(_policy.history_window, (_frontier_budget * (100 - p) + p - 1) / p);
}

uint64_t fetcher::window_target() const noexcept {
    const uint64_t p = _ramping ? std::max(_policy.max_unused_percent, _policy.ramp_max_unused_percent) : _policy.max_unused_percent;
    if (_full_budget || p >= 100) {
        return _frontier_budget;
    }
    // The largest t such that (unused + t) / (total + t) <= p / 100: the
    // share of dropped bytes if the fetcher dropped t more.
    const uint64_t total = _current_use.total + _previous_use.total;
    const uint64_t unused = _current_use.unused + _previous_use.unused;
    const uint64_t allowed = p * total > 100 * unused ? (p * total - 100 * unused) / (100 - p) : 0;
    return std::min(allowed, _frontier_budget);
}

bool fetcher::window_full(uint64_t bytes) const noexcept {
    const uint64_t target = window_target();
    // Below the budget, the target is what the read's recent waste allows,
    // so a step goes in only if all of it fits. At the budget, the last
    // step may go past it.
    return target < _frontier_budget ? bytes + _step_bytes >= target : bytes >= target;
}

void fetcher::set_range(uint64_t begin, uint64_t end) noexcept {
    _range_begin = begin;
    _range_end = end;
    // A skip often lands among the pages fetched ahead, so those of the row
    // groups in the range are kept. Those before the cursors' new rows go
    // when the cursors take later pages (drop_behind()).
    std::erase_if(_pending, [&] (const auto& kv) {
        const uint32_t g = kv.first.row_group;
        if (_summary.row_group_end_row(g) > begin && _summary.row_group_first_row(g) < end) {
            return false;
        }
        _pending_bytes -= kv.second.size;
        note_dropped(kv.second.size);
        return true;
    });
    stop_window();
    std::erase_if(_streamed, [&] (const auto& kv) {
        const uint32_t g = kv.first;
        return _summary.row_group_end_row(g) <= begin || _summary.row_group_first_row(g) >= end;
    });
    // The new range may go on past the row group that the stream loaded
    // ahead of. The next cursor that gets a row group loads the next one.
    _streamed_ahead_of.reset();
}

void fetcher::drop_pending() noexcept {
    note_dropped(_pending_bytes);
    _pending.clear();
    _pending_bytes = 0;
    stop_window();
}

void fetcher::stop_window() noexcept {
    _wanted.clear();
    _wanted_bytes = 0;
    _window_valid = false;
    _frontier_index = nullptr;
    _stalled = false;
    drop_unused_indexes();
}

void fetcher::drop_streamed() noexcept {
    _streamed.clear();
}

void fetcher::forget_taken(leaf_index c) noexcept {
    if (auto pos = column_position(c)) {
        _taken[*pos] = no_page;
    }
}

void fetcher::want(page_key key, uint64_t offset, uint32_t size, bool now) {
    if (!_pending.contains(key)) {
        _wanted.push_back(wanted_page{key, offset, size, now});
        _wanted_bytes += size;
    }
}

void fetcher::want_page(uint32_t g, leaf_index c, const row_group_index& idx, uint32_t j, bool now) {
    // The page that the column's cursor holds is not fetched again.
    if (auto pos = column_position(c); pos && _taken[*pos] == std::pair(g, j)) {
        return;
    }
    const auto p = idx.page_at(c, j);
    want(page_key{c, g, j + 1}, p.offset, p.size, now);
}

void fetcher::want_dictionary(uint32_t g, leaf_index c, const row_group_index& idx, bool now) {
    if (_summary.has_dictionary(g, c) && !_cache.contains(metadata_cache::dictionary_key(g, c))) {
        want(page_key{c, g, 0}, idx.chunk_start(c), idx.dictionary_size(c), now);
    }
}

void fetcher::issue_wanted() {
    if (_wanted.empty()) {
        return;
    }
    // A page wanted now and ahead is kept as wanted now.
    std::ranges::sort(_wanted, {}, [] (const wanted_page& w) { return std::tuple(w.offset, w.key, !w.now); });
    auto [first, last] = std::ranges::unique(_wanted, {}, &wanted_page::key);
    _wanted.erase(first, last);
    auto clear = defer([this] () noexcept {
        _wanted.clear();
        _wanted_bytes = 0;
    });
    // The requests and the pages are made first, and the reads are started
    // once nothing can fail. Then the pages are recorded. A page that fails
    // to be recorded is read again if a cursor asks for it.
    utils::chunked_vector<io_request_ptr> requests;
    utils::chunked_vector<std::pair<page_key, pending_page>> pages;
    pages.reserve(_wanted.size());
    for (size_t i = 0; i < _wanted.size();) {
        // The pages [i, k) are read as one range, cut into requests. Ranges
        // whose aligned extents overlap or touch are merged: the bytes
        // between them are in blocks that separate requests would read too.
        const uint64_t start = _wanted[i].offset;
        uint64_t end = start + _wanted[i].size;
        size_t k = i + 1;
        while (k < _wanted.size() && align_down(_wanted[k].offset, _alignment) <= align_up(end, _alignment)) {
            end = std::max(end, _wanted[k].offset + _wanted[k].size);
            ++k;
        }
        const size_t q0 = requests.size();
        make_requests(start, end, false, requests);
        for (size_t q = q0; i < k; ++i) {
            const auto& w = _wanted[i];
            pending_page p{.offset = w.offset, .size = w.size};
            while (requests[q]->offset + requests[q]->size <= w.offset) {
                ++q;
            }
            for (size_t r = q; r < requests.size() && requests[r]->offset < w.offset + w.size; ++r) {
                p.requests.push_back(requests[r]);
                requests[r]->now |= w.now;
            }
            pages.emplace_back(w.key, std::move(p));
        }
    }
    // The requests that a cursor waits for ask for memory first.
    for (const bool now : {true, false}) {
        for (const auto& r : requests) {
            if (r->now == now) {
                start_read(r);
            }
        }
    }
    for (auto& [key, p] : pages) {
        const uint32_t size = p.size;
        if (_pending.emplace(key, std::move(p)).second) {
            _pending_bytes += size;
        }
    }
    _stats.max_pending_bytes = std::max(_stats.max_pending_bytes, _pending_bytes);
}

// Returns a request that holds the aligned block at `block`, and that can
// supply the bytes up to `end` that it holds, or null.
fetcher::io_request_ptr fetcher::reusable_request(uint64_t block, uint64_t end) noexcept {
    auto it = _live_requests.upper_bound(block);
    if (it == _live_requests.begin()) {
        return nullptr;
    }
    io_request& r = *--it;
    if (r.offset + r.size <= block) {
        return nullptr;
    }
    const uint64_t needed_end = std::min(end, r.offset + r.size);
    if (r.done.available()) {
        // A failed or short read is not reused, so that a new read reports its own error.
        if (r.done.failed() || r.data.size() < needed_end - r.offset) {
            return nullptr;
        }
    } else {
        // read() checks the size of the read against needed_end when it completes.
        r.needed_end = std::max(r.needed_end, needed_end);
    }
    // A pending page, a taken page, or the read owns the request.
    return io_request_ptr(r.shared_from_this());
}

void fetcher::make_requests(uint64_t start, uint64_t end, bool index, utils::chunked_vector<io_request_ptr>& requests) {
    uint64_t o = align_down(start, _alignment);
    uint64_t aligned_end = align_up(end, _alignment);
    if (auto head = reusable_request(o, end)) {
        o = head->offset + head->size;
        requests.push_back(std::move(head));
    }
    io_request_ptr tail;
    if (o < end) {
        tail = reusable_request(align_down(end - 1, _alignment), end);
        if (tail && tail->offset >= o) {
            aligned_end = tail->offset;
        } else {
            tail = nullptr;
        }
    }
    while (o < aligned_end) {
        const uint64_t next = std::min(aligned_end, o + _policy.max_request_size);
        auto r = make_lw_shared<io_request>();
        r->offset = o;
        r->size = next - o;
        r->needed_end = std::min(end, next);
        r->index = index;
        _live_requests.insert(*r);
        requests.push_back(std::move(r));
        o = next;
    }
    if (tail) {
        requests.push_back(std::move(tail));
    }
}

void fetcher::start_read(io_request_ptr r) noexcept {
    // A reused request is read once.
    if (r->issued) {
        return;
    }
    r->issued = true;
    try {
        // read() fails only to start, and resolves r->done otherwise.
        (void)read(r, _gate.hold());
    } catch (...) {
        r->done.set_exception(std::current_exception());
    }
}

future<> fetcher::read(io_request_ptr r, gate::holder) {
    // A failed memory request is an expected error, such as a timeout, so
    // it reaches r->done without being thrown.
    auto f = co_await coroutine::as_future(futurize_invoke([&] { return do_read(r); }));
    if (f.failed()) {
        r->done.set_exception(f.get_exception());
    } else {
        r->done.set_value();
    }
}

future<> fetcher::do_read(const io_request_ptr& r) {
    std::optional<reader_permit::resource_units> units;
    if (_permit) {
        units = co_await coroutine::try_future(_permit->request_memory(r->size));
    }
    // While the request waited for memory, the fetcher may have closed,
    // or dropped every page of the request. Then nothing reads it.
    check_open();
    if (r.use_count() == 1) {
        co_return;
    }
    ++_stats.reads;
    _stats.index_reads += r->index;
    _stats.bytes_read += r->size;
    _stats.largest_request = std::max(_stats.largest_request, r->size);
    auto data = co_await coroutine::try_future(_file.dma_read_bulk<char>(r->offset, r->size, &_intent));
    if (data.size() < r->needed_end - r->offset) {
        throw malformed_sstable_exception(seastar::format("Parquet file is malformed: a read of {} bytes at {} returned {}",
                r->size, r->offset, data.size()));
    }
    if (units) {
        data = make_tracked_temporary_buffer(std::move(data), std::move(*units));
    }
    r->data = std::move(data);
}

future<fragmented_temporary_buffer> fetcher::take(page_key key, bool retry) {
    auto it = _pending.find(key);
    if (it == _pending.end()) {
        on_internal_error(fetcher_logger, "Parquet fetcher: taking a page that was not fetched");
    }
    pending_page p = std::move(it->second);
    _pending.erase(it);
    _pending_bytes -= p.size;
    std::vector<temporary_buffer<char>> pieces;
    pieces.reserve(p.requests.size());
    for (const auto& r : p.requests) {
        auto f = co_await coroutine::as_future(r->done.get_shared_future());
        if (f.failed()) {
            auto error = f.get_exception();
            if (retry && failed_for_memory(error)) {
                // The request may be read-ahead whose memory request failed
                // while the read was inactive. The caller waits now, so the
                // page is fetched again, with new requests.
                pieces.clear();
                want(key, p.offset, p.size, true);
                issue_wanted();
                co_return co_await coroutine::try_future(take(key, false));
            }
            co_return coroutine::exception(std::move(error));
        }
        const uint64_t a = std::max(p.offset, r->offset);
        const uint64_t b = std::min(p.offset + p.size, r->offset + r->size);
        // The contiguous piece keeps the request, which owns the buffer, so
        // that a later range can reuse the request while the buffer exists.
        pieces.push_back(temporary_buffer<char>(r->data.get_write() + (a - r->offset), b - a, make_object_deleter(r)));
    }
    note_taken(p.size);
    co_return fragmented_temporary_buffer(std::move(pieces), p.size);
}

void fetcher::drop_behind(page_key key) {
    auto drop = [this] (auto from, auto to) {
        for (auto it = from; it != to; ++it) {
            _pending_bytes -= it->second.size;
            note_dropped(it->second.size);
        }
        _pending.erase(from, to);
    };
    const auto c = key.column;
    if (_direction == read_direction::forward) {
        // The dictionary of the same row group is kept: the cursor asks for it after the page.
        drop(_pending.lower_bound(page_key{c, 0, 0}), _pending.lower_bound(page_key{c, key.row_group, 0}));
        drop(_pending.lower_bound(page_key{c, key.row_group, 1}), _pending.lower_bound(key));
    } else {
        drop(_pending.upper_bound(key), _pending.lower_bound(page_key{c + 1, 0, 0}));
    }
}

void fetcher::enter_row_group(uint32_t g, row_group_index_ptr idx, uint64_t row_in_group, bool now) {
    _frontier_row_group = g;
    _frontier_budget = budget(g);
    for (size_t k = 0; k < _columns.size(); ++k) {
        const auto c = _columns[k];
        if (!has_data(g, c)) {
            _next_page[k] = -1;
            continue;
        }
        if (_direction == read_direction::forward) {
            _next_page[k] = row_in_group ? idx->page_of(c, row_in_group) : 0;
        } else {
            _next_page[k] = row_in_group < idx->rows() ? idx->page_of(c, row_in_group - 1) : idx->pages(c) - 1;
        }
        want_dictionary(g, c, *idx, now);
    }
    _frontier_index = std::move(idx);
    drop_unused_indexes();
}

void fetcher::reset_window(uint32_t g, row_group_index_ptr idx, uint64_t row) {
    _window_valid = true;
    _stalled = false;
    const uint64_t first = _summary.row_group_first_row(g);
    _frontier = _direction == read_direction::forward ? row : row + 1;
    enter_row_group(g, std::move(idx), _frontier - first, true);
}

fetcher::step_result fetcher::step(bool now) {
    const bool forward = _direction == read_direction::forward;
    if (forward ? _frontier >= _summary.rows() : _frontier == 0) {
        return step_result::end;
    }
    if (!_frontier_index) {
        const uint32_t g = _frontier_row_group;
        if (std::ranges::none_of(_columns, [&] (leaf_index c) { return has_data(g, c); })) {
            // Nothing to read in this row group, and no need for its OffsetIndexes.
            if (forward) {
                _frontier = _summary.row_group_end_row(g);
                ++_frontier_row_group;
            } else {
                _frontier = _summary.row_group_first_row(g);
                --_frontier_row_group;
            }
            return step_result::skipped;
        }
        if (streamed(g)) {
            // The stream reads the row group, so the window stops here, and
            // starts loading it as read-ahead.
            start_stream_load(g);
            return step_result::streamed;
        }
        // A load from the cache may complete at once.
        auto load = start_index_load(g);
        if (!load->index) {
            return step_result::waiting_for_index;
        }
        enter_row_group(g, load->index, forward ? 0 : _summary.row_group_rows(g), now);
    }
    const uint32_t g = _frontier_row_group;
    const auto& idx = *_frontier_index;
    const uint64_t first = _summary.row_group_first_row(g);
    const uint64_t r = _frontier - first;
    _step_bytes = 0;
    if (forward) {
        uint64_t boundary = idx.rows();
        for (size_t k = 0; k < _columns.size(); ++k) {
            int64_t& j = _next_page[k];
            if (j < 0) {
                continue;
            }
            const auto c = _columns[k];
            if (idx.page_at(c, j).first_row <= r) {
                _step_bytes += idx.page_at(c, j).size;
                want_page(g, c, idx, j, now);
                j = j + 1 < idx.pages(c) ? j + 1 : -1;
            }
            if (j >= 0) {
                boundary = std::min(boundary, idx.page_at(c, j).first_row);
            }
        }
        _frontier = first + boundary;
        if (boundary == idx.rows()) {
            ++_frontier_row_group;
            _frontier_index = nullptr;
        } else {
            // The next step adds the pages that start at the frontier.
            _step_bytes = 0;
            for (size_t k = 0; k < _columns.size(); ++k) {
                const int64_t j = _next_page[k];
                if (j >= 0 && idx.page_at(_columns[k], j).first_row == boundary) {
                    _step_bytes += idx.page_at(_columns[k], j).size;
                }
            }
        }
    } else {
        uint64_t boundary = 0;
        for (size_t k = 0; k < _columns.size(); ++k) {
            int64_t& j = _next_page[k];
            if (j < 0) {
                continue;
            }
            const auto c = _columns[k];
            if (idx.page_end_row(c, j) >= r) {
                _step_bytes += idx.page_at(c, j).size;
                want_page(g, c, idx, j, now);
                --j;
            }
            if (j >= 0) {
                boundary = std::max(boundary, idx.page_end_row(c, j));
            }
        }
        _frontier = first + boundary;
        if (boundary == 0) {
            --_frontier_row_group;
            _frontier_index = nullptr;
        } else {
            // The next step adds the pages that end at the frontier.
            _step_bytes = 0;
            for (size_t k = 0; k < _columns.size(); ++k) {
                const int64_t j = _next_page[k];
                if (j >= 0 && idx.page_end_row(_columns[k], j) == boundary) {
                    _step_bytes += idx.page_at(_columns[k], j).size;
                }
            }
        }
    }
    return step_result::stepped;
}

void fetcher::extend(bool on_miss) {
    if (!_window_valid) {
        return;
    }
    // The window refills only once half of it was taken, so that each
    // refill makes requests of a useful size, and only if the next step
    // fits.
    if (!on_miss && (_pending_bytes >= window_target() / 2 || window_full(_pending_bytes))) {
        return;
    }
    advance(on_miss);
}

void fetcher::advance(bool on_miss) {
    const bool forward = _direction == read_direction::forward;
    _stalled = false;
    _advancing = true;
    auto done = defer([this] () noexcept { _advancing = false; });
    uint64_t skipped = 0;
    for (bool first = on_miss;; first = false) {
        // A miss always takes one step, which covers the page asked for,
        // and the pages of the other cursors at the same row.
        if (!first) {
            if (forward ? _frontier >= _range_end : _frontier <= _range_begin) {
                break;
            }
            // The target of the frontier's row group, which a step may change.
            if (window_full(_pending_bytes + _wanted_bytes)) {
                break;
            }
        }
        const auto r = step(first);
        if (r == step_result::waiting_for_index) {
            _stalled = true;
            break;
        }
        if (r == step_result::end || r == step_result::streamed || (r == step_result::skipped && ++skipped == max_skipped_row_groups)) {
            break;
        }
    }
    issue_wanted();
}

void fetcher::resume_window() noexcept {
    if (_closing || _advancing || !_stalled || !_window_valid || _frontier_index) {
        return;
    }
    // A load that is in progress resumes the window when it completes, and
    // a load that failed stops it. A load that failed for memory, or was
    // dropped, is started again.
    if (auto it = _index_loads.find(_frontier_row_group); it != _index_loads.end()) {
        const auto& load = *it->second;
        if (!load.done.available() || (load.done.failed() && !failed_for_memory(error_of(load.done)))) {
            return;
        }
    }
    try {
        advance(false);
    } catch (...) {
        // Read-ahead is optional. The window restarts at the next miss.
        fetcher_logger.debug("Parquet fetcher: read-ahead failed: {}", std::current_exception());
        _wanted.clear();
        _wanted_bytes = 0;
        _window_valid = false;
        _stalled = false;
    }
}

future<fragmented_temporary_buffer> fetcher::get_page(uint32_t g, leaf_index c, row_group_index_ptr idx, uint32_t j, uint64_t row) {
    consumer_call call(*this);
    resume_window();
    ++_stats.pages_taken;
    if (streamed(g)) {
        auto s = co_await coroutine::try_future(get_streamed(g));
        const auto p = idx->page_at(c, j);
        note_taken(p.size);
        co_return slice(s, p.offset, p.size);
    }
    const page_key key{c, g, j + 1};
    drop_behind(key);
    const bool miss = !_pending.contains(key);
    if (miss) {
        ++_stats.page_misses;
    }
    if (miss || !_window_valid) {
        // After set_range(), the window restarts at the first page taken,
        // and steps over the pages that set_range() kept.
        reset_window(g, idx, row);
    }
    extend(miss);
    if (!_pending.contains(key)) {
        // The column is not one that the window covers.
        const auto p = idx->page_at(c, j);
        want(key, p.offset, p.size, true);
        issue_wanted();
    }
    if (auto pos = column_position(c)) {
        _taken[*pos] = {g, j};
    }
    co_return co_await coroutine::try_future(take(key));
}

future<fragmented_temporary_buffer> fetcher::get_dictionary_page(uint32_t g, leaf_index c, const row_group_index& idx) {
    consumer_call call(*this);
    resume_window();
    ++_stats.dictionary_pages_taken;
    if (streamed(g)) {
        auto s = co_await coroutine::try_future(get_streamed(g));
        note_taken(idx.dictionary_size(c));
        co_return slice(s, idx.chunk_start(c), idx.dictionary_size(c));
    }
    const page_key key{c, g, 0};
    if (!_pending.contains(key)) {
        want(key, idx.chunk_start(c), idx.dictionary_size(c), true);
        issue_wanted();
    }
    co_return co_await coroutine::try_future(take(key));
}

lw_shared_ptr<fetcher::index_load> fetcher::start_index_load(uint32_t g) {
    auto it = _index_loads.find(g);
    if (it != _index_loads.end()) {
        const auto& old = *it->second;
        // A load that was dropped, or that failed for memory, which may be
        // because the read was inactive, is started again.
        if (!old.done.available() || old.index || (old.done.failed() && !failed_for_memory(error_of(old.done)))) {
            return it->second;
        }
    }
    auto load = make_lw_shared<index_load>();
    if (it != _index_loads.end()) {
        it->second = load;
    } else {
        _index_loads.emplace(g, load);
    }
    try {
        // load_index() fails only to start, and resolves load->done otherwise.
        (void)load_index(g, load, _gate.hold());
    } catch (...) {
        load->done.set_exception(std::current_exception());
    }
    return load;
}

future<> fetcher::load_index(uint32_t g, lw_shared_ptr<index_load> load, gate::holder) {
    auto f = co_await coroutine::as_future(futurize_invoke([&] { return read_index(g); }));
    if (f.failed()) {
        // A failed load stays, so that get_index() reports its error.
        load->done.set_exception(f.get_exception());
        co_return;
    }
    load->index = f.get();
    load->done.set_value();
    // Without a call in progress, the read may be inactive, so the window
    // goes on at the next call.
    if (load->index && may_request_memory()) {
        resume_window();
    }
}

// Every memory request of a load starts before its first suspension, so
// within the call that starts the load, apart from a read of a block whose
// cache entry was evicted while the load waited. Returns null if the load
// was dropped.
//
// A hit asks for the memory of its copy, which holds the projected columns
// only. A miss asks for a bound on the memory of the decoder, reads the
// block, decodes it into the compact form, adds that to the cache if the
// fetcher populates it, and copies the projected columns out of it.
future<row_group_index_ptr> fetcher::read_index(uint32_t g) {
    const auto& rg = _summary.row_group(g);
    // Taken before any suspension, while the cursor that asks for the index
    // keeps the row group among the streamed ones.
    streamed_row_group_ptr streamed_bytes;
    if (auto it = _streamed.find(g); it != _streamed.end() && it->second->done.available() && !it->second->done.failed()) {
        streamed_bytes = it->second;
    }
    {
        auto cached_index = _cache.get_index(_summary, g, _columns, _permit);
        std::optional<metadata_cache::cached_index> cached;
        bool waited = false;
        if (cached_index.available()) {
            cached = cached_index.get();
        } else {
            waited = true;
            cached = co_await coroutine::try_future(std::move(cached_index));
            check_open();
        }
        if (cached) {
            co_return make_lw_shared<const charged_row_group_index>(charged_row_group_index{std::move(cached->index), std::move(cached->memory)});
        }
        if (waited && !may_request_memory()) {
            // The entry was evicted while the copy waited, and the read
            // may be inactive now. The next call that needs the block
            // loads it again.
            co_return nullptr;
        }
    }
    const uint64_t start = rg.offset_index_offset;
    const uint64_t end = start + rg.offset_index_length;
    // The memory of the decoder, which the index takes over.
    auto bound_units = _permit
            ? futurize_invoke([&] { return _permit->request_memory(row_group_index_decode_memory(_summary, g)); })
                    .then([] (reader_permit::resource_units u) { return std::optional(std::move(u)); })
            : make_ready_future<std::optional<reader_permit::resource_units>>();
    // The bytes of the block, which read() or the streamed row group charges.
    fragmented_temporary_buffer block;
    std::exception_ptr ex;
    try {
        if (streamed_bytes) {
            block = slice(streamed_bytes, start, end - start);
        } else {
            utils::chunked_vector<io_request_ptr> requests;
            make_requests(start, end, true, requests);
            for (const auto& r : requests) {
                start_read(r);
            }
            std::vector<temporary_buffer<char>> pieces;
            for (const auto& r : requests) {
                auto f = co_await coroutine::as_future(r->done.get_shared_future());
                if (f.failed()) {
                    ex = f.get_exception();
                    break;
                }
                const uint64_t a = std::max(start, r->offset);
                const uint64_t b = std::min(end, r->offset + r->size);
                pieces.push_back(r->data.share(a - r->offset, b - a));
            }
            requests.clear();
            if (!ex) {
                block = fragmented_temporary_buffer(std::move(pieces), rg.offset_index_length);
            }
        }
    } catch (...) {
        ex = std::current_exception();
    }
    auto bound = co_await coroutine::try_future(std::move(bound_units));
    if (ex) {
        co_await coroutine::return_exception_ptr(std::move(ex));
    }
    check_open();
    auto compact = co_await coroutine::try_future(decode_offset_index_block(_summary, g, std::move(block)));
    check_open();
    if (_populate_cache) {
        _cache.insert(metadata_cache::index_key(g), byte_array_view(compact));
    }
    auto idx = co_await coroutine::try_future(make_row_group_index(_summary, g, _columns, compact));
    compact = {};
    check_open();
    // The bound covers the decoder's peak, which is above the size of the
    // index, and is loose. So the bound is released, and the index is
    // charged at its size. This lowers the charge, so it need not wait,
    // and it asks for no memory, which the read may not do now if it is
    // inactive.
    std::optional<reader_permit::resource_units> memory;
    if (bound) {
        bound.reset();
        memory = _permit->consume_memory(idx.memory_usage());
    }
    co_return make_lw_shared<const charged_row_group_index>(charged_row_group_index{std::move(idx), std::move(memory)});
}

void fetcher::check_open() const {
    if (_closing) {
        throw std::runtime_error("Parquet fetcher: closed");
    }
}

void fetcher::drop_unused_indexes() noexcept {
    std::erase_if(_index_loads, [] (const auto& kv) {
        const auto& load = kv.second;
        return load.use_count() == 1 && load->index && load->index.use_count() == 1;
    });
}

future<row_group_index_ptr> fetcher::get_index(uint32_t g) {
    consumer_call call(*this);
    resume_window();
    if (streamed(g)) {
        // The OffsetIndex block is among the streamed bytes.
        (void)co_await coroutine::try_future(get_streamed(g));
    }
    // A load that started before this call may have been dropped, or may
    // have failed for memory while the read was inactive. Then the block
    // is loaded again, once. That load starts within this call, so it is
    // not dropped, and its error is reported.
    for (bool first = true;; first = false) {
        auto load = start_index_load(g);
        auto f = co_await coroutine::as_future(load->done.get_shared_future());
        if (load->index) {
            co_return load->index;
        }
        auto error = f.failed() ? f.get_exception() : nullptr;
        if (first && (!error || failed_for_memory(error))) {
            continue;
        }
        if (!error) {
            on_internal_error(fetcher_logger, seastar::format("Parquet fetcher: the load of the OffsetIndex block of row group {} was dropped", g));
        }
        if (auto it = _index_loads.find(g); it != _index_loads.end() && it->second == load) {
            _index_loads.erase(it);
        }
        co_return coroutine::exception(std::move(error));
    }
}

future<std::optional<reader_permit::resource_units>> fetcher::request_memory(uint64_t size) {
    if (!_permit) {
        return make_ready_future<std::optional<reader_permit::resource_units>>();
    }
    return futurize_invoke([&] { return _permit->request_memory(size); })
            .then([] (reader_permit::resource_units u) { return std::optional(std::move(u)); });
}

uint64_t fetcher::stream_memory() const noexcept {
    return _policy.stream_buffer_size * (_policy.stream_read_ahead + 1);
}

uint64_t fetcher::streamed_end(uint32_t g) const noexcept {
    const auto& rg = _summary.row_group(g);
    return rg.offset_index_offset + rg.offset_index_length;
}

bool fetcher::streamed(uint32_t g) const noexcept {
    return _sequential && streamed_end(g) - _summary.region_start(g) <= _policy.max_streamed_row_group;
}

fetcher::streamed_row_group_ptr fetcher::start_stream_load(uint32_t g) {
    auto it = _streamed.find(g);
    if (it != _streamed.end()) {
        const auto& old = *it->second;
        // A load that failed for memory before it used the stream, which
        // may be because the read was inactive, is started again.
        if (!old.done.failed() || old.used_stream || !failed_for_memory(error_of(old.done))) {
            return it->second;
        }
    }
    auto s = make_lw_shared<streamed_row_group>();
    s->row_group = g;
    s->start = _summary.region_start(g);
    s->end = streamed_end(g);
    if (it != _streamed.end()) {
        it->second = s;
    } else {
        _streamed.emplace(g, s);
    }
    const bool with_stream_memory = _permit && !_stream_memory_requested;
    _stream_memory_requested |= with_stream_memory;
    try {
        // load_streamed() fails only to start, and resolves s->done and
        // s->turn otherwise.
        (void)load_streamed(s, with_stream_memory, _gate.hold());
    } catch (...) {
        _stream_memory_requested &= !with_stream_memory;
        s->done.set_exception(std::current_exception());
        s->turn.set_value();
    }
    return s;
}

// Every memory request of a load starts before its first suspension, so
// within the call that starts the load. The load waits for its turn to use
// the stream after it has the memory, so that a load that waits for memory
// holds no bytes of the stream.
future<> fetcher::load_streamed(streamed_row_group_ptr s, bool with_stream_memory, gate::holder) {
    auto memory = request_memory(s->end - s->start);
    auto stream_memory_units = with_stream_memory
            ? request_memory(stream_memory())
            : make_ready_future<std::optional<reader_permit::resource_units>>();
    auto previous = std::exchange(_stream_turn, s->turn.get_shared_future());
    std::exception_ptr ex;
    // A failed memory request is an expected error, such as a timeout, so
    // it is not thrown.
    auto units = co_await coroutine::as_future(std::move(memory));
    auto stream_units = co_await coroutine::as_future(std::move(stream_memory_units));
    if (stream_units.failed()) {
        units.ignore_ready_future();
        ex = stream_units.get_exception();
    } else {
        if (auto u = stream_units.get()) {
            _stream_memory = std::move(*u);
        }
        if (units.failed()) {
            ex = units.get_exception();
        } else {
            s->memory = units.get();
        }
    }
    if (!ex) {
        try {
            check_open();
            if (previous) {
                co_await previous->get_future();
            }
            check_open();
            co_await read_streamed(*s);
        } catch (...) {
            ex = std::current_exception();
        }
    }
    // The next load uses the stream only after the previous one is done with it.
    if (previous) {
        co_await previous->get_future();
    }
    if (ex) {
        if (with_stream_memory && !_stream_memory) {
            _stream_memory_requested = false;
        }
        _stream_broken |= s->used_stream;
        s->buffers.clear();
        s->memory.reset();
        s->done.set_exception(std::move(ex));
    } else {
        s->done.set_value();
    }
    s->turn.set_value();
}

future<> fetcher::read_streamed(streamed_row_group& s) {
    s.used_stream = true;
    if (!_stream || _stream_broken || s.start < _stream_pos || s.end > _stream_end) {
        if (_stream) {
            auto old = std::move(*_stream);
            _stream.reset();
            co_await old.close();
        }
        // A stream from offset 0 is a single download on object storage.
        const uint64_t offset = s.row_group == 0 ? 0 : s.start;
        // The stream ends at the end of the last row group of the range.
        uint64_t end = s.end;
        if (const uint64_t rows = std::min(_range_end, _summary.rows())) {
            end = std::max(end, streamed_end(_summary.row_group_of(rows - 1)));
        }
        file_input_stream_options options;
        options.buffer_size = _policy.stream_buffer_size;
        options.read_ahead = _policy.stream_read_ahead;
        _stream = co_await _open_stream(offset, end - offset, std::move(options));
        _stream_pos = offset;
        _stream_end = end;
        _stream_broken = false;
        ++_stats.streams_opened;
        check_open();
    }
    if (s.start > _stream_pos) {
        const uint64_t n = s.start - _stream_pos;
        co_await _stream->skip(n);
        _stream_pos = s.start;
        _stats.stream_skipped_bytes += n;
        check_open();
    }
    while (_stream_pos < s.end) {
        auto buf = co_await _stream->read_up_to(s.end - _stream_pos);
        if (buf.empty()) {
            throw malformed_sstable_exception(seastar::format("Parquet file is malformed: it ends at {}, within row group {} at [{}, {})",
                    _stream_pos, s.row_group, s.start, s.end));
        }
        s.offsets.push_back(_stream_pos);
        _stream_pos += buf.size();
        s.buffers.push_back(std::move(buf));
        check_open();
    }
    ++_stats.streamed_row_groups;
    _stats.streamed_bytes += s.end - s.start;
}

future<fetcher::streamed_row_group_ptr> fetcher::get_streamed(uint32_t g) {
    // A load that started before this call may have failed for memory
    // while the read was inactive. Then it is started again, once.
    for (bool first = true;; first = false) {
        auto s = start_stream_load(g);
        auto f = co_await coroutine::as_future(s->done.get_shared_future());
        if (!f.failed()) {
            if (_streamed_ahead_of != g) {
                // The first cursor that gets the row group: the cursors have
                // left the earlier row groups.
                _streamed_ahead_of = g;
                _streamed.erase(_streamed.begin(), _streamed.lower_bound(g));
                stream_ahead(g);
            }
            co_return s;
        }
        auto error = f.get_exception();
        if (first && !s->used_stream && failed_for_memory(error)) {
            continue;
        }
        if (auto it = _streamed.find(g); it != _streamed.end() && it->second == s) {
            _streamed.erase(it);
        }
        co_return coroutine::exception(std::move(error));
    }
}

void fetcher::stream_ahead(uint32_t g) noexcept {
    try {
        for (uint32_t n = g + 1, skipped = 0; n < _summary.row_groups() && skipped < max_skipped_row_groups; ++n, ++skipped) {
            if (_summary.row_group_first_row(n) >= _range_end) {
                return;
            }
            if (std::ranges::none_of(_columns, [&] (leaf_index c) { return has_data(n, c); })) {
                continue;
            }
            if (streamed(n)) {
                start_stream_load(n);
            } else {
                start_index_load(n);
            }
            return;
        }
    } catch (...) {
        // Read-ahead is optional.
        fetcher_logger.debug("Parquet fetcher: streaming ahead failed: {}", std::current_exception());
    }
}

fragmented_temporary_buffer fetcher::slice(const streamed_row_group_ptr& s, uint64_t offset, uint64_t size) {
    if (offset < s->start || offset + size > s->end) {
        on_internal_error(fetcher_logger, seastar::format("Parquet fetcher: the bytes [{}, {}) are outside row group {} at [{}, {})",
                offset, offset + size, s->row_group, s->start, s->end));
    }
    std::vector<temporary_buffer<char>> pieces;
    // The last buffer that starts at or before `offset`.
    size_t i = std::ranges::upper_bound(s->offsets, offset) - s->offsets.begin() - 1;
    for (uint64_t o = offset; o < offset + size; ++i) {
        auto& b = s->buffers[i];
        const uint64_t a = o - s->offsets[i];
        const uint64_t n = std::min<uint64_t>(b.size() - a, offset + size - o);
        // The piece keeps the row group, which owns the buffer and its charge.
        pieces.push_back(temporary_buffer<char>(b.get_write() + a, n, make_object_deleter(s)));
        o += n;
    }
    return fragmented_temporary_buffer(std::move(pieces), size);
}

future<> fetcher::close() noexcept {
    _closing = true;
    note_dropped(_pending_bytes);
    _pending.clear();
    _pending_bytes = 0;
    _wanted.clear();
    _wanted_bytes = 0;
    _window_valid = false;
    _stalled = false;
    _intent.cancel();
    co_await _gate.close();
    _frontier_index = nullptr;
    _index_loads.clear();
    _streamed.clear();
    if (_stream) {
        try {
            co_await _stream->close();
        } catch (...) {
            fetcher_logger.debug("Parquet fetcher: closing the stream failed: {}", std::current_exception());
        }
        _stream.reset();
    }
    _stream_memory.reset();
}

} // namespace sstables::parquet
