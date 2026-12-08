/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

// This file is part of the object storage page cache (the 'disk_cache': 'pages'
// keyspace storage option): a data_source which reads a byte range of an
// sstable component through the cache. See
// sstables/object_storage_page_cache_source.hh.

#include <algorithm>
#include <optional>
#include <stdexcept>
#include <fmt/format.h>
#include <seastar/core/coroutine.hh>
#include "sstables/object_storage_page_cache_source.hh"
#include "sstables/decompressing_cursor.hh"
#include "sstables/sstables_manager.hh"
#include "utils/log.hh"
#include "utils/memory_limit_reached.hh"

namespace sstables {

extern logging::logger sstlog;

// A cache which fails - say, because its disk is full or broken - might
// fail every read, so its errors are logged at most once a minute.
static thread_local logging::logger::rate_limit cache_error_rate_limit{std::chrono::minutes(1)};

namespace {

class page_cached_source_impl : public data_source_impl {
    object_storage_page_cache& _cache;
    sstable_id _sst;
    component_type _component;
    shared_ptr<const page_geometry> _geometry;
    // If the pages are framed chunks (see framed_chunk_page_geometry), their
    // codec, and the reader of the chunks from the object store.
    const framed_chunk_codec* _codec;
    std::optional<framed_chunk_stream_reader> _chunk_reader;
    object_storage_range_reader _read_range;
    populate_disk_cache _populate;
    // The statistics of hits and misses of this kind of read, and the
    // statistics of the sstable's table (if given).
    object_storage_page_cache_read_stats& _read_stats;
    lw_shared_ptr<object_storage_page_cache_table_stats> _table_stats;
    // The read's permit, if given, which the cursors charge for their memory.
    std::optional<reader_permit> _permit;
    // The next byte to return, and the end of the requested range.
    uint64_t _pos;
    uint64_t _end;
    // The end of the requested range, extended to the end of its last page -
    // except for framed chunks, which may end after it: the part of the last
    // chunk which is in the range is returned, but not cached.
    uint64_t _pages_end;
    // The cursor which reads the cache, from the first page which the source
    // looks up in the cache until it misses, or fails.
    std::unique_ptr<object_storage_page_cache::page_cursor> _cursor;
    // The request to the object store, once it has started, and the position
    // of the next byte it will return, which is always at a page boundary.
    std::optional<input_stream<char>> _object;
    uint64_t _object_pos = 0;
    // The pages which were cached at or after a position of the request, in
    // offset order, from the next one which it will return (see
    // already_cached()) - and whether there may be more cached pages after
    // them.
    std::vector<object_storage_page_cache::page_hits> _cached_ahead;
    size_t _cached_ahead_next = 0;
    bool _more_cached_ahead = false;
    // Whether the source looks up the cache - which it doesn't when it
    // refreshes the cached pages (see make_page_refreshing_source()).
    bool _lookup;
public:
    page_cached_source_impl(object_storage_page_cache& cache, sstable_id sst, component_type component,
            shared_ptr<const page_geometry> geometry, uint64_t offset, uint64_t length,
            object_storage_range_reader read_range, populate_disk_cache populate,
            lw_shared_ptr<object_storage_page_cache_table_stats> table_stats, std::optional<reader_permit> permit, bool lookup = true)
        : _cache(cache)
        , _sst(sst)
        , _component(component)
        , _geometry(std::move(geometry))
        , _codec(_geometry->framed_chunks())
        , _read_range(std::move(read_range))
        , _populate(populate)
        , _read_stats(populate ? cache.get_stats().populating : cache.get_stats().non_populating)
        , _table_stats(std::move(table_stats))
        , _permit(std::move(permit))
        , _pos(offset)
        , _end(offset + length)
        , _pages_end(length && !_codec ? _geometry->pages_covering(offset, offset + length).end : _end)
        , _lookup(lookup)
    {
        if (_codec) {
            _chunk_reader.emplace(*_codec);
        }
    }

    virtual future<temporary_buffer<char>> get() override {
        if (_pos >= _end) {
            co_return temporary_buffer<char>();
        }
        uint64_t start = page_start(_pos);
        temporary_buffer<char> data;
        if (_object && start - _object_pos > max_read_through_skip) {
            // A long skip: close the request, rather than download the pages
            // it skipped, and continue from the cache.
            co_await _object->close();
            _object.reset();
        }
        if (!_object) {
            if (_lookup) {
                data = co_await get_cached_page(start);
            }
            if (data.empty()) {
                // The source reads the rest of the range from the object
                // store, so it doesn't need the cursor - unless it skips far,
                // and then it looks up the cache with a new cursor.
                co_await close_cursor();
                _cache.get_stats().object_reads++;
                _cache.get_stats().object_read_bytes += _pages_end - start;
                if (_table_stats) {
                    _table_stats->object_reads++;
                    _table_stats->object_read_bytes += _pages_end - start;
                }
                _object = input_stream<char>(co_await _read_range(start, _pages_end - start));
                _object_pos = start;
                _cached_ahead.clear();
                _cached_ahead_next = 0;
                _more_cached_ahead = _lookup && _populate;
            } else {
                _read_stats.hits++;
                if (_table_stats) {
                    table_read_stats().hits++;
                }
            }
        }
        if (_object) {
            // Read the pages up to the one which holds _pos - including those
            // that a short skip() passed over, to cache them too (the request
            // to the object store returns them anyway).
            do {
                start = _object_pos;
                data = co_await read_page_from_object();
            } while (start + data.size() <= _pos);
        }
        // Return only the part of the page inside the requested range.
        uint64_t len = std::min(start + data.size(), _end) - _pos;
        data.trim_front(_pos - start);
        data.trim(len);
        _pos += len;
        co_return data;
    }

    virtual future<temporary_buffer<char>> skip(uint64_t n) override {
        // Like data_source_impl's default skip(), refuse to skip beyond the end.
        if (n > _end - _pos) {
            throw std::runtime_error("premature end of stream");
        }
        _pos += n;
        co_return temporary_buffer<char>();
    }

    virtual future<> close() override {
        co_await close_cursor();
        if (_object) {
            co_await _object->close();
        }
    }

private:
    // The start of the page which holds the byte at pos. A framed chunk starts
    // at pos: the readers of framed chunks read from the start of a chunk,
    // and skip to the starts of chunks, and the source returns whole chunks,
    // so the next one starts where the last one ended.
    uint64_t page_start(uint64_t pos) const {
        return _codec ? pos : _geometry->page_at(pos).start;
    }

    // Whether the data is a whole page which starts at the given offset - or,
    // for framed chunks, a whole chunk.
    bool whole_page(uint64_t start, const temporary_buffer<char>& data) const {
        if (!_codec) {
            auto page = _geometry->page_at(start);
            return data.size() == page.end - page.start;
        }
        try {
            _codec->parse(std::string_view(data.get(), data.size()));
            return true;
        } catch (...) {
            return false;
        }
    }

    object_storage_page_cache_read_stats& table_read_stats() {
        return &_read_stats == &_cache.get_stats().populating ? _table_stats->populating : _table_stats->non_populating;
    }

    // Returns the page which starts at the given offset from the cache, or an
    // empty buffer if it is not cached. Starts a cursor at the first page
    // which it looks up, and reads the following pages with it.
    //
    // The object store holds all the pages, so a failure to read the cache
    // doesn't fail the read: the page is read from the object store, as if
    // it wasn't cached - except when the read uses more memory than its
    // semaphore allows, which fails the read.
    future<temporary_buffer<char>> get_cached_page(uint64_t start) {
        temporary_buffer<char> data;
        std::exception_ptr ex;
        std::exception_ptr memory_limit;
        try {
            if (!_cursor) {
                _cursor = _cache.read_pages(_sst, _component, start, _pages_end, _populate, _permit ? &*_permit : nullptr);
            }
            data = co_await _cursor->get_page(start);
        } catch (const utils::memory_limit_reached&) {
            memory_limit = std::current_exception();
        } catch (...) {
            ex = std::current_exception();
        }
        if (memory_limit) {
            co_await close_cursor();
            co_return coroutine::exception(std::move(memory_limit));
        }
        if (ex) {
            _cache.get_stats().read_errors++;
            sstlog.log(log_level::warn, cache_error_rate_limit,
                    "Failed to read the object storage page cache of {} component of sstable {}, reading from the object store: {}",
                    _component, _sst, ex);
            co_await close_cursor();
        }
        // A cached page of the wrong size cannot be a page of this component,
        // so it is treated as missing, and is read again from the object store.
        if (!data.empty() && !whole_page(start, data)) {
            data = {};
        }
        co_return data;
    }

    future<> close_cursor() noexcept {
        if (_cursor) {
            co_await _cursor->close();
            _cursor.reset();
        }
    }

    // Reads the page which starts at _object_pos from the object store, and
    // caches it, unless this source must not populate the cache.
    future<temporary_buffer<char>> read_page_from_object() {
        uint64_t start = _object_pos;
        temporary_buffer<char> data;
        // Whether the data is the whole page, which can be cached.
        bool whole = true;
        if (_codec) {
            // The chunk's header tells its size. The request ends at the end
            // of the range, which may be inside the chunk.
            auto header = co_await _chunk_reader->read_header(*_object, start);
            data = co_await _chunk_reader->read_chunk(*_object, header);
            whole = data.size() == _codec->extent(header.frame.compressed_len);
        } else {
            auto page = _geometry->page_at(start);
            auto size = page.end - page.start;
            data = co_await _object->read_exactly(size);
            if (data.size() != size) {
                throw std::runtime_error(fmt::format("{} component of sstable {} ended at {}, before the end of the page [{}, {})",
                        _component, _sst, page.start + data.size(), page.start, page.end));
            }
        }
        _object_pos = start + data.size();
        _read_stats.misses++;
        if (_table_stats) {
            table_read_stats().misses++;
        }
        if (_populate && whole) {
            if (co_await already_cached(start, data.size())) {
                _cache.note_cached_page_read(_sst, _component, start, data.size());
            } else if (!_permit && _cache.put_page_would_wait()) {
                // A read without a permit - of an index component, through
                // the file which all the reads of the sstable share - has no
                // timeout, so rather than wait for memory, possibly beyond
                // the timeouts of the reads which wait for it, it doesn't
                // cache the page.
            } else {
                // A failure to cache the page doesn't fail the read, which has
                // the page anyway - but this source stops caching pages.
                try {
                    co_await _cache.put_page(_sst, _component, start, data.share(),
                            _permit ? _permit->timeout() : db::no_timeout);
                } catch (const timed_out_error&) {
                    // The write waited for memory until the read's timeout:
                    // the read is late already, so it doesn't wait for more.
                    _populate = populate_disk_cache::no;
                } catch (...) {
                    _cache.get_stats().write_errors++;
                    _populate = populate_disk_cache::no;
                    sstlog.log(log_level::warn, cache_error_rate_limit,
                            "Failed to write the object storage page cache of {} component of sstable {}: {}",
                            _component, _sst, std::current_exception());
                }
            }
        }
        co_return data;
    }

    // Whether the page of the given size which starts at the given offset,
    // which the request to the object store returned, is already cached - as
    // a page of that size: a cached page of another size can't be this page,
    // so the page replaces it. The request returns all the pages of the rest
    // of the range, also those which are cached - say, when point reads
    // cached some of a scan's pages - and caching such a page again would
    // write it again, and count its bytes twice, until the hand's next pass
    // recounts the cache. So the source reads which pages are cached ahead
    // of the request, a batch of their rows in pagecache_hits at a time,
    // which costs much less than writing the pages. It reads only the rows
    // of the request's range: a point read requests just a page or two, and
    // the component may have many more cached pages after them.
    //
    // A page cached after its batch was read is cached again, and a page
    // evicted after it was read isn't cached by this read: both are rare and
    // harmless. A source which refreshes the cached pages doesn't look up
    // the cache, but caches every page it reads. A failure to read which
    // pages are cached doesn't fail the read: the source caches the pages as
    // if none were.
    future<bool> already_cached(uint64_t start, uint64_t size) {
        while (true) {
            while (_cached_ahead_next < _cached_ahead.size() && _cached_ahead[_cached_ahead_next].offset < start) {
                _cached_ahead_next++;
            }
            if (_cached_ahead_next < _cached_ahead.size()) {
                const auto& page = _cached_ahead[_cached_ahead_next];
                // A row without a size (0 here) is that of a hit of a page
                // which isn't cached, so it doesn't match.
                co_return page.offset == start && page.size == size;
            }
            if (!_more_cached_ahead) {
                co_return false;
            }
            try {
                _cached_ahead = co_await _cache.get_page_hits(_sst, _component, start, _pages_end, cached_ahead_batch);
            } catch (...) {
                _cache.get_stats().read_errors++;
                sstlog.log(log_level::warn, cache_error_rate_limit,
                        "Failed to read which pages of {} component of sstable {} are cached: {}",
                        _component, _sst, std::current_exception());
                _cached_ahead.clear();
            }
            _cached_ahead_next = 0;
            _more_cached_ahead = _cached_ahead.size() == cached_ahead_batch;
        }
    }
};

class page_cached_chunk_source_impl : public framed_chunk_source {
    object_storage_page_cache& _cache;
    sstable_id _sst;
    framed_chunk_codec _codec;
    std::unique_ptr<framed_chunk_source> _inner;
    populate_disk_cache _populate;
    object_storage_page_cache_read_stats& _read_stats;
    lw_shared_ptr<object_storage_page_cache_table_stats> _table_stats;
    reader_permit _permit;
    // The range of the component which the reader reads.
    uint64_t _from;
    uint64_t _to;
    // The cursors of the cache which read the chunks forwards and backwards,
    // and the start, or the end, of the chunk which each read last: a
    // cursor reads on from chunk to chunk, while the reader reads on in its
    // direction, and is replaced when it turns around.
    std::unique_ptr<object_storage_page_cache::page_cursor> _forward;
    uint64_t _forward_last = 0;
    std::unique_ptr<object_storage_page_cache::backward_page_cursor> _backward;
    uint64_t _backward_last = 0;
public:
    page_cached_chunk_source_impl(object_storage_page_cache& cache, sstable_id sst, framed_chunk_codec codec,
            uint64_t from, uint64_t to, std::unique_ptr<framed_chunk_source> inner, populate_disk_cache populate,
            lw_shared_ptr<object_storage_page_cache_table_stats> table_stats, reader_permit permit)
        : _cache(cache)
        , _sst(sst)
        , _codec(codec)
        , _inner(std::move(inner))
        , _populate(populate)
        , _read_stats(populate ? cache.get_stats().populating : cache.get_stats().non_populating)
        , _table_stats(std::move(table_stats))
        , _permit(std::move(permit))
        , _from(from)
        , _to(to)
    {}

    virtual future<raw_chunk> read_chunk(uint64_t chunk_start, uint64_t extent_hint, direction dir, uint64_t forward_limit) override {
        auto cached = co_await get_cached_chunk([&] () -> future<std::optional<object_storage_page_cache::page>> {
            if (_forward && chunk_start <= _forward_last) {
                co_await close_cursor(_forward);
            }
            if (!_forward) {
                _forward = _cache.read_pages(_sst, component_type::Data, chunk_start, _to, _populate, &_permit);
            }
            _forward_last = chunk_start;
            auto data = co_await _forward->get_page(chunk_start);
            co_return data.empty() ? std::nullopt : std::optional(object_storage_page_cache::page{chunk_start, std::move(data)});
        });
        if (cached) {
            auto& [chunk, data] = *cached;
            data.trim_front(chunk.frame_len);
            co_return raw_chunk{chunk.compressed.size(), std::move(data)};
        }
        auto raw = co_await _inner->read_chunk(chunk_start, extent_hint, dir, forward_limit);
        count_miss();
        // The bytes of the chunk after its header are at the start of
        // raw.rest, which may extend past the chunk - or be shorter, if the
        // file ends before the chunk does, which its parser reports.
        uint64_t header_len = _codec.frame_len(raw.compressed_len);
        uint64_t extent = _codec.extent(raw.compressed_len);
        if (_populate && raw.rest.size() >= extent - header_len) {
            temporary_buffer<char> page(extent);
            _codec.write_header(page.get_write(), raw.compressed_len);
            std::copy_n(raw.rest.get(), extent - header_len, page.get_write() + header_len);
            co_await put_chunk(chunk_start, std::move(page));
        }
        co_return raw;
    }

    virtual future<raw_previous_chunk> read_previous_chunk(uint64_t chunk_end) override {
        auto cached = co_await get_cached_chunk([&] () -> future<std::optional<object_storage_page_cache::page>> {
            if (_backward && chunk_end >= _backward_last) {
                co_await close_cursor(_backward);
            }
            if (!_backward) {
                _backward = _cache.read_pages_backwards(_sst, component_type::Data, _from, _to, _populate, &_permit);
            }
            _backward_last = chunk_end;
            co_return co_await _backward->get_page_ending_at(chunk_end);
        });
        if (cached) {
            auto& [chunk, data] = *cached;
            data.trim(data.size() - chunk.frame_len);
            co_return raw_previous_chunk{std::move(data), chunk.compressed.size()};
        }
        auto raw = co_await _inner->read_previous_chunk(chunk_end);
        count_miss();
        // raw.front holds the bytes of the chunk before its footer - unless
        // the file starts after the chunk would, which its parser reports.
        uint64_t footer_len = _codec.frame_len(raw.compressed_len);
        uint64_t extent = _codec.extent(raw.compressed_len);
        if (_populate && raw.front.size() == extent - footer_len && extent <= chunk_end) {
            temporary_buffer<char> page(extent);
            std::copy_n(raw.front.get(), raw.front.size(), page.get_write());
            _codec.write_frames(page.get_write(), raw.compressed_len);
            co_await put_chunk(chunk_end - extent, std::move(page));
        }
        co_return raw;
    }

    virtual future<> close() override {
        co_await close_cursor(_forward);
        co_await close_cursor(_backward);
        co_await _inner->close();
    }

private:
    template <typename Cursor>
    static future<> close_cursor(std::unique_ptr<Cursor>& cursor) noexcept {
        if (cursor) {
            co_await cursor->close();
            cursor.reset();
        }
    }

    object_storage_page_cache_read_stats& table_read_stats() {
        return &_read_stats == &_cache.get_stats().populating ? _table_stats->populating : _table_stats->non_populating;
    }

    void count_miss() {
        _read_stats.misses++;
        if (_table_stats) {
            table_read_stats().misses++;
        }
    }

    // Looks up a chunk in the cache, with the given lookup, and returns it,
    // parsed, with the buffer which holds it, tracked by the read's permit -
    // or nothing if it isn't cached. A cached page which isn't a whole chunk
    // can't be one of this component's chunks, so it is treated as missing. A
    // failure to read the cache is treated as a miss too: the object store
    // holds all the chunks - except when the read uses more memory than its
    // semaphore allows, which fails the read.
    template <typename Lookup>
    future<std::optional<std::pair<framed_chunk, temporary_buffer<char>>>> get_cached_chunk(Lookup lookup) {
        std::optional<object_storage_page_cache::page> page;
        bool failed = false;
        std::exception_ptr memory_limit;
        try {
            page = co_await lookup();
        } catch (const utils::memory_limit_reached&) {
            memory_limit = std::current_exception();
        } catch (...) {
            failed = true;
            _cache.get_stats().read_errors++;
            sstlog.log(log_level::warn, cache_error_rate_limit,
                    "Failed to read the object storage page cache of Data component of sstable {}, reading from the object store: {}",
                    _sst, std::current_exception());
        }
        if (failed || memory_limit) {
            // The cursors start anew at the next lookup.
            co_await close_cursor(_forward);
            co_await close_cursor(_backward);
        }
        if (memory_limit) {
            co_return coroutine::exception(std::move(memory_limit));
        }
        if (!page) {
            co_return std::nullopt;
        }
        framed_chunk chunk;
        try {
            chunk = _codec.parse(std::string_view(page->data.get(), page->data.size()));
        } catch (...) {
            co_return std::nullopt;
        }
        _read_stats.hits++;
        if (_table_stats) {
            table_read_stats().hits++;
        }
        auto units = _permit.consume_memory(page->data.size());
        co_return std::pair(chunk, make_tracked_temporary_buffer(std::move(page->data), std::move(units)));
    }

    // Caches a chunk which was read from the object store. A failure to
    // cache it doesn't fail the read, which has the chunk anyway - but this
    // source stops caching chunks.
    future<> put_chunk(uint64_t offset, temporary_buffer<char> data) {
        try {
            co_await _cache.put_page(_sst, component_type::Data, offset, std::move(data), _permit.timeout());
        } catch (const timed_out_error&) {
            // The write waited for memory until the read's timeout: the read
            // is late already, so it doesn't wait for more.
            _populate = populate_disk_cache::no;
        } catch (...) {
            _cache.get_stats().write_errors++;
            _populate = populate_disk_cache::no;
            sstlog.log(log_level::warn, cache_error_rate_limit,
                    "Failed to write the object storage page cache of Data component of sstable {}: {}",
                    _sst, std::current_exception());
        }
    }
};

class permit_tracked_source_impl : public data_source_impl {
    data_source _source;
    reader_permit _permit;
public:
    permit_tracked_source_impl(data_source source, reader_permit permit)
        : _source(std::move(source)), _permit(std::move(permit)) {}
    virtual future<temporary_buffer<char>> get() override {
        auto buf = co_await _source.get();
        auto units = _permit.consume_memory(buf.size());
        co_return make_tracked_temporary_buffer(std::move(buf), std::move(units));
    }
    virtual future<temporary_buffer<char>> skip(uint64_t n) override {
        auto buf = co_await _source.skip(n);
        auto units = _permit.consume_memory(buf.size());
        co_return make_tracked_temporary_buffer(std::move(buf), std::move(units));
    }
    virtual future<> close() override {
        return _source.close();
    }
};

} // anonymous namespace

data_source make_page_cached_source(object_storage_page_cache& cache, sstable_id sst, component_type component,
        shared_ptr<const page_geometry> geometry, uint64_t offset, uint64_t length,
        object_storage_range_reader read_range, populate_disk_cache populate,
        lw_shared_ptr<object_storage_page_cache_table_stats> table_stats, std::optional<reader_permit> permit) {
    return data_source(std::make_unique<page_cached_source_impl>(cache, sst, component, std::move(geometry),
            offset, length, std::move(read_range), populate, std::move(table_stats), std::move(permit)));
}

data_source make_page_refreshing_source(object_storage_page_cache& cache, sstable_id sst, component_type component,
        shared_ptr<const page_geometry> geometry, uint64_t offset, uint64_t length,
        object_storage_range_reader read_range, populate_disk_cache populate,
        lw_shared_ptr<object_storage_page_cache_table_stats> table_stats, std::optional<reader_permit> permit) {
    return data_source(std::make_unique<page_cached_source_impl>(cache, sst, component, std::move(geometry),
            offset, length, std::move(read_range), populate, std::move(table_stats), std::move(permit), false));
}

std::unique_ptr<framed_chunk_source> make_page_cached_chunk_source(object_storage_page_cache& cache, sstable_id sst,
        framed_chunk_codec codec, uint64_t from, uint64_t to, std::unique_ptr<framed_chunk_source> inner, populate_disk_cache populate,
        lw_shared_ptr<object_storage_page_cache_table_stats> table_stats, reader_permit permit) {
    return std::make_unique<page_cached_chunk_source_impl>(cache, sst, codec, from, to, std::move(inner), populate, std::move(table_stats),
            std::move(permit));
}

data_source make_permit_tracked_source(data_source source, reader_permit permit) {
    return data_source(std::make_unique<permit_tracked_source_impl>(std::move(source), std::move(permit)));
}

} // namespace sstables
