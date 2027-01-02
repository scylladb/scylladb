/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/archive_reader.hh"

#include <algorithm>
#include <cerrno>
#include <iterator>
#include <memory>
#include <utility>
#include <vector>

#include <fmt/format.h>
#include <seastar/core/coroutine.hh>
#include <seastar/util/closeable.hh>
#include <seastar/util/memory-data-source.hh>

#include "sstables/object_storage_client.hh"
#include "utils/exceptions.hh"

namespace db::pitr {

// The part of the data that begins at `offset`. Shares the buffers.
static std::vector<temporary_buffer<char>> share_range(utils::chunked_vector<temporary_buffer<char>>& data, uint64_t offset, uint64_t size) {
    std::vector<temporary_buffer<char>> ret;
    for (auto& buf : data) {
        if (offset >= buf.size()) {
            offset -= buf.size();
            continue;
        }
        if (!size) {
            break;
        }
        const auto n = std::min<uint64_t>(size, buf.size() - offset);
        ret.push_back(buf.share(offset, n));
        offset = 0;
        size -= n;
    }
    return ret;
}

static temporary_buffer<char> linearize(std::vector<temporary_buffer<char>> data) {
    if (data.size() == 1) {
        return std::move(data.front());
    }
    size_t size = 0;
    for (const auto& buf : data) {
        size += buf.size();
    }
    temporary_buffer<char> ret(size);
    auto* p = ret.get_write();
    for (const auto& buf : data) {
        p = std::copy_n(buf.get(), buf.size(), p);
    }
    return ret;
}

archive_reader::archive_reader(const archive_storage& storage, sstring key, uint64_t size, abort_source& as)
    : _storage(storage), _key(std::move(key)), _size(size), _as(as)
{ }

future<> archive_reader::check_object() {
    uint64_t size = 0;
    try {
        size = co_await _storage.client->get_object_size(sstables::object_name(_storage.loc.bucket, _key), &_as);
    } catch (const storage_io_error& e) {
        if (e.code().value() != ENOENT) {
            throw;
        }
        throw malformed_archive_error("the archive object doesn't exist");
    }
    if (size != _size) {
        throw malformed_archive_error(fmt::format("the size of the archive object is {} bytes, instead of {} as its name says", size, _size));
    }
}

input_stream<char> archive_reader::open(uint64_t offset, uint64_t size) {
    // If the object is shorter than it should be, the object storage client
    // returns what there is, and then the end of the data. We make this an
    // error. After any error, we check if the reason is the object itself. If
    // it isn't, trying again later may work. The client already retries
    // connections that were cut.
    class checked_source final : public data_source_impl {
        archive_reader& _reader;
        data_source _source;
        uint64_t _left;
        bool _closed = false;
    public:
        checked_source(archive_reader& reader, data_source source, uint64_t size)
            : _reader(reader), _source(std::move(source)), _left(size)
        { }
        virtual future<temporary_buffer<char>> get() override {
            std::exception_ptr error;
            try {
                auto buf = co_await _source.get();
                if (buf.empty() && _left) {
                    throw std::runtime_error(fmt::format("the download of an archive object ended {} bytes too early", _left));
                }
                _left -= std::min<uint64_t>(_left, buf.size());
                co_return buf;
            } catch (...) {
                error = std::current_exception();
            }
            // First return the connection, so that the next request can't wait
            // for it.
            co_await close();
            _reader._as.check();
            co_await _reader.check_object();
            std::rethrow_exception(std::move(error));
        }
        virtual future<> close() override {
            return std::exchange(_closed, true) ? make_ready_future<>() : _source.close();
        }
    };
    return input_stream<char>(data_source(std::make_unique<checked_source>(*this,
            _storage.client->make_ranged_download_source(sstables::object_name(_storage.loc.bucket, _key), offset, size, &_as), size)));
}

future<utils::chunked_vector<temporary_buffer<char>>> archive_reader::download(uint64_t offset, uint64_t size) {
    utils::chunked_vector<temporary_buffer<char>> ret;
    co_await with_closeable(open(offset, size), coroutine::lambda([&] (input_stream<char>& in) -> future<> {
        while (auto buf = co_await in.read()) {
            ret.push_back(std::move(buf));
        }
    }));
    co_return ret;
}

future<archive_footer> archive_reader::footer() {
    if (_size <= max_download) {
        _downloaded = co_await download(0, _size);
        _downloaded_size = _size;
    }
    co_return co_await read_archive_footer(_size, [this] (uint64_t offset, size_t size) -> future<temporary_buffer<char>> {
        if (_downloaded_size) {
            co_return linearize(share_range(_downloaded, offset, size));
        }
        auto data = co_await download(offset, size);
        co_return linearize({std::make_move_iterator(data.begin()), std::make_move_iterator(data.end())});
    });
}

future<bool> archive_reader::prepare(uint64_t offset, uint64_t size) {
    if (!_downloaded_size && size <= max_download) {
        _downloaded = co_await download(offset, size);
        _downloaded_offset = offset;
        _downloaded_size = size;
    }
    co_return _downloaded_size != 0;
}

section_reader archive_reader::section(const table_section& section, std::optional<section_cipher> cipher, uint64_t max_type_depth) {
    if (_downloaded_size) {
        return section_reader(input_stream<char>(data_source(std::make_unique<util::memory_data_source>(
                        share_range(_downloaded, section.offset - _downloaded_offset, section.size)))),
                section, std::move(cipher), max_type_depth);
    }
    return section_reader(open(section.offset, section.size), section, std::move(cipher), max_type_depth);
}

}
