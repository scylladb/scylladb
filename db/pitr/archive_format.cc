/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/archive_format.hh"

#include <algorithm>
#include <array>
#include <bit>
#include <ranges>

#include <fmt/format.h>
#include <zstd.h>

#include <seastar/core/byteorder.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/simple-stream.hh>
#include <seastar/coroutine/maybe_yield.hh>

#include "db/pitr/trim.hh"
#include "utils/crc.hh"
#include "utils/fragmented_temporary_buffer.hh"
#include "utils/on_internal_error.hh"
#include "idl/pitr_archive.dist.hh"
#include "idl/pitr_archive.dist.impl.hh"
#include "idl/frozen_mutation.dist.impl.hh"
#include "idl/mutation.dist.impl.hh"
#include "idl/replay_position.dist.impl.hh"
#include "idl/uuid.dist.impl.hh"

namespace db::pitr {

namespace {

// The uncompressed size of all of a section's blocks except the last one. A
// larger block would compress better, but the buffers for a block's compressed
// and uncompressed data should not need contiguous allocations above 128 KiB.
constexpr size_t block_size = 64 * 1024;
constexpr size_t initial_block_size = 1024;

constexpr int compression_level = 3;

// The serialized sizes. They are fixed because these structures are final in
// the IDL.
const size_t block_header_size = ser::get_sizeof(archive_block_header{});
const size_t trailer_size = ser::get_sizeof(archive_trailer{});

// "SCYLPITR"
constexpr uint64_t archive_magic = 0x52544950'4c594353;

// How much read_archive_footer() reads each time. The footer and the trailer
// are usually smaller than this. If not, the rest is read in larger pieces.
constexpr size_t footer_read_size = 32 * 1024;
constexpr size_t footer_rest_read_size = 128 * 1024;

// A larger footer isn't ours, and reading it could take all the memory. Each
// section takes less than 1 KB, also with the ID of an encryption key.
constexpr size_t max_footer_size = 64 << 20;

// The size of what the footer says about the key of one section. Usually it is
// less than 1 KB.
constexpr size_t max_encryption_info_size = 64 << 10;

uint32_t block_checksum(const archive_block_header& header, std::string_view stored) {
    utils::crc32 crc;
    crc.process_le(header.size);
    crc.process_le(header.uncompressed_size);
    crc.process(reinterpret_cast<const uint8_t*>(stored.data()), stored.size());
    return crc.get();
}

// The part of the header that the encryption of the block authenticates.
std::array<char, 2 * sizeof(uint32_t)> authenticated_header(const archive_block_header& header) {
    std::array<char, 2 * sizeof(uint32_t)> ret;
    write_le<uint32_t>(ret.data(), header.size);
    write_le<uint32_t>(ret.data() + sizeof(uint32_t), header.uncompressed_size);
    return ret;
}

std::string_view as_string_view(const auto& array) {
    return {array.data(), array.size()};
}

// `crc` already covers the footer.
uint32_t trailer_checksum(utils::crc32 crc, const archive_trailer& trailer) {
    crc.process_le(trailer.footer_size);
    crc.process_le(trailer.version);
    return crc.get();
}

size_t check_zstd(size_t ret) {
    if (ZSTD_isError(ret)) {
        throw std::runtime_error(fmt::format("zstd failure: {}", ZSTD_getErrorName(ret)));
    }
    return ret;
}

// The contexts need large contiguous allocations, so each shard keeps them
// after it uses them for the first time.
ZSTD_CCtx* compression_context() {
    static thread_local std::unique_ptr<ZSTD_CCtx, decltype(&ZSTD_freeCCtx)> ctx(nullptr, ZSTD_freeCCtx);
    if (!ctx) {
        ctx.reset(ZSTD_createCCtx());
        if (!ctx) {
            throw std::bad_alloc();
        }
    }
    return ctx.get();
}

ZSTD_DCtx* decompression_context() {
    static thread_local std::unique_ptr<ZSTD_DCtx, decltype(&ZSTD_freeDCtx)> ctx(nullptr, ZSTD_freeDCtx);
    if (!ctx) {
        ctx.reset(ZSTD_createDCtx());
        if (!ctx) {
            throw std::bad_alloc();
        }
    }
    return ctx.get();
}

// Returns the block, including its header. `number` is the block's number in its
// section. `cipher` is null if the section isn't encrypted.
temporary_buffer<char> compress_block(std::string_view data, uint64_t number, const section_cipher* cipher) {
    static thread_local const std::unique_ptr<char[]> buf(new char[ZSTD_COMPRESSBOUND(block_size)]);
    auto size = check_zstd(ZSTD_compressCCtx(compression_context(), buf.get(), ZSTD_COMPRESSBOUND(block_size),
            data.data(), data.size(), compression_level));
    const auto stored_size = size + (cipher ? section_cipher::tag_size : 0);
    archive_block_header header{.size = uint32_t(stored_size), .uncompressed_size = uint32_t(data.size())};
    temporary_buffer<char> block(block_header_size + stored_size);
    auto* stored = block.get_write() + block_header_size;
    std::copy_n(buf.get(), size, stored);
    if (cipher) {
        cipher->encrypt_block(number, as_string_view(authenticated_header(header)), stored, size);
    }
    header.checksum = block_checksum(header, {stored, stored_size});
    simple_memory_output_stream out(block.get_write(), block_header_size);
    ser::serialize(out, header);
    return block;
}

// An output stream for the serializers, which cuts what is written to it into
// blocks. The blocks' memory grows with the data, because most of an object's
// tables may have very little of it.
class block_output {
    // All the blocks are full, except perhaps the last one.
    std::vector<temporary_buffer<char>> _blocks;
    size_t _last_size = 0;
public:
    void write(const char* data, size_t size) {
        while (size) {
            if (_blocks.empty() || _last_size == block_size) {
                _blocks.emplace_back(initial_block_size);
                _last_size = 0;
            }
            auto& last = _blocks.back();
            auto now = std::min(size, block_size - _last_size);
            if (_last_size + now > last.size()) {
                temporary_buffer<char> larger(std::min(std::bit_ceil(_last_size + now), block_size));
                std::copy_n(last.get(), _last_size, larger.get_write());
                last = std::move(larger);
            }
            std::copy_n(data, now, last.get_write() + _last_size);
            _last_size += now;
            data += now;
            size -= now;
        }
    }

    size_t size() const noexcept {
        return _blocks.empty() ? 0 : (_blocks.size() - 1) * block_size + _last_size;
    }

    // Removes and returns the full blocks, and with `all` also the last one.
    std::vector<temporary_buffer<char>> take(bool all) {
        std::vector<temporary_buffer<char>> ret;
        if (_blocks.empty() || (!all && _blocks.size() == 1 && _last_size < block_size)) {
            return ret;
        }
        ret = std::exchange(_blocks, {});
        if (_last_size == block_size) {
            _last_size = 0;
        } else if (all) {
            ret.back().trim(std::exchange(_last_size, 0));
        } else {
            _blocks.push_back(std::move(ret.back()));
            ret.pop_back();
        }
        return ret;
    }
};

}

// What section_encryption::tag authenticates. A field that is added to
// table_section can be added here only together with a new
// archive_format_version, because old versions wouldn't know it.
static bytes describe(const table_section& s, const archive_object_id& object) {
    bytes_ostream out;
    auto add = [&] (const auto&... values) { (ser::serialize(out, values), ...); };
    add(object.host, object.number);
    add(s.table, s.shard, s.offset, s.size, s.uncompressed_size, s.writes, s.min_timestamp, s.max_timestamp);
    add(s.encryption->options, s.encryption->key_id, s.encryption->salt);
    return to_bytes(out.linearize());
}

section_cipher make_section_cipher(const table_section& section, bytes_view table_key, const archive_object_id& object) {
    const auto& e = section.encryption.value();
    if (e.salt.size() == section_cipher::salt_size && !table_key.empty()) {
        section_cipher cipher(table_key, e.salt);
        if (cipher.check_description(describe(section, object), e.tag)) {
            return cipher;
        }
    }
    throw malformed_archive_error(fmt::format("the section of table {} in an archive object was encrypted with another key, or was changed later", section.table));
}

// Passes on only the beginning of what is written to it.
struct prefix_output {
    block_output& out;
    size_t left;

    void write(const char* data, size_t size) {
        const auto now = std::min(size, left);
        out.write(data, now);
        left -= now;
    }
};

class archive_writer::section {
    block_output _output;
    utils::chunked_vector<temporary_buffer<char>> _compressed;
    std::unordered_set<table_schema_version> _versions;
    table_section _info;
    std::optional<section_cipher> _cipher;
public:
    section(table_id table, const data_key* key) {
        _info.table = table;
        if (key) {
            _info.encryption = section_encryption{.options = key->options, .key_id = key->id, .salt = section_cipher::random_salt()};
            _cipher.emplace(key->key, _info.encryption->salt);
        }
    }

    future<> add(db::replay_position position, const column_mapping& mapping, frozen_mutation mutation, timestamp_range timestamps) {
        archived_write w{position, std::nullopt, std::move(mutation)};
        if (_versions.insert(w.mutation.schema_version()).second) {
            auto& columns = w.columns.emplace();
            for (const auto& c : mapping.columns()) {
                columns.columns.push_back({.name = c.name(), .type = c.type_name()});
            }
            columns.n_static = mapping.n_static();
        }
        auto size = ser::get_sizeof(w);
        ser::serialize(_output, uint32_t(size));
        // The mutation can be large, and it is the last field. So serialize
        // only what precedes it, and then copy and compress it in small pieces.
        const auto& representation = w.mutation.representation();
        prefix_output prefix{_output, size - representation.size()};
        ser::serialize(prefix, w);
        for (bytes_view fragment : representation.fragments()) {
            while (!fragment.empty()) {
                const auto piece = fragment.substr(0, block_size);
                _output.write(reinterpret_cast<const char*>(piece.data()), piece.size());
                fragment.remove_prefix(piece.size());
                co_await compress(false);
            }
        }
        _info.uncompressed_size += sizeof(uint32_t) + size;
        _info.min_timestamp = std::min(_info.min_timestamp, timestamps.min);
        _info.max_timestamp = std::max(_info.max_timestamp, timestamps.max);
        ++_info.writes;
    }

    // Compresses the full blocks, and with `all` also the last one.
    future<> compress(bool all) {
        for (const auto& block : _output.take(all)) {
            auto compressed = compress_block({block.get(), block.size()}, _compressed.size(), _cipher ? &*_cipher : nullptr);
            _info.size += compressed.size();
            _compressed.push_back(std::move(compressed));
            co_await coroutine::maybe_yield();
        }
    }

    future<archive_part::section> finish(uint32_t shard) && {
        co_await compress(true);
        _info.shard = shard;
        co_return archive_part::section{.info = std::move(_info), .cipher = std::move(_cipher), .blocks = std::move(_compressed)};
    }

    size_t size() const noexcept {
        return _info.size + _output.size();
    }

    size_t footer_size() const {
        return ser::get_sizeof(_info);
    }
};

archive_writer::archive_writer() = default;
archive_writer::~archive_writer() = default;
archive_writer::archive_writer(archive_writer&&) noexcept = default;

future<> archive_writer::add(db::replay_position position, const column_mapping& mapping, frozen_mutation mutation, lw_shared_ptr<const data_key> key) {
    const auto timestamps = co_await write_timestamps(mutation);
    if (timestamps.empty()) {
        co_return;
    }
    auto table = mutation.column_family_id();
    const auto [it, added] = _sections.try_emplace(table, table, key.get());
    auto& s = it->second;
    if (added) {
        _footer_size += s.footer_size();
    }
    auto old_size = s.size();
    co_await s.add(position, mapping, std::move(mutation), timestamps);
    _size += s.size() - old_size;
}

future<archive_part> archive_writer::finish(db::replay_position archived_until) && {
    // The caller may destroy the writer before the returned future resolves.
    auto sections = std::move(_sections);
    archive_part part{.archived_until = archived_until};
    for (auto& [table, s] : sections) {
        part.sections.push_back(co_await std::move(s).finish(archived_until.shard_id()));
        part.size += part.sections.back().info.size;
        part.footer_size += ser::get_sizeof(part.sections.back().info);
    }
    co_return part;
}

future<archive_footer> write_archive_object(output_stream<char>& out, const std::vector<const archive_part*>& parts, const archive_object_id& object,
        const std::map<uint32_t, db::replay_position>& archived_until) {
    utils::chunked_vector<const archive_part::section*> sections;
    for (const auto* part : parts) {
        for (const auto& s : part->sections) {
            sections.push_back(&s);
        }
        co_await coroutine::maybe_yield();
    }
    std::ranges::sort(sections, {}, [] (const archive_part::section* s) { return std::pair(s->info.table, s->info.shard); });
    archive_footer footer;
    uint64_t offset = 0;
    for (const auto* s : sections) {
        auto info = s->info;
        info.offset = offset;
        if (s->cipher) {
            info.encryption->tag = s->cipher->sign_description(describe(info, object));
        }
        for (const auto& block : s->blocks) {
            // This copies the block. It may be of another shard.
            co_await out.write(block.get(), block.size());
        }
        offset += info.size;
        footer.sections.push_back(std::move(info));
    }
    for (const auto& position : archived_until | std::views::values) {
        footer.archived_until.push_back(position);
    }

    bytes_ostream serialized;
    ser::serialize(serialized, footer);
    utils::crc32 crc;
    for (bytes_view frag : serialized.fragments()) {
        crc.process(reinterpret_cast<const uint8_t*>(frag.data()), frag.size());
        co_await out.write(reinterpret_cast<const char*>(frag.data()), frag.size());
    }
    archive_trailer trailer{.footer_size = uint32_t(serialized.size()), .version = archive_format_version, .magic = archive_magic};
    trailer.checksum = trailer_checksum(crc, trailer);
    auto buf = ser::serialize_to_buffer<bytes>(trailer);
    co_await out.write(reinterpret_cast<const char*>(buf.data()), buf.size());
    co_return footer;
}

// Any error means that the object was written to confuse us. Its checksums don't
// protect from this.
template <typename Input, typename T>
static T deserialize_untrusted(Input& in, std::type_identity<T> type) {
    try {
        return ser::deserialize(in, type);
    } catch (const std::bad_alloc&) {
        throw;
    } catch (const std::exception& e) {
        throw malformed_archive_error(fmt::format("wrong serialization in an archive object: {}", e.what()));
    }
}

// Throws if these can't be the columns of a table.
static column_mapping make_mapping(archived_columns columns, uint64_t max_type_depth) {
    if (columns.n_static > columns.columns.size()) {
        throw std::runtime_error("too many static columns");
    }
    utils::chunked_vector<column_mapping_entry> entries;
    for (auto& c : columns.columns) {
        uint64_t depth = 0;
        for (char ch : c.type) {
            if (ch == ')' && depth) {
                --depth;
            } else if (ch == '(' && ++depth > max_type_depth) {
                throw std::runtime_error("a type is nested too deeply; if the table really had such a type,"
                        " raise the cluster config option max_type_nesting and restore the table again");
            }
        }
        entries.emplace_back(std::move(c.name), std::move(c.type));
    }
    return column_mapping(std::move(entries), columns.n_static);
}

static size_t encryption_info_size(const section_encryption& e) {
    size_t ret = e.key_id ? e.key_id->size() : 0;
    for (const auto& [name, value] : e.options) {
        ret += name.size() + value.size();
    }
    return ret;
}

future<archive_footer> read_archive_footer(uint64_t object_size, archive_read_function read) {
    if (object_size < trailer_size) {
        throw malformed_archive_error(fmt::format("archive object is too small: {} bytes", object_size));
    }

    const size_t end_size = std::min<uint64_t>(object_size, footer_read_size);
    auto end = co_await read(object_size - end_size, end_size);
    auto trailer = ser::deserialize_from_buffer(end.share(end_size - trailer_size, trailer_size), std::type_identity<archive_trailer>());
    end.trim(end_size - trailer_size);
    if (trailer.magic != archive_magic) {
        throw malformed_archive_error("not an archive object, or a truncated one: wrong magic number");
    }
    if (trailer.version != archive_format_version) {
        throw unknown_archive_version_error(fmt::format("unknown version {} of the archive format; the last known version is {}",
                trailer.version, archive_format_version));
    }
    const uint64_t footer_size = trailer.footer_size;
    if (footer_size > object_size - trailer_size || footer_size > max_footer_size) {
        throw malformed_archive_error(fmt::format("wrong size of the archive object's footer: {} bytes", footer_size));
    }

    // The footer of an object with many tables can be large, and if the object
    // is damaged, footer_size can be anything. So read it in small pieces.
    const uint64_t footer_offset = object_size - trailer_size - footer_size;
    std::vector<temporary_buffer<char>> fragments;
    if (footer_size > end.size()) {
        const auto missing = footer_size - end.size();
        for (uint64_t pos = 0; pos < missing; pos += footer_rest_read_size) {
            fragments.push_back(co_await read(footer_offset + pos, std::min<uint64_t>(missing - pos, footer_rest_read_size)));
        }
    } else {
        end.trim_front(end.size() - footer_size);
    }
    fragments.push_back(std::move(end));

    utils::crc32 crc;
    for (const auto& fragment : fragments) {
        crc.process(reinterpret_cast<const uint8_t*>(fragment.get()), fragment.size());
    }
    if (trailer_checksum(crc, trailer) != trailer.checksum) {
        throw malformed_archive_error("wrong checksum of the archive object's footer");
    }

    fragmented_temporary_buffer serialized(std::move(fragments), footer_size);
    auto in = fragmented_memory_input_stream(fragmented_temporary_buffer::view(serialized).begin(), footer_size);
    auto footer = deserialize_untrusted(in, std::type_identity<archive_footer>());
    // archive_footer::find() needs the order.
    const auto& sections = footer.sections;
    if (std::ranges::adjacent_find(sections, std::ranges::greater_equal(), [] (const table_section& s) { return std::pair(s.table, s.shard); }) != sections.end()) {
        throw malformed_archive_error("the sections of the archive object are not sorted by table and shard");
    }
    for (const auto& section : sections) {
        if (section.offset > footer_offset || section.size > footer_offset - section.offset) {
            throw malformed_archive_error(fmt::format("the section of table {} is outside the archive object", section.table));
        }
        if (section.encryption && encryption_info_size(*section.encryption) > max_encryption_info_size) {
            throw malformed_archive_error(fmt::format("the encryption options of the section of table {} in an archive object are too large", section.table));
        }
    }
    co_return footer;
}

section_reader::section_reader(input_stream<char> in, table_section section, std::optional<section_cipher> cipher, uint64_t max_type_depth)
    : _in(std::move(in))
    , _section(std::move(section))
    , _cipher(std::move(cipher))
    , _max_type_depth(max_type_depth)
{
    if (_section.encryption.has_value() != _cipher.has_value()) {
        utils::on_internal_error("section_reader: an encrypted section needs a cipher, and another section can't have one");
    }
}

future<> section_reader::close() noexcept {
    return _in.close();
}

future<> section_reader::read_block() {
    auto fail = [this] (std::string_view what) {
        throw malformed_archive_error(fmt::format("{} in the section of table {} in an archive object, {} bytes after its start",
                what, _section.table, _read));
    };
    if (_section.size - _read < block_header_size) {
        fail("incomplete block");
    }
    auto header_buf = co_await _in.read_exactly(block_header_size);
    if (header_buf.size() < block_header_size) {
        fail("premature end of data");
    }
    const auto header = ser::deserialize_from_buffer(header_buf, std::type_identity<archive_block_header>());
    // Without the tag of the encryption.
    const auto size = header.size - (_cipher ? section_cipher::tag_size : 0);
    const auto stored_size = header.size;
    const auto uncompressed_size = header.uncompressed_size;
    if (stored_size < (_cipher ? section_cipher::tag_size : 0) || size > ZSTD_COMPRESSBOUND(block_size)
            || stored_size > _section.size - _read - block_header_size
            || !uncompressed_size || uncompressed_size > block_size) {
        fail("wrong block size");
    }
    auto data = co_await _in.read_exactly(stored_size);
    if (data.size() < stored_size) {
        fail("premature end of data");
    }
    if (block_checksum(header, {data.get(), stored_size}) != header.checksum) {
        fail("wrong checksum of a block");
    }
    if (_cipher) {
        // The buffer may be a part of an object that is kept whole in memory,
        // and then it must not change.
        auto decrypted = temporary_buffer<char>::copy_of({data.get(), stored_size});
        if (!_cipher->decrypt_block(_blocks_read, as_string_view(authenticated_header(header)), decrypted.get_write(), size)) {
            fail("a block that was changed after it was encrypted");
        }
        data = std::move(decrypted);
    }
    ++_blocks_read;
    temporary_buffer<char> block(uncompressed_size);
    auto ret = ZSTD_decompressDCtx(decompression_context(), block.get_write(), block.size(), data.get(), size);
    if (ZSTD_isError(ret) || ret != uncompressed_size) {
        fail("a block that can't be decompressed");
    }
    _read += block_header_size + stored_size;
    _uncompressed += uncompressed_size;
    _available += uncompressed_size;
    _blocks.push_back(std::move(block));
}

future<> section_reader::ensure_available(size_t n) {
    while (_available < n) {
        co_await read_block();
        co_await coroutine::maybe_yield();
    }
}

std::vector<temporary_buffer<char>> section_reader::consume(size_t n) {
    _available -= n;
    std::vector<temporary_buffer<char>> ret;
    auto it = _blocks.begin();
    while (n) {
        auto now = std::min(n, it->size());
        ret.push_back(it->share(0, now));
        it->trim_front(now);
        n -= now;
        if (it->empty()) {
            ++it;
        }
    }
    _blocks.erase(_blocks.begin(), it);
    return ret;
}

future<std::optional<section_reader::write>> section_reader::next() {
    if (_read == _section.size && !_available) {
        if (_writes != _section.writes || _uncompressed != _section.uncompressed_size) {
            throw malformed_archive_error(fmt::format("the section of table {} in an archive object has {} writes in {} bytes, instead of {} writes in {} bytes",
                    _section.table, _writes, _uncompressed, _section.writes, _section.uncompressed_size));
        }
        co_return std::nullopt;
    }

    auto deserialize = [this]<typename T> (size_t size, std::type_identity<T> type) {
        fragmented_temporary_buffer buf(consume(size), size);
        auto in = fragmented_memory_input_stream(fragmented_temporary_buffer::view(buf).begin(), size);
        return deserialize_untrusted(in, type);
    };
    co_await ensure_available(sizeof(uint32_t));
    const auto size = deserialize(sizeof(uint32_t), std::type_identity<uint32_t>());
    if (_uncompressed > _section.uncompressed_size || size > _section.uncompressed_size - _uncompressed + _available) {
        throw malformed_archive_error(fmt::format("the section of table {} in an archive object has a write of {} bytes, which is too large", _section.table, size));
    }
    co_await ensure_available(size);
    auto w = deserialize(size, std::type_identity<archived_write>());
    ++_writes;
    if (w.mutation.column_family_id() != _section.table) {
        throw malformed_archive_error(fmt::format("the section of table {} in an archive object has a write of table {}",
                _section.table, w.mutation.column_family_id()));
    }

    const auto version = w.mutation.schema_version();
    if (w.columns) {
        try {
            _mappings.insert_or_assign(version, make_lw_shared<const column_mapping>(make_mapping(std::move(*w.columns), _max_type_depth)));
        } catch (const std::bad_alloc&) {
            throw;
        } catch (const std::exception& e) {
            throw malformed_archive_error(fmt::format("the section of table {} in an archive object has wrong columns for schema version {}: {}",
                    _section.table, version, e.what()));
        }
    }
    auto it = _mappings.find(version);
    if (it == _mappings.end()) {
        throw malformed_archive_error(fmt::format("the section of table {} in an archive object doesn't have the columns of schema version {}",
                _section.table, version));
    }
    co_return write{w.position, it->second, std::move(w.mutation)};
}

}
