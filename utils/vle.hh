/*
 * Copyright (C) 2021-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <seastar/core/bitops.hh>
#include <seastar/core/byteorder.hh>

#include <algorithm>
#include <bit>
#include <cstdint>

namespace utils {

/*
 * The express encoder below is optimized to encode a value
 * that may only have non-zeroes in its first 12 bits
 */
static constexpr size_t uleb64_express_bits = 12;
static constexpr uint32_t uleb64_express_supreme = 1 << uleb64_express_bits;

// Returns the number of bytes needed to encode the value
// The value cannot be 0 (not checked)
inline size_t uleb64_encoded_size(uint32_t val) noexcept {
    return seastar::log2floor(val) / 6 + 1;
}

template <typename Poison, typename Unpoison>
requires std::is_invocable<Poison, const char*, size_t>::value && std::is_invocable<Unpoison, const char*, size_t>::value
inline void uleb64_encode(char*& pos, uint32_t val, Poison&& poison, Unpoison&& unpoison) noexcept {
    uint64_t b = 64;
    auto start = pos;
    do {
        b |= val & 63;
        val >>= 6;
        if (!val) {
            b |= 128;
        }
        unpoison(pos, 1);
        *pos++ = b;
        b = 0;
    } while (val);
    poison(start, pos - start);
}

template <typename Poison, typename Unpoison>
requires std::is_invocable<Poison, const char*, size_t>::value && std::is_invocable<Unpoison, const char*, size_t>::value
inline void uleb64_encode(char*& pos, uint32_t val, size_t encoded_size, Poison&& poison, Unpoison&& unpoison) noexcept {
    uint64_t b = 64;
    auto start = pos;
    unpoison(start, encoded_size);
    do {
        b |= val & 63;
        val >>= 6;
        if (!--encoded_size) {
            b |= 128;
        }
        *pos++ = b;
        b = 0;
    } while (encoded_size);
    poison(start, pos - start);
}

#if !__has_feature(address_sanitizer)
inline void uleb64_express_encode_impl(char*& pos, uint64_t val, size_t size) noexcept {
    static_assert(uleb64_express_bits == 12);

    if (size > sizeof(uint64_t)) {
        static uint64_t zero = 0;
        std::copy_n(reinterpret_cast<char*>(&zero), sizeof(zero), pos + size - sizeof(uint64_t));
    }
    seastar::write_le(pos, uint64_t(((val & 0xfc0) << 2) | ((val & 0x3f) | 64)));
    pos += size;
    pos[-1] |= 0x80;
}

template <typename Poison, typename Unpoison>
requires std::is_invocable<Poison, const char*, size_t>::value && std::is_invocable<Unpoison, const char*, size_t>::value
inline void uleb64_express_encode(char*& pos, uint32_t val, size_t encoded_size, size_t gap, Poison&& poison, Unpoison&& unpoison) noexcept {
    if (encoded_size + gap > sizeof(uint64_t)) {
        uleb64_express_encode_impl(pos, val, encoded_size);
    } else {
        uleb64_encode(pos, val, encoded_size, poison, unpoison);
    }
}
#else
template <typename Poison, typename Unpoison>
requires std::is_invocable<Poison, const char*, size_t>::value && std::is_invocable<Unpoison, const char*, size_t>::value
inline void uleb64_express_encode(char*& pos, uint32_t val, size_t encoded_size, size_t gap, Poison&& poison, Unpoison&& unpoison) noexcept {
    uleb64_encode(pos, val, encoded_size, poison, unpoison);
}
#endif

template <typename Poison, typename Unpoison>
requires std::is_invocable<Poison, const char*, size_t>::value && std::is_invocable<Unpoison, const char*, size_t>::value
inline uint32_t uleb64_decode_forwards_bytewise(const char*& pos, Poison&& poison, Unpoison&& unpoison) noexcept {
    uint32_t n = 0;
    unsigned shift = 0;
    auto p = pos; // avoid aliasing; p++ doesn't touch memory
    uint8_t b;
    do {
        unpoison(p, 1);
        b = *p++;
        if (shift < 32) {
            // non-canonical encoding can cause large shift; undefined in C++
            n |= uint32_t(b & 63) << shift;
        }
        shift += 6;
    } while ((b & 128) == 0);
    poison(pos, p - pos);
    pos = p;
    return n;
}

template <typename Poison, typename Unpoison>
requires std::is_invocable<Poison, const char*, size_t>::value && std::is_invocable<Unpoison, const char*, size_t>::value
inline uint32_t uleb64_decode_backwards_bytewise(const char*& pos, Poison&& poison, Unpoison&& unpoison) noexcept {
    uint32_t n = 0;
    uint8_t b;
    auto p = pos; // avoid aliasing; --p doesn't touch memory
    do {
        --p;
        unpoison(p, 1);
        b = *p;
        n = (n << 6) | (b & 63);
    } while ((b & 64) == 0);
    poison(p, pos - p);
    pos = p;
    return n;
}

// Collects the 6-bit payload groups of up to 8 encoded bytes, held
// little-endian in `w` with the first byte of the encoding in the least
// significant byte, into the decoded value. Payload bits beyond the
// 32nd are discarded, matching the bytewise decoders.
inline uint32_t uleb64_gather_payload(uint64_t w) noexcept {
    w &= 0x3f3f3f3f3f3f3f3f;
    // pairs of 6-bit groups -> 12-bit groups in 16-bit lanes
    w = (w & 0x003f003f003f003f) | ((w & 0x3f003f003f003f00) >> 2);
    // pairs of 12-bit groups -> 24-bit groups in 32-bit lanes
    w = (w & 0x00000fff00000fff) | ((w & 0x0fff00000fff0000) >> 4);
    // pair of 24-bit groups -> 48 bits
    w = (w & 0x0000000000ffffff) | ((w & 0x00ffffff00000000) >> 8);
    return uint32_t(w);
}

// Decodes the value starting at `pos` and advances `pos` past it.
//
// The encoding must lie within [pos, readable_end), and memory in
// [min(pos, readable_end - 8), readable_end) must be readable.
//
// Outside ASAN builds, encodings of up to 8 bytes are decoded without
// data-dependent branches, by reading the 8-byte window that starts at
// `pos` (or that ends at `readable_end`, if it is closer). Longer
// (padded) encodings fall back to a bytewise loop. ASAN builds always
// use the bytewise loop, since the window may cover poisoned memory.
template <typename Poison, typename Unpoison>
requires std::is_invocable<Poison, const char*, size_t>::value && std::is_invocable<Unpoison, const char*, size_t>::value
inline uint32_t uleb64_decode_forwards(const char*& pos, const char* readable_end, Poison&& poison, Unpoison&& unpoison) noexcept {
#if !__has_feature(address_sanitizer)
    auto window_start = std::min(reinterpret_cast<uintptr_t>(pos), reinterpret_cast<uintptr_t>(readable_end) - sizeof(uint64_t));
    auto skipped_bytes = reinterpret_cast<uintptr_t>(pos) - window_start;
    // Bytes past readable_end are shifted in as zeros, so they contain no terminator.
    uint64_t w = seastar::read_le<uint64_t>(reinterpret_cast<const char*>(window_start)) >> (skipped_bytes * 8);
    uint64_t terminators = w & 0x8080808080808080;
    if (!terminators) [[unlikely]] {
        return uleb64_decode_forwards_bytewise(pos, poison, unpoison);
    }
    auto terminator_bit = std::countr_zero(terminators);
    // All bits up to and including the first terminator, i.e. the encoding's bytes
    uint64_t encoding_mask = terminators ^ (terminators - 1);
    pos += terminator_bit / 8 + 1;
    return uleb64_gather_payload(w & encoding_mask);
#else
    return uleb64_decode_forwards_bytewise(pos, poison, unpoison);
#endif
}

// Decodes the value ending just before `pos` and moves `pos` back to its
// start.
//
// The encoding must lie within [readable_start, pos), and memory in
// [readable_start, max(pos, readable_start + 8)) must be readable.
//
// Outside ASAN builds, encodings of up to 8 bytes are decoded without
// data-dependent branches, by reading the 8-byte window that ends at
// `pos` (or that starts at `readable_start`, if it is closer). Longer
// (padded) encodings fall back to a bytewise loop. ASAN builds always
// use the bytewise loop, since the window may cover poisoned memory.
template <typename Poison, typename Unpoison>
requires std::is_invocable<Poison, const char*, size_t>::value && std::is_invocable<Unpoison, const char*, size_t>::value
inline uint32_t uleb64_decode_bacwards(const char*& pos, const char* readable_start, Poison&& poison, Unpoison&& unpoison) noexcept {
#if !__has_feature(address_sanitizer)
    auto window_start = std::max(reinterpret_cast<uintptr_t>(pos) - sizeof(uint64_t), reinterpret_cast<uintptr_t>(readable_start));
    auto window_bytes = reinterpret_cast<uintptr_t>(pos) - window_start;
    // Align the byte before pos with the most significant byte; bytes from
    // pos onwards fall off, and zeros (with no start marker) are shifted in.
    uint64_t w = seastar::read_le<uint64_t>(reinterpret_cast<const char*>(window_start)) << ((sizeof(uint64_t) - window_bytes) * 8);
    uint64_t start_markers = w & 0x4040404040404040;
    if (!start_markers) [[unlikely]] {
        return uleb64_decode_backwards_bytewise(pos, poison, unpoison);
    }
    // The last start marker before pos begins the encoding; earlier
    // markers belong to whatever precedes it.
    auto start_byte = (63 - std::countl_zero(start_markers)) / 8;
    pos -= sizeof(uint64_t) - start_byte;
    return uleb64_gather_payload(w >> (start_byte * 8));
#else
    return uleb64_decode_backwards_bytewise(pos, poison, unpoison);
#endif
}

} // namespace utils
