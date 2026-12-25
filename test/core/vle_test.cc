/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#define BOOST_TEST_MODULE core

#include "utils/vle.hh"

#include <boost/test/unit_test.hpp>

#include <cstdint>
#include <cstring>
#include <random>
#include <vector>

#include <sys/mman.h>
#include <unistd.h>

namespace {

auto no_poison = [] (const char*, size_t) {};

// A readable region surrounded by inaccessible pages, so that decoding
// faults if it reads outside its bounds.
class guarded_region {
    size_t _page_size = ::sysconf(_SC_PAGESIZE);
    char* _mapping;
public:
    guarded_region() {
        auto mapping = ::mmap(nullptr, 3 * _page_size, PROT_NONE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        BOOST_REQUIRE(mapping != MAP_FAILED);
        _mapping = static_cast<char*>(mapping);
        BOOST_REQUIRE(::mprotect(_mapping + _page_size, _page_size, PROT_READ | PROT_WRITE) == 0);
    }
    ~guarded_region() {
        ::munmap(_mapping, 3 * _page_size);
    }
    char* begin() const { return _mapping + _page_size; }
    char* end() const { return _mapping + 2 * _page_size; }
};

uint32_t random_value(std::mt19937_64& rng) {
    uint32_t value;
    switch (rng() % 4) {
    case 0: value = rng() % utils::uleb64_express_supreme; break;
    case 1: value = uint32_t(rng()) >> (rng() % 32); break;
    case 2: value = uint32_t(1) << (rng() % 32); break;
    default: value = uint32_t(rng()); break;
    }
    return value ? value : 1;
}

// Encodes value at pos with the given length, using the canonical,
// padded, or express encoder as applicable. The express encoder may
// write up to `available` bytes past pos (with zeroes after the encoding).
void encode(std::mt19937_64& rng, char* pos, uint32_t value, size_t encoded_size, size_t available) {
    if (encoded_size == utils::uleb64_encoded_size(value) && rng() % 2) {
        utils::uleb64_encode(pos, value, no_poison, no_poison);
    } else if (value < utils::uleb64_express_supreme && encoded_size >= 2 && rng() % 2) {
        utils::uleb64_express_encode(pos, value, encoded_size, available - encoded_size, no_poison, no_poison);
    } else {
        utils::uleb64_encode(pos, value, encoded_size, no_poison, no_poison);
    }
}

void check_decode(const char* encoding, size_t encoded_size, uint32_t value, const char* readable_start, const char* readable_end) {
    auto forward_pos = encoding;
    BOOST_REQUIRE_EQUAL(utils::uleb64_decode_forwards(forward_pos, readable_end, no_poison, no_poison), value);
    BOOST_REQUIRE(forward_pos == encoding + encoded_size);

    auto backward_pos = encoding + encoded_size;
    BOOST_REQUIRE_EQUAL(utils::uleb64_decode_bacwards(backward_pos, readable_start, no_poison, no_poison), value);
    BOOST_REQUIRE(backward_pos == encoding);
}

}

BOOST_AUTO_TEST_CASE(test_uleb64_round_trip) {
    std::mt19937_64 rng(std::random_device{}());
    guarded_region region;
    constexpr size_t max_padding = 12;

    for (int i = 0; i < 100000; ++i) {
        auto value = random_value(rng);
        auto encoded_size = utils::uleb64_encoded_size(value) + (rng() % 2 ? 0 : rng() % max_padding);
        // Surround the encoding with random bytes, which must not affect
        // decoding, and place it at a random offset from either edge of the
        // readable region, to check that decoding stays within it.
        size_t neighborhood = encoded_size + rng() % (2 * sizeof(uint64_t));
        char* neighborhood_start = rng() % 2 ? region.begin() : region.end() - neighborhood;
        for (size_t j = 0; j < neighborhood; ++j) {
            neighborhood_start[j] = char(rng());
        }
        char* encoding = neighborhood_start + rng() % (neighborhood - encoded_size + 1);
        encode(rng, encoding, value, encoded_size, region.end() - encoding);

        // Tight bounds: the readable region is just the neighborhood
        // (if large enough for a full window), or the whole page
        const char* readable_start = neighborhood_start == region.begin() || neighborhood < sizeof(uint64_t) ? region.begin() : neighborhood_start;
        const char* readable_end = neighborhood_start != region.begin() || neighborhood < sizeof(uint64_t) ? region.end() : neighborhood_start + neighborhood;
        check_decode(encoding, encoded_size, value, readable_start, readable_end);
    }
}

BOOST_AUTO_TEST_CASE(test_uleb64_decode_matches_bytewise) {
    // Every 1- and 2-byte sequence that parses as an encoding, preceded and
    // followed by bytes that look like encoding boundaries
    std::vector<char> buf(32);
    for (unsigned len = 1; len <= 2; ++len) {
        for (unsigned bits = 0; bits < (1u << (8 * len)); ++bits) {
            uint8_t bytes[2] = { uint8_t(bits), uint8_t(bits >> 8) };
            if (!(bytes[0] & 64) || !(bytes[len - 1] & 128) || (len == 2 && ((bytes[0] & 128) || (bytes[1] & 64)))) {
                continue;
            }
            std::fill(buf.begin(), buf.end(), char(0xc0));
            char* encoding = buf.data() + 8;
            std::memcpy(encoding, bytes, len);

            const char* expected_pos = encoding;
            auto expected = utils::uleb64_decode_forwards_bytewise(expected_pos, no_poison, no_poison);
            BOOST_REQUIRE(expected_pos == encoding + len);
            check_decode(encoding, len, expected, buf.data(), buf.data() + buf.size());
        }
    }
}
