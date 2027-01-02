/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <limits>

#include <boost/lexical_cast.hpp>
#include <boost/range/combine.hpp>
#include <boost/test/tools/old/interface.hpp>
#include <fmt/ranges.h>
#include <fmt/std.h>
#include "test/lib/scylla_test_case.hh"

#include "dht/token.hh"
#include "dht/i_partitioner.hh"
#include "dht/sharder.hh"
#include "dht/murmur3_partitioner.hh"
#include "schema/schema.hh"
#include "types/types.hh"
#include "schema/schema_builder.hh"
#include "utils/assert.hh"
#include "utils/to_string.hh"
#include "utils/murmur_hash.hh"

#include "test/lib/simple_schema.hh"
#include "test/lib/log.hh"
#include "test/lib/random_utils.hh"
#include "test/lib/test_utils.hh"
#include "test/boost/total_order_check.hh"

static dht::token token_from_long(uint64_t value) {
    return dht::token(value);
}

static int64_t long_from_token(dht::token token) {
    return token._data;
}

void print_token(sstring desc, dht::token t) {
    testlog.debug("{}={}", desc, t);
}

SEASTAR_THREAD_TEST_CASE(test_minimum_token) {
    auto t = dht::token::minimum();
    BOOST_REQUIRE_EQUAL(t, dht::minimum_token());
    BOOST_REQUIRE(t.is_minimum());
    BOOST_REQUIRE_EQUAL(dht::token::to_int64(t), std::numeric_limits<int64_t>::min());
    BOOST_REQUIRE_EQUAL(t.raw(), std::numeric_limits<int64_t>::min());
}

SEASTAR_THREAD_TEST_CASE(test_maximum_token) {
    auto t = dht::token::maximum();
    BOOST_REQUIRE_EQUAL(t, dht::maximum_token());
    BOOST_REQUIRE(t.is_maximum());
    BOOST_REQUIRE_EQUAL(dht::token::to_int64(t), std::numeric_limits<int64_t>::min());
    BOOST_REQUIRE_EQUAL(t.raw(), std::numeric_limits<int64_t>::max());
}

SEASTAR_THREAD_TEST_CASE(test_token_from_sstring) {
    BOOST_REQUIRE_EQUAL(dht::token::from_sstring("0"), dht::token(int64_t(0)));
    BOOST_REQUIRE_EQUAL(dht::token::from_sstring("123456789"), dht::token(int64_t(123456789)));
    BOOST_REQUIRE_EQUAL(dht::token::from_sstring("-123456789"), dht::token(int64_t(-123456789)));
    BOOST_REQUIRE_EQUAL(dht::token::from_sstring("9223372036854775807"), dht::token::last());

    // LONG_MIN is reserved and maps to the minimum token, not to a key token.
    auto min = dht::token::from_sstring("-9223372036854775808");
    BOOST_REQUIRE_EQUAL(min, dht::minimum_token());
    BOOST_REQUIRE(min.is_minimum());

    // Every token produced by to_sstring() must parse back to itself; this is
    // the round trip system_keyspace::decode_tokens() relies on.
    for (auto v : {int64_t(0), int64_t(1), int64_t(-1), int64_t(42),
                   std::numeric_limits<int64_t>::max(), std::numeric_limits<int64_t>::min() + 1}) {
        auto t = dht::token(v);
        BOOST_REQUIRE_EQUAL(dht::token::from_sstring(t.to_sstring()), t);
    }

    // from_sstring() accepts a leading '+'.
    BOOST_REQUIRE_EQUAL(dht::token::from_sstring("+123"), dht::token(int64_t(123)));

    for (auto bad : {"", "abc", "12abc", " 12", "12 ", "99999999999999999999", "+", "++1", "+-123", "-+123"}) {
        BOOST_REQUIRE_THROW(dht::token::from_sstring(bad), boost::bad_lexical_cast);
    }
}

SEASTAR_THREAD_TEST_CASE(test_first_token) {
    auto t = dht::first_token();
    BOOST_REQUIRE_EQUAL(t, dht::first_token());
    BOOST_REQUIRE(t.is_first());
    BOOST_REQUIRE_EQUAL(dht::token::to_int64(t), std::numeric_limits<int64_t>::min() + 1);
    BOOST_REQUIRE_EQUAL(t.raw(), std::numeric_limits<int64_t>::min() + 1);
}

SEASTAR_THREAD_TEST_CASE(test_last_token) {
    auto t = dht::token::last();
    BOOST_REQUIRE_EQUAL(t, dht::last_token());
    BOOST_REQUIRE(t.is_last());
    BOOST_REQUIRE_EQUAL(dht::token::to_int64(t), std::numeric_limits<int64_t>::max());
    BOOST_REQUIRE_EQUAL(t.raw(), std::numeric_limits<int64_t>::max());
}

SEASTAR_THREAD_TEST_CASE(test_token_ordering) {
    auto minimum = dht::minimum_token();
    print_token("minimum", minimum);
    auto first = dht::first_token();
    print_token("first", first);
    BOOST_REQUIRE(minimum <=> first < 0);
    auto next = next_token(first);
    print_token("next", next);
    BOOST_REQUIRE(first <=> next < 0);
    auto last = dht::last_token();
    print_token("last", last);
    BOOST_REQUIRE(next <=> last < 0);
    auto maximum = dht::maximum_token();
    print_token("maximum", maximum);
    BOOST_REQUIRE(last <=> maximum < 0);

    auto midpoint = dht::token::midpoint(first, last);
    print_token("midpoint", midpoint);
    BOOST_REQUIRE(first <=> midpoint < 0);
    next = dht::next_token(midpoint);
    print_token("next", next);
    BOOST_REQUIRE(midpoint <=> next < 0);
    BOOST_REQUIRE(next <=> last < 0);
}

SEASTAR_THREAD_TEST_CASE(test_decorated_key_is_compatible_with_origin) {
    auto s = schema_builder(this_smp_shard_count(), "ks", "cf")
        .with_column("c1", int32_type, column_kind::partition_key)
        .with_column("c2", int32_type, column_kind::partition_key)
        .with_column("v", int32_type)
        .build();

    dht::murmur3_partitioner partitioner;
    auto key = partition_key::from_deeply_exploded(*s, {143, 234});
    auto dk = partitioner.decorate_key(*s, key);

    // Expected value was taken from Origin
    BOOST_REQUIRE_EQUAL(dk.token(), token_from_long(4958784316840156970));
    BOOST_REQUIRE(dk._key.equal(*s, key));
}

SEASTAR_THREAD_TEST_CASE(test_key_token_matches_legacy_form) {
    auto s = schema_builder(this_smp_shard_count(), "ks", "cf")
        .with_column("pk", bytes_type, column_kind::partition_key)
        .with_column("v", int32_type)
        .build();

    dht::murmur3_partitioner partitioner;
    for (size_t size : {0, 1, 4, 7, 8, 15, 16, 17, 31, 32, 33, 1000}) {
        auto key = partition_key::from_single_value(*s, tests::random::get_bytes(size));
        auto legacy = key.legacy_form(*s);
        std::array<uint64_t, 2> hash;
        utils::murmur_hash::hash3_x64_128(legacy.begin(), legacy.size(), 0, hash);
        BOOST_REQUIRE_EQUAL(partitioner.get_token(*s, key), token_from_long(hash[0]));
    }

    auto s2 = schema_builder(this_smp_shard_count(), "ks", "cf2")
        .with_column("pk1", bytes_type, column_kind::partition_key)
        .with_column("pk2", bytes_type, column_kind::partition_key)
        .with_column("v", int32_type)
        .build();
    for (size_t size1 : {0, 1, 2, 8}) {
        for (size_t size2 : {0, 1, 2, 8}) {
            auto key = partition_key::from_exploded(*s2, {tests::random::get_bytes(size1), tests::random::get_bytes(size2)});
            auto legacy = key.legacy_form(*s2);
            std::array<uint64_t, 2> hash;
            utils::murmur_hash::hash3_x64_128(legacy.begin(), legacy.size(), 0, hash);
            BOOST_REQUIRE_EQUAL(partitioner.get_token(*s2, key), token_from_long(hash[0]));
        }
    }
}

SEASTAR_THREAD_TEST_CASE(test_token_wraparound_1) {
    auto t1 = token_from_long(0x7000'0000'0000'0000);
    auto t2 = token_from_long(0xa000'0000'0000'0000);
    dht::murmur3_partitioner partitioner;
    BOOST_REQUIRE(t1 > t2);
    // Even without knowing what the midpoint is, it needs to be inside the
    // wrapped range, i.e., between t1 and inf, OR between -inf and t2
    auto midpoint = dht::token::midpoint(t1, t2);
    BOOST_REQUIRE(midpoint > t1 || midpoint < t2);
    // We can also calculate the actual value the midpoint should have:
    BOOST_REQUIRE_EQUAL(midpoint, token_from_long(0x8800'0000'0000'0000));
}

SEASTAR_THREAD_TEST_CASE(test_token_wraparound_2) {
    auto t1 = token_from_long(0x6000'0000'0000'0000);
    auto t2 = token_from_long(0x9000'0000'0000'0000);
    dht::murmur3_partitioner partitioner;
    BOOST_REQUIRE(t1 > t2);
    auto midpoint = dht::token::midpoint(t1, t2);
    BOOST_REQUIRE(midpoint > t1 || midpoint < t2);
    BOOST_REQUIRE_EQUAL(midpoint, token_from_long(0x7800'0000'0000'0000));
}

SEASTAR_THREAD_TEST_CASE(test_ring_position_is_comparable_with_decorated_key) {
    auto s = schema_builder(this_smp_shard_count(), "ks", "cf")
        .with_column("pk", bytes_type, column_kind::partition_key)
        .with_column("v", int32_type)
        .build();

    std::vector<dht::decorated_key> keys = {
        dht::decorate_key(*s,
            partition_key::from_single_value(*s, "key1")),
        dht::decorate_key(*s,
            partition_key::from_single_value(*s, "key2")),
    };

    std::sort(keys.begin(), keys.end(), dht::decorated_key::less_comparator(s));

    auto& k1 = keys[0];
    auto& k2 = keys[1];

    BOOST_REQUIRE(k1._token != k2._token); // The rest of the test assumes that.

    BOOST_REQUIRE(k1.tri_compare(*s, dht::ring_position::starting_at(k1._token)) > 0);
    BOOST_REQUIRE(k1.tri_compare(*s, dht::ring_position::ending_at(k1._token)) < 0);
    BOOST_REQUIRE(k1.tri_compare(*s, dht::ring_position(k1)) == 0);

    BOOST_REQUIRE(k1.tri_compare(*s, dht::ring_position::starting_at(k2._token)) < 0);
    BOOST_REQUIRE(k1.tri_compare(*s, dht::ring_position::ending_at(k2._token)) < 0);
    BOOST_REQUIRE(k1.tri_compare(*s, dht::ring_position(k2)) < 0);

    BOOST_REQUIRE(k2.tri_compare(*s, dht::ring_position::starting_at(k1._token)) > 0);
    BOOST_REQUIRE(k2.tri_compare(*s, dht::ring_position::ending_at(k1._token)) > 0);
    BOOST_REQUIRE(k2.tri_compare(*s, dht::ring_position(k1)) > 0);
}

SEASTAR_THREAD_TEST_CASE(test_ring_position_ordering) {
    simple_schema table;
    auto cmp = dht::ring_position_comparator(*table.schema());

    std::vector<dht::decorated_key> keys = table.make_pkeys(6);

    // Force keys[2-4] to share the same token
    keys[2]._token = keys[3]._token = keys[4]._token;
    std::sort(keys.begin() + 2, keys.begin() + 5, dht::ring_position_less_comparator(*table.schema()));

    testlog.info("Keys: {}", keys);

    auto positions = keys | std::ranges::to<std::vector<dht::ring_position>>();
    auto ext_positions = keys | std::ranges::to<std::vector<dht::ring_position_ext>>();
    auto views = positions | std::ranges::to<std::vector<dht::ring_position_view>>();

    total_order_check<dht::ring_position_comparator, dht::ring_position, dht::ring_position_view, dht::decorated_key>(cmp)
      .next(dht::ring_position_view::min())
          .equal_to(dht::ring_position_ext::min())

      .next(dht::ring_position(keys[0].token(), dht::ring_position::token_bound::start))
          .equal_to(dht::ring_position_view(keys[0].token(), nullptr, -1))
          .equal_to(dht::ring_position_ext(keys[0].token(), std::nullopt, -1))
      .next(views[0])
        .equal_to(keys[0])
        .equal_to(positions[0])
        .equal_to(ext_positions[0])
      .next(dht::ring_position_view::for_after_key(keys[0]))
        .equal_to(dht::ring_position_ext::for_after_key(keys[0]))
      .next(dht::ring_position(keys[0].token(), dht::ring_position::token_bound::end))
        .equal_to(dht::ring_position_view(keys[0].token(), nullptr, 1))
        .equal_to(dht::ring_position_ext(keys[0].token(), std::nullopt, 1))

      .next(dht::ring_position(keys[1].token(), dht::ring_position::token_bound::start))
          .equal_to(dht::ring_position_view(keys[1].token(), nullptr, -1))
          .equal_to(dht::ring_position_ext(keys[1].token(), std::nullopt, -1))
      .next(views[1])
        .equal_to(keys[1])
        .equal_to(positions[1])
        .equal_to(ext_positions[1])
      .next(dht::ring_position_view::for_after_key(keys[1]))
        .equal_to(dht::ring_position_ext::for_after_key(keys[1]))

      .next(dht::ring_position(keys[1].token(), dht::ring_position::token_bound::end))
        .equal_to(dht::ring_position_view(keys[1].token(), nullptr, 1))
        .equal_to(dht::ring_position_ext(keys[1].token(), std::nullopt, 1))

      .next(dht::ring_position(keys[2].token(), dht::ring_position::token_bound::start))
          .equal_to(dht::ring_position_view(keys[2].token(), nullptr, -1))
          .equal_to(dht::ring_position_ext(keys[2].token(), std::nullopt, -1))

      .next(views[2])
        .equal_to(keys[2])
        .equal_to(positions[2])
        .equal_to(ext_positions[2])
      .next(dht::ring_position_view::for_after_key(keys[2]))
        .equal_to(dht::ring_position_ext::for_after_key(keys[2]))

      .next(views[3])
        .equal_to(keys[3])
        .equal_to(positions[3])
        .equal_to(ext_positions[3])
      .next(dht::ring_position_view::for_after_key(keys[3]))
        .equal_to(dht::ring_position_ext::for_after_key(keys[3]))

      .next(views[4])
        .equal_to(keys[4])
        .equal_to(positions[4])
        .equal_to(ext_positions[4])
      .next(dht::ring_position_view::for_after_key(keys[4]))
        .equal_to(dht::ring_position_ext::for_after_key(keys[4]))

      .next(dht::ring_position(keys[4].token(), dht::ring_position::token_bound::end))
        .equal_to(dht::ring_position_view(keys[4].token(), nullptr, 1))
        .equal_to(dht::ring_position_ext(keys[4].token(), std::nullopt, 1))

      .next(dht::ring_position(keys[5].token(), dht::ring_position::token_bound::start))
        .equal_to(dht::ring_position_view(keys[5].token(), nullptr, -1))
        .equal_to(dht::ring_position_ext(keys[5].token(), std::nullopt, -1))
      .next(views[5])
        .equal_to(keys[5])
        .equal_to(positions[5])
        .equal_to(ext_positions[5])
      .next(dht::ring_position_view::for_after_key(keys[5]))
        .equal_to(dht::ring_position_ext::for_after_key(keys[5]))
      .next(dht::ring_position(keys[5].token(), dht::ring_position::token_bound::end))
        .equal_to(dht::ring_position_view(keys[5].token(), nullptr, 1))
        .equal_to(dht::ring_position_ext(keys[5].token(), std::nullopt, 1))

      .next(dht::ring_position_view::max())
        .equal_to(dht::ring_position_ext::max())
      .check();
}

// Covers the compact raw_token encoding used by decorated_key and
// ring_position_view: the token is stored as a raw 8-byte value (without the
// kind), and the min/max sentinels are reconstructed from that raw value and
// (for ring_position_view) the weight. The interesting case is a real key
// whose token raw value is INT64_MAX (INT64_MIN normalizes to INT64_MAX): it
// must not be mistaken for the minimum/after-all-keys sentinels, which share
// the boundary raw values INT64_MIN/INT64_MAX.
SEASTAR_THREAD_TEST_CASE(test_ring_position_raw_token_encoding) {
    simple_schema table;
    auto s = table.schema();
    auto pk = table.make_pkeys(1)[0].key();

    // A normal key token round-trips through decorated_key and is neither sentinel.
    {
        auto dk = table.make_pkeys(1)[0];
        BOOST_REQUIRE(!dk.token().is_minimum());
        BOOST_REQUIRE(!dk.token().is_maximum());
        BOOST_REQUIRE_EQUAL(dk.token(), dht::token(dk.token().raw()));
        auto v = dht::ring_position_view(dk);
        BOOST_REQUIRE(!v.is_min());
        BOOST_REQUIRE(!v.is_max());
    }

    // minimum_token() (before_all_keys) is stored as a disengaged raw_token and
    // round-trips back to the minimum.
    {
        dht::decorated_key dk(dht::minimum_token(), pk);
        BOOST_REQUIRE(dk.token().is_minimum());
        BOOST_REQUIRE_EQUAL(dk.token(), dht::minimum_token());
    }

    // A real key whose token raw value is INT64_MAX stays a key and is not the
    // after-all-keys sentinel, even though both encode to raw INT64_MAX.
    {
        auto t_max_raw = dht::token(std::numeric_limits<int64_t>::max());
        BOOST_REQUIRE_EQUAL(t_max_raw.raw(), std::numeric_limits<int64_t>::max());
        BOOST_REQUIRE(!t_max_raw.is_maximum());
        dht::decorated_key dk(t_max_raw, pk);
        BOOST_REQUIRE(!dk.token().is_maximum());
        BOOST_REQUIRE_EQUAL(dk.token(), t_max_raw);
        BOOST_REQUIRE(!dht::ring_position_view(dk).is_max());
    }

    // ring_position_view sentinels report the right flags...
    BOOST_REQUIRE(dht::ring_position_view::min().is_min());
    BOOST_REQUIRE(!dht::ring_position_view::min().is_max());
    BOOST_REQUIRE(dht::ring_position_view::max().is_max());
    BOOST_REQUIRE(!dht::ring_position_view::max().is_min());

    // ...and max() sorts strictly after the end bound of a key whose token raw
    // value is INT64_MAX: same raw value, distinguished only by weight.
    {
        auto cmp = dht::ring_position_comparator(*s);
        dht::decorated_key dk(dht::token(std::numeric_limits<int64_t>::max()), pk);
        auto key_end = dht::ring_position(dk.token(), dht::ring_position::token_bound::end);
        BOOST_REQUIRE(cmp(dht::ring_position_view(key_end), dht::ring_position_view::max()) < 0);
        BOOST_REQUIRE(cmp(dht::ring_position_view::max(), dht::ring_position_view(key_end)) > 0);
    }

    // after_all_keys_weight is view-only: the ext form of max() must be a plain end bound.
    {
        auto cmp = dht::ring_position_comparator(*s);
        auto ext_max = dht::ring_position_ext(dht::ring_position_view::max());
        BOOST_REQUIRE(ext_max.get_token_bound() == dht::ring_position::token_bound::end);
        BOOST_REQUIRE_EQUAL(ext_max.token(), dht::maximum_token());
        BOOST_REQUIRE(cmp(ext_max, dht::ring_position_ext::max()) == 0);
        auto after_max = dht::ring_position_ext::for_after_key(dht::ring_position_view::max());
        BOOST_REQUIRE(after_max.get_token_bound() == dht::ring_position::token_bound::end);
        BOOST_REQUIRE(cmp(after_max, dht::ring_position_ext::max()) == 0);
    }
}

SEASTAR_THREAD_TEST_CASE(test_token_no_wraparound_1) {
    auto t1 = token_from_long(0x5000'0000'0000'0000);
    auto t2 = token_from_long(0x7000'0000'0000'0000);
    BOOST_REQUIRE(t1 < t2);
    auto midpoint = dht::token::midpoint(t1, t2);
    BOOST_REQUIRE(midpoint > t1 && midpoint < t2);
    BOOST_REQUIRE_EQUAL(midpoint, token_from_long(0x6000'0000'0000'0000));
}

void test_sharding(const dht::sharder& sharder, unsigned shards, std::vector<dht::token> shard_limits, unsigned ignorebits = 0) {
    auto prev_token = [] (dht::token token) {
        return token_from_long(long_from_token(token) - 1);
    };
    auto s = schema_builder(this_smp_shard_count(), "ks", "cf")
        .with_column("c1", int32_type, column_kind::partition_key)
        .with_column("c2", int32_type, column_kind::partition_key)
        .with_column("v", int32_type)
        .build();
    for (unsigned i = 0; i < (shards << ignorebits); ++i) {
        auto lim = shard_limits[i];
        BOOST_REQUIRE_EQUAL(sharder.shard_for_reads(lim), i % shards);
        if (i != 0) {
            BOOST_REQUIRE_EQUAL(sharder.shard_for_reads(prev_token(lim)), (i - 1) % shards);
            BOOST_REQUIRE_EQUAL(lim, sharder.token_for_next_shard_for_reads(prev_token(lim), i % shards));
        }
        if (i != (shards << ignorebits) - 1) {
            auto next_shard = (i + 1) % shards;
            BOOST_REQUIRE_EQUAL(sharder.shard_for_reads(sharder.token_for_next_shard_for_reads(lim, next_shard)), next_shard);
        }
    }
}

SEASTAR_THREAD_TEST_CASE(test_murmur3_sharding) {
    auto make_token_vector = [] (std::vector<int64_t> v) {
        return v | std::views::transform(token_from_long) | std::ranges::to<std::vector<dht::token>>();
    };
    dht::static_sharder mm3p7s(7);
    auto mm3p7s_shard_limits = make_token_vector({
        -9223372036854775807, -6588122883467697006+1, -3952873730080618204+1,
        -1317624576693539402+1, 1317624576693539401+1, 3952873730080618203+1,
        6588122883467697005+1,
    });
    test_sharding(mm3p7s, 7, mm3p7s_shard_limits);
    dht::static_sharder mm3p2s(2);
    auto mm3p2s_shard_limits = make_token_vector({
        -9223372036854775807, 0,
    });
    test_sharding(mm3p2s, 2, mm3p2s_shard_limits);
    dht::static_sharder mm3p1s(1);
    auto mm3p1s_shard_limits = make_token_vector({
        -9223372036854775807,
    });
    test_sharding(mm3p1s, 1, mm3p1s_shard_limits);
}

SEASTAR_THREAD_TEST_CASE(test_murmur3_sharding_with_ignorebits) {
    auto make_token_vector = [] (std::vector<int64_t> v) {
        return v | std::views::transform(token_from_long) | std::ranges::to<std::vector<dht::token>>();
    };
    dht::static_sharder mm3p7s2i(7, 2);
    auto mm3p7s2i_shard_limits = make_token_vector({
        -9223372036854775807,
        -8564559748508006107, -7905747460161236406, -7246935171814466706, -6588122883467697005,
        -5929310595120927305, -5270498306774157604, -4611686018427387904, -3952873730080618203,
        -3294061441733848502, -2635249153387078802, -1976436865040309101, -1317624576693539401,
        -658812288346769700, 0, 658812288346769701, 1317624576693539402, 1976436865040309102,
        2635249153387078803, 3294061441733848503, 3952873730080618204, 4611686018427387904,
        5270498306774157605, 5929310595120927306, 6588122883467697006, 7246935171814466707,
        7905747460161236407, 8564559748508006108,
    });
    test_sharding(mm3p7s2i, 7, mm3p7s2i_shard_limits, 2);
    dht::static_sharder mm3p2s4i(2, 4);
    auto mm3p2s_shard_limits = make_token_vector({
        -9223372036854775807,
        -8646911284551352320, -8070450532247928832, -7493989779944505344, -6917529027641081856,
        -6341068275337658368, -5764607523034234880, -5188146770730811392, -4611686018427387904,
        -4035225266123964416, -3458764513820540928, -2882303761517117440, -2305843009213693952,
        -1729382256910270464, -1152921504606846976, -576460752303423488, 0, 576460752303423488,
        1152921504606846976, 1729382256910270464, 2305843009213693952, 2882303761517117440,
        3458764513820540928, 4035225266123964416, 4611686018427387904, 5188146770730811392,
        5764607523034234880, 6341068275337658368, 6917529027641081856, 7493989779944505344,
        8070450532247928832, 8646911284551352320,
    });
    test_sharding(mm3p2s4i, 2, mm3p2s_shard_limits, 4);
}

static
dht::partition_range
normalize(dht::partition_range pr) {
    auto start = pr.start_copy();
    if (start && start->value().token() == dht::minimum_token()) {
        start = std::nullopt;
    }
    auto end = pr.end_copy();
    if (end && end->value().token() == dht::maximum_token()) {
        end = std::nullopt;
    }
    return dht::partition_range(start, end);
};

class map_sharder : public dht::static_sharder {
    // Defines mapping of tokens to shards.
    //
    // For example, {t1:s1, t2:s2, t3:s3} defines the following mapping on token ranges:
    //
    //   (-inf, t1) -> s1
    //   [t1, t2) -> s2
    //   [t2, t3) -> s3
    //   [t3, +inf) -> s1
    //
    std::map<dht::token, unsigned> _shards;
public:
    map_sharder(unsigned num_shards) : dht::static_sharder(num_shards) {}

    const std::map<dht::token, unsigned>& get_map() const {
        return _shards;
    }

    void add_token(dht::token t, unsigned shard) {
        _shards[t] = shard;
    }

    size_t token_count() const {
        return _shards.size();
    }

    unsigned shard_of(const dht::token& t) const override {
        auto i = _shards.upper_bound(t);
        if (i == _shards.end()) {
            i = _shards.begin();
        }
        return i->second;
    }

    dht::token token_for_next_shard(const dht::token& t, shard_id shard, unsigned int spans) const override {
        auto i = _shards.upper_bound(t);
        if (i == _shards.end()) {
            return dht::maximum_token();
        }
        while (true) {
            auto prev = i;
            ++i;
            if (i == _shards.end()) {
                i = _shards.begin();
                if (i->second == shard && --spans == 0) {
                    return prev->first;
                }
                return dht::maximum_token();
            }
            if (i->second == shard && --spans == 0) {
                return prev->first;
            }
        }
    }

    std::optional<dht::shard_and_token> next_shard(const dht::token& t) const override {
        auto i = _shards.upper_bound(t);
        if (i == _shards.end()) {
            return std::nullopt;
        }
        auto prev = i;
        ++i;
        if (i == _shards.end()) {
            i = _shards.begin();
        }
        return dht::shard_and_token{i->second, prev->first};
    }
};

class random_sharder : public map_sharder {
public:
    random_sharder(unsigned num_shards, unsigned nr_tokens)
            : map_sharder(num_shards) {
        unsigned i = 0;
        while (token_count() < nr_tokens) {
            add_token(dht::token::get_random_token(), i++ % num_shards);
        }
    }
};

static
void
test_something_with_some_interesting_ranges_and_sharder(std::function<void (const schema&, const dht::static_sharder&, const dht::partition_range&)> func_to_test) {
    auto s = schema_builder(this_smp_shard_count(), "ks", "cf")
        .with_column("c1", int32_type, column_kind::partition_key)
        .with_column("c2", int32_type, column_kind::partition_key)
        .with_column("v", int32_type)
        .build();
    auto some_sharders = {
            dht::static_sharder(1, 0),
            dht::static_sharder(7, 4),
            dht::static_sharder(4, 0),
            dht::static_sharder(32, 8),  // More, and we OOM since memory isn't configured
    };
    auto t1 = token_from_long(int64_t(-0x7fff'ffff'ffff'fffe));
    auto t2 = token_from_long(int64_t(-1));
    auto t3 = token_from_long(int64_t(1));
    auto t4 = token_from_long(int64_t(0x7fff'ffff'ffff'fffe));
    auto make_bound = [] (dht::ring_position rp) {
        return std::make_optional(interval_bound<dht::ring_position>(std::move(rp)));
    };
    auto some_murmur3_ranges = {
            dht::partition_range::make_open_ended_both_sides(),
            dht::partition_range::make_starting_with(dht::ring_position::starting_at(t1)),
            dht::partition_range::make_starting_with(dht::ring_position::starting_at(t2)),
            dht::partition_range::make_starting_with(dht::ring_position::ending_at(t3)),
            dht::partition_range::make_starting_with(dht::ring_position::starting_at(t4)),
            dht::partition_range::make_ending_with(dht::ring_position::starting_at(t1)),
            dht::partition_range::make_ending_with(dht::ring_position::starting_at(t2)),
            dht::partition_range::make_ending_with(dht::ring_position::starting_at(t3)),
            dht::partition_range::make_ending_with(dht::ring_position::starting_at(t4)),
            dht::partition_range(make_bound(dht::ring_position::starting_at(t2)), make_bound(dht::ring_position::ending_at(t3))),
            dht::partition_range(make_bound(dht::ring_position::ending_at(t1)), make_bound(dht::ring_position::starting_at(t4))),
    };
    for (auto&& sharder : some_sharders) {
        auto schema = schema_builder(s)
            .with_sharder(sharder.shard_count(), sharder.sharding_ignore_msb()).build();
        for (auto&& range : some_murmur3_ranges) {
            func_to_test(*schema, sharder, range);
        }
    }

    auto random_sharders = {
        random_sharder(1, 10),
        random_sharder(16, 256),
        random_sharder(4, 32)
    };

    for (auto&& sharder : random_sharders) {
        for (auto&& range : some_murmur3_ranges) {
            func_to_test(*s, sharder, range);
        }
    }
}

static
void
do_test_split_range_to_single_shard(const schema& s, const dht::static_sharder& sharder_, const dht::partition_range& pr) {
    for (auto shard : std::views::iota(0u, sharder_.shard_count())) {
        auto ranges = dht::split_range_to_single_shard(s, sharder_, pr, shard).get();
        auto sharder = dht::ring_position_range_sharder(sharder_, pr);
        auto x = sharder.next(s);
        auto cmp = dht::ring_position_comparator(s);
        auto reference_ranges = std::vector<dht::partition_range>();
        while (x) {
            if (x->shard == shard) {
                reference_ranges.push_back(std::move(x->ring_range));
            }
            x = sharder.next(s);
        }
        BOOST_REQUIRE(ranges.size() == reference_ranges.size());
        for (auto&& rs : boost::combine(ranges, reference_ranges)) {
            auto&& r1 = normalize(boost::get<0>(rs));
            auto&& r2 = normalize(boost::get<1>(rs));
            BOOST_REQUIRE(r1.contains(r2, cmp));
            BOOST_REQUIRE(r2.contains(r1, cmp));
        }
    }
}

SEASTAR_THREAD_TEST_CASE(test_split_range_single_shard) {
    return test_something_with_some_interesting_ranges_and_sharder(do_test_split_range_to_single_shard);
}

static
void
test_something_with_some_interesting_ranges_and_sharder_with_token_range(std::function<void (const dht::sharder&, const schema&, const dht::token_range&)> func_to_test) {
    auto s = schema_builder(this_smp_shard_count(), "ks", "cf")
        .with_column("c1", int32_type, column_kind::partition_key)
        .with_column("c2", int32_type, column_kind::partition_key)
        .with_column("v", int32_type)
        .build();
    auto some_sharder = {
            dht::static_sharder(1, 0),
            dht::static_sharder(7, 4),
            dht::static_sharder(4, 0),
            dht::static_sharder(32, 8),  // More, and we OOM since memory isn't configured
    };
    auto t1 = token_from_long(int64_t(-0x7fff'ffff'ffff'fffe));
    auto t2 = token_from_long(int64_t(-1));
    auto t3 = token_from_long(int64_t(1));
    auto t4 = token_from_long(int64_t(0x7fff'ffff'ffff'fffe));
    auto make_bound = [] (dht::token t) {
        return interval_bound<dht::token>(std::move(t));
    };
    auto some_ranges = {
            dht::token_range::make_open_ended_both_sides(),
            dht::token_range::make_starting_with(make_bound(t1)),
            dht::token_range::make_starting_with(make_bound(t2)),
            dht::token_range::make_starting_with(make_bound(t3)),
            dht::token_range::make_starting_with(make_bound(t4)),
            dht::token_range::make_ending_with(make_bound(t1)),
            dht::token_range::make_ending_with(make_bound(t2)),
            dht::token_range::make_ending_with(make_bound(t3)),
            dht::token_range::make_ending_with(make_bound(t4)),
            dht::token_range(make_bound(t2), make_bound(t3)),
            dht::token_range(make_bound(t1), make_bound(t4)),
    };
    for (auto&& sharder : some_sharder) {
        for (auto&& range : some_ranges) {
            func_to_test(sharder, *s, range);
        }
    }
}

static
void
do_test_selective_token_range_sharder(const dht::sharder& input_sharder, const schema& s, const dht::token_range& range) {
    bool debug = false;
    for (auto shard : std::views::iota(0u, input_sharder.shard_count())) {
        auto sharder = dht::selective_token_range_sharder(input_sharder, range, shard);
        auto range_shard = sharder.next();
        while (range_shard) {
            if (range_shard->start() && range_shard->start()->is_inclusive()) {
                auto start_shard = input_sharder.shard_for_reads(range_shard->start()->value());
                if (debug) {
                    fmt::print(" start_shard {} shard {} range {}\n",
                               start_shard, shard, range_shard);
                }
                BOOST_REQUIRE(start_shard == shard);
            }
            if (range_shard->end() && range_shard->end()->is_inclusive()) {
                auto end_shard = input_sharder.shard_for_reads(range_shard->end()->value());
                if (debug) {
                    fmt::print(" end_shard {} shard range {}\n",
                               end_shard, shard, range_shard);
                }
                BOOST_REQUIRE(end_shard == shard);
            }
            auto midpoint = dht::token::midpoint(
                    range_shard->start() ? range_shard->start()->value() : dht::minimum_token(),
                    range_shard->end() ? range_shard->end()->value() : dht::minimum_token());
            auto mid_shard = input_sharder.shard_for_reads(midpoint);
            if (debug) {
                fmt::print(" mid {} shard {} range {}\n",
                           mid_shard, shard, range_shard);
            }
            BOOST_REQUIRE(mid_shard == shard);

            range_shard = sharder.next();
        }
    }
}

SEASTAR_THREAD_TEST_CASE(test_selective_token_range_sharder) {
    return test_something_with_some_interesting_ranges_and_sharder_with_token_range(do_test_selective_token_range_sharder);
}

SEASTAR_THREAD_TEST_CASE(test_find_first_token_for_shard) {
    const unsigned cpu_count = 3;
    const unsigned ignore_msb_bits = 10;
    dht::static_sharder sharder(cpu_count, ignore_msb_bits);
    auto first_boundary = sharder.token_for_next_shard_for_reads(dht::minimum_token(), 1);
    auto second_boundary = sharder.token_for_next_shard_for_reads(dht::minimum_token(), 2);
    auto third_boundary = sharder.token_for_next_shard_for_reads(dht::minimum_token(), 0);
    auto next_token = [] (dht::token t) {
        SCYLLA_ASSERT(dht::token::to_int64(t) < std::numeric_limits<int64_t>::max());
        return dht::token::from_int64(dht::token::to_int64(t) + 1);
    };
    auto prev_token = [] (dht::token t) {
        SCYLLA_ASSERT(dht::token::to_int64(t) > std::numeric_limits<int64_t>::min() + 1);
        return dht::token::from_int64(dht::token::to_int64(t) - 1);
    };

    BOOST_REQUIRE_EQUAL(dht::token::from_int64(std::numeric_limits<int64_t>::min() + 1),
            dht::find_first_token_for_shard(sharder, dht::minimum_token(), dht::maximum_token(), 0));
    BOOST_REQUIRE_EQUAL(first_boundary,
            dht::find_first_token_for_shard(sharder, dht::minimum_token(), dht::maximum_token(), 1));
    BOOST_REQUIRE_EQUAL(second_boundary,
            dht::find_first_token_for_shard(sharder, dht::minimum_token(), dht::maximum_token(), 2));

    BOOST_REQUIRE_EQUAL(dht::token::from_int64(std::numeric_limits<int64_t>::min() + 1),
            dht::find_first_token_for_shard(sharder, dht::minimum_token(), dht::token::from_int64(std::numeric_limits<int64_t>::min() + 1), 0));
    BOOST_REQUIRE_EQUAL(first_boundary,
            dht::find_first_token_for_shard(sharder, dht::minimum_token(), first_boundary, 1));
    BOOST_REQUIRE_EQUAL(second_boundary,
            dht::find_first_token_for_shard(sharder, dht::minimum_token(), second_boundary, 2));

    BOOST_REQUIRE_EQUAL(third_boundary,
            dht::find_first_token_for_shard(sharder, prev_token(first_boundary), dht::maximum_token(), 0));
    BOOST_REQUIRE_EQUAL(third_boundary,
            dht::find_first_token_for_shard(sharder, first_boundary, dht::maximum_token(), 0));
    BOOST_REQUIRE_EQUAL(third_boundary,
            dht::find_first_token_for_shard(sharder, second_boundary, dht::maximum_token(), 0));

    BOOST_REQUIRE_EQUAL(next_token(first_boundary),
            dht::find_first_token_for_shard(sharder, first_boundary, dht::maximum_token(), 1));
    BOOST_REQUIRE_EQUAL(next_token(second_boundary),
            dht::find_first_token_for_shard(sharder, second_boundary, dht::maximum_token(), 2));
    BOOST_REQUIRE_EQUAL(next_token(third_boundary),
            dht::find_first_token_for_shard(sharder, third_boundary, dht::maximum_token(), 0));

    BOOST_REQUIRE_EQUAL(first_boundary,
            dht::find_first_token_for_shard(sharder, prev_token(first_boundary), dht::maximum_token(), 1));
    BOOST_REQUIRE_EQUAL(second_boundary,
            dht::find_first_token_for_shard(sharder, prev_token(second_boundary), dht::maximum_token(), 2));
    BOOST_REQUIRE_EQUAL(third_boundary,
            dht::find_first_token_for_shard(sharder, prev_token(third_boundary), dht::maximum_token(), 0));


    BOOST_REQUIRE_EQUAL(prev_token(first_boundary),
            dht::find_first_token_for_shard(sharder, dht::minimum_token(), prev_token(first_boundary), 1));
    BOOST_REQUIRE_EQUAL(prev_token(second_boundary),
            dht::find_first_token_for_shard(sharder, dht::minimum_token(), prev_token(second_boundary), 2));
    BOOST_REQUIRE_EQUAL(prev_token(third_boundary),
            dht::find_first_token_for_shard(sharder, prev_token(first_boundary), prev_token(third_boundary), 0));

    auto last_token = dht::token::from_int64(std::numeric_limits<int64_t>::max());
    auto last_shard = sharder.shard_for_reads(last_token);

    BOOST_REQUIRE_EQUAL(last_token,
            dht::find_first_token_for_shard(sharder, prev_token(last_token), dht::maximum_token(), last_shard));
    BOOST_REQUIRE_EQUAL(dht::maximum_token(),
            dht::find_first_token_for_shard(sharder, prev_token(last_token), dht::maximum_token(), (last_shard + 1) % cpu_count));
    BOOST_REQUIRE_EQUAL(dht::maximum_token(),
            dht::find_first_token_for_shard(sharder, prev_token(last_token), dht::maximum_token(), (last_shard + 2) % cpu_count));

    BOOST_REQUIRE_EQUAL(dht::token::from_int64(std::numeric_limits<int64_t>::min() + 1),
            dht::find_first_token_for_shard(sharder, prev_token(last_token), third_boundary, (last_shard + 1) % cpu_count));
    BOOST_REQUIRE_EQUAL(first_boundary,
            dht::find_first_token_for_shard(sharder, prev_token(last_token), third_boundary, (last_shard + 2) % cpu_count));
    BOOST_REQUIRE_EQUAL(prev_token(first_boundary),
            dht::find_first_token_for_shard(sharder, prev_token(last_token), prev_token(first_boundary), (last_shard + 2) % cpu_count));
}

// dht::subtract_ranges is used by cleanup_compaction
// get_ranges_for_invalidation.
SEASTAR_THREAD_TEST_CASE(test_dht_subtract_ranges) {
    simple_schema ss;
    const auto& schema = *ss.schema();

    auto get_random_token = [] () {
        auto t = tests::random::get_int<int64_t>(std::numeric_limits<int64_t>::min(), std::numeric_limits<int64_t>::max());
        return dht::token::from_int64(t);
    };

    auto get_random_ring_position = [&] (dht::token token, dht::ring_position::token_bound bound) {
        if (!tests::random::get_int<size_t>(100)) {
            return bound == dht::ring_position::token_bound::start ? dht::ring_position::min() : dht::ring_position::max();
        }
        return dht::ring_position(token, bound);
    };

    auto get_random_ranges = [&] (size_t max_count) {
        auto count = tests::random::get_int<size_t>(1, max_count);
        utils::chunked_vector<dht::partition_range> ranges;
        ranges.reserve(count);

        for (size_t i = 0; i < count; i++) {
            dht::token t0 = get_random_token();
            dht::token t1 = get_random_token();
            if (t1 < t0) {
                std::swap(t1, t0);
            }
            dht::ring_position rp0 = get_random_ring_position(t0, dht::ring_position::token_bound::start);
            dht::ring_position rp1 = get_random_ring_position(t1, dht::ring_position::token_bound::end);
            ranges.emplace_back(dht::partition_range(rp0, rp1));
        }

        return dht::partition_range::deoverlap(ranges, dht::ring_position_comparator(schema));
    };

    size_t max_size = 10;
    auto ranges = get_random_ranges(max_size);
    auto ranges_to_subtract = get_random_ranges(max_size);

    auto res = dht::subtract_ranges(schema, ranges, ranges_to_subtract).get();

    testlog.trace("ranges={}", ranges);
    testlog.trace("ranges_to_subtract={}", ranges_to_subtract);
    testlog.trace("res={}", res);

    auto cmp = dht::ring_position_comparator(schema);
    for (const auto& r : res) {
        // verify that the resulting range does not intersect with ranges_to_subtract
        for (const auto& rts : ranges_to_subtract) {
            BOOST_REQUIRE(!rts.overlaps(r, cmp));
        }

        // verify that the resulting range is contained in some source ranges
        bool contained = false;
        for (const auto& r0 : ranges) {
            if (r0.contains(r, cmp)) {
                contained = true;
                break;
            }
        }
        BOOST_REQUIRE(contained);
    }
}

SEASTAR_THREAD_TEST_CASE(test_split_token_range_msb) {
    dht::token_comparator cmp;
    for (auto msb : {0, 1, 2, 3, 8}) {
        auto ranges = dht::split_token_range_msb(msb);
        BOOST_REQUIRE_EQUAL(ranges.size(), 1 << msb);

        std::optional<dht::token> prev_last_token;
        for (unsigned i = 0; i < ranges.size(); i++) {
            auto t = dht::last_token_of_compaction_group(msb, i);
            testlog.debug("msb: {}, t: {}, range: {}", msb, t, ranges[i]);
            BOOST_REQUIRE(ranges[i].contains(t, cmp));
            if (prev_last_token) {
                BOOST_REQUIRE(ranges[i].contains(dht::next_token(*prev_last_token), cmp));
                BOOST_REQUIRE(!ranges[i].contains(*prev_last_token, cmp));
            }
            prev_last_token = t;
        }
    }
}

SEASTAR_THREAD_TEST_CASE(test_token_range_overlap_ratio) {
    static auto full_range = dht::token_range::make(dht::first_token(), dht::last_token());
    static auto full_open_ended_range = dht::token_range::make_open_ended_both_sides();
    static auto token_midpoint = dht::token::midpoint(dht::first_token(), dht::last_token());

    BOOST_REQUIRE(dht::overlap_ratio(full_range, full_range) == 1.0f);
    BOOST_REQUIRE(dht::overlap_ratio(full_range, full_open_ended_range) == 1.0f);

    BOOST_REQUIRE(dht::overlap_ratio(dht::token_range::make(dht::first_token(), token_midpoint),
                  dht::token_range::make(token_midpoint.next(), dht::last_token())) == 0.0f);

    BOOST_CHECK_CLOSE(dht::overlap_ratio(full_range, dht::token_range::make(dht::first_token(), token_midpoint)), 0.5f, 0.001);
    // returns 1.0f since base (half full) range is 100% covered by the full range.
    BOOST_REQUIRE(dht::overlap_ratio(dht::token_range::make(dht::first_token(), token_midpoint), full_range) == 1.0f);
}

// Test for dht::to_token_range
SEASTAR_THREAD_TEST_CASE(test_to_token_range) {
    auto s = schema_builder(this_smp_shard_count(), "ks", "cf")
        .with_column("pk", bytes_type, column_kind::partition_key)
        .with_column("v", int32_type)
        .build();

    const auto key = partition_key::from_single_value(*s, "key1");
    const auto t = token_from_long(100);
    const auto other = token_from_long(200);

    using bound = dht::partition_range::bound;
    using token_bound = dht::token_range::bound;

    auto with_key = dht::ring_position(t, key);
    auto before_keys = dht::ring_position::starting_at(t);
    auto after_keys = dht::ring_position::ending_at(t);

    auto as_pair = [] (const auto& b) { return std::make_pair(b.value(), b.is_inclusive()); };
    auto start_bound_of = [&] (dht::ring_position pos, bool inclusive) {
        return as_pair(*dht::to_token_range(dht::partition_range(bound(std::move(pos), inclusive),
                bound(dht::ring_position::ending_at(other), true))).start());
    };
    auto end_bound_of = [&] (dht::ring_position pos, bool inclusive) {
        return as_pair(*dht::to_token_range(dht::partition_range(bound(dht::ring_position::starting_at(token_from_long(0)), true),
                bound(std::move(pos), inclusive))).end());
    };
    auto expected = [] (dht::token t, bool inclusive) { return std::make_pair(t, inclusive); };

    // A start bound which can be followed by keys of its token keeps the token.
    // Note that this holds for an exclusive bound too, because other keys can
    // share the token of the excluded key.
    BOOST_REQUIRE(start_bound_of(with_key, true) == expected(t, true));
    BOOST_REQUIRE(start_bound_of(with_key, false) == expected(t, true));
    BOOST_REQUIRE(start_bound_of(before_keys, true) == expected(t, true));
    BOOST_REQUIRE(start_bound_of(before_keys, false) == expected(t, true));
    // A start bound which lies after all keys of its token drops the token.
    BOOST_REQUIRE(start_bound_of(after_keys, true) == expected(t, false));
    BOOST_REQUIRE(start_bound_of(after_keys, false) == expected(t, false));

    // Symmetrically for end bounds.
    BOOST_REQUIRE(end_bound_of(with_key, true) == expected(t, true));
    BOOST_REQUIRE(end_bound_of(with_key, false) == expected(t, true));
    BOOST_REQUIRE(end_bound_of(after_keys, true) == expected(t, true));
    BOOST_REQUIRE(end_bound_of(after_keys, false) == expected(t, true));
    BOOST_REQUIRE(end_bound_of(before_keys, true) == expected(t, false));
    BOOST_REQUIRE(end_bound_of(before_keys, false) == expected(t, false));

    // Open-ended bounds stay open-ended.
    auto open = dht::to_token_range(dht::partition_range::make_open_ended_both_sides());
    BOOST_REQUIRE(!open.start() && !open.end());

    // A range obtained from a token range converts back to the same token range.
    for (auto tr : {dht::token_range(token_bound(t, true), token_bound(other, true)),
                    dht::token_range(token_bound(t, false), token_bound(other, false)),
                    dht::token_range(token_bound(t, true), token_bound(other, false)),
                    dht::token_range(token_bound(t, false), token_bound(other, true))}) {
        BOOST_REQUIRE(dht::to_token_range(dht::to_partition_range(tr)) == tr);
    }
}
