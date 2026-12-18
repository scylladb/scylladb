/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

// combined_tests has the main function.
#undef SEASTAR_TESTING_MAIN

#include <boost/test/unit_test.hpp>

#include <seastar/testing/thread_test_case.hh>
#include <seastar/util/alloc_failure_injector.hh>

#include <algorithm>
#include <limits>
#include <map>
#include <memory>
#include <random>
#include <vector>

#include "replica/logstor/index_tree.hh"
#include "utils/entangled.hh"
#include "utils/logalloc.hh"

using namespace replica::logstor;

BOOST_AUTO_TEST_SUITE(logstor_index_tree_test)

namespace {

// A value with a link, as an index entry has a link to its cached partition. The tests pair some
// values with a peer outside the tree, and check that each move of a value keeps the pair.
struct test_value {
    uint64_t value;
    entangled link;

    explicit test_value(uint64_t v) noexcept : value(v) {}
};

// Makes keys of few tokens, so that the keys of one token take many leaves, and of the edge
// tokens. The low part of the hash has few values, so that the high part decides the order of two
// keys of a token often.
class key_generator {
    std::mt19937_64 _rng;

public:
    explicit key_generator(uint64_t seed) : _rng(seed) {}

    uint64_t next(uint64_t n) {
        return _rng() % n;
    }

    primary_index_key key() {
        static constexpr int64_t edge_tokens[] = {std::numeric_limits<int64_t>::min() + 1, std::numeric_limits<int64_t>::max(), 0, -1};
        const auto r = next(70);
        const int64_t token = r < std::size(edge_tokens) ? edge_tokens[r] : int64_t(r) * 1000003;
        const uint64_t h = next(100000);
        return primary_index_key(dht::raw_token(token), key_hash{h % 3, h});
    }
};

// Runs random inserts, erases of one key, erases of a range and lookups on a tree, and checks the
// tree against a std::map after each step of a check interval. The tree grows in the first half of
// each cycle and shrinks in the second half, so that its nodes split and merge many times.
// Each check first compacts the region, which moves every node and every value.
// Each erase checks that the tree gives the disposer each erased value once, in key order.
// Every second cycle ends with an erase of all keys, so that the tree becomes empty and grows again.
template <size_t LeafCapacity, size_t InnerCapacity>
void run_model_check(uint64_t seed, size_t ops, size_t half_cycle) {
    using tree_type = index_tree<test_value, LeafCapacity, InnerCapacity>;
    logalloc::region region;
    logalloc::allocating_section section;
    tree_type tree;
    std::map<primary_index_key, uint64_t> model;
    std::map<primary_index_key, std::unique_ptr<entangled>> peers;
    key_generator gen(seed);
    uint64_t next_value = 1;
    std::vector<uint64_t> disposed;
    std::vector<uint64_t> expected_disposed;
    auto dispose = [&disposed] (test_value* v) noexcept {
        disposed.push_back(v->value);
    };
    auto check_disposed = [&] {
        BOOST_REQUIRE(disposed == expected_disposed);
        disposed.clear();
        expected_disposed.clear();
    };

    auto erase_from_model = [&] (std::map<primary_index_key, uint64_t>::iterator it) {
        expected_disposed.push_back(it->second);
        auto p = peers.find(it->first);
        if (p != peers.end()) {
            // The destroyed value broke the pair.
            BOOST_REQUIRE(!*p->second);
            peers.erase(p);
        }
        return model.erase(it);
    };

    auto full_check = [&] {
        region.full_compaction();
        logalloc::reclaim_lock lock(region);
        BOOST_REQUIRE_EQUAL(tree.check(), model.size());
        auto it = tree.begin();
        for (const auto& [key, value] : model) {
            BOOST_REQUIRE(it != tree.end());
            BOOST_REQUIRE(it.key() == key);
            BOOST_REQUIRE_EQUAL(it->value, value);
            auto p = peers.find(key);
            if (p != peers.end()) {
                BOOST_REQUIRE_EQUAL(p->second->get(&test_value::link), &*it);
            } else {
                BOOST_REQUIRE(!it->link);
            }
            ++it;
        }
        BOOST_REQUIRE(it == tree.end());
        // A random key is almost never in the tree, so the check also looks up keys of the tree.
        size_t k = 0;
        for (auto model_it = model.begin(); model_it != model.end(); ++model_it, ++k) {
            if (k % 7 != 0) {
                continue;
            }
            auto found = tree.find(model_it->first);
            BOOST_REQUIRE(found != tree.end() && found.key() == model_it->first);
            BOOST_REQUIRE_EQUAL(found->value, model_it->second);
            BOOST_REQUIRE(tree.lower_bound(model_it->first) == found);
            auto model_next = std::next(model_it);
            auto upper = tree.upper_bound(model_it->first);
            BOOST_REQUIRE_EQUAL(model_next == model.end(), upper == tree.end());
            BOOST_REQUIRE(model_next == model.end() || model_next->first == upper.key());
        }
        for (int i = 0; i < 100; ++i) {
            const auto key = gen.key();
            auto model_lower = model.lower_bound(key);
            auto lower = tree.lower_bound(key);
            BOOST_REQUIRE_EQUAL(model_lower == model.end(), lower == tree.end());
            BOOST_REQUIRE(model_lower == model.end() || model_lower->first == lower.key());
            auto model_upper = model.upper_bound(key);
            auto upper = tree.upper_bound(key);
            BOOST_REQUIRE_EQUAL(model_upper == model.end(), upper == tree.end());
            BOOST_REQUIRE(model_upper == model.end() || model_upper->first == upper.key());
        }
    };

    for (size_t step = 0; step < ops; ++step) {
        if (step > 0 && step % (4 * half_cycle) == 0) {
            logalloc::reclaim_lock lock(region);
            with_allocator(region.allocator(), [&] {
                tree.erase_and_dispose(tree.begin(), tree.end(), dispose);
            });
            for (auto it = model.begin(); it != model.end(); ) {
                it = erase_from_model(it);
            }
            check_disposed();
            BOOST_REQUIRE(tree.empty());
        }
        const bool grow = (step / half_cycle) % 2 == 0;
        const auto op = gen.next(1000);
        auto key = gen.key();
        if (op < (grow ? 600u : 250u)) {
            const auto value = next_value++;
            const bool link = gen.next(4) == 0;
            bool inserted = false;
            section(region, [&] {
                with_allocator(region.allocator(), [&] {
                    const auto pos = tree.locate(key);
                    if (pos.match) {
                        return;
                    }
                    auto it = tree.emplace(pos, key, value);
                    BOOST_REQUIRE(it.key() == key);
                    inserted = true;
                    if (link) {
                        auto peer = std::make_unique<entangled>();
                        it->link = entangled::make_paired_with(*peer);
                        peers.emplace(key, std::move(peer));
                    }
                });
            });
            BOOST_REQUIRE_EQUAL(inserted, !model.contains(key));
            if (inserted) {
                model.emplace(key, value);
            }
        } else if (op < 800u) {
            // Erases the first key from `key` on, so that most erases find a key.
            logalloc::reclaim_lock lock(region);
            auto it = tree.lower_bound(key);
            auto model_it = model.lower_bound(key);
            BOOST_REQUIRE_EQUAL(it == tree.end(), model_it == model.end());
            if (model_it != model.end()) {
                BOOST_REQUIRE(it.key() == model_it->first);
                with_allocator(region.allocator(), [&] {
                    tree.erase_and_dispose(it, dispose);
                });
                erase_from_model(model_it);
                check_disposed();
            }
        } else if (op < (grow ? 805u : 815u)) {
            // A range of up to three tokens, so that a range erase does not empty the tree, but
            // takes several leaves when the tokens have many keys.
            const int64_t span = int64_t(gen.next(3)) * 1000003;
            if (key.raw_token().value > std::numeric_limits<int64_t>::max() - span) {
                continue;
            }
            const auto key2 = primary_index_key(dht::raw_token(key.raw_token().value + span), gen.key().hash());
            if (key2 < key) {
                continue;
            }
            const bool to_end = gen.next(16) == 0;
            logalloc::reclaim_lock lock(region);
            auto first = tree.lower_bound(key);
            auto last = to_end ? tree.end() : tree.lower_bound(key2);
            with_allocator(region.allocator(), [&] {
                tree.erase_and_dispose(first, last, dispose);
            });
            auto model_first = model.lower_bound(key);
            auto model_last = to_end ? model.end() : model.lower_bound(key2);
            while (model_first != model_last) {
                model_first = erase_from_model(model_first);
            }
            check_disposed();
        } else {
            logalloc::reclaim_lock lock(region);
            auto it = tree.find(key);
            auto model_it = model.find(key);
            BOOST_REQUIRE_EQUAL(it == tree.end(), model_it == model.end());
            BOOST_REQUIRE(model_it == model.end() || it->value == model_it->second);
        }
        if (step % 500 == 0) {
            full_check();
        }
    }
    full_check();

    logalloc::reclaim_lock lock(region);
    with_allocator(region.allocator(), [&] {
        tree.clear_and_dispose(dispose);
    });
    for (const auto& [key, value] : model) {
        expected_disposed.push_back(value);
    }
    check_disposed();
    for (const auto& [key, peer] : peers) {
        BOOST_REQUIRE(!*peer);
    }
}

}

SEASTAR_THREAD_TEST_CASE(test_index_tree_against_map_small_nodes) {
    run_model_check<8, 4>(1, 40000, 1500);
}

SEASTAR_THREAD_TEST_CASE(test_index_tree_against_map) {
    run_model_check<32, 32>(2, 40000, 6000);
}

// The leaves of the index with small inner nodes, so that the leaves of the index split and merge
// under a deep tree.
SEASTAR_THREAD_TEST_CASE(test_index_tree_against_map_index_leaves) {
    run_model_check<32, 4>(6, 40000, 3000);
}

#ifdef SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION
// Checks that an insert that fails to allocate leaves the tree as it was, at each allocation of an
// insert that splits the leaf and every inner node on its path.
SEASTAR_THREAD_TEST_CASE(test_index_tree_insert_allocation_failure) {
    using tree_type = index_tree<test_value, 8, 4>;
    logalloc::region region;
    tree_type tree;
    key_generator gen(3);
    // The most failed allocations of one insert. A value of 3 or more shows that the test failed
    // the allocation of a new leaf, of an inner node, and of a node after an inner node.
    size_t max_failures = 0;

    auto keys_of = [&] {
        std::vector<primary_index_key> result;
        logalloc::reclaim_lock lock(region);
        for (auto it = tree.begin(); it != tree.end(); ++it) {
            result.push_back(it.key());
        }
        return result;
    };

    with_allocator(region.allocator(), [&] {
        for (size_t i = 0; i < 2000; ++i) {
            const auto key = gen.key();
            logalloc::reclaim_lock lock(region);
            const auto pos = tree.locate(key);
            if (pos.match) {
                continue;
            }
            const auto before = keys_of();
            bool inserted = false;
            size_t failures = 0;
            memory::with_allocation_failures([&] {
                // with_allocation_failures() runs the function again when an allocation failed
                // and the function did not throw.
                if (inserted) {
                    return;
                }
                try {
                    tree.emplace(tree.locate(key), key, i);
                    inserted = true;
                } catch (const std::bad_alloc&) {
                    ++failures;
                    BOOST_REQUIRE_EQUAL(tree.check(), before.size());
                    BOOST_REQUIRE(keys_of() == before);
                    throw;
                }
            });
            BOOST_REQUIRE_EQUAL(tree.check(), before.size() + 1);
            max_failures = std::max(max_failures, failures);
        }
        tree.clear_and_dispose([] (test_value*) noexcept {});
    });
    BOOST_TEST_MESSAGE("The most failed allocations of one insert: " << max_failures);
    BOOST_REQUIRE_GE(max_failures, 3u);
}
#endif

// Checks that erases of one key at a time empty the tree and free its last leaf, that the empty
// tree takes keys again, and that a moved tree is still whole after the region moves its nodes.
SEASTAR_THREAD_TEST_CASE(test_index_tree_erase_to_empty_and_move) {
    using tree_type = index_tree<test_value, 8, 4>;
    logalloc::region region;
    key_generator gen(4);
    std::vector<primary_index_key> keys;
    auto source = std::make_unique<tree_type>();

    auto keys_of = [] (const tree_type& tree) {
        std::vector<primary_index_key> result;
        for (auto it = tree.begin(); it != tree.end(); ++it) {
            result.push_back(it.key());
        }
        return result;
    };
    auto insert_all = [&] (tree_type& tree) {
        for (const auto& key : keys) {
            tree.emplace(tree.locate(key), key, 0);
        }
    };

    with_allocator(region.allocator(), [&] {
        logalloc::reclaim_lock lock(region);
        while (keys.size() < 500) {
            const auto key = gen.key();
            if (!source->locate(key).match) {
                source->emplace(source->locate(key), key, 0);
                keys.push_back(key);
            }
        }
        std::shuffle(keys.begin(), keys.end(), std::mt19937_64(5));
        size_t left = keys.size();
        for (const auto& key : keys) {
            auto it = source->find(key);
            BOOST_REQUIRE(it != source->end());
            source->erase_and_dispose(it, [] (test_value*) noexcept {});
            BOOST_REQUIRE_EQUAL(source->check(), --left);
        }
        BOOST_REQUIRE(source->empty());
        BOOST_REQUIRE(source->begin() == source->end());
        insert_all(*source);
        BOOST_REQUIRE_EQUAL(source->check(), keys.size());
    });

    tree_type tree(std::move(*source));
    source.reset();
    region.full_compaction();
    logalloc::reclaim_lock lock(region);
    std::sort(keys.begin(), keys.end());
    BOOST_REQUIRE_EQUAL(tree.check(), keys.size());
    BOOST_REQUIRE(keys_of(tree) == keys);
    with_allocator(region.allocator(), [&] {
        tree.clear_and_dispose([] (test_value*) noexcept {});
        BOOST_REQUIRE(tree.empty());
        tree.clear_and_dispose([] (test_value*) noexcept {});
    });
}

BOOST_AUTO_TEST_SUITE_END()
