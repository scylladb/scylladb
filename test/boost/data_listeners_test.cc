/*
 * Copyright (C) 2018-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <boost/test/unit_test.hpp>

#undef SEASTAR_TESTING_MAIN
#include <seastar/testing/test_case.hh>
#include <seastar/testing/thread_test_case.hh>
#include "test/lib/cql_test_env.hh"
#include "test/lib/log.hh"
#include "readers/filtering.hh"
#include "schema/schema_builder.hh"
#include "dht/i_partitioner.hh"
#include <seastar/util/alloc_failure_injector.hh>

#include "db/data_listeners.hh"
#include "replica/database.hh"

BOOST_AUTO_TEST_SUITE(data_listeners_test)

using namespace std::chrono_literals;

class table_listener : public db::data_listener {
    sstring _cf_name;

public:
    table_listener(sstring cf_name) : _cf_name(cf_name) {}

    virtual mutation_reader on_read(const schema_ptr& s, const dht::partition_range& range,
            const query::partition_slice& slice, mutation_reader&& rd) override {
        if (s->cf_name() == _cf_name) {
            return make_filtering_reader(std::move(rd), [this, s = std::move(s)] (const dht::decorated_key& dk) {
                testlog.info("listener {}: read {}", fmt::ptr(this), dk);
                ++read;
                return true;
            });
        }
        return std::move(rd);
    }

    virtual void on_write(const schema_ptr& s, const frozen_mutation& m) override {
        if (s->cf_name() == _cf_name) {
            ++write;
        }
    }

    unsigned read = 0;
    unsigned write = 0;
};

struct results {
    unsigned read = 0;
    unsigned write = 0;
};

//---------------------------------------------------------------------------------------------

results test_data_listeners(cql_test_env& e, sstring cf_name) {
    testlog.info("starting test_data_listeners");

    std::vector<std::unique_ptr<table_listener>> listeners;

    e.db().invoke_on_all([&listeners, &cf_name] (replica::database& db) {
        auto listener = std::make_unique<table_listener>(cf_name);
        db.data_listeners().install(&*listener);
        testlog.info("installed listener {}", fmt::ptr(&*listener));
        listeners.push_back(std::move(listener));
    }).get();

    e.execute_cql("CREATE TABLE t1 (k int, c int, PRIMARY KEY (k, c));").get();
    e.execute_cql("INSERT INTO t1 (k, c) VALUES (1, 1);").get();
    e.execute_cql("INSERT INTO t1 (k, c) VALUES (2, 2);").get();
    e.execute_cql("INSERT INTO t1 (k, c) VALUES (3, 3);").get();
    e.execute_cql("SELECT k, c FROM t1;").get();

    auto res = e.db().map_reduce0(
        [&listeners] (replica::database& db) {
            for (auto& listener: listeners) {
                auto li = &*listener;
                if (!db.data_listeners().exists(li)) {
                    continue;
                }
                results res{li->read, li->write};
                testlog.info("uninstalled listener {}: rd={} wr={}", fmt::ptr(li), li->read, li->write);
                db.data_listeners().uninstall(li);
                return res;
            }
            return results{};
        },
        results{},
        [] (results res, results li_res) {
            res.read += li_res.read;
            res.write += li_res.write;
            return res;
        }).get();

    testlog.info("test_data_listeners: rd={} wr={}", res.read, res.write);

    return res;
}

SEASTAR_TEST_CASE(test_dlistener_t1) {
    return do_with_cql_env_thread([] (auto& e) {
        auto res = test_data_listeners(e, "t1");
        BOOST_REQUIRE_EQUAL(3, res.read);
        BOOST_REQUIRE_EQUAL(3, res.write);
    });
}

SEASTAR_TEST_CASE(test_dlistener_t2) {
    return do_with_cql_env_thread([] (auto& e) {
        auto res = test_data_listeners(e, "t2");
        BOOST_REQUIRE_EQUAL(0, res.read);
        BOOST_REQUIRE_EQUAL(0, res.write);
    });
}

// Reproduces SCYLLADB-7271: copying a toppartitions_item_key allocates, and was noexcept,
// so a failed allocation while sampling terminated the node.
static_assert(!std::is_nothrow_copy_constructible_v<db::toppartitions_item_key>);
static_assert(std::is_nothrow_move_constructible_v<db::toppartitions_item_key>);

// Reproduces SCYLLADB-7271: a failed allocation while copying a toppartitions_item_key must throw, not terminate.
SEASTAR_THREAD_TEST_CASE(test_toppartitions_item_key_copy_can_fail) {
    auto s = schema_builder(1, "ks", "cf").with_column("pk", bytes_type, column_kind::partition_key).build();
    // Long enough to be allocated, not stored inline.
    auto pk = partition_key::from_singular(*s, data_value(bytes(1024, int8_t(1))));
    const db::toppartitions_item_key key{s, dht::decorate_key(*s, pk)};
    memory::with_allocation_failures([&] {
        db::toppartitions_item_key copy{key};
        BOOST_REQUIRE(db::toppartitions_item_key::comp()(copy, key));
    });
}

BOOST_AUTO_TEST_SUITE_END()
