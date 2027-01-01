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
#include "utils/error_injection.hh"
#include "test/lib/exception_utils.hh"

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

// Runs during() while q samples, and gathers q even if during() fails: destroying q with
// its listeners installed fails ~sharded()'s assertion and aborts the whole test binary.
db::toppartitions_query::results sample_during(db::toppartitions_query& q, noncopyable_function<void()> during) {
    q.scatter().get();
    auto during_done = futurize_invoke(std::move(during));
    auto gathered = q.gather();
    gathered.wait();
    during_done.get();
    return gathered.get();
}

// SCYLLADB-7273: table filters are resolved to table ids when the run starts, so a filter
// matches the table it named then, not one created later under that name.
SEASTAR_TEST_CASE(test_toppartitions_table_filter_by_id) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE TABLE kept (k int PRIMARY KEY)").get();
        e.execute_cql("CREATE TABLE recreated (k int PRIMARY KEY)").get();
        std::unordered_set<std::tuple<sstring, sstring>, utils::tuple_hash> table_filters{
                {"ks", "kept"}, {"ks", "recreated"}, {"ks", "missing"}};
        db::toppartitions_query q(e.db(), std::move(table_filters), {}, 0ms, 10, 256);
        auto res = sample_during(q, [&] {
            e.execute_cql("DROP TABLE recreated").get();
            e.execute_cql("CREATE TABLE recreated (k int PRIMARY KEY)").get();
            e.execute_cql("CREATE TABLE missing (k int PRIMARY KEY)").get();
            for (auto t : {"kept", "recreated", "missing"}) {
                e.execute_cql(format("INSERT INTO {} (k) VALUES (1)", t)).get();
                e.execute_cql(format("SELECT * FROM {} WHERE k = 1", t)).get();
            }
        });
        for (auto* top : {&res.read, &res.write}) {
            auto list = top->top(10);
            BOOST_REQUIRE_EQUAL(list.size(), 1);
            BOOST_REQUIRE_EQUAL(list[0].item.schema->cf_name(), "kept");
        }
    });
}

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
// Reproduces SCYLLADB-7272: a failure to sample a read or a write failed it; it must fail only the toppartitions run.
SEASTAR_TEST_CASE(test_toppartitions_sampling_failure) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE TABLE t (k int PRIMARY KEY, v int)").get();
        e.execute_cql("INSERT INTO t (k, v) VALUES (1, 1)").get();
        for (auto cql : {"INSERT INTO t (k, v) VALUES (2, 2)", "SELECT * FROM t WHERE k = 1"}) {
            db::toppartitions_query q(e.db(), {}, {"ks"}, 0ms, 10, 256);
            BOOST_REQUIRE_EXCEPTION(sample_during(q, [&] {
                utils::get_local_injector().enable_on_all("toppartitions_sample_fail").get();
                auto executed = e.execute_cql(cql);
                executed.wait();
                utils::get_local_injector().disable_on_all("toppartitions_sample_fail").get();
                executed.get();
            }), std::runtime_error, exception_predicate::message_equals("space_saving_top_k state is invalid"));
        }
    });
}
#endif

BOOST_AUTO_TEST_SUITE_END()
