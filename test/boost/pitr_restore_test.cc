/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

// Tests for parts of a point-in-time restore that can't be tested well from
// outside of the node. The others are in test/cluster/test_pitr_restore.py and
// test/cqlpy/test_pitr_restore.py.

#undef SEASTAR_TESTING_MAIN
#include <boost/test/unit_test.hpp>
#include <seastar/testing/thread_test_case.hh>

#include "db/commitlog/commitlog.hh"
#include "db/pitr/restore_mark.hh"
#include "db/tags/extension.hh"
#include "mutation/mutation.hh"
#include "replica/database.hh"
#include "schema/schema_builder.hh"
#include "schema/schema_registry.hh"
#include "test/lib/cql_assertions.hh"
#include "test/lib/cql_test_env.hh"
#include "test/lib/exception_utils.hh"

BOOST_AUTO_TEST_SUITE(pitr_restore_test)

static schema_ptr with_restore_mark(const schema_ptr& s) {
    return schema_builder(s).add_extension(db::tags_extension::NAME,
            ::make_shared<db::tags_extension>(std::map<sstring, sstring>{{db::pitr::RESTORING_TAG_KEY, "{}"}})).build();
}

static frozen_mutation make_write(const schema_ptr& s, int p) {
    mutation m(s, partition_key::from_single_value(*s, int32_type->decompose(p)));
    m.set_clustered_cell(clustering_key::make_empty(), to_bytes("v"), data_value(p), 1);
    return freeze(m);
}

// A node that can't talk with the group0 leader doesn't know that a restore
// ended, and may still send writes of the restore to the other nodes. Check
// that they refuse such writes, which have the schema of a table that is being
// restored. But not writes with an older schema of a table that isn't.
SEASTAR_THREAD_TEST_CASE(test_late_write_of_restore) {
    do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE TABLE ks.t (p int PRIMARY KEY, v int)").get();
        auto apply = [&] (const schema_ptr& s, int p) {
            const auto m = make_write(s, p);
            const auto shard = e.local_db().find_column_family(s->id()).shard_for_reads(m.token(*s));
            e.db().invoke_on(shard, [&m, gs = global_schema_ptr(s)] (replica::database& db) {
                return gs.get(db::no_timeout).then([&] (schema_ptr s) {
                    return db.apply(std::move(s), m, {}, db::commitlog::force_sync::no, db::no_timeout).discard_result();
                });
            }).get();
        };
        const auto before = e.local_db().find_schema("ks", "t");
        e.execute_cql("ALTER TABLE ks.t WITH comment = 'x'").get();
        const auto restoring = local_schema_registry().learn(with_restore_mark(e.local_db().find_schema("ks", "t")));
        restoring->registry_entry()->mark_synced();
        BOOST_REQUIRE(db::pitr::is_being_restored(*restoring));
        BOOST_REQUIRE_EXCEPTION(apply(restoring, 1), std::runtime_error, exception_predicate::message_contains("late write of a restore"));
        apply(before, 2);
        assert_that(e.execute_cql("SELECT p, v FROM ks.t").get()).is_rows().with_rows({{int32_type->decompose(2), int32_type->decompose(2)}});
    }).get();
}

BOOST_AUTO_TEST_SUITE_END()
