/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <boost/test/unit_test.hpp>

#undef SEASTAR_TESTING_MAIN
#include <seastar/testing/test_case.hh>

#include <seastar/core/lowres_clock.hh>
#include <seastar/core/sleep.hh>

#include <string_view>
#include <utility>

#include "test/lib/cql_assertions.hh"
#include "test/lib/cql_test_env.hh"

#include "cql3/query_processor.hh"
#include "cql3/untyped_result_set.hh"
#include "db/schema_tables.hh"
#include "mutation/frozen_mutation.hh"
#include "mutation/mutation.hh"
#include "replica/database.hh"
#include "schema/schema_registry.hh"
#include "service/paxos/paxos_state.hh"
#include "service/paxos/proposal.hh"
#include "utils/UUID_gen.hh"
#include "utils/error_injection.hh"

using namespace std::chrono_literals;

BOOST_AUTO_TEST_SUITE(paxos_state_test)

SEASTAR_TEST_CASE(test_prepared_statement_cache_prunes_after_table_drop) {
    return seastar::async([] {
        auto check = [] (std::string_view name, std::string_view drop_statement) {
            BOOST_TEST_CONTEXT(name) {
                cql_test_config cfg;
                // With vnodes, system.paxos is never dropped, so the weak pointers aren't invalidated immediately after
                // dropping the base table. Hence, we run the test only with tablets.
                cfg.initial_tablets = 1;
                cfg.need_remote_proxy = true;

                do_with_cql_env_thread([drop_statement] (cql_test_env& env) {
                    auto paxos_prepared_statements_cache_size = [&env] {
                        return env.get_paxos_store().local().get_prepared_statements_cache().size();
                    };

                    env.get_paxos_store().local().set_prepared_statements_prune_period(1ms);
                    BOOST_REQUIRE_EQUAL(paxos_prepared_statements_cache_size(), 0);

                    env.execute_cql("CREATE TABLE t (pk int PRIMARY KEY, v int)").get();
                    env.execute_cql("INSERT INTO t (pk, v) VALUES (0, 0) IF NOT EXISTS").get();

                    BOOST_REQUIRE_GT(paxos_prepared_statements_cache_size(), 0);

                    env.execute_cql(drop_statement).get();

                    const auto deadline = seastar::lowres_clock::now() + 10s;
                    while (paxos_prepared_statements_cache_size() != 0 && seastar::lowres_clock::now() < deadline) {
                        seastar::sleep(2ms).get();
                    }

                    BOOST_REQUIRE_EQUAL(paxos_prepared_statements_cache_size(), 0);
                }, std::move(cfg)).get();
            }
        };

        check("drop table", "DROP TABLE t");
        check("drop keyspace", "DROP KEYSPACE ks");
    });
}

namespace {

// Creates ks.t with rows ck = 0..4 at pk = 0, written by LWT.
void create_table_with_rows(cql_test_env& env) {
    env.execute_cql("CREATE TABLE t (pk int, ck int, v int, PRIMARY KEY (pk, ck))").get();
    for (int ck = 0; ck < 5; ++ck) {
        env.execute_cql(format("INSERT INTO t (pk, ck, v) VALUES (0, {}, {}) IF NOT EXISTS", ck, ck)).get();
    }
}

// A ballot newer than the last commit on pk = 0, so that the next round takes a proposal with
// it for one in progress. A commit writes with its ballot's timestamp.
api::timestamp_type next_ballot_micros(cql_test_env& env) {
    api::timestamp_type last_commit = api::min_timestamp;
    for (const auto& row : *env.local_qp().execute_internal("SELECT writetime(v) AS wt FROM ks.t WHERE pk = 0",
            cql3::query_processor::cache_internal::no).get()) {
        last_commit = std::max(last_commit, row.get_as<api::timestamp_type>("wt"));
    }
    return std::max(api::new_timestamp(), last_commit + 1);
}

mutation delete_ck_1_to_3(schema_ptr s, api::timestamp_type ts) {
    mutation m(s, partition_key::from_singular(*s, int32_t(0)));
    m.partition().apply_delete(*s, range_tombstone(
            clustering_key_prefix::from_singular(*s, int32_t(1)), bound_kind::incl_start,
            clustering_key_prefix::from_singular(*s, int32_t(3)), bound_kind::incl_end,
            tombstone(ts, gc_clock::now())));
    return m;
}

// DELETE ... WHERE pk = 0 AND ck > `ck`: a one-sided range, its end is the end of the partition.
void delete_ck_above(mutation& m, int32_t ck, api::timestamp_type ts) {
    const schema& s = *m.schema();
    m.partition().apply_delete(s, range_tombstone(
            clustering_key_prefix::from_singular(s, ck), bound_kind::excl_start,
            clustering_key_prefix::make_empty(), bound_kind::incl_end,
            tombstone(ts, gc_clock::now())));
}

// What a replica without the fix for SCYLLADB-6044 did to a proposal when a reversed SERIAL
// read ran prepare on it: it converted the proposal to the reversed table schema with the
// column mapping. The conversion keeps the clustering bounds as they were written, in the
// table's order: it drops a two-sided range such as ck >= 1 AND ck <= 3, whose start is
// after its end in the reverse order, and keeps a one-sided one such as ck > 2 as written.
// make_reversed() does not load the reversed schema into the schema registry, as on a node
// that never pulled it.
mutation convert_like_replica_without_fix(const mutation& m) {
    return freeze(m).unfreeze_upgrading(m.schema()->make_reversed(), m.schema()->get_column_mapping());
}

// Saves `m` as the accepted, never learned proposal of pk = 0.
void save_accepted_proposal(cql_test_env& env, const schema& s, api::timestamp_type ballot_micros, const mutation& m) {
    const service::paxos::proposal p(utils::UUID_gen::get_random_time_UUID_from_micros(std::chrono::microseconds{ballot_micros}), freeze(m));
    env.get_paxos_store().local().save_paxos_proposal(s, p, db::timeout_clock::now() + 30s).get();
}

// Runs the next round on pk = 0, which finishes the proposal in progress first.
void run_next_round(cql_test_env& env) {
    env.execute_cql("UPDATE t SET v = 10 WHERE pk = 0 AND ck = 0 IF v = 0").get();
}

cql_test_config paxos_test_config(bool tablets) {
    cql_test_config cfg;
    cfg.need_remote_proxy = true;
    if (tablets) {
        cfg.initial_tablets = 1;
    }
    return cfg;
}

} // anonymous namespace

// SCYLLADB-6044: before the fix, a reversed SERIAL read saved its proposals under the reversed
// version of the table schema, after a replica converted them to it. A proposal under the
// reversed version of the current table version is read in the table's order, so a one-sided
// range delete that survived the conversion deletes what it deleted when it was written.
SEASTAR_TEST_CASE(test_reversed_proposal_of_current_version) {
    return seastar::async([] {
        for (bool tablets : {false, true}) {
            BOOST_TEST_CONTEXT((tablets ? "tablets" : "vnodes")) {
                do_with_cql_env_thread([] (cql_test_env& env) {
                    create_table_with_rows(env);
                    auto s = env.local_db().find_schema("ks", "t");
                    const auto ballot_micros = next_ballot_micros(env);
                    mutation m(s, partition_key::from_singular(*s, int32_t(0)));
                    m.set_clustered_cell(clustering_key::from_singular(*s, int32_t(1)), "v", int32_t(11), ballot_micros);
                    delete_ck_above(m, 2, ballot_micros);
                    auto converted = convert_like_replica_without_fix(m);
                    BOOST_REQUIRE_EQUAL(converted.schema()->version(), ::reversed(s->version()));
                    save_accepted_proposal(env, *s, ballot_micros, converted);

                    run_next_round(env);
                    require_rows(env, "SELECT ck, v FROM t WHERE pk = 0", {
                        {int32_type->decompose(0), int32_type->decompose(10)},
                        {int32_type->decompose(1), int32_type->decompose(11)},
                        {int32_type->decompose(2), int32_type->decompose(2)},
                    });
                }, paxos_test_config(tablets)).get();
            }
        }
    });
}

// A proposal under the reversed version of an older table version, whose column mapping this
// node never had (it did not pull that reversed schema), is upgraded with the mapping of the
// table version, in the table's order too.
SEASTAR_TEST_CASE(test_reversed_proposal_of_older_version) {
    return seastar::async([] {
        for (bool tablets : {false, true}) {
            BOOST_TEST_CONTEXT((tablets ? "tablets" : "vnodes")) {
                do_with_cql_env_thread([] (cql_test_env& env) {
                    create_table_with_rows(env);
                    auto s = env.local_db().find_schema("ks", "t");
                    const auto ballot_micros = next_ballot_micros(env);
                    mutation m(s, partition_key::from_singular(*s, int32_t(0)));
                    m.set_clustered_cell(clustering_key::from_singular(*s, int32_t(2)), "v", int32_t(20), ballot_micros);
                    delete_ck_above(m, 3, ballot_micros);
                    auto converted = convert_like_replica_without_fix(m);
                    BOOST_REQUIRE(!local_schema_registry().get_or_null(converted.schema()->version()));
                    save_accepted_proposal(env, *s, ballot_micros, converted);

                    env.execute_cql("ALTER TABLE t ADD w int").get();
                    run_next_round(env);
                    require_rows(env, "SELECT ck, v FROM t WHERE pk = 0", {
                        {int32_type->decompose(0), int32_type->decompose(10)},
                        {int32_type->decompose(1), int32_type->decompose(1)},
                        {int32_type->decompose(2), int32_type->decompose(20)},
                        {int32_type->decompose(3), int32_type->decompose(3)},
                    });
                }, paxos_test_config(tablets)).get();
            }
        }
    });
}

// A replica that pulls a reversed table schema from a coordinator stores its column mapping in
// the schema history like any other version, so the history cannot tell a reversed version
// from a table version, and the orientation of an old proposal must not be guessed from it.
// An ordinary proposal of an older table version is upgraded from the schema history in the
// order it was written in, keeping its range tombstones.
SEASTAR_TEST_CASE(test_older_proposal_with_reversed_version_in_history) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    return make_ready_future<>();
#endif
    return seastar::async([] {
        do_with_cql_env_thread([] (cql_test_env& env) {
            create_table_with_rows(env);
            auto s = env.local_db().find_schema("ks", "t");
            // What migration_manager's get_schema_definition() does for a pulled reversed schema.
            db::schema_tables::store_column_mapping(env.get_storage_proxy(), s->get_reversed(), true).get();
            const auto ballot_micros = next_ballot_micros(env);
            save_accepted_proposal(env, *s, ballot_micros, delete_ck_1_to_3(s, ballot_micros));

            env.execute_cql("ALTER TABLE t ADD w int").get();
            // Hide the old table version from the schema registry, as on a node that restarted
            // since, so that its column mapping comes from the schema history.
            smp::invoke_on_all([version = fmt::to_string(s->version())] {
                utils::get_local_injector().enable("schema_registry_ignore_version", false, {{"value", version}});
            }).get();
            BOOST_REQUIRE(!local_schema_registry().get_or_null(s->version()));
            run_next_round(env);
            require_rows(env, "SELECT ck, v FROM t WHERE pk = 0", {
                {int32_type->decompose(0), int32_type->decompose(10)},
                {int32_type->decompose(4), int32_type->decompose(4)},
            });
        }, paxos_test_config(false)).get();
    });
}

BOOST_AUTO_TEST_SUITE_END()
