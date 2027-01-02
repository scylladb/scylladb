/*
 * Copyright (C) 2016-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */


#include <stdint.h>
#include <fmt/ranges.h>

#include <seastar/core/future.hh>
#include <seastar/core/future-util.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/thread.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/util/defer.hh>

#include "cql3/CqlParser.hpp"
#include "exceptions/exceptions.hh"
#include "service/raft/raft_group0_client.hh"

#undef SEASTAR_TESTING_MAIN
#include <seastar/testing/test_case.hh>
#include <seastar/testing/thread_test_case.hh>
#include <seastar/util/alloc_failure_injector.hh>
#include "test/lib/cql_test_env.hh"
#include "test/lib/cql_assertions.hh"
#include "test/lib/exception_utils.hh"

#include "auth/allow_all_authenticator.hh"
#include "auth/authenticator.hh"
#include "auth/password_authenticator.hh"
#include "auth/sasl_challenge.hh"
#include "auth/service.hh"
#include "auth/authenticated_user.hh"
#include "message/messaging_service.hh"
#include "service/qos/service_level_controller.hh"

#include "db/config.hh"
#include "utils/chunked_string.hh"
#include "utils/error_injection.hh"
#include "replica/database.hh"

BOOST_AUTO_TEST_SUITE(auth_test)

cql_test_config auth_on(bool with_authorizer = true) {
    cql_test_config cfg;
    if (with_authorizer) {
        cfg.db_config->authorizer("CassandraAuthorizer");
    }
    cfg.db_config->authenticator("PasswordAuthenticator");
    return cfg;
}

SEASTAR_TEST_CASE(test_default_authenticator) {
    co_await do_with_cql_env_thread([](cql_test_env& env) {
        auto& a = env.local_auth_service().underlying_authenticator();
        BOOST_REQUIRE(!a.require_authentication());
        BOOST_REQUIRE_EQUAL(a.qualified_java_name(), auth::allow_all_authenticator_name);
    });
}

SEASTAR_TEST_CASE(test_password_authenticator_attributes) {
    co_await do_with_cql_env_thread([](cql_test_env& env) {
        auto& a = env.local_auth_service().underlying_authenticator();
        BOOST_REQUIRE(a.require_authentication());
        BOOST_REQUIRE_EQUAL(a.qualified_java_name(), auth::password_authenticator_name);
    }, auth_on(false));
}

static future<auth::authenticated_user>
authenticate(cql_test_env& env, std::string_view username, std::string_view password) {
    auto& c = env.local_client_state();
    auto& a = env.local_auth_service().underlying_authenticator();

    return do_with(
            auth::authenticator::credentials_map{
                    {auth::authenticator::USERNAME_KEY, sstring(username)},
                    {auth::authenticator::PASSWORD_KEY, sstring(password)}},
            [&a, &c](const auto& credentials) {
        return a.authenticate(credentials).then([&c](auth::authenticated_user u) {
            c.set_login(std::move(u));
            return c.check_user_can_login().then([&c] { return *c.user(); });
        });
    });
}

SEASTAR_TEST_CASE(test_password_authenticator_operations) {
    co_await do_with_cql_env_thread([](cql_test_env& env) {
        static const sstring username("fisk");
        static const sstring password("notter");

        // check non-existing user
        BOOST_REQUIRE_THROW(authenticate(env, username, password).get(),
                exceptions::authentication_exception);

        cquery_nofail(env, format("CREATE ROLE {} WITH PASSWORD = '{}' AND LOGIN = true", username, password));

        auto user = authenticate(env, username, password).get();
        BOOST_REQUIRE(!auth::is_anonymous(user));
        BOOST_REQUIRE_EQUAL(*user.name, username);

        BOOST_REQUIRE_THROW(authenticate(env, username, "hejkotte").get(),
                exceptions::authentication_exception);

        //
        // A role must be explicitly marked as being allowed to log in.
        //

        do_with_mc(env, [&env] (auto& mc) {
            auth::authentication_options opts;
            auth::role_config_update conf;
            conf.can_login = false;
            auth::alter_role(env.local_auth_service(), username, conf, opts, mc).get();
        });
        // has to be in a separate transaction to observe results of alter role
        do_with_mc(env, [&env] (auto& mc) {
            BOOST_REQUIRE_THROW(authenticate(env, username, password).get(),
                    exceptions::authentication_exception);
        });

        // sasl
        auto& a = env.local_auth_service().underlying_authenticator();
        auto sasl = a.new_sasl_challenge();

        BOOST_REQUIRE(!sasl->is_complete());

        bytes b;
        int8_t i = 0;
        b.append(&i, 1);
        b.insert(b.end(), username.begin(), username.end());
        b.append(&i, 1);
        b.insert(b.end(), password.begin(), password.end());

        sasl->evaluate_response(b);
        BOOST_REQUIRE(sasl->is_complete());

        auto sasl_user = sasl->get_authenticated_user().get();
        BOOST_REQUIRE(!auth::is_anonymous(sasl_user));
        BOOST_REQUIRE_EQUAL(*sasl_user.name, username);

        // check deleted user
        do_with_mc(env, [&env] (auto& mc) {
            auth::drop_role(env.local_auth_service(), username, mc).get();
            BOOST_REQUIRE_THROW(authenticate(env, username, password).get(),
                    exceptions::authentication_exception);
        });
    }, auth_on(false));
}

namespace {

/// Asserts that table is protected from alterations that can brick a node.
void require_table_protected(cql_test_env& env, const char* table) {
    using exception_predicate::message_matches;
    using unauth = exceptions::unauthorized_exception;
    const auto q = [&] (const char* stmt) { return env.execute_cql(fmt::format(fmt::runtime(stmt), table)).get(); };
    const char* pattern = ".*(is protected)|(is not user-modifiable).*";
    BOOST_TEST_INFO(table);
    BOOST_REQUIRE_EXCEPTION(q("ALTER TABLE {} ALTER role TYPE blob"), unauth, message_matches(pattern));
    BOOST_REQUIRE_EXCEPTION(q("ALTER TABLE {} RENAME role TO user"), unauth, message_matches(pattern));
    BOOST_REQUIRE_EXCEPTION(q("ALTER TABLE {} DROP role"), unauth, message_matches(pattern));
    BOOST_REQUIRE_EXCEPTION(q("DROP TABLE {}"), unauth, message_matches(pattern));
}

} // anonymous namespace

SEASTAR_TEST_CASE(roles_table_is_protected) {
    co_await do_with_cql_env_thread([] (cql_test_env& env) {
        require_table_protected(env, "system.roles");
    }, auth_on());
}

SEASTAR_TEST_CASE(role_members_table_is_protected) {
    co_await do_with_cql_env_thread([] (cql_test_env& env) {
        require_table_protected(env, "system.role_members");
    }, auth_on());
}

SEASTAR_TEST_CASE(role_permissions_table_is_protected) {
    co_await do_with_cql_env_thread([] (cql_test_env& env) {
        require_table_protected(env, "system.role_permissions");
    }, auth_on());
}

SEASTAR_TEST_CASE(test_alter_with_timeouts) {
    co_await do_with_cql_env_thread([] (cql_test_env& e) {
        cquery_nofail(e, "CREATE ROLE user1 WITH PASSWORD = 'pass' AND LOGIN = true");
        cquery_nofail(e, "CREATE ROLE user2 WITH PASSWORD = 'pass' AND LOGIN = true");
        cquery_nofail(e, "CREATE ROLE user3 WITH PASSWORD = 'pass' AND LOGIN = true");
        cquery_nofail(e, "CREATE ROLE user4 WITH PASSWORD = 'pass' AND LOGIN = true");
        authenticate(e, "user1", "pass").get();

        cquery_nofail(e, "CREATE SERVICE LEVEL sl WITH timeout = 5ms");
        cquery_nofail(e, "ATTACH SERVICE LEVEL sl TO user1");

        cquery_nofail(e, "CREATE TABLE t (id int, v int, PRIMARY KEY(id, v))");
        cquery_nofail(e, "INSERT INTO t (id, v) VALUES (1, 2)");
        cquery_nofail(e, "INSERT INTO t (id, v) VALUES (2, 3)");
        cquery_nofail(e, "INSERT INTO t (id, v) VALUES (3, 4)");
        // Avoid reading from memtables, which does not check timeouts due to being too fast
        e.db().invoke_on_all([] (replica::database& db) { return db.flush_all_memtables(); }).get();

	    auto msg = cquery_nofail(e, format("SELECT timeout FROM {}", "system.service_levels_v2"));
        assert_that(msg).is_rows().with_rows({
            {to_bytes(duration_type->from_string("5ms"))},
            {{}}, // `sl:driver`
        });

        cquery_nofail(e, "ALTER SERVICE LEVEL sl WITH timeout = 35s");

	    msg = cquery_nofail(e, format("SELECT timeout FROM {} WHERE service_level = 'sl'", "system.service_levels_v2"));
        assert_that(msg).is_rows().with_rows({{
            to_bytes(duration_type->from_string("35s"))
        }});

        // Setting a timeout value of 0 makes little sense, but it's great for testing
        cquery_nofail(e, "ALTER SERVICE LEVEL sl WITH timeout = 0s");
        e.refresh_client_state().get();
        BOOST_REQUIRE_THROW(e.execute_cql("SELECT * FROM t BYPASS CACHE").get(), exceptions::read_timeout_exception);
        BOOST_REQUIRE_THROW(e.execute_cql("INSERT INTO t (id, v) VALUES (1,2)").get(), exceptions::mutation_write_timeout_exception);

        cquery_nofail(e, "ALTER SERVICE LEVEL sl WITH timeout = null");
        e.refresh_client_state().get();
        cquery_nofail(e, "SELECT * FROM t BYPASS CACHE");
        cquery_nofail(e, "INSERT INTO t (id, v) VALUES (1,2)");

        // Only valid timeout values are accepted
        BOOST_REQUIRE_THROW(e.execute_cql("ALTER SERVICE LEVEL sl WITH timeout = 'I am not a valid duration'").get(), exceptions::syntax_exception);
        BOOST_REQUIRE_THROW(e.execute_cql("ALTER SERVICE LEVEL sl WITH timeout = 5us").get(), exceptions::invalid_request_exception);
        BOOST_REQUIRE_THROW(e.execute_cql("ALTER SERVICE LEVEL sl WITH timeout = 2y6mo5d").get(), exceptions::invalid_request_exception);

        // When multiple per-role timeouts apply, the smallest value is always effective
        cquery_nofail(e, "CREATE SERVICE LEVEL sl2 WITH timeout = 2s");
        cquery_nofail(e, "CREATE SERVICE LEVEL sl3 WITH timeout = 0s");
        cquery_nofail(e, "CREATE SERVICE LEVEL sl4 WITH timeout = 3s");
        cquery_nofail(e, "ATTACH SERVICE LEVEL sl2 TO user2");
        cquery_nofail(e, "ATTACH SERVICE LEVEL sl3 TO user3");
        cquery_nofail(e, "ATTACH SERVICE LEVEL sl4 TO user4");
        cquery_nofail(e, "ALTER SERVICE LEVEL sl WITH timeout = 5s");
        // The roles are granted as follows:
         //  user4  user3
        //      \ /
        //      user2
        //      /
        //    user1
        //
        // which means that user1 should inherit timeouts from all other users
        cquery_nofail(e, "GRANT user2 TO user1"); 
        cquery_nofail(e, "GRANT user3 TO user2");
        cquery_nofail(e, "GRANT user4 TO user2");
        e.refresh_client_state().get();
        // Avoid reading from memtables, which does not check timeouts due to being too fast
        e.db().invoke_on_all([] (replica::database& db) { return db.flush_all_memtables(); }).get();
        // For user1, operations should time out
        BOOST_REQUIRE_THROW(e.execute_cql("SELECT * FROM t where id = 1 BYPASS CACHE").get(), exceptions::read_timeout_exception);
        BOOST_REQUIRE_THROW(e.execute_cql("SELECT * FROM t BYPASS CACHE").get(), exceptions::read_timeout_exception);
        BOOST_REQUIRE_THROW(e.execute_cql("INSERT INTO t (id, v) VALUES (1,2)").get(), exceptions::mutation_write_timeout_exception);
        // after switching to user2, same thing should be observed
        authenticate(e, "user2", "pass").get();
        e.refresh_client_state().get();
        BOOST_REQUIRE_THROW(e.execute_cql("SELECT * FROM t where id = 1 BYPASS CACHE").get(), exceptions::read_timeout_exception);
        BOOST_REQUIRE_THROW(e.execute_cql("SELECT * FROM t BYPASS CACHE").get(), exceptions::read_timeout_exception);
        BOOST_REQUIRE_THROW(e.execute_cql("INSERT INTO t (id, v) VALUES (1,2)").get(), exceptions::mutation_write_timeout_exception);
        // after switching to user3, same thing should be observed
        authenticate(e, "user3", "pass").get();
        e.refresh_client_state().get();
        BOOST_REQUIRE_THROW(e.execute_cql("SELECT * FROM t where id = 1 BYPASS CACHE").get(), exceptions::read_timeout_exception);
        BOOST_REQUIRE_THROW(e.execute_cql("SELECT * FROM t BYPASS CACHE").get(), exceptions::read_timeout_exception);
        BOOST_REQUIRE_THROW(e.execute_cql("INSERT INTO t (id, v) VALUES (1,2)").get(), exceptions::mutation_write_timeout_exception);
        // after switching to user4, everything should work fine
        authenticate(e, "user4", "pass").get();
        e.refresh_client_state().get();
        cquery_nofail(e, "SELECT * FROM t where id = 1 BYPASS CACHE");
        cquery_nofail(e, "SELECT * FROM t BYPASS CACHE");
        cquery_nofail(e, "INSERT INTO t (id, v) VALUES (1,2)");
    }, auth_on(false));
}

SEASTAR_TEST_CASE(test_alter_with_workload_type) {
    co_await do_with_cql_env_thread([] (cql_test_env& e) {
        cquery_nofail(e, "CREATE ROLE user1 WITH PASSWORD = 'pass' AND LOGIN = true");
        cquery_nofail(e, "CREATE ROLE user2 WITH PASSWORD = 'pass' AND LOGIN = true");
        cquery_nofail(e, "CREATE ROLE user3 WITH PASSWORD = 'pass' AND LOGIN = true");
        cquery_nofail(e, "CREATE ROLE user4 WITH PASSWORD = 'pass' AND LOGIN = true");
        authenticate(e, "user1", "pass").get();

        cquery_nofail(e, "CREATE SERVICE LEVEL sl");
        cquery_nofail(e, "ATTACH SERVICE LEVEL sl TO user1");

	    auto msg = cquery_nofail(e, format("SELECT workload_type FROM {}", "system.service_levels_v2"));
        assert_that(msg).is_rows().with_rows({
            {{}},
            {"batch"}, // `sl:driver`
        });

        e.refresh_client_state().get();
        // Default workload type is `unspecified`
        BOOST_REQUIRE_EQUAL(e.local_client_state().get_workload_type(), service::client_state::workload_type::unspecified);

        // When multiple per-role timeouts apply, the smallest value is always effective
        cquery_nofail(e, "CREATE SERVICE LEVEL sl2 WITH workload_type = null");
        cquery_nofail(e, "CREATE SERVICE LEVEL sl3 WITH workload_type = 'batch'");
        cquery_nofail(e, "CREATE SERVICE LEVEL sl4 WITH workload_type = 'interactive'");
        cquery_nofail(e, "ATTACH SERVICE LEVEL sl2 TO user2");
        cquery_nofail(e, "ATTACH SERVICE LEVEL sl3 TO user3");
        cquery_nofail(e, "ATTACH SERVICE LEVEL sl4 TO user4");
        cquery_nofail(e, "ALTER SERVICE LEVEL sl WITH workload_type = 'interactive'");
        // The roles are granted as follows:
         //  user4  user3
        //      \ /
        //      user2
        //      /
        //    user1
        //
        // which means that user1 should inherit workload types from all other users
        cquery_nofail(e, "GRANT user2 TO user1"); 
        cquery_nofail(e, "GRANT user3 TO user2");
        cquery_nofail(e, "GRANT user4 TO user2");
        e.refresh_client_state().get();
        // For user1, the effective workload type should be batch
        BOOST_REQUIRE_EQUAL(e.local_client_state().get_workload_type(), service::client_state::workload_type::batch);
        // after switching to user2, still batch
        authenticate(e, "user2", "pass").get();
        e.refresh_client_state().get();
        BOOST_REQUIRE_EQUAL(e.local_client_state().get_workload_type(), service::client_state::workload_type::batch);
        // after switching to user3, batch again
        authenticate(e, "user3", "pass").get();
        e.refresh_client_state().get();
        BOOST_REQUIRE_EQUAL(e.local_client_state().get_workload_type(), service::client_state::workload_type::batch);
        // after switching to user4, the workload is interactive
        authenticate(e, "user4", "pass").get();
        e.refresh_client_state().get();
        BOOST_REQUIRE_EQUAL(e.local_client_state().get_workload_type(), service::client_state::workload_type::interactive);
    }, auth_on(false));
}

SEASTAR_TEST_CASE(test_try_to_create_role_with_hashed_password_and_password) {
    co_await do_with_cql_env_thread([] (cql_test_env& env) {
        BOOST_REQUIRE_THROW(
            env.execute_cql("CREATE ROLE jane WITH HASHED PASSWORD = 'something' AND PASSWORD = 'something'").get(),
            exceptions::syntax_exception);
    }, auth_on(false));
}

SEASTAR_TEST_CASE(test_try_to_create_role_with_password_and_hashed_password) {
    co_await do_with_cql_env_thread([] (cql_test_env& env) {
        BOOST_REQUIRE_THROW(
            env.execute_cql("CREATE ROLE jane WITH PASSWORD = 'something' AND HASHED PASSWORD = 'something'").get(),
            exceptions::syntax_exception);
    }, auth_on(false));
}

SEASTAR_TEST_CASE(test_try_create_role_with_hashed_password_as_anonymous_user) {
    co_await do_with_cql_env_thread([] (cql_test_env& env) {
        env.local_client_state().set_login(auth::anonymous_user());
        env.refresh_client_state().get();
        BOOST_REQUIRE(auth::is_anonymous(*env.local_client_state().user()));
        BOOST_REQUIRE_THROW(env.execute_cql("CREATE ROLE my_new_role WITH HASHED PASSWORD = 'myhash'").get(), exceptions::unauthorized_exception);
    }, auth_on(true));
}

SEASTAR_TEST_CASE(test_create_roles_with_hashed_password_and_log_in) {
    // This test ensures that Scylla allows for creating roles with hashed passwords
    // following the format of one of the supported algorithms, as well as logging in
    // as that role is performed successfully.
    co_await do_with_cql_env_thread([] (cql_test_env& env) {
        // Pairs of form (password, hashed password).
        constexpr std::pair<std::string_view, std::string_view> passwords[] = {
            // bcrypt's.
            {"myPassword", "$2a$05$ae4qyC7lYe47n8K2f/fgKuW/TCRCCpEvcYrA4Dl14VYJAjAEz3tli"},
            {"myPassword", "$2b$05$ae4qyC7lYe47n8K2f/fgKuW/TCRCCpEvcYrA4Dl14VYJAjAEz3tli"},
            {"myPassword", "$2x$05$ae4qyC7lYe47n8K2f/fgKuW/TCRCCpEvcYrA4Dl14VYJAjAEz3tli"},
            {"myPassword", "$2y$05$ae4qyC7lYe47n8K2f/fgKuW/TCRCCpEvcYrA4Dl14VYJAjAEz3tli"},
            // sha512.
            {"myPassword", "$6$pffOF1SkGYpLPe7h$tsYwSqUvbzh2O79dtMNadUsYawCrHMfK06XWFh3vJIMwqaVsaiFsubB2a7uZshDVpJWhTCnGWGKsy3fAteFw9/"},
            // sha256.
            {"myPassword", "$5$AKS.nD1e18H.7gu9$IWy7QB0K.qoYkrWmFn6rZ4BO6Y.FWdCchrFg3beXfx8"},
            // md5.
            {"myPassword", "$1$rVcnG0Et$qAhrrNev1JVV9Zu5qhnry1"}
        };
        for (auto [pwd, hash] : passwords) {
            env.execute_cql(seastar::format("CREATE ROLE r WITH HASHED PASSWORD = '{}' AND LOGIN = true", hash)).get();
            // First, try to log in using an incorrect password.
            BOOST_REQUIRE_EXCEPTION(authenticate(env, "r", "notThePassword").get(), exceptions::authentication_exception,
                    exception_predicate::message_equals("Username and/or password are incorrect"));
            // Now use the correct one.
            authenticate(env, "r", pwd).get();

            // We need to log in as a superuser to be able to drop the role.
            authenticate(env, "cassandra", "cassandra").get();
            env.execute_cql("DROP ROLE r").get();
        }
    }, auth_on(true));
}

SEASTAR_TEST_CASE(test_try_login_after_creating_roles_with_hashed_password) {
    co_await do_with_cql_env_thread([] (cql_test_env& env) {
        // Note: crypt(5) specifies:
        //
        //    "Hashed passphrases are always entirely printable ASCII, and do not contain any whitespace
        //     or the characters `:`, `;`, `*`, `!`, or `\`.   (These  characters  are
        //     used as delimiters and special markers in the passwd(5) and shadow(5) files.)"

        env.execute_cql("CREATE ROLE invalid_role WITH HASHED PASSWORD = ';' AND LOGIN = true").get();
        env.execute_cql("CREATE ROLE valid_role WITH HASHED PASSWORD = 'hashed_password' AND LOGIN = true").get();
        BOOST_REQUIRE_EXCEPTION(authenticate(env, "invalid_role", "pwd").get(), exceptions::authentication_exception,
                exception_predicate::message_equals("Could not verify password"));
        BOOST_REQUIRE_EXCEPTION(authenticate(env, "valid_role", "pwd").get(), exceptions::authentication_exception,
                exception_predicate::message_equals("Username and/or password are incorrect"));
    }, auth_on(true));
}

SEASTAR_TEST_CASE(test_try_describe_schema_with_internals_and_passwords_as_anonymous_user) {
    co_await do_with_cql_env_thread([] (cql_test_env& env) {
        env.local_client_state().set_login(auth::anonymous_user());
        env.refresh_client_state().get();
        BOOST_REQUIRE(auth::is_anonymous(*env.local_client_state().user()));
        BOOST_REQUIRE_EXCEPTION(env.execute_cql("DESC SCHEMA WITH INTERNALS AND PASSWORDS").get(), exceptions::unauthorized_exception,
                exception_predicate::message_equals("DESCRIBE SCHEMA WITH INTERNALS AND PASSWORDS can only be issued by a superuser"));
    }, auth_on(true));
}

// Reproduces https://scylladb.atlassian.net/browse/SCYLLADB-6439: the warning
// about a group0 guard conflict quoted the statement as is, so a role
// statement put its password, or hashed password, in the log.
SEASTAR_TEST_CASE(test_guard_conflict_warning_masks_passwords) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    std::cerr << "Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n";
    co_return;
#else
    co_await do_with_cql_env_thread([] (cql_test_env& env) {
        std::ostringstream captured;
        seastar::logger::set_ostream(captured);
        auto restore_ostream = defer([] noexcept {
            seastar::logger::set_ostream(std::cerr);
        });

        // Runs `query` so that its first attempt hits a guard conflict and its
        // retry succeeds, and returns what was logged meanwhile.
        auto execute_with_guard_conflict = [&] (const sstring& query) {
            captured.str("");
            utils::get_local_injector().enable("execute_with_guard_concurrent_modification", true /*one_shot*/);
            env.execute_cql(query).get();
            auto log_output = captured.str();
            BOOST_REQUIRE(log_output.find("due to guard conflict") != std::string::npos);
            return log_output;
        };

        auto log_output = execute_with_guard_conflict("CREATE ROLE r WITH PASSWORD = 'Secret!@#$' AND LOGIN = true");
        BOOST_REQUIRE(log_output.find("Secret!@#$") == std::string::npos);
        BOOST_REQUIRE(log_output.find("\"CREATE ROLE r WITH PASSWORD = '***' AND LOGIN = true\"") != std::string::npos);

        log_output = execute_with_guard_conflict("ALTER ROLE r WITH PASSWORD = 'Secret^%$#@!'");
        BOOST_REQUIRE(log_output.find("Secret^%$#@!") == std::string::npos);
        BOOST_REQUIRE(log_output.find("\"ALTER ROLE r WITH PASSWORD = '***'\"") != std::string::npos);

        const sstring hash = "$2a$05$ae4qyC7lYe47n8K2f/fgKuW/TCRCCpEvcYrA4Dl14VYJAjAEz3tli";
        log_output = execute_with_guard_conflict(format("CREATE ROLE h WITH HASHED PASSWORD = '{}'", hash));
        BOOST_REQUIRE(log_output.find(hash) == std::string::npos);
        BOOST_REQUIRE(log_output.find("\"CREATE ROLE h WITH HASHED PASSWORD = '***'\"") != std::string::npos);

        // A quote in a password is doubled in the statement, and pg-style $$
        // quotes hold a password as is.
        log_output = execute_with_guard_conflict("CREATE ROLE q WITH PASSWORD = 'it''s'");
        BOOST_REQUIRE(log_output.find("it'") == std::string::npos);
        BOOST_REQUIRE(log_output.find("\"CREATE ROLE q WITH PASSWORD = '***'\"") != std::string::npos);

        log_output = execute_with_guard_conflict("ALTER ROLE q WITH PASSWORD = $$se$cret$$");
        BOOST_REQUIRE(log_output.find("se$cret") == std::string::npos);
        BOOST_REQUIRE(log_output.find("\"ALTER ROLE q WITH PASSWORD = '***'\"") != std::string::npos);
    }, auth_on(true));
#endif
}

// Reproducer for SCYLLADB-7064: once a service level's RPC tenant existed, get_rpc_client_idx()
// returned the index of the tenant's statement connection for MUTATION_DONE and MAPREDUCE_REQUEST too.
SEASTAR_TEST_CASE(test_service_level_tenant_uses_ack_and_mapreduce_connections) {
    using netw::messaging_verb;
    // One verb for each per-tenant connection, in connection order: statement, statement-ack, mapreduce.
    static const std::array<messaging_verb, 3> verb_per_tenant_connection = {
        messaging_verb::MUTATION, messaging_verb::MUTATION_DONE, messaging_verb::MAPREDUCE_REQUEST,
    };
    return do_with_cql_env_thread([] (cql_test_env& env) {
        auto& messaging = env.get_messaging_service().local();
        auto& sl_controller = env.service_level_controller_service().local();
        // The first get_rpc_client_idx() call creates the tenant. Later calls find the tenant
        // in _dynamic_tenants_to_client_idx. Both paths must return the same index for a verb.
        auto create_and_check_service_level = [&] (const sstring& service_level, messaging_verb tenant_creating_verb) {
            cquery_nofail(env, fmt::format("CREATE SERVICE LEVEL {}", service_level));
            const auto tenant_statement_idx = with_scheduling_group(sl_controller.get_scheduling_group(service_level), [&] {
                const sstring* active_service_level = sl_controller.active_service_level_name();
                BOOST_REQUIRE(active_service_level);
                BOOST_REQUIRE_EQUAL(*active_service_level, service_level);
                const auto creating_call_idx = messaging.get_rpc_client_idx(tenant_creating_verb);
                const auto statement_idx = messaging.get_rpc_client_idx(messaging_verb::MUTATION);
                for (size_t offset = 0; offset < verb_per_tenant_connection.size(); ++offset) {
                    BOOST_TEST_INFO("service level " << service_level << ", connection offset " << offset);
                    BOOST_REQUIRE_EQUAL(messaging.get_rpc_client_idx(verb_per_tenant_connection[offset]), statement_idx + offset);
                }
                BOOST_REQUIRE_EQUAL(creating_call_idx, messaging.get_rpc_client_idx(tenant_creating_verb));
                return statement_idx;
            }).get();
            // The test thread runs outside the service level's scheduling group, so MUTATION must map to a different connection.
            BOOST_REQUIRE_NE(messaging.get_rpc_client_idx(messaging_verb::MUTATION), tenant_statement_idx);
        };
        create_and_check_service_level("sl_statement_first", messaging_verb::MUTATION);
        create_and_check_service_level("sl_ack_first", messaging_verb::MUTATION_DONE);
    });
}

// Reproduces SCYLLADB-7781.
BOOST_AUTO_TEST_CASE(test_plain_sasl_token) {
    using namespace std::string_view_literals;
    std::string_view password;
    auth::plain_sasl_challenge challenge([&password] (std::string_view, std::string_view p) {
        password = p;
        return make_ready_future<auth::authenticated_user>(auth::anonymous_user());
    });
    for (auto token : {"\0user\0pass"sv, "authz\0user\0pass"sv, "\0user\0pass\0"sv}) {
        challenge.evaluate_response(to_bytes_view(token));
        BOOST_REQUIRE(challenge.is_complete());
        BOOST_REQUIRE_EQUAL(challenge.get_username(), "user");
        challenge.get_authenticated_user().get();
        BOOST_REQUIRE_EQUAL(password, "pass");
    }
    // A password with a NUL would be hashed only up to it.
    for (auto token : {"\0user\0pass\0junk"sv, "\0user\0\0\0"sv, "\0user\0"sv}) {
        BOOST_REQUIRE_THROW(challenge.evaluate_response(to_bytes_view(token)), exceptions::authentication_exception);
        BOOST_REQUIRE(!challenge.is_complete());
        BOOST_REQUIRE_EQUAL(challenge.get_username(), "user");
    }
    // The first NUL is missing, so the password is where the user name should be.
    for (auto token : {"user\0pass\0"sv, "user\0pass\0\0\0"sv}) {
        BOOST_REQUIRE_THROW(challenge.evaluate_response(to_bytes_view(token)), exceptions::authentication_exception);
        BOOST_REQUIRE_EQUAL(challenge.get_username(), "");
    }
}

#ifdef SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION
// The audit calls get_username() after any failure, and must not hide its error.
SEASTAR_THREAD_TEST_CASE(test_plain_sasl_username_after_bad_alloc) {
    // Too long for the small string optimization, so copying the user name allocates.
    const auto token = sstring(1, '\0') + sstring(100, 'u') + sstring("\0pass", 5);
    auth::plain_sasl_challenge challenge([] (std::string_view, std::string_view) {
        return make_ready_future<auth::authenticated_user>(auth::anonymous_user());
    });
    auto& injector = seastar::memory::local_failure_injector();
    injector.fail_after(0);
    BOOST_REQUIRE_THROW(challenge.evaluate_response(to_bytes_view(std::string_view(token))), std::bad_alloc);
    injector.cancel();
    BOOST_REQUIRE_EQUAL(challenge.get_username(), "");
}
#endif

BOOST_AUTO_TEST_SUITE_END()
