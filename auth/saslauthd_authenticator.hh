/*
 * Copyright (C) 2020-present ScyllaDB
 *
 * Modified by ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <chrono>

#include <seastar/core/abort_source.hh>

#include "auth/authenticator.hh"
#include "auth/cache.hh"

namespace cql3 {
class query_processor;
}

namespace service {
class migration_manager;
class raft_group0_client;
}

namespace auth {

struct config;

/// Delegates authentication to saslauthd.  When this class is asked to authenticate, it passes the credentials
/// to saslauthd, gets its response, and allows or denies authentication based on that response.
class saslauthd_authenticator : public authenticator {
    sstring _socket_path; ///< Path to the domain socket on which saslauthd is listening.
    seastar::abort_source& _as; ///< Aborted when the process begins to stop.
public:
    saslauthd_authenticator(cql3::query_processor&, ::service::raft_group0_client&, ::service::migration_manager&, cache&, const config&);

    future<> start() override;

    future<> stop() override;

    std::string_view qualified_java_name() const override;

    bool require_authentication() const override;

    authentication_option_set supported_options() const override;

    authentication_option_set alterable_options() const override;

    future<authenticated_user> authenticate(const credentials_map& credentials) const override;

    future<> create(std::string_view role_name, const authentication_options& options, ::service::group0_batch& mc) override;

    future<> alter(std::string_view role_name, const authentication_options& options, ::service::group0_batch& mc) override;

    future<> drop(std::string_view role_name, ::service::group0_batch& mc) override;

    future<custom_options> query_custom_options(std::string_view role_name) const override;

    const resource_set& protected_resources() const override;

    ::shared_ptr<sasl_challenge> new_sasl_challenge() const override;

    virtual future<> ensure_superuser_is_created() const override {
        return make_ready_future<>();
    }
};

/// A set of four credential strings that saslauthd expects.
struct saslauthd_credentials {
    sstring username, password, service, realm;
};

/// PAM or a remote directory behind saslauthd can take many seconds, so this only bounds a saslauthd that is stuck.
/// It equals the default time that shutdown gives to requests (request_timeout_on_shutdown_in_seconds).
constexpr std::chrono::milliseconds default_saslauthd_timeout = std::chrono::seconds(30);

/// Fails with authentication_exception if saslauthd doesn't complete its answer within \p timeout, and with
/// overloaded_exception if \p as is aborted first.
future<bool> authenticate_with_saslauthd(sstring saslauthd_socket_path, const saslauthd_credentials& creds,
        std::chrono::milliseconds timeout = default_saslauthd_timeout, seastar::abort_source* as = nullptr);

}

