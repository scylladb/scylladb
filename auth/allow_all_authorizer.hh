/*
 * Copyright (C) 2017-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "auth/authorizer.hh"
#include "auth/resource.hh"
#include "auth/role_or_anonymous.hh"
#include <seastar/core/future.hh>

namespace cql3 {
class query_processor;
}

namespace service {
class migration_manager;
class raft_group0_client;
}

namespace auth {

extern const std::string_view allow_all_authorizer_name;

class allow_all_authorizer final  : public authorizer {
public:
    allow_all_authorizer(cql3::query_processor&) {
    }

    virtual future<> start() override {
        return make_ready_future<>();
    }

    virtual future<> stop() override {
        return make_ready_future<>();
    }

    virtual std::string_view qualified_java_name() const override {
        return allow_all_authorizer_name;
    }

    // CONFIGURE on the cluster and its topology is not handed out: those scopes stay with
    // superusers, who are not asked here. client_state::check_has_config_permission() opens
    // them when the authenticator does not require authentication.
    virtual future<permission_set> authorize(const role_or_anonymous&, const resource& r) const override {
        if (r.kind() == resource_kind::cluster) {
            return make_ready_future<permission_set>(permissions::ALL);
        }
        return make_ready_future<permission_set>(permissions::ALL_AND_CONFIGURE);
    }

    virtual future<> grant(std::string_view, permission_set, const resource&, ::service::group0_batch&) override {
        return make_exception_future<>(
                unsupported_authorization_operation("GRANT operation is not supported by AllowAllAuthorizer"));
    }

    virtual future<> revoke(std::string_view, permission_set, const resource&, ::service::group0_batch&) override {
        return make_exception_future<>(
                unsupported_authorization_operation("REVOKE operation is not supported by AllowAllAuthorizer"));
    }

    virtual future<std::vector<permission_details>> list_all() const override {
        return make_exception_future<std::vector<permission_details>>(
                unsupported_authorization_operation(
                        "LIST PERMISSIONS operation is not supported by AllowAllAuthorizer"));
    }

    virtual future<> revoke_all(std::string_view, ::service::group0_batch&) override {
        return make_ready_future();
    }

    virtual future<> revoke_all(const resource&, ::service::group0_batch&) override {
        return make_ready_future();
    }

    virtual const resource_set& protected_resources() const override {
        static const resource_set resources;
        return resources;
    }
};

}
