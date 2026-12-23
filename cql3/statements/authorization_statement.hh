/*
 * Copyright 2016-present ScyllaDB
 *
 * Modified by ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

#pragma once

#include "cql3/cql_statement.hh"
#include "raw/parsed_statement.hh"

namespace auth {
class resource;
}

namespace cql3 {

namespace statements {

class authorization_statement : public raw::parsed_statement, public cql_statement {
public:
    authorization_statement() : cql_statement(&timeout_config::other_timeout) {}

    uint32_t get_bound_terms() const override;

    bool depends_on(std::string_view ks_name, std::optional<std::string_view> cf_name) const override;

    // Manages permissions, not user data.
    bool should_reclassify_control_connection() const override {
        return false;
    }

    future<> check_access(query_processor& qp, const service::client_state& state) const override;

    // Called at prepare time: the prepared statement is shared, so execution must not choose the keyspace.
    virtual void prepare_keyspace(const service::client_state&) {}

protected:
    static void qualify_table_resource(auth::resource&, const service::client_state&);
    static void maybe_correct_resource(auth::resource&, query_processor&);
    virtual audit::statement_category category() const override;
    virtual audit::audit_info_ptr audit_info() const override {
        return audit::create_audit_info(category(), sstring(), sstring());
    }
};

class authorization_altering_statement : public authorization_statement {
public:
    virtual bool needs_guard(query_processor& qp, service::query_state& state) const override;
};

}

}
