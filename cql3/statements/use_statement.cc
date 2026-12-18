/*
 * Copyright (C) 2015-present ScyllaDB
 *
 * Modified by ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

#include "cql3/statements/use_statement.hh"

#include <seastar/core/abort_on_expiry.hh>
#include <seastar/coroutine/as_future.hh>

#include "cql3/statements/raw/use_statement.hh"
#include "cql3/query_processor.hh"
#include "transport/messages/result_message.hh"
#include "service/query_state.hh"
#include "service/raft/raft_group0_client.hh"
#include "db/timeout_clock.hh"

namespace cql3 {

namespace statements {

static logging::logger logger("use_statement");

use_statement::use_statement(sstring keyspace)
        : cql_statement(&timeout_config::other_timeout)
        , _keyspace(keyspace)
{
}

uint32_t use_statement::get_bound_terms() const
{
    return 0;
}

namespace raw {

use_statement::use_statement(sstring keyspace)
    : _keyspace(keyspace)
{
}

std::unique_ptr<prepared_statement> use_statement::prepare(data_dictionary::database db, cql_stats& stats, const cql_config& cfg)
{
    return std::make_unique<prepared_statement>(audit_info(), ::make_shared<cql3::statements::use_statement>(_keyspace));
}

audit::statement_category use_statement::category() const {
    // It's not obvious why USE is a DML but that's how Origin classifies it.
    return audit::statement_category::DML;
}

}

bool use_statement::depends_on(std::string_view ks_name, std::optional<std::string_view> cf_name) const
{
    return false;
}

future<> use_statement::check_access(query_processor& qp, const service::client_state& state) const
{
    state.validate_login();
    return make_ready_future<>();
}

future<::shared_ptr<cql_transport::messages::result_message>>
use_statement::execute(query_processor& qp, service::query_state& state, const query_options& options, std::optional<service::group0_guard> guard) const {
    auto& client_state = state.get_client_state();
    // Like set_keyspace(), check the keyspace only for a logged-in user.
    if (client_state.user() && !qp.db().has_keyspace(_keyspace)) {
        // This node can lag behind the group0 change that created the keyspace.
        // When the barrier fails, set_keyspace() reports the missing keyspace as before.
        abort_on_expiry aoe(db::timeout_clock::now() + client_state.get_timeout_config().*get_timeout_config_selector());
        auto barrier = co_await coroutine::as_future(qp.group0_read_barrier(aoe.abort_source()));
        if (barrier.failed()) {
            logger.debug("USE {}: group0 read barrier failed: {}", _keyspace, barrier.get_exception());
        }
    }
    client_state.set_keyspace(qp.db().real_database(), _keyspace);
    co_return ::make_shared<cql_transport::messages::result_message::set_keyspace>(_keyspace);
}

}

}
