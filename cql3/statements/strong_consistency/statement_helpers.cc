/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "statement_helpers.hh"

#include "db/cluster_config_registry.hh"
#include "exceptions/exceptions.hh"
#include "transport/messages/result_message_base.hh"
#include "cql3/query_options.hh"
#include "cql3/query_processor.hh"
#include "replica/database.hh"
#include "service/query_state.hh"
#include "locator/tablet_replication_strategy.hh"
#include "service/strong_consistency/coordinator.hh"
#include "utils/error_injection.hh"

namespace cql3::statements::strong_consistency {
future<::shared_ptr<cql_transport::messages::result_message>> redirect_statement(query_processor& qp,
        const query_options& options,
        const locator::tablet_replica& target,
        db::timeout_clock::time_point timeout,
        bool is_write,
        service::strong_consistency::stats& stats,
        locator::host_id_or_exception_callback on_forwarding_finished)
{
    auto&& func_values_cache = const_cast<cql3::query_options&>(options).take_cached_pk_function_calls();
    const auto my_host_id = qp.db().real_database().get_token_metadata().get_topology().my_host_id();
    if (target.host != my_host_id) {
        ++(is_write ? stats.write_node_bounces : stats.read_node_bounces);
        co_return qp.bounce_to_node(target, std::move(func_values_cache), timeout, is_write, options.get_consistency(), std::move(on_forwarding_finished));
    }
    ++(is_write ? stats.write_shard_bounces : stats.read_shard_bounces);
    co_await utils::get_local_injector().inject("sc_wait_before_bounce_to_shard", utils::wait_for_message(std::chrono::seconds(60)));
    co_return qp.bounce_to_shard(target.shard, std::move(func_values_cache), true, timeout);
}

db::timeout_clock::time_point request_deadline(const query_options& options, db::timeout_clock::duration timeout) {
    const auto deadline = db::timeout_clock::now() + timeout;
    return std::min(deadline, options.get_deadline().value_or(deadline));
}

bool is_strongly_consistent(data_dictionary::database db, std::string_view ks_name) {
    const auto* tablet_aware_rs = db.find_keyspace(ks_name).get_replication_strategy().maybe_as_tablet_aware();
    return tablet_aware_rs && data_dictionary::is_strongly_consistent(tablet_aware_rs->get_consistency());
}

void validate_write_consistency_level(const db::consistency_level& cl) {
    if (cl != db::consistency_level::QUORUM && cl != db::consistency_level::LOCAL_QUORUM) {
        throw exceptions::invalid_request_exception("Strongly consistent writes must use QUORUM/LOCAL_QUORUM consistency level");
    }
}

void validate_no_protocol_timestamp(const query_options& options) {
    if (options.get_specific_options().timestamp != api::missing_timestamp) {
        throw exceptions::invalid_request_exception("Strongly consistent queries don't support user-provided timestamps, "
                "including the client-side timestamps a driver sends on its own");
    }
}

std::optional<locator::tablet_version_block> tablet_version_block_for(const service::query_state& qs,
        const query_options& options, bool may_use_token_aware_routing) {
    return may_use_token_aware_routing
            && qs.get_client_state().is_protocol_extension_set(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V2_EXPERIMENTAL)
            ? options.get_tablet_version_block()
            : std::nullopt;
}

void reject_auto_repair_options_for_strong_consistency(const property_definitions& props) {
    for (const auto name : {db::cluster_config_registry::option_name::auto_repair_enabled,
            db::cluster_config_registry::option_name::auto_repair_threshold_in_seconds}) {
        const sstring property(name);
        if (props.has_property(property) && !props.is_null_keyword(property)) {
            throw exceptions::configuration_exception(seastar::format(
                    "Property '{}' is not supported in strongly consistent keyspaces: repair doesn't apply to them", name));
        }
    }
}

}
