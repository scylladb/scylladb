/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "cql3/statements/strong_consistency/modification_executor.hh"
#include "cql3/statements/strong_consistency/batch_executor.hh"

#include "cql3/query_processor.hh"
#include "cql3/statements/modification_statement.hh"
#include "cql3/statements/strong_consistency/statement_helpers.hh"
#include "db/consistency_level_type.hh"
#include "db/timeout_clock.hh"
#include "exceptions/exceptions.hh"
#include "service/strong_consistency/coordinator.hh"
#include "transport/messages/result_message.hh"
#include "utils/error_injection.hh"

namespace cql3::statements::strong_consistency {

static logging::logger logger("sc_modification_statement");

using result_message = cql_transport::messages::result_message;

mutation get_mutation(const modification_statement& stmt, const query_options& options,
        api::timestamp_type ts, const modification_spec& spec) {
    const auto prefetch_data = update_parameters::prefetch_data(stmt.s);
    const auto ttl = stmt.get_time_to_live(options);
    // Tombstone GC compares the deletion time with the promoted seal, a write timestamp,
    // so both must come from the leader's write clock, not its wall clock.
    const auto deletion_time = gc_clock::time_point(std::chrono::duration_cast<gc_clock::duration>(std::chrono::microseconds(ts)));
    const auto params = update_parameters(stmt.s, options, ts, ttl, prefetch_data, deletion_time);
    auto muts = stmt.apply_updates(spec, params);
    if (muts.size() != 1) {
        on_internal_error(logger, ::format("statement '{}' has unexpected number of mutations {}",
            stmt.raw_cql_statement.linearize(), muts.size()));
    }
    return std::move(*muts.begin());
}

future<::shared_ptr<result_message>>
modification_executor::commit(const modification_statement& stmt, query_processor& qp, service::query_state& qs,
        const query_options& options) const {
    validate_write_consistency_level(options.get_consistency());
    stmt.validate_primary_key(options);

    auto timeout = request_deadline(options, stmt.get_timeout(qs.get_client_state(), options));
    const modification_spec spec(stmt, options);
    if (spec.keys.size() != 1 || !query::is_single_partition(spec.keys[0])) {
        throw exceptions::invalid_request_exception("Strongly consistent queries can only target a single partition");
    }

    auto [coordinator, holder] = qp.acquire_strongly_consistent_coordinator();
    const auto token = spec.keys[0].start()->value().token();

    auto mutate_result = co_await coordinator.get().mutate(stmt.s,
        token,
        options.get_consistency(),
        [&](api::timestamp_type ts) {
            return get_mutation(stmt, options, ts, spec);
        }, qs.get_trace_state(), timeout, qs.get_client_state().get_abort_source(), tablet_version_block_for(qs, options, stmt.may_use_token_aware_routing()));

    using namespace service::strong_consistency;
    if (auto* redirect = get_if<need_redirect>(&mutate_result)) {
        bool is_write = true;
        co_return co_await redirect_statement(qp, options, redirect->target, timeout, is_write, redirect->required_replicas,
                coordinator.get().get_stats(), std::move(redirect->on_forwarding_finished));
    }
    utils::get_local_injector().inject("sc_modification_statement_timeout", [&] {
        throw exceptions::mutation_write_timeout_exception{"", "", options.get_consistency(), 0, 0, db::write_type::SIMPLE};
    });

    auto result = seastar::make_shared<result_message::void_message>();
    if (auto& routing_info = get<coordinator::mutate_result>(mutate_result).routing_info) {
        result->add_tablet_info_v2(std::move(*routing_info));
    }
    co_return std::move(result);
}

const cql3::statements::batch_executor& modification_executor::for_batch() const {
    return batch_executor::instance();
}

const modification_executor& modification_executor::instance() {
    static const modification_executor the_instance;
    return the_instance;
}

}
