/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "select_statement.hh"

#include "db/consistency_level_type.hh"
#include "query/query-request.hh"
#include "cql3/query_processor.hh"
#include "replica/database.hh"
#include "service/storage_proxy.hh"
#include "service/strong_consistency/coordinator.hh"
#include "cql3/statements/strong_consistency/statement_helpers.hh"

namespace cql3::statements::strong_consistency {

using result_message = cql_transport::messages::result_message;

static void validate_read_consistency_level(const db::consistency_level& cl) {
    switch (cl) {
    case db::consistency_level::QUORUM:
    case db::consistency_level::LOCAL_QUORUM:
    case db::consistency_level::ONE:
    case db::consistency_level::LOCAL_ONE:
        return;
    default:
        throw exceptions::invalid_request_exception("Strongly consistent reads must use QUORUM/LOCAL_QUORUM or ONE/LOCAL_ONE consistency level");
    }
}

// Whether the coordinator filter can drop single rows of the partition. The replica can't
// filter: it returns the rows of the clustering slice, and process_results() filters them.
// A restriction on a regular column can drop any row. So can a clustering restriction the
// slice can't express, such as `c2 = 1` without a restriction on `c1`. The slice applies the
// other clustering restrictions, `(c1, c2) > (1, 2)` included, so they drop no rows. A
// restriction on a static column keeps or drops the whole partition.
bool select_statement::filters_rows(const restrictions::select_restrictions& restrictions) {
    const bool filters_regular_columns = std::ranges::any_of(restrictions.get_non_pk_restriction() | std::views::keys,
            [] (const column_definition* col) { return col->is_regular(); });
    return restrictions.need_filtering()
            && (filters_regular_columns || restrictions.ck_restrictions_need_filtering());
}

future<::shared_ptr<result_message>> select_statement::do_execute(query_processor& qp,
        service::query_state& state, 
        const query_options& options) const
{
    validate_read_consistency_level(options.get_consistency());

    const auto key_ranges = _restrictions->get_partition_key_ranges(options);
    if (key_ranges.size() != 1 || !query::is_single_partition(key_ranges[0])) {
        throw exceptions::invalid_request_exception("Strongly consistent queries can only target a single partition");
    }
    const auto now = gc_clock::now();
    auto slice = make_partition_slice(options);
    // The read is not paged, so its result is bounded like an unpaged regular read: by
    // max_memory_for_unlimited_query_{soft,hard}_limit.
    auto max_result_size = qp.proxy().get_max_result_size(slice);
    auto read_command = make_lw_shared<query::read_command>(
        _query_schema->id(),
        _query_schema->version(),
        std::move(slice),
        max_result_size,
        query::tombstone_limit(query::tombstone_limit::max),
        query::row_limit(get_inner_loop_limit(get_limit(options, _limit), _selection->is_aggregate())),
        query::partition_limit(query::max_partitions),
        now,
        tracing::make_trace_info(state.get_trace_state()),
        query_id::create_null_id(),
        query::is_first_page::no,
        options.get_timestamp(state));
    // With the limits, the replica would return the first rows of the slice rather than the
    // first rows that pass the filter. When the filter can drop single rows, the replica reads
    // the whole slice, and process_results() applies the limits after the filter.
    auto replica_command = read_command;
    if (_filters_rows) {
        replica_command = make_lw_shared<query::read_command>(*read_command);
        replica_command->set_row_limit(query::max_rows);
        replica_command->slice.set_partition_row_limit(query::max_rows);
    }
    const auto timeout = request_deadline(options, get_timeout(state.get_client_state(), options));
    auto [coordinator, holder] = qp.acquire_strongly_consistent_coordinator();
    auto result_or_redirect = co_await coordinator.get().query(_query_schema, *replica_command,
        key_ranges, options.get_consistency(), state.get_trace_state(), timeout, state.get_client_state().get_abort_source(),
        tablet_version_block_for(state, options, may_use_token_aware_routing()));

    using namespace service::strong_consistency;
    if (auto* redirect = get_if<need_redirect>(&result_or_redirect)) {
        bool is_write = false;
        co_return co_await redirect_statement(qp, options, redirect->target, timeout, is_write, redirect->required_replicas,
                coordinator.get().get_stats(), std::move(redirect->on_forwarding_finished));
    }

    auto& query_result = get<coordinator::query_result>(result_or_redirect);
    auto result = co_await process_results(std::move(query_result.result), read_command, options, now);
    if (query_result.routing_info) {
        result->add_tablet_info_v2(std::move(*query_result.routing_info));
    }
    co_return std::move(result);
}

}
