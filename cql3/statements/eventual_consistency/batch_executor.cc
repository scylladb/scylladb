/*
 * Modified by ScyllaDB
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

#include "cql3/statements/eventual_consistency/batch_executor.hh"

#include "cql3/attributes.hh"
#include "cql3/query_processor.hh"
#include "cql3/query_options.hh"
#include "cql3/statements/batch_statement.hh"
#include "cql3/statements/cas_request.hh"
#include "cql3/statements/eventual_consistency/modification_executor.hh"
#include "cql3/statements/modification_statement.hh"
#include "db/large_data_handler.hh"
#include "replica/database.hh"
#include "service/storage_proxy.hh"
#include "transport/cql_protocol_extension.hh"
#include "utils/error_injection.hh"
#include "utils/result.hh"
#include "utils/unique_view.hh"
#include "transport/messages/result_message.hh"

#include <ranges>

#include <seastar/coroutine/exception.hh>

template<typename T = void>
using coordinator_result = exceptions::coordinator_result<T>;

namespace cql3::statements::eventual_consistency {

namespace {

// The token of the partition the routing statement of a BATCH request writes,
// given the spec of that statement. The driver computed the token from the
// routing statement alone, so a batch spanning multiple partitions only gets
// routing information for that one partition.
//
// The routing statement writes at most one partition: a statement that can
// write more, e.g. with `pk IN (?, ?)`, has no partition key bind indices, so
// the hint naming it is ignored. It writes none if the restrictions on its
// partition key contradict each other, e.g. `pk = ? AND pk IN (?, ?)` with the
// value of `=` not among the values of IN. Then there's no token, and the batch
// gets no routing information.
std::optional<dht::token> routing_token_for(const modification_spec& spec) {
    if (spec.keys.size() != 1) {
        return std::nullopt;
    }
    return spec.keys.front().start()->value().token();
}

// Routing information for the tablet that owns the routing token, computed
// once the batch has succeeded, so that it reflects the tablet map after the
// write. The tablet version block belongs to the batch, so `options` must be
// those of the batch, not those of the statement.
std::optional<locator::tablet_routing_info_v2> routing_info_for(
        const batch_statement& batch,
        std::optional<dht::token> routing_token,
        const service::query_state& qs,
        const query_options& options) {
    const bool eligible = routing_token
            && qs.get_client_state().is_protocol_extension_set(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V2_EXPERIMENTAL)
            && options.get_tablet_version_block();
    if (!eligible) {
        return std::nullopt;
    }

    const auto index = options.routing_statement_index();
    if (!index.has_value()) [[unlikely]] {
        utils::on_internal_error("An eventually consistent batch has a tablet version block, but not a routing index");
    }
    if (index >= batch.get_statements().size()) [[unlikely]] {
        utils::on_internal_error(seastar::format(
                "An eventually consistent batch carries an out-of-bounds index: {} vs {}",
                index, batch.get_statements().size()));
    }

    // Only the routing statement has a routing token.
    const schema& schema = *batch.get_statements()[*index].statement->s;

    // The table may have been dropped since the batch was written.
    const replica::table* table = schema.maybe_table();
    if (!table) {
        return std::nullopt;
    }

    return table->tablet_routing_info_v2_for(*routing_token, *options.get_tablet_version_block());
}

// The mutations of a batch, and the token of its routing statement.
struct batch_mutations {
    utils::chunked_vector<mutation> mutations;
    std::optional<dht::token> routing_token;
};

future<batch_mutations> get_mutations(const batch_statement& batch,
        query_processor& qp, const query_options& options, db::timeout_clock::time_point timeout,
        bool local, api::timestamp_type now, service::query_state& query_state) {
    const auto& statements = batch.get_statements();
    // Do not process in parallel because operations like list append/prepend depend on execution order.
    using mutation_set_type = std::unordered_set<mutation, mutation_hash_by_key, mutation_equals_by_key>;
    mutation_set_type result;
    result.reserve(statements.size());
    const std::optional<size_t> routing_statement_index = batch.routing_statement_index(options);
    std::optional<dht::token> routing_token;
    for (size_t i = 0; i != statements.size(); ++i) {
        auto&& statement = statements[i].statement;
        statement->inc_cql_stats(query_state.get_client_state().is_internal());
        auto&& statement_options = options.for_statement(i);
        auto timestamp = batch.get_timestamp(now, statement_options);
        modification_spec spec(*statement, statement_options);
        if (i == routing_statement_index) {
            routing_token = routing_token_for(spec);
        }
        auto more = co_await eventual_consistency::get_mutations(*statement, qp, statement_options, timeout, local, timestamp, query_state, std::move(spec));

        for (auto&& m : more) {
            // We want unordered_set::try_emplace(), but we don't have it
            auto pos = result.find(m);
            if (pos == result.end()) {
                result.emplace(std::move(m));
            } else {
                const_cast<mutation&>(*pos).apply(std::move(m)); // Won't change key
            }
        }
    }

    // can't use range adaptors, because we want to move
    auto vresult = utils::chunked_vector<mutation>();
    vresult.reserve(result.size());
    for (auto&& m : result) {
        vresult.push_back(std::move(m));
    }
    co_return batch_mutations{std::move(vresult), routing_token};
}

future<coordinator_result<>> execute_without_conditions(const batch_statement& batch,
        query_processor& qp,
        utils::chunked_vector<mutation> mutations,
        db::consistency_level cl,
        db::timeout_clock::time_point timeout,
        tracing::trace_state_ptr tr_state,
        service_permit permit,
        db::large_data_violation_type* violations) {
    // FIXME: do we need to do this?
#if 0
    // Extract each collection of cfs from it's IMutation and then lazily concatenate all of them into a single Iterable.
    Iterable<ColumnFamily> cfs = Iterables.concat(Iterables.transform(mutations, new Function<IMutation, Collection<ColumnFamily>>()
    {
        public Collection<ColumnFamily> apply(IMutation im)
        {
            return im.getColumnFamilies();
        }
    }));
#endif
    bool mutate_atomic = true;
    if (batch.batch_type() != batch_statement::type::LOGGED) {
        batch.stats().batches_pure_unlogged += 1;
        mutate_atomic = false;
    } else {
        if (mutations.size() > 1) {
            batch.stats().batches_pure_logged += 1;
        } else {
            batch.stats().batches_unlogged_from_logged += 1;
            mutate_atomic = false;
        }
    }
    // validate() rejects a batch which mixes raw and regular counter statements.
    const auto& statements = batch.get_statements();
    const bool raw_counters = !statements.empty() && statements.front().statement->is_raw_counter_shard_write();
    return qp.proxy().mutate_with_triggers(std::move(mutations), cl, timeout, mutate_atomic, std::move(tr_state), std::move(permit), db::allow_per_partition_rate_limit::yes, raw_counters, {
        .violations_out = violations,
    });
}

future<shared_ptr<cql_transport::messages::result_message>> execute_with_conditions(const batch_statement& batch,
        query_processor& qp,
        const query_options& options,
        service::query_state& qs) {

    auto cl_for_learn = options.get_consistency();
    utils::result_with_exception_ptr<db::consistency_level> cl_for_paxos = options.check_serial_consistency();
    if (!cl_for_paxos) [[unlikely]] {
        co_await coroutine::return_exception_ptr(std::move(cl_for_paxos).assume_error());
    }
    std::unique_ptr<cas_request> request;
    schema_ptr schema;

    db::timeout_clock::time_point now = db::timeout_clock::now();
    const timeout_config& cfg = qs.get_client_state().get_timeout_config();
    auto batch_timeout = now + cfg.write_timeout; // Statement timeout.
    auto cas_timeout = now + cfg.cas_timeout;     // Ballot contention timeout.
    auto read_timeout = now + cfg.read_timeout;   // Query timeout.

    computed_function_values cached_fn_calls;
    const std::optional<size_t> routing_statement_index = batch.routing_statement_index(options);
    std::optional<dht::token> routing_token;

    const auto& statements = batch.get_statements();
    for (size_t i = 0; i < statements.size(); ++i) {

        modification_statement& statement = *statements[i].statement;
        const query_options& statement_options = options.for_statement(i);

        statement.inc_cql_stats(qs.get_client_state().is_internal());
        modification_spec spec(statement, statement_options);
        // At most one key
        if (spec.keys.empty()) {
            continue;
        }
        if (!request) {
            schema = statement.s;
            request = std::make_unique<cas_request>(schema);
        } else if (spec.keys.size() != 1 || spec.keys.front().equal(request->key().front(), dht::ring_position_comparator(*schema)) == false) {
            throw exceptions::invalid_request_exception("BATCH with conditions cannot span multiple partitions");
        }
        cached_fn_calls.merge(std::move(const_cast<cql3::query_options&>(statement_options).take_cached_pk_function_calls()));
        if (i == routing_statement_index) {
            routing_token = routing_token_for(spec);
        }

        request->add_row_update(statement, std::move(spec), statement_options);
    }
    if (!request) {
        throw exceptions::invalid_request_exception(format("Unrestricted partition key in a conditional BATCH"));
    }

    auto cas_shard = service::cas_shard(*statements[0].statement->s, request->key()[0].start()->value().as_decorated_key().token());
    if (!cas_shard.this_shard()) {
        co_return qp.bounce_to_shard(cas_shard.shard(), std::move(cached_fn_calls));
    }

    service::storage_proxy::cas_result cas_result = co_await qp.proxy().cas(schema, std::move(cas_shard), *request, request->read_command(qp), request->key(),
            {read_timeout, qs.get_permit(), qs.get_client_state(), qs.get_trace_state()},
            std::move(cl_for_paxos).assume_value(), cl_for_learn, batch_timeout, cas_timeout);
    auto result = request->build_cas_result_set(batch.cas_result_metadata(), batch.columns_of_cas_result_set(), cas_result.is_applied);
    // Surface any coordinator-side large data guardrail soft limit violations
    // detected during the LWT to the client as a CQL warning.
    if (auto warning = db::large_data_soft_violation_warning(cas_result.large_data_violations); !warning.empty()) [[unlikely]] {
        result->add_warning(std::move(warning));
    }

    if (routing_token) {
        co_await utils::get_local_injector().inject("batch_statement_before_routing_info", utils::wait_for_message(std::chrono::minutes(5)));
    }
    if (auto routing_info = routing_info_for(batch, routing_token, qs, options)) {
        result->add_tablet_info_v2(std::move(*routing_info));
    }
    co_return result;
}

} // namespace

void batch_executor::validate(const batch_statement& batch) const {
    const auto& attrs = batch.get_attrs();
    const auto& statements = batch.get_statements();
    const auto type = batch.batch_type();

    if (attrs.is_time_to_live_set()) {
        throw exceptions::invalid_request_exception("Global TTL on the BATCH statement is not supported.");
    }

    bool timestamp_set = attrs.is_timestamp_set();
    if (timestamp_set) {
        if (batch.has_conditions()) {
            throw exceptions::invalid_request_exception("Cannot provide custom timestamp for conditional BATCH");
        }
        if (type == batch_statement::type::COUNTER) {
            throw exceptions::invalid_request_exception("Cannot provide custom timestamp for counter BATCH");
        }
    }

    bool has_counters = std::ranges::any_of(statements, [] (auto&& s) { return s.statement->is_counter(); });
    bool has_non_counters = !std::ranges::all_of(statements, [] (auto&& s) { return s.statement->is_counter(); });
    if (timestamp_set && has_counters) {
        throw exceptions::invalid_request_exception("Cannot provide custom timestamp for a BATCH containing counters");
    }
    if (timestamp_set && std::ranges::any_of(statements, [] (auto&& s) { return s.statement->is_timestamp_set(); })) {
        throw exceptions::invalid_request_exception("Timestamp must be set either on BATCH or individual statements");
    }
    if (type == batch_statement::type::COUNTER && has_non_counters) {
        throw exceptions::invalid_request_exception("Cannot include non-counter statement in a counter batch");
    }
    if (type == batch_statement::type::LOGGED && has_counters) {
        throw exceptions::invalid_request_exception("Cannot include a counter statement in a logged batch");
    }
    if (has_counters && has_non_counters) {
        throw exceptions::invalid_request_exception("Counter and non-counter mutations cannot exist in the same batch");
    }

    if (batch.has_conditions()
            && !statements.empty()
            && (std::ranges::distance(statements
                            | std::views::transform([] (auto&& s) { return s.statement->keyspace(); })
                            | utils::views::unique) != 1
                || (std::ranges::distance(statements
                        | std::views::transform([] (auto&& s) { return s.statement->column_family(); })
                        | utils::views::unique) != 1))) {
        throw exceptions::invalid_request_exception("BATCH with conditions cannot span multiple tables");
    }
    std::optional<bool> raw_counter;
    for (auto& s : statements) {
        if (raw_counter && s.statement->is_raw_counter_shard_write() != *raw_counter) {
            throw exceptions::invalid_request_exception("Cannot mix raw and regular counter statements in batch");
        }
        raw_counter = s.statement->is_raw_counter_shard_write();
    }
}

future<::shared_ptr<cql_transport::messages::result_message>>
batch_executor::commit(const batch_statement& batch, query_processor& qp, service::query_state& query_state,
        const query_options& options, bool local, api::timestamp_type now) const {
    // FIXME: we don't support nulls here
#if 0
    if (options.get_consistency() == null)
        throw new InvalidRequestException("Invalid empty consistency level");
    if (options.getSerialConsistency() == null)
        throw new InvalidRequestException("Invalid empty serial consistency level");
#endif

    const auto cl = options.get_consistency();
    const query_processor::write_consistency_guardrail_state guardrail_state = qp.check_write_consistency_levels_guardrail(cl, query_state.get_client_state());
    if (guardrail_state == query_processor::write_consistency_guardrail_state::FAIL) {
        co_await coroutine::return_exception(
                exceptions::invalid_request_exception(
                        format("Write consistency level {} is forbidden by the current configuration "
                               "setting of write_consistency_levels_disallowed. Please use a different "
                               "consistency level, or remove {} from write_consistency_levels_disallowed "
                               "set in the configuration.", cl, cl)));
    }

    const auto& statements = batch.get_statements();
    for (size_t i = 0; i < statements.size(); ++i) {
        statements[i].statement->validate_primary_key(options.for_statement(i));
    }

    if (batch.has_conditions()) {
        ++batch.stats().cas_batches;
        batch.stats().statements_in_cas_batches += statements.size();
        auto result = co_await execute_with_conditions(batch, qp, options, query_state);
        if (guardrail_state == query_processor::write_consistency_guardrail_state::WARN) {
            result->add_warning(format("Using write consistency level {} listed on the "
                                       "write_consistency_levels_warned is not recommended.", cl));
        }
        co_return result;
    }

    ++batch.stats().batches;
    batch.stats().statements_in_batches += statements.size();

    auto timeout = db::timeout_clock::now() + batch.get_timeout(query_state.get_client_state(), options);
    db::large_data_violation_type violations = db::large_data_violation_type::none;

    batch_mutations ms = co_await get_mutations(batch, qp, options, timeout, local, now, query_state);
    std::optional<sstring> batch_size_warning = batch.verify_batch_size(qp, ms.mutations);
    coordinator_result<> res = co_await execute_without_conditions(batch, qp, std::move(ms.mutations), cl, timeout, query_state.get_trace_state(), query_state.get_permit(), &violations);
    if (!res) {
        co_return seastar::make_shared<cql_transport::messages::result_message::exception>(std::move(res).assume_error());
    }
    auto result = make_shared<cql_transport::messages::result_message::void_message>();
    if (guardrail_state == query_processor::write_consistency_guardrail_state::WARN) {
        result->add_warning(format("Using write consistency level {} listed on the "
                                   "write_consistency_levels_warned is not recommended.", cl));
    }
    if (auto warning = db::large_data_soft_violation_warning(violations); !warning.empty()) [[unlikely]] {
        result->add_warning(std::move(warning));
    }
    if (batch_size_warning) [[unlikely]] {
        result->add_warning(std::move(*batch_size_warning));
    }

    if (ms.routing_token) {
        co_await utils::get_local_injector().inject("batch_statement_before_routing_info", utils::wait_for_message(std::chrono::minutes(5)));
    }
    if (auto routing_info = routing_info_for(batch, ms.routing_token, query_state, options)) {
        result->add_tablet_info_v2(std::move(*routing_info));
    }
    co_return result;
}

const batch_executor& batch_executor::instance() {
    static const batch_executor the_instance;
    return the_instance;
}

}
