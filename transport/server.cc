/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "server.hh"
#include "gms/gossiper.hh"

#include "cql3/cql3_type.hh"
#include "db/cluster_config_registry.hh"
#include "cql3/statements/batch_statement.hh"
#include "cql3/statements/modification_statement.hh"
#include "cql3/statements/strong_consistency/statement_helpers.hh"
#include <seastar/core/scheduling.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/coroutine/switch_to.hh>
#include <seastar/coroutine/try_future.hh>
#include "types/collection.hh"
#include "types/list.hh"
#include "types/set.hh"
#include "types/map.hh"
#include "types/vector.hh"
#include "dht/token-sharding.hh"
#include "service/migration_manager.hh"
#include "service/storage_service.hh"
#include "service/memory_limiter.hh"
#include "service/storage_proxy.hh"
#include "gms/feature_service.hh"
#include "service/qos/service_level_controller.hh"
#include "db/config.hh"
#include "db/consistency_level_type.hh"
#include "db/write_type.hh"
#include <seastar/core/coroutine.hh>
#include <seastar/core/future-util.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/coroutine/exception.hh>
#include <seastar/coroutine/try_future.hh>
#include <seastar/net/byteorder.hh>
#include <seastar/core/metrics.hh>
#include <seastar/net/byteorder.hh>
#include <seastar/net/tls.hh>
#include <seastar/util/lazy.hh>
#include <seastar/util/short_streams.hh>
#include <seastar/core/execution_stage.hh>
#include "utils/assert.hh"
#include "utils/exception_container.hh"
#include "utils/log.hh"
#include "utils/result_try.hh"
#include "utils/result_combinators.hh"
#include "db/operation_type.hh"

#include "enum_set.hh"
#include "service/query_state.hh"
#include "service/client_state.hh"
#include "exceptions/exceptions.hh"
#include "utils/chunked_string.hh"
#include "client_data.hh"
#include "cql3/query_processor.hh"
#include "auth/authenticator.hh"

#include <cassert>
#include <string>

#include <snappy-c.h>
#include <lz4.h>

#include "response.hh"
#include "request.hh"

#include "types/user.hh"

#include "transport/cql_protocol_extension.hh"
#include "message/messaging_service.hh"
#include "idl/forward_cql.dist.hh"
#include "utils/bit_cast.hh"
#include "utils/labels.hh"
#include "utils/result.hh"
#include "utils/reusable_buffer.hh"
#include "utils/histogram_metrics_helper.hh"
#include "utils/error_injection.hh"
#include "utils/stall_free.hh"

template<typename T = void>
using coordinator_result = exceptions::coordinator_result<T>;

namespace cql_transport {

static logging::logger clogger("cql_server");

static api::timestamp_type lowres_server_timestamp() {
    auto since_epoch = std::chrono::duration_cast<std::chrono::microseconds>(
            seastar::lowres_system_clock::now().time_since_epoch());
    return (since_epoch + get_clocks_offset()).count();
}

/**
 * Skip registering CQL metrics for these SGs - these are internal scheduling groups that are not supposed to handle CQL
 * requests.
 */
static const std::vector<sstring> non_cql_scheduling_classes_names = {
        "atexit",
        "background_reclaim",
        "compaction",
        "gossip",
        "main",
        "mem_compaction",
        "memtable",
        "memtable_to_cache",
        "streaming"
};

struct cql_frame_error : std::exception {
    const char* what() const throw () override {
        return "bad cql binary frame";
    }
};

inline int16_t consistency_to_wire(db::consistency_level c)
{
    switch (c) {
    case db::consistency_level::ANY:          return 0x0000;
    case db::consistency_level::ONE:          return 0x0001;
    case db::consistency_level::TWO:          return 0x0002;
    case db::consistency_level::THREE:        return 0x0003;
    case db::consistency_level::QUORUM:       return 0x0004;
    case db::consistency_level::ALL:          return 0x0005;
    case db::consistency_level::LOCAL_QUORUM: return 0x0006;
    case db::consistency_level::EACH_QUORUM:  return 0x0007;
    case db::consistency_level::SERIAL:       return 0x0008;
    case db::consistency_level::LOCAL_SERIAL: return 0x0009;
    case db::consistency_level::LOCAL_ONE:    return 0x000A;
    default:                                  throw std::runtime_error("Invalid consistency level");
    }
}

sstring to_string(const event::topology_change::change_type t) {
    using type = event::topology_change::change_type;
    switch (t) {
    case type::NEW_NODE:     return "NEW_NODE";
    case type::REMOVED_NODE: return "REMOVED_NODE";
    case type::MOVED_NODE:   return "MOVED_NODE";
    }
    throw std::invalid_argument("unknown change type");
}

sstring to_string(const event::client_routes_change::change_type t) {
    using type = event::client_routes_change::change_type;
    switch (t) {
    case type::UPDATE_NODES:    return "UPDATE_NODES";
    }
    throw std::invalid_argument("unknown change type");
}

sstring to_string(cql_binary_opcode op) {
    switch(op) {
    case cql_binary_opcode::ERROR:          return "ERROR";
    case cql_binary_opcode::STARTUP:        return "STARTUP";
    case cql_binary_opcode::READY:          return "READY";
    case cql_binary_opcode::AUTHENTICATE:   return "AUTHENTICATE";
    case cql_binary_opcode::CREDENTIALS:    return "CREDENTIALS";
    case cql_binary_opcode::OPTIONS:        return "OPTIONS";
    case cql_binary_opcode::SUPPORTED:      return "SUPPORTED";
    case cql_binary_opcode::QUERY:          return "QUERY";
    case cql_binary_opcode::RESULT:         return "RESULT";
    case cql_binary_opcode::PREPARE:        return "PREPARE";
    case cql_binary_opcode::EXECUTE:        return "EXECUTE";
    case cql_binary_opcode::REGISTER:       return "REGISTER";
    case cql_binary_opcode::EVENT:          return "EVENT";
    case cql_binary_opcode::BATCH:          return "BATCH";
    case cql_binary_opcode::AUTH_CHALLENGE: return "AUTH_CHALLENGE";
    case cql_binary_opcode::AUTH_RESPONSE:  return "AUTH_RESPONSE";
    case cql_binary_opcode::AUTH_SUCCESS:   return "AUTH_SUCCESS";
    case cql_binary_opcode::OPCODES_COUNT:  return "OPCODES_COUNT";
    }
    return format("Unknown CQL binary opcode {}", static_cast<unsigned>(op));
}

sstring to_string(const event::status_change::status_type t) {
    using type = event::status_change::status_type;
    switch (t) {
    case type::UP:   return "UP";
    case type::DOWN: return "DOWN";
    }
    throw std::invalid_argument("unknown change type");
}

sstring to_string(const event::schema_change::change_type t) {
    switch (t) {
    case event::schema_change::change_type::CREATED: return "CREATED";
    case event::schema_change::change_type::UPDATED: return "UPDATED";
    case event::schema_change::change_type::DROPPED: return "DROPPED";
    }
    SCYLLA_ASSERT(false && "unreachable");
}

sstring to_string(const event::schema_change::target_type t) {
    switch (t) {
    case event::schema_change::target_type::KEYSPACE: return "KEYSPACE";
    case event::schema_change::target_type::TABLE:    return "TABLE";
    case event::schema_change::target_type::TYPE:     return "TYPE";
    case event::schema_change::target_type::FUNCTION: return "FUNCTION";
    case event::schema_change::target_type::AGGREGATE:return "AGGREGATE";
    }
    SCYLLA_ASSERT(false && "unreachable");
}

bool is_metadata_id_supported(const service::client_state& client_state) {
    // TODO: metadata_id is mandatory in CQLv5, so extend the check below
    // when CQLv5 support is implemented
    return client_state.is_protocol_extension_set(cql_transport::cql_protocol_extension::USE_METADATA_ID);
}

utils::result_with_exception<event::event_type, exceptions::protocol_exception>
parse_event_type(const sstring& value)
{
    if (value == "TOPOLOGY_CHANGE") {
        return event::event_type::TOPOLOGY_CHANGE;
    } else if (value == "STATUS_CHANGE") {
        return event::event_type::STATUS_CHANGE;
    } else if (value == "SCHEMA_CHANGE") {
        return event::event_type::SCHEMA_CHANGE;
    } else if (value == "CLIENT_ROUTES_CHANGE") {
        return event::event_type::CLIENT_ROUTES_CHANGE;
    } else {
        return exceptions::protocol_exception(format("Invalid value '{}' for Event.Type", value));
    }
}

cql_sg_stats::cql_sg_stats(maintenance_socket_enabled used_by_maintenance_socket)
    : _cql_requests_stats(static_cast<uint8_t>(cql_binary_opcode::OPCODES_COUNT))
{
    if (used_by_maintenance_socket) {
        return;
    }

    auto& vector_ref = non_cql_scheduling_classes_names;
    if (std::find(vector_ref.begin(), vector_ref.end(), current_scheduling_group().name()) != vector_ref.end()) {
        return;
    }

    _use_metrics = true;
    register_metrics();
}

void cql_sg_stats::register_metrics()
{
    namespace sm = seastar::metrics;
    auto new_metrics = sm::metric_groups();
    std::vector<sm::metric_definition> transport_metrics;
    auto cur_sg_name = current_scheduling_group().name();

    for (uint8_t i = 0; i < static_cast<uint8_t>(cql_binary_opcode::OPCODES_COUNT); ++i) {
        cql_binary_opcode opcode = cql_binary_opcode{i};

        transport_metrics.emplace_back(
                sm::make_counter("cql_requests_count", [this, opcode] { return get_cql_opcode_stats(opcode).request_size.count(); },
                                 sm::description("Counts the total number of CQL messages of a specific kind."),
                                 {{"kind", to_string(opcode)}, {"scheduling_group_name", cur_sg_name}}).set_skip_when_empty()
        );

        transport_metrics.emplace_back(
                sm::make_counter("cql_request_bytes", [this, opcode] { return get_cql_opcode_stats(opcode).request_size.sum(); },
                                 sm::description("Counts the total number of received bytes in CQL messages of a specific kind."),
                                 {{"kind", to_string(opcode)}, {"scheduling_group_name", cur_sg_name}}).set_skip_when_empty()
        );

        transport_metrics.emplace_back(
                sm::make_counter("cql_response_bytes", [this, opcode] { return get_cql_opcode_stats(opcode).response_size.sum(); },
                                 sm::description("Counts the total number of sent response bytes for CQL requests of a specific kind."),
                                 {{"kind", to_string(opcode)}, {"scheduling_group_name", cur_sg_name}}).set_skip_when_empty()
        );
        if (opcode == cql_binary_opcode::EXECUTE || opcode == cql_binary_opcode::BATCH || opcode == cql_binary_opcode::QUERY) {
            transport_metrics.emplace_back(
                    sm::make_histogram("cql_request_histogram_bytes", [this, opcode] { return to_metrics_histogram(get_cql_opcode_stats(opcode).request_size); },
                                    sm::description("A histogram of received bytes in CQL messages of a specific kind and specific scheduling group."),
                                    {{"kind", to_string(opcode)}, {"scheduling_group_name", cur_sg_name}}).aggregate({seastar::metrics::shard_label}).set_skip_when_empty()
            );

            transport_metrics.emplace_back(
                    sm::make_histogram("cql_response_histogram_bytes", [this, opcode] { return to_metrics_histogram(get_cql_opcode_stats(opcode).response_size); },
                                    sm::description("A histogram of sent response bytes in CQL messages of a specific kind and specific scheduling group."),
                                    {{"kind", to_string(opcode)}, {"scheduling_group_name", cur_sg_name}}).aggregate({seastar::metrics::shard_label}).set_skip_when_empty()
            );
        }
    }

    transport_metrics.emplace_back(
            sm::make_gauge("cql_pending_response_memory", [this] { return _pending_response_memory; },
                             sm::description("Holds the total memory in bytes consumed by responses waiting to be sent."),
                             {{"scheduling_group_name", cur_sg_name}}).set_skip_when_empty()
    );

    transport_metrics.emplace_back(
            sm::make_gauge("cql_requests_serving", [this] { return _requests_serving; },
                             sm::description("Holds the number of requests that are being processed right now."),
                             {{"scheduling_group_name", cur_sg_name}})
    );

    transport_metrics.emplace_back(
            sm::make_histogram("cql_request_latency_histogram", [this] { return to_metrics_histogram(_request_latency); },
                              sm::description("A histogram of transport-level CQL request latencies (in microseconds), "
                                              "measuring from the start of request processing until the response is written to the socket."),
                              {{"scheduling_group_name", cur_sg_name}}).aggregate({seastar::metrics::shard_label}).set_skip_when_empty()
    );

    transport_metrics.emplace_back(
            sm::make_histogram("cql_client_timestamp_drift_histogram", [this] { return to_metrics_histogram(_client_timestamp_drift); },
                              sm::description("A histogram of the drift in microseconds between the client-provided CQL timestamp and the server time at request arrival. "
                                              "Useful for detecting transport delays before requests reach the CQL server."),
                              {{"scheduling_group_name", cur_sg_name}}).aggregate({seastar::metrics::shard_label}).set_skip_when_empty()
    );

    new_metrics.add_group("transport", std::move(transport_metrics));
    _metrics = std::exchange(new_metrics, {});
}

void cql_sg_stats::rename_metrics() {
    if (_use_metrics) {
        register_metrics();
    }
}

cql_processor::cql_processor(sharded<cql3::query_processor>& qp, netw::messaging_service& ms, gms::gossiper& g, service::memory_limiter& ml,
        smp_service_group bounce_request_smp_service_group, maintenance_socket_enabled used_by_maintenance_socket)
    : _query_processor(qp)
    , _ms(ms)
    , _gossiper(g)
    , _memory_available(ml.get_semaphore())
    , _bounce_request_smp_service_group(bounce_request_smp_service_group)
{
    if (used_by_maintenance_socket) {
        return;
    }

    register_forwarding_and_error_metrics();
}

void cql_processor::register_forwarding_and_error_metrics() {
    namespace sm = seastar::metrics;

    auto ls = {
        sm::make_counter("requests_forwarded_successfully", _stats.requests_forwarded_successfully,
                        sm::description("Counts the number of requests that were forwarded to another replica and executed successfully there.")).set_skip_when_empty(),

        sm::make_counter("requests_forwarded_failed", _stats.requests_forwarded_failed,
                        sm::description("Counts the number of requests that were forwarded to another replica but failed to execute there.")).set_skip_when_empty(),

        sm::make_counter("requests_forwarded_redirected", _stats.requests_forwarded_redirected,
                        sm::description("Counts the number of requests that were forwarded to another replica but that replica responded with a redirect to another node."
                                            "This can happen when replica has stale information about the cluster topology or when the request is handled by a node that is not a replica for the data being accessed by the request.")).set_skip_when_empty(),
        sm::make_counter("requests_forwarded_prepared_not_found", _stats.requests_forwarded_prepared_not_found,
                        sm::description("Counts the number of requests that were forwarded to another replica but failed there because the statement was not prepared on the target."
                                            "When this happens, the coordinator performs an additional remote call to prepare the statement on the replica and retries the EXECUTE request afterwards.")).set_skip_when_empty(),
    };

    std::vector<sm::metric_definition> transport_metrics;
    for (auto& m : ls) {
        transport_metrics.emplace_back(std::move(m));
    }

    sm::label cql_error_label("type");
    for (const auto& e : exceptions::exception_map()) {
        _stats.errors.insert({e.first, 0});
        auto label_instance = cql_error_label(e.second);

        transport_metrics.emplace_back(
            sm::make_counter("cql_errors_total", sm::description("Counts the total number of returned CQL errors."),
                        {label_instance, basic_level},
                        [this, code = e.first] { auto it = _stats.errors.find(code); return it != _stats.errors.end() ? it->second : 0; }).set_skip_when_empty()
        );
    }

    _metrics.add_group("transport", std::move(transport_metrics));
}

cql_server::cql_server(sharded<cql3::query_processor>& qp, cql_processor& processor, auth::service& auth_service,
        service::memory_limiter& ml, cql_server_config config,
        qos::service_level_controller& sl_controller, gms::gossiper& g, scheduling_group_key stats_key,
        maintenance_socket_enabled used_by_maintenance_socket,
        db::cluster_config_manager& ccm)
    : server("CQLServer", clogger, generic_server::config{std::move(config.uninitialized_connections_semaphore_cpu_concurrency), config.request_timeout_on_shutdown_in_seconds})
    , _query_processor(qp)
    , _processor(processor)
    , _config(std::move(config))
    , _memory_available(ml.get_semaphore())
    , _total_memory(ml.total_memory())
    , _notifier(std::make_unique<event_notifier>(*this))
    , _auth_service(auth_service)
    , _sl_controller(sl_controller)
    , _gossiper(g)
    , _stats_key(stats_key)
    , _used_by_maintenance_socket(used_by_maintenance_socket)
    , _max_type_nesting(cql3::cql3_type::max_nesting(ccm))
    , _max_type_nesting_callback(ccm.register_config_callback(sstring(db::cluster_config_registry::option_name::max_type_nesting), [this, &ccm] (const auto&, const auto&, std::optional<sstring>) {
        _max_type_nesting = cql3::cql3_type::max_nesting(ccm);
        return make_ready_future<>();
    }))
{
    namespace sm = seastar::metrics;

    if (used_by_maintenance_socket) {
        return;
    }

    auto ls = {
        sm::make_counter("cql-connections", _stats.connects,
                        sm::description("Counts a number of client connections.")),

        sm::make_gauge("current_connections", _stats.connections,
                        sm::description("Holds a current number of client connections."))(basic_level),

        sm::make_counter("requests_served", _stats.requests_served,
                        sm::description("Counts a number of served requests."))(basic_level),

        sm::make_gauge("requests_serving", _stats.requests_serving,
                        sm::description("Holds a number of requests that are being processed right now.")),

        sm::make_gauge("requests_blocked_memory_current", [this] { return _memory_available.waiters(); },
                        sm::description(
                            seastar::format("Holds the number of requests that are currently blocked due to reaching the memory quota limit ({}B). "
                                            "Non-zero value indicates that our bottleneck is memory and more specifically - the memory quota allocated for the \"CQL transport\" component.", _config.max_request_size))),
        sm::make_counter("requests_blocked_memory", _stats.requests_blocked_memory,
                        sm::description(
                            seastar::format("Holds an incrementing counter with the requests that ever blocked due to reaching the memory quota limit ({}B). "
                                            "The first derivative of this value shows how often we block due to memory exhaustion in the \"CQL transport\" component.", _config.max_request_size))),
        sm::make_counter("requests_shed", _stats.requests_shed,
                        sm::description("Holds an incrementing counter with the requests that were shed due to overload (threshold configured via max_concurrent_requests_per_shard). "
                                            "The first derivative of this value shows how often we shed requests due to overload in the \"CQL transport\" component."))(basic_level),
        sm::make_counter("connections_shed", _shed_connections,
            sm::description("Holds an incrementing counter with the CQL connections that were shed due to concurrency semaphore timeout (threshold configured via uninitialized_connections_semaphore_cpu_concurrency). "
                                            "This typically can happen during connection storm. ")),
        sm::make_counter("connections_blocked", _blocked_connections,
            sm::description("Holds an incrementing counter with the CQL connections that were blocked before being processed due to threshold configured via uninitialized_connections_semaphore_cpu_concurrency. "
                                            "Blocks are normal when we have multiple connections initialized at once. If connections are timing out and this value is high it indicates either connections storm or unusually slow processing.")),
        sm::make_gauge("requests_memory_available", [this] { return _memory_available.current(); },
                        sm::description(
                            seastar::format("Holds the amount of available memory for admitting new requests (max is {}B)."
                                            "Zero value indicates that our bottleneck is memory and more specifically - the memory quota allocated for the \"CQL transport\" component.", _config.max_request_size))),
    };

    std::vector<sm::metric_definition> transport_metrics;
    for (auto& m : ls) {
        transport_metrics.emplace_back(std::move(m));
    }

    _metrics.add_group("transport", std::move(transport_metrics));
}

cql_server::~cql_server() = default;

static db_clock::time_point to_wall_clock(db::timeout_clock::time_point deadline) {
    const auto now = lowres_system_clock::now();
    // capped, as a deadline far in the future would overflow
    const auto left = std::min<lowres_system_clock::duration>(deadline - db::timeout_clock::now(), lowres_system_clock::time_point::max() - now);
    return db_clock::time_point(std::chrono::floor<db_clock::duration>((now + left).time_since_epoch()));
}

static db::timeout_clock::time_point from_wall_clock(db_clock::time_point deadline) {
    const auto now = db::timeout_clock::now();
    const lowres_system_clock::duration left = deadline.time_since_epoch() - lowres_system_clock::now().time_since_epoch();
    return now + std::min<db::timeout_clock::duration>(left, db::timeout_clock::time_point::max() - now);
}

future<> cql_server::stop() {
    return server::stop();
}

cql_forwarding_service::cql_forwarding_service(sharded<cql3::query_processor>& qp, cql_processor& processor, sharded<auth::service>& auth_service,
        qos::service_level_controller& sl_controller, netw::messaging_service& ms, scheduling_group_key stats_key)
    : _query_processor(qp)
    , _processor(processor)
    , _auth_service(auth_service)
    , _sl_controller(sl_controller)
    , _ms(ms)
    , _stats_key(stats_key)
{
    init_messaging_service();
}

void cql_forwarding_service::set_auth_started() noexcept {
    if (!_auth_started.available()) {
        _auth_started.set_value();
    }
}

future<> cql_forwarding_service::drain() {
    if (!_drained) {
        _abort_source.request_abort();
        if (!_auth_started.available()) {
            _auth_started.set_exception(abort_requested_exception());
        }
        _drained = uninit_messaging_service();
    }
    return _drained->get_future();
}

future<> cql_forwarding_service::stop() {
    return drain();
}

// We stop waiting for auth::service only after the coordinator has timed out the request,
// so that the client gets a timeout error rather than our failure. Our RPC timeout can precede
// the coordinator's by a few milliseconds, because RPC rounds the remaining time down to
// milliseconds and lowres_clock ticks every 10ms. A second is far more than that, and
// keeps a request which has timed out only briefly.
static constexpr auto auth_wait_grace = std::chrono::seconds(1);

future<> cql_forwarding_service::wait_for_auth(std::optional<lowres_clock::time_point> timeout) {
    if (!_auth_started.available()) {
        clogger.debug("Forwarded CQL request waits for auth service to start");
    }
    return _auth_started.get_shared_future(timeout ? *timeout + auth_wait_grace : lowres_clock::time_point::max());
}

void cql_forwarding_service::init_messaging_service() {
    ser::forward_cql_rpc_verbs::register_forward_cql_execute(&_ms,
        [this](const rpc::client_info& cinfo, rpc::opt_time_point timeout, unsigned shard, forward_cql_execute_request req) -> future<forward_cql_execute_response> {
            auto src_host = cinfo.retrieve_auxiliary<locator::host_id>("host_id");
            clogger.trace("Handling forwarded CQL request from {} on shard {}", src_host, shard);

            co_await utils::get_local_injector().inject("wait_before_handling_forwarded_request", utils::wait_for_message(60s));

            // The RPC timeout starts when the request is read here, so it leaves out the time the request spent
            // on its way. The wall-clock deadline counts that time, but is shifted by the skew between the nodes' clocks.
            std::optional<db::timeout_clock::time_point> deadline = timeout;
            if (req.deadline) {
                const auto wall_clock_deadline = from_wall_clock(*req.deadline);
                deadline = deadline ? std::min(*deadline, wall_clock_deadline) : wall_clock_deadline;
            }
            co_return co_await container().invoke_on(shard, [src_host, timeout, req = std::move(req), deadline] (cql_forwarding_service& shard_svc) mutable -> future<forward_cql_execute_response> {
                // We bound the wait by the RPC timeout and not by the deadline, because the deadline
                // can pass before the coordinator times the request out if our clock is ahead.
                co_await shard_svc.wait_for_auth(timeout);
                service::client_state cs(shard_svc._auth_service.local(),
                    &shard_svc._sl_controller,
                    std::move(req.client_state),
                    &shard_svc._abort_source);
                tracing::trace_state_ptr trace_state_ptr;
                if (req.trace_info) {
                    trace_state_ptr = tracing::tracing::get_local_tracing_instance().create_session(*req.trace_info);
                    tracing::begin(trace_state_ptr);
                }
                service::query_state qs(cs, trace_state_ptr, empty_service_permit());
                tracing::trace(qs.get_trace_state(), "Handling forwarded CQL request from {} on shard {}", src_host, this_shard_id());

                auto f = co_await coroutine::as_future(shard_svc.handle_forward_execute(qs, req, deadline));
                if (f.failed()) {
                    auto eptr = f.get_exception();
                    if (auto* prepared_not_found_eptr = try_catch<exceptions::prepared_query_not_found_exception>(eptr)) {
                        clogger.trace("Prepared statement not found, returning prepared_not_found status");
                        tracing::trace(qs.get_trace_state(), "Prepared statement not found, returning prepared_not_found status");
                        co_return forward_cql_execute_response{
                            .status = forward_cql_status::prepared_not_found,
                            .prepared_id = prepared_not_found_eptr->id,
                        };
                    }

                    auto response = shard_svc._processor.handle_exception(0, eptr, qs.get_trace_state(), req.cql_version, cs);
                    clogger.trace("Execution of forwarded request failed with an error");
                    tracing::trace(qs.get_trace_state(), "Execution of forwarded request failed with an error");

                    auto flags = response->flags();
                    co_return forward_cql_execute_response{
                        .status = forward_cql_status::error,
                        .response_body = std::move(*response.get()).extract_body(),
                        .response_flags = flags,
                        .timeout = shard_svc._processor.timeout_for_sleep(eptr),
                    };
                }
                co_return f.get();
            });
        });

    ser::forward_cql_rpc_verbs::register_forward_cql_prepare(&_ms,
        [this](const rpc::client_info& cinfo, rpc::opt_time_point timeout, forward_cql_prepare_request req) -> future<rpc::tuple<bytes, std::optional<forward_cql_prepare_error>>> {
            auto src_host = cinfo.retrieve_auxiliary<locator::host_id>("host_id");
            clogger.trace("Handling forward prepare request from {}", src_host);

            co_await utils::get_local_injector().inject("wait_before_handling_forwarded_prepare", utils::wait_for_message(60s));

            co_await wait_for_auth(timeout);
            service::client_state cs(_auth_service.local(), &_sl_controller, std::move(req.client_state));
            tracing::trace_state_ptr trace_state_ptr;
            if (req.trace_info) {
                trace_state_ptr = tracing::tracing::get_local_tracing_instance().create_session(*req.trace_info);
                tracing::begin(trace_state_ptr);
            }
            service::query_state qs(cs, trace_state_ptr, empty_service_permit());

            auto f = co_await coroutine::as_future(_query_processor.invoke_on_all(
                [&] (cql3::query_processor& qp) {
                    return qp.prepare(req.query_string, qs.get_client_state(), req.dialect).discard_result();
                }));
            if (f.failed()) {
                auto response = _processor.handle_exception(0, f.get_exception(), qs.get_trace_state(), req.cql_version, cs);
                clogger.trace("Preparation of forwarded statement failed with an error");
                tracing::trace(qs.get_trace_state(), "Preparation of forwarded statement failed with an error");

                auto flags = response->flags();
                co_return rpc::tuple(bytes(), std::optional(forward_cql_prepare_error{
                    .response_body = std::move(*response.get()).extract_body(),
                    .response_flags = flags,
                }));
            }
            auto prepare_id = _query_processor.local().compute_id(req.query_string, qs.get_client_state().get_raw_keyspace(), req.dialect).key();
            clogger.trace("Successfully prepared statement {} from forward request", prepare_id);
            co_return rpc::tuple(std::move(prepare_id), std::optional<forward_cql_prepare_error>());
        });
}

future<> cql_forwarding_service::uninit_messaging_service() {
    co_await ser::forward_cql_rpc_verbs::unregister(&_ms);
}

future<forward_cql_execute_response> cql_forwarding_service::handle_forward_execute(
    service::query_state& qs, forward_cql_execute_request& req, std::optional<db::timeout_clock::time_point> deadline)
{
    auto opcode = static_cast<cql_binary_opcode>(req.opcode);

    // Build non-owning temporary_buffer fragments over the bytes_ostream chunks.
    // req is passed by reference and outlives the istream, so null deleters are safe.
    std::vector<temporary_buffer<char>> fragments;
    for (bytes_view frag : req.request_buffer.fragments()) {
        fragments.emplace_back(
            const_cast<char*>(reinterpret_cast<const char*>(frag.data())),
            frag.size(),
            deleter{}
        );
    }
    fragmented_temporary_buffer::istream is(fragments, req.request_buffer.size());

    bytes_ostream temp_linearization_buffer;
    request_reader in(std::move(is), temp_linearization_buffer);

    auto get_abort_source = [&service = container()] () -> seastar::abort_source& {
        return service.local()._abort_source;
    };
    auto result = co_await coroutine::try_future(_processor.process(
        0, // stream is only used when writing the response to the client and we handle it on the forwarding node. Here we only prepare the response body
        in,
        qs.get_client_state(),
        empty_service_permit(),
        qs.get_trace_state(),
        opcode,
        req.cql_version,
        req.dialect,
        api::missing_timestamp,
        _stats_key,
        std::move(get_abort_source),
        std::move(req.cached_fn_calls),
        deadline,
        cql_processor::handling_node_bounce::yes));

    if (auto* bounce_msg = std::get_if<cql_processor::result_with_bounce>(&result)) {
        auto host = (*bounce_msg)->target_host();
        auto shard = (*bounce_msg)->target_shard();
        co_return forward_cql_execute_response{
            .status = forward_cql_status::redirect,
            .target_host = host,
            .target_shard = shard,
        };
    }

    auto& final_result = std::get<cql_processor::result_with_foreign_response_ptr>(result);

    if (!final_result) {
        co_return co_await coroutine::try_future(final_result.assume_error().as_exception_future<forward_cql_execute_response>());
    }

    auto response = std::move(final_result).assume_value();
    clogger.trace("Execution of forwarded request succeeded");
    tracing::trace(qs.get_trace_state(), "Execution of forwarded request succeeded");

    auto flags = response->flags();
    co_return forward_cql_execute_response{
        .status = forward_cql_status::success,
        .response_body = std::move(*response.get()).extract_body(),
        .response_flags = flags,
    };
}

// Translates the failure of an RPC which forwards a request to `host` into the error which the
// client gets. After an RPC timeout or a closed connection, it is unknown whether the request was
// executed, so the client gets a timeout or a failure of a write or a read, as when a replica
// does not answer, and on_forwarding_finished learns that `host` did not answer. Any other error
// is returned unchanged.
static std::exception_ptr translate_forwarding_error(std::exception_ptr eptr, locator::host_id host, bool is_write, db::consistency_level cl,
        const locator::host_id_or_exception_callback& on_forwarding_finished) {
    if (try_catch<seastar::rpc::timeout_error>(eptr)) {
        clogger.debug("Forwarding CQL request to {} failed due to RPC timeout. Will return blanket timeout exception", host);
        if (on_forwarding_finished) {
            on_forwarding_finished(eptr);
        }
        return is_write
            ? std::make_exception_ptr(exceptions::mutation_write_timeout_exception(
                format("Write request timed out while forwarding to {}", host), cl, 0, 1, db::write_type::SIMPLE))
            : std::make_exception_ptr(exceptions::read_timeout_exception(
                format("Read request timed out while forwarding to {}", host), cl, 0, 1, false));
    }
    if (try_catch<seastar::rpc::closed_error>(eptr)) {
        clogger.debug("Forwarding CQL request to {} failed due to RPC closed connection. Will return blanket failure exception", host);
        if (on_forwarding_finished) {
            on_forwarding_finished(eptr);
        }
        return is_write
            ? std::make_exception_ptr(exceptions::mutation_write_failure_exception(
                format("Write request failed while forwarding to {}", host), cl, 0, 1, 1, db::write_type::SIMPLE))
            : std::make_exception_ptr(exceptions::read_failure_exception(
                format("Read request failed while forwarding to {}", host), cl, 0, 1, 1, false));
    }
    clogger.debug("Forwarding CQL request to {} failed with an unexpected error: {}. Will return this error to the client", host, eptr);
    return eptr;
}

future<foreign_ptr<std::unique_ptr<cql_transport::response>>>
cql_processor::forward_cql(
    locator::host_id target_host,
    unsigned target_shard,
    seastar::lowres_clock::time_point timeout,
    bool is_write,
    db::consistency_level cl,
    uint16_t stream,
    tracing::trace_state_ptr trace_state,
    forward_cql_execute_request req,
    seastar::abort_source& as,
    const locator::host_id_or_exception_callback& on_forwarding_finished)
{
    clogger.trace("Forwarding CQL request to {} shard {}", target_host, target_shard);
    tracing::trace(trace_state, "Forwarding CQL request to {} shard {}", target_host, target_shard);

    locator::host_id current_host = target_host;
    unsigned current_shard = target_shard;

    while (true) {
        auto response_fut = co_await coroutine::as_future(ser::forward_cql_rpc_verbs::send_forward_cql_execute(&_ms, current_host, timeout, current_shard, req));

        if (response_fut.failed()) {
            co_return coroutine::exception(translate_forwarding_error(response_fut.get_exception(), current_host, is_write, cl, on_forwarding_finished));
        }

        auto response = response_fut.get();
        switch (response.status) {
        case forward_cql_status::success:
            _stats.requests_forwarded_successfully++;
            clogger.trace("Forwarded CQL request executed successfully on replica: {}", target_host);
            tracing::trace(trace_state, "Forwarded CQL request executed successfully on replica: {}", target_host);
            if (on_forwarding_finished) {
                on_forwarding_finished(current_host);
            }
            co_return std::make_unique<cql_transport::response>(stream, cql_binary_opcode::RESULT, response.response_flags, std::move(response.response_body));
        case forward_cql_status::error: {
            _stats.requests_forwarded_failed++;
            clogger.trace("Forwarded CQL request failed on replica: {}", target_host);
            tracing::trace(trace_state, "Forwarded CQL request failed on replica: {}", target_host);
            auto result = std::make_unique<cql_transport::response>(stream, cql_binary_opcode::ERROR,
                                                        response.response_flags, std::move(response.response_body));
            if (response.timeout) {
                co_return co_await sleep_until_timeout_passes(*response.timeout, std::move(result), as);
            }
            co_return std::move(result);
        }
        case forward_cql_status::prepared_not_found: {
            _stats.requests_forwarded_prepared_not_found++;
            cql3::prepared_cache_key_type cache_key(std::move(response.prepared_id), req.dialect);

            auto prepared = _query_processor.local().get_prepared(cache_key);
            if (!prepared) {
                clogger.info("Prepared statement with cache key {} not found locally for prepare request, cannot prepare on target {}", cache_key.key(), current_host);
                co_return coroutine::exception(std::make_exception_ptr(exceptions::prepared_query_not_found_exception(cache_key.key())));
            }

            tracing::trace(trace_state, "Prepared statement not found on target, preparing query on target node");
            clogger.trace("Prepared statement {} not found on {}, preparing query on target node", cache_key.key(), current_host);

            forward_cql_prepare_request prepare_req{
                .query_string = prepared->statement->raw_cql_statement,
                .client_state = req.client_state,
                .trace_info = req.trace_info,
                .dialect = req.dialect,
                .cql_version = req.cql_version,
            };

            auto prepare_fut = co_await coroutine::as_future(ser::forward_cql_rpc_verbs::send_forward_cql_prepare(&_ms, current_host, timeout, prepare_req));
            if (prepare_fut.failed()) {
                co_return coroutine::exception(translate_forwarding_error(prepare_fut.get_exception(), current_host, is_write, cl, on_forwarding_finished));
            }
            auto [prepared_id, prepare_error] = prepare_fut.get();

            if (prepare_error) {
                _stats.requests_forwarded_failed++;
                clogger.trace("Preparing forwarded CQL request failed on replica: {}", current_host);
                tracing::trace(trace_state, "Preparing forwarded CQL request failed on replica: {}", current_host);
                co_return std::make_unique<cql_transport::response>(stream, cql_binary_opcode::ERROR,
                                                        prepare_error->response_flags, std::move(prepare_error->response_body));
            }

            if (prepared_id != cache_key.key()) {
                on_internal_error(clogger, format("Prepared ID returned from target node does not match local prepared ID for the same query. Local ID: {}, Target ID: {}", cache_key.key(), prepared_id));
            }
            continue;
        }
        case forward_cql_status::redirect:
            _stats.requests_forwarded_redirected++;
            tracing::trace(trace_state, "Target node redirecting to {} shard {}", response.target_host, response.target_shard);
            clogger.trace("Redirect from {} to {} shard {}", current_host, response.target_host, response.target_shard);
            current_host = response.target_host;
            current_shard = response.target_shard;
            continue;
        }
    }
}

shared_ptr<generic_server::connection>
cql_server::make_connection(socket_address server_addr, connected_socket&& fd, socket_address addr, named_semaphore& sem, semaphore_units<named_semaphore_exception_factory> initial_sem_units) {
    return make_shared<connection>(*this, server_addr, std::move(fd), std::move(addr), sem, std::move(initial_sem_units));
}

unsigned
cql_server::connection::frame_size() const {
    return 9;
}

utils::result_with_exception<cql_binary_frame_v3, exceptions::protocol_exception, cql_frame_error>
cql_server::connection::parse_frame(temporary_buffer<char> buf) const {
    if (buf.size() != frame_size()) {
        return cql_frame_error();
    }
    cql_binary_frame_v3 v3;
    switch (_version) {
    case 3:
    case 4: {
        cql_binary_frame_v3 raw = read_unaligned<cql_binary_frame_v3>(buf.get());
        v3 = net::ntoh(raw);
        break;
    }
    default:
        return exceptions::protocol_exception(format("Invalid or unsupported protocol version: {:d}", _version));
    }
    if (v3.version != _version) {
        return exceptions::protocol_exception(format("Invalid message version. Got {:d} but previous messages on this connection had version {:d}", v3.version, _version));
    }
    return v3;
}

future<std::optional<cql_binary_frame_v3>>
cql_server::connection::read_frame() {
    using ret_type = std::optional<cql_binary_frame_v3>;
    if (!_version) {
        // We don't know the frame size before reading the first frame,
        // so read just one byte, and then read the rest of the frame.
        return _read_buf.read_exactly(1).then([this] (temporary_buffer<char> buf) {
            if (buf.empty()) {
                return make_ready_future<ret_type>();
            }
            _version = buf[0];
            if (_version < 3 || _version > current_version) {
                auto client_version = _version;
                _version = current_version;
                return make_exception_future<ret_type>(exceptions::protocol_exception(format("Invalid or unsupported protocol version: {:d}", client_version)));
            }

            return _read_buf.read_exactly(frame_size() - 1).then([this] (temporary_buffer<char> tail) {
                temporary_buffer<char> full(frame_size());
                full.get_write()[0] = _version;
                std::copy(tail.get(), tail.get() + tail.size(), full.get_write() + 1);
                auto frame = parse_frame(std::move(full));
                if (!frame) {
                    return std::move(frame).assume_error().as_exception_future<ret_type>();
                }
                // This is the very first frame, so reject obviously incorrect frames, to
                // avoid allocating large amounts of memory for the message body
                if (frame.value().length > 100'000) {
                    // The STARTUP message body is a [string map] containing just a few options,
                    // so it should be smaller that 100kB. See #4366.
                    return make_exception_future<ret_type>(exceptions::protocol_exception(format("Initial message size too large ({:d}), rejecting as invalid", uint32_t(frame.value().length))));
                }
                return make_ready_future<ret_type>(std::move(frame).value());
            });
        });
    } else {
        // Not the first frame, so we know the size.
        return _read_buf.read_exactly(frame_size()).then([this] (temporary_buffer<char> buf) {
            if (buf.empty()) {
                return make_ready_future<ret_type>();
            }
            auto frame = parse_frame(std::move(buf));
            if (!frame) {
                return std::move(frame).assume_error().as_exception_future<ret_type>();
            };
            return make_ready_future<ret_type>(std::move(frame).value());
        });
    }
}

// This function intentionally sleeps to the end of the query timeout in CQL server.
// It was introduced to remove similar waiting in storage_proxy (ref. scylladb#3699),
// because storage proxy was blocking ERM (thus topology changes).
future<foreign_ptr<std::unique_ptr<cql_server::response>>> cql_processor::sleep_until_timeout_passes(const seastar::lowres_clock::time_point& timeout, foreign_ptr<std::unique_ptr<cql_server::response>>&& resp, seastar::abort_source& as) {
    auto time_left = timeout - seastar::lowres_clock::now();
    return seastar::sleep_abortable(time_left, as).then_wrapped([resp = std::move(resp)](auto&& f) mutable {
        if (f.failed()) {
            clogger.debug("Got exception {} while waiting for a request timeout.", f.get_exception());
        }
        // Return timeout error no matter if sleep was aborted or not
        return utils::result_into_future<result_with_foreign_response_ptr>(std::move(resp));
    });
}

static std::unique_ptr<cql_server::response> make_unavailable_error(int16_t stream, exceptions::exception_code err, sstring msg, db::consistency_level cl, int32_t required, int32_t alive, const tracing::trace_state_ptr& tr_state)
{
    auto response = std::make_unique<cql_server::response>(stream, cql_binary_opcode::ERROR, tr_state);
    response->write_int(static_cast<int32_t>(err));
    response->write_string(msg);
    response->write_consistency(cl);
    response->write_int(required);
    response->write_int(alive);
    return response;
}

static std::unique_ptr<cql_server::response> make_read_timeout_error(int16_t stream, exceptions::exception_code err, sstring msg, db::consistency_level cl, int32_t received, int32_t blockfor, bool data_present, const tracing::trace_state_ptr& tr_state)
{
    auto response = std::make_unique<cql_server::response>(stream, cql_binary_opcode::ERROR, tr_state);
    response->write_int(static_cast<int32_t>(err));
    response->write_string(msg);
    response->write_consistency(cl);
    response->write_int(received);
    response->write_int(blockfor);
    response->write_byte(data_present);
    return response;
}

std::optional<failure_reason_map> cql_processor::make_failure_reason_map(const exceptions::request_failure_exception& ex, const service::client_state& client_state) const {
    if (!client_state.is_protocol_extension_set(cql_protocol_extension::FAILURE_REASON_MAP)) {
        return std::nullopt;
    }
    failure_reason_map map;
    map.reserve(ex.failed_replicas.size());
    for (const auto& [replica, reason] : ex.failed_replicas) {
        if (auto ip = _gossiper.get_address_map().find(replica)) {
            map.emplace_back(ip->addr(), std::to_underlying(reason));
        } else {
            clogger.debug("Omitting failed replica {} from the failure reason map: its address is unknown", replica);
        }
    }
    return map;
}

// Writes <numfailures>, or <reason_map> if the client negotiated SCYLLA_FAILURE_REASON_MAP.
static void write_failures(cql_server::response& response, int32_t numfailures, const std::optional<failure_reason_map>& reason_map) {
    if (!reason_map) {
        response.write_int(numfailures);
        return;
    }
    response.write_int(int32_t(reason_map->size()));
    for (const auto& [addr, code] : *reason_map) {
        response.write_inetaddr(addr);
        response.write_short(code);
    }
}

static std::unique_ptr<cql_server::response> make_read_failure_error(int16_t stream, exceptions::exception_code err, sstring msg, db::consistency_level cl, int32_t received, int32_t numfailures,
        const std::optional<failure_reason_map>& reason_map, int32_t blockfor, bool data_present, const tracing::trace_state_ptr& tr_state, cql_protocol_version_type version)
{
    if (version < 4) {
        return make_read_timeout_error(stream, exceptions::exception_code::READ_TIMEOUT, std::move(msg), cl, received, blockfor, data_present, tr_state);
    }
    auto response = std::make_unique<cql_server::response>(stream, cql_binary_opcode::ERROR, tr_state);
    response->write_int(static_cast<int32_t>(err));
    response->write_string(msg);
    response->write_consistency(cl);
    response->write_int(received);
    response->write_int(blockfor);
    write_failures(*response, numfailures, reason_map);
    response->write_byte(data_present);
    return response;
}

static std::unique_ptr<cql_server::response> make_mutation_write_timeout_error(int16_t stream, exceptions::exception_code err, sstring msg, db::consistency_level cl, int32_t received, int32_t blockfor, db::write_type type, const tracing::trace_state_ptr& tr_state)
{
    auto response = std::make_unique<cql_server::response>(stream, cql_binary_opcode::ERROR, tr_state);
    response->write_int(static_cast<int32_t>(err));
    response->write_string(msg);
    response->write_consistency(cl);
    response->write_int(received);
    response->write_int(blockfor);
    response->write_string(format("{}", type));
    return response;
}

static std::unique_ptr<cql_server::response> make_mutation_write_failure_error(int16_t stream, exceptions::exception_code err, sstring msg, db::consistency_level cl, int32_t received, int32_t numfailures,
        const std::optional<failure_reason_map>& reason_map, int32_t blockfor, db::write_type type, const tracing::trace_state_ptr& tr_state, cql_protocol_version_type version)
{
    if (version < 4) {
        return make_mutation_write_timeout_error(stream, exceptions::exception_code::WRITE_TIMEOUT, std::move(msg), cl, received, blockfor, type, tr_state);
    }
    auto response = std::make_unique<cql_server::response>(stream, cql_binary_opcode::ERROR, tr_state);
    response->write_int(static_cast<int32_t>(err));
    response->write_string(msg);
    response->write_consistency(cl);
    response->write_int(received);
    response->write_int(blockfor);
    write_failures(*response, numfailures, reason_map);
    response->write_string(format("{}", type));
    return response;
}

static std::unique_ptr<cql_server::response> make_already_exists_error(int16_t stream, exceptions::exception_code err, sstring msg, sstring ks_name, sstring cf_name, const tracing::trace_state_ptr& tr_state)
{
    auto response = std::make_unique<cql_server::response>(stream, cql_binary_opcode::ERROR, tr_state);
    response->write_int(static_cast<int32_t>(err));
    response->write_string(msg);
    response->write_string(ks_name);
    response->write_string(cf_name);
    return response;
}

static std::unique_ptr<cql_server::response> make_unprepared_error(int16_t stream, exceptions::exception_code err, sstring msg, bytes id, const tracing::trace_state_ptr& tr_state)
{
    auto response = std::make_unique<cql_server::response>(stream, cql_binary_opcode::ERROR, tr_state);
    response->write_int(static_cast<int32_t>(err));
    response->write_string(msg);
    response->write_short_bytes(id);
    return response;
}

static std::unique_ptr<cql_server::response> make_function_failure_error(int16_t stream, exceptions::exception_code err, sstring msg, sstring ks_name, sstring func_name, std::vector<sstring> args, const tracing::trace_state_ptr& tr_state)
{
    auto response = std::make_unique<cql_server::response>(stream, cql_binary_opcode::ERROR, tr_state);
    response->write_int(static_cast<int32_t>(err));
    response->write_string(msg);
    response->write_string(ks_name);
    response->write_string(func_name);
    response->write_string_list(args);
    return response;
}

static std::unique_ptr<cql_server::response> make_error(int16_t stream, exceptions::exception_code err, sstring msg, const tracing::trace_state_ptr& tr_state)
{
    auto response = std::make_unique<cql_server::response>(stream, cql_binary_opcode::ERROR, tr_state);
    response->write_int(static_cast<int32_t>(err));
    response->write_string(msg);
    return response;
}

static std::unique_ptr<cql_server::response> make_rate_limit_error(int16_t stream, exceptions::exception_code err, sstring msg, db::operation_type op_type, bool rejected_by_coordinator, const tracing::trace_state_ptr& tr_state, bool has_rate_limit_extension)
{
    if (!has_rate_limit_extension) {
        return make_error(stream, exceptions::exception_code::CONFIG_ERROR, std::move(msg), tr_state);
    }

    auto response = std::make_unique<cql_server::response>(stream, cql_binary_opcode::ERROR, tr_state);
    response->write_int(static_cast<int32_t>(err));
    response->write_string(msg);
    response->write_byte(static_cast<uint8_t>(op_type));
    response->write_byte(static_cast<uint8_t>(rejected_by_coordinator));
    return response;
}

void cql_processor::count_error(exceptions::exception_code code) noexcept {
    try { ++_stats.errors[code]; } catch(...) {}
}

std::optional<seastar::lowres_clock::time_point> cql_processor::timeout_for_sleep(std::exception_ptr eptr) const {
    if (auto* exp = try_catch<exceptions::read_failure_exception_with_timeout>(eptr)) {
        return exp->_timeout;
    }
    return std::nullopt;
}

std::unique_ptr<cql_server::response> cql_processor::handle_exception(int16_t stream, std::exception_ptr eptr, const tracing::trace_state_ptr& trace_state, cql_protocol_version_type version, const service::client_state& client_state) {
    if (auto* exp = try_catch<exceptions::unavailable_exception>(eptr)) {
        clogger.debug("{}: request resulted in unavailable_error, stream {}, code {}, message [{}]",
            client_state.get_remote_address(), stream, exp->code(), exp->what());
        try { ++_stats.errors[exp->code()]; } catch(...) {}
        return make_unavailable_error(stream, exp->code(), exp->what(), exp->consistency, exp->required, exp->alive, trace_state);
    } else if (auto* exp = try_catch<exceptions::read_failure_exception_with_timeout>(eptr)) {
        clogger.debug("{}: request resulted in read_failure_exception_with_timeout, stream {}, code {}, message [{}]",
            client_state.get_remote_address(), stream, exp->code(), exp->what());
        try { ++_stats.errors[exp->code()]; } catch(...) {}
        // Return read timeout exception, as we wait here until the timeout passes
        return make_read_timeout_error(stream, exp->_timeout_exception.code(), exp->_timeout_exception.what(), exp->_timeout_exception.consistency, exp->_timeout_exception.received, exp->_timeout_exception.block_for, exp->_timeout_exception.data_present, trace_state);
    } else if (auto* exp = try_catch<exceptions::read_timeout_exception>(eptr)) {
        clogger.debug("{}: request resulted in read_timeout_error, stream {}, code {}, message [{}]",
            client_state.get_remote_address(), stream, exp->code(), exp->what());
        try { ++_stats.errors[exp->code()]; } catch(...) {}
        return make_read_timeout_error(stream, exp->code(), exp->what(), exp->consistency, exp->received, exp->block_for, exp->data_present, trace_state);
    } else if (auto* exp = try_catch<exceptions::read_failure_exception>(eptr)) {
        clogger.debug("{}: request resulted in read_failure_error, stream {}, code {}, message [{}]",
            client_state.get_remote_address(), stream, exp->code(), exp->what());
        try { ++_stats.errors[exp->code()]; } catch(...) {}
        return make_read_failure_error(stream, exp->code(), exp->what(), exp->consistency, exp->received, exp->failures, make_failure_reason_map(*exp, client_state),
                exp->block_for, exp->data_present, trace_state, version);
    } else if (auto* exp = try_catch<exceptions::mutation_write_timeout_exception>(eptr)) {
        clogger.debug("{}: request resulted in mutation_write_timeout_error, stream {}, code {}, message [{}]",
            client_state.get_remote_address(), stream, exp->code(), exp->what());
        try { ++_stats.errors[exp->code()]; } catch(...) {}
        return make_mutation_write_timeout_error(stream, exp->code(), exp->what(), exp->consistency, exp->received, exp->block_for, exp->type, trace_state);
    } else if (auto* exp = try_catch<exceptions::mutation_write_failure_exception>(eptr)) {
        clogger.debug("{}: request resulted in mutation_write_failure_error, stream {}, code {}, message [{}]",
            client_state.get_remote_address(), stream, exp->code(), exp->what());
        try { ++_stats.errors[exp->code()]; } catch(...) {}
        return make_mutation_write_failure_error(stream, exp->code(), exp->what(), exp->consistency, exp->received, exp->failures, make_failure_reason_map(*exp, client_state),
                exp->block_for, exp->type, trace_state, version);
    } else if (auto* exp = try_catch<exceptions::already_exists_exception>(eptr)) {
        clogger.debug("{}: request resulted in already_exists_error, stream {}, code {}, message [{}]",
            client_state.get_remote_address(), stream, exp->code(), exp->what());
        try { ++_stats.errors[exp->code()]; } catch(...) {}
        return make_already_exists_error(stream, exp->code(), exp->what(), exp->ks_name, exp->cf_name, trace_state);
    } else if (auto* exp = try_catch<exceptions::prepared_query_not_found_exception>(eptr)) {
        clogger.debug("{}: request resulted in unprepared_error, stream {}, code {}, message [{}]",
            client_state.get_remote_address(), stream, exp->code(), exp->what());
        try { ++_stats.errors[exp->code()]; } catch(...) {}
        return make_unprepared_error(stream, exp->code(), exp->what(), exp->id, trace_state);
    } else if (auto* exp = try_catch<exceptions::function_execution_exception>(eptr)) {
        clogger.debug("{}: request resulted in function_failure_error, stream {}, code {}, message [{}]",
            client_state.get_remote_address(), stream, exp->code(), exp->what());
        try { ++_stats.errors[exp->code()]; } catch(...) {}
        return make_function_failure_error(stream, exp->code(), exp->what(), exp->ks_name, exp->func_name, exp->args, trace_state);
    } else if (auto* exp = try_catch<exceptions::rate_limit_exception>(eptr)) {
        clogger.debug("{}: request resulted in rate_limit_error, stream {}, code {}, message [{}]",
            client_state.get_remote_address(), stream, exp->code(), exp->what());
        try { ++_stats.errors[exp->code()]; } catch(...) {}
        return make_rate_limit_error(stream, exp->code(), exp->what(), exp->op_type, exp->rejected_by_coordinator, trace_state, client_state.is_protocol_extension_set(cql_protocol_extension::RATE_LIMIT_ERROR));
    } else if (auto* exp = try_catch<exceptions::cassandra_exception>(eptr)) {
        clogger.debug("{}: request resulted in cassandra_error, stream {}, code {}, message [{}]",
            client_state.get_remote_address(), stream, exp->code(), exp->what());
        // Note: the CQL protocol specifies that many types of errors have
        // mandatory parameters. These cassandra_exception subclasses MUST
        // be handled above. This default "cassandra_exception" case is
        // only appropriate for the specific types of errors which do not have
        // additional information, such as invalid_request_exception.
        // TODO: consider listing those types explicitly, instead of the
        // catch-all type cassandra_exception.
        try { ++_stats.errors[exp->code()]; } catch(...) {}
        return make_error(stream, exp->code(), exp->what(), trace_state);
    } else if (auto* exp = try_catch<std::exception>(eptr)) {
        clogger.debug("{}: request resulted in error, stream {}, message [{}]",
            client_state.get_remote_address(), stream, exp->what());
        try { ++_stats.errors[exceptions::exception_code::SERVER_ERROR]; } catch(...) {}
        sstring msg = exp->what();
        try {
            std::rethrow_if_nested(*exp);
        } catch (...) {
            msg = seastar::format("{}: {:t}", msg, std::current_exception());
        }
        return make_error(stream, exceptions::exception_code::SERVER_ERROR, msg, trace_state);
    } else {
        clogger.debug("{}: request resulted in unknown error, stream {}",
            client_state.get_remote_address(), stream);
        try { ++_stats.errors[exceptions::exception_code::SERVER_ERROR]; } catch(...) {}
        return make_error(stream, exceptions::exception_code::SERVER_ERROR, "unknown error", trace_state);
    }
}

cql_protocol_extension_enum_set cql_server::connection::supported_cql_protocol_extensions() const {
    auto exts = cql_protocol_extension_enum_set::full();
    // The tablets routing protocol extensions return the routing information
    // in the custom payload of a response, which only exists in CQLv4.
    if (_version != 4) {
        exts.remove(cql_protocol_extension::TABLETS_ROUTING_V1);
        exts.remove(cql_protocol_extension::TABLETS_ROUTING_V2_EXPERIMENTAL);
    }
    const bool strongly_consistent_tables = _server._query_processor.local().db().get_config().check_experimental(db::experimental_features_t::feature::STRONGLY_CONSISTENT_TABLES);
    if (!strongly_consistent_tables) {
        exts.remove(cql_protocol_extension::TABLETS_ROUTING_V2_EXPERIMENTAL);
    }
    return exts;
}

future<foreign_ptr<std::unique_ptr<cql_server::response>>>
    cql_server::connection::process_request_one(fragmented_temporary_buffer::istream fbuf, uint8_t op, uint16_t stream, uint8_t flags, service::client_state& client_state, tracing_request_type tracing_request, service_permit permit, api::timestamp_type request_start_timestamp) {
    using auth_state = service::client_state::auth_state;

    auto cqlop = static_cast<cql_binary_opcode>(op);
    tracing::trace_state_props_set trace_props;

    trace_props.set_if<tracing::trace_state_props::log_slow_query>(tracing::tracing::get_local_tracing_instance().slow_query_tracing_enabled());
    trace_props.set_if<tracing::trace_state_props::full_tracing>(tracing_request != tracing_request_type::not_requested);
    tracing::trace_state_ptr trace_state;

    if (trace_props) {
        if (cqlop == cql_binary_opcode::QUERY ||
            cqlop == cql_binary_opcode::PREPARE ||
            cqlop == cql_binary_opcode::EXECUTE ||
            cqlop == cql_binary_opcode::BATCH) {
            trace_props.set_if<tracing::trace_state_props::write_on_close>(tracing_request == tracing_request_type::write_on_close);
            trace_state = tracing::tracing::get_local_tracing_instance().create_session(tracing::trace_type::QUERY, trace_props);
        }
    }

    cql_sg_stats::request_kind_stats& cql_stats = _server.get_cql_opcode_stats(cqlop);
    tracing::set_request_size(trace_state, fbuf.bytes_left());
    cql_stats.request_size.add(fbuf.bytes_left());

    auto linearization_buffer = std::make_unique<bytes_ostream>();
    auto linearization_buffer_ptr = linearization_buffer.get();
    return futurize_invoke([this, cqlop, stream, flags, &fbuf, &client_state, linearization_buffer_ptr, permit = std::move(permit), trace_state, request_start_timestamp] () mutable {
        // When using authentication, we need to ensure we are doing proper state transitions,
        // i.e. we cannot simply accept any query/exec ops unless auth is complete
        switch (client_state.get_auth_state()) {
            case auth_state::UNINITIALIZED:
                if (cqlop != cql_binary_opcode::STARTUP && cqlop != cql_binary_opcode::OPTIONS) {
                    return make_exception_future<process_fn_return_type>(exceptions::protocol_exception(format("Unexpected message {:d}, expecting STARTUP or OPTIONS", int(cqlop))));
                }
                break;
            case auth_state::AUTHENTICATION:
                // Support both SASL auth from protocol v2 and the older style Credentials auth from v1
                if (cqlop != cql_binary_opcode::AUTH_RESPONSE && cqlop != cql_binary_opcode::CREDENTIALS) {
                    return make_exception_future<process_fn_return_type>(exceptions::protocol_exception(format("Unexpected message {:d}, expecting {}", int(cqlop), "SASL_RESPONSE")));
                }
                break;
            case auth_state::READY: default:
                if (cqlop == cql_binary_opcode::STARTUP) {
                    return make_exception_future<process_fn_return_type>(exceptions::protocol_exception("Unexpected message STARTUP, the connection is already initialized"));
                }
                break;
        }

        tracing::set_username(trace_state, client_state.user());

        auto wrap_in_foreign = [] (future<std::unique_ptr<cql_server::response>> f) -> future<process_fn_return_type> {
            return f.then([] (std::unique_ptr<cql_server::response> p) {
                return make_ready_future<process_fn_return_type>(make_foreign(std::move(p)));
            });
        };
        auto in = request_reader(std::move(fbuf), *linearization_buffer_ptr);

        // Skip over the custom payload so the opcode parser reads from the
        // correct position in the frame body.
        if ((flags & cql_frame_flags::custom_payload) && _version >= 4) {
            auto payload = in.read_string_bytes_map();
            if (!payload) [[unlikely]] {
                return make_exception_future<process_fn_return_type>(std::move(payload).assume_error());
            }
        }

        switch (cqlop) {
        case cql_binary_opcode::STARTUP:       return wrap_in_foreign(process_startup(stream, std::move(in), client_state, trace_state));
        case cql_binary_opcode::AUTH_RESPONSE: return wrap_in_foreign(process_auth_response(stream, std::move(in), client_state, trace_state));
        case cql_binary_opcode::OPTIONS:       return wrap_in_foreign(process_options(stream, std::move(in), client_state, trace_state));
        case cql_binary_opcode::PREPARE:       return wrap_in_foreign(process_prepare(stream, std::move(in), client_state, trace_state));
        case cql_binary_opcode::REGISTER:      return wrap_in_foreign(process_register(stream, std::move(in), client_state, trace_state));
        case cql_binary_opcode::QUERY:
        case cql_binary_opcode::EXECUTE:
        case cql_binary_opcode::BATCH:
            return _server.process(stream, std::move(in), client_state, std::move(permit), trace_state, cqlop,
                                            _version, get_dialect(), request_start_timestamp);
        default:                               return make_exception_future<process_fn_return_type>(exceptions::protocol_exception(format("Unknown opcode {:d}", int(cqlop))));
        }
    }).then_wrapped([this, cqlop, &cql_stats, stream, &client_state, linearization_buffer = std::move(linearization_buffer), trace_state] (future<process_fn_return_type> f) {
        auto stop_trace = defer([&] noexcept {
            tracing::stop_foreground(trace_state);
        });
        return seastar::futurize_invoke([&] () {
            if (f.failed()) {
                return make_exception_future<foreign_ptr<std::unique_ptr<cql_server::response>>>(std::move(f).get_exception());
            }

            result_with_foreign_response_ptr res = std::get<result_with_foreign_response_ptr>(f.get());
            if (!res) {
                return std::move(res).assume_error().as_exception_future<foreign_ptr<std::unique_ptr<cql_server::response>>>();
            }

            auto response = std::move(res).assume_value();
            auto res_op = response->opcode();

            // and modify state now that we've generated a response.
            switch (client_state.get_auth_state()) {
            case auth_state::UNINITIALIZED:
                if (cqlop == cql_binary_opcode::STARTUP) {
                    if (res_op == cql_binary_opcode::AUTHENTICATE) {
                        client_state.set_auth_state(auth_state::AUTHENTICATION);
                    } else if (res_op == cql_binary_opcode::READY) {
                        client_state.set_auth_state(auth_state::READY);
                    }
                }
                break;
            case auth_state::AUTHENTICATION:
                // Support both SASL auth from protocol v2 and the older style Credentials auth from v1
                if (cqlop != cql_binary_opcode::AUTH_RESPONSE && cqlop != cql_binary_opcode::CREDENTIALS) {
                    return make_exception_future<foreign_ptr<std::unique_ptr<cql_server::response>>>(exceptions::protocol_exception(format("Unexpected message {:d}, expecting AUTH_RESPONSE or CREDENTIALS", int(cqlop))));
                }
                if (res_op == cql_binary_opcode::READY || res_op == cql_binary_opcode::AUTH_SUCCESS) {
                    client_state.set_auth_state(auth_state::READY);
                }
                break;
            default:
            case auth_state::READY:
                break;
            }

            tracing::set_response_size(trace_state, response->size());
            cql_stats.response_size.add(response->size());
            return make_ready_future<foreign_ptr<std::unique_ptr<cql_server::response>>>(std::move(response));
        }).handle_exception([this, stream, &client_state, trace_state] (std::exception_ptr eptr) {
            auto response = _server._processor.handle_exception(stream, eptr, trace_state, _version, client_state);
            if (auto timeout = _server._processor.timeout_for_sleep(eptr)) {
                // Return read timeout exception, as we wait here until the timeout passes
                return _server._processor.sleep_until_timeout_passes(*timeout, std::move(response), _server._abort_source);
            }
            return utils::result_into_future<result_with_foreign_response_ptr>(std::move(response));
        });
    });
}

cql_server::connection::connection(cql_server& server, socket_address server_addr, connected_socket&& fd, socket_address addr, named_semaphore& sem, semaphore_units<named_semaphore_exception_factory> initial_sem_units)
    : generic_server::connection{server, std::move(fd), sem, std::move(initial_sem_units)}
    , _server(server)
    , _server_addr(server_addr)
    , _client_state(service::client_state::external_tag{}, server._auth_service, &server._sl_controller, server.timeout_config(), addr, bool(server._used_by_maintenance_socket), &server._abort_source)
    , _current_scheduling_group(server.get_scheduling_group_for_new_connection())
{
    ++_server._stats.connects;
    ++_server._stats.connections;
    if (clogger.is_enabled(logging::log_level::trace)) {
        const auto ip = get_client_state().get_client_address().addr();
        const auto port = get_client_state().get_client_port();
        clogger.trace("Advertising new connection from CQL client {}:{}", ip, port);
    }
}

cql_server::connection::~connection() {
    _server._notifier->unregister_connection(this);
    --_server._stats.connections;
    if (clogger.is_enabled(logging::log_level::trace)) {
        const auto ip = get_client_state().get_client_address().addr();
        const auto port = get_client_state().get_client_port();
        clogger.trace("Advertising disconnection of CQL client {}:{}", ip, port);
    }
}

client_data cql_server::connection::make_client_data() const {
    client_data cd;
    cd.ip = _client_state.get_client_address().addr();
    cd.port = _client_state.get_client_port();
    cd.shard_id = this_shard_id();
    cd.protocol_version = _version;
    cd.driver_name = _client_state.get_driver_name();
    cd.driver_version = _client_state.get_driver_version();
    if (const auto user_ptr = _client_state.user(); user_ptr) {
        cd.username = user_ptr->name;
    }
    if (_ready) {
        cd.connection_stage = client_connection_stage::ready;
    } else if (_authenticating) {
        cd.connection_stage = client_connection_stage::authenticating;
    }
    cd.scheduling_group_name = _current_scheduling_group.name();
    cd.client_options = _client_state.get_client_options();

    cd.ssl_enabled = _ssl_enabled;
    cd.ssl_protocol = _ssl_protocol;
    cd.ssl_cipher_suite = _ssl_cipher_suite;

    return cd;
}

thread_local cql_server::connection::execution_stage_type
        cql_server::connection::_process_request_stage{"transport", &connection::process_request_one};

void cql_server::connection::handle_error(future<>&& f) {
    if (!f.failed()) {
        return;
    }

    std::exception_ptr eptr = f.get_exception();

    if (auto* ex = try_catch<exceptions::cassandra_exception>(eptr)) {
        clogger.debug("{}: connection error, code {}, message [{}]", _client_state.get_remote_address(), ex->code(), ex->what());
        _server._processor.count_error(ex->code());
        write_response(make_error(0, ex->code(), ex->what(), tracing::trace_state_ptr()));
    } else if (auto* ex = try_catch<std::exception>(eptr)) {
        clogger.debug("{}: connection error, message [{}]", _client_state.get_remote_address(), ex->what());
        _server._processor.count_error(exceptions::exception_code::SERVER_ERROR);
        write_response(make_error(0, exceptions::exception_code::SERVER_ERROR, ex->what(), tracing::trace_state_ptr()));
    } else {
        clogger.debug("{}: connection error, unknown error", _client_state.get_remote_address());
        _server._processor.count_error(exceptions::exception_code::SERVER_ERROR);
        write_response(make_error(0, exceptions::exception_code::SERVER_ERROR, "unknown error", tracing::trace_state_ptr()));
    }
}

future<> cql_server::connection::process_request() {
    return read_frame().then_wrapped([this] (future<std::optional<cql_binary_frame_v3>>&& v) {
        if (v.failed()) {
            return std::move(v).discard_result();
        }

        auto maybe_frame = v.get();
        if (!maybe_frame) {
            // eof
            return make_ready_future<>();
        }

        auto& f = *maybe_frame;
        auto request_start_time = db::timeout_clock::now();
        auto request_start_timestamp = lowres_server_timestamp();

        const bool allow_shedding = _client_state.get_workload_type() == service::client_state::workload_type::interactive;
        if (allow_shedding && lowres_clock::now() >= _shed_after) {
            ++_server._stats.requests_shed;
            return _read_buf.skip(f.length).then([this, stream = f.stream] {
                const char* message = "request shed due to coordinator overload";
                clogger.debug("{}: {}, stream {}", _client_state.get_remote_address(), message, uint16_t(stream));
                write_response(make_error(stream, exceptions::exception_code::OVERLOADED,
                    message, tracing::trace_state_ptr()));
                return make_ready_future<>();
            });
        }

        tracing_request_type tracing_requested = tracing_request_type::not_requested;
        if (f.flags & cql_frame_flags::tracing) {
            // If tracing is requested for a specific CQL command - flush
            // tracing info right after the command is over.
            tracing_requested = tracing_request_type::write_on_close;
        } else if (tracing::tracing::get_local_tracing_instance().trace_next_query()) {
            tracing_requested = tracing_request_type::no_write_on_close;
        }

        auto op = f.opcode;
        auto stream = f.stream;
        auto mem_estimate = f.length * 2 + 8000; // Allow for extra copies and bookkeeping
        if (mem_estimate > _server._config.max_request_size) {
            const auto message = format("request size too large (frame size {:d}; estimate {:d}; allowed {:d})",
                uint32_t(f.length), mem_estimate, _server._config.max_request_size);
            clogger.debug("{}: {}, request dropped", _client_state.get_remote_address(), message);
            write_response(make_error(stream, exceptions::exception_code::INVALID, message, tracing::trace_state_ptr()));
            return std::exchange(_ready_to_respond, make_ready_future<>())
                .then([this] { return _read_buf.close(); })
                .then([this] { return util::skip_entire_stream(_read_buf); });
        }
        // Add some upper bound estimation from previous parsing
        if (op == uint8_t(cql_binary_opcode::QUERY) || op == uint8_t(cql_binary_opcode::PREPARE)) {
            mem_estimate += _server._query_processor.local().parsing_cost_estimate();
        }
        // Cap the estimate, otherwise get_units call later would deadlock
        mem_estimate = std::min(mem_estimate, _server._total_memory);

        if (_server._stats.requests_serving > _server._config.max_concurrent_requests) {
            ++_server._stats.requests_shed;
            return _read_buf.skip(f.length).then([this, stream = f.stream] {
                const auto message = format("too many in-flight requests (configured via max_concurrent_requests_per_shard): {}",
                                            _server._stats.requests_serving);
                clogger.debug("{}: {}, request dropped", _client_state.get_remote_address(), message);
                write_response(make_error(stream, exceptions::exception_code::OVERLOADED,
                    message,
                    tracing::trace_state_ptr()));
                return make_ready_future<>();
            });
        }

        const auto shedding_timeout = std::chrono::milliseconds(50);
        auto fut = allow_shedding
                ? get_units(_server._memory_available, mem_estimate, shedding_timeout).then_wrapped([this, length = f.length] (auto f) {
                    try {
                        return make_ready_future<semaphore_units<>>(f.get());
                    } catch (semaphore_timed_out& sto) {
                        // Cancel shedding in case no more requests are going to do that on completion
                        if (_pending_requests_gate.get_count() == 0) {
                            _shed_after = lowres_clock::time_point::max();
                        }
                        return _read_buf.skip(length).then([sto = std::move(sto)] () mutable {
                            return make_exception_future<semaphore_units<>>(std::move(sto));
                        });
                    }
                })
                : get_units(_server._memory_available, mem_estimate);
        if (_server._memory_available.waiters()) {
            if (allow_shedding && _shed_after == lowres_clock::time_point::max()) {
                _shed_after = lowres_clock::now() + shedding_timeout;
            }
            ++_server._stats.requests_blocked_memory;
        }

        return fut.then_wrapped([this, length = f.length, flags = f.flags, op, stream, tracing_requested, request_start_time, request_start_timestamp] (auto mem_permit_fut) {
          if (mem_permit_fut.failed()) {
              // Ignore semaphore errors - they are expected if load shedding took place
              mem_permit_fut.ignore_ready_future();
              return make_ready_future<>();
          }
          semaphore_units<> mem_permit = mem_permit_fut.get();
          return this->read_and_decompress_frame(length, flags).then([this, op, stream, flags, tracing_requested, mem_permit = make_service_permit(std::move(mem_permit)), request_start_time, request_start_timestamp] (fragmented_temporary_buffer buf) mutable {

            ++_server._stats.requests_served;
            ++_server._stats.requests_serving;
            ++_server.get_cql_sg_stats()._requests_serving;

            _pending_requests_gate.enter();
            auto& sg_stats = _server.get_cql_sg_stats();
            auto leave = defer([this, &sg_stats] noexcept {
                --_server._stats.requests_serving;
                --sg_stats._requests_serving;
                _shed_after = lowres_clock::time_point::max();
                _pending_requests_gate.leave();
            });
            auto istream = buf.get_istream();


            // Parallelize only the performance sensitive requests:
            // QUERY, PREPARE, EXECUTE, BATCH
            bool should_paralelize = (op == uint8_t(cql_binary_opcode::QUERY) ||
                    op == uint8_t(cql_binary_opcode::PREPARE) ||
                    op == uint8_t (cql_binary_opcode::EXECUTE) ||
                    op == uint8_t(cql_binary_opcode::BATCH));

            future<foreign_ptr<std::unique_ptr<cql_server::response>>> request_process_future = should_paralelize ?
                    _process_request_stage(this, istream, op, stream, flags, seastar::ref(_client_state), tracing_requested, mem_permit, request_start_timestamp) :
                    process_request_one(istream, op, stream, flags, seastar::ref(_client_state), tracing_requested, mem_permit, request_start_timestamp);

            future<> request_response_future = request_process_future.then_wrapped([this, buf = std::move(buf), mem_permit, leave = std::move(leave), stream, request_start_time] (future<foreign_ptr<std::unique_ptr<cql_server::response>>> response_f) mutable {
                try {
                    auto& sg_stats = _server.get_cql_sg_stats();
                    size_t pending_response_size = 0;
                    if (response_f.failed()) {
                        const auto message = format("request processing failed, error [{}]", response_f.get_exception());
                        clogger.error("{}: {}", _client_state.get_remote_address(), message);
                        write_response(make_error(stream, exceptions::exception_code::SERVER_ERROR,
                                                  message,
                                                  tracing::trace_state_ptr()));
                    } else {
                        auto response = response_f.get();
                        // Account for response body size exceeding the initial estimate.
                        auto resp_size = response->size();
                        auto permit_size = mem_permit.count();
                        if (resp_size > permit_size) {
                            auto extra = resp_size - permit_size;
                            auto extra_units = consume_units(_server._memory_available, extra);
                            mem_permit.adopt(std::move(extra_units));
                        }
                        pending_response_size = resp_size;
                        sg_stats._pending_response_memory += pending_response_size;
                        write_response(std::move(response), _compression);
                    }
                    _ready_to_respond = _ready_to_respond.finally([leave = std::move(leave), permit = std::move(mem_permit), &sg_stats, pending_response_size, request_start_time] {
                        sg_stats._pending_response_memory -= pending_response_size;
                        sg_stats._request_latency.add(db::timeout_clock::now() - request_start_time);
                    });
                } catch (...) {
                    clogger.error("{}: request processing failed: {}",
                                  _client_state.get_remote_address(), std::current_exception());
                }
                maybe_update_scheduling_group_after_reclassification();
            });

            if (should_paralelize) {
                return make_ready_future<>();
            } else {
                return request_response_future;
            }
          });
        });
    });
}

// Contiguous buffers for use with compression primitives.
// Be careful when dealing with them, because they are shared and
// can be modified on preemption points.
// See the comments on reusable_buffer for a discussion.
static utils::reusable_buffer_guard input_buffer_guard() {
    using namespace std::chrono_literals;
    static thread_local utils::reusable_buffer<lowres_clock> buf(600s);
    return buf;
}
static utils::reusable_buffer_guard output_buffer_guard() {
    using namespace std::chrono_literals;
    static thread_local utils::reusable_buffer<lowres_clock> buf(600s);
    return buf;
}

future<fragmented_temporary_buffer> cql_server::connection::read_and_decompress_frame(size_t length, uint8_t flags)
{
    if (flags & cql_frame_flags::compression) {
        if (_compression == cql_compression::lz4) {
            if (length < 4) {
                return make_exception_future<fragmented_temporary_buffer>(std::runtime_error(fmt::format("CQL frame truncated: expected to have at least 4 bytes, got {}", length)));
            }
            return _buffer_reader.read_exactly(_read_buf, length).then([] (fragmented_temporary_buffer buf) {
                auto input_buffer = input_buffer_guard();
                auto output_buffer = output_buffer_guard();
                auto v = fragmented_temporary_buffer::view(buf);
                int32_t uncomp_len = read_simple<int32_t>(v);
                if (uncomp_len < 0) {
                    return make_exception_future<fragmented_temporary_buffer>(std::runtime_error("CQL frame uncompressed length is negative: " + std::to_string(uncomp_len)));
                }
                auto in = input_buffer.get_linearized_view(v);
                return utils::result_into_future(output_buffer.make_fragmented_temporary_buffer(uncomp_len, [&in] (bytes_mutable_view out) -> utils::result_with_exception<size_t, std::runtime_error> {
                    auto ret = LZ4_decompress_safe(reinterpret_cast<const char*>(in.data()), reinterpret_cast<char*>(out.data()), in.size(), out.size());
                    if (ret < 0) {
                        return bo::failure(std::runtime_error("CQL frame LZ4 uncompression failure"));
                    }
                    if (static_cast<size_t>(ret) != out.size()) {  // ret is known to be positive here
                        return bo::failure(std::runtime_error("Malformed CQL frame - provided uncompressed size different than real uncompressed size"));
                    }
                    return bo::success(static_cast<size_t>(ret));
                }));
            });
        } else if (_compression == cql_compression::snappy) {
            return _buffer_reader.read_exactly(_read_buf, length).then([] (fragmented_temporary_buffer buf) {
                auto input_buffer = input_buffer_guard();
                auto output_buffer = output_buffer_guard();
                auto in = input_buffer.get_linearized_view(fragmented_temporary_buffer::view(buf));
                size_t uncomp_len;
                if (snappy_uncompressed_length(reinterpret_cast<const char*>(in.data()), in.size(), &uncomp_len) != SNAPPY_OK) {
                    return make_exception_future<fragmented_temporary_buffer>(std::runtime_error("CQL frame Snappy uncompressed size is unknown"));
                }
                return utils::result_into_future(output_buffer.make_fragmented_temporary_buffer(uncomp_len, [&in] (bytes_mutable_view out) -> utils::result_with_exception<size_t, std::runtime_error> {
                    size_t output_len = out.size();
                    if (snappy_uncompress(reinterpret_cast<const char*>(in.data()), in.size(), reinterpret_cast<char*>(out.data()), &output_len) != SNAPPY_OK) {
                        return bo::failure(std::runtime_error("CQL frame Snappy uncompression failure"));
                    }
                    if (output_len != out.size()) {
                        return bo::failure(std::runtime_error("Malformed CQL frame - provided uncompressed size different than real uncompressed size"));
                    }
                    return bo::success(output_len);
                }));
            });
        } else {
            return make_exception_future<fragmented_temporary_buffer>(exceptions::protocol_exception("Unknown compression algorithm"));
        }
    }
    return _buffer_reader.read_exactly(_read_buf, length);
}

future<std::unique_ptr<cql_server::response>> cql_server::connection::process_startup(uint16_t stream, request_reader in, service::client_state& client_state,
        tracing::trace_state_ptr trace_state) {
    utils::result_with_exception_ptr<std::unordered_map<sstring, sstring>> o = in.read_string_map();
    if (!o) {
        co_return coroutine::exception(std::move(o).assume_error());
    }
    std::unordered_map<sstring, sstring> options = std::move(o).assume_value();
    auto compression_opt = options.find("COMPRESSION");
    if (compression_opt != options.end()) {
         auto compression = compression_opt->second;
         std::transform(compression.begin(), compression.end(), compression.begin(), ::tolower);
         if (compression == "lz4") {
             _compression = cql_compression::lz4;
         } else if (compression == "snappy") {
             _compression = cql_compression::snappy;
         } else {
             co_return coroutine::exception(std::make_exception_ptr(exceptions::protocol_exception(format("Unknown compression algorithm: {}", compression))));
         }
    }

    if (auto driver_ver_opt = options.find("DRIVER_VERSION"); driver_ver_opt != options.end()) {
        co_await _client_state.set_driver_version(_server._connection_options_keys_and_values, driver_ver_opt->second);
    }
    if (auto driver_name_opt = options.find("DRIVER_NAME"); driver_name_opt != options.end()) {
        co_await _client_state.set_driver_name(_server._connection_options_keys_and_values, driver_name_opt->second);
    }

    // Store all received client options for later exposure in the system.clients 'client_options' column
    // (a frozen map<text, text>). Options are cached to reduce memory overhead by deduplicating
    // identical key/value sets across multiple connections (e.g., same driver name/version).
    co_await _client_state.set_client_options(_server._connection_options_keys_and_values, options);

    cql_protocol_extension_enum_set cql_proto_exts;
    for (cql_protocol_extension ext : supported_cql_protocol_extensions()) {
        if (options.contains(protocol_extension_name(ext))) {
            cql_proto_exts.set(ext);
        }
    }
    _client_state.set_protocol_extensions(std::move(cql_proto_exts));
    std::unique_ptr<cql_server::response> res;
    if (auto& a = client_state.get_auth_service()->underlying_authenticator(); a.require_authentication()) {
        _authenticating = true;
        auth::session_dn_func dn_func;
        if (_ssl_enabled) {
            dn_func = [this]() -> future<std::optional<auth::certificate_info>> {
                auto dn_info = co_await tls::get_dn_information(this->_fd);
                if (dn_info) {
                    co_return auth::certificate_info{ dn_info->subject, [this]() -> future<std::string> {
                        auto altnames = co_await tls::get_alt_name_information(this->_fd);
                        auto res = fmt::format("{}", fmt::join(altnames, ","));
                        co_return res;
                    } };
                }
                co_return std::nullopt;
            };
        } else {
            dn_func = []() -> future<std::optional<auth::certificate_info>> {
                co_return std::nullopt;
            };
        }
        auto auth_fut = co_await coroutine::as_future(a.authenticate(std::move(dn_func)));
        if (auth_fut.failed()) {
            auto ex = auth_fut.get_exception();
            co_await audit::inspect_login(sstring(), client_state.get_client_address().addr(), true);
            co_return coroutine::exception(std::move(ex));
        }
        auto role_name = auth_fut.get();
        if (role_name) {
            client_state.set_login(auth::authenticated_user(*role_name));
            auto login_fut = co_await coroutine::as_future(client_state.check_user_can_login());
            if (login_fut.failed()) {
                auto login_ex = login_fut.get_exception();
                co_await audit::inspect_login(*role_name, client_state.get_client_address().addr(), true);
                co_return coroutine::exception(std::move(login_ex));
            }
            co_await audit::inspect_login(*role_name, client_state.get_client_address().addr(), false);
            client_state.maybe_update_per_service_level_params();
            update_scheduling_group();
            _authenticating = false;
            _ready = true;
            on_connection_ready();
            res = make_ready(stream, trace_state);
        } else {
            res = make_autheticate(stream, a.qualified_java_name(), trace_state);
        }
    } else {
        update_scheduling_group();
        _ready = true;
        on_connection_ready();
        res = make_ready(stream, trace_state);
    }

    co_return res;
}

void cql_server::connection::update_user_scheduling_group(const std::optional<auth::authenticated_user>& usr) {
    auto shg_grp = _server._sl_controller.get_cached_user_scheduling_group(usr);
    _current_scheduling_group = shg_grp;
    switch_tenant([this, usr] (this auto self, noncopyable_function<future<> ()> process_loop) -> future<> {
        co_return co_await _server._sl_controller.with_user_service_level(usr, std::move(process_loop));
    });
}

void cql_server::connection::update_control_connection_scheduling_group() {
    auto shg_grp = _server._sl_controller.get_driver_scheduling_group().value_or(_server._sl_controller.get_default_scheduling_group());
    _current_scheduling_group = shg_grp;
    switch_tenant([this] (this auto self, noncopyable_function<future<> ()> process_loop) -> future<> {
        co_return co_await _server._sl_controller.with_service_level(qos::service_level_controller::driver_service_level_name, std::move(process_loop));
    });
}

void cql_server::connection::update_scheduling_group() {
    if (!_client_state.is_user_connection() && _server._sl_controller.get_driver_scheduling_group()) {
        update_control_connection_scheduling_group();
    } else {
        update_user_scheduling_group(_client_state.user());
    }
}

void cql_server::connection::maybe_update_scheduling_group_after_reclassification() {
    if (_client_state.needs_scheduling_group_reclassification()) {
        _client_state.mark_reclassification_applied();
        update_scheduling_group();
    }
}

future<std::unique_ptr<cql_server::response>> cql_server::connection::process_auth_response(uint16_t stream, request_reader in, service::client_state& client_state,
        tracing::trace_state_ptr trace_state) {
    auto sasl_challenge = client_state.get_auth_service()->underlying_authenticator().new_sasl_challenge();
    utils::result_with_exception_ptr<bytes_view> buf = in.read_raw_bytes_view(in.bytes_left());
    if (!buf) {
        co_return coroutine::exception(std::move(buf).assume_error());
    }
    auto challenge = sasl_challenge->evaluate_response(buf.assume_value());
    if (!sasl_challenge->is_complete()) {
        co_return make_auth_challenge(stream, std::move(challenge), trace_state);
    }

    // The authenticator does not consult the LOGIN flag, so both checks have to
    // run before the audit record can state the outcome of the login.
    std::exception_ptr ex;
    try {
        client_state.set_login(co_await sasl_challenge->get_authenticated_user());
        update_scheduling_group();
        co_await client_state.check_user_can_login();
    } catch (...) {
        ex = std::current_exception();
    }

    co_await audit::inspect_login(sasl_challenge->get_username(), client_state.get_client_address().addr(), bool(ex));

    if (ex) {
        co_return coroutine::exception(std::move(ex));
    }

    client_state.maybe_update_per_service_level_params();
    _authenticating = false;
    _ready = true;
    on_connection_ready();
    co_return make_auth_success(stream, std::move(challenge), trace_state);
}

future<std::unique_ptr<cql_server::response>> cql_server::connection::process_options(uint16_t stream, request_reader in, service::client_state& client_state,
        tracing::trace_state_ptr trace_state) {
    return make_ready_future<std::unique_ptr<cql_server::response>>(make_supported(stream, std::move(trace_state)));
}

std::unique_ptr<cql_server::response>
make_result(int16_t stream, messages::result_message& msg, const tracing::trace_state_ptr& tr_state,
        cql_protocol_version_type version, cql_metadata_id_wrapper&& metadata_id, bool skip_metadata = false);

static inline cql_server::result_with_foreign_response_ptr convert_error_message_to_coordinator_result(messages::result_message* msg) {
    return std::move(*dynamic_cast<messages::result_message::exception*>(msg)).get_exception();
}

static void record_client_timestamp_drift(cql_sg_stats& sg_stats, bool init_trace, api::timestamp_type server_ts, api::timestamp_type client_ts) {
    // record the metric only when timestamp is provided and
    // it's initial node and shard (forwarding and bouncing are excluded)
    if (!init_trace || client_ts == api::missing_timestamp) {
        return;
    }
    // The client picks its timestamp, so subtract unsigned to avoid overflow, and cap
    // the drift at the top bucket's bound so that it cannot wrap the histogram's sum.
    uint64_t drift = uint64_t(std::max(server_ts, client_ts)) - uint64_t(std::min(server_ts, client_ts));
    sg_stats._client_timestamp_drift.add_micro(std::min(drift, utils::time_estimated_histogram::MAX));
}

// Runs user statements under the user service level. The connection's scheduling
// group is only re-evaluated after the request finishes, and the connection loop
// may already be waiting for the next frame under the old tenant. Keep wrapping
// requests after reclassification so a stale sl:driver tenant cannot leak into a
// reclassified connection's paged requests.
static bool reclassifying_control_connection_needs_user_service_level(
        const cql3::cql_statement& statement, service::query_state& query_state) {
    auto& client_state = query_state.get_client_state();
    if (!client_state.is_user_connection()) {
        if (client_state.is_internal() || !statement.should_reclassify_control_connection()) {
            return false;
        }
        client_state.reclassify_as_user_connection();
    }

    const auto driver_sg = query_state.get_service_level_controller().get_driver_scheduling_group();
    return driver_sg && driver_sg->active();
}

static future<cql_server::process_fn_return_type>
process_query_internal(service::client_state& client_state, sharded<cql3::query_processor>& qp, request_reader in,
        uint16_t stream, cql_protocol_version_type version,
        service_permit permit, tracing::trace_state_ptr trace_state, bool init_trace, cql3::computed_function_values cached_pk_fn_calls,
        std::optional<db::timeout_clock::time_point> deadline,
        cql3::dialect dialect, cql_sg_stats& sg_stats, api::timestamp_type request_start_timestamp,
        // Only EXECUTE takes memory here; a QUERY is already charged for parsing
        // up front. Taken to share one signature across the process_fn's.
        semaphore&) {
    utils::result_with_exception_ptr<utils::chunked_string> query = in.read_long_chunked_string();
    if (!query) {
        return make_exception_future<cql_server::process_fn_return_type>(std::move(query).assume_error());
    }
    auto q_state = std::make_unique<cql_query_state>(client_state, trace_state, std::move(permit));
    auto& query_state = q_state->query_state;
    auto o = in.read_options(version, qp.local().get_cql_config());
    if (!o) {
        return make_exception_future<cql_server::process_fn_return_type>(std::move(o).assume_error());
    }
    q_state->options = std::move(o).assume_value();
    auto& options = *q_state->options;
    record_client_timestamp_drift(sg_stats, init_trace, request_start_timestamp, options.get_specific_options().timestamp);
    if (!cached_pk_fn_calls.empty()) {
        options.set_cached_pk_function_calls(std::move(cached_pk_fn_calls));
    }
    if (deadline) {
        options.set_deadline(*deadline);
    }
    auto skip_metadata = options.skip_metadata();

    if (init_trace && trace_state) {
        tracing::set_page_size(trace_state, options.get_page_size());
        tracing::add_query(trace_state, query.assume_value());
        tracing::set_common_query_parameters(trace_state, options.get_consistency(),
            options.get_serial_consistency(), options.get_specific_options().timestamp);

        tracing::begin(trace_state, "Execute CQL3 query", client_state.get_client_address());
    }

    tracing::trace(trace_state, "Parsing a statement");
    return qp.local().get_statement(std::move(query).assume_value(), client_state, dialect,
            cql3::query_processor::prepared_for_driver::no,
            cql3::query_processor::pinned_plan_from_paging_state(options.get_paging_state())).then(
            [&qp, &query_state, &options, q_state = std::move(q_state), stream, skip_metadata, version] (std::unique_ptr<cql3::statements::prepared_statement> prepared) mutable {
        auto& statement = *prepared->statement;
        auto execute_fut = reclassifying_control_connection_needs_user_service_level(statement, query_state)
                ? query_state.get_service_level_controller().with_user_service_level(query_state.get_client_state().user(),
                        [&qp, &query_state, &options, prepared = std::move(prepared)] () mutable {
                    return qp.local().execute_direct_statement_without_checking_exception_message(std::move(prepared), query_state, options);
                })
                : qp.local().execute_direct_statement_without_checking_exception_message(std::move(prepared), query_state, options);
        return std::move(execute_fut).then([q_state = std::move(q_state), stream, skip_metadata, version] (auto msg) {
            if (msg->as_bounce()) {
                return cql_server::process_fn_return_type(make_foreign(static_pointer_cast<messages::result_message::bounce>(msg)));
            } else if (msg->is_exception()) {
                return cql_server::process_fn_return_type(convert_error_message_to_coordinator_result(msg.get()));
            } else {
                tracing::trace(q_state->query_state.get_trace_state(), "Done processing - preparing a result");

                return cql_server::process_fn_return_type(make_foreign(make_result(stream, *msg, q_state->query_state.get_trace_state(), version, cql_metadata_id_wrapper{}, skip_metadata)));
            }
        });
    });
}

future<std::unique_ptr<cql_server::response>> cql_server::connection::process_prepare(uint16_t stream, request_reader in, service::client_state& client_state,
        tracing::trace_state_ptr trace_state) {

    utils::result_with_exception_ptr<utils::chunked_string> query_result = in.read_long_chunked_string();
    if (!query_result) {
        co_return coroutine::exception(std::move(query_result).assume_error());
    }
    auto query = std::move(query_result).assume_value();
    auto dialect = get_dialect();

    tracing::add_query(trace_state, query);
    tracing::begin(trace_state, "Preparing CQL3 query", client_state.get_client_address());

    // The statement is prepared on all shards, so client_state has to be passed
    // to the other shards. It must not be passed by reference, because the
    // owning shard can modify it concurrently (a USE statement reassigns
    // _keyspace) while another shard reads it.
    auto cs_snapshot = client_state.move_to_other_shard();

    co_await _server._query_processor.invoke_on_others([query, cs_snapshot, dialect] (cql3::query_processor& qp) mutable -> future<> {
        auto local_client_state = cs_snapshot.get();
        co_await qp.prepare(std::move(query), local_client_state, dialect);
    });
    tracing::trace(trace_state, "Done preparing on remote shards");

    co_await utils::get_local_injector().inject("cql_server_process_prepare_before_local_prepare",
            utils::wait_for_message(std::chrono::seconds(60)));

    // Prepare on the local shard with the same snapshot: the statement id is
    // derived from the keyspace, so a USE arriving in the middle of a PREPARE
    // would otherwise make this shard return an id the others don't have.
    auto local_client_state = cs_snapshot.get(&_server._abort_source);
    auto msg = co_await _server._query_processor.local().prepare(std::move(query), local_client_state, dialect);
    tracing::trace(trace_state, "Done preparing on a local shard - preparing a result. ID is [{}]", seastar::value_of([&msg] {
        return messages::result_message::prepared::cql::get_id(msg);
    }));
    cql_metadata_id_wrapper metadata_id = is_metadata_id_supported(client_state)
        ? cql_metadata_id_wrapper(msg->get_metadata_id())
        : cql_metadata_id_wrapper();
    co_return make_result(stream, *msg, trace_state, _version, std::move(metadata_id));
}

// A statement re-derived with its query plan pinned. The parsing charge is
// declared first so that it outlives what it accounts for.
struct pinned_plan {
    semaphore_units<> parsing_units;
    std::unique_ptr<cql3::statements::prepared_statement> statement;
};

// A prepared SELECT derives its plan once. Returns the plan that the paging
// state pins, if it is another one, so the statement must be re-derived.
static std::optional<service::pager::query_plan>
plan_to_rederive(const lw_shared_ptr<const service::pager::paging_state>& paging_state, const cql3::cql_statement& stmt) {
    auto pinned = cql3::query_processor::pinned_plan_from_paging_state(paging_state);
    if (!pinned) {
        return std::nullopt;
    }
    auto stmt_plan = stmt.query_plan_for_paging();
    if (!stmt_plan || *stmt_plan == *pinned) {
        return std::nullopt;
    }
    return pinned;
}

// Re-derives the statement with the plan that the paging state pins.
static future<pinned_plan>
rederive_with_pinned_plan(cql3::query_processor& qp, const service::client_state& client_state,
        cql3::dialect dialect, service::pager::query_plan pinned, const cql3::cql_statement& stmt,
        semaphore& memory_available, const tracing::trace_state_ptr& trace_state) {
    auto keyspace = stmt.keyspace_for_reparse();
    if (stmt.raw_cql_statement.empty() || !keyspace) {
        // Unreachable: get_statement() records the query string, and a statement
        // reporting a plan reports the keyspace of its table. Refuse rather than
        // run the page against the wrong plan.
        throw exceptions::invalid_request_exception(
                "Cannot continue paged query: this statement cannot be re-prepared with "
                "its query plan pinned. Please retry the query from the beginning.");
    }
    // An EXECUTE is not charged for parsing up front, so charge it here rather
    // than tax the hot path. consume_units() does not wait, so cannot deadlock.
    pinned_plan rederived{.parsing_units = consume_units(memory_available, qp.parsing_cost_estimate())};
    tracing::trace(trace_state,
            "Paging state pins another query plan; re-deriving the statement with that plan pinned");
    // It's still the statement the driver prepared.
    rederived.statement = co_await coroutine::try_future(qp.get_statement(stmt.raw_cql_statement, client_state, dialect,
            cql3::query_processor::prepared_for_driver::yes, std::move(pinned), keyspace));
    // Counts the pages that got a statement back. A refusal pays the re-parse
    // too - it is thrown while preparing what was parsed - but serves no page.
    ++qp.get_cql_stats().select_paging_plan_rederivations;
    co_return rederived;
}

// Executes the statement re-derived with the plan that the paging state pins.
// Kept apart from process_execute_internal so a paged EXECUTE costs the common
// path nothing; the tail is duplicated on purpose - keep the two in step.
static future<cql_server::process_fn_return_type>
execute_prepared_with_paging_state(service::client_state& client_state, sharded<cql3::query_processor>& qp,
        uint16_t stream, cql_protocol_version_type version, cql3::dialect dialect,
        std::unique_ptr<cql_query_state> q_state, cql3::statements::prepared_statement::checked_weak_ptr prepared,
        cql3::prepared_cache_key_type cache_key, bool needs_authorization,
        cql_metadata_id_wrapper metadata_id, bool skip_metadata, bool init_trace,
        tracing::trace_state_ptr trace_state, semaphore& memory_available, service::pager::query_plan plan) {
    auto& query_state = q_state->query_state;
    auto& options = *q_state->options;
    auto stmt = prepared->statement;

    pinned_plan pinned = co_await coroutine::try_future(rederive_with_pinned_plan(qp.local(), client_state, dialect,
            std::move(plan), *stmt, memory_available, query_state.get_trace_state()));
    // A schema change can drop the cache entry while the await above is
    // suspended. Answer as for an entry already gone: the driver prepares again.
    if (!prepared) {
        co_return coroutine::exception(std::make_exception_ptr(
                exceptions::prepared_query_not_found_exception(cql3::prepared_cache_key_type::cql_id(cache_key))));
    }
    stmt = pinned.statement->statement;

    // The bound names must come from the statement being executed: they order the
    // values a client sent by name, and only its own prepare_context numbered them.
    options.prepare(pinned.statement->bound_names);

    if (init_trace && trace_state) {
        tracing::add_prepared_query_options(trace_state, options);
    }

    tracing::trace(trace_state, "Processing a statement");
    auto& statement = *stmt;
    auto execute_fut = reclassifying_control_connection_needs_user_service_level(statement, query_state)
            ? query_state.get_service_level_controller().with_user_service_level(query_state.get_client_state().user(),
                    [&qp, &query_state, &options, stmt = std::move(stmt), prepared = std::move(prepared), cache_key = std::move(cache_key), needs_authorization] () mutable {
                return qp.local().execute_prepared_without_checking_exception_message(query_state, std::move(stmt), options, std::move(prepared), std::move(cache_key), needs_authorization);
            })
            : qp.local().execute_prepared_without_checking_exception_message(query_state, std::move(stmt), options, std::move(prepared), std::move(cache_key), needs_authorization);
    co_return co_await coroutine::try_future(std::move(execute_fut).then([skip_metadata, q_state = std::move(q_state), stream, version, metadata_id = std::move(metadata_id),
            pinned = std::move(pinned)] (auto msg) mutable {
        if (msg->as_bounce()) {
            return cql_server::process_fn_return_type(make_foreign(static_pointer_cast<messages::result_message::bounce>(msg)));
        } else if (msg->is_exception()) {
            return cql_server::process_fn_return_type(convert_error_message_to_coordinator_result(msg.get()));
        } else {
            tracing::trace(q_state->query_state.get_trace_state(), "Done processing - preparing a result");
            return cql_server::process_fn_return_type(make_foreign(make_result(stream, *msg, q_state->query_state.get_trace_state(), version, std::move(metadata_id), skip_metadata)));
        }
    }));
}

static future<cql_server::process_fn_return_type>
process_execute_internal(service::client_state& client_state, sharded<cql3::query_processor>& qp, request_reader in,
        uint16_t stream, cql_protocol_version_type version,
        service_permit permit, tracing::trace_state_ptr trace_state, bool init_trace, cql3::computed_function_values cached_pk_fn_calls,
        std::optional<db::timeout_clock::time_point> deadline,
        cql3::dialect dialect, cql_sg_stats& sg_stats, api::timestamp_type request_start_timestamp,
        semaphore& memory_available) {
    utils::result_with_exception_ptr<bytes> cache_key_bytes = in.read_short_bytes();
    if (!cache_key_bytes) {
        return make_exception_future<cql_server::process_fn_return_type>(std::move(cache_key_bytes).assume_error());
    }
    cql3::prepared_cache_key_type cache_key(cache_key_bytes.assume_value(), dialect);
    auto& id = cql3::prepared_cache_key_type::cql_id(cache_key);
    bool needs_authorization = false;

    // First, try to lookup in the cache of already authorized statements. If the corresponding entry is not found there
    // look for the prepared statement and then authorize it.
    auto prepared = qp.local().get_prepared(client_state.user(), cache_key);
    if (!prepared) {
        needs_authorization = true;
        prepared = qp.local().get_prepared(cache_key);
    }

    if (!prepared) {
        throw exceptions::prepared_query_not_found_exception(id);
    }

    cql_metadata_id_wrapper metadata_id = cql_metadata_id_wrapper();
    if (is_metadata_id_supported(client_state)) {
        utils::result_with_exception_ptr<bytes> metadata_id_bytes = in.read_short_bytes();
        if (!metadata_id_bytes) {
            return make_exception_future<cql_server::process_fn_return_type>(std::move(metadata_id_bytes).assume_error());
        }
        metadata_id = cql_metadata_id_wrapper(cql3::cql_metadata_id_type(bytes_view(metadata_id_bytes.assume_value())), prepared->get_metadata_id());
    }

    auto q_state = std::make_unique<cql_query_state>(client_state, trace_state, std::move(permit));
    auto& query_state = q_state->query_state;
    auto o = in.read_options(version, qp.local().get_cql_config());
    if (!o) {
        return make_exception_future<cql_server::process_fn_return_type>(std::move(o).assume_error());
    }
    q_state->options = std::move(o).assume_value();
    auto& options = *q_state->options;
    record_client_timestamp_drift(sg_stats, init_trace, request_start_timestamp, options.get_specific_options().timestamp);
    if (!cached_pk_fn_calls.empty()) {
        options.set_cached_pk_function_calls(std::move(cached_pk_fn_calls));
    }
    if (deadline) {
        options.set_deadline(*deadline);
    }

    if (client_state.is_protocol_extension_set(cql_protocol_extension::TABLETS_ROUTING_V2_EXPERIMENTAL)) {
        auto tablet_version_byte = in.read_byte();
        if (!tablet_version_byte) {
            return make_exception_future<cql_server::process_fn_return_type>(std::move(tablet_version_byte).assume_error());
        }
        const uint8_t block = tablet_version_byte.assume_value();
        options.set_tablet_version_block(locator::tablet_version_block{block});
    }

    auto skip_metadata = options.skip_metadata();

    if (init_trace && trace_state) {
        tracing::set_page_size(trace_state, options.get_page_size());
        tracing::add_query(trace_state, prepared->statement->raw_cql_statement);
        tracing::add_prepared_statement(trace_state, prepared);
        tracing::set_common_query_parameters(trace_state, options.get_consistency(),
            options.get_serial_consistency(), options.get_specific_options().timestamp);

        tracing::begin(trace_state, seastar::value_of([&id] { return seastar::format("Execute CQL3 prepared query [{}]", id); }),
                client_state.get_client_address());
    }

    auto stmt = prepared->statement;
    tracing::trace(query_state.get_trace_state(), "Checking bounds");
    if (stmt->get_bound_terms() != options.get_values_count()) {
        const auto msg = format("Invalid amount of bind variables: expected {:d} received {:d}",
                stmt->get_bound_terms(),
                options.get_values_count());
        tracing::trace(query_state.get_trace_state(), "{}", msg);
        throw exceptions::invalid_request_exception(msg);
    }

    // A paging state can pin a query plan this statement did not derive, which
    // takes re-deriving it - all out of line, so this path pays only a branch.
    if (options.get_specific_options().state) {
        auto plan = plan_to_rederive(options.get_specific_options().state, *stmt);
        if (plan) {
            return execute_prepared_with_paging_state(client_state, qp, stream, version, dialect,
                    std::move(q_state), std::move(prepared), std::move(cache_key), needs_authorization,
                    std::move(metadata_id), skip_metadata, init_trace, trace_state, memory_available, std::move(*plan));
        }
    }

    options.prepare(prepared->bound_names);

    if (init_trace && trace_state) {
        tracing::add_prepared_query_options(trace_state, options);
    }

    tracing::trace(trace_state, "Processing a statement");
    auto& statement = *stmt;
    auto execute_fut = reclassifying_control_connection_needs_user_service_level(statement, query_state)
            ? query_state.get_service_level_controller().with_user_service_level(query_state.get_client_state().user(),
                    [&qp, &query_state, &options, stmt = std::move(stmt), prepared = std::move(prepared), cache_key = std::move(cache_key), needs_authorization] () mutable {
                return qp.local().execute_prepared_without_checking_exception_message(query_state, std::move(stmt), options, std::move(prepared), std::move(cache_key), needs_authorization);
            })
            : qp.local().execute_prepared_without_checking_exception_message(query_state, std::move(stmt), options, std::move(prepared), std::move(cache_key), needs_authorization);
    return std::move(execute_fut).then([skip_metadata, q_state = std::move(q_state), stream, version, metadata_id = std::move(metadata_id)] (auto msg) mutable {
        if (msg->as_bounce()) {
            return cql_server::process_fn_return_type(make_foreign(static_pointer_cast<messages::result_message::bounce>(msg)));
        } else if (msg->is_exception()) {
            return cql_server::process_fn_return_type(convert_error_message_to_coordinator_result(msg.get()));
        } else {
            tracing::trace(q_state->query_state.get_trace_state(), "Done processing - preparing a result");
            return cql_server::process_fn_return_type(make_foreign(make_result(stream, *msg, q_state->query_state.get_trace_state(), version, std::move(metadata_id), skip_metadata)));
        }
    });
}

// The entries of a BATCH message, read and prepared one by one.
class batch_message {
    service::client_state& _client_state;
    sharded<cql3::query_processor>& _qp;
    const cql_protocol_version_type _version;
    const cql3::dialect _dialect;
    const tracing::trace_state_ptr _trace_state;
    const bool _init_trace;
    const bool _trace_entries;
    const cql3::statements::batch_statement::type _type;
    const uint16_t _entry_count;
    const request_reader _first_entry;
    request_reader _in;
    uint16_t _entries_read = 0;
    // Entries can be read twice, see restart(), but each is traced once.
    uint16_t _entries_traced = 0;
    std::vector<cql3::statements::batch_statement::single_statement> _modifications;
    std::vector<std::reference_wrapper<const audit::audit_info>> _audit_infos;
    std::vector<cql3::raw_value_view_vector_with_unset> _values;
    std::unordered_map<cql3::prepared_cache_key_type, cql3::authorized_prepared_statements_cache::value_type> _pending_authorization_entries;
    // The schema of the last prepared entry that was compared with its table.
    const schema* _current_schema = nullptr;
    // A textual entry's statement, and the bytes its parse allocated.
    using parsed_entry = std::pair<std::unique_ptr<cql3::statements::raw::parsed_statement>, uint64_t>;
    std::vector<parsed_entry> _parsed;
public:
    // in is at the first entry.
    batch_message(service::client_state& client_state, sharded<cql3::query_processor>& qp, request_reader in, cql_protocol_version_type version,
            cql3::dialect dialect, tracing::trace_state_ptr trace_state, bool init_trace, cql3::statements::batch_statement::type type, uint16_t entry_count)
        : _client_state(client_state)
        , _qp(qp)
        , _version(version)
        , _dialect(dialect)
        , _trace_state(std::move(trace_state))
        , _init_trace(init_trace)
        , _trace_entries(init_trace && _trace_state)
        , _type(type)
        , _entry_count(entry_count)
        , _first_entry(in)
        , _in(in)
    {
        _modifications.reserve(entry_count);
        _audit_infos.reserve(entry_count);
        _values.reserve(entry_count);
    }

    using skip_prepared = bool_class<class skip_prepared_tag>;

    // Reads entries up to the next textual entry or the end of the message.
    // At a textual entry it stops with the entry's kind read, so its text
    // comes next in the input. With skip_prepared::yes it reads past the
    // prepared entries without adding them.
    utils::result_with_exception_ptr<void> read_prepared_entries(skip_prepared skip = skip_prepared::no);

    // Whether all entries are read.
    bool at_end() const {
        return _entries_read == _entry_count;
    }

    // Reads a message that has a textual entry. Its parse and prepare can
    // yield. This parses the textual entries first, then holds off schema
    // changes and reads all entries again. All entries use one keyspace.
    future<> read_with_textual_entries();

    // Frees the entries read so far, with yields. A message that fails after
    // many entries holds many statements.
    future<> clear_gently();

    // Executes the batch. All entries must be read.
    future<cql_server::process_fn_return_type> execute(uint16_t stream, service_permit permit, cql3::computed_function_values cached_pk_fn_calls,
            std::optional<db::timeout_clock::time_point> deadline, cql_sg_stats& sg_stats, api::timestamp_type request_start_timestamp);
private:
    // Parses the textual entries from the current one to the end of the
    // message, and skips the prepared entries between them.
    future<> parse_textual_entries();
    utils::result_with_exception_ptr<void> skip_values();
    utils::result_with_exception_ptr<void> skip_prepared_entry();
    utils::result_with_exception_ptr<void> add_prepared();
    utils::result_with_exception_ptr<void> add_statement(cql3::statements::prepared_statement::checked_weak_ptr ps,
            const cql3::prepared_cache_key_type* prepared_key, bool needs_authorization);
    void restart();
};

utils::result_with_exception_ptr<void>
batch_message::read_prepared_entries(skip_prepared skip) {
    while (_entries_read < _entry_count) {
        const utils::result_with_exception_ptr<int8_t> kind = _in.read_byte();
        if (!kind) {
            return bo::failure(std::move(kind).assume_error());
        }

        switch (kind.assume_value()) {
        case 0:
            return bo::success();
        case 1: {
            auto entry = skip ? skip_prepared_entry() : add_prepared();
            if (!entry) {
                return bo::failure(std::move(entry).assume_error());
            }
            break;
        }
        default:
            return bo::failure(std::make_exception_ptr(exceptions::protocol_exception(
                    "Invalid query kind in BATCH messages. Must be 0 or 1 but got "
                            + std::to_string(int(kind.assume_value())))));
        }
    }
    return bo::success();
}

future<>
batch_message::read_with_textual_entries() {
    // The statement of a textual entry is awaited, so other tasks run from
    // here on. A USE on this connection among them could change the keyspace
    // that the entries resolve their tables against, so they all use the
    // keyspace from now.
    const auto client_state = _client_state.snapshot();
    // A parse does not depend on the schema, so a schema change does not wait
    // for the parses.
    co_await coroutine::try_future(parse_textual_entries());
    // A schema change could leave two entries on different versions of one
    // table, so none runs until all entries are read.
    co_await coroutine::try_future(_qp.local().db().with_tables_metadata_read_lock([&] () -> future<> {
        // A schema change may have run after the entries before the first
        // textual one were read. Read all entries again.
        restart();
        for (auto& [statement, allocated_in_parse] : _parsed) {
            // The prepared entries before this textual one.
            auto status = read_prepared_entries();
            if (!status) {
                co_await coroutine::return_exception_ptr(std::move(status).assume_error());
            }
            utils::result_with_exception_ptr<utils::chunked_string> query = _in.read_long_chunked_string();
            if (!query) {
                co_await coroutine::return_exception_ptr(std::move(query).assume_error());
            }
            auto prepared = co_await coroutine::try_future(_qp.local().prepare_batch_message_statement(
                    std::move(statement), allocated_in_parse, std::move(query).assume_value(), client_state));
            auto added = add_statement(prepared->checked_weak_from_this(), nullptr, true);
            if (!added) {
                co_await coroutine::return_exception_ptr(std::move(added).assume_error());
            }
        }
        // The prepared entries after the last textual one.
        auto status = read_prepared_entries();
        if (!status) {
            co_await coroutine::return_exception_ptr(std::move(status).assume_error());
        }
    }));
}

future<>
batch_message::parse_textual_entries() {
    while (!at_end()) {
        utils::result_with_exception_ptr<utils::chunked_string> query = _in.read_long_chunked_string();
        if (!query) {
            co_await coroutine::return_exception_ptr(std::move(query).assume_error());
        }
        _parsed.push_back(co_await coroutine::try_future(_qp.local().parse_batch_message_statement(query.assume_value(), _dialect)));
        auto skipped = skip_values();
        if (!skipped) {
            co_await coroutine::return_exception_ptr(std::move(skipped).assume_error());
        }
        auto status = read_prepared_entries(skip_prepared::yes);
        if (!status) {
            co_await coroutine::return_exception_ptr(std::move(status).assume_error());
        }
    }
}

// Reads past the values of an entry. They are read again after restart().
utils::result_with_exception_ptr<void>
batch_message::skip_values() {
    std::vector<cql3::raw_value_view> values;
    cql3::unset_bind_variable_vector unset;
    auto rvl = _in.read_value_view_list(_version, values, unset);
    if (!rvl) {
        return bo::failure(std::move(rvl).assume_error());
    }
    ++_entries_read;
    return bo::success();
}

// Reads past a prepared entry. It is read again after restart().
utils::result_with_exception_ptr<void>
batch_message::skip_prepared_entry() {
    utils::result_with_exception_ptr<bytes> cache_key_bytes = _in.read_short_bytes();
    if (!cache_key_bytes) {
        return bo::failure(std::move(cache_key_bytes).assume_error());
    }
    return skip_values();
}

utils::result_with_exception_ptr<void>
batch_message::add_prepared() {
    utils::result_with_exception_ptr<bytes> cache_key_bytes = _in.read_short_bytes();
    if (!cache_key_bytes) {
        return bo::failure(std::move(cache_key_bytes).assume_error());
    }
    cql3::prepared_cache_key_type cache_key(cache_key_bytes.assume_value(), _dialect);
    bool needs_authorization = false;

    // First, try to lookup in the cache of already authorized statements. If the corresponding entry is not found there
    // look for the prepared statement and then authorize it.
    auto ps = _qp.local().get_prepared(_client_state.user(), cache_key);
    if (!ps) {
        ps = _qp.local().get_prepared(cache_key);
        if (!ps) {
            return bo::failure(std::make_exception_ptr(exceptions::prepared_query_not_found_exception(cql3::prepared_cache_key_type::cql_id(cache_key))));
        }
        // authorize a particular prepared statement only once
        needs_authorization = _pending_authorization_entries.emplace(cache_key, ps->checked_weak_from_this()).second;
    }
    return add_statement(std::move(ps), &cache_key, needs_authorization);
}

// Adds the statement of an entry and reads the entry's values. prepared_key
// is the cache key of a prepared entry, and null for a textual one.
utils::result_with_exception_ptr<void>
batch_message::add_statement(cql3::statements::prepared_statement::checked_weak_ptr ps,
        const cql3::prepared_cache_key_type* prepared_key, bool needs_authorization) {
    auto modif_statement_ptr = dynamic_pointer_cast<cql3::statements::modification_statement>(ps->statement);
    if (!modif_statement_ptr) {
        return bo::failure(std::make_exception_ptr(exceptions::invalid_request_exception("Invalid statement in batch: only UPDATE, INSERT and DELETE statements are allowed.")));
    }
    const schema& s = *modif_statement_ptr->s;
    if (prepared_key && &s != _current_schema) {
        // A schema change is applied to a table first, and the table's
        // prepared statements leave the cache a little later. A statement
        // found in between is older than its table, and the batch could mix
        // it with a statement of the new version. Drop it, and the driver
        // prepares it again.
        auto table = _qp.local().db().try_find_table(s.id());
        if (!table || table->schema()->version() != s.version()) {
            _qp.local().remove_prepared(_client_state.user(), *prepared_key, *ps);
            return bo::failure(std::make_exception_ptr(
                    exceptions::prepared_query_not_found_exception(cql3::prepared_cache_key_type::cql_id(*prepared_key))));
        }
        _current_schema = &s;
    }
    // Skip tracing entries already traced before restart().
    if (_trace_entries && _entries_read == _entries_traced) {
        tracing::add_query(_trace_state, ps->statement->raw_cql_statement);
        tracing::add_table_name(_trace_state, modif_statement_ptr->keyspace(), modif_statement_ptr->column_family());
        tracing::add_prepared_statement(_trace_state, ps);
        ++_entries_traced;
    }
    if (auto* inner_ai = ps->statement->get_audit_info()) {
        _audit_infos.emplace_back(*inner_ai);
    }

    _modifications.emplace_back(std::move(modif_statement_ptr), needs_authorization);

    std::vector<cql3::raw_value_view> tmp;
    cql3::unset_bind_variable_vector unset;
    auto rvl = _in.read_value_view_list(_version, tmp, unset);
    if (!rvl) {
        return bo::failure(std::move(rvl).assume_error());
    }

    auto stmt = ps->statement;
    if (stmt->get_bound_terms() != tmp.size()) {
        return bo::failure(std::make_exception_ptr(exceptions::invalid_request_exception(format("There were {:d} markers(?) in CQL but {:d} bound variables",
                        stmt->get_bound_terms(), tmp.size()))));
    }
    _values.emplace_back(cql3::raw_value_view_vector_with_unset(std::move(tmp), std::move(unset)));
    ++_entries_read;
    return bo::success();
}

future<> batch_message::clear_gently() {
    co_await utils::clear_gently(_parsed);
    co_await utils::clear_gently(_modifications);
}

// Makes the entries be read again from the first one.
void batch_message::restart() {
    _in = _first_entry;
    _entries_read = 0;
    _modifications.clear();
    _audit_infos.clear();
    _values.clear();
    _pending_authorization_entries.clear();
    _current_schema = nullptr;
}

future<cql_server::process_fn_return_type>
batch_message::execute(uint16_t stream, service_permit permit, cql3::computed_function_values cached_pk_fn_calls,
        std::optional<db::timeout_clock::time_point> deadline, cql_sg_stats& sg_stats, api::timestamp_type request_start_timestamp) {
    auto q_state = std::make_unique<cql_query_state>(_client_state, _trace_state, std::move(permit));
    auto& query_state = q_state->query_state;
    // #563. CQL v2 encodes query_options in v1 format for batch requests.
    auto o = _in.read_options(_version, _qp.local().get_cql_config());
    if (!o) {
        return make_exception_future<cql_server::process_fn_return_type>(std::move(o).assume_error());
    }
    q_state->options = std::make_unique<cql3::query_options>(cql3::query_options::make_batch_options(std::move(*o.assume_value()), std::move(_values)));
    auto& options = *q_state->options;
    record_client_timestamp_drift(sg_stats, _init_trace, request_start_timestamp, options.get_specific_options().timestamp);
    if (!cached_pk_fn_calls.empty()) {
        options.set_cached_pk_function_calls(std::move(cached_pk_fn_calls));
    }
    if (deadline) {
        options.set_deadline(*deadline);
    }

    if (_client_state.is_protocol_extension_set(cql_protocol_extension::TABLETS_ROUTING_V2_EXPERIMENTAL)) {
        const utils::result_with_exception_ptr<uint16_t> routing_statement_index = _in.read_short();
        if (!routing_statement_index) [[unlikely]] {
            return make_exception_future<cql_server::process_fn_return_type>(
                    std::move(routing_statement_index).assume_error());
        }
        const utils::result_with_exception_ptr<int8_t> tablet_version_byte = _in.read_byte();
        if (!tablet_version_byte) [[unlikely]] {
            return make_exception_future<cql_server::process_fn_return_type>(
                    std::move(tablet_version_byte).assume_error());
        }
        // The index of a batch the driver didn't route by any statement.
        constexpr uint16_t no_routing_statement = 0xFFFF;
        const uint16_t index = routing_statement_index.assume_value();
        if (index != no_routing_statement) {
            if (index >= _modifications.size()) [[unlikely]] {
                return make_exception_future<cql_server::process_fn_return_type>(exceptions::protocol_exception(format(
                        "Invalid routing statement index in BATCH message: {} for a batch of {} statements",
                        index, _modifications.size())));
            }
            // Whether the driver could compute the token from the routing statement
            // is only decided when the batch is executed: it depends on the prepared
            // statement the ID names now, not on the request.
            const locator::tablet_version_block block{uint8_t(tablet_version_byte.assume_value())};
            options.set_routing_hint(index, block);
        }
    }

    if (_init_trace && _trace_state) {
        tracing::add_prepared_query_options(_trace_state, options);
        tracing::set_common_query_parameters(_trace_state, options.get_consistency(),
            options.get_serial_consistency(), options.get_specific_options().timestamp);

        tracing::trace(_trace_state, "Creating a batch statement");
    }

    auto ai = audit::audit::create_audit_info(audit::statement_category::DML, sstring(), sstring(), true);
    if (ai) {
        ai->set_batch_infos(std::move(_audit_infos));
    }
    ::shared_ptr<cql3::cql_statement> statement = ::make_shared<cql3::statements::batch_statement>(_type, std::move(_modifications), cql3::attributes::none(), _qp.local().get_cql_stats());
    statement->set_audit_info(std::move(ai));

    const size_t batch_size = _entry_count;
    auto execute_fut = reclassifying_control_connection_needs_user_service_level(*statement, query_state)
            ? query_state.get_service_level_controller().with_user_service_level(query_state.get_client_state().user(),
                    [&qp = _qp, &query_state, &options, statement = std::move(statement), pending_authorization_entries = std::move(_pending_authorization_entries), batch_size] () mutable {
                return qp.local().execute_batch_without_checking_exception_message(std::move(statement), query_state, options, batch_size, std::move(pending_authorization_entries));
            })
            : _qp.local().execute_batch_without_checking_exception_message(std::move(statement), query_state, options, batch_size, std::move(_pending_authorization_entries));
    return std::move(execute_fut).then([stream, q_state = std::move(q_state), trace_state = query_state.get_trace_state(), version = _version] (auto msg) {
        if (msg->as_bounce()) {
            return cql_server::process_fn_return_type(make_foreign(static_pointer_cast<messages::result_message::bounce>(msg)));
        } else if (msg->is_exception()) {
            return cql_server::process_fn_return_type(convert_error_message_to_coordinator_result(msg.get()));
        } else {
            tracing::trace(q_state->query_state.get_trace_state(), "Done processing - preparing a result");

            return cql_server::process_fn_return_type(make_foreign(make_result(stream, *msg, trace_state, version, cql_metadata_id_wrapper{})));
        }
    });
}

// Reads a BATCH message that has a textual entry, and executes the batch.
static future<cql_server::process_fn_return_type>
read_with_textual_entries_and_execute(batch_message message, uint16_t stream, service_permit permit, cql3::computed_function_values cached_pk_fn_calls,
        std::optional<db::timeout_clock::time_point> deadline, cql_sg_stats& sg_stats, api::timestamp_type request_start_timestamp) {
    auto read = co_await coroutine::as_future(message.read_with_textual_entries());
    if (read.failed()) {
        co_await message.clear_gently();
    }
    co_await coroutine::try_future(std::move(read));
    co_return co_await message.execute(stream, std::move(permit), std::move(cached_pk_fn_calls), deadline, sg_stats, request_start_timestamp);
}

// A BATCH message of prepared entries is processed without a coroutine. A
// textual entry awaits its statement, so a message that has one is read in a
// coroutine.
static future<cql_server::process_fn_return_type>
process_batch_internal(service::client_state& client_state, sharded<cql3::query_processor>& qp, request_reader in,
        uint16_t stream, cql_protocol_version_type version,
        service_permit permit, tracing::trace_state_ptr trace_state, bool init_trace, cql3::computed_function_values cached_pk_fn_calls, std::optional<db::timeout_clock::time_point> deadline, cql3::dialect dialect, cql_sg_stats& sg_stats, api::timestamp_type request_start_timestamp,
        // Never paged, so nothing here re-derives a statement. See above.
        semaphore&) {
    const utils::result_with_exception_ptr<int8_t> type = in.read_byte();
    if (!type) {
        return make_exception_future<cql_server::process_fn_return_type>(std::move(type).assume_error());
    }
    const utils::result_with_exception_ptr<uint16_t> n = in.read_short();
    if (!n) {
        return make_exception_future<cql_server::process_fn_return_type>(std::move(n).assume_error());
    }

    if (init_trace && trace_state) {
        tracing::begin(trace_state, "Execute batch of CQL3 queries", client_state.get_client_address());
    }

    batch_message message(client_state, qp, in, version, dialect, std::move(trace_state), init_trace,
            cql3::statements::batch_statement::type(type.assume_value()), n.assume_value());
    auto status = message.read_prepared_entries();
    if (!status) {
        return make_exception_future<cql_server::process_fn_return_type>(std::move(status).assume_error());
    }
    if (message.at_end()) {
        return message.execute(stream, std::move(permit), std::move(cached_pk_fn_calls), deadline, sg_stats, request_start_timestamp);
    }
    return read_with_textual_entries_and_execute(std::move(message), stream, std::move(permit), std::move(cached_pk_fn_calls), deadline, sg_stats,
            request_start_timestamp);
}

// Copy the bytes from an istream into a bytes_ostream.
// This preserves fragmentation and avoids a single large allocation
// and the bytes can be used in an RPC verb
static bytes_ostream copy_istream(fragmented_temporary_buffer::istream is) {
    bytes_ostream result;
    auto view = is.read_view(is.bytes_left());
    if (!view) {
        std::rethrow_exception(view.assume_error());
    }
    result.write(view.assume_value());
    return result;
}

future<cql_server::process_fn_return_type>
cql_server::process(uint16_t stream, request_reader in, service::client_state& client_state, service_permit permit,
        tracing::trace_state_ptr trace_state, cql_binary_opcode opcode, cql_protocol_version_type version, cql3::dialect dialect,
        api::timestamp_type request_start_timestamp)
{
    auto get_abort_source = [&server = container()] () -> seastar::abort_source& {
        return server.local()._abort_source;
    };
    return _processor.process(stream, std::move(in), client_state, std::move(permit), std::move(trace_state), opcode, version, dialect,
            request_start_timestamp, _stats_key, std::move(get_abort_source));
}

future<cql_processor::process_fn_return_type>
cql_processor::process(uint16_t stream, request_reader in, service::client_state& client_state, service_permit permit,
        tracing::trace_state_ptr trace_state, cql_binary_opcode opcode, cql_protocol_version_type version, cql3::dialect dialect,
        api::timestamp_type request_start_timestamp, scheduling_group_key stats_key, abort_source_getter get_abort_source,
        cql3::computed_function_values cached_fn_calls, std::optional<db::timeout_clock::time_point> deadline, handling_node_bounce bounced)
{
    fragmented_temporary_buffer::istream is = in.get_stream();

    auto process_fn = [] (cql_binary_opcode op) {
        switch (op) {
        case cql_binary_opcode::EXECUTE:
            return process_execute_internal;
        case cql_binary_opcode::QUERY:
            return process_query_internal;
        case cql_binary_opcode::BATCH:
            return process_batch_internal;
        default:
            throw std::runtime_error(format("Unsupported opcode for processing: {}", static_cast<int>(op)));
        }
    } (opcode);

    co_await utils::get_local_injector().inject("transport_cql_request_pause", utils::wait_for_message(60s));

    bool init_trace = (bool)!bounced; // If the request was bounced, we already started the trace in the handler
    auto& sg_stats = scheduling_group_get_specific<cql_sg_stats>(stats_key);
    auto msg = co_await coroutine::try_future(process_fn(client_state, _query_processor, in, stream,
        version, permit, trace_state, init_trace, std::move(cached_fn_calls), deadline, dialect, sg_stats, request_start_timestamp, _memory_available));
    while (auto* bounce_msg = std::get_if<result_with_bounce>(&msg)) {
        auto shard = (*bounce_msg)->target_shard();
        auto&& cached_vals = (*bounce_msg)->take_cached_pk_function_calls();
        auto target_host = (*bounce_msg)->target_host();
        auto my_host_id = _query_processor.local().proxy().get_token_metadata_ptr()->get_topology().my_host_id();
        if (target_host == my_host_id) {
            // Shard bounce
            tracing::trace(trace_state, "Bouncing to shard {}", shard);
            auto sg = _bounce_request_smp_service_group;
            auto gcs = client_state.move_to_other_shard();
            auto gt = tracing::global_trace_state_ptr(trace_state);
            if (auto bounce_deadline = (*bounce_msg)->timeout()) {
                deadline = bounce_deadline;
            }
            msg = co_await container().invoke_on(shard, sg, [&, stream, dialect, version, request_start_timestamp, deadline] (cql_processor& processor) -> future<process_fn_return_type> {
                bytes_ostream linearization_buffer;
                request_reader in(is, linearization_buffer);
                auto local_client_state = gcs.get(&get_abort_source());
                auto local_trace_state = gt.get();
                auto& local_sg_stats = scheduling_group_get_specific<cql_sg_stats>(stats_key);
                co_return co_await process_fn(local_client_state, processor._query_processor, in, stream, version,
                        /* FIXME */empty_service_permit(), std::move(local_trace_state), false, cached_vals, deadline, dialect, local_sg_stats, request_start_timestamp,
                        processor._memory_available);
            });
        } else {
            // Node bounce
            if (bounced) {
                // If we already bounced between nodes, return the bounce message to the caller
                // to return a 'redirect' response to the bouncing node instead of bouncing again.
                co_return std::move(msg);
            }

            tracing::trace(trace_state, "Forwarding to node {} shard {}", target_host, shard);

            auto request_bytes = copy_istream(is);

            forward_cql_execute_request req{
                .request_buffer = std::move(request_bytes),
                .opcode = static_cast<uint8_t>(opcode),
                .cql_version = static_cast<uint8_t>(version),
                .dialect = dialect,
                .client_state = client_state,
                .trace_info = tracing::make_trace_info(trace_state),
                .cached_fn_calls = std::move(cached_vals),
                .deadline = to_wall_clock((*bounce_msg)->timeout().value()),
            };
            if (const auto shift = utils::get_local_injector().inject_parameter<int64_t>("forward_cql_shift_deadline_seconds")) {
                *req.deadline += std::chrono::seconds(*shift);
            }

            auto response = co_await forward_cql(
                target_host, shard, (*bounce_msg)->timeout().value(), (*bounce_msg)->is_write().value(),
                (*bounce_msg)->consistency().value(), stream, trace_state, std::move(req), get_abort_source(), (*bounce_msg)->on_forwarding_finished());

            co_return result_with_foreign_response_ptr(std::move(response));
        }
    }
    co_return std::move(msg);
}

cql3::dialect
cql_server::connection::get_dialect() const {
    return cql3::dialect{
        .duplicate_bind_variable_names_refer_to_same_variable = _server._config.cql_duplicate_bind_variable_names_refer_to_same_variable,
        .max_relations_in_where_clause = _server._config.max_relations_in_where_clause,
        .in_bind_variable_name_uses_uppercase_operator = _server._config.cql_in_bind_variable_name_uses_uppercase_operator,
        .max_type_nesting = _server._max_type_nesting,
    };
}

future<std::unique_ptr<cql_server::response>>
cql_server::connection::process_register(uint16_t stream, request_reader in, service::client_state& client_state,
        tracing::trace_state_ptr trace_state) {
    using ret_type = std::unique_ptr<cql_server::response>;

    std::vector<sstring> event_types;
    auto sl = in.read_string_list(event_types);
    if (!sl) {
        return make_exception_future<ret_type>(std::move(sl).assume_error());
    }
    for (auto&& event_type : event_types) {
        utils::result_with_exception<event::event_type, exceptions::protocol_exception> et = parse_event_type(event_type);
        if (!et) {
            return std::move(et).assume_error().into_exception_future<ret_type>();
        }
        _server._notifier->register_event(std::move(et).value(), this);
    }
    _ready = true;
    on_connection_ready();
    return make_ready_future<ret_type>(make_ready(stream, std::move(trace_state)));
}

std::unique_ptr<cql_server::response> cql_server::connection::make_ready(int16_t stream, const tracing::trace_state_ptr& tr_state) const
{
    return std::make_unique<cql_server::response>(stream, cql_binary_opcode::READY, tr_state);
}

std::unique_ptr<cql_server::response> cql_server::connection::make_autheticate(int16_t stream, std::string_view clz, const tracing::trace_state_ptr& tr_state) const
{
    auto response = std::make_unique<cql_server::response>(stream, cql_binary_opcode::AUTHENTICATE, tr_state);
    response->write_string(clz);
    return response;
}

std::unique_ptr<cql_server::response> cql_server::connection::make_auth_success(int16_t stream, bytes b, const tracing::trace_state_ptr& tr_state) const {
    auto response = std::make_unique<cql_server::response>(stream, cql_binary_opcode::AUTH_SUCCESS, tr_state);
    response->write_bytes(std::move(b));
    return response;
}

std::unique_ptr<cql_server::response> cql_server::connection::make_auth_challenge(int16_t stream, bytes b, const tracing::trace_state_ptr& tr_state) const {
    auto response = std::make_unique<cql_server::response>(stream, cql_binary_opcode::AUTH_CHALLENGE, tr_state);
    response->write_bytes(std::move(b));
    return response;
}

std::unique_ptr<cql_server::response> cql_server::connection::make_supported(int16_t stream, const tracing::trace_state_ptr& tr_state) const
{
    std::multimap<sstring, sstring> opts;
    opts.insert({"CQL_VERSION", cql3::query_processor::CQL_VERSION});
    opts.insert({"COMPRESSION", "lz4"});
    opts.insert({"COMPRESSION", "snappy"});
    // CLIENT_OPTIONS value is a JSON string that can be used to pass client-specific configuration,
    // e.g. CQL driver configuration.
    opts.insert({"CLIENT_OPTIONS", ""});
    // Let drivers identify the connected node without an extra system.local query.
    opts.insert({"SCYLLA_HOST_ID", _server._gossiper.my_host_id().to_sstring()});
    if (_server._config.allow_shard_aware_drivers) {
        opts.insert({"SCYLLA_SHARD", format("{:d}", this_shard_id())});
        opts.insert({"SCYLLA_NR_SHARDS", format("{:d}", this_smp_shard_count())});
        opts.insert({"SCYLLA_SHARDING_ALGORITHM", dht::cpu_sharding_algorithm_name()});
        if (_server._config.shard_aware_transport_port) {
            opts.insert({"SCYLLA_SHARD_AWARE_PORT", format("{:d}", *_server._config.shard_aware_transport_port)});
        }
        if (_server._config.shard_aware_transport_port_ssl) {
            opts.insert({"SCYLLA_SHARD_AWARE_PORT_SSL", format("{:d}", *_server._config.shard_aware_transport_port_ssl)});
        }
        opts.insert({"SCYLLA_SHARDING_IGNORE_MSB", format("{:d}", _server._config.sharding_ignore_msb)});
        opts.insert({"SCYLLA_PARTITIONER", _server._config.partitioner_name});
    }
    for (cql_protocol_extension ext : supported_cql_protocol_extensions()) {
        const sstring ext_key_name = protocol_extension_name(ext);
        std::vector<sstring> params = additional_options_for_proto_ext(ext);
        if (params.empty()) {
            opts.emplace(ext_key_name, "");
        } else {
            for (sstring val : params) {
                opts.emplace(ext_key_name, std::move(val));
            }
        }
    }
    auto response = std::make_unique<cql_server::response>(stream, cql_binary_opcode::SUPPORTED, tr_state);
    response->write_string_multimap(std::move(opts));
    return response;
}

class cql_server::fmt_visitor : public messages::result_message::visitor_base {
private:
    uint8_t _version;
    cql_server::response& _response;
    bool _skip_metadata;
    cql_metadata_id_wrapper _metadata_id;
public:
    fmt_visitor(uint8_t version, cql_server::response& response, bool skip_metadata, cql_metadata_id_wrapper&& metadata_id)
        : _version{version}
        , _response{response}
        , _skip_metadata{skip_metadata}
        , _metadata_id(std::move(metadata_id))
    { }

    virtual void visit(const messages::result_message::void_message&) override {
        _response.write_int(0x0001);
    }

    virtual void visit(const messages::result_message::set_keyspace& m) override {
        _response.write_int(0x0003);
        _response.write_string(m.get_keyspace());
    }

    virtual void visit(const messages::result_message::prepared::cql& m) override {
        _response.write_int(0x0004);
        _response.write_short_bytes(m.get_id());
        if (_metadata_id.has_response_metadata_id()) {
            _response.write_short_bytes(_metadata_id.get_response_metadata_id().to_bytes_view());
        }
        _response.write(m.metadata(), _version);
        _response.write(*m.result_metadata(), _metadata_id);
    }

    virtual void visit(const messages::result_message::schema_change& m) override {
        auto change = m.get_change();
        switch (change->type) {
        case event::event_type::SCHEMA_CHANGE: {
            auto sc = static_pointer_cast<event::schema_change>(change);
            _response.write_int(0x0005);
            _response.serialize(*sc, _version);
            break;
        }
        default:
            SCYLLA_ASSERT(0);
        }
    }

    virtual void visit(const messages::result_message::rows& m) override {
        _response.write_int(0x0002);
        auto& rs = m.rs();
        _response.write(rs.get_metadata(), _metadata_id, _skip_metadata);
        auto row_count_plhldr = _response.write_int_placeholder();

        class visitor {
            cql_server::response& _response;
            int64_t _row_count = 0;
        public:
            visitor(cql_server::response& r) : _response(r) { }

            void start_row() {
                _row_count++;
            }
            void accept_value(std::optional<managed_bytes_view> cell) {
                _response.write_value(cell);
            }
            void end_row() { }

            int64_t row_count() const { return _row_count; }
        };

        auto v = visitor(_response);
        rs.visit(v);
        row_count_plhldr.write(v.row_count()); // even though the placeholder is for int32_t we won't overflow because of memory limits
    }
};

// A warning is sent to the client as a CQL [string], which is limited to
// 65535 bytes. A longer warning - e.g., the oversized-batch warning, which
// lists all the tables the batch writes to - is truncated, and ends with
// " [truncated]", as in Cassandra.
static std::vector<sstring> truncate_warnings(std::vector<sstring> warnings) {
    constexpr size_t max_size = std::numeric_limits<uint16_t>::max();
    constexpr std::string_view truncated = " [truncated]";
    for (auto& w : warnings) {
        if (w.size() > max_size) {
            size_t len = max_size - truncated.size();
            // Don't cut a multi-byte UTF-8 character in the middle.
            while (len > 0 && (static_cast<uint8_t>(w[len]) & 0xc0) == 0x80) {
                --len;
            }
            w = sstring(w.data(), len) + sstring(truncated);
        }
    }
    return warnings;
}

std::unique_ptr<cql_server::response>
make_result(int16_t stream, messages::result_message& msg, const tracing::trace_state_ptr& tr_state,
        cql_protocol_version_type version, cql_metadata_id_wrapper&& metadata_id, bool skip_metadata) {
    auto response = std::make_unique<cql_server::response>(stream, cql_binary_opcode::RESULT, tr_state);
    if (!msg.warnings().empty() && version > 3) [[unlikely]] {
        response->set_frame_flag(cql_frame_flags::warning);
        response->write_string_list(truncate_warnings(msg.warnings()));
    }
    if (msg.custom_payload()) {
        response->set_frame_flag(cql_frame_flags::custom_payload);
        response->write_string_bytes_map(msg.custom_payload().value());
    }
    cql_server::fmt_visitor fmt{version, *response, skip_metadata, std::move(metadata_id)};
    msg.accept(fmt);
    return response;
}

std::unique_ptr<cql_server::response>
cql_server::connection::make_topology_change_event(const event::topology_change& event) const
{
    auto response = std::make_unique<cql_server::response>(-1, cql_binary_opcode::EVENT, tracing::trace_state_ptr());
    response->write_string("TOPOLOGY_CHANGE");
    response->write_string(to_string(event.change));
    response->write_inet(event.node);
    return response;
}

std::unique_ptr<cql_server::response>
cql_server::connection::make_status_change_event(const event::status_change& event) const
{
    auto response = std::make_unique<cql_server::response>(-1, cql_binary_opcode::EVENT, tracing::trace_state_ptr());
    response->write_string("STATUS_CHANGE");
    response->write_string(to_string(event.status));
    response->write_inet(event.node);
    return response;
}

std::unique_ptr<cql_server::response>
cql_server::connection::make_schema_change_event(const event::schema_change& event) const
{
    auto response = std::make_unique<cql_server::response>(-1, cql_binary_opcode::EVENT, tracing::trace_state_ptr());
    response->write_string("SCHEMA_CHANGE");
    response->serialize(event, _version);
    return response;
}

std::unique_ptr<cql_server::response>
cql_server::connection::make_client_routes_change_event(const event::client_routes_change& event) const
{
    auto response = std::make_unique<cql_server::response>(-1, cql_binary_opcode::EVENT, tracing::trace_state_ptr());
    response->write_string("CLIENT_ROUTES_CHANGE");
    response->serialize(event, _version);
    return response;
}

void cql_server::connection::write_response(foreign_ptr<std::unique_ptr<cql_server::response>>&& response, cql_compression compression)
{
    _ready_to_respond = _ready_to_respond.then([this, compression, response = std::move(response)] () mutable {
        cql_server::response& r = *response;
        auto del = make_deleter([response = std::move(response)] {});
        return r.write_message(_write_buf, _version, compression, std::move(del));
    });
}

future<> cql_server::response::write_message(output_stream<char>& out, uint8_t version, cql_compression compression, seastar::deleter del) {
    if (compression != cql_compression::none) {
        compress(compression);
    }
    utils::result_with_exception_ptr<temporary_buffer<char>> frame = make_frame(version, _body.size());
    if (!frame) [[unlikely]] {
        return make_exception_future<>(std::move(frame).assume_error());
    }
    return out.write(std::move(frame).assume_value()).then([this, &out, del = std::move(del)] mutable {
        return do_for_each(_body.begin(), _body.end(), [&out, del = std::move(del)] (bytes_view fragment) mutable {
            temporary_buffer<char> buf(reinterpret_cast<char*>(const_cast<signed char*>(fragment.data())), fragment.size(), del.share());
            return out.write(std::move(buf));
        }).then([&out] {
            return out.flush();
        });
    });
}

void cql_server::response::compress(cql_compression compression)
{
    switch (compression) {
    case cql_compression::lz4:
        compress_lz4();
        break;
    case cql_compression::snappy:
        compress_snappy();
        break;
    default:
        throw std::invalid_argument("Invalid CQL compression algorithm");
    }
    set_frame_flag(cql_frame_flags::compression);
}

void cql_server::response::compress_lz4()
{
    auto input_buffer = input_buffer_guard();
    auto output_buffer = output_buffer_guard();

    auto in = input_buffer.get_linearized_view(_body);
    size_t output_len = LZ4_COMPRESSBOUND(in.size()) + 4;
    auto bytes_ostream = output_buffer.make_bytes_ostream(output_len, [&in] (bytes_mutable_view out) -> utils::result_with_exception<size_t, std::runtime_error> {
        out.data()[0] = (in.size() >> 24) & 0xFF;
        out.data()[1] = (in.size() >> 16) & 0xFF;
        out.data()[2] = (in.size() >> 8) & 0xFF;
        out.data()[3] = in.size() & 0xFF;
        auto ret = LZ4_compress_default(reinterpret_cast<const char*>(in.data()), reinterpret_cast<char*>(out.data() + 4), in.size(), out.size() - 4);
        if (ret == 0) {
            return bo::failure(std::runtime_error("CQL frame LZ4 compression failure"));
        }
        return bo::success(static_cast<size_t>(ret) + 4);
    });
    if (!bytes_ostream) {
        throw std::move(bytes_ostream).as_failure();
    }
    _body = std::move(bytes_ostream).value();
}

void cql_server::response::compress_snappy()
{
    auto input_buffer = input_buffer_guard();
    auto output_buffer = output_buffer_guard();

    auto in = input_buffer.get_linearized_view(_body);
    size_t output_len = snappy_max_compressed_length(in.size());
    auto bytes_ostream = output_buffer.make_bytes_ostream(output_len, [&in] (bytes_mutable_view out) -> utils::result_with_exception<size_t, std::runtime_error> {
        // FIXME: snappy internally performs allocations greater than 128 kiB.
        const memory::scoped_large_allocation_warning_threshold slawt{256*1024};
        size_t actual_len = out.size();
        if (snappy_compress(reinterpret_cast<const char*>(in.data()), in.size(), reinterpret_cast<char*>(out.data()), &actual_len) != SNAPPY_OK) {
            return bo::failure(std::runtime_error("CQL frame Snappy compression failure"));
        }
        return bo::success(actual_len);
    });
    if (!bytes_ostream) {
        throw std::move(bytes_ostream).as_failure();
    }
    _body = std::move(bytes_ostream).value();
}

void cql_server::response::serialize(const event::schema_change& event, uint8_t version)
{
    write_string(to_string(event.change));
    write_string(to_string(event.target));
    write_string(event.keyspace);
    switch (event.target) {
    case event::schema_change::target_type::KEYSPACE:
        break;
    case event::schema_change::target_type::TYPE:
    case event::schema_change::target_type::TABLE:
        write_string(event.arguments[0]);
        break;
    case event::schema_change::target_type::FUNCTION:
    case event::schema_change::target_type::AGGREGATE:
        write_string(event.arguments[0]);
        write_string_list(std::vector<sstring>(event.arguments.begin() + 1, event.arguments.end()));
        break;
    }
}

void cql_server::response::serialize(const event::client_routes_change& event, uint8_t version)
{
    write_string(to_string(event.change));
    write_string_list(event.get_connection_ids());
    write_string_list(event.get_host_ids());
}

void cql_server::response::write_byte(uint8_t b)
{
    auto s = reinterpret_cast<const int8_t*>(&b);
    _body.write(bytes_view(s, sizeof(b)));
}

void cql_server::response::write_int(int32_t n)
{
    auto u = htonl(n);
    auto *s = reinterpret_cast<const int8_t*>(&u);
    _body.write(bytes_view(s, sizeof(u)));
}

cql_server::response::placeholder<int32_t> cql_server::response::write_int_placeholder() {
    return placeholder<int32_t>(_body.write_place_holder(sizeof(int32_t)));
}

void cql_server::response::write_long(int64_t n)
{
    auto u = htonq(n);
    auto *s = reinterpret_cast<const int8_t*>(&u);
    _body.write(bytes_view(s, sizeof(u)));
}

void cql_server::response::write_short(uint16_t n)
{
    auto u = htons(n);
    auto *s = reinterpret_cast<const int8_t*>(&u);
    _body.write(bytes_view(s, sizeof(u)));
}

template<typename T>
inline
T cast_if_fits(size_t v) {
    size_t max = std::numeric_limits<T>::max();
    if (v > max) {
        throw std::runtime_error(format("Value too large, {:d} > {:d}", v, max));
    }
    return static_cast<T>(v);
}

void cql_server::response::write_string(std::string_view s)
{
    write_short(cast_if_fits<uint16_t>(s.size()));
    _body.write(bytes_view(reinterpret_cast<const int8_t*>(s.data()), s.size()));
}

void cql_server::response::write_bytes_as_string(bytes_view s)
{
    write_short(cast_if_fits<uint16_t>(s.size()));
    _body.write(s);
}

void cql_server::response::write_long_string(const sstring& s)
{
    write_int(cast_if_fits<int32_t>(s.size()));
    _body.write(bytes_view(reinterpret_cast<const int8_t*>(s.data()), s.size()));
}

void cql_server::response::write_string_list(std::vector<sstring> string_list)
{
    write_short(cast_if_fits<uint16_t>(string_list.size()));
    for (auto&& s : string_list) {
        write_string(s);
    }
}

void cql_server::response::write_bytes(bytes b)
{
    write_int(cast_if_fits<int32_t>(b.size()));
    _body.write(b);
}

void cql_server::response::write_short_bytes(bytes_view b)
{
    write_short(cast_if_fits<uint16_t>(b.size()));
    _body.write(b);
}

void cql_server::response::write_inet(socket_address inet)
{
    auto addr = inet.addr();
    write_byte(uint8_t(addr.size()));
    auto * p = static_cast<const int8_t*>(addr.data());
    _body.write(bytes_view(p, addr.size()));
    write_int(inet.port());
}

void cql_server::response::write_inetaddr(const net::inet_address& addr)
{
    write_byte(uint8_t(addr.size()));
    _body.write(bytes_view(static_cast<const int8_t*>(addr.data()), addr.size()));
}

void cql_server::response::write_consistency(db::consistency_level c)
{
    write_short(consistency_to_wire(c));
}

void cql_server::response::write_string_map(std::map<sstring, sstring> string_map)
{
    write_short(cast_if_fits<uint16_t>(string_map.size()));
    for (auto&& s : string_map) {
        write_string(s.first);
        write_string(s.second);
    }
}

void cql_server::response::write_string_multimap(std::multimap<sstring, sstring> string_map)
{
    std::vector<sstring> keys;
    for (auto it = string_map.begin(), end = string_map.end(); it != end; it = string_map.upper_bound(it->first)) {
        keys.push_back(it->first);
    }
    write_short(cast_if_fits<uint16_t>(keys.size()));
    for (auto&& key : keys) {
        std::vector<sstring> values;
        auto range = string_map.equal_range(key);
        for (auto it = range.first; it != range.second; ++it) {
            values.push_back(it->second);
        }
        write_string(key);
        write_string_list(values);
    }
}

void cql_server::response::write_string_bytes_map(const std::unordered_map<sstring, bytes>& map)
{
    write_short(cast_if_fits<uint16_t>(map.size()));
    for (auto&& s : map) {
        write_string(s.first);
        write_bytes(s.second);
    }
}

void cql_server::response::write_value(bytes_opt value)
{
    if (!value) {
        write_int(-1);
        return;
    }

    write_int(value->size());
    _body.write(*value);
}

void cql_server::response::write_value(std::optional<managed_bytes_view> value)
{
    if (!value) {
        write_int(-1);
        return;
    }

    write_int(value->size_bytes());
    while (!value->empty()) {
        _body.write(value->current_fragment());
        value->remove_current();
    }
}

class type_codec {
private:
    enum class type_id : int16_t {
        CUSTOM    = 0x0000,
        ASCII     = 0x0001,
        BIGINT    = 0x0002,
        BLOB      = 0x0003,
        BOOLEAN   = 0x0004,
        COUNTER   = 0x0005,
        DECIMAL   = 0x0006,
        DOUBLE    = 0x0007,
        FLOAT     = 0x0008,
        INT       = 0x0009,
        TIMESTAMP = 0x000B,
        UUID      = 0x000C,
        VARCHAR   = 0x000D,
        VARINT    = 0x000E,
        TIMEUUID  = 0x000F,
        INET      = 0x0010,
        DATE      = 0x0011,
        TIME      = 0x0012,
        SMALLINT  = 0x0013,
        TINYINT   = 0x0014,
        DURATION  = 0x0015,
        LIST      = 0x0020,
        MAP       = 0x0021,
        SET       = 0x0022,
        UDT       = 0x0030,
        TUPLE     = 0x0031,
    };

    using type_id_to_type_type = std::unordered_map<data_type, type_id>;

    static thread_local const type_id_to_type_type type_id_to_type;
public:
    static void encode(cql_server::response& r, data_type type) {
        type = type->underlying_type();

        // For compatibility sake, we still return DateType as the timestamp type in resultSet metadata (#5723)
        if (type == date_type) {
            type = timestamp_type;
        }

        auto i = type_id_to_type.find(type);
        if (i != type_id_to_type.end()) {
            r.write_short(static_cast<std::underlying_type<type_id>::type>(i->second));
            return;
        }

        if (type->is_reversed()) {
            fail(unimplemented::cause::REVERSED);
        }
        if (type->is_user_type()) {
            r.write_short(uint16_t(type_id::UDT));
            auto udt = static_pointer_cast<const user_type_impl>(type);
            r.write_string(udt->_keyspace);
            r.write_bytes_as_string(udt->_name);
            r.write_short(udt->size());
            for (auto&& i : std::views::iota(0u, udt->size())) {
                r.write_bytes_as_string(udt->field_name(i));
                encode(r, udt->field_type(i));
            }
            return;
        }
        if (type->is_tuple()) {
            r.write_short(uint16_t(type_id::TUPLE));
            auto ttype = static_pointer_cast<const tuple_type_impl>(type);
            r.write_short(ttype->size());
            for (auto&& t : ttype->all_types()) {
                encode(r, t);
            }
            return;
        }
        if (type->is_vector()) {
            r.write_short(uint16_t(type_id::CUSTOM));
            r.write_string(type->name());
            return;
        }
        if (type->is_collection()) {
            auto&& ctype = static_cast<const collection_type_impl*>(type.get());
            if (ctype->get_kind() == abstract_type::kind::map) {
                r.write_short(uint16_t(type_id::MAP));
                auto&& mtype = static_cast<const map_type_impl*>(ctype);
                encode(r, mtype->get_keys_type());
                encode(r, mtype->get_values_type());
            } else if (ctype->get_kind() == abstract_type::kind::set) {
                r.write_short(uint16_t(type_id::SET));
                auto&& stype = static_cast<const set_type_impl*>(ctype);
                encode(r, stype->get_elements_type());
            } else if (ctype->get_kind() == abstract_type::kind::list) {
                r.write_short(uint16_t(type_id::LIST));
                auto&& ltype = static_cast<const list_type_impl*>(ctype);
                encode(r, ltype->get_elements_type());
            } else {
                abort();
            }
            return;
        }
        abort();
    }
};

thread_local const type_codec::type_id_to_type_type type_codec::type_id_to_type {
    { ascii_type, type_id::ASCII },
    { long_type, type_id::BIGINT },
    { bytes_type, type_id::BLOB },
    { boolean_type, type_id::BOOLEAN },
    { counter_type, type_id::COUNTER },
    { decimal_type, type_id::DECIMAL },
    { double_type, type_id::DOUBLE },
    { float_type, type_id::FLOAT },
    { int32_type, type_id::INT },
    { byte_type, type_id::TINYINT },
    { duration_type, type_id::DURATION },
    { short_type, type_id::SMALLINT },
    { timestamp_type, type_id::TIMESTAMP },
    { uuid_type, type_id::UUID },
    { utf8_type, type_id::VARCHAR },
    { varint_type, type_id::VARINT },
    { timeuuid_type, type_id::TIMEUUID },
    { simple_date_type, type_id::DATE },
    { time_type, type_id::TIME },
    { inet_addr_type, type_id::INET },
};

void cql_server::response::write(const cql3::metadata& m, const cql_metadata_id_wrapper& metadata_id, bool no_metadata) {
    auto flags = m.flags();
    bool global_tables_spec = m.flags().contains<cql3::metadata::flag::GLOBAL_TABLES_SPEC>();
    bool has_more_pages = m.flags().contains<cql3::metadata::flag::HAS_MORE_PAGES>();

    if (no_metadata) {
        flags.set<cql3::metadata::flag::NO_METADATA>();
    }

    if (metadata_id.has_request_metadata_id() && metadata_id.has_response_metadata_id()) {
        if (metadata_id.get_request_metadata_id() != metadata_id.get_response_metadata_id()) {
            flags.remove<cql3::metadata::flag::NO_METADATA>();
            flags.set<cql3::metadata::flag::METADATA_CHANGED>();
            no_metadata = false;
        }
    }

    write_int(flags.mask());
    write_int(m.column_count());

    if (has_more_pages) {
        write_value(m.paging_state()->serialize());
    }

    if (no_metadata) {
        return;
    }

    if (flags.contains<cql3::metadata::flag::METADATA_CHANGED>()) {
        write_short_bytes(metadata_id.get_response_metadata_id().to_bytes_view());
    }

    auto names_i = m.get_names().begin();

    if (global_tables_spec) {
        auto first_spec = *names_i;
        write_string(first_spec->ks_name);
        write_string(first_spec->cf_name);
    }

    for (uint32_t i = 0; i < m.column_count(); ++i, ++names_i) {
        lw_shared_ptr<cql3::column_specification> name = *names_i;
        if (!global_tables_spec) {
            write_string(name->ks_name);
            write_string(name->cf_name);
        }
        write_string(name->name->text());
        type_codec::encode(*this, name->type);
    }
}

void cql_server::response::write(const cql3::prepared_metadata& m, uint8_t version)
{
    bool global_tables_spec = m.flags().contains<cql3::prepared_metadata::flag::GLOBAL_TABLES_SPEC>();

    write_int(m.flags().mask());
    write_int(m.names().size());

    if (version >= 4) {
        if (!global_tables_spec) {
            write_int(0);
        } else {
            write_int(m.partition_key_bind_indices().size());
            for (uint16_t bind_index : m.partition_key_bind_indices()) {
                write_short(bind_index);
            }
        }
    }

    if (global_tables_spec) {
        write_string(m.names()[0]->ks_name);
        write_string(m.names()[0]->cf_name);
    }

    for (auto const& name : m.names()) {
        if (!global_tables_spec) {
            write_string(name->ks_name);
            write_string(name->cf_name);
        }
        write_string(name->name->text());
        type_codec::encode(*this, name->type);
    }
}

bool cql_metadata_id_wrapper::has_request_metadata_id() const {
    return _request_metadata_id.has_value();
}

bool cql_metadata_id_wrapper::has_response_metadata_id() const {
    return _response_metadata_id.has_value();
}

const cql3::cql_metadata_id_type& cql_metadata_id_wrapper::get_request_metadata_id() const {
    if (!has_request_metadata_id()) {
        on_internal_error(clogger, "request metadata_id is empty");
    }
    return _request_metadata_id.value();
}

const cql3::cql_metadata_id_type& cql_metadata_id_wrapper::get_response_metadata_id() const {
    if (!has_response_metadata_id()) {
        on_internal_error(clogger, "response metadata_id is empty");
    }
    return _response_metadata_id.value();
}

future<utils::chunked_vector<foreign_ptr<std::unique_ptr<client_data>>>> cql_server::get_client_data() {
    utils::chunked_vector<foreign_ptr<std::unique_ptr<client_data>>> ret;
    co_await for_each_gently([&ret] (const generic_server::connection& c) {
        const connection& conn = dynamic_cast<const connection&>(c);
        ret.emplace_back(make_foreign(std::make_unique<client_data>(conn.make_client_data())));
    });
    co_return ret;
}

future<> cql_server::update_connections_scheduling_group() {
    return for_each_gently([] (generic_server::connection& conn) {
        connection& cql_conn = dynamic_cast<connection&>(conn);
        cql_conn.update_scheduling_group();
    });
}

future<> cql_server::update_connections_service_level_params() {
    return for_each_gently([this] (generic_server::connection& conn) {
        connection& cql_conn = dynamic_cast<connection&>(conn);
        auto& cs = cql_conn.get_client_state();
        auto& user = cs.user();

        if (user && user->name) {
            auto slo = _sl_controller.find_cached_effective_service_level(user->name.value());
            if (slo) {
                cs.update_per_service_level_params(*slo);
            }
        }
        cql_conn.update_scheduling_group();
    });
}

future<std::vector<connection_service_level_params>> cql_server::get_connections_service_level_params() {
    std::vector<connection_service_level_params> sl_params;
    co_await for_each_gently([&sl_params] (const generic_server::connection& conn) {
        auto& cql_conn = dynamic_cast<const connection&>(conn);
        auto& client_state = cql_conn.get_client_state();
        auto& user = client_state.user();
        auto role_name = user 
                ? (user->name ? *(user->name) : "ANONYMOUS") 
                : "UNAUTHENTICATED";

        sl_params.emplace_back(std::move(role_name), client_state.get_timeout_config(), client_state.get_workload_type(), cql_conn.get_scheduling_group().name());
    });
    co_return sl_params;
}

}
