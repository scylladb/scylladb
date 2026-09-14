/*
 * Copyright (C) 2020-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <seastar/core/semaphore.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/future.hh>
#include <seastar/net/inet_address.hh>

#include <unordered_map>

#include "protocol_server.hh"
#include "db/listener_config.hh"
#include "service/maintenance_mode.hh"

using namespace seastar;

namespace auth { class service; }
namespace service {
    class migration_notifier;
    class endpoint_lifecycle_notifier;
    class memory_limiter;
}
namespace gms { class gossiper; }
namespace cql3 { class query_processor; }
namespace qos { class service_level_controller; }
namespace db { class config; class cluster_config_manager; }
struct client_data;
class updateable_timeout_config;

namespace cql_transport {

class cql_server;
class cql_processor;
struct cql_listener_config;
struct connection_service_level_params;
class controller : public protocol_server {
    db::listener_configs _listeners;
    std::vector<socket_address> _listen_addresses;
    std::unique_ptr<sharded<cql_server>> _server;
    semaphore _ops_sem; /* protects start/stop operations on _server */
    named_gate _bg_stops;
    bool _stopped = false;

    sharded<auth::service>& _auth_service;
    sharded<service::migration_notifier>& _mnotifier;
    sharded<service::endpoint_lifecycle_notifier>& _lifecycle_notifier;
    sharded<gms::gossiper>& _gossiper;
    sharded<cql3::query_processor>& _qp;
    sharded<cql_processor>& _processor;
    sharded<service::memory_limiter>& _mem_limiter;
    sharded<qos::service_level_controller>& _sl_controller;
    sharded<db::cluster_config_manager>& _cluster_config_manager;
    sharded<updateable_timeout_config>& _timeout_config;
    const db::config& _config;
    scheduling_group_key _cql_opcode_stats_key;


    future<> set_cql_ready(bool ready);
    future<> do_start_server();
    future<> do_stop_server();

    future<> subscribe_server(sharded<cql_server>& server);
    future<> unsubscribe_server(sharded<cql_server>& server);

    cql_listener_config shard_aware_sibling(const sstring& name, const db::listener_config&,
            const std::unordered_map<sstring, net::inet_address>& resolved_addresses) const;
    future<> start_listening_on_tcp_sockets(sharded<cql_server>& cserver);
    future<> start_listening_on_maintenance_socket(sharded<cql_server>& cserver);

    maintenance_socket_enabled _used_by_maintenance_socket;

public:
    controller(sharded<auth::service>&, sharded<service::migration_notifier>&, sharded<gms::gossiper>&,
            sharded<cql3::query_processor>&, sharded<cql_processor>&, sharded<service::memory_limiter>&,
            sharded<qos::service_level_controller>&, sharded<service::endpoint_lifecycle_notifier>&,
            sharded<db::cluster_config_manager>&, sharded<updateable_timeout_config>& timeout_config,
            const db::config& cfg, db::listener_configs listeners, scheduling_group_key cql_opcode_stats_key, maintenance_socket_enabled used_by_maintenance_socket,
            seastar::scheduling_group sg);
    virtual sstring name() const override;
    virtual sstring protocol() const override;
    virtual sstring protocol_version() const override;
    virtual std::vector<socket_address> listen_addresses() const override;
    virtual future<> start_server() override;
    virtual future<> stop_server() override;
    virtual future<> request_stop_server() override;
    virtual future<utils::chunked_vector<foreign_ptr<std::unique_ptr<client_data>>>> get_client_data() override;
    future<> update_connections_scheduling_group();

    future<std::vector<connection_service_level_params>> get_connections_service_level_params();
};

} // namespace cql_transport
