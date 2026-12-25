/*
 * Copyright (C) 2025-present ScyllaDB
 *
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <seastar/core/abort_source.hh>
#include <seastar/core/shared_mutex.hh>
#include "seastarx.hh"
#include "db/system_keyspace.hh"
#include "locator/tablets.hh"
#include "mutation/canonical_mutation.hh"
#include "raft/raft.hh"
#include "service/endpoint_lifecycle_subscriber.hh"
#include "service/raft/raft_group0.hh"
#include "service/raft/raft_group0_client.hh"
#include "schema/schema_fwd.hh"
#include "service/topology_state_machine.hh"
#include "db/view/view_building_state.hh"

namespace netw {
class messaging_service;
}

namespace raft {
class server;
}

namespace gms {
class gossiper;
}

namespace service {
class group0_guard;
class group0_update_collector;
class raft_group0;
}

namespace db {

namespace view {

class view_building_coordinator : public service::endpoint_lifecycle_subscriber {
    replica::database& _db;
    raft::server& _raft;
    service::raft_group0& _group0;
    db::system_keyspace& _sys_ks;
    gms::gossiper& _gossiper;
    netw::messaging_service& _messaging;
    db::view::view_building_state_machine& _vb_sm;
    const service::topology_state_machine& _topo_sm;
    const raft::term_t _term;
    abort_source& _as;

    // Set by wakeups that don't change `_vb_sm.version` (finished remote work, node up).
    bool _wakeup_pending = false;
    std::unordered_map<locator::tablet_replica, shared_future<std::optional<std::vector<utils::UUID>>>> _remote_work;
    shared_mutex _mutex; // guards `_finished_tasks` field
    std::unordered_map<locator::tablet_replica, std::unordered_set<utils::UUID>> _finished_tasks;

public:
    view_building_coordinator(replica::database& db, raft::server& raft, service::raft_group0& group0,
            db::system_keyspace& sys_ks, gms::gossiper& gossiper, netw::messaging_service& ms,
            db::view::view_building_state_machine& vb_sm, const service::topology_state_machine& topo_sm,
            raft::term_t term, abort_source& as);

    future<> run();
    future<> stop();

    void generate_tablet_migration_updates(service::group0_update_collector& out, const service::group0_guard& guard, const locator::tablet_map& tmap, locator::global_tablet_id gid, const locator::tablet_transition_info& trinfo);
    void generate_tablet_resize_updates(service::group0_update_collector& out, const service::group0_guard& guard, table_id table_id, const locator::tablet_map& old_tmap, const locator::tablet_map& new_tmap);

    void abort_tasks(service::group0_update_collector& out, const service::group0_guard& guard, table_id table_id);
    void abort_tasks(service::group0_update_collector& out, const service::group0_guard& guard, table_id table_id, locator::tablet_replica replica, dht::token last_token);
    void rollback_aborted_tasks(service::group0_update_collector& out, const service::group0_guard& guard, table_id table_id);
    void rollback_aborted_tasks(service::group0_update_collector& out, const service::group0_guard& guard, table_id table_id, locator::tablet_replica replica, dht::token last_token);

    future<> mark_view_build_statuses_on_node_join(utils::chunked_vector<canonical_mutation>& out, const service::group0_guard& guard, locator::host_id host_id);
    future<> remove_view_build_statuses_on_left_node(utils::chunked_vector<canonical_mutation>& out, const service::group0_guard& guard, locator::host_id host_id);

    virtual void on_up(const gms::inet_address& endpoint, locator::host_id host_id) override;

private:
    future<service::group0_guard> start_operation();
    future<> await_event(uint64_t seen_version);
    future<> commit_mutations(service::group0_guard guard, utils::chunked_vector<mutation> mutations, std::string_view description);
    void handle_coordinator_error(std::exception_ptr eptr);

    future<> finished_task_gc_fiber();
    future<> clean_finished_tasks();

    future<std::optional<service::group0_guard>> update_state(service::group0_guard guard);
    future<> work_on_view_building(service::group0_guard guard);

    std::vector<locator::host_id> get_hosts_with_build_status() const;
    future<> mark_view_build_status_started(const service::group0_guard& guard, table_id view_id, utils::chunked_vector<mutation>& out);
    future<> mark_all_remaining_view_build_statuses_started(const service::group0_guard& guard, table_id base_id, utils::chunked_vector<mutation>& out);
    future<> update_views_statuses(const service::group0_guard& guard, table_id base_id, utils::chunked_vector<mutation>& out);

    std::set<locator::tablet_replica> get_replicas_with_tasks();
    std::vector<utils::UUID> select_tasks_for_replica(locator::tablet_replica replica);

    void start_remote_worker(const locator::tablet_replica& replica, std::vector<utils::UUID> tasks);
    future<std::optional<std::vector<utils::UUID>>> work_on_tasks(locator::tablet_replica replica, std::vector<utils::UUID> tasks);
};

void abort_view_building_tasks(const db::view::view_building_state_machine& vb_sm,
        service::group0_update_collector& out, api::timestamp_type write_timestamp, table_id table_id, const locator::tablet_replica& replica, dht::token last_token);

}

}
