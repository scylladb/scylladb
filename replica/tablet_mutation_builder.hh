/*
 * Copyright (C) 2023-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "mutation/mutation.hh"
#include "db/system_keyspace.hh"
#include "service/session.hh"
#include "locator/tablets.hh"

namespace replica {

class tablet_mutation_builder {
    api::timestamp_type _ts;
    schema_ptr _s;
    mutation _m;
private:
    clustering_key get_ck(dht::token last_token) {
        return clustering_key::from_single_value(*_s, data_value(dht::token::to_int64(last_token)).serialize_nonnull());
    }
public:
    tablet_mutation_builder(api::timestamp_type ts, table_id table)
            : _ts(ts)
            , _s(db::system_keyspace::tablets())
            , _m(_s, partition_key::from_single_value(*_s,
                    data_value(table.uuid()).serialize_nonnull()
            ))
    { }

    tablet_mutation_builder& set_new_replicas(dht::token last_token, locator::tablet_replica_set replicas);
    tablet_mutation_builder& set_replicas(dht::token last_token, locator::tablet_replica_set replicas);
    tablet_mutation_builder& set_stage(dht::token last_token, locator::tablet_transition_stage stage);
    tablet_mutation_builder& set_transition(dht::token last_token, locator::tablet_transition_kind);
    tablet_mutation_builder& set_session(dht::token last_token, service::session_id);
    tablet_mutation_builder& del_session(dht::token last_token);
    tablet_mutation_builder& del_transition(dht::token last_token, const gms::feature_service& features);
    // Clears the session, which aborts the replicas' work for the stage, and marks the transition
    // cancelled: a repair by clearing repair_task_info, as del_repair_tablet_request() does,
    // anything else by the cancel flag, which needs features.tablet_transition_cancel.
    tablet_mutation_builder& cancel_transition(dht::token last_token, const locator::tablet_transition_info&,
                                               const gms::feature_service&);
    tablet_mutation_builder& set_resize_decision(locator::resize_decision, const gms::feature_service&);
    tablet_mutation_builder& set_repair_time(dht::token last_token, db_clock::time_point repair_time);
    tablet_mutation_builder& set_sstables_repair_at(dht::token last_token, int64_t sstables_repaired_at);
    tablet_mutation_builder& set_repair_task_info(dht::token last_token, locator::tablet_task_info info, const gms::feature_service& features);
    tablet_mutation_builder& del_repair_task_info(dht::token last_token, const gms::feature_service& features);
    tablet_mutation_builder& set_pending_repair_request(dht::token last_token, locator::tablet_task_info info, const gms::feature_service& features);
    tablet_mutation_builder& del_pending_repair_request(dht::token last_token, const gms::feature_service& features);
    tablet_mutation_builder& set_migration_task_info(dht::token last_token, locator::tablet_task_info info, const gms::feature_service& features);
    tablet_mutation_builder& del_migration_task_info(dht::token last_token, const gms::feature_service& features);
    tablet_mutation_builder& set_resize_task_info(locator::tablet_task_info info, const gms::feature_service& features);
    tablet_mutation_builder& del_resize_task_info(const gms::feature_service& features);
    tablet_mutation_builder& set_base_table(table_id base_table);
    tablet_mutation_builder& set_snapshot_name(dht::token last_token, sstring snapshot_name);
    tablet_mutation_builder& del_snapshot_name(dht::token last_token);
    tablet_mutation_builder& set_raft_resize_info(dht::token last_token, const locator::tablet_raft_resize_info& raft_resize);
    // Needs the ALTERNATOR_TABLET_EXPORT feature. `exports` must be sorted. The column is a frozen
    // set, so a group0 command sets it at most once for a tablet.
    tablet_mutation_builder& set_pending_alternator_exports(dht::token last_token, const std::vector<utils::UUID>& exports);
    // The parameters of an alternator_export transition; del_transition() clears them.
    tablet_mutation_builder& set_alternator_export(dht::token last_token, utils::UUID export_id, locator::tablet_replica worker);


    bool empty() const {
        return _m.partition().empty();
    }

    mutation build() {
        return std::move(_m);
    }
};

} // namespace replica
