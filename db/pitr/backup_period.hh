/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <optional>
#include <span>
#include <vector>

#include <seastar/core/future.hh>

#include "mutation/mutation.hh"
#include "mutation/timestamp.hh"
#include "schema/schema_fwd.hh"
#include "seastarx.hh"
#include "utils/chunked_vector.hh"

namespace cql3 {
class query_processor;
}

namespace data_dictionary {
class keyspace_metadata;
}

namespace db::pitr {

/// A period in which every write to a table is backed up: a row of the group0
/// table system.continuous_backup_periods. The times are write timestamps.
///
/// A table can be restored only if its backup has everything that was ever
/// written to it. The backup itself can't tell if something is missing, for
/// example what was written while continuous backup was disabled. So each group0
/// command that begins or ends the backup of a table also records this here. A
/// table without a period that begins with an empty table can't be restored, so
/// if some command doesn't record the beginning of a period, nothing is lost
/// without an error.
struct backup_period {
    // The timestamp of the group0 command that began the period.
    api::timestamp_type start;
    // The timestamp of the command that ended it. If the period ended with a
    // TRUNCATE, another one begins at the same time.
    std::optional<api::timestamp_type> end;
    // The table had no data when the period began, so the backup has everything.
    bool starts_empty;
};

/// The times that a table can be restored to.
struct restorable_range {
    api::timestamp_type earliest;
    // The table was truncated at this time, and can't be restored to this time
    // or to a later one: the backup still has the data that was deleted, and
    // nothing in it says that it was.
    std::optional<api::timestamp_type> truncated_at;
};

/// The periods of a table, from the oldest. Doesn't return those of an older
/// table that had the same name.
future<std::vector<backup_period>> read_backup_periods(cql3::query_processor& qp, const schema& s);

/// Returns nullopt if the table can't be restored to any time. `periods` are all
/// those of a table that has continuous backup now. Only the last time that it
/// was enabled counts.
std::optional<restorable_range> find_restorable_range(std::span<const backup_period> periods);

/// The value of continuous_backup_enabled in one scope, or nullopt if it isn't
/// set there.
using enabled_option = std::optional<bool>;

// These functions add to the mutations of a group0 command those that begin and
// end periods. `timestamp` is the timestamp of the command. They do nothing in a
// cluster that doesn't support point-in-time recovery yet.

/// The command creates the table `s` in the keyspace `ks`. `starts_empty` should
/// be false if the table will get data that isn't written like users' writes.
future<> record_create_table(cql3::query_processor& qp, const data_dictionary::keyspace_metadata& ks, const schema& s, enabled_option table_option,
        bool starts_empty, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp);
/// The command changes the table, or its options, or both. `table_option` is
/// nullopt if it doesn't change continuous_backup_enabled.
future<> record_alter_table(cql3::query_processor& qp, const data_dictionary::keyspace_metadata& ks, const schema& old_schema, const schema& new_schema,
        std::optional<enabled_option> table_option, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp);
/// The command changes the keyspace, or its options, or both.
future<> record_alter_keyspace(cql3::query_processor& qp, const data_dictionary::keyspace_metadata& old_ks, const data_dictionary::keyspace_metadata& new_ks,
        utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp);
/// The command changes continuous_backup_enabled in the CLUSTER scope.
future<> record_alter_cluster(cql3::query_processor& qp, enabled_option cluster_option, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp);
/// The command starts to truncate the table.
future<> record_truncate_table(cql3::query_processor& qp, table_id table, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp);
/// The command drops the table.
void record_drop_table(const schema& table, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp);

}
