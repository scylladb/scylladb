/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <compare>
#include <map>
#include <optional>
#include <span>
#include <vector>

#include <seastar/core/future.hh>

#include "db/pitr/changed_keyspaces.hh"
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
/// A restore needs everything that was written to the table since it was empty,
/// or since the base that the restore begins with. The archived commitlog
/// itself can't tell if something is missing from it, for example what was
/// written while continuous backup was disabled. So each group0 command that
/// begins or ends the backup of a table also records this here, and a restore
/// uses only what is from one period.
struct backup_period {
    // The timestamp of the group0 command that began the period.
    api::timestamp_type start;
    // The timestamp of the command that ended it. If the period ended because
    // the table was truncated, or because sstables were loaded into it, another
    // one begins at the same time.
    std::optional<api::timestamp_type> end;
    // The table had no data when the period began, so the backup has everything.
    bool starts_empty;
    // The times of the first and of the last base of this period, if there are
    // any. A base is a snapshot that was uploaded, also with the data from before
    // the period. It can be used to restore the table to this time or later.
    std::optional<api::timestamp_type> first_base;
    std::optional<api::timestamp_type> last_base;
    // The period began when something began to load sstables into the table. It
    // ends when the loading ends, or fails. If the node that did this crashed,
    // nothing ends it, and we can't know when the loading ended. A base from
    // this period may have only a part of these sstables. This isn't always
    // exact: it isn't set if continuous backup was enabled in the middle of a
    // load, and if there are two loads together, the end of the first one ends
    // it.
    bool loading = false;
};

/// A table, also one that was dropped. A table with the same name and ID may have
/// been created again, and then this is both of them.
struct table_key {
    sstring keyspace_name;
    sstring table_name;
    table_id table;

    std::strong_ordering operator<=>(const table_key&) const = default;
};

/// A table with continuous backup, and the period of its backup.
struct open_period {
    sstring keyspace_name;
    sstring table_name;
    table_id table;
    backup_period period;
};

/// Some of the times that a table can be restored to: those in one period.
struct restorable_range {
    backup_period period;
    // The table can be restored to a time in the period only from here on. If
    // the period began with an empty table this is its start. Otherwise it is
    // the first base: the table had data that is only in the bases, and if the
    // period began because of a TRUNCATE, the archived commitlog still has the
    // data that it deleted, and nothing in it says so.
    api::timestamp_type earliest;
    // The last time in the period, or nullopt if the period didn't end.
    std::optional<api::timestamp_type> latest;
};

/// The periods of a table, from the oldest. Doesn't return those of an older
/// table that had the same name.
future<std::vector<backup_period>> read_backup_periods(cql3::query_processor& qp, const schema& s);

/// The periods, of all the tables, that didn't end.
future<utils::chunked_vector<open_period>> read_open_periods(cql3::query_processor& qp);
/// Updates a map of these periods after changes.
future<> update_open_periods(cql3::query_processor& qp, const changed_keyspaces::changes& changes, std::map<table_key, backup_period>& periods);

/// Whether this period still didn't end.
future<bool> is_open(cql3::query_processor& qp, const open_period& p);

/// The times that the table can be restored to, from the oldest. There are none
/// if there was no base yet and the table had data. `periods` are all those of
/// a table that has continuous backup now. Only the last time that it was
/// enabled counts.
std::vector<restorable_range> find_restorable_ranges(std::span<const backup_period> periods);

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
/// Data is added to the table as sstables, for example by "nodetool refresh",
/// so it isn't in the commitlog. This is called twice: before any of it is
/// added, so that it can't be forgotten, and with `done` after all of it was
/// added, because an earlier base has only a part of it.
future<> record_loaded_sstables(cql3::query_processor& qp, table_id table, bool done, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp);
/// There is a new base of the table, of this time. Does nothing if the period
/// ended.
future<> record_base(cql3::query_processor& qp, const open_period& p, api::timestamp_type time, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp);
/// The command drops the table.
void record_drop_table(const schema& table, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp);

}
