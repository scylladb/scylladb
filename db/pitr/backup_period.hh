/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <compare>
#include <functional>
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
    // The value of continuous_backup_location. It can't change while any table
    // has continuous backup, so the whole period is in one place.
    std::optional<sstring> location;
    // The table had no data when the period began, so the backup has everything.
    bool starts_empty;
    // Although the table had no data, the archived commitlog also has writes
    // that are not a part of this period, because this is the same table before
    // it was truncated, or an older table with the same ID. Nothing in the
    // archive says that these writes were deleted. Only a base tells exactly
    // which writes came later. Until there is one, a restore takes those whose
    // timestamp is after this one: when the TRUNCATE was requested, or when the
    // table was created. The period begins when the TRUNCATE ends, but a write
    // that was made during the TRUNCATE may have survived it.
    std::optional<api::timestamp_type> older_writes_until;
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
    // When the table was dropped. It is set only in its last period. This is also
    // the end of the period, unless continuous backup was disabled before.
    std::optional<api::timestamp_type> dropped;
    // For a period that ended, how many seconds are left until it is forgotten:
    // the retention period, less the time that passed since then.
    std::optional<int32_t> ttl;
};

/// A table, also one that was dropped. A table with the same name and ID may have
/// been created again, and then this is both of them.
struct table_key {
    sstring keyspace_name;
    sstring table_name;
    table_id table;

    std::strong_ordering operator<=>(const table_key&) const = default;
};

/// All the periods, from the oldest, of one table: one that exists, or one that
/// was dropped. There may have been several tables with the same name.
struct backup_history {
    sstring keyspace_name;
    sstring table_name;
    table_id table;
    std::vector<backup_period> periods;

    bool dropped() const { return !periods.empty() && periods.back().dropped; }
    // Whether its last period ended because continuous backup was disabled.
    bool disabled() const { return !periods.empty() && periods.back().end && periods.back().end != periods.back().dropped; }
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
    // the first base, because the table had data that is only in the bases.
    api::timestamp_type earliest;
    // The last time in the period, or nullopt if the period didn't end.
    std::optional<api::timestamp_type> latest;
};

/// The histories of all the tables that had this name, from the oldest. Only the
/// last one can be of a table that exists.
future<std::vector<backup_history>> read_backup_histories(cql3::query_processor& qp, const sstring& keyspace_name, const sstring& table_name);

/// The histories of all the tables that have or had continuous backup, also
/// those that were dropped, and may still be restored.
future<utils::chunked_vector<backup_history>> read_all_backup_histories(cql3::query_processor& qp);

/// Calls `f` with the history of each of these tables, but only of those in
/// keyspaces that changed.
future<> for_each_changed_history(cql3::query_processor& qp, const changed_keyspaces::changes& changes, std::function<void(backup_history)> f);

/// Whether disabling the continuous backup of a table in this keyspace also gives
/// up what was already backed up. This is so only for Alternator tables, as in
/// DynamoDB. A CQL table can still be restored to a time before that.
bool disabling_gives_up_backup(std::string_view keyspace_name);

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
/// the table. If `until_disabled` is set, disabling continuous backup gives up
/// what was backed up before, so only the last time that it was enabled counts.
std::vector<restorable_range> find_restorable_ranges(std::span<const backup_period> periods, bool until_disabled = false);
/// The same, for this table, by disabling_gives_up_backup().
std::vector<restorable_range> find_restorable_ranges(const backup_history& history);

/// The value of continuous_backup_enabled in one scope, or nullopt if it isn't
/// set there.
using enabled_option = std::optional<bool>;

// These functions add to the mutations of a group0 command those that begin and
// end periods. `timestamp` is the timestamp of the command. They do nothing in a
// cluster that doesn't support point-in-time recovery yet.

/// What the command that creates a table knows about its future data.
enum class new_table_data {
    // The table will have only what users write to it.
    only_writes,
    // The same, but the user chose the ID of the table. Another table may have
    // had the same ID, and then the archive also has its writes.
    reused_id,
    // The table will get data that isn't written like users' writes.
    other,
};
/// The command creates the table `s` in the keyspace `ks`.
future<> record_create_table(cql3::query_processor& qp, const data_dictionary::keyspace_metadata& ks, const schema& s, enabled_option table_option,
        new_table_data data, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp);
/// The command changes the table, or its options, or both. `table_option` is
/// nullopt if it doesn't change continuous_backup_enabled.
future<> record_alter_table(cql3::query_processor& qp, const data_dictionary::keyspace_metadata& ks, const schema& old_schema, const schema& new_schema,
        std::optional<enabled_option> table_option, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp);
/// The command changes the keyspace, or its options, or both.
future<> record_alter_keyspace(cql3::query_processor& qp, const data_dictionary::keyspace_metadata& old_ks, const data_dictionary::keyspace_metadata& new_ks,
        utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp);
/// The command changes continuous_backup_enabled in the CLUSTER scope.
future<> record_alter_cluster(cql3::query_processor& qp, enabled_option cluster_option, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp);
/// The table was truncated, by a request that was made at the time `requested`.
future<> record_truncate_table(cql3::query_processor& qp, table_id table, api::timestamp_type requested, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp);
/// Data is added to the table as sstables, for example by "nodetool refresh",
/// so it isn't in the commitlog. This is called twice: before any of it is
/// added, so that it can't be forgotten, and with `done` after all of it was
/// added, because an earlier base has only a part of it.
future<> record_loaded_sstables(cql3::query_processor& qp, table_id table, bool done, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp);
/// There is a new base of the table, of this time. Does nothing if the period
/// ended.
future<> record_base(cql3::query_processor& qp, const open_period& p, api::timestamp_type time, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp);
/// The command changes the schema of the table, whose current schema is `s`.
future<> record_schema_change(cql3::query_processor& qp, const schema& s, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp);
/// The command drops the table.
future<> record_drop_table(cql3::query_processor& qp, const schema& table, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp);

}
