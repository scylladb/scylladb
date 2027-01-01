/*
 * Copyright (C) 2027-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

/// The backups that the DynamoDB API's ListBackups and DescribeBackup show, and
/// RestoreTableFromBackup restores.
///
/// Alternator doesn't support on-demand backups (CreateBackup) yet, so there is
/// only one kind: when a table that has point-in-time recovery is deleted, a
/// backup of type SYSTEM allows restoring it to its last state. It is not
/// stored anywhere: it is a name for the last time in the continuous backup of
/// the deleted table, which is kept anyway until the retention period passes.

#pragma once

#include <optional>
#include <string>
#include <string_view>

#include <seastar/core/future.hh>

#include "db/pitr/backup_period.hh"
#include "mutation/timestamp.hh"
#include "seastarx.hh"

namespace cql3 {
class query_processor;
}

namespace db::pitr {
struct restore;
}

namespace alternator {

/// The backup of a table that was deleted.
struct system_backup {
    db::pitr::backup_history history;
    // When the table was deleted. This is the time of the backup.
    api::timestamp_type deleted;
    // What to restore to get the table's last state: the last time before it
    // was deleted that it can be restored to. This is normally just before it
    // was deleted. But if sstables were loaded into the table shortly before
    // that, and no snapshot of the table has all their data, it is earlier:
    // usually just before this loading began.
    api::timestamp_type last_restorable;
    // For how many more seconds the backup will be kept.
    std::optional<int32_t> ttl;

    const sstring& table_name() const { return history.table_name; }
    // Whether it has everything that the table had when it was deleted.
    bool is_complete() const { return last_restorable == deleted - 1; }
    std::string arn() const;
};

/// The backup with this BackupArn. Throws an api_error if there is no such
/// backup, or if it isn't kept any more.
future<system_backup> find_system_backup(cql3::query_processor& qp, std::string_view arn);

/// The backup that is being restored, if it is a restore of a deleted table to
/// its last state.
future<std::optional<system_backup>> find_restored_backup(cql3::query_processor& qp, const db::pitr::restore& restore);

}
