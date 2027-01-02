/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <functional>
#include <initializer_list>
#include <optional>
#include <unordered_set>

#include <seastar/core/sstring.hh>

#include "schema/schema_fwd.hh"
#include "seastarx.hh"
#include "utils/observable.hh"

namespace service {
class raft_group0_client;
struct table_change;
}

namespace db::pitr {

/// Remembers which keyspaces changed in some group0 tables whose partition key is
/// the name of a keyspace, such as system.continuous_backup_periods. So whoever
/// follows such a table reads only what changed, instead of all of it again and
/// again. Used on shard 0.
class changed_keyspaces {
public:
    struct changes {
        // Everything should be read, and `keyspaces` is empty.
        bool all = false;
        std::unordered_set<sstring> keyspaces;

        bool empty() const { return !all && keyspaces.empty(); }
    };
private:
    std::unordered_set<table_id> _tables;
    std::optional<utils::observer<service::table_change>> _observer;
    changes _changes{.all = true};
    // What is being written now.
    changes _writing;
public:
    explicit changed_keyspaces(std::initializer_list<schema_ptr> tables);

    /// Calls `on_change` after each change was applied.
    void start(service::raft_group0_client& client, std::function<void()> on_change = {});
    void stop();

    /// What changed since the last call. The first time, everything. If a change
    /// can already be seen anywhere, for example if a table was dropped from
    /// memory, it is here. What is being written now is also here, but only a part
    /// of it may be there yet, so the next take() returns it again.
    changes take();
    /// Whether anything was written since the last take(), or during it.
    bool changed() const { return !_changes.empty() || !_writing.empty(); }
    /// What take() returned wasn't handled, because of a failure.
    void put_back(changes c);
    /// Until the next take(), don't remember anything. It will return everything.
    void forget();
private:
    static void add(changes& c, const sstring& keyspace);
};

}
