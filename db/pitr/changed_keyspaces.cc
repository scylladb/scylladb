/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/changed_keyspaces.hh"

#include <utility>

#include "keys/keys.hh"
#include "schema/schema.hh"
#include "service/raft/raft_group0_client.hh"
#include "types/types.hh"

namespace db::pitr {

// If there are more, reading everything isn't much slower. This limits the
// memory, for example if the object storage can't be reached for a long time.
static constexpr size_t max_keyspaces = 10'000;

changed_keyspaces::changed_keyspaces(std::initializer_list<schema_ptr> tables) {
    for (const auto& s : tables) {
        _tables.insert(s->id());
    }
}

void changed_keyspaces::start(service::raft_group0_client& client, std::function<void()> on_change) {
    _observer.emplace(client.observe_table_changes([this, on_change = std::move(on_change)] (service::table_change change) {
        if (change.table && !_tables.contains(change.table)) {
            return;
        }
        if (change.applied) {
            // Commands are applied one after the other.
            _writing = {};
        }
        auto& changes = change.applied ? _changes : _writing;
        if (change.table) {
            add(changes, value_cast<sstring>(utf8_type->deserialize(change.key->explode().front())));
        } else {
            changes = {.all = true};
        }
        if (change.applied && on_change) {
            on_change();
        }
    }));
}

void changed_keyspaces::stop() {
    _observer.reset();
}

void changed_keyspaces::add(changes& c, const sstring& keyspace) {
    if (c.all) {
        return;
    }
    c.keyspaces.insert(keyspace);
    if (c.keyspaces.size() > max_keyspaces) {
        c = {.all = true};
    }
}

void changed_keyspaces::forget() {
    _changes = {.all = true};
}

changed_keyspaces::changes changed_keyspaces::take() {
    auto ret = std::exchange(_changes, {});
    if (_writing.all) {
        ret.all = true;
        ret.keyspaces.clear();
    }
    for (const auto& keyspace : _writing.keyspaces) {
        add(ret, keyspace);
    }
    return ret;
}

void changed_keyspaces::put_back(changes c) {
    if (c.all) {
        forget();
    }
    for (const auto& keyspace : c.keyspaces) {
        add(_changes, keyspace);
    }
}

}
