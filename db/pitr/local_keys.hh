/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <map>
#include <optional>
#include <unordered_map>
#include <vector>

#include <seastar/core/future.hh>
#include <seastar/core/sstring.hh>

#include "bytes.hh"
#include "db/pitr/backup_period.hh"
#include "schema/schema_fwd.hh"
#include "seastarx.hh"

namespace data_dictionary {
class keyspace_metadata;
}

namespace cql3 {
class query_processor;
}

namespace db {
class extensions;
}

/// A table can be encrypted at rest with a key that each node reads from a file
/// of its own (LocalFileSystemKeyProviderFactory). A node that doesn't have the
/// file creates one, with a new key. This is enough for sstables, which only
/// their node reads. But a backup is also read by other nodes, perhaps after the
/// node that wrote it was lost, so all of them need the same key.
///
/// So when continuous backup is enabled for such tables, the user gets a
/// warning, which also says which nodes have different keys now. This is not an
/// error, because the user can still copy the file.
///
/// The keys are compared without sending them: the nodes get a random challenge,
/// and each answers with an HMAC of it, whose key is derived from the table's
/// key. Whoever sees the answers only learns which of them are equal.
namespace db::pitr {

/// The warnings of a statement that creates or changes the table `s`, or nullopt
/// if there is nothing to warn about. `old` is the table before it, or null, and
/// `option` is what the statement sets continuous_backup_enabled to. There is a
/// warning if it enables continuous backup, or changes the key of a table that
/// has it.
future<std::optional<sstring>> local_keys_warning(cql3::query_processor& qp, const data_dictionary::keyspace_metadata& ks,
        const schema* old, const schema& s, enabled_option option);
/// The same, for enabling it for all the tables of a keyspace that can have it,
/// including new ones. `ks` is the keyspace as the statement leaves it.
future<std::optional<sstring>> local_keys_warning(cql3::query_processor& qp, const data_dictionary::keyspace_metadata& ks,
        const std::unordered_map<sstring, schema_ptr>& tables);
/// The same, for all the keyspaces.
future<std::optional<sstring>> local_keys_warning(cql3::query_processor& qp);

/// What a node answers when it is asked to prove which keys it has, without
/// telling them. For each of these options, which are as returned by
/// data_key_provider::local_key_options(), nullopt if the node has no such key,
/// and empty if the key is too short: trying all the possible keys would find
/// the one that gives this answer.
future<std::vector<std::optional<bytes>>> answer_key_challenge(const db::extensions& exts, bytes challenge, std::vector<std::map<sstring, sstring>> keys);

/// The answer for one key.
bytes answer_key_challenge(bytes_view key, bytes_view challenge);

}
