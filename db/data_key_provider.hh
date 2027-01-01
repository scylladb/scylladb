/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <map>
#include <optional>
#include <stdexcept>
#include <vector>

#include <seastar/core/future.hh>
#include <seastar/core/sstring.hh>
#include <seastar/util/noncopyable_function.hh>

#include "bytes.hh"
#include "schema/schema_fwd.hh"
#include "seastarx.hh"

/// Encryption at rest encrypts sstables and the commitlog on its own, with
/// extensions of their files. This is for code that stores the data of user
/// tables in another format, and should encrypt it with the same keys.
namespace db {

/// The key of a table's data, and what is needed to find it again. Everything
/// except `key` is not secret, and can be stored next to the encrypted data.
struct data_key {
    bytes key;
    // As in the table's scylla_encryption_options.
    std::map<sstring, sstring> options;
    // Depends on the key provider. Some have none.
    std::optional<bytes> id;
};

/// The key can't be used, and trying again can't help. For example, because it
/// doesn't exist any more.
class data_key_unusable : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

class data_key_provider {
public:
    virtual ~data_key_provider() = default;

    /// The key with which this node encrypts new sstables of a table with this
    /// schema, or nullopt if it doesn't encrypt them. It may change. Throws if
    /// the table should be encrypted but the key isn't available:
    /// data_key_unusable, or another error if trying again may help.
    virtual future<std::optional<data_key>> key_for_write(const schema& s) = 0;

    /// Finds the key of existing data, but never creates one. Throws as
    /// key_for_write().
    ///
    /// The options and the ID were stored with the data, so they may come from
    /// someone who isn't trusted. Those that choose a server or credentials are
    /// used only if scylla.yaml has the same, or one of the schemas that
    /// `known_schemas` returns: those that the table has or had. It is called
    /// only if it is needed.
    virtual future<bytes> key_for_read(const std::map<sstring, sstring>& options, const std::optional<bytes>& id,
            noncopyable_function<future<std::vector<schema_ptr>>()> known_schemas) = 0;

    /// What to ask each node for, with existing_local_key(), to find the key of a
    /// table if it is in a file that each node has its own copy of. nullopt if
    /// the table's options say that its key isn't in such a file, or that it
    /// isn't encrypted. Empty if the table has no options of its own, because
    /// then each node encrypts it by its own user_info_encryption.
    virtual std::optional<std::map<sstring, sstring>> local_key_options(const schema& s) const = 0;

    /// The key that local_key_options() on any node describes, from the file of
    /// this node. Unlike key_for_write(), it never creates the file. nullopt if
    /// this node doesn't have such a key in a file, or can't read it.
    virtual future<std::optional<bytes>> existing_local_key(std::map<sstring, sstring> options) = 0;

    /// Where this node's user_info_encryption says that the keys are: the name of
    /// the key provider, and the name that scylla.yaml gives to the key server if
    /// there is one. nullopt if it isn't enabled, so this node doesn't encrypt
    /// tables without options of their own. This isn't secret.
    virtual std::optional<sstring> describe_user_info_encryption() const = 0;

    /// Whether this error, from key_for_read() or from opening an encrypted
    /// sstable, says that the key server can't be reached or doesn't work now.
    /// Then nobody knows if the key still exists.
    virtual bool is_key_server_error(std::exception_ptr error) const = 0;
};

}
