/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <memory>
#include <string_view>
#include <vector>

#include <fmt/format.h>

#include <seastar/core/future.hh>

#include "mutation/mutation.hh"
#include "seastarx.hh"
#include "mutation/timestamp.hh"
#include "utils/chunked_vector.hh"

namespace cql3 {
class query_processor;
namespace statements {
class alter_cluster_config_statement;
}
}

namespace db {

class config;
class system_keyspace;

// The cluster config a new cluster is created with: the statements of the
// initial_cluster_config and initial_cluster_config_file options.
//
// Only the node that creates the cluster uses it. It writes the overrides together with
// the rest of the state the cluster starts from, so they exist before any node serves
// clients and reach every other node with the group 0 snapshot it joins with.
class initial_cluster_config {
public:
    using statement = cql3::statements::alter_cluster_config_statement;

    initial_cluster_config();
    initial_cluster_config(initial_cluster_config&&) noexcept;
    initial_cluster_config& operator=(initial_cluster_config&&) noexcept;
    ~initial_cluster_config();

    // Parses `text`, a sequence of ALTER CLUSTER, ALTER DATACENTER and ALTER RACK
    // statements separated by semicolons, and checks each one against the registry.
    // Throws std::invalid_argument on anything else, with a message for the operator.
    //
    // A datacenter or rack is not required to exist: at this point the cluster has no
    // nodes. ALTER NODE is rejected because host ids do not exist either.
    static initial_cluster_config parse(std::string_view text);

    // Reads both options of `cfg`. The statements of initial_cluster_config come first.
    static future<initial_cluster_config> load(const db::config& cfg);
    // Whether `cfg` sets either option, without reading or parsing anything.
    static bool is_set(const db::config& cfg);

    bool empty() const noexcept { return _statements.empty(); }
    size_t size() const noexcept { return _statements.size(); }

    future<utils::chunked_vector<mutation>> make_mutations(cql3::query_processor& qp, api::timestamp_type timestamp) const;

    // One line per statement, for the log. Values are printed as written: an option with
    // a secret value needs a way to hide it here, in fingerprint() and where it is applied.
    std::vector<sstring> describe() const;

    // The settings, one per line, in a form that does not depend on statement order,
    // comments or whitespace. Values are compared as written, apart from the registry's
    // canonical form: 200 and 0200 are different.
    sstring fingerprint() const;

    // Warns when the options of `cfg` are set but differ from what the cluster was created
    // with, or when the cluster has no record of that, since they have no effect then.
    // Called once the node is a member of the cluster. Never fails the start: an
    // unreadable config is reported the same way.
    static future<> warn_if_differs_from_cluster(const db::config& cfg, db::system_keyspace& sys_ks);

private:
    // Both reject a second value for an option at a target that already has one.
    void add(std::unique_ptr<statement> st);
    void append(initial_cluster_config&& other);

    std::vector<std::unique_ptr<statement>> _statements;
};

}
