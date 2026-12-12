/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <functional>
#include <memory>
#include <optional>
#include <set>
#include <string_view>
#include <utility>
#include <vector>

#include <seastar/core/sstring.hh>

#include "seastarx.hh"
#include "audit/audit_rule.hh"
#include "db/consistency_level_type.hh"

namespace audit {

using audit_table_set = std::set<std::pair<sstring, sstring>>;

// Holds the audit metadata for a single request: the operation category,
// target keyspace/table, and the query string to be logged.
class audit_info {
protected:
    statement_category _category;
    sstring _keyspace;
    sstring _table;
    sstring _query;
    bool _batch; // used only for unpacking batches in CQL, not relevant for Alternator
    std::optional<std::vector<std::reference_wrapper<const audit_info>>> _batch_infos;
    std::optional<audit_table_set> _alternator_batch_tables;
public:
    audit_info(statement_category cat, sstring keyspace, sstring table, bool batch)
        : _category(cat)
        , _keyspace(std::move(keyspace))
        , _table(std::move(table))
        , _batch(batch)
    { }
    // 'operation' is for the cases where the query string does not contain it, like with Alternator
    audit_info& set_query_string(std::string_view query_string, std::string_view operation = {}) {
        return set_query_string(sstring(query_string), sstring(operation));
    }
    audit_info& set_query_string(const sstring& query_string, const sstring& operation = "") {
        if(!operation.empty()) {
            _query = operation + "|" + query_string;
        } else {
            _query = query_string;
        }
        return *this;
    }
    const sstring& keyspace() const { return _keyspace; }
    const sstring& table() const { return _table; }
    const sstring& query() const { return _query; }
    void set_alternator_batch_tables(audit_table_set tables) {
        _alternator_batch_tables = std::move(tables);
    }
    const std::optional<audit_table_set>& alternator_batch_tables() const { return _alternator_batch_tables; }
    sstring category_string() const;
    statement_category category() const { return _category; }
    bool batch() const { return _batch; }
    void set_batch_infos(std::vector<std::reference_wrapper<const audit_info>> batch_infos) {
        _batch_infos = std::move(batch_infos);
    }
    const std::optional<std::vector<std::reference_wrapper<const audit_info>>>& batch_infos() const { return _batch_infos; }
};

using audit_info_ptr = std::unique_ptr<audit_info>;

// Returns nullptr when auditing is not initialized on this shard.
audit_info_ptr create_audit_info(statement_category cat, const sstring& keyspace, const sstring& table, bool batch = false);

// Audit info for Alternator requests.
// Unlike CQL, where the consistency level is available from query_options and
// passed separately to audit::log(), Alternator has no query_options, so we
// store the CL inside the audit_info object.
// Consistency level is optional: only data read/write operations (GetItem,
// PutItem, Query, Scan, etc.) have a meaningful CL. Schema operations and
// metadata queries pass std::nullopt.
class audit_info_alternator final : public audit_info {
    std::optional<db::consistency_level> _cl;
public:
    audit_info_alternator(statement_category cat, sstring keyspace, sstring table, std::optional<db::consistency_level> cl = std::nullopt)
        : audit_info(cat, std::move(keyspace), std::move(table), false), _cl(cl)
    {}

    std::optional<db::consistency_level> get_cl() const { return _cl; }
};

}
