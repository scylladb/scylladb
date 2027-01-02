/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <map>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include <seastar/core/future.hh>
#include <seastar/core/sstring.hh>

#include "db/pitr/restore.hh"
#include "mutation/timestamp.hh"
#include "schema/schema_fwd.hh"
#include "utils/rjson.hh"

class index_metadata;
class view_ptr;

namespace gms {
class feature_service;
class gossiper;
}

namespace service {
class group0_batch;
class storage_proxy;
}

namespace alternator {

struct started_restore {
    db::pitr::restore restore;
    // The names of the views that the indexes of the new table will have.
    std::vector<sstring> index_views;
};

/// Decides how to restore the Alternator table with this name, when
/// start_restore() asks for it. See db::pitr::plan_restore(), which this uses.
/// Throws an api_error if the table can't be restored to this time.
future<db::pitr::restore_plan> plan_restore(service::storage_proxy& proxy, cql3::query_processor& qp, const std::string& source_name,
        std::optional<api::timestamp_type> restore_timestamp, abort_source& as, const std::optional<sstring>& base_name = {});

/// Adds to `mc` the mutations that start to restore the Alternator table
/// `source_name` into the new table `target_name`, with its own keyspace and
/// its indexes. See db::pitr::start_restore(), which this uses. `overrides` is an
/// object that may have GlobalSecondaryIndexOverride,
/// LocalSecondaryIndexOverride, VectorIndexOverride, BillingModeOverride and
/// ProvisionedThroughputOverride, as in the request RestoreTableToPointInTime.
/// Whatever is missing is the same as in the source.
///
/// Must be called on shard 0. Doesn't check permissions, and doesn't grant any on
/// the new table. Throws an api_error if the table can't be restored, and
/// db::pitr::restore_plan_needed if plan_restore() should be called.
future<started_restore> start_restore(service::storage_proxy& proxy, gms::gossiper& gossiper, cql3::query_processor& qp, const std::string& source_name,
        const std::string& target_name, const std::optional<db::pitr::restore_plan>& plan, const rjson::value& overrides, service::group0_batch& mc);

// The following functions are used by the implementation of restores.

/// Describes the indexes of a table, given its views, as an object. The members
/// AttributeDefinitions, GlobalSecondaryIndexes and LocalSecondaryIndexes have
/// the same format as in CreateTable. VectorIndexes has the IndexName and the
/// Options of each vector index, as they are in the schema.
rjson::value describe_indexes(const schema& base, const std::vector<view_ptr>& views);
/// The vector indexes in such a description.
std::vector<index_metadata> make_vector_indexes(const rjson::value& indexes);
/// Describes a vector index with the parameters that CreateTable would get, and
/// adds the types of its SearchSchema attributes to key_attribute_types.
rjson::value describe_vector_index(const index_metadata& im, std::unordered_map<std::string, std::string>& key_attribute_types);
/// Creates the schemas of the views for such a description of indexes.
std::vector<view_ptr> make_index_views(const schema_ptr& base, const rjson::value& indexes, const gms::feature_service& features);
/// The names of these views.
std::vector<sstring> index_view_names(std::string_view table_name, const rjson::value& indexes);
/// Changes the tags of the new table as asked by the parameters
/// BillingModeOverride and ProvisionedThroughputOverride of
/// RestoreTableToPointInTime. If the billing mode is overridden, also removes the
/// throughput of each GSI from the description of the indexes.
void override_billing_mode(const rjson::value& overrides, std::map<sstring, sstring>& tags, rjson::value& indexes);
/// Verifies that the throughput of each GSI of the new table, whose tags are
/// given, is what CreateTable would accept, and removes from the description
/// whatever CreateTable would not store.
void normalize_index_throughput(const std::map<sstring, sstring>& tags, rjson::value& indexes);

}
