/*
 * Copyright (C) 2027-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/schema_history.hh"

#include <fmt/format.h>
#include <seastar/core/coroutine.hh>

#include "cql3/query_processor.hh"
#include "cql3/statements/property_definitions.hh"
#include "cql3/untyped_result_set.hh"
#include "data_dictionary/data_dictionary.hh"
#include "data_dictionary/keyspace_metadata.hh"
#include "data_dictionary/user_types_metadata.hh"
#include "db/config.hh"
#include "db/schema_tables.hh"
#include "db/system_keyspace.hh"
#include "db/view/base_info.hh"
#include "gms/feature_service.hh"
#include "replica/database.hh"
#include "schema/frozen_schema.hh"
#include "service/client_state.hh"
#include "service/query_state.hh"
#include "types/list.hh"
#include "types/map.hh"
#include "view_info.hh"

namespace db::pitr {

namespace {

// Finds the types of every keyspace in the same place.
class same_user_types final : public data_dictionary::user_types_storage {
    const data_dictionary::user_types_metadata& _types;
public:
    explicit same_user_types(const data_dictionary::user_types_metadata& types) : _types(types) { }
    const data_dictionary::user_types_metadata& get(const sstring&) const override { return _types; }
};

}

static bytes serialize_schema(const schema_ptr& s) {
    bytes_ostream out = frozen_schema(s).representation();
    return to_bytes(out.linearize());
}

static schema_ptr deserialize_schema(const db::schema_ctxt& ctxt, bytes_view serialized, std::optional<db::view::base_dependent_view_info> base_info = {}) {
    bytes_ostream out;
    out.write(serialized);
    // Without the schema of the CDC log, because the restored table has none.
    return frozen_schema(std::move(out)).unfreeze(ctxt, nullptr, std::move(base_info));
}

static view_ptr deserialize_view(const db::schema_ctxt& ctxt, bytes_view serialized) {
    // By default, this information is taken from the base table, which may not
    // exist any more. It is needed only for reading and writing the view.
    return view_ptr(deserialize_schema(ctxt, serialized, db::view::base_dependent_view_info(false, false, false)));
}

future<> save_table_definition(cql3::query_processor& qp, const schema& s, int32_t ttl, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    static thread_local service::client_state cs(service::client_state::internal_tag{});
    service::query_state state(cs, empty_service_permit());
    const auto table = qp.db().find_column_family(s.id());
    std::vector<data_value> views;
    for (const auto& view : table.views()) {
        views.emplace_back(serialize_schema(view));
    }
    std::vector<std::pair<data_value, data_value>> replication;
    for (const auto& [key, value] : cql3::statements::to_flattened_map(qp.db().find_keyspace(s.ks_name()).metadata()->strategy_options())) {
        replication.emplace_back(key, value);
    }
    auto muts = co_await qp.get_mutations_internal(
            fmt::format("INSERT INTO system.{} (keyspace_name, table_name, end_writetime, table_id, table_schema, views, replication) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?) USING TTL ?", db::system_keyspace::CONTINUOUS_BACKUP_SCHEMAS),
            state, timestamp, {
                s.ks_name(), s.cf_name(), timestamp, s.id().uuid(), data_value(serialize_schema(table.schema())),
                make_list_value(list_type_impl::get_instance(bytes_type, false), std::move(views)),
                make_map_value(map_type_impl::get_instance(utf8_type, utf8_type, false), std::move(replication)),
                ttl,
            });
    for (auto& m : muts) {
        mutations.push_back(std::move(m));
    }
}

future<std::optional<table_definition>> read_table_definition(cql3::query_processor& qp, const sstring& keyspace_name, const sstring& table_name,
        table_id table, api::timestamp_type t, const data_dictionary::user_types_metadata& types) {
    std::optional<table_definition> ret;
    // The first change after `t` saved it.
    co_await qp.query_internal(
            fmt::format("SELECT table_id, table_schema, views, replication FROM system.{} WHERE keyspace_name = ? AND table_name = ? AND end_writetime > ?",
                    db::system_keyspace::CONTINUOUS_BACKUP_SCHEMAS),
            db::consistency_level::ONE, {keyspace_name, table_name, t}, 1, [&] (const cql3::untyped_result_set_row& row) {
        if (table_id(row.get_as<utils::UUID>("table_id")) != table) {
            return make_ready_future<stop_iteration>(stop_iteration::no);
        }
        auto& db = qp.db().real_database();
        const db::schema_ctxt ctxt(db.extensions(), db.get_config().murmur3_partitioner_ignore_msb_bits(), std::make_shared<same_user_types>(types), db.features(), &db);
        ret.emplace();
        ret->schema = deserialize_schema(ctxt, row.get_blob_unfragmented("table_schema"));
        // An empty collection isn't stored.
        if (row.has("views")) {
            for (const auto& view : row.get_list<bytes>("views")) {
                ret->views.push_back(deserialize_view(ctxt, view));
            }
        }
        cql3::statements::property_definitions::map_type replication;
        if (row.has("replication")) {
            for (auto& [key, value] : row.get_map<sstring, sstring>("replication")) {
                replication.emplace(key, value);
            }
        }
        ret->replication = cql3::statements::from_flattened_map(replication);
        return make_ready_future<stop_iteration>(stop_iteration::yes);
    });
    co_return ret;
}

}
