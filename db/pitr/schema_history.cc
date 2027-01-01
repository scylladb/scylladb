/*
 * Copyright (C) 2027-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/schema_history.hh"

#include <algorithm>
#include <ranges>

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
#include "types/tuple.hh"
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

type_definition describe_type(const user_type_impl& type) {
    type_definition ret{.name = type.get_name_as_string()};
    for (size_t i = 0; i < type.size(); ++i) {
        ret.fields.emplace_back(type.field_name_as_string(i), type.field_type(i)->as_cql3_type().to_string());
    }
    return ret;
}

// The types that the columns of the table use, also inside other types.
static std::vector<type_definition> used_types(const data_dictionary::keyspace_metadata& ks, const schema& s) {
    std::vector<type_definition> ret;
    for (const auto& [name, type] : ks.user_types().get_all_types()) {
        if (std::ranges::any_of(s.all_columns(), [&] (const column_definition& c) { return c.type->references_user_type(s.ks_name(), name); })) {
            ret.push_back(describe_type(*type));
        }
    }
    return ret;
}

saved_table_definition current_table_definition(data_dictionary::database db, const schema& s) {
    const auto table = db.find_column_family(s.id());
    const auto ks = db.find_keyspace(s.ks_name()).metadata();
    return saved_table_definition{
        .schema = serialize_schema(table.schema()),
        .views = table.views() | std::views::transform(serialize_schema) | std::ranges::to<std::vector>(),
        .types = used_types(*ks, *table.schema()),
        .replication = ks->strategy_options(),
    };
}

// In CQL, map<text, frozen<list<frozen<tuple<text, text>>>>>.
static data_type types_column_type() {
    return map_type_impl::get_instance(utf8_type, list_type_impl::get_instance(tuple_type_impl::get_instance({utf8_type, utf8_type}), false), false);
}

static data_value make_types_value(const std::vector<type_definition>& types) {
    const auto map_type = dynamic_pointer_cast<const map_type_impl>(types_column_type());
    const auto fields_type = dynamic_pointer_cast<const list_type_impl>(map_type->get_values_type());
    std::vector<std::pair<data_value, data_value>> ret;
    for (const auto& t : types) {
        std::vector<data_value> fields;
        for (const auto& [name, type] : t.fields) {
            fields.push_back(make_tuple_value(fields_type->get_elements_type(), {name, type}));
        }
        ret.emplace_back(t.name, make_list_value(fields_type, std::move(fields)));
    }
    return make_map_value(map_type, std::move(ret));
}

static std::vector<type_definition> read_types_value(const data_value& value) {
    std::vector<type_definition> ret;
    for (const auto& [name, fields] : value_cast<map_type_impl::native_type>(value)) {
        auto& t = ret.emplace_back(value_cast<sstring>(name));
        for (const auto& field : value_cast<list_type_impl::native_type>(fields)) {
            const auto& f = value_cast<tuple_type_impl::native_type>(field);
            t.fields.emplace_back(value_cast<sstring>(f.at(0)), value_cast<sstring>(f.at(1)));
        }
    }
    return ret;
}

future<> save_table_definition(cql3::query_processor& qp, const schema& s, int32_t ttl, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    static thread_local service::client_state cs(service::client_state::internal_tag{});
    service::query_state state(cs, empty_service_permit());
    auto definition = current_table_definition(qp.db(), s);
    std::vector<data_value> views;
    for (auto& view : definition.views) {
        views.emplace_back(std::move(view));
    }
    std::vector<std::pair<data_value, data_value>> replication;
    for (const auto& [key, value] : cql3::statements::to_flattened_map(definition.replication)) {
        replication.emplace_back(key, value);
    }
    auto muts = co_await qp.get_mutations_internal(
            fmt::format("INSERT INTO system.{} (keyspace_name, table_name, end_writetime, table_id, table_schema, views, types, replication) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?) USING TTL ?", db::system_keyspace::CONTINUOUS_BACKUP_SCHEMAS),
            state, timestamp, {
                s.ks_name(), s.cf_name(), timestamp, s.id().uuid(), data_value(std::move(definition.schema)),
                make_list_value(list_type_impl::get_instance(bytes_type, false), std::move(views)),
                make_types_value(definition.types),
                make_map_value(map_type_impl::get_instance(utf8_type, utf8_type, false), std::move(replication)),
                ttl,
            });
    for (auto& m : muts) {
        mutations.push_back(std::move(m));
    }
}

future<std::optional<saved_table_definition>> read_table_definition(cql3::query_processor& qp, const sstring& keyspace_name, const sstring& table_name,
        table_id table, api::timestamp_type t) {
    std::optional<saved_table_definition> ret;
    // The first change after `t` saved it.
    co_await qp.query_internal(
            fmt::format("SELECT table_id, table_schema, views, types, replication FROM system.{} WHERE keyspace_name = ? AND table_name = ? AND end_writetime > ?",
                    db::system_keyspace::CONTINUOUS_BACKUP_SCHEMAS),
            db::consistency_level::ONE, {keyspace_name, table_name, t}, 1, [&] (const cql3::untyped_result_set_row& row) {
        if (table_id(row.get_as<utils::UUID>("table_id")) != table) {
            return make_ready_future<stop_iteration>(stop_iteration::no);
        }
        ret.emplace();
        ret->schema = row.get_blob_unfragmented("table_schema");
        // An empty collection isn't stored.
        if (row.has("views")) {
            ret->views = row.get_list<bytes>("views");
        }
        if (row.has("types")) {
            ret->types = read_types_value(types_column_type()->deserialize(row.get_view("types")));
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

table_definition load_table_definition(data_dictionary::database db, const saved_table_definition& saved, const data_dictionary::user_types_metadata& types) {
    auto& real_db = db.real_database();
    const db::schema_ctxt ctxt(real_db.extensions(), real_db.get_config().murmur3_partitioner_ignore_msb_bits(), std::make_shared<same_user_types>(types),
            real_db.features(), &real_db);
    return table_definition{
        .schema = deserialize_schema(ctxt, saved.schema),
        .views = saved.views | std::views::transform([&] (const bytes& view) { return deserialize_view(ctxt, view); }) | std::ranges::to<std::vector>(),
        .replication = saved.replication,
    };
}

}
