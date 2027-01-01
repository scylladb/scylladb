/*
 * Copyright (C) 2024-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "replica/schema_describe_helper.hh"
#include "data_dictionary/data_dictionary.hh"
#include "db/schema_tables.hh"
#include "index/secondary_index.hh"
#include "index/secondary_index_manager.hh"
#include "schema/schema.hh"
#include "view_info.hh"
#include "replica/database.hh"

namespace replica {

::schema_describe_helper make_schema_describe_helper(schema_ptr schema, const data_dictionary::database& db) {
    ::schema_describe_helper h{
        .type = ::schema_describe_helper::type::table,
    };
    if (schema->is_view()) {
        auto table = db.find_column_family(schema->view_info()->base_id());
        h.base_schema = table.schema();
        const auto& mgr = table.get_index_manager();
        if (mgr.is_index(*schema)) {
            h.type = ::schema_describe_helper::type::index;
            h.is_global_index = mgr.is_global_index(*schema);
            h.custom_index_class = mgr.custom_index_class(*schema);
        } else {
            h.type = ::schema_describe_helper::type::view;
        }
    }
    return h;
}

::schema_describe_helper make_schema_describe_helper(const global_table_ptr& table_shards) {
    ::schema_describe_helper h{
        .type = ::schema_describe_helper::type::table,
    };
    auto& schema = *table_shards->schema();
    if (schema.is_view()) {
        h.type = ::schema_describe_helper::type::view;
        h.base_schema = table_shards.base_schema();
        for (const auto& [name, index] : h.base_schema->all_indices()) {
            // An index without a backing view can share the name of an unrelated view.
            if (secondary_index::index_table_name(name) != schema.cf_name() || !db::schema_tables::view_should_exist(index)) {
                continue;
            }
            h.type = ::schema_describe_helper::type::index;
            h.is_global_index = !index.local();
            const auto& options = index.options();
            if (auto it = options.find(db::index::secondary_index::custom_class_option_name); it != options.end()) {
                h.custom_index_class = it->second;
            }
            break;
        }
    }
    return h;
}

} // namespace replica
