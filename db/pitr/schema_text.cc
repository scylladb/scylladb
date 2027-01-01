/*
 * Copyright (C) 2027-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/schema_text.hh"

#include <algorithm>
#include <ranges>

#include <fmt/format.h>

#include "alternator/executor_util.hh"
#include "alternator/restore.hh"
#include "cql3/description.hh"
#include "db/tags/extension.hh"
#include "index/secondary_index.hh"
#include "index/secondary_index_manager.hh"
#include "schema/schema_builder.hh"
#include "utils/managed_string.hh"

namespace db::pitr {

static sstring statement_of(const cql3::description& d) {
    return sstring(d.create_statement->linearize());
}

static schema_ptr without_tags(const schema_ptr& s) {
    schema_builder b(s);
    auto extensions = b.get_extensions();
    extensions.erase(db::tags_extension::NAME);
    b.set_extensions(std::move(extensions));
    return b.build();
}

definition_statements to_statements(const table_definition& definition, const std::vector<user_type>& types) {
    definition_statements ret;
    for (const auto& t : types) {
        ret.types.push_back(statement_of(t->describe(cql3::with_create_statement::yes)));
    }
    const auto& s = definition.schema;
    if (const auto it = s->extensions().find(db::tags_extension::NAME); it != s->extensions().end()) {
        ret.tags = static_pointer_cast<db::tags_extension>(it->second)->tags();
    }
    ret.table = statement_of(without_tags(s)->describe({.type = schema_describe_helper::type::table}, cql3::describe_option::STMTS_AND_INTERNALS));
    const bool is_alternator = alternator::is_alternator_keyspace(s->ks_name());
    if (is_alternator) {
        ret.alternator_indexes = alternator::describe_indexes(*s, definition.views);
    }
    for (const auto& index : s->indices()) {
        // A vector index, for example, has no view.
        if (const auto custom = secondary_index::secondary_index_manager::get_custom_class(index)) {
            if (is_alternator) {
                continue;
            }
            if (const auto d = (*custom)->describe(index, *s)) {
                ret.indexes.push_back(statement_of(*d));
                continue;
            }
        }
        const auto view = std::ranges::find(definition.views, secondary_index::index_table_name(index.name()), [] (const view_ptr& v) { return v->cf_name(); });
        if (view == definition.views.end()) {
            throw std::runtime_error(fmt::format("the definition of {}.{} doesn't have the view of its index {}", s->ks_name(), s->cf_name(), index.name()));
        }
        const auto class_option = index.options().find(db::index::secondary_index::custom_class_option_name);
        ret.indexes.push_back(statement_of((*view)->describe({
            .type = schema_describe_helper::type::index,
            .is_global_index = !index.local(),
            .custom_index_class = class_option != index.options().end() ? std::make_optional(class_option->second) : std::nullopt,
            .base_schema = s,
        }, cql3::describe_option::STMTS_AND_INTERNALS)));
    }
    for (const auto& view : definition.views) {
        // The view of an Alternator index has a name with a colon, which a view
        // that was created with CQL can't have.
        if (is_alternator && view->cf_name().contains(':')) {
            continue;
        }
        if (!std::ranges::contains(s->indices(), view->cf_name(), [] (const index_metadata& i) { return secondary_index::index_table_name(i.name()); })) {
            ret.views.push_back(statement_of(view->describe({.type = schema_describe_helper::type::view, .base_schema = s}, cql3::describe_option::STMTS_AND_INTERNALS)));
        }
    }
    return ret;
}

}
