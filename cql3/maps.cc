/*
 * Copyright (C) 2015-present ScyllaDB
 *
 * Modified by ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

#include "utils/assert.hh"
#include "maps.hh"
#include "operation.hh"
#include "update_parameters.hh"
#include "exceptions/exceptions.hh"
#include "cql3/constants.hh"
#include "cql3/expr/evaluate.hh"
#include "cql3/expr/expr-utils.hh"
#include "mutation/mutation.hh"
#include "types/listlike_partial_deserializing_iterator.hh"
#include "types/map.hh"

namespace cql3 {
void
maps::setter::execute(mutation_cell_collector& m, const clustering_key_prefix& row_key, const update_parameters& params) {
    cql3::raw_value value = expr::evaluate(*_e, params._options);
    execute(m, row_key, params, column, value);
}

void
maps::setter::execute(mutation_cell_collector& m, const clustering_key_prefix& row_key, const update_parameters& params, const column_definition& column, const cql3::raw_value& value) {
    if (column.type->is_multi_cell()) {
        // Delete all cells first, then put new ones
        m.set_cell(row_key, column, collection_mutation_writer(params.make_tombstone_just_before()).finish());
    }
    do_put(m, row_key, params, value, column);
}

void
maps::setter_by_key::fill_prepare_context(prepare_context& ctx) {
    operation::fill_prepare_context(ctx);
    expr::fill_prepare_context(_k, ctx);
}

void
maps::setter_by_key::execute(mutation_cell_collector& m, const clustering_key_prefix& prefix, const update_parameters& params) {
    using exceptions::invalid_request_exception;
    throwing_assert(column.type->is_multi_cell()); // "Attempted to set a value for a single key on a frozen map"m
    auto key = expr::evaluate(_k, params._options);
    auto value = expr::evaluate(*_e, params._options);
    if (key.is_null()) {
        throw invalid_request_exception("Invalid null map key");
    }
    auto ctype = static_cast<const map_type_impl*>(column.type.get());
    auto avalue = !value.is_null() ?
                     params.make_cell(*ctype->get_values_type(), value.view(), atomic_cell::collection_member::yes)
                    : params.make_dead_cell();
    collection_mutation_writer update(tombstone{});
    update.push_back(key.to_managed_bytes_view(), std::move(avalue));

    m.set_cell(prefix, column, std::move(update).finish());
}

void
maps::putter::execute(mutation_cell_collector& m, const clustering_key_prefix& prefix, const update_parameters& params) {
    throwing_assert(column.type->is_multi_cell()); // "Attempted to add items to a frozen map";
    cql3::raw_value value = expr::evaluate(*_e, params._options);
    do_put(m, prefix, params, value, column);
}

void
maps::do_put(mutation_cell_collector& m, const clustering_key_prefix& prefix, const update_parameters& params,
        const cql3::raw_value& map_value, const column_definition& column) {
    if (column.type->is_multi_cell()) {
        if (map_value.is_null()) {
            return;
        }

        collection_mutation_writer mut(tombstone{});

        auto ctype = static_cast<const map_type_impl*>(column.type.get());
        // Walk the serialized map in place: a large one is expensive to copy element by element.
        managed_bytes_view in = map_value.to_managed_bytes_view();
        const int size = read_collection_size(in);
        for (int i = 0; i != size; ++i) {
            const managed_bytes_view key = read_collection_key(in);
            const managed_bytes_view value = read_collection_value_nonnull(in);
            mut.push_back(key, params.make_cell(*ctype->get_values_type(), value, atomic_cell::collection_member::yes));
        }

        m.set_cell(prefix, column, std::move(mut).finish());
    } else {
        // for frozen maps, we're overwriting the whole cell
        constants::setter::execute(m, prefix, params, column, map_value.view());
    }
}

void
maps::discarder_by_key::execute(mutation_cell_collector& m, const clustering_key_prefix& prefix, const update_parameters& params) {
    throwing_assert(column.type->is_multi_cell()); // "Attempted to delete a single key in a frozen map";
    cql3::raw_value key = expr::evaluate(*_e, params._options);
    if (key.is_null()) {
        throw exceptions::invalid_request_exception("Invalid null map key");
    }
    collection_mutation_writer mut(tombstone{});
    mut.push_back(key.to_managed_bytes_view(), params.make_dead_cell());

    m.set_cell(prefix, column, std::move(mut).finish());
}

}

