/*
 * Copyright (C) 2020-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "utils/assert.hh"
#include "converting_mutation_partition_applier.hh"
#include "types/concrete_types.hh"

#include "mutation/mutation_partition_view.hh"
#include "mutation/mutation_partition.hh"
#include "schema/schema.hh"

bool
converting_mutation_partition_applier::is_compatible(const column_definition& new_def, const abstract_type& old_type, column_kind kind) {
    return ::is_compatible(new_def.kind, kind) && new_def.type->is_value_compatible_with(old_type);
}

atomic_cell
converting_mutation_partition_applier::upgrade_cell(const abstract_type& new_type, const abstract_type& old_type, atomic_cell_view cell,
                                atomic_cell::collection_member cm) {
    if (cell.is_live() && !old_type.is_counter()) {
        if (cell.is_live_and_has_ttl()) {
            return atomic_cell::make_live(new_type, cell.timestamp(), cell.value(), cell.expiry(), cell.ttl(), cm);
        }
        return atomic_cell::make_live(new_type, cell.timestamp(), cell.value(), cm);
    } else {
        return atomic_cell(new_type, cell);
    }
}

std::optional<atomic_cell_or_collection>
converting_mutation_partition_applier::convert_cell(column_kind kind, const column_definition& new_def, const abstract_type& old_type, const atomic_cell_view& cell) {
    if (!is_compatible(new_def, old_type, kind) || cell.timestamp() <= new_def.dropped_at()) {
        return std::nullopt;
    }
    return upgrade_cell(*new_def.type, old_type, cell);
}

std::optional<atomic_cell_or_collection>
converting_mutation_partition_applier::convert_cell(column_kind kind, const column_definition& new_def, const abstract_type& old_type, const collection_mutation_view& cell) {
    if (!is_compatible(new_def, old_type, kind)) {
        return std::nullopt;
    }

    auto tomb = cell.tomb();
    collection_mutation_writer new_view(tomb.timestamp > new_def.dropped_at() ? tomb : tombstone{});

    visit(old_type, make_visitor(
        [&] (const collection_type_impl& old_ctype) {
            SCYLLA_ASSERT(new_def.type->is_collection()); // because is_compatible
            auto& new_ctype = static_cast<const collection_type_impl&>(*new_def.type);

            auto& new_value_type = *new_ctype.value_comparator();
            auto& old_value_type = *old_ctype.value_comparator();

            for (auto& [key, c] : cell) {
                if (c.timestamp() > new_def.dropped_at()) {
                    new_view.push_back(key, upgrade_cell(
                            new_value_type, old_value_type, c, atomic_cell::collection_member::yes));
                }
            }
        },
        [&] (const user_type_impl& old_utype) {
            SCYLLA_ASSERT(new_def.type->is_user_type()); // because is_compatible
            auto& new_utype = static_cast<const user_type_impl&>(*new_def.type);

            for (auto& [key, c] : cell) {
                if (c.timestamp() > new_def.dropped_at()) {
                    auto idx = deserialize_field_index(key);
                    SCYLLA_ASSERT(idx < new_utype.size() && idx < old_utype.size());

                    new_view.push_back(key, upgrade_cell(
                            *new_utype.type(idx), *old_utype.type(idx), c, atomic_cell::collection_member::yes));
                }
            }
        },
        [&] (const abstract_type& o) {
            throw std::runtime_error(format("not a multi-cell type: {}", o.name()));
        }
    ));

    if (new_view.empty()) {
        return std::nullopt;
    }
    return std::move(new_view).finish();
}

std::optional<atomic_cell_or_collection>
converting_mutation_partition_applier::convert_cell(column_kind kind, const column_definition& new_def, const column_definition& old_def, const atomic_cell_or_collection_view& cell) {
    if (new_def.is_atomic()) {
        return convert_cell(kind, new_def, *old_def.type, cell.as_atomic_cell(old_def));
    } else {
        return convert_cell(kind, new_def, *old_def.type, cell.as_collection_mutation());
    }
}

template <typename Cell>
void
converting_mutation_partition_applier::accept_cell(const schema& s, row& dst, column_kind kind, const column_definition& new_def, const abstract_type& old_type, Cell cell) {
    if (auto converted = convert_cell(kind, new_def, old_type, cell)) {
        dst.apply(s, new_def, std::move(*converted));
    }
}

converting_mutation_partition_applier::converting_mutation_partition_applier(
        const column_mapping& visited_column_mapping,
        const schema& target_schema,
        mutation_partition& target)
    : _p_schema(target_schema)
    , _p(target)
    , _visited_column_mapping(visited_column_mapping)
{ }


void
converting_mutation_partition_applier::accept_partition_tombstone(tombstone t) {
    _p.apply(t);
}

void
converting_mutation_partition_applier::accept_static_cell(column_id id, atomic_cell cell) {
    return accept_static_cell(id, atomic_cell_view(cell));
}

void
converting_mutation_partition_applier::accept_static_cell(column_id id, atomic_cell_view cell) {
    const column_mapping_entry& col = _visited_column_mapping.static_column_at(id);
    const column_definition* def = _p_schema.get_column_definition(col.name());
    if (def) {
        accept_cell(_p_schema, _p._static_row.maybe_create(), column_kind::static_column, *def, *col.type(), cell);
    }
}

void
converting_mutation_partition_applier::accept_static_cell(column_id id, collection_mutation_view collection) {
    const column_mapping_entry& col = _visited_column_mapping.static_column_at(id);
    const column_definition* def = _p_schema.get_column_definition(col.name());
    if (def) {
        accept_cell(_p_schema, _p._static_row.maybe_create(), column_kind::static_column, *def, *col.type(), collection);
    }
}

void
converting_mutation_partition_applier::accept_row_tombstone(const range_tombstone& rt) {
    _p.apply_row_tombstone(_p_schema, rt);
}

void
converting_mutation_partition_applier::accept_row(position_in_partition_view key, const row_tombstone& deleted_at, const row_marker& rm, is_dummy dummy, is_continuous continuous) {
    deletable_row& r = _p.clustered_row(_p_schema, key, dummy, continuous);
    r.apply(rm);
    r.apply(deleted_at);
    _current_row = &r;
}

void
converting_mutation_partition_applier::accept_row_cell(column_id id, atomic_cell cell) {
    return accept_row_cell(id, atomic_cell_view(cell));
}

void
converting_mutation_partition_applier::accept_row_cell(column_id id, atomic_cell_view cell) {
    const column_mapping_entry& col = _visited_column_mapping.regular_column_at(id);
    const column_definition* def = _p_schema.get_column_definition(col.name());
    if (def) {
        accept_cell(_p_schema, _current_row->cells(), column_kind::regular_column, *def, *col.type(), cell);
    }
}

void
converting_mutation_partition_applier::accept_row_cell(column_id id, collection_mutation_view collection) {
    const column_mapping_entry& col = _visited_column_mapping.regular_column_at(id);
    const column_definition* def = _p_schema.get_column_definition(col.name());
    if (def) {
        accept_cell(_p_schema, _current_row->cells(), column_kind::regular_column, *def, *col.type(), collection);
    }
}

row
converting_mutation_partition_applier::upgrade_row(const schema& new_schema, const schema& old_schema, column_kind kind, const row& r) {
    // A reversed schema differs only in clustering key order: keep the cells and their cached hashes, as a forward read does.
    if (new_schema.version() == reversed(old_schema.version())) {
        return row(new_schema, kind, r);
    }
    // Columns of a kind are sorted by name in every schema version, so
    // the converted cells are still in column order.
    row new_row;
    row::cell_appender cells(new_row, new_schema, kind);
    r.for_each_cell([&] (column_id id, atomic_cell_or_collection_view cell) {
        const column_definition& old_def = old_schema.column_at(kind, id);
        const column_definition* new_def = new_schema.get_column_definition(old_def.name());
        if (new_def) {
            if (auto converted = convert_cell(kind, *new_def, old_def, cell)) {
                cells.set_with_append_hint(new_def->id, std::move(*converted));
            }
        }
    });
    cells.finish();
    return new_row;
}
