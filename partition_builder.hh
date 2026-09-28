/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "seastarx.hh"
#include <coroutine>
#include "schema/schema.hh"
#include "mutation/mutation.hh"
#include "mutation/mutation_partition.hh"
#include "mutation/mutation_partition_visitor.hh"
#include "mutation/tombstone.hh"
#include "mutation/atomic_cell.hh"
#include "mutation/range_tombstone.hh"
#include "mutation/collection_mutation.hh"

// Partition visitor which builds mutation_partition corresponding to the data its fed with.
class partition_builder final : public mutation_partition_visitor {
private:
    const schema& _schema;
    mutation_partition& _partition;
    deletable_row* _current_row;
    std::optional<row::cell_appender> _static_cells;
    std::optional<row::cell_appender> _row_cells;

    void finish_row() {
        if (_row_cells) {
            _row_cells->finish();
            _row_cells.reset();
        }
    }
public:
    // @p will hold the result of building.
    // @p must be empty.
    partition_builder(const schema& s, mutation_partition& p)
        : _schema(s)
        , _partition(p)
    { }

    // Adds the cells fed since the last row started to the partition.
    virtual void accept_end_of_partition() override {
        if (_static_cells) {
            _static_cells->finish();
            _static_cells.reset();
        }
        finish_row();
    }

    virtual void accept_partition_tombstone(tombstone t) override {
        _partition.apply(t);
    }

    virtual void accept_static_cell(column_id id, atomic_cell_view cell) override {
        auto& cdef = _schema.static_column_at(id);
        accept_static_cell(id, atomic_cell(*cdef.type, cell));
    }

    void accept_static_cell(column_id id, atomic_cell&& cell) {
        static_cells().set_with_append_hint(id, atomic_cell_or_collection(std::move(cell)));
    }

    virtual void accept_static_cell(column_id id, collection_mutation_view collection) override {
        accept_static_cell(id, collection_mutation(std::move(collection)));
    }

    void accept_static_cell(column_id id, collection_mutation&& collection) {
        static_cells().set_with_append_hint(id, std::move(collection));
    }

    // Accepts a cell by writing its serialized form, see mutation_partition_view.
    template <typename Writer>
    void accept_serialized_static_cell(column_id id, size_t size, Writer&& write) {
        static_cells().set_serialized_with_append_hint(id, size, write);
    }

    virtual void accept_row_tombstone(const range_tombstone& rt) override {
        _partition.apply_row_tombstone(_schema, rt);
    }

    virtual void accept_row(position_in_partition_view key, const row_tombstone& deleted_at, const row_marker& rm, is_dummy dummy, is_continuous continuous) override {
        finish_row();
        deletable_row& r = _partition.append_clustered_row(_schema, key, dummy, continuous);
        r.apply(rm);
        r.apply(deleted_at);
        _current_row = &r;
    }

    virtual void accept_row_cell(column_id id, atomic_cell_view cell) override {
        auto& cdef = _schema.regular_column_at(id);
        accept_row_cell(id, atomic_cell(*cdef.type, cell));
    }

    void accept_row_cell(column_id id, atomic_cell&& cell) {
        row_cells().set_with_append_hint(id, std::move(cell));
    }

    virtual void accept_row_cell(column_id id, collection_mutation_view collection) override {
        accept_row_cell(id, collection_mutation(std::move(collection)));
    }

    void accept_row_cell(column_id id, collection_mutation collection) {
        row_cells().set_with_append_hint(id, std::move(collection));
    }

    template <typename Writer>
    void accept_serialized_row_cell(column_id id, size_t size, Writer&& write) {
        row_cells().set_serialized_with_append_hint(id, size, write);
    }
private:
    row::cell_appender& static_cells() {
        if (!_static_cells) {
            _static_cells.emplace(_partition.static_row().maybe_create(), _schema, column_kind::static_column);
        }
        return *_static_cells;
    }
    row::cell_appender& row_cells() {
        if (!_row_cells) {
            _row_cells.emplace(_current_row->cells(), _schema, column_kind::regular_column);
        }
        return *_row_cells;
    }
};

class partition_split_builder final : public async_mutation_partition_visitor {
    schema_ptr _schema;
    partition_key_view _key;
    size_t _max_rows;
    size_t _current_rows = 0;
    std::function<future<>(mutation)> _process_mutation;

    std::optional<mutation> _m;
    mutation_partition* _partition;
    deletable_row* _current_row;
    // Build the cells of the static row and the current row a block at a time.
    std::optional<row::cell_appender> _static_cells;
    std::optional<row::cell_appender> _row_cells;

    void finish_row() {
        if (_row_cells) {
            _row_cells->finish();
            _row_cells.reset();
        }
    }
    // Adds the cells fed so far to the mutation.
    void finish_cells() {
        if (_static_cells) {
            _static_cells->finish();
            _static_cells.reset();
        }
        finish_row();
    }
    row::cell_appender& static_cells() {
        if (!_static_cells) {
            _static_cells.emplace(_partition->static_row().maybe_create(), *_schema, column_kind::static_column);
        }
        return *_static_cells;
    }
    row::cell_appender& row_cells() {
        if (!_row_cells) {
            _row_cells.emplace(_current_row->cells(), *_schema, column_kind::regular_column);
        }
        return *_row_cells;
    }

    void make_mutation() {
        _m = mutation(_schema, _key);
        _partition = &_m->partition();
        _current_row = nullptr;
        _current_rows = 0;
    }

    future<> maybe_process_mutation() {
        finish_cells();
        if (_current_rows >= _max_rows) {
            co_await _process_mutation(std::move(*_m));
            make_mutation();
        }
    }

public:
    partition_split_builder(schema_ptr s, partition_key_view key, size_t max_rows, std::function<future<>(mutation)> process_mutation)
            : _schema(s)
            , _key(key)
            , _max_rows(max_rows)
            , _process_mutation(process_mutation)
    {
        make_mutation();
    }

    virtual void accept_partition_tombstone(tombstone t) override {
        _partition->apply(t);
    }

    virtual void accept_static_cell(column_id id, atomic_cell_view cell) override {
        auto& cdef = _schema->static_column_at(id);
        accept_static_cell(id, atomic_cell(*cdef.type, cell));
    }

    void accept_static_cell(column_id id, atomic_cell&& cell) {
        static_cells().set_with_append_hint(id, atomic_cell_or_collection(std::move(cell)));
    }

    virtual void accept_static_cell(column_id id, collection_mutation_view collection) override {
        static_cells().set_with_append_hint(id, collection_mutation(std::move(collection)));
    }

    virtual future<> accept_row_tombstone(const range_tombstone& rt) override {
        co_await maybe_process_mutation();
        _partition->apply_row_tombstone(*_schema, rt);
        ++_current_rows;
    }

    virtual future<> accept_row(position_in_partition_view key, const row_tombstone& deleted_at, const row_marker& rm, is_dummy dummy, is_continuous continuous) override {
        co_await maybe_process_mutation();
        deletable_row& r = _partition->append_clustered_row(*_schema, key, dummy, continuous);
        r.apply(rm);
        r.apply(deleted_at);
        _current_row = &r;
        ++_current_rows;
    }

    virtual void accept_row_cell(column_id id, atomic_cell_view cell) override {
        auto& cdef = _schema->regular_column_at(id);
        accept_row_cell(id, atomic_cell(*cdef.type, cell));
    }

    void accept_row_cell(column_id id, atomic_cell&& cell) {
        row_cells().set_with_append_hint(id, std::move(cell));
    }

    virtual void accept_row_cell(column_id id, collection_mutation_view collection) override {
        row_cells().set_with_append_hint(id, collection_mutation(std::move(collection)));
    }

    virtual future<> accept_end_of_partition() override {
        finish_cells();
        return _process_mutation(std::move(*_m));
    }
};
