/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/trim.hh"

#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/maybe_yield.hh>

#include <boost/variant/get.hpp>

#include "mutation/atomic_cell.hh"
#include "mutation/collection_mutation.hh"
#include "mutation/converting_mutation_partition_applier.hh"
#include "mutation/mutation_partition.hh"
#include "mutation/mutation_partition_view.hh"
#include "schema/schema.hh"
#include "serializer_impl.hh"
#include "idl/mutation.dist.hh"
#include "idl/mutation.dist.impl.hh"

namespace db::pitr {

namespace {

// Finds the timestamps in the serialized form of a mutation. Compared to going
// over the cells with mutation_partition_view::accept(), this doesn't copy
// their values, and needs no column_mapping.
class timestamp_visitor : public boost::static_visitor<> {
    timestamp_range& _range;
public:
    explicit timestamp_visitor(timestamp_range& range) : _range(range) { }

    void operator()(const tombstone& t) const { _range.update(t.timestamp); }

    void operator()(ser::live_cell_view& c) const { _range.update(c.created_at()); }
    void operator()(ser::expiring_cell_view& c) const { _range.update(c.c().created_at()); }
    void operator()(ser::dead_cell_view& c) const { (*this)(c.tomb()); }
    void operator()(ser::counter_cell_view& c) const { _range.update(c.created_at()); }
    // Only the tombstone: visit_cells() goes over the elements.
    void operator()(ser::collection_cell_view& c) const { (*this)(c.tomb()); }
    void operator()(ser::live_marker_view& m) const { _range.update(m.created_at()); }
    void operator()(ser::expiring_marker_view& m) const { _range.update(m.lm().created_at()); }
    void operator()(ser::dead_marker_view& m) const { (*this)(m.tomb()); }
    void operator()(ser::no_marker_view&) const { }

    void operator()(ser::unknown_variant_type&) const {
        throw std::runtime_error("Trying to find the timestamp of an unknown kind of cell or row marker");
    }

    // A variant inside a variant: the atomic cells.
    template <typename... T>
    void operator()(boost::variant<T...>& v) const {
        boost::apply_visitor(*this, v);
    }

    future<> visit_cells(ser::row_view row) const {
        for (auto&& column : row.columns()) {
            auto cell = column.c();
            boost::apply_visitor(*this, cell);
            if (auto* collection = boost::get<ser::collection_cell_view>(&cell)) {
                for (auto&& e : collection->elements()) {
                    auto value = e.value();
                    boost::apply_visitor(*this, value);
                    co_await coroutine::maybe_yield();
                }
            }
            co_await coroutine::maybe_yield();
        }
    }
};

// Trims the parts of one row: a clustering row or the static row.
class row_trimmer {
    const schema& _schema;
    column_kind _kind;
    api::timestamp_type _until;
    api::timestamp_type _after;
    // The timestamp of the newest tombstone to keep. See trim().
    api::timestamp_type _tombstone_until;
public:
    row_trimmer(const schema& s, column_kind kind, const row_tombstone& deleted_at, const row_marker& marker, const row& cells,
            api::timestamp_type until, api::timestamp_type after)
        : _schema(s), _kind(kind), _until(until), _after(after)
    {
        const auto next = until + 1;
        bool has_next = deleted_at.regular().timestamp == next || deleted_at.shadowable().tomb().timestamp == next || marker.timestamp() == next;
        cells.for_each_cell_until([&] (column_id id, atomic_cell_or_collection_view cell) {
            const auto& cdef = _schema.column_at(_kind, id);
            if (cdef.is_atomic()) {
                has_next |= cell.as_atomic_cell(cdef).timestamp() == next;
            } else {
                auto collection = cell.as_collection_mutation();
                has_next |= collection.tomb().timestamp == next
                        || std::ranges::any_of(collection, [&] (const auto& e) { return e.second.timestamp() == next; });
            }
            return stop_iteration(has_next);
        });
        _tombstone_until = has_next ? until - 1 : until;
    }

    tombstone trim(tombstone t) const {
        return t.timestamp <= _tombstone_until && t.timestamp > _after ? t : tombstone();
    }

    row_tombstone trim(const row_tombstone& t) const {
        // If only the regular tombstone is kept, it is also the shadowable one.
        auto regular = trim(t.regular());
        return row_tombstone(regular, shadowable_tombstone(std::max(regular, trim(t.shadowable().tomb()))));
    }

    row_marker trim(const row_marker& marker) const {
        return keep(marker.timestamp(), marker.is_live()) ? marker : row_marker();
    }

    row trim(const row& cells) const {
        row ret;
        row::cell_appender appender(ret, _schema, _kind);
        cells.for_each_cell([&] (column_id id, atomic_cell_or_collection_view cell) {
            const auto& cdef = _schema.column_at(_kind, id);
            if (cdef.is_atomic()) {
                if (keep(cell.as_atomic_cell(cdef))) {
                    appender.set_with_append_hint(id, cell);
                }
                return;
            }
            auto collection = cell.as_collection_mutation();
            collection_mutation_writer writer(trim(collection.tomb()));
            for (const auto& [key, value] : collection) {
                if (keep(value)) {
                    writer.push_back(key, value);
                }
            }
            if (!writer.empty()) {
                appender.set_with_append_hint(id, atomic_cell_or_collection(std::move(writer).finish()));
            }
        });
        appender.finish();
        return ret;
    }
private:
    bool keep(api::timestamp_type ts, bool live) const {
        return ts > _after && ts <= (live ? _until : _tombstone_until);
    }
    bool keep(const atomic_cell_view& cell) const {
        return keep(cell.timestamp(), cell.is_live());
    }
};

}

future<timestamp_range> write_timestamps(const frozen_mutation& fm) {
    timestamp_range range;
    timestamp_visitor visitor(range);
    auto in = ser::as_input_stream(fm.representation());
    auto partition = ser::deserialize(in, std::type_identity<ser::mutation_view>()).partition();
    visitor(partition.tomb());
    co_await visitor.visit_cells(partition.static_row());
    for (auto&& rt : partition.range_tombstones()) {
        visitor(rt.tomb());
        co_await coroutine::maybe_yield();
    }
    for (auto&& row : partition.rows()) {
        auto marker = row.marker();
        boost::apply_visitor(visitor, marker);
        visitor(row.deleted_at());
        visitor(row.shadowable_deleted_at());
        co_await visitor.visit_cells(row.cells());
    }
    co_return range;
}

future<mutation> trim(const mutation& m, api::timestamp_type until, api::timestamp_type after) {
    if (until == api::max_timestamp && after == api::missing_timestamp) {
        co_return m;
    }
    const auto& s = *m.schema();
    const auto& from = m.partition();
    mutation ret(m.schema(), m.decorated_key());
    if (until < api::min_timestamp) {
        co_return ret;
    }
    auto& to = ret.partition();
    const auto keep = [&] (tombstone t) { return t.timestamp <= until && t.timestamp > after; };

    if (keep(from.partition_tombstone())) {
        to.apply(from.partition_tombstone());
    }
    const auto& static_row = from.static_row().get();
    if (!static_row.empty()) {
        row_trimmer trimmer(s, column_kind::static_column, {}, {}, static_row, until, after);
        to.static_row() = lazy_row(trimmer.trim(static_row));
    }
    for (const auto& rt : from.row_tombstones()) {
        if (keep(rt.tombstone().tomb)) {
            to.apply_row_tombstone(s, rt.tombstone());
        }
        co_await coroutine::maybe_yield();
    }
    for (const auto& e : from.non_dummy_rows()) {
        const auto& r = e.row();
        row_trimmer trimmer(s, column_kind::regular_column, r.deleted_at(), r.marker(), r.cells(), until, after);
        deletable_row trimmed(trimmer.trim(r.deleted_at()), trimmer.trim(r.marker()), trimmer.trim(r.cells()));
        if (!trimmed.empty()) {
            to.append_clustered_row(s, e.position(), is_dummy::no, is_continuous::yes) = std::move(trimmed);
        }
        co_await coroutine::maybe_yield();
    }
    co_return ret;
}

future<std::optional<mutation>> unfreeze_until(const frozen_mutation& fm, const column_mapping& mapping,
        schema_ptr schema, api::timestamp_type until, api::timestamp_type after) {
    auto timestamps = co_await write_timestamps(fm);
    if (timestamps.empty() || timestamps.min > until || timestamps.max <= after) {
        co_return std::nullopt;
    }
    // As frozen_mutation::unfreeze_upgrading(), but without a stall if there
    // are many rows.
    mutation m(schema, fm.key());
    converting_mutation_partition_applier applier(mapping, *schema, m.partition());
    co_await fm.partition().accept_gently(mapping, applier);
    if (timestamps.max > until || timestamps.min <= after) {
        m = co_await trim(m, until, after);
    }
    if (m.partition().empty()) {
        co_return std::nullopt;
    }
    co_return m;
}

}
