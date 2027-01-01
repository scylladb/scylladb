/*
 * Copyright (C) 2019-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "utils/assert.hh"
#include "utils/on_internal_error.hh"
#include "types/collection.hh"
#include "types/user.hh"
#include "types/concrete_types.hh"
#include "mutation/mutation_partition.hh"
#include "compaction/compaction_garbage_collector.hh"
#include "idl/mutation.dist.impl.hh"

#include "collection_mutation.hh"

collection_mutation::collection_mutation() : _data(managed_bytes::initialized_later{}, sizeof(uint8_t) + sizeof(int32_t)) {
    auto out = managed_bytes_mutable_view(_data);
    write<uint8_t>(out, uint8_t(false)); // No tombstone
    write<int32_t>(out, 0); // No cells
}

collection_mutation::collection_mutation(collection_mutation_view v)
    : _data(v.data) {}

collection_mutation::collection_mutation(managed_bytes data)
    : _data(std::move(data)) {}

collection_mutation::operator collection_mutation_view() const
{
    return collection_mutation_view{managed_bytes_view(_data)};
}

collection_mutation_view atomic_cell_or_collection::as_collection_mutation() const {
    return collection_mutation_view{managed_bytes_view(_data)};
}

namespace {

// Reads (and consumes) the tombstone prefix from `v`. Returns the tombstone,
// which is empty if the has_tombstone flag was not set.
tombstone read_collection_tombstone(managed_bytes_view& v) {
    if (read_simple<uint8_t>(v)) {
        auto timestamp = read_simple<api::timestamp_type>(v);
        auto deletion_time = read_simple<gc_clock::duration::rep>(v);
        return tombstone{timestamp, gc_clock::time_point(gc_clock::duration(deletion_time))};
    }
    return tombstone{};
}

// Reads (and consumes) the cell-count field from `v`, assuming the tombstone
// prefix has already been consumed.
uint32_t read_collection_size(managed_bytes_view& v) {
    return read_simple<uint32_t>(v);
}

} // anonymous namespace

bool collection_mutation_view::empty() const {
    auto v = data;
    auto tomb = read_collection_tombstone(v);
    return !tomb && read_collection_size(v) == 0;
}

bool collection_mutation_view::is_any_live(const abstract_type& type, tombstone tomb, gc_clock::time_point now) const {
    tomb.apply(this->tomb());
    for (auto& [key, value] : *this) {
        if (value.is_live(tomb, now, false)) {
            return true;
        }
    }

    return false;
}

api::timestamp_type collection_mutation_view::last_update(const abstract_type& type) const {
    auto tomb = this->tomb();
    api::timestamp_type max = tomb.timestamp;
    for (auto& [key, value] : *this) {
        max = std::max(value.timestamp(), max);
    }

    return max;
}

tombstone collection_mutation_view::tomb() const {
    auto v = data;
    return read_collection_tombstone(v);
}

uint32_t collection_mutation_view::size() const {
    auto v = data;
    read_collection_tombstone(v); // skip tombstone if present
    return read_collection_size(v);
}

collection_mutation_view::iterator::iterator(managed_bytes_view data) {
    read_collection_tombstone(data); // skip tombstone if present
    _remaining_count = read_collection_size(data);
    _remaining = data;
    ++*this;
}

static collection_mutation_view::iterator::value_type read_collection_element(managed_bytes_view& v) {
    auto key_size = read_simple<uint32_t>(v);
    auto key = v.prefix(key_size);
    v.remove_prefix(key_size);
    auto vsize = read_simple<uint32_t>(v);
    auto value = v.prefix(vsize);
    v.remove_prefix(vsize);
    return {key, atomic_cell_view::from_bytes(value)};
}

void collection_mutation_view::iterator::advance() {
    _current = read_collection_element(_remaining);
}

collection_mutation_view::iterator collection_mutation_view::begin() const {
    return iterator(data);
}

collection_mutation_view::iterator collection_mutation_view::end() const {
    return iterator{};
}

auto fmt::formatter<collection_mutation_view::printer>::format(const collection_mutation_view::printer& cmvp, fmt::format_context& ctx) const
    -> decltype(ctx.out()) {
    auto out = ctx.out();
    out = fmt::format_to(out, "{{collection_mutation_view ");
    const auto& cmv = cmvp._cmv;
    bool first = true;
    out = fmt::format_to(out, "tombstone {}", cmv.tomb());
    visit(cmvp._type, make_visitor(
        [&] (const collection_type_impl& ctype) {
            auto&& key_type = ctype.name_comparator();
            auto&& value_type = ctype.value_comparator();
            out = fmt::format_to(out, " collection cells {{");
            for (auto&& [key, value] : cmv) {
                if (!first) {
                    out = fmt::format_to(out, ", ");
                }
                fmt::format_to(out, "{}: {}", key_type->to_string(key.linearize()), atomic_cell_view::printer(*value_type, value));
                first = false;
            }
            out = fmt::format_to(out, "}}");
        },
        [&] (const user_type_impl& utype) {
            out = fmt::format_to(out, " user-type cells {{");
            for (auto&& [raw_idx, value] : cmv) {
                if (first) {
                    out = fmt::format_to(out, " ");
                } else {
                    out = fmt::format_to(out, ", ");
                }
                auto idx = deserialize_field_index(raw_idx);
                out = fmt::format_to(out, "{}: {}", utype.field_name_as_string(idx), atomic_cell_view::printer(*utype.type(idx), value));
                first = false;
            }
            out = fmt::format_to(out, "}}");
        },
        [&] (const abstract_type& o) {
            // Not throwing exception in this likely-to-be debug context
            out = fmt::format_to(out, " attempted to pretty-print collection_mutation_view with type {}", o.name());
        }
    ));
    return fmt::format_to(out, "}}");
}

collection_mutation_view_compact_and_expire_result compact_and_expire(
        const collection_mutation_view& cmv,
        column_id id,
        row_tombstone base_tomb,
        gc_clock::time_point query_time,
        can_gc_fn& can_gc,
        gc_clock::time_point gc_before,
        compaction_garbage_collector* collector) {
    compact_and_expire_result res{};
    auto tomb = cmv.tomb();
    if (tomb) {
        res.collection_tombstones++;
    }
    auto t = tomb;
    tombstone purged_tomb;
    if (tomb <= base_tomb.regular()) {
        tomb = tombstone();
    } else if (tomb.deletion_time < gc_before && can_gc(tomb, is_shadowable::no)) { // The collection tombstone is never shadowable
        purged_tomb = tomb;
        tomb = tombstone();
    }
    t.apply(base_tomb.regular());
    // Created only once there is something to collect: most collections have no garbage.
    std::optional<collection_mutation_writer> losers;
    if (collector && purged_tomb) {
        losers.emplace(purged_tomb);
    }
    auto collect = [&] (managed_bytes_view key, atomic_cell_view cell) {
        if (!losers) {
            losers.emplace(purged_tomb);
        }
        losers->push_back(key, cell);
    };
    // A disengaged collection means the input is kept as is.
    auto finish = [&] (std::optional<collection_mutation> collection) -> collection_mutation_view_compact_and_expire_result {
        if (losers) {
            collector->collect(id, std::move(*losers).finish());
        }
        return {std::move(collection), std::move(res)};
    };

    // Most collections are either entirely newer or entirely older than the
    // tombstones covering them; the timestamp range spots these without a rebuild.
    const auto cover_ts = std::max(t.timestamp, base_tomb.shadowable().tomb().timestamp);
    auto min_ts = api::max_timestamp;
    auto max_ts = api::missing_timestamp; // so an empty collection takes the drop-all path
    uint32_t cells = 0;
    bool all_live = true;
    // A collection tombstone dropped or purged above still needs a rebuild.
    const bool unchanged_tomb = tomb == cmv.tomb();
    for (auto& [key, cell] : cmv) {
        min_ts = std::min(min_ts, cell.timestamp());
        max_ts = std::max(max_ts, cell.timestamp());
        all_live = all_live && cell.is_live() && !cell.has_expired(query_time);
        ++cells;
        // Both shortcuts are ruled out, so stop scanning: the rebuild below reads every cell anyway.
        if (max_ts > cover_ts && (min_ts <= cover_ts || !all_live || !unchanged_tomb)) {
            break;
        }
    }
    if (max_ts <= cover_ts) {
        res.dead_cells += cells;
        // A default collection_mutation is empty and fits inline, so it needs no allocation.
        return finish(tomb ? collection_mutation_writer(tomb).finish() : collection_mutation());
    }
    if (min_ts > cover_ts && all_live && unchanged_tomb) {
        res.live_cells += cells;
        return finish(std::nullopt);
    }

    collection_mutation_writer survivors(tomb);
    for (auto& [key, cell] : cmv) {
        auto cannot_erase_cell = [&] {
            // Only row tombstones can be shadowable, (collection) cell tombstones aren't
            return cell.deletion_time() >= gc_before || !can_gc(tombstone(cell.timestamp(), cell.deletion_time()), is_shadowable::no);
        };

        if (cell.is_covered_by(t, false) || cell.is_covered_by(base_tomb.shadowable().tomb(), false)) {
            res.dead_cells++;
            continue;
        }
        if (cell.has_expired(query_time)) {
            auto dead = atomic_cell::make_dead(cell.timestamp(), cell.deletion_time());
            if (cannot_erase_cell()) {
                survivors.push_back(key, std::move(dead));
            } else if (collector) {
                collect(key, atomic_cell_view(dead));
            }
            res.dead_cells++;
        } else if (!cell.is_live()) {
            if (cannot_erase_cell()) {
                survivors.push_back(key, cell);
            } else if (collector) {
                collect(key, cell);
            }
            res.dead_cells++;
        } else {
            survivors.push_back(key, cell);
            res.live_cells++;
        }
    }
    return finish(std::move(survivors).finish());
}

collection_mutation_compact_and_expire_result compact_and_expire(
        collection_mutation&& cm,
        column_id id,
        row_tombstone base_tomb,
        gc_clock::time_point query_time,
        can_gc_fn& can_gc,
        gc_clock::time_point gc_before,
        compaction_garbage_collector* collector) {
    auto r = compact_and_expire(collection_mutation_view(cm), id, base_tomb, query_time, can_gc, gc_before, collector);
    // cm is moved from only after the throwing steps above.
    return {r.collection ? std::move(*r.collection) : std::move(cm), r.result};
}

/// A CollectionMutationAdaptor is a static interface that adapts a collection
/// element (an iterator value type) to the serialization requirements of
/// serialize_collection_mutation(). It provides static methods to measure the
/// serialized sizes and to write the key and value of each element into a buffer.
template <typename Adaptor, typename Element>
concept CollectionMutationAdaptor = requires(const Element& e, managed_bytes_mutable_view& out) {
    { Adaptor::key_size(e) } -> std::convertible_to<size_t>;
    { Adaptor::value_size(e) } -> std::convertible_to<size_t>;
    { Adaptor::write_key(e, out) };
    { Adaptor::write_value(e, out) };
};

template <typename Adaptor, typename Iterator>
    requires CollectionMutationAdaptor<Adaptor, std::iter_value_t<Iterator>>
static collection_mutation serialize_collection_mutation(
        const tombstone& tomb,
        std::ranges::subrange<Iterator> cells) {
    auto element_size = [] (size_t c, auto&& e) -> size_t {
        return c + 8 + Adaptor::key_size(e) + Adaptor::value_size(e);
    };
    auto size = std::ranges::fold_left(cells, (size_t)4, element_size);
    size += 1;
    if (tomb) {
        size += sizeof(int64_t) + sizeof(int64_t);
    }
    managed_bytes ret(managed_bytes::initialized_later(), size);
    managed_bytes_mutable_view out(ret);
    write<uint8_t>(out, uint8_t(bool(tomb)));
    if (tomb) {
        write<int64_t>(out, tomb.timestamp);
        write<int64_t>(out, tomb.deletion_time.time_since_epoch().count());
    }
    auto writek = [&out] (auto& kv) {
        write<int32_t>(out, Adaptor::key_size(kv));
        Adaptor::write_key(kv, out);
    };
    auto writev = [&out] (auto& kv) {
        write<int32_t>(out, Adaptor::value_size(kv));
        Adaptor::write_value(kv, out);
    };
    // FIXME: overflow?
    write<int32_t>(out, std::ranges::distance(cells));
    for (auto&& kv : cells) {
        writek(kv);
        writev(kv);
    }
    return collection_mutation(std::move(ret));
}

namespace {

struct serialized_cell_adaptor {
    static size_t key_size(const ser::collection_element_view& v) {
        return v.key().view().size_bytes();
    }

    static size_t value_size(const ser::collection_element_view& v) {
        struct collection_cell_visitor {
            size_t operator()(const ser::live_cell_view& lcv) const { return atomic_cell_type::live_serialized_size(lcv.value().view().size_bytes()); }
            size_t operator()(const ser::expiring_cell_view& ecv) const { return atomic_cell_type::live_expiring_serialized_size(ecv.c().value().view().size_bytes()); }
            size_t operator()(const ser::dead_cell_view& dcv) const { return atomic_cell_type::dead_serialized_size(); }
            size_t operator()(const ser::counter_cell_view& ccv) const { utils::on_internal_error("Trying to deserialize counter cell from collection"); }
            size_t operator()(const ser::unknown_variant_type&) const { utils::on_internal_error("Trying to deserialize cell in unknown state"); };
        };
        return boost::apply_visitor(collection_cell_visitor{}, v.value());
    }

    static void write_key(const ser::collection_element_view& v, managed_bytes_mutable_view& out) {
        write_fragmented(out, v.key().view());
    }

    static void write_value(const ser::collection_element_view& v, managed_bytes_mutable_view& out) {
        struct collection_cell_visitor {
            managed_bytes_mutable_view& out;

            void operator()(const ser::live_cell_view& lcv) const {
                const auto v = lcv.value().view();
                atomic_cell_type::write_live(out, lcv.created_at(), v);
                out.remove_prefix(atomic_cell_type::live_serialized_size(v.size_bytes()));
            }
            void operator()(const ser::expiring_cell_view& ecv) const {
                const auto v = ecv.c().value().view();
                atomic_cell_type::write_live(out, ecv.c().created_at(), v, ecv.expiry(), ecv.ttl());
                out.remove_prefix(atomic_cell_type::live_expiring_serialized_size(v.size_bytes()));
            }
            void operator()(const ser::dead_cell_view& dcv) const {
                atomic_cell_type::write_dead(out, dcv.tomb().timestamp(), dcv.tomb().deletion_time());
                out.remove_prefix(atomic_cell_type::dead_serialized_size());
            }
            void operator()(const ser::counter_cell_view& ccv) const {
                utils::on_internal_error("Trying to deserialize counter cell from collection");
            }
            void operator()(const ser::unknown_variant_type&) const {
                utils::on_internal_error("Trying to deserialize cell in unknown state");
            }
        };
        boost::apply_visitor(collection_cell_visitor{out}, v.value());
    }
};

}

collection_mutation read_from_collection_cell_view(const abstract_type& type, const ser::collection_cell_view& collection) {
    auto tomb = collection.tomb();
    auto cells = collection.elements();
    return serialize_collection_mutation<serialized_cell_adaptor>(tomb, std::ranges::subrange(cells.begin(), cells.end()));
}

collection_mutation_writer::collection_mutation_writer(::tombstone tomb) : _tomb(tomb) {
    auto oit = _out.write_begin();
    write<uint8_t>(oit, uint8_t(bool(tomb)));
    if (tomb) {
        write<int64_t>(oit, tomb.timestamp);
        write<int64_t>(oit, tomb.deletion_time.time_since_epoch().count());
    }
    _size_buffer = _out.write_place_holder<int32_t>().ptr;
}

void collection_mutation_writer::push_back(managed_bytes_view key, atomic_cell_view value) {
    {
        auto oit = _out.write_begin();
        write<int32_t>(oit, key.size());
        _out.write(key);
    }

    {
        auto oit = _out.write_begin();
        const auto value_bytes = value.serialize();
        write<int32_t>(oit, value_bytes.size());
        _out.write(value_bytes);
    }

    ++_size;
}

void collection_mutation_writer::append_serialized(managed_bytes_view elements, uint32_t count) {
    _out.write(elements);
    _size += count;
}

collection_mutation collection_mutation_writer::finish() && {
    if (empty()) {
        return {};
    }

    write<int32_t>(_size_buffer, _size);
    // Force a copy of the serialized collection, for 2 reasons:
    // * Shrink the allocated memory to actually needed size.
    // * Ensure we are using the correct allocator: bytes_ostream uses the
    //   standard allocator, but we may be in an LSA context here.
    auto& outer_allocator = current_allocator();
    return with_allocator(standard_allocator(), [&] {
        // bytes_ostream uses malloc(), so we need to force standard
        // allocator context here when the buffer is destroyed.
        const auto tmp = std::move(_out).to_managed_bytes();
        return with_allocator(outer_allocator, [&] {
            return collection_mutation(tmp);
        });
    });
}

namespace {

// One side of a merge. Consecutive elements taken from it are written as one run, without re-serializing them.
class merge_input {
    collection_mutation_writer& _out;
    tombstone _other_tomb;
    managed_bytes_view _run;     // starts at the first element taken but not yet written
    uint32_t _run_size = 0;
    uint32_t _next_size;         // the number of elements after the current one
    managed_bytes_view _pos;     // starts at the current element
    managed_bytes_view _next;    // starts after the current element
    std::optional<collection_mutation_view::iterator::value_type> _current;

    bool is_killed() const {
        // tombstone wins if timestamps equal here, unlike row tombstones
        // FIXME: should we consider TTLs too?
        return _other_tomb && _current->second.timestamp() <= _other_tomb.timestamp;
    }

    void advance() {
        _pos = _next;
        if (_next_size) {
            _current = read_collection_element(_next);
            --_next_size;
        } else {
            _current.reset();
        }
    }

    void skip_killed() {
        while (_current && is_killed()) {
            drop();
        }
    }

    void drop() {
        flush();
        advance();
        _run = _pos;
    }

public:
    merge_input(collection_mutation_writer& out, collection_mutation_view v, tombstone other_tomb)
            : _out(out), _other_tomb(other_tomb), _next(v.data) {
        read_collection_tombstone(_next); // skip tombstone if present
        _next_size = read_collection_size(_next);
        advance();
        _run = _pos;
        skip_killed();
    }

    explicit operator bool() const { return bool(_current); }
    managed_bytes_view key() const { return _current->first; }
    atomic_cell_view cell() const { return _current->second; }

    void take() {
        ++_run_size;
        advance();
        skip_killed();
    }

    void skip() {
        drop();
        skip_killed();
    }

    void flush() {
        if (_run_size) {
            _out.append_serialized(_run.prefix(_run.size_bytes() - _pos.size_bytes()), _run_size);
            _run = _pos;
            _run_size = 0;
        }
    }

    void take_rest() {
        if (_current && !_other_tomb) {
            // Nothing left can be killed, so there is no need to look at the elements.
            _run_size += _next_size + 1;
            _next.remove_prefix(_next.size_bytes());
            _next_size = 0;
            advance();
        }
        while (_current) {
            take();
        }
        flush();
    }
};

}

template <typename C>
requires std::is_base_of_v<abstract_type, std::remove_reference_t<C>>
static collection_mutation
merge(collection_mutation_view a_view, collection_mutation_view b_view, C&& key_type) {
    const auto a_tomb = a_view.tomb();
    const auto b_tomb = b_view.tomb();
    collection_mutation_writer merged(std::max(a_tomb, b_tomb));
    merge_input a(merged, a_view, b_tomb);
    merge_input b(merged, b_view, a_tomb);

    // Before an element is taken from one side, the other side's pending run must be written.
    while (a && b) {
        const auto order = key_type.compare(a.key(), b.key());
        if (order < 0) {
            b.flush();
            a.take();
        } else if (order > 0) {
            a.flush();
            b.take();
        } else if (compare_atomic_cell_for_merge(a.cell(), b.cell()) > 0) {
            b.skip();
            a.take();
        } else if (a.key() == b.key()) {
            a.skip();
            b.take();
        } else {
            // Keys may be equal without being the same bytes. a's is kept.
            a.flush();
            b.flush();
            merged.push_back(a.key(), b.cell());
            a.skip();
            b.skip();
        }
    }
    b.flush();
    a.take_rest();
    b.take_rest();

    return std::move(merged).finish();
}

collection_mutation merge(const abstract_type& type, collection_mutation_view a, collection_mutation_view b) {
    return visit(type, make_visitor(
        [&] (const collection_type_impl& ctype) {
            return merge(std::move(a), std::move(b), *ctype.name_comparator());
        },
        [&] (const user_type_impl& utype) {
            return merge(std::move(a), std::move(b), *short_type);
        },
        [] (const abstract_type& o) -> collection_mutation {
            throw std::runtime_error(format("collection_mutation merge: unknown type: {}", o.name()));
        }
    ));
}

template <typename C>
requires std::is_base_of_v<abstract_type, std::remove_reference_t<C>>
static collection_mutation
difference(collection_mutation_view a, collection_mutation_view b, C&& key_type)
{
    using element_type = collection_mutation_view::iterator::value_type;

    tombstone diff_tomb;
    if (a.tomb() > b.tomb()) {
        diff_tomb = a.tomb();
    }
    collection_mutation_writer diff(diff_tomb);

    auto less = [&] (const element_type& e1, const element_type& e2) {
        return e1.first.with_linearized([&] (bytes_view k1) {
            return e2.first.with_linearized([&] (bytes_view k2) {
                return key_type.less(k1, k2);
            });
        });
    };

    auto it = b.begin();
    for (auto&& c : a) {
        while (it != b.end() && less(*it, c)) {
            ++it;
        }
        if (it == b.end() || !key_type.equal(it->first, c.first)
            || compare_atomic_cell_for_merge(c.second, it->second) > 0) {

            diff.push_back(c.first, c.second);
        }
    }

    return std::move(diff).finish();
}

collection_mutation difference(const abstract_type& type, collection_mutation_view a, collection_mutation_view b)
{
    return visit(type, make_visitor(
        [&] (const collection_type_impl& ctype) {
            return difference(std::move(a), std::move(b), *ctype.name_comparator());
        },
        [&] (const user_type_impl& utype) {
            return difference(std::move(a), std::move(b), *short_type);
        },
        [] (const abstract_type& o) -> collection_mutation {
            throw std::runtime_error(format("collection_mutation difference: unknown type: {}", o.name()));
        }
    ));
}
