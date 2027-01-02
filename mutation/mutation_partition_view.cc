/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "utils/assert.hh"
#include <seastar/core/simple-stream.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/maybe_yield.hh>

#include "mutation_partition_view.hh"
#include "schema/schema.hh"
#include "atomic_cell.hh"
#include "mutation_partition.hh"
#include "counters.hh"
#include "frozen_mutation.hh"
#include "partition_builder.hh"
#include "converting_mutation_partition_applier.hh"
#include "types/concrete_types.hh"
#include "types/user.hh"

using namespace db;

static_assert(MutationViewVisitor<mutation_partition_view_virtual_visitor>);

mutation_partition_view_virtual_visitor::~mutation_partition_view_virtual_visitor() = default;

namespace {

using atomic_cell_variant = boost::variant<ser::live_cell_view,
                                           ser::expiring_cell_view,
                                           ser::dead_cell_view,
                                           ser::counter_cell_view,
                                           ser::unknown_variant_type>;

atomic_cell read_atomic_cell(const abstract_type& type, atomic_cell_variant cv, atomic_cell::collection_member cm = atomic_cell::collection_member::no)
{
    class atomic_cell_visitor : public boost::static_visitor<atomic_cell> {
        const abstract_type& _type;
        atomic_cell::collection_member _collection_member;
    public:
        explicit atomic_cell_visitor(const abstract_type& t, atomic_cell::collection_member cm)
            : _type(t), _collection_member(cm) { }
        atomic_cell operator()(ser::live_cell_view& lcv) const {
            return atomic_cell::make_live(_type, lcv.created_at(), lcv.value().view(), _collection_member);
        }
        atomic_cell operator()(ser::expiring_cell_view& ecv) const {
            return atomic_cell::make_live(_type, ecv.c().created_at(), ecv.c().value().view(), ecv.expiry(), ecv.ttl(), _collection_member);
        }
        atomic_cell operator()(ser::dead_cell_view& dcv) const {
            return atomic_cell::make_dead(dcv.tomb().timestamp(), dcv.tomb().deletion_time());
        }
        atomic_cell operator()(ser::counter_cell_view& ccv) const {
            class counter_cell_visitor : public boost::static_visitor<atomic_cell> {
                api::timestamp_type _created_at;
            public:
                explicit counter_cell_visitor(api::timestamp_type ts)
                    : _created_at(ts) { }

                atomic_cell operator()(ser::counter_cell_full_view& ccv) const {
                    // TODO: a lot of copying for something called view
                    counter_cell_builder ccb; // we know the final number of shards
                    for (auto csv : ccv.shards()) {
                        ccb.add_maybe_unsorted_shard(counter_shard(csv));
                    }
                    ccb.sort_and_remove_duplicates();
                    return ccb.build(_created_at);
                }
                atomic_cell operator()(ser::counter_cell_update_view& ccv) const {
                    return atomic_cell::make_live_counter_update(_created_at, ccv.delta());
                }
                atomic_cell operator()(ser::unknown_variant_type&) const {
                    throw std::runtime_error("Trying to deserialize counter cell in unknown state");
                }
            };
            auto v = ccv.value();
            return boost::apply_visitor(counter_cell_visitor(ccv.created_at()), v);
        }
        atomic_cell operator()(ser::unknown_variant_type&) const {
            throw std::runtime_error("Trying to deserialize cell in unknown state");
        }
    };
    return boost::apply_visitor(atomic_cell_visitor(type, cm), cv);
}

// Visitors which can write a cell's serialized form in place: they provide
// accept_serialized_atomic_cell(column_id, size_t size, Writer write), which
// calls write(managed_bytes_mutable_view) with `size` bytes to fill.
template <typename Visitor>
concept SerializedAtomicCellVisitor = requires (Visitor& v) {
    v.accept_serialized_atomic_cell(column_id(), size_t(), [] (managed_bytes_mutable_view) {});
};

// Writes live, expiring and dead cells through accept_serialized_atomic_cell(),
// without materializing an atomic_cell. Returns false for other cells.
template <SerializedAtomicCellVisitor Visitor>
bool visit_serialized_atomic_cell(Visitor& visitor, column_id id, atomic_cell_variant& cv) {
    struct serializing_visitor : public boost::static_visitor<bool> {
        Visitor& _visitor;
        column_id _id;
        serializing_visitor(Visitor& v, column_id id) : _visitor(v), _id(id) {}
        bool operator()(ser::live_cell_view& lcv) const {
            auto value = lcv.value().view();
            _visitor.accept_serialized_atomic_cell(_id, atomic_cell_type::live_serialized_size(value.size_bytes()), [&] (managed_bytes_mutable_view out) {
                atomic_cell_type::write_live(out, lcv.created_at(), value);
            });
            return true;
        }
        bool operator()(ser::expiring_cell_view& ecv) const {
            auto c = ecv.c();
            auto value = c.value().view();
            _visitor.accept_serialized_atomic_cell(_id, atomic_cell_type::live_expiring_serialized_size(value.size_bytes()), [&] (managed_bytes_mutable_view out) {
                atomic_cell_type::write_live(out, c.created_at(), value, ecv.expiry(), ecv.ttl());
            });
            return true;
        }
        bool operator()(ser::dead_cell_view& dcv) const {
            auto tomb = dcv.tomb();
            _visitor.accept_serialized_atomic_cell(_id, atomic_cell_type::dead_serialized_size(), [&] (managed_bytes_mutable_view out) {
                atomic_cell_type::write_dead(out, tomb.timestamp(), tomb.deletion_time());
            });
            return true;
        }
        bool operator()(ser::counter_cell_view&) const {
            return false;
        }
        bool operator()(ser::unknown_variant_type&) const {
            return false;
        }
    };
    return boost::apply_visitor(serializing_visitor(visitor, id), cv);
}

template<typename Visitor>
void read_and_visit_row(ser::row_view rv, const column_mapping& cm, column_kind kind, Visitor&& visitor)
{
    for (auto&& cv : rv.columns()) {
        auto [id, cell] = cv.read_all();
        auto& col = cm.column_at(kind, id);

        class atomic_cell_or_collection_visitor : public boost::static_visitor<> {
            Visitor& _visitor;
            column_id _id;
            const column_mapping_entry& _col;
        public:
            explicit atomic_cell_or_collection_visitor(Visitor& v, column_id id, const column_mapping_entry& col)
                : _visitor(v), _id(id), _col(col) { }

            void operator()(atomic_cell_variant& acv) const {
                if (!_col.is_atomic()) {
                    throw std::runtime_error("A collection expected, got an atomic cell");
                }
                if constexpr (SerializedAtomicCellVisitor<Visitor>) {
                    if (visit_serialized_atomic_cell(_visitor, _id, acv)) {
                        return;
                    }
                }
                _visitor.accept_atomic_cell(_id, read_atomic_cell(*_col.type(), acv));
            }
            void operator()(ser::collection_cell_view& ccv) const {
                if (_col.is_atomic()) {
                    throw std::runtime_error("An atomic cell expected, got a collection");
                }
                _visitor.accept_collection(_id, read_from_collection_cell_view(*_col.type(), ccv));
            }
            void operator()(ser::unknown_variant_type&) const {
                throw std::runtime_error("Trying to deserialize unknown cell type");
            }
        };
        boost::apply_visitor(atomic_cell_or_collection_visitor(visitor, id, col), cell);
    }
}

row_marker read_row_marker(boost::variant<ser::live_marker_view, ser::expiring_marker_view, ser::dead_marker_view, ser::no_marker_view, ser::unknown_variant_type> rmv)
{
    struct row_marker_visitor : boost::static_visitor<row_marker> {
        row_marker operator()(ser::live_marker_view& lmv) const {
            return row_marker(lmv.created_at());
        }
        row_marker operator()(ser::expiring_marker_view& emv) const {
            return row_marker(emv.lm().created_at(), emv.ttl(), emv.expiry());
        }
        row_marker operator()(ser::dead_marker_view& dmv) const {
            return row_marker(dmv.tomb());
        }
        row_marker operator()(ser::no_marker_view&) const {
            return row_marker();
        }
        row_marker operator()(ser::unknown_variant_type&) const {
            throw std::runtime_error("Trying to deserialize unknown row marker type");
        }
    };
    return boost::apply_visitor(row_marker_visitor(), rmv);
}

}

namespace {

// Forward the cells of rows to a MutationViewVisitor, including serialized
// cells if the visitor accepts them.
template <MutationViewVisitor Visitor>
struct static_row_cell_forwarder {
    Visitor& _visitor;

    void accept_atomic_cell(column_id id, atomic_cell ac) const {
       _visitor.accept_static_cell(id, std::move(ac));
    }
    void accept_collection(column_id id, collection_mutation cm) const {
       _visitor.accept_static_cell(id, std::move(cm));
    }
    template <typename Writer>
    requires requires (Visitor& v, Writer& w) { v.accept_serialized_static_cell(column_id(), size_t(), w); }
    void accept_serialized_atomic_cell(column_id id, size_t size, Writer&& write) const {
       _visitor.accept_serialized_static_cell(id, size, write);
    }
};

template <MutationViewVisitor Visitor>
struct clustering_row_cell_forwarder {
    Visitor& _visitor;

    void accept_atomic_cell(column_id id, atomic_cell ac) const {
       _visitor.accept_row_cell(id, std::move(ac));
    }
    void accept_collection(column_id id, collection_mutation cm) const {
       _visitor.accept_row_cell(id, std::move(cm));
    }
    template <typename Writer>
    requires requires (Visitor& v, Writer& w) { v.accept_serialized_row_cell(column_id(), size_t(), w); }
    void accept_serialized_atomic_cell(column_id id, size_t size, Writer&& write) const {
       _visitor.accept_serialized_row_cell(id, size, write);
    }
};

// Builds the cells of a row from a ser::row_view.
class row_cells_builder {
    row::cell_appender _cells;
public:
    row_cells_builder(row& r, const schema& s, column_kind kind) noexcept : _cells(r, s, kind) {}
    void accept_atomic_cell(column_id id, atomic_cell ac) {
        _cells.set_with_append_hint(id, std::move(ac));
    }
    void accept_collection(column_id id, collection_mutation cm) {
        _cells.set_with_append_hint(id, std::move(cm));
    }
    template <typename Writer>
    void accept_serialized_atomic_cell(column_id id, size_t size, Writer&& write) {
        _cells.set_serialized_with_append_hint(id, size, write);
    }
    void finish() {
        _cells.finish();
    }
};

}

template<typename Visitor>
requires MutationViewVisitor<Visitor>
void mutation_partition_view::do_accept(const column_mapping& cm, Visitor& visitor) const {
    auto in = _in;
    auto mpv = ser::deserialize(in, std::type_identity<ser::mutation_partition_view>());

    visitor.accept_partition_tombstone(mpv.tomb());

    read_and_visit_row(mpv.static_row(), cm, column_kind::static_column, static_row_cell_forwarder<Visitor>{visitor});

    for (auto&& rt : mpv.range_tombstones()) {
        visitor.accept_row_tombstone(rt);
    }

    for (auto&& cr : mpv.rows()) {
        auto [key, marker, deleted_at, cells, shadowable_deleted_at] = cr.read_all();
        auto t = row_tombstone(deleted_at, shadowable_tombstone(shadowable_deleted_at));
        visitor.accept_row(position_in_partition_view::for_key(key), t, read_row_marker(marker), is_dummy::no, is_continuous::yes);

        read_and_visit_row(cells, cm, column_kind::regular_column, clustering_row_cell_forwarder<Visitor>{visitor});
    }
    visitor.accept_end_of_partition();
}

template<typename Visitor>
requires (MutationViewVisitor<Visitor> && !AsyncMutationViewVisitor<Visitor>)
future<> mutation_partition_view::do_accept_gently(const column_mapping& cm, Visitor& visitor) const {
    auto in = _in;
    auto mpv = ser::deserialize(in, std::type_identity<ser::mutation_partition_view>());

    visitor.accept_partition_tombstone(mpv.tomb());

    struct static_row_cell_visitor {
        Visitor& _visitor;

        void accept_atomic_cell(column_id id, atomic_cell ac) const {
           _visitor.accept_static_cell(id, std::move(ac));
        }
        void accept_collection(column_id id, collection_mutation cm) const {
           _visitor.accept_static_cell(id, std::move(cm));
        }
    };
    read_and_visit_row(mpv.static_row(), cm, column_kind::static_column, static_row_cell_visitor{visitor});
    co_await coroutine::maybe_yield();

    for (auto rt : mpv.range_tombstones()) {
        visitor.accept_row_tombstone(rt);
        co_await coroutine::maybe_yield();
    }

    for (auto cr : mpv.rows()) {
        auto [key, marker, deleted_at, cells, shadowable_deleted_at] = cr.read_all();
        auto t = row_tombstone(deleted_at, shadowable_tombstone(shadowable_deleted_at));
        visitor.accept_row(position_in_partition_view::for_key(key), t, read_row_marker(marker), is_dummy::no, is_continuous::yes);

        struct cell_visitor {
            Visitor& _visitor;

            void accept_atomic_cell(column_id id, atomic_cell ac) const {
               _visitor.accept_row_cell(id, std::move(ac));
            }
            void accept_collection(column_id id, collection_mutation cm) const {
               _visitor.accept_row_cell(id, std::move(cm));
            }
        };
        read_and_visit_row(cells, cm, column_kind::regular_column, cell_visitor{visitor});
        co_await coroutine::maybe_yield();
    }
    visitor.accept_end_of_partition();
}

template<typename AsyncVisitor>
requires AsyncMutationViewVisitor<AsyncVisitor>
future<> mutation_partition_view::do_accept_gently(const column_mapping& cm, AsyncVisitor& visitor) const {
    auto in = _in;
    auto mpv = ser::deserialize(in, std::type_identity<ser::mutation_partition_view>());

    visitor.accept_partition_tombstone(mpv.tomb());

    struct static_row_cell_visitor {
        AsyncVisitor& _visitor;

        void accept_atomic_cell(column_id id, atomic_cell ac) const {
           _visitor.accept_static_cell(id, std::move(ac));
        }
        void accept_collection(column_id id, collection_mutation cm) const {
           _visitor.accept_static_cell(id, std::move(cm));
        }
    };
    read_and_visit_row(mpv.static_row(), cm, column_kind::static_column, static_row_cell_visitor{visitor});
    co_await coroutine::maybe_yield();

    for (auto rt : mpv.range_tombstones()) {
        co_await visitor.accept_row_tombstone(rt);
    }

    for (auto cr : mpv.rows()) {
        auto [key, marker, deleted_at, cells, shadowable_deleted_at] = cr.read_all();
        auto t = row_tombstone(deleted_at, shadowable_tombstone(shadowable_deleted_at));
        co_await visitor.accept_row(position_in_partition_view::for_key(key), t, read_row_marker(marker), is_dummy::no, is_continuous::yes);

        struct cell_visitor {
            AsyncVisitor& _visitor;

            void accept_atomic_cell(column_id id, atomic_cell ac) const {
               _visitor.accept_row_cell(id, std::move(ac));
            }
            void accept_collection(column_id id, collection_mutation cm) const {
               _visitor.accept_row_cell(id, std::move(cm));
            }
        };
        read_and_visit_row(cells, cm, column_kind::regular_column, cell_visitor{visitor});
        co_await coroutine::maybe_yield();
    }

    co_await visitor.accept_end_of_partition();
}

template <bool is_preemptible>
mutation_partition_view::accept_ordered_result mutation_partition_view::do_accept_ordered(const schema& s, mutation_partition_view_virtual_visitor& visitor, accept_ordered_cookie cookie) const {
    auto in = _in;
    auto mpv = ser::deserialize(in, std::type_identity<ser::mutation_partition_view>());
    const column_mapping& cm = s.get_column_mapping();

    if (!cookie.accepted_partition_tombstone) {
        visitor.accept_partition_tombstone(mpv.tomb());
        cookie.accepted_partition_tombstone = true;
    }

    if (!cookie.accepted_static_row) {
        struct static_row_cell_visitor {
            mutation_partition_view_virtual_visitor& _visitor;

            void accept_atomic_cell(column_id id, atomic_cell ac) const {
                _visitor.accept_static_cell(id, std::move(ac));
            }
            void accept_collection(column_id id, collection_mutation cm) const {
                _visitor.accept_static_cell(id, std::move(cm));
            }
        };
        read_and_visit_row(mpv.static_row(), cm, column_kind::static_column, static_row_cell_visitor{visitor});
        cookie.accepted_static_row = true;
    }

    if (!cookie.iterators) {
        cookie.iterators.emplace(accept_ordered_cookie::rts_crs_iterators{
            .rts_begin = mpv.range_tombstones().cbegin(),
            .rts_end = mpv.range_tombstones().cend(),
            .crs_begin = mpv.rows().cbegin(),
            .crs_end = mpv.rows().cend(),
        });
    }

    auto rt_it = cookie.iterators->rts_begin;
    const auto& rt_e = cookie.iterators->rts_end;
    auto cr_it = cookie.iterators->crs_begin;
    const auto& cr_e = cookie.iterators->crs_end;

    auto consume_rt = [&] (range_tombstone&& rt) {
        cookie.iterators->rts_begin = rt_it;
        return visitor.accept_row_tombstone(std::move(rt));
    };
    auto consume_cr = [&] (ser::deletable_row_view&& cr, clustering_key_prefix&& cr_key) {
        cookie.iterators->crs_begin = cr_it;
        auto t = row_tombstone(cr.deleted_at(), shadowable_tombstone(cr.shadowable_deleted_at()));
        if (visitor.accept_row(position_in_partition_view::for_key(cr_key), t, read_row_marker(cr.marker()), is_dummy::no, is_continuous::yes)) {
            return stop_iteration::yes;
        }

        struct cell_visitor {
            mutation_partition_view_virtual_visitor& _visitor;

            void accept_atomic_cell(column_id id, atomic_cell ac) const {
                _visitor.accept_row_cell(id, std::move(ac));
            }
            void accept_collection(column_id id, collection_mutation cm) const {
                _visitor.accept_row_cell(id, std::move(cm));
            }
        };
        read_and_visit_row(cr.cells(), cm, column_kind::regular_column, cell_visitor{visitor});
        return stop_iteration::no;
    };

    std::optional<range_tombstone> rt;
    auto next_rt = [&] {
        if (rt || rt_it == rt_e) {
            return;
        }
        rt = *rt_it;
        ++rt_it;
    };

    std::optional<ser::deletable_row_view> cr;
    std::optional<clustering_key_prefix> cr_key;
    auto next_cr = [&] {
        if (cr || cr_it == cr_e) {
            return;
        }
        cr = *cr_it;
        cr_key = cr->key();
        ++cr_it;
    };

    position_in_partition::tri_compare cmp{s};

    for (;;) {
        next_rt();
        next_cr();
        bool emit_rt = bool(rt);
        stop_iteration stop;
        if (rt && cr) {
            auto rt_pos = rt->position();
            auto cr_pos = position_in_partition_view::for_key(*cr_key);
            emit_rt = (cmp(rt_pos, cr_pos) < 0);
        }
        if (emit_rt) {
            stop = consume_rt(std::move(*std::exchange(rt, std::nullopt)));
        } else if (cr) {
            stop = consume_cr(std::move(*std::exchange(cr, std::nullopt)), std::move(*cr_key));
        } else {
            return accept_ordered_result{stop_iteration::yes, accept_ordered_cookie{}};
        }
        if (stop || (is_preemptible && need_preempt())) {
            return accept_ordered_result{stop, std::move(cookie)};
        }
    }
}

void mutation_partition_view::accept(const schema& s, partition_builder& visitor) const
{
    do_accept(s.get_column_mapping(), visitor);
}

future<> mutation_partition_view::accept_gently(const schema& s, mutation_partition_visitor& visitor) const {
    return do_accept_gently(s.get_column_mapping(), visitor);
}

future<> mutation_partition_view::accept_gently(const schema& s, async_mutation_partition_visitor& visitor) const {
    return do_accept_gently(s.get_column_mapping(), visitor);
}

void mutation_partition_view::accept(const column_mapping& cm, converting_mutation_partition_applier& visitor) const
{
    do_accept(cm, visitor);
}

future<> mutation_partition_view::accept_gently(const column_mapping& cm, converting_mutation_partition_applier& visitor) const {
    return do_accept_gently(cm, visitor);
}

void mutation_partition_view::accept(const column_mapping& cm, mutation_partition_view_virtual_visitor& visitor) const {
    do_accept(cm, visitor);
}

void mutation_partition_view::accept_ordered(const schema& s, mutation_partition_view_virtual_visitor& visitor) const {
    do_accept_ordered<false>(s, visitor, accept_ordered_cookie{});
}

future<> mutation_partition_view::accept_gently_ordered(const schema& s, mutation_partition_view_virtual_visitor& visitor) const {
    accept_ordered_result res;
    do {
        res = do_accept_ordered<true>(s, visitor, std::move(res.cookie));
        co_await coroutine::maybe_yield();
    } while (!res.stop);
}

bool mutation_partition_view::empty() const
{
    auto in = _in;
    auto mpv = ser::deserialize(in, std::type_identity<ser::mutation_partition_view>());
    return !tombstone(mpv.tomb()) && mpv.static_row().columns().empty() && mpv.range_tombstones().empty() && mpv.rows().empty();
}

std::optional<clustering_key> mutation_partition_view::last_row_key() const
{
    auto in = _in;
    auto mpv = ser::deserialize(in, std::type_identity<ser::mutation_partition_view>());
    auto rows = mpv.rows();
    if (rows.empty()) {
        return { };
    }
    auto it = rows.begin();
    auto next = it;
    while (++next != rows.end()) {
        it = next;
    }
    return (*it).key();
}

mutation_partition_view mutation_partition_view::from_view(ser::mutation_partition_view v)
{
    return { v.v };
}

clustering_row read_clustered_row(const schema& s, ser::clustering_row_view crv) {
    auto [key, marker, deleted_at, cells, shadowable_deleted_at] = crv.row().read_all();
    auto t = row_tombstone(deleted_at, shadowable_tombstone(shadowable_deleted_at));
    clustering_row result(std::move(key), std::move(t), read_row_marker(marker), row());
    row_cells_builder builder(result.cells(), s, column_kind::regular_column);
    read_and_visit_row(cells, s.get_column_mapping(), column_kind::regular_column, builder);
    builder.finish();
    return result;
}

static_row read_static_row(const schema& s, ser::static_row_view sr) {
    static_row result;
    row_cells_builder builder(result.cells(), s, column_kind::static_column);
    read_and_visit_row(sr.cells(), s.get_column_mapping(), column_kind::static_column, builder);
    builder.finish();
    return result;
}

mutation_fragment frozen_mutation_fragment::unfreeze(const schema& s, reader_permit permit)
{
    auto in = ser::as_input_stream(_bytes);
    auto view = ser::deserialize(in, std::type_identity<ser::mutation_fragment_view>());
    return seastar::visit(view.fragment(),
        [&] (ser::clustering_row_view crv) {
            return mutation_fragment(s, permit, read_clustered_row(s, crv));
        },
        [&] (ser::static_row_view sr) {
            return mutation_fragment(s, permit, read_static_row(s, sr));
        },
        [&] (ser::range_tombstone_view rt) {
            return mutation_fragment(s, permit, range_tombstone(rt));
        },
        [&] (ser::partition_start_view ps) {
            auto dkey = dht::decorate_key(s, ps.key());
            return mutation_fragment(s, permit, partition_start(std::move(dkey), ps.partition_tombstone()));
        },
        [&] (partition_end) {
            return mutation_fragment(s, permit, partition_end());
        },
        [] (ser::unknown_variant_type) -> mutation_fragment {
            throw std::runtime_error("Trying to deserialize unknown mutation fragment type");
        }
    );
}

mutation_fragment_v2 frozen_mutation_fragment_v2::unfreeze(const schema& s, reader_permit permit)
{
    auto in = ser::as_input_stream(_bytes);
    auto view = ser::deserialize(in, std::type_identity<ser::mutation_fragment_v2_view>());
    return seastar::visit(view.fragment(),
        [&] (ser::clustering_row_view crv) {
            return mutation_fragment_v2(s, permit, read_clustered_row(s, crv));
        },
        [&] (ser::static_row_view sr) {
            return mutation_fragment_v2(s, permit, read_static_row(s, sr));
        },
        [&] (ser::range_tombstone_change_view rtc) {
            auto pos = position_in_partition(partition_region::clustered, rtc.weight(), rtc.key());
            return mutation_fragment_v2(s, permit, range_tombstone_change(std::move(pos), rtc.tomb()));
        },
        [&] (ser::partition_start_view ps) {
            auto dkey = dht::decorate_key(s, ps.key());
            return mutation_fragment_v2(s, permit, partition_start(std::move(dkey), ps.partition_tombstone()));
        },
        [&] (partition_end) {
            return mutation_fragment_v2(s, permit, partition_end());
        },
        [] (ser::unknown_variant_type) -> mutation_fragment_v2 {
            throw std::runtime_error("Trying to deserialize unknown mutation fragment type");
        }
    );
}
