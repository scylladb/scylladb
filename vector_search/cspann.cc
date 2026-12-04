/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "vector_search/cspann.hh"
#include "cql3/query_processor.hh"
#include "cql3/untyped_result_set.hh"
#include "cql3/util.hh"
#include "db/schema_tables.hh"
#include "dht/i_partitioner.hh"
#include "exceptions/exceptions.hh"
#include "index/secondary_index_manager.hh"
#include "index/vector_index.hh"
#include "mutation/async_utils.hh"
#include "mutation/frozen_mutation.hh"
#include "mutation/mutation.hh"
#include "replica/database.hh"
#include "schema/schema_builder.hh"
#include "types/vector.hh"
#include "utils/log.hh"
#include <boost/algorithm/string/predicate.hpp>
#include <seastar/core/coroutine.hh>
#include <seastar/core/loop.hh>
#include <seastar/core/rwlock.hh>
#include <seastar/core/smp.hh>
#include <algorithm>
#include <set>
#include <bit>
#include <fmt/ranges.h>
#include <ranges>
#include <seastar/core/byteorder.hh>

namespace vector_search {

namespace {

logging::logger cslog("cspann");

constexpr int32_t leaf_level = 1;
constexpr int64_t meta_node = 0;
constexpr int64_t first_root = 1;
constexpr size_t max_partition_size = 128;
constexpr size_t build_beam = 8;
constexpr size_t default_search_beam = 128;
constexpr size_t insert_concurrency = 32;
constexpr size_t build_batch_size = 1024;
constexpr size_t build_page_size = 1000;
constexpr size_t read_concurrency = 16;
constexpr size_t ann_concurrency = 4;
constexpr size_t max_pending_writes = 1024;
const sstring tree_comment = "C-SPANN tree of a vector index";

sstring tree_table_name(const sstring& index_name) {
    return index_name + "_cspann";
}

schema_ptr make_tree_schema(const sstring& ks_name, const sstring& index_name) {
    return schema_builder(this_smp_shard_count(), ks_name, tree_table_name(index_name))
            .with_column("node", long_type, column_kind::partition_key)
            .with_column("child", bytes_type, column_kind::clustering_key)
            .with_column("level", int32_type, column_kind::static_column)
            .with_column("parent", long_type, column_kind::static_column)
            .with_column("centroid", bytes_type, column_kind::static_column)
            .with_column("root", long_type, column_kind::static_column)
            .with_column("next_node", long_type, column_kind::static_column)
            .with_column("code", bytes_type)
            .set_comment(tree_comment)
            .build();
}

bool has_tree(const replica::database& db, const sstring& ks_name, const sstring& index_name) {
    return db.has_schema(ks_name, tree_table_name(index_name)) && cspann::is_tree_table(*db.find_schema(ks_name, tree_table_name(index_name)));
}

bytes node_to_bytes(int64_t node) {
    bytes out(bytes::initialized_later{}, 8);
    write_be(reinterpret_cast<char*>(out.data()), node);
    return out;
}

int64_t node_from_bytes(bytes_view b) {
    return read_be<int64_t>(reinterpret_cast<const char*>(b.data()));
}

bytes leaf_child(const partition_key& pk, const clustering_key_prefix& ck) {
    auto pkb = to_bytes(pk.representation());
    auto ckb = to_bytes(ck.representation());
    bytes out(bytes::initialized_later{}, 4 + pkb.size() + ckb.size());
    write_be(reinterpret_cast<char*>(out.data()), uint32_t(pkb.size()));
    std::copy(pkb.begin(), pkb.end(), out.begin() + 4);
    std::copy(ckb.begin(), ckb.end(), out.begin() + 4 + pkb.size());
    return out;
}

struct leaf_child_keys {
    partition_key partition;
    clustering_key_prefix clustering;
};

leaf_child_keys keys_of_leaf_child(bytes_view b) {
    auto pk_size = read_be<uint32_t>(reinterpret_cast<const char*>(b.data()));
    return {partition_key::from_bytes(b.substr(4, pk_size)), clustering_key_prefix::from_bytes(b.substr(4 + pk_size))};
}

// A CQL vector<float, N> value: N big-endian floats.
std::optional<cspann::vector> decode_cql_vector(managed_bytes_view_opt value, size_t dims) {
    if (!value || value->size_bytes() != dims * 4) {
        return std::nullopt;
    }
    auto b = to_bytes(*value);
    cspann::vector v(dims);
    for (size_t i = 0; i < dims; ++i) {
        v[i] = std::bit_cast<float>(read_be<uint32_t>(reinterpret_cast<const char*>(b.data()) + i * 4));
    }
    return v;
}

size_t beam_at(size_t beam, int32_t level) {
    return std::max<size_t>(beam >> std::min<int32_t>(level - leaf_level, 63), 1);
}

struct partition {
    int32_t level;
    std::optional<int64_t> parent;
    cspann::vector centroid;
    std::vector<bytes> children;
    std::vector<cspann::code> codes;
};

struct candidate {
    float distance;
    const bytes* child;
};

} // namespace

bool cspann::is_tree_table(const schema& s) {
    return s.comment() == tree_comment;
}

struct cspann_service::index_info {
    sstring ks_name;
    sstring table_name;
    sstring name;
    sstring column;
    std::vector<sstring> partition_key_columns;
    std::vector<sstring> clustering_key_columns;
    size_t beam;
    bool cosine;
    cspann::quantizer quantizer;
    sstring tree;

    sstring key() const {
        return ks_name + "." + name;
    }

    sstring query(std::string_view statement) const {
        return sstring(fmt::format(fmt::runtime(statement), tree));
    }
};

struct cspann_service::writer {
    lw_shared_ptr<index_info> idx;
    rwlock lock;
    // 0 until read from the tree.
    int64_t next_node = 0;
    std::unordered_map<int64_t, size_t> sizes;
    std::set<int64_t> oversized;
    bool dropped = false;
};

namespace {

using index_info = cspann_service::index_info;
using writer = cspann_service::writer;

std::vector<lw_shared_ptr<index_info>> vector_indexes_of(const schema& s) {
    std::vector<lw_shared_ptr<index_info>> result;
    for (const auto& im : s.indices()) {
        if (!secondary_index::secondary_index_manager::is_custom_index<secondary_index::vector_index>(im)) {
            continue;
        }
        auto column = secondary_index::vector_index::get_target_column(im.options().at(cql3::statements::index_target::target_option_name));
        auto cdef = s.get_column_definition(to_bytes(column));
        auto vtype = cdef ? dynamic_cast<const vector_type_impl*>(cdef->type.get()) : nullptr;
        if (!vtype) {
            cslog.debug("index {}.{}: target column {} is not a vector", s.ks_name(), im.name(), column);
            continue;
        }
        auto similarity = im.options().contains("similarity_function") ? im.options().at("similarity_function") : sstring("cosine");
        if (boost::iequals(similarity, "dot_product")) {
            cslog.debug("index {}.{}: dot_product similarity is not supported", s.ks_name(), im.name());
            continue;
        }
        auto beam = im.options().contains("search_beam_width") ? std::stoul(im.options().at("search_beam_width")) : default_search_beam;
        std::vector<sstring> pk_columns;
        for (const auto& c : s.partition_key_columns()) {
            pk_columns.push_back(c.name_as_cql_string());
        }
        std::vector<sstring> ck_columns;
        for (const auto& c : s.clustering_key_columns()) {
            ck_columns.push_back(c.name_as_cql_string());
        }
        auto tree = seastar::format("{}.{}", cql3::util::maybe_quote(s.ks_name()), cql3::util::maybe_quote(tree_table_name(im.name())));
        result.push_back(make_lw_shared<index_info>(index_info{s.ks_name(), s.cf_name(), im.name(), column, std::move(pk_columns), std::move(ck_columns), beam,
                !boost::iequals(similarity, "euclidean"), cspann::quantizer(vtype->get_dimension(), !boost::iequals(similarity, "euclidean")),
                std::move(tree)}));
    }
    return result;
}

bool has_index_named(const std::vector<lw_shared_ptr<index_info>>& indexes, const sstring& name) {
    return std::ranges::any_of(indexes, [&](const auto& idx) {
        return idx->name == name;
    });
}

/// Reads and writes the tree of one index through internal CQL queries.
class tree {
    cql3::query_processor& _qp;
    const index_info& _idx;

    future<::shared_ptr<cql3::untyped_result_set>> execute(std::string_view statement, query_data_vector values) {
        return _qp.execute_internal(_idx.query(statement), db::consistency_level::ONE, values, cql3::query_processor::cache_internal::no);
    }

public:
    tree(cql3::query_processor& qp, const index_info& idx)
        : _qp(qp)
        , _idx(idx) {
    }

    future<std::optional<int64_t>> root() {
        auto rs = co_await execute("SELECT root FROM {} WHERE node = ? LIMIT 1", {meta_node});
        if (rs->empty() || !rs->front().has("root")) {
            co_return std::nullopt;
        }
        co_return rs->front().get_as<int64_t>("root");
    }

    future<std::optional<int64_t>> next_node() {
        auto rs = co_await execute("SELECT next_node FROM {} WHERE node = ? LIMIT 1", {meta_node});
        if (rs->empty() || !rs->front().has("next_node")) {
            co_return std::nullopt;
        }
        co_return rs->front().get_as<int64_t>("next_node");
    }

    future<> set_root(int64_t root) {
        co_await execute("UPDATE {} SET root = ? WHERE node = ?", {root, meta_node});
    }

    future<> set_next_node(int64_t next) {
        co_await execute("UPDATE {} SET next_node = ? WHERE node = ?", {next, meta_node});
    }

    future<std::optional<partition>> read(int64_t node) {
        auto rs = co_await execute("SELECT level, parent, centroid, child, code FROM {} WHERE node = ?", {node});
        if (rs->empty() || !rs->front().has("level")) {
            co_return std::nullopt;
        }
        const auto& first = rs->front();
        auto p = partition{.level = first.get_as<int32_t>("level"),
                .parent = first.get_opt<int64_t>("parent"),
                .centroid = cspann::vector_from_bytes(first.get_blob_unfragmented("centroid"))};
        for (const auto& row : *rs) {
            if (row.has("child")) {
                p.children.push_back(row.get_blob_unfragmented("child"));
                p.codes.push_back(cspann::code_from_bytes(row.get_blob_unfragmented("code")));
            }
        }
        co_return p;
    }

    future<std::vector<partition>> read_all(std::vector<int64_t> nodes) {
        std::vector<std::optional<partition>> read_partitions(nodes.size());
        co_await max_concurrent_for_each(std::views::iota(size_t(0), nodes.size()), read_concurrency, [&](size_t i) -> future<> {
            read_partitions[i] = co_await read(nodes[i]);
        });
        std::vector<partition> result;
        for (auto& p : read_partitions) {
            if (p) {
                result.push_back(std::move(*p));
            }
        }
        co_return result;
    }

    future<std::optional<cspann::vector>> centroid(int64_t node) {
        auto rs = co_await execute("SELECT centroid FROM {} WHERE node = ? LIMIT 1", {node});
        if (rs->empty() || !rs->front().has("centroid")) {
            co_return std::nullopt;
        }
        co_return cspann::vector_from_bytes(rs->front().get_blob_unfragmented("centroid"));
    }

    future<> create(int64_t node, int32_t level, std::optional<int64_t> parent, cspann::vector centroid) {
        auto parent_value = parent ? data_value(*parent) : data_value::make_null(long_type);
        co_await execute("INSERT INTO {} (node, level, parent, centroid) VALUES (?, ?, ?, ?)",
                {node, data_value(level), parent_value, data_value(cspann::vector_to_bytes(centroid))});
    }

    future<> set_parent(int64_t node, int64_t parent) {
        co_await execute("UPDATE {} SET parent = ? WHERE node = ?", {parent, node});
    }

    future<> add(int64_t node, bytes child, cspann::code code) {
        co_await execute("INSERT INTO {} (node, child, code) VALUES (?, ?, ?)", {node, data_value(std::move(child)), data_value(cspann::code_to_bytes(code))});
    }

    future<> remove(int64_t node, bytes child) {
        co_await execute("DELETE FROM {} WHERE node = ? AND child = ?", {node, data_value(std::move(child))});
    }

    future<> remove(int64_t node) {
        co_await execute("DELETE FROM {} WHERE node = ?", {node});
    }

    /// All children of the given partitions, nearest to `query` first by the estimated distance.
    std::vector<candidate> candidates(const std::vector<partition>& partitions, const cspann::vector& query) {
        std::vector<candidate> result;
        for (const auto& p : partitions) {
            auto estimates = _idx.quantizer.estimate_all(p.centroid, query, p.codes);
            for (size_t i = 0; i < estimates.size(); ++i) {
                result.push_back(candidate{estimates[i].distance, &p.children[i]});
            }
        }
        std::ranges::sort(result, {}, &candidate::distance);
        return result;
    }

    std::vector<int64_t> best_children(const std::vector<partition>& partitions, const cspann::vector& query, size_t count) {
        std::vector<int64_t> result;
        for (const auto& c : candidates(partitions, query)) {
            auto node = node_from_bytes(*c.child);
            if (std::ranges::find(result, node) == result.end()) {
                result.push_back(node);
            }
            if (result.size() == count) {
                break;
            }
        }
        return result;
    }

    /// The partitions of the lowest level reached when descending with `beam`.
    future<std::vector<partition>> descend(cspann::vector query, size_t beam, int32_t to_level) {
        auto root_node = co_await root();
        if (!root_node) {
            co_return std::vector<partition>{};
        }
        auto root_partition = co_await read(*root_node);
        if (!root_partition) {
            co_return std::vector<partition>{};
        }
        auto level = root_partition->level;
        std::vector<partition> partitions;
        partitions.push_back(std::move(*root_partition));
        while (level > to_level) {
            partitions = co_await read_all(best_children(partitions, query, beam_at(beam, level - 1)));
            --level;
        }
        co_return partitions;
    }

    /// Reads the indexed vector of a base table row, in the tree space.
    future<std::optional<cspann::vector>> base_vector(schema_ptr s, bytes child) {
        auto [pk, ck] = keys_of_leaf_child(child);
        query_data_vector values;
        auto where = std::vector<sstring>{};
        auto pk_values = pk.explode(*s);
        for (size_t i = 0; i < pk_values.size(); ++i) {
            where.push_back(seastar::format("{} = ?", _idx.partition_key_columns[i]));
            values.push_back(s->partition_key_columns()[i].type->deserialize(pk_values[i]));
        }
        auto ck_values = ck.explode(*s);
        for (size_t i = 0; i < ck_values.size(); ++i) {
            where.push_back(seastar::format("{} = ?", _idx.clustering_key_columns[i]));
            values.push_back(s->clustering_key_columns()[i].type->deserialize(ck_values[i]));
        }
        auto query = seastar::format("SELECT {} FROM {}.{} WHERE {}", cql3::util::maybe_quote(_idx.column), cql3::util::maybe_quote(_idx.ks_name),
                cql3::util::maybe_quote(_idx.table_name), fmt::join(where, " AND "));
        auto rs = co_await _qp.execute_internal(query, db::consistency_level::ONE, values, cql3::query_processor::cache_internal::no);
        if (rs->empty()) {
            co_return std::nullopt;
        }
        auto v = decode_cql_vector(rs->front().get_view_opt(_idx.column), _idx.quantizer.dims());
        if (!v) {
            co_return std::nullopt;
        }
        co_return _idx.quantizer.to_tree_space(*v);
    }
};

/// The leaf for a new vector: the leaf with the nearest centroid among the leaves found with the build beam.
struct leaf_partition {
    int64_t node;
    cspann::vector centroid;
};

future<leaf_partition> find_leaf(tree t, cspann::vector v) {
    auto parents = co_await t.descend(v, build_beam, leaf_level + 1);
    if (parents.empty()) {
        throw std::runtime_error("cspann: missing root partition");
    }
    if (parents.front().level == leaf_level) {
        auto root_node = co_await t.root();
        co_return leaf_partition{*root_node, std::move(parents.front().centroid)};
    }
    auto leaves = t.best_children(parents, v, build_beam);
    std::optional<leaf_partition> best;
    float best_distance = 0.0f;
    for (auto leaf : leaves) {
        auto centroid = co_await t.centroid(leaf);
        if (!centroid) {
            continue;
        }
        auto distance = cspann::l2_squared(v, *centroid);
        if (!best || distance < best_distance) {
            best = leaf_partition{leaf, std::move(*centroid)};
            best_distance = distance;
        }
    }
    if (!best) {
        throw std::runtime_error("cspann: no leaf partition found");
    }
    co_return std::move(*best);
}

future<> insert(cql3::query_processor& qp, lw_shared_ptr<writer> w, bytes child, cspann::vector v) {
    auto holder = co_await w->lock.hold_read_lock();
    if (w->dropped) {
        co_return;
    }
    auto t = tree(qp, *w->idx);
    auto [leaf, centroid] = co_await find_leaf(t, v);
    co_await t.add(leaf, std::move(child), w->idx->quantizer.encode(centroid, v));
    auto it = w->sizes.find(leaf);
    if (it == w->sizes.end()) {
        auto p = co_await t.read(leaf);
        it = w->sizes.emplace(leaf, p ? p->children.size() : 0).first;
    } else {
        ++it->second;
    }
    if (it->second > max_partition_size) {
        w->oversized.insert(leaf);
    }
}

future<> split(cql3::query_processor& qp, replica::database& db, lw_shared_ptr<writer> w, int64_t node) {
    auto t = tree(qp, *w->idx);
    auto p = co_await t.read(node);
    if (!p) {
        co_return;
    }

    std::vector<std::optional<cspann::vector>> full(p->children.size());
    auto base_schema = db.find_schema(w->idx->ks_name, w->idx->table_name);
    co_await max_concurrent_for_each(std::views::iota(size_t(0), p->children.size()), insert_concurrency, [&](size_t i) -> future<> {
        full[i] = p->level == leaf_level ? co_await t.base_vector(base_schema, p->children[i]) : co_await t.centroid(node_from_bytes(p->children[i]));
    });
    if (p->level == leaf_level && std::ranges::any_of(full, [](const auto& v) { return !v; })) {
        cslog.debug("{}: not splitting partition {}, a base row of its entries is missing", w->idx->key(), node);
        co_return;
    }
    std::vector<size_t> live;
    for (size_t i = 0; i < full.size(); ++i) {
        if (full[i]) {
            live.push_back(i);
        } else {
            co_await t.remove(node, p->children[i]);
        }
    }
    if (live.size() <= max_partition_size) {
        w->sizes[node] = live.size();
        co_return;
    }

    std::vector<cspann::vector> vectors;
    for (auto i : live) {
        vectors.push_back(std::move(*full[i]));
    }
    auto halves = cspann::split(vectors);
    if (w->next_node == 0) {
        auto next = co_await t.next_node();
        if (!next) {
            throw std::runtime_error("cspann: missing tree metadata");
        }
        w->next_node = *next;
    }
    auto left = w->next_node++;
    auto right = w->next_node++;
    auto parent = p->parent ? *p->parent : w->next_node++;
    co_await t.set_next_node(w->next_node);

    size_t right_count = std::ranges::count(halves.is_right, true);
    co_await t.create(left, p->level, parent, halves.left);
    co_await t.create(right, p->level, parent, halves.right);
    co_await max_concurrent_for_each(std::views::iota(size_t(0), live.size()), insert_concurrency, [&](size_t i) -> future<> {
        auto side = halves.is_right[i] ? right : left;
        const auto& centroid = halves.is_right[i] ? halves.right : halves.left;
        auto child = p->children[live[i]];
        co_await t.add(side, child, w->idx->quantizer.encode(centroid, vectors[i]));
        if (p->level > leaf_level) {
            co_await t.set_parent(node_from_bytes(child), side);
        }
    });

    if (p->parent) {
        auto parent_centroid = co_await t.centroid(parent);
        if (!parent_centroid) {
            throw std::runtime_error(seastar::format("cspann: missing parent partition {}", parent));
        }
        co_await t.add(parent, node_to_bytes(left), w->idx->quantizer.encode(*parent_centroid, halves.left));
        co_await t.add(parent, node_to_bytes(right), w->idx->quantizer.encode(*parent_centroid, halves.right));
        co_await t.remove(parent, node_to_bytes(node));
        auto it = w->sizes.find(parent);
        if (it == w->sizes.end()) {
            auto parent_partition = co_await t.read(parent);
            it = w->sizes.emplace(parent, parent_partition ? parent_partition->children.size() : 0).first;
        } else {
            ++it->second;
        }
        if (it->second > max_partition_size) {
            w->oversized.insert(parent);
        }
    } else {
        auto left_weight = float(live.size() - right_count) / float(live.size());
        cspann::vector centroid(halves.left.size());
        for (size_t i = 0; i < centroid.size(); ++i) {
            centroid[i] = halves.left[i] * left_weight + halves.right[i] * (1.0f - left_weight);
        }
        co_await t.create(parent, p->level + 1, std::nullopt, centroid);
        co_await t.add(parent, node_to_bytes(left), w->idx->quantizer.encode(centroid, halves.left));
        co_await t.add(parent, node_to_bytes(right), w->idx->quantizer.encode(centroid, halves.right));
        co_await t.set_root(parent);
        w->sizes[parent] = 2;
    }

    co_await t.remove(node);
    w->sizes.erase(node);
    w->sizes[left] = live.size() - right_count;
    w->sizes[right] = right_count;
    if (live.size() - right_count > max_partition_size) {
        w->oversized.insert(left);
    }
    if (right_count > max_partition_size) {
        w->oversized.insert(right);
    }
    cslog.debug("{}: split partition {} into {} and {}", w->idx->key(), node, left, right);
}

future<> split_oversized(cql3::query_processor& qp, replica::database& db, lw_shared_ptr<writer> w) {
    auto holder = co_await w->lock.hold_write_lock();
    while (!w->oversized.empty() && !w->dropped) {
        auto node = *w->oversized.begin();
        w->oversized.erase(w->oversized.begin());
        try {
            co_await split(qp, db, w, node);
        } catch (...) {
            cslog.warn("{}: failed to split partition {}: {}", w->idx->key(), node, std::current_exception());
        }
    }
}

} // namespace

cspann_service::cspann_service(cql3::query_processor& qp, replica::database& db, service::migration_notifier& mn, vector_store_client& vsc)
    : _qp(qp)
    , _db(db)
    , _mn(mn)
    , _ann_semaphore(ann_concurrency)
    , _vsc(vsc)
    , _write_semaphore(max_pending_writes) {
}

cspann_service::~cspann_service() = default;

future<> cspann_service::start() {
    _db.get_tables_metadata().for_each_table([this](table_id, lw_shared_ptr<replica::table> t) {
        refresh_indexes(*t->schema(), false);
    });
    _mn.register_listener(this);
    _db.data_listeners().install(this);
    co_return;
}

future<> cspann_service::stop() {
    _db.data_listeners().uninstall(this);
    co_await _mn.unregister_listener(this);
    for (auto& [_, w] : _writers) {
        w->dropped = true;
    }
    co_await _gate.close();
}

void cspann_service::refresh_indexes(const schema& s, bool start_builds) {
    auto indexes = vector_indexes_of(s);
    std::erase_if(indexes, [this](const auto& idx) {
        return !has_tree(_db, idx->ks_name, idx->name);
    });
    if (start_builds && this_shard_id() == 0) {
        auto old = _indexes.find(s.id());
        for (const auto& idx : indexes) {
            if ((old == _indexes.end() || !has_index_named(old->second, idx->name)) && _vsc.is_disabled()) {
                (void)with_gate(_gate, [this, idx] {
                    return build(idx);
                });
            }
        }
        if (old != _indexes.end()) {
            for (const auto& idx : old->second) {
                if (!has_index_named(indexes, idx->name)) {
                    if (auto w = _writers.find(idx->key()); w != _writers.end()) {
                        w->second->dropped = true;
                        _writers.erase(w);
                    }
                }
            }
        }
    }
    if (indexes.empty()) {
        _indexes.erase(s.id());
    } else {
        _indexes[s.id()] = std::move(indexes);
    }
}

lw_shared_ptr<cspann_service::index_info> cspann_service::find_index(const sstring& key) const {
    for (const auto& [_, indexes] : _indexes) {
        for (const auto& idx : indexes) {
            if (idx->key() == key) {
                return idx;
            }
        }
    }
    return nullptr;
}

bool cspann_service::serves(const schema& s, const sstring& index_name) const {
    return find_index(s.ks_name() + "." + index_name) != nullptr;
}

future<> cspann_service::build(lw_shared_ptr<index_info> idx) {
    auto w = make_lw_shared<writer>();
    w->idx = idx;
    w->next_node = first_root + 1;
    _writers[idx->key()] = w;
    auto t = tree(_qp, *idx);
    try {
        co_await t.create(first_root, leaf_level, std::nullopt, cspann::vector(idx->quantizer.dims(), 0.0f));
        co_await t.set_next_node(w->next_node);
        co_await t.set_root(first_root);
        w->sizes[first_root] = 0;

        cslog.info("{}: building", idx->key());
        auto columns = idx->partition_key_columns;
        columns.insert(columns.end(), idx->clustering_key_columns.begin(), idx->clustering_key_columns.end());
        columns.push_back(cql3::util::maybe_quote(idx->column));
        auto scan = seastar::format("SELECT {} FROM {}.{} WHERE token({})", fmt::join(columns, ", "), cql3::util::maybe_quote(idx->ks_name),
                cql3::util::maybe_quote(idx->table_name), fmt::join(idx->partition_key_columns, ", "));
        auto scan_page = seastar::format("{} > ? LIMIT {}", scan, build_page_size);
        auto scan_token = seastar::format("{} = ?", scan);
        auto s = _db.find_schema(idx->ks_name, idx->table_name);

        auto partition_key_of = [&](const cql3::untyped_result_set_row& row) {
            std::vector<bytes> pk;
            for (const auto& c : s->partition_key_columns()) {
                pk.push_back(row.get_blob_unfragmented(c.name_as_text()));
            }
            return partition_key::from_exploded(pk);
        };
        auto token_of = [&](const cql3::untyped_result_set_row& row) {
            return dht::token::to_int64(dht::get_token(*s, partition_key_of(row)));
        };
        struct indexed_row {
            bytes child;
            cspann::vector v;
        };
        std::vector<indexed_row> batch;
        size_t count = 0;
        auto flush = [&]() -> future<> {
            co_await max_concurrent_for_each(batch, insert_concurrency, [&](auto& item) {
                return insert(_qp, w, std::move(item.child), std::move(item.v));
            });
            count += batch.size();
            batch.clear();
            co_await split_oversized(_qp, _db, w);
        };
        auto add = [&](const cql3::untyped_result_set_row& row) -> future<> {
            auto v = decode_cql_vector(row.get_view_opt(idx->column), idx->quantizer.dims());
            if (!v) {
                return make_ready_future<>();
            }
            std::vector<bytes> ck;
            for (const auto& c : s->clustering_key_columns()) {
                ck.push_back(row.get_blob_unfragmented(c.name_as_text()));
            }
            batch.emplace_back(leaf_child(partition_key_of(row), clustering_key_prefix::from_exploded(ck)), idx->quantizer.to_tree_space(*v));
            return batch.size() >= build_batch_size ? flush() : make_ready_future<>();
        };
        // A full page can end inside a partition, so the rows of its last token are read by token.
        auto after = std::numeric_limits<int64_t>::min();
        while (!w->dropped) {
            auto page = co_await _qp.execute_internal(scan_page, db::consistency_level::ONE, {after}, cql3::query_processor::cache_internal::no);
            if (page->size() < build_page_size) {
                for (const auto& row : *page) {
                    co_await add(row);
                }
                break;
            }
            after = token_of(page->back());
            for (const auto& row : *page) {
                if (token_of(row) == after) {
                    break;
                }
                co_await add(row);
            }
            auto last = co_await _qp.execute_internal(scan_token, db::consistency_level::ONE, {after}, cql3::query_processor::cache_internal::no);
            for (const auto& row : *last) {
                co_await add(row);
            }
        }
        if (w->dropped) {
            cslog.info("{}: build stopped after {} rows", idx->key(), count);
        } else {
            co_await flush();
            cslog.info("{}: built from {} rows", idx->key(), count);
        }
    } catch (...) {
        cslog.warn("{}: failed to build: {}", idx->key(), std::current_exception());
    }
}

future<> cspann_service::insert_from_write(sstring writer_key, bytes child, cspann::vector v) {
    auto it = _writers.find(writer_key);
    if (it == _writers.end()) {
        auto idx = find_index(writer_key);
        if (!idx) {
            cslog.debug("{}: index is not served, skipping a write", writer_key);
            co_return;
        }
        auto w = make_lw_shared<writer>();
        w->idx = std::move(idx);
        it = _writers.emplace(writer_key, std::move(w)).first;
    }
    auto w = it->second;
    if (v.size() != w->idx->quantizer.dims()) {
        cslog.debug("{}: skipping a write with {} dimensions, the index has {}", writer_key, v.size(), w->idx->quantizer.dims());
        co_return;
    }
    try {
        co_await insert(_qp, w, std::move(child), w->idx->quantizer.to_tree_space(v));
        if (!w->oversized.empty()) {
            co_await split_oversized(_qp, _db, w);
        }
    } catch (...) {
        cslog.warn("{}: failed to insert: {}", writer_key, std::current_exception());
    }
}

void cspann_service::on_write(const schema_ptr& s, const frozen_mutation& fm) {
    auto it = _indexes.find(s->id());
    if (it == _indexes.end() || !_vsc.is_disabled()) {
        return;
    }
    auto units = try_get_units(_write_semaphore, 1);
    if (!units) {
        static thread_local logger::rate_limit rate_limit(std::chrono::seconds(30));
        for (const auto& idx : it->second) {
            cslog.log(log_level::warn, rate_limit, "{}: index write queue is full, row not indexed", idx->key());
        }
        return;
    }
    (void)with_gate(_gate, [&] {
        return insert_from_mutation(s, fm, it->second, std::move(*units));
    });
}

future<> cspann_service::insert_from_mutation(
        schema_ptr s, frozen_mutation fm, std::vector<lw_shared_ptr<index_info>> indexes, semaphore_units<> units) {
    auto m = co_await unfreeze_gently(fm, s);
    for (const auto& idx : indexes) {
        auto cdef = s->get_column_definition(to_bytes(idx->column));
        if (!cdef) {
            continue;
        }
        for (const auto& re : m.partition().clustered_rows()) {
            auto cell = re.row().cells().find_cell(cdef->id);
            if (!cell) {
                continue;
            }
            auto ac = cell->as_atomic_cell(*cdef);
            if (!ac.is_live()) {
                continue;
            }
            auto v = decode_cql_vector(ac.value(), idx->quantizer.dims());
            if (!v) {
                continue;
            }
            co_await container().invoke_on(0, [key = idx->key(), child = leaf_child(m.key(), re.key()), v = std::move(*v)](cspann_service& c) mutable {
                return c.insert_from_write(std::move(key), std::move(child), std::move(v));
            });
        }
    }
}

void cspann_service::on_before_update_column_family(
        const schema& new_schema, const schema& old_schema, utils::chunked_vector<mutation>& mutations, api::timestamp_type ts) {
    auto new_indexes = vector_indexes_of(new_schema);
    auto old_indexes = vector_indexes_of(old_schema);
    auto ksm = _db.find_keyspace(new_schema.ks_name()).metadata();
    for (const auto& idx : new_indexes) {
        if (has_index_named(old_indexes, idx->name) || !_vsc.is_disabled()) {
            continue;
        }
        if (_db.has_schema(idx->ks_name, tree_table_name(idx->name))) {
            throw exceptions::invalid_request_exception(seastar::format("Cannot create the C-SPANN tree of index {}.{} because a table of name {}.{} already exists",
                    idx->ks_name, idx->name, idx->ks_name, tree_table_name(idx->name)));
        }
        auto tree_schema = make_tree_schema(idx->ks_name, idx->name);
        auto muts = db::schema_tables::make_create_table_mutations(tree_schema, ts);
        mutations.insert(mutations.end(), std::make_move_iterator(muts.begin()), std::make_move_iterator(muts.end()));
        _db.get_notifier().before_create_column_family_in_notification(*ksm, *tree_schema, mutations, ts);
    }
    for (const auto& idx : old_indexes) {
        if (has_index_named(new_indexes, idx->name) || !has_tree(_db, idx->ks_name, idx->name)) {
            continue;
        }
        auto tree_schema = _db.find_schema(idx->ks_name, tree_table_name(idx->name));
        auto muts = db::schema_tables::make_drop_table_mutations(_db.find_keyspace(idx->ks_name).metadata(), tree_schema, ts);
        mutations.insert(mutations.end(), std::make_move_iterator(muts.begin()), std::make_move_iterator(muts.end()));
        _db.get_notifier().before_drop_column_family_in_notification(*tree_schema, mutations, ts);
    }
}

void cspann_service::on_before_drop_column_family(const schema& s, utils::chunked_vector<mutation>& mutations, api::timestamp_type ts) {
    for (const auto& idx : vector_indexes_of(s)) {
        if (!has_tree(_db, idx->ks_name, idx->name)) {
            continue;
        }
        auto tree_schema = _db.find_schema(idx->ks_name, tree_table_name(idx->name));
        auto muts = db::schema_tables::make_drop_table_mutations(_db.find_keyspace(idx->ks_name).metadata(), tree_schema, ts);
        mutations.insert(mutations.end(), std::make_move_iterator(muts.begin()), std::make_move_iterator(muts.end()));
        _db.get_notifier().before_drop_column_family_in_notification(*tree_schema, mutations, ts);
    }
}

void cspann_service::on_update_column_family(const sstring& ks_name, const sstring& cf_name, bool) {
    if (_db.has_schema(ks_name, cf_name)) {
        refresh_indexes(*_db.find_schema(ks_name, cf_name), true);
    }
}

void cspann_service::on_drop_column_family(const sstring& ks_name, const sstring& cf_name) {
    for (auto it = _indexes.begin(); it != _indexes.end();) {
        if (it->second.front()->ks_name == ks_name && it->second.front()->table_name == cf_name) {
            for (const auto& idx : it->second) {
                if (auto w = _writers.find(idx->key()); w != _writers.end()) {
                    w->second->dropped = true;
                    _writers.erase(w);
                }
            }
            it = _indexes.erase(it);
        } else {
            ++it;
        }
    }
}

future<std::expected<vector_store_client::primary_keys, vector_store_client::ann_error>> cspann_service::ann(
        schema_ptr schema, sstring index_name, std::vector<float> query, size_t limit, rjson::value filter, abort_source& as) {
    auto error = [](sstring message) {
        return std::unexpected{vector_store_client::ann_error{service_error{http::reply::status_type::bad_request, std::move(message)}}};
    };
    auto restrictions = filter.IsObject() ? rjson::find(filter, "restrictions") : nullptr;
    if (!filter.IsObject() || (restrictions && (!restrictions->IsArray() || !restrictions->Empty()))) {
        co_return error("cspann: filtering is not supported");
    }
    auto idx = find_index(schema->ks_name() + "." + index_name);
    if (!idx) {
        co_return error(seastar::format("cspann: index {} is not served", index_name));
    }
    if (query.size() != idx->quantizer.dims()) {
        co_return error(seastar::format("cspann: query has {} dimensions, index has {}", query.size(), idx->quantizer.dims()));
    }

    auto units = co_await get_units(_ann_semaphore, 1, as);
    auto t = tree(_qp, *idx);
    auto q = idx->quantizer.to_tree_space(query);
    auto leaves = co_await t.descend(q, idx->beam, leaf_level);
    vector_store_client::primary_keys result;
    std::set<bytes_view> seen;
    for (const auto& c : t.candidates(leaves, q)) {
        if (result.size() == limit) {
            break;
        }
        if (!seen.insert(*c.child).second) {
            continue;
        }
        auto [pk, ck] = keys_of_leaf_child(*c.child);
        // Similarity as the vector store reports it, from the squared L2 distance in the tree space.
        auto similarity = idx->cosine ? std::clamp(1.0f - c.distance / 4.0f, 0.0f, 1.0f) : 1.0f / (1.0f + c.distance);
        result.push_back(primary_key{dht::decorate_key(*schema, pk), std::move(ck), similarity, {}});
    }
    co_return result;
}

} // namespace vector_search
