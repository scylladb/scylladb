/*
 * Copyright (C) 2023-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <algorithm>

#include <boost/algorithm/string.hpp>
#include <boost/lexical_cast.hpp>
#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/coroutine/parallel_for_each.hh>
#include <seastar/json/json_elements.hh>
#include <seastar/core/reactor.hh>

#include "auth/authenticated_user.hh"
#include "cdc/generation_service.hh"
#include "cdc/log.hh"
#include "cdc/metadata.hh"
#include "db/config.hh"
#include "db/system_keyspace.hh"
#include "db/virtual_table.hh"
#include "index/secondary_index_manager.hh"
#include "partition_slice_builder.hh"
#include "db/virtual_tables.hh"
#include "db/size_estimates_virtual_reader.hh"
#include "db/view/build_progress_virtual_reader.hh"
#include "index/built_indexes_virtual_reader.hh"
#include "keys/keys.hh"
#include "gms/feature_service.hh"
#include "gms/gossiper.hh"
#include "mutation/frozen_mutation.hh"
#include "transport/protocol_server.hh"
#include "release.hh"
#include "replica/database.hh"
#include "schema/schema_builder.hh"
#include "service/raft/raft_group_registry.hh"
#include "service/storage_service.hh"
#include "service/tablet_allocator.hh"
#include "sstables/sstables.hh"
#include "locator/load_sketch.hh"
#include "types/list.hh"
#include "types/map.hh"
#include "types/types.hh"
#include "utils/build_id.hh"
#include "utils/error_injection.hh"
#include "utils/log.hh"
#include "utils/sequential_producer.hh"
#include "utils/stall_free.hh"
#include "replica/exceptions.hh"
#include "service/paxos/paxos_state.hh"
#include "idl/storage_proxy.dist.hh"
#include "vector_search/vector_store_client.hh"

using namespace locator;

namespace db {

namespace {

logging::logger vtlog("virtual_tables");

class cluster_status_table : public memtable_filling_virtual_table {
private:
    sharded<service::storage_service>& _dist_ss;
    sharded<gms::gossiper>& _dist_gossiper;

public:
    cluster_status_table(sharded<service::storage_service>& ss, sharded<gms::gossiper>& g)
            : memtable_filling_virtual_table(build_schema())
            , _dist_ss(ss), _dist_gossiper(g) {}

    static schema_ptr build_schema() {
        auto id = generate_legacy_id(system_keyspace::NAME, "cluster_status");
        return schema_builder(this_smp_shard_count(), system_keyspace::NAME, "cluster_status", std::make_optional(id))
            .with_column("peer", inet_addr_type, column_kind::partition_key)
            .with_column("dc", utf8_type)
            .with_column("rack", utf8_type)
            .with_column("up", boolean_type)
            .with_column("draining", boolean_type)
            .with_column("excluded", boolean_type)
            .with_column("status", utf8_type)
            .with_column("load", utf8_type)
            .with_column("tokens", int32_type)
            .with_column("owns", float_type)
            .with_column("host_id", uuid_type)
            .with_hash_version()
            .build();
    }

    future<> execute(std::function<void(mutation)> mutation_sink) override {
        auto muts = co_await _dist_ss.invoke_on(0, [this] (service::storage_service& ss) -> future<utils::chunked_vector<frozen_mutation>> {
            auto& gossiper = _dist_gossiper.local();
            auto ownership = co_await ss.get_ownership();
            const locator::token_metadata& tm = ss.get_token_metadata();

            utils::chunked_vector<frozen_mutation> muts;
            muts.reserve(gossiper.num_endpoints());

            gossiper.for_each_endpoint_state([&] (const gms::endpoint_state& eps) {
                static thread_local auto s = build_schema();
                auto endpoint = eps.get_host_id();
                mutation m(s, partition_key::from_single_value(*s, data_value(eps.get_ip()).serialize_nonnull()));
                row& cr = m.partition().clustered_row(*schema(), clustering_key::make_empty()).cells();

                auto hostid = eps.get_host_id();

                set_cell(cr, "up", gossiper.is_alive(hostid));
                if (gossiper.is_shutdown(endpoint)) {
                    set_cell(cr, "status", "shutdown");
                } else {
                    set_cell(cr, "status", boost::to_upper_copy<std::string>(fmt::format("{}", ss.get_node_state(hostid))));
                }
                set_cell(cr, "load", gossiper.get_application_state_value(endpoint, gms::application_state::LOAD));

                set_cell(cr, "host_id", hostid.uuid());

                if (tm.get_topology().has_node(hostid)) {
                    // Not all entries in gossiper are present in the topology
                    auto& node = tm.get_topology().get_node(hostid);
                    sstring dc = node.dc_rack().dc;
                    sstring rack = node.dc_rack().rack;
                    set_cell(cr, "dc", dc);
                    set_cell(cr, "rack", rack);
                    set_cell(cr, "draining", node.is_draining());
                    set_cell(cr, "excluded", node.is_excluded());
                }

                if (ownership.contains(eps.get_ip())) {
                    set_cell(cr, "owns", ownership[eps.get_ip()]);
                }

                set_cell(cr, "tokens", int32_t(tm.get_tokens(hostid).size()));

                muts.push_back(freeze(std::move(m)));
            });

            co_return muts;
        });

        for (auto& m : muts) {
            mutation_sink(m.unfreeze(schema()));
        }
    }
};

class custom_indexes_table : public memtable_filling_virtual_table {
private:
    replica::database& _db;
    sharded<vector_search::vector_store_client>& _vsc;

    // Description of a single external custom index (vector or fulltext)
    // discovered in the local schema.
    struct custom_index_desc {
        sstring keyspace_name;
        sstring index_name;
        sstring index_type;
        // The index options as stored in the schema.
        std::map<sstring, sstring> options;
    };

public:
    custom_indexes_table(replica::database& db, sharded<vector_search::vector_store_client>& vsc)
            : memtable_filling_virtual_table(build_schema())
            , _db(db), _vsc(vsc) {
        // The data is per external-service node (not per shard) and is
        // produced on a single shard only (see the with_sharder(1, 0) below),
        // so let the base class filter foreign-shard partitions.
        _shard_aware = false;
    }

    static schema_ptr build_schema() {
        auto id = generate_legacy_id(system_keyspace::NAME, "custom_indexes");
        return schema_builder(1, system_keyspace::NAME, "custom_indexes", std::make_optional(id))
            .with_column("keyspace_name", utf8_type, column_kind::partition_key)
            .with_column("index_name", utf8_type, column_kind::clustering_key)
            .with_column("address", utf8_type, column_kind::clustering_key)
            .with_column("port", int32_type, column_kind::clustering_key)
            .with_column("host", utf8_type)
            .with_column("role", utf8_type)
            .with_column("index_type", utf8_type)
            .with_column("node_status", utf8_type)
            .with_column("index_state", utf8_type)
            .with_column("build_progress", float_type)
            .with_column("size", long_type)
            .with_column("options", map_type_impl::get_instance(utf8_type, utf8_type, false))
            .with_sharder(1, 0) // shard0-only: queries one set of external-service nodes per read
            .set_comment("Per-node status of external custom indexes (vector and fulltext)")
            .with_hash_version()
            .build();
    }

    // Collect all external custom indexes (vector, fulltext) known to the
    // local schema.
    future<std::vector<custom_index_desc>> collect_custom_indexes() const {
        std::vector<custom_index_desc> indexes;
        co_await _db.get_tables_metadata().for_each_table_gently([&] (table_id, lw_shared_ptr<replica::table> table) -> future<> {
            auto s = table->schema();
            for (const index_metadata& im : s->indices()) {
                auto custom = secondary_index::secondary_index_manager::get_custom_class(im);
                if (!custom) {
                    continue;
                }
                custom_index_desc desc;
                desc.keyspace_name = s->ks_name();
                desc.index_name = im.name();
                desc.index_type = sstring((*custom)->index_type_name());
                desc.options = std::map<sstring, sstring>(im.options().begin(), im.options().end());
                indexes.push_back(std::move(desc));
            }
            return make_ready_future<>();
        });
        co_return std::move(indexes);
    }

    // Clustering key value identifying the node. Prefer the resolved IP so
    // that a hostname resolving to multiple addresses produces one row per
    // node; fall back to the configured host name while it is unresolved.
    static sstring node_address(const vector_search::vector_store_client::index_node_status& node) {
        return node.endpoint ? format("{}", node.endpoint->ip) : node.host;
    }

    // The row describing the state of one index on one search node.
    mutation make_index_node_row(const partition_key& pk, const custom_index_desc& index,
            const vector_search::vector_store_client::index_node_status& node) {
        auto ckey = clustering_key::from_exploded(*schema(), {
                data_value(index.index_name).serialize_nonnull(),
                data_value(node_address(node)).serialize_nonnull(),
                data_value(int32_t(node.port)).serialize_nonnull()});
        mutation m(schema(), pk);
        row& cr = m.partition().clustered_row(*schema(), ckey).cells();

        set_cell(cr, "host", node.host);
        set_cell(cr, "role", fmt::to_string(node.role));
        // A node that has not been resolved yet has unknown connectivity.
        set_cell(cr, "node_status", node.endpoint ? fmt::to_string(node.endpoint->connectivity) : std::string("unknown"));
        set_cell(cr, "index_type", index.index_type);
        // Null when this node could not determine the state.
        if (node.state.status != vector_search::vector_store_client::index_status::unknown) {
            set_cell(cr, "index_state", fmt::to_string(node.state.status));
        }
        if (node.state.build_progress) {
            set_cell(cr, "build_progress", float(*node.state.build_progress));
        }
        if (node.state.count) {
            set_cell(cr, "size", int64_t(*node.state.count));
        }
        if (!index.options.empty()) {
            auto map_type = map_type_impl::get_instance(utf8_type, utf8_type, false);
            std::vector<std::pair<data_value, data_value>> entries;
            entries.reserve(index.options.size());
            for (const auto& [key, value] : index.options) {
                entries.emplace_back(data_value(key), data_value(value));
            }
            set_cell(cr, "options", make_map_value(map_type, map_type_impl::native_type(std::move(entries))));
        }

        return m;
    }

    future<> execute(std::function<void(mutation)> mutation_sink, reader_permit permit) override {
        // The table is shard0-only (see with_sharder(1, 0) above), so rows
        // produced on other shards would be filtered out anyway. Return early
        // to avoid querying the external-service nodes from every shard.
        if (this_shard_id() != 0) {
            co_return;
        }

        auto indexes = co_await collect_custom_indexes();
        if (indexes.empty()) {
            co_return;
        }

        // Bound the time spent querying the external-service nodes by the
        // read timeout.
        abort_on_expiry aoe(permit.timeout());
        auto& as = aoe.abort_source();
        auto& vsc = _vsc.local();
        // The requests below wait on the external-service nodes, not on CPU,
        // so do not hold a CPU-concurrency slot while waiting.
        reader_permit::awaits_guard guard(permit);

        for (const auto& index : indexes) {
            auto nodes = co_await vsc.get_index_status_per_node(index.keyspace_name, index.index_name, as);
            auto pk = partition_key::from_single_value(*schema(), data_value(index.keyspace_name).serialize_nonnull());

            for (const auto& node : nodes) {
                mutation_sink(make_index_node_row(pk, index, node));
            }
        }
    }
};

class token_ring_table : public streaming_virtual_table {
private:
    replica::database& _db;
    service::storage_service& _ss;
public:
    token_ring_table(replica::database& db, service::storage_service& ss)
            : streaming_virtual_table(build_schema())
            , _db(db)
            , _ss(ss)
    {
        _shard_aware = true;
    }

    static schema_ptr build_schema() {
        auto id = generate_legacy_id(system_keyspace::NAME, "token_ring");
        return schema_builder(this_smp_shard_count(), system_keyspace::NAME, "token_ring", std::make_optional(id))
            .with_column("keyspace_name", utf8_type, column_kind::partition_key)
            .with_column("table_name", utf8_type, column_kind::clustering_key)
            .with_column("start_token", utf8_type, column_kind::clustering_key)
            .with_column("endpoint", inet_addr_type, column_kind::clustering_key)
            .with_column("end_token", utf8_type)
            .with_column("dc", utf8_type)
            .with_column("rack", utf8_type)
            .with_hash_version()
            .build();
    }

    dht::decorated_key make_partition_key(const sstring& name) {
        return dht::decorate_key(*_s, partition_key::from_single_value(*_s, data_value(name).serialize_nonnull()));
    }

    clustering_key make_clustering_key(const sstring& table_name, sstring start_token, gms::inet_address host) {
        return clustering_key::from_exploded(*_s, {
            data_value(table_name).serialize_nonnull(),
            data_value(start_token).serialize_nonnull(),
            data_value(host).serialize_nonnull()
        });
    }

    future<> emit_ring(result_collector& result, const dht::decorated_key& dk, const sstring& table_name, utils::chunked_vector<dht::token_range_endpoints> ranges) {

        co_await result.emit_partition_start(dk);
        std::ranges::sort(ranges, std::ranges::less(), std::mem_fn(&dht::token_range_endpoints::_start_token));

        for (dht::token_range_endpoints& range : ranges) {
            std::ranges::sort(range._endpoint_details, endpoint_details_cmp());

            for (const dht::endpoint_details& detail : range._endpoint_details) {
                clustering_row cr(make_clustering_key(table_name, range._start_token, detail._host));
                set_cell(cr.cells(), "end_token", sstring(range._end_token));
                set_cell(cr.cells(), "dc", sstring(detail._datacenter));
                set_cell(cr.cells(), "rack", sstring(detail._rack));
                co_await result.emit_row(std::move(cr));
            }
        }

        co_await result.emit_partition_end();
    }

    struct endpoint_details_cmp {
        bool operator()(const dht::endpoint_details& l, const dht::endpoint_details& r) const {
            return inet_addr_type->less(
                data_value(l._host).serialize_nonnull(),
                data_value(r._host).serialize_nonnull());
        }
    };

    future<> execute(reader_permit permit, result_collector& result, const query_restrictions& qr) override {
        struct decorated_keyspace_name {
            sstring name;
            dht::decorated_key key;
        };

        auto keyspace_names = _db.get_non_local_strategy_keyspaces()
                | std::views::transform([this] (auto&& ks) {
                    return decorated_keyspace_name{ks, make_partition_key(ks)};
                  })
                | std::ranges::to<std::vector>();

        std::ranges::sort(keyspace_names, dht::ring_position_less_comparator(*_s), std::mem_fn(&decorated_keyspace_name::key));

        for (const decorated_keyspace_name& e : keyspace_names) {
            auto&& dk = e.key;
            if (!this_shard_owns(dk) || !contains_key(qr.partition_range(), dk) || !_db.has_keyspace(e.name)) {
                continue;
            }

            if (_db.find_keyspace(e.name).get_replication_strategy().uses_tablets()) {
                co_await _db.get_tables_metadata().for_each_table_gently([&, this] (table_id tid, lw_shared_ptr<replica::table> table) -> future<> {
                    if (table->schema()->ks_name() != e.name) {
                        co_return;
                    }
                    const auto& table_name = table->schema()->cf_name();
                    utils::chunked_vector<dht::token_range_endpoints> ranges = co_await _ss.describe_ring_for_table(tid);
                    co_await emit_ring(result, e.key, table_name, std::move(ranges));
                });
            } else {
                utils::chunked_vector<dht::token_range_endpoints> ranges = co_await _ss.describe_ring(e.name);
                co_await emit_ring(result, e.key, "<ALL>", std::move(ranges));
            }
        }
    }
};

class snapshots_table : public streaming_virtual_table {
    sharded<replica::database>& _db;
public:
    explicit snapshots_table(sharded<replica::database>& db)
            : streaming_virtual_table(build_schema())
            , _db(db)
    {
        _shard_aware = true;
    }

    static schema_ptr build_schema() {
        auto id = generate_legacy_id(system_keyspace::NAME, "snapshots");
        return schema_builder(this_smp_shard_count(), system_keyspace::NAME, "snapshots", std::make_optional(id))
            .with_column("keyspace_name", utf8_type, column_kind::partition_key)
            .with_column("table_name", utf8_type, column_kind::clustering_key)
            .with_column("snapshot_name", utf8_type, column_kind::clustering_key)
            .with_column("live", long_type)
            .with_column("total", long_type)
            .set_comment("Lists all the snapshots along with their size, dropped tables are not part of the listing.")
            .with_hash_version()
            .build();
    }

    dht::decorated_key make_partition_key(const sstring& name) {
        return dht::decorate_key(*_s, partition_key::from_single_value(*_s, data_value(name).serialize_nonnull()));
    }

    clustering_key make_clustering_key(sstring table_name, sstring snapshot_name) {
        return clustering_key::from_exploded(*_s, {
            data_value(std::move(table_name)).serialize_nonnull(),
            data_value(std::move(snapshot_name)).serialize_nonnull()
        });
    }

    future<> execute(reader_permit permit, result_collector& result, const query_restrictions& qr) override {
        struct decorated_keyspace_name {
            schema_ptr s;
            dht::decorated_key key;

            auto operator<=>(const decorated_keyspace_name& o) const {
                return key.tri_compare(*o.s, o.key);
            }
        };

        using snapshots_by_tables_map = std::map<sstring, std::map<sstring, replica::table::snapshot_details>>;
        using snapshots_by_keyspace_map = std::map<decorated_keyspace_name, snapshots_by_tables_map>;

        snapshots_by_keyspace_map keyspace_snapshots;
        auto snapshot_details = co_await _db.local().get_snapshot_details();

        for (const auto& [snapshot_name, details] : snapshot_details) {
            for (const auto& d : details) {
                auto dk = make_partition_key(d.ks);
                if (!this_shard_owns(dk) || !contains_key(qr.partition_range(), dk)) {
                    continue;
                }
                keyspace_snapshots[decorated_keyspace_name(_s, dk)][d.cf][snapshot_name] = d.details;
            }
        }
        for (const auto& [ks_data, snapshots_by_tables] : keyspace_snapshots) {
            co_await result.emit_partition_start(ks_data.key);

            for (const auto& [table_name, snapshots] : snapshots_by_tables) {
                for (auto& [snapshot_name, details] : snapshots) {
                    clustering_row cr(make_clustering_key(table_name, snapshot_name));
                    set_cell(cr.cells(), "live", details.live);
                    set_cell(cr.cells(), "total", details.total);
                    co_await result.emit_row(std::move(cr));
                }

            }

            co_await result.emit_partition_end();
        }
    }
};

class protocol_servers_table : public memtable_filling_virtual_table {
private:
    service::storage_service& _ss;

    struct protocol_server_info {
        sstring name;
        sstring protocol;
        sstring protocol_version;
        std::vector<sstring> listen_addresses;

        explicit protocol_server_info(protocol_server& s)
            : name(s.name())
            , protocol(s.protocol())
            , protocol_version(s.protocol_version()) {
            for (const auto& addr : s.listen_addresses()) {
                listen_addresses.push_back(format("{}:{}", addr.addr(), addr.port()));
            }
        }
    };
public:
    explicit protocol_servers_table(service::storage_service& ss)
        : memtable_filling_virtual_table(build_schema())
        , _ss(ss) {
        _shard_aware = true;
    }

    static schema_ptr build_schema() {
        auto id = generate_legacy_id(system_keyspace::NAME, "protocol_servers");
        return schema_builder(this_smp_shard_count(), system_keyspace::NAME, "protocol_servers", std::make_optional(id))
            .with_column("name", utf8_type, column_kind::partition_key)
            .with_column("protocol", utf8_type)
            .with_column("protocol_version", utf8_type)
            .with_column("listen_addresses", list_type_impl::get_instance(utf8_type, false))
            .set_comment("Lists all client protocol servers and their status.")
            .with_hash_version()
            .build();
    }

    future<> execute(std::function<void(mutation)> mutation_sink) override {
        // Servers are registered on shard 0 only
        const auto server_infos = co_await smp::submit_to(0ul, [&ss = _ss.container()] {
            return ss.local().protocol_servers()
                    | std::views::transform([] (protocol_server* s) { return protocol_server_info(*s); })
                    | std::ranges::to<std::vector>();
        });
        for (auto server : server_infos) {
            auto dk = dht::decorate_key(*_s, partition_key::from_single_value(*schema(), data_value(server.name).serialize_nonnull()));
            if (!this_shard_owns(dk)) {
                continue;
            }
            mutation m(schema(), std::move(dk));
            row& cr = m.partition().clustered_row(*schema(), clustering_key::make_empty()).cells();
            set_cell(cr, "protocol", server.protocol);
            set_cell(cr, "protocol_version", server.protocol_version);
            std::vector<data_value> addresses(server.listen_addresses.begin(), server.listen_addresses.end());
            set_cell(cr, "listen_addresses", make_list_value(schema()->get_column_definition("listen_addresses")->type, std::move(addresses)));
            mutation_sink(std::move(m));
        }
    }
};

class runtime_info_table : public memtable_filling_virtual_table {
private:
    sharded<replica::database>& _db;
    service::storage_service& _ss;
    std::optional<dht::decorated_key> _generic_key;

private:
    std::optional<dht::decorated_key> maybe_make_key(sstring key) {
        auto dk = dht::decorate_key(*_s, partition_key::from_single_value(*schema(), data_value(std::move(key)).serialize_nonnull()));
        if (this_shard_owns(dk)) {
            return dk;
        }
        return std::nullopt;
    }

    void do_add_partition(std::function<void(mutation)>& mutation_sink, dht::decorated_key key, std::vector<std::pair<sstring, sstring>> rows) {
        mutation m(schema(), std::move(key));
        for (auto&& [ckey, cvalue] : rows) {
            row& cr = m.partition().clustered_row(*schema(), clustering_key::from_single_value(*schema(), data_value(std::move(ckey)).serialize_nonnull())).cells();
            set_cell(cr, "value", std::move(cvalue));
        }
        mutation_sink(std::move(m));
    }

    void add_partition(std::function<void(mutation)>& mutation_sink, sstring key, sstring value) {
        if (_generic_key) {
            do_add_partition(mutation_sink, *_generic_key, {{key, std::move(value)}});
        }
    }

    void add_partition(std::function<void(mutation)>& mutation_sink, sstring key, std::initializer_list<std::pair<sstring, sstring>> rows) {
        auto dk = maybe_make_key(std::move(key));
        if (dk) {
            do_add_partition(mutation_sink, std::move(*dk), std::move(rows));
        }
    }

    future<> add_partition(std::function<void(mutation)>& mutation_sink, sstring key, std::function<future<sstring>()> value_producer) {
        if (_generic_key) {
            do_add_partition(mutation_sink, *_generic_key, {{key, co_await value_producer()}});
        }
    }

    future<> add_partition(std::function<void(mutation)>& mutation_sink, sstring key, std::function<future<std::vector<std::pair<sstring, sstring>>>()> value_producer) {
        auto dk = maybe_make_key(std::move(key));
        if (dk) {
            do_add_partition(mutation_sink, std::move(*dk), co_await value_producer());
        }
    }

    template <typename T>
    future<T> map_reduce_tables(std::function<T(replica::table&)> map, std::function<T(T, T)> reduce = std::plus<T>{}) {
        class shard_reducer {
            T _v{};
            std::function<T(T, T)> _reduce;
        public:
            shard_reducer(std::function<T(T, T)> reduce) : _reduce(std::move(reduce)) { }
            future<> operator()(T v) {
                _v = _reduce(_v, v);
                return make_ready_future<>();
            }
            T get() && { return std::move(_v); }
        };
        co_return co_await _db.map_reduce(shard_reducer(reduce), [map, reduce] (replica::database& db) {
            T val = {};
            db.get_tables_metadata().for_each_table([&] (table_id, lw_shared_ptr<replica::table> table) {
               val = reduce(val, map(*table));
            });
            return val;
        });
    }
    template <typename T>
    future<T> map_reduce_shards(std::function<T()> map, std::function<T(T, T)> reduce = std::plus<T>{}, T initial = {}) {
        co_return co_await map_reduce(
                std::views::iota(0u, this_smp_shard_count()),
                [map] (shard_id shard) {
                    return smp::submit_to(shard, [map] {
                        return map();
                    });
                },
                initial,
                reduce);
    }

public:
    explicit runtime_info_table(sharded<replica::database>& db, service::storage_service& ss)
        : memtable_filling_virtual_table(build_schema())
        , _db(db)
        , _ss(ss) {
        _shard_aware = true;
        _generic_key = maybe_make_key("generic");
    }

    static schema_ptr build_schema() {
        auto id = generate_legacy_id(system_keyspace::NAME, "runtime_info");
        return schema_builder(this_smp_shard_count(), system_keyspace::NAME, "runtime_info", std::make_optional(id))
            .with_column("group", utf8_type, column_kind::partition_key)
            .with_column("item", utf8_type, column_kind::clustering_key)
            .with_column("value", utf8_type)
            .set_comment("Runtime system information.")
            .with_hash_version()
            .build();
    }

    future<> execute(std::function<void(mutation)> mutation_sink) override {
        co_await add_partition(mutation_sink, "gossip_active", [this] () -> future<sstring> {
            return _ss.is_gossip_running().then([] (bool running){
                return format("{}", running);
            });
        });
        co_await add_partition(mutation_sink, "load", [this] () -> future<sstring> {
            return map_reduce_shards<int64_t>([&db = _db] () {
                return int64_t(db.local().disk_space_used());
            }).then([] (int64_t load) {
                return format("{}", load);
            });
        });
        add_partition(mutation_sink, "uptime", format("{} seconds", std::chrono::duration_cast<std::chrono::seconds>(engine().uptime()).count()));
        add_partition(mutation_sink, "trace_probability", format("{:.2}", tracing::tracing::get_local_tracing_instance().get_trace_probability()));
        co_await add_partition(mutation_sink, "memory", [this] () {
            struct stats {
                // take the pre-reserved memory into account, as seastar only returns
                // the stats of memory managed by the seastar allocator, but we instruct
                // it to reserve addition memory for non-seastar allocator on per-shard
                // basis.
                uint64_t total = 0;
                uint64_t free = 0;
                static stats reduce(stats a, stats b) {
                    return stats{
                        a.total + b.total + db::config::wasm_udf_reserved_memory,
                        a.free + b.free};
                    };
            };
            return map_reduce_shards<stats>([] () {
                const auto& s = memory::stats();
                return stats{s.total_memory(), s.free_memory()};
            }, stats::reduce, stats{}).then([] (stats s) {
                return std::vector<std::pair<sstring, sstring>>{
                        {"total", format("{}", s.total)},
                        {"used", format("{}", s.total - s.free)},
                        {"free", format("{}", s.free)}};
            });
        });
        co_await add_partition(mutation_sink, "memtable", [this] () {
            struct stats {
                uint64_t total = 0;
                uint64_t free = 0;
                uint64_t entries = 0;
                static stats reduce(stats a, stats b) { return stats{a.total + b.total, a.free + b.free, a.entries + b.entries}; }
            };
            return map_reduce_tables<stats>([] (replica::table& t) {
                logalloc::occupancy_stats s;
                uint64_t partition_count = 0;
                t.for_each_active_memtable([&] (replica::memtable& active_memtable) {
                    s += active_memtable.region().occupancy();
                    partition_count += active_memtable.partition_count();
                });
                return stats{s.total_space(), s.free_space(), partition_count};
            }, stats::reduce).then([] (stats s) {
                return std::vector<std::pair<sstring, sstring>>{
                        {"memory_total", format("{}", s.total)},
                        {"memory_used", format("{}", s.total - s.free)},
                        {"memory_free", format("{}", s.free)},
                        {"entries", format("{}", s.entries)}};
            });
        });
        co_await add_partition(mutation_sink, "cache", [this] () {
            struct stats {
                uint64_t total = 0;
                uint64_t free = 0;
                uint64_t entries = 0;
                uint64_t hits = 0;
                uint64_t misses = 0;
                // Reads per second in the last minute, by whether they were
                // served from the cache alone.
                double recent_reads_with_no_misses = 0;
                double recent_reads_with_misses = 0;
                static stats reduce(stats a, stats b) {
                    return stats{
                        a.total + b.total,
                        a.free + b.free,
                        a.entries + b.entries,
                        a.hits + b.hits,
                        a.misses + b.misses,
                        a.recent_reads_with_no_misses + b.recent_reads_with_no_misses,
                        a.recent_reads_with_misses + b.recent_reads_with_misses};
                }
            };
            return _db.map_reduce0([] (replica::database& db) {
                stats res{};
                auto occupancy = db.row_cache_tracker().region().occupancy();
                res.total = occupancy.total_space();
                res.free = occupancy.free_space();
                res.entries = db.row_cache_tracker().partitions();
                db.get_tables_metadata().for_each_table([&] (table_id id, lw_shared_ptr<replica::table> t) {
                    auto& cache_stats = t->get_row_cache().stats();
                    res.hits += cache_stats.hits;
                    res.misses += cache_stats.misses;
                    res.recent_reads_with_no_misses += cache_stats.reads_with_no_misses.rate().rate;
                    res.recent_reads_with_misses += cache_stats.reads_with_misses.rate().rate;
                });
                return res;
            }, stats{}, stats::reduce).then([] (stats s) {
                auto recent_reads = s.recent_reads_with_no_misses + s.recent_reads_with_misses;
                return std::vector<std::pair<sstring, sstring>>{
                        {"memory_total", format("{}", s.total)},
                        {"memory_used", format("{}", s.total - s.free)},
                        {"memory_free", format("{}", s.free)},
                        {"entries", format("{}", s.entries)},
                        {"hits", format("{}", s.hits)},
                        {"misses", format("{}", s.misses)},
                        {"hit_rate_total", format("{:.2}", static_cast<double>(s.hits) / static_cast<double>(s.hits + s.misses))},
                        {"hit_rate_recent", format("{:.2}", recent_reads ? s.recent_reads_with_no_misses / recent_reads : 0.0)},
                        {"requests_total", format("{}", s.hits + s.misses)},
                        {"requests_recent", format("{}", static_cast<uint64_t>(recent_reads))}};
            });
        });
        // FIXME: incremental backups are deprecated; remove support for them in a future release (SCYLLADB-5498).
        co_await add_partition(mutation_sink, "incremental_backup_enabled", [this] () {
            return _db.map_reduce0([] (replica::database& db) {
                return std::ranges::any_of(db.get_keyspaces(), [] (const auto& id_and_ks) {
                    return id_and_ks.second->incremental_backups_enabled();
                });
            }, false, std::logical_or{}).then([] (bool res) -> sstring {
                return res ? "true" : "false";
            });
        });
    }
};

class versions_table : public memtable_filling_virtual_table {
public:
    explicit versions_table()
        : memtable_filling_virtual_table(build_schema()) {
        _shard_aware = false;
    }

    static schema_ptr build_schema() {
        auto id = generate_legacy_id(system_keyspace::NAME, system_keyspace::VERSIONS);
        return schema_builder(this_smp_shard_count(), system_keyspace::NAME, system_keyspace::VERSIONS, std::make_optional(id))
            .with_column("key", utf8_type, column_kind::partition_key)
            .with_column("version", utf8_type)
            .with_column("build_mode", utf8_type)
            .with_column("build_id", utf8_type)
            .set_comment("Version information.")
            .with_hash_version()
            .build();
    }

    future<> execute(std::function<void(mutation)> mutation_sink) override {
        mutation m(schema(), partition_key::from_single_value(*schema(), data_value("local").serialize_nonnull()));
        row& cr = m.partition().clustered_row(*schema(), clustering_key::make_empty()).cells();
        set_cell(cr, "version", scylla_version());
        set_cell(cr, "build_mode", scylla_build_mode());
        set_cell(cr, "build_id", get_build_id());
        mutation_sink(std::move(m));
        return make_ready_future<>();
    }
};

class one_row_table : public memtable_filling_virtual_table {
public:
    explicit one_row_table()
        : memtable_filling_virtual_table(build_schema()) {
        _shard_aware = false;
    }

    static schema_ptr build_schema() {
        auto id = generate_legacy_id(system_keyspace::NAME, system_keyspace::ONE_ROW);
        return schema_builder(this_smp_shard_count(), system_keyspace::NAME, system_keyspace::ONE_ROW, std::make_optional(id))
            .with_column("system$dummy", utf8_type, column_kind::partition_key)
            .set_comment("A table with exactly one row, backing SELECT statements without a FROM clause.")
            .with_hash_version()
            .build();
    }

    future<> execute(std::function<void(mutation)> mutation_sink) override {
        mutation m(schema(), partition_key::from_single_value(*schema(), data_value("").serialize_nonnull()));
        // The row has no cells; an explicit row marker makes it live.
        m.partition().clustered_row(*schema(), clustering_key::make_empty()).apply(row_marker(api::new_timestamp()));
        mutation_sink(std::move(m));
        return make_ready_future<>();
    }
};

class db_config_table final : public streaming_virtual_table {
    db::config& _cfg;

    static schema_ptr build_schema() {
        auto id = generate_legacy_id(system_keyspace::NAME, "config");
        return schema_builder(this_smp_shard_count(), system_keyspace::NAME, "config", std::make_optional(id))
            .with_column("name", utf8_type, column_kind::partition_key)
            .with_column("type", utf8_type)
            .with_column("source", utf8_type)
            .with_column("status", utf8_type)
            .with_column("value", utf8_type)
            .with_hash_version()
            .build();
    }

    future<> execute(reader_permit permit, result_collector& result, const query_restrictions& qr) override {
        struct config_entry {
            dht::decorated_key key;
            std::string_view type;
            sstring source;
            std::string_view status;
            sstring value;
        };

        std::vector<config_entry> cfg;
        for (auto&& cfg_ref : _cfg.values()) {
            auto&& c = cfg_ref.get();
            dht::decorated_key dk = dht::decorate_key(*_s, partition_key::from_single_value(*_s, data_value(c.name()).serialize_nonnull()));
            if (this_shard_owns(dk)) {
                cfg.emplace_back(config_entry{ std::move(dk), c.type_name(), c.source_name(), c.status_name(), c.value_as_json()._res });
            }
        }

        std::ranges::sort(cfg, dht::ring_position_less_comparator(*_s), std::mem_fn(&config_entry::key));

        for (auto&& c : cfg) {
            co_await result.emit_partition_start(c.key);
            mutation m(schema(), c.key);
            clustering_row cr(clustering_key::make_empty());
            set_cell(cr.cells(), "type", c.type);
            set_cell(cr.cells(), "source", c.source);
            set_cell(cr.cells(), "status", c.status);
            set_cell(cr.cells(), "value", c.value);
            co_await result.emit_row(std::move(cr));
            co_await result.emit_partition_end();
        }
    }

    virtual future<> apply(const frozen_mutation& fm) override {
        const mutation m = fm.unfreeze(_s);
        query::result_set rs(m);
        auto name = rs.row(0).get<sstring>("name");
        auto value = rs.row(0).get<sstring>("value");

        if (!_cfg.enable_cql_config_updates()) {
            return virtual_table::apply(fm); // will return back exceptional future
        }

        if (!name) {
            return make_exception_future<>(virtual_table_update_exception("option name is required"));
        }

        if (!value) {
            return make_exception_future<>(virtual_table_update_exception("option value is required"));
        }

        if (rs.row(0).cells().contains("type")) {
            return make_exception_future<>(virtual_table_update_exception("option type is immutable"));
        }

        if (rs.row(0).cells().contains("source")) {
            return make_exception_future<>(virtual_table_update_exception("option source is not updateable"));
        }

        if (rs.row(0).cells().contains("status")) {
            return make_exception_future<>(virtual_table_update_exception("option status is not updateable"));
        }

        return smp::submit_to(0, [&cfg = _cfg, name = std::move(*name), value = std::move(*value)] () mutable -> future<> {
            for (auto& c_ref : cfg.values()) {
                auto& c = c_ref.get();
                if (c.name() == name) {
                    std::exception_ptr ex;
                    try {
                        if (co_await c.set_value_on_all_shards(value, utils::config_file::config_source::CQL)) {
                            co_return;
                        } else {
                            ex = std::make_exception_ptr(virtual_table_update_exception("option is not live-updateable"));
                        }
                    } catch (boost::bad_lexical_cast&) {
                        ex = std::make_exception_ptr(virtual_table_update_exception("cannot parse option value"));
                    } catch (const std::invalid_argument& e) {
                        // Rejected by the config framework, e.g. while a cluster config override is in effect.
                        ex = std::make_exception_ptr(virtual_table_update_exception(e.what()));
                    }
                    co_await coroutine::return_exception_ptr(std::move(ex));
                }
            }

            co_await coroutine::return_exception(virtual_table_update_exception("no such option"));
        });
    }

public:
    explicit db_config_table(db::config& cfg)
            : streaming_virtual_table(build_schema())
            , _cfg(cfg)
    {
        _shard_aware = true;
    }
};

class clients_table : public streaming_virtual_table {
    service::storage_service& _ss;

    // Every shard's execute() needs the node-wide client list; collect it on shard 0, one fan-out at a
    // time shared by overlapping callers, instead of one fan-out per shard (SCYLLADB-4230).

    // Finished rows, not client_data: client_data pins the protocol server's option cache, which
    // nodetool disablebinary destroys while the snapshot may still be alive.
    struct ip_row {
        net::inet_address ip;
        clustering_row row;
    };
    using shard_rows = utils::chunked_vector<ip_row>;

    // All rows of one client IP, from every origin shard, so execute() never re-scans other shards' data.
    struct partition_row {
        dht::decorated_key key;
        utils::chunked_vector<const clustering_row*> rows;
    };

    struct client_data_cache {
        std::vector<foreign_ptr<std::unique_ptr<shard_rows>>> rows_vec;
        // buckets[i]: rows owned by shard i (dht::static_shard_of(key.token()) == i), sorted by key.
        std::vector<utils::chunked_vector<partition_row>> buckets;

        // The rows point into rows_vec, so they go first.
        future<> clear_gently() noexcept {
            co_await utils::clear_gently(buckets);
            co_await utils::clear_gently(rows_vec);
        }
    };

    // Only the column layout is used, so build it once per shard rather than per collection.
    static const schema_ptr& local_schema() {
        static thread_local const schema_ptr s = build_schema();
        return s;
    }

    static dht::decorated_key make_partition_key(const class schema& s, net::inet_address ip) {
        return dht::decorate_key(s, partition_key::from_single_value(s, data_value(ip).serialize_nonnull()));
    }

    static clustering_key make_clustering_key(const class schema& s, int32_t port, sstring clt) {
        return clustering_key::from_exploded(s, {
            data_value(port).serialize_nonnull(),
            data_value(clt).serialize_nonnull()
        });
    }

    static clustering_row make_row(const class schema& s, const client_data& cd) {
        static thread_local const auto map_type = map_type_impl::get_instance(utf8_type, utf8_type, false);
        clustering_row cr(make_clustering_key(s, cd.port, cd.client_type_str()));
        set_cell(s, cr.cells(), "shard_id", cd.shard_id);
        set_cell(s, cr.cells(), "connection_stage", cd.stage_str());
        if (cd.driver_name) {
            set_cell(s, cr.cells(), "driver_name", cd.driver_name->key());
        }
        if (cd.driver_version) {
            set_cell(s, cr.cells(), "driver_version", cd.driver_version->key());
        }
        if (cd.hostname) {
            set_cell(s, cr.cells(), "hostname", *cd.hostname);
        }
        if (cd.protocol_version) {
            set_cell(s, cr.cells(), "protocol_version", *cd.protocol_version);
        }
        if (cd.ssl_cipher_suite) {
            set_cell(s, cr.cells(), "ssl_cipher_suite", *cd.ssl_cipher_suite);
        }
        if (cd.ssl_enabled) {
            set_cell(s, cr.cells(), "ssl_enabled", *cd.ssl_enabled);
        }
        if (cd.ssl_protocol) {
            set_cell(s, cr.cells(), "ssl_protocol", *cd.ssl_protocol);
        }
        set_cell(s, cr.cells(), "username", cd.username ? *cd.username : auth::anonymous_username);
        if (cd.scheduling_group_name) {
            set_cell(s, cr.cells(), "scheduling_group", *cd.scheduling_group_name);
        }
        map_type_impl::native_type opts;
        for (auto& co : cd.client_options) {
            opts.emplace_back(data_value(co.key.key()), data_value(co.value.key()));
        }
        set_cell(s, cr.cells(), "client_options", make_map_value(map_type, std::move(opts)));
        return cr;
    }

    // Bucket by owning shard once per collection, so each execute() reads O(C/N) rows instead of
    // re-scanning all C of them (the O(N*C) cost behind SCYLLADB-4230).
    static future<> partition_client_data(client_data_cache& cache) {
        const schema_ptr& s = local_schema();
        cache.buckets.clear();
        cache.buckets.resize(this_smp_shard_count());

        // chunked_vector::push_back may relocate the first chunk, so a partition_row* would dangle.
        std::unordered_map<net::inet_address, std::pair<unsigned, size_t>> ip_location;
        // A rehash of ~800K entries can't yield; the row count bounds the distinct IPs.
        size_t total_rows = 0;
        for (const auto& rows : cache.rows_vec) {
            total_rows += rows->size();
        }
        ip_location.reserve(total_rows);
        for (const auto& rows : cache.rows_vec) {
            for (const auto& r : *rows) {
                auto it = ip_location.find(r.ip);
                if (it != ip_location.end()) {
                    cache.buckets[it->second.first][it->second.second].rows.push_back(&r.row);
                } else {
                    dht::decorated_key key = make_partition_key(*s, r.ip);
                    unsigned shard = dht::static_shard_of(*s, key.token());
                    ip_location.emplace(r.ip, std::make_pair(shard, cache.buckets[shard].size()));
                    cache.buckets[shard].push_back(partition_row{std::move(key), {&r.row}});
                }
                co_await coroutine::maybe_yield();
            }
        }
        co_await utils::clear_gently(ip_location);

        dht::ring_position_less_comparator less(*s);
        for (auto& bucket : cache.buckets) {
            co_await sort_gently(bucket, [&less] (const partition_row& a, const partition_row& b) { return less(a.key, b.key); });
        }

        // Sort each partition's rows once here, not on every execute() call reusing this snapshot.
        clustering_key::less_compare ck_less(*s);
        for (auto& bucket : cache.buckets) {
            for (auto& row : bucket) {
                if (row.rows.size() < 2) {
                    continue;
                }
                co_await sort_gently(row.rows, [&ck_less] (const clustering_row* a, const clustering_row* b) { return ck_less(a->key(), b->key()); });
            }
        }
    }

    // std::sort can't yield; a bucket may hold ~100K rows, so sort chunks and merge them with yields in between.
    template <typename Range, typename Less>
    static future<> sort_gently(Range& r, Less less) {
        constexpr size_t chunk = 4096;
        const size_t n = r.size();
        for (size_t b = 0; b < n; b += chunk) {
            std::sort(r.begin() + b, r.begin() + std::min(b + chunk, n), less);
            co_await coroutine::maybe_yield();
        }
        for (size_t w = chunk; w < n; w *= 2) {
            for (size_t b = 0; b + w < n; b += 2 * w) {
                std::inplace_merge(r.begin() + b, r.begin() + b + w, r.begin() + std::min(b + 2 * w, n), less);
                co_await coroutine::maybe_yield();
            }
        }
    }

    static future<lw_shared_ptr<client_data_cache>> collect_client_data(service::storage_service& ss) {
        auto cache = make_lw_shared<client_data_cache>();
        cache->rows_vec.resize(this_smp_shard_count());

        auto servers = ss.protocol_servers();
        co_await smp::invoke_on_all([&rows_vec_ = cache->rows_vec, &servers_ = servers] () -> future<> {
            auto& rows_vec = rows_vec_;
            auto& servers = servers_;

            const schema_ptr& s = local_schema();
            auto rows = std::make_unique<shard_rows>();
            for (const auto& ps : servers) {
                // cds, and with it the option cache entries, dies here on the owning shard.
                auto cds = co_await ps->get_client_data();
                for (const auto& cd : cds) {
                    rows->push_back(ip_row{cd.ip, make_row(*s, cd)});
                    co_await coroutine::maybe_yield();
                }
            }
            rows_vec[this_shard_id()] = make_foreign(std::move(rows));
        });

        co_await partition_client_data(*cache);
        co_return cache;
    }

    // Not function-local, so shutdown_client_data_cache() can reach it; shard-0 only, so no locking.
    struct shard0_state {
        std::optional<sequential_producer<lw_shared_ptr<client_data_cache>>> producer;
        // Collections started so far; tells a caller whether the in-flight one began after it arrived.
        uint64_t started = 0;
        // Closed at shutdown to wait out an in-flight collection, then reset so a later lifecycle
        // (unit tests) starts fresh against its own storage_service.
        std::optional<seastar::gate> gate;
    };
    static shard0_state& get_shard0_state() {
        static shard0_state state;
        return state;
    }

    // Capturing ss is safe: the shard-0 storage_service outlives the producer, which shutdown resets.
    static future<lw_shared_ptr<client_data_cache>> get_client_data_on_shard0(service::storage_service& ss) {
        auto& state = get_shard0_state();
        if (!state.producer) {
            state.producer.emplace([&ss, &state] {
                ++state.started;
                return collect_client_data(ss);
            });
            state.gate.emplace();
        }

        // The gate makes calls during shutdown throw rather than touch torn-down state.
        auto h = state.gate->hold();
        const auto arrival = state.started;
        for (;;) {
            auto f = (*state.producer)();
            if (state.started == arrival) {
                // Joined a collection that began before we arrived and may miss a client that connected
                // since; wait it out, then start or share the next one with the other late arrivals.
                auto stale = co_await coroutine::as_future(std::move(f));
                if (stale.failed()) {
                    stale.ignore_ready_future();
                } else {
                    // This may be the last reference; free it with yields.
                    auto unused = stale.get();
                    co_await utils::clear_gently(unused);
                }
                continue;
            }
            const auto gen = state.started;
            auto cache = co_await std::move(f);
            // Nothing reuses a finished snapshot, so drop the producer's copy unless a newer collection
            // already replaced it; the injection lets tests hold the snapshot past the query.
            if (state.started == gen && !utils::get_local_injector().enter("clients_table_keep_snapshot")) {
                state.producer->clear();
            }
            co_return cache;
        }
    }

    static schema_ptr build_schema() {
        auto id = generate_legacy_id(system_keyspace::NAME, "clients");
        return schema_builder(this_smp_shard_count(), system_keyspace::NAME, "clients", std::make_optional(id))
            .with_column("address", inet_addr_type, column_kind::partition_key)
            .with_column("port", int32_type, column_kind::clustering_key)
            .with_column("client_type", utf8_type, column_kind::clustering_key)
            .with_column("shard_id", int32_type)
            .with_column("connection_stage", utf8_type)
            .with_column("driver_name", utf8_type)
            .with_column("driver_version", utf8_type)
            .with_column("hostname", utf8_type)
            .with_column("protocol_version", int32_type)
            .with_column("ssl_cipher_suite", utf8_type)
            .with_column("ssl_enabled", boolean_type)
            .with_column("ssl_protocol", utf8_type)
            .with_column("username", utf8_type)
            .with_column("scheduling_group", utf8_type)
            .with_column("client_options", map_type_impl::get_instance(utf8_type, utf8_type, false))
            .with_hash_version()
            .build();
    }

    future<> execute(reader_permit permit, result_collector& result, const query_restrictions& qr) override {
        // Shared by every shard and freed on shard 0 (foreign_ptr), so only read from it.
        foreign_ptr<lw_shared_ptr<client_data_cache>> cache = co_await _ss.container().invoke_on(0,
                [] (service::storage_service& ss) -> future<foreign_ptr<lw_shared_ptr<client_data_cache>>> {
            co_return make_foreign(co_await get_client_data_on_shard0(ss));
        });
        // An abandoned reader throws from emit; the snapshot is still freed gently below.
        std::exception_ptr ex;
        try {
            // The range restriction is per query, so it is applied here rather than in the shared buckets.
            const auto& bucket = cache->buckets[this_shard_id()];

            // Buckets are sorted and partition_range is an interval (not wrapping_interval), so seek and break
            // are safe shortcuts; contains_key() still decides bound inclusion.
            auto it = bucket.begin();
            dht::ring_position_less_comparator less(*_s);
            if (const auto& range = qr.partition_range(); range.start()) {
                it = std::lower_bound(bucket.begin(), bucket.end(), range.start()->value(),
                        [&less] (const partition_row& row, const dht::ring_position& start) { return less(row.key, start); });
            }
            for (; it != bucket.end(); ++it) {
                const auto& row = *it;
                // Re-fetch after each suspension: the range dies with an abandoned reader, which then throws.
                const auto& range = qr.partition_range();
                if (range.end() && less(range.end()->value(), row.key)) {
                    break;
                }
                if (!contains_key(range, row.key)) {
                    co_await coroutine::maybe_yield();
                    continue;
                }
                co_await result.emit_partition_start(row.key);
                for (const auto* cr : row.rows) {
                    co_await result.emit_row(clustering_row(*_s, *cr));
                }
                co_await result.emit_partition_end();
            }
        } catch (...) {
            ex = std::current_exception();
        }
        // The last user frees the snapshot with yields; its destructor would stall shard 0.
        co_await utils::clear_gently(cache);
        if (ex) {
            std::rethrow_exception(std::move(ex));
        }
    }

public:
    clients_table(service::storage_service& ss)
            : streaming_virtual_table(build_schema())
            , _ss(ss)
    {
        _shard_aware = true;
    }

    // Statics outlive smp in unit tests, too late to free cross-shard rows. Public, since clang
    // can't friend a namespace function from this anonymous-namespace class.
    static future<> shutdown_client_data_cache() {
        auto& state = get_shard0_state();
        // sequential_producer::clear() doesn't cancel or await an in-flight collection; close
        // the gate first so one already suspended here finishes before we tear down.
        if (state.gate) {
            co_await state.gate->close();
        }
        state.producer.reset();
        state.gate.reset();
    }
};

// Shows the current state of each Raft group.
// Currently it shows only the configuration.
// In the future we plan to add additional columns with more information.
class raft_state_table : public streaming_virtual_table {
private:
    sharded<service::raft_group_registry>& _raft_gr;

public:
    raft_state_table(sharded<service::raft_group_registry>& raft_gr)
        : streaming_virtual_table(build_schema())
        , _raft_gr(raft_gr) {
    }

    future<> execute(reader_permit permit, result_collector& result, const query_restrictions& qr) override {
        struct decorated_gid {
            raft::group_id gid;
            dht::decorated_key key;
            unsigned shard;
        };

        auto groups_and_shards = co_await _raft_gr.map([] (service::raft_group_registry& raft_gr) {
            return std::pair{raft_gr.all_groups(), this_shard_id()};
        });

        std::vector<decorated_gid> decorated_gids;
        for (auto& [groups, shard]: groups_and_shards) {
            for (auto& gid: groups) {
                decorated_gids.push_back(decorated_gid{gid, make_partition_key(gid), shard});
            }
        }

        // Must return partitions in token order.
        std::sort(decorated_gids.begin(), decorated_gids.end(), [less = dht::ring_position_less_comparator(*_s)]
                (const decorated_gid& l, const decorated_gid& r) { return less(l.key, r.key); });

        for (auto& [gid, dk, shard]: decorated_gids) {
            if (!contains_key(qr.partition_range(), dk)) {
                continue;
            }

            auto cfg_opt = co_await _raft_gr.invoke_on(shard,
                    [gid=gid] (service::raft_group_registry& raft_gr) -> std::optional<raft::configuration> {
                // Be ready for a group to disappear while we're querying.
                auto* srv = raft_gr.find_server(gid);
                if (!srv) {
                    return std::nullopt;
                }
                // FIXME: the configuration returned here is obtained from raft::fsm, it may not be
                // persisted yet, so this is not 100% correct. It may happen that we crash after
                // a config entry is appended in-memory in fsm but before it's persisted. It would be
                // incorrect to return the configuration observed during this window - after restart
                // the configuration would revert to the previous one.  Perhaps this is unlikely to
                // happen in practice, but for correctness we should add a way of querying the
                // latest persisted configuration.
                return srv->get_configuration();
            });

            if (!cfg_opt) {
                continue;
            }

            co_await result.emit_partition_start(dk);

            // List current config first, because 'C' < 'P' and the disposition
            // (ascii_type, 'CURRENT' vs 'PREVIOUS') is the first column in the clustering key.
            co_await emit_member_set(result, "CURRENT", cfg_opt->current);
            co_await emit_member_set(result, "PREVIOUS", cfg_opt->previous);

            co_await result.emit_partition_end();
        }
    }

private:
    static schema_ptr build_schema() {
        auto id = generate_legacy_id(system_keyspace::NAME, "raft_state");
        return schema_builder(this_smp_shard_count(), system_keyspace::NAME, "raft_state", std::make_optional(id))
            .with_column("group_id", timeuuid_type, column_kind::partition_key)
            .with_column("disposition", ascii_type, column_kind::clustering_key) // can be 'CURRENT` or `PREVIOUS'
            .with_column("server_id", uuid_type, column_kind::clustering_key)
            .with_column("can_vote", boolean_type)
            .set_comment("Currently operating RAFT configuration")
            .with_hash_version()
            .build();
    }

    dht::decorated_key make_partition_key(raft::group_id gid) {
        // Make sure to use timeuuid_native_type so comparisons are done correctly
        // (we must emit partitions in the correct token order).
        return dht::decorate_key(*_s, partition_key::from_single_value(
                *_s, data_value(timeuuid_native_type{gid.uuid()}).serialize_nonnull()));
    }

    clustering_key make_clustering_key(std::string_view disposition, raft::server_id id) {
        return clustering_key::from_exploded(*_s, {
            data_value(disposition).serialize_nonnull(),
            data_value(id.uuid()).serialize_nonnull()
        });
    }

    future<> emit_member_set(result_collector& result, std::string_view disposition,
                             const raft::config_member_set& set) {
        // Must sort servers in clustering order (i.e. according to their IDs).
        // This is how `config_member::operator<` works so no need for custom comparator.
        std::vector<raft::config_member> members{set.begin(), set.end()};
        std::sort(members.begin(), members.end());
        for (auto& member: members) {
            clustering_row cr{make_clustering_key(disposition, member.addr.id)};
            set_cell(cr.cells(), "can_vote", member.can_vote);
            co_await result.emit_row(std::move(cr));
        }
    }
};

/// Base class for virtual tables which are supposed to serve data from group0 leader.
/// If queried on a different node, read will be redirected to the leader.
/// Implementations need to override execute_on_leader(), which will be executed
/// on shard0 of current group0 leader.
///
/// Current implementation is suitable for tables which are relatively small as all
/// data is materialized in memory and queried in one page.
class group0_virtual_table : public memtable_filling_virtual_table {
private:
    sharded<service::raft_group_registry>& _raft_gr;
    sharded<netw::messaging_service>& _ms;
public:
    group0_virtual_table(schema_ptr s,
                         sharded<service::raft_group_registry>& raft_gr,
                         sharded<netw::messaging_service>& ms)
        : memtable_filling_virtual_table(s)
        , _raft_gr(raft_gr)
        , _ms(ms) {
    }

    future<raft::server_id> get_leader(const reader_permit& permit) const {
        while (!_raft_gr.local().group0().current_leader()) {
            abort_on_expiry aoe(permit.timeout());
            reader_permit::awaits_guard ag(permit);
            co_await _raft_gr.local().group0().read_barrier(&aoe.abort_source());
        }

        co_return _raft_gr.local().group0().current_leader();
    }

    future<bool> is_leader(const reader_permit& permit) const {
        auto leader = co_await get_leader(permit);
        co_return leader == _raft_gr.local().get_my_raft_id();
    }

    future<> redirect_to_leader(std::function<void(mutation)> mutation_sink, reader_permit permit) {
        auto leader = co_await get_leader(permit);
        auto cmd = query::read_command(_s->id(),
                                       _s->version(),
                                       partition_slice_builder(*_s).build(),
                                       query::max_result_size(256*1024*1024), // Sanity limit
                                       query::tombstone_limit::max,
                                       query::row_limit(query::max_rows),
                                       query::partition_limit(query::max_partitions));
        reader_permit::awaits_guard ag(permit);
        abort_source as;
        auto&& [result, hit_rate, opt_exception] = co_await ser::storage_proxy_rpc_verbs::send_read_mutation_data(&_ms.local(),
              locator::host_id(leader.uuid()),
              permit.timeout(),
              as,
              cmd,
              query::full_partition_range,
              {});
        if (opt_exception.has_value() && *opt_exception) {
            co_await coroutine::return_exception_ptr((*opt_exception).into_exception_ptr());
        }
        for (auto&& p : result.partitions()) {
            mutation_sink(p.mut().unfreeze(_s));
            co_await coroutine::maybe_yield();
        }
        co_return;
    }

    // This function is executed on the node which was a group0 leader at some point since the query started.
    // The node may not be the leader anymore by the time it is executed.
    // Only executed on shard 0.
    virtual future<> execute_on_leader(std::function<void(mutation)> mutation_sink, reader_permit) = 0;

    future<> execute(std::function<void(mutation)> mutation_sink, reader_permit permit) override {
        if (this_shard_id() != 0) {
            co_return;
        }

        if (co_await is_leader(permit)) {
            co_await execute_on_leader(std::move(mutation_sink), std::move(permit));
            co_return;
        }

        co_await redirect_to_leader(std::move(mutation_sink), std::move(permit));
    }
};

class load_per_node : public group0_virtual_table {
private:
    sharded<service::tablet_allocator>& _talloc;
    sharded<replica::database>& _db;
    sharded<gms::gossiper>& _gossiper;
public:
    load_per_node(sharded<service::tablet_allocator>& talloc,
                  sharded<replica::database>& db,
                  sharded<service::raft_group_registry>& raft_gr,
                  sharded<netw::messaging_service>& ms,
                  sharded<gms::gossiper>& gossiper)
        : group0_virtual_table(build_schema(), raft_gr, ms)
        , _talloc(talloc)
        , _db(db)
        , _gossiper(gossiper)
    { }

    future<> execute_on_leader(std::function<void(mutation)> mutation_sink, reader_permit permit) override {
        auto stats = _talloc.local().get_load_stats();
        while (!stats) {
            // Wait for stats to be refreshed by topology coordinator
            {
                abort_on_expiry aoe(permit.timeout());
                reader_permit::awaits_guard ag(permit);
                co_await seastar::sleep_abortable(std::chrono::milliseconds(200), aoe.abort_source());
            }
            if (!co_await is_leader(permit)) {
                co_await redirect_to_leader(std::move(mutation_sink), std::move(permit));
                co_return;
            }
            stats = _talloc.local().get_load_stats();
        }

        auto tm = _db.local().get_token_metadata_ptr();

        const uint64_t default_tablet_size = _db.local().get_config().target_tablet_size_in_bytes();

        locator::load_sketch load(tm, stats, default_tablet_size);
        co_await load.populate();

        tm->get_topology().for_each_node([&] (const auto& node) {
            auto host = node.host_id();
            mutation m(schema(), make_partition_key(host));
            auto& r = m.partition().clustered_row(*schema(), clustering_key::make_empty());

            set_cell(r.cells(), "dc", node.dc());
            set_cell(r.cells(), "rack", node.rack());
            set_cell(r.cells(), "up", _gossiper.local().is_alive(host));
            set_cell(r.cells(), "draining", node.is_draining());
            set_cell(r.cells(), "excluded", node.is_excluded());
            if (auto ip = _gossiper.local().get_address_map().find(host)) {
                set_cell(r.cells(), "ip", data_value(inet_address(*ip)));
            }
            set_cell(r.cells(), "tablets_allocated", int64_t(load.get_tablet_count(host)));
            set_cell(r.cells(), "tablets_allocated_per_shard", data_value(double(load.get_real_avg_tablet_count(host))));
            set_cell(r.cells(), "storage_allocated_load", data_value(int64_t(load.get_tablet_count(host) * default_tablet_size)));

            if (stats && stats->capacity.contains(host)) {
                auto capacity = stats->capacity.at(host);
                set_cell(r.cells(), "storage_capacity", data_value(int64_t(capacity)));
                if (auto ts_iter = stats->tablet_stats.find(host); ts_iter != stats->tablet_stats.end()) {
                    set_cell(r.cells(), "effective_capacity", data_value(int64_t(ts_iter->second.effective_capacity)));
                }

                if (auto utilization = load.get_allocated_utilization(host)) {
                    set_cell(r.cells(), "storage_allocated_utilization", data_value(double(*utilization)));
                }
                if (load.has_complete_data(host)) {
                    if (auto utilization = load.get_storage_utilization(host)) {
                        set_cell(r.cells(), "storage_utilization", data_value(double(*utilization)));
                    }
                    set_cell(r.cells(), "storage_load", data_value(int64_t(load.get_disk_used(host))));
                }
            }
            mutation_sink(m);
        });
    }

private:
    static schema_ptr build_schema() {
        auto id = generate_legacy_id(system_keyspace::NAME, "load_per_node");
        return schema_builder(this_smp_shard_count(), system_keyspace::NAME, "load_per_node", std::make_optional(id))
            .with_column("node", uuid_type, column_kind::partition_key)
            .with_column("dc", utf8_type)
            .with_column("rack", utf8_type)
            .with_column("ip", inet_addr_type)
            .with_column("up", boolean_type)
            .with_column("draining", boolean_type)
            .with_column("excluded", boolean_type)
            .with_column("tablets_allocated", long_type)
            .with_column("tablets_allocated_per_shard", double_type)
            .with_column("storage_capacity", long_type)
            .with_column("effective_capacity", long_type)
            .with_column("storage_allocated_load", long_type)
            .with_column("storage_allocated_utilization", double_type)
            .with_column("storage_load", long_type)
            .with_column("storage_utilization", double_type)
            .with_sharder(1, 0) // shard0-only
            .with_hash_version()
            .build();
    }

    dht::decorated_key make_partition_key(host_id host) {
        return dht::decorate_key(*_s, partition_key::from_single_value(
                *_s, data_value(host.uuid()).serialize_nonnull()));
    }
};

class tablet_sizes : public group0_virtual_table {
private:
    sharded<service::tablet_allocator>& _talloc;
    sharded<replica::database>& _db;
public:
    tablet_sizes(sharded<service::tablet_allocator>& talloc,
                 sharded<replica::database>& db,
                 sharded<service::raft_group_registry>& raft_gr,
                 sharded<netw::messaging_service>& ms)
        : group0_virtual_table(build_schema(), raft_gr, ms)
        , _talloc(talloc)
        , _db(db)
    { }

    future<> execute_on_leader(std::function<void(mutation)> mutation_sink, reader_permit permit) override {
        auto stats = _talloc.local().get_load_stats();
        while (!stats) {
            // Wait for stats to be refreshed by topology coordinator
            {
                abort_on_expiry aoe(permit.timeout());
                reader_permit::awaits_guard ag(permit);
                co_await seastar::sleep_abortable(std::chrono::milliseconds(200), aoe.abort_source());
            }
            if (!co_await is_leader(permit)) {
                co_await redirect_to_leader(std::move(mutation_sink), std::move(permit));
                co_return;
            }
            stats = _talloc.local().get_load_stats();
        }

        auto tm = _db.local().get_token_metadata_ptr();

        auto prepare_replica_sizes = [] (const std::unordered_map<host_id, uint64_t>& replica_sizes) {
            map_type_impl::native_type tmp;
            for (auto& r: replica_sizes) {
                auto replica = r.first.uuid();
                int64_t tablet_size = int64_t(r.second);
                auto map_element = std::make_pair<data_value, data_value>(data_value(replica), data_value(tablet_size));
                tmp.push_back(std::move(map_element));
            }
            return tmp;
        };

        auto prepare_missing_replica = [] (const std::unordered_set<host_id>& missing_replicas) {
            set_type_impl::native_type tmp;
            for (auto& r: missing_replicas) {
                tmp.push_back(data_value(r.uuid()));
            }
            return tmp;
        };

        auto map_type = map_type_impl::get_instance(uuid_type, long_type, false);
        auto set_type = set_type_impl::get_instance(uuid_type, false);
        for (auto&& [table, tmap] : tm->tablets().all_tables_ungrouped()) {
            mutation m(schema(), make_partition_key(table));
            co_await tmap->for_each_tablet([&] (locator::tablet_id tid, const locator::tablet_info& tinfo) -> future<> {
                auto trange = tmap->get_token_range(tid);
                int64_t last_token = trange.end()->value().raw();
                auto& r = m.partition().clustered_row(*schema(), clustering_key::from_single_value(*schema(), data_value(last_token).serialize_nonnull()));
                const range_based_tablet_id rb_tid {table, trange};
                std::unordered_map<host_id, uint64_t> replica_sizes;
                std::unordered_set<host_id> missing_replicas;
                for (auto& replica : tinfo.replicas) {
                    auto tablet_size_opt = stats->get_tablet_size(replica.host, rb_tid);
                    if (tablet_size_opt) {
                        replica_sizes[replica.host] = *tablet_size_opt;
                    } else {
                        missing_replicas.insert(replica.host);
                    }
                }
                set_cell(r.cells(), "replicas", make_map_value(map_type, prepare_replica_sizes(replica_sizes)));
                set_cell(r.cells(), "missing_replicas", make_set_value(set_type, prepare_missing_replica(missing_replicas)));
                return make_ready_future<>();
            });

            mutation_sink(m);
        }
    }

private:
    static schema_ptr build_schema() {
        auto id = generate_legacy_id(system_keyspace::NAME, "tablet_sizes");
        return schema_builder(this_smp_shard_count(), system_keyspace::NAME, "tablet_sizes", std::make_optional(id))
            .with_column("table_id", uuid_type, column_kind::partition_key)
            .with_column("last_token", long_type, column_kind::clustering_key)
            .with_column("replicas", map_type_impl::get_instance(uuid_type, long_type, false))
            .with_column("missing_replicas", set_type_impl::get_instance(uuid_type, false))
            .with_sharder(1, 0) // shard0-only
            .with_hash_version()
            .build();
    }

    dht::decorated_key make_partition_key(table_id table) {
        return dht::decorate_key(*_s, partition_key::from_single_value(
                *_s, data_value(table.uuid()).serialize_nonnull()));
    }
};

class cdc_timestamps_table : public streaming_virtual_table {
private:
    replica::database& _db;
    service::storage_service& _ss;
public:
    cdc_timestamps_table(replica::database& db, service::storage_service& ss)
            : streaming_virtual_table(build_schema())
            , _db(db)
            , _ss(ss)
    {
        _shard_aware = true;
    }

    future<> execute(reader_permit permit, result_collector& result, const query_restrictions& qr) override {
        struct decorated_table_name {
            table_id table;
            dht::decorated_key key;
        };

        std::vector<decorated_table_name> tables;

        for (auto table : _ss.get_tables_with_cdc_tablet_streams()) {
            auto& cf = _db.find_column_family(table);
            auto base_schema = cdc::get_base_table(_db, *cf.schema());
            auto dk = make_partition_key(base_schema->ks_name(), base_schema->cf_name());
            if (!this_shard_owns(dk) || !contains_key(qr.partition_range(), dk)) {
                continue;
            }
            tables.emplace_back(decorated_table_name{table, std::move(dk)});
        }
        std::ranges::sort(tables, dht::ring_position_less_comparator(*_s), std::mem_fn(&decorated_table_name::key));

        for (const auto& [table, dk] : tables) {
            co_await result.emit_partition_start(dk);
            auto created_at = api::new_timestamp();

            co_await _ss.query_cdc_timestamps(table, false, [&] (db_clock::time_point ts) -> future<> {
                clustering_row cr(make_clustering_key(ts));
                cr.apply(row_marker(created_at));
                return result.emit_row(std::move(cr));
            });

            co_await result.emit_partition_end();
        }
    }

private:
    static schema_ptr build_schema() {
        auto id = generate_legacy_id(system_keyspace::NAME, system_keyspace::CDC_TIMESTAMPS);
        return schema_builder(this_smp_shard_count(), system_keyspace::NAME, system_keyspace::CDC_TIMESTAMPS, std::make_optional(id))
            .with_column("keyspace_name", utf8_type, column_kind::partition_key)
            .with_column("table_name", utf8_type, column_kind::partition_key)
            .with_column("timestamp", reversed_type_impl::get_instance(timestamp_type), column_kind::clustering_key)
            .set_comment("CDC generations for tablets-based tables")
            .with_hash_version()
            .build();
    }

    dht::decorated_key make_partition_key(const std::string& ks_name, const std::string& cf_name) {
        return dht::decorate_key(*_s, partition_key::from_exploded(*_s, {
            data_value(ks_name).serialize_nonnull(),
            data_value(cf_name).serialize_nonnull()
        }));
    }

    clustering_key make_clustering_key(db_clock::time_point ts) {
        return clustering_key::from_single_value(*_s,
            timestamp_type->decompose(ts)
        );
    }
};

class cdc_streams_table : public streaming_virtual_table {
private:
    replica::database& _db;
    service::storage_service& _ss;
public:
    cdc_streams_table(replica::database& db, service::storage_service& ss)
            : streaming_virtual_table(build_schema())
            , _db(db)
            , _ss(ss)
    {
        _shard_aware = true;
    }

    future<> execute(reader_permit permit, result_collector& result, const query_restrictions& qr) override {
        struct decorated_table_name {
            table_id table;
            dht::decorated_key key;
        };

        std::vector<decorated_table_name> tables;

        for (auto table : _ss.get_tables_with_cdc_tablet_streams()) {
            auto& cf = _db.find_column_family(table);
            auto base_schema = cdc::get_base_table(_db, *cf.schema());
            auto dk = make_partition_key(base_schema->ks_name(), base_schema->cf_name());
            if (!this_shard_owns(dk) || !contains_key(qr.partition_range(), dk)) {
                continue;
            }
            tables.emplace_back(decorated_table_name{table, std::move(dk)});
        }
        std::ranges::sort(tables, dht::ring_position_less_comparator(*_s), std::mem_fn(&decorated_table_name::key));

        for (const auto& [table, dk] : tables) {
            co_await result.emit_partition_start(dk);
            auto created_at = api::new_timestamp();

            auto emit_stream_set = [&] (db_clock::time_point ts, cdc::stream_state kind, const auto& sids) -> future<> {
                for (const auto& sid : sids) {
                    clustering_row cr(make_clustering_key(ts, kind, sid));
                    cr.apply(row_marker(created_at));
                    co_await result.emit_row(std::move(cr));
                }
            };

            // emit in clustering order
            static_assert(int(cdc::stream_state::current) < int(cdc::stream_state::closed));
            static_assert(int(cdc::stream_state::closed) < int(cdc::stream_state::opened));

            co_await _ss.query_cdc_streams(table, [&] (db_clock::time_point ts, const utils::chunked_vector<cdc::stream_id>& current, cdc::cdc_stream_diff diff) -> future<> {
                co_await emit_stream_set(ts, cdc::stream_state::current, current);
                co_await emit_stream_set(ts, cdc::stream_state::closed, diff.closed_streams);
                co_await emit_stream_set(ts, cdc::stream_state::opened, diff.opened_streams);
            });

            co_await result.emit_partition_end();
        }
    }
private:
    static schema_ptr build_schema() {
        auto id = generate_legacy_id(system_keyspace::NAME, system_keyspace::CDC_STREAMS);
        return schema_builder(this_smp_shard_count(), system_keyspace::NAME, system_keyspace::CDC_STREAMS, std::make_optional(id))
            .with_column("keyspace_name", utf8_type, column_kind::partition_key)
            .with_column("table_name", utf8_type, column_kind::partition_key)
            .with_column("timestamp", timestamp_type, column_kind::clustering_key)
            .with_column("stream_state", byte_type, column_kind::clustering_key)
            .with_column("stream_id", bytes_type, column_kind::clustering_key)
            .set_comment("CDC streams for each generation for tablets-based tables")
            .with_hash_version()
            .build();
    }

    dht::decorated_key make_partition_key(const std::string& ks_name, const std::string& cf_name) {
        return dht::decorate_key(*_s, partition_key::from_exploded(*_s, {
            data_value(ks_name).serialize_nonnull(),
            data_value(cf_name).serialize_nonnull()
        }));
    }

    clustering_key make_clustering_key(db_clock::time_point ts, cdc::stream_state kind, const cdc::stream_id& sid) {
        return clustering_key::from_exploded(*_s, {
            timestamp_type->decompose(ts),
            byte_type->decompose(std::to_underlying(kind)),
            sid.to_bytes()
        });
    }
};

// Helper: convert bytes stored in a disk_string to sstring.
// disk_string<uint32_t>::value is of type `bytes`.
static sstring disk_string_to_sstring(const sstables::disk_string<uint32_t>& ds) {
    return sstring(to_string_view(ds.value));
}

// Helper: convert int64_t millis-since-epoch to db_clock::time_point
// for use with timestamp_type columns in virtual tables.
static db_clock::time_point millis_to_db_clock(int64_t ms) {
    return db_clock::time_point(db_clock::duration(ms));
}

// Derive compaction_time (milliseconds since Unix epoch) from the SSTable's
// generation UUID.  If the generation is not UUID-based (legacy integer
// generations), returns 0.
static int64_t compaction_time_from_generation(const sstables::sstable& sst) {
    auto gen = sst.generation();
    if (gen.is_uuid_based()) {
        return utils::UUID_gen::unix_timestamp(gen.as_uuid()).count();
    }
    return 0;
}

// Virtual table backed by LargeDataRecords in SSTable scylla metadata.
// Shows partition_size records from all live SSTables, matching the
// schema of the legacy system.large_partitions CQL table.
class large_partitions_virtual_table : public streaming_virtual_table {
    sharded<replica::database>& _db;

    struct record {
        sstring sstable_name;
        int64_t partition_size;
        sstring partition_key;
        int64_t compaction_time;
        int64_t rows;
        int64_t range_tombstones;
        int64_t dead_rows;
    };

    // Extract partition_size records from a single table's SSTables on the local shard.
    // Called on each shard via map() to collect records cross-shard.
    static future<utils::chunked_vector<record>> collect_local_records(replica::table& table) {
        utils::chunked_vector<record> records;
        auto table_schema = table.schema();
        auto sstables = co_await table.take_sstable_set_snapshot();
        for (const auto& sst : sstables) {
            auto& records_opt = sst->get_large_data_records();
            if (!records_opt) {
                // Legacy SSTable without LargeDataRecords: emit synthetic row
                // if above_threshold > 0 for partition_size or rows_in_partition stats.
                auto stat = sst->get_large_data_stat(sstables::large_data_type::partition_size);
                auto rows_stat = sst->get_large_data_stat(sstables::large_data_type::rows_in_partition);
                if ((stat && stat->above_threshold > 0) || (rows_stat && rows_stat->above_threshold > 0)) {
                    records.push_back(record{
                        .sstable_name = sst->component_basename(sstables::component_type::Data),
                        .partition_size = static_cast<int64_t>(stat ? stat->max_value : 0),
                        .partition_key = "(details unavailable - legacy SSTable)",
                        .compaction_time = compaction_time_from_generation(*sst),
                        .rows = static_cast<int64_t>(rows_stat ? rows_stat->max_value : 0),
                    });
                }
                continue;
            }
            auto compaction_time = compaction_time_from_generation(*sst);
            auto sst_name = sst->component_basename(sstables::component_type::Data);
            for (const auto& rec : records_opt->elements) {
                if (rec.type != sstables::large_data_type::partition_size &&
                    rec.type != sstables::large_data_type::rows_in_partition) {
                    continue;
                }
                auto pk = sstables::key_view(rec.partition_key.value).to_partition_key(*table_schema);
                records.push_back(record{
                    .sstable_name = sst_name,
                    .partition_size = static_cast<int64_t>(rec.value),
                    .partition_key = key_to_str(pk, *table_schema),
                    .compaction_time = compaction_time,
                    .rows = static_cast<int64_t>(rec.elements_count),
                    .range_tombstones = static_cast<int64_t>(rec.range_tombstones),
                    .dead_rows = static_cast<int64_t>(rec.dead_rows),
                });
            }
        }
        co_return records;
    }

public:
    explicit large_partitions_virtual_table(sharded<replica::database>& db)
            : streaming_virtual_table(build_schema())
            , _db(db)
    {
        _shard_aware = true;
    }

    static schema_ptr build_schema() {
        auto id = generate_legacy_id(system_keyspace::NAME, system_keyspace::LARGE_PARTITIONS, 1);
        schema_builder builder(this_smp_shard_count(), system_keyspace::NAME, system_keyspace::LARGE_PARTITIONS, std::make_optional(id));
        builder.with_column("keyspace_name", utf8_type, column_kind::partition_key);
        builder.with_column("table_name", utf8_type, column_kind::partition_key);
        builder.with_column("sstable_name", utf8_type, column_kind::clustering_key);
        builder.with_column("partition_size", reversed_type_impl::get_instance(long_type), column_kind::clustering_key);
        builder.with_column("partition_key", utf8_type, column_kind::clustering_key);
        builder.with_column("rows", long_type);
        builder.with_column("compaction_time", timestamp_type);
        builder.with_column("range_tombstones", long_type);
        builder.with_column("dead_rows", long_type);
        builder.set_comment("partitions larger than specified threshold");
        builder.with_hash_version();
        return builder.build();
    }

    dht::decorated_key make_partition_key(const sstring& ks_name, const sstring& cf_name) {
        return dht::decorate_key(*_s, partition_key::from_exploded(*_s, {
            data_value(ks_name).serialize_nonnull(),
            data_value(cf_name).serialize_nonnull()
        }));
    }

    clustering_key make_clustering_key(const sstring& sstable_name, int64_t partition_size, const sstring& pk) {
        return clustering_key::from_exploded(*_s, {
            data_value(sstable_name).serialize_nonnull(),
            reversed_type_impl::get_instance(long_type)->decompose(partition_size),
            data_value(pk).serialize_nonnull()
        });
    }

    future<> execute(reader_permit permit, result_collector& result, const query_restrictions& qr) override {
        // Phase 1: Determine which (ks, table) partitions this shard owns.
        // Table metadata is shared across all shards, so local iteration is sufficient.
        struct table_info {
            table_id tid;
            dht::decorated_key dk;
        };
        std::vector<table_info> owned_tables;

        auto& db = _db.local();
        db.get_tables_metadata().for_each_table([&] (table_id tid, lw_shared_ptr<replica::table> table) {
            auto& ks_name = table->schema()->ks_name();
            auto& cf_name = table->schema()->cf_name();
            auto dk = make_partition_key(ks_name, cf_name);
            if (this_shard_owns(dk) && contains_key(qr.partition_range(), dk)) {
                owned_tables.push_back(table_info{tid, std::move(dk)});
            }
        });

        // Sort by token order — streaming_virtual_table requires
        // partitions to be emitted in token order.
        std::ranges::sort(owned_tables, dht::ring_position_less_comparator(*_s),
                std::mem_fn(&table_info::dk));

        // Phase 2: For each owned table, collect records from ALL shards
        // in parallel, then sort and emit immediately.  We process one
        // table at a time to bound memory usage: once we have emitted
        // page_size records we stop and let CQL paging fetch the rest.
        static constexpr size_t page_size = 1000;
        size_t emitted = 0;

        for (auto& ti : owned_tables) {
            auto per_shard = co_await _db.map([tid = ti.tid] (replica::database& db) -> future<utils::chunked_vector<record>> {
                if (auto table = db.get_tables_metadata().get_table_if_exists(tid)) {
                    co_return co_await collect_local_records(*table);
                }
                co_return utils::chunked_vector<record>{};
            });
            utils::chunked_vector<record> records;
            for (auto& shard_records : per_shard) {
                records.insert(records.end(),
                    std::make_move_iterator(shard_records.begin()),
                    std::make_move_iterator(shard_records.end()));
            }
            if (records.empty()) {
                continue;
            }
            // Sort by (sstable_name ASC, partition_size DESC, partition_key ASC) to match clustering order
            std::ranges::sort(records, [] (const record& a, const record& b) {
                if (a.sstable_name != b.sstable_name) {
                    return a.sstable_name < b.sstable_name;
                } else if (a.partition_size != b.partition_size) {
                    return a.partition_size > b.partition_size; // DESC
                }
                return a.partition_key < b.partition_key;
            });
            // A partition that exceeds both the size and the row-count
            // thresholds produces two LargeDataRecords entries (one per
            // type) that map to identical clustering keys.  Remove the
            // duplicates so that every emitted row has a unique key.
            records.erase(std::unique(records.begin(), records.end(), [] (const record& a, const record& b) {
                return a.sstable_name == b.sstable_name
                    && a.partition_size == b.partition_size
                    && a.partition_key == b.partition_key;
            }), records.end());
            co_await result.emit_partition_start(ti.dk);
            for (const auto& rec : records) {
                clustering_row cr(make_clustering_key(rec.sstable_name, rec.partition_size, rec.partition_key));
                if (rec.compaction_time != 0) {
                    set_cell(cr.cells(), "compaction_time", millis_to_db_clock(rec.compaction_time));
                }
                if (rec.rows != 0) {
                    set_cell(cr.cells(), "rows", rec.rows);
                }
                if (rec.range_tombstones != 0) {
                    set_cell(cr.cells(), "range_tombstones", rec.range_tombstones);
                }
                if (rec.dead_rows != 0) {
                    set_cell(cr.cells(), "dead_rows", rec.dead_rows);
                }
                co_await result.emit_row(std::move(cr));
            }
            co_await result.emit_partition_end();
            emitted += records.size();
            if (emitted >= page_size) {
                break;
            }
        }
    }
};

// Virtual table backed by LargeDataRecords in SSTable scylla metadata.
// Shows row_size records from all live SSTables, matching the
// schema of the legacy system.large_rows CQL table.
class large_rows_virtual_table : public streaming_virtual_table {
    sharded<replica::database>& _db;

    struct record {
        sstring sstable_name;
        int64_t row_size;
        sstring partition_key;
        sstring clustering_key;
        int64_t compaction_time;
    };

    // Extract row_size records from a single table's SSTables on the local shard.
    static future<utils::chunked_vector<record>> collect_local_records(replica::table& table) {
        utils::chunked_vector<record> records;
        auto table_schema = table.schema();
        auto sstables = co_await table.take_sstable_set_snapshot();
        for (const auto& sst : sstables) {
            auto& records_opt = sst->get_large_data_records();
            if (!records_opt) {
                auto stat = sst->get_large_data_stat(sstables::large_data_type::row_size);
                if (stat && stat->above_threshold > 0) {
                    records.push_back(record{
                        .sstable_name = sst->component_basename(sstables::component_type::Data),
                        .row_size = static_cast<int64_t>(stat->max_value),
                        .partition_key = "(details unavailable - legacy SSTable)",
                        .clustering_key = "",
                        .compaction_time = compaction_time_from_generation(*sst),
                    });
                }
                continue;
            }
            auto compaction_time = compaction_time_from_generation(*sst);
            auto sst_name = sst->component_basename(sstables::component_type::Data);
            for (const auto& rec : records_opt->elements) {
                if (rec.type != sstables::large_data_type::row_size) {
                    continue;
                }
                auto pk = sstables::key_view(rec.partition_key.value).to_partition_key(*table_schema);
                auto ck_str = rec.clustering_key.value.empty()
                    ? sstring()
                    : sstring(key_to_str(clustering_key_prefix::from_bytes(rec.clustering_key.value), *table_schema));
                records.push_back(record{
                    .sstable_name = sst_name,
                    .row_size = static_cast<int64_t>(rec.value),
                    .partition_key = key_to_str(pk, *table_schema),
                    .clustering_key = std::move(ck_str),
                    .compaction_time = compaction_time,
                });
            }
        }
        co_return records;
    }

public:
    explicit large_rows_virtual_table(sharded<replica::database>& db)
            : streaming_virtual_table(build_schema())
            , _db(db)
    {
        _shard_aware = true;
    }

    static schema_ptr build_schema() {
        auto id = generate_legacy_id(system_keyspace::NAME, system_keyspace::LARGE_ROWS, 1);
        return schema_builder(this_smp_shard_count(), system_keyspace::NAME, system_keyspace::LARGE_ROWS, std::make_optional(id))
            .with_column("keyspace_name", utf8_type, column_kind::partition_key)
            .with_column("table_name", utf8_type, column_kind::partition_key)
            .with_column("sstable_name", utf8_type, column_kind::clustering_key)
            .with_column("row_size", reversed_type_impl::get_instance(long_type), column_kind::clustering_key)
            .with_column("partition_key", utf8_type, column_kind::clustering_key)
            .with_column("clustering_key", utf8_type, column_kind::clustering_key)
            .with_column("compaction_time", timestamp_type)
            .set_comment("rows larger than specified threshold")
            .with_hash_version()
            .build();
    }

    dht::decorated_key make_partition_key(const sstring& ks_name, const sstring& cf_name) {
        return dht::decorate_key(*_s, partition_key::from_exploded(*_s, {
            data_value(ks_name).serialize_nonnull(),
            data_value(cf_name).serialize_nonnull()
        }));
    }

    clustering_key make_clustering_key(const sstring& sstable_name, int64_t row_size,
                                        const sstring& pk, const sstring& ck) {
        return clustering_key::from_exploded(*_s, {
            data_value(sstable_name).serialize_nonnull(),
            reversed_type_impl::get_instance(long_type)->decompose(row_size),
            data_value(pk).serialize_nonnull(),
            data_value(ck).serialize_nonnull()
        });
    }

    future<> execute(reader_permit permit, result_collector& result, const query_restrictions& qr) override {
        struct table_info {
            table_id tid;
            dht::decorated_key dk;
        };
        std::vector<table_info> owned_tables;

        auto& db = _db.local();
        db.get_tables_metadata().for_each_table([&] (table_id tid, lw_shared_ptr<replica::table> table) {
            auto& ks_name = table->schema()->ks_name();
            auto& cf_name = table->schema()->cf_name();
            auto dk = make_partition_key(ks_name, cf_name);
            if (this_shard_owns(dk) && contains_key(qr.partition_range(), dk)) {
                owned_tables.push_back(table_info{tid, std::move(dk)});
            }
        });

        std::ranges::sort(owned_tables, dht::ring_position_less_comparator(*_s),
                std::mem_fn(&table_info::dk));

        static constexpr size_t page_size = 1000;
        size_t emitted = 0;

        for (auto& ti : owned_tables) {
            auto per_shard = co_await _db.map([tid = ti.tid] (replica::database& db) -> future<utils::chunked_vector<record>> {
                if (auto table = db.get_tables_metadata().get_table_if_exists(tid)) {
                    co_return co_await collect_local_records(*table);
                }
                co_return utils::chunked_vector<record>{};
            });
            utils::chunked_vector<record> records;
            for (auto& shard_records : per_shard) {
                records.insert(records.end(),
                    std::make_move_iterator(shard_records.begin()),
                    std::make_move_iterator(shard_records.end()));
            }
            if (records.empty()) {
                continue;
            }
            std::ranges::sort(records, [] (const record& a, const record& b) {
                if (a.sstable_name != b.sstable_name) {
                    return a.sstable_name < b.sstable_name;
                } else if (a.row_size != b.row_size) {
                    return a.row_size > b.row_size; // DESC
                } else if (a.partition_key != b.partition_key) {
                    return a.partition_key < b.partition_key;
                }
                return a.clustering_key < b.clustering_key;
            });
            co_await result.emit_partition_start(ti.dk);
            for (const auto& rec : records) {
                clustering_row cr(make_clustering_key(rec.sstable_name, rec.row_size, rec.partition_key, rec.clustering_key));
                if (rec.compaction_time != 0) {
                    set_cell(cr.cells(), "compaction_time", millis_to_db_clock(rec.compaction_time));
                }
                co_await result.emit_row(std::move(cr));
            }
            co_await result.emit_partition_end();
            emitted += records.size();
            if (emitted >= page_size) {
                break;
            }
        }
    }
};

// Virtual table backed by LargeDataRecords in SSTable scylla metadata.
// Shows cell_size records from all live SSTables, matching the
// schema of the legacy system.large_cells CQL table.
class large_cells_virtual_table : public streaming_virtual_table {
    sharded<replica::database>& _db;

    struct record {
        sstring sstable_name;
        int64_t cell_size;
        sstring partition_key;
        sstring clustering_key;
        sstring column_name;
        int64_t collection_elements;  // -1 means not applicable
        int64_t compaction_time;
    };

    // Extract cell_size records from a single table's SSTables on the local shard.
    static future<utils::chunked_vector<record>> collect_local_records(replica::table& table) {
        utils::chunked_vector<record> records;
        auto table_schema = table.schema();
        auto sstables = co_await table.take_sstable_set_snapshot();
        for (const auto& sst : sstables) {
            auto& records_opt = sst->get_large_data_records();
            if (!records_opt) {
                auto stat = sst->get_large_data_stat(sstables::large_data_type::cell_size);
                auto elem_stat = sst->get_large_data_stat(sstables::large_data_type::elements_in_collection);
                if ((stat && stat->above_threshold > 0) || (elem_stat && elem_stat->above_threshold > 0)) {
                    records.push_back(record{
                        .sstable_name = sst->component_basename(sstables::component_type::Data),
                        .cell_size = static_cast<int64_t>(stat ? stat->max_value : 0),
                        .partition_key = "(details unavailable - legacy SSTable)",
                        .clustering_key = "",
                        .column_name = "",
                        .collection_elements = elem_stat ? static_cast<int64_t>(elem_stat->max_value) : int64_t(-1),
                        .compaction_time = compaction_time_from_generation(*sst),
                    });
                }
                continue;
            }
            auto compaction_time = compaction_time_from_generation(*sst);
            auto sst_name = sst->component_basename(sstables::component_type::Data);
            for (const auto& rec : records_opt->elements) {
                if (rec.type != sstables::large_data_type::cell_size &&
                    rec.type != sstables::large_data_type::elements_in_collection) {
                    continue;
                }
                auto pk = sstables::key_view(rec.partition_key.value).to_partition_key(*table_schema);
                auto ck_str = rec.clustering_key.value.empty()
                    ? sstring()
                    : sstring(key_to_str(clustering_key_prefix::from_bytes(rec.clustering_key.value), *table_schema));
                records.push_back(record{
                    .sstable_name = sst_name,
                    .cell_size = static_cast<int64_t>(rec.value),
                    .partition_key = key_to_str(pk, *table_schema),
                    .clustering_key = std::move(ck_str),
                    .column_name = disk_string_to_sstring(rec.column_name),
                    .collection_elements = rec.elements_count > 0
                        ? static_cast<int64_t>(rec.elements_count) : int64_t(-1),
                    .compaction_time = compaction_time,
                });
            }
        }
        co_return records;
    }

public:
    explicit large_cells_virtual_table(sharded<replica::database>& db)
            : streaming_virtual_table(build_schema())
            , _db(db)
    {
        _shard_aware = true;
    }

    static schema_ptr build_schema() {
        auto id = generate_legacy_id(system_keyspace::NAME, system_keyspace::LARGE_CELLS, 1);
        return schema_builder(this_smp_shard_count(), system_keyspace::NAME, system_keyspace::LARGE_CELLS, std::make_optional(id))
            .with_column("keyspace_name", utf8_type, column_kind::partition_key)
            .with_column("table_name", utf8_type, column_kind::partition_key)
            .with_column("sstable_name", utf8_type, column_kind::clustering_key)
            .with_column("cell_size", reversed_type_impl::get_instance(long_type), column_kind::clustering_key)
            .with_column("partition_key", utf8_type, column_kind::clustering_key)
            .with_column("clustering_key", utf8_type, column_kind::clustering_key)
            .with_column("column_name", utf8_type, column_kind::clustering_key)
            .with_column("collection_elements", long_type)
            .with_column("compaction_time", timestamp_type)
            .set_comment("cells larger than specified threshold")
            .with_hash_version()
            .build();
    }

    dht::decorated_key make_partition_key(const sstring& ks_name, const sstring& cf_name) {
        return dht::decorate_key(*_s, partition_key::from_exploded(*_s, {
            data_value(ks_name).serialize_nonnull(),
            data_value(cf_name).serialize_nonnull()
        }));
    }

    clustering_key make_clustering_key(const sstring& sstable_name, int64_t cell_size,
                                        const sstring& pk, const sstring& ck, const sstring& col_name) {
        return clustering_key::from_exploded(*_s, {
            data_value(sstable_name).serialize_nonnull(),
            reversed_type_impl::get_instance(long_type)->decompose(cell_size),
            data_value(pk).serialize_nonnull(),
            data_value(ck).serialize_nonnull(),
            data_value(col_name).serialize_nonnull()
        });
    }

    future<> execute(reader_permit permit, result_collector& result, const query_restrictions& qr) override {
        struct table_info {
            table_id tid;
            dht::decorated_key dk;
        };
        std::vector<table_info> owned_tables;

        auto& db = _db.local();
        db.get_tables_metadata().for_each_table([&] (table_id tid, lw_shared_ptr<replica::table> table) {
            auto& ks_name = table->schema()->ks_name();
            auto& cf_name = table->schema()->cf_name();
            auto dk = make_partition_key(ks_name, cf_name);
            if (this_shard_owns(dk) && contains_key(qr.partition_range(), dk)) {
                owned_tables.push_back(table_info{tid, std::move(dk)});
            }
        });

        std::ranges::sort(owned_tables, dht::ring_position_less_comparator(*_s),
                std::mem_fn(&table_info::dk));

        static constexpr size_t page_size = 1000;
        size_t emitted = 0;

        for (auto& ti : owned_tables) {
            auto per_shard = co_await _db.map([tid = ti.tid] (replica::database& db) -> future<utils::chunked_vector<record>> {
                if (auto table = db.get_tables_metadata().get_table_if_exists(tid)) {
                    co_return co_await collect_local_records(*table);
                }
                co_return utils::chunked_vector<record>{};
            });
            utils::chunked_vector<record> records;
            for (auto& shard_records : per_shard) {
                records.insert(records.end(),
                    std::make_move_iterator(shard_records.begin()),
                    std::make_move_iterator(shard_records.end()));
            }
            if (records.empty()) {
                continue;
            }
            std::ranges::sort(records, [] (const record& a, const record& b) {
                if (a.sstable_name != b.sstable_name) {
                    return a.sstable_name < b.sstable_name;
                } else if (a.cell_size != b.cell_size) {
                    return a.cell_size > b.cell_size; // DESC
                } else if (a.partition_key != b.partition_key) {
                    return a.partition_key < b.partition_key;
                } else if (a.clustering_key != b.clustering_key) {
                    return a.clustering_key < b.clustering_key;
                }
                return a.column_name < b.column_name;
            });
            // A collection cell that exceeds both the size and the
            // element-count thresholds produces two LargeDataRecords
            // entries that map to identical clustering keys.  Remove the
            // duplicates so that every emitted row has a unique key.
            records.erase(std::unique(records.begin(), records.end(), [] (const record& a, const record& b) {
                return a.sstable_name == b.sstable_name
                    && a.cell_size == b.cell_size
                    && a.partition_key == b.partition_key
                    && a.clustering_key == b.clustering_key
                    && a.column_name == b.column_name;
            }), records.end());
            co_await result.emit_partition_start(ti.dk);
            for (const auto& rec : records) {
                clustering_row cr(make_clustering_key(rec.sstable_name, rec.cell_size,
                    rec.partition_key, rec.clustering_key, rec.column_name));
                if (rec.compaction_time != 0) {
                    set_cell(cr.cells(), "compaction_time", millis_to_db_clock(rec.compaction_time));
                }
                if (rec.collection_elements >= 0) {
                    set_cell(cr.cells(), "collection_elements", rec.collection_elements);
                }
                co_await result.emit_row(std::move(cr));
            }
            co_await result.emit_partition_end();
            emitted += records.size();
            if (emitted >= page_size) {
                break;
            }
        }
    }
};

}

// Helper: register a virtual table on the local shard.
static future<> add_virtual_table(
        sharded<db::system_keyspace>& sys_ks,
        sharded<replica::database>& dist_db,
        sharded<service::storage_service>& dist_ss,
        std::unique_ptr<virtual_table>&& tbl) {
    auto& virtual_tables = *sys_ks.local().get_virtual_tables_registry();
    auto& db = dist_db.local();
    auto& ss = dist_ss.local();

    auto schema = tbl->schema();
    virtual_tables[schema->id()] = std::move(tbl);
    co_await db.create_local_system_table(schema, false, ss.get_erm_factory(), false);
    auto& cf = db.find_column_family(schema);
    cf.mark_ready_for_writes(nullptr);
    auto& vt = virtual_tables[schema->id()];
    cf.set_virtual_reader(vt->as_mutation_source());
    cf.set_virtual_writer([&vt = *vt] (const frozen_mutation& m) { return vt.apply(m); });
}

// Replace old physical system.large_* tables with virtual ones in memory.
// Must run on shard 0 (uses cross-shard operations).  Returns the replaced
// tables, whose storage is dropped by drop_legacy_large_data_tables().
static future<std::vector<replica::global_table_ptr>> replace_legacy_large_data_tables(
        sharded<replica::database>& dist_db,
        sharded<db::system_keyspace>& sys_ks,
        sharded<service::storage_service>& dist_ss) {
    // Drop old physical system.large_* tables.  Their data is now
    // served from SSTable metadata via virtual tables.
    // TODO: In a follow-up, read existing large data entries from
    // the old tables and populate per-sstable LargeDataRecords
    // metadata via component_rewrite before dropping.
    std::vector<replica::global_table_ptr> legacy_tables;
    {
        auto locks = co_await replica::database::lock_tables_metadata(dist_db);
        std::array table_names{
                db::system_keyspace::LARGE_PARTITIONS,
                db::system_keyspace::LARGE_ROWS,
                db::system_keyspace::LARGE_CELLS};
        co_await coroutine::parallel_for_each(table_names, [&] (const char* table_name) -> future<> {
            if (!dist_db.local().has_schema(db::system_keyspace::NAME, table_name)) {
                // Already dropped (e.g. restart after feature was enabled).
                co_return;
            }
            auto uuid = dist_db.local().find_uuid(db::system_keyspace::NAME, table_name);
            auto table_shards = co_await replica::database::prepare_drop_table_on_all_shards(dist_db, uuid);
            co_await dist_db.invoke_on_all([&] (replica::database& db) {
                return db.drop_table(dist_db, db::system_keyspace::NAME, table_name, false, table_shards);
            });
            legacy_tables.push_back(std::move(table_shards));
        });
    }

    // Add virtual tables on all shards.
    co_await smp::invoke_on_all([&dist_db, &sys_ks, &dist_ss] () -> future<> {
        co_await add_virtual_table(sys_ks, dist_db, dist_ss,
                std::make_unique<large_partitions_virtual_table>(dist_db));
        co_await add_virtual_table(sys_ks, dist_db, dist_ss,
                std::make_unique<large_rows_virtual_table>(dist_db));
        co_await add_virtual_table(sys_ks, dist_db, dist_ss,
                std::make_unique<large_cells_virtual_table>(dist_db));
    });
    co_return legacy_tables;
}

static future<> drop_legacy_large_data_tables(
        sharded<replica::database>& dist_db,
        sharded<db::system_keyspace>& sys_ks,
        std::vector<replica::global_table_ptr> legacy_tables) {
    co_await utils::get_local_injector().inject("pause_legacy_large_data_tables_drop",
            utils::wait_for_message(std::chrono::minutes(5)));
    co_await coroutine::parallel_for_each(legacy_tables, [&] (replica::global_table_ptr& table_shards) {
        return replica::database::cleanup_drop_table_on_all_shards(dist_db, sys_ks, false, table_shards);
    });
}

future<> initialize_virtual_tables(
        sharded<replica::database>& dist_db, sharded<service::storage_service>& dist_ss,
        sharded<gms::gossiper>& dist_gossiper, sharded<service::raft_group_registry>& dist_raft_gr,
        sharded<db::system_keyspace>& sys_ks,
        sharded<service::tablet_allocator>& tablet_allocator,
        sharded<netw::messaging_service>& ms,
        sharded<vector_search::vector_store_client>& vsc,
        db::config& cfg,
        gms::feature_service& feat) {
    co_await smp::invoke_on_all([&] () -> future<> {
        auto add_table = [&] (std::unique_ptr<virtual_table>&& tbl) -> future<> {
            co_await add_virtual_table(sys_ks, dist_db, dist_ss, std::move(tbl));
        };

        auto& db = dist_db.local();

        // Add built-in virtual tables here.
        co_await add_table(std::make_unique<cluster_status_table>(dist_ss, dist_gossiper));
        co_await add_table(std::make_unique<token_ring_table>(db, dist_ss.local()));
        co_await add_table(std::make_unique<snapshots_table>(dist_db));
        co_await add_table(std::make_unique<protocol_servers_table>(dist_ss.local()));
        co_await add_table(std::make_unique<runtime_info_table>(dist_db, dist_ss.local()));
        co_await add_table(std::make_unique<versions_table>());
        co_await add_table(std::make_unique<one_row_table>());
        co_await add_table(std::make_unique<db_config_table>(cfg));
        co_await add_table(std::make_unique<clients_table>(dist_ss.local()));
        co_await add_table(std::make_unique<raft_state_table>(dist_raft_gr));
        co_await add_table(std::make_unique<load_per_node>(tablet_allocator, dist_db, dist_raft_gr, ms, dist_gossiper));
        co_await add_table(std::make_unique<tablet_sizes>(tablet_allocator, dist_db, dist_raft_gr, ms));
        co_await add_table(std::make_unique<cdc_timestamps_table>(db, dist_ss.local()));
        co_await add_table(std::make_unique<cdc_streams_table>(db, dist_ss.local()));
        co_await add_table(std::make_unique<custom_indexes_table>(db, vsc));

        db.find_column_family(system_keyspace::size_estimates()).set_virtual_reader(mutation_source(db::size_estimates::virtual_reader(db, sys_ks.local())));
        db.find_column_family(system_keyspace::views_builds_in_progress()).set_virtual_reader(mutation_source(db::view::build_progress_virtual_reader(db)));
        db.find_column_family(system_keyspace::built_indexes()).set_virtual_reader(mutation_source(db::index::built_indexes_virtual_reader(db)));
    });

    if (feat.large_data_virtual_tables) {
        // Feature already enabled (e.g. test environment or restart after
        // upgrade).  Activate directly as a coroutine — no seastar::async
        // context needed.
        auto legacy_tables = co_await replace_legacy_large_data_tables(dist_db, sys_ks, dist_ss);
        co_await drop_legacy_large_data_tables(dist_db, sys_ks, std::move(legacy_tables));
    } else {
        // Feature not yet enabled.  Register a callback that will fire
        // when the feature is enabled during rolling upgrade.  The callback
        // runs inside seastar::async context (via feature_service::enable),
        // so .get() is safe.
        //
        // The listener_registration must outlive the feature, so we store
        // it in a static variable (process lifetime).  This function is
        // only called on shard 0, so the listener fires only on shard 0.
        static gms::feature::listener_registration large_data_vt_listener;
        large_data_vt_listener = feat.large_data_virtual_tables.when_enabled([&dist_db, &sys_ks, &dist_ss] {
            auto legacy_tables = replace_legacy_large_data_tables(dist_db, sys_ks, dist_ss).get();
            // Dropping the storage flushes system tables, so it runs in the
            // background. The group 0 state machine enables features and
            // must not wait for it.
            auto holder = sys_ks.local().async_gate().try_hold();
            if (!holder) {
                // Shutting down. The next start drops the tables again.
                return;
            }
            (void)drop_legacy_large_data_tables(dist_db, sys_ks, std::move(legacy_tables)).handle_exception([] (std::exception_ptr ep) {
                vtlog.warn("Failed to drop the legacy large data tables, the next start drops them again: {}", ep);
            }).finally([holder = std::move(*holder)] {});
        });
    }
}

future<> uninitialize_virtual_tables() {
    // system_keyspace::shutdown() runs on every shard; the cache's gate must be closed only once.
    if (this_shard_id() != 0) {
        return make_ready_future<>();
    }
    return clients_table::shutdown_client_data_cache();
}

virtual_tables_registry::virtual_tables_registry() : unique_ptr(std::make_unique<virtual_tables_registry_impl>()) {
}

virtual_tables_registry::~virtual_tables_registry() = default;

} // namespace db
