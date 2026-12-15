/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <fmt/ranges.h>
#include "column_family.hh"
#include "locator/abstract_replication_strategy.hh"
#include "data_dictionary/keyspace_metadata.hh"
#include "api/api.hh"
#include "api/data_dictionary.hh"
#include "api/api-doc/column_family.json.hh"
#include "api/api-doc/compaction_manager.json.hh"
#include "api/api-doc/storage_service.json.hh"
#include "api/api-doc/system.json.hh"
#include <vector>
#include <seastar/core/on_internal_error.hh>
#include <seastar/http/exception.hh>
#include "sstables/compressor.hh"
#include "sstables/sstables.hh"
#include "sstables/sstables_manager.hh"
#include "sstables/metadata_collector.hh"
#include "utils/assert.hh"
#include "utils/estimated_histogram.hh"
#include <algorithm>
#include <sstream>
#include "db/data_listeners.hh"
#include "db/config.hh"
#include "db/extensions.hh"
#include "utils/hash.hh"
#include "storage_service.hh"
#include "compaction/compaction_manager.hh"
#include "unimplemented.hh"

extern logging::logger apilog;

namespace api {
using namespace httpd;

using namespace json;
namespace cf = httpd::column_family_json;
namespace cm = httpd::compaction_manager_json;
namespace ss = httpd::storage_service_json;
namespace hs = httpd::system_json;

std::tuple<sstring, sstring> parse_fully_qualified_cf_name(sstring name) {
    auto pos = name.find("%3A");
    size_t end;
    if (pos == sstring::npos) {
        pos  = name.find(":");
        if (pos == sstring::npos) {
            throw bad_param_exception("Column family name should be in keyspace:column_family format");
        }
        end = pos + 1;
    } else {
        end = pos + 3;
    }
    return std::make_tuple(name.substr(0, pos), name.substr(end));
}

table_info parse_table_info(const sstring& name, const replica::database& db) {
    auto [ks, cf] = parse_fully_qualified_cf_name(name);
    return table_info{ .name = cf, .id = validate_table(db.as_data_dictionary(), ks, cf) };
}

class autocompaction_toggle_guard {
    replica::database& _db;
public:
    autocompaction_toggle_guard(replica::database& db) : _db(db) {
        SCYLLA_ASSERT(this_shard_id() == 0);
        if (!_db._enable_autocompaction_toggle) {
            throw std::runtime_error("Autocompaction toggle is busy");
        }
        _db._enable_autocompaction_toggle = false;
    }
    autocompaction_toggle_guard(const autocompaction_toggle_guard&) = delete;
    autocompaction_toggle_guard(autocompaction_toggle_guard&&) = default;
    ~autocompaction_toggle_guard() {
        SCYLLA_ASSERT(this_shard_id() == 0);
        _db._enable_autocompaction_toggle = true;
    }
};

namespace {

future<json::json_return_type>  get_cf_stats(sharded<replica::database>& db, const sstring& name,
        int64_t replica::column_family_stats::*f) {
    return map_reduce_cf(db, name, int64_t(0), [f](const replica::column_family& cf) {
        return cf.get_stats().*f;
    }, std::plus<int64_t>());
}

future<json::json_return_type>  get_cf_stats(sharded<replica::database>& db,
        int64_t replica::column_family_stats::*f) {
    return map_reduce_cf(db, int64_t(0), [f](const replica::column_family& cf) {
        return cf.get_stats().*f;
    }, std::plus<int64_t>());
}

future<json::json_return_type> for_tables_on_all_shards(sharded<replica::database>& db, std::vector<table_info> tables, std::function<future<>(replica::table&)> set) {
    return do_with(std::move(tables), [&db, set] (const std::vector<table_info>& tables) {
        return db.invoke_on_all([&tables, set] (replica::database& db) {
            return parallel_for_each(tables, [&db, set] (const table_info& table) {
                replica::table& t = db.find_column_family(table.id);
                return set(t);
            });
        });
    }).then([] {
        return make_ready_future<json::json_return_type>(json_void());
    });
}

future<json::json_return_type> set_tables_autocompaction(sharded<replica::database>& db, std::vector<table_info> tables, bool enabled) {
    apilog.info("set_tables_autocompaction: enabled={} tables={}", enabled, tables);

    return db.invoke_on(0, [tables = std::move(tables), enabled] (replica::database& db) {
        auto g = autocompaction_toggle_guard(db);
        return for_tables_on_all_shards(db.container(), tables, [enabled] (replica::table& cf) {
            if (enabled) {
                cf.enable_auto_compaction();
            } else {
                return cf.disable_auto_compaction();
            }
            return make_ready_future<>();
        }).finally([g = std::move(g)] {});
    });
}

future<json::json_return_type> set_tables_tombstone_gc(sharded<replica::database>& db, std::vector<table_info> tables, bool enabled) {
    apilog.info("set_tables_tombstone_gc: enabled={} tables={}", enabled, tables);
    return for_tables_on_all_shards(db, std::move(tables), [enabled] (replica::table& t) {
        t.set_tombstone_gc_enabled(enabled);
        return make_ready_future<>();
    });
}

future<json::json_return_type>  get_cf_stats_count(sharded<replica::database>& db, const sstring& name,
        utils::timed_rate_moving_average_summary_and_histogram replica::column_family_stats::*f) {
    return map_reduce_cf(db, name, int64_t(0), [f](const replica::column_family& cf) {
        return (cf.get_stats().*f).histogram().count();
    }, std::plus<int64_t>());
}

future<json::json_return_type> get_cf_stats_sum(sharded<replica::database>& db, const sstring& name,
        utils::timed_rate_moving_average_summary_and_histogram replica::column_family_stats::*f) {
    auto uuid = parse_table_info(name, db.local()).id;
    return db.map_reduce0([uuid, f](replica::database& db) {
        replica::column_family& cf = db.find_column_family(uuid);
        return double((cf.get_stats().*f).histogram().sum());
    }, 0.0, std::plus<double>()).then([](double res) {
        return make_ready_future<json::json_return_type>((int64_t)res);
    });
}


future<json::json_return_type>  get_cf_stats_count(sharded<replica::database>& db,
        utils::timed_rate_moving_average_summary_and_histogram replica::column_family_stats::*f) {
    return map_reduce_cf(db, int64_t(0), [f](const replica::column_family& cf) {
        return (cf.get_stats().*f).histogram().count();
    }, std::plus<int64_t>());
}

future<json::json_return_type>  get_cf_histogram(sharded<replica::database>& db, const sstring& name,
        utils::timed_rate_moving_average_summary_and_histogram replica::column_family_stats::*f) {
    auto uuid = parse_table_info(name, db.local()).id;
    return db.map_reduce0([f, uuid](const replica::database& p) {
        return (p.find_column_family(uuid).get_stats().*f).histogram();},
            utils::time_estimated_histogram(),
            utils::time_estimated_histogram_merge)
            .then([](const utils::time_estimated_histogram& val) {
                return make_ready_future<json::json_return_type>(to_json(val));
    });
}

future<json::json_return_type> get_cf_histogram(sharded<replica::database>& db, utils::timed_rate_moving_average_summary_and_histogram replica::column_family_stats::*f) {
    std::function<utils::time_estimated_histogram(const replica::database&)> fun = [f] (const replica::database& db)  {
        utils::time_estimated_histogram res;
        db.get_tables_metadata().for_each_table([&] (table_id, lw_shared_ptr<replica::table> table) mutable {
            res.merge((table->get_stats().*f).histogram());
        });
        return res;
    };
    return db.map(fun).then([](const std::vector<utils::time_estimated_histogram> &res) {
        std::vector<httpd::utils_json::histogram> r;
        std::ranges::copy(res | std::views::transform(to_json), std::back_inserter(r));
        return make_ready_future<json::json_return_type>(std::move(r));
    });
}

future<json::json_return_type>  get_cf_rate_and_histogram(sharded<replica::database>& db, const sstring& name,
        utils::timed_rate_moving_average_summary_and_histogram replica::column_family_stats::*f) {
    auto uuid = parse_table_info(name, db.local()).id;
    return db.map_reduce0([f, uuid](const replica::database& p) {
        return (p.find_column_family(uuid).get_stats().*f).histogram();},
            utils::time_estimated_histogram(),
            utils::time_estimated_histogram_merge)
            .then([](const utils::time_estimated_histogram& val) {
                return make_ready_future<json::json_return_type>(timer_to_json(val));
    });
}

future<json::json_return_type> get_cf_rate_and_histogram(sharded<replica::database>& db, utils::timed_rate_moving_average_summary_and_histogram replica::column_family_stats::*f) {
    std::function<utils::time_estimated_histogram(const replica::database&)> fun = [f] (const replica::database& db)  {
        utils::time_estimated_histogram res;
        db.get_tables_metadata().for_each_table([&] (table_id, lw_shared_ptr<replica::table> table) {
            res.merge((table->get_stats().*f).histogram());
        });
        return res;
    };
    return db.map(fun).then([](const std::vector<utils::time_estimated_histogram> &res) {
        std::vector<httpd::utils_json::rate_moving_average_and_histogram> r;
        std::ranges::copy(res | std::views::transform(timer_to_json), std::back_inserter(r));
        return make_ready_future<json::json_return_type>(r);
    });
}

future<json::json_return_type> get_cf_unleveled_sstables(sharded<replica::database>& db, const sstring& name) {
    return map_reduce_cf(db, name, int64_t(0), [](const replica::column_family& cf) {
        return cf.get_unleveled_sstables();
    }, std::plus<int64_t>());
}

int64_t min_partition_size(replica::column_family& cf) {
    int64_t res = INT64_MAX;
    for (auto sstables = cf.get_sstables(); auto& i : *sstables) {
        res = std::min(res, i->get_stats_metadata().estimated_partition_size.min());
    }
    return (res == INT64_MAX) ? 0 : res;
}

int64_t max_partition_size(replica::column_family& cf) {
    int64_t res = 0;
    for (auto sstables = cf.get_sstables(); auto& i : *sstables) {
        res = std::max(i->get_stats_metadata().estimated_partition_size.max(), res);
    }
    return res;
}

integral_ratio_holder mean_partition_size(replica::column_family& cf) {
    integral_ratio_holder res;
    for (auto sstables = cf.get_sstables(); auto& i : *sstables) {
        auto c = i->get_stats_metadata().estimated_partition_size.count();
        res.sub += i->get_stats_metadata().estimated_partition_size.mean() * c;
        res.total += c;
    }
    return res;
}

// The space the storage of a table takes: its sstables, summed by walking them rather than read off
// the statistics the table keeps as sstables come and go, so that a drift in those cannot reach
// this, plus the logstor segments the table owns, which are counted as its groups take them.
uint64_t disk_space_used(const replica::column_family& cf, bool total) {
    uint64_t bytes_on_disk = 0;
    auto sstables = total ? cf.get_sstables_including_compacted_undeleted() : cf.get_sstables();
    for (const auto& sst : *sstables) {
        bytes_on_disk += sst->bytes_on_disk();
    }
    return bytes_on_disk + cf.logstor_disk_space_used();
}

future<json::json_return_type>  sum_disk_space_used(sharded<replica::database>& db, const sstring name, bool total) {
    return map_reduce_cf_raw(db, name, uint64_t(0), [total](replica::column_family& cf) {
        return disk_space_used(cf, total);
    }, std::plus<>()).then([] (uint64_t val) {
        return make_ready_future<json::json_return_type>(val);
    });
}


future<json::json_return_type> sum_disk_space_used(sharded<replica::database>& db, bool total) {
    return map_reduce_cf_raw(db, uint64_t(0), [total](replica::column_family& cf) {
        return disk_space_used(cf, total);
    }, std::plus<>()).then([] (uint64_t val) {
        return make_ready_future<json::json_return_type>(val);
    });
}

// The load of the node, which is asked of the database rather than summed over the tables because
// the space logstor takes is not all owned by tables.
future<json::json_return_type> node_disk_space_used(sharded<replica::database>& db) {
    return db.map_reduce0([] (const replica::database& db) {
        return db.disk_space_used();
    }, uint64_t(0), std::plus<>()).then([] (uint64_t val) {
        return make_ready_future<json::json_return_type>(val);
    });
}

// The values of the `consistency` filter of /storage_service/keyspaces.
enum class keyspace_consistency_filter {
    all,
    eventual,
    global,
};

keyspace_consistency_filter parse_keyspace_consistency_filter(const sstring& value) {
    if (value.empty() || value == "all") {
        return keyspace_consistency_filter::all;
    }
    if (value == "eventual") {
        return keyspace_consistency_filter::eventual;
    }
    if (value == "global") {
        return keyspace_consistency_filter::global;
    }
    throw bad_param_exception(fmt::format("Invalid consistency: {}", value));
}

data_dictionary::consistency_config_option to_consistency_config_option(keyspace_consistency_filter filter) {
    switch (filter) {
    case keyspace_consistency_filter::eventual:
        return data_dictionary::consistency_config_option::eventual;
    case keyspace_consistency_filter::global:
        return data_dictionary::consistency_config_option::global;
    default:
        on_internal_error(apilog, fmt::format("Unexpected keyspace consistency filter: {}", std::to_underlying(filter)));
    }
}

future<json::json_return_type> map_reduce_cf_time_histogram(sharded<replica::database>& db, const sstring& name, std::function<utils::time_estimated_histogram(const replica::column_family&)> f) {
    return map_reduce_cf_raw(db, name, utils::time_estimated_histogram(), f, utils::time_estimated_histogram_merge).then([](const utils::time_estimated_histogram& res) {
        return make_ready_future<json::json_return_type>(time_to_json_histogram(res));
    });
}

template <typename T>
class sum_ratio {
    uint64_t _n = 0;
    T _total = 0;
public:
    void operator()(T value) {
        if (value > 0) {
            _total += value;
            _n++;
        }
    }
    // Returns average value of all registered ratios.
    T get() && {
        return _n ? (_total / _n) : T(0);
    }
};

double get_compression_ratio(replica::column_family& cf) {
    sum_ratio<double> result;
    for (auto sstables = cf.get_sstables(); auto& i : *sstables) {
        auto compression_ratio = i->get_compression_ratio();
        if (compression_ratio != sstables::metadata_collector::NO_COMPRESSION_RATIO) {
            result(compression_ratio);
        }
    }
    return std::move(result).get();
}

std::vector<uint64_t> concat_sstable_count_per_level(std::vector<uint64_t> a, std::vector<uint64_t>&& b) {
    a.resize(std::max(a.size(), b.size()), 0UL);
    for (auto i = 0U; i < b.size(); i++) {
        a[i] += b[i];
    }
    return a;
}

ratio_holder filter_false_positive_as_ratio_holder(const sstables::shared_sstable& sst) {
    double f = sst->filter_get_false_positive();
    return ratio_holder(f + sst->filter_get_true_positive(), f);
}

ratio_holder filter_recent_false_positive_as_ratio_holder(const sstables::shared_sstable& sst) {
    double f = sst->filter_get_recent_false_positive();
    return ratio_holder(f + sst->filter_get_recent_true_positive(), f);
}

uint64_t accumulate_on_active_memtables(replica::table& t, noncopyable_function<uint64_t(replica::memtable& mt)> action) {
    uint64_t ret = 0;
    t.for_each_active_memtable([&] (replica::memtable& mt) {
        ret += action(mt);
    });
    return ret;
}

future<json::json_return_type>
rest_toppartitions_generic(sharded<replica::database>& db, std::unique_ptr<http::request> req) {
        bool filters_provided = false;

        std::unordered_set<std::tuple<sstring, sstring>, utils::tuple_hash> table_filters {};
        if (auto filters = req->get_query_param("table_filters"); !filters.empty()) {
            filters_provided = true;
            std::stringstream ss { filters };
            std::string filter;
            while (!filters.empty() && ss.good()) {
                std::getline(ss, filter, ',');
                table_filters.emplace(parse_fully_qualified_cf_name(filter));
            }
        }

        std::unordered_set<sstring> keyspace_filters {};
        if (auto filters = req->get_query_param("keyspace_filters"); !filters.empty()) {
            filters_provided = true;
            std::stringstream ss { filters };
            std::string filter;
            while (!filters.empty() && ss.good()) {
                std::getline(ss, filter, ',');
                keyspace_filters.emplace(std::move(filter));
            }
        }

        // when the query is empty return immediately
        if (filters_provided && table_filters.empty() && keyspace_filters.empty()) {
            apilog.debug("toppartitions query: processing results");
            cf::toppartitions_query_results results;

            results.read_cardinality = 0;
            results.write_cardinality = 0;

            return make_ready_future<json::json_return_type>(results);
        }

        auto duration = get_query_param<std::chrono::milliseconds>(*req, "duration", 1000ms);
        auto capacity = get_query_param<unsigned>(*req, "capacity", 256);
        // Each shard's samplers are sized by capacity, and a zero-capacity one asserts on its first key.
        if (capacity == 0) {
            throw bad_param_exception("capacity must be positive");
        }
        // Clamped rather than rejected: capacity used to be ignored (always 256), so existing callers keep working.
        if (capacity > db::toppartitions_query::max_capacity) {
            apilog.warn("toppartitions query: capacity {} is above the maximum, using {}", capacity, db::toppartitions_query::max_capacity);
            capacity = db::toppartitions_query::max_capacity;
        }
        auto list_size = get_query_param<unsigned>(*req, "list_size", 10);

        apilog.info("toppartitions query: #table_filters={} #keyspace_filters={} duration={} list_size={} capacity={}",
            !table_filters.empty() ? std::to_string(table_filters.size()) : "all", !keyspace_filters.empty() ? std::to_string(keyspace_filters.size()) : "all", duration, list_size, capacity);

        return seastar::do_with(db::toppartitions_query(db, std::move(table_filters), std::move(keyspace_filters), duration, list_size, capacity), [] (db::toppartitions_query& q) {
            return run_toppartitions_query(q);
        });
}

future<json::json_return_type>
sstable_info(sharded<replica::database>& db, std::unique_ptr<http::request> req) {
        auto ks = get_query_param<sstring>(*req, "keyspace");
        auto cf = get_query_param<sstring>(*req, "cf");

        // The size of this vector is bound by ks::cf. I.e. it is as most Nks + Ncf long
        // which is not small, but not huge either.
        using table_sstables_list = std::vector<ss::table_sstables>;

        return do_with(table_sstables_list{}, [ks, cf, &db](table_sstables_list& dst) {
            return db.map_reduce([&dst](table_sstables_list&& res) {
                for (auto&& t : res) {
                    auto i = std::find_if(dst.begin(), dst.end(), [&t](const ss::table_sstables& t2) {
                        return t.keyspace() == t2.keyspace() && t.table() == t2.table();
                    });
                    if (i == dst.end()) {
                        dst.emplace_back(std::move(t));
                        continue;
                    }
                    auto& ssd = i->sstables;
                    for (auto&& sd : t.sstables._elements) {
                        auto j = std::find_if(ssd._elements.begin(), ssd._elements.end(), [&sd](const ss::sstable& s) {
                            return s.generation() == sd.generation();
                        });
                        if (j == ssd._elements.end()) {
                            i->sstables.push(std::move(sd));
                        }
                    }
                }
            }, [ks, cf](const replica::database& db) {
                // see above
                table_sstables_list res;

                auto& ext = db.get_config().extensions();

                db.get_tables_metadata().for_each_table([&] (table_id, lw_shared_ptr<replica::table> t) {
                    auto& schema = t->schema();
                    if ((ks.empty() || ks == schema->ks_name()) && (cf.empty() || cf == schema->cf_name())) {
                        // at most Nsstables long
                        ss::table_sstables tst;
                        tst.keyspace = schema->ks_name();
                        tst.table = schema->cf_name();

                        for (auto sstables = t->get_sstables_including_compacted_undeleted(); auto sstable : *sstables) {
                            auto ts = db_clock::to_time_t(sstable->data_file_write_time());
                            ::tm t;
                            ::gmtime_r(&ts, &t);

                            ss::sstable info;

                            info.timestamp = t;
                            info.generation = fmt::to_string(sstable->generation());
                            info.level = sstable->get_sstable_level();
                            info.size = sstable->bytes_on_disk();
                            info.data_size = sstable->ondisk_data_size();
                            info.index_size = sstable->index_size();
                            info.filter_size = sstable->filter_size();
                            info.version = sstable->get_disk_version();
                            // The disk version of a Parquet sstable is that of a
                            // native one (mu), so the data format is a property.
                            if (sstables::has_parquet_data_file(sstable->get_version())) {
                                ss::mapper e;
                                e.key = "data_format";
                                e.value = "parquet";
                                info.properties.push(std::move(e));
                            }

                            if (sstable->has_component(sstables::component_type::CompressionInfo)) {
                                const auto& cp = sstable->get_compression().get_compressor();

                                ss::named_maps nm;
                                nm.group = "compression_parameters";
                                for (auto& p : cp.options()) {
                                    if (compressor::is_hidden_option_name(p.first)) {
                                        continue;
                                    }
                                    ss::mapper e;
                                    e.key = p.first;
                                    e.value = p.second;
                                    nm.attributes.push(std::move(e));
                                }
                                if (!cp.options().contains(compression_parameters::SSTABLE_COMPRESSION)) {
                                    ss::mapper e;
                                    e.key = compression_parameters::SSTABLE_COMPRESSION;
                                    e.value = sstring(cp.name());
                                    nm.attributes.push(std::move(e));
                                }
                                info.extended_properties.push(std::move(nm));
                            } else if (const auto pc = sstable->get_parquet_compression()) {
                                // A Parquet Data file has no CompressionInfo.db. Its
                                // footer records the compression codec of each column,
                                // and the writer uses the codec of the table's compression
                                // for all of them. The footer does not record the
                                // level or the use of dictionaries, so only the
                                // algorithm is reported, as for a native sstable
                                // without the hidden options.
                                ss::named_maps nm;
                                nm.group = "compression_parameters";
                                ss::mapper e;
                                e.key = compression_parameters::SSTABLE_COMPRESSION;
                                e.value = pc->algorithm;
                                nm.attributes.push(std::move(e));
                                ss::mapper c;
                                c.key = "parquet_codec";
                                c.value = pc->codec;
                                nm.attributes.push(std::move(c));
                                info.extended_properties.push(std::move(nm));
                            }

                            sstables::file_io_extension::attr_value_map map;

                            for (auto* ep : ext.sstable_file_io_extensions()) {
                                map.merge(ep->get_attributes(*sstable));
                            }

                            for (auto& p : map) {
                                struct {
                                    const sstring& key;
                                    ss::sstable& info;
                                    void operator()(const std::map<sstring, sstring>& map) const {
                                        ss::named_maps nm;
                                        nm.group = key;
                                        for (auto& p : map) {
                                            ss::mapper e;
                                            e.key = p.first;
                                            e.value = p.second;
                                            nm.attributes.push(std::move(e));
                                        }
                                        info.extended_properties.push(std::move(nm));
                                    }
                                    void operator()(const sstring& value) const {
                                        ss::mapper e;
                                        e.key = key;
                                        e.value = value;
                                        info.properties.push(std::move(e));
                                    }
                                } v{p.first, info};

                                std::visit(v, p.second);
                            }

                            tst.sstables.push(std::move(info));
                        }
                        res.emplace_back(std::move(tst));
                    }
                });
                std::sort(res.begin(), res.end(), [](const ss::table_sstables& t1, const ss::table_sstables& t2) {
                    return t1.keyspace() < t2.keyspace() || (t1.keyspace() == t2.keyspace() && t1.table() < t2.table());
                });
                return res;
            }).then([&dst] {
                return make_ready_future<json::json_return_type>(stream_object(dst));
            });
        });
}

future<json::json_return_type>
drop_quarantined_sstables(http_context& ctx, sharded<replica::database>& db, std::unique_ptr<http::request> req) {
    auto accept_risk = get_query_param<bool>(*req, "accept_data_resurrection_risk");
    if (!accept_risk) {
        co_await coroutine::return_exception(bad_request_exception(
            "Dropping quarantined SSTables can resurrect deleted data. "
            "This can happen regardless of the consistency level and of the \"repair\" tombstone GC mode. "
            "Its usage is highly discouraged. "
            "The only supported way to rid a node of corrupt data is to replace it. Anything else risks data resurrection or data loss. "
            "This operation should only be used with full understanding of the risks when no viable alternatives remain. "
            "To accept the risk and carry out the operation, provide the \"accept_data_resurrection_risk\" parameter."));
    }
    auto keyspace = req->get_query_param("keyspace");
    try {
        if (!keyspace.empty()) {
            keyspace = validate_keyspace(ctx, keyspace);
            auto table_infos = parse_table_infos(keyspace, ctx, req->get_query_param("tables"));

            co_await db.invoke_on_all([&table_infos](replica::database& db) -> future<> {
                return parallel_for_each(table_infos, [&db](const auto& table) -> future<> {
                    const auto& [table_name, table_id] = table;
                    return db.find_column_family(table_id).drop_quarantined_sstables();
                });
            });
        } else {
            co_await db.invoke_on_all([](replica::database& db) -> future<> {
                return db.get_tables_metadata().parallel_for_each_table([](table_id, lw_shared_ptr<replica::table> t) -> future<> {
                    return t->drop_quarantined_sstables();
                });
            });
        }
    } catch (...) {
        apilog.error("drop_quarantined_sstables: failed with exception: {:t}", std::current_exception());
        throw;
    }

    co_return json_void();
}

} // anonymous namespace

void set_column_family(http_context& ctx, routes& r, sharded<replica::database>& db) {
    cf::get_column_family_name.set(r, [&db] (const_req req){
        std::vector<sstring> res;
        const replica::database::tables_metadata& meta = db.local().get_tables_metadata();
        res.reserve(meta.size());
        meta.for_each_table_id([&] (const std::pair<sstring, sstring>& kscf, table_id) {
            res.push_back(kscf.first + ":" + kscf.second);
        });
        return res;
    });

    cf::get_column_family.set(r, [&db] (std::unique_ptr<http::request> req){
        std::list<cf::column_family_info> res;
            db.local().get_tables_metadata().for_each_table_id([&] (const std::pair<sstring, sstring>& kscf, table_id) {
                cf::column_family_info info;
                info.ks = kscf.first;
                info.cf =  kscf.second;
                info.type = "ColumnFamilies";
                res.push_back(info);
            });
            return make_ready_future<json::json_return_type>(json::stream_range_as_array(std::move(res), std::identity()));
        });

    cf::get_column_family_name_keyspace.set(r, [&db] (const_req req){
        return db.local().get_all_keyspaces();
    });

    cf::get_memtable_columns_count.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, req->get_path_param("name"), uint64_t{0}, [](replica::column_family& cf) {
            return accumulate_on_active_memtables(cf, std::mem_fn(&replica::memtable::partition_count));
        }, std::plus<>());
    });

    cf::get_all_memtable_columns_count.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, uint64_t{0}, [](replica::column_family& cf) {
            return accumulate_on_active_memtables(cf, std::mem_fn(&replica::memtable::partition_count));
        }, std::plus<>());
    });

    cf::get_memtable_on_heap_size.set(r, [] (const_req req) {
        return 0;
    });

    cf::get_all_memtable_on_heap_size.set(r, [] (const_req req) {
        return 0;
    });

    cf::get_memtable_off_heap_size.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, req->get_path_param("name"), int64_t(0), [](replica::column_family& cf) {
            return accumulate_on_active_memtables(cf, [] (replica::memtable& active_memtable) {
                return active_memtable.region().occupancy().total_space();
            });
        }, std::plus<int64_t>());
    });

    cf::get_all_memtable_off_heap_size.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, int64_t(0), [](replica::column_family& cf) {
            return accumulate_on_active_memtables(cf, [] (replica::memtable& active_memtable) {
                return active_memtable.region().occupancy().total_space();
            });
        }, std::plus<int64_t>());
    });

    cf::get_memtable_live_data_size.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, req->get_path_param("name"), int64_t(0), [](replica::column_family& cf) {
            return accumulate_on_active_memtables(cf, [] (replica::memtable& active_memtable) {
                return active_memtable.region().occupancy().used_space();
            });
        }, std::plus<int64_t>());
    });

    cf::get_all_memtable_live_data_size.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, int64_t(0), [](replica::column_family& cf) {
            return accumulate_on_active_memtables(cf, [] (replica::memtable& active_memtable) {
                return active_memtable.region().occupancy().used_space();
            });
        }, std::plus<int64_t>());
    });

    cf::get_cf_all_memtables_on_heap_size.set(r, [] (const_req req) {
        return 0;
    });

    cf::get_all_cf_all_memtables_on_heap_size.set(r, [] (const_req req) {
        return 0;
    });

    cf::get_cf_all_memtables_off_heap_size.set(r, [&db] (std::unique_ptr<http::request> req) {
        warn(unimplemented::cause::INDEXES);
        return map_reduce_cf(db, req->get_path_param("name"), int64_t(0), [](replica::column_family& cf) {
            return cf.occupancy().total_space();
        }, std::plus<int64_t>());
    });

    cf::get_all_cf_all_memtables_off_heap_size.set(r, [&db] (std::unique_ptr<http::request> req) {
        warn(unimplemented::cause::INDEXES);
        return db.map_reduce0([](const replica::database& db){
            return db.dirty_memory_region_group().real_memory_used();
        }, int64_t(0), std::plus<int64_t>()).then([](int res) {
            return make_ready_future<json::json_return_type>(res);
        });
    });

    cf::get_cf_all_memtables_live_data_size.set(r, [&db] (std::unique_ptr<http::request> req) {
        warn(unimplemented::cause::INDEXES);
        return map_reduce_cf(db, req->get_path_param("name"), int64_t(0), [](replica::column_family& cf) {
            return cf.occupancy().used_space();
        }, std::plus<int64_t>());
    });

    cf::get_all_cf_all_memtables_live_data_size.set(r, [&db] (std::unique_ptr<http::request> req) {
        warn(unimplemented::cause::INDEXES);
        return map_reduce_cf(db, int64_t(0), [](replica::column_family& cf) {
            return accumulate_on_active_memtables(cf, [] (replica::memtable& active_memtable) {
                return active_memtable.region().occupancy().used_space();
            });
        }, std::plus<int64_t>());
    });

    cf::get_memtable_switch_count.set(r, [&db] (std::unique_ptr<http::request> req) {
        return get_cf_stats(db, req->get_path_param("name") ,&replica::column_family_stats::memtable_switch_count);
    });

    cf::get_all_memtable_switch_count.set(r, [&db] (std::unique_ptr<http::request> req) {
        return get_cf_stats(db, &replica::column_family_stats::memtable_switch_count);
    });

    // FIXME: this refers to partitions, not rows.
    cf::get_estimated_row_size_histogram.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, req->get_path_param("name"), utils::estimated_histogram(0), [](replica::column_family& cf) {
            utils::estimated_histogram res(0);
            for (auto sstables = cf.get_sstables(); auto& i : *sstables) {
                res.merge(i->get_stats_metadata().estimated_partition_size);
            }
            return res;
        },
        utils::estimated_histogram_merge, utils_json::estimated_histogram());
    });

    // FIXME: this refers to partitions, not rows.
    cf::get_estimated_row_count.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, req->get_path_param("name"), int64_t(0), [](replica::column_family& cf) {
            uint64_t res = 0;
            for (auto sstables = cf.get_sstables(); auto& i : *sstables) {
                res += i->get_stats_metadata().estimated_partition_size.count();
            }
            return res;
        },
        std::plus<uint64_t>());
    });

    cf::get_estimated_column_count_histogram.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, req->get_path_param("name"), utils::estimated_histogram(0), [](replica::column_family& cf) {
            utils::estimated_histogram res(0);
            for (auto sstables = cf.get_sstables(); auto& i : *sstables) {
                res.merge(i->get_stats_metadata().estimated_cells_count);
            }
            return res;
        },
        utils::estimated_histogram_merge, utils_json::estimated_histogram());
    });

    cf::get_all_compression_ratio.set(r, [] (std::unique_ptr<http::request> req) {
        //TBD
        unimplemented();
        return make_ready_future<json::json_return_type>(0);
    });

    cf::get_pending_flushes.set(r, [&db] (std::unique_ptr<http::request> req) {
        return get_cf_stats(db, req->get_path_param("name") ,&replica::column_family_stats::pending_flushes);
    });

    cf::get_all_pending_flushes.set(r, [&db] (std::unique_ptr<http::request> req) {
        return get_cf_stats(db, &replica::column_family_stats::pending_flushes);
    });

    cf::get_read.set(r, [&db] (std::unique_ptr<http::request> req) {
        return get_cf_stats_count(db, req->get_path_param("name") ,&replica::column_family_stats::reads);
    });

    cf::get_all_read.set(r, [&db] (std::unique_ptr<http::request> req) {
        return get_cf_stats_count(db, &replica::column_family_stats::reads);
    });

    cf::get_write.set(r, [&db] (std::unique_ptr<http::request> req) {
        return get_cf_stats_count(db, req->get_path_param("name") ,&replica::column_family_stats::writes);
    });

    cf::get_all_write.set(r, [&db] (std::unique_ptr<http::request> req) {
        return get_cf_stats_count(db, &replica::column_family_stats::writes);
    });

    cf::get_read_latency_histogram_depricated.set(r, [&db] (std::unique_ptr<http::request> req) {
        return get_cf_histogram(db, req->get_path_param("name"), &replica::column_family_stats::reads);
    });

    cf::get_read_latency_histogram.set(r, [&db] (std::unique_ptr<http::request> req) {
        return get_cf_rate_and_histogram(db, req->get_path_param("name"), &replica::column_family_stats::reads);
    });

    cf::get_read_latency.set(r, [&db] (std::unique_ptr<http::request> req) {
        return get_cf_stats_sum(db, req->get_path_param("name") ,&replica::column_family_stats::reads);
    });

    cf::get_write_latency.set(r, [&db] (std::unique_ptr<http::request> req) {
        return get_cf_stats_sum(db, req->get_path_param("name") ,&replica::column_family_stats::writes);
    });

    cf::get_all_read_latency_histogram_depricated.set(r, [&db] (std::unique_ptr<http::request> req) {
        return get_cf_histogram(db, &replica::column_family_stats::writes);
    });

    cf::get_all_read_latency_histogram.set(r, [&db] (std::unique_ptr<http::request> req) {
        return get_cf_rate_and_histogram(db, &replica::column_family_stats::writes);
    });

    cf::get_write_latency_histogram_depricated.set(r, [&db] (std::unique_ptr<http::request> req) {
        return get_cf_histogram(db, req->get_path_param("name"), &replica::column_family_stats::writes);
    });

    cf::get_write_latency_histogram.set(r, [&db] (std::unique_ptr<http::request> req) {
        return get_cf_rate_and_histogram(db, req->get_path_param("name"), &replica::column_family_stats::writes);
    });

    cf::get_all_write_latency_histogram_depricated.set(r, [&db] (std::unique_ptr<http::request> req) {
        return get_cf_histogram(db, &replica::column_family_stats::writes);
    });

    cf::get_all_write_latency_histogram.set(r, [&db] (std::unique_ptr<http::request> req) {
        return get_cf_rate_and_histogram(db, &replica::column_family_stats::writes);
    });

    cf::get_pending_compactions.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, req->get_path_param("name"), int64_t(0), [](replica::column_family& cf) {
            return cf.estimate_pending_compactions();
        }, std::plus<int64_t>());
    });

    cf::get_all_pending_compactions.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, int64_t(0), [](replica::column_family& cf) {
            return cf.estimate_pending_compactions();
        }, std::plus<int64_t>());
    });

    cf::get_live_ss_table_count.set(r, [&db] (std::unique_ptr<http::request> req) {
        return get_cf_stats(db, req->get_path_param("name"), &replica::column_family_stats::live_sstable_count);
    });

    cf::get_all_live_ss_table_count.set(r, [&db] (std::unique_ptr<http::request> req) {
        return get_cf_stats(db, &replica::column_family_stats::live_sstable_count);
    });

    cf::get_unleveled_sstables.set(r, [&db] (std::unique_ptr<http::request> req) {
        return get_cf_unleveled_sstables(db, req->get_path_param("name"));
    });

    cf::get_live_disk_space_used.set(r, [&db] (std::unique_ptr<http::request> req) {
        return sum_disk_space_used(db, req->get_path_param("name"), false);
    });

    cf::get_all_live_disk_space_used.set(r, [&db] (std::unique_ptr<http::request> req) {
        return sum_disk_space_used(db, false);
    });

    cf::get_total_disk_space_used.set(r, [&db] (std::unique_ptr<http::request> req) {
        return sum_disk_space_used(db, req->get_path_param("name"), true);
    });

    cf::get_all_total_disk_space_used.set(r, [&db] (std::unique_ptr<http::request> req) {
        return sum_disk_space_used(db, true);
    });

    // FIXME: this refers to partitions, not rows.
    cf::get_min_row_size.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, req->get_path_param("name"), INT64_MAX, min_partition_size, min_int64);
    });

    // FIXME: this refers to partitions, not rows.
    cf::get_all_min_row_size.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, INT64_MAX, min_partition_size, min_int64);
    });

    // FIXME: this refers to partitions, not rows.
    cf::get_max_row_size.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, req->get_path_param("name"), int64_t(0), max_partition_size, max_int64);
    });

    // FIXME: this refers to partitions, not rows.
    cf::get_all_max_row_size.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, int64_t(0), max_partition_size, max_int64);
    });

    // FIXME: this refers to partitions, not rows.
    cf::get_mean_row_size.set(r, [&db] (std::unique_ptr<http::request> req) {
        // Cassandra 3.x mean values are truncated as integrals.
        return map_reduce_cf(db, req->get_path_param("name"), integral_ratio_holder(), mean_partition_size, std::plus<integral_ratio_holder>());
    });

    // FIXME: this refers to partitions, not rows.
    cf::get_all_mean_row_size.set(r, [&db] (std::unique_ptr<http::request> req) {
        // Cassandra 3.x mean values are truncated as integrals.
        return map_reduce_cf(db, integral_ratio_holder(), mean_partition_size, std::plus<integral_ratio_holder>());
    });

    cf::get_bloom_filter_false_positives.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, req->get_path_param("name"), uint64_t(0), [] (replica::column_family& cf) {
            auto sstables = cf.get_sstables();
            return std::accumulate(sstables->begin(), sstables->end(), uint64_t(0), [](uint64_t s, auto& sst) {
                return s + sst->filter_get_false_positive();
            });
        }, std::plus<uint64_t>());
    });

    cf::get_all_bloom_filter_false_positives.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, uint64_t(0), [] (replica::column_family& cf) {
            auto sstables = cf.get_sstables();
            return std::accumulate(sstables->begin(), sstables->end(), uint64_t(0), [](uint64_t s, auto& sst) {
                return s + sst->filter_get_false_positive();
            });
        }, std::plus<uint64_t>());
    });

    cf::get_recent_bloom_filter_false_positives.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, req->get_path_param("name"), uint64_t(0), [] (replica::column_family& cf) {
            auto sstables = cf.get_sstables();
            return std::accumulate(sstables->begin(), sstables->end(), uint64_t(0), [](uint64_t s, auto& sst) {
                return s + sst->filter_get_recent_false_positive();
            });
        }, std::plus<uint64_t>());
    });

    cf::get_all_recent_bloom_filter_false_positives.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, uint64_t(0), [] (replica::column_family& cf) {
            auto sstables = cf.get_sstables();
            return std::accumulate(sstables->begin(), sstables->end(), uint64_t(0), [](uint64_t s, auto& sst) {
                return s + sst->filter_get_recent_false_positive();
            });
        }, std::plus<uint64_t>());
    });

    cf::get_bloom_filter_false_ratio.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, req->get_path_param("name"), ratio_holder(), [] (replica::column_family& cf) {
            return std::ranges::fold_left(*cf.get_sstables() | std::views::transform(filter_false_positive_as_ratio_holder), ratio_holder(), std::plus{});
        }, std::plus<>());
    });

    cf::get_all_bloom_filter_false_ratio.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, ratio_holder(), [] (replica::column_family& cf) {
            return std::ranges::fold_left(*cf.get_sstables() | std::views::transform(filter_false_positive_as_ratio_holder), ratio_holder(), std::plus{});
        }, std::plus<>());
    });

    cf::get_recent_bloom_filter_false_ratio.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, req->get_path_param("name"), ratio_holder(), [] (replica::column_family& cf) {
            return std::ranges::fold_left(*cf.get_sstables() | std::views::transform(filter_recent_false_positive_as_ratio_holder), ratio_holder(), std::plus{});
        }, std::plus<>());
    });

    cf::get_all_recent_bloom_filter_false_ratio.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, ratio_holder(), [] (replica::column_family& cf) {
            return std::ranges::fold_left(*cf.get_sstables() | std::views::transform(filter_recent_false_positive_as_ratio_holder), ratio_holder(), std::plus{});
        }, std::plus<>());
    });

    cf::get_bloom_filter_disk_space_used.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, req->get_path_param("name"), uint64_t(0), [] (replica::column_family& cf) {
            auto sstables = cf.get_sstables();
            return std::accumulate(sstables->begin(), sstables->end(), uint64_t(0), [](uint64_t s, auto& sst) {
                return s + sst->filter_size();
            });
        }, std::plus<uint64_t>());
    });

    cf::get_all_bloom_filter_disk_space_used.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, uint64_t(0), [] (replica::column_family& cf) {
            auto sstables = cf.get_sstables();
            return std::accumulate(sstables->begin(), sstables->end(), uint64_t(0), [](uint64_t s, auto& sst) {
                return s + sst->filter_size();
            });
        }, std::plus<uint64_t>());
    });

    cf::get_bloom_filter_off_heap_memory_used.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, req->get_path_param("name"), uint64_t(0), [] (replica::column_family& cf) {
            auto sstables = cf.get_sstables();
            return std::accumulate(sstables->begin(), sstables->end(), uint64_t(0), [](uint64_t s, auto& sst) {
                return s + sst->filter_memory_size();
            });
        }, std::plus<uint64_t>());
    });

    cf::get_all_bloom_filter_off_heap_memory_used.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, uint64_t(0), [] (replica::column_family& cf) {
            auto sstables = cf.get_sstables();
            return std::accumulate(sstables->begin(), sstables->end(), uint64_t(0), [](uint64_t s, auto& sst) {
                return s + sst->filter_memory_size();
            });
        }, std::plus<uint64_t>());
    });

    cf::get_index_summary_off_heap_memory_used.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, req->get_path_param("name"), uint64_t(0), [] (replica::column_family& cf) {
            auto sstables = cf.get_sstables();
            return std::accumulate(sstables->begin(), sstables->end(), uint64_t(0), [](uint64_t s, auto& sst) {
                return s + sst->get_summary().memory_footprint();
            });
        }, std::plus<uint64_t>());
    });

    cf::get_all_index_summary_off_heap_memory_used.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, uint64_t(0), [] (replica::column_family& cf) {
            auto sstables = cf.get_sstables();
            return std::accumulate(sstables->begin(), sstables->end(), uint64_t(0), [](uint64_t s, auto& sst) {
                return s + sst->get_summary().memory_footprint();
            });
        }, std::plus<uint64_t>());
    });

    cf::get_compression_metadata_off_heap_memory_used.set(r, [] (std::unique_ptr<http::request> req) {
        //TBD
        // FIXME
        // We are missing the off heap memory calculation
        // Return 0 is the wrong value. It's a work around
        // until the memory calculation will be available
        //auto id = get_uuid(req->get_path_param("name"), ctx.db.local());
        return make_ready_future<json::json_return_type>(0);
    });

    cf::get_all_compression_metadata_off_heap_memory_used.set(r, [] (std::unique_ptr<http::request> req) {
        //TBD
        unimplemented();
        return make_ready_future<json::json_return_type>(0);
    });

    cf::get_speculative_retries.set(r, [] (std::unique_ptr<http::request> req) {
        //TBD
        unimplemented();
        //auto id = get_uuid(req->get_path_param("name"), ctx.db.local());
        return make_ready_future<json::json_return_type>(0);
    });

    cf::get_all_speculative_retries.set(r, [] (std::unique_ptr<http::request> req) {
        //TBD
        unimplemented();
        return make_ready_future<json::json_return_type>(0);
    });

    cf::get_key_cache_hit_rate.set(r, [] (std::unique_ptr<http::request> req) {
        //TBD
        unimplemented();
        //auto id = get_uuid(req->get_path_param("name"), ctx.db.local());
        return make_ready_future<json::json_return_type>(0);
    });

    cf::get_row_cache_hit_out_of_range.set(r, [] (std::unique_ptr<http::request> req) {
        //TBD
        unimplemented();
        //auto id = get_uuid(req->get_path_param("name"), ctx.db.local());
        return make_ready_future<json::json_return_type>(0);
    });

    cf::get_all_row_cache_hit_out_of_range.set(r, [] (std::unique_ptr<http::request> req) {
        //TBD
        unimplemented();
        return make_ready_future<json::json_return_type>(0);
    });

    cf::get_row_cache_hit.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf_raw(db, req->get_path_param("name"), utils::rate_moving_average(), [](const replica::column_family& cf) {
            return utils::rate_moving_average{.count = cf.get_row_cache().stats().hits};
        }, std::plus<utils::rate_moving_average>()).then([](const utils::rate_moving_average& m) {
            return make_ready_future<json::json_return_type>(meter_to_json(m));
        });
    });

    cf::get_all_row_cache_hit.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf_raw(db, utils::rate_moving_average(), [](const replica::column_family& cf) {
            return utils::rate_moving_average{.count = cf.get_row_cache().stats().hits};
        }, std::plus<utils::rate_moving_average>()).then([](const utils::rate_moving_average& m) {
            return make_ready_future<json::json_return_type>(meter_to_json(m));
        });
    });

    cf::get_row_cache_miss.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf_raw(db, req->get_path_param("name"), utils::rate_moving_average(), [](const replica::column_family& cf) {
            return utils::rate_moving_average{.count = cf.get_row_cache().stats().misses};
        }, std::plus<utils::rate_moving_average>()).then([](const utils::rate_moving_average& m) {
            return make_ready_future<json::json_return_type>(meter_to_json(m));
        });
    });

    cf::get_all_row_cache_miss.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf_raw(db, utils::rate_moving_average(), [](const replica::column_family& cf) {
            return utils::rate_moving_average{.count = cf.get_row_cache().stats().misses};
        }, std::plus<utils::rate_moving_average>()).then([](const utils::rate_moving_average& m) {
            return make_ready_future<json::json_return_type>(meter_to_json(m));
        });

    });

    cf::get_cas_prepare.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf_time_histogram(db, req->get_path_param("name"), [](const replica::column_family& cf) {
            return cf.get_stats().cas_prepare.histogram();
        });
    });

    cf::get_cas_propose.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf_time_histogram(db, req->get_path_param("name"), [](const replica::column_family& cf) {
            return cf.get_stats().cas_accept.histogram();
        });
    });

    cf::get_cas_commit.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf_time_histogram(db, req->get_path_param("name"), [](const replica::column_family& cf) {
            return cf.get_stats().cas_learn.histogram();
        });
    });

    cf::get_sstables_per_read_histogram.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, req->get_path_param("name"), utils::estimated_histogram(0), [](replica::column_family& cf) {
            return cf.get_stats().estimated_sstable_per_read;
        },
        utils::estimated_histogram_merge, utils_json::estimated_histogram());
    });

    cf::get_tombstone_scanned_histogram.set(r, [] (std::unique_ptr<http::request> req) {
        // Not collected; kept so that clients get an empty histogram.
        return make_ready_future<json::json_return_type>(to_json(utils::time_estimated_histogram()));
    });

    cf::get_live_scanned_histogram.set(r, [] (std::unique_ptr<http::request> req) {
        // Not collected; kept so that clients get an empty histogram.
        return make_ready_future<json::json_return_type>(to_json(utils::time_estimated_histogram()));
    });

    cf::get_col_update_time_delta_histogram.set(r, [] (std::unique_ptr<http::request> req) {
        //TBD
        unimplemented();
        //auto id = get_uuid(req->get_path_param("name"), ctx.db.local());
        std::vector<double> res;
        return make_ready_future<json::json_return_type>(res);
    });

    cf::get_auto_compaction.set(r, [&db] (const_req req) {
        auto uuid = parse_table_info(req.get_path_param("name"), db.local()).id;
        replica::column_family& cf = db.local().find_column_family(uuid);
        return !cf.is_auto_compaction_disabled_by_user();
    });

    cf::enable_auto_compaction.set(r, [&db](std::unique_ptr<http::request> req) {
        apilog.info("column_family/enable_auto_compaction: name={}", req->get_path_param("name"));
        auto ti = parse_table_info(req->get_path_param("name"), db.local());
        return set_tables_autocompaction(db, {std::move(ti)}, true);
    });

    cf::disable_auto_compaction.set(r, [&db](std::unique_ptr<http::request> req) {
        apilog.info("column_family/disable_auto_compaction: name={}", req->get_path_param("name"));
        auto ti = parse_table_info(req->get_path_param("name"), db.local());
        return set_tables_autocompaction(db, {std::move(ti)}, false);
    });

    ss::enable_auto_compaction.set(r, [&ctx, &db](std::unique_ptr<http::request> req) {
        auto [keyspace, tables] = parse_table_infos(ctx, *req);
        apilog.info("enable_auto_compaction: keyspace={} tables={}", keyspace, tables);
        return set_tables_autocompaction(db, std::move(tables), true);
    });

    ss::disable_auto_compaction.set(r, [&ctx, &db](std::unique_ptr<http::request> req) {
        auto [keyspace, tables] = parse_table_infos(ctx, *req);
        apilog.info("disable_auto_compaction: keyspace={} tables={}", keyspace, tables);
        return set_tables_autocompaction(db, std::move(tables), false);
    });

    cf::get_tombstone_gc.set(r, [&db] (const_req req) {
        auto uuid = parse_table_info(req.get_path_param("name"), db.local()).id;
        replica::table& t = db.local().find_column_family(uuid);
        return t.tombstone_gc_enabled();
    });

    cf::enable_tombstone_gc.set(r, [&db](std::unique_ptr<http::request> req) {
        apilog.info("column_family/enable_tombstone_gc: name={}", req->get_path_param("name"));
        auto ti = parse_table_info(req->get_path_param("name"), db.local());
        return set_tables_tombstone_gc(db, {std::move(ti)}, true);
    });

    cf::disable_tombstone_gc.set(r, [&db](std::unique_ptr<http::request> req) {
        apilog.info("column_family/disable_tombstone_gc: name={}", req->get_path_param("name"));
        auto ti = parse_table_info(req->get_path_param("name"), db.local());
        return set_tables_tombstone_gc(db, {std::move(ti)}, false);
    });

    ss::enable_tombstone_gc.set(r, [&ctx, &db](std::unique_ptr<http::request> req) {
        auto [keyspace, tables] = parse_table_infos(ctx, *req);
        apilog.info("enable_tombstone_gc: keyspace={} tables={}", keyspace, tables);
        return set_tables_tombstone_gc(db, std::move(tables), true);
    });

    ss::disable_tombstone_gc.set(r, [&ctx, &db](std::unique_ptr<http::request> req) {
        auto [keyspace, tables] = parse_table_infos(ctx, *req);
        apilog.info("disable_tombstone_gc: keyspace={} tables={}", keyspace, tables);
        return set_tables_tombstone_gc(db, std::move(tables), false);
    });

    cf::get_compression_metadata_off_heap_memory_used.set(r, [](const_req) {
        // FIXME
        // Currently there are no information on the compression
        // metadata, so we return 0
        return 0;
    });

    cf::get_compression_parameters.set(r, [](const_req) {
        // FIXME
        // Currently there are no compression parameters available
        // so we return an empty map
        return std::vector<sstring>();
    });

    cf::get_compression_ratio.set(r, [&db](std::unique_ptr<http::request> req) {
        auto uuid = parse_table_info(req->get_path_param("name"), db.local()).id;

        return db.map_reduce(sum_ratio<double>(), [uuid](replica::database& db) {
            replica::column_family& cf = db.find_column_family(uuid);
            return make_ready_future<double>(get_compression_ratio(cf));
        }).then([] (const double& result) {
            return make_ready_future<json::json_return_type>(result);
        });
    });

    cf::get_read_latency_estimated_histogram.set(r, [&db](std::unique_ptr<http::request> req) {
        return map_reduce_cf_time_histogram(db, req->get_path_param("name"), [](const replica::column_family& cf) {
            return cf.get_stats().reads.histogram();
        });
    });

    cf::get_write_latency_estimated_histogram.set(r, [&db](std::unique_ptr<http::request> req) {
        return map_reduce_cf_time_histogram(db, req->get_path_param("name"), [](const replica::column_family& cf) {
            return cf.get_stats().writes.histogram();
        });
    });

    cf::set_compaction_strategy_class.set(r, [&db](std::unique_ptr<http::request> req) {
        auto ti = parse_table_info(req->get_path_param("name"), db.local());
        sstring strategy = req->get_query_param("class_name");
        apilog.info("column_family/set_compaction_strategy_class: name={} strategy={}", req->get_path_param("name"), strategy);
        return for_tables_on_all_shards(db, {std::move(ti)}, [strategy] (replica::table& cf) {
            cf.set_compaction_strategy(compaction::compaction_strategy::type(strategy));
            return make_ready_future<>();
        });
    });

    cf::get_compaction_strategy_class.set(r, [&db](const_req req) {
        return db.local().find_column_family(parse_table_info(req.get_path_param("name"), db.local()).id).get_compaction_strategy().name();
    });

    cf::set_compression_parameters.set(r, [](std::unique_ptr<http::request> req) {
        // TBD
        unimplemented();
        return make_ready_future<json::json_return_type>(json_void());
    });

    cf::set_crc_check_chance.set(r, [](std::unique_ptr<http::request> req) {
        // TBD
        unimplemented();
        return make_ready_future<json::json_return_type>(json_void());
    });

    cf::get_sstable_count_per_level.set(r, [&db](std::unique_ptr<http::request> req) {
        return map_reduce_cf_raw(db, req->get_path_param("name"), std::vector<uint64_t>(), [](const replica::column_family& cf) {
            return cf.sstable_count_per_level();
        }, concat_sstable_count_per_level).then([](const std::vector<uint64_t>& res) {
            return make_ready_future<json::json_return_type>(res);
        });
    });

    cf::get_sstables_for_key.set(r, [&db](std::unique_ptr<http::request> req) {
        auto key = req->get_query_param("key");
        auto uuid = parse_table_info(req->get_path_param("name"), db.local()).id;

        return db.map_reduce0([key, uuid] (replica::database& db) -> future<std::unordered_set<sstring>> {
            auto sstables = co_await db.find_column_family(uuid).get_sstables_by_partition_key(key);
            co_return sstables | std::views::transform([] (auto s) -> sstring { return fmt::to_string(s->get_filename()); }) | std::ranges::to<std::unordered_set>();
        }, std::unordered_set<sstring>(),
        [](std::unordered_set<sstring> a, std::unordered_set<sstring>&& b) mutable {
            a.merge(b);
            return a;
        }).then([](const std::unordered_set<sstring>& res) {
            return make_ready_future<json::json_return_type>(res | std::ranges::to<std::vector>());
        });
    });


    cf::toppartitions.set(r, [&db] (std::unique_ptr<http::request> req) {
        auto name = req->get_path_param("name");
        auto [ks, cf] = parse_fully_qualified_cf_name(name);

        auto duration = get_query_param<std::chrono::milliseconds>(*req, "duration", 1000ms);
        auto capacity = get_query_param<unsigned>(*req, "capacity", 256);
        // Each shard's samplers are sized by capacity, and a zero-capacity one asserts on its first key.
        if (capacity == 0) {
            throw bad_param_exception("capacity must be positive");
        }
        // Clamped rather than rejected: capacity used to be ignored (always 256), so existing callers keep working.
        if (capacity > db::toppartitions_query::max_capacity) {
            apilog.warn("toppartitions query: capacity {} is above the maximum, using {}", capacity, db::toppartitions_query::max_capacity);
            capacity = db::toppartitions_query::max_capacity;
        }
        auto list_size = get_query_param<unsigned>(*req, "list_size", 10);

        apilog.info("toppartitions query: name={} duration={} list_size={} capacity={}",
            name, duration, list_size, capacity);

        return seastar::do_with(db::toppartitions_query(db, {{ks, cf}}, {}, duration, list_size, capacity), [] (db::toppartitions_query& q) {
            return run_toppartitions_query(q, true);
        });
    });

    ss::toppartitions_generic.set(r, [&db] (std::unique_ptr<http::request> req) {
        return rest_toppartitions_generic(db, std::move(req));
    });

    cf::force_major_compaction.set(r, [&ctx, &db](std::unique_ptr<http::request> req) -> future<json::json_return_type> {
        if (!req->get_query_param("split_output").empty()) {
            fail(unimplemented::cause::API);
        }
        auto [ks, cf] = parse_fully_qualified_cf_name(req->get_path_param("name"));
        auto flush = get_query_param<bool>(*req, "flush_memtables", true);
        auto consider_only_existing_data = get_query_param<bool>(*req, "consider_only_existing_data");
        apilog.info("column_family/force_major_compaction: name={} flush={} consider_only_existing_data={}", req->get_path_param("name"), flush, consider_only_existing_data);

        auto keyspace = validate_keyspace(ctx, ks);
        std::vector<table_info> table_infos = {table_info{
            .name = cf,
            .id = db.local().find_uuid(ks, cf)
        }};

        auto& compaction_module = db.local().get_compaction_manager().get_task_manager_module();
        std::optional<compaction::flush_mode> fmopt;
        if (!flush && !consider_only_existing_data) {
            fmopt = compaction::flush_mode::skip;
        }
        auto task = co_await compaction_module.start_major_keyspace_compaction(db, std::move(keyspace), std::move(table_infos), fmopt, consider_only_existing_data);
        co_await task->done();
        co_return json_void();
    });

    ss::get_load.set(r, [&db] (std::unique_ptr<http::request> req) {
        return node_disk_space_used(db);
    });
    ss::get_metrics_load.set(r, [&db] (std::unique_ptr<http::request> req) {
        return node_disk_space_used(db);
    });

    ss::get_keyspaces.set(r, [&db] (const_req req) {
        auto type = req.get_query_param("type");
        auto replication = req.get_query_param("replication");
        const auto consistency = parse_keyspace_consistency_filter(req.get_query_param("consistency"));
        std::vector<sstring> keyspaces;
        if (type == "user") {
            keyspaces = db.local().get_user_keyspaces();
        } else if (type == "non_local_strategy") {
            keyspaces = db.local().get_non_local_strategy_keyspaces();
        } else {
            keyspaces = db.local().get_all_keyspaces();
        }
        if (consistency != keyspace_consistency_filter::all) {
            const auto wanted = to_consistency_config_option(consistency);
            std::erase_if(keyspaces, [&db, wanted] (const sstring& ks) {
                // A keyspace without the consistency option is eventually consistent.
                const auto option = db.local().find_keyspace(ks).metadata()->consistency_option();
                return option.value_or(data_dictionary::consistency_config_option::eventual) != wanted;
            });
        }
        if (replication.empty() || replication == "all") {
            return keyspaces;
        }
        const auto want_tablets = replication == "tablets";
        return keyspaces | std::views::filter([&db, want_tablets] (const sstring& ks) {
            return db.local().find_keyspace(ks).get_replication_strategy().uses_tablets() == want_tablets;
        }) | std::ranges::to<std::vector>();
    });

    hs::get_highest_supported_sstable_version.set(r, [&db] (std::unique_ptr<http::request> req) {
        return smp::submit_to(0, [&db] {
            auto format = db.local().get_user_sstables_manager().get_highest_supported_format();
            return make_ready_future<json::json_return_type>(seastar::to_sstring(format));
        });
    });

    hs::get_chosen_sstable_version.set(r, [&db] (std::unique_ptr<http::request> req) {
        return smp::submit_to(0, [&db] {
            auto format = db.local().get_user_sstables_manager().choose_default_sstable_version();
            return make_ready_future<json::json_return_type>(seastar::to_sstring(format));
        });
    });

    hs::drop_sstable_caches.set(r, [&db] (std::unique_ptr<http::request> req) {
        apilog.info("Dropping sstable caches");
        return db.invoke_on_all([] (replica::database& db) {
            return db.drop_caches();
        }).then([] {
            apilog.info("Caches dropped");
            return make_ready_future<json::json_return_type>(json_void());
        });
    });

    ss::force_flush.set(r, [&db] (std::unique_ptr<http::request> req) -> future<json::json_return_type> {
        apilog.info("flush all tables");
        co_await db.invoke_on_all([] (replica::database& db) {
            return db.flush_all_tables();
        });
        co_return json_void();
    });

    ss::force_keyspace_flush.set(r, [&ctx, &db] (std::unique_ptr<http::request> req) -> future<json::json_return_type> {
        auto [keyspace, table_infos] = parse_table_infos(ctx, *req);
        apilog.info("perform_keyspace_flush: keyspace={} tables={}", keyspace, table_infos);
        co_await replica::database::flush_tables_on_all_shards(db, std::move(table_infos));
        co_return json_void();
    });

    // FIXME: incremental backups are deprecated; remove support for them in a future release (SCYLLADB-5498).
    ss::is_incremental_backups_enabled.set(r, [&db] (std::unique_ptr<http::request> req) {
        // If this is issued in parallel with an ongoing change, we may see values not agreeing.
        // Reissuing is asking for trouble, so we will just return true upon seeing any true value.
        return db.map_reduce(adder<bool>(), [] (replica::database& db) {
            for (auto& pair: db.get_keyspaces()) {
                auto& ks = *pair.second;
                if (ks.incremental_backups_enabled()) {
                    return true;
                }
            }
            return false;
        }).then([] (bool val) {
            return make_ready_future<json::json_return_type>(val);
        });
    });

    // FIXME: incremental backups are deprecated; remove support for them in a future release (SCYLLADB-5498).
    ss::set_incremental_backups_enabled.set(r, [&db] (std::unique_ptr<http::request> req) {
        bool value = get_query_param<bool>(*req, "value");
        if (value) {
            apilog.warn("Enabling incremental backups, but this feature is deprecated"
                    " and support for it may be removed in a future release.");
        }
        return db.invoke_on_all([value] (replica::database& db) {
            db.set_enable_incremental_backups(value);

            // Change both KS and CF, so they are in sync.
            for (auto& pair: db.get_keyspaces()) {
                auto& ks = *pair.second;
                ks.set_incremental_backups(value && !ks.metadata()->get_storage_options().is_object_storage_type());
            }

            db.get_tables_metadata().for_each_table([&] (table_id, lw_shared_ptr<replica::table> table) {
                table->set_incremental_backups(value && !table->get_storage_options().is_object_storage_type());
            });
        }).then([] {
            return make_ready_future<json::json_return_type>(json_void());
        });
    });

    ss::logstor_compaction.set(r, [&db] (std::unique_ptr<http::request> req) -> future<json::json_return_type> {
        bool major = get_query_param<bool>(*req, "major");
        apilog.info("logstor_compaction: major={}", major);
        co_await replica::database::trigger_logstor_compaction_on_all_shards(db, major);
        co_return json_void();
    });

    ss::sstable_info.set(r, [&db] (std::unique_ptr<http::request> req) {
        return sstable_info(db, std::move(req));
    });

    ss::drop_quarantined_sstables.set(r, [&ctx, &db] (std::unique_ptr<http::request> req) {
        return drop_quarantined_sstables(ctx, db, std::move(req));
    });

    cm::get_pending_tasks_by_table.set(r, [&db] (std::unique_ptr<http::request> req) {
        return db.map_reduce0([](replica::database& db) {
            return do_with(std::unordered_map<std::pair<sstring, sstring>, uint64_t, utils::tuple_hash>(), [&db](std::unordered_map<std::pair<sstring, sstring>, uint64_t, utils::tuple_hash>& tasks) {
                return db.get_tables_metadata().for_each_table_gently([&tasks] (table_id, lw_shared_ptr<replica::table> table) -> future<> {
                    replica::table& cf = *table.get();
                    tasks[std::make_pair(cf.schema()->ks_name(), cf.schema()->cf_name())] = co_await cf.estimate_pending_compactions();
                }).then([&tasks] {
                    return std::move(tasks);
                });
            });
        }, std::unordered_map<std::pair<sstring, sstring>, uint64_t, utils::tuple_hash>(), [] (auto&& a, const auto& b) {
            for (auto&& i : b) {
                if (i.second) {
                    a[i.first] += i.second;
                }
            }
            return std::move(a);
        }).then(
                [](const std::unordered_map<std::pair<sstring, sstring>, uint64_t, utils::tuple_hash>& task_map) {
            std::vector<cm::pending_compaction> res;
            res.reserve(task_map.size());
            for (auto i : task_map) {
                cm::pending_compaction task;
                task.ks = i.first.first;
                task.cf = i.first.second;
                task.task = i.second;
                res.emplace_back(std::move(task));
            }
            return make_ready_future<json::json_return_type>(res);
        });
    });

    cm::get_pending_tasks.set(r, [&db] (std::unique_ptr<http::request> req) {
        return map_reduce_cf(db, int64_t(0), [](replica::column_family& cf) {
            return cf.estimate_pending_compactions();
        }, std::plus<int64_t>());
    });
}

void unset_column_family(http_context& ctx, routes& r) {
    cf::get_column_family_name.unset(r);
    cf::get_column_family.unset(r);
    cf::get_column_family_name_keyspace.unset(r);
    cf::get_memtable_columns_count.unset(r);
    cf::get_all_memtable_columns_count.unset(r);
    cf::get_memtable_on_heap_size.unset(r);
    cf::get_all_memtable_on_heap_size.unset(r);
    cf::get_memtable_off_heap_size.unset(r);
    cf::get_all_memtable_off_heap_size.unset(r);
    cf::get_memtable_live_data_size.unset(r);
    cf::get_all_memtable_live_data_size.unset(r);
    cf::get_cf_all_memtables_on_heap_size.unset(r);
    cf::get_all_cf_all_memtables_on_heap_size.unset(r);
    cf::get_cf_all_memtables_off_heap_size.unset(r);
    cf::get_all_cf_all_memtables_off_heap_size.unset(r);
    cf::get_cf_all_memtables_live_data_size.unset(r);
    cf::get_all_cf_all_memtables_live_data_size.unset(r);
    cf::get_memtable_switch_count.unset(r);
    cf::get_all_memtable_switch_count.unset(r);
    cf::get_estimated_row_size_histogram.unset(r);
    cf::get_estimated_row_count.unset(r);
    cf::get_estimated_column_count_histogram.unset(r);
    cf::get_all_compression_ratio.unset(r);
    cf::get_pending_flushes.unset(r);
    cf::get_all_pending_flushes.unset(r);
    cf::get_read.unset(r);
    cf::get_all_read.unset(r);
    cf::get_write.unset(r);
    cf::get_all_write.unset(r);
    cf::get_read_latency_histogram_depricated.unset(r);
    cf::get_read_latency_histogram.unset(r);
    cf::get_read_latency.unset(r);
    cf::get_write_latency.unset(r);
    cf::get_all_read_latency_histogram_depricated.unset(r);
    cf::get_all_read_latency_histogram.unset(r);
    cf::get_write_latency_histogram_depricated.unset(r);
    cf::get_write_latency_histogram.unset(r);
    cf::get_all_write_latency_histogram_depricated.unset(r);
    cf::get_all_write_latency_histogram.unset(r);
    cf::get_pending_compactions.unset(r);
    cf::get_all_pending_compactions.unset(r);
    cf::get_live_ss_table_count.unset(r);
    cf::get_all_live_ss_table_count.unset(r);
    cf::get_unleveled_sstables.unset(r);
    cf::get_live_disk_space_used.unset(r);
    cf::get_all_live_disk_space_used.unset(r);
    cf::get_total_disk_space_used.unset(r);
    cf::get_all_total_disk_space_used.unset(r);
    cf::get_min_row_size.unset(r);
    cf::get_all_min_row_size.unset(r);
    cf::get_max_row_size.unset(r);
    cf::get_all_max_row_size.unset(r);
    cf::get_mean_row_size.unset(r);
    cf::get_all_mean_row_size.unset(r);
    cf::get_bloom_filter_false_positives.unset(r);
    cf::get_all_bloom_filter_false_positives.unset(r);
    cf::get_recent_bloom_filter_false_positives.unset(r);
    cf::get_all_recent_bloom_filter_false_positives.unset(r);
    cf::get_bloom_filter_false_ratio.unset(r);
    cf::get_all_bloom_filter_false_ratio.unset(r);
    cf::get_recent_bloom_filter_false_ratio.unset(r);
    cf::get_all_recent_bloom_filter_false_ratio.unset(r);
    cf::get_bloom_filter_disk_space_used.unset(r);
    cf::get_all_bloom_filter_disk_space_used.unset(r);
    cf::get_bloom_filter_off_heap_memory_used.unset(r);
    cf::get_all_bloom_filter_off_heap_memory_used.unset(r);
    cf::get_index_summary_off_heap_memory_used.unset(r);
    cf::get_all_index_summary_off_heap_memory_used.unset(r);
    cf::get_compression_metadata_off_heap_memory_used.unset(r);
    cf::get_all_compression_metadata_off_heap_memory_used.unset(r);
    cf::get_speculative_retries.unset(r);
    cf::get_all_speculative_retries.unset(r);
    cf::get_key_cache_hit_rate.unset(r);
    cf::get_row_cache_hit_out_of_range.unset(r);
    cf::get_all_row_cache_hit_out_of_range.unset(r);
    cf::get_row_cache_hit.unset(r);
    cf::get_all_row_cache_hit.unset(r);
    cf::get_row_cache_miss.unset(r);
    cf::get_all_row_cache_miss.unset(r);
    cf::get_cas_prepare.unset(r);
    cf::get_cas_propose.unset(r);
    cf::get_cas_commit.unset(r);
    cf::get_sstables_per_read_histogram.unset(r);
    cf::get_tombstone_scanned_histogram.unset(r);
    cf::get_live_scanned_histogram.unset(r);
    cf::get_col_update_time_delta_histogram.unset(r);
    cf::get_auto_compaction.unset(r);
    cf::enable_auto_compaction.unset(r);
    cf::disable_auto_compaction.unset(r);
    ss::enable_auto_compaction.unset(r);
    ss::disable_auto_compaction.unset(r);
    cf::get_tombstone_gc.unset(r);
    cf::enable_tombstone_gc.unset(r);
    cf::disable_tombstone_gc.unset(r);
    ss::enable_tombstone_gc.unset(r);
    ss::disable_tombstone_gc.unset(r);
    cf::get_compression_metadata_off_heap_memory_used.unset(r);
    cf::get_compression_parameters.unset(r);
    cf::get_compression_ratio.unset(r);
    cf::get_read_latency_estimated_histogram.unset(r);
    cf::get_write_latency_estimated_histogram.unset(r);
    cf::set_compaction_strategy_class.unset(r);
    cf::get_compaction_strategy_class.unset(r);
    cf::set_compression_parameters.unset(r);
    cf::set_crc_check_chance.unset(r);
    cf::get_sstable_count_per_level.unset(r);
    cf::get_sstables_for_key.unset(r);
    cf::toppartitions.unset(r);
    ss::toppartitions_generic.unset(r);
    cf::force_major_compaction.unset(r);
    ss::get_load.unset(r);
    ss::get_metrics_load.unset(r);
    ss::get_keyspaces.unset(r);
    hs::get_highest_supported_sstable_version.unset(r);
    hs::get_chosen_sstable_version.unset(r);
    hs::drop_sstable_caches.unset(r);
    ss::force_flush.unset(r);
    ss::force_keyspace_flush.unset(r);
    ss::is_incremental_backups_enabled.unset(r);
    ss::set_incremental_backups_enabled.unset(r);
    ss::logstor_compaction.unset(r);
    ss::sstable_info.unset(r);
    ss::drop_quarantined_sstables.unset(r);
    cm::get_pending_tasks_by_table.unset(r);
    cm::get_pending_tasks.unset(r);
}
}
