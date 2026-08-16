/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/consistency_level_type.hh"
#include "utils/assert.hh"
#include <boost/algorithm/string/split.hpp>
#include <boost/algorithm/string/classification.hpp>
#include <fmt/ranges.h>

#include "test/lib/cql_test_env.hh"
#include "test/perf/perf.hh"
#include <seastar/core/app-template.hh>
#include <seastar/testing/test_runner.hh>
#include "test/lib/random_utils.hh"
#include "db/config.hh"

#include "db/config.hh"
#include "schema/schema_builder.hh"
#include "types/map.hh"
#include "types/types.hh"
#include "service/storage_proxy.hh"
#include "db/config.hh"
#include "db/extensions.hh"
#include "db/tags/extension.hh"
#include "gms/gossiper.hh"
#include "audit/audit.hh"
#include "audit/audit_rule.hh"
#include "keys/keys.hh"
#include "dht/i_partitioner.hh"
#include "replica/database.hh"
#include <seastar/core/sleep.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/loop.hh>
#include <seastar/core/coroutine.hh>
#include "utils/chunked_vector.hh"
#include "transport/messages/result_message.hh"
#include <ranges>
#include <limits>

static const sstring table_name = "cf";

static bytes make_key(uint64_t sequence) {
    bytes b(bytes::initialized_later(), sizeof(sequence));
    auto i = b.begin();
    write<uint64_t>(i, sequence);
    return b;
};

static sstring make_collection_literal(unsigned n) {
    if (n == 0) {
        return "{}";
    }
    // Fixed blob value for all cells, similar to C0..C4 column values
    static constexpr std::string_view cell_value =
        "0x8f75da6b3dcec90c8a404fb9a5f6b0621e62d39c69ba5758e5f41b78311fbb26cc7a";
    sstring result = "{";
    for (unsigned i = 0; i < n; ++i) {
        if (i > 0) {
            result += ", ";
        }
        // Key is the 8-byte big-endian encoding of the cell index as a blob
        result += fmt::format("0x{:016x}: {}", i, cell_value);
    }
    result += "}";
    return result;
}

static constexpr std::string_view cell_values[] = {
    "0x8f75da6b3dcec90c8a404fb9a5f6b0621e62d39c69ba5758e5f41b78311fbb26cc7a",
    "0xa8761a2127160003033a8f4f3d1069b7833ebe24ef56b3beee728c2b686ca516fa51",
    "0x583449ce81bfebc2e1a695eb59aad5fcc74d6d7311fc6197b10693e1a161ca2e1c64",
    "0x62bcb1dbc0ff953abc703bcb63ea954f437064c0c45366799658bd6b91d0f92908d7",
    "0x222fcbe31ffa1e689540e1499b87fa3f9c781065fccd10e4772b4c7039c2efd0fb27",
};

static std::string_view cell_value(unsigned i) {
    return cell_values[i % std::size(cell_values)];
}

// How many partition reads the caches of all the shards served, and how many they had to go to the
// storage engine for. Both the row cache of an sstable backed table and the logstor cache of a
// logstor one count here, so this says which of the two paths a read test really measured.
struct cache_counters {
    uint64_t hits = 0;
    uint64_t misses = 0;

    static cache_counters sample(sharded<replica::database>& db) {
        return db.map_reduce0([] (replica::database& db) {
            const auto& stats = db.row_cache_tracker().get_stats();
            return cache_counters{.hits = stats.partition_hits, .misses = stats.partition_misses};
        }, cache_counters{}, [] (cache_counters a, cache_counters b) {
            return cache_counters{.hits = a.hits + b.hits, .misses = a.misses + b.misses};
        }).get();
    }
};

struct cache_result_mixin {
    double cache_hits = 0;
    double cache_misses = 0;
};

// What every measurement iteration reports, on top of the throughput and the CPU counters: the IO
// and the cache lookups one operation cost.
struct query_perf_result : public perf_result, public io_result_mixin, public cache_result_mixin {};

// The update function of the measurement loop. Like io_counters_updater, it holds the sample the
// previous iteration ended with, and is constructed right before the run it measures.
class query_stats_updater {
    sharded<replica::database>& _db;
    io_counters_updater _io;
    cache_counters _last_cache;
public:
    explicit query_stats_updater(sharded<replica::database>& db)
        : _db(db)
        , _last_cache(cache_counters::sample(db)) {
    }

    void operator()(query_perf_result& result, const executor_shard_stats& stats) {
        _io(result, stats);
        auto sample = cache_counters::sample(_db);
        result.cache_hits = double(sample.hits - _last_cache.hits) / stats.invocations;
        result.cache_misses = double(sample.misses - _last_cache.misses) / stats.invocations;
        _last_cache = sample;
    }
};

template <> struct fmt::formatter<query_perf_result> : fmt::formatter<string_view> {
    auto format(const query_perf_result& r, fmt::format_context& ctx) const -> decltype(ctx.out()) {
        return fmt::format_to(ctx.out(), "{:.2f} tps ({:5.1f} allocs/op, {:5.1f} logallocs/op, {:5.1f} tasks/op, {:5.1f} polls/op, {:7.0f} insns/op, {:7.0f} cycles/op, {:8} errors,"
                " {:5.2f} reads/op, {:8.0f} read bytes/op, {:5.2f} writes/op, {:8.0f} write bytes/op, {:5.2f} cache hits/op, {:5.2f} cache misses/op)",
                r.throughput, r.mallocs_per_op, r.logallocs_per_op, r.tasks_per_op, r.polls_per_op, r.instructions_per_op, r.cpu_cycles_per_op, r.errors,
                r.reads, r.read_bytes, r.writes, r.write_bytes, r.cache_hits, r.cache_misses);
    }
};

struct test_config {
    enum class run_mode { read, write, del };
    // Shape of the read issued by the clustering-key workload.
    //  partition: single-partition read spanning every clustering row
    //  slice:     read restricted by clustering bounds
    enum class clustering_query_kind { partition, slice };
    run_mode mode;
    unsigned partitions;
    unsigned concurrency;
    bool query_single_key;
    unsigned duration_in_seconds;
    bool counters;
    bool flush_memtables;
    unsigned memtable_partitions = 0;
    unsigned operations_per_shard = 0;
    bool stop_on_error;
    sstring timeout;
    bool bypass_cache;
    std::optional<unsigned> initial_tablets;
    unsigned collection = 0;
    unsigned columns = 5;
    // The fraction of the columns each row has a cell for.
    double row_density = 1.0;
    db::consistency_level consistency_level;
    bool shard_aware;
    // Store the table with logstor rather than with sstables. Implies tablets, which is the only
    // topology logstor is used with.
    bool logstor;
    // Compaction is off during the measurement by default, so that the hot path is measured on its
    // own. A logstor run leaves it on, since compaction is what gives free segments back and
    // without it a write test stalls once the segment pool is full of dead records.
    bool auto_compaction;
    // 0 keeps the historical schema, which has no clustering key at all.
    unsigned clustering_columns = 0;
    unsigned rows_per_partition = 1;
    unsigned clustering_fanout = 64;
    clustering_query_kind clustering_query = clustering_query_kind::partition;
    // Add the clustering key columns to the SELECT list, which is what makes
    // the coordinator ask for them and the replica serialize them per row.
    bool project_key = false;
};

// Partition sequence numbers grouped by the shard that services reads for them,
// indexed by shard id. Lets a worker running on shard S pick a key owned by S,
// avoiding cross-shard hops. Each shard is later handed its own slice
// (a sharded<std::vector<uint64_t>>) so the hot path touches only NUMA-local
// memory.
using shard_sequences = std::vector<std::vector<uint64_t>>;

std::ostream& operator<<(std::ostream& os, const test_config::run_mode& m) {
    switch (m) {
        case test_config::run_mode::write: return os << "write";
        case test_config::run_mode::read: return os << "read";
        case test_config::run_mode::del: return os << "delete";
    }
    abort();
}

static const char* clustering_query_kind_name(test_config::clustering_query_kind q) {
    switch (q) {
        case test_config::clustering_query_kind::partition: return "partition";
        case test_config::clustering_query_kind::slice: return "slice";
    }
    abort();
}

std::ostream& operator<<(std::ostream& os, const test_config& cfg) {
    os << "{partitions=" << cfg.partitions
       << ", concurrency=" << cfg.concurrency
       << ", mode=" << cfg.mode
       << ", query_single_key=" << (cfg.query_single_key ? "yes" : "no")
       << ", counters=" << (cfg.counters ? "yes" : "no")
       << ", collection=" << cfg.collection
       << ", columns=" << cfg.columns
       << ", row_density=" << cfg.row_density
       << ", shard_aware=" << (cfg.shard_aware ? "yes" : "no")
       << ", logstor=" << (cfg.logstor ? "yes" : "no")
       << ", auto_compaction=" << (cfg.auto_compaction ? "yes" : "no");
    if (cfg.clustering_columns > 0) {
        os << ", clustering_columns=" << cfg.clustering_columns
           << ", rows_per_partition=" << cfg.rows_per_partition
           << ", clustering_fanout=" << cfg.clustering_fanout;
        if (cfg.mode == test_config::run_mode::read) {
            os << ", clustering_query=" << clustering_query_kind_name(cfg.clustering_query)
               << ", project_key=" << (cfg.project_key ? "yes" : "no");
        }
    }
    return os << "}";
}

// The name of regular column i: "C" and i, zero-padded so that the order of the names (and so of
// the column ids) is that of the numbers.
static std::string column_name(const test_config& cfg, unsigned i) {
    auto width = fmt::formatted_size("{}", std::max(cfg.columns, 1u) - 1);
    return fmt::format("C{:0{}}", i, width);
}

// The regular columns which the rows have cells for: row_density of them, spread evenly.
static std::vector<unsigned> written_columns(const test_config& cfg) {
    auto nr = std::clamp<unsigned>(std::lround(cfg.columns * cfg.row_density), 1, cfg.columns);
    std::vector<unsigned> result;
    for (unsigned k = 0; k < nr; ++k) {
        result.push_back(uint64_t(k) * cfg.columns / nr);
    }
    return result;
}

// The written columns, each followed by `suffix(i)`, separated by commas.
static std::string column_list(const test_config& cfg, std::invocable<unsigned> auto&& suffix) {
    std::string result;
    for (auto i : written_columns(cfg)) {
        result += fmt::format("{}\"{}\"{}", result.empty() ? "" : ", ", column_name(cfg, i), suffix(i));
    }
    return result;
}

static std::string column_list(const test_config& cfg) {
    return column_list(cfg, [] (unsigned) { return ""; });
}

// The statements the test measures, with the key left to be bound. Logstor holds a whole row per
// partition and takes the timestamp of its record from a row marker or a partition tombstone, so a
// logstor run writes the row with an INSERT and deletes the whole partition, while an sstable run
// keeps writing the cells with the UPDATE and the cell delete it has always measured.
static sstring make_write_query(const test_config& cfg, std::string_view usings = "") {
    if (cfg.logstor) {
        std::string collection_column;
        std::string collection_value;
        if (cfg.collection > 0) {
            collection_column = ", \"CC\"";
            collection_value = fmt::format(", {}", make_collection_literal(cfg.collection));
        }
        std::string values;
        for (auto i : written_columns(cfg)) {
            values += fmt::format(", {}", cell_value(i));
        }
        return format("INSERT INTO cf (\"KEY\", {}{}) VALUES (?{}{}) {}",
                column_list(cfg), collection_column, values, collection_value, usings);
    }
    std::string collection_assignment;
    if (cfg.collection > 0) {
        collection_assignment = fmt::format(", \"CC\" = {}", make_collection_literal(cfg.collection));
    }
    return format("UPDATE cf {}SET {}{} WHERE \"KEY\" = ?",
            usings, column_list(cfg, [] (unsigned i) { return fmt::format(" = {}", cell_value(i)); }), collection_assignment);
}

static sstring make_counter_update_query(const test_config& cfg, std::string_view usings = "") {
    return format("UPDATE cf {}SET {} WHERE \"KEY\" = ?", usings, column_list(cfg, [&] (unsigned i) {
        return fmt::format(" = \"{}\" + {}", column_name(cfg, i), i % 5 + 1);
    }));
}

static sstring make_delete_query(const test_config& cfg, std::string_view usings = "") {
    if (cfg.logstor) {
        return format("DELETE FROM cf {}WHERE \"KEY\" = ?", usings);
    }
    std::string collection_column;
    if (cfg.collection > 0) {
        collection_column = ", \"CC\"";
    }
    return format("DELETE {}{} FROM cf {}WHERE \"KEY\" = ?", column_list(cfg), collection_column, usings);
}

// A USING clause, with the trailing space the statements above expect between it and what follows.
// The per statement `usings` strings this replaces were built without that space, so --timeout made
// the write `UPDATE cf USING TIMEOUT 5sSET "C0" = ...`.
static std::string make_timeout_using(const test_config& cfg) {
    return cfg.timeout.empty() ? std::string() : fmt::format("USING TIMEOUT {} ", std::string_view(cfg.timeout));
}

static constexpr unsigned populate_concurrency = 100;

// Clustering key workload: N components alternating utf8 and int32. Component i
// of row r is r / fanout^(N-1-i), so nearby rows share a long equal prefix.

static std::string ck_column_name(unsigned component) {
    return fmt::format("CK{}", component);
}

static data_type ck_column_type(unsigned component) {
    return component % 2 == 0 ? utf8_type : int32_type;
}

// Rejects configurations where the largest divisor computed below
// (fanout^(clustering_columns - 1)) would overflow uint64_t; unchecked, the
// overflow wraps the divisor to 0 and make_ck_components() divides by it.
static void validate_clustering_fanout(const test_config& cfg) {
    uint64_t max_div = 1;
    for (unsigned i = 0; i + 1 < cfg.clustering_columns; ++i) {
        if (max_div > std::numeric_limits<uint64_t>::max() / cfg.clustering_fanout) {
            throw std::invalid_argument(fmt::format(
                    "--clustering-fanout {} with --clustering-columns {} overflows uint64_t "
                    "(fanout^(columns-1))", cfg.clustering_fanout, cfg.clustering_columns));
        }
        max_div *= cfg.clustering_fanout;
    }
}

// Component i of row `row` is row / fanout^(clustering_columns - 1 - i).
static uint64_t component_divisor(const test_config& cfg, unsigned i) {
    uint64_t div = 1;
    for (unsigned j = i + 1; j < cfg.clustering_columns; ++j) {
        div *= cfg.clustering_fanout;
    }
    return div;
}

// Every odd-indexed clustering component is int32_type (see ck_column_type());
// its value is (rows_per_partition - 1) / fanout^(clustering_columns - 1 - i),
// which must fit in int32_t or the value narrows and row ordering breaks.
static void validate_clustering_component_range(const test_config& cfg) {
    const uint64_t max_row = cfg.rows_per_partition - 1;
    for (unsigned i = 1; i < cfg.clustering_columns; i += 2) {
        const uint64_t max_value = max_row / component_divisor(cfg, i);
        if (max_value > uint64_t(std::numeric_limits<int32_t>::max())) {
            throw std::invalid_argument(fmt::format(
                    "--rows-per-partition {} with --clustering-columns {} and --clustering-fanout {} "
                    "overflows int32_t in clustering component CK{} (value {} exceeds INT32_MAX)",
                    cfg.rows_per_partition, cfg.clustering_columns, cfg.clustering_fanout, i, max_value));
        }
    }
}

static std::vector<bytes> make_ck_components(const test_config& cfg, uint64_t row) {
    std::vector<bytes> components;
    components.reserve(cfg.clustering_columns);
    for (unsigned i = 0; i < cfg.clustering_columns; ++i) {
        const uint64_t value = row / component_divisor(cfg, i);
        if (i % 2 == 0) {
            // Zero padded so that byte-wise utf8 ordering matches numeric ordering.
            components.push_back(serialized(sstring(fmt::format("ck{}_{:010d}", i, value))));
        } else {
            components.push_back(serialized(int32_t(value)));
        }
    }
    return components;
}

// Clustering key bind values of every row, precomputed so the measured loop does no formatting.
using ck_bind_values = utils::chunked_vector<std::vector<cql3::raw_value>>;

static ck_bind_values precompute_ck_bind_values(const test_config& cfg) {
    ck_bind_values all;
    all.reserve(cfg.rows_per_partition);
    for (uint64_t row = 0; row < cfg.rows_per_partition; ++row) {
        std::vector<cql3::raw_value> values;
        for (auto&& c : make_ck_components(cfg, row)) {
            values.push_back(cql3::raw_value::make_value(std::move(c)));
        }
        all.push_back(std::move(values));
    }
    return all;
}

// Without a clustering key column in the SELECT list the replica never serializes
// clustering keys into the result, skipping the path this workload measures.
static sstring clustering_key_projection(const test_config& cfg) {
    sstring projection;
    if (!cfg.project_key) {
        return projection;
    }
    for (unsigned i = 0; i < cfg.clustering_columns; ++i) {
        projection += format(", \"{}\"", ck_column_name(i));
    }
    return projection;
}

static std::string clustering_key_equality_restrictions(const test_config& cfg) {
    std::string restrictions;
    for (unsigned i = 0; i < cfg.clustering_columns; ++i) {
        restrictions += fmt::format(" AND \"{}\" = ?", ck_column_name(i));
    }
    return restrictions;
}

// UPDATE touching a single row identified by its full primary key.
static sstring clustering_update_query(const test_config& cfg, std::string_view usings = "") {
    return format("UPDATE cf {}SET {}{} WHERE \"KEY\" = ?{}",
            usings, column_list(cfg, [] (unsigned i) { return fmt::format(" = {}", cell_value(i)); }),
            cfg.collection > 0 ? fmt::format(", \"CC\" = {}", make_collection_literal(cfg.collection)) : std::string(),
            clustering_key_equality_restrictions(cfg));
}

static std::vector<cql3::raw_value> make_row_bind_values(const bytes& key, const std::vector<cql3::raw_value>& ck) {
    std::vector<cql3::raw_value> values;
    values.reserve(ck.size() + 1);
    values.push_back(cql3::raw_value::make_value(key));
    values.insert(values.end(), ck.begin(), ck.end());
    return values;
}

// Populates cfg.partitions partitions of cfg.rows_per_partition rows each.
static void create_clustering_partitions(cql_test_env& env, test_config& cfg, sharded<ck_bind_values>& ck_values) {
    std::cout << "Creating " << cfg.partitions << " partitions of "
              << cfg.rows_per_partition << " rows..." << std::endl;
    auto id = env.prepare(clustering_update_query(cfg)).get();
    const auto& ck = ck_values.local();
    auto write_row = [&env, id, &ck] (unsigned sequence, unsigned row) {
        return env.execute_prepared(id, make_row_bind_values(make_key(sequence), ck[row]),
                db::consistency_level::QUORUM).discard_result();
    };
    if (cfg.memtable_partitions > 0) {
        // Flushing every so many partitions needs the writes to happen in a known order.
        unsigned next_flush = cfg.memtable_partitions;
        auto rows = std::views::iota(0u, cfg.rows_per_partition);
        for (unsigned sequence = 0; sequence < cfg.partitions; ++sequence) {
            max_concurrent_for_each(rows.begin(), rows.end(), populate_concurrency, [&write_row, sequence] (unsigned row) {
                return write_row(sequence, row);
            }).get();
            if (sequence + 1 >= next_flush) {
                env.db().invoke_on_all(&replica::database::flush_all_memtables).get();
                next_flush += cfg.memtable_partitions;
            }
        }
    } else {
        const uint64_t rows_per_partition = cfg.rows_per_partition;
        auto all_rows = std::views::iota(uint64_t(0), cfg.partitions * rows_per_partition);
        max_concurrent_for_each(all_rows.begin(), all_rows.end(), populate_concurrency, [&write_row, rows_per_partition] (uint64_t i) {
            return write_row(i / rows_per_partition, i % rows_per_partition);
        }).get();
        env.db().invoke_on_all(&replica::database::flush_all_memtables).get();
    }

    if (cfg.flush_memtables) {
        std::cout << "Flushing partitions..." << std::endl;
        env.db().invoke_on_all(&replica::database::flush_all_memtables).get();
    }
}

static void create_partitions(cql_test_env& env, test_config& cfg, sharded<ck_bind_values>& ck_values) {
    if (cfg.clustering_columns > 0) {
        return create_clustering_partitions(env, cfg, ck_values);
    }
    std::cout << "Creating " << cfg.partitions << " partitions..." << std::endl;
    auto id = env.prepare(cfg.counters ? make_counter_update_query(cfg) : make_write_query(cfg)).get();
    // Strongly consistent writes need QUORUM/LOCAL_QUORUM. For eventual consistency it does not
    // matter because there is only one node involved.
    auto write = [&env, id] (unsigned sequence) {
        return env.execute_prepared(id, {{cql3::raw_value::make_value(make_key(sequence))}},
                db::consistency_level::QUORUM).discard_result();
    };
    if (cfg.memtable_partitions > 0) {
        // Flushing every so many partitions needs the writes to happen in a known order.
        unsigned next_flush = cfg.memtable_partitions;
        for (unsigned sequence = 0; sequence < cfg.partitions; ++sequence) {
            write(sequence).get();
            if (sequence + 1 >= next_flush) {
                env.db().invoke_on_all(&replica::database::flush_all_memtables).get();
                next_flush += cfg.memtable_partitions;
            }
        }
    } else {
        auto sequences = std::views::iota(0u, cfg.partitions);
        max_concurrent_for_each(sequences.begin(), sequences.end(), populate_concurrency, std::move(write)).get();
        env.db().invoke_on_all(&replica::database::flush_all_memtables).get();
    }

    if (cfg.flush_memtables) {
        std::cout << "Flushing partitions..." << std::endl;
        env.db().invoke_on_all(&replica::database::flush_all_memtables).get();
    }
}

// Groups partition sequence numbers by their read-owning shard. The sharder is
// consulted on the local shard but reports the servicing shard for the whole
// node, so the complete table can be built in one place and then distributed.
// Returns a table with empty per-shard entries when the sequences won't be used
// (shard-awareness disabled, or a fixed single key is queried).
static shard_sequences build_shard_sequences(cql_test_env& env, test_config& cfg) {
    shard_sequences result(this_smp_shard_count());
    if (!cfg.shard_aware || cfg.query_single_key) {
        return result;
    }
    auto& cf = env.local_db().find_column_family("ks", table_name);
    auto schema = cf.schema();
    auto erm = cf.get_effective_replication_map();
    for (uint64_t seq = 0; seq < cfg.partitions; ++seq) {
        auto pk = partition_key::from_single_value(*schema, make_key(seq));
        auto shard = erm->shard_for_reads(*schema, dht::get_token(*schema, pk));
        result[shard].push_back(seq);
    }
    return result;
}

// Picks the key for the next operation on the current shard, drawing from the
// shard-local sequence numbers when shard-awareness is enabled so the query is
// serviced locally. Returns nullopt when this shard owns no partitions in
// shard-aware mode, signalling the worker to stay idle rather than issue a
// cross-shard query.
static std::optional<bytes> next_key(test_config& cfg, const std::vector<uint64_t>& shard_seqs) {
    if (cfg.query_single_key) {
        return make_key(0);
    }
    if (cfg.shard_aware) {
        if (shard_seqs.empty()) {
            return std::nullopt;
        }
        return make_key(shard_seqs[tests::random::get_int<uint64_t>(shard_seqs.size() - 1)]);
    }
    return make_key(tests::random::get_int<uint64_t>(cfg.partitions - 1));
}

// The load of an sstable run ends with a flush, which leaves the rows in the row cache, but a logstor
// write does not put its partition in the logstor cache: only a read that misses it does. Read every
// key once, so that a logstor read test measures the reads a warm cache serves, as the sstable one
// does, rather than a mix of them and the first reads of the keys.
static void warm_logstor_cache(cql_test_env& env, const test_config& cfg, cql3::prepared_cache_key_type id) {
    std::cout << "Warming the logstor cache..." << std::endl;
    auto read = [&env, &cfg, id] (unsigned sequence) {
        return env.execute_prepared(id, {{cql3::raw_value::make_value(make_key(sequence))}}, cfg.consistency_level).discard_result();
    };
    auto sequences = std::views::iota(0u, cfg.partitions);
    max_concurrent_for_each(sequences.begin(), sequences.end(), populate_concurrency, std::move(read)).get();
}

// Paged read, so that large partitions/slices stay under the unpaged query limits.
// Goes through execute_prepared_with_qo, unlike the unpaged reads, so per-op overhead differs across shapes.
static future<> read_partition_paged(cql_test_env& env, const test_config& cfg, cql3::prepared_cache_key_type id, std::vector<cql3::raw_value> binds) {
    static constexpr int32_t page_size = 5000;
    lw_shared_ptr<const service::pager::paging_state> state;
    do {
        auto qo = std::make_unique<cql3::query_options>(cfg.consistency_level, binds,
                cql3::query_options::specific_options{page_size, state, {}, api::new_timestamp()});
        auto msg = co_await env.execute_prepared_with_qo(id, std::move(qo));
        auto rows = dynamic_pointer_cast<cql_transport::messages::result_message::rows>(msg);
        if (!rows) {
            throw std::runtime_error("paged read returned a non-rows result");
        }
        state = rows->rs().get_metadata().paging_state();
    } while (state);
}

static std::vector<query_perf_result> test_read(cql_test_env& env, test_config& cfg, sharded<std::vector<uint64_t>>& shard_seqs, sharded<ck_bind_values>& ck_values) {
    create_partitions(env, cfg, ck_values);
    sstring query = "select " + column_list(cfg);
    query += clustering_key_projection(cfg);
    if (cfg.collection > 0) {
        query += ", \"CC\"";
    }
    query += " from cf where \"KEY\" = ?";
    if (cfg.bypass_cache) {
        query += " bypass cache";
    }
    if (!cfg.timeout.empty()) {
        query += " using timeout " + cfg.timeout;
    }
    auto id = env.prepare(query).get();
    if (cfg.logstor && !cfg.bypass_cache) {
        warm_logstor_cache(env, cfg, id);
    }
    return time_parallel_ex<query_perf_result>([&env, &cfg, &shard_seqs, id] {
            auto key = next_key(cfg, shard_seqs.local());
            if (!key) {
                // This shard owns no partitions in shard-aware mode; idle for
                // one measurement window instead of issuing a cross-shard query.
                return seastar::sleep(std::chrono::seconds(1));
            }
            if (cfg.clustering_columns > 0) {
                return read_partition_paged(env, cfg, id, {cql3::raw_value::make_value(std::move(*key))});
            }
            return env.execute_prepared(id, {{cql3::raw_value::make_value(std::move(*key))}}, cfg.consistency_level).discard_result();
        }, cfg.concurrency, cfg.duration_in_seconds, cfg.operations_per_shard, cfg.stop_on_error, query_stats_updater(env.db()));
}

static std::vector<query_perf_result> test_write(cql_test_env& env, test_config& cfg, sharded<std::vector<uint64_t>>& shard_seqs) {
    auto id = env.prepare(make_write_query(cfg, make_timeout_using(cfg))).get();
    return time_parallel_ex<query_perf_result>([&env, &cfg, &shard_seqs, id] {
            auto key = next_key(cfg, shard_seqs.local());
            if (!key) {
                // This shard owns no partitions in shard-aware mode; idle for
                // one measurement window instead of issuing a cross-shard query.
                return seastar::sleep(std::chrono::seconds(1));
            }
            return env.execute_prepared(id, {{cql3::raw_value::make_value(std::move(*key))}}, cfg.consistency_level).discard_result();
        }, cfg.concurrency, cfg.duration_in_seconds, cfg.operations_per_shard, cfg.stop_on_error, query_stats_updater(env.db()));
}

static std::vector<query_perf_result> test_delete(cql_test_env& env, test_config& cfg, sharded<std::vector<uint64_t>>& shard_seqs, sharded<ck_bind_values>& ck_values) {
    create_partitions(env, cfg, ck_values);
    auto id = env.prepare(make_delete_query(cfg, make_timeout_using(cfg))).get();
    return time_parallel_ex<query_perf_result>([&env, &cfg, &shard_seqs, id] {
            auto key = next_key(cfg, shard_seqs.local());
            if (!key) {
                // This shard owns no partitions in shard-aware mode; idle for
                // one measurement window instead of issuing a cross-shard query.
                return seastar::sleep(std::chrono::seconds(1));
            }
            return env.execute_prepared(id, {{cql3::raw_value::make_value(std::move(*key))}}, cfg.consistency_level).discard_result();
        }, cfg.concurrency, cfg.duration_in_seconds, cfg.operations_per_shard, cfg.stop_on_error, query_stats_updater(env.db()));
}

static std::vector<query_perf_result> test_counter_update(cql_test_env& env, test_config& cfg, sharded<std::vector<uint64_t>>& shard_seqs) {
    auto id = env.prepare(make_counter_update_query(cfg, make_timeout_using(cfg))).get();
    return time_parallel_ex<query_perf_result>([&env, &cfg, &shard_seqs, id] {
            auto key = next_key(cfg, shard_seqs.local());
            if (!key) {
                // This shard owns no partitions in shard-aware mode; idle for
                // one measurement window instead of issuing a cross-shard query.
                return seastar::sleep(std::chrono::seconds(1));
            }
            return env.execute_prepared(id, {{cql3::raw_value::make_value(std::move(*key))}}, cfg.consistency_level).discard_result();
        }, cfg.concurrency, cfg.duration_in_seconds, cfg.operations_per_shard, cfg.stop_on_error, query_stats_updater(env.db()));
}

// Pins the first N-1 components and ranges over the last one across a fanout group.
static std::vector<query_perf_result> test_clustering_slice_read(cql_test_env& env, test_config& cfg, sharded<std::vector<uint64_t>>& shard_seqs, sharded<ck_bind_values>& ck_values) {
    create_partitions(env, cfg, ck_values);
    const unsigned last = cfg.clustering_columns - 1;
    sstring query = "select " + column_list(cfg);
    query += clustering_key_projection(cfg);
    if (cfg.collection > 0) {
        query += ", \"CC\"";
    }
    query += " from cf where \"KEY\" = ?";
    for (unsigned i = 0; i < last; ++i) {
        query += format(" and \"{}\" = ?", ck_column_name(i));
    }
    query += format(" and \"{0}\" >= ? and \"{0}\" <= ?", ck_column_name(last));
    if (cfg.bypass_cache) {
        query += " bypass cache";
    }
    if (!cfg.timeout.empty()) {
        query += " using timeout " + cfg.timeout;
    }
    auto id = env.prepare(query).get();

    // Per-shard bind values of every slice, without the partition key.
    sharded<ck_bind_values> slices;
    auto stop_slices = defer([&slices] noexcept {
        slices.stop().get();
    });
    slices.start().get();
    slices.invoke_on_all([&cfg, &ck_values, last] (ck_bind_values& out) {
        const auto& all = ck_values.local();
        for (uint64_t first_row = 0; first_row < cfg.rows_per_partition; first_row += cfg.clustering_fanout) {
            const uint64_t last_row = std::min<uint64_t>(first_row + cfg.clustering_fanout, cfg.rows_per_partition) - 1;
            auto values = all[first_row];
            values.push_back(all[last_row][last]);
            out.push_back(std::move(values));
        }
    }).get();
    std::cout << "Slice reads over " << slices.local().size() << " clustering ranges of up to "
              << cfg.clustering_fanout << " rows" << std::endl;

    return time_parallel_ex<query_perf_result>([&env, &cfg, &shard_seqs, &slices, id] {
            auto key = next_key(cfg, shard_seqs.local());
            if (!key) {
                return seastar::sleep(std::chrono::seconds(1));
            }
            const auto& local_slices = slices.local();
            const auto& slice = local_slices[tests::random::get_int<uint64_t>(local_slices.size() - 1)];
            auto values = make_row_bind_values(*key, slice);
            return read_partition_paged(env, cfg, id, std::move(values));
        }, cfg.concurrency, cfg.duration_in_seconds, cfg.operations_per_shard, cfg.stop_on_error, query_stats_updater(env.db()));
}

// Write/delete of a single clustering row picked at random.
static std::vector<query_perf_result> test_clustering_row_op(cql_test_env& env, test_config& cfg, sharded<std::vector<uint64_t>>& shard_seqs, sharded<ck_bind_values>& ck_values, sstring query) {
    auto id = env.prepare(std::move(query)).get();
    return time_parallel_ex<query_perf_result>([&env, &cfg, &shard_seqs, &ck_values, id] {
            auto key = next_key(cfg, shard_seqs.local());
            if (!key) {
                return seastar::sleep(std::chrono::seconds(1));
            }
            const auto& local_ck = ck_values.local();
            const auto& ck = local_ck[tests::random::get_int<uint64_t>(local_ck.size() - 1)];
            auto values = make_row_bind_values(*key, ck);
            return env.execute_prepared(id, std::move(values), cfg.consistency_level).discard_result();
        }, cfg.concurrency, cfg.duration_in_seconds, cfg.operations_per_shard, cfg.stop_on_error, query_stats_updater(env.db()));
}

static std::vector<query_perf_result> test_clustering_write(cql_test_env& env, test_config& cfg, sharded<std::vector<uint64_t>>& shard_seqs, sharded<ck_bind_values>& ck_values) {
    return test_clustering_row_op(env, cfg, shard_seqs, ck_values, clustering_update_query(cfg, make_timeout_using(cfg)));
}

static std::vector<query_perf_result> test_clustering_delete(cql_test_env& env, test_config& cfg, sharded<std::vector<uint64_t>>& shard_seqs, sharded<ck_bind_values>& ck_values) {
    create_partitions(env, cfg, ck_values);
    return test_clustering_row_op(env, cfg, shard_seqs, ck_values,
            format("DELETE {}{} FROM cf {}WHERE \"KEY\" = ?{}",
                    column_list(cfg), cfg.collection > 0 ? ", \"CC\"" : "", make_timeout_using(cfg), clustering_key_equality_restrictions(cfg)));
}

static schema_ptr make_counter_schema(const test_config& cfg, std::string_view ks_name) {
    auto sb = schema_builder(this_smp_shard_count(), ks_name, "cf")
            .with_column("KEY", bytes_type, column_kind::partition_key);
    for (unsigned i = 0; i < cfg.columns; ++i) {
        sb.with_column(to_bytes(column_name(cfg, i)), counter_type);
    }
    return sb.build();
}

static std::vector<query_perf_result> do_cql_test(cql_test_env& env, test_config& cfg) {
    std::cout << "Running test with config: " << cfg << std::endl;
    env.create_table([&cfg] (auto ks_name) {
        if (cfg.counters) {
            return *make_counter_schema(cfg, ks_name);
        }
        auto sb = schema_builder(this_smp_shard_count(), ks_name, "cf")
                .with_column("KEY", bytes_type, column_kind::partition_key);
        for (unsigned i = 0; i < cfg.clustering_columns; ++i) {
            sb.with_column(to_bytes(ck_column_name(i)), ck_column_type(i), column_kind::clustering_key);
        }
        for (unsigned i = 0; i < cfg.columns; ++i) {
            sb.with_column(to_bytes(column_name(cfg, i)), bytes_type);
        }
        if (cfg.collection > 0) {
            sb.with_column("CC", map_type_impl::get_instance(bytes_type, bytes_type, true));
        }
        if (cfg.logstor) {
            sb.set_logstor();
        }
        return *sb.build();
    }).get();

    if (cfg.clustering_columns > 0) {
        auto s = env.local_db().find_column_family("ks", table_name).schema();
        SCYLLA_ASSERT(s->clustering_key_size() == cfg.clustering_columns);
        auto first = clustering_key::from_exploded(*s, make_ck_components(cfg, 0));
        auto last = clustering_key::from_exploded(*s, make_ck_components(cfg, cfg.rows_per_partition - 1));
        fmt::print("Clustering key has {} component(s); first row {}, last row {}\n",
                s->clustering_key_size(), first.with_schema(*s), last.with_schema(*s));
    }

    if (!cfg.auto_compaction) {
        std::cout << "Disabling auto compaction" << std::endl;
        env.db().invoke_on_all([] (auto& db) {
            auto& cf = db.find_column_family("ks", "cf");
            return cf.disable_auto_compaction();
        }).get();
    }

    // Build the shard->sequences table once, then hand each shard its own slice
    // so the hot path reads only NUMA-local memory.
    auto table = build_shard_sequences(env, cfg);
    sharded<std::vector<uint64_t>> shard_seqs;
    shard_seqs.start().get();
    auto stop_shard_seqs = defer([&shard_seqs] noexcept {
        shard_seqs.stop().get();
    });
    shard_seqs.invoke_on_all([&table] (std::vector<uint64_t>& s) {
        s = table[this_shard_id()];
    }).get();

    // Per-shard clustering bind values; stays unstarted without a clustering key.
    sharded<ck_bind_values> ck_values;
    auto stop_ck_values = defer([&ck_values] noexcept {
        ck_values.stop().get();
    });
    if (cfg.clustering_columns > 0) {
        ck_values.start().get();
        ck_values.invoke_on_all([&cfg] (ck_bind_values& v) {
            v = precompute_ck_bind_values(cfg);
        }).get();
    }

    switch (cfg.mode) {
    case test_config::run_mode::read:
        if (cfg.clustering_columns > 0 && cfg.clustering_query == test_config::clustering_query_kind::slice) {
            return test_clustering_slice_read(env, cfg, shard_seqs, ck_values);
        }
        return test_read(env, cfg, shard_seqs, ck_values);
    case test_config::run_mode::write:
        if (cfg.counters) {
            return test_counter_update(env, cfg, shard_seqs);
        } else if (cfg.clustering_columns > 0) {
            return test_clustering_write(env, cfg, shard_seqs, ck_values);
        } else {
            return test_write(env, cfg, shard_seqs);
        }
    case test_config::run_mode::del:
        if (cfg.clustering_columns > 0) {
            return test_clustering_delete(env, cfg, shard_seqs, ck_values);
        }
        return test_delete(env, cfg, shard_seqs, ck_values);
    };
    abort();
}

void write_json_result(std::string result_file, const test_config& cfg, const aggregated_perf_results& agg, const query_perf_result& median) {
    rjson::value params = rjson::empty_object();
    rjson::add(params, "concurrency", cfg.concurrency);
    rjson::add(params, "partitions", cfg.partitions);
    rjson::add(params, "cpus", this_smp_shard_count());
    rjson::add(params, "duration", cfg.duration_in_seconds);
    rjson::add(params, "concurrency,partitions,cpus,duration", fmt::format("{},{},{},{}", cfg.concurrency, cfg.partitions, this_smp_shard_count(), cfg.duration_in_seconds));
    if (cfg.initial_tablets) {
        rjson::add(params, "initial_tablets", cfg.initial_tablets.value());
    }
    if (cfg.collection > 0) {
        rjson::add(params, "collection", cfg.collection);
    }
    if (cfg.columns != 5) {
        rjson::add(params, "columns", cfg.columns);
    }
    if (cfg.row_density != 1.0) {
        rjson::add(params, "row_density", cfg.row_density);
    }
    rjson::add(params, "logstor", cfg.logstor);
    rjson::add(params, "auto_compaction", cfg.auto_compaction);
    if (cfg.clustering_columns > 0) {
        rjson::add(params, "clustering_columns", cfg.clustering_columns);
        rjson::add(params, "rows_per_partition", cfg.rows_per_partition);
        rjson::add(params, "clustering_fanout", cfg.clustering_fanout);
        if (cfg.mode == test_config::run_mode::read) {
            rjson::add(params, "clustering_query", rjson::from_string(clustering_query_kind_name(cfg.clustering_query)));
            rjson::add(params, "project_key", cfg.project_key);
        }
    }

    std::string test_type;
    switch (cfg.mode) {
    case test_config::run_mode::read: test_type = "read"; break;
    case test_config::run_mode::write: test_type = "write"; break;
    case test_config::run_mode::del: test_type = "delete"; break;
    }
    if (cfg.counters) {
        test_type += "_counters";
    }
    if (cfg.logstor) {
        test_type += "_logstor";
    }
    if (cfg.clustering_columns > 0) {
        // clustering_query only shapes the read query; write/delete always
        // operate on a single row by full key regardless of its value, so
        // don't tag them with a read shape they didn't use.
        if (cfg.mode == test_config::run_mode::read) {
            test_type += fmt::format("_clustering_{}", clustering_query_kind_name(cfg.clustering_query));
            if (cfg.project_key) {
                test_type += "_projected_key";
            }
        } else {
            test_type += "_clustering";
        }
    }

    rjson::value extra_stats = rjson::empty_object();
    rjson::add(extra_stats, "reads_per_op", median.reads);
    rjson::add(extra_stats, "read_bytes_per_op", median.read_bytes);
    rjson::add(extra_stats, "writes_per_op", median.writes);
    rjson::add(extra_stats, "write_bytes_per_op", median.write_bytes);
    rjson::add(extra_stats, "cache_hits_per_op", median.cache_hits);
    rjson::add(extra_stats, "cache_misses_per_op", median.cache_misses);

    perf::write_json_result(result_file, agg, params, test_type, extra_stats);
}

/// If app configuration contains the named parameter, store its value into \p store.
static void set_from_cli(const char* name, app_template& app, utils::config_file::named_value<sstring>& store) {
    const auto& cfg = app.configuration();
    auto found = cfg.find(name);
    if (found != cfg.end()) {
        store(found->second.as<std::string>());
    }
}

namespace perf {

int scylla_simple_query_main(int argc, char** argv) {
    namespace bpo = boost::program_options;
    app_template app;
    app.add_options()
        ("random-seed", boost::program_options::value<unsigned>(), "Random number generator seed")
        ("partitions", bpo::value<unsigned>()->default_value(10000), "number of partitions")
        ("write", "test write path instead of read path")
        ("delete", "test delete path instead of read path")
        ("duration", bpo::value<unsigned>()->default_value(5), "test duration in seconds")
        ("query-single-key", "test reading with a single key instead of random keys")
        ("concurrency", bpo::value<unsigned>()->default_value(100), "workers per core")
        ("operations-per-shard", bpo::value<unsigned>(), "run this many operations per shard (overrides duration)")
        ("counters", "test counters")
        ("columns", bpo::value<unsigned>()->default_value(5), "number of regular columns")
        ("row-density", bpo::value<double>()->default_value(1.0), "fraction (0.0-1.0) of the regular columns each row has a cell for, spread evenly")
        ("collection", bpo::value<unsigned>()->default_value(0), "add map<text,text> collection column with N cells per row (excludes --counters)")
        ("clustering-columns", bpo::value<unsigned>()->default_value(0), "number of clustering key components (0 keeps the clustering-key-less schema); components alternate utf8 and int32 (excludes --counters)")
        ("rows-per-partition", bpo::value<unsigned>()->default_value(1024), "clustering rows per partition, with --clustering-columns")
        ("clustering-fanout", bpo::value<unsigned>()->default_value(64), "number of consecutive rows sharing the same clustering key prefix; also the width of a slice read")
        ("clustering-query", bpo::value<std::string>()->default_value("partition"), "clustering read shape: 'partition' (whole partition) or 'slice' (clustering bounds)")
        ("project-key", "add the clustering key columns to the SELECT list, so reads serialize a clustering key per row (requires --clustering-columns)")
        ("tablets", "use tablets")
        ("logstor", "store the table with the logstor storage engine instead of sstables (implies --tablets)")
        ("logstor-disk-size-in-mb", bpo::value<unsigned>()->default_value(1024), "size of the logstor segment pool")
        ("logstor-file-size-in-mb", bpo::value<unsigned>()->default_value(32), "size of a logstor data file")
        ("logstor-format-on-startup", bpo::value<bool>()->default_value(true), "format the logstor files upfront, so that no write pays for formatting")
        ("logstor-sparse-files", bpo::value<bool>()->default_value(false), "create the logstor data files sparse instead of preallocating them")
        ("auto-compaction", bpo::value<bool>(), "run compaction during the measurement (defaults to on for --logstor, off otherwise)")
        ("strongly-consistent-tables", "use strongly consistent tables")
        ("consistency-level", bpo::value<std::string>()->default_value("QUORUM"), "consistency level used for read and write operations")
        ("initial-tablets", bpo::value<unsigned>()->default_value(128), "initial number of tablets")
        ("sstable-summary-ratio", bpo::value<double>(), "Generate summary entry, so that summary file size / data file size ~= this ratio")
        ("sstable-format", bpo::value<std::string>(), "SSTable format name to use")
        ("flush", "flush memtables before test")
        ("memtable-partitions", bpo::value<unsigned>(), "apply this number of partitions to memtable, then flush")
        ("json-result", bpo::value<std::string>(), "name of the json result file")
        ("enable-cache", bpo::value<bool>()->default_value(true), "enable row cache")
        ("enable-index-cache", bpo::value<bool>()->default_value(true), "enable partition index cache")
        ("stop-on-error", bpo::value<bool>()->default_value(true), "stop after encountering the first error")
        ("timeout", bpo::value<std::string>()->default_value(""), "use timeout")
        ("bypass-cache", "use bypass cache when querying")
        ("shard-aware", bpo::value<bool>()->default_value(true), "generate keys owned by the shard issuing the query (use --shard-aware 0 to disable)")
        ("audit", bpo::value<std::string>(), "value for audit config entry")
        ("audit-keyspaces", bpo::value<std::string>(), "value for audit_keyspaces config entry")
        ("audit-tables", bpo::value<std::string>(), "value for audit_tables config entry")
        ("audit-categories", bpo::value<std::string>(), "value for audit_categories config entry")
        ("audit-unix-socket-path", bpo::value<std::string>(), "value for audit_unix_socket_path config entry")
        ("audit-rules", bpo::value<std::string>(), "JSON value for audit_rules config entry")
        ;

    set_abort_on_internal_error(true);

    return app.run(argc, argv, [&app] {
        auto conf_seed = app.configuration()["random-seed"];
        auto seed = conf_seed.empty() ? std::random_device()() : conf_seed.as<unsigned>();
        std::cout << "random-seed=" << seed << '\n';
        return smp::invoke_on_all([seed] {
            seastar::testing::local_random_engine.seed(seed + this_shard_id());
        }).then([&app] () -> future<> {
            auto ext = std::make_shared<db::extensions>();
            ext->add_schema_extension<db::tags_extension>(db::tags_extension::NAME);
            auto db_cfg = ::make_shared<db::config>(ext);

            const auto enable_cache = app.configuration()["enable-cache"].as<bool>();
            const auto enable_index_cache = app.configuration()["enable-index-cache"].as<bool>();
            std::cout << "enable-cache=" << enable_cache << '\n';
            std::cout << "enable-index-cache=" << enable_index_cache << '\n';
            db_cfg->enable_cache(enable_cache);
            db_cfg->cache_index_pages(enable_index_cache);
            if (app.configuration().contains("sstable-summary-ratio")) {
                db_cfg->sstable_summary_ratio(app.configuration()["sstable-summary-ratio"].as<double>());
            }
            std::cout << "sstable-summary-ratio=" << db_cfg->sstable_summary_ratio() << '\n';
            if (app.configuration().contains("sstable-format")) {
                db_cfg->sstable_format(app.configuration()["sstable-format"].as<std::string>());
            }
            std::cout << "sstable-format=" << db_cfg->sstable_format() << '\n';
            cql_test_config cfg(db_cfg);
            const auto logstor = app.configuration().contains("logstor");
            // Logstor is only used with tablets, and its compaction groups are the tablets of the
            // table, so a logstor run is a tablets run.
            if (app.configuration().contains("tablets") || logstor) {
                cfg.db_config->tablets_mode_for_new_keyspaces.set(db::tablets_mode_t::mode::enabled);
                cfg.initial_tablets = app.configuration()["initial-tablets"].as<unsigned>();
            }
            std::vector<enum_option<db::experimental_features_t>> experimental_features;
            if (app.configuration().contains("strongly-consistent-tables")) {
                experimental_features.push_back(db::experimental_features_t::feature::STRONGLY_CONSISTENT_TABLES);
                cfg.strongly_consistent_tables = true;
            }
            if (logstor) {
                experimental_features.push_back(db::experimental_features_t::feature::LOGSTOR);
                cfg.db_config->logstor_disk_size_in_mb(app.configuration()["logstor-disk-size-in-mb"].as<unsigned>());
                cfg.db_config->logstor_file_size_in_mb(app.configuration()["logstor-file-size-in-mb"].as<unsigned>());
                cfg.db_config->logstor_format_on_startup(app.configuration()["logstor-format-on-startup"].as<bool>());
                cfg.db_config->logstor_sparse_files(app.configuration()["logstor-sparse-files"].as<bool>());
                std::cout << "logstor-disk-size-in-mb=" << cfg.db_config->logstor_disk_size_in_mb() << '\n';
            }
            if (!experimental_features.empty()) {
                cfg.db_config->experimental_features(std::move(experimental_features), db::config::config_source::CommandLine);
            }
            set_from_cli("audit", app, cfg.db_config->audit);
            set_from_cli("audit-keyspaces", app, cfg.db_config->audit_keyspaces);
            set_from_cli("audit-tables", app, cfg.db_config->audit_tables);
            set_from_cli("audit-categories", app, cfg.db_config->audit_categories);
            set_from_cli("audit-unix-socket-path", app, cfg.db_config->audit_unix_socket_path);
            if (app.configuration().contains("audit-rules")) {
                cfg.db_config->audit_rules(audit::parse_audit_rules_from_json(app.configuration()["audit-rules"].as<std::string>()));
            }
          return do_with_cql_env_thread([&app] (auto&& env) {
            auto cfg = test_config();
            cfg.partitions = app.configuration()["partitions"].as<unsigned>();
            cfg.duration_in_seconds = app.configuration()["duration"].as<unsigned>();
            cfg.concurrency = app.configuration()["concurrency"].as<unsigned>();
            cfg.query_single_key = app.configuration().contains("query-single-key");
            cfg.counters = app.configuration().contains("counters");
            cfg.flush_memtables = app.configuration().contains("flush");
            cfg.collection = app.configuration()["collection"].as<unsigned>();
            cfg.columns = app.configuration()["columns"].as<unsigned>();
            if (cfg.columns == 0) {
                throw std::invalid_argument("--columns must be positive");
            }
            cfg.row_density = app.configuration()["row-density"].as<double>();
            if (!(cfg.row_density > 0.0 && cfg.row_density <= 1.0)) {
                throw std::invalid_argument("--row-density must be in (0.0, 1.0]");
            }
            cfg.logstor = app.configuration().contains("logstor");
            if (cfg.counters && cfg.collection > 0) {
                throw std::invalid_argument("--collection and --counters are mutually exclusive");
            }
            if (cfg.counters && cfg.logstor) {
                throw std::invalid_argument("--counters and --logstor are mutually exclusive: logstor does not store counters");
            }
            if (cfg.logstor && app.configuration().contains("strongly-consistent-tables")) {
                throw std::invalid_argument("--strongly-consistent-tables and --logstor are mutually exclusive: logstor is not supported in strongly consistent keyspaces");
            }
            cfg.clustering_columns = app.configuration()["clustering-columns"].as<unsigned>();
            if (cfg.clustering_columns > 0) {
                if (cfg.counters) {
                    throw std::invalid_argument("--clustering-columns and --counters are mutually exclusive");
                }
                if (cfg.logstor) {
                    throw std::invalid_argument("--clustering-columns and --logstor are mutually exclusive: logstor holds one row per partition");
                }
                // Strongly consistent selects ignore page size and may return a bounce.
                if (app.configuration().contains("strongly-consistent-tables")) {
                    throw std::invalid_argument("--clustering-columns and --strongly-consistent-tables are mutually exclusive: strongly consistent selects are not paged");
                }
                cfg.rows_per_partition = app.configuration()["rows-per-partition"].as<unsigned>();
                cfg.clustering_fanout = app.configuration()["clustering-fanout"].as<unsigned>();
                if (cfg.rows_per_partition == 0 || cfg.clustering_fanout == 0) {
                    throw std::invalid_argument("--rows-per-partition and --clustering-fanout must be positive");
                }
                validate_clustering_fanout(cfg);
                validate_clustering_component_range(cfg);
                cfg.project_key = app.configuration().contains("project-key");
                auto q = app.configuration()["clustering-query"].as<std::string>();
                if (q == "partition") {
                    cfg.clustering_query = test_config::clustering_query_kind::partition;
                } else if (q == "slice") {
                    cfg.clustering_query = test_config::clustering_query_kind::slice;
                } else {
                    throw std::invalid_argument(fmt::format("unknown --clustering-query: {}", q));
                }
                if (app.configuration()["partitions"].defaulted()) {
                    // The default partition count assumes one row per partition;
                    // populating it with rows_per_partition rows each would take
                    // far too long.
                    cfg.partitions = 100;
                }
            } else {
                for (const char* opt : {"project-key", "rows-per-partition", "clustering-fanout", "clustering-query"}) {
                    const auto& v = app.configuration();
                    if (v.contains(opt) && !v[opt].defaulted()) {
                        throw std::invalid_argument(fmt::format("--{} requires --clustering-columns", opt));
                    }
                }
            }
            if (app.configuration().contains("tablets") || cfg.logstor) {
                cfg.initial_tablets = app.configuration()["initial-tablets"].as<unsigned>();
            }
            if (app.configuration().contains("write")) {
                cfg.mode = test_config::run_mode::write;
            } else if (app.configuration().contains("delete")) {
                cfg.mode = test_config::run_mode::del;
            } else {
                cfg.mode = test_config::run_mode::read;
            };
            if (cfg.mode != test_config::run_mode::read) {
                const auto& v = app.configuration();
                if (v.contains("project-key") || (v.contains("clustering-query") && !v["clustering-query"].defaulted())) {
                    throw std::invalid_argument("--project-key and --clustering-query only apply to reads");
                }
            }
            if (app.configuration().contains("operations-per-shard")) {
                cfg.operations_per_shard = app.configuration()["operations-per-shard"].as<unsigned>();
            }
            if (app.configuration().contains("memtable-partitions")) {
                cfg.memtable_partitions = app.configuration()["memtable-partitions"].as<unsigned>();
            }
            cfg.stop_on_error = app.configuration()["stop-on-error"].as<bool>();
            cfg.timeout = app.configuration()["timeout"].as<std::string>();
            cfg.bypass_cache = app.configuration().contains("bypass-cache");
            cfg.shard_aware = app.configuration()["shard-aware"].as<bool>();
            cfg.auto_compaction = app.configuration().contains("auto-compaction")
                    ? app.configuration()["auto-compaction"].as<bool>()
                    : cfg.logstor;
            cfg.consistency_level = db::consistency_level_from_string(app.configuration()["consistency-level"].as<std::string>());
            audit::audit::start_audit(env.local_db().get_config(), env.shared_token_metadata(), env.qp(), env.migration_manager()).handle_exception([&] (auto&& e) {
                fmt::print("audit start failed: {}", e);
            }).get();
            audit::audit::start_storage(env.local_db().get_config()).get();
            auto audit_stop = defer([] noexcept {
                audit::audit::stop_audit().get();
            });
            auto audit_storage_stop = defer([] noexcept {
                audit::audit::stop_storage().get();
            });
            audit::audit::audit_instance().invoke_on_all([] (audit::audit& a) {
                a.on_role_created("tester");
            }).get();
            auto results = do_cql_test(env, cfg);
            std::vector<perf_result> throughput_results(results.begin(), results.end());
            aggregated_perf_results agg(throughput_results);
            std::cout << agg << std::endl;
            // The same median as aggregated_perf_results reports, with the IO and cache counters of
            // that iteration, which are not part of the aggregation.
            std::ranges::sort(results, std::less<>{}, &perf_result::throughput);
            const auto& median = results[results.size() / 2];
            fmt::print("median: {}\n", median);
            if (app.configuration().contains("json-result")) {
                write_json_result(app.configuration()["json-result"].as<std::string>(), cfg, agg, median);
            }
          }, std::move(cfg));
        });
    });
}

} // namespace perf
