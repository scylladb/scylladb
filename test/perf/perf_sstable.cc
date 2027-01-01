/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <boost/program_options/errors.hpp>
#include <seastar/core/sharded.hh>
#include <seastar/core/app-template.hh>
#include <seastar/core/sstring.hh>
#include <seastar/core/reactor.hh>
#include <random>

#include "test/perf/perf_sstable.hh"
#include "utils/assert.hh"

using namespace sstables;

static unsigned iterations = 30;
static unsigned parallelism = 1;

future<> test_write(sharded<perf_sstable_test_env>& dt) {
    co_await dt.invoke_on_all([] (perf_sstable_test_env &t) {
        return t.fill_memtable();
    });
    co_await time_runs(iterations, parallelism, dt, &perf_sstable_test_env::flush_memtable);
}

future<> test_compaction(sharded<perf_sstable_test_env>& dt) {
    co_await dt.invoke_on_all([] (perf_sstable_test_env &t) {
        return t.prepare_compaction_input();
    });
    co_await time_runs(iterations, parallelism, dt, &perf_sstable_test_env::compaction, "input rows", "row");
}

future<> test_needs_cleanup(sharded<perf_sstable_test_env>& dt) {
    co_await dt.invoke_on_all([] (perf_sstable_test_env &t) {
        return t.prepare_needs_cleanup_input();
    });
    co_await time_runs(iterations, parallelism, dt, &perf_sstable_test_env::needs_cleanup, "gaps", "gap");
}

future<> test_index_read(sharded<perf_sstable_test_env>& dt) {
    return time_runs(iterations, parallelism, dt, &perf_sstable_test_env::read_all_indexes);
}

future<> test_sequential_read(sharded<perf_sstable_test_env>& dt) {
    return time_runs(iterations, parallelism, dt, &perf_sstable_test_env::read_sequential_partitions);
}

future<> test_full_scan_streaming(sharded<perf_sstable_test_env>& dt) {
    return time_runs(iterations, parallelism, dt, &perf_sstable_test_env::full_scan_streaming);
}

future<> test_partitioned_streaming(sharded<perf_sstable_test_env>& dt) {
    return time_runs(iterations, parallelism, dt, &perf_sstable_test_env::partitioned_streaming);
}

enum class test_modes {
    sequential_read,
    index_read,
    write,
    index_write,
    compaction,
    full_scan_streaming,
    partitioned_streaming,
    needs_cleanup,
};

static const std::unordered_map<sstring, test_modes> test_mode = {
    {"sequential_read", test_modes::sequential_read },
    {"index_read", test_modes::index_read },
    {"write", test_modes::write },
    {"index_write", test_modes::index_write },
    {"compaction", test_modes::compaction },
    {"full_scan_streaming", test_modes::full_scan_streaming },
    {"parititioned_streaming", test_modes::partitioned_streaming },
    {"needs_cleanup", test_modes::needs_cleanup },
};

std::istream& operator>>(std::istream& is, test_modes& mode) {
    std::string token;
    is >> token;
    try {
        mode = test_mode.at(token);
    } catch (const std::out_of_range&) {
        throw boost::program_options::invalid_option_value(token);
    }
    return is;
}

std::ostream& operator<<(std::ostream& os, test_modes mode) {
    for (auto& [name, m] : test_mode) {
        if (m == mode) {
            return os << name;
        }
    }
    SCYLLA_ASSERT(false && "unreachable");
}

static const std::unordered_map<sstring, compaction_input_layout> compaction_input_layouts = {
    {"identical", compaction_input_layout::identical},
    {"interleaved-partitions", compaction_input_layout::interleaved_partitions},
    {"interleaved-rows", compaction_input_layout::interleaved_rows},
};

namespace perf {

int scylla_sstable_main(int argc, char** argv) {
    namespace bpo = boost::program_options;
    app_template app;
    app.add_options()
        ("parallelism", bpo::value<unsigned>()->default_value(1), "number parallel requests")
        ("iterations", bpo::value<unsigned>()->default_value(30), "number of iterations")
        ("partitions", bpo::value<unsigned>()->default_value(5000000), "number of partitions")
        ("buffer_size", bpo::value<unsigned>()->default_value(64), "sstable buffer size, in KB")
        ("key_size", bpo::value<unsigned>()->default_value(128), "size of partition key")
        ("num_columns", bpo::value<unsigned>()->default_value(5), "number of columns per row")
        ("column_size", bpo::value<unsigned>()->default_value(64), "size in bytes for each column")
        ("sstables", bpo::value<unsigned>()->default_value(1), "number of sstables (valid only for compaction mode)")
        ("mode", bpo::value<test_modes>()->default_value(test_modes::index_write), "one of: sequential_read, index_read, write, compaction, index_write, full_scan_streaming, partitioned_streaming, needs_cleanup")
        ("testdir", bpo::value<sstring>()->default_value("/var/lib/scylla/perf-tests"), "directory in which to store the sstables")
        ("compaction-strategy", bpo::value<sstring>()->default_value("IncrementalCompactionStrategy"), "compaction strategy to use, one of "
             "(IncrementalCompactionStrategy, LeveledCompactionStrategy, TimeWindowCompactionStrategy)")
        ("timestamp-range", bpo::value<api::timestamp_type>()->default_value(0), "Timestamp values to use, chosen uniformly from: [-x, +x]")
        ("memtable-size", bpo::value<size_t>()->default_value(0), "memory in MB a memtable may use while generating compaction input before it is flushed, 0 for a quarter of the shard's memory")
        ("unowned-ranges", bpo::value<unsigned>()->default_value(130), "number of gaps between the owned ranges (valid only for needs_cleanup mode)")
        ("rows-per-partition", bpo::value<unsigned>()->default_value(1), "number of rows per partition (in each sstable, for compaction mode)")
        ("compaction-input-layout", bpo::value<sstring>()->default_value("identical"), "how the input sstables of compaction mode share data, one of: "
             "identical (all sstables hold the same data), interleaved-partitions (each sstable holds its own partitions), "
             "interleaved-rows (each sstable holds its own rows of every partition)")
        ("sstable-version", bpo::value<sstring>(), "the version of the sstables to write, for example mt or mu_parquet (the default is the highest version)")
        ("compression", bpo::value<sstring>(), "the sstable_compression option of the table, for example LZ4Compressor or ZstdCompressor (the default is the table default)");

    return app.run(argc, argv, [&app] {
        return async([&app] {
            sharded<perf_sstable_test_env> test;

            auto cfg = perf_sstable_test_env::conf();
            iterations = app.configuration()["iterations"].as<unsigned>();
            parallelism = app.configuration()["parallelism"].as<unsigned>();
            cfg.partitions = app.configuration()["partitions"].as<unsigned>();
            cfg.key_size = app.configuration()["key_size"].as<unsigned>();
            cfg.buffer_size = app.configuration()["buffer_size"].as<unsigned>() << 10;
            cfg.sstables = app.configuration()["sstables"].as<unsigned>();
            sstring dir = app.configuration()["testdir"].as<sstring>();
            cfg.dir = dir;
            auto mode = app.configuration()["mode"].as<test_modes>();
            if ((mode == test_modes::index_read) || (mode == test_modes::index_write)) {
                cfg.num_columns = 0;
                cfg.column_size = 0;
            } else {
                cfg.num_columns = app.configuration()["num_columns"].as<unsigned>();
                cfg.column_size = app.configuration()["column_size"].as<unsigned>();
            }
            cfg.compaction_strategy = compaction::compaction_strategy::type(app.configuration()["compaction-strategy"].as<sstring>());
            cfg.timestamp_range = app.configuration()["timestamp-range"].as<api::timestamp_type>();
            cfg.rows_per_partition = app.configuration()["rows-per-partition"].as<unsigned>();
            if (cfg.rows_per_partition == 0) {
                throw boost::program_options::invalid_option_value("rows-per-partition must be positive");
            }
            auto layout_name = app.configuration()["compaction-input-layout"].as<sstring>();
            auto layout = compaction_input_layouts.find(layout_name);
            if (layout == compaction_input_layouts.end()) {
                throw boost::program_options::invalid_option_value(layout_name);
            }
            cfg.compaction_layout = layout->second;
            cfg.memtable_size = app.configuration()["memtable-size"].as<size_t>() << 20;
            if (app.configuration().contains("sstable-version")) {
                cfg.version = sstables::version_from_display_name(app.configuration()["sstable-version"].as<sstring>());
            }
            if (app.configuration().contains("compression")) {
                cfg.compression = compression_parameters(std::map<sstring, sstring>{
                    {compression_parameters::SSTABLE_COMPRESSION, app.configuration()["compression"].as<sstring>()}});
            }
            cfg.unowned_ranges = app.configuration()["unowned-ranges"].as<unsigned>();
            auto scf = make_sstable_compressor_factory_for_tests_in_thread();
            test.start(std::move(cfg), std::ref(*scf)).get();
            auto stop_test = deferred_stop(test);

            switch (mode) {
            using enum test_modes;
            case index_read:
                [[fallthrough]];
            case sequential_read:
                [[fallthrough]];
            case full_scan_streaming:
                [[fallthrough]];
            case partitioned_streaming:
                try {
                    test.invoke_on_all([] (perf_sstable_test_env &t) {
                        return t.load_sstables(iterations);
                    }).get();
                } catch (...) {
                    std::cerr << "An error occurred when trying to load test sstables. Did you run write mode yet?" << std::endl;
                    throw;
                }
                break;
            case index_write:
                [[fallthrough]];
            case write:
                [[fallthrough]];
            case compaction:
                [[fallthrough]];
            case needs_cleanup:
                test_setup::create_empty_test_dir(dir).get();
                break;
            }

            switch (mode) {
            using enum test_modes;
            case index_read:
                test_index_read(test).get();
                break;
            case sequential_read:
                test_sequential_read(test).get();
                break;
            case full_scan_streaming:
                test_full_scan_streaming(test).get();
                break;
            case partitioned_streaming:
                test_partitioned_streaming(test).get();
                break;
            case index_write:
                [[fallthrough]];
            case write:
                test_write(test).get();
                break;
            case compaction:
                test_compaction(test).get();
                break;
            case needs_cleanup:
                test_needs_cleanup(test).get();
                break;
            }
        });
    });
}

} // namespace perf
