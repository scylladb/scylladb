/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "utils/assert.hh"
#include <seastar/util/closeable.hh>
#include <seastar/core/seastar.hh>

#include "sstables/sstable_set.hh"
#include "sstables/sstables.hh"
#include "compaction/compaction_manager.hh"
#include "compaction/time_window_compaction_strategy.hh"
#include "replica/cell_locking.hh"
#include "test/lib/simple_schema.hh"
#include "test/lib/sstable_utils.hh"
#include "test/lib/test_services.hh"
#include "test/lib/random_utils.hh"
#include "test/perf/perf.hh"
#include <boost/accumulators/framework/accumulator_set.hpp>
#include <boost/accumulators/framework/features.hpp>
#include <boost/accumulators/statistics/mean.hpp>
#include <boost/accumulators/statistics/error_of_mean.hpp>

using namespace sstables;


class test_setup {
    file _f;
    sstring _path;
    future<> _listing_done;

    static sstring& path() {
        static sstring _p = "test/resource/sstables/tests-temporary";
        return _p;
    };

public:
    test_setup(file f, sstring path)
            : _f(std::move(f))
            , _path(path)
            , _listing_done(_f.list_directory([this] (directory_entry de) { return remove(de); }).done()) {
    }
    ~test_setup() {
        // FIXME: discarded future.
        (void)_f.close().finally([save = _f] {});
    }
private:
    future<> remove(directory_entry de) {
        sstring t = _path + "/" + de.name;
        return file_type(t).then([t] (std::optional<directory_entry_type> det) {
            auto f = make_ready_future<>();

            if (!det) {
                throw std::runtime_error("Can't determine file type\n");
            } else if (det == directory_entry_type::directory) {
                f = empty_test_dir(t);
            }
            return f.then([t] {
                return remove_file(t);
            });
        });
    }
    future<> done() { return std::move(_listing_done); }

    static future<> empty_test_dir(sstring p = path()) {
        return open_directory(p).then([p] (file f) {
            auto l = make_lw_shared<test_setup>(std::move(f), p);
            return l->done().then([l] { });
        });
    }
public:
    static future<> create_empty_test_dir(sstring p = path()) {
        return make_directory(p).then_wrapped([p] (future<> f) {
            try {
                f.get();
            // it's fine if the directory exists, just shut down the exceptional future message
            } catch (std::exception& e) {}
            return empty_test_dir(p);
        });
    }
};

// Result of one run of a mode that also measures the work it does per unit processed.
struct counted_run {
    double units_per_sec = 0;
    uint64_t units = 0;
    perf_sample sample;

    counted_run& operator+=(const counted_run& o) {
        units_per_sec += o.units_per_sec;
        units += o.units;
        sample += o.sample;
        return *this;
    }
};

// How the input sstables of compaction mode share their data.
enum class compaction_input_layout {
    // Every sstable holds the same partitions with the same rows and cells.
    identical,
    // Every sstable holds its own partitions. Partition keys are dealt out to the
    // sstables round-robin; since tokens are hashes, the sstables' partitions interleave.
    interleaved_partitions,
    // Every sstable holds all partitions, but each holds its own rows. Clustering
    // keys are dealt out to the sstables in order, so the sstables' rows interleave.
    interleaved_rows,
};

class perf_sstable_test_env {
    test_env _env;

public:
    struct conf {
        unsigned partitions;
        unsigned key_size;
        unsigned num_columns;
        unsigned column_size;
        unsigned sstables;
        size_t buffer_size;
        sstring dir;
        compaction::compaction_strategy_type compaction_strategy;
        api::timestamp_type timestamp_range;
        unsigned rows_per_partition;
        compaction_input_layout compaction_layout;
        // Memory a memtable may use while generating compaction input before it is flushed.
        size_t memtable_size;
        sstables::sstable_version_types version = sstables::get_highest_sstable_version();
        std::optional<compression_parameters> compression;
        // Number of gaps between the owned ranges, for needs_cleanup mode.
        unsigned unowned_ranges;
    };

private:
    sstring dir() {
        return _cfg.dir + "/" + to_sstring(this_shard_id());
    }

    sstring random_string(unsigned size) {
        sstring str = uninitialized_string(size_t(size));
        for (auto& b: str) {
            b = _distribution(_generator);
        }
        return str;
    }

    sstring random_key() {
        return random_string(_cfg.key_size);
    }

    sstring random_column() {
        return random_string(_cfg.column_size);
    }

    conf _cfg;
    schema_ptr s;
    std::default_random_engine _generator;
    std::uniform_int_distribution<char> _distribution;
    lw_shared_ptr<replica::memtable> _mt;
    std::vector<shared_sstable> _sst;
    // Input of compaction mode, built once and compacted by every run.
    std::vector<shared_sstable> _compaction_input;
    // Partitions are generated only in these ranges. Empty means the whole ring.
    dht::token_range_vector _owned_ranges;

    bool has_clustering_key() const {
        return _cfg.rows_per_partition > 1 || _cfg.compaction_layout == compaction_input_layout::interleaved_rows;
    }

    unsigned partitions_per_sstable() const {
        return _cfg.partitions / _cfg.sstables;
    }

    // Builds a partition with rows_per_partition rows, whose clustering keys are
    // first_row, first_row + row_stride, first_row + 2 * row_stride, ...
    // Must be called in a seastar thread.
    mutation make_partition(const dht::decorated_key& dk, int32_t first_row, int32_t row_stride) {
        auto mut = mutation(s, dk);
        for (unsigned row = 0; row < _cfg.rows_per_partition; ++row) {
            thread::maybe_yield();
            auto ckey = has_clustering_key()
                    ? clustering_key::from_single_value(*s, int32_type->decompose(int32_t(first_row + row * row_stride)))
                    : clustering_key::make_empty();
            for (auto& cdef: s->regular_columns()) {
                // Drawn from _generator, like the values, so reseeding it reproduces the partition.
                const auto ts = _cfg.timestamp_range
                        ? std::uniform_int_distribution<api::timestamp_type>(-_cfg.timestamp_range, _cfg.timestamp_range)(_generator)
                        : 0;
                mut.set_clustered_cell(ckey, cdef, atomic_cell::make_live(*utf8_type, ts, utf8_type->decompose(random_column())));
            }
        }
        return mut;
    }

    // Partition key number `index`. Keys are generated on demand rather than kept
    // around, so that their memory doesn't limit the data set size; the memtable
    // sorts them. A key is unique by construction, as it ends with its index in
    // uppercase hex; the rest of it is pseudo-random filler drawn from characters
    // that are not uppercase hex digits, so the filler and the index don't run
    // into each other.
    dht::decorated_key make_partition_key(uint64_t index) const {
        static constexpr char first_char = 'G', last_char = '~';
        auto index_digits = fmt::format("{:X}", index);
        if (index_digits.size() > _cfg.key_size) {
            // Every shard scans all indices to find the keys it owns, so the indices
            // reach about the number of partitions per shard times the shard count.
            throw std::runtime_error(fmt::format("key_size {} is too small for partition key index {:X}: "
                    "indices reach about the partitions per shard times the {} shards", _cfg.key_size, index, this_smp_shard_count()));
        }
        auto key = uninitialized_string<bytes>(_cfg.key_size);
        auto filler_size = _cfg.key_size - index_digits.size();
        uint64_t state = index;
        uint64_t random_bits = 0;
        for (size_t i = 0; i < filler_size; ++i) {
            if (i % 8 == 0) {
                // splitmix64
                uint64_t z = (state += 0x9e3779b97f4a7c15);
                z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9;
                z = (z ^ (z >> 27)) * 0x94d049bb133111eb;
                random_bits = z ^ (z >> 31);
            }
            key[i] = first_char + (random_bits & 0xff) % (last_char - first_char + 1);
            random_bits >>= 8;
        }
        std::ranges::copy(index_digits, key.begin() + filler_size);
        return dht::decorate_key(*s, partition_key::from_single_value(*s, std::move(key)));
    }

    bool is_owned(const dht::token& t) const {
        return _owned_ranges.empty() || std::ranges::any_of(_owned_ranges, [&] (const dht::token_range& r) {
            return r.contains(t, dht::token_comparator());
        });
    }

    // Cuts the ring at random tokens, like vnodes do, so that about a half of it is owned.
    dht::token_range_vector make_owned_ranges() const {
        std::mt19937_64 generator(1);
        std::uniform_int_distribution<int64_t> distribution(std::numeric_limits<int64_t>::min() + 1);
        std::set<dht::token> cuts;
        while (cuts.size() < 2 * size_t(_cfg.unowned_ranges)) {
            cuts.insert(dht::token::from_int64(distribution(generator)));
        }
        dht::token_range_vector ranges;
        std::optional<dht::token_range::bound> start;
        for (auto it = cuts.begin(); it != cuts.end(); ++it) {
            ranges.emplace_back(std::move(start), dht::token_range::bound(*it, true));
            start.emplace(*++it, false);
        }
        ranges.emplace_back(std::move(start), std::nullopt);
        return ranges;
    }

    // Calls func(n, key) for the first `count` partition keys owned by this shard,
    // with n counting them from 0. Must be called in a seastar thread.
    template <typename Func>
    void for_each_local_partition_key(uint64_t count, Func func) const {
        for (uint64_t index = 0, n = 0; n < count; ++index) {
            auto dk = make_partition_key(index);
            if (dht::static_shard_of(*s, dk.token()) == this_shard_id() && is_owned(dk.token())) {
                func(n++, std::move(dk));
                thread::maybe_yield();
            }
        }
    }

    shared_sstable make_new_sstable() {
        return _env.make_sstable(s, dir(), _env.new_generation(), _cfg.version, _cfg.buffer_size);
    }

    // Compacts `input` into new sstables, which it returns. Only `input` is read:
    // the table the compaction runs for holds no sstables, and the input is left
    // in place. Must be called in a seastar thread.
    compaction::compaction_result compact(sstables::test_env& env, std::vector<shared_sstable> input, bool garbage_collection, perf_sample* sample = nullptr) {
        cache_tracker tracker;
        cell_locker_stats cl_stats;
        tasks::task_manager tm;
        auto cm = make_lw_shared<compaction::compaction_manager>(tm, compaction::compaction_manager::for_testing_tag{});
        auto cf = make_lw_shared<replica::column_family>(s, env.make_table_config(), env.manager().attach_table_storage(*s, make_lw_shared<replica::storage_options>()), *cm, nullptr, env.manager(), cl_stats, tracker, nullptr);
        // A table's compaction groups must be stopped before they are destroyed.
        auto stop_cf = deferred_stop(*cf);

        auto descriptor = compaction::compaction_descriptor(std::move(input));
        if (garbage_collection) {
            descriptor.enable_garbage_collection(cf->get_sstable_set());
        }
        descriptor.creator = [this] (unsigned dummy) {
            return make_new_sstable();
        };
        descriptor.replacer = sstables::replacer_fn_no_op();
        descriptor.gc_state = cf->try_get_compaction_group_view_with_static_sharding().get_tombstone_gc_state();
        auto cdata = compaction::compaction_manager::create_compaction_data();
        compaction::compaction_progress_monitor progress_monitor;
        auto do_compact = [&] {
            return compaction::compact_sstables(std::move(descriptor), cdata, cf->try_get_compaction_group_view_with_static_sharding(), progress_monitor).get();
        };
        if (!sample) {
            return do_compact();
        }
        perf_sampler sampler;
        compaction::compaction_result ret;
        *sample = sampler.measure([&] {
            ret = do_compact();
        });
        return ret;
    }

    // Calls func(mutation) for each partition of compaction input sstable number sstable_index.
    // Must be called in a seastar thread.
    template <typename Func>
    void for_each_compaction_input_partition(unsigned sstable_index, Func func) {
        const auto sstables = _cfg.sstables;
        switch (_cfg.compaction_layout) {
        case compaction_input_layout::identical:
            for_each_local_partition_key(partitions_per_sstable(), [&] (uint64_t, dht::decorated_key dk) {
                func(make_partition(dk, 0, 1));
            });
            break;
        case compaction_input_layout::interleaved_partitions:
            for_each_local_partition_key(uint64_t(partitions_per_sstable()) * sstables, [&] (uint64_t n, dht::decorated_key dk) {
                if (n % sstables == sstable_index) {
                    func(make_partition(dk, 0, 1));
                }
            });
            break;
        case compaction_input_layout::interleaved_rows:
            for_each_local_partition_key(partitions_per_sstable(), [&] (uint64_t, dht::decorated_key dk) {
                func(make_partition(dk, sstable_index, sstables));
            });
            break;
        }
    }

    // Builds compaction input sstable number sstable_index the way the database
    // builds its sstables: the data is applied to a memtable, which is flushed
    // whenever it reaches memtable_size, and the flushed sstables are compacted
    // into one, with garbage collection disabled. Returns more than one sstable
    // only if the compaction strategy splits its output (time window).
    // Must be called in a seastar thread.
    std::vector<shared_sstable> build_compaction_input(sstables::test_env& env, unsigned sstable_index) {
        // The identical layout needs identical values and timestamps in every sstable,
        // the others need different ones. Seeds start at 1, since a linear congruential
        // engine treats 0 like 1.
        _generator.seed(_cfg.compaction_layout == compaction_input_layout::identical ? 1 : sstable_index + 1);

        std::vector<shared_sstable> flushed;
        auto mt = make_lw_shared<replica::memtable>(s);
        auto flush = [&] {
            auto sst = make_new_sstable();
            write_memtable_to_sstable(*mt, sst).get();
            sst->open_data().get();
            flushed.push_back(std::move(sst));
            mt = make_lw_shared<replica::memtable>(s);
        };
        for_each_compaction_input_partition(sstable_index, [&] (mutation m) {
            mt->apply(m);
            if (mt->occupancy().total_space() >= _cfg.memtable_size) {
                flush();
            }
        });
        if (mt->partition_count()) {
            flush();
        }
        if (flushed.size() <= 1) {
            return flushed;
        }
        auto ret = compact(env, flushed, false);
        for (auto& sst : flushed) {
            sst->mark_for_deletion();
        }
        return std::move(ret.new_sstables);
    }

    schema_ptr create_schema(compaction::compaction_strategy_type type) {
        schema_builder builder(this_smp_shard_count(), "ks", "perf-test", generate_legacy_id("ks", "perf-test"));
        builder.with_column("name", utf8_type, column_kind::partition_key);
        if (has_clustering_key()) {
            builder.with_column("ck", int32_type, column_kind::clustering_key);
        }
        for (unsigned i = 0; i < _cfg.num_columns; ++i) {
            builder.with_column(to_bytes(format("column{:04d}", i)), utf8_type);
        }
        builder.set_comment("Perf tests");
        builder.set_compaction_strategy(type);
        if (_cfg.compression) {
            builder.set_compressor_params(*_cfg.compression);
        }
        return builder.build(schema_builder::compact_storage::no);
    }

    using clk = std::chrono::steady_clock;
    static auto now() {
        return clk::now();
    }

    enum class sst_reader {
        full_scan,
        partitioned,
    };

    future<double> do_streaming(sst_reader reader_type) {
        const auto start = perf_sstable_test_env::now();

        // mimic the behavior of sstable_streamer::stream_sstable_mutations()
        auto sst_set = make_lw_shared<sstables::sstable_set>(sstables::make_partitioned_sstable_set(s));
        // stream all previously loaded sstables
        for (auto& sst : _sst) {
            sst_set->insert(sst);
        }
        // do not compact when performing streaming, as we focus on the read
        // performance
        auto reader = mutation_reader{nullptr};
        if (reader_type == sst_reader::full_scan) {
            reader = sst_set->make_full_scan_reader(s,
                                                    _env.make_reader_permit(),
                                                    tracing::trace_state_ptr{},
                                                    default_read_monitor_generator());
        } else {
            const auto full_partition_range = dht::partition_range::make_open_ended_both_sides();
            auto& slice = s->full_slice();
            reader = sst_set->make_range_sstable_reader(s,
                                                        _env.make_reader_permit(),
                                                        full_partition_range,
                                                        slice,
                                                        tracing::trace_state_ptr{},
                                                        streamed_mutation::forwarding::no,
                                                        mutation_reader::forwarding::no);
        }
        auto frag_stream = mutation_fragment_v1_stream{std::move(reader)};
        size_t num_partitions_processed = 0;
        while (auto frag = co_await frag_stream()) {
            if (frag->is_partition_start()) {
                ++num_partitions_processed;
            }
            auto frozen_frag = freeze(*s, *frag);
        }
        co_await frag_stream.close();

        const auto end = perf_sstable_test_env::now();
        const auto duration = std::chrono::duration<double>(end - start).count();
        co_return num_partitions_processed / duration;
    }

public:
    perf_sstable_test_env(conf cfg, sstable_compressor_factory& scf)
           : _env({}, scf)
           , _cfg(std::move(cfg))
           , s(create_schema(cfg.compaction_strategy))
           , _distribution('@', '~')
           , _mt(make_lw_shared<replica::memtable>(s))
    {
        if (!_cfg.memtable_size) {
            _cfg.memtable_size = memory::stats().total_memory() / 4;
        }
    }

    future<> stop() {
        _sst.clear();
        _compaction_input.clear();
        return _env.stop();
    }

    future<> fill_memtable() {
        return seastar::async([this] {
            for_each_local_partition_key(partitions_per_sstable(), [this] (uint64_t, dht::decorated_key dk) {
                _mt->apply(make_partition(dk, 0, 1));
            });
        });
    }

    // Every layout gives each input sstable partitions_per_sstable() partitions
    // with rows_per_partition rows each, so they all compact the same amount of input.
    future<> prepare_compaction_input() {
        co_await test_setup::create_empty_test_dir(dir());
        co_await sstables::test_env::do_with_async([this] (sstables::test_env& env) {
            for (unsigned i = 0; i < _cfg.sstables; ++i) {
                std::ranges::move(build_compaction_input(env, i), std::back_inserter(_compaction_input));
            }
        });
    }

    future<> prepare_needs_cleanup_input() {
        _owned_ranges = make_owned_ranges();
        co_await prepare_compaction_input();
        const auto& sst = _compaction_input.at(0);
        std::cout << format("shard {}: {} sstable, data {} MB, about {} partitions\n", this_shard_id(), sst->get_version(),
                sst->ondisk_data_size() >> 20, sst->get_estimated_key_count());
    }

    future<> load_sstables(unsigned iterations) {
        std::filesystem::path sst_dir_path{this->dir()};
        auto dir = co_await open_directory(sst_dir_path.native());
        auto h = dir.list_directory([&](directory_entry de) -> future<> {
            std::filesystem::path sst_path = sst_dir_path / de.name.begin();
            auto entry = parse_path(sst_path, s->ks_name(), s->cf_name()).value();
            if (entry.component == component_type::TOC) {
                auto sst = _env.make_sstable(s, this->dir(), entry.generation, entry.version);
                co_await sst->load(s->get_sharder());
                _sst.push_back(sst);
            }
        });
        co_await h.done();
    }

    // Mappers below
    future<double> flush_memtable(int idx) {
        return seastar::async([this, idx] {
            size_t partitions = _mt->partition_count();

            test_setup::create_empty_test_dir(dir()).get();
            auto sst = _env.make_sstable(s, dir(), sstables::generation_type(idx), _cfg.version, _cfg.buffer_size);

            auto start = perf_sstable_test_env::now();
            write_memtable_to_sstable(*_mt, sst).get();
            auto end = perf_sstable_test_env::now();

            _mt->revert_flushed_memory();

            auto duration = std::chrono::duration<double>(end - start).count();
            return partitions / duration;
        });
    }

    future<counted_run> compaction(int idx) {
        return sstables::test_env::do_with_async_returning<counted_run>([this] (sstables::test_env& env) {
            perf_sample sample;
            auto ret = compact(env, _compaction_input, true, &sample);
            // The input is reused by the next run, the output is not.
            for (auto& sst : ret.new_sstables) {
                sst->mark_for_deletion();
            }

            auto partitions_per_sstable = this->partitions_per_sstable();
            if (_cfg.compaction_strategy != compaction::compaction_strategy_type::time_window) {
                SCYLLA_ASSERT(ret.new_sstables.size() == 1);
            }
            auto total_keys_written = std::accumulate(ret.new_sstables.begin(), ret.new_sstables.end(), uint64_t(0), [] (uint64_t n, const sstables::shared_sstable& sst) {
                return n + sst->get_estimated_key_count();
            });
            SCYLLA_ASSERT(total_keys_written >= partitions_per_sstable);

            // The output size depends on how much the input overlaps, so report
            // input rows, which are the same for all layouts.
            uint64_t input_rows = uint64_t(partitions_per_sstable) * _cfg.rows_per_partition * _cfg.sstables;
            return counted_run{
                .units_per_sec = input_rows / sample.time.count(),
                .units = input_rows,
                .sample = sample,
            };
        });
    }

    // The sstable has no partitions in the gaps, so needs_cleanup() has to check all of them.
    future<counted_run> needs_cleanup(int idx) {
        return seastar::async([this] {
            // A new sstable object, so that nothing is cached by the previous run.
            const auto& input = _compaction_input.at(0);
            auto sst = _env.make_sstable(s, dir(), input->generation(), input->get_version());
            sst->load(s->get_sharder()).get();

            const auto& io_stats = engine().get_io_stats();
            const auto reads = io_stats.aio_reads;
            const auto read_bytes = io_stats.aio_read_bytes;
            perf_sampler sampler;
            bool found = false;
            auto sample = sampler.measure([&] {
                found = compaction::needs_cleanup(sst, _owned_ranges, _env.make_reader_permit()).get();
            });
            if (found) {
                throw std::runtime_error("needs_cleanup() found a partition in an unowned range, but none was generated there");
            }
            std::cout << format("shard {}: {} gaps checked in {:.2f} ms, {} reads, {} KB\n", this_shard_id(), _cfg.unowned_ranges,
                    sample.time.count() * 1000, io_stats.aio_reads - reads, (io_stats.aio_read_bytes - read_bytes) >> 10);
            return counted_run{
                .units_per_sec = _cfg.unowned_ranges / sample.time.count(),
                .units = _cfg.unowned_ranges,
                .sample = sample,
            };
        });
    }

    future<double> read_all_indexes(int idx) {
        return do_with(test(_sst[0]), [this] (auto& sst) {
            const auto start = perf_sstable_test_env::now();

            return sst.read_indexes(_env.make_reader_permit()).then([start] (const auto& indexes) {
                auto end = perf_sstable_test_env::now();
                auto duration = std::chrono::duration<double>(end - start).count();
                return indexes.size() / duration;
            });
        });
    }

    future<double> read_sequential_partitions(int idx) {
        return with_closeable(_sst[0]->make_reader(s, _env.make_reader_permit(), query::full_partition_range, s->full_slice()), [this] (auto& r) {
            auto start = perf_sstable_test_env::now();
            auto total = make_lw_shared<size_t>(0);
            auto done = make_lw_shared<bool>(false);
            return do_until([done] { return *done; }, [this, done, total, &r] {
                return read_mutation_from_mutation_reader(r).then([this, done, total] (mutation_opt m) {
                    if (!m) {
                        *done = true;
                    } else {
                        // Write mode writes rows_per_partition rows, each with num_columns cells.
                        unsigned rows = 0;
                        bool valid = true;
                        for (auto& e : m->partition().clustered_rows()) {
                            ++rows;
                            valid = valid && e.row().cells().size() == _cfg.num_columns;
                        }
                        if (!valid || rows != _cfg.rows_per_partition) {
                            throw std::invalid_argument("Invalid sstable found. Maybe you ran write mode with different num_columns or rows-per-partition settings?");
                        } else {
                            (*total)++;
                        }
                    }
                });
            }).then([total, start] {
                auto end = perf_sstable_test_env::now();
                auto duration = std::chrono::duration<double>(end - start).count();
                return *total / duration;
            });
        });
    }

    future<double> full_scan_streaming(int idx) {
        return do_streaming(sst_reader::full_scan);
    }

    future<double> partitioned_streaming(int idx) {
        return do_streaming(sst_reader::partitioned);
    }
};

// The function func should carry on with the test, and return the number of units (partitions by default) processed
// per second, or a counted_run. time_runs will then map reduce it, and return the aggregate units / sec for the whole
// system. For a counted_run, it also reports the instructions and allocations per unit.
template <typename Func>
future<> time_runs(unsigned iterations, unsigned parallelism, sharded<perf_sstable_test_env>& dt, Func func, std::string_view unit = "partitions", std::string_view unit_singular = "partition") {
    using namespace boost::accumulators;
    using result_type = typename std::invoke_result_t<Func, perf_sstable_test_env&, int>::value_type;
    constexpr bool counted = std::is_same_v<result_type, counted_run>;
    auto acc = make_lw_shared<accumulator_set<double, features<tag::mean, tag::error_of<tag::mean>>>>();
    auto total = make_lw_shared<counted_run>();
    auto idx = std::views::iota(0, int(iterations));
    return do_for_each(idx.begin(), idx.end(), [parallelism, acc, total, &dt, func] (auto iter) {
        auto idx = std::views::iota(0, int(parallelism));
        return parallel_for_each(idx.begin(), idx.end(), [&dt, func, acc, total] (auto idx) {
            return dt.map_reduce(adder<result_type>(), func, std::move(idx)).then([acc, total] (result_type result) {
                auto& a = *acc;
                if constexpr (counted) {
                    a(result.units_per_sec);
                    *total += result;
                } else {
                    a(result);
                }
                return make_ready_future<>();
            });
        });
    }).then([=] {
        std::cout << format("{:.2f}", mean(*acc)) << " +- " << format("{:.2f}", error_of<tag::mean>(*acc)) << " " << unit << " / sec (";
        // Counters are per shard, so the counts of concurrent runs on a shard
        // would include each other's work.
        if (counted && parallelism == 1) {
            std::cout << format("{:.0f} insns/{}, {:.1f} allocs/{}, ",
                    double(total->sample.instructions) / total->units, unit_singular,
                    double(total->sample.allocations) / total->units, unit_singular);
        }
        std::cout << iterations << " runs, " << parallelism << " concurrent ops)\n";
    });
}
