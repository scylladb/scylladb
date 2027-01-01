/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#include "replica/logstor/segment_manager.hh"
#include "replica/logstor/segment_file.hh"
#include "replica/logstor/segment_pool.hh"
#include "replica/logstor/erased_ranges.hh"
#include "replica/logstor/ondisk.hh"
#include "replica/logstor/record_stream.hh"
#include "replica/logstor/segment_scanner.hh"
#include "exceptions/exceptions.hh"
#include "replica/compaction_group.hh"
#include "backlog_controller.hh"
#include "replica/logstor/index.hh"
#include "replica/logstor/logstor.hh"
#include "replica/logstor/types.hh"
#include "replica/logstor/compaction.hh"
#include "replica/logstor/compaction_driver.hh"
#include "replica/logstor/compaction_policy.hh"
#include <absl/container/flat_hash_map.h>
#include <algorithm>
#include <ranges>
#include <array>
#include <chrono>
#include <concepts>
#include <exception>
#include <functional>
#include <numeric>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <seastar/core/file.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/fstream.hh>
#include <seastar/core/simple-stream.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/core/metrics.hh>
#include <seastar/core/loop.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/core/when_all.hh>
#include <seastar/core/on_internal_error.hh>
#include <seastar/core/shard_id.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/parallel_for_each.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/coroutine/try_future.hh>
#include <seastar/coroutine/exception.hh>
#include <seastar/core/abort_source.hh>
#include <seastar/core/temporary_buffer.hh>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/timer.hh>
#include <seastar/util/memory-data-source.hh>
#include <seastar/util/lazy.hh>
#include <seastar/util/closeable.hh>
#include <seastar/util/defer.hh>
#include <seastar/coroutine/as_future.hh>
#include "replica/logstor/write_buffer.hh"
#include "utils/error_injection.hh"
#include "utils/exceptions.hh"
#include "utils/serialized_action.hh"
#include "utils/small_vector.hh"
#include "replica/logstor/table_catalog.hh"

namespace replica::logstor {

// Maps the shares demand of the rate controller, in [0, 1], to CPU shares: min_shares at 0, at or
// above the threshold anchor, and logstor_compaction_max_shares at 1, at the space floor. The
// function is linear, because the demand already has the shape of the shares ramp, see
// compaction_rate_controller.
class compaction_shares_controller : public backlog_controller {
public:
    // The shares at or above the threshold anchor. It is the floor that the sstable compaction
    // controller uses.
    static constexpr float min_shares = 50.0f;

    compaction_shares_controller(scheduling_group sg, float static_shares, float max_shares,
            std::chrono::milliseconds interval, std::function<float()> current_backlog)
        : backlog_controller(std::move(sg), interval, make_control_points(max_shares),
                std::move(current_backlog), static_shares) {
    }

    void set_max_shares(float max_shares) {
        _control_points = make_control_points(max_shares);
    }

private:
    static std::vector<control_point> make_control_points(float max_shares) {
        // The negated comparison also replaces a NaN.
        if (!(max_shares >= min_shares)) {
            logstor_logger.warn("logstor_compaction_max_shares {} is below the minimum of {}. The minimum is used",
                    max_shares, min_shares);
            max_shares = min_shares;
        }
        return {
                {0.0f, min_shares},
                {1.0f, max_shares},
        };
    }
};

class compaction_manager_impl : public compaction_manager, private compaction_driver::host {
public:

    struct compaction_config {
        bool compaction_enabled;
        // The space floor as a fraction of the disk.
        utils::updateable_value<double> compaction_space_floor;
        // A segment is a candidate for automatic compaction while its utilization is at most
        // this, see compaction_rate_controller.
        utils::updateable_value<double> compaction_utilization_threshold;
        // The threshold at the ceiling of the threshold curve and above, see
        // utilization_threshold_curve.
        utils::updateable_value<double> compaction_min_utilization_threshold;
        seastar::scheduling_group compaction_sg;
        utils::updateable_value<float> compaction_static_shares;
        utils::updateable_value<float> compaction_max_shares;
        seastar::scheduling_group separator_sg;
        seastar::scheduling_group split_compaction_sg;
    };

private:
    segment_manager_impl& _sm;
    compaction_config _cfg;

    bool _admission_closed{false};

    bool can_submit_compaction() const noexcept override {
        return !_admission_closed && _cfg.compaction_enabled;
    }

    struct stats {
        uint64_t segments_in{0};
        uint64_t segments_out{0};
        uint64_t records_skipped{0};
        uint64_t records_rewritten{0};
        uint64_t bytes_read{0};
        uint64_t failures{0};
        uint64_t separator_buffers_flushed{0};
        uint64_t separator_segments_freed{0};
        uint64_t separator_flush_failures{0};
    } _stats;

    compaction_shares_controller _shares_controller;
    utils::observer<float> _compaction_static_shares_observer;
    utils::observer<float> _compaction_max_shares_observer;

    struct group_compaction_state {
        shared_future<> completion{make_ready_future<>()};
        abort_source as;
        int compaction_disabled_counter{0};

        bool running() const noexcept {
            return !completion.available();
        }
    };

    using group_compaction_state_map = absl::flat_hash_map<logstor_group*, std::unique_ptr<group_compaction_state>>;
    group_compaction_state_map _groups;

    schema_table_size_estimator _schema_table_sizes;

    compaction_driver _driver;

public:
    compaction_manager_impl(segment_manager_impl& sm, compaction_config cfg)
        : _sm(sm)
        , _cfg(std::move(cfg))
        , _shares_controller(
                _cfg.compaction_sg,
                _cfg.compaction_static_shares.get(),
                _cfg.compaction_max_shares.get(),
                compaction_rate_control_period,
                [this] {
                    return float(_driver.shares_demand());
                }
            )
        , _compaction_static_shares_observer(_cfg.compaction_static_shares.observe([this] (float new_shares) {
            return _shares_controller.update_static_shares(new_shares);
        }))
        , _compaction_max_shares_observer(_cfg.compaction_max_shares.observe([this] (float new_max_shares) {
            logstor_logger.info("Updating logstor compaction max shares to {}", new_max_shares);
            _shares_controller.set_max_shares(new_max_shares);
        }))
        , _driver(*this, compaction_driver::config{
                .space_floor = _cfg.compaction_space_floor,
                .utilization_threshold = _cfg.compaction_utilization_threshold,
                .min_utilization_threshold = _cfg.compaction_min_utilization_threshold,
                .sg = _cfg.compaction_sg,
            })
    {}

    future<> start();
    future<> stop();

    const stats& get_stats() const noexcept { return _stats; }
    const compaction_driver& driver() const noexcept { return _driver; }
    void notify_segment_wait() noexcept { _driver.notify_segment_wait(); }

    future<> flush_separator_buffer(separator_buffer&, logstor_group&, abort_source&) override;
    future<> flush_group_separator(logstor_group&, noncopyable_function<future<> ()> wait_for_writes) noexcept override;
    future<owned_write_buffer> allocate_separator_buffer() override;
    future<> flush_all_separator_buffers(std::optional<segment_sequence>);

    void add(logstor_group&) override;

    void submit(logstor_group&) override;
    void on_automatic_compaction_enabled() noexcept override;
    future<> stop_ongoing_compactions(logstor_group&) override;
    future<> remove(logstor_group&) override;
    bool is_registered(logstor_group&) const noexcept override;
    future<compaction_reenabler> disable_compaction(logstor_group&) override;
    compaction_reenabler disable_compaction_no_wait(logstor_group&) override;
    future<compaction_reenabler> stop_and_disable_compaction(logstor_group&) override;
    // `limits` bound the batch that the job selects: the limits of the automatic policy, or any
    // batch with a net gain for a compaction that was asked for explicitly.
    future<> submit_normal_compaction(logstor_group&, compaction_batch_limits limits) override;
    future<> submit_split_compaction(logstor_group&, mutation_writer::classify_by_token_group, split_target_group) override;

    size_t schema_table_size_estimate(table_id table) const noexcept override {
        return _schema_table_sizes.estimate(table);
    }

    // Adds the schema table size of a full segment that joins a compaction group of the table.
    void add_schema_table_size_sample(table_id table, size_t schema_table_size) noexcept {
        _schema_table_sizes.add_sample(table, schema_table_size);
    }

    void erase_schema_table_size_estimate(table_id table) noexcept {
        _schema_table_sizes.erase(table);
    }

private:
    // compaction_driver::host
    future<compaction_driver::ranking> find_top_compaction_candidates(const compaction_batch_limits&, size_t max_candidates,
            compaction_driver::host::group_filter filter) override;
    bool can_start(const logstor_group*) const noexcept override;
    compaction_driver::shard_sample sample() const noexcept override;

    future<> submit_group_compaction(logstor_group&, std::function<future<>(group_compaction_state&)>, scheduling_group);
    future<> do_compaction(logstor_group&, compaction_batch_limits, abort_source&);
    future<> do_split_compaction(logstor_group&, mutation_writer::classify_by_token_group, split_target_group, abort_source&);

    group_compaction_state& get_group_state(logstor_group&);
    group_compaction_state* find_group_state(logstor_group&) noexcept;

    // Disables compaction of the group until the returned reenabler is destroyed.
    compaction_reenabler hold_compaction_disabled(logstor_group&, group_compaction_state&);

    // Makes one attempt to write the records of the buffer to a new segment of the group and to
    // make the index point at the records there.
    // An abort request of the abort source ends the wait for a segment.
    // If it fails, the index is not changed, the buffer keeps its records and the guards of its
    // source segments, and the caller can call it again.
    future<> try_write_separator_buffer(separator_buffer&, logstor_group&, abort_source&);
};

future<> compaction_manager_impl::stop() {
    if (_admission_closed) {
        co_return;
    }
    _admission_closed = true;
    _driver.request_stop();

    for (auto& [cg, state] : _groups) {
        state->as.request_abort();
    }
    co_await coroutine::parallel_for_each(_groups, [] (auto& entry) -> future<> {
        return entry.second->completion.get_future().handle_exception([] (std::exception_ptr) {});
    });

    co_await _driver.stop();

    co_await _shares_controller.shutdown();

    _groups.clear();
}

struct separator_task {
    std::vector<separator_record> records;
    // Where the chunk holding the records was written, which is what the records' own locations are
    // relative to.
    segment_position chunk_position{};
    segment_keep_guard keep_guard;
    segment_sequence seq_num{};
    utils::phased_barrier::operation write_op;
};

// The largest read buffer of a segment scan. It is the largest segment size today
// (segment_descriptor_hist_options), so a scan reads a segment in one buffer.
static constexpr size_t max_scan_buffer_size = 128 * 1024;

// One lasting cause can keep many segments, so the warning of a kept segment has a rate limit.
static thread_local logger::rate_limit kept_segment_rate_limit{std::chrono::seconds(10)};
// One lasting cause fails the separator operations of many groups, and each of them logs each
// failed attempt.
static thread_local logger::rate_limit separator_retry_rate_limit{std::chrono::seconds(10)};

// The retry policy of one separator operation: one flush of a separator buffer, one separator
// task, or the writes of one separator task to one compaction group. Each error is tried again,
// after a sleep that grows up to 10 seconds, until the operation succeeds or its table or logstor
// stops.
// One object serves all the steps of one operation, so the steps share the backoff.
//
// No error aborts the node here, because the records stay readable in their source segments, and a
// restart only finds the same records to separate.
// A broken invariant must abort where the code finds it, because a retry cannot repair it.
class separator_retry {
    static constexpr std::chrono::milliseconds max_sleep_time = std::chrono::seconds(10);
    // The longest time from a stop to the end of the sleep.
    static constexpr std::chrono::milliseconds stop_check_period{100};

    // The log messages name the operation, and its table if it has one table.
    std::string_view _operation;
    std::optional<table_id> _table;
    noncopyable_function<bool ()> _stopped;
    uint64_t& _failed_attempts;
    std::chrono::milliseconds _sleep_time{100};
    // The sleep uses a timer and a promise of the object, because seastar::sleep() allocates, and
    // the retry must also wait when allocations fail.
    promise<> _sleep_done;
    timer<> _sleep_timer{[this] { _sleep_done.set_value(); }};

public:
    // `stopped` returns true when the operation must not be tried again, because nothing needs its
    // records in a segment of their group. `failed_attempts` counts each failed attempt.
    separator_retry(std::string_view operation, std::optional<table_id> table, noncopyable_function<bool ()> stopped, uint64_t& failed_attempts)
        : _operation(operation)
        , _table(table)
        , _stopped(std::move(stopped))
        , _failed_attempts(failed_attempts)
    {}

    // The timer points at the object.
    separator_retry(separator_retry&&) = delete;

    // The caller calls the function after a failed attempt of a step.
    // The returned future resolves to true, after a sleep, when the caller must try the step again.
    // A stop ends the sleep early, and the caller then makes one last attempt.
    // It resolves to false when `stopped()` returns true.
    // The function does not fail, so that the caller cannot take a failure of the retry itself for a
    // stop.
    future<bool> after_failed_step(std::exception_ptr ex) noexcept;
};

future<bool> separator_retry::after_failed_step(std::exception_ptr ex) noexcept {
    ++_failed_attempts;

    // The logger formats the subject, and it does not throw when the allocation of the text fails.
    const auto subject = seastar::value_of([this] {
        return _table ? fmt::format("{} of table {}", _operation, *_table) : fmt::format("{}", _operation);
    });

    if (_stopped()) {
        // A caller that stops does not report the failure again, so this message has no rate limit.
        logstor_logger.warn("Separator {} failed: {}. It is not tried again because of a stop, so its records stay in kept segments", subject, ex);
        co_return false;
    }

    logstor_logger.log(log_level::warn, separator_retry_rate_limit,
            "Separator {} failed: {}. It is tried again in {} ms", subject, ex, _sleep_time.count());

    const auto deadline = timer<>::clock::now() + std::exchange(_sleep_time, std::min(_sleep_time * 2, max_sleep_time));
    while (timer<>::clock::now() < deadline && !_stopped()) {
        _sleep_done = {};
        _sleep_timer.arm(std::min(deadline, timer<>::clock::now() + stop_check_period));
        co_await _sleep_done.get_future();
    }
    utils::get_local_injector().enter("logstor_separator_retry_resumed");
    co_return true;
}

class segment_manager_impl {

    class recovery;

    struct stats {
        std::array<uint64_t, write_source_count> bytes_written{0};
        std::array<uint64_t, write_source_count> data_bytes_written{0};
        uint64_t write_failures{0};
        uint64_t bytes_read{0};
        uint64_t data_bytes_read{0};
        uint64_t bytes_freed{0};
        uint64_t segments_allocated{0};
        uint64_t segments_freed{0};
        uint64_t compaction_bytes_written{0};
        uint64_t compaction_data_bytes_written{0};
        uint64_t separator_bytes_written{0};
        uint64_t separator_data_bytes_written{0};
        uint64_t live_record_bytes{0};
        uint64_t live_padded_record_bytes{0};
        uint64_t live_record_count{0};
        uint64_t separator_task_failures{0};
        uint64_t kept_segments{0};
    };

    segment_geometry _geometry;
    file_manager _file_mgr;
    compaction_manager_impl _compaction_mgr;

    segment_manager_config _cfg;
    table_catalog& _catalog;

    stats _stats;
    record_stream_stats _stream_stats;
    // The statistics of the segments that the groups of this shard own, with their distribution by
    // utilization. Each segment_set of the shard adds its changes to them, see segment_set.
    shard_segment_totals _segment_stats;
    seastar::metrics::metric_groups _metrics;

    static constexpr size_t segment_pool_capacity = 128;

    // One descriptor per segment on disk, so its size is at least actual_max_segments(). Recovery
    // grows it to the segments that it finds, and keeps the descriptors of the files that it
    // retires, which are not used again.
    std::vector<segment_descriptor> _segment_descs;

    // Opens the segments of this shard for the segment allocator.
    class allocator_opener final : public segment_allocator::segment_opener {
        segment_manager_impl& _sm;
    public:
        explicit allocator_opener(segment_manager_impl& sm) noexcept : _sm(sm) {}
        bool is_ready(log_segment_id segment_id) override { return _sm.is_segment_ready(segment_id); }
        future<seg_ptr> open(log_segment_id segment_id) override { return _sm.open_segment(segment_id); }
    };
    allocator_opener _allocator_opener{*this};
    segment_allocator _allocator;

    seg_ptr _active_segment;
    // A write appends only to an active segment above this floor. An erase raises the floor to its
    // sequence S, so that the next write to the range of the erase lands above S.
    segment_sequence _active_segment_floor{0};
    segment_pool _segment_pool;
    std::optional<shared_future<>> _switch_segment_fut;
    segment_sequence _next_segment_seq{1};

    // The shard keeps its erased ranges here. Recovery loads them before it scans the segments, and
    // erase() adds to them.
    erased_ranges _erased_ranges;
    // The erases of every table of the shard share the erased ranges and their file, so the update
    // and the save of one erase complete before the next begins.
    seastar::semaphore _erased_ranges_sem{1};

    seastar::gate _async_gate;

    // The used segments that recovery could not give whole to a compaction group. start()
    // separates them, because a separator flush needs the segment pool, which start() fills.
    std::vector<log_segment_id> _segments_to_separate;

    // The stage of the segment manager. do_recovery() must run once on a new segment manager, and
    // start() must run once after the recovery succeeded. A recovery that fails leaves the stage at
    // created.
    enum class lifecycle { created, recovered, started };
    lifecycle _lifecycle{lifecycle::created};

    // Fails with an internal error when the segment manager is not at the expected stage.
    void check_lifecycle(lifecycle expected, std::string_view call) const;

    // The registry is declared ahead of the buffer pools, because their buffers and writers point
    // into it.
    column_mapping_registry _column_mappings;

    write_buffer_pool _compaction_buffer_pool;
    write_buffer_pool _separator_buffer_pool;
    abort_source _separator_buffer_abort;
    write_buffer_pool _stream_buffer_pool;
    utils::observer<unsigned> _max_record_stream_sinks_observer;

    // Returns the number of buffers that `max_sinks` record stream sinks hold. The pool has the
    // buffers of one sink at least, so that a limit of 0 does not stop all the streams.
    static size_t stream_buffer_capacity(unsigned max_sinks) noexcept {
        return record_stream_sink_buffers * std::max<size_t>(max_sinks, 1);
    }
    bool _stopping{false};

    static constexpr size_t separator_queue_depth = 16;

    seastar::queue<separator_task> _separator_task_queue;
    seastar::semaphore _separator_enqueue_sem{1};
    future<> _separator_fiber{make_ready_future<>()};

    utils::phased_barrier _writes_phaser{"logstor_sm_writes"};

public:
    static constexpr size_t block_alignment = ondisk::block_alignment;

    segment_manager_impl(segment_manager_config, table_catalog&);

    segment_manager_impl(const segment_manager_impl&) = delete;
    segment_manager_impl& operator=(const segment_manager_impl&) = delete;

    future<recovery_summary> do_recovery();

    future<> start();
    future<> stop();

    future<> write(mixed_write_buffer&);

    // Writes the records of `wb` to a new full segment, completes the writes of `wb`, so that the
    // index points at the records in the segment, and adds the segment to `cg`.
    // If it fails, the writes of `wb` are not complete, `wb` keeps its records, and the segment is
    // freed. The caller can then call it again or abort the writes of `wb`.
    // The first call finishes the chunk of `wb`, so `wb` takes no more records, also when the call
    // fails.
    future<> write_full_segment(full_write_buffer&, logstor_group&, write_source, abort_source* = nullptr);

    future<log_record> read(record_location) noexcept;

    column_mapping_registry& column_mappings() noexcept { return _column_mappings; }
    const column_mapping_registry& column_mappings() const noexcept { return _column_mappings; }

    void drop_table_state(table_id table) noexcept;

    // Returns the registry entry of the schema version of a record that is rewritten from its
    // bytes. A scan delivers a record only after the registry took the entry of its version, so a
    // missing entry is an internal error.
    const schema_mapping& mapping_for_rewrite(const record_header& header, record_location location) const {
        const auto* mapping = _column_mappings.find(header.table, header.schema_version);
        if (!mapping) [[unlikely]] {
            on_internal_error(logstor_logger, fmt::format("Record at {} of table {} has schema version {}, which has no column mapping for the table",
                    location, header.table, header.schema_version));
        }
        return *mapping;
    }

    void on_add_record(record_location) noexcept;
    void on_free_record(record_location) noexcept;
    void on_move_record(record_location from, record_location to) noexcept;

    using register_mappings = bool_class<class register_mappings_tag>;

    // Calls `fn` for each chunk of the segment, in order. With register_mappings::yes, the registry
    // takes the entries of the chunk's schema table before `fn` is called, so that the records of
    // the chunk can be rewritten. A scan that rewrites only records whose versions the registry
    // already has can use register_mappings::no.
    template <typename Func>
        requires std::same_as<std::invoke_result_t<Func&, const scanned_chunk&>, future<>>
    future<> for_each_chunk(log_segment_id segment_id, Func fn, register_mappings reg = register_mappings::yes) {
        const auto buffer_size = std::min<size_t>(_cfg.segment_size, max_scan_buffer_size);
        co_await with_segment_input_stream(segment_id, buffer_size, [&] (seastar::input_stream<char>& in) -> future<> {
            segment_scanner scanner(in, segment_id, _cfg.segment_size);
            while (auto* chunk = co_await scanner.next_chunk()) {
                if (reg) {
                    register_column_mappings(*chunk, segment_id);
                }
                co_await fn(*chunk);
            }
        });
    }

    // Adds the entries of the schema table of `chunk` to the registry.
    // Throws std::runtime_error if the registry rejects an entry. The chunk passed its CRC check, so
    // the cause is a writer bug or a corruption that the CRC does not detect, and the scan fails.
    void register_column_mappings(const scanned_chunk& chunk, log_segment_id segment_id) {
        for (const auto& e : chunk.schema_table()) {
            try {
                _column_mappings.add(e.table, e.schema_version, e.mapping);
            } catch (const std::runtime_error&) {
                std::throw_with_nested(std::runtime_error(fmt::format("The schema table of a chunk in {} is not valid", segment_id)));
            }
        }
    }

    // Calls `fn` for each chunk of the segments, in the order of the segment ids.
    template <std::ranges::input_range Segments, typename Func>
        requires std::same_as<std::ranges::range_value_t<Segments>, log_segment_id>
            && std::same_as<std::invoke_result_t<Func&, const scanned_chunk&>, future<>>
    future<> for_each_chunk(Segments&& segments, Func fn, register_mappings reg = register_mappings::yes) {
        std::vector<log_segment_id> sorted_segments(std::ranges::begin(segments), std::ranges::end(segments));
        std::ranges::sort(sorted_segments);

        for (auto segment_id : sorted_segments) {
            co_await for_each_chunk(segment_id, std::ref(fn), reg);
        }
    }

    // Calls `fn` for each record of the segment, or of the segments in the order of their ids. `fn`
    // is called for each record, also the ones it skips: for those, an `fn` that is not a coroutine
    // and returns a ready future does not allocate.
    template <typename Segments, typename Func>
        requires std::same_as<std::invoke_result_t<Func&, const chunk_record&>, future<>>
    future<> for_each_record(Segments&& segments, Func fn, register_mappings reg = register_mappings::yes) {
        co_await for_each_chunk(std::forward<Segments>(segments), [&fn] (const scanned_chunk& chunk) -> future<> {
            for (const auto& record : chunk.records()) {
                co_await fn(record);
            }
        }, reg);
    }

    struct recovery_stats {
        // The records of a tablet that is not on this shard, which are dropped.
        uint64_t dropped_records{0};
        // The full segments that fit no single compaction group of this shard. Their records are
        // separated one by one.
        uint64_t separated_segments{0};
    };

    using needs_separation = bool_class<class needs_separation_tag>;

    // Gives a full segment that holds a record of an index back to its compaction group.
    // `first_chunk` is the header of the first chunk of the segment, which the scan of the segment
    // returns. Returns needs_separation::yes when the records of the segment must be separated
    // instead: the segment is mixed, or it is full and fits no single group.
    needs_separation place_recovered_segment(log_segment_id, const ondisk::chunk_header& first_chunk, recovery_stats&);

    // Separates the records of the segments that recovery listed in `_segments_to_separate`.
    future<> separate_recovered_segments();

    // Writes the live records of the segment through the separator of the group of each record.
    future<> separate_segment_records(log_segment_id, recovery_stats&);

    using index_resolver = segment_manager::index_resolver;

    // Returns a resolver that gives the index of the table that a record belongs to, or nullptr
    // if the record does not belong to a table or compaction group of this shard.
    index_resolver make_index_resolver(recovery_stats& stats);

    // The schema versions that the schema tables of a segment list, each once.
    using segment_schema_versions = utils::small_vector<table_schema_version, 2>;
    // The segments that list each schema version.
    using segments_by_schema_version = std::unordered_map<table_schema_version, utils::chunked_vector<log_segment_id>>;

    struct rebuild_index_result {
        // The header of the first chunk of each scanned segment, by segment id. A segment with no
        // valid chunk, or that the scan skipped, has no header here.
        utils::chunked_vector<std::optional<ondisk::chunk_header>> first_chunk_headers;
        segment_sequence max_segment_seq{0};
        segments_by_schema_version schema_version_segments;
        // The lowest segment sequence found. It is empty when no segment holds a valid chunk.
        std::optional<segment_sequence> min_segment_seq;
        // The records that an erased range covers, which the scan left out. The count does not
        // include the records of a skipped segment, because the scan does not read them.
        uint64_t erased_records{0};
    };

    // Scans every segment below segment_count into the indexes the resolver names, the way
    // recovery does, and leaves out the records that the erased ranges cover.
    // Skips a full segment when the erased ranges cover all of its records.
    future<rebuild_index_result> rebuild_index(uint64_t segment_count, const index_resolver&, const erased_ranges&);

    struct index_segment_result {
        segment_schema_versions schema_versions;
        // The records that an erased range covers, which the scan left out.
        uint64_t erased_records{0};
    };

    // Decides between two records of one key with the same timestamp: returns true if the record at
    // `candidate` replaces the record at `stored` in the index.
    using tie_rule = noncopyable_function<bool(const index_entry& stored, const index_entry& candidate)>;

    // Scans one segment into the resolver's indexes, and leaves out the records that the erased
    // ranges cover. Of two records of one key, the record with the higher timestamp wins, and
    // `candidate_wins_tie` decides between two records with the same timestamp.
    // `seq` is the sequence of the segment.
    future<index_segment_result> index_segment_records(log_segment_id, segment_sequence seq, const tie_rule& candidate_wins_tie, const index_resolver&,
            const erased_ranges&);

    // The function reads the erased ranges from the file, as recovery does, so that an erase counts
    // only once it is durable.
    // The function is a coroutine, so that the resolver and the erased ranges stay alive until the
    // scan ends.
    future<> rebuild_index_from_disk(index_resolver resolve) {
        const auto erased = co_await erased_ranges::load(_cfg.base_dir, _file_mgr.shard());
        co_await rebuild_index(_file_mgr.allocated_file_count() * _geometry.segments_per_file(), resolve, erased);
    }

    compaction_manager& get_compaction_manager() noexcept {
        return _compaction_mgr;
    }

    const compaction_manager& get_compaction_manager() const noexcept {
        return _compaction_mgr;
    }

    uint64_t get_segment_size() const noexcept {
        return _cfg.segment_size;
    }

    segment_sequence segment_seq(log_segment_id segment_id) const noexcept {
        return _segment_descs[segment_id.value].seq;
    }

    uint64_t live_padded_record_bytes() const noexcept {
        return _stats.live_padded_record_bytes;
    }

    uint64_t usable_capacity() const noexcept {
        const uint64_t segment_count = _geometry.segment_count();
        const uint64_t reserved = _segment_pool.reserve_for(write_source::normal);
        return std::saturating_sub(segment_count, reserved) * _cfg.segment_size;
    }

    double space_utilization() const noexcept {
        const uint64_t capacity = usable_capacity();
        return capacity ? double(_stats.live_padded_record_bytes) / double(capacity) : 0;
    }

    sstring get_segment_file_path(log_segment_id segment_id) const {
        return sstring(_file_mgr.file_path(_geometry.position_of(segment_id).file_id).native());
    }

    future<> erase(primary_index&, dht::token_range, erase_group_lister list_groups);

    size_t get_memory_usage() const noexcept {
        return _segment_descs.capacity() * sizeof(segment_descriptor)
                + _compaction_buffer_pool.memory_usage()
                + _separator_buffer_pool.memory_usage()
                + _stream_buffer_pool.memory_usage();
    }

    uint64_t get_disk_usage() const noexcept {
        return _file_mgr.allocated_file_count() * _cfg.file_size;
    }

    uint64_t get_segment_bytes_in_use() const noexcept {
        return segments_in_use() * _cfg.segment_size;
    }

    uint64_t get_space_on_disk() const noexcept {
        return _cfg.sparse_files ? get_segment_bytes_in_use() : get_disk_usage();
    }

    shard_segment_totals& shard_segment_stats() noexcept {
        return _segment_stats;
    }

    const shard_segment_totals& shard_segment_stats() const noexcept {
        return _segment_stats;
    }

    future<owned_write_buffer> allocate_separator_buffer() {
        return _separator_buffer_pool.allocate(_separator_buffer_abort);
    }

    void update_group_count(size_t group_count) {
        _separator_buffer_pool.set_capacity(group_count + separator_flush_reserve);
    }

    future<> await_pending_writes() {
        return _writes_phaser.advance_and_await();
    }

    void begin_stop() noexcept {
        _stopping = true;
    }

    bool stopping() const noexcept {
        return _stopping;
    }

    future<utils::chunked_vector<log_segment_id>> segment_ids(logstor_group&);
    future<> read_chunks(log_segment_id, noncopyable_function<future<>(const scanned_chunk&)> fn);
    future<std::unique_ptr<record_stream_source>> make_record_stream_source(logstor_group& group);
    future<std::unique_ptr<record_stream_sink>> make_record_stream_sink(table_id, utils::phased_barrier::operation table_stream);

    uint64_t available_segment_count() const noexcept {
        return _segment_pool.available_segment_count();
    }

    // The segments on disk: the configured segments, and the segments in the files from an earlier,
    // larger configuration that recovery kept.
    uint64_t actual_max_segments() const noexcept {
        return std::max(_geometry.segment_count(), _file_mgr.allocated_file_count() * _geometry.segments_per_file());
    }

    // The segments holding records: the ones the compaction groups own, the one being written and
    // the ones a read still refers to. The rest of the segments are free for the next write.
    uint64_t segments_in_use() const noexcept {
        return actual_max_segments() - available_segment_count();
    }

    uint64_t available_segment_count(write_source src) const noexcept {
        return _segment_pool.available_segment_count(src);
    }

private:

    // Opens a segment for writes. The first segment of a file allocates the file.
    // The returned segment holds its first reference, so a segment that is dropped before a write
    // goes back to the free list.
    future<seg_ptr> open_segment(log_segment_id);
    // Returns true if the segment can be opened without a wait for the format of its file.
    bool is_segment_ready(log_segment_id);

    future<> request_segment_switch();
    future<> switch_active_segment();
    segment_sequence allocate_segment_seq() noexcept {
        return _next_segment_seq++;
    }
    future<> run_separator_fiber();

    // Makes one pass over the records that the task still has, and moves each of them to the
    // separator buffer of its compaction group. The writes to one group try a failed write again
    // with the policy of separator_retry, and they give up the records of the group that are left
    // when the table of the group stopped, the separator of the group closed, or logstor stops.
    // Clears `complete` if it gives up a record.
    // Fails only for a failure that no group owns, before the writes to the groups start. The caller
    // can then call it again.
    future<> write_task_records(separator_task&, bool& complete);

    // Returns the header of the first chunk of the segment, or nothing if the header is not valid.
    future<std::optional<ondisk::chunk_header>> read_first_chunk_header(log_segment_id);

    // Opens the segment with a read buffer of `buffer_size`, calls `fn` with the stream, and closes
    // the stream on every way out.
    template <typename Func>
        requires std::invocable<Func&, seastar::input_stream<char>&>
    futurize_t<std::invoke_result_t<Func&, seastar::input_stream<char>&>>
    with_segment_input_stream(log_segment_id segment_id, size_t buffer_size, Func fn);

    // Returns the ids of the segments of the group that `filter` accepts.
    // The walk reads the segments by their positions in the segment set and yields between them.
    // Compaction, split compaction, an erase and a merge take segments out of the group, which moves
    // other segments to new positions. So the caller must keep compaction of the group disabled,
    // which also stops split compaction, must hold the erase semaphore of the index of the group,
    // and must not merge the group during the walk.
    template <std::predicate<const segment_descriptor&> Filter>
    future<utils::chunked_vector<log_segment_id>> collect_segment_ids(logstor_group&, Filter filter);
    // Returns the ids of all the segments of the group.
    // The caller has the same duties as for the form with a filter.
    future<utils::chunked_vector<log_segment_id>> collect_segment_ids(logstor_group&);
    // Returns `segment_ids` in the order of the buckets of the free space histogram, the bucket of
    // the least utilized segments first.
    future<utils::chunked_vector<log_segment_id>> order_least_utilized_first(utils::chunked_vector<log_segment_id> segment_ids);

    listed_segment make_listed_segment(log_segment_id segment_id) {
        const auto& desc = get_segment_descriptor(segment_id);
        return listed_segment{make_segment_ref(segment_id), segment_use(desc.seq, segment_id, desc.seq)};
    }

    segment_ref make_segment_ref(log_segment_id seg_id) {
        // The construction of the reference allocates memory and can fail, so the reference count
        // of the segment goes up only after the reference exists.
        auto ref = segment_ref(seg_id,
            [this, seg_id] {
                auto& desc = get_segment_descriptor(seg_id);
                --desc.ref_count;
                if (desc.ref_count == 0 && !desc.kept) {
                    free_segment(seg_id);
                } else if (desc.ref_count == 1 && desc.owner) {
                    desc.owner->on_hold_released();
                }
            },
            [this, seg_id] {
                auto& desc = get_segment_descriptor(seg_id);
                // Compaction and split free the segments of a group without a check of the mark.
                if (desc.owner) {
                    on_fatal_internal_error(logstor_logger, fmt::format("Keeping {}, which a compaction group owns", seg_id));
                }
                if (desc.kept) {
                    return;
                }
                desc.kept = true;
                ++_stats.kept_segments;
                logstor_logger.log(log_level::warn, kept_segment_rate_limit,
                        "Cannot free {} until the node restarts, because records in it can still be needed", seg_id);
            }
        );
        ++get_segment_descriptor(seg_id).ref_count;
        return ref;
    }

    future<seg_ptr> take_segment(write_source src, abort_source* as = nullptr) {
        if (src != write_source::compaction && _segment_pool.available_segment_count(src) == 0) {
            _compaction_mgr.notify_segment_wait();
        }
        seg_ptr seg = co_await coroutine::try_future(_segment_pool.take(src, as));
        auto& desc = get_segment_descriptor(seg->id());
        desc.seq = allocate_segment_seq();
        seg->set_seq_num(desc.seq);
        co_return seg;
    }

    void free_segment(log_segment_id) noexcept;

    future<> save_erased_range(table_id, const dht::token_range&, segment_sequence);
    // A part of the groups that the caller of an erase gave.
    using erase_groups = std::ranges::subrange<utils::chunked_vector<logstor_group*>::iterator>;
    future<utils::chunked_vector<logstor_group::separator_hold>> hold_separators(const dht::token_range&, erase_groups registered_groups);
    future<> erase_index_and_segments(table_id, primary_index&, const dht::token_range&, erase_groups registered_groups,
            erase_groups stopped_groups, utils::chunked_vector<logstor_group::separator_hold> separator_holds);
    void raise_active_segment_floor(segment_sequence) noexcept;

    future<> free_erased_segments(logstor_group&, bool stopped);

    segment_descriptor& get_segment_descriptor(log_segment_id segment_id) noexcept {
        return _segment_descs[segment_id.value];
    }

    segment_descriptor& get_segment_descriptor(record_location loc) noexcept {
        return _segment_descs[loc.segment.value];
    }

    log_segment_id desc_to_segment_id(const segment_descriptor& desc) const noexcept {
        uint64_t index = &desc - &_segment_descs[0];
        return log_segment_id(index);
    }

    friend class segment_manager;
    friend class compaction_manager_impl;
    friend struct compaction_buffer;
    friend class compaction_input_releaser;
};

future<> compaction_manager_impl::start() {
    _driver.start({
        .segment_count = _sm._geometry.segment_count(),
    });
    co_return;
}

compaction_driver::shard_sample compaction_manager_impl::sample() const noexcept {
    return compaction_driver::shard_sample{
        .available_segments = _sm.available_segment_count(write_source::normal),
        .utilization = _sm._segment_stats.stats().utilization,
        .set_changes = _sm._segment_stats.set_changes(),
    };
}

compaction_manager_impl::group_compaction_state& compaction_manager_impl::get_group_state(logstor_group& cg) {
    auto it = _groups.find(&cg);
    if (it == _groups.end()) {
        on_internal_error(logstor_logger, format("compaction_state for logstor group {} [{}] does not exist", cg.table_id(), fmt::ptr(&cg)));
    }
    return *it->second;
}

compaction_manager_impl::group_compaction_state* compaction_manager_impl::find_group_state(logstor_group& cg) noexcept {
    auto it = _groups.find(&cg);
    return it != _groups.end() ? it->second.get() : nullptr;
}

bool compaction_manager_impl::is_registered(logstor_group& cg) const noexcept {
    return _groups.contains(&cg);
}

void compaction_manager_impl::add(logstor_group& cg) {
    auto [it, inserted] = _groups.try_emplace(&cg, std::make_unique<group_compaction_state>());
    if (!inserted) {
        on_internal_error(logstor_logger, format("compaction_state for logstor group {} [{}] already exists", cg.table_id(), fmt::ptr(&cg)));
    }
    // A group that is not registered here can neither be flushed by flush_all_separator_buffers()
    // nor accounted for in the separator buffer pool, so registering it is what makes it a group
    // the separator may write to.
    cg.enable_separator_writes();
    _sm.update_group_count(_groups.size());
}

future<owned_write_buffer> compaction_manager_impl::allocate_separator_buffer() {
    return _sm.allocate_separator_buffer();
}

static file_manager_config make_file_manager_config(const segment_manager_config& config, const segment_geometry& geometry) {
    return file_manager_config{
        .base_dir = config.base_dir,
        .shard = this_shard_id(),
        .file_size = config.file_size,
        .file_count = geometry.file_count(),
        // The format of a file is background work of the store, not of a write.
        .format_sg = config.compaction_sg,
        .format_on_startup = config.format_on_startup,
        .sparse_files = config.sparse_files,
        .format_retry_interval = config.format_retry_interval,
    };
}

// Returns the segment geometry of `config`.
// Throws exceptions::configuration_exception when the disk holds fewer than min_disk_segment_count
// segments, because then the first write could not be copied to its group.
static segment_geometry checked_geometry(const segment_manager_config& config) {
    segment_geometry geometry(config.segment_size, config.file_size, config.disk_size);
    if (geometry.segment_count() < min_disk_segment_count) {
        throw exceptions::configuration_exception(fmt::format("Disk size {} holds {} segments of size {}, but it must hold at least {}, {} more than logstor reserves for compaction and for the separator",
                config.disk_size, geometry.segment_count(), config.segment_size, min_disk_segment_count,
                min_disk_segment_count - compaction_segment_reserve - separator_segment_reserve));
    }
    return geometry;
}

segment_manager_impl::segment_manager_impl(segment_manager_config config, table_catalog& catalog)
    : _geometry(checked_geometry(config))
    , _file_mgr(make_file_manager_config(config, _geometry))
    , _compaction_mgr(*this, compaction_manager_impl::compaction_config{
            .compaction_enabled = config.compaction_enabled,
            .compaction_space_floor = config.compaction_space_floor,
            .compaction_utilization_threshold = config.compaction_utilization_threshold,
            .compaction_min_utilization_threshold = config.compaction_min_utilization_threshold,
            .compaction_sg = config.compaction_sg,
            .compaction_static_shares = config.compaction_static_shares,
            .compaction_max_shares = config.compaction_max_shares,
            .separator_sg = config.separator_sg,
            .split_compaction_sg = config.split_compaction_sg
        })
    , _cfg(config)
    , _catalog(catalog)
    , _segment_descs(static_cast<size_t>(_geometry.segment_count()))
    , _allocator(_geometry.segment_count(), _allocator_opener)
    // The separator reserve is added to the compaction reserve (see separator_segment_reserve).
    , _segment_pool(segment_pool::config{
            .capacity = segment_pool_capacity,
            .compaction_reserve = compaction_segment_reserve,
            .separator_reserve = separator_segment_reserve,
            .refill_sg = config.compaction_sg,
      }, _allocator)
    // Compaction concurrency is limited by buffer availability. Normal compaction
    // uses one buffer; split compaction allocates two buffers. The buffers are built up front and
    // all of them are kept, so that a compaction never waits for memory to build one.
    , _compaction_buffer_pool(write_buffer_pool::config{
            .capacity = max_compaction_parallelism,
            .buffer_size = config.segment_size,
            .preallocate = max_compaction_parallelism,
            .max_cached = max_compaction_parallelism,
      })
    // One buffer per compaction group, plus a reserve for the flushes in flight - see
    // separator_flush_reserve. The capacity follows the group count, and the buffers are built at
    // the point of use, so a group that is not being separated into holds no memory at all.
    , _separator_buffer_pool(write_buffer_pool::config{
            .capacity = separator_flush_reserve,
            .buffer_size = config.segment_size,
            .preallocate = 0,
            .max_cached = separator_flush_reserve,
      })
    // Each record stream sink takes `record_stream_sink_buffers` buffers. The pool builds the
    // buffers at the point of use, and it keeps the buffers of one sink for the next stream.
    , _stream_buffer_pool(write_buffer_pool::config{
            .capacity = stream_buffer_capacity(config.max_record_stream_sinks()),
            .buffer_size = config.segment_size,
            .preallocate = 0,
            .max_cached = record_stream_sink_buffers,
      })
    , _max_record_stream_sinks_observer(_cfg.max_record_stream_sinks.observe([this] (unsigned max_sinks) {
        _stream_buffer_pool.set_capacity(stream_buffer_capacity(max_sinks));
      }))
    , _separator_task_queue(separator_queue_depth)
    {

    // The free space of a segment is bucketed by segment_descriptor_hist, which indexes a
    // fixed-size bucket array without checking its bounds. A segment larger than the histogram's
    // maximum would compute an out of range bucket for a fully free segment.
    if (config.segment_size > segment_descriptor_hist_options.max_size) {
        throw exceptions::configuration_exception(fmt::format("Segment size {} must be less than or equal to {}",
                config.segment_size, segment_descriptor_hist_options.max_size));
    }

    namespace sm = seastar::metrics;

    _metrics.add_group("logstor_sm", {
        sm::make_gauge("segments_in_use", [this] { return segments_in_use(); },
                       sm::description("Counts number of segments currently in use.")),
        sm::make_gauge("free_segments", [this] { return available_segment_count(); },
                       sm::description("Counts number of free segments currently available.")),
        sm::make_gauge("live_record_bytes", [this] { return _stats.live_record_bytes; },
                       sm::description("Counts the durable live record bytes currently referenced by the primary index.")),
        sm::make_gauge("live_record_count", [this] { return _stats.live_record_count; },
                   sm::description("Counts the durable live records currently referenced by the primary index.")),
        sm::make_gauge("space_utilization", [this] { return space_utilization(); },
                       sm::description("Fraction of the usable capacity of the shard that the padded live record bytes take. "
                                       "The usable capacity leaves out the segments that logstor keeps for compaction and for the separator.")),
        sm::make_gauge("segment_pool_size", [this] { return _segment_pool.size(); },
                       sm::description("Counts number of segments in the segment pool.")),
        sm::make_counter("segment_pool_segments_put", _segment_pool.get_stats().segments_put,
                       sm::description("Counts number of segments returned to the segment pool.")),
        sm::make_counter("segment_pool_normal_segments_get", _segment_pool.get_stats().segments_taken[static_cast<size_t>(write_source::normal)],
                       sm::description("Counts number of segments taken from the segment pool for normal writes.")),
        sm::make_counter("segment_pool_compaction_segments_get", _segment_pool.get_stats().segments_taken[static_cast<size_t>(write_source::compaction)],
                       sm::description("Counts number of segments taken from the segment pool for compaction.")),
        sm::make_counter("segment_pool_separator_segments_get", _segment_pool.get_stats().segments_taken[static_cast<size_t>(write_source::separator)],
                       sm::description("Counts number of segments taken from the segment pool for separator writes.")),
        sm::make_counter("segment_pool_normal_segments_wait", _segment_pool.get_stats().segments_wait[static_cast<size_t>(write_source::normal)],
                       sm::description("Counts number of times normal writes had to wait for a segment to become available in the segment pool.")),
        sm::make_counter("segment_pool_separator_segments_wait", _segment_pool.get_stats().segments_wait[static_cast<size_t>(write_source::separator)],
                       sm::description("Counts the times a separator flush waited for a segment from the segment pool.")),
        sm::make_counter("bytes_written", _stats.bytes_written[static_cast<size_t>(write_source::normal)],
                       sm::description("Counts number of bytes written to the disk.")),
        sm::make_counter("data_bytes_written", _stats.data_bytes_written[static_cast<size_t>(write_source::normal)],
                       sm::description("Counts number of data bytes written to the disk.")),
        sm::make_counter("write_failures", _stats.write_failures,
                       sm::description("Counts number of write failures when appending to a logstor segment.")),
        sm::make_counter("bytes_read", _stats.bytes_read,
                       sm::description("Counts number of bytes read from the disk.")),
        sm::make_counter("data_bytes_read", _stats.data_bytes_read,
                       sm::description("Counts the record bytes that the reads of records return, without the alignment of the disk reads.")),
        sm::make_counter("bytes_freed", _stats.bytes_freed,
                       sm::description("Counts number of data bytes freed.")),
        sm::make_counter("segments_allocated", _stats.segments_allocated,
                       sm::description("Counts number of segments allocated.")),
        sm::make_counter("segment_allocation_failures", _segment_pool.get_stats().refill_failures,
                       sm::description("Counts the failed attempts of the segment pool refill to allocate a segment.")),
        sm::make_counter("segments_freed", _stats.segments_freed,
                       sm::description("Counts number of segments freed.")),
        sm::make_gauge("disk_usage", [this] { return get_disk_usage(); },
                       sm::description("Total disk usage.")),
        sm::make_gauge("owned_segments_live_record_bytes", [this] { return _segment_stats.stats().live_record_bytes; },
                       sm::description("Record bytes of the live records in the segments that the compaction groups of this shard own. Dead records use the remaining space of these segments. Compaction frees that space.")),
        sm::make_histogram("segment_utilization", [this] { return to_metrics_histogram(_segment_stats.stats(), _cfg.segment_size); },
                       sm::description("Distribution by utilization of the segments that the compaction groups of this shard own. The utilization of a segment is the record bytes of its live records divided by the segment size.")),
        sm::make_gauge("dead_segments", [this] { return _segment_stats.stats().dead_segments; },
                       sm::description("Number of segments that the compaction groups of this shard own and that hold no live records. Compaction frees them without a minimum batch.")),
        sm::make_counter("compaction_bytes_written", _stats.bytes_written[static_cast<size_t>(write_source::compaction)],
                       sm::description("Counts number of bytes written to the disk by compaction.")),
        sm::make_counter("compaction_data_bytes_written", _stats.data_bytes_written[static_cast<size_t>(write_source::compaction)],
                       sm::description("Counts number of data bytes written to the disk by compaction.")),
        sm::make_counter("compaction_segments_in", _compaction_mgr.get_stats().segments_in,
                       sm::description("Counts number of input segments compacted.")),
        sm::make_counter("compaction_segments_out", _compaction_mgr.get_stats().segments_out,
                       sm::description("Counts number of output segments written by compaction.")),
        sm::make_gauge("compaction_utilization_threshold", [this] { return _compaction_mgr.driver().rate_controller().utilization_threshold(); },
                       sm::description("Highest fraction of live data at which a segment is a candidate for compaction now. It is logstor_compaction_utilization_threshold at the anchor, increases to 1 below the anchor, and decreases to logstor_compaction_min_utilization_threshold above it.")),
        sm::make_gauge("compaction_automatic_jobs_in_flight", [this] { return _compaction_mgr.driver().jobs_in_flight(); },
                       sm::description("Number of automatic compaction jobs that run now.")),
        sm::make_counter("compaction_records_skipped", _compaction_mgr.get_stats().records_skipped,
                       sm::description("Counts number of records skipped during compaction.")),
        sm::make_counter("compaction_records_rewritten", _compaction_mgr.get_stats().records_rewritten,
                       sm::description("Counts number of records rewritten during compaction.")),
        sm::make_gauge("compaction_buffers_in_use", [this] { return _compaction_buffer_pool.used_buffer_count(); },
                       sm::description("Counts number of write buffers currently held by compaction. The pool size is the cap on concurrent compactions.")),
        sm::make_counter("compaction_buffer_allocation_waits", _compaction_buffer_pool.get_stats().allocation_waits,
                       sm::description("Counts number of times a compaction had to wait for a write buffer to become available.")),
        sm::make_counter("compaction_buffers_dropped", _compaction_buffer_pool.get_stats().buffers_dropped,
                       sm::description("Counts number of write buffers permanently removed from the pool after they could not be reclaimed.")),
        sm::make_counter("compaction_bytes_read", _compaction_mgr.get_stats().bytes_read,
                        sm::description("Counts number of bytes read by compaction.")),
        sm::make_counter("compaction_failures", _compaction_mgr.get_stats().failures,
                       sm::description("Counts number of logstor compaction failures.")),
        sm::make_counter("compaction_batches_refused", _compaction_mgr.driver().stats().batches_refused,
                       sm::description("Counts the compaction batches that the marginal admission gate refused, because they reclaim much less per byte copied than the best batch of the shard.")),
        sm::make_counter("separator_bytes_written", _stats.bytes_written[static_cast<size_t>(write_source::separator)],
                       sm::description("Counts number of bytes written to the separator.")),
        sm::make_counter("separator_data_bytes_written", _stats.data_bytes_written[static_cast<size_t>(write_source::separator)],
                       sm::description("Counts number of data bytes written to the separator.")),
        sm::make_counter("separator_buffer_flushed", _compaction_mgr.get_stats().separator_buffers_flushed,
                       sm::description("Counts number of times the separator buffer has been flushed.")),
        sm::make_counter("separator_segments_freed", _compaction_mgr.get_stats().separator_segments_freed,
                       sm::description("Counts number of segments freed by the separator.")),
        sm::make_counter("separator_flush_failures", _compaction_mgr.get_stats().separator_flush_failures,
                       sm::description("Counts the failed attempts of separator flushes. A failed attempt is tried again until the table or logstor stops.")),
        sm::make_counter("separator_task_failures", _stats.separator_task_failures,
                       sm::description("Counts the failed attempts of separator tasks to move records to the separator buffers of their compaction groups. A failed attempt is tried again until the table of the records or logstor stops.")),
        sm::make_gauge("separator_buffers_in_use", [this] { return _separator_buffer_pool.used_buffer_count(); },
                       sm::description("Counts number of write buffers currently held by the separator, one per compaction group that has records to separate plus one per flush in flight.")),
        sm::make_gauge("separator_buffers_allocated", [this] { return _separator_buffer_pool.allocated_buffer_count(); },
                       sm::description("Counts number of write buffers the separator buffer pool holds the memory of, including the ones it keeps for reuse.")),
        sm::make_gauge("separator_buffer_pool_capacity", [this] { return _separator_buffer_pool.capacity(); },
                       sm::description("Number of write buffers the separator can hold at once, which follows the number of compaction groups.")),
        sm::make_counter("separator_buffer_allocation_waits", _separator_buffer_pool.get_stats().allocation_waits,
                       sm::description("Counts number of times the separator had to wait for a write buffer to become available.")),
        sm::make_counter("separator_buffers_dropped", _separator_buffer_pool.get_stats().buffers_dropped,
                       sm::description("Counts number of separator write buffers permanently removed from the pool after they could not be reclaimed.")),
        sm::make_counter("stream_bytes_written", _stats.bytes_written[static_cast<size_t>(write_source::streaming)],
                       sm::description("Counts the bytes that this shard writes to the disk for the record streams that it receives.")),
        sm::make_counter("stream_data_bytes_written", _stats.data_bytes_written[static_cast<size_t>(write_source::streaming)],
                       sm::description("Counts the record bytes that this shard writes to the disk for the record streams that it receives.")),
        sm::make_counter("stream_records_sent", _stream_stats.records_sent,
                       sm::description("Counts the records that the record streams of this shard sent.")),
        sm::make_counter("stream_records_received", _stream_stats.records_received,
                       sm::description("Counts the records that this shard received in record streams and wrote to segments.")),
        sm::make_counter("stream_records_superseded", _stream_stats.records_superseded,
                       sm::description("Counts the received records that were older than the record of their key in the index, so they were dead when they were written.")),
        sm::make_gauge("kept_segments", _stats.kept_segments,
                       sm::description("Number of segments that are not freed until the node restarts, because the index can still point into them.")),
        sm::make_gauge("separator_task_queue_size", [this]() { return _separator_task_queue.size(); },
                       sm::description("Current number of pending tasks in the separator task queue.")),
        sm::make_gauge("erased_ranges", [this] { return _erased_ranges.size(); },
                       sm::description("Number of erased ranges of the shard in memory. The erased range file holds the same erased ranges, or more after a save that failed.")),
    });
}

void segment_manager_impl::check_lifecycle(lifecycle expected, std::string_view call) const {
    if (_lifecycle != expected) [[unlikely]] {
        auto name = [] (lifecycle l) {
            switch (l) {
            case lifecycle::created: return "created";
            case lifecycle::recovered: return "recovered";
            case lifecycle::started: return "started";
            }
            return "unknown";
        };
        on_internal_error(logstor_logger, fmt::format("logstor {} called at stage {}, expected stage {}",
                call, name(_lifecycle), name(expected)));
    }
}

future<> segment_manager_impl::start() {
    check_lifecycle(lifecycle::recovered, "start()");
    // A start that fails is not repeated, so the stage changes before the work starts.
    _lifecycle = lifecycle::started;

    // The segment pool fills itself in the background.
    _segment_pool.start();

    co_await _compaction_mgr.start();

    _separator_fiber = with_scheduling_group(_cfg.separator_sg, [this] {
        return run_separator_fiber();
    });

    // The start does not take the active segment, and the first write takes it. On a shard that
    // recovery left with only the compaction reserve free, a segment comes only after compaction
    // frees one, so a start that waits for a segment can wait for ever.
    //
    // The separation below can still wait for ever in the same way, because a separator buffer that
    // it fills on a shard at the compaction reserve waits for a segment when it flushes. The
    // separation must move off the start path, to a background fiber that separates the recovered
    // segments after start() returns.
    co_await separate_recovered_segments();

    logstor_logger.info("Segment manager started with base directory {}", _cfg.base_dir.string());
}

future<> segment_manager_impl::stop() {
    if (_async_gate.is_closed()) {
        co_return;
    }
    logstor_logger.info("Stopping segment manager");
    begin_stop();

    // stop admitting new writes and external operations
    co_await _async_gate.close();

    // let accepted writes finish and be written to separator buffer
    co_await _writes_phaser.advance_and_await();

    // abort separator task queue and fiber. it should be drained at this point since all tasks hold the write phaser.
    logstor_logger.debug("Stopping separator fiber and flushing separator buffers");
    _separator_task_queue.abort(std::make_exception_ptr(seastar::abort_requested_exception()));
    // Only the flushes below can hand a buffer back now, and they need none, so a separator write
    // that is waiting for one would hold up the fiber until a flush it cannot trigger completes.
    _separator_buffer_abort.request_abort();
    co_await std::move(_separator_fiber).handle_exception([] (std::exception_ptr) {});

    // A flush that fails here is not tried again. The stop goes on, because the records stay
    // readable in their kept segments, and recovery separates them at the next start.
    auto final_flush = co_await coroutine::as_future(_compaction_mgr.flush_all_separator_buffers(std::nullopt));
    if (final_flush.failed()) {
        logstor_logger.warn("Cannot flush the separator buffers at stop, their records stay in kept segments: {}", final_flush.get_exception());
    }

    if (_switch_segment_fut) {
        auto f = co_await coroutine::as_future(_switch_segment_fut->get_future());
        f.ignore_ready_future();
    }

    logstor_logger.debug("Stopping compaction manager and buffer pools");
    co_await _compaction_mgr.stop();
    co_await _compaction_buffer_pool.stop();
    co_await _separator_buffer_pool.stop();
    co_await _stream_buffer_pool.stop();

    // All the consumers of the segment pool stopped.
    logstor_logger.debug("Stopping segment pool");
    co_await _segment_pool.stop();

    co_await _file_mgr.stop();

    logstor_logger.info("Segment manager stopped");
}

// Returns true when the separator must not try again to write a record to the group, because
// nothing needs the record in a segment of the group.
static bool takes_no_separator_writes(const logstor_group& cg) noexcept {
    return cg.table_stopped() || !cg.separator_writes_enabled();
}

// Takes the record out of the task. The task then does not write the record, and the record no
// longer holds its compaction group.
static void drop_from_task(separator_record& record) noexcept {
    record.target = {};
}

future<> segment_manager_impl::run_separator_fiber() {
    while (true) {
        auto popped = co_await coroutine::as_future(_separator_task_queue.pop_eventually());
        if (popped.failed()) {
            auto ex = popped.get_exception();
            if (try_catch<seastar::abort_requested_exception>(ex)) {
                co_return;
            }
            co_await coroutine::return_exception_ptr(std::move(ex));
        }
        auto task = popped.get();

        try {
            (co_await coroutine::as_future(futurize_invoke([] {
                return utils::get_local_injector().inject("logstor_separator_task_wait",
                        utils::wait_for_message(std::chrono::seconds{60}), false);
            }))).ignore_ready_future();

            // This loop is the one place that runs a failed pass of the task again, because this
            // coroutine owns the task.
            // The retry is for a failure that no group owns, before the writes to the groups start.
            // The writes to one group have a retry of their own.
            separator_retry retry("task", std::nullopt, [this, &task] {
                return _stopping || std::ranges::all_of(task.records, [] (const separator_record& record) {
                    return !record.target.cg || takes_no_separator_writes(*record.target.cg);
                });
            }, _stats.separator_task_failures);
            bool complete = true;
            while (true) {
                auto pass = co_await coroutine::as_future(write_task_records(task, complete));
                if (!pass.failed()) {
                    break;
                }
                auto ex = pass.get_exception();
                if (!co_await retry.after_failed_step(ex)) {
                    std::ranges::for_each(task.records, drop_from_task);
                    complete = false;
                    break;
                }
            }

            // If the task gave up a record, the index still points at the record in the segment of
            // the task, so the guard keeps the segment.
            if (complete) {
                task.keep_guard.cancel();
            }
        } catch (...) {
            // The loop above handles each failure of a pass, so no exception comes here. If one
            // does, the task cannot go on, and to drop the task would leave live records in a mixed
            // segment while the flushes report success. After the abort, recovery separates them.
            on_fatal_internal_error(logstor_logger, fmt::format("Separator task failed outside its retry: {}", std::current_exception()));
        }
    }
}

future<> segment_manager_impl::write(mixed_write_buffer& wb) {
    write_source source = write_source::normal;
    auto holder = _async_gate.hold();
    auto write_op = _writes_phaser.start();
    const auto chunk_size = wb.finish();

    if (chunk_size > _cfg.segment_size) {
        co_await coroutine::return_exception(std::runtime_error(fmt::format("Chunk size {} exceeds segment size {}", chunk_size, _cfg.segment_size)));
    }

    while (true) {
        // An erase raises the floor and leaves the active segment in place, so a write also
        // switches from an active segment at or below the floor.
        if (!_active_segment || _active_segment->seq_num() <= _active_segment_floor) {
            co_await request_segment_switch();
            continue;
        }

        seg_ptr seg = _active_segment;

        auto appender = co_await seg->begin_append(chunk_size);
        if (!appender) {
            if (_active_segment == seg) {
                co_await request_segment_switch();
            }
            continue;
        }

        auto seq_num = seg->seq_num();

        const auto chunk = wb.seal(seq_num);

        logstor_logger.trace("Write active segment {} seq {}", seg->id(), seq_num);

        auto append_result = co_await coroutine::as_future(std::move(*appender).append(chunk));
        if (append_result.failed()) {
            auto ex = append_result.get_exception();
            ++_stats.write_failures;
            co_await wb.abort_writes(ex);
            co_await coroutine::return_exception_ptr(std::move(ex));
        }
        auto pos = append_result.get();

        // The index points into the chunk after complete_writes(), so nothing may free the segment
        // until the separator fiber writes the records of the chunk.
        segment_keep_guard keep_guard(seg->ref());

        _stats.bytes_written[static_cast<size_t>(source)] += chunk.size();
        _stats.data_bytes_written[static_cast<size_t>(source)] += wb.record_bytes();

        // complete all buffered writes with their individual locations and wait
        // for them to be updated in the index.
        co_await wb.complete_writes(pos);

        auto records = wb.take_separator_records();
        if (records.empty()) {
            keep_guard.cancel();
            break;
        }
        co_await with_semaphore(_separator_enqueue_sem, 1, [&] {
            return _separator_task_queue.push_eventually(separator_task{
                .records = std::move(records),
                .chunk_position = pos,
                .keep_guard = std::move(keep_guard),
                .seq_num = seq_num,
                .write_op = std::move(write_op),
            });
        });
        break;
    }
}

future<> segment_manager_impl::write_full_segment(full_write_buffer& wb, logstor_group& cg, write_source source, abort_source* as) {
    const auto chunk_size = wb.finish();

    if (chunk_size > _cfg.segment_size) {
        // The chunk of the buffer does not change, so a second call fails too.
        on_fatal_internal_error(logstor_logger, fmt::format("Chunk size {} exceeds segment size {}", chunk_size, _cfg.segment_size));
    }

    // After the writes of the buffer complete, the index points into the new segment, so a failure
    // after that point would leave the segment in no group. The only step after that point that
    // can fail is the growth of the segment set, so the room in the set is reserved here.
    utils::get_local_injector().inject("logstor_fail_segment_room_reservation", [] {
        throw std::bad_alloc();
    });
    auto room = cg.logstor_segments().reserve_room();

    auto seg = co_await coroutine::try_future(take_segment(source, as));
    logstor_logger.trace("Write full segment {} seq {} from {}", seg->id(), seg->seq_num(), write_source_to_string(source));

    const auto chunk = wb.seal(seg->seq_num(), cg.table_id());

    auto append_result = co_await coroutine::as_future(seg->append(chunk));
    if (append_result.failed()) {
        ++_stats.write_failures;
        co_await coroutine::return_exception_ptr(append_result.get_exception());
    }
    const auto chunk_position = append_result.get();

    _stats.bytes_written[static_cast<size_t>(source)] += chunk.size();
    _stats.data_bytes_written[static_cast<size_t>(source)] += wb.record_bytes();

    auto completed = co_await coroutine::as_future(wb.complete_writes(chunk_position));
    if (completed.failed()) {
        on_fatal_internal_error(logstor_logger, fmt::format("Write to {} failed after the index updates started: {}", seg->id(), completed.get_exception()));
    }

    // The group takes the segment after each index update ran, because the group counts the live
    // record bytes of a segment one time, when it takes the segment.
    cg.logstor_segments().add_segment(get_segment_descriptor(seg->id()), std::move(room));
    _compaction_mgr.add_schema_table_size_sample(cg.table_id(), wb.schema_table_size());
}

void segment_manager_impl::on_add_record(record_location location) noexcept {
    auto& desc = get_segment_descriptor(location);
    // A segment is handed to a compaction group only once it has been written and sealed, which is
    // what lets the group count its live bytes once, when it takes it. Writing into a segment a
    // group already owns would leave those bytes out of that count, and take it below zero when
    // they are freed, so this is a correctness bug rather than a lost statistic.
    if (desc.owner) {
        on_fatal_internal_error(logstor_logger, format("adding a record to segment {}, which a compaction group already owns", location.segment));
    }
    desc.on_write(location);
    _stats.live_record_bytes += location.size;
    _stats.live_padded_record_bytes += ondisk::padded_frame_size(location.size);
    _stats.live_record_count++;
}

void segment_manager_impl::on_free_record(record_location location) noexcept {
    auto& desc = get_segment_descriptor(location);
    desc.on_free(location);
    _stats.live_record_bytes -= location.size;
    _stats.live_padded_record_bytes -= ondisk::padded_frame_size(location.size);
    _stats.live_record_count--;
    if (desc.owner) {
        desc.owner->update_segment(desc, location.size);
    }
    _stats.bytes_freed += location.size;
}

void segment_manager_impl::on_move_record(record_location from, record_location to) noexcept {
    auto& from_desc = get_segment_descriptor(from);
    auto& to_desc = get_segment_descriptor(to);
    if (to_desc.owner) {
        on_fatal_internal_error(logstor_logger, format("moving a record to segment {}, which a compaction group already owns", to.segment));
    }
    from_desc.on_free(from);
    if (from_desc.owner) {
        from_desc.owner->update_segment(from_desc, from.size);
    }
    to_desc.on_write(to);
    _stats.live_record_bytes += to.size;
    _stats.live_record_bytes -= from.size;
    _stats.live_padded_record_bytes += ondisk::padded_frame_size(to.size);
    _stats.live_padded_record_bytes -= ondisk::padded_frame_size(from.size);
}

future<log_record> segment_manager_impl::read(record_location location) noexcept {
  try {
    auto holder = _async_gate.hold();

    if (location.offset + location.size > _cfg.segment_size) [[unlikely]] {
        return make_exception_future<log_record>(std::runtime_error(fmt::format(
            "Read beyond end of segment {}: offset {} + size {} > segment size {}",
            location.segment, location.offset, location.size, _cfg.segment_size)));
    }

    auto [file_id, offset] = _geometry.position_of(location);
    auto file = _file_mgr.get_open_file(file_id);

    // A direct read must start and end at the disk alignment of the file, so the read takes the
    // aligned range that holds the record frame.
    const uint64_t alignment = file.disk_read_dma_alignment();
    const uint64_t aligned_offset = align_down(offset, alignment);
    const size_t front = offset - aligned_offset;
    const size_t aligned_size = align_up(front + location.size, alignment);
    auto buf = temporary_buffer<char>::aligned(file.memory_dma_alignment(), aligned_size);
    auto read = file.dma_read(aligned_offset, buf.get_write(), aligned_size);

    auto parse_record = [this, location] (const temporary_buffer<char>& buf) {
        if (buf.size() < location.size) [[unlikely]] {
            return make_exception_future<log_record>(std::runtime_error(fmt::format(
                "Short read of segment {}: got {} bytes of the {} asked for at offset {}",
                location.segment, buf.size(), location.size, location.offset)));
        }
        _stats.data_bytes_read += location.size;
        auto frame = simple_memory_input_stream(buf.begin(), location.size);
        return make_ready_future<log_record>(ondisk::read_record_frame(frame));
    };

    return read.then([this, location, offset, front, parse_record, file = std::move(file), buf = std::move(buf),
            holder = std::move(holder)] (size_t size) mutable {
        _stats.bytes_read += size;
        if (size < front + location.size || utils::get_local_injector().enter("logstor_read_short")) [[unlikely]] {
            // A short read can occur before the end of the file, and dma_read_bulk() reads again
            // until it has all the bytes or gets to the end of the file.
            auto reread = file.dma_read_bulk<char>(offset, location.size);
            return reread.then([this, front, parse_record, file, holder = std::move(holder)] (temporary_buffer<char> buf) {
                // dma_read_bulk() returns the bytes after `front` that it read, so its last disk read
                // covered `front` and the bytes of `buf`.
                // The disk reads that dma_read_bulk() retried before its last read are not counted.
                _stats.bytes_read += buf.empty() ? 0 : front + buf.size();
                return parse_record(buf);
            });
        }
        buf.trim_front(front);
        return parse_record(buf);
    });
  } catch (...) {
    return current_exception_as_future<log_record>();
  }
}

future<> segment_manager_impl::request_segment_switch() {
    if (!_switch_segment_fut) {
        auto f = switch_active_segment();
        if (f.available()) {
            f.get();
            co_return;
        }
        _switch_segment_fut.emplace(f.discard_result().finally([this] {
            _switch_segment_fut.reset();
        }));
    }
    co_await _switch_segment_fut->get_future();
}

future<> segment_manager_impl::switch_active_segment() {
    auto new_seg = co_await take_segment(write_source::normal);

    if (utils::get_local_injector().is_enabled("logstor_switch_wait_after_get_segment")) [[unlikely]] {
        co_await utils::get_local_injector().inject("logstor_switch_wait_after_get_segment", utils::wait_for_message(std::chrono::seconds{60}));
    }

    _active_segment = std::move(new_seg);

    // trigger separator flush for separator buffers that hold old segments
    auto u = std::max<size_t>(1, _geometry.segment_count() / 100);
    if (_next_segment_seq.value % u == 0 && _next_segment_seq.value > 5*u) {
        (void)_compaction_mgr.flush_all_separator_buffers(segment_sequence(_next_segment_seq.value - 5*u)).handle_exception([] (std::exception_ptr) {});
    }

    logstor_logger.trace("Switched active segment to {} seq {}", _active_segment->id(), _active_segment->seq_num());
}

bool segment_manager_impl::is_segment_ready(log_segment_id seg_id) {
    return _file_mgr.check_file_ready_for_new_segment(_geometry.position_of(seg_id).file_id);
}

future<seg_ptr> segment_manager_impl::open_segment(log_segment_id seg_id) {
    utils::get_local_injector().inject("logstor_allocate_segment_fail", [] {
        throw std::runtime_error("segment allocation failed by injection");
    });

    auto position = _geometry.position_of(seg_id);
    auto file = co_await _file_mgr.get_file_for_new_segment(position.file_id);
    auto seg = make_lw_shared<segment>(seg_id, std::move(file), position.offset, _cfg.segment_size);
    get_segment_descriptor(seg_id).reset(_cfg.segment_size);
    // The release of the reference frees the segment, and the allocator takes the segment back when
    // the open fails. So the reference is the last step that can fail, or both would free it.
    seg->set_ref(make_segment_ref(seg_id));
    _stats.segments_allocated++;
    co_return std::move(seg);
}

// Gives a segment back for reuse. Nothing on disk changes, so recovery reads the records of the
// segment until a new write replaces them.
// The caller must make sure that the next recovery makes the same decision about each record of
// the segment as the store makes now. Each record must meet one of these rules:
// - At a live record, the caller follows publish before free, so a copy of the record is in a
//   segment that the index points to, and the readers of the old location are done.
// - At an erased record, the caller follows erase before free, so a saved erased range covers the
//   record, and the readers of the erased location are done. The records of a token range that
//   left the shard and the records of a dropped table are erased records, because the cleanup and
//   the drop save an erased range before they free a segment.
// - At a dead record, a record of the same key that recovery prefers is durable on this shard.
// - At a record that the index never pointed to, the write of the record failed, or the record is
//   a copy of a durable record with the same key, timestamp and value. Recovery can keep such a
//   record, because a failed write can take effect.
// Known limit: of two records of one key with the same timestamp, recovery can prefer the record
// that the index does not point to. See SCYLLADB-6194.
void segment_manager_impl::free_segment(log_segment_id segment_id) noexcept {
    logstor_logger.trace("Free segment {}", segment_id);

    // This runs on the release path of segment_ref (including from its destructor), so it must
    // not throw: any of the checks below firing is a correctness bug (freeing a segment that is
    // still live or still referenced would let it be reallocated and clobber live data), so we
    // abort unconditionally rather than risk continuing, or a throw escaping a destructor.
    auto& desc = get_segment_descriptor(segment_id);
    if (desc.record_bytes(_cfg.segment_size) != 0) {
        on_fatal_internal_error(logstor_logger, format("Freeing segment {} that has data", segment_id));
    }
    if (desc.ref_count != 0) {
        on_fatal_internal_error(logstor_logger, format("Freeing segment {} with non-zero reference count", segment_id));
    }
    if (desc.kept) {
        on_fatal_internal_error(logstor_logger, fmt::format("Freeing kept {}", segment_id));
    }
    _allocator.free(segment_id);
    _stats.segments_freed++;
}

// Returns true when `range` holds every token of the range of `group`.
static bool covers(const dht::token_range& range, const logstor_group& group) {
    return range.contains(group.token_range(), dht::token_comparator());
}

// Erases the records of the table of `index` in `range` so that recovery does not bring them back.
// Freeing a segment leaves its records on disk, so the erase saves an erased range
// {table, range, S}, and recovery leaves out each record of the range in a segment at a sequence of
// at most S.
//
// The erased range is exact when no copy of a record of the range is above S, and no write that
// follows the erase is at or below S.
// The caller must allow no write to the range from before the call until the erase returns. A
// write that lands before the index erase is erased with the rest, and a write that lands in the
// active segment after the index erase is at or below S, so the next restart loses it.
// The caller must also drain the write path into the separator first. The append of a
// drained write has updated the index too, because a write holds the gate of its write buffer until
// it updates the index, and the flush of the buffer closes the gate.
// The caller can skip the drain when no group of the range is registered, because the gate of a
// stopped group closed after each write to the group was done (compaction_group::stop()), and the
// stop removed the group only after that.
//
// The erase takes these steps:
// 1. Disable compaction of the registered groups, so that nothing copies a record of the range to
//    a new segment. Split compaction uses the same compaction state, so this stops it too. The
//    erase aborts the compaction of a group that `range` covers in full, and waits for the end of
//    the compaction of the other groups.
// 2. Hold the separator flushes of the registered groups, so that no flush writes a copy of a
//    record of the range to a segment above S. The hold also ends a flush that waits for a free
//    segment. It comes after step 1, so that the flushes do not wait for a compaction that runs.
// 3. Choose S, the last sequence issued, and save the erased range. When the save fails, the
//    erase fails, and the groups flush the records in their separator buffers as before.
// 4. Discard the separator buffers of the groups, and then erase the index range. The discarded
//    records are copies of records in mixed segments at a sequence of at most S, and the erase
//    holds these segments until step 5.
// 5. Wait for the readers of the erased locations, then release the mixed segments of step 4 and
//    free the segments of the groups that have no live record.
// 6. Raise the floor of the active segment to S, so that the next write to the range lands above
//    S. The erase does not wait for a new active segment, and the next write takes it. This step
//    runs also when a step after step 2 fails, because writes to the range can start again when
//    the erase returns.
//
// `range` must cover in full each registered group that has records in its separator buffers,
// because the discard drops a whole buffer.
//
// Step 1 lists the groups again after each wait for a compaction, until the list has no new group.
// A group of `index` that is not in the last list needs no step of the erase, for example a child of
// a tablet split that joins the registry after that list. Such a group holds no record of the range
// that is older than the erase, so its separator and its compaction copy no such record above S.
// A group gets a record in one of these ways:
// - From a write to the group or from a stream into the group. The caller allows no write to the
//   range, and no tablet migrates into the range during its erase (docs/dev/logstor.md), so the
//   group gets no record of the range in this way.
// - From its own compaction, which copies only the records that the group holds.
// - From a split compaction of another group. Step 1 disabled and ended it for each
//   registered group of the list.
// - From a tablet merge, which moves the segments of a stopped group to the group. The caller
//   merges no group of the table during the erase.
future<> segment_manager_impl::erase(primary_index& index, dht::token_range range, erase_group_lister list_groups) {
    auto holder = _async_gate.hold();
    const auto table = index.table_schema()->id();

    auto units = co_await get_units(index.erase_semaphore(), 1);

    // Step 1. Disable the compaction of each registered group and wait for the compaction that runs.
    // After this, no compaction copies a record of the range until `compaction_disabled` is cleared.
    // The erase removes every record of a group that `range` covers in full, so the copies that a
    // compaction of such a group makes are of no use, and the erase aborts that compaction. Such a
    // compaction can also wait for a free segment that only the erase can free.
    // A compaction of a group that `range` covers in part also copies records that stay, so the
    // erase waits for its end.
    // A tablet split can add groups during the wait for a compaction. When that compaction is a split
    // compaction, it can still move a segment to such a group. So the erase lists the groups again
    // after each wait, until the list has no new group.
    // At the last list, the compaction of every listed group is disabled and ended, so nothing moves a
    // segment from these groups to a group that is not in the list.
    utils::chunked_vector<compaction_reenabler> compaction_disabled;
    std::unordered_set<const logstor_group*> known_groups;
    auto groups = list_groups();
    while (true) {
        utils::chunked_vector<logstor_group*> new_groups;
        for (auto* group : groups) {
            if (_compaction_mgr.is_registered(*group) && known_groups.insert(group).second) {
                new_groups.push_back(group);
            }
        }
        if (new_groups.empty()) {
            break;
        }
        compaction_disabled.reserve(known_groups.size());
        co_await coroutine::parallel_for_each(new_groups, [this, &range, &compaction_disabled] (logstor_group* group) {
            auto disabled = covers(range, *group)
                    ? _compaction_mgr.stop_and_disable_compaction(*group)
                    : _compaction_mgr.disable_compaction(*group);
            return std::move(disabled).then([&compaction_disabled] (compaction_reenabler reenabler) {
                compaction_disabled.push_back(std::move(reenabler));
            });
        });
        groups = list_groups();
    }

    // remove() holds the erase semaphore from before it takes a group out of the registry until
    // the separator of the group is closed and the compaction of the group ended. So while the
    // erase holds the semaphore, each group stays in one of these states:
    // - A registered group stays registered, so the erase can disable its compaction and hold its
    //   separator flushes.
    // - A group that is not registered is a stopped group, and its remove() call ended. Nothing
    //   adds a segment to the group or takes one out of it, so the erase only frees its segments.
    const erase_groups stopped_groups = std::ranges::partition(groups, [this] (logstor_group* group) {
        return _compaction_mgr.is_registered(*group);
    });
    const erase_groups registered_groups(groups.begin(), stopped_groups.begin());

    // Step 2. Hold the separator flushes of each registered group and wait for the flush in flight.
    // After this, no flush copies a record of the range, and the separator buffers keep their records
    // until step 4 discards them. If the erase fails before that, the end of the holds lets the groups
    // flush them.
    auto separator_holds = co_await hold_separators(range, registered_groups);

    // Step 3. Every sequence issued so far is below _next_segment_seq, and from here on nothing
    // issues a sequence for a copy of a record of the range, because the caller allows no write to
    // the range, the separator flushes of the groups are held, and compaction does not run.
    //
    // An erased range that is not durable does not erase anything, so the erase fails.
    // When only the sync of the directory failed, the file can still hold the erased range until
    // the next save rewrites the file without it, and a restart before that applies it, so step 6
    // runs also after this failure.
    //
    // A failed erase can have taken effect, as a failed write can. After a failure in step 4 or 5,
    // the erased range is durable, but the index can still hold entries of the range. Compaction
    // and the held flushes run again, and they can copy the records of these entries above S, where
    // the erased range does not cover them. So only a retry completes the erase, and the retry saves
    // the erased range again at a higher sequence, which replaces the sequence of the first try.
    const auto seq = segment_sequence(_next_segment_seq.value - 1);
    auto erased = co_await coroutine::as_future(save_erased_range(table, range, seq));
    if (!erased.failed()) {
        erased = co_await coroutine::as_future(erase_index_and_segments(table, index, range, registered_groups, stopped_groups,
                std::move(separator_holds)));
    }

    // The holds of a failed save end here.
    separator_holds.clear();
    // Compaction runs again also after a failure, because the reclaim of space would stop with no
    // bound if compaction stayed off after a failure.
    compaction_disabled.clear();

    raise_active_segment_floor(seq);
    co_await std::move(erased);
}

// Holds the separator flushes of each group of `registered_groups` that `range` covers in full, see
// logstor_group::separator_hold.
// Fails with an internal error, before it holds a flush, when a group that `range` covers only in
// part has records in its separator buffers.
// The caller must hold the erase semaphore of the index of the groups.
future<utils::chunked_vector<logstor_group::separator_hold>> segment_manager_impl::hold_separators(const dht::token_range& range,
        erase_groups registered_groups) {
    for (const auto* group : registered_groups) {
        if (!covers(range, *group) && group->separator_has_data()) {
            on_internal_error(logstor_logger, fmt::format("The erase of range {} of table {} covers only a part of a compaction group"
                    " with range {} that has records in its separator buffers", range, group->table_id(), group->token_range()));
        }
    }

    utils::chunked_vector<logstor_group::separator_hold> holds;
    holds.reserve(registered_groups.size());
    co_await coroutine::parallel_for_each(registered_groups, [&] (logstor_group* group) -> future<> {
        if (covers(range, *group)) {
            holds.push_back(co_await group->hold_separator());
        }
    });
    co_return holds;
}

// Saves the erased range of an erase of `range` at `seq` in the file, and then adds it to the
// erased ranges in memory.
future<> segment_manager_impl::save_erased_range(table_id table, const dht::token_range& range, segment_sequence seq) {
    auto units = co_await get_units(_erased_ranges_sem, 1);
    co_await _erased_ranges.insert_and_save(erased_ranges::make(table, range, seq), _cfg.base_dir, _file_mgr.shard());
    logstor_logger.info("Saved the erased range of table {} range {} at sequence {}", table, range, seq);
}

// Discards the separator buffers of the registered groups through `separator_holds`, erases `range`
// from `index`, and waits for the readers of the erased locations. Then it releases the source
// segments of the discarded records and frees the segments of the groups that have no live record
// left.
// When the function fails after a discard and before it releases the source segments, these segments
// are kept until the node restarts, because the index can still point at the discarded records.
// The caller must disable the compaction of `registered_groups`.
future<> segment_manager_impl::erase_index_and_segments(table_id table, primary_index& index, const dht::token_range& range,
        erase_groups registered_groups, erase_groups stopped_groups,
        utils::chunked_vector<logstor_group::separator_hold> separator_holds) {
    // The injection fails the erase after the save of its erased range when its parameter `action`
    // is "fail", and holds the erase there until a message comes otherwise.
    co_await utils::get_local_injector().inject("logstor_erase_after_save", [] (auto& handler) -> future<> {
        if (handler.get("action") == "fail") {
            throw std::runtime_error("erase failed after the save by injection");
        }
        co_await handler.wait_for_message(std::chrono::steady_clock::now() + std::chrono::seconds{60});
    });

    // The reserve comes before the first discard, so that no allocation fails between the discard of a
    // group and the store of its guards.
    utils::chunked_vector<separator_source_segments> source_segments;
    source_segments.reserve(separator_holds.size());
    for (auto& hold : separator_holds) {
        source_segments.push_back(co_await hold.discard());
    }

    co_await index.erase(range);
    if (index.has_keys_in(range)) {
        // A write that lands in the range during the erase leaves a key in the range, so this is a
        // warning and not an error. Such a write can be at or below S, where the erased range covers
        // it (SCYLLADB-5484).
        logstor_logger.warn("Erase of table {} range {} left keys that writes added during the erase, and the next restart can lose them",
                table, range);
    }
    // A reader that took a location of the range before the index erase can still read it, so the
    // readers must finish before the segments are freed.
    co_await index.await_read_guards();
    // Erase before free. The index points at no record of a discarded buffer now, so the last
    // reference to a source segment can free it.
    for (auto& guard : source_segments | std::views::join | std::views::join) {
        guard.cancel();
    }
    co_await coroutine::parallel_for_each(registered_groups, [this] (logstor_group* group) {
        return free_erased_segments(*group, false);
    });
    co_await coroutine::parallel_for_each(stopped_groups, [this] (logstor_group* group) {
        return free_erased_segments(*group, true);
    });
}

// Makes every write that starts from now on land in a segment above `seq`.
// The function only raises the floor and does not stop the active segment, so it cannot fail.
// write() switches from an active segment at or below the floor. This also covers a switch that is
// already running, because such a switch can have taken a sequence at or below `seq` and make that
// segment active after the floor rises.
void segment_manager_impl::raise_active_segment_floor(segment_sequence seq) noexcept {
    _active_segment_floor = std::max(_active_segment_floor, seq);
}

// Takes the segments of `group` out of the group after an erase removed the records of the group
// from the index.
// The caller must disable the compaction of the group.
// Each segment ends in one of these states:
// - A segment with no live record and no other reference is taken out of the group and freed.
// - A segment with no live record and another reference, for example from the source of a
//   stale stream of a tablet migration, is only taken out of the group, and its last reference
//   frees it.
// - A segment with live records stays in the group for compaction. An erase of part of the range
//   of the group leaves such segments.
// - A segment with live records in a stopped group is an internal error, because the erase removed
//   the whole range of a stopped group and nothing streams into it.
future<> segment_manager_impl::free_erased_segments(logstor_group& group, bool stopped) {
    auto& ss = group.logstor_segments();

    // Collect the segments before removing any of them, so that this cannot fail with a segment
    // already out of the group but not yet freed, which would leak it.
    // Compaction, split compaction, an erase and a merge take segments out of a group, which moves
    // other segments to new positions. Compaction and split compaction are disabled, and the erase
    // semaphore stops other erases of the index.
    // A merge takes segments only out of a stopped group, and the caller of the erase must not
    // merge a group of the erase. So the positions of the first `segment_count` segments stay valid.
    const auto segment_count = ss.segment_count();
    utils::chunked_vector<log_segment_id> segments;
    segments.reserve(segment_count);
    for (size_t i = 0; i < segment_count; ++i) {
        auto& desc = ss.segment_at(i);
        auto seg_id = desc_to_segment_id(desc);

        if (desc.record_bytes(_cfg.segment_size) != 0) {
            if (stopped) {
                on_internal_error(logstor_logger, fmt::format("{} of the stopped group of table {} has {} bytes of live records after the erase of its range",
                        seg_id, group.table_id(), desc.record_bytes(_cfg.segment_size)));
            }
            logstor_logger.trace("Leaving {} with live records in its group", seg_id);
        } else {
            segments.push_back(seg_id);
        }
        co_await coroutine::maybe_yield();
    }

    logstor_logger.debug("Freeing {} segments of table {} after an erase", segments.size(), group.table_id());

    // Removing and freeing a segment cannot fail, so every segment taken out of the group is also
    // freed, here or by its last reference.
    //
    // Belonging to the group is one reference. The loop reads the reference count after the
    // removal, and not in the loop above, because another reference can be taken or released while
    // the erase yields. A segment out of its group with no reference gets no new reference.
    for (auto seg_id : segments) {
        auto& desc = get_segment_descriptor(seg_id);
        ss.remove_segment(desc);
        if (desc.ref_count == 0) {
            free_segment(seg_id);
        } else {
            logstor_logger.debug("Leaving {} to its other references", seg_id);
        }
        co_await coroutine::maybe_yield();
    }
}

void segment_manager_impl::drop_table_state(table_id table) noexcept {
    const auto erased_count = _column_mappings.erase_if([table] (const schema_mapping& mapping) {
        return mapping.table == table;
    });
    _compaction_mgr.erase_schema_table_size_estimate(table);
    logstor_logger.debug("Dropped the {} column mappings of table {}", erased_count, table);
}

future<std::optional<ondisk::chunk_header>> segment_manager_impl::read_first_chunk_header(log_segment_id segment_id) {
    return with_segment_input_stream(segment_id, block_alignment, [segment_id] (seastar::input_stream<char>& in) {
        return read_chunk_header(in, segment_id);
    });
}

template <typename Func>
    requires std::invocable<Func&, seastar::input_stream<char>&>
futurize_t<std::invoke_result_t<Func&, seastar::input_stream<char>&>>
segment_manager_impl::with_segment_input_stream(log_segment_id segment_id, size_t buffer_size, Func fn) {
    auto [file_id, file_offset] = _geometry.position_of(segment_id);
    auto in = make_file_input_stream(_file_mgr.get_open_file(file_id), file_offset, _cfg.segment_size, seastar::file_input_stream_options {
        .buffer_size = buffer_size,
        .read_ahead = 0,
    });
    co_return co_await futurize_invoke(fn, in).finally([&in] {
        return in.close();
    });
}

template <std::predicate<const segment_descriptor&> Filter>
future<utils::chunked_vector<log_segment_id>> segment_manager_impl::collect_segment_ids(logstor_group& group, Filter filter) {
    const auto& segment_set = group.logstor_segments();
    const auto segment_count = segment_set.segment_count();
    utils::chunked_vector<log_segment_id> ids;
    ids.reserve(segment_count);
    for (size_t i = 0; i < segment_count; ++i) {
        const auto& desc = segment_set.segment_at(i);
        if (std::invoke(filter, desc)) {
            ids.push_back(desc_to_segment_id(desc));
        }
        co_await coroutine::maybe_yield();
    }
    co_return ids;
}

future<utils::chunked_vector<log_segment_id>> segment_manager_impl::collect_segment_ids(logstor_group& group) {
    return collect_segment_ids(group, [] (const segment_descriptor&) { return true; });
}

future<> compaction_manager_impl::submit_group_compaction(logstor_group& cg, std::function<future<>(group_compaction_state&)> op, scheduling_group sg) {
    while (can_submit_compaction()) {
        auto* state = find_group_state(cg);
        if (!state) {
            co_await coroutine::return_exception(std::runtime_error("logstor group submitted for compaction but it is not registered"));
        }

        auto completion = state->completion;
        if (!completion.available()) {
            auto f = co_await coroutine::as_future(completion.get_future());
            f.ignore_ready_future();
            continue;
        }

        if (state->compaction_disabled_counter > 0) {
            co_await coroutine::return_exception(std::runtime_error("logstor group submitted for compaction but compaction is disabled"));
        }

        state->as = {};
        state->completion = shared_future(with_scheduling_group(sg, [state, op = std::move(op)] {
            return op(*state);
        }).handle_exception([this] (std::exception_ptr ep) {
            ++_stats.failures;
            logstor_logger.warn("logstor compaction failed: {}", ep);
            return make_exception_future<>(std::move(ep));
        }));
        auto f = co_await coroutine::as_future(state->completion.get_future());
        _driver.notify_group_idle();
        co_return co_await std::move(f);
    }

    co_await coroutine::return_exception(std::runtime_error("logstor compaction submission is closed"));
}

future<> compaction_manager_impl::submit_normal_compaction(logstor_group& cg, compaction_batch_limits limits) {
    co_await submit_group_compaction(cg, [this, &cg, limits] (group_compaction_state& state) {
        return do_compaction(cg, limits, state.as);
    }, _cfg.compaction_sg);
}

future<> compaction_manager_impl::submit_split_compaction(logstor_group& src, mutation_writer::classify_by_token_group classifier, split_target_group target_group) {
    co_await submit_group_compaction(src, [this, &src, classifier = std::move(classifier), target_group = std::move(target_group)] (group_compaction_state& state) mutable {
        return do_split_compaction(src, std::move(classifier), std::move(target_group), state.as);
    }, _cfg.split_compaction_sg);
}

void compaction_manager_impl::submit(logstor_group& cg) {
    (void)submit_normal_compaction(cg, _driver.explicit_batch_limits()).handle_exception([table_id = cg.table_id()] (std::exception_ptr ep) {
        logstor_logger.debug("logstor compaction for table {} failed: {}. Ignored", table_id, ep);
    });
}

void compaction_manager_impl::on_automatic_compaction_enabled() noexcept {
    _driver.notify_group_idle();
}

future<> compaction_manager_impl::stop_ongoing_compactions(logstor_group& cg) {
    auto reenabler = co_await disable_compaction(cg);
}

future<> compaction_manager_impl::remove(logstor_group& cg) {
    // A running erase of the group's index can have the group in its list. The removal waits for
    // the erase semaphore of the index, so the group does not leave the registry while an erase
    // uses the compaction state of the group.
    // The removal keeps the semaphore until the separator of the group is closed and the compaction
    // of the group ended. An erase that finds the group out of the registry frees the segments of
    // the group, so no separator flush and no compaction of the group can run at that time.
    auto erase_units = co_await get_units(cg.logstor_index().erase_semaphore(), 1);
    auto it = _groups.find(&cg);
    if (it == _groups.end()) {
        co_return;
    }

    auto state = std::move(it->second);
    _groups.erase(it);

    auto close_result = co_await coroutine::as_future(cg.close_separator());
    if (close_result.failed()) {
        logstor_logger.warn("Failed to close the separator of a logstor compaction group: {}",
                close_result.get_exception());
    }

    _sm.update_group_count(_groups.size());

    state->as.request_abort();
    auto f = co_await coroutine::as_future(state->completion.get_future());
    f.ignore_ready_future();
}

future<compaction_reenabler> compaction_manager_impl::disable_compaction(logstor_group& cg) {
    auto* state = find_group_state(cg);
    if (!state) {
        // The group was already removed, so no compaction can run on it anymore and there
        // is nothing to disable. This happens when a group is discarded after it was stopped.
        co_return compaction_reenabler();
    }

    auto reenabler = hold_compaction_disabled(cg, *state);

    // Wait for any ongoing compaction to finish before disabling
    auto f = co_await coroutine::as_future(state->completion.get_future());
    f.ignore_ready_future();

    co_return reenabler;
}

compaction_reenabler compaction_manager_impl::disable_compaction_no_wait(logstor_group& cg) {
    return hold_compaction_disabled(cg, get_group_state(cg));
}

future<compaction_reenabler> compaction_manager_impl::stop_and_disable_compaction(logstor_group& cg) {
    auto* state = find_group_state(cg);
    if (!state) {
        co_return compaction_reenabler();
    }

    auto reenabler = hold_compaction_disabled(cg, *state);

    // The next compaction of the group starts with a new abort source, so the request ends only the
    // compaction that runs now.
    state->as.request_abort();
    auto f = co_await coroutine::as_future(state->completion.get_future());
    f.ignore_ready_future();

    co_return reenabler;
}

compaction_reenabler compaction_manager_impl::hold_compaction_disabled(logstor_group& cg, group_compaction_state& state) {
    ++state.compaction_disabled_counter;
    return compaction_reenabler([this, &cg] noexcept {
        // The group can be removed while compaction of it is disabled.
        auto it = _groups.find(&cg);
        if (it != _groups.end() && --it->second->compaction_disabled_counter == 0) {
            _driver.notify_group_idle();
        }
    });
}

future<compaction_driver::ranking>
compaction_manager_impl::find_top_compaction_candidates(const compaction_batch_limits& limits, size_t max_candidates,
        compaction_driver::host::group_filter filter) {
    top_compaction_candidates<compaction_driver::candidate> best_candidates(max_candidates);

    std::vector<logstor_group*> group_snapshot;
    group_snapshot.reserve(_groups.size());
    for (const auto& [cg, state] : _groups) {
        group_snapshot.push_back(cg);
    }

    for (auto* cg : group_snapshot) {
        co_await coroutine::maybe_yield();

        auto it = _groups.find(cg);
        if (it == _groups.end()) {
            continue;
        }

        auto& state = *it->second;
        if (state.running() || state.compaction_disabled_counter > 0 || !filter(*cg)) {
            continue;
        }

        auto batch = select_compaction_batch(it->first->logstor_segments(), _sm.get_segment_size(), limits,
                schema_table_size_estimate(it->first->table_id()));
        if (batch) {
            best_candidates.push(compaction_driver::candidate{.group = it->first, .score = batch->score});
        }
    }

    co_return compaction_driver::ranking{
        .candidates = std::move(best_candidates).take_sorted(),
    };
}

bool compaction_manager_impl::can_start(const logstor_group* cg) const noexcept {
    auto it = _groups.find(cg);
    return it != _groups.end() && !it->second->running() && it->second->compaction_disabled_counter == 0;
}

// A single buffer used by compaction for rewriting records into new segments in a single compaction group.
// `rewrite_record` append a record to the buffer and given it's current location, and
// when the buffer is flushed it updates the index with the new location.
// the buffer is flushed when the next record doesn't fit and on close().
struct compaction_buffer_stats {
    size_t flush_count{0};
    size_t records_rewritten{0};
    size_t records_skipped{0};
};

struct compaction_buffer {
    segment_manager_impl& sm;
    owned_write_buffer buf;
    logstor_group& cg;
    abort_source& as;
    std::vector<future<>> pending_updates;

    // Owned by the compaction, so that it can count what the buffer did also when it fails.
    compaction_buffer_stats& stats;

    compaction_buffer(segment_manager_impl& sm, owned_write_buffer buf, logstor_group& cg, abort_source& as, compaction_buffer_stats& stats)
        : sm(sm)
        , buf(std::move(buf))
        , cg(cg)
        , as(as)
        , stats(stats)
    {}

    compaction_buffer(compaction_buffer&& o) noexcept
        : sm(o.sm), buf(std::move(o.buf)), cg(o.cg), as(o.as)
        , pending_updates(std::move(o.pending_updates)), stats(o.stats) {}

    ~compaction_buffer() {
        // A compaction that ends without a final flush - because it failed or was aborted - leaves
        // index updates waiting for a flush that will never happen. close() fails them, so consume
        // them here to keep them from being reported as ignored.
        for (auto& update : pending_updates) {
            (void)std::move(update).handle_exception([] (std::exception_ptr) {});
        }
    }

    future<> flush() {
        if (buf->has_data()) {
            co_await sm.write_full_segment(*buf, cg, write_source::compaction, &as);
            stats.flush_count++;
            logstor_logger.trace("Compaction buffer flushed with {} bytes", buf->record_bytes());
        }
        auto updates = std::move(pending_updates);
        pending_updates.clear();
        co_await when_all_succeed(updates.begin(), updates.end());
        co_await buf->close();
        buf->reset();
    }

    // Closes the buffer and hands it back to the pool. Run from with_closeable(), so it also runs
    // for a compaction that failed or was aborted, where the buffer can still hold records that
    // were never flushed.
    future<> close() noexcept {
        co_await buf->abort_writes(std::make_exception_ptr(
                std::runtime_error("logstor compaction buffer was closed before its records were flushed")));
        buf.reset();
    }

    // Rewrite a single live record into this buffer, updating the index atomically.
    // Returns immediately after queuing the write; caller must co_await close()/flush()
    // to ensure all pending updates complete.
    future<> rewrite_record(primary_index& index, record_location read_location, const record_header& header, log_record_bytes_view record_view) {
        auto* index_ptr = &index;
        auto key = header.index_key();

        auto writer = log_record_bytes_writer(header, record_view, sm.mapping_for_rewrite(header, read_location));

        if (!buf->fits(writer)) {
            co_await flush();
        }

        auto write_and_update_index = buf->write(std::move(writer)).then_unpack(
                [this, index_ptr, key = std::move(key), read_location]
                (record_location new_location, seastar::gate::holder op) {
            utils::get_local_injector().inject("logstor_compaction_fail_index_update", [] {
                throw std::runtime_error("compaction index update failed by injection");
            });
            if (index_ptr->update_record_location(key, read_location, new_location)) {
                stats.records_rewritten++;
            } else {
                // another write updated this key
                stats.records_skipped++;
            }
        });

        pending_updates.push_back(std::move(write_and_update_index));

        utils::get_local_injector().inject("logstor_compaction_fail_after_rewrite", [] {
            throw std::runtime_error("compaction failed after rewriting a record by injection");
        });
    }
};

// The two compaction buffers a split compaction rewrites into, one per target group, closed as a
// unit so that a failure to close one still closes the other.
struct split_buffer_pair {
    std::array<compaction_buffer, 2> bufs;

    future<> close() noexcept {
        auto first = co_await coroutine::as_future(bufs[0].close());
        co_await bufs[1].close();
        if (first.failed()) {
            logstor_logger.error("Failed to close a split compaction buffer: {}", first.get_exception());
        }
    }
};

// Frees each input segment of a compaction as soon as all its live records are in output segments
// that are written and in the index.
//
// An input segment fits in an empty buffer, so the scan of the first input does not flush the buffer
// of a normal compaction, and the scan of a later one flushes it at most once. So when the buffer
// takes an output segment, the inputs it freed make up for all the output segments it took before,
// and it never holds more than one output segment that its freed inputs do not make up for (a freed
// input that a read still holds returns to the free segments when the read ends). That is one
// segment of compaction_segment_reserve for every buffer, also when the writes took all the other
// free segments. A split compaction frees an input segment only when both of its buffers wrote its
// records, so it can hold more.
class compaction_input_releaser {
    // The flush count of each output buffer of a compaction. A normal compaction uses only the first.
    using flush_counts = std::array<size_t, split_compaction_buffers>;

    segment_manager_impl& _sm;
    segment_set& _segments;
    primary_index& _index;
    // The dead inputs first, which need no scan, and then the others in the order of their scans.
    std::vector<log_segment_id> _inputs;
    size_t _dead_count;
    // _inputs[0, _freed) are freed.
    size_t _freed = 0;
    // For each input from _freed on that is dead or whose scan ended, the flush count of each output
    // buffer at which the records that the scan put in the buffer are written (zero for a dead
    // input). A flush updates the index before it returns, and the counts are compared only between
    // scans, so a count that a flush reached means that its records are in the index too.
    std::deque<flush_counts> _written_at;

    static bool is_written(const flush_counts& written_at, std::span<const compaction_buffer> bufs) noexcept {
        for (size_t i = 0; i < bufs.size(); ++i) {
            if (bufs[i].stats.flush_count < written_at[i]) {
                return false;
            }
        }
        return true;
    }

    // Frees _inputs[_freed, end), after the reads that use their old locations.
    future<> free_up_to(size_t end) {
        if (end == _freed) {
            co_return;
        }
        // Publish before free. The index points to the copies, so the inputs can be freed when the
        // readers of the old locations are done.
        co_await _index.await_read_guards();
        for (; _freed < end; ++_freed) {
            const auto seg_id = _inputs[_freed];
            logstor_logger.trace("Free segment {} by compaction", seg_id);
            auto& desc = _sm.get_segment_descriptor(seg_id);
            _segments.remove_segment(desc);
            if (desc.ref_count == 0) {
                _sm.free_segment(seg_id);
            }
        }
        utils::get_local_injector().inject("logstor_compaction_fail_after_free", [] {
            throw std::runtime_error("compaction failed after it freed segments by injection");
        });
    }

public:
    compaction_input_releaser(segment_manager_impl& sm, segment_set& segments, primary_index& index, std::vector<log_segment_id> inputs)
        : _sm(sm), _segments(segments), _index(index), _inputs(std::move(inputs))
    {
        auto live = std::ranges::partition(_inputs, [this] (log_segment_id seg_id) {
            return _sm.get_segment_descriptor(seg_id).record_bytes(_sm.get_segment_size()) == 0;
        });
        std::ranges::sort(live);
        _dead_count = _inputs.size() - live.size();
        _written_at.resize(_dead_count);
    }

    // The number of inputs freed so far.
    size_t freed_count() const noexcept {
        return _freed;
    }

    // The inputs that hold live records, in the order to scan them.
    std::span<const log_segment_id> to_scan() const noexcept {
        return std::span(_inputs).subspan(_dead_count);
    }

    // Called when the scan of the next input into `bufs` ended. The records that the scan put in a
    // buffer that has data are written by its next flush, and the ones in a buffer that has no data
    // are already written.
    void on_scanned(std::span<const compaction_buffer> bufs) {
        if (bufs.size() > split_compaction_buffers) {
            on_internal_error(logstor_logger, fmt::format("A compaction has {} output buffers", bufs.size()));
        }
        auto& written_at = _written_at.emplace_back();
        for (size_t i = 0; i < bufs.size(); ++i) {
            written_at[i] = bufs[i].stats.flush_count + (bufs[i].buf->has_data() ? 1 : 0);
        }
    }

    // Frees the inputs whose records are written: the dead ones, and the scanned ones whose records
    // the flushes of `bufs` wrote. Called between scans, so that no flush is in progress.
    future<> free_written(std::span<const compaction_buffer> bufs) {
        auto end = _freed;
        while (!_written_at.empty() && is_written(_written_at.front(), bufs)) {
            _written_at.pop_front();
            ++end;
        }
        co_await free_up_to(end);
    }

    // Frees the inputs that are not freed yet. Called when the compaction wrote all its records.
    future<> free_rest() {
        _written_at.clear();
        co_await free_up_to(_inputs.size());
    }
};

future<> compaction_manager_impl::do_compaction(logstor_group& cg, compaction_batch_limits limits, abort_source& as) {
    const auto segment_size = _sm.get_segment_size();
    auto batch = select_compaction_batch(cg.logstor_segments(), segment_size, limits,
            schema_table_size_estimate(cg.table_id()));
    if (!batch) {
        co_return;
    }
    auto segments = batch->segments
            | std::views::transform([this] (const segment_descriptor* desc) { return _sm.desc_to_segment_id(*desc); })
            | std::ranges::to<std::vector<log_segment_id>>();

    logstor_logger.trace("Starting compaction of segments {} of table {}: {} in, {} out, {} reclaimed, efficiency {}",
            segments, cg.table_id(), batch->score.n_in, batch->score.n_out, batch->score.reclaimed(),
            batch->score.efficiency(segment_size));

    // The injection holds the compaction in a wait that an abort of the compaction ends, as the
    // wait for a free segment does.
    co_await utils::get_local_injector().inject("logstor_compaction_wait_for_abort",
            utils::wait_for_message(std::chrono::seconds{60}, &as));

    auto& index = cg.logstor_index();
    const size_t compaction_segments_in = segments.size();
    compaction_input_releaser releaser(_sm, cg.logstor_segments(), index, std::move(segments));
    compaction_buffer_stats cb_stats;
    // The compaction frees input segments and writes output segments as it goes, so it counts them
    // also when it fails part way through.
    auto update_stats = defer([this, &releaser, &cb_stats] () noexcept {
        _stats.segments_in += releaser.freed_count();
        _stats.segments_out += cb_stats.flush_count;
        _stats.records_rewritten += cb_stats.records_rewritten;
        _stats.records_skipped += cb_stats.records_skipped;
    });

    // A batch of dead segments has nothing to copy, so it does not take a buffer.
    if (!releaser.to_scan().empty()) {
        // with_closeable() returns the buffer to the pool on every way out, including the ones that
        // throw - a compaction that fails part way through simply discards what it had buffered.
        co_await with_closeable(
                compaction_buffer(_sm, co_await _sm._compaction_buffer_pool.allocate(as), cg, as, cb_stats),
                coroutine::lambda([this, &index, &releaser] (compaction_buffer& cb) -> future<> {
            const auto bufs = std::span<const compaction_buffer>(&cb, 1);
            for (auto seg_id : releaser.to_scan()) {
                co_await releaser.free_written(bufs);
                co_await _sm.for_each_record(seg_id, [&index, &cb] (const chunk_record& record) {
                    if (!index.is_record_live(record.header.index_key(), record.location)) {
                        cb.stats.records_skipped++;
                        return make_ready_future<>();
                    }
                    return cb.rewrite_record(index, record.location, record.header, record.bytes);
                });
                _stats.bytes_read += _sm.get_segment_size();
                releaser.on_scanned(bufs);
            }
            co_await releaser.free_written(bufs);
            co_await cb.flush();
        }));
    }

    logstor_logger.debug("Compaction complete: in {} out {}", compaction_segments_in, cb_stats.flush_count);

    co_await utils::get_local_injector().inject("logstor_compaction_wait_before_remove_segments", utils::wait_for_message(std::chrono::seconds{60}));
    co_await releaser.free_rest();
}

future<> compaction_manager_impl::do_split_compaction(logstor_group& src, mutation_writer::classify_by_token_group classifier, split_target_group target_group, abort_source& as) {
    static constexpr size_t batch_size = 32;

    auto& src_segments = src.logstor_segments();

    // the src and target groups both share the table index
    auto& index = src.logstor_index();

    while (!src_segments.empty() && !as.abort_requested()) {
        // Collect candidate IDs without yielding to avoid iterator invalidation.
        std::vector<log_segment_id> candidates;
        candidates.reserve(batch_size);
        for (const auto& cand_desc : src_segments.by_free_space()) {
            candidates.push_back(_sm.desc_to_segment_id(cand_desc));
            if (candidates.size() == batch_size) {
                break;
            }
        }

        // For each candidate, check whether it already belongs to a single group (fast path)
        // or straddles the split boundary (slow path).
        // Fast-path segments are moved to the correct child group immediately.
        // Slow-path segments are collected into a batch for rewriting.
        std::vector<log_segment_id> batch;
        batch.reserve(candidates.size());
        for (auto cand_seg_id : candidates) {
            auto cand_header = co_await _sm.read_first_chunk_header(cand_seg_id);
            if (!cand_header || !std::holds_alternative<segment_info::full>(cand_header->segment.v)) {
                on_internal_error(logstor_logger, format("Invalid segment header for segment {} during split compaction", cand_seg_id));
            }
            auto& cand_seg_info = std::get<segment_info::full>(cand_header->segment.v);
            if (classifier(cand_seg_info.first_token) == classifier(cand_seg_info.last_token)) {
                // Fast path: segment already belongs to a single group.
                // Remove from src and add to the correct child group.
                logstor_logger.trace("Fast path split segment {} with token range [{}, {}]", cand_seg_id, cand_seg_info.first_token, cand_seg_info.last_token);
                auto& target = target_group(cand_seg_id, cand_seg_info.first_token, cand_seg_info.last_token);
                // The table places a segment in the main group of the storage group in two cases, and
                // neither case is an error:
                // - When the classifier was made with no split decision, the classifier puts every token
                //   of the tablet on one side, and the table places a segment that crosses the midpoint
                //   of the tablet in the main group.
                // - When the storage group is not in split mode, the table places every segment in the
                //   main group.
                // If `src` is a merging group, the segment moves to the main group.
                // If `src` is the main group, the split ends and leaves the segments in `src`.
                if (&target == &src) {
                    logstor_logger.debug("Split compaction ends at segment {}, which the table places in the group being split, and leaves {} segments in the group",
                                         cand_seg_id, src_segments.segment_count());
                    co_return;
                }
                auto& cand_desc = _sm.get_segment_descriptor(cand_seg_id);
                target.logstor_segments().move_segment_from(src_segments, cand_desc);
            } else {
                batch.push_back(cand_seg_id);
            }
        }

        if (batch.empty()) {
            continue;
        }

        // Slow path: rewrite live records from straddling segments into two compaction_buffers
        // (one per target group). Both buffers write back into src; the next outer loop
        // iteration will fast-path the resulting single-group segments to the correct child group.

        const size_t batch_segments = batch.size();
        compaction_input_releaser releaser(_sm, src_segments, index, std::move(batch));
        auto split_buffers = co_await _sm._compaction_buffer_pool.allocate_many(2, as);
        std::array<compaction_buffer_stats, 2> split_stats;
        co_await with_closeable(
                split_buffer_pair{
                    compaction_buffer(_sm, std::move(split_buffers[0]), src, as, split_stats[0]),
                    compaction_buffer(_sm, std::move(split_buffers[1]), src, as, split_stats[1]),
                },
                coroutine::lambda([this, &index, &classifier, &releaser] (split_buffer_pair& bufs) -> future<> {
            const auto out_bufs = std::span<const compaction_buffer>(bufs.bufs);
            // An input is freed only when both buffers wrote its records. When most of the records
            // go to one side of the split, the buffer of the other side fills slowly, and the inputs
            // wait for it while the other buffer takes output segments. When the writes may not take
            // any more segments, a buffer is therefore flushed part full when the other one flushed
            // max_split_flush_lead times since its last flush, which frees the inputs that waited
            // for it. A part-full output segment costs space that the inputs it frees do not always
            // make up for, so this is not done while segments are free.
            static constexpr size_t max_split_flush_lead = 3;
            std::array<size_t, 2> peer_flushes_at_last_flush{};
            for (auto seg_id : releaser.to_scan()) {
                co_await releaser.free_written(out_bufs);
                const std::array flushes_before{bufs.bufs[0].stats.flush_count, bufs.bufs[1].stats.flush_count};
                co_await _sm.for_each_record(seg_id, [&index, &bufs, &classifier] (const chunk_record& record) {
                    if (!index.is_record_live(record.header.index_key(), record.location)) {
                        return make_ready_future<>();
                    }
                    auto& cb = bufs.bufs[classifier(record.header.key.token())];
                    return cb.rewrite_record(index, record.location, record.header, record.bytes);
                });
                _stats.bytes_read += _sm.get_segment_size();
                releaser.on_scanned(out_bufs);
                for (size_t i = 0; i < bufs.bufs.size(); ++i) {
                    const auto peer_flushes = bufs.bufs[1 - i].stats.flush_count;
                    if (bufs.bufs[i].stats.flush_count != flushes_before[i]) {
                        peer_flushes_at_last_flush[i] = peer_flushes;
                    } else if (peer_flushes - peer_flushes_at_last_flush[i] >= max_split_flush_lead
                            && _sm.available_segment_count(write_source::normal) == 0) {
                        co_await bufs.bufs[i].flush();
                        peer_flushes_at_last_flush[i] = peer_flushes;
                    }
                }
            }
            co_await releaser.free_written(out_bufs);
            co_await coroutine::parallel_for_each(bufs.bufs, &compaction_buffer::flush);
        }));

        logstor_logger.debug("Split compaction: flushed {} times from {} segments",
                             split_stats[0].flush_count + split_stats[1].flush_count, batch_segments);

        // All records are safely written to new segments in src.
        co_await releaser.free_rest();
    }
}

future<> compaction_manager_impl::flush_all_separator_buffers(std::optional<segment_sequence> seq) {
    co_await coroutine::parallel_for_each(_groups, [seq] (auto& entry) {
        return entry.first->flush_separator(seq);
    });
}

void separator_index_update::operator()(record_location new_location, seastar::gate::holder) const {
    index->update_record_location(key, prev_location, new_location);
}

future<> segment_manager_impl::write_task_records(separator_task& task, bool& complete) {
    static constexpr size_t separator_group_write_concurrency = 4;

    struct separator_group_records {
        logstor_group* cg;
        std::vector<separator_record*> records;
    };

    utils::get_local_injector().inject("logstor_fail_separator_task", [] {
        throw std::bad_alloc();
    });

    std::vector<separator_group_records> groups;
    groups.reserve(task.records.size());
    absl::flat_hash_map<logstor_group*, size_t> group_index;
    group_index.reserve(task.records.size());

    for (auto& record : task.records) {
        // A pass before this one wrote the record or gave it up.
        if (!record.target.cg) {
            continue;
        }
        auto [it, inserted] = group_index.emplace(record.target.cg, groups.size());
        if (inserted) {
            groups.push_back(separator_group_records{
                .cg = record.target.cg,
            });
        }
        groups[it->second].records.push_back(&record);
        co_await coroutine::maybe_yield();
    }

    auto write_group_records = [this, &task, &complete] (separator_group_records& group) -> future<> {
        separator_retry retry("task", group.cg->table_id(), [this, cg = group.cg] {
            return _stopping || takes_no_separator_writes(*cg);
        }, _stats.separator_task_failures);

        for (auto record = group.records.begin(); record != group.records.end(); ) {
            // A failed write leaves the record with the task, so the next attempt writes the same
            // record.
            auto write = co_await coroutine::as_future(group.cg->write_to_separator((*record)->writer, task.keep_guard.ref(), task.seq_num,
                separator_index_update {
                    .index = &group.cg->logstor_index(),
                    .key = (*record)->writer.record().header.index_key(),
                    .prev_location = (*record)->location(task.chunk_position),
                }));
            if (!write.failed()) {
                // The record is in a separator buffer of its group, so the gate of the group does
                // not wait for this task any more.
                drop_from_task(**record);
                ++record;
                continue;
            }

            auto ex = write.get_exception();
            if (!co_await retry.after_failed_step(ex)) {
                // The index still points at these records in the segment of the task. Their table
                // or their group stops, so the records are dead after it, or recovery separates
                // them at the next start.
                std::for_each(record, group.records.end(), [] (separator_record* r) { drop_from_task(*r); });
                complete = false;
                co_return;
            }
        }
    };

    // Each worker takes the next group that no worker took yet, so the task writes to at most
    // separator_group_write_concurrency groups at one time.
    // coroutine::parallel_for_each() returns only when each worker ended, so no worker uses `groups`
    // or the task after this pass returns.
    size_t next_group = 0;
    const auto worker_count = std::min(groups.size(), separator_group_write_concurrency);
    co_await coroutine::parallel_for_each(std::views::iota(size_t(0), worker_count), [&] (size_t) -> future<> {
        while (next_group < groups.size()) {
            co_await write_group_records(groups[next_group++]);
        }
    });
}

future<> compaction_manager_impl::flush_separator_buffer(separator_buffer& buf, logstor_group& cg, abort_source& hold) {
    logstor_logger.trace("Flushing separator buffer with {} bytes of records", buf.record_bytes());

    // The flush goes on when the wait fails.
    (co_await coroutine::as_future(futurize_invoke([] {
        return utils::get_local_injector().inject("logstor_separator_flush_wait",
                utils::wait_for_message(std::chrono::seconds{60}), false);
    }))).ignore_ready_future();

    // The loop below is the one place that tries a failed attempt again. A failed attempt does not
    // change the index or the buffer, so each attempt starts from the first step.
    separator_retry retry("flush", cg.table_id(), [this, &cg, &hold] {
        return cg.table_stopped() || _sm.stopping() || hold.abort_requested();
    }, _stats.separator_flush_failures);
    std::exception_ptr failure;

    if (!buf.empty()) {
        while (true) {
            auto attempt = co_await coroutine::as_future(with_scheduling_group(_cfg.separator_sg, [&] {
                return try_write_separator_buffer(buf, cg, hold);
            }));
            if (!attempt.failed()) {
                _stats.separator_buffers_flushed++;
                break;
            }
            auto ex = attempt.get_exception();
            // The buffer keeps its records for the hold, so the end of the flush is not a failure of
            // the separator, and the retry does not count it.
            if (hold.abort_requested()) {
                logstor_logger.debug("A hold ended the separator flush of table {}: {}", cg.table_id(), ex);
                failure = std::move(ex);
                break;
            }
            if (!co_await retry.after_failed_step(ex)) {
                failure = std::move(ex);
                break;
            }
        }
    }

    if (!failure) {
        // The records are in a segment of the group and the index points at them there, so the
        // flush is complete.
        // Publish before free. A read can still use a location in a source segment, so the flush
        // waits for the reads before it cancels the guards, which frees the source segments.
        co_await buf.close();
        co_await cg.logstor_index().await_read_guards();
        buf.release_held_segments();
    } else if (hold.abort_requested()) {
        // The hold discards the records of the buffer or flushes the buffer again.
        co_await coroutine::return_exception_ptr(std::move(failure));
    }

    // After a failure with no hold, the table of the group stopped or logstor stops, so the flush
    // is not tried again. The index can still point at the records in their source segments, and the
    // guards of these segments are not cancelled, so the guards keep the segments when the release
    // drops them.
    co_await buf.release();

    if (failure) {
        co_await coroutine::return_exception_ptr(std::move(failure));
    }
}

future<> compaction_manager_impl::try_write_separator_buffer(separator_buffer& buf, logstor_group& cg, abort_source& as) {
    utils::get_local_injector().inject("fail_flush_separator_buffer", [] {
        throw std::runtime_error("flush_separator_buffer failed by injection");
    });
    co_await coroutine::try_future(_sm.write_full_segment(*buf.buf, cg, write_source::separator, &as));

    // The write waited for the gate of the write buffer, which each index update holds until it
    // ran, so each update is complete. An update does not fail after the writes completed.
    std::exception_ptr update_failure;
    for (auto& update : buf.pending_updates) {
        auto f = co_await coroutine::as_future(std::move(update));
        if (f.failed()) {
            update_failure = f.get_exception();
        }
    }
    buf.pending_updates.clear();
    if (update_failure) {
        // A retry of the flush cannot repair the index, because the update is used up.
        on_fatal_internal_error(logstor_logger, fmt::format("Index update of a separator flush of table {} failed: {}", cg.table_id(), update_failure));
    }
}

future<> compaction_manager_impl::flush_group_separator(logstor_group& cg, noncopyable_function<future<> ()> wait_for_writes) noexcept {
    // The retry of flush_separator_buffer() starts only when the flush of a buffer runs. A step of
    // this function can fail before that, for example when the allocation of the shared future of
    // a flush fails.
    auto stopped = [this, &cg] {
        return cg.table_stopped() || _sm.stopping();
    };
    separator_retry retry("flush", cg.table_id(), stopped, _stats.separator_flush_failures);

    while (true) {
        auto attempt = co_await coroutine::as_future(futurize_invoke(wait_for_writes));
        if (!attempt.failed()) {
            attempt = co_await coroutine::as_future(cg.flush_separator());
        }
        if (!attempt.failed()) {
            co_return;
        }
        auto ex = attempt.get_exception();
        // At a stop of the table or of logstor, the failure is usually of a buffer flush that the
        // stop ended, and that flush counted and logged it, so the failure only goes to the caller.
        if (stopped()) {
            co_await coroutine::return_exception_ptr(std::move(ex));
        }
        if (!co_await retry.after_failed_step(ex)) {
            co_await coroutine::return_exception_ptr(std::move(ex));
        }
    }
}

// One recovery of the segments of the shard. do_recovery() makes one and runs it. The steps run in
// the order of run(), and each step starts from the state that the step before it leaves.
class segment_manager_impl::recovery {
    segment_manager_impl& _sm;
    file_manager::recovery _files;
    recovery_summary _summary;
    recovery_stats _stats;
    // The highest and the lowest segment sequence on disk. The lowest is empty when no segment
    // holds a valid chunk.
    segment_sequence _max_segment_seq{0};
    std::optional<segment_sequence> _min_segment_seq;
    // The header of the first chunk of each found segment, by segment id, which the scan returns.
    // The placement of the used segments reads it, so it does not read the segments again.
    utils::chunked_vector<std::optional<ondisk::chunk_header>> _first_chunk_headers;
    // The segments that list each schema version, which the scan returns. The trim of the column
    // mappings reads it.
    segments_by_schema_version _schema_version_segments;
    // The count of the files from the first one to the last one that holds a used segment.
    file_id_t _used_file_count{0};

public:
    explicit recovery(segment_manager_impl& sm)
        : _sm(sm)
        , _files(sm._file_mgr.start_recovery())
    {}

    future<recovery_summary> run();

private:
    future<> open_found_files();
    future<> load_erased_ranges();
    future<> index_found_segments();
    future<> place_found_segments();
    future<> trim_column_mappings();
    future<> retire_unused_files();
    void resume_segment_sequence();
    future<> drop_obsolete_erased_ranges();
};

future<recovery_summary> segment_manager_impl::recovery::run() {
    logstor_logger.info("Starting recovery for shard {} in directory {}", this_shard_id(), _sm._cfg.base_dir.string());

    co_await open_found_files();
    co_await load_erased_ranges();
    co_await index_found_segments();
    co_await place_found_segments();
    co_await trim_column_mappings();
    co_await retire_unused_files();
    resume_segment_sequence();
    co_await drop_obsolete_erased_ranges();
    co_await _files.finish();

    _summary.dropped_records = _stats.dropped_records;
    _summary.separated_segments = _stats.separated_segments;
    logstor_logger.info("Recovery complete: {} live records in {} used segments, {} free segments, {} retired segments, "
            "{} found segments, {} dropped records, {} erased records, {} full segments to separate, next segment sequence {}",
            _sm._stats.live_record_count, _summary.used_segments, _summary.free_segments, _summary.retired_segments,
            _summary.found_segments, _summary.dropped_records, _summary.erased_records, _summary.separated_segments, _summary.next_segment_seq);
    co_return _summary;
}

// Opens the found files, and makes every segment in them an empty segment that is not new.
future<> segment_manager_impl::recovery::open_found_files() {
    const file_id_t found_file_count = co_await _files.open_found_files();

    // Recovery reads every found segment, so each of them needs a descriptor.
    const uint64_t found_segment_count = found_file_count * _sm._geometry.segments_per_file();
    // Files left by an earlier, larger configuration can hold more segments than the index can address.
    if (found_segment_count > max_indexed_segment_count) {
        throw exceptions::configuration_exception(fmt::format("Found {} segments, more than the {} that the index can address",
                found_segment_count, max_indexed_segment_count));
    }
    _summary.found_segments = found_segment_count;
    _sm._segment_descs.resize(std::max(_sm._segment_descs.size(), static_cast<size_t>(found_segment_count)));

    _sm._allocator.set_found_segment_count(found_segment_count);

    // Every segment starts out empty. The records that the scan puts in the index charge their
    // segments through on_add_record().
    for (uint64_t seg_idx = 0; seg_idx < found_segment_count; ++seg_idx) {
        _sm.get_segment_descriptor(log_segment_id(seg_idx)).reset(_sm._cfg.segment_size);
        co_await coroutine::maybe_yield();
    }
}

future<> segment_manager_impl::recovery::load_erased_ranges() {
    _sm._erased_ranges = co_await erased_ranges::load(_sm._cfg.base_dir, _sm._file_mgr.shard());
    if (!_sm._erased_ranges.empty()) {
        logstor_logger.info("Recovery: {} erased ranges, sequence floor {}", _sm._erased_ranges.size(), _sm._erased_ranges.seq_floor());
    }
}

// Scans every found segment into the indexes of the catalog, leaving out the records that an
// erased range covers.
future<> segment_manager_impl::recovery::index_found_segments() {
    auto rebuilt = co_await _sm.rebuild_index(_summary.found_segments, _sm.make_index_resolver(_stats), _sm._erased_ranges);
    _first_chunk_headers = std::move(rebuilt.first_chunk_headers);
    _schema_version_segments = std::move(rebuilt.schema_version_segments);
    _summary.erased_records = rebuilt.erased_records;
    for (uint64_t seg_idx = 0; seg_idx < _summary.found_segments; ++seg_idx) {
        const auto& first_chunk = _first_chunk_headers[seg_idx];
        _sm.get_segment_descriptor(log_segment_id(seg_idx)).seq = first_chunk ? first_chunk->segment.segment_seq : segment_sequence(0);
        co_await coroutine::maybe_yield();
    }
    _max_segment_seq = rebuilt.max_segment_seq;
    _min_segment_seq = rebuilt.min_segment_seq;
    logstor_logger.info("Recovery indexed {} live records", _sm._stats.live_record_count);
}

// Gives each used full segment back to its compaction group, lists the used segments whose records
// start() must separate, and puts the free segments below the configured count on the free list. A
// free segment at or above that count is in a file that an earlier, larger configuration made, and
// is not used again.
//
// The scan started every found segment empty, and the indexes charge a segment for each entry that
// points into it, so a segment is used exactly when it holds records. The placement reads nothing,
// because it uses the segment infos that the scan kept.
future<> segment_manager_impl::recovery::place_found_segments() {
    for (uint64_t seg_idx = 0; seg_idx < _summary.found_segments; ++seg_idx) {
        co_await coroutine::maybe_yield();
        log_segment_id seg_id(seg_idx);
        if (_sm.get_segment_descriptor(seg_id).record_count == 0) {
            if (_sm._allocator.free(seg_id)) {
                _summary.free_segments++;
            } else {
                _summary.retired_segments++;
            }
            continue;
        }
        _summary.used_segments++;
        _used_file_count = _sm._geometry.position_of(seg_id).file_id + 1;
        // The scan indexes only the records of a valid chunk, so a used segment has a valid first
        // chunk.
        const auto& first_chunk = _first_chunk_headers[seg_idx];
        if (!first_chunk) {
            on_internal_error(logstor_logger, fmt::format("Recovered segment {} holds records but has no valid first chunk header", seg_id));
        }
        logstor_logger.trace("Recovering used segment {}", seg_id);
        if (_sm.place_recovered_segment(seg_id, *first_chunk, _stats) == needs_separation::yes) {
            _sm._segments_to_separate.push_back(seg_id);
        }
    }
    logstor_logger.info("Found {} used segments, {} free segments and {} retired segments", _summary.used_segments,
            _summary.free_segments, _summary.retired_segments);
}

// Erases the column mappings that no live record can use. The scan registered the schema versions
// of every found segment, also of the free ones, because the data of a free segment stays on disk
// until the segment is written again. The trim keeps only the versions that a used segment lists,
// of a table that the catalog has. A used mixed segment can list the versions of a dropped table.
//
// No writer holds an erased entry, because the shard makes no writer before start(). The separation
// in start() reads the used segments again, but does not register their versions, so the erased
// entries do not come back. It rewrites only the live records of the tables that the catalog has,
// and the used segment of such a record lists its version, so the trim kept that version.
future<> segment_manager_impl::recovery::trim_column_mappings() {
    std::unordered_set<table_schema_version> used_schema_versions;
    for (const auto& [schema_version, segments] : _schema_version_segments) {
        for (auto seg_id : segments) {
            co_await coroutine::maybe_yield();
            if (_sm.get_segment_descriptor(seg_id).record_count != 0) {
                used_schema_versions.insert(schema_version);
                break;
            }
        }
    }
    auto& registry = _sm._column_mappings;
    const auto registered_count = registry.size();
    const auto erased_count = registry.erase_if([&] (const schema_mapping& mapping) {
        if (used_schema_versions.contains(mapping.schema_version) && _sm._catalog.index(mapping.table)) {
            return false;
        }
        logstor_logger.debug("Recovery: dropping the column mapping of schema version {} of table {}, which no live record can use",
                mapping.schema_version, mapping.table);
        return true;
    });
    logstor_logger.info("Recovery: kept {} of {} column mappings", registered_count - erased_count, registered_count);
}

// Removes the files at or above the configured count that come after the last file with a used
// segment.
future<> segment_manager_impl::recovery::retire_unused_files() {
    co_await _files.retire_unused_files(_used_file_count);
}

// New segments get sequences above every sequence on disk.
void segment_manager_impl::recovery::resume_segment_sequence() {
    _sm._next_segment_seq = std::max(_max_segment_seq, _sm._erased_ranges.seq_floor()) + 1;
    _summary.next_segment_seq = _sm._next_segment_seq;
}

// An erased range below every chunk on the shard has nothing left to erase, so it is obsolete.
future<> segment_manager_impl::recovery::drop_obsolete_erased_ranges() {
    if (!co_await _sm._erased_ranges.drop_obsolete(_min_segment_seq)) {
        co_return;
    }
    logstor_logger.info("Recovery: {} erased ranges left after dropping the obsolete ones", _sm._erased_ranges.size());
    // The file keeps the dropped erased ranges until the next save, and they match nothing, so a
    // save that fails only keeps them in the file and does not fail the recovery.
    auto saved = co_await coroutine::as_future(_sm._erased_ranges.save(_sm._cfg.base_dir, _sm._file_mgr.shard()));
    if (saved.failed()) {
        logstor_logger.warn("Recovery: failed to save the erased ranges after dropping the obsolete ones, the file keeps them: {}",
                saved.get_exception());
    }
}

future<recovery_summary> segment_manager_impl::do_recovery() {
    check_lifecycle(lifecycle::created, "do_recovery()");
    recovery r(*this);
    auto summary = co_await r.run();
    _lifecycle = lifecycle::recovered;
    co_return summary;
}

segment_manager_impl::index_resolver segment_manager_impl::make_index_resolver(recovery_stats& stats) {
    return [this, &stats] (const record_header& header) -> primary_index* {
        auto [index, cg] = _catalog.find(header.table, header.key.token());
        if (!index) {
            return nullptr;
        }
        if (!cg) {
            ++stats.dropped_records;
            logstor_logger.trace("Dropping record of table {} key {}: its token has no compaction group on this shard", header.table, header.key);
            return nullptr;
        }
        return index;
    };
}

future<segment_manager_impl::rebuild_index_result> segment_manager_impl::rebuild_index(uint64_t segment_count, const index_resolver& resolve,
        const erased_ranges& erased) {
    rebuild_index_result result;
    auto& first_chunk_headers = result.first_chunk_headers;
    first_chunk_headers.resize(static_cast<size_t>(segment_count));
    auto segment_seq_of = [&first_chunk_headers] (log_segment_id seg_id) {
        const auto& first_chunk = first_chunk_headers[seg_id.value];
        return first_chunk ? first_chunk->segment.segment_seq : segment_sequence(0);
    };

    // Of two records of one key with the same timestamp, recovery keeps the record that was written
    // later: the record in the segment with the higher sequence, or at the higher offset in one
    // segment.
    // Known limit: recovery does not compare the content of the two records, so the record that it
    // keeps can differ from the record that the write path kept. See SCYLLADB-6194.
    const tie_rule later_record_wins = [&segment_seq_of] (const index_entry& stored, const index_entry& candidate) {
        return std::tuple(segment_seq_of(stored.location.segment), stored.location.offset)
                < std::tuple(segment_seq_of(candidate.location.segment), candidate.location.offset);
    };

    // The scan of a large store takes a long time, so the scan logs its progress at this interval.
    constexpr auto progress_interval = std::chrono::seconds(10);
    uint64_t scanned_segment_count = 0;
    auto last_progress_time = lowres_clock::now();
    auto on_segment_scanned = [&] {
        ++scanned_segment_count;
        const auto now = lowres_clock::now();
        if (now - last_progress_time >= progress_interval) {
            last_progress_time = now;
            logstor_logger.info("Scanned {} of {} segments ({}%)", scanned_segment_count, segment_count, 100 * scanned_segment_count / segment_count);
        }
    };

    co_await max_concurrent_for_each(std::views::iota(uint64_t(0), segment_count), 32,
        [this, &later_record_wins, &resolve, &erased, &first_chunk_headers, &result, &on_segment_scanned] (uint64_t seg_idx) -> future<> {
            const log_segment_id seg_id(seg_idx);
            // The scan reads a whole segment in its first read, also when the first chunk is not
            // valid. A segment that was never written starts with a block of zeros, and most
            // segments of a new store are like this. So read only the headers of the first chunk
            // first, and scan the segment only when they are valid.
            // The scanner checks the headers of the first chunk in the same way, so it would find
            // no chunk in the segments that this check skips.
            if (auto first_chunk = co_await read_first_chunk_header(seg_id)) {
                const auto seq = first_chunk->segment.segment_seq;
                // The lowest and the highest sequence count a skipped segment too, because its chunk
                // stays on disk until the segment is written again. So the erased range that covers
                // the segment stays, and the next recovery skips the segment again.
                result.max_segment_seq = std::max(result.max_segment_seq, seq);
                result.min_segment_seq = result.min_segment_seq ? std::min(*result.min_segment_seq, seq) : seq;
                // A full segment holds one chunk, and its chunk header gives the table and the
                // lowest and the highest token of its records. When the erased ranges cover all
                // these tokens at the sequence of the segment, the scan would leave out every
                // record of the segment.
                const auto* full = std::get_if<segment_info::full>(&first_chunk->segment.v);
                if (full && erased.covers_all(full->table, full->first_token, full->last_token, seq)) {
                    logstor_logger.trace("Skipping {} with sequence {}, because the erased ranges cover all its records", seg_id, seq);
                } else {
                    logstor_logger.trace("Recovering segment {} with sequence {}", seg_id, seq);
                    first_chunk_headers[seg_idx] = std::move(first_chunk);
                    const auto indexed = co_await index_segment_records(seg_id, seq, later_record_wins, resolve, erased);
                    for (auto schema_version : indexed.schema_versions) {
                        result.schema_version_segments[schema_version].push_back(seg_id);
                    }
                    result.erased_records += indexed.erased_records;
                }
            }
            on_segment_scanned();
        }
    );

    co_return result;
}

future<segment_manager_impl::index_segment_result> segment_manager_impl::index_segment_records(log_segment_id segment_id, segment_sequence seq,
        const tie_rule& candidate_wins_tie, const index_resolver& resolve, const erased_ranges& erased) {
    index_segment_result result;
    auto& listed_versions = result.schema_versions;
    co_await for_each_chunk(segment_id, [&] (const scanned_chunk& chunk) -> future<> {
        // The chunks of a segment can list the same version many times.
        for (const auto& e : chunk.schema_table()) {
            if (!std::ranges::contains(listed_versions, e.schema_version)) {
                listed_versions.push_back(e.schema_version);
            }
        }
        for (const auto& record : chunk.records()) {
            const auto& header = record.header;
            logstor_logger.trace("Recovery: read record at {} key {} ts {}", record.location, header.key, header.timestamp);
            // An erased record is not a candidate for the index, because a later record of the key
            // can have an older timestamp and must win.
            // The scan of a segment stops at a chunk of another sequence, so every record of the
            // segment has the sequence `seq`.
            if (erased.covers(header.table, header.key.token(), seq)) {
                ++result.erased_records;
            } else if (auto* index = resolve(header)) {
                const auto key = header.index_key();
                const index_entry entry{.location = record.location, .timestamp = header.timestamp};
                const auto outcome = index->insert(key, entry);
                if (outcome.result == primary_index::insert_result::tied && candidate_wins_tie(*outcome.previous_entry, entry)) {
                    index->replace_if(key, *outcome.previous_entry, entry);
                }
            }
            co_await coroutine::maybe_yield();
        }
    });
    co_return result;
}

void segment_manager::on_add_record(record_location location) noexcept {
    get_impl().on_add_record(location);
}

void segment_manager::on_free_record(record_location location) noexcept {
    get_impl().on_free_record(location);
}

void segment_manager::on_move_record(record_location from, record_location to) noexcept {
    get_impl().on_move_record(from, to);
}

segment_manager_impl::needs_separation segment_manager_impl::place_recovered_segment(log_segment_id seg_id,
        const ondisk::chunk_header& first_chunk, recovery_stats& stats) {
    return std::visit(overloaded_functor{
        [&] (const segment_info::mixed&) {
            logstor_logger.debug("Recovering mixed segment {} using separator", seg_id);
            return needs_separation::yes;
        },
        [&] (const segment_info::full& full) {
            auto [index, cg] = _catalog.find(full.table, full.first_token, full.last_token);
            if (!index) {
                // The table is gone, and its records with it.
                return needs_separation::no;
            }
            if (cg) {
                cg->add_logstor_segment(get_segment_descriptor(seg_id));
                // A full segment has one chunk, so the schema table of that chunk is the table of
                // the segment.
                _compaction_mgr.add_schema_table_size_sample(full.table, first_chunk.schema_table_size);
                logstor_logger.debug("Added segment {} with tokens [{},{}] to compaction group of table {}", seg_id, full.first_token, full.last_token,
                        seastar::value_of([&] { return _catalog.table_name(full.table); }));
                return needs_separation::no;
            }
            // The range of the segment is in two tablets of this shard, or part of the range
            // is in a tablet that is not on this shard, so no compaction group of this shard
            // owns the whole segment. A split cannot make such a segment, because a split moves
            // a segment whole only when the segment fits one of the new tablets, and rewrites
            // the segment otherwise. So this is a segment that an erase freed and that a stale
            // copy brought back.
            //
            // The records of the segment that belong to this shard are separated one by one,
            // like the records of a mixed segment.
            ++stats.separated_segments;
            logstor_logger.warn("Segment {} with tokens [{},{}] of table {} fits no compaction group of this shard, separating its records",
                    seg_id, full.first_token, full.last_token, _catalog.table_name(full.table));
            return needs_separation::yes;
        },
    }, first_chunk.segment.v);
}

future<> segment_manager_impl::separate_recovered_segments() {
    auto segments = std::exchange(_segments_to_separate, {});
    if (segments.empty()) {
        co_return;
    }
    logstor_logger.info("Separating the records of {} recovered segments", segments.size());
    // If a separation throws, start() fails, and the segments that are not separated stay on disk.
    // Nothing frees them, because no group owns them and the failed separation kept its segment.
    // The index still points into them, so no record is lost, and the next recovery lists them
    // again.
    recovery_stats stats;
    for (auto seg_id : segments) {
        co_await separate_segment_records(seg_id, stats);
    }
    if (stats.dropped_records) {
        logstor_logger.warn("Dropped {} records of recovered segments that belong to no compaction group of this shard", stats.dropped_records);
    }
    logstor_logger.info("Separated the records of {} recovered segments", segments.size());
}

// Writes a record of a recovered segment to the separator of its group. The write does not take
// the writer, so this coroutine keeps the writer until the write completes.
static future<> write_recovered_record_to_separator(logstor_group& cg, const chunk_record& record, segment_ref seg_ref,
        const schema_mapping& mapping) {
    const auto writer = log_record_bytes_writer(record.header, record.bytes, mapping);
    co_await cg.write_to_separator(writer, std::move(seg_ref), std::nullopt,
        separator_index_update {
            .index = &cg.logstor_index(),
            .key = record.header.index_key(),
            .prev_location = record.location,
        }
    );
}

future<> segment_manager_impl::separate_segment_records(log_segment_id seg_id, recovery_stats& stats) {
    segment_keep_guard keep_guard(make_segment_ref(seg_id));
    // The scan does not register the versions of the segment. The scan that indexed the segment
    // registered them, and recovery::trim_column_mappings() keeps the version of each live record.
    co_await for_each_record(seg_id, [this, seg_ref = keep_guard.ref(), &stats] (const chunk_record& record) {
        const auto& header = record.header;
        auto key = header.index_key();
        auto* index = _catalog.index(header.table);
        if (!index || !index->is_record_live(key, record.location)) {
            return make_ready_future<>();
        }
        auto* cg = _catalog.find(header.table, key.token()).group;
        if (!cg) {
            // The scan indexed the record, so a group of this shard owned the token at
            // that time, but no group owns the token now. The separation drops the record
            // like the scan does, and also erases the index entry, because the segment
            // cannot be freed while the index entry points into it.
            ++stats.dropped_records;
            index->erase(key, record.location);
            return make_ready_future<>();
        }
        return write_recovered_record_to_separator(*cg, record, seg_ref, mapping_for_rewrite(header, record.location));
    }, register_mappings::no);
    keep_guard.cancel();
}

future<utils::chunked_vector<log_segment_id>> segment_manager_impl::segment_ids(logstor_group& group) {
    auto compaction_guard = co_await _compaction_mgr.disable_compaction(group);
    auto erase_units = co_await get_units(group.logstor_index().erase_semaphore(), 1);
    co_return co_await collect_segment_ids(group);
}

future<> segment_manager_impl::read_chunks(log_segment_id segment_id, noncopyable_function<future<>(const scanned_chunk&)> fn) {
    // A read of a segment is work in progress, as for a read of a record, so that stop() does not
    // close the files under it.
    auto segment_manager_holder = _async_gate.hold();
    // A reference on a free segment would free the segment again when it is released.
    if (get_segment_descriptor(segment_id).ref_count == 0) {
        throw std::runtime_error(fmt::format("Cannot read the chunks of {}, because it is free", segment_id));
    }
    auto segment_holder = make_segment_ref(segment_id);
    co_await for_each_chunk(segment_id, std::move(fn));
}

future<std::unique_ptr<record_stream_source>> segment_manager_impl::make_record_stream_source(logstor_group& group) {
    // This function takes the semaphore after the compaction of the group ends, so that it does not
    // delay the erases and the group removals of the index while it waits for that compaction.
    // It holds the semaphore until the source has a reference to each segment, because an erase
    // frees a segment that has no other reference.
    auto compaction_guard = co_await _compaction_mgr.disable_compaction(group);
    auto erase_units = co_await get_units(group.logstor_index().erase_semaphore(), 1);
    auto segment_ids = co_await collect_segment_ids(group, &segment_descriptor::has_live_records);
    if (segment_ids.empty()) {
        co_return nullptr;
    }
    // The source reads the segments in the order in which compaction selects them, so that the
    // segments that compaction selects first are the first that the source releases.
    segment_ids = co_await order_least_utilized_first(std::move(segment_ids));
    utils::chunked_vector<listed_segment> segments;
    segments.reserve(segment_ids.size());
    for (auto segment_id : segment_ids) {
        segments.push_back(make_listed_segment(segment_id));
        co_await coroutine::maybe_yield();
        co_await utils::get_local_injector().inject("logstor_make_record_source_after_segment", utils::wait_for_message(std::chrono::seconds{60}));
    }

    co_return std::make_unique<record_stream_source>(group.table_id(), group.logstor_index(), _column_mappings, std::move(segments),
            [this] (log_segment_id segment_id, noncopyable_function<future<>(const scanned_chunk&)> fn) {
                return read_chunks(segment_id, std::move(fn));
            },
            max_stream_chunk_size, _stream_stats);
}

future<utils::chunked_vector<log_segment_id>> segment_manager_impl::order_least_utilized_first(utils::chunked_vector<log_segment_id> segment_ids) {
    std::vector<utils::chunked_vector<log_segment_id>> buckets(segment_descriptor_hist_options.number_of_buckets());
    for (const auto segment_id : segment_ids) {
        buckets[segment_descriptor_hist_options.bucket_of(get_segment_descriptor(segment_id).free_space)].push_back(segment_id);
        co_await coroutine::maybe_yield();
    }
    utils::chunked_vector<log_segment_id> ordered;
    ordered.reserve(segment_ids.size());
    // A higher bucket holds more free space.
    for (const auto& bucket : buckets | std::views::reverse) {
        for (const auto segment_id : bucket) {
            ordered.push_back(segment_id);
            co_await coroutine::maybe_yield();
        }
    }
    co_return ordered;
}

future<std::unique_ptr<record_stream_sink>> segment_manager_impl::make_record_stream_sink(table_id table,
        utils::phased_barrier::operation table_stream) {
    // This function holds the gate before it allocates buffers, so that no sink is made while the
    // segment manager stops.
    auto segment_manager_holder = _async_gate.hold();
    // This function makes the sink before it allocates the buffers, so that a failure cannot destroy
    // a buffer that the sink does not own yet. The pool does not take back a buffer that is not
    // closed, and only the sink closes its buffers.
    auto sink = std::make_unique<record_stream_sink>(table, _catalog, _column_mappings,
            [this] (full_write_buffer& wb, logstor_group& group) {
                // The sink waits for a segment with no abort source, as normal writes and the
                // separator do. When the pool has no free segment, the sink waits until the pool
                // gets one or until a refill of the pool fails.
                // The stop of the group and the stop of the table wait for the sink in that time,
                // as they wait for a normal write.
                return write_full_segment(wb, group, write_source::streaming);
            },
            std::move(segment_manager_holder), std::move(table_stream), _stream_stats);
    // Nothing aborts the wait for the buffers at stop, because stop() waits at the gate for the
    // sinks, so a sink that waits for its buffers gets them when another sink ends.
    abort_source never_aborted;
    sink->set_buffers(co_await _stream_buffer_pool.allocate_many(record_stream_sink_buffers, never_aborted));
    co_return sink;
}

// segment_manager wrapper

segment_manager::segment_manager(segment_manager_config config, table_catalog& catalog)
    : _impl(std::make_unique<segment_manager_impl>(std::move(config), catalog))
{ }

segment_manager::~segment_manager() = default;

segment_manager_impl& segment_manager::get_impl() noexcept {
    return *_impl;
}

const segment_manager_impl& segment_manager::get_impl() const noexcept {
    return *_impl;
}

future<recovery_summary> segment_manager::do_recovery() {
    return _impl->do_recovery();
}

future<> segment_manager::rebuild_index_from_disk(index_resolver resolve) {
    return _impl->rebuild_index_from_disk(std::move(resolve));
}

future<> segment_manager::start() {
    return _impl->start();
}

void segment_manager::begin_stop() noexcept {
    _impl->begin_stop();
}

future<> segment_manager::stop() {
    return _impl->stop();
}

future<> segment_manager::write(mixed_write_buffer& wb) {
    return _impl->write(wb);
}

future<log_record> segment_manager::read(const index_read_guard&, record_location location) noexcept {
    return _impl->read(location);
}

column_mapping_registry& segment_manager::column_mappings() noexcept {
    return _impl->column_mappings();
}

const column_mapping_registry& segment_manager::column_mappings() const noexcept {
    return _impl->column_mappings();
}

void segment_manager::drop_table_state(table_id table) noexcept {
    _impl->drop_table_state(table);
}

compaction_manager& segment_manager::get_compaction_manager() noexcept {
    return _impl->get_compaction_manager();
}

const compaction_manager& segment_manager::get_compaction_manager() const noexcept {
    return _impl->get_compaction_manager();
}

uint64_t segment_manager::get_segment_size() const noexcept {
    return _impl->get_segment_size();
}

segment_sequence segment_manager::segment_seq(log_segment_id segment_id) const noexcept {
    return _impl->segment_seq(segment_id);
}

uint64_t segment_manager::live_padded_record_bytes() const noexcept {
    return _impl->live_padded_record_bytes();
}

uint64_t segment_manager::usable_capacity() const noexcept {
    return _impl->usable_capacity();
}

double segment_manager::space_utilization() const noexcept {
    return _impl->space_utilization();
}

shard_segment_totals& segment_manager::shard_segment_stats() noexcept {
    return _impl->shard_segment_stats();
}

const shard_segment_totals& segment_manager::shard_segment_stats() const noexcept {
    return _impl->shard_segment_stats();
}

sstring segment_manager::get_segment_file_path(log_segment_id segment_id) const {
    return _impl->get_segment_file_path(segment_id);
}

future<> segment_manager::erase(primary_index& index, dht::token_range range, erase_group_lister list_groups) {
    return _impl->erase(index, std::move(range), std::move(list_groups));
}

segment_manager_usage segment_manager::get_usage() const noexcept {
    return segment_manager_usage{
        .disk_usage = _impl->get_disk_usage(),
        .segment_bytes_in_use = _impl->get_segment_bytes_in_use(),
        .space_on_disk = _impl->get_space_on_disk(),
        .memory_usage = _impl->get_memory_usage(),
    };
}

future<> segment_manager::await_pending_writes() {
    return _impl->await_pending_writes();
}


future<utils::chunked_vector<log_segment_id>> segment_manager::segment_ids(logstor_group& group) {
    return _impl->segment_ids(group);
}

segment_ref segment_manager::make_segment_ref(log_segment_id segment_id) {
    return _impl->make_segment_ref(segment_id);
}

future<> segment_manager::read_chunks(log_segment_id segment_id, noncopyable_function<future<>(const scanned_chunk&)> fn) {
    return _impl->read_chunks(segment_id, std::move(fn));
}

future<std::unique_ptr<record_stream_source>> segment_manager::make_record_stream_source(logstor_group& group) {
    return _impl->make_record_stream_source(group);
}

future<std::unique_ptr<record_stream_sink>> segment_manager::make_record_stream_sink(table_id table,
        utils::phased_barrier::operation table_stream) {
    return _impl->make_record_stream_sink(table, std::move(table_stream));
}

separator_buffer::~separator_buffer() {
    if (held_segments.empty()) {
        return;
    }
    logstor_logger.error("Destroying a separator buffer that still holds {} segments,"
            " they will not be reclaimed", held_segments.size());
}

future<> separator_buffer::release() {
    // The release of a closed buffer must not allocate the exception, because a failure here would fail
    // a flush that already wrote its records.
    if (buf && !buf->is_closed()) {
        co_await abort_writes(std::make_exception_ptr(
                std::runtime_error("logstor separator buffer was released before its records were flushed")));
    }
    reset();
}

future<> separator_buffer::abort_writes(std::exception_ptr ex) noexcept {
    // The pool takes back only closed buffers, and closing waits for the writes the buffer holds, so
    // the abort fails them. A record that was never flushed is still on disk at the location the
    // index points to.
    return buf && !buf->is_closed() ? buf->abort_writes(std::move(ex)) : make_ready_future<>();
}

void separator_buffer::reset() noexcept {
    buf.reset();
    // A flush consumes the updates of its writes, so the ones that are left are of the writes that
    // the abort above failed. Consume them, so that they are not reported as ignored.
    for (auto& update : pending_updates) {
        (void)std::move(update).handle_exception([] (std::exception_ptr) {});
    }
    pending_updates.clear();
    held_segments.clear();
    min_seq_num.reset();
}

// logstor_group

void logstor_group::switch_active_separator_buffer() {
    if (!_separator_flush.available()) {
        on_fatal_internal_error(logstor_logger, "Attempted to switch active separator buffer while flush is in progress");
    }

    utils::get_local_injector().inject("logstor_fail_separator_flush_start", [] {
        throw std::bad_alloc();
    });
    promise<> flush_done;
    shared_future<> flush(flush_done.get_future());

    std::swap(_active_buffer, _flushing_buffer);
    ++_separator_generation;
    start_separator_flush().forward_to(std::move(flush_done));
    _separator_flush = std::move(flush);
}

future<> logstor_group::start_separator_flush() noexcept {
    return logstor_compaction_manager().flush_separator_buffer(_flushing_buffer, *this, _separator_hold_abort).then_wrapped([this] (future<> f) {
        // The records of a flush that a hold ended are still in the buffer, so a later flush call must
        // not report the failure of that flush. The abort request stays until the hold saw the end of
        // the flush.
        // The abort request alone does not show that the hold ended the flush, because the request can
        // come while a flush that a stop ended releases its buffer.
        const bool ended_by_hold = _separator_hold_abort.abort_requested() && !_flushing_buffer.empty();
        if (f.failed() && !_separator_flush_failure && !ended_by_hold) {
            _separator_flush_failure = f.get_exception();
            return make_exception_future<>(_separator_flush_failure);
        }
        return f;
    });
}

future<> logstor_group::wait_for_active_separator_buffer() {
    if (_active_buffer_allocation.available()) {
        // The shared future needs an allocation, which can fail, so it is made before the
        // allocation of the buffer starts. An allocation of a buffer that started with no shared
        // future would have no owner, so the next writer would start a second one.
        promise<> allocation_done;
        shared_future<> allocation(allocation_done.get_future());
        allocate_active_separator_buffer().forward_to(std::move(allocation_done));
        _active_buffer_allocation = std::move(allocation);
    }
    return _active_buffer_allocation.get_future();
}

future<> logstor_group::allocate_active_separator_buffer() {
    auto buf = co_await logstor_compaction_manager().allocate_separator_buffer();
    // Nothing may fail from here until the group keeps the buffer or closes it, because the pool
    // takes back only a closed buffer. So a failed wait of the injection does not fail this
    // function.
    (co_await coroutine::as_future(futurize_invoke([] {
        return utils::get_local_injector().inject("logstor_separator_buffer_allocated",
                utils::wait_for_message(std::chrono::seconds{60}));
    }))).ignore_ready_future();
    // The other writers of the group wait for this allocation and do not allocate a buffer.
    // A switch during the wait does not give the group a buffer, because the flushing buffer has no
    // pool buffer when no flush is in flight.
    if (_active_buffer.allocated()) {
        on_fatal_internal_error(logstor_logger, fmt::format(
                "The active separator buffer of table {} got a second pool buffer", table_id()));
    }
    if (_separator_enabled) {
        _active_buffer.buf = std::move(buf);
    } else {
        // The group closed during the wait, and the pool takes back only a closed buffer.
        co_await buf->close();
    }
}

template <log_record_writer_concept Writer>
future<> logstor_group::write_to_separator(const Writer& writer, segment_ref seg_ref, std::optional<segment_sequence> segment_seq_num, separator_index_update after_written) {
    // Fails the writes to the groups of the table that the parameter names, or to each group when
    // it names no table.
    co_await utils::get_local_injector().inject("logstor_fail_separator_write", [this] (auto& handler) -> future<> {
        const auto table = handler.template get<std::string_view>("table");
        if (!table || *table == fmt::to_string(table_id())) {
            throw std::bad_alloc();
        }
        return make_ready_future<>();
    });

    while (!_active_buffer.fits(writer)) {
        if (!_separator_enabled) {
            break;
        }

        if (!_active_buffer.allocated()) {
            co_await wait_for_active_separator_buffer();
            continue;
        }

        if (_active_buffer.empty()) {
            // The record does not fit a buffer that has nothing in it, so no flush can make room
            // for it and the loop would never end. The write path should bound a record by what a segment
            // of either kind takes.
            on_fatal_internal_error(logstor_logger, fmt::format(
                    "logstor separator record of size {} does not fit a separator buffer of {} bytes",
                    writer.record_size(), _active_buffer.buf->buffer_size()));
        }

        if (!_separator_flush.available()) {
            // This write waits only for room. A failure of the flush belongs to the records of the
            // flush, which stay in their kept segments.
            auto f = co_await coroutine::as_future(_separator_flush.get_future());
            f.ignore_ready_future();
            continue;
        }

        switch_active_separator_buffer();
    }

    // Checked after the loop, so that it also covers the group being closed while this was waiting for
    // a buffer or for a flush. Nothing flushes what a closed group buffers, so fail the write rather
    // than take a record that would never be written out: it stays where it already is, and the caller
    // keeps the segment holding it from being freed - see run_separator_fiber().
    if (!_separator_enabled) {
        throw std::runtime_error(fmt::format(
                "logstor separator write to a closed compaction group of table {}", table_id()));
    }

    _active_buffer.write(std::move(seg_ref), segment_seq_num, writer, std::move(after_written));
}

template future<> logstor_group::write_to_separator(const log_record_writer&, segment_ref, std::optional<segment_sequence>, separator_index_update);
template future<> logstor_group::write_to_separator(const log_record_bytes_writer&, segment_ref, std::optional<segment_sequence>, separator_index_update);

future<> logstor_group::flush_separator(std::optional<segment_sequence> seq_num) {
    // After close_separator() started, there is nothing to flush, because the close discards what
    // the buffers hold.
    auto calls_holder = _separator_flush_calls.try_hold();
    if (!calls_holder) {
        co_return;
    }

    auto should_flush = [seq_num] (separator_buffer& buf) {
        return !buf.empty() && (!seq_num || (buf.min_seq_num && buf.min_seq_num < *seq_num));
    };

    auto target_generation = _separator_generation;
    if (!should_flush(_active_buffer)) {
        // The call waits only for the flush in progress, if there is one.
        target_generation--;
    }

    while (target_generation >= _separator_generation) {
        if (!_separator_flush.available()) {
            auto f = co_await coroutine::as_future(_separator_flush.get_future());
            f.ignore_ready_future();
            continue;
        }

        switch_active_separator_buffer();
    }

    // A hold can end the flush of the records, and the hold or a new flush is then in flight, so the
    // call waits until nothing is in flight.
    while (target_generation == _separator_generation - 1 && !_separator_flush.available()) {
        auto f = co_await coroutine::as_future(_separator_flush.get_future());
        f.ignore_ready_future();
    }

    // This also reports the failure of a flush that the call did not wait for.
    if (_separator_flush_failure) {
        co_await coroutine::return_exception_ptr(_separator_flush_failure);
    }
}

future<logstor_group::separator_hold> logstor_group::hold_separator() {
    // Each allocation that can fail comes before the hold takes the place of the flush in flight, so
    // that a call that fails changes nothing.
    auto discarded = std::make_exception_ptr(std::runtime_error("logstor separator buffer was discarded"));
    promise<> end;
    auto flush = std::exchange(_separator_flush, shared_future<>(end.get_future()));
    separator_hold hold(*this, std::move(end), std::move(discarded));

    _separator_hold_abort.request_abort();
    auto flush_result = co_await coroutine::as_future(flush.get_future());
    flush_result.ignore_ready_future();
    _separator_hold_abort = abort_source();
    co_return hold;
}

logstor_group::separator_hold::~separator_hold() {
    if (!_group) {
        return;
    }
    if (_group->_flushing_buffer.empty()) {
        _end.set_value();
        return;
    }
    // The hold ended the flush of this buffer. The new flush takes the place of the hold in
    // `_separator_flush` with no gap, so a flush_separator() call that waits for the records waits
    // for the new flush too.
    _group->start_separator_flush().forward_to(std::move(_end));
}

future<separator_source_segments> logstor_group::separator_hold::discard() {
    // No step here makes an allocation that can fail. A failure would destroy a write buffer that is
    // not closed, which the pool cannot take back, and would drop records that the group could still
    // flush.
    auto& group = *std::exchange(_group, nullptr);
    std::array<separator_buffer, 2> buffers{std::exchange(group._active_buffer, {}), std::exchange(group._flushing_buffer, {})};
    separator_source_segments source_segments;
    for (size_t i = 0; i < buffers.size(); ++i) {
        co_await buffers[i].abort_writes(_discarded);
        source_segments[i] = std::exchange(buffers[i].held_segments, {});
        buffers[i].reset();
    }
    _end.set_value();
    co_return source_segments;
}

future<> logstor_group::close_separator() {
    // Clear the flag before the first wait, so that a separator write that waits for the pool or
    // for a flush fails when it resumes, and does not put a record into a buffer that goes back to
    // the pool.
    _separator_enabled = false;

    co_await _separator_flush_calls.close();

    // A flush in progress owns the buffer it is writing out, and releases it when it is done, so let
    // it finish rather than pulling the buffer out from under it.
    if (!_separator_flush.available()) {
        auto f = co_await coroutine::as_future(_separator_flush.get_future());
        f.ignore_ready_future();
    }
    // The cleared flag and the closed gate stop each switch of the buffers, so no flush can start
    // during the wait above.
    if (!_separator_flush.available()) {
        on_internal_error(logstor_logger, fmt::format(
                "A separator flush of table {} started while its compaction group closes", table_id()));
    }

    for (auto* buf : std::array{&_active_buffer, &_flushing_buffer}) {
        if (!buf->empty()) {
            logstor_logger.warn("Releasing a separator buffer of table {} with {} bytes of unflushed records from {} segments,"
                    " the segments will not be reclaimed", table_id(), buf->record_bytes(), buf->held_segments.size());
        }
        co_await buf->release();
    }
}

}

template<>
size_t hist_key<replica::logstor::segment_descriptor>(const replica::logstor::segment_descriptor& desc) {
    return desc.free_space;
}
