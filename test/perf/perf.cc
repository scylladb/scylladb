/*
 * Copyright (C) 2021-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "perf.hh"
#include <seastar/core/reactor.hh>
#include <seastar/core/map_reduce.hh>
#include <seastar/core/memory.hh>
#include <seastar/core/smp.hh>
#include <ranges>
#include "seastarx.hh"
#include "reader_concurrency_semaphore.hh"
#include "schema/schema.hh"
#include "utils/logalloc.hh"
#include "release.hh"
#include <algorithm>
#include <boost/algorithm/string.hpp>
#include <cmath>
#include <fstream>
#include <stdexcept>
#include <string_view>
#include <rapidjson/prettywriter.h>
#include "tracing/trace_state.hh"


uint64_t perf_mallocs() {
    return memory::stats().mallocs();
}

uint64_t perf_logallocs() {
    return logalloc::shard_tracker().statistics().num_allocations;
}

uint64_t perf_tasks_processed() {
    return engine().get_sched_stats().tasks_processed;
}

uint64_t perf_reactor_polls() {
    return engine().polls();
}

void scheduling_latency_measurer::schedule_tick() {
    seastar::schedule(make_task(default_scheduling_group(), [self = weak_from_this()] () mutable {
        if (self) {
            self->tick();
        }
    }));
}

auto fmt::formatter<scheduling_latency_measurer>::format(const scheduling_latency_measurer& slm, fmt::format_context& ctx) const
        -> decltype(ctx.out()) {
    auto to_ms = [] (int64_t nanos) {
        return float(nanos) / 1e6;
    };
    return fmt::format_to(ctx.out(), "{{count: {}, "
                         //"min: {:.6f} [ms], "
                         //"50%: {:.6f} [ms], "
                         //"90%: {:.6f} [ms], "
                         "99%: {:.6f} [ms], "
                         "max: {:.6f} [ms]}}",
        slm.histogram().count(),
        //to_ms(slm.min().count()),
        //to_ms(slm.histogram().percentile(0.5)),
        //to_ms(slm.histogram().percentile(0.9)),
        to_ms(slm.histogram().percentile(0.99)),
        to_ms(slm.max().count()));
}

auto fmt::formatter<perf_result>::format(const perf_result& result, fmt::format_context& ctx) const
        -> decltype(ctx.out()) {
    return fmt::format_to(ctx.out(), "{:.2f} tps ({:5.1f} allocs/op, {:5.1f} logallocs/op, {:5.1f} tasks/op, {:5.1f} polls/op, {:7.0f} insns/op, {:7.0f} cycles/op, {:8} errors)",
            result.throughput, result.mallocs_per_op, result.logallocs_per_op, result.tasks_per_op, result.polls_per_op, result.instructions_per_op, result.cpu_cycles_per_op, result.errors);
}

aggregated_perf_results::aggregated_perf_results(std::vector<perf_result>& results) {
    if (results.empty()) {
        throw std::invalid_argument("no measurement iterations to aggregate");
    }
    stats["throughput"] = calculate_stats(results, std::mem_fn(&perf_result::throughput));
    median_by_throughput = results[results.size() / 2];
    stats["instructions_per_op"] = calculate_stats(results, std::mem_fn(&perf_result::instructions_per_op));
    stats["cpu_cycles_per_op"] = calculate_stats(results, std::mem_fn(&perf_result::cpu_cycles_per_op));
}

aggregated_perf_results::stats_t aggregated_perf_results::calculate_stats(std::vector<perf_result>& results, std::function<double(const perf_result&)> get_stat) const {
    stats_t ret;
    std::sort(results.begin(), results.end(), [&] (const perf_result& a, const perf_result& b) {
        return get_stat(a) < get_stat(b);
    });
    ret.min = get_stat(results[0]);
    ret.median = get_stat(results[results.size() / 2]);
    ret.max = get_stat(results[results.size() - 1]);

    ret.mean = 0;
    for (const auto& pr : results) {
        ret.mean += get_stat(pr);
    }
    ret.mean /= results.size();
    double var = 0;
    std::vector<double> abs_deviations;
    abs_deviations.reserve(results.size());
    for (const auto& pr : results) {
        auto stat = get_stat(pr);
        auto deviation_from_mean = stat - ret.mean;
        var += deviation_from_mean * deviation_from_mean;
        auto deviation_from_median = stat - ret.median;
        abs_deviations.emplace_back(std::abs(deviation_from_median));
    }
    // Since the results are samples of the total population
    // devide the sum of squared deviations by (n - 1) rather than by n
    ret.stdev = std::sqrt(results.size() > 1 ? var / (results.size() - 1) : var);

    std::sort(abs_deviations.begin(), abs_deviations.end());
    ret.median_absolute_deviation = abs_deviations[abs_deviations.size() / 2];

    return ret;
}

std::ostream&
operator<<(std::ostream& os, const aggregated_perf_results& result) {
    for (const auto& s : {"throughput", "instructions_per_op", "cpu_cycles_per_op"}) {
        auto& t = result.stats.at(s);
        fmt::print(os, "{}:\n\tmean=   {:.2f} standard-deviation={:.2f}\n\tmedian= {:.2f} median-absolute-deviation={:.2f}\n\tmaximum={:.2f} minimum={:.2f}\n",
                s, t.mean, t.stdev, t.median, t.median_absolute_deviation, t.max, t.min);
    }
    return os;
}

aio_writes_result_mixin::aio_writes_result_mixin()
    : aio_writes(engine().get_io_stats().aio_writes)
    , aio_write_bytes(engine().get_io_stats().aio_write_bytes)
{}

void aio_writes_result_mixin::update(aio_writes_result_mixin& result, const executor_shard_stats& stats) {
    result.aio_writes = (engine().get_io_stats().aio_writes - result.aio_writes) / stats.invocations;
    result.aio_write_bytes = (engine().get_io_stats().aio_write_bytes - result.aio_write_bytes) / stats.invocations;
}

auto fmt::formatter<perf_result_with_aio_writes>::format(const perf_result_with_aio_writes& result, fmt::format_context& ctx) const
        -> decltype(ctx.out()) {
    return fmt::format_to(ctx.out(), "{:.2f} tps ({:5.1f} allocs/op, {:5.1f} logallocs/op, {:5.1f} tasks/op, {:5.1f} polls/op, {:7.0f} insns/op, {:7.0f} cycles/op, {:8} errors, {:7.2f} bytes/op, {:5.1f} writes/op)",
            result.throughput, result.mallocs_per_op, result.logallocs_per_op, result.tasks_per_op, result.polls_per_op, result.instructions_per_op, result.cpu_cycles_per_op, result.errors, result.aio_write_bytes, result.aio_writes);
}

io_counters io_counters::sample() {
    auto shards = std::views::iota(0u, this_smp_shard_count());
    return map_reduce(shards.begin(), shards.end(), [] (unsigned shard) {
        return smp::submit_to(shard, [] {
            const auto& stats = engine().get_io_stats();
            return io_counters{
                .reads = stats.aio_reads,
                .read_bytes = stats.aio_read_bytes,
                .writes = stats.aio_writes,
                .write_bytes = stats.aio_write_bytes,
            };
        });
    }, io_counters{}, [] (io_counters a, io_counters b) {
        return io_counters{
            .reads = a.reads + b.reads,
            .read_bytes = a.read_bytes + b.read_bytes,
            .writes = a.writes + b.writes,
            .write_bytes = a.write_bytes + b.write_bytes,
        };
    }).get();
}

io_counters io_counters::operator-(const io_counters& other) const noexcept {
    return io_counters{
        .reads = reads - other.reads,
        .read_bytes = read_bytes - other.read_bytes,
        .writes = writes - other.writes,
        .write_bytes = write_bytes - other.write_bytes,
    };
}

void io_counters_updater::operator()(io_result_mixin& result, const executor_shard_stats& stats) {
    auto sample = io_counters::sample();
    auto done = sample - _last;
    _last = sample;
    result.reads = double(done.reads) / stats.invocations;
    result.read_bytes = double(done.read_bytes) / stats.invocations;
    result.writes = double(done.writes) / stats.invocations;
    result.write_bytes = double(done.write_bytes) / stats.invocations;
}

auto fmt::formatter<perf_result_with_io>::format(const perf_result_with_io& result, fmt::format_context& ctx) const
        -> decltype(ctx.out()) {
    return fmt::format_to(ctx.out(), "{:.2f} tps ({:5.1f} allocs/op, {:5.1f} logallocs/op, {:5.1f} tasks/op, {:5.1f} polls/op, {:7.0f} insns/op, {:7.0f} cycles/op, {:8} errors,"
            " {:5.2f} reads/op, {:8.0f} read bytes/op, {:5.2f} writes/op, {:8.0f} write bytes/op)",
            result.throughput, result.mallocs_per_op, result.logallocs_per_op, result.tasks_per_op, result.polls_per_op, result.instructions_per_op, result.cpu_cycles_per_op, result.errors,
            result.reads, result.read_bytes, result.writes, result.write_bytes);
}

namespace perf {

reader_concurrency_semaphore_wrapper::reader_concurrency_semaphore_wrapper(sstring name)
    : _semaphore(std::make_unique<reader_concurrency_semaphore>(reader_concurrency_semaphore::no_limits{}, std::move(name),
                reader_concurrency_semaphore::register_metrics::no))
{
}

reader_concurrency_semaphore_wrapper::~reader_concurrency_semaphore_wrapper() {
    (void)_semaphore->stop().finally([sem = std::move(_semaphore)] { });
}

reader_permit reader_concurrency_semaphore_wrapper::make_permit() {
    return _semaphore->make_tracking_only_permit(nullptr, "perf", db::no_timeout, {});
}

std::tuple<int, char**> cut_arg(int ac, char** av, std::string name, int num_args) {
    for (int i = 1 ; i < ac - 1; i++) {
        if (std::string(av[i]) == name) {
            std::shift_left(av + i, av + ac, num_args);
            ac -= num_args;
            break;
        }
    }
    return std::make_tuple(ac, av);
}

void write_json_result(const std::string& filename, const aggregated_perf_results& agg, const Json::Value& params, const std::string& test_type,
        const Json::Value& extra_stats) {
    Json::Value results;

    results["parameters"] = params;

    Json::Value stats;
    auto med = agg.median_by_throughput;
    stats["median tps"] = med.throughput;
    stats["allocs_per_op"] = med.mallocs_per_op;
    stats["logallocs_per_op"] = med.logallocs_per_op;
    stats["tasks_per_op"] = med.tasks_per_op;
    stats["polls_per_op"] = med.polls_per_op;
    stats["instructions_per_op"] = med.instructions_per_op;
    stats["cpu_cycles_per_op"] = med.cpu_cycles_per_op;
    const auto& tps = agg.stats.at("throughput");
    stats["mad tps"] = tps.median_absolute_deviation;
    stats["max tps"] = tps.max;
    stats["min tps"] = tps.min;
    // The spread of a counter over the iterations, so that the difference between two runs can be
    // compared with the noise within one.
    auto write_spread = [&] (const std::string& name) {
        const auto& s = agg.stats.at(name);
        stats["median " + name] = s.median;
        stats["mad " + name] = s.median_absolute_deviation;
        stats["min " + name] = s.min;
        stats["max " + name] = s.max;
    };
    write_spread("instructions_per_op");
    write_spread("cpu_cycles_per_op");
    for (const auto& name : extra_stats.getMemberNames()) {
        stats[name] = extra_stats[name];
    }
    results["stats"] = std::move(stats);

    results["test_properties"]["type"] = test_type;

    // <version>-<release>
    auto version_components = std::vector<std::string>{};
    auto sver = scylla_version();
    boost::algorithm::split(version_components, sver, boost::is_any_of("-"));

    Json::Value version;
    if (version_components.size() >= 2) {
        // <scylla-build>.<date>.<git-hash>
        auto release_components = std::vector<std::string>{};
        boost::algorithm::split(release_components, version_components[1], boost::is_any_of("."));

        if (release_components.size() >= 3) {
            version["commit_id"] = release_components[2];
            version["date"] = release_components[1];
        }
        version["version"] = version_components[0];
    } else {
        version["version"] = sver;
    }

    auto current_time = std::time(nullptr);
    char time_str[100];
    ::tm time_buf;
    std::strftime(time_str, sizeof(time_str), "%Y-%m-%d %H:%M:%S", ::localtime_r(&current_time, &time_buf));
    version["run_date_time"] = time_str;

    results["versions"]["scylla-server"] = std::move(version);

    auto out = std::ofstream(filename);
    out << results;
}

void write_json_result(const std::string& filename, const aggregated_perf_results& agg, const rjson::value& params, const std::string& test_type,
        const rjson::value& extra_stats) {
    rjson::value results = rjson::empty_object();

    rjson::add(results, "parameters", rjson::copy(params));

    rjson::value stats = rjson::empty_object();
    auto med = agg.median_by_throughput;
    rjson::add(stats, "median tps", med.throughput);
    rjson::add(stats, "allocs_per_op", med.mallocs_per_op);
    rjson::add(stats, "logallocs_per_op", med.logallocs_per_op);
    rjson::add(stats, "tasks_per_op", med.tasks_per_op);
    rjson::add(stats, "polls_per_op", med.polls_per_op);
    rjson::add(stats, "instructions_per_op", med.instructions_per_op);
    rjson::add(stats, "cpu_cycles_per_op", med.cpu_cycles_per_op);
    const auto& tps = agg.stats.at("throughput");
    rjson::add(stats, "mad tps", tps.median_absolute_deviation);
    rjson::add(stats, "max tps", tps.max);
    rjson::add(stats, "min tps", tps.min);
    // The spread of a counter over the iterations, so that the difference between two runs can be
    // compared with the noise within one.
    auto write_spread = [&] (const std::string& name) {
        const auto& s = agg.stats.at(name);
        rjson::add_with_string_name(stats, "median " + name, rjson::value(s.median));
        rjson::add_with_string_name(stats, "mad " + name, rjson::value(s.median_absolute_deviation));
        rjson::add_with_string_name(stats, "min " + name, rjson::value(s.min));
        rjson::add_with_string_name(stats, "max " + name, rjson::value(s.max));
    };
    write_spread("instructions_per_op");
    write_spread("cpu_cycles_per_op");
    for (const auto& [name, value] : extra_stats.GetObject()) {
        rjson::replace_with_string_name(stats, rjson::to_string_view(name), rjson::copy(value));
    }
    rjson::add(results, "stats", std::move(stats));

    rjson::value test_properties = rjson::empty_object();
    rjson::add(test_properties, "type", test_type);
    rjson::add(results, "test_properties", std::move(test_properties));

    // <version>-<release>
    auto version_components = std::vector<std::string>{};
    auto sver = scylla_version();
    boost::algorithm::split(version_components, sver, boost::is_any_of("-"));

    rjson::value version = rjson::empty_object();
    if (version_components.size() >= 2) {
        // <scylla-build>.<date>.<git-hash>
        auto release_components = std::vector<std::string>{};
        boost::algorithm::split(release_components, version_components[1], boost::is_any_of("."));

        if (release_components.size() >= 3) {
            rjson::add(version, "commit_id", release_components[2]);
            rjson::add(version, "date", release_components[1]);
        }
        rjson::add(version, "version", version_components[0]);
    } else {
        rjson::add(version, "version", sver);
    }

    auto current_time = std::time(nullptr);
    char time_str[100];
    ::tm time_buf;
    std::strftime(time_str, sizeof(time_str), "%Y-%m-%d %H:%M:%S", ::localtime_r(&current_time, &time_buf));
    rjson::add(version, "run_date_time", rjson::from_string(time_str));

    rjson::value versions = rjson::empty_object();
    rjson::add(versions, "scylla-server", std::move(version));
    rjson::add(results, "versions", std::move(versions));

    auto out = std::ofstream(filename);
    out << pretty_print_json(results);
}

namespace {

// JSON has no NaN and no infinity, and rapidjson refuses to write them. They are written as
// jsoncpp wrote them, which is what the readers of the result files have been getting: NaN as
// null, and infinity as a number too large for a double, which parsers read back as infinity.
class pretty_writer : public rapidjson::PrettyWriter<rjson::string_buffer, rjson::encoding, rjson::encoding, rjson::allocator> {
public:
    using PrettyWriter::PrettyWriter;

    // Hides PrettyWriter::Double(), which is not virtual. Accept() calls this
    // one because write_sorted() takes a pretty_writer&.
    bool Double(double d) {
        if (std::isnan(d)) {
            return Null();
        }
        if (std::isinf(d)) {
            const std::string_view number = d > 0 ? "1e+9999" : "-1e+9999";
            return RawValue(number.data(), number.size(), rapidjson::kNumberType);
        }
        return PrettyWriter::Double(d);
    }
};

// Writes the value with the members of every object sorted by name, which is the order jsoncpp
// kept them in, so that the result files do not depend on the order the members were added in.
void write_sorted(const rjson::value& value, pretty_writer& writer) {
    if (value.IsObject()) {
        std::vector<const rjson::value::Member*> members;
        members.reserve(value.MemberCount());
        for (const auto& member : value.GetObject()) {
            members.push_back(&member);
        }
        std::ranges::sort(members, {}, [] (const rjson::value::Member* member) { return rjson::to_string_view(member->name); });
        writer.StartObject();
        for (const auto* member : members) {
            const auto name = rjson::to_string_view(member->name);
            writer.Key(name.data(), name.size());
            write_sorted(member->value, writer);
        }
        writer.EndObject(members.size());
    } else if (value.IsArray()) {
        writer.StartArray();
        for (const auto& element : value.GetArray()) {
            write_sorted(element, writer);
        }
        writer.EndArray(value.Size());
    } else {
        value.Accept(writer);
    }
}

}

std::string pretty_print_json(const rjson::value& value) {
    rjson::string_buffer buffer;
    pretty_writer writer(buffer);
    writer.SetIndent(' ', 2);
    write_sorted(value, writer);
    return std::string(buffer.GetString(), buffer.GetSize());
}

future<> run_standalone(std::function<void(sharded<abort_source>*)> fun) {
    auto as = make_shared<sharded<abort_source>>();
    co_await as->start();

    auto stop_handler = [as] {
        as->invoke_on_all(&abort_source::request_abort).get();
    };

    seastar::handle_signal(SIGINT, stop_handler);
    seastar::handle_signal(SIGTERM, stop_handler);

    std::exception_ptr ex;
    try {
        co_await seastar::async([fun = std::move(fun), as_ptr = as.get()] {
             fun(as_ptr);
        });
    } catch (...) {
        ex = std::current_exception();
    }
    co_await as->stop();
    if (ex) {
        std::rethrow_exception(ex);
    }
}

} // namespace perf
