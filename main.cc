/*
 * Copyright (C) 2014-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <algorithm>
#include <exception>
#include <functional>
#include <string_view>
#include <unordered_map>
#include <vector>
#include <ranges>
#include <fmt/ranges.h>

#include <gnutls/pkcs11.h>

#include <seastar/util/closeable.hh>
#include <seastar/core/abort_source.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/sstring.hh>
#include "clocks-impl.hh"
#include "db/view/view_building_worker.hh"
#include "exceptions/exceptions.hh"
#include "gms/inet_address.hh"
#include "auth/allow_all_authenticator.hh"
#include "auth/allow_all_authorizer.hh"
#include <seastar/core/future.hh>
#include <seastar/core/signal.hh>
#include <seastar/core/timer.hh>
#include "locator/host_id.hh"
#include "service/client_routes.hh"
#include "service/client_state.hh"
#include "service/qos/raft_service_level_distributed_data_accessor.hh"
#include "db/view/view_building_state.hh"
#include "tasks/task_manager.hh"
#include "types/types.hh"
#include "utils/assert.hh"
#include "utils/build_id.hh"
#include "utils/only_on_shard0.hh"
#include "utils/UUID_gen.hh"
#include "supervisor.hh"
#include "timeout_config.hh"
#include "replica/database.hh"
#include "replica/tablets.hh"
#include <seastar/core/reactor.hh>
#include <seastar/core/app-template.hh>
#include <seastar/core/sharded.hh>
#include "transport/server.hh"
#include <seastar/http/httpd.hh>
#include "api/api_init.hh"
#include "db/config.hh"
#include "db/extensions.hh"
#include "service/storage_service.hh"
#include "service/migration_manager.hh"
#include "service/tablet_allocator.hh"
#include "service/load_meter.hh"
#include "service/view_update_backlog_broker.hh"
#include "service/qos/service_level_controller.hh"
#include "streaming/stream_session.hh"
#include "db/cluster_config_db_config_bridge.hh"
#include "compaction/cluster_config_listener.hh"
#include "replica/logstor/cluster_config_listener.hh"
#include "db/cluster_config_manager.hh"
#include "db/initial_cluster_config.hh"
#include "db/cluster_config_registry.hh"
#include "db/system_keyspace.hh"
#include "gms/gossiper.hh"
#include "db/system_distributed_keyspace.hh"
#include "db/batchlog_manager.hh"
#include "db/commitlog/commitlog.hh"
#include "db/hints/manager.hh"
#include "db/commitlog/commitlog_replayer.hh"
#include "db/pitr/archiver.hh"
#include "db/pitr/base_scheduler.hh"
#include "db/pitr/history_uploader.hh"
#include "db/pitr/replay.hh"
#include "db/pitr/restore.hh"
#include "db/view/view_builder.hh"
#include "utils/error_injection.hh"
#include "utils/runtime.hh"
#include "utils/log.hh"
#include "utils/directories.hh"
#include "debug.hh"
#include "auth/common.hh"
#include "auth/config.hh"
#include "init.hh"
#include "release.hh"
#include "repair/repair.hh"
#include "repair/row_level.hh"
#include "vector_search/vector_store_client.hh"
#include <cstdio>
#include <seastar/core/file.hh>
#include <stdexcept>
#include <unistd.h>
#include <sys/time.h>
#include <sys/resource.h>
#include <sys/prctl.h>
#include "tracing/tracing.hh"
#include "audit/audit.hh"
#include <seastar/core/prometheus.hh>
#include "message/messaging_service.hh"
#include "db/snapshot-ctl.hh"
#include "cql3/query_processor.hh"
#include <seastar/net/dns.hh>
#include <seastar/core/io_queue.hh>
#include <seastar/core/abort_on_ebadf.hh>
#include <csignal>

#include "db/view/view_update_generator.hh"
#include "service/cache_hitrate_calculator.hh"
#include "compaction/compaction_manager.hh"
#include "sstables/sstables.hh"
#include "sstables/exceptions.hh"
#include "gms/feature_service.hh"
#include "replica/distributed_loader.hh"
#include "sstables_loader.hh"
#include "cql3/cql_config.hh"
#include "transport/controller.hh"
#include "service/memory_limiter.hh"
#include "service/endpoint_lifecycle_subscriber.hh"
#include "db/schema_tables.hh"

#include "cdc/log.hh"
#include "cdc/generation_service.hh"
#include "cdc/cdc_partitioner.hh"
#include "service/storage_proxy.hh"
#include "service/mapreduce_service.hh"
#include "alternator/controller.hh"
#include "alternator/ttl.hh"
#include "tools/entry_point.hh"
#include "test/perf/entry_point.hh"
#include "lang/manager.hh"
#include "sstables/sstables_manager.hh"
#include "db/virtual_tables.hh"

#include "service/strong_consistency/groups_manager.hh"
#include "service/strong_consistency/raft_groups_storage.hh"
#include "service/strong_consistency/raft_resize_tracker.hh"
#include "service/strong_consistency/raft_commitlog.hh"
#include "service/strong_consistency/coordinator.hh"
#include "service/raft/raft_group_registry.hh"
#include "service/raft/raft_group0_client.hh"
#include "service/raft/raft_group0.hh"
#include "service/paxos/paxos_state.hh"
#include "gms/gossip_address_map.hh"
#include "utils/alien_worker.hh"
#include "message/advanced_rpc_compressor.hh"
#include "message/shared_dict.hh"
#include "message/dictionary_service.hh"
#include "sstable_dict_autotrainer.hh"
#include "sstables/dictionary_service.hh"
#include "utils/disk_space_monitor.hh"
#include "auth/cache.hh"
#include "utils/labels.hh"
#include "tools/utils.hh"
#include "schema/compression_initializer.hh"
#include "schema/speculative_retry_initializer.hh"


namespace fs = std::filesystem;
#include <seastar/core/metrics_api.hh>
#include <seastar/core/relabel_config.hh>

seastar::metrics::metric_groups app_metrics;

using namespace std::chrono_literals;

namespace bpo = boost::program_options;

logging::logger diaglog("diagnostics");
extern seastar::logger dsmlog;

// Must live in a seastar::thread
class stop_signal {
    bool _ready = false;
    bool _caught = false;
    condition_variable _cond;
    sharded<abort_source> _abort_sources;
    future<> _broadcasts_to_abort_sources_done = make_ready_future<>();
private:
    void signaled() {
        if (_caught) {
            return;
        }
        _caught = true;
        _cond.broadcast();
        if (_ready) {
            broadcast();
        }
    }
    void broadcast() {
        _broadcasts_to_abort_sources_done = _broadcasts_to_abort_sources_done.then([this] {
            return _abort_sources.invoke_on_all(&abort_source::request_abort);
        });
    }
public:
    stop_signal() {
        _abort_sources.start().get();
        handle_signal(SIGINT, [this] { signaled(); });
        handle_signal(SIGTERM, [this] { signaled(); });
    }
    ~stop_signal() {
        // There's no way to unregister a handler yet, so register a no-op handler instead.
        handle_signal(SIGINT, [] {});
        handle_signal(SIGTERM, [] {});
        _broadcasts_to_abort_sources_done.get();
        _abort_sources.stop().get();
    }
    void ready(bool state = true) {
        _ready = state;
        check();
    }
    void check() {
        if (_caught) {
            broadcast();
            throw abort_requested_exception{};
        }
    }
    future<> wait() {
        return _cond.wait([this] { return _caught; });
    }
    bool stopping() const {
        return _caught;
    }
    abort_source& as_local_abort_source() { return _abort_sources.local(); }
    sharded<abort_source>& as_sharded_abort_source() { return _abort_sources; }
};

// Options whose default is "no protection", so an unusable value must not fall back to it.
static const std::unordered_map<sstring, std::string_view> security_options = {
        {"authenticator", "the name of an authenticator"},
        {"authorizer", "the name of an authorizer"},
        {"alternator_enforce_authorization", "true or false"},
        {"system_info_encryption", "a map in which every key has a single value"},
        {"user_info_encryption", "a map in which every key has a single value"},
        {"server_encryption_options", "a map in which every key has a single value"},
        {"client_encryption_options", "a map in which every key has a single value"},
        {"alternator_encryption_options", "a map in which every key has a single value"},
};

enum class config_read { startup, reload };

static future<>
read_config(bpo::variables_map& opts, db::config& cfg, config_read reason) {
    sstring file;

    if (opts.contains("options-file")) {
        file = opts["options-file"].as<sstring>();
    } else {
        file = db::config::get_conf_sub("scylla.yaml").string();
    }
    try {
        co_await check_direct_io_support(file);
        co_await cfg.read_from_file(file, [reason](auto & opt, auto & msg, auto status) {
            // A reload keeps the value the node already runs with, so it only logs.
            if (auto it = security_options.find(opt); reason == config_read::startup && it != security_options.end()) {
                throw std::invalid_argument(fmt::format("Refusing to start with an invalid {}, which must be {}: {}", opt, it->second, msg));
            }
            auto level = log_level::warn;
            if (auto value = status.value_or(db::config::value_status::Invalid);
                value != db::config::value_status::Invalid && value != db::config::value_status::Deprecated) {
                level = log_level::error;
            }
            startlog.log(level, "{} : {}", msg, opt);
        });
    } catch (...) {
        auto ep = std::current_exception();
        startlog.error("Could not read configuration file {}: {}", file, ep);
        std::rethrow_exception(ep);
    }
}

static void
self_heal_service_levels_version(db::system_keyspace& sys_ks, cql3::query_processor& qp, service::raft_group0_client& group0_client,
        gms::gossiper& gossiper, abort_source& as) {
    static constexpr unsigned max_attempts = 10;
    static constexpr auto group0_retry_interval = 1s;
    static constexpr auto replicas_alive_timeout = 15min;
    // join_cluster() has completed, so normal token owners remain stable for the rest of startup.
    auto nodes = qp.db().real_database().get_token_metadata().get_normal_token_owners() | std::ranges::to<std::vector<locator::host_id>>();

    if (std::ranges::any_of(nodes, [&gossiper](locator::host_id& id){return !gossiper.is_alive(id); })) {
        startlog.info("Cannot self-heal service levels version because not all replicas are alive, waiting for nodes to be alive {}", nodes);

        try {
            gossiper.wait_alive(nodes, replicas_alive_timeout).get();
        } catch (std::runtime_error& e){
            startlog.info("Timeout while waiting for all nodes to become alive {}", e.what());
            std::throw_with_nested(std::runtime_error(fmt::format("Cannot self-heal service levels version because not all replicas are alive after {} minutes",
                replicas_alive_timeout.count())));
        }
    }

    startlog.info("All nodes are alive continuing with service level self healing");

    for (unsigned attempt = 1; attempt <= max_attempts; ++attempt) {
        try {
            auto guard = group0_client.start_operation(as).get();
            auto service_levels_version = sys_ks.get_service_levels_version().get();
            service::release_guard(std::move(guard));
            if (service_levels_version && *service_levels_version == 2) {
                startlog.info("Service levels version marker was already self-healed to v2.");
                return;
            }

            qos::service_level_controller::migrate_to_v2(nodes.size(),sys_ks, qp, group0_client, as).get();
            group0_client.send_group0_read_barrier_to_live_members().get();
            startlog.info("Self-healed service levels version marker to v2.");
            return;
        } catch (...) {
            if (attempt == max_attempts) {
                std::throw_with_nested(std::runtime_error(fmt::format("Cannot self-heal service levels version after {} attempts", max_attempts)));
            }

            startlog.info("Concurrent group0 operation while self-healing service levels version marker, retrying ({}/{}) in {} second(s).",
                    attempt, max_attempts, group0_retry_interval.count());

            sleep_abortable(group0_retry_interval, as).get();
        }
    }
}

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
static future<>
enable_initial_error_injections(const db::config& cfg) {
    return smp::invoke_on_all([&cfg] {
        auto& injector = utils::get_local_injector();
        for (const auto& inj : cfg.error_injections_at_startup()) {
            injector.enable(inj.name, inj.one_shot, inj.parameters);
        }
    });
}
#endif

// Handles SIGHUP, using it to trigger re-reading of the configuration file. Should
// only be constructed on shard 0.
class sighup_handler {
    bpo::variables_map& _opts;
    db::config& _cfg;
    condition_variable _cond;
    bool _pending = false; // if asked to reread while already reading
    bool _stopping = false;
    future<> _done = do_work();  // Launch main work loop, capture completion future
public:
    // Installs the signal handler. Must call stop() (and wait for it) before destruction.
    sighup_handler(bpo::variables_map& opts, db::config& cfg) : _opts(opts), _cfg(cfg) {
        startlog.info("installing SIGHUP handler");
        handle_signal(SIGHUP, [this] { reread_config(); });
    }
private:
    void reread_config() {
        if (_stopping) {
            return;
        }
        _pending = true;
        _cond.broadcast();
    }
    // Main work loop. Waits for either _stopping or _pending to be raised, and
    // re-reads the configuration file if _pending. We use a repeat loop here to
    // avoid having multiple reads of the configuration file happening in parallel
    // (this can cause an older read to overwrite the results of a younger read).
    future<> do_work() {
        return repeat([this] {
            return _cond.wait([this] { return _pending || _stopping; }).then([this] {
                return async([this] {
                    if (_stopping) {
                        return stop_iteration::yes;
                    } else if (_pending) {
                        _pending = false;
                        try {
                            startlog.info("re-reading configuration file");
                            auto lock = _cfg.lock_for_config_update().get();
                            read_config(_opts, _cfg, config_read::reload).get();
                            _cfg.broadcast_to_all_shards().get();
                            startlog.info("completed re-reading configuration file");
                        } catch (...) {
                            startlog.error("failed to re-read configuration file: {:t}", std::current_exception());
                        }
                    }
                    return stop_iteration::no;
                });
            });
        });
    }
public:
    // Signals the main work loop to stop, and waits for it (and any in-progress work)
    // to complete. After this is waited for, the object can be destroyed.
    future<> stop() {
        // No way to unregister yet
        handle_signal(SIGHUP, [] {});
        _pending = false;
        _stopping = true;
        _cond.broadcast();
        return std::move(_done);
    }
};

class sigquit_handler {
    bool _stopping = false;
    bool _pending = false;
    condition_variable _cond;
    future<> _done;

    sharded<replica::database>& _db;

    future<> execution_loop() {
        while (!_stopping) {
            co_await _cond.wait([this] { return _pending || _stopping; });

            if (_stopping) {
                break;
            }
            _pending = false;

            try {
                co_await _db.invoke_on_all([] (replica::database& db) -> future<> {
                    diaglog.info("Diagnostics dump requested via SIGQUIT:\n{}", memory::generate_memory_diagnostics_report());

                    co_await db.foreach_reader_concurrency_semaphore([] (reader_concurrency_semaphore& semaphore) {
                        diaglog.info("Diagnostics dump requested via SIGQUIT:\n{}", semaphore.dump_diagnostics());
                        return make_ready_future<>();
                    });
                });
            } catch (...) {
                diaglog.error("Failed to dump diagnostics: {:t}", std::current_exception());
            }
        }
    }

public:
    explicit sigquit_handler(sharded<replica::database>& db)
        : _done(execution_loop())
        , _db(db)
    {
        handle_signal(SIGQUIT, [this] {
            _pending = true;
            _cond.broadcast();
        });
    }

    ~sigquit_handler() {
        handle_signal(SIGQUIT, [] {});
        _pending = false;
        _stopping = true;
        _cond.broadcast();
        _done.get();
    }
};

template <typename SchedGroupOrSuper>
requires std::is_same_v<SchedGroupOrSuper, seastar::scheduling_group> || std::is_same_v<SchedGroupOrSuper, seastar::scheduling_supergroup>
class io_throughput_updater {
    std::string_view _name;
    SchedGroupOrSuper _sg;
    utils::config_file::named_value<uint32_t>& _value;
    serialized_action _updater = serialized_action([this] { return update(_value()); });
    utils::observer<uint32_t> _observer;

    future<> update(uint32_t value) {
        uint64_t bps = ((uint64_t)(value != 0 ? value : std::numeric_limits<uint32_t>::max())) << 20;
        return _sg.update_io_bandwidth(bps).then_wrapped([this, value] (auto f) {
            if (f.failed()) {
                diaglog.warn("Couldn't update {} bandwidth: {}", _name, f.get_exception());
            } else if (value != 0) {
                diaglog.info("Set {} bandwidth to {}MB/s", _name, value);
            } else {
                diaglog.info("Set unlimited {} bandwidth", _name);
            }
        });
    }

public:
    io_throughput_updater(std::string_view name, SchedGroupOrSuper ssg, utils::config_file::named_value<uint32_t>& v)
            : _name(name)
            , _sg(ssg)
            , _value(v)
            , _observer(_value.observe(_updater.make_observer()))
    {
        (void)_updater.trigger_later();
    }

    ~io_throughput_updater() {
        _updater.join().get();
    }
};

static
void
adjust_and_verify_rlimit(bool developer_mode) {
    struct rlimit lim;
    int r = getrlimit(RLIMIT_NOFILE, &lim);
    if (r == -1) {
        throw std::system_error(errno, std::system_category());
    }

    // First, try to increase the soft limit to the hard limit
    // Ref: http://0pointer.net/blog/file-descriptor-limits.html

    if (lim.rlim_cur < lim.rlim_max) {
        lim.rlim_cur = lim.rlim_max;
        r = setrlimit(RLIMIT_NOFILE, &lim);
        if (r == -1) {
            startlog.warn("adjusting RLIMIT_NOFILE failed with {}", std::system_error(errno, std::system_category()));
        }
    }

    auto recommended = 200'000U;
    auto min = 10'000U;
    if (lim.rlim_cur < min) {
        if (developer_mode) {
            startlog.warn("NOFILE rlimit too low (recommended setting {}, minimum setting {};"
                          " you may run out of file descriptors.", recommended, min);
        } else {
            startlog.error("NOFILE rlimit too low (recommended setting {}, minimum setting {};"
                          " refusing to start.", recommended, min);
            throw std::runtime_error("NOFILE rlimit too low");
        }
    }
}

// Runs from .preinit_array, before library initializers that already need the -march
// baseline (e.g. seastar's malloc), so it must be built for the base ISA and use only syscalls.
#ifdef __x86_64__
[[gnu::target("arch=x86-64")]]
#endif
static void cpu_sanity() {
#ifdef __x86_64__
    // Must match the -march baseline in configure.py's default_target_arch().
    __builtin_cpu_init();
    if (!__builtin_cpu_supports("x86-64-v3") || !__builtin_cpu_supports("pclmul")
            || !__builtin_cpu_supports("aes")) {
        static constexpr std::string_view msg = "Scylla requires a processor with x86-64-v3 (AVX2), PCLMUL and AES-NI support\n";
        (void)!::write(STDERR_FILENO, msg.data(), msg.size());
        _exit(71);
    }
#endif
}
[[gnu::used, gnu::section(".preinit_array")]] static void (*cpu_sanity_preinit)() = cpu_sanity;

static void tcp_syncookies_sanity() {
    try {
        auto f = file_desc::open("/proc/sys/net/ipv4/tcp_syncookies", O_RDONLY | O_CLOEXEC);
        char buf[128] = {};
        f.read(buf, 128);
        if (sstring(buf) == "0\n") {
            startlog.warn("sysctl entry net.ipv4.tcp_syncookies is set to 0.\n"
                          "For better performance, set following parameter on sysctl is strongly recommended:\n"
                          "net.ipv4.tcp_syncookies=1");
        }
    } catch (const std::system_error& e) {
            startlog.warn("Unable to check if net.ipv4.tcp_syncookies is set {}", e);
    }
}

static void tcp_timestamps_sanity() {
    try {
        auto f = file_desc::open("/proc/sys/net/ipv4/tcp_timestamps", O_RDONLY | O_CLOEXEC);
        char buf[128] = {};
        f.read(buf, 128);
        if (sstring(buf) == "0\n") {
            startlog.warn("sysctl entry net.ipv4.tcp_timestamps is set to 0.\n"
                          "To performance suffer less in a presence of packet loss, set following parameter on sysctl is strongly recommended:\n"
                          "net.ipv4.tcp_timestamps=1");
        }
    } catch (const std::system_error& e) {
        startlog.warn("Unable to check if net.ipv4.tcp_timestamps is set {}", e);
    }
}

static void
verify_seastar_io_scheduler(const boost::program_options::variables_map& opts, bool developer_mode) {
    auto note_bad_conf = [developer_mode] (sstring cause) {
        sstring msg = "I/O Scheduler is not properly configured! This is a non-supported setup, and performance is expected to be unpredictably bad.\n Reason found: "
                    + cause + "\n"
                    + "To properly configure the I/O Scheduler, run the scylla_io_setup utility shipped with Scylla.\n";

        sstring devmode_msg = msg + "To ignore this, see the developer-mode configuration option.";
        if (developer_mode) {
            startlog.warn("{}", msg.c_str());
        } else {
            startlog.error("{}", devmode_msg.c_str());
            throw std::runtime_error("Bad I/O Scheduler configuration");
        }
    };

    if (!(opts.contains("io-properties") || opts.contains("io-properties-file"))) {
        note_bad_conf("none of --io-properties and --io-properties-file are set.");
    }
}

static
void
verify_adequate_memory_per_shard(bool developer_mode) {
    auto shard_mem = memory::stats().total_memory();
    if (shard_mem >= (1 << 30)) {
        return;
    }
    if (developer_mode) {
        startlog.warn("Only {} MiB per shard; this is below the recommended minimum of 1 GiB/shard;"
                " continuing since running in developer mode", shard_mem >> 20);
    } else {
        startlog.error("Only {} MiB per shard; this is below the recommended minimum of 1 GiB/shard; terminating."
                "Configure more memory (--memory option) or decrease shard count (--smp option).", shard_mem >> 20);
        throw std::runtime_error("configuration (memory per shard too low)");
    }
}

class memory_threshold_guard {
    std::optional<seastar::memory::scoped_large_allocation_warning_threshold> _slawt;
public:
    explicit memory_threshold_guard(size_t threshold) {
        if (threshold != 0) {
            _slawt.emplace(threshold);
        }
    }
    future<> stop() { return make_ready_future<>(); }
};

// Formats parsed program options into a string as follows:
// "[key1: value1_1 value1_2 ..., key2: value2_1 value 2_2 ..., (positional) value3, ...]"
std::string format_parsed_options(const std::vector<bpo::option>& opts) {
    return fmt::format("[{}]",
        fmt::join(opts | std::views::transform([] (const bpo::option& opt) {
            if (opt.value.empty()) {
                return opt.string_key;
            }

            return fmt::format("{}{}",
                opt.string_key.empty() ?  "(positional) " : fmt::format("{}: ", opt.string_key),
                fmt::join(opt.value, " "));
        }), ", ")
    );
}

static constexpr char startup_msg[] = "Scylla version {} with build-id {} starting ...\n";

void print_starting_message(int ac, char** av, const bpo::parsed_options& opts) {
    fmt::print(startup_msg, scylla_version(), get_build_id());
    if (ac) {
        fmt::print("command used: \"{}", av[0]);
        for (int i = 1; i < ac; ++i) {
            fmt::print(" {}", av[i]);
        }
        fmt::print("\"\n");
    }
    fmt::print("pid: {}\n", getpid());

    fmt::print("parsed command line options: {}\n", format_parsed_options(opts.options));
}

static void checkpoint(stop_signal& stop, sstring what, bool ready = false) {
    stop.check();
    supervisor::notify(std::move(what), ready);
}

template <typename Func>
static auto defer_verbose_shutdown(const char* what, Func&& func) {
    auto vfunc = [what, func = std::forward<Func>(func)] () mutable noexcept {
        startlog.info("Shutting down {}", what);
        try {
            func();
            startlog.info("Shutting down {} was successful", what);
        } catch (...) {
            auto ex = std::current_exception();
            bool do_abort = true;
            try {
                std::rethrow_exception(ex);
            } catch (const std::system_error& e) {
                // System error codes we consider "environmental",
                // i.e. not scylla's fault, therefore there is no point in
                // aborting and dumping core.
                for (int i : {EIO, EACCES, EDQUOT, ENOSPC}) {
                    if (e.code() == std::error_code(i, std::system_category())) {
                        do_abort = false;
                        break;
                    }
                }
            } catch (const storage_io_error& e) {
                do_abort = false;
            } catch (...) {
            }
            auto msg = fmt::format("Unexpected error shutting down {}: {}", what, ex);
            if (do_abort) {
                startlog.error("{}: aborting", msg);
                abort();
            } else {
                startlog.error("{}: exiting, at {}", msg, current_backtrace());

                // Call _exit() rather than exit() to exit immediately
                // without calling exit handlers, avoiding
                // boost::intrusive::detail::destructor_impl SCYLLA_ASSERT failure
                // from ~segment_pool exit handler.
                _exit(255);
            }
        }
    };

    auto ret = deferred_action(std::move(vfunc));
    return ::make_shared<decltype(ret)>(std::move(ret));
}

namespace debug {
sharded<netw::messaging_service>* the_messaging_service;
sharded<cql3::query_processor>* the_query_processor;
sharded<qos::service_level_controller>* the_sl_controller;
sharded<service::migration_manager>* the_migration_manager;
sharded<service::storage_service>* the_storage_service;
sharded<streaming::stream_manager> *the_stream_manager;
sharded<gms::feature_service> *the_feature_service;
sharded<gms::gossiper> *the_gossiper;
sharded<locator::snitch_ptr> *the_snitch;
sharded<service::storage_proxy> *the_storage_proxy;
}

// This is used by perf-alternator to allow running scylla together with the tool
// in a single process. So that it's easier to measure internals. It's not added
// to main_func_type to not complicate common flow as no other tool needs such logic.
std::function<future<>(lw_shared_ptr<db::config>, sharded<abort_source>&)> after_init_func;

static locator::host_id initialize_local_info_thread(sharded<db::system_keyspace>& sys_ks,
        sharded<locator::snitch_ptr>& snitch,
        const gms::inet_address& listen_address,
        const db::config& cfg,
        gms::inet_address broadcast_address,
        gms::inet_address broadcast_rpc_address)
{
    auto linfo = sys_ks.local().load_local_info().get();
    if (linfo.cluster_name.empty()) {
        linfo.cluster_name = cfg.cluster_name();
    } else if (linfo.cluster_name != cfg.cluster_name()) {
        throw exceptions::configuration_exception("Saved cluster name " + linfo.cluster_name + " != configured name " + cfg.cluster_name());
    }
    const auto location = snitch.local()->get_location();
    if (linfo.dc.empty()) {
        linfo.dc = location.dc;
    } else if (linfo.dc != location.dc) {
        throw std::runtime_error(format("Saved DC name \"{}\" is not equal to the DC name \"{}\" specified by the snitch", linfo.dc, location.dc));
    }
    if (linfo.rack.empty()) {
        linfo.rack = location.rack;
    } else if (linfo.rack != location.rack) {
        throw std::runtime_error(format("Saved rack name \"{}\" is not equal to the rack name \"{}\" specified by the snitch", linfo.rack, location.rack));
    }
    if (!linfo.host_id) {
        linfo.host_id = locator::host_id::create_random_id();
        startlog.info("Setting local host id to {}", linfo.host_id);
    }

    linfo.listen_address = listen_address;
    const auto host_id = linfo.host_id;
    sys_ks.local().save_local_info(std::move(linfo), broadcast_address, broadcast_rpc_address).get();
    return host_id;
}

extern "C" void __attribute__((weak)) __llvm_profile_dump();

[[gnu::noinline]]
void dump_performance_profiles() {
    if (__llvm_profile_dump) {
        startlog.info("Calling __llvm_profile_dump()");
        __llvm_profile_dump();
    }
}

static int scylla_main(int ac, char** av) {
    // Allow core dumps. The would be disabled by default if
    // CAP_SYS_NICE was added to the binary, as is suggested by the
    // epoll backend.
    int r = prctl(PR_SET_DUMPABLE, 1, 0, 0, 0);
    if (r) {
        std::cerr << "Could not make scylla dumpable\n";
        exit(1);
    }

  try {
    runtime::init_uptime();
    std::setvbuf(stdout, nullptr, _IOLBF, 1000);
    app_template::seastar_options app_cfg;
    app_cfg.name = "Scylla";
    app_cfg.description =
R"(scylla - NoSQL data store using the seastar framework

For more information, see https://github.com/scylladb/scylla.

The scylla executable hosts tools in addition to the main scylla server, these
can be invoked as: scylla {tool_name} [...]

For a list of available tools, run: scylla --list-tools
For more information about individual tools, run: scylla {tool_name} --help

To start the scylla server proper, simply invoke as: scylla server (or just scylla).
)";
#ifdef DEBUG
    // Increase the task quota to improve work:poll ratio in slow debug mode.
    app_cfg.reactor_opts.task_quota_ms.set_default_value(5);
#else
    app_cfg.reactor_opts.task_quota_ms.set_default_value(0.5);
#endif
    app_cfg.auto_handle_sigint_sigterm = false;
    app_cfg.reactor_opts.max_networking_io_control_blocks.set_default_value(50000);
    {
        const auto candidates = app_cfg.reactor_opts.reactor_backend.get_candidate_names();

        // We don't want ScyllaDB to run with the io_uring backend.
        // So select the default reactor backend explicitly here.
        if (std::ranges::contains(candidates, "linux-aio")) {
            app_cfg.reactor_opts.reactor_backend.select_default_candidate("linux-aio");
        } else {
            app_cfg.reactor_opts.reactor_backend.select_default_candidate("epoll");
        }

        // Leave some reserve IOCBs for scylla-nodetool and other native tool apps.
        if (std::ranges::contains(candidates, "io_uring")) {
            app_cfg.reactor_opts.reserve_io_control_blocks.set_default_value(10);
        } else {
            startlog.warn("Need to leave extra IOCBs in reserve for tools because the io_uring reactor backend is not available."
                    " Tools will fall-back to the epoll reactor backend, which requires more IOCBs to function.");
            app_cfg.reactor_opts.reserve_io_control_blocks.set_default_value(1024);
        }
    }
    // We need to have the entire app config to run the app, but we need to
    // run the app to read the config file with UDF specific options so that
    // we know whether we need to reserve additional memory for UDFs.
    app_cfg.smp_opts.reserve_additional_memory_per_shard = db::config::wasm_udf_reserved_memory;
    app_template app(std::move(app_cfg));

    auto ext = std::make_shared<db::extensions>();
    auto cfg = make_lw_shared<db::config>(ext);
    auto init = app.get_options_description().add_options();

    cfg->add_all_default_extensions();

    init("version", bpo::bool_switch(), "print version number and exit");
    init("build-id", bpo::bool_switch(), "print build-id and exit");
    init("build-mode", bpo::bool_switch(), "print build mode and exit");
    init("list-tools", bpo::bool_switch(), "list included tools and exit");

    bpo::options_description deprecated_options("Deprecated options - ignored");
    auto deprecated_options_easy_init = deprecated_options.add_options();
    cfg->add_deprecated_options(deprecated_options_easy_init);
    app.get_options_description().add(deprecated_options);

    // TODO : default, always read?
    init("options-file", bpo::value<sstring>(), "configuration file (i.e. <SCYLLA_HOME>/conf/scylla.yaml)");

    configurable::append_all(*cfg, init);
    cfg->add_options(init);

    // If --version is requested, print it out and exit immediately to avoid
    // Seastar-specific warnings that may occur when running the app
    if (!isatty(fileno(stdin)) || tcgetpgrp(fileno(stdin)) != getpgrp()) {
        auto parsed_opts = bpo::command_line_parser(ac, av).options(app.get_options_description()).allow_unregistered().run();
        print_starting_message(ac, av, parsed_opts);
    }

    sharded<locator::shared_token_metadata> token_metadata;
    sharded<locator::effective_replication_map_factory> erm_factory;
    sharded<service::migration_notifier> mm_notifier;
    sharded<service::endpoint_lifecycle_notifier> lifecycle_notifier;
    std::optional<utils::disk_space_monitor> disk_space_monitor_shard0;
    sharded<compaction::compaction_manager> cm;
    sharded<sstables::storage_manager> sstm;
    sharded<replica::database> db;
    seastar::sharded<service::cache_hitrate_calculator> cf_cache_hitrate_calculator;
    service::load_meter load_meter;
    sharded<service::storage_proxy> proxy;
    sharded<auth::cache> auth_cache;
    sharded<service::storage_service> ss;
    sharded<service::migration_manager> mm;
    sharded<tasks::task_manager> task_manager;
    api::http_context ctx;
    httpd::http_server_control prometheus_server;
    std::optional<utils::directories> dirs = {};
    sharded<gms::feature_service> feature_service;
    sharded<db::snapshot_ctl> snapshot_ctl;
    sharded<netw::messaging_service> messaging;
    sharded<cql3::query_processor> qp;
    sharded<db::batchlog_manager> bm;
    sharded<sstables::directory_semaphore> sst_dir_semaphore;
    sharded<service::raft_group_registry> raft_gr;
    sharded<service::memory_limiter> service_memory_limiter;
    sharded<repair_service> repair;
    sharded<sstables_loader> sst_loader;
    sharded<streaming::stream_manager> stream_manager;
    sharded<service::mapreduce_service> mapreduce_service;
    sharded<gms::gossiper> gossiper;
    sharded<locator::snitch_ptr> snitch;
    sharded<vector_search::vector_store_client> vector_store_client;

    // This worker wasn't designed to be used from multiple threads.
    // If you are attempting to do that, make sure you know what you are doing.
    // (It uses a std::mutex-based queue under the hood, so it may cause
    // performance problems under contention).
    //
    // Note: we are creating this thread before app.run so that it doesn't
    // inherit Seastar's CPU affinity masks. We want this thread to be free
    // to migrate between CPUs; we think that's what makes the most sense.
    auto rpc_dict_training_worker = utils::alien_worker(startlog, 19, "rpc-dict");

    return app.run(ac, av, [&] () -> future<int> {

        auto&& opts = app.configuration();

        for (auto& opt: deprecated_options.options()) {
            if (opts.contains(opt->long_name())) {
                startlog.warn("{} option ignored (deprecated)", opt->long_name());
            }
        }

        // Check developer mode before even reading the config file, because we may not be
        // able to read it if we need to disable strict dma mode.
        // We'll redo this later and apply it to all reactors.
        if (opts.contains("developer-mode")) {
            engine().set_strict_dma(false);
        }

        tcp_syncookies_sanity();
        tcp_timestamps_sanity();

        return seastar::async([&app, cfg, ext, &disk_space_monitor_shard0, &cm, &sstm, &db, &qp, &bm, &proxy, &mapreduce_service, &mm, &mm_notifier, &ctx, &opts, &dirs,
                &prometheus_server, &cf_cache_hitrate_calculator, &load_meter, &feature_service, &gossiper, &snitch,
                &token_metadata, &erm_factory, &snapshot_ctl, &messaging, &sst_dir_semaphore, &raft_gr, &service_memory_limiter,
                &repair, &sst_loader, &auth_cache, &ss, &lifecycle_notifier, &stream_manager, &task_manager, &rpc_dict_training_worker, &vector_store_client] {
          try {
              if (opts.contains("relabel-config-file") && !opts["relabel-config-file"].as<sstring>().empty()) {
                  // calling update_relabel_config_from_file can cause an exception that would stop startup
                  // that's on purpose, it means the configuration is broken and needs to be fixed
                  utils::update_relabel_config_from_file(opts["relabel-config-file"].as<sstring>()).get();
              } else {
                  smp::invoke_on_all([] {
                          std::vector<metrics::relabel_config> rl(1);
                          rl[0].source_labels = {"__name__"};
                          rl[0].target_label = "__level";
                          rl[0].replacement = "basic";
                          // Searched for anywhere in the name (regex_search), so no
                          // leading ".*" is needed - and it would make std::regex
                          // backtrack on the name of every registered metric.
                          rl[0].expr = "reactor_utilization";
                          return metrics::set_relabel_configs(rl).then([](metrics::metric_relabeling_result) {});
                  }).get();
              }
            // disable reactor stall detection during startup
            auto blocked_reactor_notify_ms = engine().get_blocked_reactor_notify_ms();
            smp::invoke_on_all([] {
                engine().update_blocked_reactor_notify_ms(10000h);
            }).get();
            ::stop_signal stop_signal; // we can move this earlier to support SIGINT during initialization
            read_config(opts, *cfg, config_read::startup).get();
#ifdef SCYLLA_ENABLE_ERROR_INJECTION
            enable_initial_error_injections(*cfg).get();
#endif
            auto notify_set = configurable::init_all(opts, *cfg, *ext, service_set(
                db, ss, mm, proxy, feature_service, messaging, qp, bm
            )).get();

            auto stop_configurables = defer_verbose_shutdown("configurables", [&] {
                notify_set.notify_all(configurable::system_state::stopped).get();
            });

            // Register schema initializer for default compression settings.
            // This statement is deliberately positioned here:
            // * Needs to be done before starting services that use `schema_builder`s
            //   because registration is not thread-safe (initializer vector is
            //   not thread-local) and every `schema_builder` must use it.
            // * Needs to be done after the initialization of the configurables
            //   because this particular initializer depends on `db::extensions::is_extension_internal_keyspace()`.
            register_compression_initializer(*cfg, [&feature_service] {
                return bool(feature_service.local().sstable_compression_dicts);
            });

            // Register the default speculative_retry value for user tables.
            // Registration parses the option value, so an invalid value fails
            // startup.
            register_speculative_retry_initializer(*cfg);

            utils::validate_tls_options(*cfg);

            cfg->setup_directories();

            // We're writing to a non-atomic variable here. But bool writes are atomic
            // in all supported architectures, and the broadcast_to_all_shards().get() below
            // will apply the required memory barriers anyway.
            ser::gc_clock_using_3_1_0_serialization = cfg->enable_3_1_0_compatibility_mode();

            cfg->broadcast_to_all_shards().get();

            // We pass this piece of config through a global as a temporary hack.
            // See the comment at the definition of sstables::global_cache_index_pages.
            smp::invoke_on_all([&cfg] {
                sstables::global_cache_index_pages = cfg->cache_index_pages.operator utils::updateable_value<bool>();
            }).get();

            ::sighup_handler sighup_handler(opts, *cfg);
            auto stop_sighup_handler = defer_verbose_shutdown("sighup", [&] {
                sighup_handler.stop().get();
            });

            logalloc::prime_segment_pool(memory::stats().total_memory(), memory::min_free_memory()).get();
            logging::apply_settings(cfg->logging_settings(app.options().log_opts));

            startlog.info(startup_msg, scylla_version(), get_build_id());

            // Set the default scheduling_group, i.e., the main scheduling
            // group to a lower shares. Subsystems needs higher shares
            // should set it explicitly. This prevents code that is supposed to
            // run inside its own scheduling group leaking to main group and
            // causing latency issues.
            smp::invoke_on_all([] {
                auto default_sg = default_scheduling_group();
                default_sg.set_shares(200);
            }).get();

            adjust_and_verify_rlimit(cfg->developer_mode());
            verify_adequate_memory_per_shard(cfg->developer_mode());
            verify_seastar_io_scheduler(opts, cfg->developer_mode());
            if (cfg->partitioner() != "org.apache.cassandra.dht.Murmur3Partitioner") {
                if (cfg->enable_deprecated_partitioners()) {
                    startlog.warn("The partitioner {} is deprecated and will be removed in a future version."
                            "  Contact scylladb-users@googlegroups.com if you are using it in production", cfg->partitioner());
                } else {
                    startlog.error("The partitioner {} is deprecated and will be removed in a future version."
                            "  To enable it, add \"enable_deprecated_partitioners: true\" to scylla.yaml"
                            "  Contact scylladb-users@googlegroups.com if you are using it in production", cfg->partitioner());
                    throw bad_configuration_error();
                }
            }

            // Still honored as the fallback for the cluster config options until they are removed.
            auto warn_deprecated_auto_repair_option = [] (const utils::config_file::config_src& opt) {
                if (opt.source() != utils::config_file::config_source::None) {
                    startlog.warn("The {} option is deprecated and will be removed in a future version."
                            " Configure automatic repair with ALTER CLUSTER, ALTER KEYSPACE or ALTER TABLE instead", opt.name());
                }
            };
            warn_deprecated_auto_repair_option(cfg->auto_repair_enabled_default);
            warn_deprecated_auto_repair_option(cfg->auto_repair_threshold_default_in_seconds);

            // FIXME: incremental backups are deprecated; remove support for them in a future release (SCYLLADB-5498).
            if (cfg->incremental_backups()) {
                startlog.warn("The incremental_backups option is enabled, but this feature is deprecated"
                        " and support for it may be removed in a future release.");
            }

            auto unused_features = cfg->experimental_features() | std::views::filter([] (auto& f) {
                return f == db::experimental_features_t::feature::UNUSED;
            });
            if (!unused_features.empty()) {
                startlog.warn("Ignoring unused features found in config: {}", unused_features);
            }

            // Enable Raft-related columns in system.tablets if the experimental feature is enabled.
            replica::set_strongly_consistent_tables_enabled(cfg->check_experimental(
                db::experimental_features_t::feature::STRONGLY_CONSISTENT_TABLES
            ));

            gms::feature_config fcfg;
            fcfg.disabled_features = get_disabled_features_from_db_config(*cfg);

            checkpoint(stop_signal, "starting feature service");
            debug::the_feature_service = &feature_service;
            feature_service.start(fcfg).get();
            // FIXME storage_proxy holds a reference on it and is not yet stopped.
            // also the proxy leaves range_slice_read_executor-s hanging around
            // and willing to find out if the cluster_supports_digest_multipartition_reads
            //
            //auto stop_feature_service = defer_verbose_shutdown("feature service", [&feature_service] {
            //    feature_service.stop().get();
            //});

            smp::invoke_on_all([] { cdc::register_cdc_partitioner(); }).get();
            schema::set_default_partitioner(cfg->partitioner(), cfg->murmur3_partitioner_ignore_msb_bits());

            auto background_reclaim_scheduling_group = create_scheduling_group("background_reclaim", "bgre", 50).get();

            // Maintenance supergroup -- the collection of background low-prio activities
            auto maintenance_supergroup = create_scheduling_supergroup(200).get();
            auto bandwidth_updater = io_throughput_updater("maintenance supergroup", maintenance_supergroup,
                    cfg->maintenance_io_throughput_mb_per_sec.is_set() ? cfg->maintenance_io_throughput_mb_per_sec : cfg->stream_io_throughput_mb_per_sec);
            auto maintenance_scheduling_group = create_scheduling_group("maintenance", "mant", 200, maintenance_supergroup).get();

            smp::invoke_on_all([&cfg, background_reclaim_scheduling_group] {
                logalloc::tracker::config st_cfg;
                st_cfg.defragment_on_idle = cfg->defragment_memory_on_idle();
                st_cfg.abort_on_lsa_bad_alloc = cfg->abort_on_lsa_bad_alloc();
                st_cfg.lsa_reclamation_step = cfg->lsa_reclamation_step();
                st_cfg.background_reclaim_sched_group = background_reclaim_scheduling_group;
                st_cfg.sanitizer_report_backtrace = cfg->sanitizer_report_backtrace();
                logalloc::shard_tracker().configure(st_cfg);
            }).get();

            auto stop_lsa_background_reclaim = defer([&] () noexcept {
                smp::invoke_on_all([&] {
                    return logalloc::shard_tracker().stop();
                }).get();
            });

            if (cfg->broadcast_address().empty() && cfg->listen_address().empty()) {
                startlog.error("Bad configuration: neither listen_address nor broadcast_address are defined\n");
                throw bad_configuration_error();
            }

            if (cfg->broadcast_rpc_address().empty() && cfg->rpc_address() == "0.0.0.0") {
                startlog.error("If rpc_address is set to a wildcard address {}, then you must set broadcast_rpc_address", cfg->rpc_address());
                throw bad_configuration_error();
            }

            // We want to ensure a node is zero-token if and only if join_ring=false, so all the logic can rely on it.
            if (cfg->join_ring() && cfg->num_tokens() == 0 && cfg->initial_token().empty()) {
                startlog.error(
                        "Bad configuration: cannot join the ring with zero tokens. If you do not want the node "
                        "to join the ring, use join-ring=false");
                throw bad_configuration_error();
            }

            auto preferred = cfg->listen_interface_prefer_ipv6() ? std::make_optional(net::inet_address::family::INET6) : std::nullopt;
            auto family = cfg->enable_ipv6_dns_lookup() || preferred ? std::nullopt : std::make_optional(net::inet_address::family::INET);

            auto broadcast_addr = utils::resolve(cfg->broadcast_address || cfg->listen_address, family, preferred).get();
            auto broadcast_rpc_addr = utils::resolve(cfg->broadcast_rpc_address || cfg->rpc_address, family, preferred).get();

            ctx.api_dir = cfg->api_ui_dir();
            if (!ctx.api_dir.empty() && ctx.api_dir.back() != '/') {
                // The api_dir should end with a backslash, add it if it's missing
                ctx.api_dir.append("/", 1);
            }
            ctx.api_doc = cfg->api_doc_dir();
            if (!ctx.api_doc.empty() && ctx.api_doc.back() != '/') {
                // The api_doc should end with a backslash, add it if it's missing
                ctx.api_doc.append("/", 1);
            }
            const auto hinted_handoff_enabled = cfg->hinted_handoff_enabled();

            auto api_addr = utils::resolve(cfg->api_address || cfg->rpc_address, family, preferred).get();
            checkpoint(stop_signal, "starting API server");
            ctx.http_server.start("API").get();
            auto stop_http_server = defer_verbose_shutdown("API server", [&ctx] {
                ctx.http_server.stop().get();
            });
            api::set_server_init(ctx).get();

            std::any stop_prometheus;
            if (cfg->prometheus_port()) {
                checkpoint(stop_signal, "starting prometheus API server");
                prometheus_server.start("prometheus").get();
                stop_prometheus = defer_verbose_shutdown("prometheus API server", [&prometheus_server] {
                    prometheus_server.stop().get();
                });

                auto ip = utils::resolve(cfg->prometheus_address || cfg->listen_address, family, preferred).get();

                prometheus::config pctx;
                pctx.prefix = cfg->prometheus_prefix();
                pctx.allow_protobuf = cfg->prometheus_allow_protobuf();
                prometheus::start(prometheus_server, pctx).get();
                with_scheduling_group(maintenance_scheduling_group, [&] {
                  return prometheus_server.listen(socket_address{ip, cfg->prometheus_port()}).handle_exception([&ip, &cfg] (auto ep) {
                    startlog.error("Could not start Prometheus API server on {}:{}: {}", ip, cfg->prometheus_port(), ep);
                    return make_exception_future<>(ep);
                  });
                }).get();
            }

            using namespace locator;
            // Re-apply strict-dma after we've read the config file, this time
            // to all reactors
            if (opts.contains("developer-mode")) {
                smp::invoke_on_all([] { engine().set_strict_dma(false); }).get();
            }

            auto abort_on_internal_error_observer = cfg->abort_on_internal_error.observe([] (bool val) {
                set_abort_on_internal_error(val);
            });
            set_abort_on_internal_error(cfg->abort_on_internal_error());

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
            // A test-only knob, which lets a test move this node's clocks
            // forward instead of really waiting - e.g., to expire a TTL. It is
            // live-updatable, so a test can set it through the system.config
            // virtual table and reset it back to 0 when it is done.
            // When it changes, each shard also forgets the last write timestamp
            // and time UUID it generated: these never go backward, so after a
            // test undoes a forward jump they would otherwise stay in the future
            // until the real time catches up. Config values, and therefore their
            // observers, are per shard, so we observe the option on every shard.
            static thread_local std::optional<utils::observer<int64_t>> test_clocks_offset_observer;
            smp::invoke_on_all([&cfg] {
                test_clocks_offset_observer = cfg->test_clocks_offset_seconds.observe([] (int64_t val) {
                    set_clocks_offset(std::chrono::seconds(val));
                    service::client_state::reset_last_timestamp();
                    utils::UUID_gen::reset_last_used_time();
                });
            }).get();
            auto stop_test_clocks_offset_observer = defer_verbose_shutdown("test clocks offset observer", [] {
                smp::invoke_on_all([] { test_clocks_offset_observer.reset(); }).get();
            });
            set_clocks_offset(std::chrono::seconds(cfg->test_clocks_offset_seconds()));
#endif

            auto abort_on_malformed_sstable_error_observer = cfg->abort_on_malformed_sstable_error.observe([] (bool val) {
                sstables::set_abort_on_malformed_sstable_error(val);
            });
            sstables::set_abort_on_malformed_sstable_error(cfg->abort_on_malformed_sstable_error());

            checkpoint(stop_signal, "creating snitch");
            debug::the_snitch = &snitch;
            snitch_config snitch_cfg;
            snitch_cfg.name = cfg->endpoint_snitch();
            snitch_cfg.listen_address = utils::resolve(cfg->listen_address, family).get();
            snitch_cfg.broadcast_address = broadcast_addr;
            snitch.start(snitch_cfg).get();
            auto stop_snitch = defer_verbose_shutdown("snitch", [&snitch] {
                snitch.stop().get();
            });
            snitch.invoke_on_all(&locator::snitch_ptr::start).get();
            // #293 - do not stop anything (unless snitch.on_all(start) fails)
            stop_snitch->cancel();

            api::set_server_snitch(ctx, snitch).get();
            auto stop_snitch_api = defer_verbose_shutdown("snitch API", [&ctx] {
                api::unset_server_snitch(ctx).get();
            });

            if (auto opt_public_address = snitch.local()->get_public_address()) {
                // Use the Public IP as broadcast_address to other nodes
                // and the broadcast_rpc_address (for client CQL connections).
                //
                // Cassandra 2.1 manual explicitly instructs to set broadcast_address
                // value to a public address in cassandra.yaml.
                //
                broadcast_addr = *opt_public_address;
                if (cfg->broadcast_rpc_address().empty()) {
                    broadcast_rpc_addr = *opt_public_address;
                }
            }

            checkpoint(stop_signal, "starting tokens manager");
            locator::token_metadata::config tm_cfg;
            tm_cfg.topo_cfg.this_endpoint = broadcast_addr;
            tm_cfg.topo_cfg.this_cql_address = broadcast_rpc_addr;
            tm_cfg.topo_cfg.local_dc_rack = snitch.local()->get_location();
            if (snitch.local()->get_name() == "org.apache.cassandra.locator.SimpleSnitch") {
                //
                // Simple snitch wants sort_by_proximity() not to reorder nodes anyhow
                //
                // "Making all endpoints equal ensures we won't change the original
                // ordering." - quote from C* code.
                //
                // The snitch_base implementation should handle the above case correctly.
                // I'm leaving the this implementation anyway since it's the C*'s
                // implementation and some installations may depend on it.
                //
                tm_cfg.topo_cfg.disable_proximity_sorting = true;
            }
            token_metadata.start([] () noexcept { return db::schema_tables::hold_merge_lock(); }, tm_cfg).get();
            token_metadata.invoke_on_all([&] (auto& stm) {
                stm.set_stall_detector_threshold(
                        std::chrono::duration_cast<std::chrono::steady_clock::duration>(
                                std::chrono::duration<double>(cfg->topology_barrier_stall_detector_threshold_seconds())));
            }).get();
            // storage_proxy holds a reference on it and is not yet stopped.
            // what's worse is that the calltrace
            //   storage_proxy::do_query 
            //                ::query_partition_key_range
            //                ::query_partition_key_range_concurrent
            // leaves unwaited futures on the reactor and once it gets there
            // the token_metadata instance is accessed and ...
            //
            //auto stop_token_metadata = defer_verbose_shutdown("token metadata", [ &token_metadata ] {
            //    token_metadata.stop().get();
            //});

            checkpoint(stop_signal, "starting effective_replication_map factory");
            erm_factory.start().get();
            auto stop_erm_factory = deferred_stop(erm_factory);

            checkpoint(stop_signal, "starting migration manager notifier");
            mm_notifier.start().get();
            auto stop_mm_notifier = defer_verbose_shutdown("migration manager notifier", [ &mm_notifier ] {
                mm_notifier.stop().get();
            });

            sst_dir_semaphore.start(cfg->initial_sstable_loading_concurrency()).get();
            auto stop_sst_dir_sem = defer_verbose_shutdown("sst_dir_semaphore", [&sst_dir_semaphore] {
                sst_dir_semaphore.stop().get();
            });

            service_memory_limiter.start(memory::stats().total_memory()).get();
            auto stop_mem_limiter = defer_verbose_shutdown("service_memory_limiter", [] {
                // Uncomment this once services release all the memory on stop
                // service_memory_limiter.stop().get();
            });

            checkpoint(stop_signal, "creating and verifying directories");
            utils::directories::set dir_set;
            dir_set.add(cfg->commitlog_directory());
            dir_set.add(cfg->schema_commitlog_directory());
            dirs.emplace(cfg->developer_mode());
            dirs->create_and_verify(std::move(dir_set)).get();

            // The data directories are handled separately to prevent memory
            // fragmentation in the dentry/inode cache. The top-level
            // directories are verified first, and then the contents are
            // verified in such a way that the files that will be closed
            // immediately are located separately from those that will remain
            // open for a longer duration in the dentry/inode cache.
            utils::directories::set data_dir_set;
            data_dir_set.add(cfg->data_file_directories());
            dirs->create_and_verify(data_dir_set, utils::directories::recursive::no).get();
            utils::directories::verify_owner_and_mode_of_data_dir(data_dir_set).get();

            auto hints_dir_initializer = db::hints::directory_initializer::make(*dirs, cfg->hints_directory(), &cfg->extensions()).get();
            auto view_hints_dir_initializer = db::hints::directory_initializer::make(*dirs, cfg->view_hints_directory(), &cfg->extensions()).get();
            if (!hinted_handoff_enabled.is_disabled_for_all()) {
                hints_dir_initializer.ensure_created_and_verified().get();
            }
            view_hints_dir_initializer.ensure_created_and_verified().get();

            checkpoint(stop_signal, "starting task manager");
            auto get_tm_cfg = sharded_parameter([&] {
                return tasks::task_manager::config {
                    .task_ttl = cfg->task_ttl_seconds,
                    .user_task_ttl = cfg->user_task_ttl_seconds,
                };
            });
            task_manager.start(std::move(get_tm_cfg), std::ref(stop_signal.as_sharded_abort_source())).get();
            auto stop_task_manager = defer_verbose_shutdown("task_manager", [&task_manager] {
                task_manager.stop().get();
            });

            api::set_server_task_manager(ctx, task_manager, cfg, gossiper).get();
            auto stop_tm_api = defer_verbose_shutdown("task manager API", [&ctx] {
                api::unset_server_task_manager(ctx).get();
            });
#ifndef SCYLLA_BUILD_MODE_RELEASE
            api::set_server_task_manager_test(ctx, task_manager).get();
            auto stop_tm_test_api = defer_verbose_shutdown("task manager API", [&ctx] {
                api::unset_server_task_manager_test(ctx).get();
            });
#endif

            seastar::scheduling_supergroup user_ssg = create_scheduling_supergroup(1000).get();

            // Note: changed from using a move here, because we want the config object intact.
            replica::database_config dbcfg;
            dbcfg.compaction_scheduling_group = create_scheduling_group("compaction", "comp", 1000).get();
            dbcfg.maintenance_compaction_scheduling_group = create_scheduling_group("maintenance_compaction", "manc", 200, maintenance_supergroup).get();
            dbcfg.memory_compaction_scheduling_group = create_scheduling_group("mem_compaction", "mcmp", 1000).get();
            dbcfg.logstor_compaction_scheduling_group = create_scheduling_group("logstor_compaction", "lcmp", 1000).get();
            dbcfg.streaming_scheduling_group = create_scheduling_group("streaming", "strm", 200, maintenance_supergroup).get();
            debug::streaming_scheduling_group = dbcfg.streaming_scheduling_group;
            dbcfg.maintenance_scheduling_group = maintenance_scheduling_group;
            dbcfg.statement_scheduling_group = create_scheduling_group("statement", "stmt", 1000, user_ssg).get();
            dbcfg.memtable_scheduling_group = create_scheduling_group("memtable", "mt", 1000).get();
            dbcfg.memtable_to_cache_scheduling_group = create_scheduling_group("memtable_to_cache", "mt2c", 200).get();
            dbcfg.gossip_scheduling_group = create_scheduling_group("gossip", "gms", 1000).get();
            debug::gossip_scheduling_group = dbcfg.gossip_scheduling_group;
            dbcfg.commitlog_scheduling_group = create_scheduling_group("commitlog", "clog", 1000).get();
            dbcfg.schema_commitlog_scheduling_group = create_scheduling_group("schema_commitlog", "sclg", 1000).get();
            dbcfg.backup_scheduling_group = create_scheduling_group("backup", "bckp", 200, maintenance_supergroup).get();
            dbcfg.export_import_scheduling_group = create_scheduling_group("export_import", "exim", 200, maintenance_supergroup).get();
            dbcfg.available_memory = memory::stats().total_memory();
            dbcfg.test_sstable_data_format_default = sstables::test_sstable_data_format_default_from_env();

            // Make sure to initialize the scheduling group keys at a point where we are sure
            // that nobody will be creating scheduling groups (e.g. service levels controller can do that).
            // Creating a scheduling group and scheduling group key concurrently
            // doesn't work properly. See: https://github.com/scylladb/seastar/issues/2231
            scheduling_group_key_config maintenance_cql_sg_stats_cfg =
            make_scheduling_group_key_config<cql_transport::cql_sg_stats>(maintenance_socket_enabled::yes);
            auto maintenance_cql_sg_stats_key = scheduling_group_key_create(maintenance_cql_sg_stats_cfg).get();
            scheduling_group_key_config cql_sg_stats_cfg = make_scheduling_group_key_config<cql_transport::cql_sg_stats>(maintenance_socket_enabled::no);
            cql_sg_stats_cfg.rename = [] (void* ptr) {
                reinterpret_cast<cql_transport::cql_sg_stats*>(ptr)->rename_metrics();
            };
            auto cql_sg_stats_key = scheduling_group_key_create(cql_sg_stats_cfg).get();

            checkpoint(stop_signal, "starting disk space monitor");
            auto dsm_cfg = utils::disk_space_monitor::config{
                .sched_group = dbcfg.streaming_scheduling_group,
                .normal_polling_interval = cfg->disk_space_monitor_normal_polling_interval_in_seconds,
                .high_polling_interval = cfg->disk_space_monitor_high_polling_interval_in_seconds,
                .polling_interval_threshold = cfg->disk_space_monitor_polling_interval_threshold,
                .capacity_override = cfg->data_file_capacity
            };
            if (data_dir_set.get_paths().empty()) {
                throw std::runtime_error("data_dir_set must be non-empty");
            }
            fs::path data_dir = *data_dir_set.get_paths().begin();
            if (data_dir_set.get_paths().size() > 1) {
                startlog.warn("Multiple data directories aren't supported. Will monitor only {}", data_dir);
            }
            disk_space_monitor_shard0.emplace(stop_signal.as_local_abort_source(), data_dir, dsm_cfg);
            disk_space_monitor_shard0->start().get();
            auto stop_dsm = defer_verbose_shutdown("disk space monitor", [&disk_space_monitor_shard0] {
                disk_space_monitor_shard0->stop().get();
            });
            auto out_of_space_subscription = disk_space_monitor_shard0->subscribe(cfg->critical_disk_utilization_level, [&threhsold = cfg->critical_disk_utilization_level, &dsm = *disk_space_monitor_shard0] (auto threshold_reached) {
                static constexpr auto msg_template = "{} the critical disk utilization level ({:.1f}%). Current disk utilization {:.1f}%";
                if (threshold_reached) {
                    dsmlog.warn(msg_template, "Reached", threhsold() * 100, dsm.disk_utilization() * 100);
                } else {
                    dsmlog.info(msg_template, "Dropped below", threhsold() * 100, dsm.disk_utilization() * 100);
                }
                return make_ready_future<>();
            });

            checkpoint(stop_signal, "starting compaction_manager");
            // get_cm_cfg is called on each shard when starting a sharded<compaction_manager>
            // we need the getter since updateable_value is not shard-safe (#7316)
            auto get_cm_cfg = sharded_parameter([&] {
                return compaction::compaction_manager::config {
                    .compaction_sched_group = compaction::compaction_manager::scheduling_group{dbcfg.compaction_scheduling_group},
                    .maintenance_sched_group = compaction::compaction_manager::scheduling_group{dbcfg.maintenance_compaction_scheduling_group},
                    .available_memory = dbcfg.available_memory,
                    .static_shares = cfg->compaction_static_shares,
                    .max_shares = cfg->compaction_max_shares,
                    .throughput_mb_per_sec = cfg->compaction_throughput_mb_per_sec,
                    .flush_all_tables_before_major = cfg->compaction_flush_all_tables_before_major_seconds() * 1s,
                };
            });
            cm.start(std::move(get_cm_cfg), std::ref(stop_signal.as_sharded_abort_source()), std::ref(task_manager)).get();
            auto stop_cm = defer_verbose_shutdown("compaction_manager", [&cm] {
               cm.stop().get();
            });

            utils::get_local_injector().inject("stop_before_starting_compaction_manager",
                    [] { throw std::runtime_error("injected failure before starting compaction_manager"); });

            cm.invoke_on_all(&compaction::compaction_manager::start, std::ref(*cfg), only_on_shard0(&*disk_space_monitor_shard0)).get();

            auto compaction_throughput_update = io_throughput_updater("compaction", dbcfg.compaction_scheduling_group, cfg->compaction_throughput_mb_per_sec);

            static sharded<auth::service> auth_service;
            static sharded<auth::service> maintenance_auth_service;
            static sharded<qos::service_level_controller> sl_controller;
            debug::the_sl_controller = &sl_controller;

            // sl_controller.stop() destroys the service level scheduling groups, so anything that holds on
            // to them without depending on sl_controller (e.g. storage_manager) must be started after it.
            //starting service level controller
            checkpoint(stop_signal, "starting service level controller");
            qos::service_level_options default_service_level_configuration;
            default_service_level_configuration.shares = 1000;
            sl_controller.start(std::ref(auth_service), std::ref(token_metadata), std::ref(stop_signal.as_sharded_abort_source()), default_service_level_configuration, user_ssg, dbcfg.statement_scheduling_group).get();
            sl_controller.invoke_on_all(&qos::service_level_controller::start).get();
            auto stop_sl_controller = defer_verbose_shutdown("service level controller", [] {
                sl_controller.stop().get();
            });

            checkpoint(stop_signal, "starting storage manager");
            sstables::storage_manager::config stm_cfg;
            stm_cfg.object_storage_clients_memory = std::max<size_t>(10 << 20, memory::stats().total_memory() * cfg->object_storage_clients_memory_fraction());
            startlog.info("Object storage clients memory budget: {} bytes ({}% of shard memory)",
                          stm_cfg.object_storage_clients_memory,
                          cfg->object_storage_clients_memory_fraction() * 100);
            sstm.start(std::ref(*cfg), stm_cfg).get();
            auto stop_sstm = defer_verbose_shutdown("sstables storage manager", [&sstm] {
                sstm.stop().get();
            });

            api::set_server_storage_manager(ctx, sstm).get();
            auto stop_storage_manager_api = defer_verbose_shutdown("storage manager API", [&ctx] {
                api::unset_server_storage_manager(ctx).get();
            });

            lang::manager::config lang_config;
            lang_config.lua.max_bytes = cfg->user_defined_function_allocation_limit_bytes();
            lang_config.lua.max_contiguous = cfg->user_defined_function_contiguous_allocation_limit_bytes();
            lang_config.lua.timeout = std::chrono::milliseconds(cfg->user_defined_function_time_limit_ms());
            if (cfg->enable_user_defined_functions() && cfg->check_experimental(db::experimental_features_t::feature::UDF)) {
                lang_config.wasm = lang::manager::wasm_config {
                    .udf_memory_limit = cfg->wasm_udf_memory_limit(),
                    .cache_size = dbcfg.available_memory * cfg->wasm_cache_memory_fraction(),
                    .cache_instance_size = cfg->wasm_cache_instance_size_limit(),
                    .cache_timer_period = std::chrono::milliseconds(cfg->wasm_cache_timeout_in_ms()),
                    .yield_fuel = cfg->wasm_udf_yield_fuel(),
                    .total_fuel = cfg->wasm_udf_total_fuel(),
                };
            }

            checkpoint(stop_signal, "starting lang manager");
            static sharded<lang::manager> langman;
            langman.start(lang_config).get();
            // don't stop for real until query_processor stops
            auto stop_lang_man = defer_verbose_shutdown("lang manager", [] { langman.invoke_on_all(&lang::manager::stop).get(); });
            langman.invoke_on_all(&lang::manager::start).get();

            sharded<default_sstable_compressor_factory> sstable_compressor_factory;
            auto numa_groups = local_engine->smp().shard_to_numa_node_mapping();
            sstable_compressor_factory.start(sharded_parameter(default_sstable_compressor_factory::config::from_db_config,
                                                               std::cref(*cfg), std::cref(numa_groups))).get();
            auto stop_compressor_factory = defer_verbose_shutdown("sstable_compressor_factory", [&sstable_compressor_factory] {
                sstable_compressor_factory.stop().get();
            });

            checkpoint(stop_signal, "starting database");

            debug::the_database = &db;
            db.start(std::ref(*cfg), dbcfg, std::ref(mm_notifier), std::ref(feature_service), std::ref(token_metadata),
                    std::ref(cm), std::ref(sstm), std::ref(langman), std::ref(sst_dir_semaphore), std::ref(sstable_compressor_factory),
                    std::ref(stop_signal.as_sharded_abort_source()), utils::cross_shard_barrier()).get();
            auto stop_database_and_sstables = defer_verbose_shutdown("database", [&db] {
                // #293 - do not stop anything - not even db (for real)
                //return db.stop();
                // call stop on each db instance, but leave the shareded<database> pointers alive.
                db.invoke_on_all(&replica::database::stop).get();
            });
            ctx.data_dict = [&db] { return db.local().as_data_dictionary(); };

            // We need to init commitlog on shard0 before it is inited on other shards
            // because it obtains the list of pre-existing segments for replay, which must
            // not include reserve segments created by active commitlogs.
            db.local().init_commitlog().get();
            checkpoint(stop_signal, "starting per-shard database core");
            db.invoke_on_all(&replica::database::start, std::ref(sl_controller), only_on_shard0(&*disk_space_monitor_shard0)).get();

            ::sigquit_handler sigquit_handler(db);

// FIXME: The stall detector uses glibc backtrace function to
// collect backtraces, this causes ASAN failures on ARM.
// For now we just disable the stall detector in this configuration,
// the ticket about migrating to libunwind: scylladb/seastar#1878
#if !defined(SEASTAR_DEBUG) || !defined(__aarch64__)
            smp::invoke_on_all([blocked_reactor_notify_ms] {
                engine().update_blocked_reactor_notify_ms(blocked_reactor_notify_ms);
            }).get();
#else
            (void)blocked_reactor_notify_ms;
#endif
            debug::the_storage_proxy = &proxy;
            checkpoint(stop_signal, "starting storage proxy");
            service::storage_proxy::config spcfg {
                .hints_directory_initializer = hints_dir_initializer,
                .hints_sched_group = dbcfg.streaming_scheduling_group,
            };
            spcfg.hinted_handoff_enabled = hinted_handoff_enabled;
            spcfg.available_memory = memory::stats().total_memory();
            smp_service_group_config storage_proxy_smp_service_group_config;
            // Assuming less than 1kB per queued request, this limits storage_proxy submit_to() queues to 5MB or less
            storage_proxy_smp_service_group_config.max_nonlocal_requests = 5000;
            spcfg.read_smp_service_group = create_smp_service_group(storage_proxy_smp_service_group_config).get();
            spcfg.write_smp_service_group = create_smp_service_group(storage_proxy_smp_service_group_config).get();
            spcfg.write_mv_smp_service_group = create_smp_service_group(storage_proxy_smp_service_group_config).get();
            spcfg.hints_write_smp_service_group = create_smp_service_group(storage_proxy_smp_service_group_config).get();
            spcfg.write_ack_smp_service_group = create_smp_service_group(storage_proxy_smp_service_group_config).get();
            static db::view::node_update_backlog node_backlog(this_smp_shard_count(), 10ms, cfg->view_flow_control_delay_limit_in_ms);

            static sharded<updateable_timeout_config> timeout_cfg;
            timeout_cfg.start(std::ref(*cfg)).get();
            auto stop_timeout_cfg = defer_verbose_shutdown("updateable timeout config", [] { timeout_cfg.stop().get(); });

            scheduling_group_key_config sc_coordinator_stats_cfg =
                    make_scheduling_group_key_config<service::strong_consistency::stats>();
            // The in-flight gauges are exported even at zero, so register the
            // metrics only where strongly consistent tables are enabled.
            if (cfg->check_experimental(db::experimental_features_t::feature::STRONGLY_CONSISTENT_TABLES)) {
                sc_coordinator_stats_cfg.constructor = [plain_constructor = sc_coordinator_stats_cfg.constructor] (void* ptr) {
                    plain_constructor(ptr);
                    reinterpret_cast<service::strong_consistency::stats*>(ptr)->register_stats();
                };
                sc_coordinator_stats_cfg.rename = [] (void* ptr) {
                    reinterpret_cast<service::strong_consistency::stats*>(ptr)->register_stats();
                };
            }
            auto sc_coordinator_stats_key = scheduling_group_key_create(sc_coordinator_stats_cfg).get();

            scheduling_group_key_config storage_proxy_stats_cfg =
                    make_scheduling_group_key_config<service::storage_proxy_stats::stats>();
            storage_proxy_stats_cfg.constructor = [plain_constructor = storage_proxy_stats_cfg.constructor] (void* ptr) {
                plain_constructor(ptr);
                reinterpret_cast<service::storage_proxy_stats::stats*>(ptr)->register_stats();
                reinterpret_cast<service::storage_proxy_stats::stats*>(ptr)->register_split_metrics_local();
            };
            storage_proxy_stats_cfg.rename = [] (void* ptr) {
                reinterpret_cast<service::storage_proxy_stats::stats*>(ptr)->register_stats();
                reinterpret_cast<service::storage_proxy_stats::stats*>(ptr)->register_split_metrics_local();
            };
            proxy.start(std::ref(db), spcfg, std::ref(node_backlog),
                    scheduling_group_key_create(storage_proxy_stats_cfg).get(),
                    std::ref(feature_service), std::ref(token_metadata), std::ref(erm_factory),
                    std::ref(timeout_cfg)).get();

            // #293 - do not stop anything
            // engine().at_exit([&proxy] { return proxy.stop(); });
            api::set_server_storage_proxy(ctx, proxy).get();
            auto stop_sp_api = defer_verbose_shutdown("storage proxy API", [&ctx] {
                api::unset_server_storage_proxy(ctx).get();
            });

            static sharded<cql3::cql_config> cql_config;
            cql_config.start(std::ref(*cfg)).get();

            checkpoint(stop_signal, "starting a vector store service");
            vector_store_client.start(std::ref(*cfg)).get();
            auto stop_vector_store_client = defer_verbose_shutdown("vector store client", [&vector_store_client] {
                vector_store_client.stop().get();
            });
            vector_store_client.invoke_on_all(&vector_search::vector_store_client::start_background_tasks).get();

            checkpoint(stop_signal, "starting query processor");
            cql3::query_processor::memory_config qp_mcfg = {memory::stats().total_memory() / 256, memory::stats().total_memory() / 2560};
            debug::the_query_processor = &qp;
            auto local_data_dict = seastar::sharded_parameter([] (const replica::database& db) { return db.as_data_dictionary(); }, std::ref(db));

            utils::loading_cache_config auth_prep_cache_config;
            auth_prep_cache_config.max_size = qp_mcfg.authorized_prepared_cache_size;
            auth_prep_cache_config.expiry = std::min(std::chrono::milliseconds(cfg->permissions_validity_in_ms()),
                                                     std::chrono::duration_cast<std::chrono::milliseconds>(cql3::prepared_statements_cache::entry_expiry));
            auth_prep_cache_config.refresh = std::chrono::milliseconds(cfg->permissions_update_interval_in_ms());

            qp.start(std::ref(proxy), std::move(local_data_dict), std::ref(mm_notifier), std::ref(vector_store_client), qp_mcfg, std::ref(cql_config), std::move(auth_prep_cache_config), std::ref(langman)).get();

            checkpoint(stop_signal, "starting lifecycle notifier");
            lifecycle_notifier.start().get();
            auto stop_lifecycle_notifier = defer_verbose_shutdown("lifecycle notifier", [ &lifecycle_notifier ] {
                lifecycle_notifier.stop().get();
            });

            checkpoint(stop_signal, "creating tracing");
            sharded<tracing::tracing>& tracing = tracing::tracing::tracing_instance();
            tracing.start(sstring("trace_keyspace_helper")).get();
            auto destroy_tracing = defer_verbose_shutdown("tracing instance", [&tracing] {
                tracing.stop().get();
            });

            stop_signal.check();
            ctx.http_server.server().invoke_on_all([] (auto& server) { server.set_content_streaming(true); }).get();
            with_scheduling_group(dbcfg.streaming_scheduling_group, [&] {
                return ctx.http_server.listen(socket_address{api_addr, cfg->api_port()});
            }).get();
            startlog.info("Scylla API server listening on {}:{} ...", api_addr, cfg->api_port());

            api::set_server_config(ctx, *cfg).get();
            auto stop_config_api = defer_verbose_shutdown("config API", [&ctx] {
                api::unset_server_config(ctx).get();
            });

            static sharded<db::system_distributed_keyspace> sys_dist_ks;
            static sharded<db::system_keyspace> sys_ks;
            static sharded<db::cluster_config_manager> cluster_config_manager;
            static sharded<db::view::view_update_generator> view_update_generator;
            static sharded<db::view::view_builder> view_builder;
            static sharded<db::view::view_building_worker> view_building_worker;
            static sharded<cdc::generation_service> cdc_generation_service;

            checkpoint(stop_signal, "starting system keyspace");
            sys_ks.start(std::ref(qp), std::ref(db)).get();
            auto stop_sys_ks = defer_verbose_shutdown("system keyspace", [] {
                sys_ks.stop().get();
            });

            // Initialization of a keyspace is done by shard 0 only. For system
            // keyspace, the procedure  will go through the hardcoded column
            // families, and in each of them, it will load the sstables for all
            // shards using distributed database object.
            // Iteration through column family directory for sstable loading is
            // done only by shard 0, so we'll no longer face race conditions as
            // described here: https://github.com/scylladb/scylla/issues/1014
            checkpoint(stop_signal, "loading system sstables");
            replica::distributed_loader::init_system_keyspace(sys_ks, erm_factory, db).get();

            utils::get_local_injector().inject("stop_after_init_of_system_ks",
                [] { std::raise(SIGSTOP); });

            // 1. Here we notify dependent services that system tables have been loaded,
            //    and they in turn can load the necessary data from them;
            // 2. This notification is important for the services that are needed
            //    during schema commitlog replay;
            // 3. The data this services load should be written with accompanying
            //    table.flush, since commitlog is not replayed yet;
            // 4. This is true for the following services:
            //   * features_service: we need to re-enable previously enabled features,
            //     this should be done before commitlog starts replaying
            //     since some features affect storage.
            when_all_succeed(feature_service.local().on_system_tables_loaded(sys_ks.local())).get();

            db.local().init_schema_commitlog();

            utils::get_local_injector().inject("stop_after_init_of_schema_commitlog",
                [] { std::raise(SIGSTOP); });

            // Mark all the system tables writable and assign the proper commitlog to them.
            sys_ks.invoke_on_all(&db::system_keyspace::mark_writable).get();

            auto sch_cl = db.local().schema_commitlog();
            if (sch_cl != nullptr) {
              auto paths = sch_cl->get_segments_to_replay().get();
              if (!paths.empty()) {
                  checkpoint(stop_signal, "replaying schema commit log");
                  auto rp = db::commitlog_replayer::create_replayer(db, sys_ks, nullptr, {}, "schema").get();
                  rp.recover(paths, db::schema_tables::COMMITLOG_FILENAME_PREFIX).get();
                  startlog.info("replaying schema commit log - flushing memtables");
                  // The schema commitlog lives only on the null shard.
                  // This is enforced when the table is marked to use
                  // it - schema_static_props::enable_schema_commitlog function
                  // also sets the use_null_sharder property.
                  // This means only the local memtables need to be flushed.
                  db.local().flush_all_memtables().get();
                  supervisor::notify("replaying schema commit log - removing old commitlog segments");
                  sch_cl->delete_segments(std::move(paths)).get();
              }
            }

            static sharded<gms::gossip_address_map> gossip_address_map;
            checkpoint(stop_signal, "starting gossip address map");
            gossip_address_map.start().get();
            auto stop_gossip_address_map = defer_verbose_shutdown("gossip_address_map", [] {
                gossip_address_map.stop().get();
            });

            sys_ks.local().build_bootstrap_info().get();

            bool should_self_heal_service_levels_version = false;
            if (sys_ks.local().bootstrap_complete()) {
                // Check as early as possible if the cluster is fully upgraded to use Raft, since if it's not, then this node cannot be started with the current version.
                if (sys_ks.local().load_group0_upgrade_state().get() != "use_post_raft_procedures") {
                    throw std::runtime_error("The cluster is not yet fully upgraded to use raft. This means that you try to upgrade"
                        " a node of a cluster that is not using Raft yet. This is no longer supported. Please first complete the upgrade of the cluster to use Raft");
                }

                const bool raft_topology_done = sys_ks.local().load_topology_upgrade_state().get() == "done";
                if (!raft_topology_done) {
                    throw std::runtime_error(
                        "Cannot start - cluster is not yet upgraded to use raft topology and this version does not support legacy topology operations. "
                        "If you are trying to upgrade the node then first upgrade the cluster to use raft topology.");
                }

                if (sys_ks.local().get_auth_version().get() != db::auth_version_t::v2) {
                    throw std::runtime_error(
                        "Cannot start - cluster is not yet upgraded to use auth v2 and this version does not support legacy auth. "
                        "If you are trying to upgrade the node then first upgrade the cluster to use auth v2.");
                }
                auto service_levels_version = sys_ks.local().get_service_levels_version().get();
                if (raft_topology_done && (!service_levels_version || *service_levels_version != 2)
                        && !utils::get_local_injector().enter("skip_service_levels_v2_initialization")) {
                    should_self_heal_service_levels_version = true;
                    startlog.warn(
                            "Cluster is using raft topology but service levels are still marked as version {}. "
                            "Startup will continue and the service levels version marker will be self-healed after group0 starts.",
                            service_levels_version ? format("{}", *service_levels_version) : "unset");
                }
                if (sys_ks.local().get_view_builder_version().get() != db::system_keyspace::view_builder_version_t::v2) {
                    throw std::runtime_error(
                        "Cannot start - view builder has not been migrated to v2 and this version does not support legacy view builder. "
                        "If you are trying to upgrade the node then first upgrade the cluster to use view builder v2.");
                }
            }

            const auto listen_address = utils::resolve(cfg->listen_address, family).get();
            const auto host_id = initialize_local_info_thread(sys_ks, snitch, listen_address, *cfg, broadcast_addr, broadcast_rpc_addr);

            namespace sm = seastar::metrics;
            app_metrics.add_group("scylladb", {
                sm::make_gauge("current_version", sm::description("Current ScyllaDB version."), { sm::label_instance("version", scylla_version()), sm::label_instance("host_id", host_id), sm::shard_label(""), basic_level}, [] { return 0; })
            });

          shared_token_metadata::mutate_on_all_shards(token_metadata, [host_id] (locator::token_metadata& tm) {
              // Makes local host id available in topology cfg as soon as possible.
              // Raft topology discard the endpoint-to-id map, so the local id can
              // still be found in the config.
              tm.set_host_id_cfg(host_id);
              return make_ready_future<>();
          }).get();

            checkpoint(stop_signal, "starting compressor_tracker");
            netw::dict_sampler dict_sampler;
            auto arct_cfg = [&] {
                return netw::advanced_rpc_compressor::tracker::config{
                    .zstd_min_msg_size = cfg->internode_compression_zstd_min_message_size,
                    .zstd_max_msg_size = cfg->internode_compression_zstd_max_message_size,
                    .zstd_quota_fraction = cfg->internode_compression_zstd_max_cpu_fraction,
                    .zstd_quota_refresh_ms = cfg->internode_compression_zstd_cpu_quota_refresh_period_ms,
                    .zstd_longterm_quota_fraction = cfg->internode_compression_zstd_max_longterm_cpu_fraction,
                    .zstd_longterm_quota_refresh_ms = cfg->internode_compression_zstd_longterm_cpu_quota_refresh_period_ms,
                    .algo_config = cfg->internode_compression_algorithms,
                    .register_metrics = cfg->internode_compression_enable_advanced(),
                    .checksumming = cfg->internode_compression_checksumming,
                };
            };
            static sharded<netw::walltime_compressor_tracker> compressor_tracker;
            compressor_tracker.start(arct_cfg).get();
            auto stop_compressor_tracker = defer_verbose_shutdown("compressor_tracker", [] { compressor_tracker.stop().get(); });
            compressor_tracker.local().attach_to_dict_sampler(&dict_sampler);

            netw::messaging_service::config mscfg;

            mscfg.id = host_id;
            mscfg.ip = listen_address;
            mscfg.broadcast_address = broadcast_addr;
            mscfg.port = cfg->storage_port();
            mscfg.ssl_port = cfg->ssl_storage_port();
            mscfg.listen_on_broadcast_address = cfg->listen_on_broadcast_address();
            mscfg.rpc_memory_limit = std::max<size_t>(0.08 * memory::stats().total_memory(), mscfg.rpc_memory_limit);
            if (snitch.local()->prefer_local()) {
                mscfg.preferred_ips = sys_ks.local().get_preferred_ips().get();
            }
            mscfg.maintenance_mode = maintenance_mode_enabled{cfg->maintenance_mode()};

            const auto& seo = cfg->server_encryption_options();
            auto encrypt = utils::get_or_default(seo, "internode_encryption", "none");

            if (utils::is_true(utils::get_or_default(seo, "require_client_auth", "false"))) {
                if (encrypt == "dc" || encrypt == "rack") {
                    startlog.warn("Setting require_client_auth is incompatible with 'rack' and 'dc' internode_encryption values."
                        " To ensure that mutual TLS authentication is enforced, please set internode_encryption to 'all'. Continuing with"
                        " potentially insecure configuration."
                    );
                }
            }

            sstring compress_what = cfg->internode_compression();
            if (compress_what == "all") {
                mscfg.compress = netw::messaging_service::compress_what::all;
            } else if (compress_what == "rack") {
                mscfg.compress = netw::messaging_service::compress_what::rack;
            } else if (compress_what == "dc") {
                mscfg.compress = netw::messaging_service::compress_what::dc;
            }
            mscfg.enable_advanced_rpc_compression = cfg->internode_compression_enable_advanced();

            if (encrypt == "all") {
                mscfg.encrypt = netw::messaging_service::encrypt_what::all;
            } else if (encrypt == "dc") {
                mscfg.encrypt = netw::messaging_service::encrypt_what::dc;
            } else if (encrypt == "rack") {
                mscfg.encrypt = netw::messaging_service::encrypt_what::rack;
            } else if (encrypt == "transitional") {
                mscfg.encrypt = netw::messaging_service::encrypt_what::transitional;
            }

            if (!cfg->inter_dc_tcp_nodelay()) {
                mscfg.tcp_nodelay = netw::messaging_service::tcp_nodelay_what::local;
            }

            netw::messaging_service::scheduling_config scfg;
            // All the maintenance scheduling groups share the "$maintenance" RPC tenant.
            scfg.statement_tenants = {
                    {default_scheduling_group(), "$system"},
                    {dbcfg.streaming_scheduling_group, "$maintenance", false},
                    {dbcfg.export_import_scheduling_group, "$maintenance", false}
            };
            scfg.streaming = dbcfg.streaming_scheduling_group;
            scfg.gossip = dbcfg.gossip_scheduling_group;

            checkpoint(stop_signal, "starting messaging service");
            debug::the_messaging_service = &messaging;

            std::shared_ptr<seastar::tls::credentials_builder> creds;
            if (mscfg.encrypt != netw::messaging_service::encrypt_what::none 
                || (cfg->ssl_storage_port() != 0 && seo.contains("certificate"))
            ) {
                creds = std::make_shared<seastar::tls::credentials_builder>();
                utils::configure_tls_creds_builder(*creds, seo).get();
            }

            const auto generation_number = gms::generation_type(sys_ks.local().increment_and_get_generation().get());

            // Delay listening messaging_service until gossip message handlers are registered
            messaging.start(mscfg, scfg, creds, std::ref(feature_service), std::ref(gossip_address_map), generation_number, std::ref(compressor_tracker), std::ref(sl_controller)).get();
            auto stop_ms = defer_verbose_shutdown("messaging service", [&messaging] {
                messaging.invoke_on_all(&netw::messaging_service::stop).get();
            });

            // #14299 - do early init of messaging_service (or rather its TLS structures)
            // since other things (failure_detector) might try to send messages via it
            // before start_listen is called.
            messaging.invoke_on_all(&netw::messaging_service::start).get();

            api::set_server_messaging_service(ctx, messaging).get();
            auto stop_messaging_api = defer_verbose_shutdown("messaging service API", [&ctx] {
                api::unset_server_messaging_service(ctx).get();
            });

            // Task manager's messaging handlers need to be set like this because of dependency chain:
            // messaging -(needs)-> sys_ks -> db -> cm -> task_manager.
            task_manager.invoke_on_all([&] (auto& tm) {
                tm.set_host_id(host_id);
                tm.init_ms_handlers(messaging.local());
            }).get();
            auto uninit_tm_ms_handlers = defer([&task_manager] () noexcept {
                task_manager.invoke_on_all([] (auto& tm) {
                    return tm.uninit_ms_handlers();
                }).get();
            });

            checkpoint(stop_signal, "starting gossiper");
            auto cluster_name = cfg->cluster_name();
            if (cluster_name.empty()) {
                cluster_name = "Test Cluster";
                startlog.warn("Using default cluster name is not recommended. Using a unique cluster name will reduce the chance of adding nodes to the wrong cluster by mistake");
            }
            auto group0_id = sys_ks.local().get_raft_group0_id().get();

            checkpoint(stop_signal, "starting topology state machine");
            sharded<service::topology_state_machine> tsm;
            tsm.start().get();
            auto stop_tsm = defer_verbose_shutdown("topology_state_machine", [&tsm] {
                tsm.stop().get();
            });
            auto notify_topology = [&tsm] (auto) {
                tsm.local().event.broadcast();
            };
            auto tablets_per_shard_goal_observer = cfg->tablets_per_shard_goal.observe(notify_topology);
            auto tablets_initial_scale_factor_observer = cfg->tablets_initial_scale_factor.observe(notify_topology);

            // Fail on a gossiper seeds lookup error only if the node is not bootstrapped.
            const bool fail_on_lookup_error = !sys_ks.local().bootstrap_complete();

            auto gossiper_seeds = get_seeds_from_db_config(*cfg, broadcast_addr, fail_on_lookup_error);

            auto get_gossiper_cfg = sharded_parameter([&] {
                gms::gossip_config gcfg;
                gcfg.gossip_scheduling_group = dbcfg.gossip_scheduling_group;
                gcfg.seeds = gossiper_seeds;
                gcfg.cluster_name = cluster_name;
                gcfg.partitioner = cfg->partitioner();
                gcfg.ring_delay_ms = cfg->ring_delay_ms();
                gcfg.shadow_round_ms = cfg->shadow_round_ms();
                gcfg.shutdown_announce_ms = cfg->shutdown_announce_in_ms();
                gcfg.group0_id = group0_id;
                gcfg.host_id = host_id;
                gcfg.failure_detector_timeout_ms = cfg->failure_detector_timeout_in_ms;
                gcfg.force_gossip_generation = cfg->force_gossip_generation;
                gcfg.recovery_leader = cfg->recovery_leader;
                return gcfg;
            });

            debug::the_gossiper = &gossiper;
            gossiper.start(std::ref(stop_signal.as_sharded_abort_source()), std::ref(token_metadata), std::ref(messaging), std::move(get_gossiper_cfg), std::ref(gossip_address_map), std::ref(tsm)).get();
            auto stop_gossiper = defer_verbose_shutdown("gossiper", [&gossiper] {
                // call stop on each instance, but leave the sharded<> pointers alive
                gossiper.invoke_on_all(&gms::gossiper::stop).get();
            });
            gossiper.invoke_on_all(&gms::gossiper::start).get();

            api::set_server_token_metadata(ctx, token_metadata, gossiper).get();
            auto stop_tokens_api = defer_verbose_shutdown("token metadata API", [&ctx] {
                api::unset_server_token_metadata(ctx).get();
            });

            utils::get_local_injector().inject("stop_after_starting_gossiper",
                [] { std::raise(SIGSTOP); });

            api::set_server_gossip(ctx, gossiper).get();
            auto stop_gossip_api = defer_verbose_shutdown("gossiper API", [&ctx] {
                api::unset_server_gossip(ctx).get();
            });

            static sharded<service::direct_fd_pinger> fd_pinger;
            checkpoint(stop_signal, "starting direct failure detector pinger service");
            fd_pinger.start(std::ref(messaging)).get();

            auto stop_fd_pinger = defer_verbose_shutdown("fd_pinger", [] {
                fd_pinger.stop().get();
            });

            static service::direct_fd_clock fd_clock;
            static sharded<direct_failure_detector::failure_detector> fd;
            checkpoint(stop_signal, "starting direct failure detector service");
            fd.start(
                std::ref(fd_pinger), std::ref(fd_clock),
                service::direct_fd_clock::base::duration{std::chrono::milliseconds{100}}.count(),
                service::direct_fd_clock::base::duration{std::chrono::milliseconds{cfg->direct_failure_detector_ping_timeout_in_ms()}}.count(), dbcfg.gossip_scheduling_group).get();

            auto stop_fd = defer_verbose_shutdown("direct_failure_detector", [] {
                fd.stop().get();
            });

            checkpoint(stop_signal, "starting Raft Group");
            raft_gr.start(raft::server_id{host_id.id}, std::ref(messaging), std::ref(fd)).get();

            // group0 client exists only on shard 0.
            // The client has to be created before `stop_raft` since during
            // destruction it has to exist until raft_gr.stop() completes.
            service::raft_group0_client group0_client{raft_gr.local(), gossiper.local(), sys_ks.local(), token_metadata.local(), maintenance_mode_enabled{cfg->maintenance_mode()}};

            service::raft_group0 group0_service{
                    stop_signal.as_local_abort_source(), raft_gr.local(), messaging,
                    gossiper.local(), feature_service.local(), group0_client, dbcfg.gossip_scheduling_group};

            checkpoint(stop_signal, "starting tablet allocator");
            service::tablet_allocator::config tacfg {
                .background_sg = dbcfg.maintenance_scheduling_group,
            };
            sharded<service::tablet_allocator> tablet_allocator;
            tablet_allocator.start(tacfg, std::ref(mm_notifier), std::ref(db), std::ref(cluster_config_manager)).get();
            auto stop_tablet_allocator = defer_verbose_shutdown("tablet allocator", [&tablet_allocator] {
                tablet_allocator.stop().get();
            });

            checkpoint(stop_signal, "starting mapreduce service");
            mapreduce_service.start(std::ref(messaging), std::ref(proxy), std::ref(db), std::ref(stop_signal.as_sharded_abort_source())).get();
            auto stop_mapreduce_service_handlers = defer_verbose_shutdown("mapreduce service", [&mapreduce_service] {
                mapreduce_service.stop().get();
            });

            class sstable_dict_deleter : public service::migration_listener::empty_listener {
                service::migration_notifier& _mn;
                gms::feature_service& _feat;
            public:
                sstable_dict_deleter(service::migration_notifier& mn, gms::feature_service& feat) : _mn(mn) , _feat(feat) {
                    _mn.register_listener(this);
                }
                ~sstable_dict_deleter() {
                    _mn.unregister_listener(this).get();
                }
                void on_before_drop_column_family(const schema& s, utils::chunked_vector<mutation>& mutations, api::timestamp_type) override {
                    if (_feat.sstable_compression_dicts) {
                        mutations.push_back(db::system_keyspace::get_delete_dict_mutation(fmt::format("sstables/{}", s.id()), api::max_timestamp));
                    }
                }
            };
            auto the_sstable_dict_deleter = sstable_dict_deleter(mm_notifier.local(), feature_service.local());

            checkpoint(stop_signal, "starting migration manager");
            debug::the_migration_manager = &mm;
            mm.start(std::ref(mm_notifier), std::ref(feature_service), std::ref(messaging), std::ref(proxy), std::ref(gossiper), std::ref(group0_client), std::ref(sys_ks)).get();
            auto stop_migration_manager = defer_verbose_shutdown("migration manager", [&mm] {
                mm.stop().get();
            });

            utils::get_local_injector().inject("stop_after_starting_migration_manager",
                [] { std::raise(SIGSTOP); });

            // Audit must be constructed before the maintenance socket so
            // that on shutdown (reverse destruction order) the audit service
            // outlives the maintenance socket and in-flight queries can
            // still reach audit::inspect() safely.
            checkpoint(stop_signal, "starting audit service");
            audit::audit::start_audit(*cfg, token_metadata, qp, mm).handle_exception([&] (auto&& e) {
                startlog.error("audit start failed: {}", e);
            }).get();
            auto audit_stop = defer([] noexcept {
                audit::audit::stop_audit().get();
            });

            // XXX: stop_raft has to happen before query_processor and migration_manager
            // is stopped, since some groups keep using the query
            // processor until are stopped inside stop_raft.
            auto stop_raft = defer_verbose_shutdown("Raft", [&raft_gr] {
                raft_gr.stop().get();
            });

            auto compression_dict_updated_callback = [&sstable_compressor_factory] (std::string_view name) -> future<> {
                auto dict = co_await sys_ks.local().query_dict(name);
                auto sstables_prefix = std::string_view("sstables/");
                if (name.starts_with(sstables_prefix)) {
                    auto table = table_id(utils::UUID(name.substr(sstables_prefix.size())));
                    co_await sstable_compressor_factory.local().set_recommended_dict(table, std::move(dict.data));
                } else if (name == dictionary_service::rpc_compression_dict_name) {
                    co_await netw::announce_dict_to_shards(compressor_tracker, std::move(dict));
                }
            };

            sharded<db::view::view_building_state_machine> vbsm;
            vbsm.start().get();
            auto stop_vbsm = defer_verbose_shutdown("view_building_state_machine", [&vbsm] {
                vbsm.stop().get();
            });

            checkpoint(stop_signal, "starting system distributed keyspace");
            sys_dist_ks.start(std::ref(qp), std::ref(mm), std::ref(proxy)).get();
            auto stop_sdks = defer_verbose_shutdown("system distributed keyspace", [] {
                sys_dist_ks.invoke_on_all(&db::system_distributed_keyspace::stop).get();
            });

            checkpoint(stop_signal, "starting view update generator");
            view_update_generator.start(std::ref(db), std::ref(proxy), std::ref(node_backlog), std::ref(stop_signal.as_sharded_abort_source())).get();
            auto stop_view_update_generator = defer_verbose_shutdown("view update generator", [] {
                view_update_generator.stop().get();
            });

            checkpoint(stop_signal, "starting the view builder");
            view_builder.start(std::ref(db), std::ref(sys_ks), std::ref(mm_notifier), std::ref(view_update_generator), std::ref(group0_client), std::ref(qp)).get();
            auto stop_view_builder = defer_verbose_shutdown("view builder", [cfg] {
                view_builder.stop().get();
            });

            checkpoint(stop_signal, "starting the view building worker");
            view_building_worker.start(std::ref(db), std::ref(sys_ks), std::ref(mm_notifier), std::ref(group0_service), std::ref(view_update_generator), std::ref(messaging), std::ref(vbsm)).get();
            auto stop_view_building_worker = defer_verbose_shutdown("view building worker", [] {
                view_building_worker.stop().get();
            });

            checkpoint(stop_signal, "starting cluster config manager");
            cluster_config_manager.start(std::ref(cluster_config_manager), std::ref(db), std::ref(qp)).get();
            auto stop_cluster_config_manager = defer_verbose_shutdown("cluster config manager", [] {
                cluster_config_manager.stop().get();
            });
            db.invoke_on_all([] (replica::database& db) {
                db.plug_cluster_config_manager(cluster_config_manager.local());
            }).get();
            auto unplug_cluster_config_manager = defer_verbose_shutdown("cluster config manager in the database", [&db] {
                db.invoke_on_all([] (replica::database& db) { db.unplug_cluster_config_manager(); }).get();
            });
            // Stopped before the manager, which unregisters its callbacks.
            static sharded<db::cluster_config_db_config_bridge> cluster_config_db_config_bridge;
            cluster_config_db_config_bridge.start(std::ref(cluster_config_manager), std::ref(*cfg)).get();
            auto stop_cluster_config_db_config_bridge = defer_verbose_shutdown("cluster config db::config bridge", [] {
                cluster_config_db_config_bridge.stop().get();
            });

            // Stopped before the manager, which unregisters its callbacks.
            static sharded<compaction::cluster_config_listener> compaction_cluster_config_listener;
            compaction_cluster_config_listener.start(std::ref(cluster_config_manager), std::ref(cm)).get();
            auto stop_compaction_cluster_config_listener = defer_verbose_shutdown("compaction cluster config listener", [] {
                compaction_cluster_config_listener.stop().get();
            });

            // Stopped before the manager, which unregisters its callbacks.
            static sharded<replica::logstor::cluster_config_listener> logstor_cluster_config_listener;
            logstor_cluster_config_listener.start(std::ref(cluster_config_manager),
                    sharded_parameter([] (replica::database& db) { return std::ref(db.logstor_cluster_options()); }, std::ref(db))).get();
            auto stop_logstor_cluster_config_listener = defer_verbose_shutdown("logstor cluster config listener", [] {
                logstor_cluster_config_listener.stop().get();
            });

            static sharded<std::optional<db::cluster_config_manager::config_callback_registration>> scrub_period_registrations;
            scrub_period_registrations.start(std::nullopt).get();
            auto stop_scrub_period_registrations = defer_verbose_shutdown("auto scrub config callbacks", [] {
                scrub_period_registrations.stop().get();
            });

            cluster_config_manager.invoke_on_all([&db] (db::cluster_config_manager& ccm) {
                scrub_period_registrations.local() = ccm.register_config_callback(
                        sstring(db::cluster_config_registry::option_name::auto_scrub_period_seconds),
                        [&db] (const db::cluster_config_registry::option& scrub_period_opt, const db::cluster_config_manager::lookup_context& ctx, std::optional<sstring> value) {
                    const auto& tables = db.local().get_tables_metadata();
                    auto id = tables.get_table_id_if_exists({*ctx.keyspace_name, *ctx.table_name});
                    if (!id) {
                        return make_ready_future<>();
                    }
                    auto t = tables.get_table_if_exists(id);
                    if (!t) {
                        return make_ready_future<>();
                    }
                    auto seconds = std::chrono::seconds(db::cluster_config_registry::to_integer(scrub_period_opt, value));
                    std::optional<std::chrono::seconds> period;
                    if (seconds > std::chrono::seconds(0)) {
                        period = seconds;
                    }
                    t->set_scrub_period(period);
                    return make_ready_future<>();
                });
            }).get();

            // Must stop before cluster_config_manager, which the registrations point to.
            sharded<db::cluster_config_manager::config_callback_registration> background_reclaim_goal_registrations;
            background_reclaim_goal_registrations.start().get();
            auto stop_background_reclaim_goal_registrations = defer([&] () noexcept {
                background_reclaim_goal_registrations.stop().get();
            });
            background_reclaim_goal_registrations.invoke_on_all([] (db::cluster_config_manager::config_callback_registration& registration) {
                registration = cluster_config_manager.local().register_config_callback(
                        sstring(db::cluster_config_registry::option_name::lsa_background_reclaim_goal_in_mb),
                        [] (const db::cluster_config_registry::option& opt, const db::cluster_config_manager::lookup_context&, std::optional<sstring> value) {
                    logalloc::shard_tracker().set_background_reclaim_goal_in_mb(db::cluster_config_registry::to_integer(opt, value));
                    return make_ready_future<>();
                });
            }).get();

            // Must stop before cluster_config_manager, which the registrations point to.
            sharded<db::cluster_config_manager::config_callback_registration> parquet_writer_memory_fraction_registrations;
            parquet_writer_memory_fraction_registrations.start().get();
            auto stop_parquet_writer_memory_fraction_registrations = defer([&] () noexcept {
                parquet_writer_memory_fraction_registrations.stop().get();
            });
            parquet_writer_memory_fraction_registrations.invoke_on_all([&db] (db::cluster_config_manager::config_callback_registration& registration) {
                registration = cluster_config_manager.local().register_config_callback(
                        sstring(db::cluster_config_registry::option_name::parquet_writer_memory_fraction),
                        [&db] (const db::cluster_config_registry::option& opt, const db::cluster_config_manager::lookup_context&, std::optional<sstring> value) {
                    const double fraction = db::cluster_config_registry::to_floating_point(opt, value);
                    db.local().get_user_sstables_manager().set_parquet_writer_memory_fraction(fraction);
                    db.local().get_system_sstables_manager().set_parquet_writer_memory_fraction(fraction);
                    return make_ready_future<>();
                });
            }).get();

            checkpoint(stop_signal, "starting repair service");
            auto max_memory_repair = memory::stats().total_memory() * 0.1;
            auto repair_config = sharded_parameter([&] {
                return repair_service::config{
                    .enable_small_table_optimization_for_rbno = cfg->enable_small_table_optimization_for_rbno,
                    .small_table_optimization_for_rbno_max_table_size = cfg->small_table_optimization_for_rbno_max_table_size,
                    .repair_hints_batchlog_flush_cache_time_in_ms = cfg->repair_hints_batchlog_flush_cache_time_in_ms,
                    .repair_partition_count_estimation_ratio = cfg->repair_partition_count_estimation_ratio,
                    .critical_disk_utilization_level = cfg->critical_disk_utilization_level,
                    .repair_multishard_reader_buffer_hint_size = cfg->repair_multishard_reader_buffer_hint_size,
                    .repair_multishard_reader_enable_read_ahead = cfg->repair_multishard_reader_enable_read_ahead,
                };
            });
            repair.start(std::ref(tsm), std::ref(gossiper), std::ref(messaging), std::ref(db), std::ref(proxy), std::ref(bm), std::ref(sys_ks), std::ref(view_builder), std::ref(view_building_worker), std::ref(task_manager), std::ref(mm), std::ref(cluster_config_manager), max_memory_repair, std::move(repair_config)).get();
            auto stop_repair_service = defer_verbose_shutdown("repair service", [&repair] {
                repair.stop().get();
            });
            repair.invoke_on_all(&repair_service::start, only_on_shard0(&*disk_space_monitor_shard0)).get();
            api::set_server_repair(ctx, repair, gossip_address_map).get();
            auto stop_repair_api = defer_verbose_shutdown("repair API", [&ctx] {
                api::unset_server_repair(ctx).get();
            });

            utils::get_local_injector().inject("stop_after_starting_repair", [] { std::raise(SIGSTOP); });

            debug::the_stream_manager = &stream_manager;
            checkpoint(stop_signal, "starting streaming service");
            stream_manager.start(std::ref(*cfg), std::ref(db), std::ref(view_builder), std::ref(view_building_worker), std::ref(messaging), std::ref(mm), std::ref(gossiper), dbcfg.streaming_scheduling_group).get();
            auto stop_stream_manager = defer_verbose_shutdown("stream manager", [&stream_manager] {
                // FIXME -- keep the instances alive, just call .stop on them
                stream_manager.invoke_on_all(&streaming::stream_manager::stop).get();
            });

            checkpoint(stop_signal, "starting streaming manager");
            stream_manager.invoke_on_all([&stop_signal] (streaming::stream_manager& sm) {
                return sm.start(stop_signal.as_local_abort_source());
            }).get();

            api::set_server_stream_manager(ctx, stream_manager).get();
            auto stop_stream_manager_api = defer_verbose_shutdown("stream manager api", [&ctx] {
                api::unset_server_stream_manager(ctx).get();
            });

            auto stream_throughput_update = io_throughput_updater("streaming", dbcfg.streaming_scheduling_group, cfg->stream_io_throughput_mb_per_sec);

            checkpoint(stop_signal, "starting auth cache");
            auth_cache.start(std::ref(qp), std::ref(stop_signal.as_sharded_abort_source())).get();
            auto stop_auth_cache = defer_verbose_shutdown("auth cache", [&] {
                auth_cache.stop().get();
            });

            checkpoint(stop_signal, "initializing client routes service");
            static sharded<service::client_routes_service> client_routes;
            client_routes.start(std::ref(stop_signal.as_sharded_abort_source()), std::ref(feature_service), std::ref(group0_client), std::ref(qp), std::ref(lifecycle_notifier)).get();
            auto stop_client_routes = defer_verbose_shutdown("client_routes", [&] {
                client_routes.stop().get();
            });

            checkpoint(stop_signal, "initializing Raft resize tracker");
            sharded<service::strong_consistency::raft_resize_tracker> raft_resize_tracker;
            raft_resize_tracker.start().get();
            auto stop_raft_resize_tracker = defer_verbose_shutdown("Raft resize tracker", [&] {
                raft_resize_tracker.stop().get();
            });

            checkpoint(stop_signal, "initializing strongly consistent groups manager");
            sharded<service::strong_consistency::groups_manager> groups_manager;
            groups_manager.start(std::ref(messaging), std::ref(raft_gr), std::ref(qp), 
                std::ref(db), std::ref(mm), std::ref(sys_ks), std::ref(feature_service), std::ref(gossiper),
                std::ref(raft_resize_tracker),
                sl_controller.local().get_default_scheduling_group()).get();
            auto stop_groups_manager = defer_verbose_shutdown("strongly consistent groups manager", [&] {
                groups_manager.stop().get();
            });
            auto early_stop_sc_groups = defer_verbose_shutdown("strongly consistent groups", [&] {
                groups_manager.local().stop_all_shards().get();
            });

            checkpoint(stop_signal, "initializing strongly consistent coordinator");
            sharded<service::strong_consistency::coordinator> sc_coordinator;
            sc_coordinator.start(std::ref(groups_manager), std::ref(db), std::ref(gossiper), sc_coordinator_stats_key).get();
            auto stop_sc_coordinator = defer_verbose_shutdown("strongly consistent coordinator", [&] {
                sc_coordinator.stop().get();
            });

            checkpoint(stop_signal, "starting sstable dictionary service");
            sharded<sstables::dictionary_service> sst_dicts;
            sst_dicts.start(std::ref(stop_signal.as_sharded_abort_source()), std::ref(db), std::ref(messaging), std::ref(sys_ks), std::ref(feature_service), std::ref(rpc_dict_training_worker)).get();
            auto stop_sst_dicts = defer_verbose_shutdown("sstable dictionary service", [&sst_dicts] {
                sst_dicts.stop().get();
            });
            api::set_server_sstable_dicts(ctx, sst_dicts, group0_client).get();
            auto stop_sst_dicts_api = defer_verbose_shutdown("sstable dicts API", [&ctx] {
                api::unset_server_sstable_dicts(ctx).get();
            });

            checkpoint(stop_signal, "initializing storage service");
            debug::the_storage_service = &ss;
            ss.start(std::ref(stop_signal.as_sharded_abort_source()),
                std::ref(db), std::ref(gossiper), std::ref(sys_ks), std::ref(sys_dist_ks),
                std::ref(feature_service), std::ref(mm), std::ref(token_metadata), std::ref(erm_factory),
                std::ref(messaging), std::ref(repair),
                std::ref(stream_manager), std::ref(lifecycle_notifier), std::ref(bm), std::ref(snitch),
                std::ref(tablet_allocator), std::ref(cdc_generation_service), std::ref(view_builder), std::ref(view_building_worker), std::ref(qp), std::ref(sl_controller),
                std::ref(cluster_config_manager),
                std::ref(auth_cache), std::ref(client_routes),
                std::ref(tsm), std::ref(vbsm), std::ref(task_manager), std::ref(gossip_address_map),
                compression_dict_updated_callback,
                only_on_shard0(&*disk_space_monitor_shard0),
                std::ref(groups_manager)
            ).get();

            auto stop_storage_service = defer_verbose_shutdown("storage_service", [&] {
                ss.stop().get();
            });

            checkpoint(stop_signal, "initializing query processor remote part");
            // TODO: do this together with proxy.start_remote(...)
            qp.invoke_on_all(&cql3::query_processor::start_remote, std::ref(mm), std::ref(mapreduce_service),
                             std::ref(ss), std::ref(group0_client), std::ref(sc_coordinator)).get();
            auto stop_qp_remote = defer_verbose_shutdown("query processor remote part", [&qp] {
                qp.invoke_on_all(&cql3::query_processor::stop_remote).get();
            });

            checkpoint(stop_signal, "initializing virtual tables");
            db::initialize_virtual_tables(db, ss, gossiper, raft_gr, sys_ks, tablet_allocator, messaging, vector_store_client, *cfg, feature_service.local()).get();

            // #293 - do not stop anything
            // engine().at_exit([&qp] { return qp.stop(); });
            sstables::init_metrics().get();

            checkpoint(stop_signal, "starting Raft Group Registry service");
            raft_gr.invoke_on_all(&service::raft_group_registry::start).get();

            api::set_server_raft(ctx, raft_gr).get();
            auto stop_raft_api = defer_verbose_shutdown("Raft API", [&ctx] {
                api::unset_server_raft(ctx).get();
            });

            checkpoint(stop_signal, "initializing system schema");
            db::schema_tables::save_system_schema(qp.local()).get();

            // making compaction manager api available, after system keyspace has already been established.
            api::set_server_compaction_manager(ctx, cm).get();
            auto stop_cm_api = defer_verbose_shutdown("compaction manager API", [&ctx] {
                api::unset_server_compaction_manager(ctx).get();
            });

            cm.invoke_on_all([&](compaction::compaction_manager& cm) {
                cm.get_shared_tombstone_gc_state().set_gc_time_min_source([&db](const table_id& id, const db::replay_position& rp) {
                    auto t = db.local().get_tables_metadata().get_table_if_exists(id);
                    if (t && t->ready_for_writes()) {
                        auto* cl = t->commitlog();
                        if (cl) {
                            return cl->min_gc_time(id, rp);
                        }
                    }
                    return gc_clock::time_point::max();
                });
            }).get();

            checkpoint(stop_signal, "starting CDC Generation Management service");
            cdc::generation_service::config cdc_config;
            cdc_config.ring_delay = std::chrono::milliseconds(cfg->ring_delay_ms());
            cdc_generation_service.start(std::move(cdc_config), std::ref(sys_ks), std::ref(db)).get();
            auto stop_cdc_generation_service = defer_verbose_shutdown("CDC Generation Management service", [] {
                cdc_generation_service.stop().get();
            });

            utils::get_local_injector().inject("stop_after_starting_cdc_generation_service",
                [] { std::raise(SIGSTOP); });

            checkpoint(stop_signal, "starting group 0 service");
            group0_service.start().get();
            // Temporary shutdown guards for startup failures before the storage proxy
            // dependencies used by group0 state-machine apply are initialized. Once
            // they exist, these guards are re-registered after them so group0 shuts
            // down first.
            auto early_stop_group0_service = defer_verbose_shutdown("group 0 service", [&group0_service] {
                sl_controller.local().abort_group0_operations();
                group0_service.abort_and_drain().get();
                group0_service.destroy();
            });

            utils::get_local_injector().inject("stop_after_starting_group0_service",
                [] { std::raise(SIGSTOP); });

            // Set up group0 service since it is needed by group0 setup just below
            ss.local().set_group0(group0_service);
            sst_dicts.local().set_group0(group0_service, ss.local().group0_abort_source());

            // Load address_map from system.peers and subscribe to gossiper events to keep it updated.
            ss.local().init_address_map(gossip_address_map.local()).get();
            auto cancel_address_map_subscription = defer_verbose_shutdown("storage service uninit address map", [&ss] {
                ss.local().uninit_address_map().get();
            });

            // Need to make sure storage service stopped using group0 before running group0_service.abort()
            // Normally it is done in storage_service::do_drain(), but in case start up fail we need to do it
            // here as well
            auto early_stop_group0_usage_in_storage_service = defer_verbose_shutdown("group 0 usage in local storage", [&ss] {
                ss.local().wait_for_group0_stop().get();
            });

            if (!group0_service.maintenance_mode() && sys_ks.local().bootstrap_complete()) {
                // Start group0 raft server early so that its log is replayed and
                // mutations are applied to system tables before non-system keyspaces
                // are loaded. start_server_for_group0() then enables the in-memory
                // state machine, so the in-memory group0 state (topology, tablet
                // metadata, service levels, ...) is consistent with the persisted one
                // before the rest of startup relies on it.
                group0_service.setup_group0_if_exist(sys_ks.local(), ss.local(), qp.local(), mm.local()).get();
            }

            checkpoint(stop_signal, "loading tablet metadata");
            // Only maintenance mode starts without it, so that a broken system.tablets
            // can be fixed.
            bool tablet_metadata_loaded = true;
            try {
                utils::get_local_injector().inject("fail_loading_tablet_metadata", [] {
                    throw std::runtime_error("fail_loading_tablet_metadata injection");
                });
                ss.local().update_tablet_metadata({}).get();
            } catch (...) {
                if (!cfg->maintenance_mode()) {
                    throw;
                }
                startlog.error("Failed to load tablet metadata (ignoring due to maintenance mode): {:t}", std::current_exception());
                tablet_metadata_loaded = false;
            }

            // We do not support tablet re-sharding yet, see https://github.com/scylladb/scylladb/issues/16739.
            // To avoid undefined behaviour due to violated assumptions, that
            // each tablet has a valid shard replica, we check this assumption here, and refuse startup if violated.
            if (!locator::check_tablet_replica_shards(ss.local().get_token_metadata_ptr()->tablets(), host_id).get()) {
                throw std::runtime_error("Detected a tablet with invalid replica shard, reducing shard count with tablet-enabled tables is not yet supported. Replace the node instead.");
            }

            // init_non_system_keyspaces() below reads system.sstables, and
            // the commitlog carrying its updates is only replayed further down,
            // so it has to be replayed here first.  The system keyspaces are
            // the ones init_system_keyspace() has already loaded, which is what
            // makes them the set a pass this early can apply.
            //
            // The replay further down covers these segments again, and that
            // does not double the sstables they produce: a pass only applies
            // mutations into memtables, and no pass flushes - the single flush
            // runs after the second one - so what this pass applies is still in
            // the memtable when the second pass re-applies it, and the two
            // squash into the same rows.  A flush forced by memory pressure in
            // between would cost an extra sstable, not correctness.
            auto system_table_paths = db.local().commitlog()->get_segments_to_replay().get();
            if (!system_table_paths.empty()) {
                checkpoint(stop_signal, "replaying commit log for the system tables");
                std::unordered_set<table_id> system_tables;
                db.local().get_tables_metadata().for_each_table([&] (table_id id, lw_shared_ptr<replica::table> t) {
                    if (is_system_keyspace(t->schema()->ks_name())) {
                        system_tables.insert(id);
                    }
                });
                auto rp = db::commitlog_replayer::create_replayer(db, sys_ks, nullptr,
                        [tables = std::move(system_tables)] (table_id id) { return tables.contains(id); },
                        "system tables").get();
                rp.recover(system_table_paths, db::commitlog::descriptor::FILENAME_PREFIX).get();
            }

            // A keyspace on object storage needs its endpoint to open its sstables, and the
            // endpoint list can come from cluster config. The config tables are system tables,
            // so what they held at shutdown can be applied before the user keyspaces load.
            // Loading also reshards and reshapes, and the flush after the commitlog replay
            // below writes sstables, all in the format that each table chooses from the
            // cluster config (sstables_manager::choose_sstable_version()). Until the first
            // refresh, every table chooses the native format.
            cluster_config_manager.local().refresh().get();

            if (cfg->check_experimental(db::experimental_features_t::feature::STRONGLY_CONSISTENT_TABLES)) {
                // Here system.raft_groups holds every row write that survived the
                // previous run, and this run has written none: its first writers are
                // the raft replay below and the raft groups, which start after it.
                db.invoke_on_all([] (replica::database& db) {
                    service::strong_consistency::seed_raft_groups_row_timestamp(db);
                }).get();
            }

            checkpoint(stop_signal, "loading non-system sstables");
            replica::distributed_loader::init_non_system_keyspaces(db, proxy, sys_ks, group0_client, stop_signal.as_local_abort_source()).get();

            checkpoint(stop_signal, "recovering logstor");
            db.invoke_on_all([] (replica::database& db) {
                return db.recover_logstor();
            }).get();

            checkpoint(stop_signal, "starting commit log");
            auto cl = db.local().commitlog();

            // Before the replayed segments are deleted below, because their
            // writes may still have to be archived. It is stopped after the
            // drain, which releases the last segments.
            static sharded<db::pitr::archiver> archiver;
            archiver.start(db::pitr::archiver::config{.sched_group = dbcfg.commitlog_scheduling_group},
                    std::ref(db), std::ref(sys_ks), std::ref(sstm), std::ref(cluster_config_manager), std::ref(token_metadata)).get();
            auto stop_archiver = defer_verbose_shutdown("commitlog archiver", [] {
                archiver.invoke_on_all(&db::pitr::archiver::stop_archiving).get();
                archiver.stop().get();
            });
            archiver.invoke_on_all(&db::pitr::archiver::attach).get();

            utils::get_local_injector().inject("stop_after_starting_commitlog",
                [] { std::raise(SIGSTOP); });

            // The raft logs the replay below recovers, one map per shard, for
            // groups_manager::start(). A foreign_ptr destroys each map on its own shard,
            // which detaches the references nobody took (see rp_holder).
            std::vector<foreign_ptr<std::unique_ptr<service::strong_consistency::recovered_raft_logs>>> recovered_raft_logs;
            auto paths = cl->get_segments_to_replay().get();
            if (!paths.empty()) {
                checkpoint(stop_signal, "replaying commit log");

                // Built here, once tablet metadata is loaded: it decides which raft
                // groups this node hosts.
                sharded<service::strong_consistency::raft_replay_consumer> raft_replay_consumer;
                raft_replay_consumer.start(std::ref(db), std::ref(qp), std::ref(sys_ks)).get();
                auto stop_raft_replay_consumer = deferred_stop(raft_replay_consumer);

                auto rp = db::commitlog_replayer::create_replayer(db, sys_ks, &raft_replay_consumer).get();
                rp.recover(paths, db::commitlog::descriptor::FILENAME_PREFIX).get();

                // Persist each group's recovered descriptor and rewrite its
                // uncommitted tail to the new commitlog. The committed entries were
                // applied to memtables as replay read them. Must run after replay and
                // before the memtable flush and the deletion of the old segments: the
                // applied mutations still need flushing, and the rewritten tail makes
                // the old segments expendable.
                supervisor::notify("finalizing raft replay");
                recovered_raft_logs = raft_replay_consumer.map([] (service::strong_consistency::raft_replay_consumer& consumer) {
                    return consumer.finalize().then([] (service::strong_consistency::recovered_raft_logs logs) {
                        return make_foreign(std::make_unique<service::strong_consistency::recovered_raft_logs>(std::move(logs)));
                    });
                }).get();

                startlog.info("replaying commit log - flushing memtables");
                db.invoke_on_all(&replica::database::flush_all_memtables).get();

                if (!tablet_metadata_loaded) {
                    // Without tablet metadata, no table of a tablet keyspace is
                    // loaded, and replay cannot tell which raft groups this shard
                    // hosts, so it skipped their writes and raft batches. Leave the
                    // segments to the next boot. Until they are deleted, the
                    // commitlog keeps every segment of this run too, and does not
                    // hold itself to its disk limit.
                    startlog.warn("Keeping the replayed commit log segments, since the tablet metadata failed to load. "
                            "Writes to tablet tables not flushed before this start are not visible until a later start replays them");
                } else {
                    supervisor::notify("replaying commit log - removing old commitlog segments");

                    auto groups = db::commitlog::split_segments_for_delete(std::move(paths), this_smp_shard_count());
                    db.invoke_on_all([&groups](auto& db) {
                        return db.commitlog()->delete_segments(std::move(groups[this_shard_id()]));
                    }).get();
                }
            }

            // Once stuff is replayed, we can empty RP:s from truncation records. 
            // This ensures we can't mis-mash older records with a newer crashed run.
            // I.e: never keep replay_positions alive across a restart cycle.
            // Segments kept for the next boot still need them: they keep its replay
            // from applying again the writes of a truncated table or a cleaned up tablet.
            if (tablet_metadata_loaded) {
                sys_ks.local().drop_truncation_rp_records().get();
                sys_ks.local().drop_all_commitlog_cleanup_records().get();
            }

            checkpoint(stop_signal, "cloning tablets in intra-node migration");
            ss.local().clone_tablets_in_intranode_migration().get();

            db.invoke_on_all([] (replica::database& db) {
                db.get_tables_metadata().for_each_table([] (table_id, lw_shared_ptr<replica::table> table) {
                    replica::table& t = *table;
                    t.enable_auto_compaction();
                });
            }).get();

            checkpoint(stop_signal, "starting column family API");
            api::set_server_column_family(ctx, db).get();
            auto stop_cf_api = defer_verbose_shutdown("column family API", [&ctx] {
                api::unset_server_column_family(ctx).get();
            });
            static seastar::sharded<memory_threshold_guard> mtg;
            mtg.start(cfg->large_memory_allocation_warning_threshold()).get();

            checkpoint(stop_signal, "initializing paxos store");
            static seastar::sharded<service::paxos::paxos_store> paxos_store;
            paxos_store.start(std::ref(sys_ks), std::ref(feature_service), std::ref(db), std::ref(mm)).get();
            auto stop_paxos_store = defer_verbose_shutdown("paxos store", [] {
                paxos_store.stop().get();
            });

            checkpoint(stop_signal, "initializing storage proxy RPC verbs");
            proxy.invoke_on_all(&service::storage_proxy::start_remote, std::ref(messaging), std::ref(gossiper), std::ref(mm), std::ref(sys_ks), std::ref(paxos_store), std::ref(group0_client), std::ref(tsm), std::ref(vbsm), std::ref(cluster_config_manager)).get();
            auto stop_proxy_handlers = defer_verbose_shutdown("storage proxy RPC verbs", [&proxy] {
                proxy.invoke_on_all(&service::storage_proxy::stop_remote).get();
            });
            // Keep group0 alive only until after local storage users stop, but abort
            // its raft server before closing storage proxy/paxos gates used by apply().
            auto stop_group0_service = defer_verbose_shutdown("group 0 service", [&group0_service] {
                sl_controller.local().abort_group0_operations();
                group0_service.abort_and_drain().get();
                group0_service.destroy();
            });
            auto stop_group0_usage_in_storage_service = defer_verbose_shutdown("group 0 usage in local storage", [&ss] {
                ss.local().wait_for_group0_stop().get();
            });
            early_stop_group0_usage_in_storage_service->cancel();
            early_stop_group0_service->cancel();

            // A startup that fails before do_drain() is registered must stop the strongly
            // consistent groups before group0 too, as do_drain() does.
            auto stop_sc_groups = defer_verbose_shutdown("strongly consistent groups", [&] {
                groups_manager.local().stop_all_shards().get();
            });
            early_stop_sc_groups->cancel();

            checkpoint(stop_signal, "starting hinted handoff manager");
            if (!hinted_handoff_enabled.is_disabled_for_all()) {
                hints_dir_initializer.ensure_rebalanced().get();
            }
            view_hints_dir_initializer.ensure_rebalanced().get();

            proxy.invoke_on_all([&lifecycle_notifier] (service::storage_proxy& local_proxy) {
                lifecycle_notifier.local().register_subscriber(&local_proxy);
            }).get();

            auto unsubscribe_proxy = defer_verbose_shutdown("unsubscribe storage proxy", [&proxy, &lifecycle_notifier] {
                proxy.invoke_on_all([&lifecycle_notifier] (service::storage_proxy& local_proxy) mutable {
                    return lifecycle_notifier.local().unregister_subscriber(&local_proxy);
                }).get();
            });

            auto get_cdc_metadata = [] (cdc::generation_service& svc) { return std::ref(svc.get_cdc_metadata()); };

            checkpoint(stop_signal, "starting CDC log service");
            static sharded<cdc::cdc_service> cdc;
            cdc.start(std::ref(proxy), sharded_parameter(get_cdc_metadata, std::ref(cdc_generation_service)), std::ref(mm_notifier)).get();
            auto stop_cdc_service = defer_verbose_shutdown("cdc log service", [] {
                cdc.stop().get();
            });

            checkpoint(stop_signal, "starting storage service", true);

            gossiper.local().register_(ss.local().shared_from_this());
            auto stop_listening = defer_verbose_shutdown("storage service notifications", [&gossiper, &ss] {
                gossiper.local().unregister_(ss.local().shared_from_this()).get();
            });

            gossiper.local().register_(mm.local().shared_from_this());
            auto stop_mm_listening = defer_verbose_shutdown("migration manager notifications", [&gossiper, &mm] {
                gossiper.local().unregister_(mm.local().shared_from_this()).get();
            });

            auto start_auth_service = [&mm] (sharded<auth::service>& auth_service, std::any& stop_auth_service, const char* what) {
                auth_service.invoke_on_all(&auth::service::start, std::ref(mm), std::ref(sys_ks)).get();

                stop_auth_service = defer_verbose_shutdown(what, [&auth_service] {
                    auth_service.stop().get();
                });
            };

            auto start_cql = [] (cql_transport::controller& controller, std::any& stop_cql, const char* what) {
                supervisor::notify(fmt::format("starting {}", what));
                controller.start_server().get();
                // FIXME -- this should be done via client hooks instead
                stop_cql = defer_verbose_shutdown(what, [&controller] {
                    controller.stop_server().get();
                });
            };

            // Each cql_processor gets its own smp_service_group, so that bouncing the
            // requests of one cannot exhaust the cross-shard concurrency of the other.
            auto start_cql_processor = [&] (sharded<cql_transport::cql_processor>& processor, maintenance_socket_enabled used_by_maintenance_socket) {
                smp_service_group_config bounce_request_smp_service_group_config;
                bounce_request_smp_service_group_config.max_nonlocal_requests = 5000;
                auto bounce_request_smp_service_group = create_smp_service_group(bounce_request_smp_service_group_config).get();
                processor.start(std::ref(qp), std::ref(messaging), std::ref(gossiper), std::ref(service_memory_limiter), bounce_request_smp_service_group, used_by_maintenance_socket).get();
            };

            sharded<cql_transport::cql_processor> maintenance_cql_processor;
            std::optional<cql_transport::controller> cql_maintenance_server_ctl;
            std::any stop_maintenance_auth_service;
            std::any stop_maintenance_cql_processor;
            std::any stop_maintenance_cql;

            auto make_auth_cfg = [&] {
                return auth::config {
                    .auth_superuser_name = cfg->auth_superuser_name(),
                    .auth_superuser_salted_password = cfg->auth_superuser_salted_password(),
                    .saslauthd_socket_path = cfg->saslauthd_socket_path(),
                    .auth_certificate_role_queries = cfg->auth_certificate_role_queries(),
                    .ldap_url_template = cfg->ldap_url_template(),
                    .ldap_attr_role = cfg->ldap_attr_role(),
                    .ldap_bind_dn = cfg->ldap_bind_dn(),
                    .ldap_bind_passwd = cfg->ldap_bind_passwd(),
                    .permissions_update_interval_in_ms = cfg->permissions_update_interval_in_ms,
                };
            };

            if (cfg->maintenance_socket() != "ignore") {
                checkpoint(stop_signal, "starting maintenance auth service");
                maintenance_auth_service.start(std::ref(qp), std::ref(group0_client),
                        auth::make_maintenance_socket_authorizer_factory(qp),
                        auth::make_maintenance_socket_authenticator_factory(qp, group0_client, mm, auth_cache),
                        auth::make_maintenance_socket_role_manager_factory(qp, group0_client, mm, auth_cache),
                        sharded_parameter(make_auth_cfg),
                        maintenance_socket_enabled::yes, std::ref(auth_cache)).get();

                start_cql_processor(maintenance_cql_processor, maintenance_socket_enabled::yes);
                stop_maintenance_cql_processor = defer_verbose_shutdown("maintenance CQL processor", [&maintenance_cql_processor] {
                    maintenance_cql_processor.stop().get();
                });

                cql_maintenance_server_ctl.emplace(maintenance_auth_service, mm_notifier, gossiper, qp, maintenance_cql_processor, service_memory_limiter, sl_controller, lifecycle_notifier, cluster_config_manager, timeout_cfg, *cfg, maintenance_cql_sg_stats_key, maintenance_socket_enabled::yes, dbcfg.statement_scheduling_group);

                start_auth_service(maintenance_auth_service, stop_maintenance_auth_service, "maintenance auth service");
            }

            checkpoint(stop_signal, "starting REST API");
            db::snapshot_ctl::config snap_cfg = {
                .backup_sched_group = dbcfg.backup_scheduling_group,
            };
            snapshot_ctl.start(std::ref(db), std::ref(proxy), std::ref(qp), std::ref(messaging), std::ref(task_manager), std::ref(sstm), snap_cfg).get();
            auto stop_snapshot_ctl = defer_verbose_shutdown("snapshots", [&snapshot_ctl] {
                snapshot_ctl.stop().get();
            });
            db.local().plug_snapshot_ctl(snapshot_ctl.local());

            auto backup_throughput_update = io_throughput_updater("backup", dbcfg.backup_scheduling_group, cfg->backup_io_throughput_mb_per_sec);

            api::set_server_snapshot(ctx, snapshot_ctl).get();
            auto stop_api_snapshots = defer_verbose_shutdown("snapshots API", [&ctx] {
                api::unset_server_snapshot(ctx).get();
            });

            api::set_server_tasks_compaction_module(ctx, db, snapshot_ctl).get();
            auto stop_tasks_api = defer_verbose_shutdown("tasks API", [&ctx] {
                api::unset_server_tasks_compaction_module(ctx).get();
            });

            api::set_server_commitlog(ctx, db).get();
            auto stop_commitlog_api = defer_verbose_shutdown("commitlog API", [&ctx] {
                api::unset_server_commitlog(ctx).get();
            });

            if (cfg->maintenance_mode()) {
                // Notify maintenance auth service that maintenance mode is starting
                maintenance_auth_service.invoke_on_all([](auth::service& svc) {
                    auth::set_maintenance_mode(svc);
                    return make_ready_future<>();
                }).get();

                start_cql(*cql_maintenance_server_ctl, stop_maintenance_cql, "maintenance native server");

                // Notify after the maintenance CQL server is listening, so that
                // clients can connect as soon as they receive this notification.
                checkpoint(stop_signal, "entering maintenance mode");

                ss.local().start_maintenance_mode().get();

                seastar::set_abort_on_ebadf(cfg->abort_on_ebadf());
                api::set_server_done(ctx).get();
                {
                    auto do_drain = defer_verbose_shutdown("local storage", [&ss] {
                        // Flush all memtables and stop ongoing compactions
                        ss.local().drain_on_shutdown().get();
                    });

                    stop_signal.ready();
                    startlog.info("Scylla version {} initialization completed (maintenance mode).", scylla_version());
                    stop_signal.wait().get();
                    startlog.info("Signal received; shutting down");
                }
                startlog.info("Scylla version {} shutdown complete.", scylla_version());
                _exit(0);
                return 0;
            }

            // Register storage_service to migration_notifier so we can update
            // pending ranges when keyspace is changed
            mm_notifier.local().register_listener(&ss.local());
            auto stop_mm_listener = defer_verbose_shutdown("storage service notifications", [&mm_notifier, &ss] {
                mm_notifier.local().unregister_listener(&ss.local()).get();
            });

            checkpoint(stop_signal, "starting sstables loader");
            sst_loader.start(std::ref(db), std::ref(ss), std::ref(mm), std::ref(messaging), std::ref(view_builder), std::ref(view_building_worker), std::ref(task_manager), std::ref(sstm), std::ref(sys_dist_ks), dbcfg.streaming_scheduling_group).get();
            auto stop_sst_loader = defer_verbose_shutdown("sstables loader", [&sst_loader] {
                sst_loader.stop().get();
            });
            api::set_server_sstables_loader(ctx, sst_loader).get();
            auto stop_sstl_api = defer_verbose_shutdown("sstables loader API", [&ctx] {
                api::unset_server_sstables_loader(ctx).get();
            });

            /*
             * FIXME. In bb07678346 commit the API toggle for autocompaction was
             * (partially) delayed until system prepared to join the ring. Probably
             * it was an overkill and it can be enabled earlier, even as early as
             * 'by default'. E.g. the per-table toggle was 'enabled' right after
             * the system keyspace started and nobody seemed to have any troubles.
             */
            db.local().enable_autocompaction_toggle();

            if (!group0_service.maintenance_mode() && sys_ks.local().bootstrap_complete() && group0_service.joined_group0()) {
                // The in-memory group0 state machine was enabled before non-system
                // keyspaces were loaded, so the state built from their schemas is
                // loaded only now.
                group0_service.reload_schema_dependent_state().get();
            }

            cluster_config_manager.local().refresh().get();

            sharded<cql_transport::cql_processor> cql_processor;
            start_cql_processor(cql_processor, maintenance_socket_enabled::no);
            auto stop_cql_processor = defer_verbose_shutdown("CQL processor", [&cql_processor] {
                cql_processor.stop().get();
            });

            // The forwarding verbs must be registered before messaging starts listening,
            // because this node may already lead Raft groups of strongly consistent tablets.
            sharded<cql_transport::cql_forwarding_service> cql_forwarding_service;
            cql_forwarding_service.start(std::ref(qp), std::ref(cql_processor), std::ref(auth_service), std::ref(sl_controller),
                    std::ref(messaging), cql_sg_stats_key).get();
            ss.local().set_forwarded_cql_requests_drain([&cql_forwarding_service] {
                return cql_forwarding_service.invoke_on_all(&cql_transport::cql_forwarding_service::drain);
            });
            auto stop_cql_forwarding_service = defer_verbose_shutdown("CQL forwarding service", [&ss, &cql_forwarding_service] {
                ss.local().set_forwarded_cql_requests_drain({});
                cql_forwarding_service.stop().get();
            });

            // By this point the in-memory group0 state machine is enabled and the
            // locally persisted group0 state has been applied:
            // - Restart path: setup_group0_if_exist() enabled it before loading
            //   non-system keyspaces (above).
            // - Join path: start_server_for_group0() is called with enable_sm_immediately=true
            //   in join_group0(), so the state machine is active from construction and
            //   the raft log is fully replayed synchronously during server startup.
            // As a result, tablet Raft groups are started using tablet metadata that is
            // at least as recent as the locally persisted version.
            // groups_manager::start() starts all these Raft groups, so when we begin
            // RPC messaging below, the system is ready to accept proxied requests
            // from other replicas.
            groups_manager.invoke_on_all([&recovered_raft_logs] (service::strong_consistency::groups_manager& m) {
                return m.start(recovered_raft_logs.empty() ? service::strong_consistency::recovered_raft_logs{}
                        : std::move(*recovered_raft_logs[this_shard_id()]));
            }).get();

            api::set_server_storage_service(ctx, ss, snapshot_ctl, archiver, group0_client).get();
            auto stop_ss_api = defer_verbose_shutdown("storage service API", [&ctx] {
                api::unset_server_storage_service(ctx).get();
            });

            with_scheduling_group(dbcfg.streaming_scheduling_group, [&] {
                return messaging.invoke_on_all([&] (auto& ms) {
                        return ms.start_listen(token_metadata.local(), [&gossiper] (gms::inet_address ip)  {
                            // #27429. When running with broadcast_address != rpc_address, topology gets
                            // confused if we can't resolve rpc/cql address as self.
                            if (ip == gossiper.local().get_broadcast_address() || ip == gossiper.local().get_cql_address()) {
                                return gossiper.local().my_host_id();
                            }
                            try {
                                return gossiper.local().get_host_id(ip);
                            } catch (...) {
                                startlog.debug("Could not resolve host id: {}, {:t}", ip, std::current_exception());
                                return locator::host_id{};
                            }
                        });
                    });
            }).get();

            api::set_server_client_routes(ctx, client_routes).get();
            auto stop_cr_api = defer_verbose_shutdown("client routes API", [&ctx] {
                api::unset_server_client_routes(ctx).get();
            });

            checkpoint(stop_signal, "starting batchlog manager");
            db::batchlog_manager_config bm_cfg;
            bm_cfg.replay_timeout = cfg->write_request_timeout_in_ms() * 1ms * 2;
            bm_cfg.replay_rate = cfg->batchlog_replay_throttle_in_kb() * 1000;
            bm_cfg.delay = std::chrono::milliseconds(cfg->ring_delay_ms());
            bm_cfg.replay_cleanup_after_replays = cfg->batchlog_replay_cleanup_after_replays();

            bm.start(std::ref(qp), std::ref(sys_ks), std::ref(feature_service), bm_cfg).get();
            auto stop_batchlog_manager = defer_verbose_shutdown("batchlog manager", [&bm] {
                bm.stop().get();
            });

            checkpoint(stop_signal, "join cluster");
            // Allow abort during join_cluster since bootstrap or replace
            // can take a long time.
            stop_signal.ready(true);
            with_scheduling_group(dbcfg.streaming_scheduling_group, [&] {
                return ss.local().join_cluster(proxy, service::start_hint_manager::yes, generation_number);
            }).get();
            stop_signal.ready(false);

            // Give the raft groups of strongly consistent tablets time to elect leaders before CQL opens.
            // They need gossip, started by join_cluster(), to reach each other. Don't wait in the Raft-based
            // recovery procedure, where replicas outside the new group 0 look dead and no leader can be elected.
            if (!cfg->recovery_leader.is_set()) {
                groups_manager.invoke_on_all([] (service::strong_consistency::groups_manager& m) -> future<> {
                    co_await m.wait_for_groups_to_start(lowres_clock::now() + std::chrono::seconds(30)).handle_exception([] (auto&& e) {
                        startlog.warn("Not all Raft groups started: {}", e);
                    });
                    // A replica which restarted may lack entries that the others committed
                    // while it was down. Until it has them, it can't help the leader commit
                    // new ones: with one more replica down, e.g. the next one in a rolling
                    // restart, the group may take no writes.
                    //
                    // This is a best-effort step. A failure won't prevent the start-up.
                    abort_on_expiry catch_up_aoe(lowres_clock::now() + std::chrono::seconds(30));
                    co_await m.catch_up_with_leaders(catch_up_aoe.abort_source());
                }).get();
            }

            // The node may have learned cluster config while joining. Wait for it to be
            // applied, so that what starts from here on, the protocol servers in particular,
            // starts with it.
            cluster_config_manager.local().refresh().get();
            db::initial_cluster_config::warn_if_differs_from_cluster(*cfg, sys_ks.local()).get();

            if (should_self_heal_service_levels_version) {
                checkpoint(stop_signal, "self-healing service levels version");
                self_heal_service_levels_version(sys_ks.local(), qp.local(), group0_client, gossiper.local(), stop_signal.as_local_abort_source());
            }

            // At this point, `locator::topology` should be stable, i.e. we should have complete information
            // about the layout of the cluster (= list of nodes along with the racks/DCs).
            startlog.info("Verifying that all of the keyspaces are RF-rack-valid");
            db.local().check_rf_rack_validity(token_metadata.local().get());

            startlog.info("Verifying that all of the tablet keyspaces use rack list replication factors");
            db.local().check_rack_list_everywhere(cfg->enforce_rack_list());

            // The table-based audit backend needs Raft (via join_cluster)
            // to create its keyspace and table.
            checkpoint(stop_signal, "starting audit storage");
            audit::audit::start_storage(*cfg).get();
            auto audit_storage_stop = defer([] noexcept {
                audit::audit::stop_storage().get();
            });

            if (cfg->maintenance_socket() != "ignore") {
                // Enable role operations now that node joined the cluster
                maintenance_auth_service.invoke_on_all([](auth::service& svc) {
                    return auth::ensure_role_operations_are_enabled(svc);
                }).get();

                start_cql(*cql_maintenance_server_ctl, stop_maintenance_cql, "maintenance native server");
            }

            archiver.invoke_on(0, [&] (db::pitr::archiver& a) { return a.start_archiving(group0_client); }).get();

            // Semantic validation of sstable compression parameters from config.
            // Adding here (i.e., after `join_cluster`) to ensure that the
            // required SSTABLE_COMPRESSION_DICTS cluster feature has been negotiated.
            const auto dicts_feature_enabled = bool(feature_service.local().sstable_compression_dicts);

            try {
                cfg->get_sstable_compression_user_table_options(dicts_feature_enabled).validate(
                        compression_parameters::dicts_feature_enabled(dicts_feature_enabled));
            } catch (const std::exception& e) {
                startlog.error("Invalid sstable_compression_user_table_options: {}", e.what());
                throw bad_configuration_error();
            }

            dictionary_service dict_service(
                dict_sampler,
                sys_ks.local(),
                rpc_dict_training_worker,
                group0_client,
                group0_service,
                stop_signal.as_local_abort_source(),
                feature_service.local(),
                dictionary_service::config{
                    .our_host_id = host_id,
                    .rpc_dict_training_min_time_seconds = cfg->rpc_dict_training_min_time_seconds,
                    .rpc_dict_training_min_bytes = cfg->rpc_dict_training_min_bytes,
                    .rpc_dict_training_when = cfg->rpc_dict_training_when,
                }
            );
            auto stop_dict_service = defer_verbose_shutdown("dictionary training", [&] {
                dict_service.stop().get();
            });

            auto sst_dict_autotrainer = sstable_dict_autotrainer(sst_dicts.local(), group0_client, sstable_dict_autotrainer::config{
                .tick_period_in_seconds = cfg->sstable_compression_dictionaries_autotrainer_tick_period_in_seconds,
                .retrain_period_in_seconds = cfg->sstable_compression_dictionaries_retrain_period_in_seconds,
                .min_dataset_bytes = cfg->sstable_compression_dictionaries_min_training_dataset_bytes,
                .min_improvement_factor = cfg->sstable_compression_dictionaries_min_training_improvement_factor,
            });
            auto stop_sst_dict_autotrainer = defer_verbose_shutdown("sstable_dict_autotrainer", [&] {
                sst_dict_autotrainer.stop().get();
            });

            checkpoint(stop_signal, "starting tracing");
            tracing.invoke_on_all(&tracing::tracing::start, std::ref(qp), std::ref(mm)).get();
            auto stop_tracing = defer_verbose_shutdown("tracing", [&tracing] {
                tracing.invoke_on_all(&tracing::tracing::shutdown).get();
            });

            startlog.info("SSTable data integrity checker is {}.",
                    cfg->enable_sstable_data_integrity_check() ? "enabled" : "disabled");

            // This implicitly depends on node joining the cluster (join_cluster())
            // with raft leader elected as only then service level mutation is put
            // into scylla_local table. Calling it here avoids starting new cluster with
            // older version only to immediately migrate it to the latest in the background.
            sl_controller.invoke_on_all([&qp, &group0_client] (qos::service_level_controller& controller) {
                controller.reload_distributed_data_accessor(qp.local(), group0_client);
            }).get();

            // Initialize virtual table in system_distributed keyspace after joining the cluster, so
            // that the keyspace is ready
            view_builder.invoke_on_all([] (db::view::view_builder& vb) {
                vb.init_virtual_table();
            }).get();

            // Reproducer of scylladb/scylladb#24792.
            auto i24792_reproducer = defer([] noexcept {
                if (utils::get_local_injector().enter("reload_service_level_cache_after_auth_service_is_stopped")) {
                    sl_controller.local().update_cache(qos::update_both_cache_levels::yes).get();
                }
            });

            utils::get_local_injector().inject("pause_before_starting_auth_service", utils::wait_for_message(5min)).get();

            checkpoint(stop_signal, "starting auth service");
            auth_service.start(std::ref(qp), std::ref(group0_client),
                    auth::make_authorizer_factory(cfg->authorizer(), qp),
                    auth::make_authenticator_factory(cfg->authenticator(), qp, group0_client, mm, auth_cache),
                    auth::make_role_manager_factory(cfg->role_manager(), qp, group0_client, mm, auth_cache),
                    sharded_parameter(make_auth_cfg),
                    maintenance_socket_enabled::no, std::ref(auth_cache)).get();

            std::any stop_auth_service;
            // Has to be called after node joined the cluster (join_cluster())
            // with raft leader elected as only then auth version mutation is put
            // in scylla_local table. This allows to know the version at auth service
            // startup also when creating a new cluster.
            start_auth_service(auth_service, stop_auth_service, "auth service");

            cql_forwarding_service.invoke_on_all([] (cql_transport::cql_forwarding_service& s) {
                s.set_auth_started();
            }).get();
            // Forwarded requests use auth_service, so they must finish before it stops.
            auto drain_cql_forwarding_service = defer_verbose_shutdown("forwarded CQL requests", [&cql_forwarding_service] {
                cql_forwarding_service.invoke_on_all(&cql_transport::cql_forwarding_service::drain).get();
            });

            utils::get_local_injector().inject("stop_after_starting_auth_service",
                [] { std::raise(SIGSTOP); });

            static sharded<db::pitr::history_uploader> pitr_history_uploader;
            pitr_history_uploader.start(db::pitr::history_uploader::config{.sched_group = dbcfg.backup_scheduling_group}, std::ref(qp), std::ref(group0_service),
                    std::ref(cluster_config_manager), std::ref(sstm), std::ref(archiver)).get();
            auto stop_pitr_history_uploader = defer_verbose_shutdown("point-in-time recovery history", [] {
                pitr_history_uploader.stop().get();
            });
            pitr_history_uploader.invoke_on(0, &db::pitr::history_uploader::start_uploading).get();

            static sharded<db::pitr::replayer> pitr_replayer;
            pitr_replayer.start(db::pitr::replayer::config{.sched_group = dbcfg.streaming_scheduling_group}, std::ref(db), std::ref(proxy),
                    std::ref(sstm), std::ref(cluster_config_manager), std::ref(token_metadata), std::ref(gossiper), std::ref(archiver), std::ref(pitr_history_uploader), std::ref(messaging),
                    std::ref(qp)).get();
            auto stop_pitr_replayer = defer_verbose_shutdown("point-in-time replay", [] {
                pitr_replayer.stop().get();
            });

            api::set_server_continuous_backup(ctx, pitr_replayer, pitr_history_uploader).get();
            auto stop_continuous_backup_api = defer_verbose_shutdown("continuous backup API", [&ctx] {
                api::unset_server_continuous_backup(ctx).get();
            });

            static sharded<db::pitr::restorer> pitr_restorer;
            pitr_restorer.start(std::ref(qp), std::ref(mm), std::ref(group0_service), std::ref(auth_service), std::ref(pitr_replayer), std::ref(ss), std::ref(task_manager)).get();
            auto stop_pitr_restorer = defer_verbose_shutdown("point-in-time restores", [] {
                pitr_restorer.stop().get();
            });
            pitr_restorer.invoke_on(0, &db::pitr::restorer::start_coordinator).get();

            static sharded<db::pitr::base_scheduler> pitr_base_scheduler;
            pitr_base_scheduler.start(std::ref(qp), std::ref(mm), std::ref(group0_service), std::ref(snapshot_ctl), std::ref(cluster_config_manager), std::ref(token_metadata), std::ref(gossiper)).get();
            auto stop_pitr_base_scheduler = defer_verbose_shutdown("point-in-time recovery snapshots", [] {
                pitr_base_scheduler.stop().get();
            });
            pitr_base_scheduler.invoke_on(0, &db::pitr::base_scheduler::start_scheduling).get();

            api::set_server_tablet_restore(ctx, sst_loader, pitr_restorer, qp).get();
            auto stop_tablet_restore_api = defer_verbose_shutdown("tablet restore API", [&ctx] {
                api::unset_server_tablet_restore(ctx).get();
            });

            api::set_server_authorization_cache(ctx, auth_service).get();
            auto stop_authorization_cache_api = defer_verbose_shutdown("authorization cache api", [&ctx] {
                api::unset_server_authorization_cache(ctx).get();
            });

            // Precondition: we can only call this after `auth::service` has been initialized and started on all shards.
            sl_controller.invoke_on_all([] (qos::service_level_controller& controller) {
                controller.register_auth_integration(auth_service.local());
            }).get();

            auto unregister_sl_controller_integration = defer([] noexcept {
                sl_controller.invoke_on_all([] (qos::service_level_controller& controller) {
                    return controller.unregister_auth_integration();
                }).get();
            });

            // update the service level cache after the SL data accessor and auth service are initialized.
            // This is a local read of system tables (service levels and roles) that seeds the cache once
            // at boot, independently of group0 log replay. Use the startup query context so it isn't bound
            // by the short user-facing timeout, which would otherwise abort startup on a spurious timeout.
            sl_controller.local().update_cache(qos::update_both_cache_levels::yes, qos::query_context::startup).get();

            sl_controller.invoke_on_all([&lifecycle_notifier] (qos::service_level_controller& controller) {
                lifecycle_notifier.local().register_subscriber(&controller);
            }).get();
            auto unsubscribe_sl_controller = defer_verbose_shutdown("service level controller subscription", [&lifecycle_notifier] {
                sl_controller.invoke_on_all([&lifecycle_notifier] (qos::service_level_controller& controller) {
                    return lifecycle_notifier.local().unregister_subscriber(&controller);
                }).get();
            });

            checkpoint(stop_signal, "starting load meter");
            load_meter.init(db, gossiper.local()).get();
            auto stop_load_meter = defer_verbose_shutdown("load meter", [&load_meter] {
                load_meter.exit().get();
            });

            api::set_load_meter(ctx, load_meter).get();
            auto stop_load_meter_api = defer_verbose_shutdown("load meter API", [&ctx] {
                api::unset_load_meter(ctx).get();
            });

            checkpoint(stop_signal, "starting cf cache hit rate calculator");
            cf_cache_hitrate_calculator.start(std::ref(db), std::ref(gossiper)).get();
            auto stop_cache_hitrate_calculator = defer_verbose_shutdown("cf cache hit rate calculator",
                    [&cf_cache_hitrate_calculator] {
                        return cf_cache_hitrate_calculator.stop().get();
                    }
            );
            cf_cache_hitrate_calculator.local().run_on(this_shard_id());

            checkpoint(stop_signal, "starting view update backlog broker");
            static sharded<service::view_update_backlog_broker> view_backlog_broker;
            view_backlog_broker.start(std::ref(proxy), std::ref(gossiper)).get();
            view_backlog_broker.invoke_on_all(&service::view_update_backlog_broker::start).get();
            auto stop_view_backlog_broker = defer_verbose_shutdown("view update backlog broker", [] {
                view_backlog_broker.stop().get();
            });

            checkpoint(stop_signal, "allow replaying hints");
            proxy.invoke_on_all(&service::storage_proxy::allow_replaying_hints).get();

            // Note: This is here because we can only start draining after we allow for replaying hints.
            //
            //       We want the draining to be started before exposing the API of hinted handoff to
            //       the user (note it happens in the following step in this file). That's a preventive
            //       measure to avoid situations when e.g. the user decides to change the host filter
            //       and effectively disable sending hints towards some nodes. Since we only drain hints
            //       for nodes that have left the cluster, we want to perform that before the user has
            //       the means to interrupt it in any way.
            //
            //       Lastly, note that this call does NOT await the draining. It only starts the draining
            //       process that will be taking place in the background. Thus, it does not slow down
            //       the initialization of the node.
            //
            //       See the logic of draining in `db::hints::internal::hint_sender` for more details
            //       of the semantics of the process of draining hints.
            supervisor::notify("Drain hints for nodes that have already left the cluster");
            proxy.invoke_on_all(&service::storage_proxy::drain_hints_for_left_nodes).get();

            api::set_hinted_handoff(ctx, proxy, gossiper).get();
            auto stop_hinted_handoff_api = defer_verbose_shutdown("hinted handoff API", [&ctx] {
                api::unset_hinted_handoff(ctx).get();
            });

#ifndef SCYLLA_BUILD_MODE_RELEASE
            api::set_hinted_handoff_test(ctx, proxy).get();
            auto stop_hinted_handoff_test_api = defer_verbose_shutdown("hinted handoff test API", [&ctx] {
                api::unset_hinted_handoff_test(ctx).get();
            });
#endif

            if (cfg->view_building()) {
                checkpoint(stop_signal, "Launching generate_mv_updates for non system tables");
                with_scheduling_group(dbcfg.streaming_scheduling_group, [] {
                    return view_update_generator.invoke_on_all(&db::view::view_update_generator::start);
                }).get();
            }

            if (cfg->view_building()) {
                checkpoint(stop_signal, "starting view builders");
                with_scheduling_group(dbcfg.streaming_scheduling_group, [&mm] {
                    return view_builder.invoke_on_all(&db::view::view_builder::start, std::ref(mm), utils::cross_shard_barrier());
                }).get();
            }
            auto drain_view_builder = defer_verbose_shutdown("draining view builders", [&] {
                view_builder.invoke_on_all(&db::view::view_builder::drain).get();
            });

            checkpoint(stop_signal, "starting view building worker's background fibers");
            with_scheduling_group(dbcfg.streaming_scheduling_group, [&] {
                return view_building_worker.local().init();
            }).get();
            auto drain_view_buiding_worker = defer_verbose_shutdown("draining view building worker", [&] {
                view_building_worker.invoke_on_all(&db::view::view_building_worker::drain).get();
            });

            api::set_server_view_builder(ctx, view_builder, gossiper).get();
            auto stop_vb_api = defer_verbose_shutdown("view builder API", [&ctx] {
                api::unset_server_view_builder(ctx).get();
            });

            sharded<alternator::expiration_service> es;
            std::any stop_expiration_service;

            // Start the expiration service on all shards.
            // This service is used both by Alternator (for its TTL feature)
            // and by CQL (for its per-row TTL feature).
            checkpoint(stop_signal, "starting the expiration service");
            es.start(seastar::sharded_parameter([] (const replica::database& db) { return db.as_data_dictionary(); }, std::ref(db)),
                         std::ref(proxy), std::ref(gossiper)).get();
            stop_expiration_service = defer_verbose_shutdown("expiration service", [&es] {
                es.stop().get();
            });
            with_scheduling_group(dbcfg.streaming_scheduling_group, [&es] {
                return es.invoke_on_all(&alternator::expiration_service::start);
            }).get();

            db.invoke_on_all(&replica::database::revert_initial_system_read_concurrency_boost).get();
            notify_set.notify_all(configurable::system_state::started).get();
            seastar::set_abort_on_ebadf(cfg->abort_on_ebadf());
            api::set_server_done(ctx).get();

            // Create controllers before drain_on_shutdown() below, so that it destructs
            // after drain stops them in stop_transport()
            // Register controllers after drain_on_shutdown() below, so that even on start
            // failure drain is called and stops controllers
            cql_transport::controller cql_server_ctl(auth_service, mm_notifier, gossiper, qp, cql_processor, service_memory_limiter, sl_controller, lifecycle_notifier, cluster_config_manager, timeout_cfg, *cfg, cql_sg_stats_key, maintenance_socket_enabled::no, dbcfg.statement_scheduling_group);

            api::set_server_service_levels(ctx, cql_server_ctl, qp).get();

            alternator::controller alternator_ctl(gossiper, proxy, sst_dicts, mm, sys_dist_ks, sys_ks, cdc_generation_service, service_memory_limiter, auth_service, sl_controller, vector_store_client, timeout_cfg, *cfg, dbcfg.statement_scheduling_group);

            // Register at_exit last, so that storage_service::drain_on_shutdown will be called first
            auto do_drain = defer_verbose_shutdown("local storage", [&ss] {
                ss.local().drain_on_shutdown().get();
            });

            auth_service.local().ensure_superuser_is_created().get();
            ss.local().register_protocol_server(cql_server_ctl, cfg->start_native_transport()).get();
            api::set_transport_controller(ctx, cql_server_ctl).get();
            auto stop_transport_controller = defer_verbose_shutdown("transport controller API", [&ctx] {
                api::unset_transport_controller(ctx).get();
            });

            api::set_thrift_controller(ctx).get();
            auto stop_thrift_controller = defer_verbose_shutdown("thrift controller API", [&ctx] {
                api::unset_thrift_controller(ctx).get();
            });

#ifndef SCYLLA_BUILD_MODE_RELEASE
            api::set_server_cql_server_test(ctx, cql_server_ctl).get();
            auto stop_cql_server_test_api = defer_verbose_shutdown("cql server API", [&ctx] {
                api::unset_server_cql_server_test(ctx).get();
            });
#endif

            if (bool enabled = cfg->alternator_port() || cfg->alternator_https_port()) {
                ss.local().register_protocol_server(alternator_ctl, enabled).get();
            }

            stop_signal.ready();
            supervisor::notify("serving");

            startlog.info("Scylla version {} initialization completed.", scylla_version());
            future<> after_init_fut = make_ready_future<>();
            if (after_init_func) {
                after_init_fut = after_init_func(cfg, stop_signal.as_sharded_abort_source());
            }
            stop_signal.wait().get();
            startlog.info("Signal received; shutting down");
            std::move(after_init_fut).get();
	    // At this point, all objects destructors and all shutdown hooks registered with defer() are executed
          } catch (const sleep_aborted&) {
            startlog.info("Startup interrupted");
            // This happens when scylla gets SIGINT in the middle of join_cluster(), so
            // just ignore it and exit normally
            _exit(0);
            return 0;
          } catch (const abort_requested_exception&) {
            startlog.info("Startup interrupted");
            // This happens when scylla gets SIGINT in the middle of join_cluster(), so
            // just ignore it and exit normally
            _exit(0);
            return 0;
          } catch (...) {
            startlog.error("Startup failed: {:t}", std::current_exception());
            // We should be returning 1 here, but the system is not yet prepared for orderly rollback of main() objects
            // and thread_local variables.
            _exit(1);
            return 1;
          }
          startlog.info("Scylla version {} shutdown complete.", scylla_version());

          // With -fprofile-generate, LLVM inserts an exit hook which saves the profile counters to disk.
          // So does BOLT's instrumentation.
          // But since we exit abruptly and skip those hooks, we have to trigger the dump manually.
          dump_performance_profiles();

          // We should be returning 0 here, but the system is not yet prepared for orderly rollback of main() objects
          // and thread_local variables.
          _exit(0);
          return 0;
        });
    });
  } catch (...) {
      // reactor may not have been initialized, so can't use logger
      fmt::print(std::cerr, "FATAL: Exception during startup, aborting: {:t}\n", std::current_exception());
      return 7; // 1 has a special meaning for upstart
  }
}

int main(int ac, char** av) {
    std::string exec_name;
    if (ac >= 2) {
        exec_name = av[1];
    }

    using main_func_type = std::function<int(int, char**)>;
    struct tool {
        std::string_view name;
        main_func_type func;
        std::string_view desc;
    };
    const tool tools[] = {
        {"server", scylla_main, "the scylladb server"},
        {"types", tools::scylla_types_main, "a command-line tool to examine values belonging to scylla types"},
        {"sstable", tools::scylla_sstable_main, "a multifunctional command-line tool to examine the content of sstables"},
        {"nodetool", tools::scylla_nodetool_main, "a command-line tool to administer local or remote ScyllaDB nodes"},
        {"local-file-key-generator", tools::scylla_local_file_key_generator_main, "a command-line tool to generate encryption at rest keys"},
        {"perf-fast-forward", perf::scylla_fast_forward_main, "run performance tests by fast forwarding the reader on this server"},
        {"perf-row-cache-update", perf::scylla_row_cache_update_main, "run performance tests by updating row cache on this server"},
        {"perf-tablets", perf::scylla_tablets_main, "run performance tests of tablet metadata management"},
        {"perf-load-balancing", perf::scylla_tablet_load_balancing_main, "run tablet load balancer tests"},
        {"perf-simple-query", perf::scylla_simple_query_main, "run performance tests by sending simple queries to this server"},
        {"perf-sstable", perf::scylla_sstable_main, "run performance tests by exercising sstable related operations on this server"},
        {"perf-sstable-datasets", perf::scylla_sstable_datasets_main, "compare sstable formats and compression on a dataset loaded from JSON lines"},
        {"perf-compaction-efficiency", perf::scylla_compaction_efficiency_main, "benchmark compaction strategy efficiency with simulated workloads"},
        {"perf-alternator", perf::alternator(scylla_main, &after_init_func), "run performance tests on full alternator stack"},
        {"perf-cql-raw", perf::perf_cql_raw(scylla_main, &after_init_func), "run performance tests using raw CQL protocol frames"}
    };

    main_func_type main_func;
    if (exec_name.empty() || exec_name[0] == '-') {
        main_func = scylla_main;
    } else if (auto tool = std::ranges::find_if(tools, [exec_name] (auto& tool) {
                               return tool.name == exec_name;
                           });
               tool != std::ranges::end(tools)) {
        main_func = tool->func;
        // shift args to consume the recognized tool name
        std::shift_left(av + 1, av + ac, 1);
        --ac;
    } else {
        fmt::print("error: unrecognized first argument: expected it to be \"server\", a regular command-line argument or a valid tool name (see `scylla --list-tools`), but got {}\n", exec_name);
        return 1;
    }

    // Even on the environment which causes errors during Scylla initialization,
    // "scylla --version" should be able to run without error.
    // To do so, we need to parse and execute these options before
    // initializing Scylla/Seastar classes.
    bpo::options_description preinit_description("Scylla options");
    bpo::variables_map preinit_vm;
    preinit_description.add_options()
        ("version", bpo::bool_switch(), "print version number and exit")
        ("build-id", bpo::bool_switch(), "print build-id and exit")
        ("build-mode", bpo::bool_switch(), "print build mode and exit")
        ("list-tools", bpo::bool_switch(), "list included tools and exit");
    auto preinit_parsed_opts = bpo::command_line_parser(ac, av).options(preinit_description).allow_unregistered().run();
    bpo::store(preinit_parsed_opts, preinit_vm);
    if (preinit_vm["version"].as<bool>()) {
        fmt::print("{}\n", scylla_version());
        return 0;
    }
    if (preinit_vm["build-id"].as<bool>()) {
        fmt::print("{}\n", get_build_id());
        return 0;
    }
    if (preinit_vm["build-mode"].as<bool>()) {
        fmt::print("{}\n", scylla_build_mode());
        return 0;
    }
    if (preinit_vm["list-tools"].as<bool>()) {
        for (auto& tool : tools) {
            fmt::print("{} - {}\n", tool.name, tool.desc);
        }
        return 0;
    }

    // We have to override p11-kit config path before p11-kit initialization.
    // And the initialization will invoke on seastar initialization, so it has to
    // be before app.run()
    // #3583 - need to potentially ensure this for tools as well, since at least
    // sstable* might need crypto libraries.
    auto scylla_path = fs::read_symlink(fs::path("/proc/self/exe")); // could just be argv[0] I guess...
    auto p11_trust_paths_from_env = std::getenv("SCYLLA_P11_TRUST_PATHS");
    auto trust_module_path = scylla_path.parent_path().parent_path().append("libreloc/pkcs11/p11-kit-trust.so");
    if (fs::exists(trust_module_path) && p11_trust_paths_from_env) {
        gnutls_pkcs11_init(GNUTLS_PKCS11_FLAG_MANUAL, nullptr);
        auto trust_config = fmt::format("p11-kit:paths={} trusted=yes", p11_trust_paths_from_env);
        auto ret = gnutls_pkcs11_add_provider(trust_module_path.string().c_str(), trust_config.c_str());
        if (ret != GNUTLS_E_SUCCESS) {
            startlog.warn("Could not initialize p11-kit trust module: {}\n", gnutls_strerror(ret));
        }
    }

    return main_func(ac, av);
}
