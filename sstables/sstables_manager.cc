/*
 * Copyright (C) 2019-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <seastar/coroutine/parallel_for_each.hh>
#include <seastar/coroutine/switch_to.hh>
#include <algorithm>
#include <cctype>
#include <cmath>
#include <compare>
#include <numeric>
#include <optional>
#include <ranges>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include "utils/log.hh"
#include "utils/error_injection.hh"
#include "sstables/sstables_manager.hh"
#include "sstables/sstable_directory.hh"
#include "sstables/sstables_registry.hh"
#include "sstables/partition_index_cache.hh"
#include "sstables/sstables.hh"
#include "sstables/parquet/mapping.hh"
#include "sstables/parquet/writer.hh"
#include "object_storage_client.hh"
#include "data_dictionary/data_dictionary.hh"
#include "db/cluster_config_manager.hh"
#include "db/cluster_config_registry.hh"
#include "db/config.hh"
#include "db/object_storage_endpoint_param.hh"
#include "view_info.hh"
#include "gms/feature.hh"
#include "gms/feature_service.hh"
#include "utils/assert.hh"
#include "utils/http.hh"
#include "exceptions/exceptions.hh"

// Defined in replica/distributed_loader.cc.
bool is_internal_keyspace(std::string_view name);

namespace sstables {

logging::logger smlogger("sstables_manager");

// The table scope of a new sstable of the table with schema `s`. A view has no
// table scope of its own (CQL rejects cluster config options on views), so it
// follows the table scope of its base table. A secondary index is a view too.
static db::cluster_config_manager::lookup_context table_lookup_context(const schema& s) {
    return db::cluster_config_manager::lookup_context{
        .keyspace_name = s.ks_name(),
        .table_name = s.is_view() ? s.view_info()->base_name() : s.cf_name(),
    };
}

// The size in bytes that the cluster config option `name`, in KiB, resolves to
// in `ctx`. Without the cluster config manager, the option has its default.
static uint64_t resolve_parquet_size(const db::cluster_config_manager* ccm, std::string_view name,
        const db::cluster_config_manager::lookup_context& ctx) {
    const auto* opt = db::cluster_config_registry::find(name);
    if (!opt) {
        on_internal_error(smlogger, fmt::format("the cluster config option {} is not registered", name));
    }
    const int64_t kib = ccm ? ccm->resolve_integer_config(*opt, ctx) : db::cluster_config_registry::to_integer(*opt, std::nullopt);
    // A stored value passed the range check of the option. The writer clamps
    // a larger value written out of band.
    return uint64_t(std::max<int64_t>(kib, 0)) << 10;
}

const storage& atomic_deletion::get_storage(const std::vector<shared_sstable>& ssts) {
    auto& storage = ssts.front()->get_storage();
    for (const auto& sst : ssts | std::views::drop(1)) {
        auto& other_storage = sst->get_storage();
        if (storage != other_storage) {
            on_internal_error(smlogger, fmt::format(
                    "atomic_deletion created with SSTables from different storage contexts: front={} front_storage={} offending={} offending_storage={}",
                    ssts.front()->get_filename(), storage.prefix(),
                    sst->get_filename(), other_storage.prefix()));
        }
    }
    return storage;
}

atomic_deletion::atomic_deletion(std::vector<shared_sstable> ssts)
    : _ssts(std::move(ssts))
    , _storage(_ssts.empty() ? nullptr : &get_storage(_ssts))
    , _impl(_storage ? _storage->make_atomic_deletion_impl() : nullptr) {
}

future<> atomic_deletion::commit() {
    if (empty()) {
        co_return;
    }
    if (utils::get_local_injector().enter("delete_atomically_before_prepare")) {
        throw std::runtime_error("delete_atomically_before_prepare");
    }
    co_await _impl->commit(_ssts);
    utils::get_local_injector().inject("delete_atomically_after_prepare",
            [] { throw std::runtime_error("delete_atomically_after_prepare"); });
}

future<> atomic_deletion::execute() noexcept {
    if (empty()) {
        co_return;
    }
    try {
        co_await coroutine::parallel_for_each(_ssts, [this] (shared_sstable sst) {
            return sst->unlink(this);
        });
        utils::get_local_injector().inject("delete_atomically_after_unlink",
                [] { throw std::runtime_error("delete_atomically_after_unlink"); });
        co_await _impl->finalize();
    } catch (...) {
        // After commit(), the SSTables will be deleted even after a crash.
        smlogger.warn("SSTables deletion failed after commit: {:t}. Will be retried on restart.", std::current_exception());
    }
}

// The default of the cluster config option parquet_writer_memory_fraction.
static double default_parquet_writer_memory_fraction() {
    const auto* opt = db::cluster_config_registry::find(db::cluster_config_registry::option_name::parquet_writer_memory_fraction);
    if (!opt) {
        on_internal_error(smlogger, "the cluster config option parquet_writer_memory_fraction is not registered");
    }
    return db::cluster_config_registry::to_floating_point(*opt, std::nullopt);
}

sstables_manager::sstables_manager(
    sstring name, db::large_data_handler& large_data_handler, db::corrupt_data_handler& corrupt_data_handler, struct config cfg, gms::feature_service& feat, cache_tracker& ct, directory_semaphore& dir_sem,
    noncopyable_function<locator::host_id()>&& resolve_host_id, sstable_compressor_factory& compressor_factory, const abort_source& abort, std::vector<file_io_extension*> file_io_extensions, scheduling_group maintenance_sg, storage_manager* shared)
    : _storage(shared)
    , _large_data_handler(large_data_handler)
    , _corrupt_data_handler(corrupt_data_handler)
    , _config(std::move(cfg))
    , _file_io_extensions(std::move(file_io_extensions))
    , _features(feat)
    , _cache_tracker(ct)
    , _sstable_metadata_concurrency_sem(
        max_count_sstable_metadata_concurrent_reads,
        max_memory_sstable_metadata_concurrent_reads(_config.available_memory),
        fmt::format("sstables_manager_{}", name),
        std::numeric_limits<size_t>::max(),
        utils::updateable_value(std::numeric_limits<uint32_t>::max()),
        utils::updateable_value(std::numeric_limits<uint32_t>::max()),
        utils::updateable_value(uint32_t(1)),
        utils::updateable_value(0.0f),
        reader_concurrency_semaphore::register_metrics::no,
        reader_concurrency_semaphore_shared_pool::empty_pool())
    , _dir_semaphore(dir_sem)
    , _resolve_host_id(std::move(resolve_host_id))
    , _maintenance_sg(std::move(maintenance_sg))
    , _compressor_factory(compressor_factory)
    , _abort(abort)
    , _signal_gate("sstables_manager::signal")
{
    set_parquet_writer_memory_fraction(default_parquet_writer_memory_fraction());
    _components_reloader_status = components_reclaim_reload_fiber();

    if (_config.register_metrics) {
        namespace sm = seastar::metrics;
        const auto manager_label = sm::label("manager")(name);
        _metrics.add_group("sstables_manager", {
            sm::make_gauge("parquet_active_writers", [this] { return _active_parquet_writers; },
                    sm::description("The number of writers of Parquet Data files that share the writer memory budget"), {manager_label}),
            sm::make_gauge("parquet_writer_memory_budget", [this] { return parquet_writer_memory_budget(); },
                    sm::description("The memory, in bytes, that the writers of Parquet Data files share for their row group buffers"), {manager_label}),
            sm::make_gauge("parquet_writer_memory_used", [this] { return _parquet_writer_memory_used; },
                    sm::description("The memory, in bytes, that the writers of Parquet Data files reported to hold"), {manager_label}),
            sm::make_gauge("parquet_row_group_target", [this] {
                        // An empty lookup context resolves at the cluster scope.
                        const db::cluster_config_manager::lookup_context cluster{};
                        return parquet_row_group_target(
                                resolve_parquet_size(_cluster_config_manager, db::cluster_config_registry::option_name::parquet_page_set_size_in_kb, cluster),
                                resolve_parquet_size(_cluster_config_manager, db::cluster_config_registry::option_name::parquet_row_group_size_in_kb, cluster));
                    },
                    sm::description("The row group target, in bytes, of a writer of Parquet Data files of a table with the sizes of the cluster scope"), {manager_label}),
        });
    }
}

sstables_manager::~sstables_manager() {
    SCYLLA_ASSERT(_closing);
    SCYLLA_ASSERT(_active.empty());
    SCYLLA_ASSERT(_undergoing_close.empty());
}

void sstables_manager::subscribe(sstables_manager_event_handler& handler) {
    handler.subscribe(_signal_source.connect([this, &handler] (sstables::generation_type gen, notification_event_type event) mutable -> future<> {
        if (auto gh = _signal_gate.try_hold()) {
            // Note: the slot must not touch its captures after suspending.
            // The connection, and with it this closure, may be gone by the
            // time it is resumed.
            co_await handler.notify(gen, event);
        }
    }));
}

using osp = db::object_storage_endpoint_param;

storage_manager::object_storage_endpoint::object_storage_endpoint(db::object_storage_endpoint_param ep)
    : cfg(ep)
{}

static sstring client_address(const osp& ep) {
    return format("{}:{}", ep.type(), ep.endpoint());
}

// Every scheduling group that sends S3 requests of its own. A request from any other
// group shares the general pool below, unless object_storage_connections names it.
static const s3::group_connections default_group_connections = {
    {"service_levels", 128},
    {"memtable", 16},
    {"memtable_to_cache", 8},
    {"compaction", 16},
    {"maintenance_compaction", 16},
    {"streaming", 64},
    {"backup", 32},
    // The commitlog itself is never in object storage, but the archiver of
    // continuous backup, which uploads it, uses the same scheduling group.
    {"commitlog", 8},
    {"maintenance", 16},
    // Shared by every group with no entry of its own; utils/s3/client.cc falls back to it.
    // main is one of them: it reaches object storage only while loading sstables at startup,
    // so it gets the shared pool rather than one that sits idle for the node's whole life.
    {std::string(s3::general_pool_name), 16},
};

// The option's value is a budget for the whole shard, not a per-pool cap, so it is
// spread over the table above in that table's own proportions. A value equal to the
// default still counts, which is why this asks whether the option was set at all.
static std::optional<unsigned> deprecated_per_shard_budget(const db::config& cfg) {
    if (!cfg.object_storage_connections_per_shard.is_set()) {
        return std::nullopt;
    }
    return cfg.object_storage_connections_per_shard();
}

// The option is a ceiling for the whole shard, so the built-in table is squeezed or
// expanded to land on it exactly: every pool keeps one connection and the remainder
// is handed out in the table's own proportions, largest share first. Ties break on
// the name, so the result does not depend on the map's iteration order. A pool capped
// at zero would wait forever for a connection nothing creates (http::client only
// broadcasts when one is returned), so a budget below one per pool is raised to that.
static s3::group_connections scale_to_budget(const s3::group_connections& built_in, unsigned budget) {
    const auto total = std::accumulate(built_in.begin(), built_in.end(), uint64_t(0),
            [] (uint64_t sum, const auto& e) { return sum + e.second; });
    const auto pools = built_in.size();

    s3::group_connections scaled;
    if (budget < pools) {
        for (const auto& group : built_in | std::views::keys) {
            scaled[group] = 1;
        }
        return scaled;
    }

    // What each pool lost to flooring its share, and which pool lost it.
    struct leftover {
        uint64_t remainder;
        std::string pool;

        bool operator==(const leftover&) const = default;
        // Largest remainder first: a pool that fell further short of a whole connection
        // has the better claim on a leftover one. Equal remainders go by pool name, so
        // the split depends only on the table and not on the order the map yields it in.
        std::strong_ordering operator<=>(const leftover& o) const {
            if (auto cmp = o.remainder <=> remainder; cmp != 0) {
                return cmp;
            }
            return pool <=> o.pool;
        }
    };
    std::vector<leftover> leftovers;
    leftovers.reserve(pools);

    const uint64_t shared = budget - pools;
    uint64_t assigned = 0;
    for (const auto& [group, limit] : built_in) {
        const uint64_t share = limit * shared;
        scaled[group] = 1 + share / total;
        assigned += share / total;
        leftovers.emplace_back(share % total, group);
    }
    std::ranges::sort(leftovers);
    for (uint64_t i = 0; i < shared - assigned; i++) {
        scaled[leftovers[i].pool]++;
    }
    return scaled;
}

// Both options are live-updatable, so the table is rebuilt from whatever they hold now.
// named_value commits the new value before it notifies observers but assigns _source
// after, so is_set() still reports the old state inside a callback. The per-shard
// observer therefore hands the budget in: that the callback ran is itself the proof
// the option was set.
static s3::group_connections make_group_connections(const db::config& cfg, std::optional<unsigned> budget_override = std::nullopt) {
    const auto& overrides = cfg.object_storage_connections();
    auto per_shard_budget = budget_override ? budget_override : deprecated_per_shard_budget(cfg);
    if (overrides.empty() && per_shard_budget) {
        auto connections = scale_to_budget(default_group_connections, per_shard_budget.value());
        auto scaled = std::accumulate(connections.begin(), connections.end(), 0u,
                [] (unsigned sum, const auto& e) { return sum + e.second; });
        smlogger.warn("object_storage_connections_per_shard is deprecated; its value {} is spread over the {} built-in "
                "pools in their own proportions, giving {} connections per shard in total{}. Set "
                "object_storage_connections to cap the pools directly.",
                per_shard_budget.value(), connections.size(), scaled,
                scaled > per_shard_budget.value() ? " - the budget is too small to honor, every pool needs one connection" : "");
        return connections;
    }
    auto connections = default_group_connections;
    for (const auto& [group, limit] : overrides) {
        // A pool capped at zero can never connect, so it would hang rather than fail.
        if (limit == 0) {
            throw std::invalid_argument(fmt::format("object_storage_connections: '{}' is 0, expected a positive integer", group));
        }
        // Any name is accepted, because a scheduling group may be named after something not in
        // the table. A misspelled built-in pool is therefore silent: it caps nothing and leaves
        // the pool it was meant for at its default, so say so rather than let it pass.
        if (!default_group_connections.contains(group)) {
            smlogger.warn("object_storage_connections names '{}', which is not a built-in pool. It caps a pool only if "
                    "a scheduling group of that name sends S3 requests; check the spelling if a built-in pool was meant.",
                    group);
        }
        connections[group] = limit;
    }
    return connections;
}

storage_manager::storage_manager(const db::config& cfg, config stm_cfg)
    : _object_storage_clients_memory(stm_cfg.object_storage_clients_memory)
    , _group_connections(make_group_connections(cfg))
    , _config_updater(std::make_unique<config_updater_sync>(cfg, *this))
    , _connections_updater(std::make_unique<connections_updater_sync>(cfg, *this))
{
    for (auto& e : cfg.object_storage_endpoints()) {
        _object_storage_endpoints.emplace(std::make_pair(e.key(), e));
        add_address(e);
    }

    if (!stm_cfg.skip_metrics_registration) {
        namespace sm = seastar::metrics;
        metrics.add_group("object_storage", {
            sm::make_gauge("memory_usage", [this, limit = stm_cfg.object_storage_clients_memory] { return limit - _object_storage_clients_memory.available_units(); },
                    sm::description("Total number of bytes consumed by object storage client"), {}),
        });
    }
}

future<> storage_manager::stop() {
    // A config update must not change the clients while the loops below suspend.
    _config_updater.reset();
    // Waits until every table_directories_ref is destroyed, and the removals
    // of directories that they started are done.
    co_await _table_directories_gate.close();
    for (auto ep : _address_clients) {
        if (ep.second.client != nullptr) {
            co_await ep.second.client->close();
        }
    }
    for (auto& client : _retired_clients) {
        co_await client->close();
    }
}

void storage_manager::add_address(const db::object_storage_endpoint_param& ep) {
    _address_clients.try_emplace(client_address(ep), ep);
}

shared_ptr<sstables::object_storage_client> storage_manager::get_address_client(const sstring& address) {
    auto found = _address_clients.find(address);
    if (found == _address_clients.end()) {
        throw std::invalid_argument(format("no object-storage endpoint has the address {}", address));
    }
    auto& ac = found->second;
    if (ac.client == nullptr) {
        ac.client = make_object_storage_client(ac.cfg, _object_storage_clients_memory, [&ct = container(), address] {
            return ct.local().get_address_client(address);
        }, _group_connections);
    }
    return ac.client;
}

// The path of the directory of a table relative to its data directory,
// `<keyspace>/<table>-<id>`. See make_table_storage_options().
static sstring table_directories_key(const std::filesystem::path& table_dir) {
    return (table_dir.parent_path().filename() / table_dir.filename()).native();
}

auto storage_manager::use_table_directories(table_id id, const std::filesystem::path& table_dir) -> table_directories_state_ptr {
    if (this_shard_id() != 0) {
        on_internal_error(smlogger, "The directories of tables are tracked on shard 0");
    }
    auto key = table_directories_key(table_dir);
    auto& ts = _table_directories[key];
    if (!ts) {
        ts = make_lw_shared<table_directories_state>();
        ts->key = std::move(key);
        ts->id = id;
    }
    ++ts->pins;
    return ts;
}

future<> storage_manager::unuse_table_directories(table_directories_state_ptr ts) noexcept {
    try {
        // The check is made under the lock, so it sees the result of a
        // creation or a removal of the directories that is in progress.
        auto units = co_await get_units(ts->lock, 1);
        if (ts->refs == 0 && ts->remove_dirs_when_unreferenced) {
            co_await utils::get_local_injector().inject("storage_manager_remove_table_directories_wait", utils::wait_for_message(std::chrono::seconds(60)));
            for (const auto& dir : ts->dirs) {
                try {
                    smlogger.info("Removing the directory {} of dropped table {}", dir, ts->id);
                    co_await remove_table_directory_if_has_no_snapshots(dir);
                } catch (...) {
                    smlogger.warn("Failed to remove the directory {} of dropped table {}: {}", dir, ts->id, std::current_exception());
                }
            }
            ts->created = false;
            ts->remove_dirs_when_unreferenced = false;
        }
    } catch (...) {
        smlogger.warn("Failed to remove the directories of dropped table {}: {}", ts->id, std::current_exception());
    }
    // An operation that came during the removal keeps the state. If it adds
    // a reference, it creates the directories again.
    if (--ts->pins == 0 && ts->refs == 0) {
        // Every fiber that holds the state holds a pin on it, and only the
        // last pin erases it. So the state is still in the map.
        auto it = _table_directories.find(ts->key);
        if (it != _table_directories.end() && it->second == ts) {
            _table_directories.erase(it);
        } else [[unlikely]] {
            on_internal_error_noexcept(smlogger, format("The state of the table directory {} is not in the map", ts->key));
        }
        ts->unused.set_value();
    }
}

// See table_storage_handle.hh.
class table_directories_ref {
    storage_manager& _sm;
    storage_manager::table_directories_state_ptr _ts;
    // Makes storage_manager::stop() wait for the destructor.
    gate::holder _holder;
public:
    table_directories_ref(storage_manager& sm, storage_manager::table_directories_state_ptr ts, gate::holder holder) noexcept
        : _sm(sm)
        , _ts(std::move(ts))
        , _holder(std::move(holder))
    {
        ++_ts->refs;
    }
    table_directories_ref(const table_directories_ref&) = delete;
    table_directories_ref& operator=(const table_directories_ref&) = delete;
    ~table_directories_ref() {
        --_ts->refs;
        // If this was the last reference and the table was dropped, the
        // directories are removed now. The removal waits for the lock and
        // for the disk, so it runs in the background, as an operation on the
        // state. It takes the gate holder over.
        ++_ts->pins;
        (void)_sm.unuse_table_directories(std::move(_ts)).finally([holder = std::move(_holder)] {});
    }
};

future<table_directories_ref_ptr> storage_manager::acquire_table_directories(table_id id, std::vector<std::filesystem::path> dirs) {
    auto ts = use_table_directories(id, dirs.front());
    table_directories_ref_ptr ref;
    std::exception_ptr ex;
    try {
        utils::get_local_injector().enter("storage_manager_acquire_table_directories");
        auto holder = _table_directories_gate.hold();
        // Waits for the removal of the directories of a dropped table with
        // the same directory, if one is running.
        auto units = co_await get_units(ts->lock, 1);
        ts->dirs = std::move(dirs);
        if (!ts->created) {
            co_await init_table_directories(ts->dirs);
            ts->created = true;
        }
        // The flag is cleared only after the reference is made, which can
        // fail. Without a reference, nothing would remove the directories
        // of a dropped table.
        ref = make_foreign(std::make_unique<table_directories_ref>(*this, ts, std::move(holder)));
        ts->remove_dirs_when_unreferenced = false;
    } catch (...) {
        ex = std::current_exception();
    }
    co_await unuse_table_directories(std::move(ts));
    if (ex) {
        std::rethrow_exception(std::move(ex));
    }
    co_return ref;
}

future<> storage_manager::drop_table_directories(table_id id, std::vector<std::filesystem::path> dirs) {
    auto ts = use_table_directories(id, dirs.front());
    try {
        // The state of the directories is changed only under the lock, so
        // that a creation or a removal that is in progress, which reads
        // `dirs` and the flags across suspension points, sees no change.
        auto units = co_await get_units(ts->lock, 1);
        ts->remove_dirs_when_unreferenced = true;
        ts->dirs = std::move(dirs);
    } catch (...) {
        smlogger.warn("Failed to mark the directories of table {} as dropped: {}", id, std::current_exception());
    }
    // Removes the directories now if they have no reference.
    co_await unuse_table_directories(std::move(ts));
}

future<bool> storage_manager::remove_table_directory_if_unused(table_id id, std::filesystem::path table_dir) {
    auto ts = use_table_directories(id, table_dir);
    bool unused = false;
    try {
        auto units = co_await get_units(ts->lock, 1);
        // Other operations in progress don't keep the directories in use. For
        // example, clear_snapshot() calls this for the directory of the
        // table in each data directory in parallel.
        unused = ts->refs == 0;
        if (unused) {
            smlogger.info("Removing the directory {} of dropped table {}", table_dir, id);
            co_await remove_table_directory_if_has_no_snapshots(table_dir);
            ts->created = false;
            // remove_dirs_when_unreferenced stays as it is. It covers the
            // directory of the table in every data directory, and only one
            // of them is removed here. If it is set,
            // unuse_table_directories() below removes the others, and finds
            // this one gone.
        }
    } catch (...) {
        smlogger.warn("Failed to remove the directory {} of dropped table {}: {}", table_dir, id, std::current_exception());
    }
    co_await unuse_table_directories(std::move(ts));
    co_return unused;
}

future<> storage_manager::await_table_directories_unused(table_id id) {
    std::vector<shared_future<>> unused;
    for (const auto& [key, ts] : _table_directories) {
        if (ts->id == id) {
            unused.emplace_back(ts->unused.get_shared_future());
        }
    }
    for (auto& f : unused) {
        co_await f.get_future();
    }
}

const db::object_storage_endpoint_param& storage_manager::get_endpoint(const sstring& endpoint) const {
    auto found = _object_storage_endpoints.find(endpoint);
    if (found == _object_storage_endpoints.end()) {
        smlogger.error("unable to find {} in configured object-storage endpoints", endpoint);
        throw std::invalid_argument(format("endpoint {} not found", endpoint));
    }
    return found->second;
}

shared_ptr<sstables::object_storage_client> storage_manager::get_endpoint_client(sstring endpoint) {
    return get_address_client(client_address(get_endpoint(endpoint)));
}

sstring storage_manager::get_endpoint_type(sstring endpoint) {
    return get_endpoint(endpoint).type();
}

bool storage_manager::is_known_endpoint(sstring endpoint, sstring type) const {
    auto it = _object_storage_endpoints.find(endpoint);
    return it != _object_storage_endpoints.end() && (type == "" || it->second.is_storage_of_type(type));
}

std::vector<sstring> storage_manager::endpoints(sstring type) const noexcept {
    return _object_storage_endpoints | std::views::filter([&type] (auto& ep) {
        return type == "" || ep.second.is_storage_of_type(type);
    }) | std::views::keys | std::ranges::to<std::vector>();
}

storage_manager::config_updater_sync::config_updater_sync(const db::config& cfg, storage_manager& sstm)
    : observer(cfg.object_storage_endpoints.observe([&sstm, &cfg] (const std::vector<db::object_storage_endpoint_param>&) {
        // Sync part: runs atomically in the current reactor turn 
        // Update _object_storage_endpoints so that any subsequent call to
        // get_endpoint_client() immediately sees the new configuration.
        // Each client's update_config_sync() replaces its credentials; S3
        // fetches the new ones in a client-local gated fiber.
        std::unordered_set<sstring> updates;
        std::unordered_set<sstring> addresses;
        for (auto& e : cfg.object_storage_endpoints()) {
            auto endpoint = e.key();
            smlogger.info("config_updater: endpoint={}, config={}", endpoint, e);
            updates.insert(endpoint);
            auto address = client_address(e);
            auto known = sstm._address_clients.find(address);
            if (addresses.insert(address).second && known != sstm._address_clients.end()) {
                // An update drops the client's credentials and fetches them again.
                if (known->second.client && !known->second.cfg.same_client_settings(e)) {
                    known->second.client->update_config_sync(e);
                }
                known->second.cfg = e;
            } else {
                sstm.add_address(e);
            }
            sstm._object_storage_endpoints.insert_or_assign(endpoint, e);
        }
        std::erase_if(sstm._object_storage_endpoints, [&updates](const auto& e) {
            return !updates.contains(e.first);
        });
        for (auto it = sstm._address_clients.begin(); it != sstm._address_clients.end();) {
            if (addresses.contains(it->first)) {
                ++it;
                continue;
            }
            // A client is never reused across a drop: an entry added back later, under
            // this address or this name, gets a new client built from its own config.
            if (auto& client = it->second.client) {
                sstm._retired_clients.push_back(std::move(client));
            }
            it = sstm._address_clients.erase(it);
        }
    }))
{}

// Either option can change the caps, so both rebuild the whole table. The observer
// runs after the new value is committed, so the config is read rather than passed in.
void storage_manager::reload_group_connections(const db::config& cfg, std::optional<unsigned> budget_override) {
    s3::group_connections connections;
    try {
        connections = make_group_connections(cfg, budget_override);
    } catch (...) {
        smlogger.error("connections_updater: ignoring connection limit update: {}", std::current_exception());
        return;
    }
    smlogger.info("connections_updater: updating connection limits to {}", connections);
    _group_connections = std::move(connections);
    for (auto& [address, ep] : _address_clients) {
        if (ep.client) {
            ep.client->update_group_connections(_group_connections);
        }
    }
}

storage_manager::connections_updater_sync::connections_updater_sync(const db::config& cfg, storage_manager& sstm)
    : connections_observer(cfg.object_storage_connections.observe([&sstm, &cfg] (const std::unordered_map<sstring, unsigned>&) {
        sstm.reload_group_connections(cfg);
    }))
    , per_shard_observer(cfg.object_storage_connections_per_shard.observe([&sstm, &cfg] (const unsigned& new_budget) {
        sstm.reload_group_connections(cfg, new_budget);
    }))
{}

sstables::sstable::version_types sstables_manager::get_highest_supported_format() const noexcept {
     if (_features.mu_sstable) {
         return sstable_version_types::mu;
     } else if (_features.mt_sstable) {
         return sstable_version_types::mt;
     } else if (_features.ms_sstable) {
         return sstable_version_types::ms;
     } else {
         return sstable_version_types::me;
     }
}

sstables::sstable::version_types sstables_manager::choose_sstable_version(const schema& s, sstable_disk_version_set existing_versions) const {
    if (table_uses_parquet(s)) {
        return sstable_version_types::mu_parquet;
    }
    return choose_native_sstable_version(existing_versions);
}

sstring test_sstable_data_format_default_from_env() {
    static constexpr const char* name = "SCYLLA_TEST_SSTABLE_DATA_FORMAT_DEFAULT";
    const char* value = std::getenv(name);
    if (!value || !*value) {
        return "native";
    }
    const std::string_view v(value);
    if (v != "native" && v != "parquet") {
        throw std::invalid_argument(fmt::format("Invalid value of the environment variable {}: expected 'native' or 'parquet', got '{}'", name, v));
    }
    return sstring(v);
}

bool sstables_manager::may_use_parquet(const schema& s) noexcept {
    // The system keyspaces, and the keyspaces of the tracing, auth, and
    // encryption key tables, hold the node's own state.
    // A compact storage table is rejected by the Parquet writer: the `mx`
    // reader ignores the column names of its serialization header, so the
    // header cannot be the authority for the column names of the Parquet file.
    // A column or field name whose Parquet name is longer than the reader
    // accepts makes the writer fail, so such a table keeps a native Data file.
    return !is_internal_keyspace(s.ks_name()) && !s.is_compact_table() && parquet::parquet_names_fit(s);
}

bool sstables_manager::table_uses_parquet(const schema& s) const {
    if (!_cluster_config_manager || !may_use_parquet(s)) {
        return false;
    }
    const auto* opt = db::cluster_config_registry::find(db::cluster_config_registry::option_name::sstable_data_format);
    // The option's cluster feature is the only gate of the Parquet format.
    // A node advertises the feature only if it can read and write Parquet
    // sstables, and the feature is enabled only when every node in the
    // cluster advertises it. Until then the option cannot be set at any
    // scope, and this check makes the test-only default wait as well.
    // So no node creates a Parquet sstable while some node could not read
    // one, and file-based streaming, which sends sstables as they are, never
    // sends one to such a node. A node without the feature cannot join a
    // cluster that has enabled it, so this holds for joining nodes too.
    // Downgrading the cluster, and restoring Parquet sstables into an older
    // cluster, are not supported.
    if (!opt || !db::cluster_config_registry::is_supported(*opt, _features)) {
        return false;
    }
    const auto value = _cluster_config_manager->resolve_config(opt->name, table_lookup_context(s));
    // A stored value passed validation, so it is one of the two formats. A
    // value written out of band falls back to the native format.
    return value.value_or(_config.test_sstable_data_format_default) == "parquet";
}

void sstables_manager::plug_cluster_config_manager(const db::cluster_config_manager& ccm) noexcept {
    _cluster_config_manager = &ccm;
}

void sstables_manager::unplug_cluster_config_manager() noexcept {
    _cluster_config_manager = nullptr;
}

sstables::sstable::version_types sstables_manager::choose_default_sstable_version() const {
    return choose_native_sstable_version({});
}

sstables::sstable::version_types sstables_manager::choose_native_sstable_version(sstable_disk_version_set existing_versions) const {
    auto preferred_format = sstables::version_from_string(_config.format());
    // An existing sstable proves that the cluster supports its version.
    // Support for `mu` implies support for `mt`, which Scylla supported first.
    // Support for `mt` implies support for `ms`, which `mt` supersedes.
    auto mu_supported = bool(_features.mu_sstable) || existing_versions.contains(sstable_disk_version_types::mu);
    if (mu_supported && preferred_format == sstable_disk_version_types::mu) {
        return sstable_version_types::mu;
    }
    auto mt_supported = bool(_features.mt_sstable) || existing_versions.contains(sstable_disk_version_types::mt)
            || existing_versions.contains(sstable_disk_version_types::mu);
    if (mt_supported && preferred_format == sstable_disk_version_types::mt) {
        return sstable_version_types::mt;
    }
    // `mt` supersedes `ms` (it's just `ms`, but with a problem fixed), so
    // if `ms` is chosen, but `mt` is available, we assume that the user
    // wants `mt` and we silently pick that instead.
    if (mt_supported && preferred_format == sstable_disk_version_types::ms) {
        return sstable_version_types::mt;
    }
    // `mu` doesn't supersede `mt`, so `mt` is never silently changed to `mu`.
    // But if `mu` is chosen and not available yet (e.g. during a rolling upgrade),
    // fall back to `mt` rather than to `me`. Never fall back to `ms`, because `ms`
    // has the defect that `mt` fixes.
    if (mt_supported && preferred_format == sstable_disk_version_types::mu) {
        return sstable_version_types::mt;
    }
    auto ms_supported = bool(_features.ms_sstable) || existing_versions.contains(sstable_disk_version_types::ms)
            || existing_versions.contains(sstable_disk_version_types::mt)
            || existing_versions.contains(sstable_disk_version_types::mu);
    if (ms_supported && preferred_format == sstable_disk_version_types::ms) {
        return sstable_version_types::ms;
    }
    return sstable_version_types::me;
}

locator::host_id sstables_manager::get_local_host_id() const {
    return _resolve_host_id();
}

shared_sstable sstables_manager::make_sstable(schema_ptr schema,
        table_storage_handle_ptr storage_handle,
        generation_type generation,
        optimized_optional<sstable_id> sid,
        sstable_state state,
        sstable_version_or_disk_version v,
        db_clock::time_point now,
        io_error_handler_gen error_handler_gen,
        size_t buffer_size) {
    if (!storage_handle) {
        on_internal_error(smlogger, format("Making an sstable of table {} without a handle to its storage", schema->id()));
    }
    return shared_sstable(new sstable(std::move(schema), std::move(storage_handle), generation, sid, state, v, get_large_data_handler(), get_corrupt_data_handler(), *this, now, std::move(error_handler_gen), buffer_size));
}

sstable_writer_config sstables_manager::configure_writer(sstring origin) const {
    sstable_writer_config cfg;

    cfg.promoted_index_block_size = _config.column_index_size;
    cfg.promoted_index_auto_scale_threshold = (size_t)_config.column_index_auto_scale_threshold_in_kb() * 1024;
    if (!cfg.promoted_index_auto_scale_threshold) {
        cfg.promoted_index_auto_scale_threshold = std::numeric_limits<size_t>::max();
    }
    cfg.validation_level = _config.enable_sstable_key_validation
            ? mutation_fragment_stream_validation_level::clustering_key
            : mutation_fragment_stream_validation_level::token;
    cfg.summary_byte_cost = summary_byte_cost(_config.sstable_summary_ratio);
    cfg.summary_max_partitions_per_page = _config.sstable_summary_max_partitions_per_page();

    cfg.origin = std::move(origin);
    cfg.large_data_records_per_sstable = _config.large_data_records_per_sstable();

    return cfg;
}

void sstables_manager::notify_components_memory_change() noexcept {
    _components_memory_changed = true;
    _components_memory_change_event.signal();
}

void sstables_manager::resolve_parquet_writer_tunables(const schema& s, sstable_writer_config& cfg) const {
    namespace name = db::cluster_config_registry::option_name;
    const auto ctx = table_lookup_context(s);
    const auto resolve = [&] (std::optional<uint64_t>& size, std::string_view option) {
        if (!size) {
            size = resolve_parquet_size(_cluster_config_manager, option, ctx);
        }
    };
    resolve(cfg.parquet_row_group_size, name::parquet_row_group_size_in_kb);
    resolve(cfg.parquet_page_set_size, name::parquet_page_set_size_in_kb);
    resolve(cfg.parquet_min_page_size, name::parquet_min_page_size_in_kb);
    resolve(cfg.parquet_dictionary_page_limit, name::parquet_dictionary_page_size_limit_in_kb);
}

uint64_t sstables_manager::parquet_max_streamed_row_group_size(const schema& s) const {
    return resolve_parquet_size(_cluster_config_manager, db::cluster_config_registry::option_name::parquet_max_streamed_row_group_size_in_kb,
            table_lookup_context(s));
}

// Counts the writer as active, and its last memory report as used, for its lifetime.
class sstables_manager::parquet_writer_memory_handle final : public parquet::writer_memory_handle {
    sstables_manager& _manager;
    const uint64_t _page_set_size;
    const uint64_t _row_group_size;
    uint64_t _reported = 0;
public:
    parquet_writer_memory_handle(sstables_manager& manager, uint64_t page_set_size, uint64_t row_group_size) noexcept
        : _manager(manager)
        , _page_set_size(page_set_size)
        , _row_group_size(row_group_size)
    {
        ++_manager._active_parquet_writers;
    }
    ~parquet_writer_memory_handle() {
        --_manager._active_parquet_writers;
        _manager._parquet_writer_memory_used -= _reported;
    }
    uint64_t row_group_target() override {
        return _manager.parquet_row_group_target(_page_set_size, _row_group_size);
    }
    void report_memory_usage(uint64_t bytes) noexcept override {
        _manager._parquet_writer_memory_used = _manager._parquet_writer_memory_used - _reported + bytes;
        _reported = bytes;
    }
};

void sstables_manager::set_parquet_writer_memory_fraction(double fraction) noexcept {
    // A stored value passed the range check of the option. This clamps one
    // written out of band.
    _parquet_writer_memory_fraction = std::isnan(fraction) ? 0.0 : std::clamp(fraction, 0.0, 1.0);
}

uint64_t sstables_manager::parquet_writer_memory_budget() const noexcept {
    return uint64_t(double(_config.available_memory) * _parquet_writer_memory_fraction);
}

uint64_t sstables_manager::parquet_row_group_target(uint64_t page_set_size, uint64_t row_group_size) const noexcept {
    const uint64_t share = parquet_writer_memory_budget() / std::max<uint64_t>(_active_parquet_writers, 1);
    // The lower cap wins if the configuration puts it above the upper one.
    return std::max(std::min(share, row_group_size), page_set_size);
}

std::unique_ptr<parquet::writer_memory_handle> sstables_manager::register_parquet_writer(uint64_t page_set_size, uint64_t row_group_size) {
    return std::make_unique<parquet_writer_memory_handle>(*this, page_set_size, row_group_size);
}

void sstables_manager::increment_total_reclaimable_memory(sstable* sst) {
    _total_reclaimable_memory += sst->total_reclaimable_memory_size();
    notify_components_memory_change();
}

future<> sstables_manager::maybe_reclaim_components() {
    while(_total_reclaimable_memory > get_components_memory_reclaim_threshold()) {
        // Memory consumption is above threshold. Reclaim from the SSTable that
        // has the most reclaimable memory to get the total consumption under limit.
        // FIXME: Take SSTable usage into account during reclaim - see https://github.com/scylladb/scylladb/issues/21897
        auto sst_with_max_memory = std::max_element(_active.begin(), _active.end(), [](const sstable& sst1, const sstable& sst2) {
            return sst1.total_reclaimable_memory_size() < sst2.total_reclaimable_memory_size();
        });

        auto memory_reclaimed = sst_with_max_memory->reclaim_memory_from_components();
        _total_memory_reclaimed += memory_reclaimed;
        _total_reclaimable_memory -= memory_reclaimed;
        _reclaimed.insert(*sst_with_max_memory);
        // TODO: As of now only bloom filter is reclaimed. Print actual component names when adding support for more components.
        smlogger.info("Reclaimed {} bytes of memory from components of {}. Total memory reclaimed so far is {} bytes",
                memory_reclaimed, sst_with_max_memory->get_filename(), _total_memory_reclaimed);
        }
        co_await coroutine::maybe_yield();
}

size_t sstables_manager::get_components_memory_reclaim_threshold() const {
    return _config.available_memory * _config.memory_reclaim_threshold();
}

size_t sstables_manager::get_memory_available_for_reclaimable_components() const {
    return get_components_memory_reclaim_threshold() - _total_reclaimable_memory;
}

future<> sstables_manager::components_reclaim_reload_fiber() {
    auto components_memory_reclaim_threshold_observer = _config.memory_reclaim_threshold.observe([&] (double) {
        // any change to the components_memory_reclaim_threshold config should trigger reload/reclaim
        notify_components_memory_change();
    });

    co_await coroutine::switch_to(_maintenance_sg);

    sstlog.trace("components_reloader_fiber start");

    while (true) {
        co_await _components_memory_change_event.when([this] { return _components_memory_changed; });
        _components_memory_changed = false;

        if (_closing) {
            co_return;
        }

        if (_total_reclaimable_memory > get_components_memory_reclaim_threshold()) {
            // reclaim memory to bring total memory usage under threshold
            co_await maybe_reclaim_components();
        } else {
            // memory available for reloading components of previously reclaimed SSTables
            co_await maybe_reload_components();
        }
    }
}

future<> sstables_manager::maybe_reload_components() {
    // Reload bloom filters from the smallest to largest so as to maximize
    // the number of bloom filters being reloaded.
    auto memory_available = get_memory_available_for_reclaimable_components();
    while (!_reclaimed.empty() && memory_available > 0) {
        auto sstable_to_reload = _reclaimed.begin();
        const size_t reclaimed_memory = sstable_to_reload->total_memory_reclaimed();
        if (reclaimed_memory > memory_available) {
            // cannot reload anymore sstables
            break;
        }

        // Increment the total memory before reloading to prevent any parallel
        // fibers from loading new bloom filters into memory.
        _total_reclaimable_memory += reclaimed_memory;
        _reclaimed.erase(sstable_to_reload);
        // Use a lw_shared_ptr to prevent the sstable from getting deleted when
        // the components are being reloaded.
        auto sstable_ptr = sstable_to_reload->shared_from_this();
        try {
            co_await sstable_ptr->reload_reclaimed_components();
        } catch (...) {
            // reload failed due to some reason
            sstlog.warn("Failed to reload reclaimed SSTable components : {:t}", std::current_exception());
            // revert back changes made before the reload
            _total_reclaimable_memory -= reclaimed_memory;
            _reclaimed.insert(*sstable_to_reload);
            break;
        }

        _total_memory_reclaimed -= reclaimed_memory;
        memory_available = get_memory_available_for_reclaimable_components();
    }
}

void sstables_manager::reclaim_memory_and_stop_tracking_sstable(sstable* sst) {
    // remove the sstable from the memory tracking metrics
    _total_reclaimable_memory -= sst->total_reclaimable_memory_size();
    _total_memory_reclaimed -= sst->total_memory_reclaimed();
    // reclaim any remaining memory from the sstable
    sst->reclaim_memory_from_components();
    // disable further reload of components
    erase_from_reclaimed(sst);
    sst->disable_component_memory_reload();
}

void sstables_manager::erase_from_reclaimed(sstable* sst) noexcept {
    if (sst->_manager_set_link.is_linked()) {
        _reclaimed.erase(_reclaimed.iterator_to(*sst));
    }
}

void sstables_manager::add(sstable* sst) {
    _active.push_back(*sst);
}

void sstables_manager::deactivate(sstable* sst) {
    // Drop reclaimable components if they are still in memory
    // and remove SSTable from the reclaimable memory tracking
    reclaim_memory_and_stop_tracking_sstable(sst);

    // At this point, sst has a reference count of zero, since we got here from
    // lw_shared_ptr_deleter<sstables::sstable>::dispose().
    _active.erase(_active.iterator_to(*sst));
    _undergoing_close.push_back(*sst);
    // guard against sstable::close_files() calling shared_from_this() and immediately destroying
    // the result, which will dispose of the sstable recursively
    auto ptr = sst->shared_from_this();
    (void)sst->destroy().finally([ptr] {
        // destruction of ptr will call maybe_done() and release close()
    });
}

void sstables_manager::remove(sstable* sst) {
    _undergoing_close.erase(_undergoing_close.iterator_to(*sst));
    delete sst;
    _sstable_destroyed.broadcast();
    notify_components_memory_change();
    maybe_done();
}

void sstables_manager::maybe_done() {
    if (_closing && _active.empty() && _undergoing_close.empty()) {
        _done.set_value();
    }
}

atomic_deletion sstables_manager::make_atomic_deletion(std::vector<shared_sstable> ssts) {
    return atomic_deletion(std::move(ssts));
}

future<utils::chunked_vector<sstable_snapshot_metadata>> sstables_manager::take_snapshot(const std::vector<shared_sstable>& ssts, sstring name) {
    utils::chunked_vector<sstable_snapshot_metadata> sstables_metadata;

    co_await _dir_semaphore.parallel_for_each(ssts, [&] (sstables::shared_sstable sstable) {
        auto& sst_stats = sstable->get_stats_metadata();
        sstable_snapshot_metadata md = {
            .id = sstable->sstable_identifier()->uuid(),
            .toc_name = sstable->component_basename(sstables::component_type::TOC),
            .data_size = sstable->data_size(),
            .index_size = sstable->index_size(),
            .first_token = dht::token::to_int64(sstable->get_first_decorated_key().token()),
            .last_token = dht::token::to_int64(sstable->get_last_decorated_key().token()),
            .repaired_at = sst_stats.repaired_at,
            .max_timestamp = sst_stats.max_timestamp,
        };
        sstables_metadata.push_back(std::move(md));
        return io_check([sstable, &name] {
            return sstable->snapshot(name);
        });
    });

    co_return sstables_metadata;
}

future<> sstables_manager::finalize_snapshot(const std::vector<shared_sstable>& ssts, sstring name) {
    co_await _dir_semaphore.parallel_for_each(ssts, [&name] (sstables::shared_sstable sstable) {
        return io_check([sstable = std::move(sstable), &name] {
            return sstable->finalize_snapshot(name);
        });
    });
}

future<> sstables_manager::close() noexcept {
    _closing = true;
    maybe_done();
    co_await _done.get_future();
    co_await _sstable_metadata_concurrency_sem.stop();
    // stop the components reload fiber
    notify_components_memory_change();
    co_await std::move(_components_reloader_status);
    co_await _signal_gate.close();
}

void sstables_manager::plug_sstables_registry(std::unique_ptr<sstables::sstables_registry> sr) noexcept {
    _sstables_registry = std::move(sr);
}

void sstables_manager::unplug_sstables_registry() noexcept {
    _sstables_registry.reset();
}

lw_shared_ptr<const data_dictionary::storage_options> sstables_manager::make_table_storage_options(const schema& s, const data_dictionary::storage_options& keyspace_so) const {
    return sstables::make_table_storage_options(*this, s, keyspace_so);
}

future<> sstables_manager::init_keyspace_storage(const data_dictionary::storage_options& so, sstring dir) {
    return sstables::init_keyspace_storage(*this, so, dir);
}

table_storage_handle::table_storage_handle(table_id id, lw_shared_ptr<const data_dictionary::storage_options> options,
        table_directories_ref_ptr directories, table_storage_handle_ptr parent)
    : _id(id)
    , _options(std::move(options))
    , _directories(std::move(directories))
    , _parent(std::move(parent))
{
}

table_storage_handle::~table_storage_handle() = default;

table_storage_handle_ptr table_storage_handle::with_options(lw_shared_ptr<const data_dictionary::storage_options> options) {
    return make_lw_shared<table_storage_handle>(_id, std::move(options), nullptr, _parent ? _parent : shared_from_this());
}

future<table_storage_handle_ptr> sstables_manager::open_table_storage(const schema& s, const data_dictionary::storage_options& keyspace_so) {
    auto id = s.id();
    auto so = make_table_storage_options(s, keyspace_so);
    const auto* local = std::get_if<data_dictionary::storage_options::local>(&so->value);
    if (!local || local->dir.empty()) {
        // Object storage has no directory to create or to remove, so the
        // handle is not counted. The same holds for a node without data
        // directories.
        co_return make_lw_shared<table_storage_handle>(id, std::move(so), nullptr);
    }
    auto dirs = get_local_directories(*local);
    if (!_storage) {
        on_internal_error(smlogger, format("Opening the storage of table {} without a storage manager", id));
    }
    auto ref = co_await _storage->container().invoke_on(0, [id, dirs = std::move(dirs)] (storage_manager& sm) mutable {
        return sm.acquire_table_directories(id, std::move(dirs));
    });
    co_return make_lw_shared<table_storage_handle>(id, std::move(so), std::move(ref));
}

table_storage_handle_ptr sstables_manager::attach_table_storage(const schema& s, lw_shared_ptr<const data_dictionary::storage_options> so) {
    return make_lw_shared<table_storage_handle>(s.id(), std::move(so), nullptr);
}

table_storage_handle_ptr sstables_manager::attach_table_storage(const schema& s, data_dictionary::storage_options so) {
    return attach_table_storage(s, make_lw_shared<const data_dictionary::storage_options>(std::move(so)));
}

future<> sstables_manager::drop_table_directories(table_id id, const data_dictionary::storage_options& table_so) {
    const auto* local = std::get_if<data_dictionary::storage_options::local>(&table_so.value);
    if (!local || local->dir.empty()) {
        // Nothing is created for a table on object storage, see
        // open_table_storage().
        co_return;
    }
    auto dirs = get_local_directories(*local);
    if (!_storage) {
        on_internal_error(smlogger, format("Dropping the directories of table {} without a storage manager", id));
    }
    co_await _storage->container().invoke_on(0, [id, dirs = std::move(dirs)] (storage_manager& sm) mutable {
        return sm.drop_table_directories(id, std::move(dirs));
    });
}

future<bool> sstables_manager::remove_table_directory_if_unused(table_id id, std::filesystem::path table_dir) {
    if (!_storage) {
        on_internal_error(smlogger, format("Removing directory {} of table {} without a storage manager", table_dir, id));
    }
    return _storage->container().invoke_on(0, [id, table_dir = std::move(table_dir)] (storage_manager& sm) mutable {
        return sm.remove_table_directory_if_unused(id, std::move(table_dir));
    });
}

future<> sstables_manager::await_table_directories_unused(table_id id) {
    if (!_storage) {
        return make_ready_future<>();
    }
    return _storage->container().invoke_on(0, [id] (storage_manager& sm) {
        return sm.await_table_directories_unused(id);
    });
}

future<> sstables_manager::await_destroyed_sstables() {
    return _sstable_destroyed.wait([this] {
        return _undergoing_close.empty();
    });
}

void sstables_manager::validate_new_keyspace_storage_options(const data_dictionary::storage_options& so) {
    std::visit(overloaded_functor {
        [] (const data_dictionary::storage_options::local&) {
        },
        [this] (const data_dictionary::storage_options::object_storage& so) {
            if (!_features.keyspace_storage_options) {
                throw exceptions::invalid_request_exception("Keyspace storage options not supported in the cluster");
            }
            // It's non-system keyspace
            // The endpoint must be configured and have the same storage type the keyspace declares
            auto requested_type = so.type | std::views::transform(&tolower) | std::ranges::to<std::string>();
            if (!is_known_endpoint(so.endpoint, requested_type)) {
                throw exceptions::configuration_exception(format("Endpoint {} not configured as {}", so.endpoint, so.type));
            }
        }
    }, so.value);
}

std::vector<std::filesystem::path> sstables_manager::get_local_directories(const data_dictionary::storage_options::local& so) const {
    return sstables::get_local_directories(_config.data_file_directories, so);
}

void sstables_manager::on_unlink(sstable* sst) {
    reclaim_memory_and_stop_tracking_sstable(sst);
    _signal_source(sst->generation(), notification_event_type::deleted);
}

sstables_registry::~sstables_registry() = default;

}   // namespace sstables
