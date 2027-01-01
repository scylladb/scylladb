/*
 * Copyright (C) 2027-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/history_uploader.hh"

#include <algorithm>
#include <map>
#include <ranges>
#include <set>
#include <type_traits>

#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/core/loop.hh>
#include <seastar/core/metrics.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/util/closeable.hh>

#include "cql3/description.hh"
#include "cql3/query_processor.hh"
#include "data_dictionary/data_dictionary.hh"
#include "data_dictionary/keyspace_metadata.hh"
#include "data_dictionary/user_types_metadata.hh"
#include "db/cluster_config_manager.hh"
#include "db/cluster_config_registry.hh"
#include "db/pitr/archiver.hh"
#include "db/pitr/node_object.hh"
#include "db/pitr/schema_history.hh"
#include "db/pitr/schema_text.hh"
#include "db/schema_tables.hh"
#include "db/system_keyspace.hh"
#include "gms/feature_service.hh"
#include "replica/database.hh"
#include "raft/raft.hh"
#include "service/raft/raft_group0.hh"
#include "service/raft/raft_group0_client.hh"
#include "sstables/object_storage_client.hh"
#include "sstables/sstables_manager.hh"
#include "utils/UUID_gen.hh"
#include "utils/chunked_vector.hh"
#include "utils/lister.hh"
#include "utils/log.hh"
#include "utils/managed_string.hh"
#include "utils/memory_data_sink.hh"

namespace db::pitr {

static logging::logger hlogger("pitr_history");

namespace reg = db::cluster_config_registry;

static constexpr auto MIN_RETRY_DELAY = std::chrono::seconds(1);
static constexpr auto MAX_RETRY_DELAY = std::chrono::minutes(1);

// How many tables, or keyspaces, are written together.
static constexpr size_t MAX_CONCURRENCY = 16;

// After this number of failures in one round, the problem is probably not in the
// tables, so don't try the others.
static constexpr size_t MAX_FAILURES = 16;

static future<> put(const archive_storage& storage, std::string key, std::string_view content, abort_source& as) {
    ::memory_data_sink_buffers data;
    data.push_back(temporary_buffer<char>::copy_of(content));
    return storage.client->put_object(sstables::object_name(storage.loc.bucket, key), std::move(data), {}, &as);
}

// Calls `f` with the name of each object whose key begins with `prefix`, without
// this prefix.
static future<> for_each_object(const archive_storage& storage, std::string prefix, abort_source& as, std::function<void(std::string_view)> f) {
    auto lister = storage.client->make_object_lister(storage.loc.bucket, std::move(prefix),
            [] (const std::filesystem::path&, const directory_entry&) { return true; }, &as);
    co_await with_closeable(std::move(lister), coroutine::lambda([&] (abstract_lister& lister) -> future<> {
        while (auto entry = co_await lister.get()) {
            f(entry->name);
        }
    }));
}

// Deletes what a newer object replaced. If this fails it does no harm, and the
// next change tries again.
static future<> delete_old(const archive_storage& storage, std::string key, abort_source& as) {
    try {
        co_await storage.client->delete_object(sstables::object_name(storage.loc.bucket, key), &as);
    } catch (...) {
        hlogger.debug("Failed to delete the old object {}: {}", key, std::current_exception());
    }
}

// The statement that creates this keyspace as it is now, or nullopt if it doesn't
// exist.
static std::optional<sstring> describe_keyspace(cql3::query_processor& qp, const sstring& name) {
    const auto ks = qp.db().try_find_keyspace(name);
    if (!ks) {
        return std::nullopt;
    }
    return sstring(ks->metadata()->describe(qp.db().real_database(), cql3::with_create_statement::yes).create_statement->linearize());
}

// The period of one of the tables with continuous backup in this keyspace, or
// nullopt if there are none.
static future<std::optional<backup_period>> read_open_period_in_keyspace(cql3::query_processor& qp, const sstring& name) {
    std::map<table_key, backup_period> periods;
    co_await update_open_periods(qp, {.keyspaces = {name}}, periods);
    co_return periods.empty() ? std::nullopt : std::make_optional(periods.begin()->second);
}

static api::timestamp_type version_of(const std::vector<backup_period>& periods) {
    return std::ranges::max(periods | std::views::transform(&backup_period::last_change));
}

history_uploader::history_uploader(config cfg, cql3::query_processor& qp, service::raft_group0& group0, cluster_config_manager& ccm, sharded<sstables::storage_manager>& sstm,
        sharded<archiver>& archiver)
    : _cfg(cfg)
    , _qp(qp)
    , _group0(group0)
    , _ccm(ccm)
    , _sstm(sstm)
    , _archiver(archiver)
    , _changed_periods{db::system_keyspace::continuous_backup_periods()}
    , _changed_definitions{schema_tables::v3::keyspaces(), schema_tables::scylla_keyspaces()}
{
}

future<> history_uploader::start_uploading() {
    register_metrics();
    _changed_periods.start(_group0.client());
    _changed_definitions.start(_group0.client());
    _leadership_observer.emplace(_group0.observe_leadership([this] (bool is_leader) {
        _is_leader = is_leader;
        if (!is_leader && _round_as) {
            _round_as->request_abort();
        }
        wake_up();
    }));
    _fiber = with_scheduling_group(_cfg.sched_group, [this] { return fiber(); });
    return make_ready_future<>();
}

future<> history_uploader::stop() {
    if (this_shard_id() != 0) {
        co_return;
    }
    _leadership_observer.reset();
    _changed_periods.stop();
    _changed_definitions.stop();
    _as.request_abort();
    if (_round_as) {
        _round_as->request_abort();
    }
    wake_up();
    co_await std::exchange(_fiber, make_ready_future<>());
    _round_done.broadcast();
    co_await _gate.close();
    _metrics.clear();
}

void history_uploader::wake_up() noexcept {
    _wake_up = true;
    _changed.broadcast();
}

future<> history_uploader::upload_now() {
    return container().invoke_on(0, [] (history_uploader& u) -> future<> {
        const auto holder = u._gate.hold();
        if (!u._is_leader) {
            co_return;
        }
        // If a round is running, it may have missed the last change.
        const auto round = u._rounds + 1;
        u.wake_up();
        co_await u._round_done.when([&] { return u._as.abort_requested() || !u._is_leader || (u._rounds >= round && !u._round_as); });
        if (u._is_leader && u._last_error) {
            std::rethrow_exception(u._last_error);
        }
    });
}

future<> history_uploader::sync_node() {
    // First, because the archiver writes until when this was done.
    auto uploaded = co_await coroutine::as_future(upload_now());
    auto archived = co_await coroutine::as_future(_archiver.local().sync_node());
    if (uploaded.failed()) {
        archived.ignore_ready_future();
        co_await coroutine::return_exception_ptr(uploaded.get_exception());
    }
    archived.get();
}

future<> history_uploader::fiber() {
    while (true) {
        const auto something_changed = [this] { return _as.abort_requested() || (_is_leader && _wake_up); };
        if (_is_leader) {
            const lowres_clock::time_point deadline = std::min<lowres_clock::time_point>(lowres_clock::now() + interval(),
                    _next_attempt.value_or(lowres_clock::time_point::max()));
            try {
                co_await _changed.when(deadline, something_changed);
            } catch (const condition_variable_timed_out&) {
            }
        } else {
            // Forget everything, so if this node is the leader again, it begins
            // anew.
            _location = {};
            _tables.clear();
            _keyspaces.clear();
            _changed_periods.forget();
            _changed_definitions.forget();
            _next_attempt.reset();
            _next_delay = {};
            _saved_until.reset();
            _archiver.local().set_history_until(std::nullopt);
            _round_done.broadcast();
            co_await _changed.when(something_changed);
        }
        if (_as.abort_requested()) {
            co_return;
        }
        if (!_is_leader) {
            continue;
        }
        _wake_up = false;
        ++_rounds;
        auto& as = _round_as.emplace();
        std::exception_ptr error;
        try {
            co_await round(as);
        } catch (const raft::stopped_error&) {
            // The node was drained. Another node will be the leader, and continue.
            _is_leader = false;
        } catch (...) {
            error = std::current_exception();
        }
        if (!error) {
            _next_attempt.reset();
            _next_delay = {};
        } else if (!as.abort_requested()) {
            ++_errors;
            _next_delay = std::clamp<lowres_clock::duration>(_next_delay * 2, MIN_RETRY_DELAY, MAX_RETRY_DELAY);
            _next_attempt = lowres_clock::now() + _next_delay;
            hlogger.warn("Failed to save the schemas of tables with continuous backup, will try again. Until then, if the whole cluster is lost, the "
                    "last changes of these schemas are lost too: {}", error);
        }
        _last_error = std::move(error);
        _round_as.reset();
        _round_done.broadcast();
    }
}

future<> history_uploader::round(abort_source& as) {
    if (!_qp.db().features().point_in_time_recovery) {
        co_return;
    }
    const auto now = db_clock::now();
    // What was committed before this is applied here after it, also if this node
    // just became the leader.
    co_await _group0.group0_server().read_barrier(&as);
    const auto location = co_await read_location(_qp);
    if (!location) {
        _saved_until.reset();
        co_return;
    }
    if (const auto text = co_await read_location_text(_qp); text != _location) {
        _location = text.value_or("");
        _tables.clear();
        _keyspaces.clear();
        _changed_periods.forget();
        _changed_definitions.forget();
    }
    if (!_saved_until) {
        // Maybe it isn't, but this is when this node began to try.
        _saved_until = now;
    }
    auto client = _sstm.local().get_endpoint_client(location->endpoint);
    const archive_storage storage{.loc = *location, .client = std::move(client)};
    co_await find_changes(storage, as);
    co_await write_changes(storage, as);
    _saved_until = now;
    _archiver.local().set_history_until(archiver::saved_history_state{.loc = *location, .until = _noticed_until});
}

future<> history_uploader::find_changes(const archive_storage& storage, abort_source& as) {
    // The commands until this one were already applied, so their changes are in
    // what we take now, or were there before.
    const auto state_id = co_await _group0.client().get_last_group0_state_id();
    const auto applied_until = utils::UUID_gen::micros_timestamp(state_id);
    auto periods = _changed_periods.take();
    auto definitions = _changed_definitions.take();
    if (periods.all || definitions.all) {
        periods = definitions = {.all = true};
    }
    std::exception_ptr error;
    try {
        if (periods.all) {
            _noticed_until = api::min_timestamp;
            // If there is nothing to write, don't depend on the object storage.
            bool found = false;
            co_await for_each_changed_history(_qp, periods, [&] (backup_history h) {
                found |= std::ranges::any_of(h.periods, [&] (const backup_period& p) { return is_in_location(p); });
            });
            if (!found) {
                _noticed_until = applied_until;
                co_return;
            }
            co_await max_concurrent_for_each(co_await list_nodes(storage, as), MAX_CONCURRENCY, [&] (locator::host_id host) -> future<> {
                const auto object = co_await read_node_object(storage, host, as);
                _noticed_until = std::max(_noticed_until, object.history_until.value_or(api::min_timestamp));
            });
        }
        // The keyspaces that exist and have tables with a backup.
        std::set<sstring> keyspaces;
        co_await for_each_changed_history(_qp, periods, [&] (backup_history h) {
            std::erase_if(h.periods, [&] (const backup_period& p) { return !is_in_location(p); });
            if (h.periods.empty()) {
                return;
            }
            const bool exists = _qp.db().try_find_keyspace(h.keyspace_name).has_value();
            if (version_of(h.periods) > _noticed_until) {
                _tables.insert({h.keyspace_name, h.table_name, h.table});
                if (exists) {
                    _keyspaces.insert(h.keyspace_name);
                }
            }
            if (definitions.all && exists && !h.periods.back().end) {
                keyspaces.insert(h.keyspace_name);
            }
        });
        if (definitions.all) {
            // Nothing in group0 says when a keyspace was changed, so compare all
            // of them with what is there. This is done only once.
            std::map<sstring, sstring> saved;
            co_await for_each_object(storage, keyspace_object_prefix(storage.loc), as, [&] (std::string_view name) {
                if (auto object = keyspace_object_name::parse(name); object && keyspaces.contains(object->keyspace_name)) {
                    // If there are two, one wasn't deleted, and write_keyspace()
                    // should do it.
                    const auto [it, added] = saved.try_emplace(object->keyspace_name, object->hash);
                    if (!added) {
                        it->second = {};
                    }
                }
            });
            for (const auto& name : keyspaces) {
                const auto it = saved.find(name);
                if (const auto text = describe_keyspace(_qp, name); text && (it == saved.end() || it->second != keyspace_object_name::of(name, *text).hash)) {
                    _keyspaces.insert(name);
                }
                co_await coroutine::maybe_yield();
            }
        }
        for (const auto& name : definitions.keyspaces) {
            const auto with_backup = co_await read_open_period_in_keyspace(_qp, name);
            if (with_backup && is_in_location(*with_backup)) {
                _keyspaces.insert(name);
            }
        }
    } catch (...) {
        error = std::current_exception();
    }
    if (error) {
        _changed_periods.put_back(std::move(periods));
        _changed_definitions.put_back(std::move(definitions));
        co_await coroutine::return_exception_ptr(std::move(error));
    }
    _noticed_until = std::max(_noticed_until, applied_until);
}

future<> history_uploader::write_changes(const archive_storage& storage, abort_source& as) {
    size_t failures = 0;
    std::exception_ptr error;
    const auto write_all = [&] (auto& changed, auto write) -> future<> {
        // A change that is made meanwhile is noticed only in the next round.
        const auto names = changed | std::ranges::to<utils::chunked_vector<typename std::remove_cvref_t<decltype(changed)>::value_type>>();
        co_await max_concurrent_for_each(names, MAX_CONCURRENCY, [&] (const auto& name) -> future<> {
            if (failures >= MAX_FAILURES) {
                co_return;
            }
            try {
                co_await write(name);
                changed.erase(name);
            } catch (...) {
                ++failures;
                error = std::current_exception();
            }
        });
    };
    co_await write_all(_keyspaces, [&] (const sstring& name) { return write_keyspace(storage, name, as); });
    co_await write_all(_tables, [&] (const table_key& table) { return write_table(storage, table, as); });
    if (error) {
        std::rethrow_exception(error);
    }
}

future<> history_uploader::write_keyspace(const archive_storage& storage, const sstring& keyspace_name, abort_source& as) {
    const auto text = describe_keyspace(_qp, keyspace_name);
    if (!text) {
        // It was dropped. Its last definition remains.
        co_return;
    }
    const auto name = keyspace_object_name::of(keyspace_name, *text);
    std::vector<sstring> others;
    bool found = false;
    co_await for_each_object(storage, fmt::format("{}{}_", keyspace_object_prefix(storage.loc), keyspace_name), as, [&] (std::string_view suffix) {
        // The name of another keyspace may begin with the same characters.
        if (suffix.find('_') == suffix.npos) {
            (suffix == name.hash ? found = true : (others.emplace_back(suffix), false));
        }
    });
    if (found && others.empty()) {
        co_return;
    }
    // If there are others, this is needed also if this one is there, because a
    // reader takes the last one.
    co_await put(storage, keyspace_object_key(storage.loc, name), keyspace_object(*text, db_clock::now()), as);
    ++_objects;
    for (const auto& hash : others) {
        co_await delete_old(storage, keyspace_object_key(storage.loc, {keyspace_name, hash}), as);
    }
}

future<history_uploader::table_changes> history_uploader::read_table(const table_key& table, api::timestamp_type version, abort_source& as) {
    // Nothing in group0 changes while this is held, so what is read here is all
    // from the same time. Otherwise, we could save the new schema as the one
    // from before the change, and never correct it.
    const auto holder = co_await _group0.client().hold_read_apply_mutex(as);
    table_changes ret;
    for (auto& h : co_await read_backup_histories(_qp, table.keyspace_name, table.table_name)) {
        if (h.table == table.table) {
            std::ranges::copy_if(h.periods, std::back_inserter(ret.periods), [&] (const backup_period& p) { return is_in_location(p); });
        }
    }
    // Adds this definition, which the table had since one time until another,
    // unless it was already written. If some time passed between two periods,
    // the table may have been changed without saving its schema, so it is
    // written again when the second one begins.
    const auto add = [&] (api::timestamp_type since, api::timestamp_type until, const saved_table_definition& saved) {
        std::optional<api::timestamp_type> previous_end;
        api::timestamp_type start = 0;
        for (const auto& p : ret.periods) {
            if (previous_end != p.start) {
                start = p.start;
            }
            previous_end = p.end;
            const auto from = std::max(since, start);
            if (from > version && from < std::min(until, p.end.value_or(api::max_timestamp)) && until > p.start
                    && !std::ranges::contains(ret.definitions, from, &table_changes::definition::since)) {
                ret.definitions.push_back({from, saved});
            }
        }
    };
    // The first one that is read is the one from this time.
    auto since = version;
    while (const auto saved = co_await read_table_definition(_qp, table.keyspace_name, table.table_name, table.table, since)) {
        add(since, saved->until, *saved);
        since = saved->until;
    }
    if (const auto t = _qp.db().try_find_table(table.table)) {
        add(since, api::max_timestamp, co_await current_table_definition(_qp.db(), *t->schema()));
    }
    co_return ret;
}

future<> history_uploader::write_table(const archive_storage& storage, const table_key& table, abort_source& as) {
    // Of these, only the last one is needed.
    std::vector<api::timestamp_type> versions;
    const auto prefix = fmt::format("{}{}/{}/{}_", periods_object_prefix(storage.loc), table.keyspace_name, table.table_name, table.table);
    co_await for_each_object(storage, prefix, as, [&] (std::string_view name) {
        if (const auto version = parse_time(name)) {
            versions.push_back(*version);
        }
    });
    const auto changes = co_await read_table(table, versions.empty() ? api::min_timestamp : std::ranges::max(versions), as);
    if (changes.periods.empty()) {
        // They were just forgotten.
        co_return;
    }
    for (const auto& [since, saved] : changes.definitions) {
        const auto types = co_await build_types(table.keyspace_name, saved.types);
        data_dictionary::user_types_metadata types_metadata;
        for (const auto& t : types) {
            types_metadata.add_type(t);
        }
        const auto definition = co_await load_table_definition(_qp.db(), saved, types_metadata);
        co_await put(storage, definition_object_key(storage.loc, table, since), definition_object(table, since, to_statements(definition, types)), as);
        ++_objects;
    }
    const auto version = version_of(changes.periods);
    co_await put(storage, periods_object_key(storage.loc, table, version), periods_object(table, changes.periods, db_clock::now()), as);
    ++_objects;
    hlogger.debug("Saved the history of {}.{} until {}, with {} new definitions", table.keyspace_name, table.table_name, version, changes.definitions.size());
    for (const auto old : versions) {
        if (old < version) {
            co_await delete_old(storage, periods_object_key(storage.loc, table, old), as);
        }
    }
}

std::chrono::seconds history_uploader::interval() const {
    static const auto& opt = *reg::find(reg::option_name::continuous_backup_sealing_seconds);
    return std::chrono::seconds(_ccm.resolve_integer_config(opt, {}));
}

void history_uploader::register_metrics() {
    namespace sm = seastar::metrics;
    _metrics.add_group("pitr", {
        sm::make_counter("saved_history_objects", _objects,
                sm::description("Number of objects with the schemas of tables with continuous backup, and when they were backed up, that this node wrote "
                        "to the object storage. Only the group0 leader does this")),
        sm::make_counter("saved_history_errors", _errors,
                sm::description("Number of times that this failed. It is retried")),
        sm::make_gauge("saved_history_age_seconds", [this] {
            return _saved_until ? std::max(0.0, std::chrono::duration<double>(db_clock::now() - *_saved_until).count()) : 0;
        }, sm::description("On the group0 leader, how long ago all the changes of these schemas were in the object storage. If the whole cluster is lost, "
                        "later changes are lost. 0 on the other nodes")),
    });
}

}
