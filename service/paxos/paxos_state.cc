/*
 * Copyright (C) 2019-present ScyllaDB
 *
 * Modified by ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#include <exception>
#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/all.hh>
#include <seastar/coroutine/exception.hh>
#include "service/storage_proxy.hh"
#include "service/paxos/proposal.hh"
#include "service/paxos/paxos_state.hh"
#include "service/query_state.hh"
#include "cql3/query_processor.hh"
#include "cql3/untyped_result_set.hh"
#include "cql3/untyped_result_set_idl_utils.hh"
#include "db/large_data_handler.hh"
#include "db/system_keyspace.hh"
#include "gms/gossiper.hh"
#include "replica/database.hh"
#include "schema/schema_builder.hh"

#include "utils/error_injection.hh"
#include "utils/exceptions.hh"

#include "db/schema_tables.hh"
#include "service/migration_manager.hh"
#include "gms/feature_service.hh"
#include "schema/schema_registry.hh"

#include "idl/frozen_mutation.dist.hh"
#include "idl/frozen_mutation.dist.impl.hh"
#include "service/raft/raft_group0_client.hh"
#include "transport/messages/result_message.hh"
#include "db/commitlog/commitlog.hh"
#include "cdc/log.hh"
#include "readers/mutation_reader.hh"
#include "locator/tablets.hh"

using namespace std::chrono_literals;

namespace service::paxos {

logging::logger paxos_state::logger("paxos");
thread_local token_lock_map paxos_state::_paxos_table_lock(true);
thread_local token_lock_map paxos_state::_coordinator_lock(true);

template <typename Key>
key_lock_map<Key>::key_lock_map(bool preallocate) {
    if (preallocate) {
        // preallocate 8K pointers and set max_load_factor to 8 to support around 1M outstanding requests
        // without re-allocations
        _locks.reserve(8 * 1024);
        _locks.max_load_factor(8);
    }
}

template <typename Key>
key_lock_map<Key>::guard::guard(key_lock_map<Key>& map, const Key& key)
    : _map(map._locks)
    , _entry(&*_map.try_emplace(key).first)
    , _locked(false)
{
    ++_entry->second.refs;
}

template <typename Key>
key_lock_map<Key>::guard::guard(guard&& o) noexcept
    : _map(o._map)
    , _entry(std::exchange(o._entry, nullptr))
    , _locked(std::exchange(o._locked, false))
{
}

template <typename Key>
key_lock_map<Key>::guard::~guard() {
    if (!_entry) {
        return;
    }
    if (_locked) {
        sem().signal(1);
    }
    if (--_entry->second.refs == 0) {
        _map.erase(key());
    }
}

template <typename Key>
future<> key_lock_map<Key>::guard::lock(clock_type::time_point timeout) {
    return sem().wait(timeout, 1).then([this] { _locked = true; });
}

template class key_lock_map<dht::token>;

future<paxos_state::replica_guard> paxos_state::get_replica_lock(const schema& s, const dht::token& token,
        clock_type::time_point timeout)
{
    // When a tablet is migrated between shards on the same node, during the
    // write_both_read_new state we begin switching reads to the new shard.
    // Until the corresponding global barrier completes, some requests may still
    // use write_both_read_old erm, while others already use the write_both_read_new erm.
    // To ensure mutual exclusion between these two types of requests, we must
    // acquire locks on both the old and new shards.
    // Once the global barrier completes, no requests remain on the old shard,
    // so we can safely switch to acquiring locks only on the new shard.
    auto shards = s.table().get_effective_replication_map()->shards_ready_for_reads(s, token);
    std::ranges::sort(shards);

    replica_guard replica_guard;
    replica_guard.resize(shards.size());
    for (size_t i = 0; i < shards.size(); ++i) {
        replica_guard[i] = co_await smp::submit_to(shards[i], [token, timeout] -> future<token_guard_foreign_ptr> {
            auto g = make_lw_shared<token_guard>(_paxos_table_lock, token);
            return g->lock(timeout).then([g]{ return make_foreign(std::move(g)); });
        });
    }
    co_return replica_guard;
}

future<token_guard> paxos_state::get_cas_lock(const dht::token& key, clock_type::time_point timeout) {
    token_guard m(_coordinator_lock, key);
    co_await m.lock(timeout);
    co_return std::move(m);
}

future<prepare_response> paxos_state::prepare(storage_proxy& sp, paxos_store& paxos_store, tracing::trace_state_ptr tr_state, schema_ptr schema,
        const query::read_command& cmd, const partition_key& key, utils::UUID ballot,
        bool only_digest, query::digest_algorithm da, clock_type::time_point timeout) {
    dht::token token = dht::get_token(*schema, key);
    utils::latency_counter lc;
    lc.start();

    auto stats_updater = defer([&sp, schema, lc] () mutable noexcept {
        if (auto table = sp.get_db().local().get_tables_metadata().get_table_if_exists(schema->id())) {
            auto& stats = table->get_stats();
            stats.cas_prepare.mark(lc.stop().latency());
        }
    });

    auto guard = co_await get_replica_lock(*schema, token, timeout);

    // When preparing, we need to use the same time as "now" (that's the time we use to decide if something
    // is expired or not) across nodes, otherwise we may have a window where a Most Recent Decision shows up
    // on some replica and not others during a new proposal (in storage_proxy::begin_and_repair_paxos()), and no
    // amount of re-submit will fix this (because the node on which the commit has expired will have a
    // tombstone that hides any re-submit). See CASSANDRA-12043 for details.
    auto now_in_sec = utils::UUID_gen::unix_timestamp_in_sec(ballot);

    paxos_state state = co_await paxos_store.load_paxos_state(key, schema, gc_clock::time_point(now_in_sec), timeout);
    // If received ballot is newer that the one we already accepted it has to be accepted as well,
    // but we will return the previously accepted proposal so that the new coordinator will use it instead of
    // its own.
    if (ballot.timestamp() > state._promised_ballot.timestamp()) {
        logger.debug("Promising ballot {}", ballot);
        tracing::trace(tr_state, "Promising ballot {}", ballot);
        if (utils::get_local_injector().enter("paxos_error_before_save_promise")) {
            co_await coroutine::return_exception(utils::injected_error("injected_error_before_save_promise"));
        }

        // The all() below throws only if save_paxos_promise fails.
        // If querying the result fails we continue without read round optimization
        auto [data_or_digest] = co_await coroutine::all(
            [&] {
                return paxos_store.save_paxos_promise(*schema, std::ref(key), ballot, timeout);
            },
            [&] () -> future<std::optional<std::variant<foreign_ptr<lw_shared_ptr<query::result>>, query::result_digest>>> {
                try {
                    auto&& [result, hit_rate] = co_await sp.get_db().local().query(schema, cmd,
                            {only_digest ? query::result_request::only_digest : query::result_request::result_and_digest, da},
                            dht::partition_range_vector({dht::partition_range::make_singular({token, key})}), tr_state, timeout);
                    if (only_digest) {
                        co_return *result->digest();
                    } else {
                        co_return make_foreign(std::move(result));
                    }
                } catch(...) {
                    logger.debug("Failed to get data or digest: {:t}. Ignored.", std::current_exception());
                    co_return std::nullopt;
                }
            }
        );

        if (utils::get_local_injector().enter("paxos_error_after_save_promise")) {
            co_await coroutine::return_exception(utils::injected_error("injected_error_after_save_promise"));
        }

        auto upgrade_if_needed = [schema = std::move(schema), token, &paxos_store, timeout] (std::optional<proposal> p) -> future<std::optional<proposal>> {
            if (!p || p->update.schema_version() == schema->version()) {
                co_return std::move(p);
            }
            // In case current schema is not the same as the schema in the proposal
            // try to look it up first in the local schema_registry cache and upgrade
            // the mutation using schema from the cache.
            //
            // If there's no schema in the cache, then retrieve persisted column mapping
            // for that version and upgrade the mutation with it.
            logger.debug("Stored mutation references outdated schema version. "
                "Trying to upgrade the accepted proposal mutation to the most recent schema version.");
            const column_mapping& cm = co_await paxos_store.get_column_mapping(*schema, token, p->update.schema_version(), timeout);

            co_return std::make_optional(proposal(p->ballot, freeze(p->update.unfreeze_upgrading(schema, cm))));
        };

        auto [u1, u2] = co_await coroutine::all(std::bind(upgrade_if_needed, std::move(state._accepted_proposal)), std::bind(upgrade_if_needed, std::move(state._most_recent_commit)));

        co_return prepare_response(promise(std::move(u1), std::move(u2), std::move(data_or_digest)));
    } else {
        logger.debug("Promise rejected; {} is not sufficiently newer than {}", ballot, state._promised_ballot);
        tracing::trace(tr_state, "Promise rejected; {} is not sufficiently newer than {}", ballot, state._promised_ballot);
        // Return the currently promised ballot (rather than, e.g., the ballot of the last
        // accepted proposal) so the coordinator can make sure it uses a newer ballot next
        // time (#5667).
        co_return std::move(state._promised_ballot);
    }
}

future<bool> paxos_state::accept(storage_proxy& sp, paxos_store& paxos_store, tracing::trace_state_ptr tr_state, schema_ptr schema, dht::token token, const proposal& proposal,
        clock_type::time_point timeout) {
    co_await utils::get_local_injector().inject("paxos_accept_proposal_wait", utils::wait_for_message(std::chrono::minutes(2)));
    utils::latency_counter lc;
    lc.start();

    auto stats_updater = defer([&sp, schema, lc] () mutable noexcept {
        if (auto table = sp.get_db().local().get_tables_metadata().get_table_if_exists(schema->id())) {
            auto& stats = table->get_stats();
            stats.cas_accept.mark(lc.stop().latency());
        }
    });

    auto guard = co_await get_replica_lock(*schema, token, timeout);

    auto now_in_sec = utils::UUID_gen::unix_timestamp_in_sec(proposal.ballot);
    paxos_state state = co_await paxos_store.load_paxos_state(proposal.update.key(), schema, gc_clock::time_point(now_in_sec), timeout);

    // Accept the proposal if we promised to accept it or the proposal is newer than the one we promised.
    // Otherwise the proposal was cutoff by another Paxos proposer and has to be rejected.
    if (proposal.ballot == state._promised_ballot || proposal.ballot.timestamp() > state._promised_ballot.timestamp()) {
        logger.debug("Accepting proposal {}", proposal);
        tracing::trace(tr_state, "Accepting proposal {}", proposal);

        if (utils::get_local_injector().enter("paxos_error_before_save_proposal")) {
            co_await coroutine::return_exception(utils::injected_error("injected_error_before_save_proposal"));
        }

        co_await paxos_store.save_paxos_proposal(*schema, proposal, timeout);

        if (utils::get_local_injector().enter("paxos_error_after_save_proposal")) {
            co_await coroutine::return_exception(utils::injected_error("injected_error_after_save_proposal"));
        }
        co_return true;
    } else {
        logger.debug("Rejecting proposal for {} because in_progress is now {}", proposal, state._promised_ballot);
        tracing::trace(tr_state, "Rejecting proposal for {} because in_progress is now {}", proposal, state._promised_ballot);
        co_return false;
    }
}

future<> paxos_state::learn(storage_proxy& sp, paxos_store& paxos_store, schema_ptr schema, proposal decision, clock_type::time_point timeout,
        tracing::trace_state_ptr tr_state) {
    if (utils::get_local_injector().enter("paxos_error_before_learn")) {
        co_await coroutine::return_exception(utils::injected_error("injected_error_before_learn"));
    }

    utils::latency_counter lc;
    lc.start();

    auto stats_updater = defer([&sp, schema, lc] () mutable noexcept {
        if (auto table = sp.get_db().local().get_tables_metadata().get_table_if_exists(schema->id())) {
            auto& stats = table->get_stats();
            stats.cas_learn.mark(lc.stop().latency());
        }
    });

    replica::table& cf = sp.get_db().local().find_column_family(schema);
    db_clock::time_point t = cf.get_truncation_time();
    auto truncated_at = std::chrono::duration_cast<std::chrono::milliseconds>(t.time_since_epoch());
    // When saving a decision, also delete the last accepted proposal. This is just an
    // optimization to save space.
    // Even though there is no guarantee we will see decisions in the right order,
    // because messages can get delayed, so this decision can be older than our current most
    // recent accepted proposal/committed decision, saving it is always safe due to column timestamps.
    // Since the mutation uses the decision ballot timestamp, if cell timestamp of any current cell
    // is strictly greater than the decision one, saving the decision will not erase it.
    //
    // The table may have been truncated since the proposal was initiated. In that case, we
    // don't want to perform the mutation and potentially resurrect truncated data.
    if (utils::UUID_gen::unix_timestamp(decision.ballot) >= truncated_at) {
        logger.debug("Committing decision {}", decision);
        tracing::trace(tr_state, "Committing decision {}", decision);

        // In case current schema is not the same as the schema in the decision
        // try to look it up first in the local schema_registry cache and upgrade
        // the mutation using schema from the cache.
        //
        // If there's no schema in the cache, then retrieve persisted column mapping
        // for that version and upgrade the mutation with it.
        if (decision.update.schema_version() != schema->version()) {
            on_internal_error(logger, format("schema version in learn does not match current schema"));
        }

        // Skip the large-partition write guardrail for the Paxos learn write.
        // Paxos cannot recover from a partial-replica rejection here: rejecting
        // on a subset of replicas would leave the cluster in an inconsistent
        // state where some replicas have applied the decision and others
        // haven't. The decision was already accepted; it must be durably
        // committed by every reachable replica.
        co_await sp.mutate_locally(schema, decision.update, tr_state, db::commitlog::force_sync::yes, timeout,
                std::monostate{}, /* skip_large_data_guardrails */ true);
    } else {
        logger.debug("Not committing decision {} as ballot timestamp predates last truncation time", decision);
        tracing::trace(tr_state, "Not committing decision {} as ballot timestamp predates last truncation time", decision);
    }

    co_await utils::get_local_injector().inject("paxos_state_learn_after_mutate", utils::wait_for_message(5min));

    // We don't need to lock the partition key if there is no gap between loading paxos
    // state and saving it, and here we're just blindly updating.
    co_return co_await paxos_store.save_paxos_decision(*schema, decision, timeout);
}

future<> paxos_state::prune(paxos_store& paxos_store, schema_ptr schema, const partition_key& key, utils::UUID ballot, clock_type::time_point timeout,
        tracing::trace_state_ptr tr_state) {
    logger.debug("Delete paxos state for ballot {}", ballot);
    tracing::trace(tr_state, "Delete paxos state for ballot {}", ballot);
    co_await utils::get_local_injector().inject("paxos_state_prune_wait", utils::wait_for_message(5min));
    co_return co_await paxos_store.delete_paxos_decision(*schema, key, ballot, timeout);
}

static int32_t paxos_ttl_sec(const schema& s) {
    // Keep paxos state around for paxos_grace_seconds. If one of the Paxos participants
    // is down for longer than paxos_grace_seconds it is considered to be dead and must rebootstrap.
    // Otherwise its Paxos table state will be repaired by nodetool repair or Paxos repair.
    return std::chrono::duration_cast<std::chrono::seconds>(s.paxos_grace_seconds()).count();
}

static sstring paxos_state_cf_filter(const schema& s, const schema& state_schema) {
    return state_schema.cf_name() == db::system_keyspace::PAXOS
        ? format(" AND cf_id = {}", s.id().uuid())
        : sstring();
}

static const sstring paxos_state_table_suffix = "$paxos";

sstring paxos_store::paxos_state_table_name(std::string_view table_name) {
    sstring result(sstring::initialized_later(), table_name.size() + paxos_state_table_suffix.size());
    auto it = result.begin();
    it = std::copy(table_name.begin(), table_name.end(), it);
    std::copy(paxos_state_table_suffix.begin(), paxos_state_table_suffix.end(), it);
    return result;
}

paxos_store::paxos_store(db::system_keyspace& sys_ks, gms::feature_service& features, replica::database& db, migration_manager& mm,
        abort_source& as)
    : _sys_ks(sys_ks)
    , _features(features)
    , _db(db)
    , _mm(mm)
    , _as(as)
    , _prepared_statements_prune_timer([this] { prune_invalid_prepared_statements(); })
{
    if (this_shard_id() == 0) {
        _mm.get_notifier().register_listener(this);
    }
    _prepared_statements_prune_timer.arm_periodic(prepared_statements_prune_period);
}

paxos_store::~paxos_store() {
    SCYLLA_ASSERT(_stopped);
}

future<> paxos_store::stop() {
    _prepared_statements_prune_timer.cancel();
    auto stopped = this_shard_id() == 0 
        ? _mm.get_notifier().unregister_listener(this) 
        : make_ready_future<>();
    return stopped.then([this] { _stopped = true; });
}

future<double> paxos_store::get_copy_progress() {
    const auto [completed, total] = co_await container().map_reduce0([] (const paxos_store& store) {
        return std::pair(store._copy_progress.completed, store._copy_progress.total);
    }, std::pair(0.0, 0.0), [] (std::pair<double, double> a, std::pair<double, double> b) {
        return std::pair(a.first + b.first, a.second + b.second);
    });
    co_return total ? 100 * completed / total : 0;
}

void paxos_store::prune_invalid_prepared_statements() {
    std::erase_if(_prepared_statements, [] (const auto& entry) {
        return !entry.second;
    });
}

const paxos_store::prepared_statement_cache& paxos_store::get_prepared_statements_cache() const {
    return _prepared_statements;
}

void paxos_store::set_prepared_statements_prune_period(seastar::lowres_clock::duration period) {
    SCYLLA_ASSERT(_prepared_statements_prune_timer.armed());
    _prepared_statements_prune_timer.rearm_periodic(period);
}

schema_ptr paxos_store::create_paxos_state_schema(const schema& s) {
    schema_builder builder(this_smp_shard_count(), std::nullopt, s.ks_name(), paxos_state_table_name(s.cf_name()),
        // partition key
        {{"row_key", bytes_type}}, // byte representation of a row key that hashes to the same token as original
        // clustering key
        {},
        // regular columns
        {
            {"promise", timeuuid_type},
            {"most_recent_commit", bytes_type}, // serialization format is defined by frozen_mutation idl
            {"most_recent_commit_at", timeuuid_type},
            {"proposal", bytes_type}, // serialization format is defined by frozen_mutation idl
            {"proposal_ballot", timeuuid_type},
        },
        // static columns
        {},
        // regular column name type
        utf8_type,
        // comment
        fmt::format("Paxos state for {}.{}", s.ks_name(), s.cf_name())
    );
    builder.set_gc_grace_seconds(0);
    builder.with_hash_version();
    return builder.build(schema_builder::compact_storage::no);
}

schema_ptr paxos_store::try_get_paxos_state_schema(const schema& s) const {
    // Throw if the base table has been dropped or recreated.
    // We can't rely on s.table() since a table is stored in tables_metadata as an lw_shared_ptr,
    // and can live for a while without being referenced from it.
    _db.find_column_family(s.id());

    const auto& tables = _db.get_tables_metadata();
    const auto state_table_id = tables.get_table_id_if_exists({s.ks_name(), paxos_state_table_name(s.cf_name())});
    return state_table_id ? tables.get_table(state_table_id).schema() : nullptr;
}

future<> paxos_store::create_paxos_state_table(const schema& s, db::timeout_clock::time_point timeout) {
    auto retries = _mm.get_concurrent_ddl_retries();
    while (true) {
        try {
            auto guard = co_await _mm.start_group0_operation(raft_timeout{.value = timeout}, &_as);
            if (try_get_paxos_state_schema(s)) {
                // read_apply_mutex is acquired in start_group0_operation and in
                // group0_state_machine::apply. This guarantees that merge_schema has
                // already completed, the new schema is published on all shards,
                // and it's safe to use it on the original shard once we return from invoke_on.

                break;
            }
            if (!_db.find_keyspace(s.ks_name()).uses_tablets()
                    && !_mm.get_storage_proxy().get_token_metadata_ptr()->tablets().has_tablet_map(s.id())) {
                // The migration of the keyspace was rolled back meanwhile, so the nodes
                // keep the Paxos state of the table in system.paxos again.
                paxos_state::logger.info("Not creating paxos state table for \"{}.{}\": the keyspace rolled back to vnodes",
                        s.ks_name(), s.cf_name());
                break;
            }
            const auto state_schema = create_paxos_state_schema(s);
            auto muts = co_await prepare_new_column_family_announcement(_mm.get_storage_proxy(), 
                std::move(state_schema),
                guard.write_timestamp());
            co_await _mm.announce(std::move(muts),
                std::move(guard),
                fmt::format("Create paxos state table for \"{}.{}\"", s.ks_name(), s.cf_name()),
                raft_timeout{.value = timeout}, &_as);
            break;
        } catch (const service::group0_concurrent_modification& ex) {
            paxos_state::logger.warn("Failed to create paxos state table for \"{}.{}\" due to guard conflict.{}.",
                s.ks_name(), s.cf_name(),
                retries ? " Retrying" : " Number of retries exceeded, giving up");
            if (retries--) {
                continue;
            }
            throw;
        }
    }
}

future<> paxos_store::ensure_initialized(const schema& s, db::timeout_clock::time_point timeout) {
    if (try_get_paxos_state_schema(s)) {
        return make_ready_future<>();
    }
    paxos_state::logger.info("Creating paxos state table for \"{}.{}\", timeout {} millis", 
        s.ks_name(), s.cf_name(), duration_cast<std::chrono::milliseconds>(timeout - lowres_clock::now()).count());
    return container().invoke_on(0, &paxos_store::create_paxos_state_table, std::ref(s), timeout);
}

void paxos_store::on_before_drop_column_family(const schema& schema, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    if (const auto state_schema = try_get_paxos_state_schema(schema); state_schema) {
        auto muts = prepare_column_family_drop_announcement(_mm.get_storage_proxy(), 
            state_schema->ks_name(),
            state_schema->cf_name(),
            timestamp,
            drop_views::yes,
            true).get();
        mutations.insert(mutations.end(), std::make_move_iterator(muts.begin()), std::make_move_iterator(muts.end()));
    }
}

std::optional<std::string_view> paxos_store::try_get_base_table(std::string_view cf_name) {
    if (!cf_name.ends_with(paxos_state_table_suffix)) {
        return std::nullopt;
    }
    return cf_name.substr(0, cf_name.size() - paxos_state_table_suffix.size());
}

namespace {
    // A replica must not acknowledge a paxos promise or accept before it is
    // durable, otherwise it can forget it after a crash and let a competing
    // proposer get a different value chosen.
    // wait_for_sync_to_commitlog is not stored in the schema tables, so it is
    // set here rather than in create_paxos_state_schema(): initializers run
    // for every schema built for these tables, including the ones loaded
    // from disk or received from other nodes.
    const auto set_wait_for_sync_to_commitlog = schema_builder::register_schema_initializer([](schema_builder& builder) {
        if (paxos_store::try_get_base_table(builder.cf_name())) {
            builder.set_wait_for_sync_to_commitlog(true);
        }
    });
}

future<cql3::untyped_result_set> paxos_store::do_execute_cql_with_timeout(const schema& s, paxos_state_query query,
        noncopyable_function<sstring(const schema&, const schema&)> make_query,
        db::timeout_clock::time_point timeout,
        std::vector<data_value_or_unset> values)
{
    auto paxos_cache_key = prepared_statement_cache_key{s.id(), query};
    const auto it = _prepared_statements.find(paxos_cache_key);
    auto ps_ptr = it != _prepared_statements.end()
        ? it->second
        : prepared_statement_ptr();

    auto& qp = _sys_ks.query_processor();
    const auto now = db::timeout_clock::now();
    const auto d = now < timeout
        ? timeout - now
        : db::timeout_clock::duration::zero(); // let the `storage_proxy` time out the query down the call chain
    service::client_state client_state(service::client_state::internal_tag{},
        timeout_config{d, d, d, d, d, d, d});
    service::query_state qs(client_state, empty_service_permit());

    shared_ptr<cql_transport::messages::result_message::prepared> prepared_msg;
    if (!ps_ptr) {
        const auto state_schema = co_await get_paxos_state_schema(s, timeout);
        const auto req = make_query(s, *state_schema);
        prepared_msg = co_await qp.prepare(req, qs, cql3::internal_dialect());
        ps_ptr = prepared_msg->get_prepared();
        if (!ps_ptr) {
            on_internal_error(paxos_state::logger, "prepared statement is null");
        }
        _prepared_statements.insert_or_assign(std::move(paxos_cache_key), ps_ptr);
    }
    // Use an explicit page size to avoid inflating the non-paged reads metric.
    // Each paxos state query returns at most one row, so paging never kicks in.
    // LIMIT 1 in the query causes may_need_paging() to short-circuit to false
    // (row_limit <= 1), avoiding pager allocation overhead entirely.
    const auto qo = qp.make_internal_options(ps_ptr, values, db::consistency_level::ONE,
        1000, service::node_local_only::yes);
    const auto st = ps_ptr->statement;

    const auto result_ptr = co_await st->execute(qp, qs, qo, std::nullopt);
    co_return cql3::untyped_result_set(result_ptr);
}

template <typename... Args>
future<cql3::untyped_result_set> paxos_store::execute_cql_with_timeout(const schema& s, paxos_state_query query,
        noncopyable_function<sstring(const schema&, const schema&)> make_query,
        db::timeout_clock::time_point timeout,
        Args&&... args) {
    return do_execute_cql_with_timeout(s,
        query,
        std::move(make_query),
        timeout,
        { data_value(std::forward<Args>(args))... }
    );
}

future<column_mapping> paxos_store::get_column_mapping(const schema& query_schema,
        dht::token token, table_schema_version version, clock_type::time_point timeout)
{
    if (const auto s = local_schema_registry().get_or_null(version); s) {
        co_return s->get_column_mapping();
    }

    if (auto cm = co_await db::schema_tables::get_column_mapping_if_exists(_sys_ks, query_schema.id(), version)) {
        co_return std::move(*cm);
    }

    // The mapping is missing locally. This happens on a pending tablet replica that
    // received migrated paxos state referencing an old schema version before the
    // schema history for that version was synced to this node. Auto-heal by fetching
    // the missing mappings from the tablet's other replicas, then retry the lookup
    // (which now throws if the version is genuinely gone, e.g. cleaned up as too old).
    if (const auto& t = query_schema.table(); t.uses_tablets()) {
        key_lock_map<table_id>::guard g(_table_lock_map, query_schema.id());
        const auto skip_fetch = g.sem().current() == 0;
        co_await g.lock(timeout);
        if (!skip_fetch) {
            abort_on_expiry aoe(timeout);
            co_await _mm.fetch_column_mappings(query_schema.id(),
                t.get_effective_replication_map()->get_natural_replicas(token),
                true /* ignore_down_replicas */,
                aoe.abort_source());
        }
    }

    co_return co_await db::schema_tables::get_column_mapping(_sys_ks, query_schema.id(), version);
}

future<schema_ptr> paxos_store::get_paxos_state_schema(const schema& s, db::timeout_clock::time_point timeout) const {
    if (!s.table().uses_tablets()) {
        co_return db::system_keyspace::paxos();
    }

    // The paxos state schema only includes the partition key from the base table.
    // Since partition keys can't be altered via CQL, the paxos schema doesn't need to change
    // when the base schema changes.
    // When the LWT coordinator sends RPCs to replicas, some may not yet have the paxos schema.
    // Wait for the schema to appear here via read_barrier, or throw 'no_such_column_family'
    // if the base table was dropped (see try_get_paxos_state_schema).

    if (!_features.lwt_with_tablets) {
        on_internal_error(paxos_state::logger, "lwt_with_tablets is not supported");
    }
    if (const auto state_schema = try_get_paxos_state_schema(s); state_schema) {
        co_return state_schema;
    }

    paxos_state::logger.debug("get_paxos_state_schema for {}.{}({}), paxos state table doesn't exist, "
        "running group0.read_barrier", s.ks_name(), s.cf_name(), s.id());
    abort_on_expiry aoe(timeout);
    co_await _mm.get_group0_barrier().trigger(aoe.abort_source());

    if (const auto state_schema = try_get_paxos_state_schema(s); state_schema) {
        co_return state_schema;
    }

    // 1. It is guaranteed that the `s` parameter refers to the exact same schema version
    // that was present at the beginning of sp::cas(). This holds because the schema
    // version is passed explicitly as an RPC argument to replicas.
    //
    // 2. The initial call to ensure_initialized() in sp::cas() ensures that the Paxos state
    // table is created for that specific schema version of the user table.
    //
    // 3. The call to group0.read_barrier() (get_group0_barrier().trigger above) ensures that
    // the current node and shard observe the latest version of the group0 state.
    // While this version may include unrelated schema changes, it cannot miss the
    // Paxos state table creation (from step 2), as that happens before sending RPCs to replicas.
    //
    // 4. The "unrelated schema changes" may include a drop of the base user table
    // (and with it, the Paxos state table). However, we guard against this case via the
    // db.find_column_family(s.id()) check in try_get_paxos_state_schema().
    //
    // 5. If we still encounter a case where the base table exists but the Paxos state table
    // does not, it likely indicates a broken invariant — possibly due to a bug, so we
    // call on_internal_error() here.

    on_internal_error(paxos_state::logger, fmt::format("failed to obtain paxos state schema for '{}.{}'",
        s.ks_name(), s.cf_name()));
}

future<paxos_state> paxos_store::load_paxos_state(partition_key_view key, schema_ptr s, gc_clock::time_point now,
    db::timeout_clock::time_point timeout)
{
    co_await utils::get_local_injector().inject("load_paxos_state-enter", utils::wait_for_message(60s));

    // FIXME: we need execute_cql_with_now()
    (void)now;
    const auto results = co_await execute_cql_with_timeout(
        *s,
        paxos_state_query::load,
        [] (const schema& s, const schema& state_s) {
            return format("SELECT * FROM \"{}\".\"{}\" WHERE row_key = ?{} LIMIT 1",
                state_s.ks_name(), state_s.cf_name(),
                paxos_state_cf_filter(s, state_s)
            );
        },
        timeout,
        to_legacy(*key.get_compound_type(*s), key.representation())
    );
    if (results.empty()) {
        co_return service::paxos::paxos_state();
    }
    auto& row = results.one();
    auto promised = row.has("promise")
                    ? row.get_as<utils::UUID>("promise") : utils::UUID_gen::min_time_UUID();

    std::optional<service::paxos::proposal> accepted;
    if (row.has("proposal")) {
        accepted = service::paxos::proposal(row.get_as<utils::UUID>("proposal_ballot"),
                cql3::ser::deserialize_blob_as<frozen_mutation>(row, "proposal"));
    }

    std::optional<service::paxos::proposal> most_recent;
    if (row.has("most_recent_commit_at")) {
        // the value can be missing if it was pruned, supply empty one since
        // it will not going to be used anyway
        auto fm = row.has("most_recent_commit") ?
                    cql3::ser::deserialize_blob_as<frozen_mutation>(row, "most_recent_commit") :
                    freeze(mutation(s, key));
        most_recent = service::paxos::proposal(row.get_as<utils::UUID>("most_recent_commit_at"),
                std::move(fm));
    }

    co_return service::paxos::paxos_state(promised, std::move(accepted), std::move(most_recent));
}

future<> paxos_store::save_paxos_promise(const schema& s, const partition_key& key, const utils::UUID& ballot, db::timeout_clock::time_point timeout) {
    co_await execute_cql_with_timeout(
            s,
            paxos_state_query::save_promise,
            [] (const schema& s, const schema& state_s) {
                return format("UPDATE \"{}\".\"{}\" USING TIMESTAMP ? AND TTL ? SET promise = ? WHERE row_key = ?{}",
                    state_s.ks_name(), state_s.cf_name(),
                    paxos_state_cf_filter(s, state_s)
                );
            },
            timeout,
            utils::UUID_gen::micros_timestamp(ballot),
            paxos_ttl_sec(s),
            ballot,
            to_legacy(*key.get_compound_type(s), key.representation())
        );
}

future<> paxos_store::save_paxos_proposal(const schema& s, const proposal& proposal, db::timeout_clock::time_point timeout) {
    partition_key_view key = proposal.update.key();
    co_await execute_cql_with_timeout(
            s,
            paxos_state_query::save_proposal,
            [] (const schema& s, const schema& state_s) {
                return format("UPDATE \"{}\".\"{}\" USING TIMESTAMP ? AND TTL ? SET promise = ?, proposal_ballot = ?, proposal = ? WHERE row_key = ?{}",
                    state_s.ks_name(), state_s.cf_name(),
                    paxos_state_cf_filter(s, state_s)
                );
            },
            timeout,
            utils::UUID_gen::micros_timestamp(proposal.ballot),
            paxos_ttl_sec(s),
            proposal.ballot,
            proposal.ballot,
            ser::serialize_to_buffer<bytes>(proposal.update),
            to_legacy(*key.get_compound_type(s), key.representation())
        );
}

future<> paxos_store::save_paxos_decision(const schema& s, const proposal& decision, db::timeout_clock::time_point timeout) {
    // We always erase the last proposal when we learn about a new Paxos decision. The ballot
    // timestamp of the decision is used for entire mutation, so if the "erased" proposal is more
    // recent it will naturally stay on top.
    // Erasing the last proposal is just an optimization and does not affect correctness:
    // sp::begin_and_repair_paxos will exclude an accepted proposal if it is older than the most
    // recent commit.
    partition_key_view key = decision.update.key();
    co_await execute_cql_with_timeout(
            s,
            paxos_state_query::save_decision,
            [] (const schema& s, const schema& state_s) {
                return format("UPDATE \"{}\".\"{}\" USING TIMESTAMP ? AND TTL ? SET proposal_ballot = null, proposal = null, "
                       "most_recent_commit_at = ?, most_recent_commit = ? WHERE row_key = ?{}",
                    state_s.ks_name(), state_s.cf_name(),
                    paxos_state_cf_filter(s, state_s)
                );
            },
            timeout,
            utils::UUID_gen::micros_timestamp(decision.ballot),
            paxos_ttl_sec(s),
            decision.ballot,
            ser::serialize_to_buffer<bytes>(decision.update),
            to_legacy(*key.get_compound_type(s), key.representation())
        );
}

future<> paxos_store::delete_paxos_decision(const schema& s, const partition_key& key, utils::UUID ballot, db::timeout_clock::time_point timeout) {
    // This should be called only if a learn stage succeeded on all replicas.
    // In this case we can remove learned paxos value using ballot's timestamp which
    // guarantees that if there is more recent round it will not be affected.

    co_await execute_cql_with_timeout(
            s,
            paxos_state_query::delete_decision,
            [] (const schema& s, const schema& state_s) {
                return format("DELETE most_recent_commit FROM \"{}\".\"{}\" USING TIMESTAMP ? WHERE row_key = ?{}",
                    state_s.ks_name(), state_s.cf_name(),
                    paxos_state_cf_filter(s, state_s)
                );
            },
            timeout,
            utils::UUID_gen::micros_timestamp(ballot),
            to_legacy(*key.get_compound_type(s), key.representation())
        );
}

// Copies into `dst` the row marker and cells of `src` which are live at `now` under
// `tomb`, keeping their timestamps and expiry. Returns whether it copied anything.
static bool copy_live_row(const schema& dst_schema, deletable_row& dst, const schema& src_schema, const deletable_row& src,
        tombstone tomb, gc_clock::time_point now) {
    bool copied = false;
    if (src.marker().is_live(tomb, now)) {
        dst.apply(src.marker());
        copied = true;
    }
    src.cells().for_each_cell([&] (column_id id, const atomic_cell_or_collection& c) {
        const auto& src_def = src_schema.regular_column_at(id);
        if (!c.as_atomic_cell(src_def).is_live(tomb, now, false)) {
            return;
        }
        // Both Paxos state schemas are expected to have the same regular columns.
        dst.cells().apply(dst_schema.regular_column_at(id), c.copy(*src_def.type));
        copied = true;
    });
    // A pruned decision keeps its ballot but not its value. Delete the value in the
    // target too, or the target pairs the ballot with an older value it holds.
    const auto& at_def = *src_schema.get_column_definition("most_recent_commit_at");
    const auto& commit_def = *src_schema.get_column_definition("most_recent_commit");
    const auto* at = src.cells().find_cell(at_def.id);
    if (at && at->as_atomic_cell(at_def).is_live(tomb, now, false)) {
        const auto* commit = src.cells().find_cell(commit_def.id);
        if (!commit || !commit->as_atomic_cell(commit_def).is_live(tomb, now, false)) {
            dst.cells().apply(*dst_schema.get_column_definition("most_recent_commit"),
                    atomic_cell::make_dead(at->as_atomic_cell(at_def).timestamp(), now));
        }
    }
    return copied;
}

namespace internal {

utils::chunked_vector<mutation> system_paxos_to_paxos_state_tables(const mutation& system_paxos_mutation,
        const std::unordered_map<table_id, schema_ptr>& state_schemas, gc_clock::time_point now) {
    const auto& src_schema = *system_paxos_mutation.schema();
    const auto& src = system_paxos_mutation.partition();
    utils::chunked_vector<mutation> result;
    for (const auto& e : src.clustered_rows()) {
        const auto base = table_id(value_cast<utils::UUID>(uuid_type->deserialize(e.key().explode(src_schema).front())));
        const auto it = state_schemas.find(base);
        if (it == state_schemas.end()) {
            continue;
        }
        const auto& dst_schema = *it->second;
        // Both tables are keyed by the same row_key blob.
        mutation m(it->second, system_paxos_mutation.key());
        auto& row = m.partition().clustered_row(dst_schema, clustering_key::make_empty());
        if (copy_live_row(dst_schema, row, src_schema, e.row(), src.tombstone_for_row(src_schema, e).tomb(), now)) {
            result.push_back(std::move(m));
        }
    }
    return result;
}

std::optional<mutation> paxos_state_table_to_system_paxos(const mutation& state_table_mutation, table_id base,
        gc_clock::time_point now) {
    const auto& src_schema = *state_table_mutation.schema();
    const auto& src = state_table_mutation.partition();
    const auto dst_schema = db::system_keyspace::paxos();
    mutation m(dst_schema, state_table_mutation.key());
    auto& row = m.partition().clustered_row(*dst_schema,
            clustering_key::from_single_value(*dst_schema, uuid_type->decompose(base.uuid())));
    bool copied = false;
    for (const auto& e : src.clustered_rows()) {
        copied |= copy_live_row(*dst_schema, row, src_schema, e.row(), src.tombstone_for_row(src_schema, e).tomb(), now);
    }
    if (!copied) {
        return std::nullopt;
    }
    return m;
}

} // namespace internal

namespace {

struct copy_stats {
    size_t copied = 0;
    size_t skipped = 0;

    copy_stats& operator+=(const copy_stats& o) {
        copied += o.copied;
        skipped += o.skipped;
        return *this;
    }
};

} // anonymous namespace

// Applies `convert` to every partition of the table `source_id` stored on this shard and
// writes what it returns to the memtables of this node, skipping the commitlog. Counts the
// table in `progress` as it goes: the reader returns the partitions in token order.
// Holds an operation on each table while it reads or writes its data, so that a DROP of the
// table waits for it, as for regular reads and writes. Another node may drop a migrating table
// at any time, and with it its $paxos table, so the copy skips the tables it no longer finds.
template <typename Convert>
static future<copy_stats> copy_local_partitions(replica::database& db, table_id source_id,
        paxos_state_copy_progress& progress, abort_source& as, Convert convert) {
    const auto tables_done = progress.completed;
    const auto table = db.get_tables_metadata().get_table_if_exists(source_id);
    if (!table) {
        progress.completed = tables_done + 1;
        co_return copy_stats{};
    }
    const auto read_op = table->read_in_progress();
    auto s = table->schema();
    auto permit = co_await db.obtain_reader_permit(*table, "paxos_state_migration", db::no_timeout, {});
    auto reader = table->make_streaming_reader(s, std::move(permit), query::full_partition_range, gc_clock::now());
    copy_stats stats;
    // Limit the writes in flight by count. A memory limit isn't needed, since learn and prune
    // clear the Paxos values and leave rows small. Keep the count low, as each write goes to its
    // row's shard through the cross-shard queue that client requests use too.
    constexpr size_t max_writes_in_flight = 64;
    semaphore writes(max_writes_in_flight);
    std::exception_ptr write_ex;
    std::exception_ptr ex;
    try {
        while (auto mo = co_await read_mutation_from_mutation_reader(reader)) {
            as.check();
            progress.completed = tables_done + double(dht::unbias(mo->token())) / 0x1p64;
            for (auto& m : co_await convert(*mo)) {
                const auto target = db.get_tables_metadata().get_table_if_exists(m.schema()->id());
                if (!target) {
                    continue;
                }
                // system.paxos is in a local keyspace, which cleanup skips, so it keeps the state of
                // ranges this node no longer replicates, e.g. after another node bootstrapped, until
                // that state expires. This node has no tablet replica for such ranges, so skip them.
                auto shards = target->get_effective_replication_map()->get_sharder(*m.schema()).shard_for_writes(m.token());
                if (shards.empty()) {
                    ++stats.skipped;
                    continue;
                }
                if (write_ex) {
                    break;
                }
                auto units = co_await get_units(writes, 1);
                auto fm = make_lw_shared<const frozen_mutation>(freeze(m));
                auto gs = make_lw_shared<const global_schema_ptr>(m.schema());
                // Waited for below, by taking all the units.
                (void)parallel_for_each(std::move(shards), [&db, fm = fm.get(), gs = gs.get()] (shard_id shard) {
                    return db.container().invoke_on(shard, [fm, gs] (replica::database& local_db) {
                        return gs->get(db::no_timeout).then([&local_db, fm] (schema_ptr s) {
                            const auto t = local_db.get_tables_metadata().get_table_if_exists(s->id());
                            if (!t) {
                                return make_ready_future<>();
                            }
                            return local_db.apply_in_memory(*fm, std::move(s), db::rp_handle(), db::no_timeout,
                                    db::noop_large_data_guardrail::instance()).finally([t, op = t->write_in_progress()] {});
                        });
                    });
                }).then_wrapped([fm, gs, units = std::move(units), &write_ex] (future<> f) {
                    if (f.failed()) {
                        // Skip a table a DROP removed, as the lookups above do.
                        auto ex = f.get_exception();
                        if (!try_catch<data_dictionary::no_such_column_family>(ex)) {
                            write_ex = std::move(ex);
                        }
                    }
                });
                ++stats.copied;
            }
            if (write_ex) {
                break;
            }
        }
    } catch (...) {
        ex = std::current_exception();
    }
    co_await writes.wait(max_writes_in_flight);
    co_await reader.close();
    if (!ex) {
        ex = std::move(write_ex);
    }
    if (ex) {
        co_await coroutine::return_exception_ptr(std::move(ex));
    }
    progress.completed = tables_done + 1;
    co_return stats;
}

// Whether LWT can run on `s`, so that `s` may get a Paxos state table. Mirrors what
// storage_proxy::cas() and modification_statement reject.
static bool supports_lwt(const schema& s) {
    return !s.is_view() && !s.is_counter() && !cdc::is_log_schema(s) && !paxos_store::try_get_base_table(s.cf_name());
}

std::optional<paxos_state_copy> plan_paxos_state_copy(replica::database& db, std::optional<storage_mode> current_storage_mode) {
    // Copy on the restart that switches storage mode, i.e., when the published mode differs from
    // the one this node booted with. The node publishes its new mode only after the copy, so a
    // crash in the middle copies again. That's harmless: the copy keeps the original timestamps,
    // so the newer state the node got meanwhile wins.
    const auto intended = db.get_node_storage_mode();
    if (!intended || current_storage_mode.value_or(storage_mode::vnodes) == *intended) {
        return std::nullopt;
    }

    paxos_state_copy copy{.to_tablets = *intended == storage_mode::tablets};
    const auto& tablets = db.get_token_metadata().tablets();
    for (const auto& ks_name : db.get_non_system_keyspaces()) {
        const auto& ks = db.find_keyspace(ks_name);
        if (ks.uses_tablets()) {
            continue;
        }
        for (const auto& s : ks.metadata()->tables()) {
            if (!tablets.has_tablet_map(s->id()) || !supports_lwt(*s)) {
                continue;
            }
            // Going back to vnodes, copy only the tables that have a Paxos state table: the others have no
            // state to copy.
            if (copy.to_tablets || db.has_schema(ks_name, paxos_store::paxos_state_table_name(s->cf_name()))) {
                copy.tables.insert(s->id());
            }
        }
    }
    if (copy.tables.empty()) {
        return std::nullopt;
    }
    return copy;
}

// The schemas of the Paxos state tables of the tables in `copy` which exist on this shard,
// keyed by their base table.
static std::unordered_map<table_id, schema_ptr> get_paxos_state_schemas(replica::database& db, const paxos_state_copy& copy) {
    const auto& tables = db.get_tables_metadata();
    std::unordered_map<table_id, schema_ptr> result;
    for (const auto& base : copy.tables) {
        const auto base_table = db.get_tables_metadata().get_table_if_exists(base);
        if (!base_table) {
            continue;
        }
        const auto& base_schema = *base_table->schema();
        const auto name = paxos_store::paxos_state_table_name(base_schema.cf_name());
        if (const auto id = tables.get_table_id_if_exists({base_schema.ks_name(), name})) {
            if (const auto state_table = db.get_tables_metadata().get_table_if_exists(id)) {
                result.emplace(base, state_table->schema());
            }
        }
    }
    return result;
}

future<> paxos_store::copy_pending_state() {
    if (!_pending_copy) {
        on_internal_error(paxos_state::logger, "No Paxos state copy is pending");
    }
    const auto copy = *_pending_copy;
    paxos_state::logger.info("Copying the Paxos state of {} table(s) under vnodes-to-tablets migration from {} to {}",
            copy.tables.size(), copy.to_tablets ? "system.paxos" : "$paxos tables",
            copy.to_tablets ? "$paxos tables" : "system.paxos");

    // Only live data is copied. That's enough: Paxos deletes only an accepted proposal and a
    // commit value, both just to save space, and never a promise or a commit ballot, which it
    // only overwrites with newer ones. So the copy always carries the latest of them.
    const auto now = gc_clock::now();
    const auto stats = co_await container().map_reduce0([&] (paxos_store& store) -> future<copy_stats> {
        auto& db = store._db;
        copy_stats stats;
        auto& progress = store._copy_progress;
        if (copy.to_tablets) {
            progress = {.total = 1};
            auto state_schemas = get_paxos_state_schemas(db, copy);
            std::unordered_map<table_id, schema_ptr> missing_state_schemas;
            std::unordered_map<table_id, table_id> base_of_missing;
            for (const auto& base : copy.tables) {
                if (state_schemas.contains(base)) {
                    continue;
                }
                if (const auto base_table = db.get_tables_metadata().get_table_if_exists(base)) {
                    auto s = paxos_store::create_paxos_state_schema(*base_table->schema());
                    base_of_missing.emplace(s->id(), base);
                    missing_state_schemas.emplace(base, std::move(s));
                }
            }
            stats += co_await copy_local_partitions(db, db::system_keyspace::paxos()->id(), progress, store._as,
                    [&] (const mutation& m) -> future<utils::chunked_vector<mutation>> {
                // A table that saw no LWT since the migration started has no $paxos table yet. Create it
                // once a partition has live state of the table, which a conversion into its missing
                // schema detects.
                if (!missing_state_schemas.empty()) {
                    for (const auto& converted : internal::system_paxos_to_paxos_state_tables(m, missing_state_schemas, now)) {
                        const auto base = base_of_missing.at(converted.schema()->id());
                        missing_state_schemas.erase(base);
                        const auto base_table = db.get_tables_metadata().get_table_if_exists(base);
                        if (!base_table) {
                            continue;
                        }
                        // Any other failure fails the boot, and the next boot copies again.
                        try {
                            co_await store.ensure_initialized(*base_table->schema(), db::timeout_clock::now() + std::chrono::seconds(60));
                        } catch (const data_dictionary::no_such_column_family&) {
                            continue;
                        }
                        state_schemas = get_paxos_state_schemas(db, copy);
                    }
                }
                co_return internal::system_paxos_to_paxos_state_tables(m, state_schemas, now);
            });
        } else {
            const auto state_schemas = get_paxos_state_schemas(db, copy);
            progress = {.total = double(state_schemas.size())};
            for (const auto& [base, state_schema] : state_schemas) {
                stats += co_await copy_local_partitions(db, state_schema->id(), progress, store._as,
                        [base, now] (const mutation& m) -> future<utils::chunked_vector<mutation>> {
                    utils::chunked_vector<mutation> result;
                    if (auto converted = internal::paxos_state_table_to_system_paxos(m, base, now)) {
                        result.push_back(std::move(*converted));
                    }
                    co_return result;
                });
            }
        }
        co_return stats;
    }, copy_stats{}, [] (copy_stats a, const copy_stats& b) { return a += b; });

    // The copy skips the commitlog, so flush it before the node takes part in Paxos. A crash
    // before then leaves the copy pending, and the node makes it again on restart.
    std::vector<table_id> targets;
    if (copy.to_tablets) {
        for (const auto& [base, state_schema] : get_paxos_state_schemas(_db, copy)) {
            targets.push_back(state_schema->id());
        }
    } else {
        targets.push_back(db::system_keyspace::paxos()->id());
    }
    co_await container().invoke_on_all([&targets] (paxos_store& store) -> future<> {
        for (const auto& id : targets) {
            if (const auto t = store._db.get_tables_metadata().get_table_if_exists(id)) {
                co_await t->flush();
            } else if (id == db::system_keyspace::paxos()->id()) {
                // system.paxos can't be dropped. If it's gone, the copy skipped its writes.
                on_internal_error(paxos_state::logger, "Cannot flush system.paxos after the Paxos state copy: the table is missing");
            }
        }
    });
    co_await container().invoke_on_all([] (paxos_store& store) {
        store._pending_copy.reset();
    });

    paxos_state::logger.info("Copied the Paxos state of {} table(s) under vnodes-to-tablets migration: {} row(s),"
            " skipped {} row(s) of ranges this node does not replicate",
            copy.tables.size(), stats.copied, stats.skipped);
}

} // end of namespace "service::paxos"
