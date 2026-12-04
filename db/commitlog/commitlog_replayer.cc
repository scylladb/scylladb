/*
 * Modified by ScyllaDB
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

#include "utils/assert.hh"
#include <memory>
#include <vector>
#include <algorithm>
#include <unordered_map>
#include <ranges>
#include "utils/chunked_vector.hh"

#include <seastar/core/future.hh>
#include <seastar/core/sharded.hh>

#include "commitlog.hh"
#include "commitlog_replayer.hh"
#include "replica/database.hh"
#include "locator/abstract_replication_strategy.hh"
#include "db/system_keyspace.hh"
#include "utils/log.hh"
#include "mutation/converting_mutation_partition_applier.hh"
#include "commitlog_entry.hh"
#include "validation.hh"
#include "mutation/mutation_partition_view.hh"
#include <seastar/core/on_internal_error.hh>
#include "locator/tablet_replication_strategy.hh"
#include "raft_commitlog_replay_buffer.hh"

static logging::logger rlogger("commitlog_replayer");

// Thrown when a raft batch cannot be replayed. Unlike a bad mutation entry, a
// raft batch must not be skipped: see the catch in impl::process().
class raft_replay_error : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

class db::commitlog_replayer::impl {
    struct column_mappings {
        std::unordered_map<table_schema_version, column_mapping> map;
        future<> stop() { return make_ready_future<>(); }
    };

    // we want the processing methods to be const, since they use
    // shard-sharing of data -> read only
    // this one is special since it is thread local.
    // Should actually make sharded::local a const function (it does
    // not modify content), but...
    mutable seastar::sharded<column_mappings> _column_mappings;

    friend class db::commitlog_replayer;
public:
    impl(seastar::sharded<replica::database>& db, seastar::sharded<db::system_keyspace>& sys_ks,
            seastar::sharded<raft_commitlog_replay_buffer>* raft_buffer, seastar::sharded<cql3::query_processor>* qp,
            commitlog_replayer::table_filter filter, sstring context);

    future<> init();

    struct stats {
        uint64_t invalid_mutations = 0;
        uint64_t skipped_mutations = 0;
        uint64_t applied_mutations = 0;
        uint64_t corrupt_bytes = 0;
        uint64_t truncated_at = 0;
        uint64_t broken_files = 0;
        // Message of a segment_data_corruption_error. Kept per file, operator+= leaves it out.
        sstring corruption;

        stats& operator+=(const stats& s) {
            invalid_mutations += s.invalid_mutations;
            skipped_mutations += s.skipped_mutations;
            applied_mutations += s.applied_mutations;
            corrupt_bytes += s.corrupt_bytes;
            broken_files += s.broken_files;
            return *this;
        }
        stats operator+(const stats& s) const {
            stats tmp = *this;
            tmp += s;
            return tmp;
        }
    };

    // move start/stop of the thread local bookkeep to "top level"
    // and also make sure to SCYLLA_ASSERT on it actually being started.
    future<> start() {
        return _column_mappings.start();
    }
    future<> stop() {
        return _column_mappings.stop();
    }

    future<> process(stats*, detail::commitlog_entry_serialization_format, commitlog::buffer_and_replay_position buf_rp) const;
    future<stats> recover(const commitlog::descriptor&, const commitlog::replay_state&) const;
    detail::commitlog_entry_serialization_format get_entry_format(const commitlog::descriptor&) const;

    typedef std::unordered_map<table_id, replay_position> rp_map;
    typedef std::unordered_map<unsigned, rp_map> shard_rpm_map;
    typedef std::unordered_map<unsigned, replay_position> shard_rp_map;

    replay_position min_pos(unsigned shard) const {
        auto i = _min_pos.find(shard);
        return i != _min_pos.end() ? i->second : replay_position();
    }
    replay_position cf_min_pos(const table_id& uuid, unsigned shard) const {
        auto i = _rpm.find(shard);
        if (i == _rpm.end()) {
            return replay_position();
        }
        auto j = i->second.find(uuid);
        return j != i->second.end() ? j->second : replay_position();
    }
    replay_position token_min_pos(const table_id& uuid, unsigned shard, dht::token token) const {
        replay_position rp;
        if (auto i = _cleanup_map.find({uuid, shard}); i != _cleanup_map.end()) {
            if (auto candidate_rp = i->second.get(dht::token::to_int64(token))) {
                rp = *candidate_rp;
            }
        }
        return rp;
    }

    seastar::sharded<replica::database>& _db;
    seastar::sharded<db::system_keyspace>& _sys_ks;
    seastar::sharded<raft_commitlog_replay_buffer>* _raft_buffer;
    seastar::sharded<cql3::query_processor>* _qp;
    commitlog_replayer::table_filter _table_filter;
    sstring _context;
    shard_rpm_map _rpm;
    db::system_keyspace::commitlog_cleanup_map _cleanup_map;
    shard_rp_map _min_pos;
};

db::commitlog_replayer::impl::impl(
        seastar::sharded<replica::database>& db, seastar::sharded<db::system_keyspace>& sys_ks,
        seastar::sharded<raft_commitlog_replay_buffer>* raft_buffer, seastar::sharded<cql3::query_processor>* qp,
        commitlog_replayer::table_filter filter, sstring context)
    : _db(db)
    , _sys_ks(sys_ks)
    , _raft_buffer(raft_buffer)
    , _qp(qp)
    , _table_filter(std::move(filter))
    , _context(std::move(context))
{}

future<> db::commitlog_replayer::impl::init() {
    co_await _db.local().get_tables_metadata().parallel_for_each_table([this] (table_id uuid, lw_shared_ptr<replica::table>) -> future<> {
        const auto rps = co_await _sys_ks.local().get_truncated_positions(uuid);
        for (const auto& p: rps) {
            rlogger.trace("CF {} truncated at {}", uuid, p);
            auto &pp = _rpm[p.shard_id()][uuid];
            pp = std::max(pp, p);
            const auto i = _min_pos.find(p.shard_id());
            if (i == _min_pos.end() || p < i->second) {
                _min_pos[p.shard_id()] = p;
            }
        }
    });
    _cleanup_map = co_await _sys_ks.local().get_commitlog_cleanup_records();

    // bugfix: the above code will not_ detect if sstables
    // are _missing_ from a CF. And because of re-sharding, we can't
    // just insert initial zeros into the maps, because we don't know
    // how many shards there was last time.
    // However, this only affects global min pos, since
    // for each CF, the worst that happens is that we have a missing
    // entry -> empty replay_pos == min value. But calculating
    // global min pos will be off, since we will only base it on
    // existing sstables-per-shard.
    // So, go through all CF:s and check, if a shard mapping does not
    // have data for it, assume we must set global pos to zero.
    _db.local().get_tables_metadata().for_each_table([&] (table_id id, lw_shared_ptr<replica::table>) {
        for (auto&p1 : _rpm) { // for each shard
            if (!p1.second.contains(id)) {
                _min_pos[p1.first] = replay_position();
            }
        }
    });

    for (auto&p : _min_pos) {
        rlogger.debug("minimum position for shard {}: {}", p.first, p.second);
    }
    for (auto&p1 : _rpm) {
        for (auto& p2 : p1.second) {
            rlogger.debug("replay position for shard/uuid {}/{}: {}", p1.first, p2.first, p2.second);
        }
    }
}

future<db::commitlog_replayer::impl::stats>
db::commitlog_replayer::impl::recover(const commitlog::descriptor& d, const commitlog::replay_state& rpstate) const {
    SCYLLA_ASSERT(_column_mappings.local_is_initialized());

    replay_position rp{d};
    auto gp = min_pos(rp.shard_id());
    auto f = d.filename();

    if (rp.id < gp.id) {
        rlogger.debug("skipping replay of fully-flushed {}", f);
        return make_ready_future<stats>();
    }
    position_type p = 0;
    if (rp.id == gp.id) {
        p = gp.pos;
    }

    auto s = make_lw_shared<stats>();
    auto& exts = _db.local().extensions();
    auto entry_format = get_entry_format(d);

    return db::commitlog::read_log_file(rpstate, f, d.filename_prefix,
            std::bind(&impl::process, this, s.get(), entry_format, std::placeholders::_1),
            p, &exts).then_wrapped([this, s, id = db::replay_position(d).id](future<> f) {
        bool unreadable = false;
        try {
            f.get();
        } catch (commitlog::segment_data_corruption_error& e) {
            // Counted, skipped and reported: a bad sector or chunk header ends the read,
            // and a broken entry header skips the rest of its chunk.
            s->corrupt_bytes += e.bytes();
            s->corruption = e.what();
            unreadable = true;
        } catch (commitlog::segment_truncation& e) {
            // Where the writing stopped, which every crash leaves behind: an EOF, a
            // short read, or a recycled sector still carrying its old segment id.
            // Nothing was lost, so no raft log has a hole here.
            s->truncated_at = e.position();
        } catch (commitlog::header_checksum_error&) {
            ++s->broken_files;
            unreadable = true;
        } catch (...) {
            throw;
        }
        if (unreadable && _raft_buffer) {
            // What the unread part held is unknowable, so the raft side decides,
            // where it knows whether this shard hosts a group at all: it throws to
            // refuse the boot.
            _raft_buffer->local().on_unreadable_segment(_db.local(), id);
        }
        return make_ready_future<stats>(*s);
    });
}

detail::commitlog_entry_serialization_format db::commitlog_replayer::impl::get_entry_format(const commitlog::descriptor& d) const {
    if (!d.descriptor_tag.empty()) {
        SCYLLA_ASSERT(d.descriptor_tag == detail::variant_format_tag);
        return detail::commitlog_entry_serialization_format::variant;
    }
    return detail::commitlog_entry_serialization_format::mutation;
}

future<> db::commitlog_replayer::impl::process(
        stats* s, detail::commitlog_entry_serialization_format entry_format, commitlog::buffer_and_replay_position buf_rp) const {
    auto&& buf = buf_rp.buffer;
    auto&& rp = buf_rp.position;
    try {

        commitlog_entry_reader cer(buf, entry_format);
        const auto& read_entry = cer.entry().item;

        if (std::holds_alternative<raft_commitlog_batch>(read_entry)) {
            if (_table_filter) {
                // A restricted pass does not own the raft replay buffer; the
                // full replay that follows it processes the raft batches.
                co_return;
            }
            // One raft batch: its entries, and how far the group had committed
            // when it was written.
            const auto& batch = std::get<raft_commitlog_batch>(read_entry);
            SCYLLA_ASSERT(_raft_buffer);
            rlogger.debug("Adding raft batch for group {} at {} to replay buffer: {} entries, commit_idx {}",
                    batch.group_id, rp, batch.entries.size(), batch.commit_idx);
            SCYLLA_ASSERT(_qp);
            // Everything for this batch is decided as it arrives: see
            // raft_commitlog_replay_buffer.
            try {
                auto& raft_buffer = _raft_buffer->local();
                const auto* hosted = raft_buffer.find_hosted_group(_db.local(), batch.group_id);
                if (!hosted) {
                    rlogger.debug("raft batch at {}: group {} is not hosted by this shard. skipping", rp, batch.group_id);
                    co_return;
                }
                // The tablet's commitlog cleanup record, as for a mutation below: a
                // batch at or below it was written by a replica of the tablet that
                // has left this shard, not by the one hosted now. Tablet cleanup is the
                // only writer of such a record for a strongly consistent table.
                if (rp <= token_min_pos(hosted->tablet.table, rp.shard_id(), hosted->last_token)) {
                    rlogger.debug("raft batch at {}: group {} wrote it before tablet {} was last cleaned up. skipping",
                            rp, batch.group_id, hosted->tablet);
                    co_return;
                }
                co_await raft_buffer.add_batch(_db.local(), _qp->local(), _sys_ks.local(),
                        batch.group_id, *hosted, rp.id, batch.commit_idx, batch.entries);
            } catch (...) {
                std::throw_with_nested(raft_replay_error(fmt::format(
                        "failed to replay raft batch for group {} at {}", batch.group_id, rp)));
            }
            co_return;
        } else if (std::holds_alternative<mutation_entry>(read_entry)) {
            const auto& mut_entry = std::get<mutation_entry>(read_entry);

            auto& fm = mut_entry.mutation();

            // Decide before the schema version is resolved below, and before
            // find_column_family(): a table out of scope may not exist yet, and
            // reaching it would cost a thrown no_such_column_family per entry.
            if (_table_filter && !_table_filter(fm.column_family_id())) {
                s->skipped_mutations++;
                co_return;
            }

            auto& local_cm = _column_mappings.local().map;
            auto cm_it = local_cm.find(fm.schema_version());
            if (cm_it == local_cm.end()) {
                if (!mut_entry.mapping()) {
                    rlogger.debug("replaying at {} v={} at {}", fm.column_family_id(), fm.schema_version(), rp);
                    throw std::runtime_error(format("unknown schema version {}, table={}", fm.schema_version(), fm.column_family_id()));
                }
                rlogger.debug("new schema version {} in entry {}", fm.schema_version(), rp);
                cm_it = local_cm.emplace(fm.schema_version(), *mut_entry.mapping()).first;
            }
            const column_mapping& src_cm = cm_it->second;

            auto shard_id = rp.shard_id();
            if (rp < min_pos(shard_id)) {
                rlogger.trace("entry {} is less than global min position. skipping", rp);
                s->skipped_mutations++;
                co_return;
            }

            auto uuid = fm.column_family_id();
            auto& table = _db.local().find_column_family(uuid);
            const auto& schema = *table.schema();
            auto token = fm.token(schema);

            auto cf_rp = cf_min_pos(uuid, shard_id);
            if (rp <= cf_rp) {
                rlogger.trace("entry {} at {} is younger than recorded replay position {}. skipping", fm.column_family_id(), rp, cf_rp);
                s->skipped_mutations++;
                co_return;
            }

            auto token_range_rp = token_min_pos(uuid, shard_id, token);
            if (rp <= token_range_rp) {
                rlogger.trace("entry {}, token {} in table {}, is younger than recorded replay position {} for its token range. skipping",
                              rp, token, fm.column_family_id(), token_range_rp);
                s->skipped_mutations++;
                co_return;
            }

            auto apply = [&] (seastar::shard_id shard) {
                return _db.invoke_on(shard, [this, &fm, &src_cm, rp] (replica::database& db) mutable -> future<> {
                    // TODO: might need better verification that the deserialized mutation
                    // is schema compatible. My guess is that just applying the mutation
                    // will not do this.
                    auto& cf = db.find_column_family(fm.column_family_id());

                    if (rlogger.is_enabled(logging::log_level::debug)) {
                        rlogger.debug("replaying at {} v={} {}:{} at {}", fm.column_family_id(), fm.schema_version(),
                                cf.schema()->ks_name(), cf.schema()->cf_name(), rp);
                    }
                    if (const auto err = validation::is_cql_key_invalid(*cf.schema(), fm.key()); err) {
                        throw std::runtime_error(fmt::format("found entry with invalid key {} at {} v={} {}:{} at {}: {}.", fm.key(), fm.column_family_id(),
                                fm.schema_version(), cf.schema()->ks_name(), cf.schema()->cf_name(), rp, *err));
                    }
                    // Removed forwarding "new" RP. Instead give none/empty.
                    // This is what origin does, and it should be fine.
                    // The end result should be that once sstables are flushed out
                    // their "replay_position" attribute will be empty, which is
                    // lower than anything the new session will produce.
                    if (cf.schema()->version() != fm.schema_version()) {
                        auto& local_cm = _column_mappings.local().map;
                        auto cm_it = local_cm.try_emplace(fm.schema_version(), src_cm).first;
                        const column_mapping& cm = cm_it->second;
                        mutation m(cf.schema(), fm.decorated_key(*cf.schema()));
                        converting_mutation_partition_applier v(cm, *cf.schema(), m.partition());
                        fm.partition().accept(cm, v);
                        return do_with(std::move(m), [&db, &cf] (const mutation& m) {
                            return db.apply_in_memory(m, cf, db::rp_handle(), db::no_timeout);
                        });
                    } else {
                        return db.apply_in_memory(fm, cf.schema(), db::rp_handle(), db::no_timeout, db::noop_large_data_guardrail::instance());
                    }
                }).then_wrapped([s] (future<> f) {
                    try {
                        f.get();
                        s->applied_mutations++;
                    } catch (...) {
                        s->invalid_mutations++;
                        // TODO: write mutation to file like origin.
                        rlogger.warn("error replaying: {:t}", std::current_exception());
                    }
                });
            };
            auto shards = table.get_effective_replication_map()->shard_for_writes(schema, token);
            if (shards.empty()) {
                rlogger.debug("no shard for token {} in table {}", token, uuid);
                s->skipped_mutations++;
            } else {
                co_await seastar::parallel_for_each(shards, apply);
            }
        } else {
            on_fatal_internal_error(rlogger, fmt::format("Unknown variant type in commitlog entry at replay position {}", rp));
        }
    } catch (replica::no_such_column_family&) {
        // No such CF now? Origin just ignores this.
    } catch (raft_batch_decode_error&) {
        // A mutation entry that will not decode is counted and skipped below.
        // A raft batch that will not decode fails the replay: see raft_replay_error.
        throw;
    } catch (raft_replay_error&) {
        // Skipping one raft batch takes its state transitions with it. The rest
        // of the pass then runs against a floor and truncation cursors that never
        // saw it, which can hole a group's log. Startup deletes the old segments,
        // so the skipped copy goes with them. Fail the replay instead.
        throw;
    } catch (...) {
        s->invalid_mutations++;
        // TODO: write mutation to file like origin.
        rlogger.warn("error replaying: {:t}", std::current_exception());
    }
}

db::commitlog_replayer::commitlog_replayer(
        seastar::sharded<replica::database>& db, seastar::sharded<db::system_keyspace>& sys_ks,
        seastar::sharded<raft_commitlog_replay_buffer>* raft_buffer, seastar::sharded<cql3::query_processor>* qp,
        table_filter filter, sstring context)
    : _impl(std::make_unique<impl>(db, sys_ks, raft_buffer, qp, std::move(filter), std::move(context)))
{}

db::commitlog_replayer::commitlog_replayer(commitlog_replayer&& r) noexcept
    : _impl(std::move(r._impl))
{}

db::commitlog_replayer::~commitlog_replayer()
{}

future<db::commitlog_replayer> db::commitlog_replayer::create_replayer(
        seastar::sharded<replica::database>& db, seastar::sharded<db::system_keyspace>& sys_ks,
        seastar::sharded<raft_commitlog_replay_buffer>* raft_buffer, seastar::sharded<cql3::query_processor>* qp,
        table_filter filter, sstring context) {
    return do_with(commitlog_replayer(db, sys_ks, raft_buffer, qp, std::move(filter), std::move(context)), [](auto&& rp) {
        auto f = rp._impl->init();
        return f.then([rp = std::move(rp)]() mutable {
            return make_ready_future<commitlog_replayer>(std::move(rp));
        });
    });
}

future<> db::commitlog_replayer::recover(std::vector<sstring> files, sstring fname_prefix) {
    using shard_file_map = std::unordered_map<unsigned, utils::chunked_vector<commitlog::descriptor>>;

    rlogger.info("Replaying {} for {}", fmt::join(files, ", "), _impl->_context);

    // pre-compute work per shard already.
    shard_file_map map;
    {
        // sort files in descriptor ID order to make 
        // replaying fragmented entries faster/cheaper
        // (reduces risk of hogging large buffers a long time)
        auto tmp = files | std::views::transform([&](auto& f) {
            return commitlog::descriptor(f, fname_prefix);
        });
        auto cmp = [](auto& d1, auto& d2) { return d1.id < d2.id; };
        std::set<commitlog::descriptor, decltype(cmp)> descs(tmp.begin(), tmp.end());
 
        for (auto& d : descs) {
            replay_position p = d;
            map[p.shard_id() % this_smp_shard_count()].push_back(std::move(d));
        }
    }

    co_await _impl->start();
    std::exception_ptr e;
    try {
        auto totals = co_await map_reduce(this_smp_all_shards(), [&](unsigned id) -> future<impl::stats> {
            co_return co_await smp::submit_to(id, [&] () -> future<impl::stats> {
                impl::stats total;
                std::unordered_map<unsigned, commitlog::replay_state> states;
                // TODO: or something. For now, we do this serialized per shard,
                // to reduce mutation congestion. We could probably (says avi)
                // do 2 segments in parallel or something, but lets use this first.
                auto it = map.find(id);
                if (it == map.end()) {
                    co_return total;
                }
                for (auto& d : it->second) {
                    auto f = d.filename();
                    rlogger.debug("Replaying {} for {}", f, _impl->_context);
                    auto stats = co_await _impl->recover(d, states[replay_position(d).shard_id()]);
                    if (stats.corrupt_bytes != 0) {
                        rlogger.warn("Corrupted file: {}. {} bytes skipped. {}", f, stats.corrupt_bytes, stats.corruption);
                    }
                    if (stats.truncated_at != 0) {
                        rlogger.warn("Truncated file: {} at position {}.", f, stats.truncated_at);
                    }
                    if (stats.broken_files != 0) {
                        rlogger.warn("Corrupted file header: {}. Skipped.", f);
                    }
                    rlogger.debug("Log replay of {} for {} complete, {} replayed mutations ({} invalid, {} skipped)"
                                    , f
                                    , _impl->_context
                                    , stats.applied_mutations
                                    , stats.invalid_mutations
                                    , stats.skipped_mutations
                    );
                    total += stats;
                }
                co_return total;
            });
        }, impl::stats(), std::plus<impl::stats>());
            
        rlogger.info("Log replay complete for {}, {} replayed mutations ({} invalid, {} skipped)"
                        , _impl->_context
                        , totals.applied_mutations
                        , totals.invalid_mutations
                        , totals.skipped_mutations
        );

    } catch (...) {
        e = std::current_exception();
    }

    co_await _impl->stop();

    if (e) {
        std::rethrow_exception(e);
    }
}

future<> db::commitlog_replayer::recover(sstring f, sstring fname_prefix) {
    return recover(std::vector<sstring>{ f }, std::move(fname_prefix));
}

