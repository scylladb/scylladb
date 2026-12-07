/*
 * Copyright (C) 2023-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/view/view_building_worker.hh"
#include "db/config.hh"
#include "message/messaging_service.hh"
#include "streaming/stream_blob.hh"
#include "sstables/exceptions.hh"
#include "streaming/stream_plan.hh"
#include "utils/pretty_printers.hh"
#include "utils/error_injection.hh"
#include "locator/host_id.hh"
#include "replica/database.hh"
#include "replica/logstor/segment_manager.hh"
#include "sstables/sstables.hh"
#include "sstables/sstables_manager.hh"
#include "sstables/storage.hh"
#include "sstables/open_info.hh"
#include "dht/auto_refreshing_sharder.hh"
#include "sstables/sstable_version.hh"
#include "sstables/generation_type.hh"
#include "sstables/types.hh"
#include "idl/streaming.dist.hh"
#include "service/topology_guard.hh"
#include "gms/feature_service.hh"
#include <seastar/core/coroutine.hh>
#include <seastar/core/sstring.hh>
#include <seastar/core/future.hh>
#include <seastar/core/fstream.hh>
#include <seastar/core/metrics.hh>
#include <seastar/core/gate.hh>
#include <seastar/coroutine/parallel_for_each.hh>
#include <seastar/coroutine/all.hh>
#include <vector>
#include <unordered_set>
#include <ranges>
#include <cfloat>
#include <filesystem>
#include <array>
#include <fmt/ranges.h>
#include "replica/exceptions.hh"
#include "locator/abstract_replication_strategy.hh"
#include "utils/labels.hh"

namespace streaming {

static logging::logger blogger("stream_blob");

namespace {

// Bytes sent and received by tablet file streaming on this shard, indexed by stream_reason.
// A reason beyond the known range (from a newer peer) is not counted and reads as 0.
class tablet_streaming_stats {
    static constexpr size_t nr_reasons = size_t(max_stream_reason) + 1;
    std::array<uint64_t, nr_reasons> _outgoing_bytes{};
    std::array<uint64_t, nr_reasons> _incoming_bytes{};

    static void add(std::array<uint64_t, nr_reasons>& bytes, stream_reason reason, size_t n) {
        if (size_t(reason) < nr_reasons) {
            bytes[size_t(reason)] += n;
        }
    }
    static uint64_t get(const std::array<uint64_t, nr_reasons>& bytes, stream_reason reason) {
        return size_t(reason) < nr_reasons ? bytes[size_t(reason)] : 0;
    }
public:
    void add_outgoing(stream_reason reason, size_t n) { add(_outgoing_bytes, reason, n); }
    void add_incoming(stream_reason reason, size_t n) { add(_incoming_bytes, reason, n); }
    uint64_t outgoing(stream_reason reason) const { return get(_outgoing_bytes, reason); }
    uint64_t incoming(stream_reason reason) const { return get(_incoming_bytes, reason); }
};

thread_local tablet_streaming_stats tablet_streaming_bytes;

}

constexpr size_t file_stream_buffer_size = 128 * 1024;
constexpr size_t file_stream_write_behind = 10;
constexpr size_t file_stream_read_ahead = 4;

static sstables::sstable_state sstable_state(const streaming::stream_blob_meta& meta) {
    if (meta.sstable_meta) {
        return meta.sstable_meta->state;
    }
    return meta.sstable_state.value_or(sstables::sstable_state::normal);
}

// For tablet stream checks
// A stream operation ends, in mark_tablet_stream_done(), only after the handlers of its requests
// are done, so that nothing of it runs past tablet_stream_files(). A request which comes later
// doesn't find the operation and fails.
class tablet_stream_status {
public:
    bool finished = false;
    // Held by the handlers of the requests of the stream operation, on the shard they run on.
    seastar::gate handlers;
    // Engaged if the received sstables are collected here instead of being added to the table.
    std::optional<std::vector<sstables::shared_sstable>> outside_table;
    // With outside_table: the files which arrived on this shard, deleted if the stream fails.
    std::vector<std::pair<sstables::shared_sstable, sstables::component_type>> received_files;
    void check_valid_stream();
};

void tablet_stream_status::check_valid_stream() {
    if (finished) {
        throw std::runtime_error("The stream has finished already");
    }
}

static thread_local std::unordered_map<file_stream_id, lw_shared_ptr<tablet_stream_status>> tablet_streams;

future<> mark_tablet_stream_start(file_stream_id ops_id, keep_outside_table keep) {
    return seastar::smp::invoke_on_all([ops_id, keep] {
        auto status = make_lw_shared<tablet_stream_status>();
        if (keep) {
            status->outside_table.emplace();
        }
        tablet_streams.emplace(ops_id, status);
    });
}

future<> mark_tablet_stream_done(file_stream_id ops_id) {
    return seastar::smp::invoke_on_all([ops_id] () -> future<> {
        auto it = tablet_streams.find(ops_id);
        if (it == tablet_streams.end()) {
            co_return;
        }
        auto status = it->second;
        tablet_streams.erase(it);
        if (status) {
            status->finished = true;
            // receive_tablet_stream() closes it earlier for a stream which keeps its sstables.
            if (!status->handlers.is_closed()) {
                co_await status->handlers.close();
            }
        }
    });
}

lw_shared_ptr<tablet_stream_status> get_tablet_stream(file_stream_id ops_id) {
    auto it = tablet_streams.find(ops_id);
    auto status = it != tablet_streams.end() ? it->second : nullptr;
    if (!status) {
        auto msg = format("stream_sstables[{}] Could not find ops_id={}", ops_id, ops_id);
        blogger.warn("{}", msg);
        throw std::runtime_error(msg);
    }
    return status;
}

static future<> load_sstable_for_tablet(const file_stream_id& ops_id, replica::database& db, db::view::view_building_worker& vbw, table_id id, sstables::sstable_state state, sstables::entry_descriptor desc, seastar::shard_id shard, keep_outside_table keep) {
    auto& sharded_vbw = vbw.container();
    co_await db.container().invoke_on(shard, [&sharded_vbw, id, desc, state, ops_id, keep] (replica::database& db) -> future<> {
        replica::table& t = db.find_column_family(id);
        // The guard has to be taken in the same continuation as the lookup: `t` is a bare
        // reference that nothing pins, and a concurrent DROP destroys the table across the
        // co_await below. A suspension inserted between these two lines reopens the race.
        auto table_stream_op = t.stream_in_progress();
        auto& sstm = t.get_sstables_manager();
        auto sst = sstm.make_sstable(t.schema(), t.get_table_storage(), desc.generation, desc.sid, state, desc.version, desc.format);
        sstables::sstable_open_config cfg {
            .current_shard_as_sstable_owner = true,
            .unsealed_sstable = true,
        };
        // Unused given current_shard_as_sstable_owner, but load() wants a sharder.
        dht::auto_refreshing_sharder sharder(t.shared_from_this());
        // load() with unsealed_sstable=true opens the SSTable without requiring a "sealed"
        // registry entry — the registry entry is still in "creating" state at this point,
        // as left by clone() on the caller side.
        co_await sst->load(sharder, cfg);
        if (keep) {
            const auto stream = tablet_streams.find(ops_id);
            if (stream == tablet_streams.end()) {
                // The receiver took its list already, nobody would delete the sstable.
                co_await sst->unlink();
                throw std::runtime_error(format("stream_sstables[{}] The stream has finished already", ops_id));
            }
            stream->second->outside_table->push_back(std::move(sst));
            co_return;
        }
        // Held back from compaction until the streaming of the tablet completes.
        // See "Compaction of streamed SSTables" in docs/dev/topology-over-raft.md.
        const bool defer_compaction = state == sstables::sstable_state::normal;
        auto on_add = [sst, &sstm] (sstables::shared_sstable loading_sst) -> future<> {
            co_await utils::get_local_injector().inject("stream_sstables_pause_before_adding_sstable", utils::wait_for_message(std::chrono::minutes(5)));
            if (loading_sst == sst) {
                auto cfg = sstm.configure_writer(sst->get_origin());
                // seal_sstable() transitions the registry entry from "creating" to "sealed",
                // completing the lifecycle started by clone(..., leave_unsealed=true) in
                // clone_sstable_handler.
                co_await loading_sst->seal_sstable(cfg.backup);
            }
            co_return;
        };
        auto new_sstables = co_await t.add_new_sstable_and_update_cache(sst, on_add, sstables::offstrategy(defer_compaction));
        blogger.info("stream_sstables[{}] Loaded sstable {} successfully", ops_id, sst->toc_filename());

        if (state == sstables::sstable_state::staging) {
            // If the sstable is in staging state, register it to view building worker
            // to generate view updates from it.
            // But because the tablet is still in migration process, register the sstable
            // to the view building worker, which will create a view building task for it,
            // so then, the view building coordinator can decide to process it once the migration
            // is finished.
            // (Instead of registering the sstable to view update generator which may process it immediately.)
            co_await sharded_vbw.local().register_staging_sstable_tasks(new_sstables, t.schema()->id());
        }
    });
}

static utils::pretty_printed_throughput get_bw(size_t total_size, std::chrono::steady_clock::time_point start_time) {
    auto duration = std::chrono::steady_clock::now() - start_time;
    return utils::pretty_printed_throughput(total_size, duration);
}

using foreign_segment_sink = foreign_ptr<std::unique_ptr<replica::logstor::segment_stream_sink>>;
using foreign_os = foreign_ptr<std::unique_ptr<output_stream<char>>>;

struct foreign_data_sink : public data_sink_impl {
    sharded<replica::database>& db;
    shard_id target_shard;
    foreign_os out;

    foreign_data_sink(sharded<replica::database>& db, shard_id target_shard, foreign_os out)
        : db(db), target_shard(target_shard), out(std::move(out)) {}

    future<> put(std::span<temporary_buffer<char>> data) override {
        // Copy buffers since they'll be moved to another shard
        // TODO write directly from this shard to the file of the target shard?
        std::vector<temporary_buffer<char>> bufs;
        bufs.reserve(data.size());
        for (auto& buf : data) {
            if (!buf.empty()) {
                temporary_buffer<char> copy(buf.size());
                std::copy_n(buf.get(), buf.size(), copy.get_write());
                bufs.push_back(std::move(copy));
            }
        }

        co_await db.invoke_on(target_shard, [this, bufs = std::move(bufs)] (replica::database& db) -> future<> {
            for (auto& buf : bufs) {
                co_await out->write(buf.get(), buf.size());
            }
        });
    }

    future<> close() override {
        co_await db.invoke_on(target_shard, [this] (replica::database&) -> future<> {
            return out->close();
        });
    }
};

class logstor_sink {
    sharded<replica::database>& _db;
    table_id _tid;
    shard_id _target_shard;
    foreign_segment_sink _segment_sink;

public:
    logstor_sink(sharded<replica::database>& db, table_id tid, shard_id target_shard, foreign_segment_sink target_sink)
        : _db(db), _tid(tid), _target_shard(target_shard), _segment_sink(std::move(target_sink)) {}

    future<output_stream<char>> output(const file_open_options&, const file_output_stream_options&) {
        auto foreign_out = co_await _db.invoke_on(_target_shard, [this] (replica::database& db) -> future<foreign_os> {
            auto out = co_await _segment_sink->output();
            co_return make_foreign(std::make_unique<output_stream<char>>(std::move(out)));
        });
        auto ds = std::make_unique<foreign_data_sink>(_db, _target_shard, std::move(foreign_out));
        auto out = output_stream<char>(data_sink(std::move(ds)), file_stream_buffer_size);
        co_return std::move(out);
    }

    future<> close() {
        return _db.invoke_on(_target_shard, [this] (replica::database& db) -> future<> {
            return _segment_sink->close();
        });
    }

    future<> abort() {
        return _db.invoke_on(_target_shard, [this] (replica::database& db) -> future<> {
            return _segment_sink->abort();
        });
    }
};

future<logstor_sink> make_logstor_sink(sharded<replica::database>& db, table_id tid, shard_id target_shard) {
    auto sink = co_await db.invoke_on(target_shard, [tid] (replica::database& db) -> future<foreign_segment_sink> {
        auto& table = db.find_column_family(tid);
        auto table_stream_op = table.stream_in_progress();
        auto segment_sink = co_await table.create_logstor_segment_sink(db);
        co_return make_foreign(std::move(segment_sink));
    });
    co_return logstor_sink(db, tid, target_shard, std::move(sink));
}

static void may_inject_error(const streaming::stream_blob_meta& meta, bool may_inject, const sstring& error) {
    if (may_inject) {
        if (rand() % 500 == 0) {
            auto msg = format("fstream[{}] Injected file stream error={} file={}",
                meta.ops_id, error, meta.filename);
            blogger.warn("{}", msg);
            throw std::runtime_error(msg);
        }
    }
}

future<> stream_blob_handler(replica::database& db,
        netw::messaging_service& ms,
        locator::host_id from,
        streaming::stream_blob_meta meta,
        rpc::sink<streaming::stream_blob_cmd_data> sink,
        rpc::source<streaming::stream_blob_cmd_data> source,
        stream_blob_create_output_fn create_output,
        bool inject_errors) {
    bool fstream_closed = false;
    bool sink_closed = false;
    bool status_sent = false;
    size_t total_size = 0;
    auto start_time = std::chrono::steady_clock::now();
    std::optional<output_stream<char>> fstream;
    std::exception_ptr error;
    stream_blob_finish_fn finish;
    // Keeps the stream operation from ending before this handler does.
    gate::holder stream_op;

    // Will log a message when streaming is done. Used to synchronize tests.
    lw_shared_ptr<std::any> log_done;

    try {
        if (utils::get_local_injector().is_enabled("stream_mutation_fragments")) {
            log_done = make_lw_shared<std::any>(seastar::make_shared(seastar::defer([] noexcept {
                blogger.info("stream_mutation_fragments: done (tablets)");
            })));
        }
        auto status = get_tablet_stream(meta.ops_id);
        stream_op = status->handlers.hold();
        auto guard = service::topology_guard(meta.topo_guard);

        // Reject any file_ops that is not support by this node
        if (meta.fops != streaming::file_ops::stream_sstables &&
            meta.fops != streaming::file_ops::load_sstables &&
            meta.fops != streaming::file_ops::stream_logstor_segments) {
            auto msg = format("fstream[{}] Unsupported file_ops={} peer={} file={}",
                    meta.ops_id, int(meta.fops), from, meta.filename);
            blogger.warn("{}", msg);
            throw std::runtime_error(msg);
        }

        blogger.debug("fstream[{}] Follower started peer={} file={}",
                meta.ops_id, from, meta.filename);

        auto [f, out] = co_await create_output(db, meta, keep_outside_table(bool(status->outside_table)));
        finish = std::move(f);
        fstream.emplace(std::move(out));

        bool got_end_of_stream = false;
        for (;;) {
          // Release the session promptly once the coordinator invalidates it. A stalled
          // sender is aborted on the initiator's side, see storage_service::stream_tablet().
          guard.check();
          try {
            auto opt = co_await source();
            if (!opt) {
                break;
            }

            co_await utils::get_local_injector().inject("stream_mutation_fragments", [&guard, &status] (auto& handler) -> future<> {
                blogger.info("stream_mutation_fragments: waiting (tablets)");
                while (!handler.poll_for_message()) {
                    guard.check();
                    // The stream operation waits for this handler when it ends.
                    status->check_valid_stream();
                    co_await sleep(std::chrono::milliseconds(5));
                }
                blogger.info("stream_mutation_fragments: released (tablets)");
            });

            if (db.is_in_critical_disk_utilization_mode()) {
                throw replica::critical_disk_utilization_exception("rejected streamed file");
            }

            stream_blob_cmd_data& cmd_data = std::get<0>(*opt);
            auto cmd = cmd_data.cmd;
            if (cmd == streaming::stream_blob_cmd::error) {
                blogger.warn("fstream[{}] Follower got stream_blob_cmd::error from peer={} file={}",
                        meta.ops_id, from, meta.filename);
                throw std::runtime_error(format("Got stream_blob_cmd::error from peer={} file={}", from, meta.filename));
            } else if (cmd == streaming::stream_blob_cmd::end_of_stream) {
                blogger.debug("fstream[{}] Follower got stream_blob_cmd::end_of_stream from peer={} file={}",
                        meta.ops_id, from, meta.filename);
                got_end_of_stream = true;
            } else if (cmd == streaming::stream_blob_cmd::data) {
                std::optional<streaming::stream_blob_data> data = std::move(cmd_data.data);
                if (data) {
                    total_size += data->size();
                    tablet_streaming_bytes.add_incoming(meta.reason, data->size());
                    blogger.trace("fstream[{}] Follower received data from peer={} data={}", meta.ops_id, from, data->size());
                    status->check_valid_stream();
                    if (!data->empty()) {
                        co_await fstream->write((char*)data->data(), data->size());
                        utils::get_local_injector().inject("stream_blob_rx_data_error", [] { throw std::runtime_error("stream_blob_rx_data_error injection"); });
                    }
                }
            }
          } catch (seastar::rpc::stream_closed&) {
              // After we get streaming::stream_blob_cmd::end_of_stream which
              // is the last message from peer, it does not matter if the
              // source() is closed or not.
              if (got_end_of_stream) {
                  break;
              } else {
                  throw;
              }
          } catch (...) {
              throw;
          }
            may_inject_error(meta, inject_errors, "rx_data");
        }

        // If we reach here, streaming::stream_blob_cmd::end_of_stream should be received. Otherwise there
        // must be an error, e.g., the sender closed the stream without sending streaming::stream_blob_cmd::error.
        if (!got_end_of_stream) {
            throw std::runtime_error(format("fstream[{}] Follower failed to get end_of_stream", meta.ops_id));
        }

        status->check_valid_stream();
        co_await fstream->flush();
        co_await fstream->close();
        fstream_closed = true;

        may_inject_error(meta, inject_errors, "flush_and_close");

        co_await finish(store_result::ok);

        // Send status code and close the sink
        co_await sink(streaming::stream_blob_cmd_data(streaming::stream_blob_cmd::ok));
        status_sent = true;
        co_await sink.close();
        sink_closed = true;
    } catch (sstables::malformed_sstable_exception& e) {
        utils::get_local_injector().enter("stream_blob_handler_malformed_sstable_caught");
        error = std::current_exception();
    } catch (...) {
        error = std::current_exception();
    }
    if (error) {
        if (!fstream_closed) {
            try {
                if (fstream) {
                    // Make sure fstream is always closed
                    co_await fstream->close();
                }
            } catch (...) {
                blogger.warn("fstream[{}] Follower failed to close the file stream: {}",
                        meta.ops_id, std::current_exception());
                // We could do nothing but continue to cleanup more
            }
        }
        if (!status_sent) {
            try {
                may_inject_error(meta, inject_errors, "no_error_code_back");
                co_await sink(streaming::stream_blob_cmd_data(streaming::stream_blob_cmd::error));
            } catch (...) {
                // Try our best to send the status code.
                // If we could not send it, we could do nothing but close the sink.
                blogger.warn("fstream[{}] Follower failed to send error code: {}",
                        meta.ops_id, std::current_exception());
            }
        }
        try {
            if (!sink_closed) {
                // Make sure sink is always closed
                co_await sink.close();
            }
        } catch (...) {
            blogger.warn("fstream[{}] Follower failed to close the stream sink: {}",
                    meta.ops_id, std::current_exception());
        }
        try {
            // Drain everything in source
            for (;;) {
                auto opt = co_await source();
                if (!opt) {
                    break;
                }
            }
        } catch (...) {
            blogger.warn("fstream[{}] Follower failed to drain rpc stream source: {}",
                    meta.ops_id, std::current_exception());
        }

        try {
            // Remove the file in case of error
            if (finish) {
                co_await finish(store_result::failure);
                blogger.info("fstream[{}] Follower removed partial file={}", meta.ops_id, meta.filename);
            }
        } catch (...) {
            blogger.warn("fstream[{}] Follower failed to remove partial file={}: {}",
                    meta.ops_id, meta.filename, std::current_exception());
        }

        blogger.warn("fstream[{}] Follower failed peer={} file={} received_size={} bw={} error={}",
                meta.ops_id, from, meta.filename, total_size, get_bw(total_size, start_time), error);
        // Do not call rethrow_exception(error) because the caller could do nothing but log
        // the error. We have already logged the error here.
    } else {
        // Get some statistics
        blogger.debug("fstream[{}] Follower finished peer={} file={} received_size={} bw={}",
                meta.ops_id, from, meta.filename, total_size, get_bw(total_size, start_time));
    }
    co_return;
}


future<> stream_blob_handler(replica::database& db, db::view::view_building_worker& vbw, netw::messaging_service& ms,
        locator::host_id from,
        streaming::stream_blob_meta meta,
        rpc::sink<streaming::stream_blob_cmd_data> sink,
        rpc::source<streaming::stream_blob_cmd_data> source) {

    co_await stream_blob_handler(db, ms, std::move(from), meta, std::move(sink), std::move(source), [&vbw] (replica::database& db, const streaming::stream_blob_meta& meta, keep_outside_table keep) -> future<output_result> {
        auto foptions = file_open_options();
        foptions.sloppy_size = true;
        foptions.extent_allocation_size_hint = 32 << 20;

        auto stream_options = file_output_stream_options();
        stream_options.buffer_size = file_stream_buffer_size;
        stream_options.write_behind = file_stream_write_behind;

        auto& table = db.find_column_family(meta.table);
        auto table_stream_op = table.stream_in_progress();
        auto schema = table.schema();
        if (meta.fops == file_ops::stream_sstables || meta.fops == file_ops::load_sstables) {
            auto& sstm = table.get_sstables_manager();
            // SSTable will be only sealed when added to the sstable set, so we make sure unsplit sstables aren't
            // left sealed on the table directory.
            sstables::sstable_stream_sink_cfg cfg { .last_component = meta.fops == file_ops::load_sstables,
                                                    .leave_unsealed = true,
                                                    .update_scrub_time = true };
            auto desc_result = sstables::parse_path(std::filesystem::path(meta.filename), schema->ks_name(), schema->cf_name());
            if (!desc_result) {
                throw std::runtime_error(fmt::format("Cannot stream blob in {}.{}: file={}: {}", schema->ks_name(), schema->cf_name(), meta.filename, desc_result.error()));
            }
            auto sstable_sink = sstables::create_stream_sink(table.schema(), sstm, table.get_table_storage(), sstable_state(meta), *desc_result, cfg);
            const auto received = keep ? sstm.make_sstable(table.schema(), table.get_table_storage(), desc_result->generation, desc_result->sid,
                    sstable_state(meta), desc_result->version, desc_result->format) : sstables::shared_sstable();
            const auto type = desc_result->component == sstables::component_type::TOC ? sstables::component_type::TemporaryTOC : desc_result->component;
            auto out = co_await sstable_sink->output(foptions, stream_options);
            co_return output_result{
                [sstable_sink = std::move(sstable_sink), &meta, &db, &vbw, keep, received, type](store_result res) -> future<> {
                    if (res != store_result::ok) {
                        co_await sstable_sink->abort();
                        co_return;
                    }

                    // Before closing, validate that the streamed sstable is not malformed,
                    // by comparing digests if available.
                    co_await sstable_sink->validate_integrity();

                    if (received) {
                        const auto stream = tablet_streams.find(meta.ops_id);
                        if (stream == tablet_streams.end()) {
                            throw std::runtime_error(format("stream_sstables[{}] The stream has finished already", meta.ops_id));
                        }
                        stream->second->received_files.emplace_back(received, type);
                    }

                    auto sst = co_await sstable_sink->close();
                    if (sst) {
                        blogger.debug("stream_sstables[{}] Loading sstable {} on shard {}", meta.ops_id, sst->toc_filename(), meta.dst_shard_id);
                        auto desc = sst->get_descriptor(sstables::component_type::TOC);
                        sst = {};
                        co_await load_sstable_for_tablet(meta.ops_id, db, vbw, meta.table, sstable_state(meta), std::move(desc), meta.dst_shard_id, keep);
                    }
                },
                std::move(out)
            };
        } else if (meta.fops == file_ops::stream_logstor_segments) {
            blogger.debug("stream_logstor_segments[{}] Creating logstor segment stream sink on shard {}", meta.ops_id, meta.dst_shard_id);
            auto& sharded_db = db.container();
            auto target_shard = meta.dst_shard_id;
            auto table_id = meta.table;

            auto sink = co_await make_logstor_sink(sharded_db, table_id, target_shard);
            auto out = co_await sink.output(foptions, stream_options);

            co_return output_result{
                [sink = std::move(sink)](store_result res) mutable -> future<> {
                    if (res != store_result::ok) {
                        co_await sink.abort();
                        co_return;
                    }
                    co_await sink.close();
                },
                std::move(out)
            };
        } else {
            throw std::runtime_error(format("Unexpected file_ops={} in stream_blob_handler", int(meta.fops)));
        }
    });
}

// Get a new sstable name using the new generation
// For example:
//     oldname: me-3ga1_0iiv_2e5uo2flv7lgdl2j0d-big-Index.db
//      newgen:    3ga1_0iiv_3vj5c2flv7lgdl2j0d
//     newname: me-3ga1_0iiv_3vj5c2flv7lgdl2j0d-big-Index.db
static std::string get_sstable_name_with_generation(const file_stream_id& ops_id, const std::string& oldname, const std::string& newgen) {
    std::string newname = oldname;
    // The generation name starts after the first '-'.
    auto it = newname.find("-");
    if (it != std::string::npos) {
        newname.replace(++it, newgen.size(), newgen);
        return newname;
    } else {
        auto msg = fmt::format("fstream[{}] Failed to get sstable name for {} with generation {}", ops_id, oldname, newgen);
        blogger.warn("{}", msg);
        throw std::runtime_error(msg);
    }
}
}

template<> struct fmt::formatter<streaming::stream_blob_info> : fmt::ostream_formatter {};

namespace streaming {

// Send files in the files list to the nodes in targets list over network
// Returns number of bytes sent over network
future<size_t>
tablet_stream_files(netw::messaging_service& ms, std::list<stream_blob_info> sources, std::vector<node_and_shard> targets,
    table_id table, file_stream_id ops_id, service::frozen_topology_guard topo_guard, stream_reason reason, bool inject_errors) {
    size_t ops_total_size = 0;
    if (targets.empty()) {
        co_return ops_total_size;
    }
    if (sources.empty()) {
        co_return ops_total_size;
    }

    blogger.debug("fstream[{}] Master started sending n={}, sources={}, targets={}",
            ops_id, sources.size(), sources, targets);

    struct sink_and_source {
        locator::host_id node;
        rpc::sink<streaming::stream_blob_cmd_data> sink;
        rpc::source<streaming::stream_blob_cmd_data> source;
        bool sink_closed = false;
        bool status_sent = false;
    };

    auto ops_start_time = std::chrono::steady_clock::now();
    streaming::stream_blob_meta meta;
    meta.ops_id = ops_id;
    meta.table = table;
    meta.reason = reason;
    meta.topo_guard = topo_guard;
    std::exception_ptr error;
    std::exception_ptr sender_error;

    auto stream_options = file_input_stream_options();
    stream_options.buffer_size = file_stream_buffer_size;
    stream_options.read_ahead = file_stream_read_ahead;

    // Lets the coordinator abort the transfer by closing the session. Unit tests pass a null
    // guard, which is never aborted.
    auto guard = service::topology_guard(topo_guard);

    for (auto&& source_info : sources) {
        guard.check();
        // Keep stream_blob_info alive only at duration of streaming. Allowing the file descriptor
        // of the sstable component to be released right after it has been streamed.
        auto info = std::exchange(source_info, {});
        auto& filename = info.filename;
        std::optional<input_stream<char>> fstream;
        bool fstream_closed = false;
        try {
            meta.fops = info.fops;
            meta.filename = info.filename;
            meta.sstable_state = info.sstable_state;
            meta.sstable_meta = info.sstable_meta;
            fstream.emplace(co_await info.source(stream_options));
        } catch (...) {
            blogger.warn("fstream[{}] Master failed sources={} targets={} error={}",
                ops_id, sources, targets, std::current_exception());
            throw;
        }

        std::vector<sink_and_source> ss;
        size_t total_size = 0;
        auto start_time = std::chrono::steady_clock::now();
        bool got_error_from_peer = false;
        try {
            for (auto& x : targets) {
                const auto& node = x.node;
                meta.dst_shard_id = x.shard;
                blogger.debug("fstream[{}] Master creating sink and source for node={}/{}, file={}, targets={}", ops_id, node, node, filename, targets);
                auto [sink, source] = co_await ms.make_sink_and_source_for_stream_blob(meta, node);
                ss.push_back(sink_and_source{node, std::move(sink), std::move(source)});
            }

            // This fiber sends data to peer node
            auto send_data_to_peer = [&] () mutable -> future<> {
                try {
                    while (!got_error_from_peer) {
                        guard.check();
                        may_inject_error(meta, inject_errors, "read_data");
                        auto buf = co_await fstream->read_up_to(file_stream_buffer_size);
                        if (buf.size() == 0) {
                            break;
                        }
                        streaming::stream_blob_data data(std::move(buf));
                        auto data_size = data.size();
                        stream_blob_cmd_data cmd_data(streaming::stream_blob_cmd::data, std::move(data));
                        co_await coroutine::parallel_for_each(ss, [&] (sink_and_source& s) mutable -> future<> {
                            total_size += data_size;
                            ops_total_size += data_size;
                            blogger.trace("fstream[{}] Master sending file={} to node={} chunk_size={}",
                                ops_id, filename, s.node, data_size);
                            may_inject_error(meta, inject_errors, "tx_data");
                            co_await s.sink(cmd_data);
                            tablet_streaming_bytes.add_outgoing(meta.reason, data_size);
                        });
                    }
                } catch (...) {
                    sender_error = std::current_exception();
                }
                if (sender_error) {
                    // We have to close the stream otherwise if the stream is
                    // ok, the get_status_code_from_peer fiber below might
                    // wait for the source() forever.
                    for (auto& s : ss) {
                        try {
                            co_await s.sink.close();
                            s.sink_closed = true;
                        } catch (...) {
                        }
                    }
                    std::rethrow_exception(sender_error);
                }

                if (fstream) {
                    co_await fstream->close();
                    fstream_closed = true;
                }

                for (auto& s : ss) {
                    blogger.debug("fstream[{}] Master done sending file={} to node={}", ops_id, filename, s.node);
                    if (!got_error_from_peer) {
                        co_await s.sink(streaming::stream_blob_cmd_data(streaming::stream_blob_cmd::end_of_stream));
                        s.status_sent = true;
                    }
                    co_await s.sink.close();
                    s.sink_closed = true;
                }
            };

            // This fiber gets status code from peer node
            auto get_status_code_from_peer = [&] () mutable -> future<> {
                co_await coroutine::parallel_for_each(ss, [&] (sink_and_source& s) mutable -> future<> {
                    bool got_cmd_ok = false;
                    while (!got_error_from_peer) {
                      try {
                        auto opt = co_await s.source();
                        if (opt) {
                            stream_blob_cmd_data& cmd_data = std::get<0>(*opt);
                            if (cmd_data.cmd == streaming::stream_blob_cmd::error) {
                                got_error_from_peer = true;
                                blogger.warn("fstream[{}] Master got stream_blob_cmd::error file={} peer={}",
                                        ops_id, filename, s.node);
                                throw std::runtime_error(format("Got stream_blob_cmd::error from peer {}", s.node));
                            } if (cmd_data.cmd == streaming::stream_blob_cmd::ok) {
                                got_cmd_ok = true;
                            }
                            blogger.debug("fstream[{}] Master got stream_blob_cmd={} file={} peer={}",
                                    ops_id, int(cmd_data.cmd), filename, s.node);
                        } else {
                            break;
                        }
                      } catch (seastar::rpc::stream_closed&) {
                          // After we get streaming::stream_blob_cmd::ok
                          // which is the last message from peer, it does not
                          // matter if the source() is closed or not.
                          if (got_cmd_ok) {
                              break;
                          } else {
                              throw;
                          }
                      } catch (...) {
                          throw;
                      }
                    }
                });
            };

            co_await coroutine::all(send_data_to_peer, get_status_code_from_peer);
        } catch (...) {
            error = std::current_exception();
        }
        if (error) {
            blogger.warn("fstream[{}] Master failed sending file={} to targets={} send_size={} bw={} error={}",
                    ops_id, filename, targets, total_size, get_bw(total_size, start_time), error);
            // Error handling for fstream and sink
            if (!fstream_closed) {
                try {
                    if (fstream) {
                        co_await fstream->close();
                    }
                } catch (...) {
                    // We could do nothing but continue to cleanup more
                    blogger.warn("fstream[{}] Master failed to close file stream: {}",
                            ops_id, std::current_exception());
                }
            }
            for (auto& s : ss) {
                try {
                    if (!s.status_sent && !s.sink_closed) {
                        co_await s.sink(streaming::stream_blob_cmd_data(streaming::stream_blob_cmd::error));
                        s.status_sent = true;
                    }
                } catch (...) {
                    // We could do nothing but continue to close
                    blogger.warn("fstream[{}] Master failed to send error code: {}",
                            ops_id, std::current_exception());
                }
                try {
                    if (!s.sink_closed) {
                        co_await s.sink.close();
                        s.sink_closed = true;
                    }
                } catch (...) {
                    // We could do nothing but continue
                    blogger.warn("fstream[{}] Master failed to close rpc stream sink: {}",
                            ops_id, std::current_exception());
                }

                try {
                    // Drain everything in source
                    for (;;) {
                        auto opt = co_await s.source();
                        if (!opt) {
                            break;
                        }
                    }
                } catch (...) {
                    blogger.warn("fstream[{}] Master failed to drain rpc stream source: {}",
                            ops_id, std::current_exception());
                }
            }
            // Stop handling remaining files
            break;
        } else {
            blogger.debug("fstream[{}] Master done sending file={} to targets={} send_size={} bw={}",
                    ops_id, filename, targets, total_size, get_bw(total_size, start_time));
        }
    }
    co_await utils::get_local_injector().inject("tablet_stream_files_end_wait", utils::wait_for_message(std::chrono::minutes(5)));
    if (error) {
        blogger.warn("fstream[{}] Master failed sending files_nr={} files={} targets={} send_size={} bw={} error={}",
                ops_id, sources.size(), sources, targets, ops_total_size, get_bw(ops_total_size, ops_start_time), error);
        std::rethrow_exception(sender_error ? sender_error : error);
    } else {
        blogger.debug("fstream[{}] Master finished sending files_nr={} files={} targets={} send_size={} bw={}",
                ops_id, sources.size(), sources, targets, ops_total_size, get_bw(ops_total_size, ops_start_time));
    }
    co_return ops_total_size;
}


future<stream_files_response> tablet_stream_files_handler(replica::database& db, db::view::view_building_worker& vbw, netw::messaging_service& ms, streaming::stream_files_request req) {
    return tablet_stream_files_handler(db, ms, std::move(req), {});
}

future<stream_files_response> tablet_stream_files_handler(replica::database& db, netw::messaging_service& ms, streaming::stream_files_request req, storage_snapshot_fn take_snapshot) {
    stream_files_response resp;
    auto& table = db.find_column_family(req.table);
    auto table_stream_op = table.stream_in_progress();
    auto files = std::list<stream_blob_info>();
    size_t sstable_nr = 0;

    auto reader = co_await db.obtain_reader_permit(table, "tablet_file_streaming", db::no_timeout, {});
    bool is_logstor_table = table.uses_logstor();

    if (is_logstor_table) {
        if (take_snapshot) {
            throw std::runtime_error(format("stream_logstor_segments[{}] The segments of a logstor table can't be picked by the caller", req.ops_id));
        }
        auto segments = co_await table.take_logstor_snapshot(req.range);
        // Tests hold this across topology operations; an expired wait aborts the node.
        co_await utils::get_local_injector().inject("wait_before_tablet_stream_files_after_snapshot", utils::wait_for_message(std::chrono::minutes(5)));
        for (auto& seg : segments) {
            auto& info = files.emplace_back();
            info.filename = format("logstor_segment_{}", seg.segment_id); // used only for logging
            info.fops = file_ops::stream_logstor_segments;
            info.source = [seg = std::move(seg)](const file_input_stream_options& options) {
                return seg.source(options);
            };
        }
        blogger.debug("stream_logstor_segments[{}] Started sending segment_nr={} range={}",
                req.ops_id, segments.size(), req.range);
    } else {
        utils::chunked_vector<sstables::sstable_files_snapshot> sstables;
        if (take_snapshot) {
            sstables = co_await take_snapshot(table);
        } else {
            sstables = co_await table.take_storage_snapshot(req.range);
        }
        co_await utils::get_local_injector().inject("wait_before_tablet_stream_files_after_snapshot", utils::wait_for_message(std::chrono::minutes(5)));
        if (auto shadowed_file = utils::get_local_injector().inject_parameter<std::string_view>("order_sstables_for_streaming", "shadowed_file");
                shadowed_file && sstables.size() == 3) {
            // make sure the sstables are ordered so that the sstable containing shadowed data is streamed last
            for (int index: {0, 1}) {
                if (sstables[index].sst->component_basename(component_type::Data) == *shadowed_file) {
                    std::swap(sstables[index], sstables[2]);
                }
            }
        }

        auto& sst_gen = table.get_sstable_generation_generator();

        for (auto& sst_snapshot : sstables) {
            auto& sst = sst_snapshot.sst;
            // stable state (across files) is a must for load to work on destination
            auto sst_state = sst->state();
            auto sst_id = sst->sstable_identifier();
            if (!sst_id) {
                on_internal_error(blogger, format("sstable {} has no identifier", sst->get_filename()));
            }

            if (sst->get_storage().is_object_storage()) {
                // Clone path for object-storage SSTables: send CLONE_SSTABLE RPC
                // to each target.  The destination may add a reference to the sstable
                // when the SSTABLE_REFERENCE_SHARING feature is enabled, or
                // perform server-side S3/GCS CopyObject, and finally it loads the clone.
                //
                // Rolling-upgrade safety: object-storage keyspaces can only be
                // created when the KEYSPACE_STORAGE_OPTIONS cluster feature is
                // active, which requires all nodes to run the version that also
                // introduces the CLONE_SSTABLE verb.  Therefore, every node that
                // can own a tablet for an object-storage table necessarily
                // supports this RPC.
                for (auto& target : req.targets) {
                    streaming::clone_sstable_request clone_req;
                    clone_req.ops_id = req.ops_id;
                    clone_req.table = req.table;
                    clone_req.sstable_meta.id = *sst->sstable_identifier();
                    clone_req.sstable_meta.generation = sst->generation().as_uuid();
                    clone_req.sstable_meta.version = static_cast<int32_t>(sst->get_version());
                    clone_req.sstable_meta.format = static_cast<int32_t>(sst->get_format());
                    clone_req.sstable_meta.state = sst_state;
                    clone_req.dst_shard_id = target.shard;
                    clone_req.topo_guard = req.topo_guard;

                    // FIXME: to pin the sstable while being cloned, create a temporary reference on behalf
                    // of the target node that would be removed by it once it creates its own reference,
                    // or be removed by this node on rpc failure.

                    co_await ser::streaming_rpc_verbs::send_clone_sstable(&ms, target.node, clone_req);
                }
            } else {
                // Byte-streaming path for local-filesystem SSTables.
                auto sources = co_await create_stream_sources(sst_snapshot, reader);
                auto newgen = fmt::to_string(sst_gen());

                for (auto&& s : sources) {
                    auto oldname = s->component_basename();
                    auto newname = get_sstable_name_with_generation(req.ops_id, oldname, newgen);

                    blogger.debug("fstream[{}] Get name oldname={}, newname={}", req.ops_id, oldname, newname);

                    auto& info = files.emplace_back();
                    info.fops = file_ops::stream_sstables;
                    info.sstable_meta = stream_sstable_meta{*sst_id, sst->generation().as_uuid(), static_cast<int32_t>(sst->get_version()), static_cast<int32_t>(sst->get_format()), sst_state};
                    info.filename = std::move(newname);
                    info.source = [s = std::move(s)](const file_input_stream_options& options) {
                        return s->input(options);
                    };
                }
                // ensure we mark the end of each component sequence.
                if (!files.empty()) {
                    files.back().fops = file_ops::load_sstables;
                }
            }
        }
        sstable_nr = sstables.size();
        // Release reference to sstables to be streamed here. Since one sstable is streamed at a time,
        // a sstable - that has been compacted - can have its space released from disk right after
        // that sstable's content has been fully streamed.
        sstables.clear();

        // Release the table - we don't need to access it anymore and the files are held by the snapshot.
        table_stream_op = {};

        blogger.debug("stream_sstables[{}] Started sending sstable_nr={} files_nr={} files={} range={}",
                req.ops_id, sstable_nr, files.size(), files, req.range);
    }
    if (files.empty()) {
        if (sstable_nr > 0) {
            blogger.info("stream_sstables[{}] Finished cloning sstable_nr={} range={} (object-storage clone path, zero wire bytes)",
                    req.ops_id, sstable_nr, req.range);
        }
        co_return resp;
    }
    auto ops_start_time = std::chrono::steady_clock::now();
    auto files_nr = files.size();
    size_t stream_bytes = co_await tablet_stream_files(ms, std::move(files), req.targets, req.table, req.ops_id, req.topo_guard, req.reason);
    resp.stream_bytes = stream_bytes;
    auto duration = std::chrono::steady_clock::now() - ops_start_time;
    blogger.info("stream_{}[{}] Finished sending files_nr={} range={} stream_bytes={} stream_time={} stream_bw={}",
            is_logstor_table ? "logstor_segments" : "sstables",
            req.ops_id, files_nr, req.range, stream_bytes, duration, get_bw(stream_bytes, ops_start_time));

    co_return resp;
}

future<stream_files_response> clone_sstable_handler(replica::database& db, db::view::view_building_worker& vbw, const gms::feature_service& features, streaming::clone_sstable_request req) {
    stream_files_response resp;
    // Keeps the stream operation from ending before this handler does.
    auto status = get_tablet_stream(req.ops_id);
    auto stream_op = status->handlers.hold();
    const keep_outside_table keep(bool(status->outside_table));

    // Reuse the "stream_mutation_fragments" injection point so all existing
    // tablet-migration tests work for object-storage tables without
    // modification.  The "(clone)" suffix (vs "(tablets)" in the byte-streaming
    // path) distinguishes the two paths in logs while keeping the common
    // "stream_mutation_fragments: waiting" prefix that tests wait_for().
    lw_shared_ptr<std::any> log_done;
    if (utils::get_local_injector().is_enabled("stream_mutation_fragments")) {
        log_done = make_lw_shared<std::any>(seastar::make_shared(seastar::defer([] noexcept {
            blogger.info("stream_mutation_fragments: done (clone)");
        })));
    }

    auto guard = service::topology_guard(req.topo_guard);
    co_await utils::get_local_injector().inject("stream_mutation_fragments", [&guard, &status] (auto& handler) -> future<> {
        blogger.info("stream_mutation_fragments: waiting (clone)");
        while (!handler.poll_for_message()) {
            guard.check();
            // The stream operation waits for this handler when it ends.
            status->check_valid_stream();
            co_await sleep(std::chrono::milliseconds(5));
        }
        blogger.info("stream_mutation_fragments: released (clone)");
    });

    auto& meta = req.sstable_meta;
    auto state = meta.state;
    auto generation = sstables::generation_type(meta.generation);
    auto version = static_cast<sstables::sstable_version_types>(meta.version);
    auto format = static_cast<sstables::sstable_format_types>(meta.format);
    replica::table& t = db.find_column_family(req.table);
    auto table_stream_op = t.stream_in_progress();
    auto& sstm = t.get_sstables_manager();
    auto orig_sst = sstm.make_sstable(t.schema(), t.get_table_storage(), generation, meta.id, state, version, format);
    bool use_reference_sharing = features.sstable_reference_sharing;
    if (!use_reference_sharing) {
        // The copy path only needs the component list (from the TOC) so that
        // clone() knows which objects to copy.  load_metadata() is lighter than
        // load(), which also validates metadata, computes shards, and opens data files.
        co_await orig_sst->load_metadata();
    }
    auto new_gen = t.get_sstable_generation_generator()();
    // With reference sharing, clone() creates a registry entry and a reference
    // to the source sstable_id instead of copying component objects.
    // clone() creates the registry entry in "creating" state (leave_unsealed=true).
    // The entry is transitioned to "sealed" later by load_sstable_for_tablet()
    // → add_new_sstable_and_update_cache() → on_add callback → seal_sstable().
    auto desc = co_await orig_sst->clone(new_gen, /*leave_unsealed=*/true, /*may_use_reference_sharing=*/use_reference_sharing);
    blogger.debug("stream_sstables[{}] Cloned {} -> {} on destination using {}", req.ops_id, generation, new_gen,
        use_reference_sharing ? "reference sharing" : "server-side copy");
    co_await load_sstable_for_tablet(req.ops_id, db, vbw, req.table, state, std::move(desc), req.dst_shard_id, keep);
    co_return resp;
}

future<std::vector<sstables::shared_sstable>> receive_tablet_stream(file_stream_id ops_id, keep_outside_table keep, noncopyable_function<future<>()> stream_from_source) {
    std::vector<sstables::shared_sstable> outside_table;
    std::exception_ptr error;
    try {
        co_await mark_tablet_stream_start(ops_id, keep);
        co_await stream_from_source();
    } catch (...) {
        error = std::current_exception();
    }
    if (keep) {
        // The handlers finish on all shards first: the files of one sstable may have arrived
        // on several, and a handler adds its sstable to the list of this shard.
        co_await smp::invoke_on_all([ops_id, failed = bool(error)] -> future<> {
            if (const auto it = tablet_streams.find(ops_id); it != tablet_streams.end()) {
                const auto status = it->second;
                // So that a handler which still receives a file gives up.
                status->finished = failed;
                co_await status->handlers.close();
            }
        });
        if (const auto it = tablet_streams.find(ops_id); it != tablet_streams.end()) {
            outside_table = std::exchange(*it->second->outside_table, {});
        }
    }
    if (error && keep) {
        const auto whole = outside_table | std::views::transform(&sstables::sstable::generation) | std::ranges::to<std::unordered_set>();
        // The temporary TOC stays, so that the next start deletes whatever is left.
        co_await smp::invoke_on_all([ops_id, &whole] -> future<> {
            if (const auto it = tablet_streams.find(ops_id); it != tablet_streams.end()) {
                const auto status = it->second;
                for (const auto& [sst, type] : status->received_files) {
                    if (type != sstables::component_type::TemporaryTOC && !whole.contains(sst->generation())) {
                        co_await sst->unlink_component(type);
                    }
                }
            }
        });
    }
    co_await mark_tablet_stream_done(ops_id);
    if (error) {
        for (auto& sst : outside_table) {
            co_await sst->unlink();
        }
        std::rethrow_exception(error);
    }
    co_return outside_table;
}

future<stream_files_response> tablet_stream_files(const file_stream_id& ops_id,
        replica::table& table,
        const dht::token_range& range,
        const locator::host_id& src_host,
        const locator::host_id& dst_host,
        seastar::shard_id dst_shard_id,
        netw::messaging_service& ms,
        abort_source& as,
        service::frozen_topology_guard topo_guard,
        stream_reason reason) {
    stream_files_response resp;
    co_await receive_tablet_stream(ops_id, keep_outside_table::no, [&] () -> future<> {
        streaming::stream_files_request req;
        req.ops_id = ops_id;
        req.keyspace_name = table.schema()->ks_name();
        req.table_name = table.schema()->cf_name();
        req.table = table.schema()->id();
        req.range = range;
        req.targets = std::vector<node_and_shard>{node_and_shard{dst_host, dst_shard_id}};
        req.reason = reason;
        req.topo_guard = topo_guard;
        resp = co_await ser::streaming_rpc_verbs::send_tablet_stream_files(&ms, src_host, as, req);
    });
    co_return resp;
}

uint64_t get_tablet_streaming_total_outgoing_bytes(stream_reason reason) {
    return tablet_streaming_bytes.outgoing(reason);
}

uint64_t get_tablet_streaming_total_incoming_bytes(stream_reason reason) {
    return tablet_streaming_bytes.incoming(reason);
}

void register_tablet_streaming_metrics(seastar::metrics::metric_groups& metrics) {
    namespace sm = seastar::metrics;
    auto kind = sm::label("kind");
    auto outgoing = [] (stream_reason reason) { return [reason] { return tablet_streaming_bytes.outgoing(reason); }; };
    auto incoming = [] (stream_reason reason) { return [reason] { return tablet_streaming_bytes.incoming(reason); }; };
    // Tablet file streaming only streams for these reasons. Unspecified counts
    // senders that do not set the reason, e.g. peers that predate the field.
    metrics.add_group("tablet_streaming", {
        sm::make_counter("total_outgoing_bytes", outgoing(stream_reason::tablet_migration),
                sm::description("Total number of bytes sent by tablet file streaming on this shard."), {kind("tablet_migration"), basic_level}),
        sm::make_counter("total_outgoing_bytes", outgoing(stream_reason::rebuild),
                sm::description("Total number of bytes sent by tablet file streaming on this shard."), {kind("rebuild"), basic_level}),
        sm::make_counter("total_outgoing_bytes", outgoing(stream_reason::snapshot_transfer),
                sm::description("Total number of bytes sent by tablet file streaming on this shard."), {kind("snapshot_transfer"), basic_level}),
        sm::make_counter("total_outgoing_bytes", outgoing(stream_reason::unspecified),
                sm::description("Total number of bytes sent by tablet file streaming on this shard."), {kind("unspecified"), basic_level}),
        sm::make_counter("total_incoming_bytes", incoming(stream_reason::tablet_migration),
                sm::description("Total number of bytes received by tablet file streaming on this shard."), {kind("tablet_migration"), basic_level}),
        sm::make_counter("total_incoming_bytes", incoming(stream_reason::rebuild),
                sm::description("Total number of bytes received by tablet file streaming on this shard."), {kind("rebuild"), basic_level}),
        sm::make_counter("total_incoming_bytes", incoming(stream_reason::snapshot_transfer),
                sm::description("Total number of bytes received by tablet file streaming on this shard."), {kind("snapshot_transfer"), basic_level}),
        sm::make_counter("total_incoming_bytes", incoming(stream_reason::unspecified),
                sm::description("Total number of bytes received by tablet file streaming on this shard."), {kind("unspecified"), basic_level}),
    });
}

}
