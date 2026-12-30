/*
 * Copyright (C) 2021-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "generic_server.hh"

#include "utils/on_internal_error.hh"

#include <exception>
#include <fmt/ranges.h>
#include <seastar/core/when_all.hh>
#include <seastar/coroutine/parallel_for_each.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/smp.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/coroutine/switch_to.hh>
#include <seastar/util/defer.hh>
#include <utility>

namespace generic_server {

class counted_data_source_impl : public data_source_impl {
    data_source _ds;
    connection::cpu_concurrency_t& _cpu_concurrency;

    template <typename F>
    future<temporary_buffer<char>> invoke_with_counting(F&& fun) {
        if (_cpu_concurrency.stopped) {
            return fun();
        }
        size_t units = _cpu_concurrency.units.count();
        _cpu_concurrency.units.return_all();
        return fun().finally([this, units] () {
            _cpu_concurrency.units.adopt(consume_units(_cpu_concurrency.semaphore, units));
        });
    };
public:
    counted_data_source_impl(data_source ds, connection::cpu_concurrency_t& cpu_concurrency) : _ds(std::move(ds)), _cpu_concurrency(cpu_concurrency) {};
    virtual ~counted_data_source_impl() = default;
    virtual future<temporary_buffer<char>> get() override {
        return invoke_with_counting([this] {return _ds.get();});
    };
    virtual future<temporary_buffer<char>> skip(uint64_t n) override {
        return invoke_with_counting([this, n] {return _ds.skip(n);});
    };
    virtual future<> close() override {
        return _ds.close();
    };
};

class counted_data_sink_impl : public data_sink_impl {
    data_sink _ds;
    connection::cpu_concurrency_t& _cpu_concurrency;

    template <typename F>
    future<> invoke_with_counting(F&& fun) {
        if (_cpu_concurrency.stopped) {
            return fun();
        }
        size_t units = _cpu_concurrency.units.count();
        _cpu_concurrency.units.return_all();
        return fun().finally([this, units] () {
            _cpu_concurrency.units.adopt(consume_units(_cpu_concurrency.semaphore, units));
        });
    };
public:
    counted_data_sink_impl(data_sink ds, connection::cpu_concurrency_t& cpu_concurrency) : _ds(std::move(ds)), _cpu_concurrency(cpu_concurrency) {};
    virtual ~counted_data_sink_impl() = default;
    virtual temporary_buffer<char> allocate_buffer(size_t size) override {
        return _ds.allocate_buffer(size);
    }
    virtual future<> put(std::span<temporary_buffer<char>> data)  override {
        if (_cpu_concurrency.stopped) {
            return _ds.put(std::move(data));
        }
        size_t units = _cpu_concurrency.units.count();
        _cpu_concurrency.units.return_all();
        return _ds.put(std::move(data)).finally([this, units] {
            _cpu_concurrency.units.adopt(consume_units(_cpu_concurrency.semaphore, units));
        });
    }
    virtual future<> flush() override {
        return invoke_with_counting([this] (void) mutable {
            return _ds.flush();
        });
    }
    virtual future<> close() override {
        return _ds.close();
    }
    virtual size_t buffer_size() const noexcept override {
        return _ds.buffer_size();
    }
    virtual bool can_batch_flushes() const noexcept override {
        return _ds.can_batch_flushes();
    }
    virtual void on_batch_flush_error() noexcept override {
        _ds.on_batch_flush_error();
    }
};

connection::connection(server& server, connected_socket&& fd, named_semaphore& sem, semaphore_units<named_semaphore_exception_factory> initial_sem_units)
    : _conns_cpu_concurrency{sem, std::move(initial_sem_units), false}
    , _server{server}
    , _connections_list_entry(_server._connections_list.emplace(*this))
    , _fd{std::move(fd)}
    , _read_buf(data_source(std::make_unique<counted_data_source_impl>(_fd.input().detach(), _conns_cpu_concurrency)))
    , _write_buf(output_stream<char>(data_sink(std::make_unique<counted_data_sink_impl>(_fd.output().detach(), _conns_cpu_concurrency)), 8192, output_stream_options{.batch_flushes = true}))
    , _pending_requests_gate("generic_server::connection")
    , _hold_server(_server._gate)
{
    ++_server._total_connections;
}

connection::~connection()
{
}

connection::execute_under_tenant_type
connection::no_tenant() {
    // return a function that runs the process loop with no scheduling group games
    return [] (connection_process_loop loop) {
        return loop();
    };
}

void connection::switch_tenant(execute_under_tenant_type exec) {
    _execute_under_current_tenant = std::move(exec);
    _tenant_switch = true;
}

future<> server::for_each_gently(noncopyable_function<void(connection&)> fn) {
    return _connections_list.for_each_gently([fn = std::move(fn)](std::reference_wrapper<connection> c) {
        fn(c.get());
    });
}

static bool is_broken_pipe_or_connection_reset(std::exception_ptr ep) {
    try {
        std::rethrow_exception(ep);
    } catch (const std::system_error& e) {
        auto& code = e.code();
        if (code.category() == std::system_category() && (code.value() == EPIPE || code.value() == ECONNRESET)) {
            return true;
        }
        if (code.category() == tls::error_category()) {
            // Typically ECONNRESET
            if (code.value() == tls::ERROR_PREMATURE_TERMINATION) {
                return true;
            }
            // If we got an actual EPIPE in push/pull of gnutls, it is _not_ translated
            // to anything more useful than generic push/pull error. Need to look at
            // nested exception.
            if (code.value() == tls::ERROR_PULL || code.value() == tls::ERROR_PUSH) {
                if (auto p = dynamic_cast<const std::nested_exception*>(std::addressof(e))) {
                    return is_broken_pipe_or_connection_reset(p->nested_ptr());
                }
            }
        }
        return false;
    } catch (...) {}
    return false;
}

future<> connection::process_until_tenant_switch() {
    _tenant_switch = false;
    {
        return do_until([this] {
            return _read_buf.eof() || _tenant_switch;
        }, [this] {
            return process_request();
        });
    }
}

future<> connection::process()
{
    return with_gate(_pending_requests_gate, [this] {
        return do_until([this] {
            return _read_buf.eof();
        }, [this] {
            return _execute_under_current_tenant([this] {
                return process_until_tenant_switch();
            });
        }).then_wrapped([this] (future<> f) {
            handle_error(std::move(f));
        });
    }).finally([this] {
        return _pending_requests_gate.close().then([this] {
            return _ready_to_respond.handle_exception([] (std::exception_ptr ep) {
                if (is_broken_pipe_or_connection_reset(ep)) {
                    // expected if another side closes a connection or we're shutting down
                    return;
                }
                std::rethrow_exception(ep);
            }).finally([this] {
                 return _write_buf.close();
            });
        });
    });
}

void connection::on_connection_ready()
{
    _conns_cpu_concurrency.stopped = true;
    _conns_cpu_concurrency.units.return_all();
}

void connection::shutdown()
{
    shutdown_input();
    shutdown_output();
}

bool connection::shutdown_input() {
    try {
        _fd.shutdown_input();
    } catch (...) {
        _server._logger.warn("Error shutting down input side of connection {}->{}, exception: {:t}", _fd.remote_address(), _fd.local_address(), std::current_exception());
        return false;
    }
    return true;
}

bool connection::shutdown_output() {
    try {
        _fd.shutdown_output();
    } catch (...) {
        _server._logger.warn("Error shutting down output side of connection {}->{}, exception: {:t}", _fd.remote_address(), _fd.local_address(), std::current_exception());
        return false;
    }
    return true;
}

server::server(const sstring& server_name, logging::logger& logger, config cfg)
    : _server_name{server_name}
    , _logger{logger}
    , _gate("generic_server::server")
    , _conns_cpu_concurrency(cfg.uninitialized_connections_semaphore_cpu_concurrency)
    , _conns_cpu_concurrency_observer(_conns_cpu_concurrency.observe([this] (const uint32_t &concurrency) {
        if (concurrency == _prev_conns_cpu_concurrency) {
            return;
        }
        _logger.info("Updating uninitialized_connections_semaphore_cpu_concurrency from {} to {} due to config update", _prev_conns_cpu_concurrency, concurrency);

        if (concurrency > _prev_conns_cpu_concurrency) {
            _conns_cpu_concurrency_semaphore.signal(concurrency - _prev_conns_cpu_concurrency);
        } else {
            _conns_cpu_concurrency_semaphore.consume(_prev_conns_cpu_concurrency - concurrency);
        }
        _prev_conns_cpu_concurrency = concurrency;
    }))
    , _prev_conns_cpu_concurrency(_conns_cpu_concurrency)
    // Total semaphore capacity is concurrency - 1 + nr_listeners;
    // start with concurrency - 1, each listen() adds 1.
    , _conns_cpu_concurrency_semaphore(_prev_conns_cpu_concurrency - 1, named_semaphore_exception_factory{"connections cpu concurrency semaphore"})
    , _shutdown_timeout(std::chrono::seconds{cfg.shutdown_timeout_in_seconds})
{
}

future<> server::stop() {
    co_await shutdown();
    _abort_source.request_abort();
    co_await std::exchange(_all_connections_stopped, make_ready_future<>());
    // Only here, rather than in shutdown(): a listener's gate empties when the last
    // connection accepted on it is gone, and shutdown() gives up waiting for the
    // connections after a timeout, so closing the gates there could wait forever for
    // connections it had already stopped waiting for.
    for (auto&& [name, l] : _listeners) {
        co_await l.connections_gate.close();
    }
    _listeners.clear();
}

future<> server::shutdown() {
    if (_gate.is_closed()) {
        co_return;
    }

    shared_future<> connections_stopped{_gate.close()};
    _all_connections_stopped = connections_stopped.get_future();

     // Stop all listeners.
    size_t nr = 0;
    size_t nr_total = _listeners.size();
    _logger.debug("abort accept nr_total={}", nr_total);
    for (auto&& [name, l] : _listeners) {
        l.socket.abort_accept();
        _logger.debug("abort accept {} out of {} done", ++nr, nr_total);
    }
    for (auto&& [name, l] : _listeners) {
        co_await std::move(l.accept_loop);
    }

    // Shutdown RX side of the connections, so no new requests could be received.
    // Leave the TX side so the responses to ongoing requests could be sent.
    _logger.debug("Shutting down RX side of {} connections", _connections_list.size());
    co_await for_each_gently([](auto& connection) {
        if (!connection.shutdown_input()) {
            // If failed to shutdown the input side, then attempt to shutdown the output side which should do a complete shutdown of the connection.
            connection.shutdown_output();
        }
    });

    // Wait for the remaining requests to finish.
    _logger.debug("Waiting for connections to stop");
    try {
        co_await connections_stopped.get_future(seastar::lowres_clock::now() + _shutdown_timeout);
    } catch (const timed_out_error& _) {
        _logger.info("Timed out waiting for connections shutdown.");
    }

    // Either all requests stopped or a timeout occurred, do the full shutdown of the connections.
    size_t nr_conn = 0;
    auto nr_conn_total = _connections_list.size();
    _logger.debug("shutdown connection nr_total={}", nr_conn_total);
    co_await for_each_gently([this, &nr_conn, nr_conn_total] (std::reference_wrapper<connection> c) {
        c.get().shutdown();
        _logger.debug("shutdown connection {} out of {} done", ++nr_conn, nr_conn_total);
    });

    _logger.debug("generic_server::shutdown completed");
}

future<>
server::listen(const sstring& name, socket_address addr, std::shared_ptr<seastar::tls::credentials_builder> builder, bool is_shard_aware, bool keepalive, std::optional<file_permissions> unix_domain_socket_permissions, bool proxy_protocol, std::function<server&()> get_shard_instance) {
    // Credentials are built once per builder, and shared by every listener that
    // was given that same builder - the caller is expected to hand out one
    // builder per distinct set of TLS options, and the same builder on every
    // shard, so that shard 0's reloadable credentials can rebuild the others.
    shared_ptr<seastar::tls::server_credentials> credentials;
    if (builder) {
        // Reserve the entry before building anything, so that a concurrent
        // listener sharing this builder waits for our credentials rather than
        // building a second, unreloadable set of its own.
        auto [it, inserted] = _credentials.try_emplace(builder.get());
        auto& entry = it->second;
        ++entry.users;
        if (!inserted) {
            // Someone else is building, or has already built, the credentials
            // for this builder.
            credentials = co_await entry.credentials.get_shared_future();
        } else {
            entry.builder = builder;
            try {
                if (!get_shard_instance || this_shard_id() == 0) {
                    credentials = co_await builder->build_reloadable_server_credentials([this, builder, get_shard_instance = std::move(get_shard_instance)](const tls::credentials_builder& b, const std::unordered_set<sstring>& files, std::exception_ptr ep) -> future<> {
                        // A reload can fire while the server is being shut down, and
                        // there is nothing left to reload into then. Holding the gate
                        // keeps this server and its peers on the other shards alive for
                        // the duration of the reload - sharded<> destroys the instances
                        // only once stop() completed on all of them, and stop() waits
                        // for the gate.
                        if (_gate.is_closed()) {
                            co_return;
                        }
                        seastar::gate::holder holder(_gate);
                        if (ep) {
                            _logger.warn("Exception loading {}: {}", files, ep);
                        } else {
                            if (get_shard_instance) {
                                co_await smp::invoke_on_others([&]() -> future<> {
                                    auto& s = get_shard_instance();
                                    auto it = s._credentials.find(builder.get());
                                    if (it == s._credentials.end()) {
                                        return make_ready_future<>();
                                    }
                                    // The future is normally ready, since a reload can
                                    // only fire once shard 0 finished building; if a
                                    // listener on this shard is still building, we wait
                                    // for it and rebuild what it produces. Note this is
                                    // a plain continuation rather than a coroutine, as
                                    // the lambda copy this shard was handed is free to
                                    // go away as soon as it returned the future.
                                    return it->second.credentials.get_shared_future().then([&b](shared_ptr<seastar::tls::server_credentials> creds) {
                                        b.rebuild(*creds);
                                    });
                                });

                            }
                            _logger.info("Reloaded {}", files);
                        }
                    });
                } else {
                    // Only shard 0 watches the certificate files; the other shards
                    // are rebuilt by the callback registered above.
                    credentials = builder->build_server_credentials();
                }
            } catch (...) {
                // Fail whoever is waiting for us, and drop the entry, users and all, so
                // that a later listen() with this builder can try again.
                auto ex = std::current_exception();
                entry.credentials.set_exception(ex);
                _credentials.erase(builder.get());
                std::rethrow_exception(ex);
            }
            entry.credentials.set_value(credentials);
        }
    }
    auto release_credentials_on_failure = defer([this, key = builder.get()] noexcept {
        release_credentials(key);
    });
    listen_options lo;
    lo.reuse_address = true;
    lo.unix_domain_socket_permissions = unix_domain_socket_permissions;
    lo.proxy_protocol = proxy_protocol;
    if (is_shard_aware) {
        lo.lba = server_socket::load_balancing_algorithm::port;
    }
    server_socket ss;
    bool is_tls = false;
    try {
        ss = credentials
            ? is_tls = true, seastar::tls::listen(credentials, addr, lo)
            : seastar::listen(addr, lo);
    } catch (...) {
        throw std::runtime_error(format("{} error while listening on {} -> {:t}", _server_name, addr, std::current_exception()));
    }
    auto [it, inserted] = _listeners.try_emplace(name, std::move(ss), addr, name);
    if (!inserted) {
        on_internal_error(_logger, format("{}: a listener called {} is already being served", _server_name, name));
    }
    it->second.credentials_key = builder.get();
    release_credentials_on_failure.cancel();
    // Each listener's do_accepts loop needs at least 1 unit to accept.
    _conns_cpu_concurrency_semaphore.signal(1);
    it->second.accept_loop = do_accepts(it->second, keepalive, is_tls);
}

std::optional<socket_address> server::listener_address(const sstring& name) const {
    auto it = _listeners.find(name);
    return it == _listeners.end() ? std::nullopt : std::make_optional(it->second.addr);
}

future<> server::unlisten(const sstring& name) {
    auto it = _listeners.find(name);
    if (it == _listeners.end()) {
        co_return;
    }
    auto& listener = it->second;
    _logger.info("Stopping listening on {} ({})", listener.addr, name);

    // Stop accepting first, so that the set of connections to drain stops growing. The
    // flag goes up before the abort, so that the accept loop reads the abort as being
    // asked to stop rather than as a failure to log and carry on from.
    listener.stopping = true;
    listener.socket.abort_accept();
    co_await std::move(listener.accept_loop);
    // The unit listen() gave this listener's accept loop.
    _conns_cpu_concurrency_semaphore.consume(1);

    shared_future<> drained(listener.connections_gate.close());
    const bool finished_in_time = co_await drain_connections_of(listener.addr, drained);

    release_credentials(listener.credentials_key);
    // Close the socket whether or not the connections are done, so that its address is free
    // to listen on again.
    listener.socket = {};
    auto node = _listeners.extract(name);
    if (finished_in_time) {
        co_return;
    }
    // What is left is requests that outlast their closed connections, for as long as their own
    // timeouts allow. The connections hold the listener's gate until then, so keep that alive
    // in the background. stop() waits for the holder of the server's gate.
    if (auto holder = _gate.try_hold()) {
        (void)drained.get_future().finally([node = std::move(node), holder = std::move(*holder)] {});
    } else {
        co_await drained.get_future();
    }
}

void server::release_credentials(const seastar::tls::credentials_builder* key) noexcept {
    auto it = _credentials.find(key);
    if (it != _credentials.end() && --it->second.users == 0) {
        _credentials.erase(it);
    }
}

future<bool> server::drain_connections_of(socket_address addr, const shared_future<>& drained) {
    // Shut down the read side, so that no new request arrives on these connections, and
    // leave the write side alone so the responses to the requests already in flight can
    // still be sent - the same order, and for the same reason, as shutdown() uses for the
    // server as a whole.
    co_await for_each_gently([addr] (connection& c) {
        if (c._server_addr != addr) {
            return;
        }
        if (!c.shutdown_input()) {
            c.shutdown_output();
        }
    });

    // Then wait for them to finish. Every connection accepted on this listener holds its
    // gate, whose close() `drained` is, so that is exactly "when the last of them is done".
    try {
        co_await drained.get_future(seastar::lowres_clock::now() + _shutdown_timeout);
        co_return true;
    } catch (const timed_out_error&) {
        _logger.info("Timed out draining the connections of the listener on {}, closing them", addr);
    }

    // A client that does not read its responses would hold its connection, and whoever is
    // waiting for the listener to go away, for as long as it likes. Close what is left.
    co_await for_each_gently([addr] (connection& c) {
        if (c._server_addr == addr) {
            c.shutdown();
        }
    });
    co_return false;
}

future<> server::do_accepts(listener_entry& listener, bool keepalive, bool is_tls) {
    const socket_address server_addr = listener.addr;
    co_await coroutine::switch_to(get_scheduling_group_for_new_connection());
    while (!_gate.is_closed() && !listener.stopping) {
        seastar::gate::holder holder(_gate);
        bool shed = false;
        size_t waiters_at_block = 0;
        try {
            semaphore_units<named_semaphore_exception_factory> units(_conns_cpu_concurrency_semaphore, 0);
            if (_conns_cpu_concurrency != std::numeric_limits<uint32_t>::max()) {
                auto u = try_get_units(_conns_cpu_concurrency_semaphore, 1);
                if (u) {
                    units = std::move(*u);
                } else {
                    _blocked_connections++;
                    waiters_at_block = _conns_cpu_concurrency_semaphore.waiters();
                    try {
                        units = co_await get_units(_conns_cpu_concurrency_semaphore, 1, std::chrono::minutes(1));
                    } catch (const semaphore_timed_out&) {
                        shed = true;
                    }
                }
            }
            accept_result cs_sa = co_await listener.socket.accept();
            co_await coroutine::switch_to(get_scheduling_group_for_new_connection());
            if (_gate.is_closed() || listener.stopping) {
                break;
            }
            auto fd = std::move(cs_sa.connection);
            auto addr = std::move(cs_sa.remote_address);
            fd.set_nodelay(true);
            fd.set_keepalive(keepalive);
            auto conn = make_connection(server_addr, std::move(fd), std::move(addr),
                    _conns_cpu_concurrency_semaphore, std::move(units));
            // What ties this connection to the listener it arrived on: the address
            // selects it when that listener is taken away, and the hold is what makes
            // taking the listener away wait for it.
            conn->_server_addr = server_addr;
            conn->_hold_listener = listener.connections_gate.hold();
            if (shed) {
                // We establish a connection even during shedding to notify the client;
                // otherwise, they might hang waiting for a response.
                _shed_connections++;
                static thread_local logger::rate_limit rate_limit{std::chrono::seconds(10)};
                _logger.log(log_level::warn, rate_limit,
                        "too many in-flight connection attempts: {}, connection dropped",
                        waiters_at_block);
                conn->shutdown();
                continue;
            }
            conn->_ssl_enabled = is_tls;
            // Move the processing into the background.
            (void)futurize_invoke([this, conn, is_tls] {
                return (is_tls
                    ? tls::get_protocol_version(conn->_fd).then([conn](const sstring& protocol) {
                            return tls::get_cipher_suite(conn->_fd).then(
                                [conn, protocol](const sstring& cipher_suite) mutable {
                                    conn->_ssl_protocol = protocol;
                                    conn->_ssl_cipher_suite = cipher_suite;
                                    return make_ready_future<bool>(true);
                                });
                        }).handle_exception([conn](std::exception_ptr ep) {
                            // The client disconnected before the connection could be inspected,
                            // e.g. a TCP health check. Like any other client disconnect, don't log it.
                            if (is_broken_pipe_or_connection_reset(ep)) {
                                return make_ready_future<bool>(false);
                            }
                            return seastar::make_exception_future<bool>(std::runtime_error(fmt::format("Inspecting TLS connection failed: {}", ep)));
                        })
                    : make_ready_future<bool>(true)
                ).then([conn] (bool ok){
                    // Block while monitoring for lifetime/errors.
                    return ok ? conn->process() : make_ready_future<>();
                }).then_wrapped([this, conn](auto f) {
                    try {
                        f.get();
                    } catch (...) {
                        auto ep = std::current_exception();
                        if (!is_broken_pipe_or_connection_reset(ep)) {
                            // some exceptions are expected if another side closes a connection
                            // or we're shutting down
                            _logger.info("exception while processing connection: {}", ep);
                        }
                    }
                });
            });
        } catch (...) {
            if (listener.stopping) {
                // The abort that unlisten() asked for, rather than a failure.
                break;
            }
            _logger.debug("accept failed: {:t}", std::current_exception());
        }
    }
}

}
