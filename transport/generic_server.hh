/*
 * Copyright (C) 2021-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "utils/log.hh"

#include "seastarx.hh"
#include "utils/updateable_value.hh"
#include "utils/scoped_item_list.hh"

#include <cstdint>
#include <unordered_map>

#include <seastar/core/file-types.hh>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/util/noncopyable_function.hh>
#include <seastar/net/api.hh>
#include <seastar/net/tls.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/scheduling.hh>

namespace generic_server {

class server;

// A generic TCP connection.
//
// This class is used in tandem with the `server`class to implement a protocol
// specific TCP connection.
//
// Protocol specific classes are expected to override the `process_request`
// member function to perform request processing. This base class provides a
// `_read_buf` and a `_write_buf` for reading requests and writing responses.
class connection {
    friend class server;
public:
    using connection_process_loop = noncopyable_function<future<> ()>;
    using execute_under_tenant_type = noncopyable_function<future<> (connection_process_loop)>;
    bool _tenant_switch = false;
    struct cpu_concurrency_t {
        named_semaphore& semaphore;
        semaphore_units<named_semaphore_exception_factory> units;
        bool stopped;
    };
    cpu_concurrency_t _conns_cpu_concurrency;
    execute_under_tenant_type _execute_under_current_tenant = no_tenant();
protected:
    server& _server;
    utils::scoped_item_list<std::reference_wrapper<connection>>::handle _connections_list_entry;

    connected_socket _fd;
    input_stream<char> _read_buf;
    output_stream<char> _write_buf;
    future<> _ready_to_respond = make_ready_future<>();
    seastar::named_gate _pending_requests_gate;
    seastar::gate::holder _hold_server;

    bool _ssl_enabled = false;
    std::optional<sstring> _ssl_cipher_suite = std::nullopt;
    std::optional<sstring> _ssl_protocol = std::nullopt;

    // The address this connection was accepted on, which identifies the listener it
    // belongs to, and a hold on that listener's gate. Both are set by the server right
    // after it built the connection. Removing a listener selects its connections by the
    // address and then waits for them by closing the gate, so that a listener is gone
    // only once the requests it accepted have been answered.
    socket_address _server_addr;
    seastar::gate::holder _hold_listener;

private:
    future<> process_until_tenant_switch();
    bool shutdown_input();
    bool shutdown_output();
public:
    connection(server& server, connected_socket&& fd, named_semaphore& sem, semaphore_units<named_semaphore_exception_factory> initial_sem_units);
    virtual ~connection();

    virtual future<> process();

    virtual void handle_error(future<>&& f) = 0;

    virtual future<> process_request() = 0;

    virtual void on_connection_ready();

    virtual void shutdown();

    void switch_tenant(execute_under_tenant_type execute);

    static execute_under_tenant_type no_tenant();
};

struct config {
    utils::updateable_value<uint32_t> uninitialized_connections_semaphore_cpu_concurrency;
    utils::updateable_value<uint32_t> shutdown_timeout_in_seconds;
};

// A generic TCP socket server.
//
// This class can be used as a base for a protocol specific TCP socket server
// that listens to incoming connections and processes requests coming over the
// connection.
//
// The provides a `listen` member function that creates a TCP server socket and
// registers it to the Seastar reactor. The class also provides a `stop` member
// function that can be used to safely stop the server.
//
// Protocol specific classes that inherit `server` are expected to also inherit
// a connection class from `connection` and override the `make_connection` member
// function to create a protocol specific connection upon `accept`.
class server {
    friend class connection;

protected:
    sstring _server_name;
    logging::logger& _logger;
    seastar::named_gate _gate;
    future<> _all_connections_stopped = make_ready_future<>();
    uint64_t _total_connections = 0;
    uint64_t _shed_connections = 0;
    uint64_t _blocked_connections = 0;
    utils::scoped_item_list<std::reference_wrapper<connection>> _connections_list;
    // The listening sockets, by the name the caller knows each of them by, so that one
    // can be taken away without disturbing the others. Each holds the accept loop that
    // serves it, and a gate the connections it accepted hold, which is what draining
    // those connections waits on.
    //
    // std::unordered_map, because the accept loop holds a reference to its own entry
    // across every suspension point, and only an unordered_map promises that inserting
    // another listener leaves that reference valid.
    struct listener_entry {
        server_socket socket;
        socket_address addr;
        future<> accept_loop = make_ready_future<>();
        seastar::named_gate connections_gate;
        // Set by unlisten() before it aborts the socket. The accept loop runs until the
        // server's gate closes, which is how shutdown() stops it, but taking one listener
        // away leaves that gate open, so the loop needs a reason of its own to stop.
        bool stopping = false;
        // The builder its credentials were built out of, if it is encrypted: its key in
        // _credentials.
        const seastar::tls::credentials_builder* credentials_key = nullptr;

        listener_entry(server_socket socket_, socket_address addr_, const sstring& name)
            : socket(std::move(socket_)), addr(addr_)
            , connections_gate(format("listener {}", name)) {}
    };
    std::unordered_map<sstring, listener_entry> _listeners;
    // Server credentials, one per credentials_builder listen() was given.
    // Listeners sharing a builder share the credentials built out of it.
    //
    // The entry is inserted before the credentials are built, and holds a
    // promise rather than the credentials themselves, because building them
    // suspends: listeners sharing a builder are started concurrently, so a
    // listener that finds an entry has to wait for whoever inserted it to
    // finish building, instead of building a second set of credentials. That
    // second set would not be the one the certificate reload callback rebuilds,
    // so its certificate would silently stop reloading.
    //
    // The key is the builder's address, so that the reload callback can look
    // the entry up on the other shards without copying a shared_ptr across
    // shards. The entry holds the builder as well, since nothing else keeps it
    // alive once listen() returned - without that the keys would dangle, and a
    // later builder allocated at the same address would alias this one.
    struct credentials_entry {
        std::shared_ptr<seastar::tls::credentials_builder> builder;
        shared_promise<shared_ptr<seastar::tls::server_credentials>> credentials;
        // The listeners being served, or being opened, with these credentials. The entry
        // goes away with the last of them, and the watch on the certificate files with it.
        size_t users = 0;
    };
    std::unordered_map<const seastar::tls::credentials_builder*, credentials_entry> _credentials;
    seastar::abort_source _abort_source;
private:
    utils::updateable_value<uint32_t> _conns_cpu_concurrency;
    utils::observer<uint32_t> _conns_cpu_concurrency_observer;
    uint32_t _prev_conns_cpu_concurrency;
    named_semaphore _conns_cpu_concurrency_semaphore;
    std::chrono::seconds _shutdown_timeout;
public:
    server(const sstring& server_name, logging::logger& logger, config cfg);

    virtual ~server() = default;

    // Makes sure listening sockets no longer generate new connections and new requests
    // are not received, waits (at most for the shutdown timeout) for the requests in
    // flight on the connections to finish, and then shuts the connections down.
    //
    // It does not abort the requests that run with this server's abort source: stop()
    // does. A request bounced to this shard runs with it even though its connection
    // belongs to another shard, so a sharded server should call stop() only once
    // shutdown() is done on all shards.
    future<> shutdown();
    // shutdown(), then aborts the requests that run with this server's abort source and
    // waits for any internal activity started by the established connections to finish.
    future<> stop();

    // Start serving `addr` under `name`. The name is how unlisten() refers back to this
    // listener, and must not name one that is already being served.
    future<> listen(const sstring& name, socket_address addr,
        std::shared_ptr<seastar::tls::credentials_builder> creds,
        bool is_shard_aware, bool keepalive,
        std::optional<file_permissions> unix_domain_socket_permissions,
        bool proxy_protocol = false,
        std::function<server&()> get_shard_instance = {}
        );

    // Stop serving the listener called `name`, and drain the connections it accepted:
    // they are told to stop reading, so no new request arrives on them, and then waited
    // for, so the requests already in flight are answered rather than cut off. Returns
    // once the socket is closed and those connections are done, or were shut down because
    // they weren't within the server's shutdown timeout; a request that is still running
    // then finishes in the background, and stop() waits for it. A name that is not being
    // served is not an error, so that applying a set of listeners need not first work out
    // which of them are already absent.
    future<> unlisten(const sstring& name);

    // The address the listener called `name` is being served on, or nullopt when no
    // listener goes by that name.
    std::optional<socket_address> listener_address(const sstring& name) const;

    future<> do_accepts(listener_entry& listener, bool keepalive, bool is_tls);

protected:
    virtual seastar::shared_ptr<connection> make_connection(socket_address server_addr, connected_socket&& fd, socket_address addr, named_semaphore& sem, semaphore_units<named_semaphore_exception_factory> initial_sem_units) = 0;
    virtual scheduling_group get_scheduling_group_for_new_connection() const = 0;

    future<> for_each_gently(noncopyable_function<void(connection&)>);

private:
    // Shut down the read side of every connection accepted on `addr`, then wait for them
    // to finish what they were doing, which is when `drained` resolves. Those that did not
    // finish within the server's shutdown timeout are shut down, without waiting for them
    // any longer. Returns whether all of them finished in time.
    future<bool> drain_connections_of(socket_address addr, const shared_future<>& drained);
    // Drop one user of the credentials built out of `key`, if there is a `key`.
    void release_credentials(const seastar::tls::credentials_builder* key) noexcept;
};

}
