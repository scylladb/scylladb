/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "audit/audit_rfc5424_storage_helper.hh"

#include <algorithm>
#include <array>
#include <chrono>
#include <climits>
#include <random>
#include <system_error>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <syslog.h>
#include <unistd.h>

#include <seastar/core/abort_source.hh>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/iostream.hh>
#include <seastar/core/on_internal_error.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/shard_id.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/timer.hh>
#include <seastar/core/with_timeout.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/coroutine/exception.hh>
#include <seastar/coroutine/switch_to.hh>
#include <seastar/util/later.hh>
#include <seastar/net/api.hh>
#include <seastar/net/dns.hh>
#include <seastar/net/inet_address.hh>
#include <seastar/net/tls.hh>
#include <seastar/util/defer.hh>

#include "audit/syslog_message.hh"
#include "db/config.hh"
#include "utils/exceptions.hh"
#include "utils/http.hh"
#include "utils/utf8.hh"

namespace audit {

namespace {

// Appends `value` to `out` as valid UTF-8 with double quotes, backslashes and control
// characters escaped, so the record stays on one line.
void put_escaped(bytes_ostream& out, std::string_view value) {
    auto put = [&out] (std::string_view piece) { out.write(piece.data(), piece.size()); };
    auto put_hex_escape = [&put] (std::string_view prefix, unsigned char byte) {
        constexpr std::string_view digits = "0123456789abcdef";
        std::array<char, 6> escape;
        auto end = std::ranges::copy(prefix, escape.begin()).out;
        *end++ = digits[byte >> 4];
        *end++ = digits[byte & 0xf];
        put(std::string_view(escape.data(), end - escape.begin()));
    };
    size_t unwritten = 0;
    size_t i = 0;
    while (i < value.size()) {
        auto c = static_cast<unsigned char>(value[i]);
        auto length = c < 0x80 ? 1 : utils::utf8::codepoint_length(reinterpret_cast<const uint8_t*>(value.data() + i), value.size() - i);
        // U+0080 to U+009F, the C1 control characters
        bool c1 = length == 2 && c == 0xc2 && static_cast<unsigned char>(value[i + 1]) < 0xa0;
        if (length != 0 && !c1 && c != '"' && c != '\\' && c >= 0x20 && c != 0x7f) {
            i += length;
            continue;
        }
        if (i > unwritten) {
            put(value.substr(unwritten, i - unwritten));
        }
        if (length == 0) {
            put_hex_escape("\\x", c);
            length = 1;
        } else if (c1) {
            put_hex_escape("\\u00", static_cast<unsigned char>(value[i + 1]));
        } else if (c == '\n') {
            put("\\n");
        } else if (c == '\r') {
            put("\\r");
        } else if (c == '\t') {
            put("\\t");
        } else if (c == '"') {
            put("\\\"");
        } else if (c == '\\') {
            put("\\\\");
        } else {
            put_hex_escape("\\x", c);
        }
        i += length;
        unwritten = i;
    }
    if (unwritten < value.size()) {
        put(value.substr(unwritten));
    }
}

struct syslog_server {
    sstring host;
    uint16_t port;
};

// Parses "<host>:<port>", where an IPv6 address is in brackets.
syslog_server parse_address(std::string_view address) {
    if (address.empty()) {
        throw audit_exception("Bad configuration: 'audit' includes rfc5424, but 'audit_rfc5424_address' is not set");
    }
    auto invalid = [address] (std::string_view reason) {
        return audit_exception(seastar::format("Bad configuration: invalid 'audit_rfc5424_address' \"{}\": {}", address, reason));
    };
    if (address.contains("://")) {
        throw invalid("expected <host>:<port>, without a scheme");
    }
    utils::http::url_info url;
    try {
        url = utils::http::parse_simple_url(seastar::format("syslog://{}", address));
    } catch (const std::invalid_argument&) {
        throw invalid("expected <host>:<port>, with a port from 1 to 65535 and an IPv6 address in brackets");
    }
    if (!url.path.empty()) {
        throw invalid("expected <host>:<port>, without a path");
    }
    if (!url.has_port) {
        throw invalid("the port is missing");
    }
    if (url.port == 0) {
        throw invalid("the port must be a number from 1 to 65535");
    }
    if (address.starts_with('[')) {
        auto ip = net::inet_address::parse_numerical(sstring(url.host));
        // Seastar drops a zone index that names no interface, so every zone index is rejected.
        if (!ip || ip->in_family() != net::inet_address::family::INET6 || url.host.contains('%')) {
            throw invalid("expected [<IPv6 address>]:<port>, without a zone index");
        }
    }
    return {sstring(url.host), url.port};
}

using encryption_options = std::unordered_map<sstring, sstring>;

bool tls_enabled(const encryption_options& options) {
    auto enabled = options.find("enabled");
    return enabled != options.end() && strcasecmp(enabled->second.c_str(), "true") == 0;
}

future<tls::credentials_builder> make_builder(const encryption_options& options) {
    tls::credentials_builder builder;
    auto priority_string = options.find("priority_string");
    builder.set_priority_string(priority_string != options.end() ? priority_string->second : db::config::default_tls_priority);
    auto truststore = options.find("truststore");
    if (truststore != options.end()) {
        co_await builder.set_x509_trust_file(truststore->second, tls::x509_crt_format::PEM);
    } else {
        co_await builder.set_system_trust();
    }
    auto certificate = options.find("certificate");
    if (certificate != options.end()) {
        co_await builder.set_x509_key_file(certificate->second, options.at("keyfile"), tls::x509_crt_format::PEM);
    }
    co_return builder;
}

audit_exception load_error(std::exception_ptr error) {
    return audit_exception(seastar::format("Bad configuration: cannot load the files of 'audit_rfc5424_encryption_options': {}", error));
}

future<std::vector<socket_address>> resolve(syslog_server server) {
    if (auto ip = net::inet_address::parse_numerical(server.host)) {
        co_return std::vector<socket_address>{socket_address(*ip, server.port)};
    }
    // Some DNS servers never answer a query for IPv6 addresses. With this timeout, a lookup that found an IPv4 address soon stops
    // waiting for that answer. The shared resolver of net::dns::get_host_by_name() can wait longer than an attempt to connect may take.
    auto resolver = make_lw_shared<net::dns_resolver>(net::dns_resolver::options{.timeout = std::chrono::seconds(1)});
    auto host = co_await resolver->get_host_by_name(server.host).finally([resolver] {
        // not waited for, since it can take minutes while a TCP connection to a DNS server is pending
        (void)resolver->close().finally([resolver] {});
    });
    std::vector<socket_address> addresses;
    for (const auto& entry : host.addr_entries) {
        addresses.emplace_back(entry.addr, server.port);
    }
    if (addresses.empty()) {
        throw std::runtime_error(seastar::format("{} resolves to no address", server.host));
    }
    co_return addresses;
}

// Returns the host name with every control character, space or non-ASCII byte replaced, since it goes into the
// message header unescaped. Returns "" if it is unknown.
sstring local_hostname() {
    std::array<char, HOST_NAME_MAX + 1> name{};
    if (::gethostname(name.data(), name.size()) != 0 || name[0] == '\0') {
        return "";
    }
    sstring hostname(name.data());
    for (auto& c : hostname) {
        if (c <= ' ' || c > '~') {
            c = '_';
        }
    }
    return hostname;
}

// Returns the current time in UTC as an RFC 5424 time stamp with microseconds, valid until the next call on this shard.
std::string_view utc_time_stamp() {
    static thread_local std::chrono::sys_seconds formatted_second = std::chrono::sys_seconds::min();
    static thread_local std::array<char, 32> formatted;
    static thread_local size_t second_size = 0;
    auto now = std::chrono::floor<std::chrono::microseconds>(std::chrono::system_clock::now());
    auto second = std::chrono::floor<std::chrono::seconds>(now);
    if (second != formatted_second) {
        auto day = std::chrono::floor<std::chrono::days>(second);
        std::chrono::year_month_day date(day);
        std::chrono::hh_mm_ss time(second - day);
        second_size = fmt::format_to(formatted.data(), "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.", static_cast<int>(date.year()),
                static_cast<unsigned>(date.month()), static_cast<unsigned>(date.day()), time.hours().count(),
                time.minutes().count(), time.seconds().count()) - formatted.data();
        formatted_second = second;
    }
    auto end = fmt::format_to(formatted.data() + second_size, "{:06}Z", (now - second).count());
    return std::string_view(formatted.data(), end);
}

// Appends the record to `out` as an RFC 5424 syslog message.
void put_record(bytes_ostream& out,
                std::string_view hostname,
                socket_address node_ip,
                std::string_view category,
                std::optional<db::consistency_level> cl,
                bool error,
                std::string_view keyspace,
                std::string_view query,
                socket_address client_ip,
                std::string_view table,
                std::string_view username) {
    std::string node_address;
    if (hostname.empty()) {
        // RFC 5424 prefers the IP address to no host name.
        node_address = fmt::format("{}", node_ip.addr());
        hostname = node_address;
    }
    // version 1, and no process ID, message ID or structured data
    fmt::memory_buffer header;
    fmt::format_to(std::back_inserter(header), "<{}>1 {} {} scylla-audit - - - ", LOG_NOTICE | LOG_USER, utc_time_stamp(), hostname);
    out.write(header.data(), header.size());
    put_audit_fields(out, put_escaped, node_ip, category, cl, error, keyspace, query, client_ip, table, username);
}

}

// Holds records in the order they are written.
class syslog_record_batch {
    bytes_ostream _records;
    semaphore_units<> _units;
public:
    struct position {
        bytes_ostream::position records;
        size_t units;
    };

    position mark() const noexcept {
        return {_records.pos(), _units.count()};
    }

    // Drops everything appended after `pos`, and returns the units held since.
    void truncate(const position& pos) noexcept {
        _records.retract(pos.records);
        if (_units.count() > pos.units) {
            _units.return_units(_units.count() - pos.units);
        }
    }

    void append(std::string_view piece) {
        _records.write(piece.data(), piece.size());
    }

    void append(const bytes_ostream& record) {
        _records.append(record);
    }

    void hold(semaphore_units<> units) noexcept {
        if (_units.count() == 0) {
            _units = std::move(units);
        } else {
            _units.adopt(std::move(units));
        }
    }

    bool empty() const noexcept {
        return _records.empty();
    }

    // Moves the records into buffers of at most `max_size` bytes each, in order, which keep them alive: a sink can hold
    // a buffer after its write resolves.
    std::vector<temporary_buffer<char>> release(size_t max_size) {
        auto records = make_lw_shared<bytes_ostream>(std::move(_records));
        auto owner = make_deleter([records] {});
        std::vector<temporary_buffer<char>> buffers;
        for (bytes_view fragment : records->fragments()) {
            auto data = const_cast<char*>(reinterpret_cast<const char*>(fragment.data()));
            for (size_t offset = 0; offset < fragment.size(); offset += max_size) {
                buffers.emplace_back(data + offset, std::min(max_size, fragment.size() - offset), owner.share());
            }
        }
        return buffers;
    }
};

// Collects records into batches: while one batch is being flushed, new
// records wait for the next one.
class syslog_record_batcher : public enable_shared_from_this<syslog_record_batcher> {
public:
    using flush_func = noncopyable_function<future<>(syslog_record_batch&)>;
private:
    scheduling_group _flush_group;
    std::chrono::milliseconds _timeout;
    size_t _max_unwritten_memory;
    // Units are bytes of waiting records, and a record longer than the limit takes all of them.
    // It is declared before _pending, whose units return to it.
    semaphore _unwritten_memory;
    flush_func _flush;
    syslog_record_batch _pending;
    // It is engaged whenever _pending is not empty. It is a condition variable, so that
    // the flush loop wakes the writes itself, in its own scheduling group.
    std::optional<condition_variable> _pending_flushed;
    bool _flushing = false;
    lowres_clock::time_point _flush_started;
    future<> _flush_loop = make_ready_future<>();

    future<> flush_loop() {
        // Keeps the batcher alive until the loop ends, even when nothing else holds it.
        auto self = shared_from_this();
        _flushing = true;
        auto stop_flushing = defer([this] () noexcept { _flushing = false; });
        // Until it takes its first batch, this flush counts as started now, not when the previous one did.
        _flush_started = lowres_clock::now();
        // The loop outlives the write that starts it and serves the writes that come while it runs,
        // so it does not keep that write's scheduling group.
        auto writer_group = co_await coroutine::switch_to(_flush_group);
        // Lets the tasks already queued in the group run first, so that the records they write are sent together, not one at a time.
        // Moving from another group has already let them run.
        if (writer_group == _flush_group) {
            co_await yield();
        }
        while (!_pending.empty()) {
            auto flushed = std::exchange(_pending_flushed, std::nullopt);
            auto batch = std::exchange(_pending, {});
            _flush_started = lowres_clock::now();
            try {
                co_await _flush(batch);
                flushed->broadcast();
            } catch (...) {
                flushed->broken(std::current_exception());
            }
        }
    }
public:
    syslog_record_batcher(scheduling_group flush_group, std::chrono::milliseconds timeout, size_t max_unwritten_memory, flush_func flush)
        : _flush_group(flush_group)
        , _timeout(timeout)
        , _max_unwritten_memory(max_unwritten_memory)
        , _unwritten_memory(max_unwritten_memory)
        , _flush(std::move(flush))
    {}

    // Appends `record` between `prefix` and `suffix` to the next batch, and resolves once its batch is written.
    // Fails at the timeout or with the batch, and at once if the current flush has lasted longer than the timeout or there is no room.
    future<> write_record(std::string_view prefix, const bytes_ostream& record, std::string_view suffix) {
        auto now = lowres_clock::now();
        if (_flushing && now - _flush_started > _timeout) {
            return make_exception_future<>(audit_exception(seastar::format(
                    "RFC 5424 audit backend has not finished a write for over {}", _timeout)));
        }
        size_t size = prefix.size() + record.size() + suffix.size();
        size_t available = _unwritten_memory.available_units();
        // A record longer than the limit fits once no other record waits.
        if (available < _max_unwritten_memory && size > available) {
            return make_exception_future<>(audit_exception(seastar::format(
                    "RFC 5424 audit backend has no room for the record: {} of at most {} bytes of records are waiting to be written",
                    _max_unwritten_memory - available, _max_unwritten_memory)));
        }
        auto pending_mark = _pending.mark();
        try {
            _pending.append(prefix);
            _pending.append(record);
            _pending.append(suffix);
            _pending.hold(consume_units(_unwritten_memory, std::min(size, _max_unwritten_memory)));
            if (!_pending_flushed) {
                _pending_flushed.emplace();
            }
            auto flushed = _pending_flushed->wait(now + _timeout);
            if (!_flushing) {
                _flush_loop = flush_loop();
            }
            return flushed.handle_exception_type([timeout = _timeout] (const condition_variable_timed_out&) {
                return make_exception_future<>(audit_exception(seastar::format(
                        "RFC 5424 audit backend did not write the record within {}", timeout)));
            });
        } catch (...) {
            // drop a partly appended record
            _pending.truncate(pending_mark);
            return current_exception_as_future();
        }
    }

    // Resolves once every record written so far is flushed.
    future<> close() {
        return std::exchange(_flush_loop, make_ready_future<>());
    }
};

namespace {

struct syslog_tcp_connection {
    // the socket that made the connection, whose shutdown ends it at once, also under TLS
    seastar::socket transport;
    connected_socket socket;
    data_sink sink;
    input_stream<char> in;
    lowres_clock::time_point opened = lowres_clock::now();

    syslog_tcp_connection(seastar::socket t, connected_socket s)
        : transport(std::move(t))
        , socket(std::move(s))
        , sink(socket.output().detach())
        , in(socket.input())
    {}

    // Ends the connection at once. The kernel can still send what it has already taken.
    void shutdown() noexcept {
        try {
            transport.shutdown();
        } catch (...) {
            logger.warn("RFC 5424 audit backend failed to shut down its connection: {}", std::current_exception());
        }
        try {
            socket.shutdown_input();
        } catch (...) {
            logger.warn("RFC 5424 audit backend failed to shut down the input of its connection: {}", std::current_exception());
        }
        try {
            socket.shutdown_output();
        } catch (...) {
            logger.warn("RFC 5424 audit backend failed to shut down the output of its connection: {}", std::current_exception());
        }
    }
};

// Returns a random delay from half of `delay` to all of it, so that shards which lose
// their connections together do not all connect again together.
std::chrono::milliseconds jittered(std::chrono::milliseconds delay) {
    static thread_local std::default_random_engine engine{std::random_device{}()};
    return std::chrono::milliseconds(std::uniform_int_distribution<int64_t>(delay.count() / 2, delay.count())(engine));
}

}

// Keeps the connection of one shard to the syslog server, opened when the first batch is sent. If a connection is lost after it stayed
// open for the stable time, and no write stalled on it, the next attempt starts within 0.1 s. Otherwise it starts after a growing delay.
class syslog_tcp_stream : public enable_shared_from_this<syslog_tcp_stream> {
    static constexpr std::chrono::milliseconds max_retry_delay = std::chrono::seconds(10);
    // the most of a batch that one write to the connection hands over, so that its progress shows
    static constexpr size_t max_piece_size = 64 * 1024;

    sstring _address;
    std::optional<syslog_server> _server;
    // set when the connections use TLS
    shared_ptr<tls::certificate_credentials> _credentials;
    std::chrono::milliseconds _timeout;
    std::chrono::milliseconds _min_retry_delay;
    std::chrono::milliseconds _stable_time;
    std::chrono::milliseconds _retry_delay;
    // set while a connection is open, until its loss is recorded
    lw_shared_ptr<syslog_tcp_connection> _connection;
    // why there is no connection, once an attempt has failed or a connection was lost
    sstring _failure;
    // whether a failure was logged since the last connection that stayed open for the stable time
    bool _failure_logged = false;
    std::optional<seastar::socket> _connecting;
    abort_source _stop;
    // the attempt to connect that batches wait for: the first one, or the one that soon follows the loss of a stable connection
    std::optional<shared_promise<>> _awaited_attempt;
    std::optional<future<>> _connector;

    void abort_connecting() noexcept {
        if (!_connecting) {
            return;
        }
        try {
            _connecting->shutdown();
        } catch (...) {
            logger.warn("RFC 5424 audit backend failed to abort a connection to {}: {}", _address, std::current_exception());
        }
    }

    // Returns the text of `error`, on one line and cut at 4 KiB, since it can hold the subject of the server's certificate.
    static sstring describe(std::exception_ptr error) noexcept {
        try {
            auto text = seastar::format("{}", error);
            text.resize(std::min<size_t>(text.size(), 4096));
            std::ranges::replace_if(text, [] (char c) { return c < ' ' || c > '~'; }, '?');
            return text;
        } catch (...) {
            return "unknown error";
        }
    }

    sstring describe_connect_failure(std::exception_ptr error) const noexcept {
        try {
            return try_catch<timed_out_error>(error) ? seastar::format("no {}connection within {}", _credentials ? "TLS " : "", _timeout) : describe(error);
        } catch (...) {
            return "unknown error";
        }
    }

    // Logs the failure in _failure, unless one was logged since the last connection that stayed open for the stable time.
    void log_failure(std::string_view what) noexcept {
        if (!std::exchange(_failure_logged, true)) {
            logger.warn("RFC 5424 audit backend {} {}: {}", what, _address, _failure);
        }
    }

    // Ends `connection`, and if it is the current one, records why there is no connection. If the connection also stayed open for
    // the stable time and no write stalled on it, batches wait for the next attempt, which follows soon, unless the stream is stopping.
    void lose(const lw_shared_ptr<syslog_tcp_connection>& connection, sstring why, bool stalled = false) {
        connection->shutdown();
        if (connection != _connection) {
            return;
        }
        _connection = nullptr;
        _failure = std::move(why);
        if (_stop.abort_requested()) {
            return;
        }
        auto lived = lowres_clock::now() - connection->opened;
        // A connection that stayed open longer than the longest delay starts the delays over.
        if (lived >= max_retry_delay) {
            _retry_delay = _min_retry_delay;
        }
        // A server that closes each connection at once, or stops reading, gets new ones only after a growing delay.
        if (!stalled && lived >= _stable_time) {
            _retry_delay = _min_retry_delay;
            if (!_awaited_attempt) {
                _awaited_attempt.emplace();
            }
            // A server or proxy that closes idle connections does so routinely, and a warning follows only if connecting again fails.
            logger.debug("RFC 5424 audit backend lost its connection to {}, and connects again: {}", _address, _failure);
        } else {
            log_failure("lost its connection to");
        }
    }

    future<> connect_to(socket_address address, lowres_clock::time_point deadline) {
        _connecting.emplace(make_socket());
        auto connecting = defer([this] () noexcept { _connecting.reset(); });
        bool timed_out = false;
        // A deadline already past ends the attempt as soon as it starts.
        timer<lowres_clock> abort_timer([this, &timed_out] {
            timed_out = true;
            abort_connecting();
        });
        abort_timer.arm(deadline);
        auto stopping = _stop.subscribe([this] () noexcept {
            abort_connecting();
        });
        if (!stopping) {
            throw abort_requested_exception();
        }
        try {
            auto socket = co_await _connecting->connect(address);
            // If the server is on this host and down, a socket whose random local port is the server's port connects to itself.
            if (socket.local_address() == socket.remote_address()) {
                throw std::runtime_error("no server listens there");
            }
            socket.set_nodelay(true);
            // Little unsent data in the kernel lets a write see the progress of a slow server in time, while the data
            // in flight still grows with the connection's window.
            unsigned not_sent_low_water_mark = 128 * 1024;
            try {
                socket.set_sockopt(IPPROTO_TCP, TCP_NOTSENT_LOWAT, &not_sent_low_water_mark, sizeof(not_sent_low_water_mark));
            } catch (...) {
                logger.debug("RFC 5424 audit backend cannot limit the unsent data of its connection to {}: {}", _address, std::current_exception());
            }
            // Data left unacknowledged, or unsent behind a full receive window, for this long ends the connection, and so do three
            // probes left unanswered. It is far above the write timeout, so that the messages in the socket outlast shorter pauses of the server.
            unsigned user_timeout = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::seconds(90)).count();
            bool takes_socket_options = true;
            try {
                socket.set_sockopt(IPPROTO_TCP, TCP_USER_TIMEOUT, &user_timeout, sizeof(user_timeout));
            } catch (const std::system_error&) {
                logger.debug("RFC 5424 audit backend cannot set TCP_USER_TIMEOUT on its connection to {}: {}", _address, std::current_exception());
            } catch (...) {
                // The native network stack takes no socket options, and has no keepalive either.
                takes_socket_options = false;
            }
            if (takes_socket_options) {
                try {
                    // Probes keep an idle connection open in firewalls on the way.
                    socket.set_keepalive(true);
                    socket.set_keepalive_parameters(net::tcp_keepalive_params{std::chrono::seconds(60), std::chrono::seconds(10), 3});
                } catch (...) {
                    logger.debug("RFC 5424 audit backend cannot set keepalive on its connection to {}: {}", _address, std::current_exception());
                }
            }
            if (_credentials) {
                // RFC 6066 allows no IP address and no trailing dot in the server name. The certificate of a server at an IP address is checked below.
                auto ip = net::inet_address::parse_numerical(_server->host);
                auto server_name = ip ? std::string_view() : std::string_view(_server->host);
                if (server_name.ends_with('.')) {
                    server_name.remove_suffix(1);
                }
                socket = co_await tls::wrap_client(_credentials, std::move(socket), tls::tls_options{
                    .server_name = sstring(server_name),
                    // how long closing the connection waits for the server to answer, in whole seconds
                    .bye_timeout = std::chrono::ceil<std::chrono::seconds>(_timeout),
                });
                // Completes the handshake now, so that a failed handshake counts as a failure to connect.
                co_await tls::check_session_is_resumed(socket);
                if (ip) {
                    auto names = co_await tls::get_alt_name_information(socket, {tls::subject_alt_name_type::ipaddress});
                    if (!std::ranges::contains(names, tls::subject_alt_name::value_type(*ip), &tls::subject_alt_name::value)) {
                        throw std::runtime_error(seastar::format("the certificate of the server does not name {}", _server->host));
                    }
                }
            }
            // An abort can come after the connection is made and before this resumes. It shuts the connection down too.
            if (timed_out) {
                throw timed_out_error();
            }
            if (_stop.abort_requested()) {
                throw abort_requested_exception();
            }
            _connection = make_lw_shared<syslog_tcp_connection>(std::move(*_connecting), std::move(socket));
            _connecting.reset();
        } catch (...) {
            if (timed_out) {
                throw timed_out_error();
            }
            throw;
        }
    }

    // Tries each address of the server in turn, until one connects or the timeout passes.
    future<> connect() {
        auto deadline = lowres_clock::now() + _timeout;
        // Stopping does not wait for a lookup, which can take a while and uses nothing of this object.
        shared_future<std::vector<socket_address>> lookup(with_timeout(deadline, resolve(*_server)));
        std::vector<socket_address> addresses;
        try {
            addresses = co_await lookup.get_future(_stop);
        } catch (const timed_out_error&) {
            throw std::runtime_error(seastar::format("{} is not resolved within {}", _server->host, _timeout));
        }
        // The native network stack aborts on an IPv6 address, and a host without IPv6 cannot reach one.
        if (!engine().net().supports_ipv6()) {
            std::erase_if(addresses, [] (const socket_address& address) { return address.family() != AF_INET; });
            if (addresses.empty()) {
                throw std::runtime_error(seastar::format("{} has no IPv4 address, and the network stack supports only IPv4", _server->host));
            }
        }
        sstring failures;
        for (size_t i = 0; i < addresses.size(); ++i) {
            // an equal share of the time left, so that an address that does not answer leaves time for the next
            auto now = lowres_clock::now();
            auto left = std::max(deadline - now, lowres_clock::duration::zero());
            auto address_deadline = now + left / static_cast<int64_t>(addresses.size() - i);
            try {
                co_await connect_to(addresses[i], address_deadline);
                co_return;
            } catch (...) {
                if (addresses.size() == 1 || _stop.abort_requested()) {
                    throw;
                }
                auto error = std::current_exception();
                failures += seastar::format("{}{}: {}", failures.empty() ? "" : ", ", addresses[i],
                        try_catch<timed_out_error>(error) ? seastar::format("no {}connection in time", _credentials ? "TLS " : "") : describe(error));
                if (lowres_clock::now() >= deadline) {
                    break;
                }
            }
        }
        throw std::runtime_error(failures);
    }

    // Connects again and again until stopped, and watches each connection until it is lost.
    future<> connection_loop() {
        while (!_stop.abort_requested()) {
            try {
                co_await connect();
                if (_connection) {
                    _failure = {};
                }
            } catch (...) {
                _failure = describe_connect_failure(std::current_exception());
                if (!_stop.abort_requested()) {
                    log_failure("failed to connect to");
                }
            }
            if (auto attempt = std::exchange(_awaited_attempt, std::nullopt)) {
                attempt->set_value();
            }
            if (auto connection = _connection) {
                timer<lowres_clock> stable_timer([this] {
                    if (std::exchange(_failure_logged, false)) {
                        logger.info("RFC 5424 audit backend is connected to {}", _address);
                    }
                });
                stable_timer.arm(connection->opened + _stable_time);
                // The server sends nothing, so reading only tells when the connection is lost.
                sstring why = "the server closed the connection";
                try {
                    while (!(co_await connection->in.read()).empty()) {
                    }
                } catch (...) {
                    why = describe(std::current_exception());
                }
                stable_timer.cancel();
                lose(connection, std::move(why));
                if (_awaited_attempt) {
                    // Shards that lose their connections to a restarting server together connect again a little apart.
                    try {
                        co_await sleep_abortable(jittered(std::min(_min_retry_delay, std::chrono::milliseconds(100))), _stop);
                    } catch (const sleep_aborted&) {
                    }
                    continue;
                }
            }
            try {
                co_await sleep_abortable(jittered(_retry_delay), _stop);
            } catch (const sleep_aborted&) {
            }
            _retry_delay = std::min(_retry_delay * 2, std::max(max_retry_delay, _min_retry_delay));
        }
    }

    future<> maintain_connection() {
        auto self = shared_from_this();
        // Batches do not wait for an attempt that will not come, also if the loop ends with an error.
        auto release_waiting_batches = defer([this] () noexcept {
            if (auto attempt = std::exchange(_awaited_attempt, std::nullopt)) {
                attempt->set_value();
            }
        });
        try {
            co_await connection_loop();
        } catch (...) {
            _failure = describe(std::current_exception());
            logger.error("RFC 5424 audit backend stopped connecting to {} until the next batch: {}", _address, _failure);
        }
    }
public:
    syslog_tcp_stream(sstring address, std::chrono::milliseconds timeout, std::chrono::milliseconds retry_delay,
                      std::chrono::milliseconds stable_time)
        : _address(std::move(address))
        , _timeout(timeout)
        , _min_retry_delay(retry_delay)
        , _stable_time(stable_time)
        , _retry_delay(retry_delay)
    {}

    void start(shared_ptr<tls::certificate_credentials> credentials) {
        _server = parse_address(_address);
        _credentials = std::move(credentials);
    }

    // Ends any attempt to connect and the waits between them, and starts no new one.
    void stop_connecting() noexcept {
        _stop.request_abort();
    }

    std::chrono::milliseconds timeout() const noexcept {
        return _timeout;
    }

    // Ends any attempt to connect and the connection, without sending the records still waiting.
    void abandon() noexcept {
        stop_connecting();
        if (_connection) {
            _connection->shutdown();
        }
    }

    // Fails if the connection does not take the next piece of the batch, of at most 64 KiB, within the timeout. Without a connection,
    // waits for the first attempt to connect, or for the one that soon follows the loss of a stable connection, and otherwise fails at once.
    future<> write(syslog_record_batch& batch) {
        if (!_server) {
            co_await coroutine::return_exception(audit_exception("RFC 5424 audit backend is not started"));
        }
        if (!_connector || (_connector->available() && !_stop.abort_requested())) {
            _awaited_attempt.emplace();
            _connector = maintain_connection();
        }
        if (!_connection && _awaited_attempt) {
            co_await _awaited_attempt->get_shared_future();
        }
        auto connection = _connection;
        if (!connection) {
            auto why = _failure.empty() ? std::string_view("it is stopping") : std::string_view(_failure);
            co_await coroutine::return_exception(audit_exception(seastar::format("RFC 5424 audit backend is not connected to {}: {}", _address, why)));
        }
        bool timed_out = false;
        auto stall_reason = seastar::format("a write did not finish within {}", _timeout);
        timer<lowres_clock> abort_timer([this, &timed_out, &stall_reason, connection] {
            timed_out = true;
            // The connection ends, since a write cut short leaves part of a record on it.
            lose(connection, std::move(stall_reason), true);
        });
        std::exception_ptr error;
        auto buffers = batch.release(max_piece_size);
        size_t next = 0;
        try {
            while (next < buffers.size()) {
                std::vector<temporary_buffer<char>> piece;
                size_t piece_size = 0;
                while (next < buffers.size() && (piece.empty() || piece_size + buffers[next].size() <= max_piece_size)) {
                    piece_size += buffers[next].size();
                    piece.push_back(std::move(buffers[next++]));
                }
                abort_timer.rearm(lowres_clock::now() + _timeout);
                auto put = co_await coroutine::as_future(connection->sink.put(std::move(piece)));
                if (put.failed()) {
                    error = put.get_exception();
                    break;
                }
                if (timed_out) {
                    break;
                }
            }
        } catch (...) {
            error = std::current_exception();
        }
        abort_timer.cancel();
        // A batch handed over in full counts as sent, also if the timer fired while its last write was resuming.
        if (next == buffers.size() && !error) {
            co_return;
        }
        // Part of a record can be on the connection, so it ends even if the lines below throw.
        connection->shutdown();
        auto failure = timed_out ? seastar::format("a write did not finish within {}", _timeout) : describe(error);
        lose(connection, failure, timed_out);
        co_await coroutine::return_exception(audit_exception(seastar::format("RFC 5424 audit backend failed to send records to {}: {}", _address, failure)));
    }

    // Closes the connection after the records sent so far.
    future<> close() {
        stop_connecting();
        if (auto connection = _connection) {
            try {
                co_await connection->sink.close();
            } catch (...) {
                logger.warn("RFC 5424 audit backend failed to close its connection to {}: {}", _address, std::current_exception());
            }
            // A TLS connection ends once the server answers the alert that closes it, or after the timeout.
            if (!_credentials) {
                connection->shutdown();
            }
        }
        if (_connector) {
            try {
                co_await std::exchange(*_connector, make_ready_future<>());
            } catch (...) {
                logger.error("RFC 5424 audit backend stopped connecting to {} after an error: {}", _address, std::current_exception());
            }
        }
    }
};

audit_rfc5424_storage_helper::audit_rfc5424_storage_helper(sstring address, scheduling_group flush_group,
                                                                 std::chrono::milliseconds write_timeout, size_t max_unwritten_memory,
                                                                 std::chrono::milliseconds retry_delay, std::chrono::milliseconds stable_time)
    : _hostname(local_hostname())
    , _stream(seastar::make_shared<syslog_tcp_stream>(std::move(address), write_timeout, retry_delay, stable_time))
    , _batcher(seastar::make_shared<syslog_record_batcher>(flush_group, write_timeout, max_unwritten_memory, [stream = _stream] (syslog_record_batch& batch) {
        return stream->write(batch);
    }))
{}

audit_rfc5424_storage_helper::~audit_rfc5424_storage_helper() {
    // Ends the connection loop also when stop() was not called.
    _stream->abandon();
    if (!_reload_gate->is_closed()) {
        // A reload that fires later does nothing. One in progress keeps the gate alive, so the future can be dropped.
        (void)_reload_gate->close();
    }
}

void audit_rfc5424_storage_helper::check_address(std::string_view address) {
    parse_address(address);
}

future<> audit_rfc5424_storage_helper::check_encryption_options(const std::unordered_map<sstring, sstring>& options) {
    auto invalid = [] (std::string_view reason) {
        return audit_exception(seastar::format("Bad configuration: invalid 'audit_rfc5424_encryption_options': {}", reason));
    };
    for (const auto& [name, value] : options) {
        if (name != "enabled" && name != "truststore" && name != "certificate" && name != "keyfile" && name != "priority_string") {
            throw invalid(seastar::format("unknown option '{}'", name));
        }
    }
    auto enabled = options.find("enabled");
    if (enabled != options.end() && strcasecmp(enabled->second.c_str(), "true") != 0 && strcasecmp(enabled->second.c_str(), "false") != 0) {
        throw invalid(seastar::format("'enabled' is \"{}\", but it must be true or false", enabled->second));
    }
    if (enabled == options.end() && !options.empty()) {
        throw invalid("'enabled' must be set together with the other options");
    }
    if (!tls_enabled(options)) {
        co_return;
    }
    if (options.contains("certificate") != options.contains("keyfile")) {
        throw invalid("'certificate' and 'keyfile' must be set together");
    }
    auto priority_string = options.find("priority_string");
    if (priority_string != options.end()) {
        try {
            tls::certificate_credentials().set_priority_string(priority_string->second);
        } catch (...) {
            throw invalid(seastar::format("'priority_string' is invalid: {}", std::current_exception()));
        }
    }
    for (auto name : {"truststore", "certificate", "keyfile"}) {
        auto file = options.find(name);
        if (file == options.end()) {
            continue;
        }
        std::error_code error;
        try {
            if (!co_await file_accessible(file->second, access_flags::read)) {
                error = std::make_error_code(std::errc::permission_denied);
            }
        } catch (const std::system_error& e) {
            error = e.code();
        }
        if (error) {
            throw invalid(seastar::format("cannot read the {} \"{}\": {}", name, file->second, error.message()));
        }
    }
}

future<> audit_rfc5424_storage_helper::check_config(const db::config& cfg) {
    check_address(cfg.audit_rfc5424_address());
    auto options = cfg.audit_rfc5424_encryption_options();
    co_await check_encryption_options(options);
    if (!tls_enabled(options)) {
        co_return;
    }
    try {
        auto builder = co_await make_builder(options);
        // fails on a malformed certificate or key, or on a key that does not match the certificate
        builder.build_certificate_credentials();
    } catch (...) {
        throw load_error(std::current_exception());
    }
}

future<> audit_rfc5424_storage_helper::pass_reloaded_credentials(lw_shared_ptr<gate> reload_gate, invoke_on_others_type invoke_on_others,
        const tls::credentials_builder& builder, std::unordered_set<sstring> files, std::exception_ptr ep) {
    // A reload can fire while the helpers stop, and stop() waits for one that has started.
    if (reload_gate->is_closed()) {
        co_return;
    }
    auto holder = reload_gate->hold();
    if (ep) {
        // After a failed load, Seastar calls this from a timer, so this branch must not suspend.
        logger.warn("RFC 5424 audit backend failed to reload {}, and may keep the certificates loaded before: {}", files, ep);
        co_return;
    }
    if (invoke_on_others) {
        co_await invoke_on_others([&builder] (audit_rfc5424_storage_helper& helper) {
            if (!helper._credentials) {
                on_internal_error(logger, "RFC 5424 audit backend reloaded certificates for a shard that has none");
            }
            builder.rebuild(*helper._credentials);
        });
    }
    logger.info("RFC 5424 audit backend reloaded {}", files);
}

void audit_rfc5424_storage_helper::set_invoke_on_others(invoke_on_others_type invoke_on_others) {
    _invoke_on_others = std::move(invoke_on_others);
}

future<> audit_rfc5424_storage_helper::load_credentials(const db::config& cfg) {
    auto options = cfg.audit_rfc5424_encryption_options();
    co_await check_encryption_options(options);
    if (!tls_enabled(options)) {
        co_return;
    }
    try {
        auto builder = co_await make_builder(options);
        if (_invoke_on_others) {
            co_await _invoke_on_others([&builder] (audit_rfc5424_storage_helper& helper) {
                helper._credentials = builder.build_certificate_credentials();
            });
        }
        // Watching starts once all shards have credentials, so that each reload reaches every shard.
        _credentials = co_await builder.build_reloadable_certificate_credentials([reload_gate = _reload_gate, invoke_on_others = _invoke_on_others]
                (const tls::credentials_builder& builder, const std::unordered_set<sstring>& files, std::exception_ptr ep) {
            return pass_reloaded_credentials(reload_gate, invoke_on_others, builder, files, std::move(ep));
        });
    } catch (...) {
        throw load_error(std::current_exception());
    }
}

future<> audit_rfc5424_storage_helper::start(const db::config& cfg) {
    if (!_invoke_on_others) {
        co_await load_credentials(cfg);
    } else if (tls_enabled(cfg.audit_rfc5424_encryption_options()) && !_credentials) {
        on_internal_error(logger, "RFC 5424 audit backend started before load_credentials() on shard 0");
    }
    _octet_counting = bool(_credentials);
    _stream->start(_credentials);
    if (this_shard_id() == 0) {
        logger.info("RFC 5424 audit backend sends messages to {} ({})", cfg.audit_rfc5424_address(), _credentials ? "encrypted" : "unencrypted");
    }
}

future<> audit_rfc5424_storage_helper::stop_reloading() {
    if (!_reload_gate->is_closed()) {
        co_await _reload_gate->close();
    }
}

future<> audit_rfc5424_storage_helper::send_record() {
    // A long record would otherwise keep its memory until the next one.
    auto clear_record = defer([this] () noexcept { _record.clear(); });
    // The chunk that clear() keeps for the next records grows to fit this one, unless the record is larger than the largest chunk.
    if (_record.size() <= bytes_ostream::max_chunk_size()) {
        try {
            _record.linearize();
        } catch (...) {
            return current_exception_as_future();
        }
    }
    if (!_octet_counting) {
        return _batcher->write_record({}, _record, "\n");
    }
    std::array<char, 24> length;
    auto end = fmt::format_to(length.data(), "{} ", _record.size());
    return _batcher->write_record(std::string_view(length.data(), end), _record, {});
}

future<> audit_rfc5424_storage_helper::stop() {
    co_await stop_reloading();
    // The records still waiting are sent only if there is a connection, so that stopping does not wait for one.
    _stream->stop_connecting();
    // Sending them gets one write timeout in all, after which the rest fail.
    timer<lowres_clock> drain_deadline([stream = _stream] {
        stream->abandon();
    });
    drain_deadline.arm(lowres_clock::now() + _stream->timeout());
    co_await _batcher->close();
    drain_deadline.cancel();
    co_await _stream->close();
}

future<> audit_rfc5424_storage_helper::write(audit_sink_set sinks,
                                                const audit_info* audit_info,
                                                socket_address node_ip,
                                                socket_address client_ip,
                                                std::optional<db::consistency_level> cl,
                                                const sstring& username,
                                                bool error) {
    if (!sinks.contains(audit_sink::rfc5424)) {
        return make_ready_future<>();
    }
    try {
        _record.clear();
        put_record(_record, _hostname, node_ip, audit_info->category_string(), cl, error, audit_info->keyspace(),
                   audit_info->query(), client_ip, audit_info->table(), username);
    } catch (...) {
        return current_exception_as_future();
    }
    return send_record();
}

future<> audit_rfc5424_storage_helper::write_login(audit_sink_set sinks,
                                                      const sstring& username,
                                                      socket_address node_ip,
                                                      socket_address client_ip,
                                                      bool error) {
    if (!sinks.contains(audit_sink::rfc5424)) {
        return make_ready_future<>();
    }
    try {
        _record.clear();
        put_record(_record, _hostname, node_ip, "AUTH", std::nullopt, error, "", "", client_ip, "", username);
    } catch (...) {
        return current_exception_as_future();
    }
    return send_record();
}

}
