/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "audit/audit_tcp_storage_helper.hh"

#include <algorithm>
#include <array>
#include <cctype>
#include <charconv>
#include <climits>
#include <concepts>
#include <limits>
#include <random>
#include <ranges>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <unistd.h>

#include <seastar/core/abort_source.hh>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/iostream.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/timer.hh>
#include <seastar/core/with_timeout.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/coroutine/exception.hh>
#include <seastar/coroutine/switch_to.hh>
#include <seastar/net/api.hh>
#include <seastar/net/dns.hh>
#include <seastar/net/inet_address.hh>
#include <seastar/util/defer.hh>

#include "audit/syslog_message.hh"
#include "utils/exceptions.hh"
#include "utils/utf8.hh"

namespace audit {

namespace {

// Passes `value` to `put` in pieces, as valid UTF-8 with quotes, backslashes and
// control characters escaped, so the record stays on one line.
void put_escaped(std::invocable<std::string_view> auto&& put, std::string_view value) {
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

// Returns whether `host` is an IPv4 address, or a host name of dot-separated labels of letters, digits,
// '-' and '_', none starting or ending with '-', and not all of them made of digits only.
bool is_host_name_or_ipv4(std::string_view host) {
    if (auto ip = net::inet_address::parse_numerical(sstring(host))) {
        return ip->in_family() == net::inet_address::family::INET;
    }
    if (host.ends_with('.')) {
        host.remove_suffix(1);
    }
    bool all_digits = true;
    for (auto range : std::views::split(host, '.')) {
        std::string_view label(range.begin(), range.end());
        auto label_char = [] (char c) {
            return std::isalnum(static_cast<unsigned char>(c)) || c == '-' || c == '_';
        };
        if (label.empty() || label.front() == '-' || label.back() == '-' || !std::ranges::all_of(label, label_char)) {
            return false;
        }
        all_digits = all_digits && std::ranges::all_of(label, [] (char c) { return std::isdigit(static_cast<unsigned char>(c)); });
    }
    return !all_digits;
}

// Parses "<host>:<port>", where an IPv6 address is in brackets.
syslog_server parse_tcp_address(std::string_view address) {
    if (address.empty()) {
        throw audit_exception("Bad configuration: 'audit' includes tcp, but 'audit_tcp_address' is not set");
    }
    auto invalid = [address] (std::string_view reason) {
        return audit_exception(seastar::format("Bad configuration: invalid 'audit_tcp_address' \"{}\": {}", address, reason));
    };
    if (address.contains("://")) {
        throw invalid("expected <host>:<port>, without a scheme");
    }
    auto rest = address;
    std::string_view host;
    std::string_view port;
    if (rest.starts_with('[')) {
        auto end = rest.find(']');
        if (end == std::string_view::npos || rest.substr(end + 1, 1) != ":") {
            throw invalid("expected [<IPv6 address>]:<port>");
        }
        host = rest.substr(1, end - 1);
        port = rest.substr(end + 2);
        if (host.contains('%')) {
            throw invalid("the host must not name a zone");
        }
        auto ip = net::inet_address::parse_numerical(sstring(host));
        if (!ip || ip->in_family() != net::inet_address::family::INET6) {
            throw invalid("expected [<IPv6 address>]:<port>");
        }
    } else {
        auto colon = rest.rfind(':');
        if (colon == std::string_view::npos) {
            throw invalid("the port is missing");
        }
        host = rest.substr(0, colon);
        port = rest.substr(colon + 1);
        if (host.contains(':')) {
            throw invalid("an IPv6 address must be in brackets");
        }
        if (host.contains('%')) {
            throw invalid("the host must not name a zone");
        }
        if (!host.empty() && !is_host_name_or_ipv4(host)) {
            throw invalid("the host must be a host name or an IP address");
        }
    }
    if (host.empty()) {
        throw invalid("the host is missing");
    }
    unsigned value = 0;
    auto [end, ec] = std::from_chars(port.data(), port.data() + port.size(), value);
    if (port.empty() || ec != std::errc() || end != port.data() + port.size() || value == 0 || value > 65535) {
        throw invalid("the port must be a number from 1 to 65535");
    }
    return {sstring(host), static_cast<uint16_t>(value)};
}

future<std::vector<socket_address>> resolve(syslog_server server) {
    if (auto ip = net::inet_address::parse_numerical(server.host)) {
        co_return std::vector<socket_address>{socket_address(*ip, server.port)};
    }
    auto host = co_await net::dns::get_host_by_name(server.host);
    std::vector<socket_address> addresses;
    for (const auto& entry : host.addr_entries) {
        addresses.emplace_back(entry.addr, server.port);
    }
    if (addresses.empty()) {
        throw std::runtime_error(seastar::format("{} resolves to no address", server.host));
    }
    co_return addresses;
}

// Returns the host name without its domain, as RFC 3164 wants, and with every control character, space or
// non-ASCII byte replaced, since it goes into the message header unescaped. Returns "" if it is unknown.
sstring local_hostname() {
    std::array<char, HOST_NAME_MAX + 1> name{};
    if (::gethostname(name.data(), name.size()) != 0 || name[0] == '\0') {
        return "";
    }
    sstring hostname(name.data());
    if (!net::inet_address::parse_numerical(hostname)) {
        hostname = hostname.substr(0, hostname.find('.'));
    }
    for (auto& c : hostname) {
        if (c <= ' ' || c > '~') {
            c = '_';
        }
    }
    return hostname;
}

// Passes the record to `put` in pieces, as an RFC 3164 syslog message ending with a line break.
void put_record(std::invocable<std::string_view> auto&& put,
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
        // RFC 3164 takes the IP address when the host name is unknown.
        node_address = fmt::format("{}", node_ip.addr());
        hostname = node_address;
    }
    put_syslog_message(put, [&put] (std::string_view field) { put_escaped(put, field); }, hostname, node_ip, category, cl, error,
                       keyspace, query, client_ip, table, username);
    put("\n");
}

// Satisfied by a callable that passes the pieces of one record to the function it is given.
template <typename Build>
concept record_builder = std::invocable<Build&, void (*)(std::string_view)>;

}

// Holds records in the order they are written, copied into chunks the batch owns.
class syslog_record_batch {
    static constexpr size_t min_chunk_size = 1024;
    static constexpr size_t max_chunk_size = 64 * 1024;

    std::vector<temporary_buffer<char>> _chunks;
    size_t _chunk_free = 0;
    semaphore_units<> _units;
public:
    struct position {
        size_t chunks;
        size_t chunk_free;
        size_t units;
    };

    position mark() const noexcept {
        return {_chunks.size(), _chunk_free, _units.count()};
    }

    // Drops everything appended after `pos`, and returns the units held since.
    void truncate(const position& pos) noexcept {
        _chunks.erase(_chunks.begin() + pos.chunks, _chunks.end());
        _chunk_free = pos.chunk_free;
        if (_units.count() > pos.units) {
            _units.return_units(_units.count() - pos.units);
        }
    }

    void append(std::string_view piece) {
        while (!piece.empty()) {
            if (_chunk_free == 0) {
                auto size = std::min(max_chunk_size, min_chunk_size << std::min<size_t>(_chunks.size(), 6));
                _chunks.emplace_back(size);
                _chunk_free = size;
            }
            auto& chunk = _chunks.back();
            auto n = std::min(_chunk_free, piece.size());
            std::copy_n(piece.data(), n, chunk.get_write() + chunk.size() - _chunk_free);
            _chunk_free -= n;
            piece.remove_prefix(n);
        }
    }

    void hold(semaphore_units<> units) noexcept {
        if (_units.count() == 0) {
            _units = std::move(units);
        } else {
            _units.adopt(std::move(units));
        }
    }

    bool empty() const noexcept {
        return _chunks.empty();
    }

    // Returns buffers that share the records with the batch, in order.
    std::vector<temporary_buffer<char>> share() {
        std::vector<temporary_buffer<char>> buffers;
        buffers.reserve(_chunks.size());
        for (auto& chunk : _chunks) {
            auto size = &chunk == &_chunks.back() ? chunk.size() - _chunk_free : chunk.size();
            buffers.push_back(chunk.share(0, size));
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
        co_await coroutine::switch_to(_flush_group);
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

    // Appends the pieces that `build` passes to its argument as one record, and resolves once its batch is written.
    // Fails at the timeout or with the batch, and at once if the current flush is that old or there is no room.
    future<> write_record(record_builder auto&& build) {
        auto now = lowres_clock::now();
        if (_flushing && now - _flush_started > _timeout) {
            return make_exception_future<>(audit_exception(seastar::format(
                    "TCP audit backend has not finished a write for over {}", _timeout)));
        }
        auto pending_mark = _pending.mark();
        try {
            size_t available = _unwritten_memory.available_units();
            // A record longer than the limit fits once no other record waits.
            size_t room = available == _max_unwritten_memory ? std::numeric_limits<size_t>::max() : available;
            size_t size = 0;
            build([this, &size, available, room] (std::string_view piece) {
                size += piece.size();
                if (size > room) {
                    throw audit_exception(seastar::format(
                            "TCP audit backend has no room for the record: {} of at most {} bytes of records are waiting to be written",
                            _max_unwritten_memory - available, _max_unwritten_memory));
                }
                _pending.append(piece);
            });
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
                        "TCP audit backend did not write the record within {}", timeout)));
            });
        } catch (...) {
            // drop a rejected or partly built record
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
    connected_socket socket;
    data_sink sink;
    input_stream<char> in;
    lowres_clock::time_point opened = lowres_clock::now();

    explicit syslog_tcp_connection(connected_socket s)
        : socket(std::move(s))
        , sink(socket.output().detach())
        , in(socket.input())
    {}

    void shutdown() noexcept {
        try {
            socket.shutdown_input();
        } catch (...) {
            logger.warn("TCP audit backend failed to shut down the input of its connection: {}", std::current_exception());
        }
        try {
            socket.shutdown_output();
        } catch (...) {
            logger.warn("TCP audit backend failed to shut down the output of its connection: {}", std::current_exception());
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

// Keeps the connection of one shard to the syslog server, opened when the first batch is sent. After a connection that stayed open for
// the stable time, with no write stalling on it, is lost, the next attempt starts within 0.1 s, and otherwise after a growing delay.
class syslog_tcp_stream : public enable_shared_from_this<syslog_tcp_stream> {
    static constexpr std::chrono::milliseconds max_retry_delay = std::chrono::seconds(10);
    // the most of a batch that one write to the connection hands over, so that its progress shows
    static constexpr size_t max_piece_size = 64 * 1024;

    sstring _address;
    std::optional<syslog_server> _server;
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
    // engaged while batches wait for an attempt to connect: the first one, and the one that lose() asks for
    std::optional<shared_promise<>> _awaited_attempt;
    std::optional<future<>> _connector;

    void abort_connecting() noexcept {
        if (!_connecting) {
            return;
        }
        try {
            _connecting->shutdown();
        } catch (...) {
            logger.warn("TCP audit backend failed to abort a connection to {}: {}", _address, std::current_exception());
        }
    }

    static sstring describe(std::exception_ptr error) noexcept {
        try {
            return seastar::format("{}", error);
        } catch (...) {
            return "unknown error";
        }
    }

    sstring describe_connect_failure(std::exception_ptr error) const noexcept {
        try {
            return try_catch<timed_out_error>(error) ? seastar::format("no connection within {}", _timeout) : describe(error);
        } catch (...) {
            return "unknown error";
        }
    }

    // Logs the failure in _failure, unless one was logged since the last connection that stayed open for the stable time.
    void log_failure(std::string_view what) noexcept {
        if (!std::exchange(_failure_logged, true)) {
            logger.warn("TCP audit backend {} {}: {}", what, _address, _failure);
        }
    }

    // Ends `connection`, and if it is the current one, records why there is no connection. If it also stayed open for
    // the stable time, no write stalled on it and it is not stopping, batches wait for the next attempt, which follows soon.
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
            logger.debug("TCP audit backend lost its connection to {}, and connects again: {}", _address, _failure);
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
            // An abort can come after the connection is made and before this resumes. It shuts the connection down too.
            if (timed_out) {
                throw timed_out_error();
            }
            if (_stop.abort_requested()) {
                throw abort_requested_exception();
            }
            socket.set_nodelay(true);
            // Little unsent data in the kernel lets a write see the progress of a slow server in time, while the data
            // in flight still grows with the connection's window.
            unsigned not_sent_low_water_mark = 128 * 1024;
            try {
                socket.set_sockopt(IPPROTO_TCP, TCP_NOTSENT_LOWAT, &not_sent_low_water_mark, sizeof(not_sent_low_water_mark));
            } catch (...) {
                logger.debug("TCP audit backend cannot limit the unsent data of its connection to {}: {}", _address, std::current_exception());
            }
            // Sent data that stays unacknowledged or unread for this long ends the connection, and so do three probes left
            // unanswered. It is far above the write timeout, so that the messages in the socket outlast shorter pauses of the server.
            unsigned user_timeout = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::seconds(90)).count();
            bool takes_socket_options = true;
            try {
                socket.set_sockopt(IPPROTO_TCP, TCP_USER_TIMEOUT, &user_timeout, sizeof(user_timeout));
            } catch (const std::system_error&) {
                logger.debug("TCP audit backend cannot set TCP_USER_TIMEOUT on its connection to {}: {}", _address, std::current_exception());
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
                    logger.debug("TCP audit backend cannot set keepalive on its connection to {}: {}", _address, std::current_exception());
                }
            }
            _connection = make_lw_shared<syslog_tcp_connection>(std::move(socket));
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
        // Stopping does not wait for a lookup, which cannot be aborted.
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
        for (size_t i = 0; i < addresses.size(); ++i) {
            // an equal share of the time left, so that an address that does not answer leaves time for the next
            auto now = lowres_clock::now();
            auto left = std::max(deadline - now, lowres_clock::duration::zero());
            auto address_deadline = now + left / static_cast<int64_t>(addresses.size() - i);
            try {
                co_await connect_to(addresses[i], address_deadline);
                co_return;
            } catch (...) {
                if (i + 1 == addresses.size() || lowres_clock::now() >= deadline || _stop.abort_requested()) {
                    throw;
                }
            }
        }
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
                        logger.info("TCP audit backend connected to {} again", _address);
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
            logger.error("TCP audit backend stopped connecting to {} until the next batch: {}", _address, _failure);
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

    void start() {
        _server = parse_tcp_address(_address);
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

    // Fails if the connection does not take the next piece of the batch, of at most 64 KiB, within the timeout.
    // Without a connection, waits for an attempt that batches wait for, and otherwise fails at once.
    future<> write(syslog_record_batch& batch) {
        if (!_server) {
            co_await coroutine::return_exception(audit_exception("TCP audit backend is not started"));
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
            co_await coroutine::return_exception(audit_exception(seastar::format("TCP audit backend is not connected to {}: {}", _address, why)));
        }
        bool timed_out = false;
        auto no_progress = seastar::format("the write made no progress within {}", _timeout);
        timer<lowres_clock> abort_timer([this, &timed_out, &no_progress, connection] {
            timed_out = true;
            // The connection ends, since a write cut short leaves part of a record on it.
            lose(connection, std::move(no_progress), true);
        });
        std::exception_ptr error;
        auto buffers = batch.share();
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
        auto failure = timed_out ? seastar::format("the write made no progress within {}", _timeout) : describe(error);
        lose(connection, failure, timed_out);
        co_await coroutine::return_exception(audit_exception(seastar::format("TCP audit backend failed to send records to {}: {}", _address, failure)));
    }

    // Closes the connection after the records sent so far.
    future<> close() {
        stop_connecting();
        if (auto connection = _connection) {
            try {
                co_await connection->sink.close();
            } catch (...) {
                logger.warn("TCP audit backend failed to close its connection to {}: {}", _address, std::current_exception());
            }
            connection->shutdown();
        }
        if (_connector) {
            try {
                co_await std::exchange(*_connector, make_ready_future<>());
            } catch (...) {
                logger.error("TCP audit backend stopped connecting to {} after an error: {}", _address, std::current_exception());
            }
        }
    }
};

audit_tcp_storage_helper::audit_tcp_storage_helper(sstring address, scheduling_group flush_group,
                                                                 std::chrono::milliseconds write_timeout, size_t max_unwritten_memory,
                                                                 std::chrono::milliseconds retry_delay, std::chrono::milliseconds stable_time)
    : _hostname(local_hostname())
    , _stream(seastar::make_shared<syslog_tcp_stream>(std::move(address), write_timeout, retry_delay, stable_time))
    , _batcher(seastar::make_shared<syslog_record_batcher>(flush_group, write_timeout, max_unwritten_memory, [stream = _stream] (syslog_record_batch& batch) {
        return stream->write(batch);
    }))
{}

audit_tcp_storage_helper::~audit_tcp_storage_helper() {
    // Ends the connection loop also when stop() was not called.
    _stream->abandon();
}

void audit_tcp_storage_helper::check_address(std::string_view address) {
    parse_tcp_address(address);
}

future<> audit_tcp_storage_helper::start(const db::config&) {
    _stream->start();
    co_return;
}

future<> audit_tcp_storage_helper::stop() {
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

future<> audit_tcp_storage_helper::write(audit_sink_set sinks,
                                                const audit_info* audit_info,
                                                socket_address node_ip,
                                                socket_address client_ip,
                                                std::optional<db::consistency_level> cl,
                                                const sstring& username,
                                                bool error) {
    if (!sinks.contains(audit_sink::tcp)) {
        return make_ready_future<>();
    }
    return _batcher->write_record([&] (auto&& put) {
        put_record(put, _hostname, node_ip, audit_info->category_string(), cl, error, audit_info->keyspace(),
                   audit_info->query(), client_ip, audit_info->table(), username);
    });
}

future<> audit_tcp_storage_helper::write_login(audit_sink_set sinks,
                                                      const sstring& username,
                                                      socket_address node_ip,
                                                      socket_address client_ip,
                                                      bool error) {
    if (!sinks.contains(audit_sink::tcp)) {
        return make_ready_future<>();
    }
    return _batcher->write_record([&] (auto&& put) {
        put_record(put, _hostname, node_ip, "AUTH", std::nullopt, error, "", "", client_ip, "", username);
    });
}

}
