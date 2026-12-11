/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <boost/test/unit_test.hpp>
#include <climits>
#include <fstream>
#include <regex>
#include <unistd.h>

#include <fmt/chrono.h>

#undef SEASTAR_TESTING_MAIN
#include <seastar/core/condition-variable.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/metrics_api.hh>
#include <seastar/core/posix.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/when_all.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/coroutine/parallel_for_each.hh>
#include <seastar/net/api.hh>
#include <seastar/net/dns.hh>
#include <seastar/net/tls.hh>
#include <seastar/testing/thread_test_case.hh>
#include <seastar/util/defer.hh>

#include "audit/audit_rfc5424_storage_helper.hh"
#include "db/config.hh"
#include "test/lib/eventually.hh"
#include "test/lib/exception_utils.hh"
#include "test/lib/proc_utils.hh"
#include "test/lib/tmpdir.hh"

BOOST_AUTO_TEST_SUITE(audit_rfc5424_test)

namespace {

using helper_type = audit::audit_rfc5424_storage_helper;

const socket_address test_addr(ipv4_addr("127.0.0.1", 9042));
constexpr std::chrono::milliseconds default_timeout = std::chrono::seconds(5);
constexpr size_t default_max_unwritten_memory = 4 * 1024 * 1024;

audit::audit_sink_set test_sinks() {
    audit::audit_sink_set sinks;
    sinks.set(audit::audit_sink::rfc5424);
    return sinks;
}

// Holds one connection to the test server, and the messages it has sent so far.
struct test_connection {
    connected_socket socket;
    input_stream<char> in;
    // whether the connection uses TLS, where each message is preceded by its length instead of followed by a line break
    bool tls;
    // the subject of the client's certificate, once a TLS handshake has taken one
    std::optional<sstring> client_subject;
    std::vector<std::string> lines;
    std::string unterminated;
    bool closed = false;

    test_connection(connected_socket s, bool tls)
        : socket(std::move(s))
        , in(socket.input())
        , tls(tls)
    {}
};

listen_options test_listen_options() {
    listen_options options;
    // Every connection is accepted here, whichever shard opens it.
    options.set_fixed_cpu(this_shard_id());
    return options;
}

// Runs a syslog server on this shard, which collects the messages of each connection.
class test_server {
    server_socket _listener;
    shared_ptr<tls::server_credentials> _credentials;
    std::vector<std::unique_ptr<test_connection>> _connections;
    shared_promise<> _reading;
    std::chrono::milliseconds _read_pause{0};
    condition_variable _changed;
    gate _gate;
    future<> _accepting = make_ready_future<>();

    future<> accept_loop() {
        while (true) {
            accept_result accepted;
            try {
                accepted = co_await _listener.accept();
            } catch (...) {
                co_return;
            }
            auto socket = std::move(accepted.connection);
            if (_credentials) {
                socket = co_await tls::wrap_server(_credentials, std::move(socket));
            }
            auto& connection = *_connections.emplace_back(std::make_unique<test_connection>(std::move(socket), bool(_credentials)));
            _changed.broadcast();
            (void)with_gate(_gate, [this, &connection] {
                return read_loop(connection);
            });
        }
    }

    future<> read_loop(test_connection& connection) {
        try {
            if (connection.tls) {
                // The handshake does not wait for the server to start reading.
                if (auto dn = co_await tls::get_dn_information(connection.socket)) {
                    connection.client_subject = dn->subject;
                }
            }
            co_await _reading.get_shared_future();
            while (auto buf = co_await connection.in.read()) {
                auto searched = connection.unterminated.size();
                connection.unterminated.append(buf.get(), buf.size());
                size_t start = 0;
                if (connection.tls) {
                    // Each message is "<length> <message>", as RFC 5425 frames it.
                    for (auto space = connection.unterminated.find(' '); space != std::string::npos;
                            space = connection.unterminated.find(' ', start)) {
                        auto length = std::stoul(connection.unterminated.substr(start, space - start));
                        if (connection.unterminated.size() - space - 1 < length) {
                            break;
                        }
                        connection.lines.emplace_back(connection.unterminated, space + 1, length);
                        start = space + 1 + length;
                    }
                } else {
                    for (auto end = connection.unterminated.find('\n', searched); end != std::string::npos;
                            end = connection.unterminated.find('\n', start)) {
                        connection.lines.emplace_back(connection.unterminated, start, end - start);
                        start = end + 1;
                    }
                }
                connection.unterminated.erase(0, start);
                _changed.broadcast();
                if (_read_pause.count() > 0) {
                    co_await seastar::sleep(_read_pause);
                }
            }
        } catch (...) {
        }
        // Like a syslog server, this one closes a TLS connection once the client has closed it or the handshake failed.
        if (connection.tls) {
            connection.socket.shutdown_output();
        }
        connection.closed = true;
        _changed.broadcast();
    }
public:
    // Unless `reading`, the server reads nothing until start_reading(). With `credentials`, it takes TLS connections.
    explicit test_server(bool reading = true, listen_options options = test_listen_options(),
                         socket_address address = socket_address(ipv4_addr("127.0.0.1", 0)),
                         shared_ptr<tls::server_credentials> credentials = {})
        : _listener(seastar::listen(address, options))
        , _credentials(std::move(credentials))
    {
        if (reading) {
            _reading.set_value();
        }
        _accepting = accept_loop();
    }

    uint16_t port() const {
        return _listener.local_address().port();
    }

    sstring address() const {
        return seastar::format("127.0.0.1:{}", port());
    }

    void start_reading() {
        _reading.set_value();
    }

    // Once reading starts, the server pauses for `pause` after each read.
    void read_slowly(std::chrono::milliseconds pause) {
        _read_pause = pause;
    }

    const std::vector<std::unique_ptr<test_connection>>& connections() const {
        return _connections;
    }

    size_t line_count() const {
        size_t count = 0;
        for (const auto& connection : _connections) {
            count += connection->lines.size();
        }
        return count;
    }

    future<> wait_until(noncopyable_function<bool()> condition) {
        return _changed.wait(std::chrono::minutes(1), std::move(condition));
    }

    future<> wait_for_lines(size_t count) {
        return wait_until([this, count] { return line_count() >= count; });
    }

    // The server closes the connections it has accepted.
    void close_connections() {
        for (auto& connection : _connections) {
            connection->socket.shutdown_output();
            connection->socket.shutdown_input();
        }
    }

    future<> stop() {
        _listener.abort_accept();
        co_await std::exchange(_accepting, make_ready_future<>());
        if (!_reading.available()) {
            _reading.set_value();
        }
        close_connections();
        co_await _gate.close();
    }
};

struct running_server : test_server {
    using test_server::test_server;

    ~running_server() {
        stop().get();
    }
};

// Listens with a full accept queue, so that a connection attempt waits
// until it is given up.
struct unresponsive_server {
    server_socket listener;
    connected_socket queued;

    static listen_options options() {
        auto options = test_listen_options();
        options.listen_backlog = 0;
        return options;
    }

    unresponsive_server()
        : listener(seastar::listen(socket_address(ipv4_addr("127.0.0.1", 0)), options()))
        , queued(seastar::connect(listener.local_address()).get())
    {}

    sstring address() const {
        return seastar::format("127.0.0.1:{}", listener.local_address().port());
    }
};

// Returns the size of a record that a server which does not read cannot take: the socket
// buffers of both ends together hold less. Returns nothing if that takes too much memory.
std::optional<size_t> stalling_record_size() {
    std::ifstream tcp_wmem("/proc/sys/net/ipv4/tcp_wmem");
    size_t min, initial, max;
    tcp_wmem >> min >> initial >> max;
    BOOST_REQUIRE(tcp_wmem);
    auto size = 2 * max + 1024 * 1024;
    if (size > 64 * 1024 * 1024) {
        return std::nullopt;
    }
    return size;
}

// Returns a server that reads nothing until start_reading(), with a small receive buffer, and that takes TLS connections with `credentials`.
running_server stalled_server(shared_ptr<tls::server_credentials> credentials = {}) {
    auto options = test_listen_options();
    options.so_rcvbuf = 4096;
    return running_server(false, options, socket_address(ipv4_addr("127.0.0.1", 0)), std::move(credentials));
}

// Holds a CA and the certificates it signed: one for a server on localhost, 127.0.0.1 and ::1, and one for a client.
struct test_certificates {
    tmpdir dir;
    sstring ca = path("ca.pem");
    sstring server = path("server.pem");
    sstring server_key = path("server.key");
    sstring client = path("client.pem");
    sstring client_key = path("client.key");

    sstring path(std::string_view name) const {
        return (dir.path() / name).native();
    }

    static void run_openssl(std::vector<std::string> args) {
        auto openssl = tests::proc::find_file_in_path("openssl");
        args.insert(args.begin(), openssl.string());
        auto process = tests::proc::process_fixture::create(openssl, args, {}, {},
                tests::proc::process_fixture::create_copy_handler(std::cerr)).get();
        auto status = process.wait().get();
        auto exited = std::get_if<tests::proc::process_fixture::wait_exited>(&status);
        BOOST_REQUIRE(exited && exited->exit_code == 0);
    }

    // Makes a certificate signed by the CA, or by itself if `subject` is the CA's.
    void make_certificate(std::string subject, std::vector<std::string> extensions, const sstring& certificate, const sstring& key) {
        std::vector<std::string> args{"req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
                "-days", "1", "-subj", subject, "-keyout", key, "-out", certificate};
        for (auto& extension : extensions) {
            args.insert(args.end(), {"-addext", extension});
        }
        if (certificate != ca) {
            args.insert(args.end(), {"-addext", "basicConstraints=critical,CA:FALSE", "-CA", ca, "-CAkey", path("ca.key")});
        }
        run_openssl(std::move(args));
    }

    test_certificates() {
        make_certificate("/CN=audit test CA", {}, ca, path("ca.key"));
        make_certificate("/CN=localhost", {"subjectAltName=DNS:localhost,IP:127.0.0.1,IP:::1"}, server, server_key);
        make_certificate("/CN=audit test client", {}, client, client_key);
    }

    // Returns credentials of a server that presents the server certificate, and that
    // requires a certificate the CA signed from each client if `require_client_certificate`.
    shared_ptr<tls::server_credentials> server_credentials(bool require_client_certificate = false) const {
        tls::credentials_builder builder;
        builder.set_x509_key_file(server, server_key, tls::x509_crt_format::PEM).get();
        builder.set_x509_trust_file(ca, tls::x509_crt_format::PEM).get();
        if (require_client_certificate) {
            builder.set_client_auth(tls::client_auth::REQUIRE);
        }
        return builder.build_server_credentials();
    }
};

const char* test_resource_ca = "test/resource/certs/cacert.pem";
// a certificate for CN=scylla, with no subject alternative names, signed by test_resource_ca, and its key
const char* test_resource_certificate = "test/resource/certs/scylla.pem";

// Makes the connections of `cfg` use TLS with `options`.
void enable_tls(db::config& cfg, std::unordered_map<sstring, sstring> options) {
    options.emplace("enabled", "true");
    cfg.audit_rfc5424_encryption_options.set(std::move(options));
}

running_server tls_server(shared_ptr<tls::server_credentials> credentials, bool reading = true, listen_options options = test_listen_options(),
                          socket_address address = socket_address(ipv4_addr("127.0.0.1", 0))) {
    return running_server(reading, options, address, std::move(credentials));
}

// Every tenth query is longer than the largest chunk of a batch.
sstring test_query(unsigned shard, int i) {
    size_t length = i % 10 == 0 ? 100 * 1024 : (i % 3) * 3000;
    return seastar::format("{}:{}:{}", shard, i, sstring(length, char('a' + i % 26)));
}

sstring test_record(std::string_view query) {
    return seastar::format(R"(scylla-audit - - - node="{}", category="DML", cl="ONE", error="false", keyspace="ks", query="{}", client_ip="{}", table="t", username="user")",
            test_addr, query, test_addr);
}

sstring test_record(unsigned shard, int i) {
    return test_record(test_query(shard, i));
}

std::string expected_hostname() {
    std::array<char, HOST_NAME_MAX + 1> name{};
    BOOST_REQUIRE_EQUAL(::gethostname(name.data(), name.size()), 0);
    std::string hostname(name.data());
    // The helper replaces the bytes that the message header cannot carry unescaped.
    for (auto& c : hostname) {
        if (c <= ' ' || c > '~') {
            c = '_';
        }
    }
    return hostname;
}

future<> write_query(helper_type& helper, sstring query) {
    audit::audit_info info(audit::statement_category::DML, "ks", "t", false);
    info.set_query_string(query);
    co_await helper.write(test_sinks(), &info, test_addr, test_addr, db::consistency_level::ONE, "user", false);
}

future<> write_test_record(helper_type& helper, int i) {
    return write_query(helper, test_query(this_shard_id(), i));
}

future<> write_test_records(helper_type& helper, int count) {
    co_await coroutine::parallel_for_each(std::views::iota(0, count), [&helper] (int i) {
        return write_test_record(helper, i);
    });
}

// Writes record `i` again until a write succeeds, which must be within 30 seconds.
void write_until_taken(helper_type& helper, int i) {
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
    while (true) {
        try {
            write_test_record(helper, i).get();
            return;
        } catch (const audit::audit_exception&) {
            BOOST_REQUIRE(std::chrono::steady_clock::now() < deadline);
            seastar::sleep(std::chrono::milliseconds(10)).get();
        }
    }
}

// Writes with `write` until it fails with "is not connected to", and returns when that write started. Until the flush
// of an earlier record ends, a write can instead fail because that flush is late or holds the memory.
std::chrono::steady_clock::time_point write_until_not_connected(std::function<future<> ()> write) {
    std::chrono::steady_clock::time_point started;
    BOOST_REQUIRE(eventually_true([&] {
        started = std::chrono::steady_clock::now();
        sstring error;
        try {
            write().get();
        } catch (const audit::audit_exception& e) {
            error = e.what();
        }
        auto failed_with = [&error] (std::string_view part) { return std::string_view(error).contains(part); };
        BOOST_REQUIRE_MESSAGE(failed_with("is not connected to") || failed_with("has not finished a write") || failed_with("has no room for the record"),
                "the write ended with: " << (error.empty() ? sstring("success") : error));
        return failed_with("is not connected to");
    }));
    return started;
}

// Returns the shard and the number of the record of test_query() on `line`.
std::pair<unsigned, int> test_record_id(const std::string& line) {
    auto shard_pos = line.find(R"(query=")") + 7;
    auto record_pos = line.find(':', shard_pos) + 1;
    auto shard = std::stoul(line.substr(shard_pos, record_pos - shard_pos - 1));
    auto record = std::stoi(line.substr(record_pos, line.find(':', record_pos) - record_pos));
    return {shard, record};
}

// Matches the error of a write that the timeout ended: the record's own wait or the
// flush it waited for, whichever came first.
auto timed_out(std::chrono::milliseconds timeout) {
    return exception_predicate::message_matches(seastar::format(".*(did not write the record within|made no progress within|no connection within) {}.*", timeout));
}

// Holds the writes of one shard that are not finished yet, with the records they write.
struct unfinished_writes {
    std::vector<std::unique_ptr<audit::audit_info>> infos;
    std::vector<future<>> writes;

    future<> stop() {
        return make_ready_future<>();
    }
};

struct fill_result {
    int taken;
    sstring error;
    // how many of the taken writes had finished when the call returned
    int finished;
};

sstring memory_test_query(unsigned shard, int i, size_t length) {
    return seastar::format("{}:{:03}:{}", shard, i, sstring(length, 'a'));
}

// Writes records of memory_test_query() until one fails at once, and returns
// how many were taken before it and its error.
fill_result write_until_rejected(helper_type& helper, unfinished_writes& unfinished, size_t length) {
    constexpr int max_records = 100;
    for (int i = 0; i < max_records; ++i) {
        auto& info = *unfinished.infos.emplace_back(std::make_unique<audit::audit_info>(audit::statement_category::DML, "ks", "t", false));
        info.set_query_string(memory_test_query(this_shard_id(), i, length));
        auto write = helper.write(test_sinks(), &info, test_addr, test_addr, db::consistency_level::ONE, "user", false);
        if (write.failed()) {
            return {i, seastar::format("{}", write.get_exception()), int(std::ranges::count_if(unfinished.writes, &future<>::available))};
        }
        unfinished.writes.push_back(std::move(write));
    }
    return {max_records, "", int(std::ranges::count_if(unfinished.writes, &future<>::available))};
}

// Returns whether this host can listen on `address`, which it cannot for ::1 with IPv6 turned off,
// or on a port that something else listens on.
bool can_listen_on(const socket_address& address) {
    try {
        seastar::listen(address);
        return true;
    } catch (...) {
        return false;
    }
}

bool can_listen_on(const net::inet_address& address) {
    return can_listen_on(socket_address(address, 0));
}

// Returns the number of tasks that `group` has run on this shard.
uint64_t tasks_processed(scheduling_group group) {
    for (const auto& [labels, metric] : seastar::metrics::impl::get_value_map().at("scheduler_tasks_processed")) {
        if (metric->get_id().labels().at("group").value() == group.name()) {
            return (*metric)().ui();
        }
    }
    throw std::runtime_error(fmt::format("no scheduler metrics of {}", group.name()));
}

// Starts writing `query` from `group`, and returns the write once the record waits for its flush.
future<> start_write_in(scheduling_group group, helper_type& helper, sstring query) {
    auto before = tasks_processed(group);
    auto write = with_scheduling_group(group, [&helper, query = std::move(query)] {
        return write_query(helper, query);
    });
    BOOST_REQUIRE(eventually_true([group, before] {
        return tasks_processed(group) > before;
    }));
    return write;
}

}

namespace {

void require_records_of_each_shard_in_order(test_server& server, const db::config& cfg) {
    sharded<helper_type> helpers;
    helpers.start(server.address(), default_scheduling_group()).get();
    auto stop_helpers = defer([&helpers] noexcept {
        helpers.stop().get();
    });
    helpers.invoke_on_all([&cfg] (helper_type& helper) {
        return helper.start(cfg);
    }).get();

    constexpr int records_per_shard = 100;
    helpers.invoke_on_all([] (helper_type& helper) {
        return write_test_records(helper, records_per_shard);
    }).get();
    server.wait_for_lines(this_smp_shard_count() * records_per_shard).get();

    BOOST_REQUIRE_EQUAL(server.connections().size(), this_smp_shard_count());
    std::set<unsigned> shards;
    for (const auto& connection : server.connections()) {
        BOOST_REQUIRE_EQUAL(connection->lines.size(), size_t(records_per_shard));
        auto shard = test_record_id(connection->lines.front()).first;
        BOOST_REQUIRE(shards.insert(shard).second);
        for (int i = 0; i < records_per_shard; ++i) {
            const auto& line = connection->lines[i];
            BOOST_REQUIRE_EQUAL(test_record_id(line).first, shard);
            BOOST_REQUIRE_EQUAL(test_record_id(line).second, i);
            BOOST_REQUIRE(line.ends_with(test_record(shard, i)));
        }
    }
}

}

// Each shard sends its records on a connection of its own, whole and in the
// order they were written, also when they are longer than a chunk of a batch.
SEASTAR_THREAD_TEST_CASE(test_sends_records_of_each_shard_in_order) {
    running_server server;
    require_records_of_each_shard_in_order(server, db::config());
}

// A record or a login whose sinks do not include rfc5424 is not sent.
SEASTAR_THREAD_TEST_CASE(test_skips_records_of_other_sinks) {
    running_server server;
    helper_type helper(server.address(), default_scheduling_group());
    helper.start(db::config()).get();
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });

    audit::audit_sink_set other_sinks;
    other_sinks.set(audit::audit_sink::table);
    other_sinks.set(audit::audit_sink::syslog);
    audit::audit_info info(audit::statement_category::DML, "ks", "t", false);
    info.set_query_string(sstring("not sent"));
    helper.write(other_sinks, &info, test_addr, test_addr, db::consistency_level::ONE, "user", false).get();
    helper.write_login(other_sinks, "user", test_addr, test_addr, false).get();
    // Records reach the server in the order they are written, so the first line would be one of those above.
    write_test_record(helper, 1).get();
    server.wait_for_lines(1).get();
    BOOST_REQUIRE(server.connections().at(0)->lines.at(0).ends_with(test_record(0, 1)));
}

// Over TLS, each record is preceded by its length instead of followed by a line break.
SEASTAR_THREAD_TEST_CASE(test_sends_records_over_tls) {
    test_certificates certificates;
    auto server = tls_server(certificates.server_credentials());
    db::config cfg;
    enable_tls(cfg, {{"truststore", certificates.ca}});
    require_records_of_each_shard_in_order(server, cfg);
    for (const auto& connection : server.connections()) {
        BOOST_REQUIRE(!connection->client_subject);
    }
}

// The certificate of the server must match the host of the address, whether a name or an IP address.
SEASTAR_THREAD_TEST_CASE(test_verifies_server_by_name_or_ip_address) {
    test_certificates certificates;
    db::config cfg;
    enable_tls(cfg, {{"truststore", certificates.ca}});
    std::vector<std::pair<net::inet_address, sstring>> hosts{{net::inet_address("127.0.0.1"), "localhost"},
                                                             {net::inet_address("127.0.0.1"), "127.0.0.1"}};
    if (can_listen_on(net::inet_address("::1"))) {
        hosts.emplace_back(net::inet_address("::1"), "[::1]");
    }
    for (const auto& [listen_address, host] : hosts) {
        BOOST_TEST_INFO(host);
        auto server = tls_server(certificates.server_credentials(), true, test_listen_options(), socket_address(listen_address, 0));
        helper_type helper(seastar::format("{}:{}", host, server.port()), default_scheduling_group());
        helper.start(cfg).get();
        auto stop_helper = defer([&helper] noexcept {
            helper.stop().get();
        });
        write_test_record(helper, 1).get();
        server.wait_for_lines(1).get();
    }

    // A certificate that the truststore did not sign, or that names another host, is not accepted.
    tls::credentials_builder other_host;
    other_host.set_x509_key_file(test_resource_certificate, test_resource_certificate, tls::x509_crt_format::PEM).get();
    std::vector<std::pair<shared_ptr<tls::server_credentials>, std::string>> rejected{
            {certificates.server_credentials(), "The certificate is NOT trusted"},
            {other_host.build_server_credentials(), "the certificate of the server does not name 127.0.0.1"}};
    for (auto& [credentials, error] : rejected) {
        BOOST_TEST_INFO(error);
        auto server = tls_server(credentials);
        db::config rejecting_cfg;
        enable_tls(rejecting_cfg, {{"truststore", test_resource_ca}});
        helper_type helper(server.address(), default_scheduling_group());
        helper.start(rejecting_cfg).get();
        auto stop_helper = defer([&helper] noexcept {
            helper.stop().get();
        });
        BOOST_REQUIRE_EXCEPTION(write_test_record(helper, 1).get(), audit::audit_exception, exception_predicate::message_contains(error));
        BOOST_REQUIRE_EQUAL(server.line_count(), 0u);
    }
}

// With a certificate and its key, the node presents them to a server that requires a client certificate.
SEASTAR_THREAD_TEST_CASE(test_presents_client_certificate) {
    test_certificates certificates;
    auto server = tls_server(certificates.server_credentials(true));
    db::config cfg;
    enable_tls(cfg, {{"truststore", certificates.ca}, {"certificate", certificates.client}, {"keyfile", certificates.client_key}});
    helper_type helper(server.address(), default_scheduling_group());
    helper.start(cfg).get();
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });

    write_test_record(helper, 1).get();
    server.wait_for_lines(1).get();
    BOOST_REQUIRE_EQUAL(server.connections().at(0)->client_subject.value_or(""), "CN=audit test client");
}

// A server that requires a client certificate gets no record from a node without one. Under TLS 1.3
// the node learns that only after the handshake, so it can lose records it has handed to the connection.
SEASTAR_THREAD_TEST_CASE(test_server_requiring_client_certificate_gets_no_record_without_one) {
    test_certificates certificates;
    auto server = tls_server(certificates.server_credentials(true));
    db::config cfg;
    enable_tls(cfg, {{"truststore", certificates.ca}});
    // A delay before connecting again would outlast the test.
    helper_type helper(server.address(), default_scheduling_group(), default_timeout, default_max_unwritten_memory, std::chrono::minutes(1));
    helper.start(cfg).get();
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });

    // A record can be handed to the connection before the server rejects it.
    BOOST_REQUIRE(eventually_true([&helper] {
        try {
            write_test_record(helper, 1).get();
        } catch (const audit::audit_exception& e) {
            return std::string_view(e.what()).contains("is not connected to");
        }
        return false;
    }));
    server.wait_until([&server] {
        return !server.connections().empty() && server.connections().front()->closed;
    }).get();
    BOOST_REQUIRE_EQUAL(server.line_count(), 0u);
}

// Each line is an RFC 5424 message: priority user.notice, version 1, the time in UTC with microseconds, the host name,
// the application name, and no process ID, message ID or structured data.
SEASTAR_THREAD_TEST_CASE(test_record_format) {
    running_server server;
    helper_type helper(server.address(), default_scheduling_group());
    helper.start(db::config()).get();
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });

    auto utc_now = [] {
        return fmt::format("{:%Y-%m-%dT%H:%M:%S}Z", std::chrono::floor<std::chrono::microseconds>(std::chrono::system_clock::now()));
    };
    auto before = utc_now();
    write_query(helper, "q").get();
    helper.write_login(test_sinks(), "user", test_addr, test_addr, false).get();
    auto after = utc_now();
    server.wait_for_lines(2).get();

    const std::regex header_start(R"(<13>1 (\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}Z) )");
    auto after_time_stamp = [&] (const std::string& line) {
        std::smatch match;
        BOOST_REQUIRE(std::regex_search(line, match, header_start, std::regex_constants::match_continuous));
        // Time stamps in the same format sort in the order of their times.
        BOOST_REQUIRE_LE(before, match.str(1));
        BOOST_REQUIRE_LE(match.str(1), after);
        return line.substr(match.length());
    };
    auto hostname = expected_hostname();
    const auto& lines = server.connections().at(0)->lines;
    BOOST_REQUIRE_EQUAL(after_time_stamp(lines.at(0)), hostname + R"( scylla-audit - - - node="127.0.0.1:9042", category="DML", cl="ONE", error="false", )"
            R"(keyspace="ks", query="q", client_ip="127.0.0.1:9042", table="t", username="user")");
    BOOST_REQUIRE_EQUAL(after_time_stamp(lines.at(1)), hostname + R"( scylla-audit - - - node="127.0.0.1:9042", category="AUTH", cl="", error="false", )"
            R"(keyspace="", query="", client_ip="127.0.0.1:9042", table="", username="user")");
}

SEASTAR_THREAD_TEST_CASE(test_escapes_fields) {
    running_server server;
    helper_type helper(server.address(), default_scheduling_group());
    helper.start(db::config()).get();
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });

    audit::audit_info info(audit::statement_category::DML, "k\ns", "t\"", false);
    info.set_query_string(std::string_view("a\"b\\c\nd\re\tf\x1bg\x7fh\xc2\x9bi\xc2\x85j\xc2\xa0k\x9bl\xc2"));
    helper.write(test_sinks(), &info, test_addr, test_addr, db::consistency_level::ONE, "us\"er\n", false).get();
    helper.write_login(test_sinks(), "x\ny", test_addr, test_addr, true).get();
    server.wait_for_lines(2).get();

    const auto& lines = server.connections().at(0)->lines;
    BOOST_REQUIRE(lines.at(0).ends_with(R"(keyspace="k\ns", query="a\"b\\c\nd\re\tf\x1bg\x7fh\u009bi\u0085j)" "\xc2\xa0"
            R"(k\x9bl\xc2", client_ip="127.0.0.1:9042", table="t\"", username="us\"er\n")"));
    BOOST_REQUIRE(lines.at(1).ends_with(R"(category="AUTH", cl="", error="true", keyspace="", query="", client_ip="127.0.0.1:9042", table="", username="x\ny")"));
}

// A byte that does not belong to well-formed UTF-8 is escaped alone, and the
// decoding resumes right after it.
SEASTAR_THREAD_TEST_CASE(test_escapes_invalid_utf8) {
    running_server server;
    helper_type helper(server.address(), default_scheduling_group());
    helper.start(db::config()).get();
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });

    // sequences cut short by ASCII, overlong forms, a surrogate and a code point
    // past U+10FFFF, then well-formed 3- and 4-byte sequences
    write_query(helper, sstring(std::string_view("\xc2" "A|\xe2\x82" "A|\xf0\x9f\x98" "A|\xc0\x80|\xe0\x80\x80|\xf0\x80\x80\x80|"
            "\xed\xa0\x80|\xf4\x90\x80\x80|\xe2\x82\xac|\xf0\x9f\x98\x80"))).get();
    server.wait_for_lines(1).get();

    BOOST_REQUIRE(server.connections().at(0)->lines.at(0).ends_with(R"(query="\xc2A|\xe2\x82A|\xf0\x9f\x98A|\xc0\x80|\xe0\x80\x80|\xf0\x80\x80\x80|)"
            R"(\xed\xa0\x80|\xf4\x90\x80\x80|)" "\xe2\x82\xac|\xf0\x9f\x98\x80"
            R"(", client_ip="127.0.0.1:9042", table="t", username="user")"));
}

// A failed login is audited with a username that nothing has validated as
// UTF-8, and escaping a long one must not take quadratic time.
SEASTAR_THREAD_TEST_CASE(test_escapes_long_invalid_field) {
    running_server server;
    helper_type helper(server.address(), default_scheduling_group(), std::chrono::minutes(1));
    helper.start(db::config()).get();
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });

    constexpr size_t length = 1024 * 1024;
    auto started = std::chrono::steady_clock::now();
    helper.write_login(test_sinks(), sstring(length, '\xff'), test_addr, test_addr, true).get();
    BOOST_REQUIRE_LT(std::chrono::steady_clock::now() - started, std::chrono::seconds(20));
    server.wait_for_lines(1).get();

    std::string escaped;
    for (size_t i = 0; i < length; ++i) {
        escaped += "\\xff";
    }
    BOOST_REQUIRE(server.connections().at(0)->lines.at(0).ends_with(seastar::format(R"(username="{}")", escaped)));
}

namespace {

// Stopping sends the records still waiting and then closes the connection, over TLS if `certificates` are given.
void require_records_sent_on_stop(std::string_view test_name, const test_certificates* certificates) {
    auto record_size = stalling_record_size();
    if (!record_size) {
        std::cerr << "Cannot run test " << test_name << " with TCP buffers this large" << std::endl;
        return;
    }
    auto server = stalled_server(certificates ? certificates->server_credentials() : nullptr);
    db::config cfg;
    if (certificates) {
        enable_tls(cfg, {{"truststore", certificates->ca}});
    }
    constexpr auto timeout = std::chrono::seconds(30);
    helper_type helper(server.address(), default_scheduling_group(), timeout, *record_size + default_max_unwritten_memory);
    helper.start(cfg).get();
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });
    // Stopping sends the waiting records only on an open connection, and this record fits in the kernel's buffers.
    write_test_record(helper, 1).get();
    // Until the server reads, this record holds up the flush, so the records after it are still waiting.
    auto stalling = write_query(helper, sstring(*record_size, 'a'));
    auto writes = write_test_records(helper, 10);
    server.start_reading();
    stop_helper.cancel();
    auto stop_started = std::chrono::steady_clock::now();
    helper.stop().get();
    // Closing a TLS connection waits for the server's answer, not for the timeout.
    BOOST_REQUIRE_LT(std::chrono::steady_clock::now() - stop_started, timeout / 2);
    stalling.get();
    writes.get();

    server.wait_until([&server] {
        return server.connections().front()->closed;
    }).get();
    BOOST_REQUIRE_EQUAL(server.connections().size(), 1u);
    BOOST_REQUIRE_EQUAL(server.connections().front()->lines.size(), 12u);
}

}

SEASTAR_THREAD_TEST_CASE(test_closes_connection_on_stop) {
    require_records_sent_on_stop(get_name(), nullptr);
}

SEASTAR_THREAD_TEST_CASE(test_closes_tls_connection_on_stop) {
    test_certificates certificates;
    require_records_sent_on_stop(get_name(), &certificates);
}

// After the server closes a connection that stayed open for the stable time, the helper
// opens a new one at once, and the next record waits for it.
SEASTAR_THREAD_TEST_CASE(test_reconnects_at_once_after_server_closes) {
    running_server server;
    // Any connection is stable, and a delay before connecting again would outlast the test.
    helper_type helper(server.address(), default_scheduling_group(), default_timeout, default_max_unwritten_memory,
            std::chrono::minutes(10), std::chrono::milliseconds(0));
    helper.start(db::config()).get();
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });

    write_test_record(helper, 1).get();
    server.wait_for_lines(1).get();
    server.close_connections();
    server.wait_until([&server] {
        return server.connections().size() == 2;
    }).get();
    write_test_record(helper, 2).get();
    server.wait_for_lines(2).get();

    BOOST_REQUIRE_EQUAL(server.connections().size(), 2u);
    BOOST_REQUIRE(server.connections().at(1)->lines.at(0).ends_with(test_record(this_shard_id(), 2)));
}

// A server that closes each connection as soon as it accepts it gets a new one after a
// delay, which grows with each attempt, also while records keep coming.
SEASTAR_THREAD_TEST_CASE(test_backs_off_reconnecting) {
    constexpr auto retry_delay = std::chrono::milliseconds(100);
    auto listener = seastar::listen(socket_address(ipv4_addr("127.0.0.1", 0)), test_listen_options());
    std::vector<std::chrono::steady_clock::time_point> accepted;
    condition_variable accepted_changed;
    // a named lambda, since the coroutine refers to its captures until it ends
    auto accept_loop = [&listener, &accepted, &accepted_changed] () -> future<> {
        while (true) {
            accept_result connection;
            try {
                connection = co_await listener.accept();
            } catch (...) {
                co_return;
            }
            accepted.push_back(std::chrono::steady_clock::now());
            accepted_changed.broadcast();
            connection.connection.shutdown_output();
            connection.connection.shutdown_input();
        }
    };
    auto accepting = accept_loop();
    auto stop_accepting = defer([&] noexcept {
        listener.abort_accept();
        accepting.get();
    });
    // No connection lives long enough to count as stable, also if the test stalls while one is open.
    helper_type helper(seastar::format("127.0.0.1:{}", listener.local_address().port()), default_scheduling_group(),
            default_timeout, default_max_unwritten_memory, retry_delay, std::chrono::minutes(2));
    helper.start(db::config()).get();
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });

    bool writing = true;
    // a named lambda, since the coroutine refers to its captures until it ends
    auto write_loop = [&helper, &writing] () -> future<> {
        int i = 0;
        while (writing) {
            // Records fail while there is no connection, and those taken by a closed one are lost.
            co_await write_test_record(helper, i++).handle_exception([] (std::exception_ptr) {});
            co_await seastar::sleep(std::chrono::milliseconds(5));
        }
    };
    auto writes = write_loop();
    auto stop_writes = defer([&writing, &writes] noexcept {
        writing = false;
        writes.get();
    });
    accepted_changed.wait(std::chrono::minutes(1), [&accepted] {
        return accepted.size() >= 5;
    }).get();
    // The helper waits 100-200 ms before the third accept and 400-800 ms before the fifth. A pause
    // of the test only makes a gap longer, and the margin covers seeing one accept late.
    BOOST_REQUIRE_GE(accepted[2] - accepted[1], retry_delay / 2);
    BOOST_REQUIRE_GE(accepted[4] - accepted[3], 4 * retry_delay - retry_delay / 2);
}

// The writes after the helper fails to connect again say why there is no connection.
SEASTAR_THREAD_TEST_CASE(test_reports_why_reconnecting_failed) {
    auto listener = seastar::listen(socket_address(ipv4_addr("127.0.0.1", 0)), test_listen_options());
    bool connection_accepted = false;
    // a named lambda, since the coroutine refers to its captures until it ends
    auto reset_one = [&listener, &connection_accepted] () -> future<> {
        auto accepted = co_await listener.accept();
        connection_accepted = true;
        auto in = accepted.connection.input();
        // A record without its newline fails the test instead of hanging it.
        timer<lowres_clock> give_up([&accepted] {
            accepted.connection.shutdown_input();
        });
        give_up.arm(lowres_clock::now() + std::chrono::minutes(1));
        // The whole record arrives before the reset, so that its write succeeds.
        auto buf = co_await in.read();
        while (!buf.empty() && !std::ranges::contains(buf, '\n')) {
            buf = co_await in.read();
        }
        BOOST_REQUIRE(!buf.empty());
        // The helper finds nothing to connect to once the connection is reset.
        listener = server_socket();
        // Closing a socket that lingers for no time resets the connection.
        ::linger no_linger{1, 0};
        accepted.connection.set_sockopt(SOL_SOCKET, SO_LINGER, &no_linger, sizeof(no_linger));
    };
    std::optional<future<>> resetting = reset_one();
    // If the test fails early, the coroutine ends before the listener and its captures do.
    auto join_resetting = defer([&] noexcept {
        if (resetting) {
            if (!connection_accepted) {
                listener.abort_accept();
            }
            resetting->handle_exception([] (std::exception_ptr) {}).get();
        }
    });
    // The helper tries to connect again as soon as it sees the reset.
    helper_type helper(seastar::format("127.0.0.1:{}", listener.local_address().port()), default_scheduling_group(),
            default_timeout, default_max_unwritten_memory, std::chrono::minutes(1), std::chrono::milliseconds(0));
    helper.start(db::config()).get();
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });

    write_test_record(helper, 1).get();
    std::exchange(resetting, std::nullopt)->get();
    // Writes before the helper sees the reset fail on the reset connection itself.
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
    while (true) {
        try {
            write_test_record(helper, 2).get();
        } catch (const audit::audit_exception& e) {
            if (std::regex_search(e.what(), std::regex("is not connected to .*Connection refused"))) {
                break;
            }
        }
        BOOST_REQUIRE(std::chrono::steady_clock::now() < deadline);
        seastar::sleep(std::chrono::milliseconds(10)).get();
    }
}

// While the server is down, writes fail, and once it is up again, the helper
// connects by itself.
SEASTAR_THREAD_TEST_CASE(test_reconnects_after_failure) {
    auto options = test_listen_options();
    options.reuse_address = true;
    // A socket bound but not listening refuses connections, and keeps the port until the server takes it.
    std::optional<file_desc> reserved = file_desc::socket(AF_INET, SOCK_STREAM);
    int reuse = 1;
    reserved->setsockopt(SOL_SOCKET, SO_REUSEADDR, reuse);
    auto loopback = socket_address(ipv4_addr("127.0.0.1", 0));
    reserved->bind(loopback.as_posix_sockaddr(), loopback.length());
    uint16_t port = reserved->get_address().port();
    auto address = seastar::format("127.0.0.1:{}", port);
    helper_type helper(address, default_scheduling_group());
    helper.start(db::config()).get();
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });

    BOOST_REQUIRE_EXCEPTION(write_test_record(helper, 1).get(), audit::audit_exception,
            exception_predicate::message_contains(seastar::format("is not connected to {}", address)));
    BOOST_REQUIRE_EXCEPTION(write_test_record(helper, 2).get(), audit::audit_exception,
            exception_predicate::message_contains(seastar::format("is not connected to {}", address)));

    reserved.reset();
    running_server server(true, options, socket_address(ipv4_addr("127.0.0.1", port)));
    server.wait_until([&server] {
        return !server.connections().empty();
    }).get();
    // The server accepts the connection before the helper sees it established.
    write_until_taken(helper, 3);
    server.wait_for_lines(1).get();
    BOOST_REQUIRE(server.connections().at(0)->lines.at(0).ends_with(test_record(this_shard_id(), 3)));
}

// A connection attempt that gets no answer is given up after the timeout. Later writes
// fail at once, also while the next attempt is in progress, and stopping does not wait.
SEASTAR_THREAD_TEST_CASE(test_gives_up_on_unresponsive_server) {
    constexpr auto timeout = std::chrono::milliseconds(500);
    unresponsive_server server;
    // The next attempt starts right after the failed one.
    helper_type helper(server.address(), default_scheduling_group(), timeout, default_max_unwritten_memory, std::chrono::milliseconds(1));
    helper.start(db::config()).get();
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });

    auto started = std::chrono::steady_clock::now();
    BOOST_REQUIRE_EXCEPTION(write_test_record(helper, 1).get(), audit::audit_exception, timed_out(timeout));
    // The timeout is measured with a coarser clock.
    BOOST_REQUIRE_GE(std::chrono::steady_clock::now() - started, timeout / 2);

    started = write_until_not_connected([&helper] { return write_test_record(helper, 2); });
    stop_helper.cancel();
    helper.stop().get();
    BOOST_REQUIRE_LT(std::chrono::steady_clock::now() - started, timeout / 2);
}

// A server that never answers the TLS handshake, such as one that expects plain TCP, is given up after the timeout.
SEASTAR_THREAD_TEST_CASE(test_gives_up_on_server_without_tls) {
    constexpr auto timeout = std::chrono::milliseconds(500);
    test_certificates certificates;
    running_server server;
    db::config cfg;
    enable_tls(cfg, {{"truststore", certificates.ca}});
    // A delay before connecting again would outlast the test.
    helper_type helper(server.address(), default_scheduling_group(), timeout, default_max_unwritten_memory, std::chrono::minutes(1));
    helper.start(cfg).get();
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });

    BOOST_REQUIRE_EXCEPTION(write_test_record(helper, 1).get(), audit::audit_exception, timed_out(timeout));
    // The attempt has ended, so writes no longer wait for it.
    write_until_not_connected([&helper] { return write_test_record(helper, 2); });
}

// Stopping sends the records still waiting for one write timeout at most.
SEASTAR_THREAD_TEST_CASE(test_stops_within_timeout_while_sending) {
    constexpr auto timeout = std::chrono::milliseconds(500);
    auto record_size = stalling_record_size();
    if (!record_size) {
        std::cerr << "Cannot run test " << get_name() << " with TCP buffers this large" << std::endl;
        return;
    }
    // The server takes the record piece by piece, but needs far longer than the timeout for all of it.
    auto server = stalled_server();
    server.read_slowly(std::chrono::milliseconds(5));
    server.start_reading();
    helper_type helper(server.address(), default_scheduling_group(), timeout);
    helper.start(db::config()).get();
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });

    auto write = write_query(helper, sstring(*record_size, 'a'));
    server.wait_until([&server] {
        return !server.connections().empty() && !server.connections().front()->unterminated.empty();
    }).get();
    auto started = std::chrono::steady_clock::now();
    stop_helper.cancel();
    helper.stop().get();
    BOOST_REQUIRE_LT(std::chrono::steady_clock::now() - started, timeout * 4);
    BOOST_REQUIRE_THROW(write.get(), audit::audit_exception);
    BOOST_REQUIRE(server.connections().front()->lines.empty());
}

// Stopping does not wait for an attempt to connect that a record waits for.
SEASTAR_THREAD_TEST_CASE(test_stops_without_waiting_for_connection) {
    unresponsive_server server;
    helper_type helper(server.address(), default_scheduling_group());
    helper.start(db::config()).get();

    // The flush of the record waits for the first attempt, which waits for the full timeout.
    auto write = write_test_record(helper, 1);
    auto started = std::chrono::steady_clock::now();
    helper.stop().get();
    BOOST_REQUIRE_LT(std::chrono::steady_clock::now() - started, default_timeout / 5);
    BOOST_REQUIRE_EXCEPTION(write.get(), audit::audit_exception, exception_predicate::message_contains("is not connected to"));
}

namespace {

// A write to a server that does not read is given up after the timeout, the next write fails
// at once, and stopping does not wait. Over TLS if `certificates` are given.
void require_stalled_reader_given_up(std::string_view test_name, const test_certificates* certificates) {
    constexpr auto timeout = std::chrono::milliseconds(500);
    auto record_size = stalling_record_size();
    if (!record_size) {
        std::cerr << "Cannot run test " << test_name << " with TCP buffers this large" << std::endl;
        return;
    }
    auto server = stalled_server(certificates ? certificates->server_credentials() : nullptr);
    db::config cfg;
    if (certificates) {
        enable_tls(cfg, {{"truststore", certificates->ca}});
    }
    // Even a stable connection that a write stalled on is not opened again at once, and the delay outlasts the test.
    helper_type helper(server.address(), default_scheduling_group(), timeout, default_max_unwritten_memory, std::chrono::minutes(1),
            std::chrono::milliseconds(0));
    helper.start(cfg).get();
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });

    BOOST_REQUIRE_EXCEPTION(write_query(helper, sstring(*record_size, 'a')).get(), audit::audit_exception, timed_out(timeout));
    auto given_up = std::chrono::steady_clock::now();

    auto started = write_until_not_connected([&helper] { return write_test_record(helper, 2); });
    // The stalled write ends with the timeout, also under TLS, whose closing alert cannot be sent.
    BOOST_REQUIRE_LT(started - given_up, timeout);
    stop_helper.cancel();
    helper.stop().get();
    BOOST_REQUIRE_LT(std::chrono::steady_clock::now() - started, timeout);
}

}

SEASTAR_THREAD_TEST_CASE(test_gives_up_on_stalled_reader) {
    require_stalled_reader_given_up(get_name(), nullptr);
}

SEASTAR_THREAD_TEST_CASE(test_gives_up_on_stalled_tls_reader) {
    test_certificates certificates;
    require_stalled_reader_given_up(get_name(), &certificates);
}

// A write to a server that keeps reading, but slower than the record is written, is not given up.
// Its record times out for the writer, but reaches the server in full on the same connection.
SEASTAR_THREAD_TEST_CASE(test_keeps_writing_to_slow_reader) {
    constexpr auto timeout = std::chrono::milliseconds(500);
    // Unsent data is limited to 128 KiB and the server's receive window is small, so whatever the host's socket
    // buffers, the write waits for the server, which takes about 2 s to read the record.
    constexpr size_t record_size = 2 * 1024 * 1024;
    auto server = stalled_server();
    server.read_slowly(std::chrono::milliseconds(5));
    server.start_reading();
    helper_type helper(server.address(), default_scheduling_group(), timeout);
    helper.start(db::config()).get();
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });

    BOOST_REQUIRE_EXCEPTION(write_query(helper, sstring(record_size, 'a')).get(), audit::audit_exception, timed_out(timeout));
    server.wait_for_lines(1).get();
    BOOST_REQUIRE_EQUAL(server.connections().size(), 1u);
    BOOST_REQUIRE_GT(server.connections().at(0)->lines.at(0).size(), record_size);
}

// While a flush waits, each shard takes records up to the memory limit, and the next one fails at once.
// Once the waiting writes end, the shard takes records again.
SEASTAR_THREAD_TEST_CASE(test_limits_unwritten_memory) {
    constexpr size_t max_unwritten_memory = 256 * 1024;
    constexpr size_t query_length = max_unwritten_memory / 8;
    constexpr auto timeout = std::chrono::seconds(1);
    unresponsive_server server;
    db::config cfg;
    sharded<helper_type> helpers;
    helpers.start(server.address(), default_scheduling_group(), std::chrono::milliseconds(timeout), max_unwritten_memory).get();
    auto stop_helpers = defer([&helpers] noexcept {
        helpers.stop().get();
    });
    helpers.invoke_on_all([&cfg] (helper_type& helper) {
        return helper.start(cfg);
    }).get();
    sharded<unfinished_writes> unfinished;
    unfinished.start().get();
    auto stop_unfinished = defer([&unfinished] noexcept {
        unfinished.stop().get();
    });

    // The flush of record 0 waits for a connection.
    auto results = helpers.map([&unfinished] (helper_type& helper) {
        return write_until_rejected(helper, unfinished.local(), query_length);
    }).get();
    for (const auto& result : results) {
        BOOST_REQUIRE_GT(result.taken, 1);
        BOOST_REQUIRE_NE(result.error.find("has no room for the record"), sstring::npos);
        BOOST_REQUIRE_EQUAL(result.finished, 0);
    }
    auto hostname = expected_hostname();
    for (unsigned shard = 0; shard < this_smp_shard_count(); ++shard) {
        // A line is longer than test_record() by the host name, and by less than 40 bytes besides.
        auto record_size = test_record(memory_test_query(shard, 0, query_length)).size();
        BOOST_REQUIRE_LE(results[shard].taken * record_size, max_unwritten_memory);
        BOOST_REQUIRE_GT((results[shard].taken + 1) * (record_size + hostname.size() + 40), max_unwritten_memory);
    }

    auto timed_out_writes = unfinished.map([timeout] (unfinished_writes& shard_writes) -> future<int> {
        int count = 0;
        for (auto& write : shard_writes.writes) {
            try {
                co_await std::move(write);
            } catch (const audit::audit_exception& e) {
                if (timed_out(timeout)(e)) {
                    ++count;
                }
            }
        }
        co_return count;
    }).get();
    for (unsigned shard = 0; shard < this_smp_shard_count(); ++shard) {
        BOOST_REQUIRE_EQUAL(timed_out_writes[shard], results[shard].taken);
    }
    auto errors = helpers.map([] (helper_type& helper) -> future<sstring> {
        sstring error;
        // The flush that the waiting records were in may still be giving up, and until it has, records fail at once.
        for (int attempt = 0; attempt < 100; ++attempt) {
            try {
                co_await write_query(helper, memory_test_query(this_shard_id(), 999, query_length));
                co_return "";
            } catch (const audit::audit_exception& e) {
                error = e.what();
            }
            if (error.find("has not finished a write") == sstring::npos) {
                break;
            }
            co_await seastar::sleep(std::chrono::milliseconds(10));
        }
        co_return error;
    }).get();
    // The record is taken, and its flush fails for want of a connection.
    for (const auto& error : errors) {
        BOOST_REQUIRE_NE(error.find("is not connected to"), sstring::npos);
    }
}

// A record that the memory limit rejects leaves no future behind that fails
// unhandled once the timeout passes.
SEASTAR_THREAD_TEST_CASE(test_rejected_record_leaves_no_failed_future) {
    constexpr size_t max_unwritten_memory = 256 * 1024;
    constexpr auto timeout = std::chrono::milliseconds(500);
    unresponsive_server server;
    db::config cfg;
    sharded<helper_type> helpers;
    helpers.start(server.address(), default_scheduling_group(), timeout, max_unwritten_memory).get();
    auto stop_helpers = defer([&helpers] noexcept {
        helpers.stop().get();
    });
    helpers.invoke_on_all([&cfg] (helper_type& helper) {
        return helper.start(cfg);
    }).get();
    sharded<unfinished_writes> unfinished;
    unfinished.start().get();
    auto stop_unfinished = defer([&unfinished] noexcept {
        unfinished.stop().get();
    });
    auto abandoned_failed_futures = [&helpers] {
        return helpers.map([] (helper_type&) {
            return engine().abandoned_failed_futures();
        }).get();
    };

    auto abandoned_before = abandoned_failed_futures();
    auto results = helpers.map([&unfinished] (helper_type& helper) {
        return write_until_rejected(helper, unfinished.local(), max_unwritten_memory / 8);
    }).get();
    for (const auto& result : results) {
        BOOST_REQUIRE_NE(result.error.find("has no room for the record"), sstring::npos);
    }

    BOOST_REQUIRE(eventually_true([&] {
        auto failed = unfinished.map([] (unfinished_writes& shard_writes) {
            return int(std::ranges::count_if(shard_writes.writes, &future<>::failed));
        }).get();
        for (unsigned shard = 0; shard < this_smp_shard_count(); ++shard) {
            if (failed[shard] != results[shard].taken) {
                return false;
            }
        }
        return true;
    }));
    // A future that the rejected record left behind would fail at the timeout too.
    seastar::sleep(timeout * 2).get();
    auto abandoned_after = abandoned_failed_futures();
    for (unsigned shard = 0; shard < this_smp_shard_count(); ++shard) {
        BOOST_REQUIRE_EQUAL(abandoned_after[shard], abandoned_before[shard]);
    }
    unfinished.invoke_on_all([] (unfinished_writes& shard_writes) {
        for (auto& write : shard_writes.writes) {
            write.ignore_ready_future();
        }
    }).get();
}

// A record longer than the memory limit is taken only while no other record of
// its shard waits to be written.
SEASTAR_THREAD_TEST_CASE(test_takes_record_longer_than_limit) {
    constexpr size_t max_unwritten_memory = 256 * 1024;
    constexpr auto timeout = std::chrono::milliseconds(500);
    unresponsive_server server;
    helper_type helper(server.address(), default_scheduling_group(), timeout, max_unwritten_memory);
    helper.start(db::config()).get();
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });
    auto long_query = sstring(max_unwritten_memory + 4096, 'b');

    // The flush of the first record waits for a connection.
    auto first = write_test_record(helper, 1);
    BOOST_REQUIRE_EXCEPTION(write_query(helper, long_query).get(), audit::audit_exception,
            exception_predicate::message_contains("has no room for the record"));

    BOOST_REQUIRE_EXCEPTION(first.get(), audit::audit_exception, timed_out(timeout));
    // taken, and then failed for want of a connection
    write_until_not_connected([&helper, &long_query] { return write_query(helper, long_query); });
}

// The records of every shard are sent in the scheduling group of the helper, not in the one they come from.
SEASTAR_THREAD_TEST_CASE(test_sends_in_flush_group) {
    running_server server;
    db::config cfg;
    auto flush_group = create_scheduling_group("audit_rfc5424_test_flush", 100).get();
    auto destroy_flush_group = defer([flush_group] noexcept {
        destroy_scheduling_group(flush_group).get();
    });
    sharded<helper_type> helpers;
    helpers.start(server.address(), flush_group).get();
    auto stop_helpers = defer([&helpers] noexcept {
        helpers.stop().get();
    });
    helpers.invoke_on_all([&cfg] (helper_type& helper) {
        return helper.start(cfg);
    }).get();

    auto flush_group_tasks = helpers.map([flush_group] (helper_type& helper) -> future<uint64_t> {
        auto before = tasks_processed(flush_group);
        co_await write_test_record(helper, 1);
        co_return tasks_processed(flush_group) - before;
    }).get();
    for (auto tasks : flush_group_tasks) {
        BOOST_REQUIRE_GT(tasks, 0u);
    }
    server.wait_for_lines(this_smp_shard_count()).get();
}

// A flush that still waits for its scheduling group does not count as stuck,
// however long ago the previous one was.
SEASTAR_THREAD_TEST_CASE(test_takes_records_while_flush_waits_for_its_group) {
    constexpr auto timeout = std::chrono::milliseconds(500);
    running_server server;
    auto flush_group = create_scheduling_group("audit_rfc5424_test_flush", 100).get();
    auto destroy_flush_group = defer([flush_group] noexcept {
        destroy_scheduling_group(flush_group).get();
    });
    helper_type helper(server.address(), flush_group, timeout);
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });
    helper.start(db::config()).get();

    write_test_record(helper, 1).get();
    seastar::sleep(timeout * 3 / 2).get();
    // The second record comes before the flush that the first one starts runs.
    auto first = write_test_record(helper, 2);
    auto second = write_test_record(helper, 4);
    first.get();
    second.get();
    server.wait_for_lines(3).get();
}

// The writes of a batch are woken by the flush loop, so a scheduling group runs
// no more tasks when its record is the first of a batch than when it is the second.
SEASTAR_THREAD_TEST_CASE(test_flush_group_wakes_writes) {
    auto flush_group = create_scheduling_group("audit_rfc5424_test_flush", 100).get();
    auto first = create_scheduling_group("audit_rfc5424_test_first", 100).get();
    auto second = create_scheduling_group("audit_rfc5424_test_second", 100).get();
    auto destroy_groups = defer([=] noexcept {
        for (auto group : {flush_group, first, second}) {
            destroy_scheduling_group(group).get();
        }
    });
    auto record_size = stalling_record_size();
    if (!record_size) {
        std::cerr << "Cannot run test " << get_name() << " with TCP buffers this large" << std::endl;
        return;
    }
    auto long_query = sstring(*record_size, 'a');

    // The long record fills the connection, so its flush stays in progress and the two
    // records after it share a batch. Returns how many tasks `first` ran until all are sent.
    auto first_tasks = [&] (scheduling_group opens_batch, scheduling_group joins_batch) {
        auto server = stalled_server();
        // The long record leaves room for the other two.
        helper_type helper(server.address(), flush_group, std::chrono::minutes(1), 2 * long_query.size());
        helper.start(db::config()).get();
        auto stop_helper = defer([&helper] noexcept {
            helper.stop().get();
        });
        auto before = tasks_processed(first);
        auto long_write = start_write_in(flush_group, helper, long_query);
        auto opening_write = start_write_in(opens_batch, helper, test_query(this_shard_id(), 1));
        auto joining_write = start_write_in(joins_batch, helper, test_query(this_shard_id(), 2));
        server.start_reading();
        when_all_succeed(std::move(long_write), std::move(opening_write), std::move(joining_write)).get();
        server.wait_for_lines(3).get();
        return tasks_processed(first) - before;
    };
    BOOST_REQUIRE_EQUAL(first_tasks(first, second), first_tasks(second, first));
}

SEASTAR_THREAD_TEST_CASE(test_fails_before_start) {
    running_server server;
    helper_type helper(server.address(), default_scheduling_group());
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });

    BOOST_REQUIRE_EXCEPTION(write_test_record(helper, 1).get(), audit::audit_exception,
            exception_predicate::message_contains("is not started"));
}

SEASTAR_THREAD_TEST_CASE(test_rejects_invalid_address) {
    for (auto address : {"tcp://127.0.0.1:514", "udp://127.0.0.1:514", "127.0.0.1", "127.0.0.1:", ":514",
                         "127.0.0.1:0", "127.0.0.1:65536", "127.0.0.1:51a", "127.0.0.1:514/",
                         "::1:514", "[::1]514", "[::1:514", "[2001:db8::gg]:514", "[localhost]:514",
                         "[127.0.0.1]:514", "collector.example/path:514", "[fe80::1%eth0]:514"}) {
        helper_type helper(address, default_scheduling_group());
        auto stop_helper = defer([&helper] noexcept {
            helper.stop().get();
        });
        BOOST_TEST_INFO(address);
        BOOST_REQUIRE_EXCEPTION(helper_type::check_address(address), audit::audit_exception,
                exception_predicate::message_contains("Bad configuration: invalid 'audit_rfc5424_address'"));
        BOOST_REQUIRE_EXCEPTION(helper.start(db::config()).get(), audit::audit_exception,
                exception_predicate::message_contains("Bad configuration: invalid 'audit_rfc5424_address'"));
    }
    BOOST_REQUIRE_EXCEPTION(helper_type::check_address(""), audit::audit_exception,
            exception_predicate::message_contains("'audit_rfc5424_address' is not set"));
    for (auto address : {"127.0.0.1:514", "[::1]:65535", "syslog.example.com:1", "syslog.example.com.:1", "my_host-1:514"}) {
        helper_type::check_address(address);
        helper_type helper(address, default_scheduling_group());
        helper.start(db::config()).get();
        helper.stop().get();
    }
}

SEASTAR_THREAD_TEST_CASE(test_rejects_invalid_encryption_options) {
    test_certificates certificates;
    auto malformed = certificates.path("malformed.pem");
    std::ofstream(malformed.c_str()) << "not a certificate\n";
    using options_type = std::unordered_map<sstring, sstring>;
    for (const auto& [options, error] : std::vector<std::pair<options_type, std::string>>{
            {{{"enabled", "yes"}}, R"('enabled' is "yes", but it must be true or false)"},
            {{{"enabled", "false"}, {"trust_store", certificates.ca}}, "unknown option 'trust_store'"},
            {{{"enabled", "true"}, {"certificate", certificates.client}}, "'certificate' and 'keyfile' must be set together"},
            {{{"enabled", "true"}, {"keyfile", certificates.client_key}}, "'certificate' and 'keyfile' must be set together"},
            {{{"enabled", "true"}, {"priority_string", "NOT-A-PRIORITY"}}, "'priority_string' is invalid"},
            {{{"enabled", "true"}, {"truststore", certificates.path("missing.pem")}}, "cannot read the truststore"},
            {{{"enabled", "true"}, {"certificate", certificates.path("missing.pem")}, {"keyfile", certificates.client_key}}, "cannot read the certificate"}}) {
        BOOST_TEST_INFO(error);
        auto matches = exception_predicate::message_contains(seastar::format("Bad configuration: invalid 'audit_rfc5424_encryption_options': {}", error));
        BOOST_REQUIRE_EXCEPTION(helper_type::check_encryption_options(options), audit::audit_exception, matches);
        db::config cfg;
        cfg.audit_rfc5424_encryption_options.set(options_type(options));
        helper_type helper("127.0.0.1:514", default_scheduling_group());
        auto stop_helper = defer([&helper] noexcept {
            helper.stop().get();
        });
        BOOST_REQUIRE_EXCEPTION(helper.start(cfg).get(), audit::audit_exception, matches);
    }

    // A certificate that can be read but is not one fails only when the files are loaded.
    {
        options_type options{{"enabled", "true"}, {"certificate", malformed}, {"keyfile", certificates.client_key}};
        helper_type::check_encryption_options(options);
        db::config cfg;
        cfg.audit_rfc5424_encryption_options.set(options_type(options));
        helper_type helper("127.0.0.1:514", default_scheduling_group());
        auto stop_helper = defer([&helper] noexcept {
            helper.stop().get();
        });
        BOOST_REQUIRE_EXCEPTION(helper.start(cfg).get(), audit::audit_exception,
                exception_predicate::message_contains("Bad configuration: cannot load the files of 'audit_rfc5424_encryption_options'"));
    }

    for (const auto& options : {options_type{}, options_type{{"enabled", "false"}}, options_type{{"enabled", "False"}, {"truststore", "missing.pem"}},
                                options_type{{"enabled", "TRUE"}, {"truststore", certificates.ca}, {"priority_string", "NORMAL"},
                                             {"certificate", certificates.client}, {"keyfile", certificates.client_key}}}) {
        helper_type::check_encryption_options(options);
        db::config cfg;
        cfg.audit_rfc5424_encryption_options.set(options_type(options));
        helper_type helper("127.0.0.1:514", default_scheduling_group());
        helper.start(cfg).get();
        helper.stop().get();
    }
}

// The helper tries each address that the host name resolves to, until one
// connects, so a server that listens on any one of them gets the records.
SEASTAR_THREAD_TEST_CASE(test_tries_each_resolved_address) {
    auto addresses = net::dns::get_host_by_name("localhost").get().addr_entries;
    BOOST_TEST_MESSAGE(seastar::format("localhost resolves to {} addresses", addresses.size()));
    for (const auto& entry : addresses) {
        BOOST_TEST_INFO(entry.addr);
        if (!can_listen_on(entry.addr)) {
            BOOST_TEST_MESSAGE(seastar::format("cannot listen on {}", entry.addr));
            continue;
        }
        running_server server(true, test_listen_options(), socket_address(entry.addr, 0));
        // The other addresses refuse connections on the server's port, rather than reach whatever else listens there.
        std::vector<file_desc> reserved;
        bool port_taken = false;
        for (const auto& other : addresses) {
            if (other.addr == entry.addr) {
                continue;
            }
            auto family = other.addr.in_family() == net::inet_address::family::INET ? AF_INET : AF_INET6;
            auto other_address = socket_address(other.addr, server.port());
            try {
                auto fd = file_desc::socket(family, SOCK_STREAM);
                fd.bind(other_address.as_posix_sockaddr(), other_address.length());
                reserved.push_back(std::move(fd));
            } catch (const std::system_error& e) {
                port_taken = port_taken || e.code().value() == EADDRINUSE;
            }
        }
        if (port_taken) {
            BOOST_TEST_MESSAGE(seastar::format("port {} is taken on another address of localhost", server.port()));
            continue;
        }
        helper_type helper(seastar::format("localhost:{}", server.port()), default_scheduling_group());
        helper.start(db::config()).get();
        auto stop_helper = defer([&helper] noexcept {
            helper.stop().get();
        });

        write_test_record(helper, 1).get();
        server.wait_for_lines(1).get();
        BOOST_REQUIRE(server.connections().at(0)->lines.at(0).ends_with(test_record(this_shard_id(), 1)));
    }
}

// An address that does not answer leaves time to connect to the next one.
SEASTAR_THREAD_TEST_CASE(test_tries_next_address_after_one_that_does_not_answer) {
    auto addresses = net::dns::get_host_by_name("localhost").get().addr_entries;
    if (addresses.size() < 2 || !can_listen_on(addresses[0].addr) || !can_listen_on(addresses[1].addr)) {
        std::cerr << "Cannot run test " << get_name() << " without two addresses of localhost to listen on" << std::endl;
        return;
    }
    // The accept queue of the first address is full, so it does not answer.
    auto options = unresponsive_server::options();
    auto first = seastar::listen(socket_address(addresses[0].addr, 0), options);
    auto queued = seastar::connect(first.local_address()).get();
    auto port = first.local_address().port();
    if (!can_listen_on(socket_address(addresses[1].addr, port))) {
        std::cerr << "Cannot run test " << get_name() << " with port " << port << " taken on " << addresses[1].addr << std::endl;
        return;
    }
    running_server server(true, test_listen_options(), socket_address(addresses[1].addr, port));
    helper_type helper(seastar::format("localhost:{}", port), default_scheduling_group(), std::chrono::seconds(2));
    helper.start(db::config()).get();
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });

    write_test_record(helper, 1).get();
    server.wait_for_lines(1).get();
}

BOOST_AUTO_TEST_SUITE_END()
