/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <boost/test/unit_test.hpp>
#include <climits>
#include <filesystem>
#include <iostream>
#include <regex>
#include <set>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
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
#include <seastar/testing/thread_test_case.hh>
#include <seastar/util/defer.hh>

#include "audit/audit_rfc5424_storage_helper.hh"
#include "db/config.hh"
#include "test/lib/eventually.hh"
#include "test/lib/exception_utils.hh"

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

// Holds one connection to the test server, and the lines it has sent so far.
struct test_connection {
    connected_socket socket;
    input_stream<char> in;
    std::vector<std::string> lines;
    std::string unterminated;
    bool closed = false;

    explicit test_connection(connected_socket s)
        : socket(std::move(s))
        , in(socket.input())
    {}
};

listen_options test_listen_options() {
    listen_options options;
    // Every connection is accepted here, whichever shard opens it.
    options.set_fixed_cpu(this_shard_id());
    return options;
}

// Runs a syslog server on this shard, which collects the lines of each connection.
class test_server {
    server_socket _listener;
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
            auto& connection = *_connections.emplace_back(std::make_unique<test_connection>(std::move(accepted.connection)));
            _changed.broadcast();
            (void)with_gate(_gate, [this, &connection] {
                return read_loop(connection);
            });
        }
    }

    future<> read_loop(test_connection& connection) {
        co_await _reading.get_shared_future();
        try {
            while (auto buf = co_await connection.in.read()) {
                auto searched = connection.unterminated.size();
                connection.unterminated.append(buf.get(), buf.size());
                size_t start = 0;
                for (auto end = connection.unterminated.find('\n', searched); end != std::string::npos;
                        end = connection.unterminated.find('\n', start)) {
                    connection.lines.emplace_back(connection.unterminated, start, end - start);
                    start = end + 1;
                }
                connection.unterminated.erase(0, start);
                _changed.broadcast();
                if (_read_pause.count() > 0) {
                    co_await seastar::sleep(_read_pause);
                }
            }
        } catch (...) {
        }
        connection.closed = true;
        _changed.broadcast();
    }
public:
    // Unless `reading`, the server reads nothing until start_reading().
    explicit test_server(bool reading = true, listen_options options = test_listen_options(),
                         socket_address address = socket_address(ipv4_addr("127.0.0.1", 0)))
        : _listener(seastar::listen(address, options))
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

// The size of a record that a stalled_server() cannot take: its receive buffer is small,
// and the sink lets the kernel hold only about 128 KiB of unsent data.
constexpr size_t stalling_record_size = 1024 * 1024;

// Returns a server that reads nothing until start_reading(), with a small receive buffer.
running_server stalled_server() {
    auto options = test_listen_options();
    options.so_rcvbuf = 4096;
    return running_server(false, options);
}

// Every tenth query is longer than the largest chunk of a batch.
sstring test_query(unsigned shard, int i) {
    size_t length = i % 10 == 0 ? 200 * 1024 : (i % 3) * 3000;
    return seastar::format("{}:{}:{}", shard, i, sstring(length, char('a' + i % 26)));
}

sstring test_record(std::string_view query) {
    return seastar::format(R"(scylla-audit - - - node="{}", category="DML", cl="ONE", error="false", keyspace="ks", query="{}", )"
            R"(client_ip="{}", table="t", username="user")", test_addr, query, test_addr);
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

// Writes with `write` until it fails with "is not connected to", and returns the number of 10 ms sleeps, which, unlike the elapsed time,
// does not grow while an overloaded machine pauses the test. A write can instead fail while an earlier record's flush is late or holds the memory.
int write_until_not_connected(std::function<future<> ()> write) {
    auto written = write();
    for (int sleeps = 0; ; ++sleeps) {
        BOOST_REQUIRE_LT(sleeps, 3000);
        if (written.available()) {
            sstring error;
            try {
                written.get();
            } catch (const audit::audit_exception& e) {
                error = e.what();
            }
            auto failed_with = [&error] (std::string_view part) { return std::string_view(error).contains(part); };
            BOOST_REQUIRE_MESSAGE(failed_with("is not connected to") || failed_with("has not finished a write") || failed_with("has no room for the record"),
                    "the write ended with: " << (error.empty() ? sstring("success") : error));
            if (failed_with("is not connected to")) {
                return sleeps;
            }
            written = write();
        }
        seastar::sleep(std::chrono::milliseconds(10)).get();
    }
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
    return exception_predicate::message_matches(
            seastar::format(".*(did not write the record within|a write did not finish within|no connection within) {}.*", timeout));
}

// Holds the writes of one shard that are not finished yet, with the records they write.
struct unfinished_writes {
    std::vector<std::unique_ptr<audit::audit_info>> infos;
    std::vector<future<>> writes;

    // Waits for the writes that the test did not wait for itself.
    future<> stop() {
        for (auto& write : writes) {
            co_await std::move(write).handle_exception([] (std::exception_ptr) {});
        }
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

// Returns a socket that is bound to `address` but does not listen, so it refuses connections and keeps the port.
file_desc refuse_connections_on(socket_address address) {
    auto fd = file_desc::socket(address.family(), SOCK_STREAM);
    // Takes the port also while connections of a closed listener are still on it.
    int reuse = 1;
    fd.setsockopt(SOL_SOCKET, SO_REUSEADDR, reuse);
    fd.bind(address.as_posix_sockaddr(), address.length());
    return fd;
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

// Each shard sends its records on a connection of its own, whole and in the
// order they were written, also when they are longer than a chunk of a batch.
SEASTAR_THREAD_TEST_CASE(test_sends_records_of_each_shard_in_order) {
    running_server server;
    db::config cfg;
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
    // The time stamp of the next record is in another second.
    seastar::sleep(std::chrono::seconds(1)).get();
    auto between = utc_now();
    helper.write_login(test_sinks(), "user", test_addr, test_addr, false).get();
    auto after = utc_now();
    server.wait_for_lines(2).get();

    const std::regex header_start(R"(<13>1 (\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}Z) )");
    auto after_time_stamp = [&] (const std::string& line, const std::string& earliest, const std::string& latest) {
        std::smatch match;
        BOOST_REQUIRE(std::regex_search(line, match, header_start, std::regex_constants::match_continuous));
        // Time stamps in the same format sort in the order of their times.
        BOOST_REQUIRE_LE(earliest, match.str(1));
        BOOST_REQUIRE_LE(match.str(1), latest);
        return line.substr(match.length());
    };
    auto hostname = expected_hostname();
    const auto& lines = server.connections().at(0)->lines;
    BOOST_REQUIRE_EQUAL(after_time_stamp(lines.at(0), before, between), hostname + R"( scylla-audit - - - node="127.0.0.1:9042", category="DML", cl="ONE", error="false", )"
            R"(keyspace="ks", query="q", client_ip="127.0.0.1:9042", table="t", username="user")");
    BOOST_REQUIRE_EQUAL(after_time_stamp(lines.at(1), between, after), hostname + R"( scylla-audit - - - node="127.0.0.1:9042", category="AUTH", cl="", error="false", )"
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
    BOOST_REQUIRE(lines.at(1).ends_with(
            R"(category="AUTH", cl="", error="true", keyspace="", query="", client_ip="127.0.0.1:9042", table="", username="x\ny")"));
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

// Stopping sends the records still waiting and then closes the connection.
SEASTAR_THREAD_TEST_CASE(test_closes_connection_on_stop) {
    auto server = stalled_server();
    helper_type helper(server.address(), default_scheduling_group(), std::chrono::seconds(30));
    helper.start(db::config()).get();
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });
    // Stopping sends the waiting records only on an open connection, and this record fits in the kernel's buffers.
    write_test_record(helper, 1).get();
    // The flush loop takes its first batch only once this thread suspends,
    // so this record and the ten after it are all still waiting when stopping starts.
    auto long_write = write_query(helper, sstring(stalling_record_size, 'a'));
    auto writes = write_test_records(helper, 10);
    server.start_reading();
    stop_helper.cancel();
    helper.stop().get();
    long_write.get();
    writes.get();

    server.wait_until([&server] {
        return server.connections().front()->closed;
    }).get();
    BOOST_REQUIRE_EQUAL(server.connections().size(), 1u);
    BOOST_REQUIRE_EQUAL(server.connections().front()->lines.size(), 12u);
}

// After the server closes a connection that stayed open for the stable time, the helper
// tries to connect again within 0.1 s, and the next record waits for that attempt.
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
    auto options = test_listen_options();
    options.reuse_address = true;
    auto listener = seastar::listen(socket_address(ipv4_addr("127.0.0.1", 0)), options);
    auto address = listener.local_address();
    std::optional<file_desc> reserved;
    bool connection_accepted = false;
    // a named lambda, since the coroutine refers to its captures until it ends
    auto reset_one = [&listener, &address, &reserved, &connection_accepted] () -> future<> {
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
        reserved = refuse_connections_on(address);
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
    // The helper tries to connect again within 0.1 s of seeing the reset.
    helper_type helper(seastar::format("{}", address), default_scheduling_group(), default_timeout, default_max_unwritten_memory,
            std::chrono::minutes(1), std::chrono::milliseconds(0));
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
    std::optional<file_desc> reserved = refuse_connections_on(socket_address(ipv4_addr("127.0.0.1", 0)));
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
// fail at once, also while the next attempt is in progress.
SEASTAR_THREAD_TEST_CASE(test_gives_up_on_unresponsive_server) {
    constexpr auto timeout = std::chrono::milliseconds(1000);
    unresponsive_server server;
    auto started = lowres_clock::now();
    // The next attempt starts right after the failed one.
    helper_type helper(server.address(), default_scheduling_group(), timeout, default_max_unwritten_memory, std::chrono::milliseconds(1));
    helper.start(db::config()).get();
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });

    BOOST_REQUIRE_EXCEPTION(write_test_record(helper, 1).get(), audit::audit_exception, timed_out(timeout));
    BOOST_REQUIRE_GE(lowres_clock::now() - started, timeout);

    // A write that waits for the next attempt would take about 100 sleeps.
    BOOST_REQUIRE_LT(write_until_not_connected([&helper] { return write_test_record(helper, 2); }), 50);
}

// Stopping sends the records still waiting for one write timeout at most.
SEASTAR_THREAD_TEST_CASE(test_stops_within_timeout_while_sending) {
    constexpr auto timeout = std::chrono::milliseconds(500);
    // The server takes the record piece by piece, but needs about 5 s for all of it.
    constexpr size_t record_size = 4 * 1024 * 1024;
    auto server = stalled_server();
    server.read_slowly(std::chrono::milliseconds(5));
    server.start_reading();
    // On a busy machine, formatting the long record can take longer than the timeout. The timeout's clock does not move while the formatting runs.
    // A scheduling group for the flush makes sure that the flush takes its batch in a later task, after that clock has caught up.
    auto flush_group = create_scheduling_group("audit_rfc5424_test_flush", 100).get();
    auto destroy_flush_group = defer([flush_group] noexcept {
        destroy_scheduling_group(flush_group).get();
    });
    helper_type helper(server.address(), flush_group, timeout);
    helper.start(db::config()).get();
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });

    auto write = write_query(helper, sstring(record_size, 'a'));
    server.wait_until([&server] {
        return !server.connections().empty() && !server.connections().front()->unterminated.empty();
    }).get();
    stop_helper.cancel();
    helper.stop().get();
    // Within the timeout, the server reads about a tenth of the record.
    BOOST_REQUIRE_LT(server.connections().front()->unterminated.size(), record_size / 2);
    BOOST_REQUIRE_THROW(write.get(), audit::audit_exception);
    BOOST_REQUIRE(server.connections().front()->lines.empty());
}

// Stopping does not wait for an attempt to connect that a record waits for.
SEASTAR_THREAD_TEST_CASE(test_stops_without_waiting_for_connection) {
    constexpr auto timeout = std::chrono::seconds(60);
    unresponsive_server server;
    helper_type helper(server.address(), default_scheduling_group(), timeout);
    helper.start(db::config()).get();

    // The flush of the record waits for the first attempt, which waits for the full timeout.
    auto write = write_test_record(helper, 1);
    // leaves time for the attempt to start
    seastar::sleep(std::chrono::milliseconds(100)).get();
    auto started = std::chrono::steady_clock::now();
    helper.stop().get();
    BOOST_REQUIRE_LT(std::chrono::steady_clock::now() - started, timeout / 2);
    BOOST_REQUIRE_EXCEPTION(write.get(), audit::audit_exception, exception_predicate::message_contains("is not connected to"));
}

// A write to a server that does not read is given up after the timeout, the
// next write fails at once, and stopping does not wait.
SEASTAR_THREAD_TEST_CASE(test_gives_up_on_stalled_reader) {
    constexpr auto timeout = std::chrono::milliseconds(1500);
    auto server = stalled_server();
    // Even a stable connection that a write stalled on is not opened again at once, and the delay outlasts the test.
    helper_type helper(server.address(), default_scheduling_group(), timeout, default_max_unwritten_memory, std::chrono::minutes(1),
            std::chrono::milliseconds(0));
    helper.start(db::config()).get();
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });

    // This record opens the connection, and fits in the kernel's buffers.
    write_test_record(helper, 1).get();
    BOOST_REQUIRE_EXCEPTION(write_query(helper, sstring(stalling_record_size, 'a')).get(), audit::audit_exception, timed_out(timeout));

    // The stalled write ends with the timeout.
    BOOST_REQUIRE_LT(write_until_not_connected([&helper] { return write_test_record(helper, 2); }), 175);
    auto started = std::chrono::steady_clock::now();
    stop_helper.cancel();
    helper.stop().get();
    // The next attempt to connect comes after at least 30 s.
    BOOST_REQUIRE_LT(std::chrono::steady_clock::now() - started, std::chrono::seconds(20));
}

// A write to a server that keeps reading, but slower than the record is written, is not given up. Its record times out for the writer,
// but reaches the server in full on the same connection. Once the write outlasts the timeout, later records fail at once until it ends.
SEASTAR_THREAD_TEST_CASE(test_keeps_writing_to_slow_reader) {
    // Long enough that the write is not given up when an overloaded machine stops the whole test for a second or two.
    constexpr auto timeout = std::chrono::seconds(3);
    // Unsent data is limited to 128 KiB and the server's receive window is small, so whatever the host's socket
    // buffers, the write waits for the server, which takes about 8 s to read the record.
    constexpr size_t record_size = 2 * 1024 * 1024;
    auto server = stalled_server();
    server.read_slowly(std::chrono::milliseconds(15));
    server.start_reading();
    // On a busy machine, formatting the long record can take longer than the timeout. The timeout's clock does not move while the formatting runs.
    // A scheduling group for the flush makes sure that the flush takes its batch in a later task, after that clock has caught up.
    auto flush_group = create_scheduling_group("audit_rfc5424_test_flush", 100).get();
    auto destroy_flush_group = defer([flush_group] noexcept {
        destroy_scheduling_group(flush_group).get();
    });
    helper_type helper(server.address(), flush_group, timeout);
    helper.start(db::config()).get();
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });

    BOOST_REQUIRE_EXCEPTION(write_query(helper, sstring(record_size, 'a')).get(), audit::audit_exception, timed_out(timeout));
    unfinished_writes taken;
    auto wait_for_taken = defer([&taken] noexcept {
        taken.stop().get();
    });
    // The flush started a moment after its record was written, so the helper can still take records for a moment.
    BOOST_REQUIRE(eventually_true([&helper, &taken] {
        return write_until_rejected(helper, taken, 1).error.find("has not finished a write for over") != sstring::npos;
    }));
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

    auto write_errors = unfinished.map([] (unfinished_writes& shard_writes) -> future<std::vector<sstring>> {
        std::vector<sstring> errors;
        for (auto& write : std::exchange(shard_writes.writes, {})) {
            try {
                co_await std::move(write);
            } catch (const audit::audit_exception& e) {
                errors.push_back(e.what());
            }
        }
        co_return errors;
    }).get();
    for (unsigned shard = 0; shard < this_smp_shard_count(); ++shard) {
        BOOST_REQUIRE_EQUAL(write_errors[shard].size(), size_t(results[shard].taken));
        for (const auto& error : write_errors[shard]) {
            BOOST_REQUIRE(timed_out(timeout)(audit::audit_exception(sstring(error))));
        }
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
            auto failed_at_once = std::string_view(error).contains("has not finished a write")
                    || std::string_view(error).contains("has no room for the record");
            if (!failed_at_once) {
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
}

// A record longer than the memory limit is taken only while no other record of
// its shard waits to be written. While it waits, no other record is taken.
SEASTAR_THREAD_TEST_CASE(test_takes_record_longer_than_limit) {
    constexpr size_t max_unwritten_memory = 256 * 1024;
    constexpr auto timeout = std::chrono::milliseconds(500);
    unresponsive_server server;
    auto short_query = test_query(this_shard_id(), 1);
    auto long_query = sstring(max_unwritten_memory + 4096, 'b');
    for (const auto& [first_query, second_query] : {std::pair(short_query, long_query), std::pair(long_query, short_query)}) {
        helper_type helper(server.address(), default_scheduling_group(), timeout, max_unwritten_memory);
        helper.start(db::config()).get();
        auto stop_helper = defer([&helper] noexcept {
            helper.stop().get();
        });

        // The flush of the first record waits for a connection.
        auto first = write_query(helper, first_query);
        BOOST_REQUIRE_EXCEPTION(write_query(helper, second_query).get(), audit::audit_exception,
                exception_predicate::message_contains("has no room for the record"));

        BOOST_REQUIRE_EXCEPTION(first.get(), audit::audit_exception, timed_out(timeout));
        // taken, and then failed for want of a connection
        write_until_not_connected([&helper, &long_query] { return write_query(helper, long_query); });
    }
}

// The kernel ends a connection to a server that is gone, by keepalive probes while the connection is idle,
// and by the limit on unacknowledged data while it is not.
SEASTAR_THREAD_TEST_CASE(test_sets_keepalive_and_user_timeout) {
    running_server server;
    helper_type helper(server.address(), default_scheduling_group());
    helper.start(db::config()).get();
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });
    write_test_record(helper, 1).get();

    // The helper's end of the connection is the socket of this process whose peer has the port of the server.
    std::optional<int> connection;
    for (const auto& entry : std::filesystem::directory_iterator("/proc/self/fd")) {
        int fd = std::stoi(entry.path().filename());
        sockaddr_in peer{};
        socklen_t length = sizeof(peer);
        if (::getpeername(fd, reinterpret_cast<sockaddr*>(&peer), &length) == 0 && peer.sin_family == AF_INET && ntohs(peer.sin_port) == server.port()) {
            connection = fd;
        }
    }
    BOOST_REQUIRE(connection);
    auto option = [&connection] (int level, int name) {
        int value = 0;
        socklen_t length = sizeof(value);
        BOOST_REQUIRE_EQUAL(::getsockopt(*connection, level, name, &value, &length), 0);
        return value;
    };
    BOOST_REQUIRE_EQUAL(option(SOL_SOCKET, SO_KEEPALIVE), 1);
    BOOST_REQUIRE_EQUAL(option(IPPROTO_TCP, TCP_KEEPIDLE), 60);
    BOOST_REQUIRE_EQUAL(option(IPPROTO_TCP, TCP_KEEPINTVL), 10);
    BOOST_REQUIRE_EQUAL(option(IPPROTO_TCP, TCP_KEEPCNT), 3);
    BOOST_REQUIRE_EQUAL(option(IPPROTO_TCP, TCP_USER_TIMEOUT), 90 * 1000);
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
    // Record 2 starts a flush, and record 4 is written while that flush still waits for its scheduling group.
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
        destroy_scheduling_group(flush_group).get();
        destroy_scheduling_group(first).get();
        destroy_scheduling_group(second).get();
    });
    auto long_query = sstring(stalling_record_size, 'a');

    // The long record fills the connection, so its flush stays in progress and the two
    // records after it share a batch. Returns how many tasks `first` ran until all are sent.
    auto first_tasks = [&] (scheduling_group opens_batch, scheduling_group joins_batch) {
        auto server = stalled_server();
        helper_type helper(server.address(), flush_group, std::chrono::minutes(1));
        helper.start(db::config()).get();
        auto stop_helper = defer([&helper] noexcept {
            helper.stop().get();
        });
        auto before = tasks_processed(first);
        auto long_write = start_write_in(flush_group, helper, long_query);
        // The flush connects only after it has taken the long record's batch, so the next records start a new one.
        server.wait_until([&server] { return !server.connections().empty(); }).get();
        auto opening_write = start_write_in(opens_batch, helper, test_query(this_shard_id(), 1));
        auto joining_write = start_write_in(joins_batch, helper, test_query(this_shard_id(), 2));
        server.start_reading();
        when_all_succeed(std::move(long_write), std::move(opening_write), std::move(joining_write)).get();
        server.wait_for_lines(3).get();
        return tasks_processed(first) - before;
    };
    BOOST_REQUIRE_EQUAL(first_tasks(first, second), first_tasks(second, first));
}

// Records written in the scheduling group of the flush before the writer yields share a batch, so they fail with one error.
SEASTAR_THREAD_TEST_CASE(test_batches_records_written_in_flush_group) {
    auto server = stalled_server();
    // No record times out, and a lost connection is not opened again during the test.
    constexpr auto write_timeout = std::chrono::minutes(1);
    constexpr auto retry_delay = std::chrono::minutes(1);
    constexpr auto stable_time = std::chrono::minutes(2);
    helper_type helper(server.address(), current_scheduling_group(), write_timeout, default_max_unwritten_memory, retry_delay, stable_time);
    helper.start(db::config()).get();
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });

    write_test_record(helper, 1).get();
    // Connecting does not wait for the server to accept, and close_connections() closes only accepted connections.
    server.wait_until([&server] { return !server.connections().empty(); }).get();
    // In a batch of its own, this record's write would still be in progress when the connection closes,
    // and record 2 would fail in the next batch, with another error.
    auto long_write = write_query(helper, sstring(stalling_record_size, 'a'));
    auto next_write = write_test_record(helper, 2);
    server.close_connections();
    auto error_of = [] (future<> write) {
        try {
            write.get();
        } catch (const audit::audit_exception& e) {
            return sstring(e.what());
        }
        return sstring();
    };
    auto long_write_error = error_of(std::move(long_write));
    BOOST_REQUIRE(!long_write_error.empty());
    BOOST_REQUIRE_EQUAL(error_of(std::move(next_write)), long_write_error);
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

// The helper tries each address that the host name resolves to, until one
// connects, so a server that listens on any one of them gets the records.
SEASTAR_THREAD_TEST_CASE(test_tries_each_resolved_address) {
    auto addresses = net::dns::get_host_by_name("localhost").get().addr_entries;
    if (addresses.size() < 2) {
        std::cerr << "Cannot run test " << get_name() << " with more than one address of localhost" << std::endl;
    }
    for (const auto& entry : addresses) {
        BOOST_TEST_INFO(entry.addr);
        if (!can_listen_on(entry.addr)) {
            std::cerr << "Cannot run test " << get_name() << " with a server on " << entry.addr << std::endl;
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
            try {
                reserved.push_back(refuse_connections_on(socket_address(other.addr, server.port())));
            } catch (const std::system_error& e) {
                port_taken = port_taken || e.code().value() == EADDRINUSE;
            }
        }
        if (port_taken) {
            std::cerr << "Cannot run test " << get_name() << " with port " << server.port() << " taken on another address of localhost" << std::endl;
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
    helper_type helper(seastar::format("localhost:{}", port), default_scheduling_group());
    helper.start(db::config()).get();
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });

    write_test_record(helper, 1).get();
    server.wait_for_lines(1).get();
}

// If no address of the host can be connected to, the error names each of them.
SEASTAR_THREAD_TEST_CASE(test_reports_failure_of_each_address) {
    auto addresses = net::dns::get_host_by_name("localhost").get().addr_entries;
    if (addresses.size() < 2 || !can_listen_on(addresses[0].addr) || !can_listen_on(addresses[1].addr)) {
        std::cerr << "Cannot run test " << get_name() << " without two addresses of localhost to listen on" << std::endl;
        return;
    }
    auto first = refuse_connections_on(socket_address(addresses[0].addr, 0));
    auto port = first.get_address().port();
    if (!can_listen_on(socket_address(addresses[1].addr, port))) {
        std::cerr << "Cannot run test " << get_name() << " with port " << port << " taken on " << addresses[1].addr << std::endl;
        return;
    }
    auto second = refuse_connections_on(socket_address(addresses[1].addr, port));
    helper_type helper(seastar::format("localhost:{}", port), default_scheduling_group());
    helper.start(db::config()).get();
    auto stop_helper = defer([&helper] noexcept {
        helper.stop().get();
    });

    BOOST_REQUIRE_EXCEPTION(write_test_record(helper, 1).get(), audit::audit_exception, ([&addresses, port] (const audit::audit_exception& e) {
        return std::ranges::all_of(addresses, [&e, port] (const auto& entry) {
            return std::string_view(e.what()).contains(seastar::format("{}: ", socket_address(entry.addr, port)));
        });
    }));
}

BOOST_AUTO_TEST_SUITE_END()
