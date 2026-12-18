/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#pragma once

#include <functional>
#include <unordered_map>
#include <unordered_set>

#include <seastar/core/gate.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/core/shared_ptr.hh>

#include "audit/audit.hh"
#include "bytes_ostream.hh"
#include "storage_helper.hh"

namespace seastar::tls {
class certificate_credentials;
class credentials_builder;
}

namespace audit {

class syslog_tcp_stream;
class syslog_record_batcher;

// Sends each audit record as an RFC 5424 syslog message to a server over TCP, or over TLS when
// audit_rfc5424_encryption_options enables it, through a connection of its own shard.
class audit_rfc5424_storage_helper : public storage_helper {
public:
    // Calls a function on the helpers of all other shards.
    using invoke_on_others_type = std::function<future<>(std::function<void(audit_rfc5424_storage_helper&)>)>;
private:
    sstring _hostname;
    shared_ptr<syslog_tcp_stream> _stream;
    shared_ptr<syslog_record_batcher> _batcher;
    // reused for each record
    bytes_ostream _record;
    // whether each record is preceded by its length, as RFC 5425 frames messages over TLS, instead of followed by a line break
    bool _octet_counting = false;
    // set when the connections use TLS
    shared_ptr<tls::certificate_credentials> _credentials;
    invoke_on_others_type _invoke_on_others;
    // held while reloaded certificates are passed to the other shards, and shared with the reload callback, which can outlive the helper
    lw_shared_ptr<gate> _reload_gate = make_lw_shared<gate>();

    future<> send_record();
    static future<> pass_reloaded_credentials(lw_shared_ptr<gate> reload_gate, invoke_on_others_type invoke_on_others,
                                              const tls::credentials_builder& builder, std::unordered_set<sstring> files, std::exception_ptr ep);
public:
    // `address` is "<host>:<port>", and the records are written in `flush_group`. A record waits at most `write_timeout`
    // to be written, and the records waiting on a shard take at most `max_unwritten_memory`, unless one record alone is longer.
    audit_rfc5424_storage_helper(sstring address, scheduling_group flush_group,
                                    std::chrono::milliseconds write_timeout = std::chrono::seconds(5),
                                    size_t max_unwritten_memory = 4 * 1024 * 1024,
                                    // caps the first wait before connecting again after a failed attempt or an early loss;
                                    // the cap doubles after each wait, up to the longer of 10 s and this value
                                    std::chrono::milliseconds retry_delay = std::chrono::milliseconds(100),
                                    // how long a connection must stay open for its loss to be followed by a new attempt soon,
                                    // unless a write stalled on it
                                    std::chrono::milliseconds stable_time = std::chrono::seconds(1));
    virtual ~audit_rfc5424_storage_helper();
    // Throws audit_exception unless `address` is a valid value of audit_rfc5424_address.
    static void check_address(std::string_view address);
    // Fails with audit_exception unless `options` is a valid value of audit_rfc5424_encryption_options and, if it enables TLS,
    // the node can read its files.
    static future<> check_encryption_options(const std::unordered_map<sstring, sstring>& options);
    // Fails with audit_exception unless the audit_rfc5424_address and audit_rfc5424_encryption_options of `cfg` are valid
    // and, if the options enable TLS, their files load.
    static future<> check_config(const db::config& cfg);
    // Makes start() expect the certificates from load_credentials() on shard 0, which passes the certificates it reloads
    // to the other shards with `invoke_on_others`. Without it, start() on each shard loads and watches the files itself.
    void set_invoke_on_others(invoke_on_others_type invoke_on_others);
    // Loads the files of audit_rfc5424_encryption_options of `cfg`, then watches them. After set_invoke_on_others() it loads them
    // for all shards, and must run on shard 0 before start() runs on any shard.
    future<> load_credentials(const db::config& cfg);
    virtual future<> start(const db::config& cfg) override;
    // Stops passing reloaded certificates to the other shards. The first call waits for a reload in progress.
    future<> stop_reloading();
    virtual future<> stop() override;
    virtual future<> write(audit_sink_set sinks,
                           const audit_info* audit_info,
                           socket_address node_ip,
                           socket_address client_ip,
                           std::optional<db::consistency_level> cl,
                           const sstring& username,
                           bool error) override;
    virtual future<> write_login(audit_sink_set sinks,
                                 const sstring& username,
                                 socket_address node_ip,
                                 socket_address client_ip,
                                 bool error) override;
};

}
