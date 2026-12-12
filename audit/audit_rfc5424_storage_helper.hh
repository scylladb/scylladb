/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#pragma once

#include <unordered_map>

#include <seastar/core/scheduling.hh>
#include <seastar/core/shared_ptr.hh>

#include "audit/audit.hh"
#include "bytes_ostream.hh"
#include "storage_helper.hh"

namespace audit {

class syslog_tcp_stream;
class syslog_record_batcher;

// Sends each audit record as an RFC 5424 syslog message to a server over TCP, or over TLS when
// audit_rfc5424_encryption_options enables it, through a connection of its own shard.
class audit_rfc5424_storage_helper : public storage_helper {
    sstring _hostname;
    shared_ptr<syslog_tcp_stream> _stream;
    shared_ptr<syslog_record_batcher> _batcher;
    // reused for each record
    bytes_ostream _record;
    // whether each record is preceded by its length, as RFC 5425 frames messages over TLS, instead of followed by a line break
    bool _octet_counting = false;

    future<> send_record();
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
    // Throws audit_exception unless `options` is a valid value of audit_rfc5424_encryption_options whose files can be read.
    static void check_encryption_options(const std::unordered_map<sstring, sstring>& options);
    virtual future<> start(const db::config& cfg) override;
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
