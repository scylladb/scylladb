/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <boost/intrusive/list.hpp>
#include <seastar/http/client.hh>

namespace utils::http {

// The default cap of a pool of streaming downloads (see idle_streams): large,
// because it bounds only the number of sockets - a download needs a connection
// whatever the cap is, and past it one is taken from the download idle longest.
inline constexpr unsigned default_stream_connections = 1024;

// The streaming downloads of a connection pool (an http::client) whose
// responses are open while their readers don't read them.
//
// A streaming download reads its response only as its reader consumes it, so
// the response holds a connection of the pool until it is read to its end -
// also while the reader doesn't read it, which may last long: for example,
// while the reader waits for a connection for another download, or while it
// is saved between pages of a query. Readers which hold all the connections
// of a pool while each waits for one more would wait forever. So while its
// reader doesn't read it, a download is idle, and a request of the pool which
// finds no free connection ends the response of the download idle longest -
// which frees its connection - and the download continues with a new request
// for the rest of its range when its reader reads it again.
class idle_streams {
public:
    class stream {
        using hook_type = boost::intrusive::list_member_hook<boost::intrusive::link_mode<boost::intrusive::auto_unlink>>;
        hook_type _hook;
        friend class idle_streams;
    protected:
        ~stream() = default;
    public:
        // Ends the stream's response, which frees its connection.
        virtual void evict() noexcept = 0;
        void stop_idling() noexcept {
            _hook.unlink();
        }
    };

    explicit idle_streams(seastar::http::client& http) noexcept : _http(http) {}
    // The stream's reader stopped reading it. A request which already waits
    // for a connection then ends the response of the stream idle longest at
    // once.
    void start_idling(stream&) noexcept;
    // Called before a request is sent on the pool, whose cap is given: if no
    // connection is free and no new one may be opened, ends the responses of
    // the streams idle longest - one, unless the cap was lowered below the
    // number of the pool's connections.
    void make_room(unsigned max_connections) noexcept;
    // The number of responses ended to free their connections.
    uint64_t evicted() const noexcept {
        return _evicted;
    }

private:
    void evict_oldest() noexcept;

    seastar::http::client& _http;
    // The idle streams, the one idle longest first.
    boost::intrusive::list<stream,
            boost::intrusive::member_hook<stream, stream::hook_type, &stream::_hook>,
            boost::intrusive::constant_time_size<false>> _idle;
    uint64_t _evicted = 0;
};

} // namespace utils::http
