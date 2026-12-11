/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */


#include "object_storage.hh"
#include "gcp_credentials.hh"
#include "object_storage_retry_strategy.hh"

#include <algorithm>
#include <numeric>
#include <deque>

#include <boost/regex.hpp>

#include <seastar/core/align.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/metrics.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/units.hh>
#include <seastar/http/client.hh>
#include <seastar/util/short_streams.hh>

#include "utils/rest/client.hh"
#include "utils/exponential_backoff_retry.hh"
#include "utils/error_injection.hh"
#include "utils/exceptions.hh"
#include "utils/http.hh"
#include "utils/http_idle_streams.hh"
#include "utils/http_client_error_processing.hh"
#include "utils/object_storage_metrics.hh"
#include "utils/overloaded_functor.hh"
#include "utils/assert.hh"

static logger gcp_storage("gcp_storage");

static constexpr uint64_t min_gcp_storage_chunk_size =  256*1024;
static constexpr uint64_t default_gcp_storage_chunk_size =  8*1024*1024;

static constexpr char GCP_OBJECT_SCOPE_READ_ONLY[] = "https://www.googleapis.com/auth/devstorage.read_only";
static constexpr char GCP_OBJECT_SCOPE_READ_WRITE[] = "https://www.googleapis.com/auth/devstorage.read_write";
static constexpr char GCP_OBJECT_SCOPE_FULL_CONTROL[] = "https://www.googleapis.com/auth/devstorage.full_control";

static constexpr char STORAGE_APIS_URI[] = "https://storage.googleapis.com";
static constexpr char APPLICATION_JSON[] = "application/json";
// A cancelled resumable upload is answered with 499, which seastar's status_type
// does not name.
static constexpr int CLIENT_CLOSED_REQUEST = 499;

static constexpr char LOCATION[] = "Location";
static constexpr char CONTENT_RANGE[] = "Content-Range";
static constexpr char RANGE[] = "Range";

using namespace std::string_literals;
using namespace utils::gcp;

// Unlike S3, a 206 without a Content-Range is taken as the range asked for, as
// google-cloud-cpp does (SCYLLADB-4786). A 200 is left to the callers' checks.
static void verify_reply_offset(std::string_view bucket, std::string_view object_name, uint64_t pos, const seastar::http::reply& rep) {
    if (rep._status != seastar::http::reply::status_type::partial_content) {
        return;
    }
    auto header = rep.get_header(CONTENT_RANGE);
    if (header.empty()) {
        return;
    }
    auto answered = utils::http::parse_content_range(header);
    if (!answered || answered->first != pos) {
        throw storage_io_error(EIO, fmt::format("Read of {}:{} at offset {} was answered with Content-Range \"{}\"", bucket, object_name, pos, header));
    }
}

static bool storage_scope_implies(const scopes_type& scopes, const scopes_type& check_for) {
    if (default_scopes_implies_other_scope(scopes, check_for)) {
        return true;
    }
    if (scopes_contains_scope(check_for, GCP_OBJECT_SCOPE_READ_ONLY)) {
        return scopes_contains_scope(scopes, GCP_OBJECT_SCOPE_READ_WRITE) 
            || scopes_contains_scope(scopes, GCP_OBJECT_SCOPE_FULL_CONTROL)
            ;
    }
    if (scopes_contains_scope(check_for, GCP_OBJECT_SCOPE_READ_WRITE)) {
        return scopes_contains_scope(scopes, GCP_OBJECT_SCOPE_FULL_CONTROL);
    }
    return false;
}

static auto parse_rfc3339(const std::string& s) {
    std::chrono::system_clock::time_point t;
    std::istringstream is(s);
    is >> std::chrono::parse("%FT%TZ", t);
    return t;
}

class utils::gcp::storage::client::object_data_sink : public data_sink_impl {
    shared_ptr<impl> _impl;
    std::string _bucket;
    std::string _object_name;
    rjson::value _metadata;
    std::string _session_path;
    std::string _content_type;
    std::deque<temporary_buffer<char>> _buffers;
    uint64_t _accumulated = 0;
    seastar::semaphore_units<> _mem_held;
    bool _closed = false;
    bool _completed = false;
    seastar::named_gate _gate;
    seastar::semaphore _semaphore;
    std::exception_ptr _exception;
    seastar::abort_source* _as;
public:
    object_data_sink(shared_ptr<impl> i, std::string_view bucket, std::string_view object_name, rjson::value metadata, seastar::abort_source* as)
        : _impl(i)
        , _bucket(bucket)
        , _object_name(object_name)
        , _metadata(std::move(metadata))
        , _semaphore(1)
        , _as(as)
    {}
    future<> put(std::span<temporary_buffer<char>> bufs) override {
        for (auto&& buf : bufs) {
            _buffers.emplace_back(std::move(buf));
        }
        co_await maybe_do_upload(false);
    }
    future<> flush() override {
        return maybe_do_upload(true);
    }
    future<> close() override {
        if (!std::exchange(_closed, true)) {
            co_await flush();
            co_await _gate.close();
            try {
                if (!_exception && !_completed) {
                    co_await check_upload();
                }
            } catch (...) {
                _exception = std::current_exception();
            }
            if (_exception) {
                // Cancelling is best effort: whether it fails in remove_upload() itself or
                // in the request under it, the upload's own error is the one the caller
                // needs, so hold it across the cancel and rethrow it below.
                try {
                    co_await remove_upload();
                } catch (...) {
                    gcp_storage.warn("Could not cancel upload of {}:{}: {}", _bucket, _object_name, std::current_exception());
                }
                std::rethrow_exception(std::exchange(_exception, {}));
            }
        }
    }

    size_t buffer_size() const noexcept override {
        // An output_stream allocates its buffers of this size contiguously,
        // so it must not be over the large allocation warning threshold. It
        // needn't be a whole chunk: maybe_do_upload() splits the buffers
        // into uploads whose sizes are multiples of the chunk size.
        return 128 * 1024;
    }

    struct session_status {
        bool completed = false;   // the service finalized the object while we asked
        uint64_t committed = 0;
    };

    future<> acquire_session();
    future<> do_single_upload(std::deque<temporary_buffer<char>>, size_t offset, size_t len, bool final);
    future<> check_upload();
    future<session_status> query_session();
    future<> remove_upload();
    future<> adjust_memory_limit(size_t);
    future<> maybe_do_upload(bool force) {
        auto total = std::accumulate(_buffers.begin(), _buffers.end(), size_t{}, [](size_t s, auto& buf) {
            return s + buf.size();
        });
        if (total == 0 && !force) {
            co_return;
        }

        co_await adjust_memory_limit(total);

        // GCP only allows upload of less than 256k on last chunk
        if (total < min_gcp_storage_chunk_size && !_closed) {
            co_return;
        }
        // avoid uploading unless we accumulate enough data. GCP docs says to
        // try to keep uploads to 8MB or more.
        if (force || total >= default_gcp_storage_chunk_size) {
            auto bufs = std::exchange(_buffers, {});
            auto start = _accumulated;
            auto final = _closed;

            if (!final) {
                // can only write in multiples of 256.
                auto rem = total % min_gcp_storage_chunk_size;
                total -= rem;
                while (rem) {
                    auto& buf = bufs.back();
                    if (buf.size() > rem) {
                        auto keep = buf.size() - rem;
                        _buffers.emplace(_buffers.begin(), buf.share(keep, rem));
                        buf.trim(keep);
                        break;
                    } else {
                        rem -= buf.size();
                        _buffers.emplace(_buffers.begin(), std::move(buf));
                        bufs.pop_back();
                    }
                }
            }
            SCYLLA_ASSERT(std::accumulate(bufs.begin(), bufs.end(), size_t{}, [](size_t s, auto& buf) { return s + buf.size(); }) == total);
            _accumulated += total;
            // allow this in background
            (void)do_single_upload(std::move(bufs), start, total, final);
        }
    }
};

class utils::gcp::storage::client::object_data_source : public seekable_data_source_impl {
    shared_ptr<impl> _impl;
    std::string _bucket;
    std::string _object_name;
    std::string _session_path;
    uint64_t _generation = 0;
    uint64_t _size = 0;
    std::chrono::system_clock::time_point _timestamp;
    seastar::abort_source* _as;

    struct state {
        uint64_t position = 0;
        std::deque<temporary_buffer<char>> buffers;
        seastar::semaphore_units<> limits;

        size_t buffer_size() const {
            return std::accumulate(buffers.begin(), buffers.end(), 0, [](size_t sum, auto& b) { return sum + b.size(); });
        }

        void adjust_lease();

        void adopt(seastar::semaphore_units<> lease) {
            if (limits) {
                limits.adopt(std::move(lease));
            } else {
                limits = std::move(lease);
            }
        }

        void trim() {
            while (!buffers.empty() && buffers.front().empty()) {
                buffers.pop_front();
            }
        }

        auto get(size_t limit) {
            temporary_buffer<char> res;

            if (limit == 0) {
                return res;
            }

            while (!buffers.empty() && res.empty()) {
                auto& buf = buffers.front();
                if (buf.size() > limit) {
                    res = buf.share(0, limit);
                    buf.trim_front(limit);
                } else {
                    res = std::move(buf);
                    buffers.pop_front();
                }
            }
            return res;
        }
    };

    std::unique_ptr<state> _state;

    class hold_state {
        object_data_source& _src;
        std::unique_ptr<state> _state;
    public:
        hold_state(object_data_source& s)
            : _src(s)
            , _state(std::exchange(s._state, {}))
        {
            if (!_state) {
                _state = std::make_unique<state>();
            }
        }
        ~hold_state() {
            // Given back on the exception path too: the position always matches the
            // buffers held, so the caller resumes from where the call got to. Do not
            // gate this on std::uncaught_exceptions(): it is per OS thread, so it is
            // non-zero whenever another seastar::thread on the shard blocks while unwinding.
            _state->adjust_lease();
            _src._state = std::move(_state);
        }
        operator state&() const {
            return *_state;
        }
    };

    future<temporary_buffer<char>> get(size_t limit, state&);
    future<temporary_buffer<char>> skip(uint64_t n, state&);
    future<> seek(uint64_t pos, state&);

public:
    object_data_source(shared_ptr<impl> i, std::string_view bucket, std::string_view object_name, seastar::abort_source* as)
        : _impl(i)
        , _bucket(bucket)
        , _object_name(object_name)
        , _as(as)
    {}
    future<temporary_buffer<char>> get() override;
    future<temporary_buffer<char>> skip(uint64_t n) override;
    future<> read_info();

    future<temporary_buffer<char>> get(size_t limit) override;
    future<temporary_buffer<char>> get_at(uint64_t pos, size_t limit) override;
    future<> seek(uint64_t pos) override;
    future<uint64_t> size() override;
    future<std::chrono::system_clock::time_point> timestamp() override;
};

using body_writer = std::function<future<>(output_stream<char>&&)>;
using writer_and_size = std::pair<body_writer, size_t>;
using body_variant = std::variant<std::string, writer_and_size>;
using handler_func_ex = rest::handler_func_ex;
using headers_type = std::vector<rest::key_value>;

using namespace rest;

class utils::gcp::storage::client::impl {
    std::string _endpoint;
    // Shared so that a refresh suspended in authorize() keeps the credentials it started with
    // when update_credentials() replaces them.
    lw_shared_ptr<google_credentials> _credentials;
    seastar::semaphore _unlimited;
    seastar::semaphore& _limits;
    seastar::http::client _client;
    // The pool of the ranged downloads (ranged_download_source), whose replies
    // hold their connections while their readers don't read them, so many
    // more of them can be open than requests are in flight, and in a shared
    // pool they would starve the other requests. Its cap bounds only the
    // number of sockets (see utils::http::idle_streams).
    seastar::http::client _stream_client;
    unsigned _max_stream_connections = utils::http::default_stream_connections;
    utils::http::idle_streams _idle_downloads{_stream_client};
    uint64_t _read_bytes = 0;
    uint64_t _write_bytes = 0;
    std::optional<utils::http_client_metrics> _metrics;
    std::optional<utils::http_client_metrics> _stream_metrics;
    seastar::metrics::metric_groups _idle_downloads_metrics;
    shared_ptr<seastar::tls::certificate_credentials> _certs;
    seastar::gate _gate;
    future<> authorize(request_wrapper& req, const std::string& scope);
public:
    impl(const utils::http::url_info&, std::optional<google_credentials>, seastar::semaphore*, shared_ptr<seastar::tls::certificate_credentials> creds);
    impl(std::string_view endpoint, std::optional<google_credentials>, seastar::semaphore*, shared_ptr<seastar::tls::certificate_credentials> creds);

    using for_streams = bool_class<struct for_streams_tag>;

    future<> send_with_retry(const std::string& path, const std::string& scope, body_variant, std::string_view content_type, handler_func_ex, httpclient::method_type op, key_values headers = {}, seastar::abort_source* = nullptr);
    // Sends a request as send_with_retry() does, but retries it only as the
    // given strategy says, and fails with the request's failure as it is.
    // A request of a ranged download is sent with for_streams::yes, on the
    // connections of the ranged downloads.
    future<> send(const std::string& path, const std::string& scope, body_variant, std::string_view content_type, handler_func_ex, httpclient::method_type op, key_values headers, const seastar::http::retry_strategy&, seastar::abort_source* = nullptr, for_streams = for_streams::no);
    // Rethrows a request's failure as the storage_io_error which
    // send_with_retry() fails with. A storage_io_error, such as a reply
    // handler's, is rethrown as it is, and so is the gate_closed_exception
    // of a request on a client which is being closed.
    [[noreturn]] static void rethrow_as_storage_error(std::exception_ptr);
    future<> send_with_retry(const std::string& path, const std::string& scope, body_variant, std::string_view content_type, rest::httpclient::handler_func, httpclient::method_type op, key_values headers = {}, seastar::abort_source* = nullptr);
    future<rest::httpclient::result_type> send_with_retry(const std::string& path, const std::string& scope, body_variant, std::string_view content_type, httpclient::method_type op, key_values headers = {}, seastar::abort_source* = nullptr);

    auto get_units(size_t s) const {
        return seastar::get_units(_limits, s);
    }
    auto try_get_units(size_t s) const {
        return seastar::try_get_units(_limits, s);
    }
    utils::http::idle_streams& idle_downloads() noexcept {
        return _idle_downloads;
    }
    future<> set_stream_connections(unsigned n) {
        // Lowering the cap may wait, so close() must wait for it.
        auto holder = _gate.hold();
        _max_stream_connections = n;
        co_await _stream_client.set_maximum_connections(n);
    }
    void count_read_bytes(uint64_t bytes) {
        _read_bytes += bytes;
    }
    void count_write_bytes(uint64_t bytes) {
        _write_bytes += bytes;
    }
    utils::object_storage_bytes bytes() const {
        return {.read = _read_bytes, .written = _write_bytes};
    }
    void register_metrics(utils::object_storage_metrics_labels);
    void update_credentials(std::optional<google_credentials>);
    future<> close();
};

// A file implementation that does stateless HTTP range requests per read_dma
// call, safe for concurrent reads (unlike seekable_data_source_file_impl which
// has non-atomic seek+get).
class utils::gcp::storage::client::readable_file : public file_impl {
    shared_ptr<impl> _impl;
    std::string _bucket;
    std::string _object_name;
    uint64_t _generation = 0;
    uint64_t _size = 0;
    std::chrono::system_clock::time_point _timestamp;
    shard_client_factory _shard_factory;
    seastar::abort_source* _as;

    [[noreturn]] void unsupported() {
        throw std::logic_error("unsupported operation on gcs readable file");
    }

    // Multiple concurrent read_dma coroutines can both see _size == 0 and
    // issue parallel GET-metadata requests.  This is benign: every fetch
    // returns the same immutable object metadata, so whichever write wins
    // leaves the same values.  Same pattern as S3's maybe_update_stats().
    future<> ensure_metadata() {
        if (_size != 0) {
            co_return;
        }
        auto path = fmt::format("/storage/v1/b/{}/o/{}", _bucket, seastar::http::internal::url_encode(_object_name));
        auto res = co_await _impl->send_with_retry(path, GCP_OBJECT_SCOPE_READ_ONLY, ""s, ""s,
                httpclient::method_type::GET, {}, _as);
        if (res.result() != seastar::http::reply::status_type::ok) {
            throw failed_operation(fmt::format("Could not query object {}:{} {}", _bucket, _object_name, res.result()));
        }
        auto item = rjson::parse(std::move(res.body()));
        if (rjson::get<std::string>(item, "kind") != "storage#object"s) {
            throw failed_operation("Malformed query object reply");
        }
        _size = std::stoull(rjson::get<std::string>(item, "size"));
        _generation = std::stoull(rjson::get<std::string>(item, "generation"));
        _timestamp = parse_rfc3339(rjson::get<std::string>(item, "updated"));
    }

public:
    readable_file(shared_ptr<impl> i, std::string_view bucket, std::string_view object_name,
                  shard_client_factory shard_factory, seastar::abort_source* as)
        : _impl(std::move(i))
        , _bucket(bucket)
        , _object_name(object_name)
        , _shard_factory(std::move(shard_factory))
        , _as(as)
    {}

    future<size_t> write_dma(uint64_t, const void*, size_t, io_intent*) override { unsupported(); }
    future<size_t> write_dma(uint64_t, std::vector<iovec>, io_intent*) override { unsupported(); }
    future<> truncate(uint64_t) override { unsupported(); }
    subscription<directory_entry> list_directory(std::function<future<>(directory_entry)>) override { unsupported(); }
    future<> flush() override { return make_ready_future<>(); }
    future<> allocate(uint64_t, uint64_t) override { return make_ready_future<>(); }
    future<> discard(uint64_t, uint64_t) override { return make_ready_future<>(); }

    future<size_t> read_dma(uint64_t pos, void* buffer, size_t len, io_intent*) override {
        co_await ensure_metadata();
        if (pos >= _size) {
            co_return 0;
        }
        auto to_read = std::min<uint64_t>(len, _size - pos);
        auto path = fmt::format("/storage/v1/b/{}/o/{}?ifGenerationMatch={}&alt=media",
                _bucket, seastar::http::internal::url_encode(_object_name), _generation);
        auto range = fmt::format("bytes={}-{}", pos, pos + to_read - 1);
        size_t result = 0;
        co_await _impl->send_with_retry(path, GCP_OBJECT_SCOPE_READ_ONLY, ""s, ""s,
                [&](const seastar::http::reply& rep, seastar::input_stream<char>& in) -> future<> {
                    if (rep._status != seastar::http::reply::status_type::ok
                            && rep._status != seastar::http::reply::status_type::partial_content) {
                        throw failed_operation(fmt::format("Could not read object {}:{} ({}/{} - {})",
                                _bucket, _object_name, pos, _size, int(rep._status)));
                    }
                    verify_reply_offset(_bucket, _object_name, pos, rep);
                    auto status = rep._status;
                    utils::get_local_injector().inject("gcp_client_whole_object_reply", [&status] {
                        status = seastar::http::reply::status_type::ok;
                    });
                    // 200 means the reply carries the whole object rather than the
                    // range, and copying its first to_read bytes would give the right
                    // count from the wrong offset. A request that already covers the
                    // whole object is answered this way legitimately.
                    if (status == seastar::http::reply::status_type::ok && (pos != 0 || to_read != _size)) {
                        throw storage_io_error(EIO, fmt::format("Read of {}:{} answered the whole object for the {} bytes asked for at offset {}"
                            , _bucket, _object_name, to_read, pos
                        ));
                    }
                    auto bufs = co_await util::read_entire_stream(in);
                    auto dst = reinterpret_cast<char*>(buffer);
                    for (auto& buf : bufs) {
                        auto n = std::min(buf.size(), len - result);
                        std::copy_n(buf.get(), n, dst + result);
                        result += n;
                        _impl->count_read_bytes(n);
                    }
                },
                httpclient::method_type::GET,
                rest::key_values({{ RANGE, range }}),
                _as);
        co_return result;
    }

    future<size_t> read_dma(uint64_t pos, std::vector<iovec> iov, io_intent*) override {
        size_t total_len = 0;
        for (auto& v : iov) {
            total_len += v.iov_len;
        }
        temporary_buffer<char> buf(total_len);
        auto n = co_await read_dma(pos, buf.get_write(), total_len, nullptr);
        size_t off = 0;
        for (auto& v : iov) {
            auto sz = std::min(v.iov_len, n - off);
            if (sz == 0) {
                break;
            }
            std::copy_n(buf.get() + off, sz, reinterpret_cast<char*>(v.iov_base));
            off += sz;
        }
        co_return off;
    }

    future<temporary_buffer<uint8_t>> dma_read_bulk(uint64_t offset, size_t range_size, io_intent* intent) override {
        temporary_buffer<uint8_t> buf(range_size);
        auto n = co_await read_dma(offset, buf.get_write(), range_size, intent);
        buf.trim(n);
        co_return buf;
    }

    future<uint64_t> size() override {
        co_await ensure_metadata();
        co_return _size;
    }

    future<struct stat> stat() override {
        co_await ensure_metadata();
        struct stat ret = {};
        ret.st_nlink = 1;
        ret.st_mode = S_IFREG | S_IRUSR | S_IRGRP | S_IROTH;
        ret.st_size = _size;
        ret.st_blksize = 1 << 10;
        ret.st_blocks = _size >> 9;
        ret.st_mtime = std::chrono::system_clock::to_time_t(_timestamp);
        ret.st_ctime = ret.st_mtime;
        co_return ret;
    }

    std::unique_ptr<file_handle_impl> dup() override {
        if (!_shard_factory) {
            throw std::logic_error("dup() not supported: no shard factory provided");
        }
        class gcs_file_handle_impl : public file_handle_impl {
            shard_client_factory _factory;
            std::string _bucket;
            std::string _object_name;
        public:
            gcs_file_handle_impl(shard_client_factory f, std::string bucket, std::string object_name)
                : _factory(std::move(f))
                , _bucket(std::move(bucket))
                , _object_name(std::move(object_name))
            {}
            std::unique_ptr<file_handle_impl> clone() const override {
                return std::make_unique<gcs_file_handle_impl>(_factory, _bucket, _object_name);
            }
            shared_ptr<file_impl> to_file() && override {
                auto cl = _factory();
                // _as is nullptr because abort_source is shard-local; the
                // dup'd file will live on a different shard.  Same as S3.
                return seastar::make_shared<readable_file>(cl->_impl, _bucket, _object_name, _factory, nullptr);
            }
        };
        return std::make_unique<gcs_file_handle_impl>(_shard_factory, _bucket, _object_name);
    }

    future<> close() override {
        return make_ready_future<>();
    }
};

future<> storage::client::impl::authorize(request_wrapper& req, const std::string& scope) {
    if (auto credentials = _credentials) {
        co_await credentials->refresh(scope, &storage_scope_implies, _certs);
        req.add_header(utils::gcp::AUTHORIZATION, format_bearer(credentials->token));
    }
}

utils::gcp::storage::client::impl::impl(const utils::http::url_info& url, std::optional<google_credentials> c, seastar::semaphore* memory, shared_ptr<seastar::tls::certificate_credentials> certs)
    : _endpoint(url.host)
    , _credentials(c ? make_lw_shared<google_credentials>(std::move(*c)) : nullptr)
    , _unlimited(seastar::semaphore::max_counter())
    , _limits(memory ? *memory : _unlimited)
    , _client(std::make_unique<utils::http::dns_connection_factory>(url.host, url.port, url.is_https(), gcp_storage, certs), 100, seastar::http::client::retry_requests::yes)
    , _stream_client(std::make_unique<utils::http::dns_connection_factory>(url.host, url.port, url.is_https(), gcp_storage, certs), utils::http::default_stream_connections, seastar::http::client::retry_requests::yes)
{}

utils::gcp::storage::client::impl::impl(std::string_view endpoint, std::optional<google_credentials> c, seastar::semaphore* memory, shared_ptr<seastar::tls::certificate_credentials> certs)
    : impl(utils::http::parse_simple_url(endpoint.empty() ? STORAGE_APIS_URI : endpoint), std::move(c), memory, std::move(certs))
{}

using status_type = seastar::http::reply::status_type;

static std::string get_gcp_error_message(std::string_view body) {
    if (!body.empty()) {
        try {
            auto json = rjson::parse(body);
            if (auto* error = rjson::find(json, "error")) {
                if (auto msg = rjson::get_opt<std::string>(*error, "message")) {
                    return *msg;
                }
            }
        } catch (...) {
        }
    }
    return "no info";
}

static future<std::string> get_gcp_error_message(input_stream<char>& in) {
    auto s = co_await util::read_entire_stream_contiguous(in);
    co_return get_gcp_error_message(s);
}

utils::gcp::storage::storage_error::storage_error(const std::string& msg)
    : std::runtime_error(msg)
    , _status(-1)
{}

utils::gcp::storage::storage_error::storage_error(int status, const std::string& msg)
    : std::runtime_error(fmt::format("{}: {}", status, msg))
    , _status(status)
{}

using namespace seastar::http;
using namespace std::chrono_literals;

/**
 * Performs a REST post/put/get with credential refresh, retried as the given
 * strategy says. Fails with the request's failure as it is (see
 * rethrow_as_storage_error()).
 */
future<>
utils::gcp::storage::client::impl::send(const std::string& path, const std::string& scope, body_variant body, std::string_view content_type, handler_func_ex handler, httpclient::method_type op, key_values headers, const seastar::http::retry_strategy& retry_strategy, seastar::abort_source* as, for_streams streams) {
    // Held for the whole request. close() waits for the gate before closing
    // the http clients, so no http connection can outlive them.
    auto holder = _gate.hold();
    rest::request_wrapper req(_endpoint);
    req.target(path);
    req.method(op);

    for (auto& [k,v] : headers) {
        req.add_header(k, v);
    }

    std::visit(overloaded_functor {
        [&](const std::string& s) { req.content(content_type, s); },
        [&](const writer_and_size& ws) { req.content(content_type, ws.first, ws.second); }
    }, body);

    // GCP storage requires this even if content is empty
    req.add_header("Content-Length", std::to_string(req.request().content_length));

    gcp_storage.trace("Sending: {}", redacted_request_type {
        req,
        bearer_filter()
    });

    try {
        co_await authorize(req, scope);
    } catch (...) {
        // just disregard the failure, we will retry below in the wrapped handler
        gcp_storage.warn("Could not get an access token, sending the request without one: {}", std::current_exception());
    }
    auto wrapped_handler = [this, handler = std::move(handler), &req, scope](const reply& rep, input_stream<char>& in) -> future<> {
        auto _in = std::move(in);
        auto status_class = reply::classify_status(rep._status);
        /*
         * Surprisingly Google Cloud Storage (GCS) commonly returns HTTP 308 during resumable uploads, including when you use PUT. This is expected behavior and
         * not an error. The 308 tells the client to continue the upload at the same URL without changing the method or body, which is exactly how GCS’s
         * resumable upload protocol works.
         */
        if (status_class != reply::status_class::informational && status_class != reply::status_class::success &&
            rep._status != status_type::permanent_redirect && int(rep._status) != CLIENT_CLOSED_REQUEST) {
            if (rep._status == status_type::unauthorized) {
                gcp_storage.warn("Request to failed with status {}. Refreshing credentials.", rep._status);
                // Drop the rejected token even if it has not expired here, or refresh() hands it
                // out again. A different token was already refreshed by another request.
                if (_credentials && req.request().get_header(utils::gcp::AUTHORIZATION) == format_bearer(_credentials->token)) {
                    _credentials->token = {};
                }
                co_await authorize(req, scope);
            }
            auto content = co_await util::read_entire_stream_contiguous(_in);
            auto error_msg = get_gcp_error_message(std::string_view(content));
            gcp_storage.debug("Got unexpected response status: {}, content: {}", rep._status, content);
            co_await coroutine::return_exception_ptr(std::make_exception_ptr(httpd::unexpected_status_error(rep._status)));
            }

        std::exception_ptr eptr;
        try {
            // TODO: rename the fault injection point to something more generic
            if (utils::get_local_injector().enter("s3_client_fail_authorization")) {
                throw httpd::unexpected_status_error(status_type::unauthorized);
            }
            co_await handler(rep, _in);
        } catch (...) {
            eptr = std::current_exception();
        }
        if (eptr) {
            co_await coroutine::return_exception_ptr(std::move(eptr));
        }
    };

    co_await utils::get_local_injector().inject("gcp_storage_stall_requests", std::chrono::milliseconds(150));

    if (streams) {
        // A connection may be held by a ranged download whose reader doesn't
        // read it. If no connection is free, end such a download, rather than
        // wait for its reader, which may itself wait for a connection.
        _idle_downloads.make_room(_max_stream_connections);
    }
    co_await rest::simple_send(streams ? _stream_client : _client, req, wrapped_handler, &retry_strategy, as);
}

void utils::gcp::storage::client::impl::rethrow_as_storage_error(std::exception_ptr ex) {
    try {
        std::rethrow_exception(std::move(ex));
    } catch (const storage_io_error&) {
        throw;
    } catch (const gate_closed_exception&) {
        // The client is being closed, on shutdown: callers take this as a
        // shutdown, rather than as a failure of the object store.
        throw;
    } catch (const httpd::unexpected_status_error& e) {
        auto status = e.status();

        if (reply::classify_status(status) == reply::status_class::redirection || status == reply::status_type::not_found) {
            throw storage_io_error{ENOENT, format("GCP object doesn't exist ({})", status)};
        }
        if (status == reply::status_type::forbidden || status == reply::status_type::unauthorized) {
            throw storage_io_error{EACCES, format("GCP access denied ({})", status)};
        }

        throw storage_io_error{EIO, format("GCP request failed with ({})", status)};
    } catch (...) {
        throw storage_io_error{EIO, format("GCP error ({:t})", std::current_exception())};
    }
}

/**
 * Performs a REST post/put/get with credential refresh/retry.
 */
future<>
utils::gcp::storage::client::impl::send_with_retry(const std::string& path, const std::string& scope, body_variant body, std::string_view content_type, handler_func_ex handler, httpclient::method_type op, key_values headers, seastar::abort_source* as) {
    object_storage_retry_strategy retry_strategy(10,10ms,10000ms, as);
    std::exception_ptr ex;
    try {
        co_await send(path, scope, std::move(body), content_type, std::move(handler), op, std::move(headers), retry_strategy, as);
    } catch (...) {
        ex = std::current_exception();
    }
    if (ex) {
        rethrow_as_storage_error(std::move(ex));
    }
}

future<> 
utils::gcp::storage::client::impl::send_with_retry(const std::string& path, const std::string& scope, body_variant body, std::string_view content_type, rest::httpclient::handler_func f, httpclient::method_type op, key_values headers, seastar::abort_source* as) {
    co_await send_with_retry(path, scope, std::move(body), content_type, [f](const seastar::http::reply& rep, seastar::input_stream<char>& in) -> future<> {
        // ensure these are on our coroutine frame.
        auto& resp_handler = f;
        auto result = co_await util::read_entire_stream_contiguous(in);
        resp_handler(rep, result);
    }, op, headers, as);
}

future<rest::httpclient::result_type> 
utils::gcp::storage::client::impl::send_with_retry(const std::string& path, const std::string& scope, body_variant body, std::string_view content_type, httpclient::method_type op, key_values headers, seastar::abort_source* as) {
    rest::httpclient::result_type res;
    co_await send_with_retry(path, scope, std::move(body), content_type, [&res](const seastar::http::reply& r, std::string_view body)  {
        gcp_storage.trace("{}", body);
        res.reply._status = r._status;
        res.reply._content = sstring(body);
        res.reply._headers = r._headers;
        res.reply._version = r._version;
    }, op, headers, as);
    co_return res;
}

void utils::gcp::storage::client::impl::register_metrics(utils::object_storage_metrics_labels labels) {
    namespace sm = seastar::metrics;
    auto stream_labels = labels;
    stream_labels.class_name += ":streams";
    std::vector<sm::label_instance> stream_label_set{sm::label("type")(stream_labels.type),
            sm::label("endpoint")(stream_labels.endpoint), sm::label("class")(stream_labels.class_name)};
    _metrics.emplace(_client, std::move(labels));
    _stream_metrics.emplace(_stream_client, std::move(stream_labels));
    try {
        _idle_downloads_metrics.add_group("object_storage", {
            sm::make_counter("evicted_downloads", [this] { return _idle_downloads.evicted(); },
                    sm::description("Total number of downloads whose responses were ended while their readers didn't read them, "
                            "to free their connections for other requests"), stream_label_set)(sm::skip_when_empty::yes),
        });
    } catch (const sm::double_registration&) {
        // As in utils::http_client_metrics, which logs it.
    }
}

void utils::gcp::storage::client::impl::update_credentials(std::optional<google_credentials> c) {
    _credentials = c ? make_lw_shared<google_credentials>(std::move(*c)) : nullptr;
}

future<> utils::gcp::storage::client::impl::close() {
    co_await _gate.close();
    co_await _client.close();
    co_await _stream_client.close();
}

// Get an upload session for the given object
// See https://cloud.google.com/storage/docs/resumable-uploads
// See https://cloud.google.com/storage/docs/performing-resumable-uploads
future<> utils::gcp::storage::client::object_data_sink::acquire_session() {
    std::string body;
    if (!_metadata.IsNull()) {
        body = rjson::print(_metadata);
    }
    auto path = fmt::format("/upload/storage/v1/b/{}/o?uploadType=resumable&name={}"
        , _bucket
        , seastar::http::internal::url_encode(_object_name)
    );

    auto reply = co_await _impl->send_with_retry(path
        , GCP_OBJECT_SCOPE_READ_WRITE
        , std::move(body)
        , APPLICATION_JSON
        , httpclient::method_type::POST
        , {}
        , _as
    );

    if (reply.result() != status_type::ok) {
        throw failed_operation(int(reply.result()), get_gcp_error_message(reply.body()));
    }
    std::string location = reply.reply._headers[LOCATION];
    gcp_storage.debug("Upload {}/{} -> session uri {}", _bucket, _object_name, location);
    _session_path = utils::http::parse_simple_url(location).path;
}

static const boost::regex range_ex("bytes=(\\d+)-(\\d+)");

static bool parse_response_range(const seastar::http::reply& r, uint64_t& first, uint64_t& last) {
    auto& res_headers = r._headers;
    auto i = res_headers.find(RANGE);
    if (i == res_headers.end()) {
        return false;
    }

    boost::smatch m;
    std::string tmp(i->second);
    if (!boost::regex_match(tmp, m, range_ex)) {
        return false;
    }
    first = std::stoull(m[1].str());
    last = std::stoull(m[2].str());

    return true;
}

future<> utils::gcp::storage::client::object_data_sink::adjust_memory_limit(size_t total) {
    auto held = _mem_held.count();
    if (held < total) {
        auto want = align_up(total, min_gcp_storage_chunk_size) - held;

        if (held == 0) {
            // first put into buffer queue. enforce.
            _mem_held = co_await _impl->get_units(want);
        } else {
            // try to get units to cover the bulk of buffers
            // but if we fail, we accept it and try to get by
            // with the lease we have. If we get here we should
            // have at least 256k in our lease, and will in fact do
            // a write, so data should get released.
            auto h = _impl->try_get_units(want);
            if (h) {
                _mem_held.adopt(std::move(*h));
            }
        }
    }
} 

// Write a chunk to the dest object
// See https://cloud.google.com/storage/docs/resumable-uploads
// See https://cloud.google.com/storage/docs/performing-resumable-uploads
future<> utils::gcp::storage::client::object_data_sink::do_single_upload(std::deque<temporary_buffer<char>> bufs, size_t offset, size_t len, bool final) {
    // always take the whole memory lease. This might be more or less than what we actually release
    // but we only ever leave sub-256k amount of data in queue, and we want the next
    // put to enforce waiting for a full 8M lease...
    auto mine_held = std::exchange(_mem_held, {});

    // Ensure to block close from completing
    auto h = _gate.hold();
    // Enforce our concurrency constraints
    auto sem_units = co_await seastar::get_units(_semaphore, 1);

    if (_exception) {
        // An earlier chunk failed while this one waited its turn, so the session is not
        // where this chunk expects it to be.
        gcp_storage.debug("{}:{} skipping the chunk at {} after an earlier failure", _bucket, _object_name, offset);
        co_return;
    }

    // our file range. if the sink was closed, we can set the
    // final size, otherwise, leave it open (*)
    auto last = offset + std::max(len, size_t(1)) - 1; // inclusive.
    auto end = offset + len;

    // A server that keeps not advancing would otherwise spin here. The bound covers the
    // whole loop, so it does not matter which branch below decided not to move `offset`.
    constexpr unsigned max_stalled = 10;
    unsigned stalled = 0;
    auto progress_at = offset;

    for (;;) {
        // A zero-length chunk names no bytes, so it must not name a last byte:
        // "bytes 0-0/0" claims byte 0 exists in an object declared to be empty,
        // and GCS rejects it with 400. "bytes */<total>" is the documented form
        // for finalizing a session without sending data. This covers both a
        // genuinely empty object and the case where earlier writes happened to
        // drain the buffer exactly, leaving nothing for the final chunk.
        auto range = len == 0
            ? fmt::format("bytes */{}", end)
            : fmt::format("bytes {}-{}/{}"
                , offset // first byte
                , last // last byte
                , final ? std::to_string(end) : "*"s
            );

        try {
            if (offset != progress_at) {
                progress_at = offset;
                stalled = 0;
            } else if (stalled++ == max_stalled) {
                throw failed_upload_error(308, fmt::format("{}:{} made no progress at offset {} in {} attempts"
                    , _bucket, _object_name, offset, stalled
                ));
            }

            if (_session_path.empty()) {
                co_await acquire_session();
            }

            gcp_storage.debug("{}:{} write range {}-{}", _bucket, _object_name, offset, offset+len);

            auto res = co_await _impl->send_with_retry(_session_path
                , GCP_OBJECT_SCOPE_READ_WRITE
                , std::make_pair([&](output_stream<char>&& os_in) -> future<> {
                    auto os = std::move(os_in);
                    for (auto& buf : bufs) {
                        co_await os.write(buf.share());
                    }
                    co_await os.flush();
                    co_await os.close();
                }, len)
                , ""s // no content type
                , httpclient::method_type::PUT
                , rest::key_values({ { CONTENT_RANGE, range } })
                , _as
            );

            switch (res.result()) {
            case status_type::ok:
            case status_type::created:
                _completed = true;
                _impl->count_write_bytes(len);
                gcp_storage.debug("{}:{} completed ({} bytes)", _bucket, _object_name, offset+len);
                co_return; // done and happy
            default:
                if (int(res.result()) == 308) {
                    // A Range on a 308 reports what the session holds, counted from byte 0. It
                    // never describes this chunk, so its absence says only that we do not know
                    // where the session stands - ask instead of assuming the chunk was dropped.
                    // https://docs.cloud.google.com/storage/docs/performing-resumable-uploads
                    uint64_t first = 0, new_last = 0;
                    uint64_t committed = 0;

                    if (parse_response_range(res.reply, first, new_last)) {
                        committed = new_last + 1;
                    } else if (len == 0) {
                        // the "bytes */<total>" finalize names no chunk to resend; leave the
                        // session where it is and let check_upload() settle the object
                        committed = offset;
                    } else {
                        auto status = co_await query_session();
                        if (status.completed) {
                            _impl->count_write_bytes(len);
                            co_return;
                        }
                        committed = status.committed;
                    }

                    if (committed < offset) {
                        // The session lost bytes it had already acknowledged, and
                        // maybe_do_upload() released the buffers holding them, so the upload
                        // can never be made contiguous again.
                        throw failed_upload_error(int(res.result()), fmt::format("{}:{} session holds {} bytes, behind the chunk at offset {}"
                            , _bucket, _object_name, committed, offset
                        ));
                    }

                    auto acknowledged = committed - offset;

                    if (acknowledged < len) {
                        auto written = acknowledged;

                        gcp_storage.debug("{}:{} session holds {} bytes, {} of the chunk at {}"
                            , _bucket, _object_name, committed, acknowledged, offset
                        );

                        if (!final && (len - written) < min_gcp_storage_chunk_size) {
                            written = len - std::min(min_gcp_storage_chunk_size, len);
                        }

                        // The rewind above can put some acknowledged bytes back in
                        // the queue to keep the next chunk aligned, so they go over
                        // the wire twice. Count the bytes the object keeps, once.
                        _impl->count_write_bytes(written);

                        auto to_remove = written;
                        while (to_remove) {
                            auto& buf = bufs.front();
                            auto size = std::min(to_remove, buf.size());
                            buf.trim_front(size);
                            if (buf.empty()) {
                                bufs.pop_front();
                            }
                            to_remove -= size;
                        }
                        offset += written;
                        len -= written;
                        auto total = std::accumulate(bufs.begin(), bufs.end(), size_t{}, [](size_t s, auto& buf) {
                            return s + buf.size();
                        });
                        SCYLLA_ASSERT(len == total);
                        continue;
                    }
                    // the whole chunk landed
                    _impl->count_write_bytes(len);
                    gcp_storage.debug("{}:{} chunk {}:{} done", _bucket, _object_name, offset, offset+len);
                    co_return;
                }
                throw failed_upload_error(int(res.result()), get_gcp_error_message(res.body()));
            }
        } catch (...) {
            _exception = std::current_exception();
            gcp_storage.warn("Exception in upload of {}:{} ({}/{}): {}"
                , _bucket
                , _object_name
                , offset
                , len
                , _exception
            );
            break;
        }
    }
}

// Check/close the final object.
future<> utils::gcp::storage::client::object_data_sink::check_upload() {
    // Now we know the final size. Set it in range
    auto range = fmt::format("bytes */{}", _accumulated);

    auto res = co_await _impl->send_with_retry(_session_path
        , GCP_OBJECT_SCOPE_READ_WRITE
        , ""s
        , APPLICATION_JSON
        , httpclient::method_type::PUT
        , rest::key_values({ { CONTENT_RANGE, range } })
        , _as
    );

    switch (res.result()) {
    case status_type::ok:
    case status_type::created:
        _completed = true;
        gcp_storage.debug("{}:{} completed ({})", _bucket, _object_name, _accumulated);
        co_return; // done and happy
    default:
        throw failed_upload_error(int(res.result()), fmt::format("{}:{} incomplete. ({}): {}"
            , _bucket, _object_name, res.reply._headers[RANGE]
            , get_gcp_error_message(res.body())
        ));
    }
}

// Ask the service where the session stands. Unlike an upload reply, a 308 here with no
// Range does mean the session holds nothing.
// https://docs.cloud.google.com/storage/docs/performing-resumable-uploads#status-check
future<utils::gcp::storage::client::object_data_sink::session_status>
utils::gcp::storage::client::object_data_sink::query_session() {
    auto res = co_await _impl->send_with_retry(_session_path
        , GCP_OBJECT_SCOPE_READ_WRITE
        , ""s
        , APPLICATION_JSON
        , httpclient::method_type::PUT
        , rest::key_values({ { CONTENT_RANGE, "bytes */*"s } })
        , _as
    );

    switch (res.result()) {
    case status_type::ok:
    case status_type::created:
        // the service finalized the object while we were asking
        _completed = true;
        gcp_storage.debug("{}:{} completed while querying the session", _bucket, _object_name);
        co_return session_status{.completed = true};
    case status_type::permanent_redirect: {
        uint64_t first = 0, last = 0;
        auto held = parse_response_range(res.reply, first, last) ? last + 1 : 0;
        gcp_storage.debug("{}:{} session holds {} bytes", _bucket, _object_name, held);
        co_return session_status{.committed = held};
    }
    default:
        throw failed_upload_error(int(res.result()),
                                  fmt::format("{}:{} could not query the session: {}", _bucket, _object_name, get_gcp_error_message(res.body())));
    }
}

// https://cloud.google.com/storage/docs/performing-resumable-uploads#cancel-upload
future<> utils::gcp::storage::client::object_data_sink::remove_upload() {
    if (_completed || _session_path.empty()) {
        co_return;
    }

    gcp_storage.debug("Removing incomplete upload {}:{} ({})", _bucket, _object_name, _session_path);

    auto res = co_await _impl->send_with_retry(_session_path
        , GCP_OBJECT_SCOPE_READ_WRITE
        , ""s
        , APPLICATION_JSON
        , httpclient::method_type::DELETE
        , {}
        , _as
    );

    switch (int(res.result())) {
    case CLIENT_CLOSED_REQUEST:
        gcp_storage.debug("Upload of {}:{} removed ({})", _bucket, _object_name, _session_path);
        co_return; // done and happy
    default:
        // Only close() cancels, and only once the upload has already failed, so there is
        // no caller left for this status to be reported to. Warn and let the upload's own
        // error stand.
        gcp_storage.warn("Failed to remove broken upload of {}:{} ({})", _bucket, _object_name, get_gcp_error_message(res.body()));
        break;
    }
}

// Read a single buffer from the source object
future<temporary_buffer<char>> utils::gcp::storage::client::object_data_source::get(size_t limit, state& s) {
    // If we don't know the source size yet, get the info from server
    if (_size == 0) {
        co_await read_info();
    }

    s.trim();

    // If we don't have buffers to give, try getting one from server
    if (s.buffers.empty()) {
        auto to_read = std::min(_size - s.position, limit);

        // to_read == 0 -> eof
        if (to_read != 0) {
            gcp_storage.debug("Reading object {}:{} ({}-{}/{})", _bucket, _object_name, s.position, s.position+to_read, _size);

            auto lease = _impl->try_get_units(to_read);
            if (lease) {
                s.adopt(std::move(*lease));
            } else {
                // If we can't get a lease to cover this read, don't wait, as this
                // could cause deadlock in higher layers, but instead adjust the
                // size down to decrease memory pressure.
                to_read = std::min(to_read, min_gcp_storage_chunk_size);
                gcp_storage.debug("Reading object (adjusted) {}:{} ({}-{}/{})", _bucket, _object_name, s.position, s.position+to_read, _size);
            }

            // Ensure we read from the same generation as we queried in read_info. Note: mock server ignores this.
            auto path = fmt::format("/storage/v1/b/{}/o/{}?ifGenerationMatch={}&alt=media"
                , _bucket
                , seastar::http::internal::url_encode(_object_name)
                , _generation
            );
            auto range = fmt::format("bytes={}-{}", s.position, s.position+to_read-1); // inclusive range

            co_await _impl->send_with_retry(path
                , GCP_OBJECT_SCOPE_READ_ONLY
                , ""s
                , ""s
                , [&](const seastar::http::reply& rep, seastar::input_stream<char>& in) -> future<> {
                    if (rep._status != status_type::ok && rep._status != status_type::partial_content) {
                        throw failed_operation(fmt::format("Could not read object {}: {} ({}-{}/{} - {})", _bucket, _object_name, s.position, s.position+to_read, _size, int(rep._status)));
                    }
                    // Before anything is committed, like the length checks below.
                    verify_reply_offset(_bucket, _object_name, s.position, rep);
                    auto status = rep._status;
                    utils::get_local_injector().inject("gcp_source_whole_object_reply", [&status] {
                        status = status_type::ok;
                    });
                    // Before reading, because read_entire_stream() below accumulates
                    // whatever arrives into the shared buffers, past the memory lease
                    // taken for to_read. 200 means the reply carries the whole object,
                    // which for a Data file is gigabytes, starting at offset zero rather
                    // than at s.position. A request that already covers the whole
                    // object is answered this way legitimately.
                    if (status == status_type::ok && (s.position != 0 || to_read != _size)) {
                        throw storage_io_error(EIO, fmt::format("Read of {}:{} answered the whole object for the {} bytes asked for at offset {} of {}",
                                _bucket, _object_name, to_read, s.position, _size));
                    }
                    // send_with_retry() re-runs this handler on every attempt.
                    // Nothing is appended before read_entire_stream() returns, so an
                    // attempt that fails leaves the shared state as it found it.
                    // ensure these are on our coroutine frame.
                    auto bufs = co_await util::read_entire_stream(in);
                    auto got = std::accumulate(bufs.cbegin(), bufs.cend(), 0ul, [](size_t init, auto& buf) {
                        return init + buf.size();
                    });
                    utils::get_local_injector().inject("gcp_source_short_range", [&got] {
                        // Drop a byte once the range has been read whole, standing in
                        // for a reply that described a shorter range than the one asked
                        // for. That is not a truncation and not retryable, so it has to
                        // reach the check below.
                        got -= got > 0 ? 1 : 0;
                    });
                    // Before the buffers are committed, so a reply this rejects leaves
                    // the shared state untouched whatever the caller does next.
                    // to_read never runs past the end of the object, so a satisfiable
                    // range that came back whole came back complete. Anything else
                    // means the reply described a different range than the one asked
                    // for, which is not something a retry can fix, and an empty one
                    // would also read as end of stream. Only the length is checked here;
                    // where the bytes start is in Content-Range (SCYLLADB-4786).
                    if (got != to_read) {
                        throw storage_io_error(EIO, fmt::format("Read of {}:{} answered {} bytes for the {} bytes asked for at offset {} of {}",
                                _bucket, _object_name, got, to_read, s.position, _size));
                    }
                    auto old = s.position;
                    for (auto&& buf : bufs) {
                        // deque's push is strongly exception safe, so either the
                        // state takes the bytes and the position moves, or neither
                        // happens.
                        auto n = buf.size();
                        s.buffers.emplace_back(std::move(buf));
                        s.position += n;
                        _impl->count_read_bytes(n);
                    }
                    gcp_storage.debug("Read object {}:{} ({}-{}/{})", _bucket, _object_name, old, s.position, _size);
                }
                , httpclient::method_type::GET
                , rest::key_values({ { RANGE, range } })
                , _as
            );
        }
    }

    co_return s.get(limit);
}

future<temporary_buffer<char>> utils::gcp::storage::client::object_data_source::get(size_t limit) {
    hold_state h(*this);
    co_return co_await get(limit, h);
}

future<temporary_buffer<char>> utils::gcp::storage::client::object_data_source::get_at(uint64_t pos, size_t limit) {
    hold_state h(*this);
    co_await seek(pos, h);
    co_return co_await get(limit, h);
}

future<temporary_buffer<char>> utils::gcp::storage::client::object_data_source::get() {
    // If we don't have buffers to give, try getting one from server
    co_return co_await get(default_gcp_storage_chunk_size);
}

future<> utils::gcp::storage::client::object_data_source::seek(uint64_t pos, state& s) {
    if (_size == 0) {
        co_await read_info();
    }
    auto buf_size = s.buffer_size();
    SCYLLA_ASSERT(buf_size <= s.position);
    auto read_pos = s.position - buf_size;
    if (pos < read_pos || pos >= s.position) {
        s.buffers.clear();
        s.position = std::min(pos, _size);
        co_return;
    }
    auto n = pos - read_pos;
    // Drop superfluous cache
    while (n > 0 && !s.buffers.empty()) {
        auto m = std::min(n, s.buffers.front().size());
        s.buffers.front().trim_front(m);
        if (s.buffers.front().empty()) {
            s.buffers.pop_front();
        }
        n -= m;
    }
}

future<> utils::gcp::storage::client::object_data_source::seek(uint64_t pos) {
    hold_state h(*this);
    co_return co_await seek(pos, h);
}

void utils::gcp::storage::client::object_data_source::state::adjust_lease() {
    auto total = buffer_size();
    if (total < limits.count()) {
        limits.return_units(limits.count() - total);
    }
}

future<uint64_t> utils::gcp::storage::client::object_data_source::size() {
    if (_size == 0) {
        co_await read_info();
    }
    co_return _size;
}

future<std::chrono::system_clock::time_point> utils::gcp::storage::client::object_data_source::timestamp() {
    if (_timestamp.time_since_epoch().count() == 0) {
        co_await read_info();
    }
    co_return _timestamp;
}

future<temporary_buffer<char>> utils::gcp::storage::client::object_data_source::skip(uint64_t n, state& s) {
    auto buf_size = s.buffer_size();
    SCYLLA_ASSERT(buf_size <= s.position);
    auto read_pos = s.position - buf_size;
    auto new_pos = read_pos + n;
    co_await seek(new_pos, s);
    // seek() clamps position to _size, so if the requested
    // position exceeds _size we are skipping past EOF.
    if (new_pos > _size) {
        throw std::runtime_error("premature end of stream");
    }
    s.adjust_lease();
    // And get the next buffer
    co_return co_await get(default_gcp_storage_chunk_size, s);
}

future<temporary_buffer<char>> utils::gcp::storage::client::object_data_source::skip(uint64_t n) {
    hold_state h(*this);
    co_return co_await skip(n, h);
}

future<> utils::gcp::storage::client::object_data_source::read_info() {
    gcp_storage.debug("Read info {}:{}", _bucket, _object_name);

    auto path = fmt::format("/storage/v1/b/{}/o/{}", _bucket, seastar::http::internal::url_encode(_object_name));

    auto res = co_await _impl->send_with_retry(path
        , GCP_OBJECT_SCOPE_READ_ONLY
        , ""s
        , ""s
        , httpclient::method_type::GET
        , {}
        , _as
    );

    if (res.result() != status_type::ok) {
        throw failed_operation(fmt::format("Could not query object {}:{} {}", _bucket, _object_name, res.result()));
    }

    auto item = rjson::parse(std::move(res.body()));
    // Ensure we got the info we asked for/expect
    if (rjson::get<std::string>(item, "kind") != "storage#object"s) {
        throw failed_operation("Malformed query object reply");
    }

    _size = std::stoull(rjson::get<std::string>(item, "size"));
    _generation = std::stoull(rjson::get<std::string>(item, "generation"));
    _timestamp = parse_rfc3339(rjson::get<std::string>(item, "updated"));
}

utils::gcp::storage::client::client(std::string_view endpoint, std::optional<google_credentials> c, shared_ptr<seastar::tls::certificate_credentials> certs)
    : _impl(seastar::make_shared<impl>(endpoint, std::move(c), nullptr, std::move(certs)))
{}

utils::gcp::storage::client::client(std::string_view endpoint, std::optional<google_credentials> c, seastar::semaphore& memory, shared_ptr<seastar::tls::certificate_credentials> certs)
    : _impl(seastar::make_shared<impl>(endpoint, std::move(c), &memory, std::move(certs)))
{}

utils::gcp::storage::client::~client() = default;


future<> utils::gcp::storage::client::create_bucket(std::string_view project, rjson::value meta, seastar::abort_source* as) {
    gcp_storage.debug("Create bucket {}:{}", project, rjson::get(meta, "name"));

    auto path = fmt::format("/storage/v1/b?project={}", project);
    auto body = rjson::print(meta);

    auto res = co_await _impl->send_with_retry(path
        , GCP_OBJECT_SCOPE_FULL_CONTROL
        , body
        , APPLICATION_JSON
        , httpclient::method_type::POST
        , {}
        , as
    );

    switch (res.result()) {
    case status_type::ok:
    case status_type::created:
        co_return; // done and happy
    default:
        throw failed_operation(fmt::format("Could not create bucket {}: {}", rjson::get(meta, "name"), res.result()));
    }
}

future<> utils::gcp::storage::client::create_bucket(std::string_view project, std::string_view bucket, std::string_view region, std::string_view storage_class, seastar::abort_source* as) {
    // Construct metadata. Could fmt::format, but this is somewhat safer.
    rjson::value meta = rjson::empty_object();
    rjson::add(meta, "name", std::string(bucket));
    rjson::add(meta, "location", std::string(region.empty() ? "US" : region));
    rjson::add(meta, "storageClass", std::string(storage_class.empty() ? "STANDARD" : storage_class));

    rjson::value uniformBucketLevelAccess = rjson::empty_object();
    rjson::add(uniformBucketLevelAccess, "enabled", true);
    rjson::value iamConfiguration = rjson::empty_object();
    rjson::add(iamConfiguration, "uniformBucketLevelAccess", std::move(uniformBucketLevelAccess));
    rjson::add(meta, "iamConfiguration", std::move(iamConfiguration));

    co_await create_bucket(project, std::move(meta), as);
}

future<> utils::gcp::storage::client::delete_bucket(std::string_view bucket_in, seastar::abort_source* as) {
    std::string bucket(bucket_in);

    gcp_storage.debug("Delete bucket {}", bucket);

    auto path = fmt::format("/storage/v1/b/{}", bucket);

    auto res = co_await _impl->send_with_retry(path
        , GCP_OBJECT_SCOPE_FULL_CONTROL
        , ""s
        , ""s
        , httpclient::method_type::DELETE
        , {}
        , as
    );

    switch (res.result()) {
    case status_type::ok: // mock server sends wrong code, but seems acceptable
    case status_type::no_content:
        co_return; // done and happy
    default:
        throw failed_operation(fmt::format("Could not delete bucket {}: {}", bucket, res.result()));
    }
}

// The GCS object resource carries user-defined attributes in its "metadata"
// member.  Callers hand us plain key/value pairs, so building that member -- and
// knowing that this is where GCS keeps them -- belongs here rather than in the
// generic object-storage layer above.
static rjson::value make_object_resource(const utils::gcp::storage::object_metadata& metadata) {
    if (metadata.empty()) {
        return {};
    }
    rjson::value members = rjson::empty_object();
    for (const auto& [key, value] : metadata) {
        rjson::add_with_string_name(members, key, rjson::from_string(value));
    }
    rjson::value resource = rjson::empty_object();
    rjson::add(resource, "metadata", std::move(members));
    return resource;
}

static utils::gcp::storage::object_info create_info(const rjson::value& item) {
    utils::gcp::storage::object_info info;

    info.name = rjson::get<std::string>(item, "name");
    info.content_type = rjson::get_opt<std::string>(item, "contentType").value_or(""s);
    info.size = std::stoull(rjson::get<std::string>(item, "size"));
    info.generation = std::stoull(rjson::get<std::string>(item, "generation"));
    info.modified = parse_rfc3339(rjson::get<std::string>(item, "updated"));
    // An object with no user-defined attributes has no "metadata" member at all,
    // but treat an explicit null as the same thing rather than failing the whole
    // listing over it.
    if (auto metadata = rjson::find(item, "metadata"); metadata && !metadata->IsNull()) {
        if (!metadata->IsObject()) {
            throw utils::gcp::storage::failed_operation("Malformed object metadata");
        }
        for (const auto& member : metadata->GetObject()) {
            info.metadata.emplace(member.name.GetString(), rjson::to_string(member.value));
        }
    }

    return info;
}

// See https://cloud.google.com/storage/docs/listing-objects
// TODO: maybe make a generator? However, we don't have a streaming 
// json parsing routine as such, so however we do this, we need to
// read all data from network, etc. Thus there is not all that much
// point in it. Return chunked_vector to avoid large alloc, but keep it
// in one object... for now...
future<utils::chunked_vector<utils::gcp::storage::object_info>> utils::gcp::storage::client::list_objects(std::string_view bucket_in, std::string_view prefix, bucket_paging& pager, seastar::abort_source* as) {
    utils::chunked_vector<utils::gcp::storage::object_info> result;

    if (pager.done) {
        co_return result;
    }

    std::string bucket(bucket_in);

    gcp_storage.debug("List bucket {} (prefix={}, max_results={})", bucket, prefix, pager.max_results);

    auto path = fmt::format("/storage/v1/b/{}/o", bucket);
    auto psep = "?";
    if (!prefix.empty()) {
        path += fmt::format("{}prefix={}", psep, prefix);
        psep = "&";
    }
    if (pager.max_results != 0) {
        path += fmt::format("{}maxResults={}", psep, pager.max_results);
        psep = "&";
    }
    if (!pager.token.empty()) {
        path += fmt::format("{}pageToken={}", psep, pager.token);
        psep = "&";
    }

    co_await _impl->send_with_retry(path
        , GCP_OBJECT_SCOPE_READ_ONLY
        , ""s
        , ""s
        , [&](const seastar::http::reply& rep, seastar::input_stream<char>& in) -> future<> {
            if (rep._status != status_type::ok) {
                throw failed_operation(fmt::format("Could not list bucket {}: {} ({})", bucket, rep._status
                    , co_await get_gcp_error_message(in)
                ));
            }

            // ensure these are on our coroutine frame.
            auto bufs = co_await rjson::read_entire_stream(in);
            auto root = rjson::parse(std::move(bufs));

            if (rjson::get<std::string>(root, "kind") != "storage#objects"s) {
                throw failed_operation("Malformed list object reply");
            }

            auto items = rjson::find(root, "items");
            if (!items) {
                co_return;
            }
            if (!items->IsArray()) {
                throw failed_operation("Malformed list object items");
            }

            pager.token = rjson::get_opt<std::string>(root, "nextPageToken").value_or(""s);
            pager.done = pager.token.empty();

            for (auto& item : items->GetArray()) {
                object_info info = create_info(item);
                result.emplace_back(std::move(info));
            }

        }
        , httpclient::method_type::GET
        , {}
        , as
    );

    co_return result;
}

future<utils::chunked_vector<utils::gcp::storage::object_info>> utils::gcp::storage::client::list_objects(std::string_view bucket, std::string_view prefix, seastar::abort_source* as) {
    bucket_paging dummy(0);
    co_return co_await list_objects(bucket, prefix, dummy, as);
}

// See https://cloud.google.com/storage/docs/deleting-objects
future<> utils::gcp::storage::client::delete_object(std::string_view bucket_in, std::string_view object_name_in, seastar::abort_source* as) {
    std::string bucket(bucket_in), object_name(object_name_in);

    gcp_storage.debug("Delete object {}:{}", bucket, object_name);

    auto path = fmt::format("/storage/v1/b/{}/o/{}", bucket, seastar::http::internal::url_encode(object_name));

    httpclient::result_type res;
    try {
        res = co_await _impl->send_with_retry(path, GCP_OBJECT_SCOPE_READ_WRITE, ""s, ""s, httpclient::method_type::DELETE, {}, as);
    } catch (const storage_io_error& ex) {
        if (ex.code().value() == ENOENT) {
            gcp_storage.debug("Could not delete {}:{} - no such object", bucket, object_name);
            co_return; // ok...?
        }
        std::rethrow_exception(std::current_exception());
    }

    switch (res.result()) {
    case status_type::ok:
    case status_type::no_content:
        gcp_storage.debug("Deleted {}:{}", bucket, object_name);
        co_return; // done and happy
    default:
        throw failed_operation(fmt::format("Could not delete object {}:{}: {} ({})", bucket, object_name, res.result()
            , get_gcp_error_message(res.body())
        ));
    }
}

// See https://cloud.google.com/storage/docs/copying-renaming-moving-objects
// GCP does not support moveTo across buckets.
future<> utils::gcp::storage::client::rename_object(std::string_view bucket, std::string_view object_name, std::string_view new_bucket, std::string_view new_name, seastar::abort_source* as) {
    co_await copy_object(bucket, object_name, new_bucket, new_name, object_metadata{}, as);
    co_await delete_object(bucket, object_name, as);
}

// See https://cloud.google.com/storage/docs/copying-renaming-moving-objects
future<> utils::gcp::storage::client::rename_object(std::string_view bucket_in, std::string_view object_name_in, std::string_view new_name_in, seastar::abort_source* as) {
    std::string bucket(bucket_in), object_name(object_name_in), new_name(new_name_in);

    gcp_storage.debug("Move object {}:{} -> {}", bucket, object_name, new_name);

    auto path = fmt::format("/storage/v1/b/{}/o/{}/moveTo/o/{}"
        , bucket
        , seastar::http::internal::url_encode(object_name)
        , seastar::http::internal::url_encode(new_name)
    );
    auto res = co_await _impl->send_with_retry(path
        , GCP_OBJECT_SCOPE_READ_WRITE
        , ""s
        , ""s
        , httpclient::method_type::PUT
        , {}
        , as
    );

    switch (res.result()) {
    case status_type::ok:
    case status_type::created:
        gcp_storage.debug("Moved {}:{} to {}", bucket, object_name, new_name);
        co_return; // done and happy
    default:
        throw failed_operation(fmt::format("Could not rename object {}:{}: {} ({})", bucket, object_name, res.result()
            , get_gcp_error_message(res.body())
        ));
    }
}

// See https://cloud.google.com/storage/docs/copying-renaming-moving-objects
// Copying an object in GCP can only process a certain amount of data in one call
// Must keep doing it until all data is copied, and check response.
future<> utils::gcp::storage::client::copy_object(std::string_view bucket_in, std::string_view object_name_in, std::string_view new_bucket_in, std::string_view to_name_in, object_metadata metadata, seastar::abort_source* as) {
    std::string bucket(bucket_in), object_name(object_name_in), new_bucket(new_bucket_in), to_name(to_name_in);
    auto resource = make_object_resource(metadata);

    auto path = fmt::format("/storage/v1/b/{}/o/{}/rewriteTo/b/{}/o/{}"
        , bucket
        , seastar::http::internal::url_encode(object_name)
        , new_bucket
        , seastar::http::internal::url_encode(to_name)
    );
    std::string body = resource.IsObject() ? rjson::print(resource) : "{}";

    for (;;) {
        auto res = co_await _impl->send_with_retry(path
            , GCP_OBJECT_SCOPE_READ_WRITE
            , body
            , APPLICATION_JSON
            , httpclient::method_type::POST
            , {}
            , as
        );

        if (res.result() != status_type::ok) {
            throw failed_operation(fmt::format("Could not copy object {}:{}: {} ({})", bucket, object_name, res.result()
                , get_gcp_error_message(res.body())
            ));
        }

        auto resp = rjson::parse(res.body());
        if (rjson::get<bool>(resp, "done")) {
            gcp_storage.debug("Copied {}:{} to {}:{}", bucket, object_name, new_bucket, to_name);
            co_return; // done and happy
        }

        auto token = rjson::get<std::string>(resp, "rewriteToken");
        auto written = rjson::get<uint64_t>(resp, "totalBytesRewritten");
        auto size = rjson::get<uint64_t>(resp, "objectSize");

        // Call 2+ must include the rewriteToken
        rjson::value rewrite_request = resource.IsObject() ? rjson::copy(resource) : rjson::empty_object();
        rjson::add(rewrite_request, "rewriteToken", token);
        body = rjson::print(rewrite_request);

        gcp_storage.debug("Partial copy of {}:{} to {}:{} ({}/{})", bucket, object_name, new_bucket, to_name, written, size);
    }
}

future<utils::gcp::storage::object_info> utils::gcp::storage::client::merge_objects(std::string_view bucket_in, std::string_view dest_object_name, const std::vector<std::string>& source_object_names, rjson::value metadata, seastar::abort_source* as) {
    rjson::value compose = rjson::empty_object();
    rjson::value source_objects = rjson::empty_array();

    if (source_object_names.size() > 32) {
        throw std::invalid_argument(fmt::format("Can only merge up to 32 objects. {} requested.", source_object_names.size()));
    }

    for (auto& src : source_object_names) {
        rjson::value obj = rjson::empty_object();
        rjson::add(obj, "name", src);
        rjson::push_back(source_objects, std::move(obj));
    }

    rjson::add(compose, "sourceObjects", std::move(source_objects));
    rjson::add(compose, "destination", std::move(metadata));

    std::string bucket(bucket_in), object_name(dest_object_name);

    auto path = fmt::format("/storage/v1/b/{}/o/{}/compose", bucket, seastar::http::internal::url_encode(object_name));
    auto body = rjson::print(compose);

    auto res = co_await _impl->send_with_retry(path
        , GCP_OBJECT_SCOPE_READ_WRITE
        , body
        , APPLICATION_JSON
        , httpclient::method_type::POST
    );

    if (res.result() != status_type::ok) {
        throw failed_operation(fmt::format("Could not merge to object {} -> {}:{}: {} ({})", source_object_names, bucket, object_name, res.result()
            , get_gcp_error_message(res.body())
        ));
    }

    auto resp = rjson::parse(res.body());

    co_return create_info(resp);
}

future<> utils::gcp::storage::client::copy_object(std::string_view bucket, std::string_view object_name, std::string_view to_name, object_metadata metadata, seastar::abort_source* as) {
    co_await copy_object(bucket, object_name, bucket, to_name, std::move(metadata), as);
}

seastar::data_sink utils::gcp::storage::client::create_upload_sink(std::string_view bucket, std::string_view object_name, object_metadata metadata, seastar::abort_source* as) const {
    return seastar::data_sink(std::make_unique<object_data_sink>(_impl, bucket, object_name, make_object_resource(metadata), as));
}

seekable_data_source utils::gcp::storage::client::create_download_source(std::string_view bucket, std::string_view object_name, seastar::abort_source* as) const {
    return seekable_data_source(std::make_unique<object_data_source>(_impl, bucket, object_name, as));
}

// A source of a range of an object, which reads the whole range with a single
// request and returns its reply's body as it arrives - unlike
// object_data_source, which reads each reply whole before it returns any of
// it, and so reads a long range in many requests of a bounded size. It needs
// no request for the object's metadata: the caller gives the range, and the
// object doesn't change.
//
// The transport doesn't retry the requests of request_body() (see there):
// get() retries them itself - both a request which fails
// before its body is handed out, and a body which fails to read, after which
// the next request asks for the rest of the range.
class utils::gcp::storage::client::ranged_download_source final : public data_source_impl, public utils::http::idle_streams::stream {
    shared_ptr<impl> _impl;
    std::string _bucket;
    std::string _object_name;
    // The rest of the range: from _pos to _end.
    uint64_t _pos;
    uint64_t _end;
    seastar::abort_source* _as;
    seastar::http::no_retry_strategy _no_retry;

    struct body {
        input_stream<char>& in;
        promise<> done;
    };
    std::optional<body> _body;
    seastar::named_gate _bg{"gcp::storage::client::ranged_download_source"};

    future<body> request_body();
    void end_body() noexcept {
        if (_body) {
            _body->done.set_value();
            _body.reset();
        }
    }
public:
    ranged_download_source(shared_ptr<impl> i, std::string_view bucket, std::string_view object_name, uint64_t offset, uint64_t length,
            seastar::abort_source* as)
        : _impl(std::move(i))
        , _bucket(bucket)
        , _object_name(object_name)
        , _pos(offset)
        , _end(offset + length)
        , _as(as)
    {}

    future<temporary_buffer<char>> get() override;
    future<> close() override {
        stop_idling();
        end_body();
        return _bg.close();
    }
    // Ends the reply, which frees its connection: get() requests the rest of
    // the range again.
    void evict() noexcept override {
        gcp_storage.debug("Read of {}:{} ended at offset {} while idle, to free its connection", _bucket, _object_name, _pos);
        end_body();
    }
};

auto utils::gcp::storage::client::ranged_download_source::request_body() -> future<body> {
    auto path = fmt::format("/storage/v1/b/{}/o/{}?alt=media", _bucket, seastar::http::internal::url_encode(_object_name));
    auto end = _end;
    // The injection asks for a byte less than the range, standing in for a
    // reply which is shorter than the range asked for.
    utils::get_local_injector().inject("gcp_source_short_range", [&end] {
        end -= 1;
    });
    auto range = fmt::format("bytes={}-{}", _pos, end - 1); // inclusive range
    // The injection sends the request without its range, so that the reply
    // carries the whole object.
    utils::get_local_injector().inject("gcp_source_whole_object_reply", [&range] {
        range.clear();
    });
    gcp_storage.debug("Reading object {}:{} ({}-{})", _bucket, _object_name, _pos, _end);

    auto bp = std::make_unique<std::optional<promise<body>>>(std::in_place);
    auto& p = *bp;
    auto f = p->get_future();
    // The request is sent in the background, by a coroutine which keeps the
    // strings which send() takes by reference.
    //
    // The transport mustn't retry this request: once the handler handed the
    // reply's body to get(), a retry would call the handler again, after p was
    // reset - say, when get() fails to read the body, and passes the failure
    // to the handler. get() retries instead, both a request which fails before
    // its body is handed out and a body which fails to read. The failure
    // reaches get() as it is, for its retry strategy to classify.
    auto send = [] (shared_ptr<impl> i, std::string path, std::string range, handler_func_ex handler,
            const seastar::http::retry_strategy& no_retry, seastar::abort_source* as) -> future<> {
        co_await i->send(path, GCP_OBJECT_SCOPE_READ_ONLY, ""s, ""s, std::move(handler), httpclient::method_type::GET,
                range.empty() ? rest::key_values() : rest::key_values({ { RANGE, range } }), no_retry, as, impl::for_streams::yes);
    };
    (void)send(_impl, std::move(path), std::move(range),
            [this, &p, pos = _pos] (const seastar::http::reply& rep, input_stream<char>& in_) -> future<> {
                if (rep._status != status_type::ok && rep._status != status_type::partial_content) {
                    throw failed_operation(fmt::format("Could not read object {}:{} at offset {} - {}", _bucket, _object_name, pos, int(rep._status)));
                }
                verify_reply_offset(_bucket, _object_name, pos, rep);
                // 200 means that the reply carries the whole object, from its
                // beginning - which holds the range only if it starts there
                // (get() reads only the range, see there).
                if (rep._status == status_type::ok && pos != 0) {
                    throw storage_io_error(EIO, fmt::format("Read of {}:{} answered the whole object for the range at offset {}",
                            _bucket, _object_name, pos));
                }
                auto in = std::move(in_);
                body b{in, promise<>()};
                auto done = b.done.get_future();
                p->set_value(std::move(b));
                p.reset();
                co_await std::move(done);
            },
            _no_retry, _as).handle_exception([&p] (std::exception_ptr ex) {
        if (p.has_value()) {
            p->set_exception(std::move(ex));
        }
    }).finally([bp = std::move(bp), h = _bg.hold()] {});
    return f;
}

future<temporary_buffer<char>> utils::gcp::storage::client::ranged_download_source::get() {
    // The failed attempts to read the next buffer: requests which failed, and
    // bodies which failed to read - after which the next request asks for the
    // rest of the range. Like them, the backoff starts anew in each get().
    unsigned retries = 0;
    object_storage_retry_strategy retry_strategy(10, 10ms, 10000ms, _as);
    stop_idling();
    while (_pos < _end) {
        std::exception_ptr failure;
        if (!_body) {
            try {
                _body.emplace(co_await request_body());
                continue;
            } catch (...) {
                failure = std::current_exception();
                gcp_storage.debug("Requesting object {}:{} at offset {} failed: {}", _bucket, _object_name, _pos, failure);
            }
        } else {
            try {
                utils::get_local_injector().inject("gcp_ranged_source_break_body", [] {
                    // Stands in for a connection which breaks while the body is read.
                    throw std::system_error(ECONNRESET, std::system_category());
                });
                auto buf = co_await _body->in.read_up_to(_end - _pos);
                if (buf.empty()) {
                    end_body();
                    throw storage_io_error(EIO, fmt::format("Read of {}:{} answered fewer bytes than asked for, ending at offset {} rather than {}",
                            _bucket, _object_name, _pos, _end));
                }
                _pos += buf.size();
                _impl->count_read_bytes(buf.size());
                if (_pos == _end) {
                    end_body();
                } else {
                    _impl->idle_downloads().start_idling(*this);
                }
                co_return buf;
            } catch (const storage_io_error&) {
                throw;
            } catch (...) {
                failure = std::current_exception();
                gcp_storage.debug("Reading object {}:{} at offset {} failed: {}", _bucket, _object_name, _pos, failure);
                _body->done.set_exception(failure);
                _body.reset();
            }
        }
        // Out here because a catch block can't co_await.
        bool retry = false;
        try {
            retry = co_await retry_strategy.should_retry(failure, retries++);
        } catch (...) {
            // Aborted while waiting to retry.
            failure = std::current_exception();
        }
        if (!retry) {
            impl::rethrow_as_storage_error(std::move(failure));
        }
    }
    co_return temporary_buffer<char>();
}

future<> utils::gcp::storage::client::set_stream_connections(unsigned n) {
    return _impl->set_stream_connections(n);
}

seastar::data_source utils::gcp::storage::client::create_ranged_download_source(std::string_view bucket, std::string_view object_name,
        uint64_t offset, uint64_t length, seastar::abort_source* as) const {
    return seastar::data_source(std::make_unique<ranged_download_source>(_impl, bucket, object_name, offset, length, as));
}

seastar::file utils::gcp::storage::client::make_readable_file(std::string_view bucket, std::string_view object_name,
                                                               shard_client_factory shard_factory, seastar::abort_source* as) const {
    return seastar::file(seastar::make_shared<readable_file>(_impl, bucket, object_name, std::move(shard_factory), as));
}

future<bool> storage::client::object_exists(std::string_view bucket, std::string_view object_name, seastar::abort_source* as) const {
    gcp_storage.debug("Get object metadata {}:{}", bucket, object_name);

    auto path = fmt::format("/storage/v1/b/{}/o/{}", bucket, seastar::http::internal::url_encode(object_name));
    try {
        auto res = co_await _impl->send_with_retry(path, GCP_OBJECT_SCOPE_READ_ONLY, ""s, ""s, httpclient::method_type::GET, {}, as);
        if (res.result() != status_type::ok) {
            throw failed_operation(
                fmt::format("Could not retrieve object metadata {}:{}: {} ({})", bucket, object_name, res.result(), get_gcp_error_message(res.body())));
        }
    } catch (const storage_io_error& e) {
        if (e.code().value() == ENOENT) {
            co_return false;
        }
        throw;
    }
    co_return true;
}

future<utils::gcp::storage::object_info> storage::client::get_object_info(std::string_view bucket_in, std::string_view object_name_in, seastar::abort_source* as) const {
    std::string bucket(bucket_in), object_name(object_name_in);
    gcp_storage.debug("Get object metadata {}:{}", bucket, object_name);

    auto path = fmt::format("/storage/v1/b/{}/o/{}", bucket, seastar::http::internal::url_encode(object_name));
    auto res = co_await _impl->send_with_retry(path, GCP_OBJECT_SCOPE_READ_ONLY, ""s, ""s, httpclient::method_type::GET, {}, as);
    if (res.result() != status_type::ok) {
        throw failed_operation(
            fmt::format("Could not retrieve object metadata {}:{}: {} ({})", bucket, object_name, res.result(), get_gcp_error_message(res.body())));
    }
    co_return create_info(rjson::parse(res.body()));
}

utils::object_storage_bytes utils::gcp::storage::client::bytes() const {
    return _impl->bytes();
}

void utils::gcp::storage::client::register_metrics(utils::object_storage_metrics_labels labels) {
    _impl->register_metrics(std::move(labels));
}

void utils::gcp::storage::client::update_credentials(std::optional<google_credentials> c) {
    _impl->update_credentials(std::move(c));
}

future<> utils::gcp::storage::client::close() {
    return _impl->close();
}

const std::string utils::gcp::storage::client::DEFAULT_ENDPOINT = "https://storage.googleapis.com";
