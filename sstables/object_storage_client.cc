/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <exception>
#include <string>
#include <optional>

#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/iostream.hh>
#include <fmt/core.h>

#include "utils/log.hh"

#include "db/object_storage_endpoint_param.hh"

#include "object_storage_client.hh"
#include "generation_type.hh"
#include "utils/gcp/gcp_credentials.hh"
#include "utils/gcp/object_storage.hh"
#include "utils/s3/client.hh"
#include "utils/s3/creds.hh"
#include "utils/memory_data_sink.hh"
#include "utils/lister.hh"
#include "utils/http.hh"
#include "utils/object_storage_metrics.hh"

#include <seastar/core/metrics.hh>

using namespace seastar;
using namespace sstables;
using namespace utils;

static logging::logger osclog("object_storage_client");

// The two backends spell the attributes differently on the wire -- S3 in
// `x-amz-meta-*` headers, GCS in the object resource -- but that is each
// client's business.  All this layer does is bridge the string types the two
// map their key/value pairs with.
static gcp::storage::object_metadata make_gcs_metadata(const object_storage_attributes& attributes) {
    gcp::storage::object_metadata ret;
    for (const auto& [key, value] : attributes) {
        ret.emplace(std::string(key), std::string(value));
    }
    return ret;
}

static object_storage_attributes make_attributes(const gcp::storage::object_metadata& metadata) {
    object_storage_attributes ret;
    for (const auto& [key, value] : metadata) {
        ret.emplace(sstring(key), sstring(value));
    }
    return ret;
}

sstables::object_name::object_name(std::string object_location)
    : _name(std::move(object_location))
{}

sstables::object_name::object_name(std::string_view bucket, std::string_view prefix, std::string_view type)
    : object_name(fmt::format("/{}/{}/{}", bucket, prefix, type))
{}

sstables::object_name::object_name(std::string_view bucket, std::string_view prefix, const sstable_id& sid, std::string_view type)
    : object_name(fmt::format("/{}/{}/{}/{}", bucket, prefix, sid, type))
{
    if (!sid) {
        on_internal_error(sstlog, fmt::format("SSTable identifier is required for object storage: bucket={} prefix={}", bucket, prefix));
    }
}
sstables::object_name::object_name(std::string_view bucket, std::string_view object) 
    : object_name(fmt::format("/{}/{}", bucket, object))
{}

sstables::object_name::object_name(const object_name&) = default;
sstables::object_name::object_name(object_name&&) = default;

std::string_view sstables::object_name::bucket() const {
    auto i = _name.find_first_of('/', 1);
    return std::string_view(_name).substr(1, i - 1);
}

std::string_view sstables::object_name::object() const {
    auto i = _name.find_first_of('/', 1);
    return std::string_view(_name).substr(i + 1);
}

auto 
fmt::formatter<sstables::object_name>::format(const sstables::object_name& n, fmt::format_context& ctx) const -> decltype(ctx.out()) {
    return fmt::format_to(ctx.out(), "{}", n.str());
}

// The host the client connects to, so that the object_storage metrics name an
// endpoint the same way the s3 group already does. The port comes along when it
// is not the one the scheme implies, because two configured endpoints can differ
// by port alone and a label pair has to tell them apart.
static std::string endpoint_label(const db::object_storage_endpoint_param& ep) {
    auto endpoint = [&ep] {
        if (ep.is_gs_storage()) {
            auto& epc = ep.get_gs_storage();
            return epc.endpoint.empty() || epc.endpoint == "default"
                ? gcp::storage::client::DEFAULT_ENDPOINT
                : epc.endpoint;
        }
        return ep.get_s3_storage().endpoint;
    }();
    auto url = utils::http::parse_simple_url(endpoint);
    if (url.port == (url.is_https() ? 443 : 80)) {
        return url.host;
    }
    return fmt::format("{}:{}", url.host, url.port);
}

// Bytes moved to and from objects. The backends count them, and the storage
// manager keeps one client wrapper per endpoint per shard, so the labels are
// unique here.
class object_storage_byte_metrics {
    seastar::metrics::metric_groups _metrics;
public:
    object_storage_byte_metrics(const db::object_storage_endpoint_param& ep, std::function<utils::object_storage_bytes()> bytes) {
        namespace sm = seastar::metrics;
        std::vector<sm::label_instance> labels{sm::label("type")(ep.type()), sm::label("endpoint")(endpoint_label(ep))};
        try {
            _metrics.add_group("object_storage", {
                sm::make_counter("total_read_bytes", [bytes] { return bytes().read; },
                        sm::description("Total number of bytes read from objects"), labels),
                sm::make_counter("total_write_bytes", [bytes] { return bytes().written; },
                        sm::description("Total number of bytes written to objects"), labels),
            });
        } catch (const seastar::metrics::double_registration& e) {
            // An endpoint dropped from the configuration keeps its client for as
            // long as sstables reference it, so a client created after the same
            // endpoint is added back can find the labels taken. Losing the metrics
            // is not a reason to fail the operation that created the client.
            osclog.warn("Not reporting object storage bytes for {}: {}", ep.key(), e.what());
        }
    }
};

static shared_ptr<s3::client> make_s3_client(const db::object_storage_endpoint_param& ep, std::function<shared_ptr<s3::client>(std::string)> factory, s3::group_connections connections) {
    auto& epc = ep.get_s3_storage();
    return s3::client::make(epc.endpoint, epc.region, epc.iam_role_arn, std::move(factory), std::move(connections));
}

class s3_client_wrapper : public sstables::object_storage_client {
    shared_ptr<s3::client> _client;
    shard_client_factory _cf;
    s3::group_connections _connections;
    seastar::named_gate _config_update_gate;
    // What the replaced clients moved, kept so that the reported total only grows
    // across a config update. Shared with the fibers that close those clients,
    // which can outlive this wrapper.
    seastar::lw_shared_ptr<utils::object_storage_bytes> _replaced_bytes = seastar::make_lw_shared<utils::object_storage_bytes>();
    utils::object_storage_metrics_labels _metrics_labels;
    object_storage_byte_metrics _byte_metrics;
public:
    s3_client_wrapper(const db::object_storage_endpoint_param& ep, shard_client_factory cf, s3::group_connections connections)
        : _client(make_s3_client(ep, std::bind_front(&s3_client_wrapper::shard_client, this), connections))
        , _cf(std::move(cf))
        , _connections(std::move(connections))
        , _config_update_gate("s3_client_wrapper::config_update")
        , _metrics_labels{.type = ep.type(), .endpoint = endpoint_label(ep)}
        , _byte_metrics(ep, [this] {
            auto bytes = _client->bytes();
            return utils::object_storage_bytes{
                .read = _replaced_bytes->read + bytes.read,
                .written = _replaced_bytes->written + bytes.written,
            };
        })
    {
        _client->report_object_storage_metrics(_metrics_labels);
    }
    shared_ptr<s3::client> shard_client(std::string host) const {
        auto lc = _cf(host);
        return lc ? dynamic_pointer_cast<s3_client_wrapper>(lc)->_client : shared_ptr<s3::client>{};
    }

    future<> put_object(object_name name, ::memory_data_sink_buffers bufs, object_storage_attributes attributes, abort_source* as) override {
        return _client->put_object(name.str(), std::move(bufs), std::move(attributes), as);
    }
    future<> copy_object(object_name src, object_name dst, object_storage_attributes attributes, abort_source* as) override {
        return _client->copy_object(src.str(), dst.str(), std::move(attributes), std::nullopt, std::nullopt, as);
    }
    future<> delete_object(object_name name, abort_source* as) override {
        return _client->delete_object(name.str(), as);
    }
    future<> delete_objects(sstring bucket, std::span<const sstring> objects, abort_source* as) override {
        return _client->delete_objects(std::move(bucket), objects, as);
    }
    file make_readable_file(object_name name, abort_source* as) override {
        return _client->make_readable_file(name.str(), as);
    }
    data_sink make_data_upload_sink(object_name name, object_storage_attributes attributes, std::optional<unsigned> max_parts_per_piece, abort_source* as) override {
        return _client->make_upload_jumbo_sink(name.str(), std::move(attributes), max_parts_per_piece, std::nullopt, as);
    }
    data_sink make_upload_sink(object_name name, object_storage_attributes attributes, abort_source* as) override {
        return _client->make_upload_sink(name.str(), std::move(attributes), as);
    }
    data_source make_download_source(object_name name, abort_source* as) override {
        return _client->make_chunked_download_source(name.str(), s3::full_range, as);
    }
    future<bool> object_exists(object_name name, abort_source* as) override {
        return _client->object_exists(name.str(), as);
    }
    future<object_storage_attributes> get_object_metadata(object_name name, abort_source* as) override {
        auto info = co_await _client->get_object_info(name.str(), as);
        co_return std::move(info.metadata);
    }
    abstract_lister make_object_lister(std::string bucket, std::string prefix, lister::filter_type filter) override {
        return abstract_lister::make<s3::client::bucket_lister>(_client, std::move(bucket), std::move(prefix), std::move(filter));
    }
    future<> upload_file(std::filesystem::path path, object_name name, utils::upload_progress& up, seastar::abort_source* as) override {
        return _client->upload_file(std::move(path), name.str(), up, as);
    }
    void update_config_sync(const db::object_storage_endpoint_param& ep) override {
        if (_config_update_gate.is_closed()) {
            osclog.info("config update gate is closed");
            return;
        }

        osclog.info("Updating S3 client config");

        auto holder = _config_update_gate.hold();
        // Both clients carry the same metric labels and the old one closes in
        // the background, so it has to release them before the new one takes
        // them over.
        _client->unregister_metrics();
        auto new_client = make_s3_client(ep, std::bind_front(&s3_client_wrapper::shard_client, this), _connections);
        auto old_client = std::exchange(_client, std::move(new_client));
        _client->report_object_storage_metrics(_metrics_labels);
        // Folded in before the close, so that the reported total does not dip
        // while the replaced client drains.
        auto snapshot = old_client->bytes();
        _replaced_bytes->read += snapshot.read;
        _replaced_bytes->written += snapshot.written;
        (void)old_client->close()
                .handle_exception([](std::exception_ptr ex) {
                    osclog.error("Failed to close old S3 client during config update: {}", ex);
                })
                .finally([old_client = std::move(old_client), replaced = _replaced_bytes, snapshot, h = std::move(holder)] {
                    auto drained = old_client->bytes();
                    replaced->read += drained.read - snapshot.read;
                    replaced->written += drained.written - snapshot.written;
                    osclog.info("Old S3 client cleanup done, use_count={}", old_client.use_count());
                });
    }
    void update_group_connections(const s3::group_connections& connections) override {
        _connections = connections;
        _client->update_group_connections(connections);
    }
    future<> close() override {
        osclog.info("Closing S3 client...");
        co_await _config_update_gate.close();
        co_await _client->close();
    }
};

static shared_ptr<gcp::storage::client> make_gcs_client(const db::object_storage_endpoint_param& ep, semaphore& memory) {
    auto& epc = ep.get_gs_storage();
    auto host = epc.endpoint.empty() || epc.endpoint == "default"
        ? gcp::storage::client::DEFAULT_ENDPOINT
        : epc.endpoint
        ;
    if (epc.credentials_file == "none") {
        return seastar::make_shared<gcp::storage::client>(host, std::nullopt, memory);
    }
    auto credentials = epc.credentials_file.empty()
        ? gcp::google_credentials::uninitialized_default_credentials()
        : gcp::google_credentials::uninitialized_from_file(epc.credentials_file)
        ;
    return seastar::make_shared<gcp::storage::client>(host, std::move(credentials), memory);
}

class gs_client_wrapper : public sstables::object_storage_client {
    shared_ptr<gcp::storage::client> _client;
    semaphore& _memory;
    std::function<shared_ptr<gcp::storage::client>()> _shard_client;
    seastar::gate _config_update_gate;
    // What the replaced clients moved, kept so that the reported total only grows
    // across a config update. Shared with the fibers that close those clients:
    // an endpoint dropped from the configuration takes this wrapper with it,
    // while a client replaced a moment earlier can still be draining.
    seastar::lw_shared_ptr<utils::object_storage_bytes> _replaced_bytes = seastar::make_lw_shared<utils::object_storage_bytes>();
    utils::object_storage_metrics_labels _metrics_labels;
    object_storage_byte_metrics _byte_metrics;
public:
    gs_client_wrapper(const db::object_storage_endpoint_param& ep, semaphore& memory, shard_client_factory cf)
        : _client(make_gcs_client(ep, memory))
        , _memory(memory)
        , _shard_client([cf = std::move(cf), endpoint = ep.key()] {
            auto lc = cf(endpoint);
            if (!lc) {
                throw std::runtime_error(fmt::format("Could not retrieve shard client for {}", endpoint));
            }
            return dynamic_pointer_cast<gs_client_wrapper>(lc)->_client;
        })
        , _metrics_labels{.type = ep.type(), .endpoint = endpoint_label(ep), .class_name = "all"}
        , _byte_metrics(ep, [this] {
            auto bytes = _client->bytes();
            return utils::object_storage_bytes{
                .read = _replaced_bytes->read + bytes.read,
                .written = _replaced_bytes->written + bytes.written,
            };
        })
    {
        // One http client serves every scheduling group on this shard, hence the
        // fixed class label.
        _client->register_metrics(_metrics_labels);
    }

    future<> put_object(object_name name, ::memory_data_sink_buffers bufs, object_storage_attributes attributes, abort_source* as) override {
        auto sink = _client->create_upload_sink(name.bucket(), name.object(), make_gcs_metadata(attributes), as);
        for (auto&& buf : bufs.buffers()) {
            co_await sink.put(std::move(buf));
        }
        co_await sink.flush();
        co_await sink.close();
    }
    future<> copy_object(object_name src, object_name dst, object_storage_attributes attributes, abort_source* as) override {
        return _client->copy_object(src.bucket(), src.object(), dst.bucket(), dst.object(), make_gcs_metadata(attributes), as);
    }
    future<> delete_object(object_name name, abort_source* as) override {
        return _client->delete_object(name.bucket(), name.object(), as);
    }
    future<> delete_objects(sstring bucket, std::span<const sstring> objects, abort_source* as) override {
        // The JSON API batch would only save round trips, each of its calls still counts
        // as a separate operation, so plain deletes are good enough for now. Not all at
        // once though: deletes come seconds apart, by when the server has closed the idle
        // pooled connections, and each delete in flight would open a new one.
        constexpr size_t max_concurrent_deletes = 4;
        co_await max_concurrent_for_each(objects, max_concurrent_deletes, [this, &bucket, as] (const sstring& object) {
            return _client->delete_object(bucket, object, as);
        });
    }
    file make_readable_file(object_name name, abort_source* as) override {
        return _client->make_readable_file(name.bucket(), name.object(),
                [scf = _shard_client, name] {
                    return scf();
                }, as);
    }
    data_sink make_data_upload_sink(object_name name, object_storage_attributes attributes, std::optional<unsigned> max_parts_per_piece, abort_source* as) override {
        return make_upload_sink(std::move(name), std::move(attributes), as);
    }
    data_sink make_upload_sink(object_name name, object_storage_attributes attributes, abort_source* as) override {
        return _client->create_upload_sink(name.bucket(), name.object(), make_gcs_metadata(attributes), as);
    }
    data_source make_download_source(object_name name, abort_source* as) override {
        return _client->create_download_source(name.bucket(), name.object(), as);
    }
    future<bool> object_exists(object_name name, abort_source* as) override {
        return _client->object_exists(name.bucket(), name.object(), as);
    }
    future<object_storage_attributes> get_object_metadata(object_name name, abort_source* as) override {
        auto info = co_await _client->get_object_info(name.bucket(), name.object(), as);
        co_return make_attributes(info.metadata);
    }
    abstract_lister make_object_lister(std::string bucket, std::string prefix, lister::filter_type filter) override {
        class list_impl : public abstract_lister::impl {
            shared_ptr<gcp::storage::client> _client;
            std::string _bucket, _prefix;
            lister::filter_type _filter;
            utils::gcp::storage::bucket_paging _paging;
            utils::chunked_vector<utils::gcp::storage::object_info> _info;
            size_t _pos;
            seastar::abort_source _as;

        public:
            list_impl(shared_ptr<gcp::storage::client> client, std::string bucket, std::string prefix, lister::filter_type filter)
                : _client(std::move(client))
                , _bucket(std::move(bucket))
                , _prefix(std::move(prefix))
                , _filter(std::move(filter))
                , _paging(1000)
                , _pos(0)
            {}
            future<std::optional<directory_entry>> get() override {
                std::filesystem::path dir(_prefix);
                while (true) {
                    if (_pos == _info.size()) {
                        _info.clear();
                        _info = co_await _client->list_objects(_bucket, _prefix, _paging, &_as);
                        _pos = 0;
                    }
                    if (_info.empty()) {
                        break;
                    }
                    auto& item = _info[_pos++];
                    directory_entry ent{item.name.substr(_prefix.size())};
                    if (_filter && !_filter(dir, ent)) {
                        continue;
                    }
                    co_return ent;
                }

                co_return std::nullopt;
            }
            future<> close() noexcept override {
                _as.request_abort();
                co_return;
            }
        };
        return abstract_lister::make<list_impl>(_client, std::move(bucket), std::move(prefix), std::move(filter));
    }
    future<> upload_file(std::filesystem::path path, object_name name, utils::upload_progress& up, seastar::abort_source* as) override {
        auto f = co_await open_file_dma(path.string(), open_flags::ro);
        auto s = co_await f.stat();
        uint64_t size = s.st_size;
        up.total += size;

        auto upload_one = [this, as, &up, &f](object_name name, uint64_t offset, uint64_t size) -> future<> {
            uint64_t pos = offset;
            auto sink = make_upload_sink(std::move(name), object_storage_attributes{}, as);
            while (size > 0) {
                auto rem = std::min(size, size_t(64*1024));
                auto buf = co_await f.dma_read_bulk<char>(pos, rem);
                auto n = buf.size();
                if (n == 0) {
                    break;
                }
                co_await sink.put(std::move(buf));
                up.uploaded += n;
                pos += n;
                size -= n;
            }
            co_await sink.flush();
            co_await sink.close();
        };
        constexpr size_t chunk_size = 8*1024*1024;

        if (size <= chunk_size) {
            co_await upload_one(std::move(name), 0, size);
            co_await f.close();
        } else {
            size_t cc = chunk_size;
            while ((cc * 32) < size) {
                cc <<= 1;
            }
            struct part {
                std::string name;
                uint64_t off, size;
            };
            std::vector<part> ranges;
            auto object = name.object();
            auto bucket = name.bucket();

            for (uint64_t off = 0; off < size;) {
                auto rem = std::min(size - off, cc);
                auto subname = fmt::format("{}-temp-{}-{}", object, off, off+rem);
                ranges.emplace_back(part{subname, off, rem});
                off += rem;
            }

            auto existing = (co_await _client->list_objects(bucket, fmt::format("{}-temp-", object), as))
                | std::views::transform([](auto& info) { return info.name; })
                | std::ranges::to<std::unordered_set<std::string>>()
            ;

            std::exception_ptr p;

            co_await parallel_for_each(ranges, [bucket, &upload_one, &existing](const part& p) -> future<> {
                if (!existing.count(p.name)) {
                    co_await upload_one(object_name(bucket, p.name), p.off, p.size);
                }
            });

            co_await f.close();

            auto names = ranges | std::views::transform([](auto& p) { return p.name; }) | std::ranges::to<std::vector<std::string>>();

            try {
                co_await _client->merge_objects(bucket, object, names, {}, as);
                co_await parallel_for_each(names, [this, bucket](auto& name) -> future<> {
                    // don't do this abortable. It is cleanup
                    co_await _client->delete_object(bucket, name);
                });
            } catch (...) {
                p = std::current_exception();
            }

            if (p) {
                // don't do this abortable. It is cleanup
                // Should not exist, but if we fail, make sure.
                co_await _client->delete_object(bucket, object);
                co_await coroutine::return_exception_ptr(std::move(p));
            }
        }

    }
    void update_config_sync(const db::object_storage_endpoint_param& ep) override {
        if (_config_update_gate.is_closed()) {
            osclog.info("config update gate is closed");
            return;
        }

        osclog.info("Updating GCS client config");

        auto holder = _config_update_gate.hold();
        auto new_client = make_gcs_client(ep, _memory);
        auto old_client = std::exchange(_client, std::move(new_client));
        // Both clients carry the same metric labels and the old one closes in
        // the background, so it has to release them before the new one takes
        // them over.
        old_client->unregister_metrics();
        _client->register_metrics(_metrics_labels);
        // Folded in before the close, so that the reported total does not dip
        // while the replaced client drains.
        auto snapshot = old_client->bytes();
        _replaced_bytes->read += snapshot.read;
        _replaced_bytes->written += snapshot.written;
        (void)old_client->close()
                .handle_exception([](std::exception_ptr ex) {
                    osclog.error("Failed to close old GCS client during config update: {}", ex);
                })
                .finally([old_client = std::move(old_client), replaced = _replaced_bytes, snapshot, h = std::move(holder)] {
                    // Whatever it finished while draining goes on top. Its counters
                    // only grow, so the delta cannot be negative. The counters are
                    // held by reference rather than through the wrapper, which this
                    // fiber can outlive.
                    auto drained = old_client->bytes();
                    replaced->read += drained.read - snapshot.read;
                    replaced->written += drained.written - snapshot.written;
                    osclog.info("Old GCS client cleanup done, use_count={}", old_client.use_count());
                });
    }
    void update_group_connections(const s3::group_connections&) override {
        // GCS client does not support per-scheduling-group connection budgeting
    }
    future<> close() override {
        osclog.info("Closing GCS client...");
        co_await _config_update_gate.close();
        co_await _client->close();
        osclog.info("Closed GCS client");
    }
};

shared_ptr<object_storage_client> sstables::make_object_storage_client(const db::object_storage_endpoint_param& ep, semaphore& memory, shard_client_factory cf, s3::group_connections connections) {
    if (ep.is_s3_storage()) {
        return seastar::make_shared<s3_client_wrapper>(ep, std::move(cf), std::move(connections));
    }
    if (ep.is_gs_storage()) {
        return seastar::make_shared<gs_client_wrapper>(ep, memory, std::move(cf));
    }
    throw std::invalid_argument(fmt::format("Not implemented: {}", ep));
}
