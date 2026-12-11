/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <variant>
#include <string>
#include <chrono>
#include <functional>
#include <unordered_map>

#include <seastar/core/file.hh>
#include <seastar/core/future.hh>
#include <seastar/core/iostream.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/net/tls.hh>

#include "utils/rjson.hh"
#include "utils/object_storage_metrics.hh"
#include "utils/chunked_vector.hh"
#include "utils/seekable_source.hh"

namespace seastar {
class abort_source;
}

namespace utils::gcp {
    struct google_credentials;
}

namespace utils::gcp::storage {

    /**
     * List info on a named object in a bucket
     */
    /**
     * User-defined key/value attributes attached to an object.  The client maps
     * these onto the `metadata` member of the GCS object resource; callers deal
     * in plain key/value pairs and need not know that spelling.
     */
    using object_metadata = std::unordered_map<std::string, std::string>;

    struct object_info {
        std::string name;
        std::string content_type;
        uint64_t size;
        uint64_t generation;
        std::chrono::system_clock::time_point modified;
        object_metadata metadata;
        // TODO: what info do we need?
    };

    class client;

    struct bucket_paging {
    private:
        uint32_t max_results;
        std::string token;
        bool done;
        friend class client;
    public:
        bucket_paging(uint64_t max = 1000)
            : max_results(max)
            , done(false)
        {}
        bucket_paging(const bucket_paging&) = delete;
        bucket_paging(bucket_paging&&) = default;
    };

    /**
     * Minimal GCP object storage client
     */
    class client {
        class impl;
        class object_data_sink;
        class object_data_source;
        class ranged_download_source;
        class readable_file;
        shared_ptr<impl> _impl;
    public:
        static const std::string DEFAULT_ENDPOINT;
        /// Factory for obtaining a shard-local client (used for cross-shard dup)
        using shard_client_factory = std::function<shared_ptr<client>()>;

        client(client&&);

        /**
         * @endpoint - typically https://storage.googleapis.com.
         * @credentials - google credentials for accessing the bucket(s). Can be nullopt, but only really useful for mockup testing.
         * @certs - TLS certs (truststore). Optional TLS parameters for connecting to endpoint. Normally not required (default is 
         * using system trust iff endpoint is a https url)
         */
        client(std::string_view endpoint, std::optional<google_credentials> credentials, shared_ptr<seastar::tls::certificate_credentials> certs={});

        /**
         * Same as above, but with an additional memory limiting semaphore which will be shared across all up/download source/sinks to
         * limit buffer memory usage.
         */
        client(std::string_view endpoint, std::optional<google_credentials> credentials, seastar::semaphore& memory_limit, shared_ptr<seastar::tls::certificate_credentials> certs={});

        ~client();

        /**
         * Creates a named bucket in project and region, using storage_class
         */
        future<> create_bucket(std::string_view project, std::string_view bucket, std::string_view region = {}, std::string_view storage_class = {}, seastar::abort_source* = nullptr);
        /**
         * Creates a named bucket in project, using provided metadata json 
         * See https://cloud.google.com/storage/docs/creating-buckets
         */
        future<> create_bucket(std::string_view project, rjson::value meta, seastar::abort_source* = nullptr);
        /**
         * Deletes a bucket. Note: bucket must be empty.
         */
        future<> delete_bucket(std::string_view bucket, seastar::abort_source* = nullptr);

        /**
         * List objects in bucket. Optionally applies the @prefix as filter
         */
        future<utils::chunked_vector<object_info>> list_objects(std::string_view bucket, std::string_view prefix = {}, seastar::abort_source* = nullptr);

        /**
         * List objects in bucket. Optionally applies the @prefix as filter. Uses page size and offset as defined by 
         * the bucket_pager
         */
        future<utils::chunked_vector<object_info>> list_objects(std::string_view bucket, std::string_view prefix, bucket_paging&, seastar::abort_source* = nullptr);

        /**
         * Deletes a named object from bucket
         */
        future<> delete_object(std::string_view bucket, std::string_view object_name, seastar::abort_source* = nullptr);
        /**
         * Renames a named object in bucket
         */
        future<> rename_object(std::string_view bucket, std::string_view object_name, std::string_view new_name, seastar::abort_source* = nullptr);
        /**
         * Moves a named object from one bucket to a different one using new name
         */
        future<> rename_object(std::string_view bucket, std::string_view object_name, std::string_view new_bucket, std::string_view new_name, seastar::abort_source* = nullptr);
        /**
         * Copies a named object to @new_name
         */
        future<> copy_object(std::string_view bucket, std::string_view object_name, std::string_view to_name, object_metadata metadata = {}, seastar::abort_source* = nullptr);
        /**
         * Copies a named object to @new_bucket and @new_name
         */
        future<> copy_object(std::string_view bucket, std::string_view object_name, std::string_view new_bucket, std::string_view to_name, object_metadata metadata = {}, seastar::abort_source* = nullptr);

        /**
         * Merges sub-objects into a new destination. Actual file will be composed in order of subobject in `source_object`.
         * @return info of the created, merged object.
         */
        future<object_info> merge_objects(std::string_view bucket, std::string_view dest_object_name, const std::vector<std::string>& source_objects, rjson::value metadata = {}, seastar::abort_source* = nullptr);

        /**
         * Creates a data_sink for uploading data to a given name in bucket.
         *
         * @name - name of object to create/overwrite
         * @metadata - optional metadata to set in the created object.
         * 
         * Note: this will overwrite any existing object of the same name.
         */
        seastar::data_sink create_upload_sink(std::string_view bucket, std::string_view object_name, object_metadata metadata = {}, seastar::abort_source* = nullptr) const;
        /**
         * Creates a data_source for reading from a named object.
         */
        seekable_data_source create_download_source(std::string_view bucket, std::string_view object_name, seastar::abort_source* = nullptr) const;
        /**
         * Creates a data_source for reading the given range of a named object
         * with a single request, whose reply is returned as it arrives. Unlike
         * create_download_source(), it sends no request for the object's
         * metadata, so it doesn't check that the object doesn't change while
         * it is read: it is for objects which never change.
         *
         * The reply holds a connection until it is read to its end, or the
         * source is closed - also while the caller doesn't read it. So these
         * sources have a pool of connections of their own (see
         * set_stream_connections()), and past its cap, the one idle longest is
         * ended, and reads the rest of its range with a new request when its
         * caller reads it again (see utils::http::idle_streams).
         */
        seastar::data_source create_ranged_download_source(std::string_view bucket, std::string_view object_name, uint64_t offset, uint64_t length,
                seastar::abort_source* = nullptr) const;
        /**
         * Creates a readable file for a named object.
         * Unlike create_download_source, the returned file supports concurrent
         * read_dma calls because each read is a stateless HTTP range request.
         * @shard_factory is used for cross-shard dup() support.
         */
        seastar::file make_readable_file(std::string_view bucket, std::string_view object_name,
                                         shard_client_factory shard_factory = {},
                                         seastar::abort_source* as = nullptr) const;
        /**
         * Checks if an object exists.
         */
        future<bool> object_exists(std::string_view bucket, std::string_view object_name, seastar::abort_source* as = nullptr) const;
        /**
         * Retrieves object metadata.
         */
        future<object_info> get_object_info(std::string_view bucket, std::string_view object_name, seastar::abort_source* as = nullptr) const;
        /**
         * Bytes moved to and from objects by this client, for its owner to report.
         */
        utils::object_storage_bytes bytes() const;
        /**
         * Registers the http client metrics for this client under the labels the
         * caller supplies. The caller must hold at most one registered client per
         * label set, otherwise registration throws.
         */
        void register_metrics(utils::object_storage_metrics_labels);
        /**
         * Replaces the credentials of the requests that start after it. Open files and
         * upload sinks keep working.
         */
        void update_credentials(std::optional<google_credentials>);
        /**
         * Sets the cap of the pool of connections of the ranged downloads
         * (create_ranged_download_source()), apart from the pool of all the
         * other requests. By default utils::http::default_stream_connections.
         * Lowering it waits for the busy connections over the new cap to be
         * returned.
         */
        future<> set_stream_connections(unsigned);
        /**
         * Destroys resources. Must be called before releasing object
         */
        future<> close();
    };

    class storage_error : public std::runtime_error {
        int _status;
    public:
        storage_error(const std::string&);
        storage_error(int status, const std::string&);
        // TODO: make http::status_type non-nested type, and forward declarable
        int status() const {
            return _status;
        }
    };

    class permission_error : public storage_error {
    public:
        using mybase = storage_error;
        using mybase::mybase;
    };

    class failed_operation : public storage_error {
    public:
        using mybase = storage_error;
        using mybase::mybase;
    };

    class failed_upload_error : public failed_operation {
    public:
        using mybase = failed_operation;
        using mybase::mybase;
    };
}
