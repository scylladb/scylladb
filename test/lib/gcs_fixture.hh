/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <functional>
#include <string>
#include <memory>

#include <seastar/core/future.hh>
#include <seastar/core/sstring.hh>

#include "utils/gcp/object_storage.hh"

/*
    Simple Google object storage endpoint provider. Uses the GCS that the GCP_STORAGE_*
    variables below describe if any of them is set, and the test environment's server
    (GS_SERVER_ADDRESS_FOR_TEST, which test.py starts) otherwise.

    Note: the below text blobs are service account credentials, including private keys. 
    _Never_ give any real privileges to these accounts, as we are obviously exposing them here.

    User1 is assumed to have permissions to read/write the bucket
    User2 is assumed to only have permissions to read the bucket, but permission to 
    impersonate User1.

    Note: the test server does not have any credentials or permissions, so
    for testing with such, leave them unset to skip those tests.

    * GCP_STORAGE_ENDPOINT - set to endpoint host. default is https://storage.googleapis.com
    * GCP_STORAGE_PROJECT - project in which to create bucket (if not specified)
    * GCP_STORAGE_USER_1_CREDENTIALS - set to credentials file for user1
    * GCP_STORAGE_USER_2_CREDENTIALS - set to credentials file for user2
    * GCP_STORAGE_BUCKET - set to test bucket
*/

class gcs_fixture {
    class impl;
    std::unique_ptr<impl> _impl;
public:
    gcs_fixture();
    ~gcs_fixture();

    utils::gcp::storage::client& client() const;

    const std::string& endpoint() const;
    const std::string& project() const;
    const std::string& bucket() const;

    // True when the endpoint is the test environment's server, Labaz, which takes
    // faults over its control path (https://github.com/xemul/labaz/blob/master/docs/faults.md).
    bool takes_faults() const;

    // Sends `method` to the control path, with `query` and a JSON `body`, and hands the
    // state the server replies with to `on_state`.
    seastar::future<> request_faults(seastar::sstring method, seastar::sstring query, seastar::sstring body,
                                     std::function<void(std::string_view)> on_state);

    // Removes the rules of the groups named "<bucket>/...". The server serves every
    // test at once, so a test names its rules' groups that way and removes only them.
    seastar::future<> reset_faults();

    void add_object_to_delete(const std::string&);

    seastar::future<> setup();
    seastar::future<> teardown();

    static gcs_fixture* active();
};

/**
 * Inheritance-only (intended at least) fixture
 * for getting a suite-shared fixture above and
 * also helping clean up test local objects.
 * 
 * If no suite-level gcs_fixture is active, it
 * will create one in setup and kill it in teardown
 */
class local_gcs_wrapper {
    std::unique_ptr<gcs_fixture> _local;
public:
    local_gcs_wrapper();
    ~local_gcs_wrapper();

    utils::gcp::storage::client& client() const;
    bool takes_faults() const;

    std::string endpoint;
    std::string project;
    std::string bucket;

    mutable std::vector<std::string> objects_to_delete;

    seastar::future<> setup();
    seastar::future<> teardown();
};
