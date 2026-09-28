/*
 *
 * Modified by ScyllaDB
 * Copyright (C) 2022-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

#pragma once

#include <vector>
#include <seastar/core/sstring.hh>

#include "gms/inet_address.hh"
#include "locator/host_id.hh"
#include "seastarx.hh"

using namespace seastar;

namespace locator {

using inet_address = gms::inet_address;

// Endpoint Data Center and Rack names
struct endpoint_dc_rack {
    sstring dc;
    sstring rack;

    static thread_local const endpoint_dc_rack default_location;

    bool operator==(const endpoint_dc_rack&) const = default;
};

using dc_rack_fn = seastar::noncopyable_function<std::optional<endpoint_dc_rack>(host_id)>;

using rack_list = std::vector<sstring>;

} // namespace locator

namespace std {

template<>
struct hash<locator::endpoint_dc_rack> {
    size_t operator()(const locator::endpoint_dc_rack& v) const;
};

} // namespace std
