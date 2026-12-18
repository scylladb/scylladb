/*
 *
 * Modified by ScyllaDB
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

#include "locator/production_snitch_base.hh"

#include <seastar/core/coroutine.hh>

namespace locator {

// Takes dc, rack and prefer_local from the property file, which has the
// following format:
//
// dc=<Data Center name>
// rack=<Rack name>
// prefer_local=<true|false>
//
// The node can't start without it.
future<snitch> load_gossiping_property_file_snitch(const snitch_config& cfg) {
    try {
        const auto file = co_await load_property_file(cfg);

        snitch s;

        // Rack and Data Center have to be defined in the properties file!
        if (!file.values.contains(dc_property_key) || !file.values.contains(rack_property_key)) {
            file.throw_incomplete_file();
        }

        s.location = endpoint_dc_rack{
            .dc = file.values.at(dc_property_key),
            .rack = file.values.at(rack_property_key),
        };

        // "prefer_local" is FALSE by default
        if (file.values.contains(prefer_local_property_key)) {
            if (file.values.at(prefer_local_property_key) == "false") {
                s.prefer_local = false;
            } else if (file.values.at(prefer_local_property_key) == "true") {
                s.prefer_local = true;
            } else {
                file.throw_bad_format("prefer_local configuration is malformed");
            }
        }

        if (cfg.listen_address.addr().is_addr_any()) {
            snitch_logger().warn("Not gossiping INADDR_ANY as internal IP");
        } else {
            s.internal_ip = format("{}", cfg.listen_address);
        }

        co_return s;
    } catch (...) {
        snitch_logger().error("Failed to parse a properties file ({}). Halting...", property_file_name(cfg));
        throw;
    }
}

} // namespace locator
