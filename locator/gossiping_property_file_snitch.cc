/*
 *
 * Modified by ScyllaDB
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

#include "locator/gossiping_property_file_snitch.hh"

#include "gms/versioned_value.hh"
#include "gms/gossiper.hh"

namespace locator {
gossiping_property_file_snitch::gossiping_property_file_snitch(const snitch_config& cfg)
        : production_snitch_base(cfg)
        , _listen_address(cfg.listen_address) {
    if (_listen_address->addr().is_addr_any()) {
        snitch_logger().warn("Not gossiping INADDR_ANY as internal IP");
        _listen_address.reset();
    }
}

future<> gossiping_property_file_snitch::start() {
    if (this_shard_id() == 0) {
        co_await set_on_all_shards(co_await load_gossiping_property_file_snitch(_cfg));
    }
}

gms::application_state_map gossiping_property_file_snitch::get_app_states() const {
    gms::application_state_map ret = {
        {gms::application_state::DC, gms::versioned_value::datacenter(_my_dc)},
        {gms::application_state::RACK, gms::versioned_value::rack(_my_rack)},
    };
    if (_listen_address.has_value()) {
        sstring ip = format("{}", *_listen_address);
        ret.emplace(gms::application_state::INTERNAL_IP, gms::versioned_value::internal_ip(std::move(ip)));
    }
    return ret;
}

// Takes dc, rack and prefer_local from the property file.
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

        co_return s;
    } catch (...) {
        snitch_logger().error("Failed to parse a properties file ({}). Halting...", property_file_name(cfg));
        throw;
    }
}

} // namespace locator
