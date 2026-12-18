/*
 *
 * Modified by ScyllaDB
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

#include "locator/snitch_base.hh"
#include "locator/production_snitch_base.hh"

#include <seastar/core/coroutine.hh>

namespace locator {

// Puts every node into the same datacenter and rack.
static future<snitch> load_simple_snitch(const snitch_config& cfg) {
    snitch s;
    s.location = endpoint_dc_rack{.dc = "datacenter1", .rack = "rack1"};
    return make_ready_future<snitch>(std::move(s));
}

// Assumes that the datacenter and the rack are encoded in the 2nd and the 3rd
// octets of the broadcast address.
static future<snitch> load_rack_inferring_snitch(const snitch_config& cfg) {
    auto& endpoint = cfg.broadcast_address;
    snitch s;
    s.location = endpoint_dc_rack{
        .dc = std::to_string(uint8_t(endpoint.bytes()[1])),
        .rack = std::to_string(uint8_t(endpoint.bytes()[2])),
    };
    return make_ready_future<snitch>(std::move(s));
}

struct snitch_class {
    std::string_view qualified_name;
    std::string_view short_name;
    future<snitch> (*load)(const snitch_config&);
};

static constexpr snitch_class snitch_classes[] = {
    {"org.apache.cassandra.locator.SimpleSnitch", "SimpleSnitch", load_simple_snitch},
    {"org.apache.cassandra.locator.RackInferringSnitch", "RackInferringSnitch", load_rack_inferring_snitch},
    {"org.apache.cassandra.locator.GossipingPropertyFileSnitch", "GossipingPropertyFileSnitch", load_gossiping_property_file_snitch},
    {"org.apache.cassandra.locator.Ec2Snitch", "Ec2Snitch", load_ec2_snitch},
    {"org.apache.cassandra.locator.Ec2MultiRegionSnitch", "Ec2MultiRegionSnitch", load_ec2_multi_region_snitch},
    {"org.apache.cassandra.locator.GoogleCloudSnitch", "GoogleCloudSnitch", load_gce_snitch},
    {"org.apache.cassandra.locator.AzureSnitch", "AzureSnitch", load_azure_snitch},
};

future<snitch> load_snitch(snitch_config cfg) {
    auto it = std::ranges::find_if(snitch_classes, [&cfg] (const snitch_class& snitch_class) {
        return cfg.name == snitch_class.qualified_name || cfg.name == snitch_class.short_name;
    });
    if (it == std::ranges::end(snitch_classes)) {
        snitch_logger().error("Can't create snitch {}: not supported", cfg.name);
        throw std::invalid_argument(fmt::format("Snitch {} is not supported", cfg.name));
    }

    auto s = co_await it->load(cfg);
    s.name = it->qualified_name;
    if (s.location.dc.empty()) {
        s.location.dc = snitch::default_dc;
        snitch_logger().warn("{} snitch attempted to set DC to an empty string, falling back to {}.", s.name, snitch::default_dc);
    }
    if (s.location.rack.empty()) {
        s.location.rack = snitch::default_rack;
        snitch_logger().warn("{} snitch attempted to set rack to an empty string, falling back to {}.", s.name, snitch::default_rack);
    }
    co_return s;
}

} // namespace locator
