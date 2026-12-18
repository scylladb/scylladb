/*
 *
 * Modified by ScyllaDB
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

#include "locator/ec2_multi_region_snitch.hh"
#include "exceptions/exceptions.hh"
#include "gms/gossiper.hh"

static constexpr const char* PUBLIC_IP_QUERY_REQ  = "/latest/meta-data/public-ipv4";
static constexpr const char* PRIVATE_IP_QUERY_REQ = "/latest/meta-data/local-ipv4";

static constexpr const char* PUBLIC_IPV6_QUERY_REQ  = "/latest/meta-data/network/interfaces/macs/{}/ipv6s";
static constexpr const char* PRIVATE_MAC_QUERY = "/latest/meta-data/network/interfaces/macs";

namespace locator {
ec2_multi_region_snitch::ec2_multi_region_snitch(const snitch_config& cfg)
    : ec2_snitch(cfg)
{}

// Like load_ec2_snitch(), and also makes the node broadcast its public
// address and gossip its private one.
future<snitch> load_ec2_multi_region_snitch(const snitch_config& cfg) {
    auto s = co_await load_ec2_snitch(cfg);
    s.prefer_local = true;

    inet_address public_address;
    sstring private_address;

    auto token = co_await aws_api_call(ec2_snitch::AWS_QUERY_SERVER_ADDR, ec2_snitch::AWS_QUERY_SERVER_PORT, ec2_snitch::TOKEN_REQ_ENDPOINT, std::nullopt);

    try {
        auto broadcast = cfg.broadcast_address;
        if (broadcast.addr().is_ipv6()) {
            auto macs = co_await aws_api_call(ec2_snitch::AWS_QUERY_SERVER_ADDR, ec2_snitch::AWS_QUERY_SERVER_PORT, PRIVATE_MAC_QUERY, token);
            // we should just get a single line, ending in '/'. If there are more than one mac, we should
            // maybe try to loop the addresses and exclude local/link-local etc, but these addresses typically 
            // are already filtered by aws, so probably does not help. For now, just warn and pick first address.
            auto i = macs.find('/');
            auto mac = macs.substr(0, i);
            if (i != std::string::npos && ++i != macs.size()) {
                snitch_logger().warn("Ec2MultiRegionSnitch (ipv6): more than one MAC address listed ({}). Will use first.", macs);
            }
            auto ipv6 = co_await aws_api_call(ec2_snitch::AWS_QUERY_SERVER_ADDR, ec2_snitch::AWS_QUERY_SERVER_PORT, format(PUBLIC_IPV6_QUERY_REQ, mac), token);
            public_address = inet_address(ipv6);
            private_address = ipv6;
        } else {
            auto pub_addr = co_await aws_api_call(ec2_snitch::AWS_QUERY_SERVER_ADDR, ec2_snitch::AWS_QUERY_SERVER_PORT, PUBLIC_IP_QUERY_REQ, token);
            public_address = inet_address(pub_addr);
        }
    } catch (...) {
        std::throw_with_nested(exceptions::configuration_exception("Failed to get a Public IP. Public IP is a requirement for Ec2MultiRegionSnitch. Consider using a different snitch if your instance doesn't have it"));
    }
    snitch_logger().info("Ec2MultiRegionSnitch using publicIP as identifier: {}", public_address);

    if (!public_address.addr().is_ipv6()) {
        sstring priv_addr = co_await aws_api_call(ec2_snitch::AWS_QUERY_SERVER_ADDR, ec2_snitch::AWS_QUERY_SERVER_PORT, PRIVATE_IP_QUERY_REQ, token);
        private_address = priv_addr;
    }

    s.public_address = public_address;
    s.internal_ip = private_address;
    co_return s;
}

future<> ec2_multi_region_snitch::start() {
    if (this_shard_id() == 0) {
        auto s = co_await load_ec2_multi_region_snitch(_cfg);
        _local_public_address = *s.public_address;
        _local_private_address = *s.internal_ip;
        co_await set_on_all_shards(s);
    }
}

gms::application_state_map ec2_multi_region_snitch::get_app_states() const {
    return {
        {gms::application_state::DC, gms::versioned_value::datacenter(_my_dc)},
        {gms::application_state::RACK, gms::versioned_value::rack(_my_rack)},
        {gms::application_state::INTERNAL_IP, gms::versioned_value::internal_ip(_local_private_address)},
    };
}

} // namespace locator
