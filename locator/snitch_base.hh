/*
 *
 * Modified by ScyllaDB
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

#pragma once

#include "gms/endpoint_state.hh"
#include "locator/types.hh"
#include "gms/inet_address.hh"
#include <seastar/core/thread.hh>
#include <seastar/core/sharded.hh>
#include "utils/log.hh"

namespace gms {

class gossiper;
enum class application_state;

}

namespace locator {

typedef gms::inet_address inet_address;

struct snitch_config {
    sstring name = "SimpleSnitch";
    sstring properties_file_name = "";

    // Gossiping-property-file specific
    gms::inet_address listen_address;
    gms::inet_address broadcast_address;

    // GCE-specific
    sstring gce_meta_server_url = "";
};

// Where this node is and how it reaches its peers, as told by the configured
// snitch. Loaded once when the node starts, see load_snitch(), and not changed
// afterwards, so all shards read the same object.
struct snitch {
    static constexpr const char* default_dc   = "UNKNOWN_DC";
    static constexpr const char* default_rack = "UNKNOWN_RACK";

    // The class name of the configured snitch, for example
    // org.apache.cassandra.locator.GossipingPropertyFileSnitch.
    std::string_view name;

    // The datacenter and the rack of this node.
    endpoint_dc_rack location;

    // Tells this node to use the internal addresses of the peers in its DC.
    // Applied when the node starts, from the addresses saved in system.peers,
    // and when a peer's INTERNAL_IP gossip state arrives, see
    // storage_service::maybe_reconnect_to_preferred_ip().
    bool prefer_local = false;

    // The address to broadcast instead of the configured one.
    // Set by Ec2MultiRegionSnitch.
    std::optional<inet_address> public_address;

    // Gossiped as INTERNAL_IP when set.
    std::optional<sstring> internal_ip;
};

inline logging::logger& snitch_logger() {
    static logging::logger logger("snitch_logger");
    return logger;
}

// Loads the snitch named by cfg.name. Depending on the snitch, reads the
// property file or queries the instance metadata service of the cloud.
future<snitch> load_snitch(snitch_config cfg);

} // namespace locator
