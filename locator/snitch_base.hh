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

struct snitch_ptr;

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

// What a snitch loads when the node starts.
struct snitch {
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

class snitch_base {
public:
    using ptr_type = std::unique_ptr<snitch_base>;

    snitch_base(const snitch_config& cfg) : _cfg(cfg) {}

    /**
     * returns a String representing the rack local node belongs to
     */
    sstring get_rack() const {
        return _my_rack;
    }

    /**
     * returns a String representing the datacenter local node belongs to
     */
    sstring get_datacenter() const {
        return _my_dc;
    }

    locator::endpoint_dc_rack get_location() const {
        return locator::endpoint_dc_rack{
            .dc = get_datacenter(),
            .rack = get_rack(),
        };
    }

    virtual std::optional<inet_address> get_public_address() const noexcept { return std::nullopt; }

    /**
     * returns whatever info snitch wants to gossip
     */
    virtual gms::application_state_map get_app_states() const;

    virtual ~snitch_base() = default;

    // noop by default
    virtual future<> start() {
        return make_ready_future<>();
    }

    // noop by default
    virtual void set_my_dc_and_rack(const sstring& new_dc, const sstring& enw_rack) {};
    virtual void set_prefer_local(bool prefer_local) {};

    virtual sstring get_name() const = 0;

    // should be called for production snitches before calling start()
    virtual void set_backreference(snitch_ptr& d)  {
        //noop by default
    }

    // tells whether the INTERNAL_IP address should be preferred over endpoint address
    virtual bool prefer_local() const noexcept {
        return false;
    }

protected:
    sstring _my_dc;
    sstring _my_rack;
    snitch_config _cfg;
};

struct snitch_ptr : public peering_sharded_service<snitch_ptr> {
    using ptr_type = snitch_base::ptr_type;
    future<> start() {
        if (_ptr) {
            return _ptr->start();
        } else {
            return make_ready_future<>();
        }
    }

    snitch_base* operator->() {
        return _ptr.get();
    }
    const snitch_base* operator->() const {
        return _ptr.get();
    }

    operator bool() const {
        return _ptr ? true : false;
    }

    snitch_ptr(const snitch_config cfg);

private:
    ptr_type _ptr;
};

} // namespace locator
