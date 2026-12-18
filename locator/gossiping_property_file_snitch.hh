/*
 *
 * Modified by ScyllaDB
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

#pragma once

#include <sstream>
#include <optional>
#include "production_snitch_base.hh"

namespace locator {

/**
 * cassandra-rackdc.properties file has the following format:
 *
 * dc=<Data Center name>
 * rack=<Rack name>
 * prefer_local=<true|false>
 */
class gossiping_property_file_snitch : public production_snitch_base {
public:
    virtual gms::application_state_map get_app_states() const override;
    virtual future<> start() override;
    virtual sstring get_name() const override {
        return "org.apache.cassandra.locator.GossipingPropertyFileSnitch";
    }

    gossiping_property_file_snitch(const snitch_config&);

private:
    /**
     * Take dc, rack and prefer_local from the parsed property file
     * and set them on all shards.
     */
    future<> load_configuration();

    /**
     * Read and parse the property file. The node can't start without it.
     */
    future<> read_property_file();

private:
    std::istringstream _istrm;
    unsigned _file_reader_cpu_id;
    std::optional<gms::inet_address> _listen_address;
};
} // namespace locator
