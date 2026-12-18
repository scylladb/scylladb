/*
 *
 * Modified by ScyllaDB
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

#pragma once

#include "utils/assert.hh"
#include <unordered_map>

#include <seastar/core/sstring.hh>
#include "snitch_base.hh"

namespace locator {

class bad_property_file_error : public std::exception {};

static constexpr const char* snitch_properties_filename = "cassandra-rackdc.properties";

// only these property values are supported
static constexpr const char* dc_property_key           = "dc";
static constexpr const char* rack_property_key         = "rack";
static constexpr const char* prefer_local_property_key = "prefer_local";
static constexpr const char* dc_suffix_property_key    = "dc_suffix";

// The file the snitch properties are read from: cfg.properties_file_name,
// or cassandra-rackdc.properties in the configuration directory.
sstring property_file_name(const snitch_config& cfg);

struct property_file {
    sstring name;
    std::unordered_map<sstring, sstring> values;

    // The value of dc_suffix, or an empty string if it is not set.
    sstring dc_suffix() const;

    [[noreturn]]
    void throw_bad_format(const sstring& line) const;

    [[noreturn]]
    void throw_incomplete_file() const;
};

// Throws bad_property_file_error if the file is malformed.
future<property_file> load_property_file(const snitch_config& cfg);

future<snitch> load_gossiping_property_file_snitch(const snitch_config& cfg);
future<snitch> load_ec2_snitch(const snitch_config& cfg);
future<snitch> load_ec2_multi_region_snitch(const snitch_config& cfg);
future<snitch> load_gce_snitch(const snitch_config& cfg);
future<snitch> load_azure_snitch(const snitch_config& cfg);

class production_snitch_base : public snitch_base {
public:
    static constexpr const char* default_dc   = "UNKNOWN_DC";
    static constexpr const char* default_rack = "UNKNOWN_RACK";

    explicit production_snitch_base(snitch_config);

    virtual void set_backreference(snitch_ptr& d) override;

private:
    virtual void set_my_dc_and_rack(const sstring& new_dc, const sstring& new_rack) override;
    virtual void set_prefer_local(bool prefer_local) override;

    virtual bool prefer_local() const noexcept override {
        return _prefer_local;
    }

protected:
    // Sets the datacenter, the rack and prefer_local on all shards.
    future<> set_on_all_shards(const snitch& s);

    sharded<snitch_ptr>& container() noexcept {
        SCYLLA_ASSERT(_backreference != nullptr);
        return _backreference->container();
    }

    snitch_ptr& local() noexcept {
        SCYLLA_ASSERT(_backreference != nullptr);
        return *_backreference;
    }

    const snitch_ptr& local() const noexcept {
        SCYLLA_ASSERT(_backreference != nullptr);
        return *_backreference;
    }

private:
    snitch_ptr* _backreference = nullptr;
protected:
    bool _prefer_local = false;
};
} // namespace locator
