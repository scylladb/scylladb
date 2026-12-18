/*
 * Modified by ScyllaDB
 * Copyright (C) 2018-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */
#include "locator/production_snitch_base.hh"
#include "db/system_keyspace.hh"
#include "gms/gossiper.hh"
#include "message/messaging_service.hh"
#include "db/config.hh"

#include <boost/algorithm/string/trim.hpp>
#include <boost/algorithm/string/classification.hpp>
#include <boost/algorithm/string/split.hpp>
#include <seastar/core/coroutine.hh>
#include <seastar/core/file.hh>

#include <sstream>
#include <unordered_set>

namespace locator {

production_snitch_base::production_snitch_base(snitch_config cfg)
        : snitch_base(cfg) {
}

void production_snitch_base::set_backreference(snitch_ptr& d) {
    _backreference = &d;
}

void production_snitch_base::set_my_dc_and_rack(const sstring& new_dc, const sstring& new_rack) {
    if (!new_dc.empty()) {
        _my_dc = new_dc;
    } else {
        _my_dc = default_dc;
        snitch_logger().warn("{} snitch attempted to set DC to an empty string, falling back to {}.", get_name(), default_dc);
    }

    if (!new_rack.empty()) {
        _my_rack = new_rack;
    } else {
        _my_rack = default_rack;
        snitch_logger().warn("{} snitch attempted to set rack to an empty string, falling back to {}.", get_name(), default_rack);
    }
}

void production_snitch_base::set_prefer_local(bool prefer_local) {
    _prefer_local = prefer_local;
}

future<> production_snitch_base::set_on_all_shards(const snitch& s) {
    return container().invoke_on_all([dc = s.location.dc, rack = s.location.rack, prefer_local = s.prefer_local] (snitch_ptr& local_s) {
        local_s->set_my_dc_and_rack(dc, rack);
        local_s->set_prefer_local(prefer_local);
    });
}

sstring property_file_name(const snitch_config& cfg) {
    if (!cfg.properties_file_name.empty()) {
        return cfg.properties_file_name;
    }
    return db::config::get_conf_sub(snitch_properties_filename).string();
}

sstring property_file::dc_suffix() const {
    auto it = values.find(dc_suffix_property_key);
    return it != values.end() ? it->second : sstring();
}

[[noreturn]]
static void throw_double_declaration(const property_file& file, const sstring& key) {
    snitch_logger().warn("double \"{}\" declaration in {}", key, file.name);
    throw bad_property_file_error();
}

[[noreturn]]
void property_file::throw_bad_format(const sstring& line) const {
    snitch_logger().warn("Bad format in properties file {}: {}", name, line);
    throw bad_property_file_error();
}

[[noreturn]]
void property_file::throw_incomplete_file() const {
    snitch_logger().warn("Property file {} is incomplete. Some obligatory fields are missing.", name);
    throw bad_property_file_error();
}

future<property_file> load_property_file(const snitch_config& cfg) {
    using namespace boost::algorithm;

    static const std::unordered_set<sstring> allowed_property_keys({
            dc_property_key,
            rack_property_key,
            prefer_local_property_key,
            dc_suffix_property_key });

    property_file file{.name = property_file_name(cfg)};
    auto f = co_await open_file_dma(file.name, open_flags::ro);
    auto s = co_await f.size();
    auto tb = co_await f.dma_read_exactly<char>(0, s);

    std::string line;
    std::istringstream istrm(std::string(tb.get(), s));
    std::vector<std::string> split_line;

    while (std::getline(istrm, line)) {
        trim(line);

        // Skip comments or empty lines
        if (!line.size() || line.at(0) == '#') {
            continue;
        }

        split_line.clear();
        split(split_line, line, is_any_of("="));

        if (split_line.size() != 2) {
            file.throw_bad_format(line);
        }

        auto key = split_line[0]; trim(key);
        auto val = split_line[1]; trim(val);

        if (val.empty() || !allowed_property_keys.contains(key)) {
            file.throw_bad_format(line);
        }

        if (file.values.contains(key)) {
            throw_double_declaration(file, key);
        }

        file.values[key] = val;
    }
    co_return file;
}

} // namespace locator
