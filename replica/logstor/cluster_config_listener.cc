/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "replica/logstor/cluster_config_listener.hh"
#include "db/cluster_config_registry.hh"
#include "replica/logstor/cluster_options.hh"

namespace replica::logstor {

using namespace db::cluster_config_registry;

cluster_config_listener::cluster_config_listener(db::cluster_config_manager& ccm, cluster_options& options) {
    // Registers a callback that sets `source` to the effective value of the option, which is the
    // stored value or the default.
    auto listen = [&] (std::string_view name, utils::updateable_value_source<double>& source) {
        _registrations.push_back(ccm.register_config_callback(seastar::sstring(name),
                [&source] (const option& opt, const db::cluster_config_manager::lookup_context&, std::optional<seastar::sstring> value) {
            source.set(to_floating_point(opt, value));
            return seastar::make_ready_future<>();
        }));
    };
    listen(option_name::logstor_critical_disk_utilization_level, options.critical_disk_utilization_level);
    listen(option_name::logstor_critical_memory_utilization_level, options.critical_memory_utilization_level);
}

seastar::future<> cluster_config_listener::stop() {
    for (auto& registration : _registrations) {
        co_await registration.stop();
    }
}

}
