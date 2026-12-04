/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "compaction/cluster_config_listener.hh"
#include "compaction/compaction_manager.hh"
#include "db/cluster_config_registry.hh"

namespace compaction {

using namespace db::cluster_config_registry;

cluster_config_listener::cluster_config_listener(db::cluster_config_manager& ccm, compaction_manager& cm) {
    // Registers `apply`, called with the option's effective value: the stored one, or its default.
    auto listen = [&] (std::string_view name, std::function<void(compaction_manager&, const option&, const std::optional<seastar::sstring>&)> apply) {
        const auto& opt = *find(name);
        _registrations.push_back(ccm.register_config_callback(seastar::sstring(name),
                [&cm, &opt, apply = std::move(apply)] (const db::cluster_config_manager::lookup_context&, std::optional<seastar::sstring> value) {
            apply(cm, opt, value);
            return seastar::make_ready_future<>();
        }));
    };
    listen(option_name::compaction_controller, [] (compaction_manager& cm, const option& opt, const std::optional<seastar::sstring>& value) {
        cm.set_compaction_controller(to_text(opt, value));
    });
    listen(option_name::compaction_rate_matching_controller_shadow_mode, [] (compaction_manager& cm, const option& opt, const std::optional<seastar::sstring>& value) {
        cm.set_rate_matching_shadow_mode(to_boolean(opt, value));
    });
    listen(option_name::compaction_rate_matching_controller_rate_window_in_seconds, [] (compaction_manager& cm, const option& opt, const std::optional<seastar::sstring>& value) {
        cm.set_rate_matching_rate_window(std::chrono::seconds(to_integer(opt, value)));
    });
    listen(option_name::compaction_rate_matching_controller_achieved_window_in_seconds, [] (compaction_manager& cm, const option& opt, const std::optional<seastar::sstring>& value) {
        cm.set_rate_matching_achieved_window(std::chrono::seconds(to_integer(opt, value)));
    });
    listen(option_name::compaction_rate_matching_controller_responsiveness, [] (compaction_manager& cm, const option& opt, const std::optional<seastar::sstring>& value) {
        cm.set_rate_matching_responsiveness(to_floating_point(opt, value));
    });
    listen(option_name::compaction_rate_matching_controller_max_step, [] (compaction_manager& cm, const option& opt, const std::optional<seastar::sstring>& value) {
        cm.set_rate_matching_max_step(to_floating_point(opt, value));
    });
    listen(option_name::compaction_normalization_factor, [] (compaction_manager& cm, const option& opt, const std::optional<seastar::sstring>& value) {
        cm.set_normalization_factor(to_floating_point(opt, value));
    });
}

seastar::future<> cluster_config_listener::stop() {
    for (auto& registration : _registrations) {
        co_await registration.stop();
    }
}

}
