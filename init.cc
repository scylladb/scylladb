/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "init.hh"
#include "gms/inet_address.hh"
#include "seastarx.hh"
#include "db/config.hh"

#include <seastar/core/coroutine.hh>
#include "sstables/sstable_compressor_factory.hh"
#include "gms/feature_service.hh"
#include "gms/features.hh"
#ifdef __cpp_impl_reflection
#include <meta>
#endif
#include "alternator/features.hh"
#include "auth/features.hh"
#include "cdc/features.hh"
#include "cql3/features.hh"
#include "db/features.hh"
#include "index/features.hh"
#include "locator/features.hh"
#include "message/features.hh"
#include "repair/features.hh"
#include "replica/features.hh"
#include "service/features.hh"
#include "sstables/features.hh"

logging::logger startlog("init");

using namespace std::string_literals;

std::set<gms::inet_address> get_seeds_from_db_config(const db::config& cfg,
                                                     const gms::inet_address broadcast_address,
                                                     const bool fail_on_lookup_error) {
    auto preferred = cfg.listen_interface_prefer_ipv6() ? std::make_optional(net::inet_address::family::INET6) : std::nullopt;
    auto family = cfg.enable_ipv6_dns_lookup() || preferred ? std::nullopt : std::make_optional(net::inet_address::family::INET);
    const auto listen = gms::inet_address::lookup(cfg.listen_address(), family).get();
    auto seed_provider = cfg.seed_provider();

    std::set<gms::inet_address> seeds;
    if (seed_provider.parameters.contains("seeds")) {
        for (const auto& seed : utils::split_comma_separated_list(seed_provider.parameters.at("seeds"))) {
            try {
                seeds.emplace(gms::inet_address::lookup(seed, family, preferred).get());
            } catch (...) {
                if (fail_on_lookup_error) {
                    startlog.error("Bad configuration: invalid value in 'seeds': '{}': {:t}", seed, std::current_exception());
                    throw bad_configuration_error();
                }
                startlog.warn("Bad configuration: invalid value in 'seeds': '{}': {}. Node will continue booting since already bootstrapped.",
                               seed,
                               std::current_exception());
            }
        }
    }
    if (seeds.empty()) {
        seeds.emplace("127.0.0.1");
    }
    startlog.info("seeds={{{}}}, listen_address={}, broadcast_address={}",
            fmt::join(seeds, ", "), listen, broadcast_address);
    if (broadcast_address != listen && seeds.contains(listen)) {
        startlog.error("Use broadcast_address instead of listen_address for seeds list");
        throw std::runtime_error("Use broadcast_address for seeds list");
    }
    if (!cfg.replace_node_first_boot().empty() && seeds.contains(broadcast_address)) {
        startlog.error("Bad configuration: replace-node-first-boot is not allowed for seed nodes");
        throw bad_configuration_error();
    }
    if ((!cfg.replace_address_first_boot().empty() || !cfg.replace_address().empty()) && seeds.contains(broadcast_address)) {
        startlog.error("Bad configuration: replace-address and replace-address-first-boot are not allowed for seed nodes");
        throw bad_configuration_error();
    }

    return seeds;
}

#ifdef __cpp_impl_reflection
// Adds all the gms::feature_definition variables of the namespace `ns`.
template <std::meta::info ns>
static void add_features_of(std::vector<gms::feature_definition*>& v) {
    template for (constexpr auto m : std::define_static_array(std::meta::members_of(ns, std::meta::access_context::unchecked()))) {
        if constexpr (std::meta::is_variable(m) && std::meta::type_of(m) == ^^gms::feature_definition) {
            v.push_back(&[:m:]);
        }
    }
}
#endif

std::span<gms::feature_definition* const> all_cluster_features() {
    static const auto all = [] {
        std::vector<gms::feature_definition*> v;
#ifdef __cpp_impl_reflection
        // With C++26 reflection, the components' "all" lists aren't needed.
        // Our compiler (clang) doesn't support reflection yet; once it does,
        // remove these lists and the #else branch.
        add_features_of<^^gms::features>(v);
        add_features_of<^^alternator::features>(v);
        add_features_of<^^auth::features>(v);
        add_features_of<^^cdc::features>(v);
        add_features_of<^^cql3::features>(v);
        add_features_of<^^db::features>(v);
        add_features_of<^^secondary_index::features>(v);
        add_features_of<^^locator::features>(v);
        add_features_of<^^netw::features>(v);
        add_features_of<^^repair::features>(v);
        add_features_of<^^replica::features>(v);
        add_features_of<^^service::features>(v);
        add_features_of<^^sstables::features>(v);
#else
        using list = std::span<gms::feature_definition* const>;
        for (list l : {list(gms::features::all), list(alternator::features::all), list(auth::features::all),
                list(cdc::features::all), list(cql3::features::all), list(db::features::all),
                list(secondary_index::features::all), list(locator::features::all), list(netw::features::all),
                list(repair::features::all), list(replica::features::all), list(service::features::all),
                list(sstables::features::all)}) {
            v.insert(v.end(), l.begin(), l.end());
        }
#endif
        return v;
    }();
    return all;
}

std::set<sstring> get_disabled_features_from_db_config(const db::config& cfg, std::set<sstring> disabled) {
    switch (sstables::version_from_string(cfg.sstable_format())) {
    case sstables::sstable_version_types::md:
        startlog.warn("sstable_format must be 'me', 'mt' or 'mu', '{}' is specified", cfg.sstable_format());
        break;
    case sstables::sstable_version_types::me:
        break;
    case sstables::sstable_version_types::ms:
        startlog.warn("sstable_format must be 'me', 'mt' or 'mu', '{}' is specified", cfg.sstable_format());
        break;
    case sstables::sstable_version_types::mt:
        break;
    case sstables::sstable_version_types::mu:
        break;
    default:
        SCYLLA_ASSERT(false && "Invalid sstable_format");
    }

    if (!cfg.enable_user_defined_functions()) {
        disabled.insert("UDF");
    } else {
        if (!cfg.check_experimental(db::experimental_features_t::feature::UDF)) {
            throw std::runtime_error(
                    "You must use both enable_user_defined_functions and experimental_features:udf "
                    "to enable user-defined functions");
        }
    }

    if (!cfg.check_experimental(db::experimental_features_t::feature::STRONGLY_CONSISTENT_TABLES)) {
        disabled.insert("STRONGLY_CONSISTENT_TABLES"s);
    }
    if (!cfg.check_experimental(db::experimental_features_t::feature::LOGSTOR)) {
        disabled.insert("LOGSTOR"s);
    }
    if (!cfg.table_digest_insensitive_to_expiry()) {
        disabled.insert("TABLE_DIGEST_INSENSITIVE_TO_EXPIRY"s);
    }

    if (!gms::is_test_only_feature_enabled()) {
        disabled.insert("TEST_ONLY_FEATURE"s);
    }

    return disabled;
}

std::vector<std::reference_wrapper<configurable>>& configurable::configurables() {
    static std::vector<std::reference_wrapper<configurable>> configurables;
    return configurables;
}

void configurable::register_configurable(configurable & c) {
    configurables().emplace_back(std::ref(c));
}

void configurable::append_all(db::config& cfg, boost::program_options::options_description_easy_init& init) {
    for (configurable& c : configurables()) {
        c.append_options(cfg, init);
    }
}

future<configurable::notify_set> configurable::init_all(const boost::program_options::variables_map& opts, const db::config& cfg, db::extensions& exts, const service_set& services) {
    notify_set res;
    for (auto& c : configurables()) {
        auto f = co_await c.get().initialize_ex(opts, cfg, exts, services);
        if (f) {
            res._listeners.emplace_back(std::move(f));
        }
    }
    co_return res;
}

future<configurable::notify_set> configurable::init_all(const db::config& cfg, db::extensions& exts, const service_set& services) {
    return do_with(boost::program_options::variables_map{}, [&](auto& opts) {
        return init_all(opts, cfg, exts, services);
    });
}

future<> configurable::notify_set::notify_all(system_state e) {
    co_return co_await do_for_each(_listeners, [e](const notify_func& c) {
        return c(e);
    });
}

class service_set::impl {
public:
    void add(std::any value) {
        _services.emplace(value.type(), value);
    }
    std::any find(const std::type_info& type) const {
        return _services.at(type);
    }
private:
    std::unordered_map<std::type_index, std::any> _services;
};

service_set::service_set()
    : _impl(std::make_unique<impl>())
{}
service_set::~service_set() = default;

void service_set::add(std::any value) {
    _impl->add(std::move(value));
} 

std::any service_set::find(const std::type_info& type) const {
    return _impl->find(type);
}

// Placed here to avoid dependency on db::config in compress.cc,
// where the rest of default_sstable_compressor_factory_config is.
auto default_sstable_compressor_factory_config::from_db_config(
    const db::config& cfg,
    std::span<const unsigned> numa_config) -> self
{
    return self {
        .register_metrics = true,
        .enable_writing_dictionaries = cfg.sstable_compression_dictionaries_enable_writing,
        .memory_fraction_starting_at_which_we_stop_writing_dicts = cfg.sstable_compression_dictionaries_memory_budget_fraction,
        .numa_config{numa_config.begin(), numa_config.end()},
    };
}
