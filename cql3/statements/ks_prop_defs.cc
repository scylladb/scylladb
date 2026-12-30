/*
 * Copyright (C) 2015-present ScyllaDB
 *
 * Modified by ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

#include <seastar/core/format.hh>
#include <seastar/core/sstring.hh>
#include "utils/assert.hh"
#include "cql3/statements/ks_prop_defs.hh"
#include "cql3/statements/request_validations.hh"
#include "data_dictionary/data_dictionary.hh"
#include "data_dictionary/keyspace_metadata.hh"
#include "locator/token_metadata.hh"
#include "locator/abstract_replication_strategy.hh"
#include "exceptions/exceptions.hh"
#include "gms/feature_service.hh"
#include "db/config.hh"
#include "db/cluster_config_registry.hh"
#include "cql3/statements/cluster_config_props.hh"
#include <random>
#include "locator/tablets.hh"

namespace cql3 {

namespace statements {

namespace {

constexpr auto keyspace_scope = db::cluster_config_registry::scope::keyspace;

// Fold this statement's registry-backed keyspace properties into an existing
// stored-config map: a present value sets/overwrites the key, `= NULL` (encoded as
// nullopt by config_updates) removes it.
std::map<sstring, sstring> apply_config_updates(
        std::map<sstring, sstring> config_options,
        const property_definitions& props,
        const gms::feature_service& feat) {
    for (auto& [name, value] : cluster_config_props::config_updates(keyspace_scope, props, feat)) {
        if (value) {
            config_options[name] = std::move(*value);
        } else {
            config_options.erase(name);
        }
    }
    return config_options;
}

}

static logging::logger logger("ks_prop_defs");

static
locator::replication_strategy_config_option
expand_to_racks(const locator::token_metadata& tm,
                const sstring& dc,
                const locator::replication_strategy_config_option& rf,
                const locator::replication_strategy_config_options& old_options)
{
    auto dc_racks = locator::get_allowed_racks(tm, dc);

    logger.debug("expand_to_racks: dc={} rf={} allowed_racks={}", dc, rf, dc_racks);

    if (!tm.get_topology().get_datacenters().contains(dc)) {
        throw exceptions::configuration_exception(fmt::format("Unrecognized datacenter name '{}'", dc));
    }

    auto data = locator::abstract_replication_strategy::parse_replication_factor(rf);
    data.validate(std::ranges::to<std::unordered_set<sstring>>(dc_racks));

    if (data.is_rack_based()) {
        return rf;
    }

    if (data.count() == 0) {
        return locator::rack_list();
    }

    if (data.count() > dc_racks.size()) {
        throw exceptions::configuration_exception(fmt::format(
                "Replication factor {} exceeds the number of racks ({}) in dc {}", data.count(), dc_racks.size(), dc));
    }

    // Handle ALTER:
    // ([]|0) -> numeric is allowed, there are no existing replicas
    // numeric -> numeric' is not supported unless numeric == numeric'. User should convert RF to rack list of equal count first.
    // rack_list -> len(rack_list) is allowed (no-op)
    // rack_list -> numeric is not allowed
    if (old_options.contains(dc)) {
        auto& old_rf_val = old_options.at(dc);
        auto old_rf = locator::replication_factor_data(old_rf_val);
        if (old_rf.is_rack_based()) {
            if (old_rf.count() == data.count()) {
                return old_rf_val;
            } else if (old_rf.count() > 0) {
                throw exceptions::configuration_exception(fmt::format(
                        "Cannot change replication factor for '{}' from {} to numeric {}, use rack list instead",
                        dc, old_rf_val, data.count()));
            }
        } else if (old_rf.count() == data.count()) {
            return rf;
        } else if (old_rf.count() > 0) {
            throw exceptions::configuration_exception(fmt::format(
                    "Cannot change replication factor for '{}' from {} to {}, only rack list is allowed",
                    dc, old_rf_val, data.count()));
        }
    }

    // If the replication factor is less than the number of racks, pick rf racks at random.
    if (data.count() < dc_racks.size()) {
        static thread_local auto gen = std::default_random_engine(std::random_device{}());
        std::ranges::shuffle(dc_racks, gen);
        dc_racks.resize(data.count());
    }

    return dc_racks;
}

static locator::replication_strategy_config_options prepare_options(
        const sstring& strategy_class,
        const locator::token_metadata& tm,
        bool rf_rack_valid_keyspaces,
        bool enforce_rack_list,
        locator::replication_strategy_config_options options,
        const locator::replication_strategy_config_options& old_options,
        bool rack_list_enabled,
        bool uses_tablets,
        const std::map<sstring, sstring>& preferred_rack,
        bool is_alter) {
    options.erase(ks_prop_defs::REPLICATION_STRATEGY_CLASS_KEY);

    auto is_nts = locator::abstract_replication_strategy::to_qualified_class_name(strategy_class) == "org.apache.cassandra.locator.NetworkTopologyStrategy";
    const auto& all_dcs = tm.get_datacenter_racks_token_owners();
    auto auto_expand_racks = uses_tablets && rack_list_enabled && (rf_rack_valid_keyspaces || enforce_rack_list);

    logger.debug("prepare_options: {}: is_nts={} auto_expand_racks={} rack_list_enabled={} old_options={} new_options={} all_dcs={}",
                 strategy_class, is_nts, auto_expand_racks, rack_list_enabled, old_options, options, all_dcs);

    if (!is_nts) {
        return options;
    }

    if (uses_tablets) {
        for (const auto& opt: old_options) {
            if (opt.first == ks_prop_defs::REPLICATION_FACTOR_KEY) {
                on_internal_error(logger, format("prepare_options: old_options contains invalid key '{}'", ks_prop_defs::REPLICATION_FACTOR_KEY));
            }
            if (!options.contains(opt.first)) {
                throw exceptions::configuration_exception(fmt::format("Attempted to implicitly drop replicas in datacenter {}. If this is the desired behavior, set replication factor to 0 in {} explicitly.", opt.first, opt.first));
            }
        }
    }

    // For users' convenience, expand the 'replication_factor' option into a replication factor for each DC.
    // If the user simply switches from another strategy without providing any options,
    // but the other strategy used the 'replication_factor' option, it will also be expanded.
    // See issue CASSANDRA-14303.
    std::optional<sstring> rf;
    auto it = options.find(ks_prop_defs::REPLICATION_FACTOR_KEY);
    if (it != options.end()) {
        // Expand: the user explicitly provided a 'replication_factor'.
        try {
            rf = std::get<sstring>(it->second);
        } catch (...) {
            throw exceptions::configuration_exception(fmt::format("Invalid replication factor: {}: must be a string holding a numerical value", it->second));
        }
        options.erase(it);
    } else if (options.empty()) {
        auto it = old_options.find(ks_prop_defs::REPLICATION_FACTOR_KEY);
        if (it != old_options.end()) {
            // Expand: the user switched from another strategy that specified a 'replication_factor'
            // and didn't provide any additional options.
            rf = std::get<sstring>(it->second);
        }
    }

    if (rf && uses_tablets && is_alter) {
        throw exceptions::invalid_request_exception("'replication_factor' tag is not allowed when executing ALTER KEYSPACE with tablets, please list the DCs explicitly");
    }

    // Validate options.
    bool numeric_to_rack_list_transition = false;
    bool rf_change = false;
    for (auto&& [dc, opt] : options) {
        locator::replication_factor_data rf(opt);

        std::optional<locator::replication_factor_data> old_rf;
        auto i = old_options.find(dc);
        if (i != old_options.end()) {
            old_rf = locator::replication_factor_data(i->second);
        }

        rf_change = rf_change || (old_rf && old_rf->count() != rf.count()) || (!old_rf && rf.count() != 0);
        if (!rf.is_rack_based()) {
            if (old_rf && old_rf->is_rack_based() && rf.count() != 0) {
                if (old_rf->count() != rf.count()) {
                    throw exceptions::configuration_exception(fmt::format(
                            "Cannot change replication factor for '{}' from {} to {} when the old value was a rack list",
                            dc, old_options.at(dc), opt));
                } else {
                    options[dc] = i->second; // Preserve rack list.
                }
            }
            continue;
        }
        if (!rack_list_enabled) {
            throw exceptions::configuration_exception(fmt::format(
                    "Using rack list for '{}' is not allowed because the 'rf_rack_list' feature is disabled", dc));
        }
        if (!uses_tablets) {
            throw exceptions::configuration_exception(fmt::format(
                    "Using rack list for '{}' is not allowed because the keyspace is not using tablets", dc));
        }
        auto& racks = rf.get_rack_list();
        if (std::unordered_set<sstring>(racks.begin(), racks.end()).size() != rf.count()) {
            throw exceptions::configuration_exception(fmt::format(
                    "Rack list for '{}' contains duplicate entries", dc));
        }
        numeric_to_rack_list_transition = numeric_to_rack_list_transition || (old_rf && !old_rf->is_rack_based() && old_rf->count() != 0);
    }

    if (numeric_to_rack_list_transition && rf_change) {
        throw exceptions::configuration_exception("Cannot change replication factor from numeric to rack list and rf value at the same time");
    }

    if (!rf && options.empty() && old_options.empty()) {
        if (all_dcs.empty()) {
            throw request_validations::invalid_request("No data centers found in the cluster, cannot determine replication factor");
        }
        for (const auto& [dc, racks_map] : all_dcs) {
            if (racks_map.empty()) {
                continue;
            }
            options.emplace(dc, std::to_string(racks_map.size()));
        }
    }

    if (rf.has_value()) {
        locator::replication_factor_data::parse(*rf);

        // We keep previously specified DC factors for safety.
        for (const auto& opt : old_options) {
            if (opt.first != ks_prop_defs::REPLICATION_FACTOR_KEY) {
                options.insert(opt);
            }
        }

        for (const auto& dc : tm.get_topology().get_datacenters()) {
            options.emplace(dc, *rf);
        }
    }

    // Checked before the expansion below, which would turn a numeric RF into a rack list.
    for (const auto& [dc, rack] : preferred_rack) {
        auto it = options.find(dc);
        if (it == options.end()) {
            // It may still come from the old options below; keyspace_metadata::validate()
            // rejects the datacenter if it does not.
            continue;
        }
        locator::replication_factor_data dc_rf(it->second);
        if (dc_rf.count() == 0) {
            throw exceptions::configuration_exception(
                fmt::format("preferred_rack references datacenter '{}' which has no replicas", dc));
        }
        if (!dc_rf.is_rack_based()) {
            throw exceptions::configuration_exception(
                fmt::format("preferred_rack requires rack-based replication for datacenter '{}', but replication factor is numeric", dc));
        }
    }

    if (auto_expand_racks) {
        for (const auto& [dc, dc_rf] : options) {
            options[dc] = expand_to_racks(tm, dc, dc_rf, old_options);
        }
    }

    // #22688 / #20039 - check for illegal, empty options (after above expand)
    // moved to here. We want to be able to remove dc:s once rf=0, 
    // in which case, the options actually serialized in result mutations
    // will in extreme cases in fact be empty -> cannot do this check in 
    // verify_options. We only want to apply this constraint on the input
    // provided by the user
    if (options.empty() && !tm.get_topology().get_datacenters().empty()) {
        throw exceptions::configuration_exception("Configuration for at least one datacenter must be present");
    }

    if (uses_tablets) {
        // We keep previously specified DC factors for safety.
        for (const auto& opt: old_options) {
            if (opt.first != ks_prop_defs::REPLICATION_FACTOR_KEY) {
                options.insert(opt);
            }
        }
    }

    // #22688 - filter out any dc*:0 and dc*:[] entries - consider these
    // null and void (removed).
    std::erase_if(options, [] (const auto& e) {
        auto& [dc, rf] = e;
        return locator::replication_factor_data(rf).count() == 0;
    });

    return options;
}

ks_prop_defs::ks_prop_defs(property_definitions::map_type options) {
    map_type replication_opts, storage_opts, tablets_opts, durable_writes_opts, consistency_opts, preferred_rack_opts;
    bool has_preferred_rack = false;

    auto read_property_into = [] (auto& map, const sstring& name, const sstring& value, const sstring& tag) {
        auto prefix = sstring(tag) + ":";
        if (!name.starts_with(prefix)) {
            throw std::runtime_error(seastar::format("ks_prop_defs: Expected name to start with \"{}\", but got: \"{}\"", prefix, name));
        }
        map[name.substr(prefix.size())] = value;
    };

    for (const auto& [name, value] : options) {
        if (name.starts_with(KW_DURABLE_WRITES)) {
            read_property_into(durable_writes_opts, name, value, KW_DURABLE_WRITES);
        } else if (name.starts_with(KW_REPLICATION)) {
            read_property_into(replication_opts, name, value, KW_REPLICATION);
        } else if (name.starts_with(KW_TABLETS)) {
            read_property_into(tablets_opts, name, value, KW_TABLETS);
        } else if (name.starts_with(KW_STORAGE)) {
            read_property_into(storage_opts, name, value, KW_STORAGE);
        } else if (name.starts_with(KW_CONSISTENCY)) {
            read_property_into(consistency_opts, name, value, KW_CONSISTENCY);
        } else if (name == KW_PREFERRED_RACK) {
            has_preferred_rack = true;
        } else if (name.starts_with(KW_PREFERRED_RACK)) {
            has_preferred_rack = true;
            read_property_into(preferred_rack_opts, name, value, KW_PREFERRED_RACK);
        }
    }

    if (!replication_opts.empty())
        add_property(KW_REPLICATION, from_flattened_map(replication_opts));
    if (!storage_opts.empty())
        add_property(KW_STORAGE, storage_opts);
    if (!tablets_opts.empty())
        add_property(KW_TABLETS, tablets_opts);
    if (!durable_writes_opts.empty())
        add_property(KW_DURABLE_WRITES, durable_writes_opts.begin()->second);
    if (!consistency_opts.empty()) {
        add_property(KW_CONSISTENCY, consistency_opts.begin()->second);
    }
    if (has_preferred_rack) {
        add_property(KW_PREFERRED_RACK, preferred_rack_opts);
    }
}

void ks_prop_defs::validate(const gms::feature_service& feat) {
    // Skip validation if the strategy class is already set as it means we've already
    // prepared (and redoing it would set strategyClass back to null, which we don't want)
    if (_strategy_class) {
        return;
    }

    cluster_config_props::ensure_registry_supported(keyspace_scope, *this, feat);

    auto keywords = ks_prop_defs::keywords();
    keywords.merge(cluster_config_props::supported_config_keywords(keyspace_scope, feat));
    property_definitions::validate(keywords);

    cluster_config_props::validate_config_values(keyspace_scope, *this, feat);

    auto replication_options = get_replication_options();
    if (replication_options.contains(REPLICATION_STRATEGY_CLASS_KEY)) {
        const auto& class_name = replication_options[REPLICATION_STRATEGY_CLASS_KEY];
        if (!std::holds_alternative<sstring>(class_name)) {
            throw exceptions::configuration_exception(seastar::format("Invalid replication strategy class: {}", class_name));
        }
        _strategy_class = std::get<sstring>(class_name);
    }
}

locator::replication_strategy_config_options ks_prop_defs::get_replication_options() const {
    auto replication_options = get_extended_map(KW_REPLICATION);
    if (replication_options) {
        return replication_options.value();
    }
    return {};
}

data_dictionary::storage_options ks_prop_defs::get_storage_options() const {
    data_dictionary::storage_options opts;
    auto options_map = get_map(KW_STORAGE);
    if (options_map) {
        auto it = options_map->find("type");
        if (it != options_map->end()) {
            sstring storage_type = it->second;
            options_map->erase(it);
            opts.value = data_dictionary::storage_options::from_map(storage_type, std::move(*options_map));
        }
    }
    return opts;
}

std::optional<unsigned> ks_prop_defs::get_initial_tablets(std::optional<unsigned> default_value, bool enforce_tablets) const {
    auto tablets_options = get_map(KW_TABLETS);
    if (!tablets_options) {
        return default_value;
    }

    unsigned initial_count = 0;
    auto it = tablets_options->find("enabled");
    if (it != tablets_options->end()) {
        auto enabled = it->second;
        tablets_options->erase(it);

        if (enabled == "true") {
            // nothing
        } else if (enabled == "false") {
            if (enforce_tablets) {
                throw exceptions::configuration_exception("Cannot disable tablets for keyspace since tablets are enforced using the `tablets_mode_for_new_keyspaces: enforced` config option.");
            }
            return std::nullopt;
        } else {
            throw exceptions::configuration_exception(sstring("Tablets enabled value must be true or false; found: ") + enabled);
        }
    }

    it = tablets_options->find("initial");
    if (it != tablets_options->end()) {
        try {
            initial_count = std::stol(it->second);
        } catch (...) {
            throw exceptions::configuration_exception(sstring("Initial tablets value should be numeric; found ") + it->second);
        }
        tablets_options->erase(it);
    }

    if (!tablets_options->empty()) {
        throw exceptions::configuration_exception(sstring("Unrecognized tablets option ") + tablets_options->begin()->first);
    }

    return initial_count;
}

std::optional<data_dictionary::consistency_config_option> ks_prop_defs::get_consistency_option() const {
    auto value = get_simple(KW_CONSISTENCY);
    if (value) {
        return data_dictionary::consistency_config_option_from_string(value.value());
    } else {
        return std::nullopt;
    }
}

std::optional<property_definitions::map_type> ks_prop_defs::get_preferred_rack() const {
    return get_map(KW_PREFERRED_RACK);
}

std::optional<sstring> ks_prop_defs::get_replication_strategy_class() const {
    return _strategy_class;
}

void ks_prop_defs::set_default_replication_strategy_class_option() {
    auto options = get_replication_options();
    if (!options.contains(REPLICATION_STRATEGY_CLASS_KEY)) {
        options[REPLICATION_STRATEGY_CLASS_KEY] = DEFAULT_REPLICATION_STRATEGY_CLASS;
        remove_property(KW_REPLICATION);
        add_property(KW_REPLICATION, std::move(options));
    }
}

bool ks_prop_defs::get_durable_writes() const {
    return get_boolean(KW_DURABLE_WRITES, true);
}

bool ks_prop_defs::has_keyspace_config_properties(const gms::feature_service& feat) const {
    return std::ranges::any_of(_properties, [&feat] (const auto& entry) {
        return cluster_config_props::is_config_property(keyspace_scope, entry.first, feat);
    });
}

bool ks_prop_defs::has_non_keyspace_config_properties(const gms::feature_service& feat) const {
    return std::ranges::any_of(_properties, [&feat] (const auto& entry) {
        return !cluster_config_props::is_config_property(keyspace_scope, entry.first, feat);
    });
}

std::vector<std::pair<sstring, std::optional<sstring>>> ks_prop_defs::get_keyspace_config_updates(const gms::feature_service& feat) const {
    return cluster_config_props::config_updates(keyspace_scope, *this, feat);
}

lw_shared_ptr<data_dictionary::keyspace_metadata> ks_prop_defs::as_ks_metadata(sstring ks_name, const locator::token_metadata& tm, const gms::feature_service& feat, const db::config& cfg) {
    auto sc = get_replication_strategy_class().value();
    // if tablets options have not been specified, but tablets are globally enabled, set the value to 0. The strategy will
    // validate it and throw an error if it does not support tablets.
    auto enable_tablets = feat.tablets && cfg.enable_tablets_by_default();
    std::optional<unsigned> default_initial_tablets = enable_tablets ? std::optional<unsigned>(0) : std::nullopt;
    auto initial_tablets = get_initial_tablets(default_initial_tablets, cfg.enforce_tablets());
    bool uses_tablets = initial_tablets.has_value();
    bool rack_list_enabled = utils::get_local_injector().enter("create_with_numeric") ? false : feat.rack_list_rf;
    bool enforce_rack_list = cfg.enforce_rack_list() || data_dictionary::is_strongly_consistent(get_consistency_option());
    auto preferred_rack = get_preferred_rack().value_or(map_type{});
    auto options = prepare_options(sc, tm, cfg.rf_rack_valid_keyspaces(), enforce_rack_list, get_replication_options(), {}, rack_list_enabled, uses_tablets, preferred_rack, false);
    auto config_options = apply_config_updates({}, *this, feat);
    return data_dictionary::keyspace_metadata::new_keyspace(ks_name, sc,
            std::move(options), initial_tablets, get_consistency_option(), get_boolean(KW_DURABLE_WRITES, true), get_storage_options(), {}, std::nullopt, std::move(config_options), std::move(preferred_rack));
}

lw_shared_ptr<data_dictionary::keyspace_metadata> ks_prop_defs::as_ks_metadata_update(lw_shared_ptr<data_dictionary::keyspace_metadata> old, const locator::token_metadata& tm, const gms::feature_service& feat, const db::config& cfg) {
    // Switching a keyspace to or from strong consistency would have to move the data it
    // already holds between two write paths, so the consistency option cannot be altered.
    // Restating the value the keyspace already has is allowed, so that a keyspace can be
    // described and altered back.
    if (const auto consistency = get_consistency_option();
            consistency && *consistency != old->consistency_option().value_or(data_dictionary::consistency_config_option::eventual)) {
        throw exceptions::invalid_request_exception("Cannot alter consistency option of a keyspace");
    }

    locator::replication_strategy_config_options options;
    const auto& old_options = old->strategy_options();
    // if tablets options have not been specified, inherit them if it's tablets-enabled KS
    auto initial_tablets = get_initial_tablets(old->initial_tablets());
    auto uses_tablets = initial_tablets.has_value();
    if (old->uses_tablets() != uses_tablets) {
        throw exceptions::invalid_request_exception("Cannot alter replication strategy vnode/tablets flavor");
    }
    auto sc = get_replication_strategy_class();
    bool rack_list_enabled = utils::get_local_injector().enter("create_with_numeric") ? false : feat.rack_list_rf;
    auto preferred_rack = get_preferred_rack().value_or(old->preferred_rack());
    if (sc) {
        bool enforce_rack_list = cfg.enforce_rack_list() || data_dictionary::is_strongly_consistent(old->consistency_option());
        options = prepare_options(*sc, tm, cfg.rf_rack_valid_keyspaces(), enforce_rack_list, get_replication_options(), old_options, rack_list_enabled, uses_tablets, preferred_rack, true);
    } else {
        sc = old->strategy_name();
        options = old_options;
    }
    auto config_options = apply_config_updates(old->config_options(), *this, feat);
    auto storage = get_storage_options();
    // Storage options which don't mention 'disk_cache' keep the keyspace's
    // choice: only 'disk_cache': 'none' removes the cache. ALTER KEYSPACE
    // restates the storage options of a keyspace on object storage also to
    // change any of its other options, such as its replication, and leaving
    // the option out then mustn't evict all of the keyspace's cached pages.
    auto* new_storage = std::get_if<data_dictionary::storage_options::object_storage>(&storage.value);
    auto* old_storage = std::get_if<data_dictionary::storage_options::object_storage>(&old->get_storage_options().value);
    if (auto storage_map = get_map(KW_STORAGE); new_storage && old_storage && storage_map && !storage_map->contains("disk_cache")) {
        new_storage->disk_cache = old_storage->disk_cache;
    }
    return data_dictionary::keyspace_metadata::new_keyspace(old->name(), *sc, options, initial_tablets, old->consistency_option(), get_boolean(KW_DURABLE_WRITES, true), std::move(storage), {}, old->next_strategy_options_opt(), std::move(config_options), std::move(preferred_rack));
}

namespace {

void add_prefixed_key(const sstring& prefix, const property_definitions::map_type& in, property_definitions::map_type& out) {
    for (const auto& [in_key, in_value]: in) {
        out[fmt::format("{}:{}", prefix, in_key)] = in_value;
    }
}

void add_prefixed_key(const sstring& prefix, const property_definitions::extended_map_type& in, property_definitions::map_type& out) {
    add_prefixed_key(prefix, to_flattened_map(in), out);
}

} // namespace

property_definitions::map_type ks_prop_defs::flattened() const {
    map_type result;

    for (auto kw : {
            ks_prop_defs::KW_REPLICATION,
            ks_prop_defs::KW_STORAGE,
            ks_prop_defs::KW_TABLETS}) {
        if (auto val_opt = get_extended_map(kw)) {
            add_prefixed_key(kw, *val_opt, result);
        }
    }

    for (auto kw : {ks_prop_defs::KW_DURABLE_WRITES}) {
        if (auto val_opt = get_simple(kw)) {
            // Use nested map for backwards compatibility, ks_prop_defs() constructor expects this.
            add_prefixed_key(kw, std::map<sstring, sstring>({{sstring(kw), to_sstring(*val_opt)}}), result);
        }
    }

    // The bare key marks the option as set, so that an empty map, which unsets it, survives.
    if (auto preferred_rack = get_preferred_rack()) {
        result[KW_PREFERRED_RACK] = "";
        add_prefixed_key(KW_PREFERRED_RACK, *preferred_rack, result);
    }

    return {result};
}

}

}
