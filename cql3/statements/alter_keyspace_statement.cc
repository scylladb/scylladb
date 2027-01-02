/*
 * Copyright (C) 2015-present ScyllaDB
 *
 * Modified by ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

#include <fmt/format.h>
#include <seastar/core/coroutine.hh>
#include <seastar/core/on_internal_error.hh>
#include <stdexcept>
#include <vector>
#include "alter_keyspace_statement.hh"
#include "cql3/statements/property_definitions.hh"
#include "locator/tablets.hh"
#include "locator/abstract_replication_strategy.hh"
#include "mutation/canonical_mutation.hh"
#include "prepared_statement.hh"
#include <seastar/coroutine/exception.hh>
#include "service/migration_manager.hh"
#include "service/storage_proxy.hh"
#include "service/topology_mutation.hh"
#include "db/system_keyspace.hh"
#include "data_dictionary/data_dictionary.hh"
#include "data_dictionary/keyspace_metadata.hh"
#include "cql3/query_processor.hh"
#include "cql3/cql_config.hh"
#include "cql3/statements/cf_prop_defs.hh"
#include "cql3/statements/ks_prop_defs.hh"
#include "cql3/statements/strong_consistency/statement_helpers.hh"
#include "create_keyspace_statement.hh"
#include "gms/feature_service.hh"
#include "replica/database.hh"
#include "db/config.hh"
#include "db/schema_tables.hh"
#include "db/pitr/backup_period.hh"
#include "db/pitr/restore_mark.hh"
#include "db/pitr/local_keys.hh"
#include "db/pitr/pitr.hh"
#include "cql3/untyped_result_set.hh"

using namespace std::string_literals;

static logging::logger mylogger("alter_keyspace");

bool is_system_keyspace(std::string_view keyspace);

cql3::statements::alter_keyspace_statement::alter_keyspace_statement(sstring name, ::shared_ptr<ks_prop_defs> attrs)
    : _name(name)
    , _attrs(std::move(attrs))
{}

const sstring& cql3::statements::alter_keyspace_statement::keyspace() const {
    return _name;
}

future<> cql3::statements::alter_keyspace_statement::check_access(query_processor& qp, const service::client_state& state) const {
    co_await state.has_keyspace_access(_name, auth::permission::ALTER);
    co_await db::pitr::check_permission(state, *_attrs);
}

static unsigned get_abs_rf_diff(const locator::replication_strategy_config_option& curr_rf, const locator::replication_strategy_config_option& new_rf) {
    return std::abs(int(locator::get_replication_factor(curr_rf)) - int(locator::get_replication_factor(new_rf)));
}

void cql3::statements::alter_keyspace_statement::validate(query_processor& qp, const service::client_state& state) const {
        auto tmp = _name;
        std::transform(tmp.begin(), tmp.end(), tmp.begin(), ::tolower);
        if (is_system_keyspace(tmp)) {
            throw exceptions::invalid_request_exception("Cannot alter system keyspace");
        }

        _attrs->validate(qp.proxy().features());

        if (!bool(_attrs->get_replication_strategy_class()) && !_attrs->get_replication_options().empty()) {
            throw exceptions::configuration_exception("Missing replication strategy class");
        }
        try {
            auto ks = qp.db().find_keyspace(_name);
            if (data_dictionary::is_strongly_consistent(ks.metadata()->consistency_option())) {
                strong_consistency::reject_auto_repair_options_for_strong_consistency(*_attrs);
            }
            data_dictionary::storage_options current_options = ks.metadata()->get_storage_options();
            data_dictionary::storage_options new_options = _attrs->get_storage_options();
            if (!qp.proxy().features().keyspace_storage_options && !new_options.is_local_type()) {
                throw exceptions::invalid_request_exception("Keyspace storage options not supported in the cluster");
            }
            // A statement which sets only cluster-config properties keeps the keyspace's
            // storage options (see prepare_schema_mutations()), so they mustn't be checked
            // against those of _attrs - which, as the statement doesn't mention storage, are
            // local, and would be rejected for a keyspace on object storage.
            const bool config_only = _attrs->has_keyspace_config_properties(qp.proxy().features())
                    && !_attrs->has_non_keyspace_config_properties(qp.proxy().features());
            if (!config_only && !current_options.can_update_to(new_options)) {
                throw exceptions::invalid_request_exception(seastar::format("Cannot alter storage options: {} to {} is not supported",
                        current_options.type_string(), new_options.type_string()));
            }

            auto new_ks = _attrs->as_ks_metadata_update(ks.metadata(), *qp.proxy().get_token_metadata_ptr(), qp.proxy().features(), qp.db().get_config());

            auto tmptr = qp.proxy().get_token_metadata_ptr();
            const auto& topo = tmptr->get_topology();

            if (ks.get_replication_strategy().uses_tablets()) {
                auto& current_rf_per_dc = ks.metadata()->strategy_options();
                auto new_rf_per_dc = _attrs->get_replication_options();
                new_rf_per_dc.erase(ks_prop_defs::REPLICATION_STRATEGY_CLASS_KEY);
                // Check if multi-RF change is allowed: all DC changes must be 0->N or N->0.
                auto all_changes_are_0_N = [&] {
                    for (const auto& [dc, new_rf] : new_rf_per_dc) {
                        auto old_rf_val = size_t(0);
                        if (auto it = current_rf_per_dc.find(dc); it != current_rf_per_dc.end()) {
                            old_rf_val = locator::get_replication_factor(it->second);
                        }
                        auto new_rf_val = locator::get_replication_factor(new_rf);
                        if (old_rf_val != new_rf_val && old_rf_val != 0 && new_rf_val != 0) {
                            return false;
                        }
                    }
                    return true;
                };
                unsigned total_abs_rfs_diff = 0;
                for (const auto& [new_dc, new_rf] : new_rf_per_dc) {
                    auto old_rf = locator::replication_strategy_config_option(sstring("0"));
                    if (auto new_dc_in_current_mapping = current_rf_per_dc.find(new_dc);
                             new_dc_in_current_mapping != current_rf_per_dc.end()) {
                        old_rf = new_dc_in_current_mapping->second;
                    } else if (!topo.get_datacenters().contains(new_dc)) {
                        // This means that the DC listed in ALTER doesn't exist. This error will be reported later,
                        // during validation in abstract_replication_strategy::validate_replication_strategy.
                        // We can't report this error now, because it'd change the order of errors reported:
                        // first we need to report non-existing DCs, then if RFs aren't changed by too much.
                        continue;
                    }
                    if (total_abs_rfs_diff += get_abs_rf_diff(old_rf, new_rf); total_abs_rfs_diff >= 2 &&
                            !(qp.proxy().features().keyspace_multi_rf_change && locator::uses_rack_list_exclusively(current_rf_per_dc)
                            && locator::uses_rack_list_exclusively(new_ks->strategy_options()) && all_changes_are_0_N())) {
                        throw exceptions::invalid_request_exception("Only one DC's RF can be changed at a time and not by more than 1");
                    }
                }
            }

            locator::replication_strategy_params params(new_ks->strategy_options(), new_ks->initial_tablets(), new_ks->consistency_option());
            auto new_rs = locator::abstract_replication_strategy::create_replication_strategy(new_ks->strategy_name(), params, topo);
            if (new_rs->is_per_table() != ks.get_replication_strategy().is_per_table()) {
                throw exceptions::invalid_request_exception(format("Cannot alter replication strategy vnode/tablets flavor"));
            }
        } catch (const std::runtime_error& e) {
            throw exceptions::invalid_request_exception(e.what());
        }
#if 0
        // The strategy is validated through KSMetaData.validate() in announceKeyspaceUpdate below.
        // However, for backward compatibility with thrift, this doesn't validate unexpected options yet,
        // so doing proper validation here.
        AbstractReplicationStrategy.validateReplicationStrategy(name,
                                                                AbstractReplicationStrategy.getClass(attrs.getReplicationStrategyClass()),
                                                                StorageService.instance.getTokenMetadata(),
                                                                DatabaseDescriptor.getEndpointSnitch(),
                                                                attrs.getReplicationOptions());
#endif
}

bool cql3::statements::alter_keyspace_statement::changes_tablets(query_processor& qp) const {
    auto ks = qp.db().find_keyspace(_name);
    return ks.get_replication_strategy().uses_tablets() && !_attrs->get_replication_options().empty();
}

future<std::tuple<::shared_ptr<cql_transport::event::schema_change>, cql3::cql_warnings_vec>>
cql3::statements::alter_keyspace_statement::prepare_schema_mutations(query_processor& qp, service::query_state& state, const query_options& options, service::group0_batch& mc) const {
    using namespace cql_transport;
    bool unknown_keyspace = false;
    try {
        event::schema_change::target_type target_type = event::schema_change::target_type::KEYSPACE;
        auto ks = qp.db().find_keyspace(_name);
        const bool has_config_props = _attrs->has_keyspace_config_properties(qp.proxy().features());
        const bool has_legacy_props = _attrs->has_non_keyspace_config_properties(qp.proxy().features());
        std::vector<sstring> warnings;
        const bool enables_pitr = has_config_props && db::pitr::enables_continuous_backup(_attrs->get_keyspace_config_updates(qp.proxy().features()));
        if (enables_pitr) {
            co_await db::pitr::check_location_for_enabling(qp);
        }
        if (has_config_props) {
            if (auto warning = co_await db::pitr::long_retention_warning(qp,
                        _attrs->get_keyspace_config_updates(qp.proxy().features()) | std::ranges::to<std::map>())) {
                warnings.push_back(std::move(*warning));
            }
        }
        auto warn_about_pitr = [&] (const data_dictionary::keyspace_metadata& new_ks_md) -> future<> {
            if (enables_pitr) {
                if (auto warning = db::pitr::skipped_tables_warning(new_ks_md, ks.metadata()->cf_meta_data())) {
                    warnings.push_back(std::move(*warning));
                }
                if (auto warning = co_await db::pitr::local_keys_warning(qp, new_ks_md, ks.metadata()->cf_meta_data())) {
                    warnings.push_back(std::move(*warning));
                }
            }
        };

        // A tablets replication-factor change completes through the deferred
        // topology-request path, whose payload (ks_prop_defs::flattened()) carries no
        // registry-backed config keys, so config properties combined with it would be
        // dropped silently. Every other mix of config and legacy properties resolves
        // synchronously below, where as_ks_metadata_update() folds the config updates in.
        if (has_config_props && changes_tablets(qp)) {
            throw exceptions::invalid_request_exception(
                    "Cannot combine cluster-config keyspace properties with a tablets replication-factor "
                    "change in the same ALTER KEYSPACE statement; issue them as separate statements");
        }

        // A config-only ALTER KEYSPACE takes a dedicated path that copies the existing
        // keyspace_metadata verbatim and swaps only config_options. This is a correctness
        // requirement, not an optimization: the generic path below rebuilds the metadata from
        // _attrs via as_ks_metadata_update(), which re-applies DEFAULTS for every legacy
        // property the statement did not mention -- get_boolean(KW_DURABLE_WRITES, true) and
        // get_storage_options() (a default-constructed, i.e. local, storage_options). Routing
        // "ALTER KEYSPACE ks WITH <config_prop> = ..." through that rebuild would silently reset
        // durable_writes to true and clobber non-local storage options.
        //
        // Note the resulting asymmetry: a MIXED statement (config + legacy properties) does go
        // through the rebuild, so it still re-applies those defaults. That is pre-existing
        // ALTER KEYSPACE behavior for any statement carrying legacy properties and is not
        // changed here; only the config-only case is made non-destructive.
        //
        // changes_tablets(qp) requires a replication map, a legacy property, so the
        // config-only path never takes the deferred topology-request path.
        if (has_config_props && !has_legacy_props) {
            auto updated_keyspace_configs = ks.metadata()->config_options();
            auto config_updates = _attrs->get_keyspace_config_updates(qp.proxy().features());
            for (auto&& [config_name, value] : config_updates) {
                if (value) {
                    updated_keyspace_configs[config_name] = *value;
                } else {
                    updated_keyspace_configs.erase(config_name);
                }
            }

            auto updated_ks_md = data_dictionary::keyspace_metadata::new_keyspace(*ks.metadata());
            updated_ks_md->set_config_options(std::move(updated_keyspace_configs));
            co_await warn_about_pitr(*updated_ks_md);
            auto muts = service::prepare_keyspace_update_announcement(qp.db().real_database(), updated_ks_md, mc.write_timestamp());
            co_await db::pitr::record_alter_keyspace(qp, *ks.metadata(), *updated_ks_md, muts, mc.write_timestamp());
            mc.add_mutations(std::move(muts), "CQL alter keyspace");

            co_return std::make_tuple(
                    ::make_shared<event::schema_change>(event::schema_change::change_type::UPDATED, target_type, _name),
                    std::move(warnings));
        }

        auto ks_md = ks.metadata();
        const auto tmptr = qp.proxy().get_token_metadata_ptr();
        const auto& topo = tmptr->get_topology();
        const auto& feat = qp.proxy().features();
        auto ks_md_update = _attrs->as_ks_metadata_update(ks_md, *tmptr, feat, qp.db().get_config());
        co_await db::pitr::check_new_keyspace(qp, *ks_md, *ks_md_update);
        co_await warn_about_pitr(*ks_md_update);
        utils::chunked_vector<mutation> muts;

        auto ts = mc.write_timestamp();
        auto global_request_id = mc.new_group0_state_id();

        const bool rf_change_ongoing = qp.proxy().features().rack_list_rf
                && (_attrs->get_preferred_rack() || changes_tablets(qp))
                && co_await qp.ongoing_rf_change(mc.guard(), _name);
        // preferred_rack is validated against the current replication, which a running
        // RF change is about to replace.
        if (_attrs->get_preferred_rack() && rf_change_ongoing) {
            co_await coroutine::return_exception(exceptions::invalid_request_exception(
                    format("An RF change for keyspace {} is ongoing, retry altering preferred_rack later.", _name)));
        }

        // we only want to run the tablets path if there are actually any tablets changes, not only schema changes
        // TODO: the current `if (changes_tablets(qp))` is insufficient: someone may set the same RFs as before,
        //       and we'll unnecessarily trigger the processing path for ALTER tablets KS,
        //       when in reality nothing or only schema is being changed
        if (changes_tablets(qp)) {
            if (!qp.proxy().features().topology_global_request_queue && !qp.topology_global_queue_empty()) {
                co_await coroutine::return_exception(
                    exceptions::invalid_request_exception("Another global topology request is ongoing, please retry."));
            }
            if (rf_change_ongoing) {
                co_await coroutine::return_exception(
                        exceptions::invalid_request_exception(format("Another RF change for this keyspace {} ongoing, please retry.", _name)));
            }
            // Until a restore ends, a write may exist in only one replica, which
            // this may remove.
            for (const auto& [name, s] : ks_md->cf_meta_data()) {
                if (db::pitr::is_being_restored(*s)) {
                    co_await coroutine::return_exception(exceptions::invalid_request_exception(
                            format("Cannot change the replication of the keyspace {} while its table {} is being restored, retry when the restore ends.", _name, name)));
                }
            }
            qp.db().real_database().validate_keyspace_update(*ks_md_update);

            service::topology_mutation_builder builder(ts);
            service::topology_request_tracking_mutation_builder rtbuilder{global_request_id, qp.proxy().features().topology_requests_type_column};
            rtbuilder.set("done", false)
                     .set("start_time", db_clock::now());
            if (!qp.proxy().features().topology_global_request_queue) {
                builder.set_global_topology_request(service::global_topology_request::keyspace_rf_change);
                builder.set_global_topology_request_id(global_request_id);
                builder.set_new_keyspace_rf_change_data(_name, _attrs->flattened());
            } else {
                builder.queue_global_topology_request_id(global_request_id);
                rtbuilder.set("request_type", service::global_topology_request::keyspace_rf_change)
                         .set_new_keyspace_rf_change_data(_name, _attrs->flattened());

            };
            service::topology_change change{{builder.build()}};

            auto topo_schema = qp.db().find_schema(db::system_keyspace::NAME, db::system_keyspace::TOPOLOGY);
            std::ranges::transform(change.mutations, std::back_inserter(muts), [topo_schema] (const canonical_mutation& cm) {
                return cm.to_mutation(topo_schema);
            });

            service::topology_change req_change{{rtbuilder.build()}};

            auto topo_req_schema = qp.db().find_schema(db::system_keyspace::NAME, db::system_keyspace::TOPOLOGY_REQUESTS);
            std::ranges::transform(req_change.mutations, std::back_inserter(muts), [topo_req_schema] (const canonical_mutation& cm) {
                return cm.to_mutation(topo_req_schema);
            });
        } else {
            auto schema_mutations = service::prepare_keyspace_update_announcement(qp.db().real_database(), ks_md_update, ts);
            muts.insert(muts.begin(), schema_mutations.begin(), schema_mutations.end());
            co_await db::pitr::record_alter_keyspace(qp, *ks_md, *ks_md_update, muts, ts);
        }

        auto rs = locator::abstract_replication_strategy::create_replication_strategy(
                ks_md_update->strategy_name(),
                locator::replication_strategy_params(ks_md_update->strategy_options(), ks_md_update->initial_tablets(), ks_md_update->consistency_option()),
                topo);

        // If RF-rack-validity must be enforced for the keyspace according to `enforce_rf_rack_validity_for_keyspace`,
        // it's forbidden to perform a schema change that would lead to an RF-rack-invalid keyspace.
        // Verify that this change does not.
        // For more context, see: scylladb/scylladb#23071.
        try {
            // There are two things to note here:
            // 1. We hold a group0_guard, so it's correct to check this here.
            //    The topology or schema cannot change while we're performing this query.
            // 2. The replication strategy we use here does NOT represent the actual state
            //    we will arrive at after applying the schema change. For instance, if the user
            //    did not specify the RF for some of the DCs, it's equal to 0 in the replication
            //    strategy we pass to this function, while in reality that means that the RF
            //    will NOT change. That is not a problem:
            //    - RF=0 is valid for all DCs, so it won't trigger an exception on its own,
            //    - the keyspace must've been RF-rack-valid before this change. We check that
            //      condition for all keyspaces at startup.
            //    The second hyphen is not really true because currently topological changes can
            //    disturb it (see scylladb/scylladb#23345), but we ignore that.
            locator::assert_rf_rack_valid_keyspace(_name, tmptr, *rs);
        } catch (const std::invalid_argument& e) {
            // The new metadata doesn't contain the tables, so the views are known only to the old one.
            if (replica::database::enforce_rf_rack_validity_for_keyspace(qp.db().get_config(), *ks_md_update)
                    || !ks_md->views().empty()) {
                // wrap the exception manually here in a type that can be passed to the user.
                throw exceptions::invalid_request_exception(e.what());
            } else {
                // Even when RF-rack-validity is not enforced for the keyspace, we'd
                // like to inform the user that the keyspace they're altering will not
                // satisfy the restriction after the change--but just as a warning.
                // For more context, see issue: scylladb/scylladb#23330.
                warnings.push_back(seastar::format(
                    "Keyspace '{}' is not RF-rack-valid: the replication factor doesn't match "
                    "the rack count in at least one datacenter. A rack failure may reduce availability. "
                    "For more context, see: "
                    "https://docs.scylladb.com/manual/stable/reference/glossary.html#term-RF-rack-valid-keyspace.",
                    _name));
            }
        }

        auto ret = ::make_shared<event::schema_change>(
                event::schema_change::change_type::UPDATED,
                target_type,
                keyspace());
        mc.add_mutations(std::move(muts), "CQL alter keyspace");
        co_return std::make_tuple(std::move(ret), warnings);
    } catch (data_dictionary::no_such_keyspace& e) {
        unknown_keyspace = true;
    }
    if (unknown_keyspace) {
        co_await coroutine::return_exception(
                exceptions::invalid_request_exception("Unknown keyspace " + _name));
    }
    std::unreachable();
}

std::unique_ptr<cql3::statements::prepared_statement>
cql3::statements::alter_keyspace_statement::prepare(data_dictionary::database db, cql_stats& stats, const cql_config& cfg) {
    return std::make_unique<prepared_statement>(audit_info(), make_shared<alter_keyspace_statement>(*this));
}


future<::shared_ptr<cql_transport::messages::result_message>>
cql3::statements::alter_keyspace_statement::execute(query_processor& qp, service::query_state& state, const query_options& options, std::optional<service::group0_guard> guard) const {
    std::vector<sstring> warnings = check_against_restricted_replication_strategies(qp, keyspace(), *_attrs, qp.get_cql_stats(), qp.get_cql_config().replication_restrictions);
    return schema_altering_statement::execute(qp, state, options, std::move(guard)).then([warnings = std::move(warnings)] (::shared_ptr<messages::result_message> msg) {
        for (const auto& warning : warnings) {
            msg->add_warning(warning);
            mylogger.warn("{}", warning);
        }
        return msg;
    });
}
