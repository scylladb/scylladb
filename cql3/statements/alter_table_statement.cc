/*
 * Copyright 2015-present ScyllaDB
 *
 * Modified by ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

#include "cdc/log.hh"
#include "index/external_index.hh"
#include "types/types.hh"
#include "types/user.hh"
#include "utils/assert.hh"
#include <seastar/core/coroutine.hh>
#include "cql3/query_options.hh"
#include "cql3/cql_config.hh"
#include "cql3/query_processor.hh"
#include "cql3/statements/alter_table_statement.hh"
#include "cql3/statements/cf_prop_defs.hh"
#include "cql3/statements/alter_type_statement.hh"
#include "cql3/statements/cluster_config_read.hh"
#include "db/cluster_config_registry.hh"
#include "cql3/statements/strong_consistency/statement_helpers.hh"
#include "exceptions/exceptions.hh"
#include "index/secondary_index_manager.hh"
#include "prepared_statement.hh"
#include "service/migration_manager.hh"
#include "service/storage_proxy.hh"
#include "mutation/timestamp.hh"
#include "validation.hh"
#include "db/extensions.hh"
#include "cql3/util.hh"
#include "view_info.hh"
#include "data_dictionary/data_dictionary.hh"
#include "db/view/view.hh"
#include "cql3/query_processor.hh"
#include "cdc/cdc_extension.hh"
#include "cdc/cdc_partitioner.hh"
#include "db/tags/extension.hh"
#include "db/tags/utils.hh"
#include "db/schema_tables.hh"
#include "alternator/ttl_tag.hh"
#include "db/system_keyspace.hh"
#include "cql3/statements/create_table_statement.hh"

namespace cql3 {

namespace statements {

static logging::logger mylogger("alter_table");

alter_table_statement::alter_table_statement(uint32_t bound_terms,
                                             cf_name name,
                                             type t,
                                             std::vector<column_change> column_changes,
                                             std::optional<cf_prop_defs> properties,
                                             renames_type renames,
                                             std::unique_ptr<attributes> attrs,
                                             shared_ptr<column_identifier::raw> ttl_change)
    : schema_altering_statement(std::move(name))
    , _bound_terms(bound_terms)
    , _type(t)
    , _column_changes(std::move(column_changes))
    , _properties(std::move(properties))
    , _renames(std::move(renames))
    , _attrs(std::move(attrs))
    , _ttl_change(std::move(ttl_change))
{
}

uint32_t alter_table_statement::get_bound_terms() const {
    return _bound_terms;
}

future<> alter_table_statement::check_access(query_processor& qp, const service::client_state& state) const {
    using cdt = auth::command_desc::type;
    auto type = cdt::OTHER;
    if (_type == type::opts) {
        // can modify only KW_MEMTABLE_FLUSH_PERIOD property for system tables (see issue #21223)
        if (is_system_keyspace(keyspace()) && _properties->count() == 1 && _properties->has_property(cf_prop_defs::KW_MEMTABLE_FLUSH_PERIOD)) {
            type = cdt::ALTER_SYSTEM_WITH_ALLOWED_OPTS;
        } else {
            type = cdt::ALTER_WITH_OPTS;
        }
    }
    return state.has_column_family_access(keyspace(), column_family(), auth::permission::ALTER, type);
}

static data_type validate_alter(const schema& schema, const column_definition& def, const cql3_type& validator)
{
    auto type = def.type->is_reversed() && !validator.get_type()->is_reversed()
              ? reversed_type_impl::get_instance(validator.get_type())
              : validator.get_type();
    switch (def.kind) {
    case column_kind::partition_key:
        if (type->is_counter()) {
            throw exceptions::invalid_request_exception(
                    format("counter type is not supported for PRIMARY KEY part {}", def.name_as_text()));
        }

        if (!type->is_value_compatible_with(*def.type)) {
            throw exceptions::configuration_exception(
                    format("Cannot change {} from type {} to type {}: types are incompatible.",
                           def.name_as_text(),
                           def.type->as_cql3_type(),
                           validator));
        }
        break;

    case column_kind::clustering_key:
        if (!schema.is_cql3_table()) {
            throw exceptions::invalid_request_exception(
                    format("Cannot alter clustering column {} in a non-CQL3 table", def.name_as_text()));
        }

        // Note that CFMetaData.validateCompatibility already validate the change we're about to do. However, the error message it
        // sends is a bit cryptic for a CQL3 user, so validating here for a sake of returning a better error message
        // Do note that we need isCompatibleWith here, not just isValueCompatibleWith.
        if (!type->is_compatible_with(*def.type)) {
            throw exceptions::configuration_exception(
                    format("Cannot change {} from type {} to type {}: types are not order-compatible.",
                           def.name_as_text(),
                           def.type->as_cql3_type(),
                           validator));
        }
        break;

    case column_kind::regular_column:
    case column_kind::static_column:
        // Thrift allows to change a column validator so CFMetaData.validateCompatibility will let it slide
        // if we change to an incompatible type (contrarily to the comparator case). But we don't want to
        // allow it for CQL3 (see #5882) so validating it explicitly here. We only care about value compatibility
        // though since we won't compare values (except when there is an index, but that is validated by
        // ColumnDefinition already).
        if (!type->is_value_compatible_with(*def.type)) {
            throw exceptions::configuration_exception(
                    format("Cannot change {} from type {} to type {}: types are incompatible.",
                           def.name_as_text(),
                           def.type->as_cql3_type(),
                           validator));
        }
        break;
    }
    return type;
}

static void validate_column_rename(data_dictionary::database db, const schema& schema, const column_identifier& from, const column_identifier& to)
{
    auto def = schema.get_column_definition(from.name());
    if (!def) {
        throw exceptions::invalid_request_exception(format("Cannot rename unknown column {} in table {}", from, schema.cf_name()));
    }

    if (schema.get_column_definition(to.name())) {
        throw exceptions::invalid_request_exception(format("Cannot rename column {} to {} in table {}; another column of that name already exist", from, to, schema.cf_name()));
    }

    if (def->is_part_of_cell_name()) {
        throw exceptions::invalid_request_exception(format("Cannot rename non PRIMARY KEY part {}", from));
    }

    if (!schema.indices().empty()) {
        auto dependent_indices = db.find_column_family(schema.id()).get_index_manager().get_dependent_indices(*def);
        if (!dependent_indices.empty()) {
            throw exceptions::invalid_request_exception(
                    seastar::format("Cannot rename column {} because it has dependent secondary indexes ({})",
                                    from,
                                    fmt::join(dependent_indices | std::views::transform([](const index_metadata& im) {
                                        return im.name();
                                    }), ", ")));
        }
    }
}

void alter_table_statement::add_column(const query_options&, const schema& schema, data_dictionary::table cf, schema_builder& cfm, std::vector<view_ptr>& view_updates, const column_identifier& column_name, const cql3_type validator, const column_definition* def, bool is_static,
        bool allow_readd_column_with_incompatible_type) const {
    if (is_static) {
        if (!schema.is_compound()) {
            throw exceptions::invalid_request_exception("Static columns are not allowed in COMPACT STORAGE tables");
        }
        if (!schema.clustering_key_size()) {
            throw exceptions::invalid_request_exception("Static columns are only useful (and thus allowed) if the table has at least one clustering column");
        }
    }

    if (def) {
        if (def->is_partition_key()) {
            throw exceptions::invalid_request_exception(format("Invalid column name {} because it conflicts with a PRIMARY KEY part", column_name));
        } else {
            throw exceptions::invalid_request_exception(format("Invalid column name {} because it conflicts with an existing column", column_name));
        }
    }

    // Cannot re-add a dropped counter column. See #7831.
    if (schema.is_counter() && schema.dropped_columns().contains(column_name.text())) {
        throw exceptions::invalid_request_exception(format("Cannot re-add previously dropped counter column {}", column_name));
    }

    auto type = validator.get_type();
    if (type->is_collection() && type->is_multi_cell()) {
        if (!schema.is_compound()) {
            throw exceptions::invalid_request_exception("Cannot use non-frozen collections with a non-composite PRIMARY KEY");
        }
        if (schema.is_super()) {
            throw exceptions::invalid_request_exception("Cannot use non-frozen collections with super column families");
        }


        // If there used to be a non-frozen collection column with the same name (that has been dropped),
        // we could still have some data using the old type, and so we can't allow adding a collection
        // with the same name unless the types are compatible (see #6276). The
        // dropped column's type is stored with its user types replaced by
        // tuples, so do the same to the new type.
        auto& dropped = schema.dropped_columns();
        auto i = dropped.find(column_name.text());
        if (i != dropped.end() && i->second.type->is_collection() && i->second.type->is_multi_cell()
                && !db::schema_tables::expand_user_type(type)->is_compatible_with(*db::schema_tables::expand_user_type(i->second.type))) {
            throw exceptions::invalid_request_exception(fmt::format("Cannot add a collection with the name {} "
                "because a collection with the same name and a different type has already been used in the past", column_name));
        }
    }
    // The same check as in create_table_statement: A non-frozen UDT can't
    // contain non-frozen collections.
    if (type->is_user_type() && type->is_multi_cell()) {
        for (auto&& inner : static_cast<const user_type_impl&>(*type).all_types()) {
            if (inner->is_multi_cell()) {
                throw exceptions::invalid_request_exception(format("Non-frozen UDTs with nested non-frozen collections are not supported for column {}", column_name));
            }
        }
    }
    // A client may still hold a statement prepared before the column was
    // dropped, and send values serialized for the dropped column's type. So,
    // as when altering a column's type, the new type must be able to
    // interpret the old type's values. The dropped column's type is stored
    // with its user types replaced by tuples, so do the same to the new type.
    // This check comes after the checks above, which the cluster config option
    // allow_readd_column_with_incompatible_type can't override, so the error
    // below suggests this option only when it can help.
    if (auto i = schema.dropped_columns().find(column_name.text()); i != schema.dropped_columns().end()
            && !db::schema_tables::expand_user_type(type)->is_value_compatible_with(*db::schema_tables::expand_user_type(i->second.type))
            && !allow_readd_column_with_incompatible_type) {
        throw exceptions::invalid_request_exception(fmt::format("Cannot add a column '{}' of type {}, incompatible with previously dropped column '{}' of type {}. "
                "A statement prepared before the column was dropped could write values that the new type would misinterpret. "
                "If no client can use such statements, e.g., when restoring a backup, you can allow this with "
                "ALTER CLUSTER WITH allow_readd_column_with_incompatible_type = true.",
                column_name, validator, column_name, i->second.type->as_cql3_type()));
    }
    if (type->is_counter() && !schema.is_counter()) {
        throw exceptions::configuration_exception(format("Cannot add a counter column ({}) in a non counter column family", column_name));
    }

    cfm.with_column(column_name.name(), type, is_static ? column_kind::static_column : column_kind::regular_column);

    // Adding a column to a base table always requires updating the view
    // schemas: If the view includes all columns it should include the new
    // column, but if it doesn't, it may need to include the new
    // unselected column as a virtual column. The case when it we
    // shouldn't add a virtual column is when the view has in its PK one
    // of the base's regular columns - but even in this case we need to
    // rebuild the view schema, to update the column ID.
    if (!is_static) {
        for (auto&& view : cf.views()) {
            schema_builder builder(view);
            if (view->view_info()->include_all_columns()) {
                builder.with_column(column_name.name(), type);
            } else if (!view->view_info()->has_base_non_pk_columns_in_view_pk()) {
                db::view::create_virtual_column(builder, column_name.name(), type);
            }
            view_updates.push_back(view_ptr(builder.build()));
        }
    }
}

void alter_table_statement::alter_column(const query_options&, const schema& schema, data_dictionary::table cf, schema_builder& cfm, std::vector<view_ptr>& view_updates, const column_identifier& column_name, const cql3_type validator, const column_definition* def, bool is_static) const {
    if (!def) {
        throw exceptions::invalid_request_exception(format("Column {} was not found in table {}", column_name, column_family()));
    }

    auto type = validate_alter(schema, *def, validator);
    // In any case, we update the column definition
    cfm.alter_column_type(column_name.name(), type);

    // We also have to validate the view types here. If we have a view which includes a column as part of
    // the clustering key, we need to make sure that it is indeed compatible.
    for (auto&& view : cf.views()) {
        auto* view_def = view->get_column_definition(column_name.name());
        if (view_def) {
            schema_builder builder(view);
            auto view_type = validate_alter(*view, *view_def, validator);
            builder.alter_column_type(column_name.name(), std::move(view_type));
            view_updates.push_back(view_ptr(builder.build()));
        }
    }
}

void alter_table_statement::drop_column(const query_options& options, const schema& schema, data_dictionary::table cf, schema_builder& cfm, std::vector<view_ptr>& view_updates, const column_identifier& column_name, const cql3_type validator, const column_definition* def, bool is_static) const {
    if (!def) {
        throw exceptions::invalid_request_exception(format("Column {} was not found in table {}", column_name, column_family()));
    }

    if (def->is_primary_key()) {
        throw exceptions::invalid_request_exception(format("Cannot drop PRIMARY KEY part {}", column_name));
    } else {
        // We refuse to drop a column from a base-table if one of its
        // materialized views needs this column. This includes columns
        // selected by one of the views, and in some cases even unselected
        // columns needed to determine row liveness (in such case, the
        // column exists in a view as a "virtual column").
        for (const auto& view : cf.views()) {
            for (const auto& column_def : view->all_columns()) {
                if (column_def.name() == column_name.name()) {
                    throw exceptions::invalid_request_exception(format("Cannot drop column {} from base table {}.{}: materialized view {} needs this column",
                            column_name, keyspace(), column_family(), view->cf_name()));
                }
            }
        }

        // An index without a backing view, like a vector index, is not
        // covered by the check above.
        if (!schema.indices().empty()) {
            auto dependent_indices = cf.get_index_manager().get_dependent_indices(*def);
            if (!dependent_indices.empty()) {
                throw exceptions::invalid_request_exception(
                        fmt::format("Cannot drop column {} from base table {}.{} because it has dependent indexes ({})",
                                        column_name, keyspace(), column_family(),
                                        fmt::join(dependent_indices | std::views::transform([](const index_metadata& im) {
                                            return im.name();
                                        }), ", ")));
            }
        }

        std::optional<api::timestamp_type> drop_timestamp;
        if (_attrs->is_timestamp_set()) {
            auto now = std::chrono::duration_cast<std::chrono::microseconds>(db_clock::now().time_since_epoch()).count();
            drop_timestamp = _attrs->get_timestamp(now, options);
        }

        for (auto&& column_def : schema.static_and_regular_columns()) { // find
            if (column_def.name() == column_name.name()) {
                cfm.remove_column(column_name.name(), drop_timestamp);
                break;
            }
        }
    }
}

// Checks that the statement's target exists and is an actual table, not a materialized
// view. Shared by the legacy path (prepare_schema_update) and the cluster-config path in
// prepare_schema_mutations, so the two report the same error.
schema_ptr alter_table_statement::validate_altered_table(data_dictionary::database db) const {
    auto s = validation::validate_column_family(db, keyspace(), column_family());
    if (s->is_view()) {
        throw exceptions::invalid_request_exception("Cannot use ALTER TABLE on Materialized View. (Did you mean ALTER MATERIALIZED VIEW)?");
    }
    return s;
}

std::pair<schema_ptr, std::vector<view_ptr>> alter_table_statement::prepare_schema_update(data_dictionary::database db, const query_options& options,
        bool allow_readd_column_with_incompatible_type) const {
    auto s = validate_altered_table(db);

    // Ask through data_dictionary rather than cdc::is_log_for_some_table(), which needs the live
    // replica::database that offline callers (e.g. the scylla-sstable schema loader) don't have.
    auto cdc_base_table = db.get_cdc_base_table(*s);
    const bool is_cdc_log_table = cdc_base_table && cdc::cdc_enabled(*cdc_base_table);
    // Only a CDC log table will have this partitioner name. User tables should
    // not be able to set this. Note that we perform a similar check when trying to
    // re-enable CDC for a table, when the log table has been replaced by a user table.
    // For better visualization of the above, consider this
    //
    // cqlsh> CREATE TABLE ks.t (p int PRIMARY KEY, v int) WITH cdc = {'enabled': true};
    // cqlsh> INSERT INTO ks.t (p, v) VALUES (1, 2);
    // cqlsh> ALTER TABLE ks.t WITH cdc = {'enabled': false};
    // cqlsh> DESC TABLE ks.t_scylla_cdc_log WITH INTERNALS; # Save this output!
    // cqlsh> DROP TABLE ks.t_scylla_cdc_log;
    // cqlsh> [Recreate the log table using the received statement]
    // cqlsh> ALTER TABLE ks.t WITH cdc = {'enabled': true};
    //
    // InvalidRequest: Error from server: code=2200 [Invalid query] message="Cannot create CDC log
    //                 table for table ks.t because a table of name ks.t_scylla_cdc_log already exists"
    //
    // See commit adda43edc75b901b2329bca8f3eb74596698d05f for more information on THAT case.
    // We reuse the same technique here.
    const bool was_cdc_log_table = s->get_partitioner().name() == cdc::cdc_partitioner::classname;

    if (_column_changes.size() != 0 && is_cdc_log_table) {
        throw exceptions::invalid_request_exception(
                "You cannot modify the set of columns of a CDC log table directly. "
                "Modify the base table instead.");
    }
    if (_column_changes.size() != 0 && was_cdc_log_table) {
        throw exceptions::invalid_request_exception(
                "You cannot modify the set of columns of a CDC log table directly. "
                "Although the base table has deactivated CDC, this table will continue being "
                "a CDC log table until it is dropped. If you want to modify the columns in it, "
                "you can only do that by reenabling CDC on the base table, which will reattach "
                "this log table. Then you will be able to modify the columns in the base table, "
                "and that will have effect on the log table too. Modifying the columns of a CDC "
                "log table directly is never allowed.");
    }

    if (_renames.size() != 0 && is_cdc_log_table) {
        throw exceptions::invalid_request_exception("Cannot rename a column of a CDC log table.");
    }
    if (_renames.size() != 0 && was_cdc_log_table) {
        throw exceptions::invalid_request_exception(
                "You cannot rename a column of a CDC log table. Although the base table "
                "has deactivated CDC, this table will continue being a CDC log table until it "
                "is dropped.");
    }

    auto cfm = schema_builder(s);

    auto cf = db.find_column_family(s);
    std::vector<view_ptr> view_updates;

    using column_change_fn = std::function<void (const alter_table_statement*, const query_options&, const schema&, data_dictionary::table, schema_builder&, std::vector<view_ptr>&, const column_identifier&, const data_type, const column_definition*, bool)>;

    auto invoke_column_change_fn = [&] (column_change_fn fn) {
         for (auto& [raw_name, raw_validator, is_static] : _column_changes) {
             auto column_name = raw_name->prepare_column_identifier(*s);
             auto validator = raw_validator ? raw_validator->prepare(db, keyspace()).get_type() : nullptr;
             auto* def = get_column_definition(*s, *column_name);
             fn(this, options, *s, cf, cfm, view_updates, *column_name, validator, def, is_static);
         }
    };

    switch (_type) {
    case alter_table_statement::type::add:
        throwing_assert(_column_changes.size());
        if (s->is_dense()) {
            throw exceptions::invalid_request_exception("Cannot add new column to a COMPACT STORAGE table");
        }
        invoke_column_change_fn([allow_readd_column_with_incompatible_type] (const alter_table_statement* self, auto&&... args) {
            self->add_column(std::forward<decltype(args)>(args)..., allow_readd_column_with_incompatible_type);
        });
        break;

    case alter_table_statement::type::alter:
        throwing_assert(_column_changes.size() == 1);
        invoke_column_change_fn(std::mem_fn(&alter_table_statement::alter_column));
        break;

    case alter_table_statement::type::drop:
        throwing_assert(_column_changes.size());
        if (!s->is_cql3_table()) {
            throw exceptions::invalid_request_exception("Cannot drop columns from a non-CQL3 table");
        }
        invoke_column_change_fn(std::mem_fn(&alter_table_statement::drop_column));

        // If we dropped the column used for per-row TTL, we need to remove the tag.
        if (std::optional<std::string> ttl_column = db::find_tag(*s, TTL_TAG_KEY)) {
            for (auto& [raw_name, raw_validator, is_static] : _column_changes) {
                if (*ttl_column == raw_name->text()) {
                    const std::map<sstring, sstring>* tags_ptr = db::get_tags_of_table(s);
                    if (tags_ptr) {
                        std::map<sstring, sstring> tags_map = *tags_ptr;
                        tags_map.erase(TTL_TAG_KEY);
                        cfm.add_extension(db::tags_extension::NAME, ::make_shared<db::tags_extension>(std::move(tags_map)));
                    }
                    break;
                }
            }
        }
        break;

    case alter_table_statement::type::opts:
        if (!_properties) {
            throw exceptions::invalid_request_exception("ALTER COLUMNFAMILY WITH invoked, but no parameters found");
        }

        {
            auto schema_extensions = _properties->make_schema_extensions(db.extensions());
            _properties->validate(db, keyspace(), schema_extensions, cf_prop_defs::is_alter::yes);

            if (!cf.views().empty() && _properties->get_gc_grace_seconds() == 0) {
                throw exceptions::invalid_request_exception(
                        "Cannot alter gc_grace_seconds of the base table of a "
                        "materialized view to 0, since this value is used to TTL "
                        "undelivered updates. Setting gc_grace_seconds too low might "
                        "cause undelivered updates to expire "
                        "before being replayed.");
            }

            if (s->is_counter() && _properties->get_default_time_to_live() > 0) {
                throw exceptions::invalid_request_exception("Cannot set default_time_to_live on a table with counters");
            }

            if (auto cdc_ext = get_schema_extension<cdc::cdc_extension>(schema_extensions, cdc::cdc_extension::NAME)) {
                const auto& cdc_opts = cdc_ext->get_options();
                if (!cdc_opts.is_enabled_set()) {
                    // "enabled" flag not specified
                    throw exceptions::invalid_request_exception("Altering CDC options requires specifying \"enabled\" flag");
                }

                // If we are disabling CDC, we need to ensure that neither the vector index nor the fulltext index is enabled on the table,
                // because both of them rely on CDC to function, and disabling CDC would leave them in a broken state.
                if (!cdc_opts.enabled()) {
                    secondary_index::external_index::validate_cdc_not_disabled_if_present(*s);
                }
            }

            if (_properties->get_synchronous_updates_flag()) {
                throw exceptions::invalid_request_exception(format("The synchronous_updates option is only applicable to materialized views, not to base tables"));
            }

            if (is_cdc_log_table) {
                auto gc_opts = _properties->get_tombstone_gc_options(schema_extensions);
                if (gc_opts && gc_opts->mode() == tombstone_gc_mode::repair) {
                    throw exceptions::invalid_request_exception("The 'repair' mode for tombstone_gc is not allowed on CDC log tables.");
                }
            }

            // Check if a table which already has a per-row TTL column is
            // now altered to use TWCS - that combination is not allowed.
            auto strategy = _properties->get_compaction_strategy_class();
            if (strategy == compaction::compaction_strategy_type::time_window
                    && db::find_tag(*s, TTL_TAG_KEY)) {
                throw exceptions::configuration_exception(
                    "Per-row TTL is not compatible with TimeWindowCompactionStrategy");
            }
            // An Alternator table must not use TWCS because it uses per-row TTL,
            // which is a bad fit for TWCS. However, the Alternator table's CDC log
            // may (and usually does) use TWCS:
            if (strategy == compaction::compaction_strategy_type::time_window
                    && !is_cdc_log_table
                    && !was_cdc_log_table
                    && keyspace().starts_with("alternator_")) {
                throw exceptions::configuration_exception(
                    "TimeWindowCompactionStrategy is not supported for Alternator tables");
            }

            _properties->apply_to_builder(cfm, std::move(schema_extensions), db, keyspace(), !is_cdc_log_table);
        }
        break;

    case alter_table_statement::type::rename:
    {
        for (auto&& entry : _renames) {
            auto from = entry.first->prepare_column_identifier(*s);
            auto to = entry.second->prepare_column_identifier(*s);

            validate_column_rename(db, *s, *from, *to);
            cfm.rename_column(from->name(), to->name());
        }
        // New view schemas contain the new column names, so we need to base them on the
        // new base schema.
        schema_ptr new_base_schema = cfm.build();
        // If the view includes a renamed column, it must be renamed in
        // the view table and the definition.
        for (auto&& view : cf.views()) {
            schema_builder builder(view);
            std::vector<std::pair<::shared_ptr<column_identifier>, ::shared_ptr<column_identifier>>> view_renames;
            for (auto&& entry : _renames) {
                auto from = entry.first->prepare_column_identifier(*s);
                if (view->get_column_definition(from->name())) {
                    auto view_from = entry.first->prepare_column_identifier(*view);
                    auto view_to = entry.second->prepare_column_identifier(*view);
                    validate_column_rename(db, *view, *view_from, *view_to);
                    builder.rename_column(view_from->name(), view_to->name());
                    view_renames.emplace_back(view_from, view_to);
                }
            }
            if (!view_renames.empty()) {
                auto new_where = util::rename_columns_in_where_clause(
                        view->view_info()->where_clause(),
                        view_renames,
                        cql3::internal_dialect());
                builder.with_view_info(new_base_schema, view->view_info()->include_all_columns(), std::move(new_where));
                view_updates.push_back(view_ptr(builder.build()));
            }
        }
        return make_pair(std::move(new_base_schema), std::move(view_updates));
    }
    case alter_table_statement::type::ttl:
        // Not supported yet: SCYLLADB-6584.
        if (_ttl_change && strong_consistency::is_strongly_consistent(db, keyspace())) {
            throw exceptions::configuration_exception("Per-row TTL is not supported in strongly consistent keyspaces");
        }
        if (!db.features().cql_row_ttl) {
            throw exceptions::invalid_request_exception("The CQL per-row TTL feature is not yet supported by this cluster. Upgrade all nodes to use it.");
        }
        if (_ttl_change) {
            // Enable per-row TTL with chosen column for expiration time
            if (s->compaction_strategy() == compaction::compaction_strategy_type::time_window) {
                throw exceptions::configuration_exception(
                    "Per-row TTL is not compatible with TimeWindowCompactionStrategy");
            }
            const column_definition *cdef = 
                s->get_column_definition(to_bytes(_ttl_change->text()));
            if (!cdef) {
                throw exceptions::invalid_request_exception(fmt::format("Column '{}' does not exist in table {}.{}", _ttl_change->text(), keyspace(), column_family()));
            }
            if (cdef->type != timestamp_type && cdef->type != long_type && cdef->type != int32_type) {
                throw exceptions::invalid_request_exception(fmt::format("TTL column {} must be of type timestamp, bigint or int, can't be {}", _ttl_change->text(), cdef->type->as_cql3_type().to_string()));
            }
            if (cdef->is_primary_key()) {
                throw exceptions::invalid_request_exception(fmt::format("Cannot use a primary key column {} as a TTL column", _ttl_change->text()));
            }
            if (cdef->is_static()) {
                throw exceptions::invalid_request_exception(fmt::format("Cannot use a static column {} as a TTL column", _ttl_change->text()));
            }
            std::optional<std::string> old_ttl_column = db::find_tag(*s, TTL_TAG_KEY);
            if (old_ttl_column) {
                throw exceptions::invalid_request_exception(fmt::format("Cannot set TTL column, table {}.{} already has a TTL column defined: {}", keyspace(), column_family(), *old_ttl_column));
            }
            const std::map<sstring, sstring>* old_tags_ptr = db::get_tags_of_table(s);
            std::map<sstring, sstring> tags_map;
            if (old_tags_ptr) {
                // tags_ptr is a constant pointer to schema data. To modify
                // it, we must make a copy.
                tags_map = *old_tags_ptr;
            }
            tags_map[TTL_TAG_KEY] = _ttl_change->text();
            cfm.add_extension(db::tags_extension::NAME, ::make_shared<db::tags_extension>(std::move(tags_map)));
        } else {
            // Disable per-row TTL
            const std::map<sstring, sstring>* tags_ptr = db::get_tags_of_table(s);
            if (!tags_ptr || tags_ptr->find(TTL_TAG_KEY) == tags_ptr->end()) {
                throw exceptions::invalid_request_exception(fmt::format("Cannot unset TTL column, table {}.{} does not have a TTL column set", keyspace(), column_family()));
            }
            // tags_ptr is a constant pointer to schema data. To modify it, we
            // must make a copy.
            std::map<sstring, sstring> tags_map = *tags_ptr;
            tags_map.erase(TTL_TAG_KEY);
            cfm.add_extension(db::tags_extension::NAME, ::make_shared<db::tags_extension>(std::move(tags_map)));
        }
        break;
    }

    return make_pair(cfm.build(), std::move(view_updates));
}

// The value of the cluster config option allow_readd_column_with_incompatible_type.
// It has only the CLUSTER scope.
static future<bool> allow_readd_column_with_incompatible_type(query_processor& qp) {
    const auto& opt = *db::cluster_config_registry::find(db::cluster_config_registry::option_name::allow_readd_column_with_incompatible_type);
    if (!db::cluster_config_registry::is_supported(opt, qp.proxy().features())) {
        // Then it can't be set.
        co_return db::cluster_config_registry::to_boolean(opt, std::nullopt);
    }
    auto configs = co_await read_configs_column(qp,
            fmt::format("SELECT configs FROM system_schema.{} WHERE cluster_name = ?", db::schema_tables::SCYLLA_CLUSTERS),
            {sstring(db::schema_tables::CLUSTER_CONFIG_SINGLETON_KEY)});
    auto it = configs.find(sstring(opt.name));
    co_return db::cluster_config_registry::to_boolean(opt, it == configs.end() ? std::nullopt : std::make_optional(it->second));
}

future<std::tuple<::shared_ptr<cql_transport::event::schema_change>, utils::chunked_vector<mutation>, cql3::cql_warnings_vec>>
alter_table_statement::prepare_schema_mutations(query_processor& qp, const query_options& options, api::timestamp_type ts) const {
    data_dictionary::database db = qp.db();
    cql3::cql_warnings_vec warnings;
    if (_properties) {
        if (auto warning = check_deprecated_compaction_strategy(_properties->get_compaction_strategy_class(),
                    db.get_config().allow_deprecated_size_tiered_compaction_strategy())) {
            warnings.emplace_back(std::move(*warning));
        }
    }

    // Registry-backed table config properties (e.g. auto_repair_enabled) and legacy schema
    // properties (e.g. gc_grace_seconds) may be freely combined in one ALTER TABLE statement:
    // the config write only ever touches the out-of-band `configs` column of
    // system_schema.scylla_tables (see make_scylla_table_configs_mutation), while the legacy
    // path rebuilds the schema object and never touches that column (see
    // make_scylla_tables_mutation in db/schema_tables.cc), so the two mutation sets are
    // column-disjoint on the same row and can simply be concatenated. The legacy part, if
    // present, still drives the table's own schema-version bump exactly as it does today; the
    // config write remains out-of-band and does not affect that version, per the design's
    // Schema-Backed Ownership rules.
    std::optional<mutation> config_mutation;

    if (_type == type::opts && _properties) {
        auto schema_extensions = _properties->make_schema_extensions(db.extensions());
        _properties->validate(db, keyspace(), schema_extensions, cf_prop_defs::is_alter::yes);
        const bool has_config_props = _properties->has_table_config_properties(db.features());
        const bool has_legacy_props = _properties->has_non_table_config_properties(db.features());

        if (has_config_props) {
            validate_altered_table(db);
            // The mutation is an incremental update of the stored `configs` map (a live
            // cell per assigned key, a per-key tombstone per removed key), so the currently
            // stored map does not need to be read here.
            config_mutation = db::schema_tables::make_scylla_table_configs_mutation(
                    keyspace(), column_family(), _properties->get_config_updates(db.features()), ts);
        }

        // A config-only statement must not fall through to the generic path below:
        // prepare_schema_update() + prepare_column_family_update_announcement() rebuild the
        // table's schema, bump its schema version and raise a per-table schema-change
        // notification (invalidating prepared statements) - none of which an out-of-band
        // config write is supposed to cause.
        if (!has_legacy_props) {
            using namespace cql_transport;
            utils::chunked_vector<mutation> mutations;
            if (config_mutation) {
                mutations.push_back(std::move(*config_mutation));
            }
            auto ret = ::make_shared<event::schema_change>(
                    event::schema_change::change_type::UPDATED,
                    event::schema_change::target_type::TABLE,
                    keyspace(),
                    column_family());
            co_return std::make_tuple(std::move(ret), std::move(mutations), std::move(warnings));
        }
    }

    // Reading the option needs a query, so read it only when it matters.
    bool allow_readd = false;
    if (_type == type::add) {
        allow_readd = co_await allow_readd_column_with_incompatible_type(qp);
    }
    auto [s, view_updates] = prepare_schema_update(db, options, allow_readd);
    auto m = co_await service::prepare_column_family_update_announcement(qp.proxy(), std::move(s), std::move(view_updates), ts);
    if (config_mutation) {
        m.push_back(std::move(*config_mutation));
    }

    using namespace cql_transport;
    auto ret = ::make_shared<event::schema_change>(
                event::schema_change::change_type::UPDATED,
                event::schema_change::target_type::TABLE,
                keyspace(),
                column_family());

    co_return std::make_tuple(std::move(ret), std::move(m), std::move(warnings));
}

std::unique_ptr<cql3::statements::prepared_statement>
cql3::statements::alter_table_statement::prepare(data_dictionary::database db, cql_stats& stats, const cql_config& cfg) {
    // Cannot happen; alter_table_statement is never instantiated as a raw statement
    // (instead we instantiate alter_table_statement::raw_statement)
    utils::on_internal_error("alter_table_statement cannot be prepared. Use alter_table_statement::raw_statement instead");
}

future<::shared_ptr<messages::result_message>>
alter_table_statement::execute(query_processor& qp, service::query_state& state, const query_options& options, std::optional<service::group0_guard> guard) const {
    validation::validate_column_family(qp.db(), keyspace(), column_family());
    return schema_altering_statement::execute(qp, state, options, std::move(guard));
}

alter_table_statement::raw_statement::raw_statement(cf_name name,
                                                    type t,
                                                    std::vector<column_change> column_changes,
                                                    std::optional<cf_prop_defs> properties,
                                                    renames_type renames,
                                                    std::unique_ptr<attributes::raw> attrs,
                                                    shared_ptr<column_identifier::raw> ttl_change)
    : cf_statement(std::move(name))
    , _type(t)
    , _column_changes(std::move(column_changes))
    , _properties(std::move(properties))
    , _renames(std::move(renames))
    , _attrs(std::move(attrs))
    , _ttl_change(std::move(ttl_change))
    {}

std::unique_ptr<cql3::statements::prepared_statement>
alter_table_statement::raw_statement::prepare(data_dictionary::database db, cql_stats& stats, const cql_config& cfg) {
    auto t = db.try_find_table(keyspace(), column_family());
    std::optional<schema_ptr> s = t ? std::make_optional(t->schema()) : std::nullopt;
    std::optional<sstring> warning = check_restricted_table_properties(s, keyspace(), column_family(), *_properties, cfg.twcs_restrictions);
    if (warning) {
        // FIXME: should this warning be returned to the caller?
        // See https://github.com/scylladb/scylladb/issues/20945
        mylogger.warn("{}", *warning);
    }

    prepare_context& ctx = get_prepare_context();
    auto prepared_attrs = _attrs->prepare(db, keyspace(), column_family());
    prepared_attrs->fill_prepare_context(ctx);

    return std::make_unique<prepared_statement>(audit_info(), ::make_shared<alter_table_statement>(
                ctx.bound_variables_size(),
                *_cf_name,
                _type,
                _column_changes,
                _properties,
                _renames,
                std::move(prepared_attrs),
                _ttl_change
            ),
            ctx,
            // since alter table doesn't return any metadata when preparing
            // and bind markers cannot be a part of partition key,
            // we can pass empty vector as partition_key_bind_indices
            std::vector<uint16_t>()); 
}

}

}
