/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/restore.hh"

#include <algorithm>
#include <map>
#include <ranges>
#include <stdexcept>
#include <unordered_set>

#include <fmt/chrono.h>
#include <fmt/format.h>
#include <fmt/std.h>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/sleep.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/coroutine/maybe_yield.hh>

#include "alternator/error.hh"
#include "alternator/executor.hh"
#include "alternator/executor_util.hh"
#include "alternator/restore.hh"
#include "auth/resource.hh"
#include "auth/service.hh"
#include "cdc/cdc_extension.hh"
#include "cql3/prepare_context.hh"
#include "cql3/query_processor.hh"
#include "cql3/restrictions/statement_restrictions.hh"
#include "cql3/statements/create_table_statement.hh"
#include "cql3/untyped_result_set.hh"
#include "cql3/util.hh"
#include "data_dictionary/data_dictionary.hh"
#include "data_dictionary/keyspace_metadata.hh"
#include "data_dictionary/user_types_metadata.hh"
#include "db/cluster_config_registry.hh"
#include "db/cql_type_parser.hh"
#include "db/pitr/backup_period.hh"
#include "db/pitr/base_loader.hh"
#include "db/pitr/pitr.hh"
#include "db/pitr/repair.hh"
#include "db/pitr/restore_mark.hh"
#include "db/schema_tables.hh"
#include "db/system_keyspace.hh"
#include "db/tags/extension.hh"
#include "db/tags/utils.hh"
#include "db/view/base_info.hh"
#include "db/view/view.hh"
#include "db/view/view_building_state.hh"
#include "alternator/ttl_tag.hh"
#include "exceptions/exceptions.hh"
#include "gms/feature_service.hh"
#include "gms/gossiper.hh"
#include "index/secondary_index_manager.hh"
#include "replica/database.hh"
#include "schema/schema_builder.hh"
#include "service/migration_manager.hh"
#include "service/raft/raft_group0.hh"
#include "service/raft/raft_group0_client.hh"
#include "service/storage_proxy.hh"
#include "service/storage_service.hh"
#include "sstables/sstables_manager.hh"
#include "tasks/task_handler.hh"
#include "tasks/virtual_task_hint.hh"
#include "tombstone_gc_extension.hh"
#include "utils/UUID_gen.hh"
#include "utils/error_injection.hh"
#include "utils/log.hh"
#include "utils/overloaded_functor.hh"
#include "utils/rjson.hh"
#include "view_info.hh"

namespace db::pitr {

static logging::logger rlogger("pitr_restore");

// How long the result of a restore can still be read after it ended.
static constexpr std::chrono::seconds ended_restore_ttl = std::chrono::days(7);

// How many problems to list in the state of a restore.
static constexpr size_t max_warnings = 20;

static sstring status_name(restore::status s) {
    switch (s) {
    case restore::status::restoring: return "RESTORING";
    case restore::status::done: return "DONE";
    case restore::status::aborted: return "ABORTED";
    }
    throw std::logic_error("unknown status of a restore");
}

static restore::status parse_status(std::string_view name) {
    for (auto s : {restore::status::restoring, restore::status::done, restore::status::aborted}) {
        if (name == status_name(s)) {
            return s;
        }
    }
    throw std::runtime_error(fmt::format("system.{} has an unknown status: {}", db::system_keyspace::TABLE_RESTORES, name));
}

// The columns of a restore. The columns `views` and `progress` are not here
// because they can be large, and are needed only once.
static constexpr std::string_view COLUMNS = "keyspace_name, table_name, table_id, status, error, warnings, "
        "source_keyspace_name, source_table_name, source_table_id, restore_writetime, restore_after_writetime, snapshot_name, "
        "start_time, end_time";

static restore parse_restore(const cql3::untyped_result_set_row& row) {
    return restore{
        .state = parse_status(row.get_as<sstring>("status")),
        .error = row.get_or<sstring>("error", ""),
        .warnings = row.get_or<sstring>("warnings", ""),
        .keyspace_name = row.get_as<sstring>("keyspace_name"),
        .table_name = row.get_as<sstring>("table_name"),
        .table = table_id(row.get_as<utils::UUID>("table_id")),
        .source_keyspace_name = row.get_as<sstring>("source_keyspace_name"),
        .source_table_name = row.get_as<sstring>("source_table_name"),
        .source_table = table_id(row.get_as<utils::UUID>("source_table_id")),
        .restore_timestamp = row.get_as<int64_t>("restore_writetime"),
        .restore_after = row.get_opt<int64_t>("restore_after_writetime"),
        .base_name = row.get_or<sstring>("snapshot_name", ""),
        .start_time = row.get_as<db_clock::time_point>("start_time"),
        .end_time = row.get_or<db_clock::time_point>("end_time", db_clock::time_point{}),
    };
}

future<std::optional<restore>> find_restore(cql3::query_processor& qp, const sstring& keyspace_name, const sstring& table_name) {
    auto rows = co_await qp.execute_internal(
            fmt::format("SELECT {} FROM system.{} WHERE keyspace_name = ? AND table_name = ?", COLUMNS, db::system_keyspace::TABLE_RESTORES),
            {keyspace_name, table_name}, cql3::query_processor::cache_internal::yes);
    if (rows->empty()) {
        co_return std::nullopt;
    }
    co_return parse_restore(rows->one());
}

static future<> for_each_restore(cql3::query_processor& qp, noncopyable_function<void(restore)> f) {
    co_await qp.query_internal(fmt::format("SELECT {} FROM system.{}", COLUMNS, db::system_keyspace::TABLE_RESTORES),
            [&] (const cql3::untyped_result_set_row& row) {
        f(parse_restore(row));
        return make_ready_future<stop_iteration>(stop_iteration::no);
    });
}

future<std::vector<table_id>> restore_sources(cql3::query_processor& qp) {
    std::vector<table_id> sources;
    co_await for_each_restore(qp, [&] (restore r) {
        if (r.state == restore::status::restoring) {
            sources.push_back(r.source_table);
        }
    });
    co_return sources;
}

// Replaces the whole row of the table, if there is one, except for the columns
// `views` and `progress`.
static future<> add_restore_mutation(cql3::query_processor& qp, const restore& r, service::group0_batch& mc) {
    static thread_local service::client_state cs(service::client_state::internal_tag{});
    service::query_state state(cs, empty_service_permit());
    const bool ended = r.state != restore::status::restoring;
    const auto text = [] (const sstring& s) { return s.empty() ? data_value::make_null(utf8_type) : data_value(s); };
    auto muts = co_await qp.get_mutations_internal(
            fmt::format("INSERT INTO system.{} ({}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) USING TTL ?",
                    db::system_keyspace::TABLE_RESTORES, COLUMNS),
            state, mc.write_timestamp(), {
                r.keyspace_name, r.table_name, r.table.uuid(), status_name(r.state),
                text(r.error), text(r.warnings),
                r.source_keyspace_name, r.source_table_name, r.source_table.uuid(), r.restore_timestamp,
                r.restore_after ? data_value(*r.restore_after) : data_value::make_null(long_type), text(r.base_name),
                r.start_time,
                ended ? data_value(r.end_time) : data_value::make_null(timestamp_type),
                ended ? int32_t(ended_restore_ttl.count()) : int32_t(0),
            });
    mc.add_mutations(std::move(muts));
}

// Sets the column `views` in the row of a restore. This is for the next group0
// leader, which may be the one that creates these views.
static future<> add_views_mutation(cql3::query_processor& qp, const restore& r, std::vector<view_ptr> views, service::group0_batch& mc) {
    static thread_local service::client_state cs(service::client_state::internal_tag{});
    service::query_state state(cs, empty_service_permit());
    const auto type = list_type_impl::get_instance(bytes_type, false);
    const auto serialized = co_await serialize_views(std::move(views));
    mc.add_mutations(co_await qp.get_mutations_internal(
            fmt::format("UPDATE system.{} SET views = ? WHERE keyspace_name = ? AND table_name = ?", db::system_keyspace::TABLE_RESTORES),
            state, mc.write_timestamp(), {
                serialized.empty() ? data_value::make_null(type) : make_list_value(type, serialized | std::ranges::to<std::vector<data_value>>()),
                r.keyspace_name, r.table_name,
            }));
}

static future<std::vector<bytes>> read_views(cql3::query_processor& qp, const restore& r) {
    const auto rows = co_await qp.execute_internal(
            fmt::format("SELECT views FROM system.{} WHERE keyspace_name = ? AND table_name = ?", db::system_keyspace::TABLE_RESTORES),
            {r.keyspace_name, r.table_name}, cql3::query_processor::cache_internal::yes);
    co_return rows->one().has("views") ? rows->one().get_list<bytes>("views") : std::vector<bytes>();
}

// Sets the column `progress` in the row of a restore. This is for the next group0
// leader. See replayer::save().
static future<> add_progress_mutation(cql3::query_processor& qp, const restore& r, const std::optional<bytes>& progress, service::group0_batch& mc) {
    static thread_local service::client_state cs(service::client_state::internal_tag{});
    service::query_state state(cs, empty_service_permit());
    if (!progress) {
        // An internal query can't have a null blob as a parameter.
        mc.add_mutations(co_await qp.get_mutations_internal(
                fmt::format("DELETE progress FROM system.{} WHERE keyspace_name = ? AND table_name = ?", db::system_keyspace::TABLE_RESTORES),
                state, mc.write_timestamp(), {r.keyspace_name, r.table_name}));
        co_return;
    }
    mc.add_mutations(co_await qp.get_mutations_internal(
            fmt::format("UPDATE system.{} SET progress = ? WHERE keyspace_name = ? AND table_name = ?", db::system_keyspace::TABLE_RESTORES),
            state, mc.write_timestamp(), {data_value(*progress), r.keyspace_name, r.table_name}));
}

static future<std::optional<bytes>> read_progress(cql3::query_processor& qp, const restore& r) {
    const auto rows = co_await qp.execute_internal(
            fmt::format("SELECT progress FROM system.{} WHERE keyspace_name = ? AND table_name = ?", db::system_keyspace::TABLE_RESTORES),
            {r.keyspace_name, r.table_name}, cql3::query_processor::cache_internal::no);
    co_return rows->empty() ? std::nullopt : rows->one().get_opt<bytes>("progress");
}

// The name, in the value of the tag, of the indexes of an Alternator table.
static constexpr std::string_view ALTERNATOR_INDEXES = "alternator_indexes";
// The name there of the tablet options of the source. Only if the restore
// begins with a base.
static constexpr std::string_view TABLET_OPTIONS = "tablets";

// The names there of the indexes of a CQL table, and of the names of its views,
// including those of its indexes. The rest of their definitions can be large. A
// command that creates a view also has the schema of its base table, so they are
// not here but in system.table_restores.
static constexpr std::string_view INDEXES = "indexes";
static constexpr std::string_view VIEWS = "views";

namespace {

// The secondary indexes and materialized views that a CQL table will have. They
// are created and built after the data is restored: until then, each write that
// is restored would also need to update them.
struct restored_views {
    std::vector<index_metadata> indexes;
    // Those of the indexes, and the materialized views.
    std::vector<view_ptr> views;
};

}

static rjson::value describe_indexes(const std::vector<index_metadata>& indexes) {
    auto ret = rjson::empty_array();
    for (const auto& index : indexes) {
        auto description = rjson::empty_object();
        rjson::add(description, "name", rjson::from_string(index.name()));
        rjson::add(description, "custom", rjson::value(index.kind() == index_metadata_kind::custom));
        rjson::add(description, "local", rjson::value(index.local()));
        auto options = rjson::empty_object();
        for (const auto& [name, value] : index.options()) {
            rjson::add_with_string_name(options, name, rjson::from_string(value));
        }
        rjson::add(description, "options", std::move(options));
        rjson::push_back(ret, std::move(description));
    }
    return ret;
}

// The schema of the new table while it is being restored: that of the source,
// except for what a restore doesn't copy, and what the table gets only later,
// which is kept in the value of the tag. When the restore ends it gets the
// source's tombstone_gc and tablet options, and its indexes and views.
static schema_ptr make_restored_schema(const schema_ptr& source, const restore& r, const std::optional<base_summary>& from_base,
        const alternator_target* alternator, const restored_views& views) {
    schema_builder builder(source);
    builder.set_uuid(r.table);
    builder.set_name(r.keyspace_name, r.table_name);
    builder.without_indexes();

    auto extensions = source->extensions();
    extensions.erase(cdc::cdc_extension::NAME);
    auto final_options = rjson::empty_object();
    rjson::add_with_string_name(final_options, tombstone_gc_extension::NAME, rjson::from_string_map(source->tombstone_gc_options().to_map()));
    if (from_base) {
        // The sstables of the base can be loaded as they are only if each of
        // them is in one tablet.
        rjson::add_with_string_name(final_options, TABLET_OPTIONS, rjson::from_string_map(source->raw_tablet_options()));
        const auto count = fmt::to_string(from_base->max_tablets);
        builder.set_tablet_options({{"min_tablet_count", count}, {"max_tablet_count", count}});
    }
    std::map<sstring, sstring> tags;
    if (alternator) {
        rjson::add_with_string_name(final_options, ALTERNATOR_INDEXES, rjson::copy(alternator->indexes));
        tags = alternator->tags;
    } else if (auto ttl_column = db::find_tag(*source, TTL_TAG_KEY)) {
        // The only tag to keep is a part of the table's definition: the TTL
        // column.
        tags.emplace(TTL_TAG_KEY, *ttl_column);
    }
    if (!views.indexes.empty()) {
        rjson::add_with_string_name(final_options, INDEXES, describe_indexes(views.indexes));
    }
    if (!views.views.empty()) {
        auto names = rjson::empty_array();
        for (const auto& view : views.views) {
            rjson::push_back(names, rjson::from_string(view->cf_name()));
        }
        rjson::add_with_string_name(final_options, VIEWS, std::move(names));
    }
    tags.emplace(RESTORING_TAG_KEY, rjson::print(final_options));
    extensions[db::tags_extension::NAME] = ::make_shared<db::tags_extension>(std::move(tags));
    // The writes will not be restored in the order of their timestamps. If a
    // tombstone could be purged before an older write that it deletes was
    // restored, that write would come back to life.
    extensions[tombstone_gc_extension::NAME] = ::make_shared<tombstone_gc_extension>(tombstone_gc_options(tombstone_gc_mode::disabled));
    builder.set_extensions(std::move(extensions));
    return builder.build();
}

rjson::value indexes_after_restore(const schema& s) {
    if (const auto tag = db::find_tag(s, RESTORING_TAG_KEY)) {
        const auto options = rjson::parse(*tag);
        if (const auto* indexes = rjson::find(options, ALTERNATOR_INDEXES)) {
            return rjson::copy(*indexes);
        }
    }
    return rjson::empty_object();
}

std::vector<sstring> index_views_after_restore(const schema& s) {
    return alternator::index_view_names(s.cf_name(), indexes_after_restore(s));
}

// The indexes that this CQL table, which is being restored, will have.
static std::vector<index_metadata> cql_indexes_after_restore(const schema& s) {
    std::vector<index_metadata> ret;
    const auto options = rjson::parse(*db::find_tag(s, RESTORING_TAG_KEY));
    if (const auto* indexes = rjson::find(options, INDEXES)) {
        for (const auto& index : indexes->GetArray()) {
            index_options_map index_options;
            for (const auto& option : index["options"].GetObject()) {
                index_options.emplace(rjson::to_sstring(option.name), rjson::to_sstring(option.value));
            }
            ret.emplace_back(rjson::to_sstring(index["name"]), index_options,
                    index["custom"].GetBool() ? index_metadata_kind::custom : index_metadata_kind::composites,
                    index_metadata::is_local_index(index["local"].GetBool()));
        }
    }
    return ret;
}

// The names of its views, including those of its indexes.
static std::vector<sstring> view_names_after_restore(const schema& s) {
    std::vector<sstring> ret;
    const auto options = rjson::parse(*db::find_tag(s, RESTORING_TAG_KEY));
    if (const auto* names = rjson::find(options, VIEWS)) {
        for (const auto& name : names->GetArray()) {
            ret.push_back(rjson::to_sstring(name));
        }
    }
    return ret;
}

// If the name is taken, adds a number to it.
static sstring find_free_name(const sstring& name, noncopyable_function<bool(const sstring&)> is_free) {
    auto ret = name;
    for (int i = 1; !is_free(ret); ++i) {
        ret = fmt::format("{}_{}", name, i);
    }
    return ret;
}

// The schema of the table after it was restored.
static schema_ptr make_ready_schema(data_dictionary::database db, const schema_ptr& restoring, std::set<sstring>* warnings = nullptr) {
    using string_map = std::map<sstring, sstring>;
    schema_builder builder(restoring);
    auto extensions = restoring->extensions();
    string_map tags = *db::get_tags_of_table(restoring);
    const auto final_options = rjson::parse_to_map<string_map>(tags.at(RESTORING_TAG_KEY));
    tags.erase(RESTORING_TAG_KEY);
    if (tags.empty()) {
        extensions.erase(db::tags_extension::NAME);
    } else {
        extensions[db::tags_extension::NAME] = ::make_shared<db::tags_extension>(std::move(tags));
    }
    extensions[tombstone_gc_extension::NAME] = ::make_shared<tombstone_gc_extension>(tombstone_gc_options(
            rjson::parse_to_map<string_map>(final_options.at(tombstone_gc_extension::NAME))));
    builder.set_extensions(std::move(extensions));
    if (const auto tablets = final_options.find(sstring(TABLET_OPTIONS)); tablets != final_options.end()) {
        builder.set_tablet_options(rjson::parse_to_map<string_map>(tablets->second));
    }
    // This also creates the CDC log that the vector store reads.
    for (const index_metadata& index : alternator::make_vector_indexes(indexes_after_restore(*restoring))) {
        builder.with_index(index);
    }
    // The others were added with their views.
    for (const auto& index : cql_indexes_after_restore(*restoring)) {
        if (!db::schema_tables::view_should_exist(index)) {
            // A new index may have got this name during the restore.
            const auto names = db.existing_index_names(restoring->ks_name());
            const auto name = find_free_name(index.name(), [&] (const sstring& name) { return !names.contains(name); });
            if (warnings && name != index.name()) {
                warnings->insert(fmt::format("the name {} was taken in the keyspace {} during the restore, so this index of the new table is {}",
                        index.name(), restoring->ks_name(), name));
            }
            builder.with_index(index_metadata(name, index.options(), index.kind(), index_metadata::is_local_index(index.local())));
        }
    }
    return builder.build();
}

static exceptions::invalid_request_exception cannot_restore(std::string_view reason) {
    return exceptions::invalid_request_exception(fmt::format("Cannot restore the table: {}", reason));
}

// A request to restore a table to a time in the future is a mistake. But if it is
// no more than this, maybe the client asked for the present, and its clock isn't
// exactly the same as ours.
static constexpr api::timestamp_type max_future_time = 10'000'000;

// A write timestamp, also as a date.
static sstring format_time(api::timestamp_type t) {
    if (t < 0) {
        return fmt::to_string(t);
    }
    return fmt::format("{:%Y-%m-%dT%H:%M:%S}Z (USING TIMESTAMP {})", std::chrono::sys_time<std::chrono::microseconds>(std::chrono::microseconds(t)), t);
}

static backup_unavailable_exception backup_unavailable(std::string_view reason) {
    return backup_unavailable_exception(cannot_restore(reason).what());
}

static invalid_restore_time_exception invalid_restore_time(std::string_view reason) {
    return invalid_restore_time_exception(cannot_restore(reason).what());
}

// Why the backup of a table was not continuous after this period, which isn't the
// last one, or the table wasn't dropped at its end.
static sstring describe_end(const backup_history& source, const backup_period& period) {
    const bool loaded = std::ranges::contains(source.periods, *period.end, &backup_period::start);
    return fmt::format("{} at {}", loaded ? "sstables were loaded into the table (for example by nodetool refresh)" : "continuous backup of the table was disabled",
            format_time(*period.end));
}

// The one of these ranges that has this time. Throws if the table can't be
// restored to this time.
static const restorable_range& find_range(const backup_history& source, std::span<const restorable_range> ranges, api::timestamp_type until) {
    const auto name = fmt::format("{}.{}", source.keyspace_name, source.table_name);
    if (until < ranges.front().earliest) {
        // In 2001 or earlier. In a mistaken unit, such as milliseconds, the
        // present is much earlier than that.
        const bool wrong_unit = until < 1'000'000'000'000'000;
        throw invalid_restore_time(fmt::format("the earliest time that {} can be restored to is {}. The requested time is {}{}",
                name, format_time(ranges.front().earliest), format_time(until), wrong_unit ? ". USING TIMESTAMP should have the number of microseconds since 1970" : ""));
    }
    const auto next = std::ranges::upper_bound(ranges, until, {}, &restorable_range::earliest);
    const auto& range = *std::prev(next);
    if (range.latest && until > *range.latest) {
        throw invalid_restore_time(fmt::format("{}. {} can be restored to a time before that{}. The requested time is {}",
                describe_end(source, range.period), name,
                next == ranges.end() ? (source.periods.back().end ? "" : ", or to a later time after the next snapshot of the table is backed up") : fmt::format(", or not before {}", format_time(next->earliest)),
                format_time(until)));
    }
    return range;
}

static future<backup_history> read_backup_history(cql3::query_processor& qp, const schema& s) {
    co_return backup_history{.keyspace_name = s.ks_name(), .table_name = s.cf_name(), .table = s.id(), .periods = co_await read_backup_periods(qp, s)};
}

// The times that a table with this history can be restored to, from the oldest.
// Not before `oldest`, which is when the retention period begins.
static std::vector<restorable_times> get_restorable_times(const backup_history& history, api::timestamp_type oldest) {
    std::vector<restorable_times> ret;
    // There is no need to stay behind the present: a restore begins by
    // uploading what was written until the requested time.
    const auto now = api::new_timestamp();
    for (const auto& range : find_restorable_ranges(history)) {
        const restorable_times times{
            .backup_start = range.period.first_time(),
            .earliest = std::max(range.earliest, oldest),
            .latest = std::min(now, range.latest.value_or(now)),
        };
        if (times.earliest > times.latest) {
            continue;
        }
        // For example, a TRUNCATE begins another range, but there is no time
        // between them.
        if (!ret.empty() && ret.back().latest + 1 == times.earliest) {
            ret.back().latest = times.latest;
        } else {
            ret.push_back(times);
        }
    }
    return ret;
}

// When the retention period of an existing table begins.
static api::timestamp_type oldest_restorable(const table_settings& settings) {
    return (api::new_timestamp() / 1'000'000 - settings.retention_seconds + 1) * 1'000'000;
}

future<std::optional<restorable_times>> find_restorable_times(cql3::query_processor& qp, const schema& s, const table_settings& settings) {
    const auto ranges = get_restorable_times(co_await read_backup_history(qp, s), oldest_restorable(settings));
    co_return ranges.empty() ? std::nullopt : std::make_optional(restorable_times{
            .backup_start = ranges.front().backup_start, .earliest = ranges.front().earliest, .latest = ranges.back().latest});
}

future<std::vector<restorable_table>> list_restorable_tables(cql3::query_processor& qp,
        std::function<bool(const sstring& keyspace_name, const sstring& table_name)> filter) {
    const auto db = qp.db();
    std::vector<schema_ptr> tables;
    for (const auto& t : db.get_tables()) {
        if (auto s = t.schema(); filter(s->ks_name(), s->cf_name())) {
            tables.push_back(std::move(s));
        }
        co_await coroutine::maybe_yield();
    }
    const auto histories = co_await read_all_backup_histories(qp);
    const auto had_backup = histories | std::views::transform(&backup_history::table) | std::ranges::to<std::unordered_set>();
    std::vector<restorable_table> ret;
    for (const auto& s : tables) {
        const auto ks = db.try_find_keyspace(s->ks_name());
        if (!ks || is_being_restored(*s)) {
            continue;
        }
        // Saves reading the settings of tables that never had continuous backup
        // and can't have it, such as views and system tables.
        const bool supported = !unsupported_reason(*ks->metadata(), *s);
        if (!supported && !had_backup.contains(s->id())) {
            continue;
        }
        const auto settings = co_await read_table_settings(qp, *ks->metadata(), *s);
        const auto history = co_await read_backup_history(qp, *s);
        auto ranges = get_restorable_times(history, oldest_restorable(settings));
        if ((settings.enabled && supported) || !ranges.empty()) {
            ret.push_back({
                .keyspace_name = s->ks_name(),
                .table_name = s->cf_name(),
                .table = s->id(),
                .ranges = std::move(ranges),
                .backup_start = history.periods.empty() ? 0 : history.periods.front().first_time(),
            });
        }
    }
    for (const auto& h : histories) {
        if (!h.dropped() || !filter(h.keyspace_name, h.table_name)) {
            continue;
        }
        // The retention period of a dropped table is known from the TTL, which
        // began at the end of its backup with the whole period. So what is left
        // of it is the part of the period that is before this end.
        const auto& last = h.periods.back();
        const auto oldest = *last.end - last.ttl.value_or(0) * api::timestamp_type(1'000'000);
        if (auto ranges = get_restorable_times(h, oldest); !ranges.empty()) {
            ret.push_back({.keyspace_name = h.keyspace_name, .table_name = h.table_name, .table = h.table, .ranges = std::move(ranges),
                    .backup_start = h.periods.front().first_time(), .dropped = last.dropped});
        }
    }
    co_return ret;
}

namespace {

// A table that a restore may be asked to restore.
struct restore_source {
    // If the table has no continuous backup, only its name and ID.
    backup_history history;
    // Null if it was dropped.
    schema_ptr current;

    sstring name() const { return fmt::format("{}.{}", history.keyspace_name, history.table_name); }
};

}

// The tables that have or had this name, from the oldest: all those that were
// dropped and can still be restored, and then the one that exists. There is at
// least one.
static future<std::vector<restore_source>> find_sources(cql3::query_processor& qp, const sstring& keyspace_name, const sstring& table_name) {
    auto histories = co_await read_backup_histories(qp, keyspace_name, table_name);
    std::vector<restore_source> ret;
    for (const auto& h : histories) {
        if (h.dropped() && !find_restorable_ranges(h).empty()) {
            ret.push_back({.history = h});
        }
    }
    if (const auto table = qp.db().try_find_table(keyspace_name, table_name)) {
        const auto s = table->schema();
        backup_history h{.keyspace_name = keyspace_name, .table_name = table_name, .table = s->id()};
        if (!histories.empty() && histories.back().table == h.table && !histories.back().dropped()) {
            h = std::move(histories.back());
        }
        ret.push_back({.history = std::move(h), .current = s});
    }
    if (ret.empty()) {
        throw cannot_restore(fmt::format("the table {}.{} doesn't exist", keyspace_name, table_name));
    }
    co_return ret;
}

// The one of find_sources() that had the name at this time. Without a time, the
// last one.
static const restore_source& choose_source(const std::vector<restore_source>& sources, std::optional<api::timestamp_type> t) {
    if (!t) {
        return sources.back();
    }
    // The next one may have really begun before this one was dropped.
    const auto it = std::ranges::find_if(sources, [&] (const restore_source& s) {
        const auto* next = &s == &sources.back() ? nullptr : &s + 1;
        const bool next_began = next && !next->history.periods.empty() && *t >= next->history.periods.front().first_time();
        return s.current || (*t < *s.history.periods.back().dropped && !next_began);
    });
    if (it == sources.end()) {
        throw invalid_restore_time(fmt::format("{} was dropped at {}, before the requested time, {}",
                sources.back().name(), format_time(*sources.back().history.periods.back().dropped), format_time(*t)));
    }
    if (it != sources.begin() && !it->history.periods.empty() && *t < it->history.periods.front().first_time()) {
        throw invalid_restore_time(fmt::format("{} was dropped at {}, and the backup of the next table with this name begins at {}. The requested time is {}",
                it->name(), format_time(*std::prev(it)->history.periods.back().dropped), format_time(it->history.periods.front().first_time()), format_time(*t)));
    }
    return *it;
}

// The one of find_sources() that this plan restores.
static const restore_source& choose_source(const std::vector<restore_source>& sources, const restore_plan& plan) {
    const auto it = std::ranges::find_if(sources, [&] (const restore_source& s) {
        return s.history.table == plan.source_table && std::ranges::any_of(s.history.periods, [&] (const backup_period& p) {
            return p.start == plan.period_start && (!p.end || plan.until < *p.end);
        });
    });
    if (it == sources.end()) {
        throw restore_plan_needed();
    }
    return *it;
}

// A time when the table surely had this schema: a second after it got it.
//
// Every change of the schema of a table with continuous backup is saved, but only
// for the retention period, and then an older time finds a schema that is too
// new. The version of a schema has the time when it was created, which isn't
// exactly the time of the group0 command.
static api::timestamp_type known_since(const schema& s) {
    const auto version = s.version().uuid();
    return version.is_timestamp() ? utils::UUID_gen::micros_timestamp(version) - 1'000'000 : api::min_timestamp;
}

// Has encryption options of its own. Whether user_info_encryption is enabled is
// the same for the old and the new table.
static bool is_encrypted(const schema& s) {
    return s.extensions().contains("scylla_encryption_options");
}

// The definition of the table at the time `t`.
static future<saved_table_definition> find_definition(cql3::query_processor& qp, const restore_source& source, api::timestamp_type t) {
    auto definition = co_await read_table_definition(qp, source.history.keyspace_name, source.history.table_name, source.history.table, t);
    if (definition) {
        co_return std::move(*definition);
    }
    if (!source.current) {
        throw cannot_restore(fmt::format("the definition of the dropped table {} is not kept any more", source.name()));
    }
    co_return co_await current_table_definition(qp.db(), *source.current);
}

static future<saved_table_definition> find_last_definition(cql3::query_processor& qp, const restore_source& source) {
    return find_definition(qp, source, source.current ? api::max_timestamp : *source.history.periods.back().dropped - 1);
}

future<table_definition> find_last_definition(cql3::query_processor& qp, const sstring& source_keyspace_name, const sstring& source_table_name,
        const restore_plan& plan) {
    const auto sources = co_await find_sources(qp, source_keyspace_name, source_table_name);
    // Only CQL tables can have user-defined types.
    co_return co_await load_table_definition(qp.db(), co_await find_last_definition(qp, choose_source(sources, plan)), {});
}

namespace {

// The user-defined types for the restored table.
struct restored_types {
    // All the types that the keyspace of the new table will have. The types that
    // the source used are found by the names that they had in the source.
    data_dictionary::user_types_metadata all;
    // Those of them that should be created, each after those that it uses.
    std::vector<user_type> missing;
    // Those that have more fields than the source's types had: the names that
    // they had in the source, by the names that they have now.
    std::map<sstring, sstring> extended;
    std::vector<sstring> warnings;
};

}

static sstring describe_fields(const type_definition& t) {
    return fmt::format("({})", fmt::join(t.fields | std::views::transform([] (const auto& f) { return fmt::format("{} {}", f.first, f.second); }), ", "));
}

// Throws if the user chose a name for something that the source didn't have.
// `what` is what the names are of.
static void check_names_exist(const restore_source& source, std::string_view what, const restored_names::map& names,
        noncopyable_function<bool(const sstring&)> exists) {
    for (const auto& name : names | std::views::keys) {
        if (name != "*" && !exists(name)) {
            throw cannot_restore(fmt::format("{} had no {} {} at the requested time", source.name(), what, name));
        }
    }
}

namespace {

struct chosen_name {
    // Otherwise, the user didn't choose anything.
    bool is_chosen = false;
    // nullopt if it should not be restored.
    std::optional<sstring> name;
};

}

static chosen_name find_chosen_name(std::string_view what, const restored_names::map& names, const sstring& old_name) {
    auto it = names.find(old_name);
    if (it == names.end()) {
        it = names.find("*");
    }
    if (it == names.end()) {
        return {};
    }
    if (!it->second) {
        return {.is_chosen = true};
    }
    // Check this before replacing anything, because the new name can have many
    // stars.
    if (it->second->size() > schema::NAME_LENGTH) {
        throw cannot_restore(fmt::format("the new name of the {} {} is longer than {} characters", what, old_name, schema::NAME_LENGTH));
    }
    std::string name(*it->second);
    for (size_t pos = 0; (pos = name.find('*', pos)) != name.npos; pos += old_name.size()) {
        name.replace(pos, 1, old_name);
    }
    const auto is_valid = [] (char c) { return std::isalnum(static_cast<unsigned char>(c)) || c == '_'; };
    if (name.size() > schema::NAME_LENGTH) {
        throw cannot_restore(fmt::format("the new name of the {} {} is longer than {} characters", what, old_name, schema::NAME_LENGTH));
    }
    if (name.empty() || !std::ranges::all_of(name, is_valid)) {
        throw cannot_restore(fmt::format("the new name of the {} {}, \"{}\", is not valid. It can have only letters, digits and underscores",
                what, old_name, name));
    }
    return {.is_chosen = true, .name = std::move(name)};
}

// Whether a type with this name can be used in CQL: it isn't the name of a
// built-in type.
static bool is_valid_type_name(const user_type& type) {
    data_dictionary::user_types_metadata types;
    types.add_type(type);
    try {
        return db::cql_type_parser::parse(type->_keyspace, type->as_cql3_type().to_string(), types)->is_user_type();
    } catch (const exceptions::request_validation_exception&) {
        return false;
    }
}

// The same types, each after those that it uses.
static future<std::vector<type_definition>> sort_types(const sstring& keyspace_name, const std::vector<type_definition>& types) {
    std::map<sstring, const type_definition*> by_name;
    for (const auto& t : types) {
        by_name.emplace(t.name, &t);
    }
    std::vector<type_definition> ret;
    for (const auto& t : co_await build_types(keyspace_name, types)) {
        ret.push_back(*by_name.at(t->get_name_as_string()));
    }
    co_return ret;
}

// Finds in the keyspace of the new table the types that the source used. Throws
// if one of them exists and can't be used for the restored data. It can be used
// if since then it only got more fields, or its fields got other names.
static future<restored_types> find_types(const data_dictionary::keyspace_metadata& ks, const restore_source& source, const std::vector<type_definition>& types,
        const restored_names::map& names) {
    check_names_exist(source, "user-defined type", names, [&] (const sstring& name) { return std::ranges::contains(types, name, &type_definition::name); });
    restored_types ret{.all = ks.user_types()};
    std::map<sstring, sstring> old_names;
    for (const auto& t : co_await sort_types(ks.name(), types)) {
        const auto chosen = find_chosen_name("user-defined type", names, t.name);
        if (chosen.is_chosen && !chosen.name) {
            throw cannot_restore(fmt::format("{} uses the user-defined type {}, so it can't be restored without it", source.name(), t.name));
        }
        const auto name = chosen.name.value_or(t.name);
        if (const auto [it, inserted] = old_names.emplace(name, t.name); !inserted) {
            throw cannot_restore(fmt::format("the user-defined types {} and {} can't both have the name {}", it->second, t.name, name));
        }
        // The fields use other types by their old names, which find the types
        // with the new names.
        const auto type = user_type_impl::get_instance(ks.name(), to_bytes(name),
                t.fields | std::views::keys | std::views::transform([] (const sstring& s) { return to_bytes(s); }) | std::ranges::to<std::vector>(),
                t.fields | std::views::values | std::views::transform([&] (const sstring& s) { return db::cql_type_parser::parse(ks.name(), s, ret.all); })
                        | std::ranges::to<std::vector>(),
                true);
        if (name != t.name && !is_valid_type_name(type)) {
            throw cannot_restore(fmt::format("the new name of the user-defined type {}, {}, is reserved", t.name, name));
        }
        if (!ks.user_types().has_type(to_bytes(name))) {
            ret.missing.push_back(type);
            ret.all.add_alias(to_bytes(t.name), type);
            continue;
        }
        const auto existing_type = ks.user_types().get_type(to_bytes(name));
        const auto existing = describe_type(*existing_type);
        const auto wanted = describe_type(*type);
        if (!std::ranges::starts_with(existing.fields | std::views::values, wanted.fields | std::views::values)) {
            throw cannot_restore(fmt::format("{} used a user-defined type {} with the fields {}, but the keyspace {} now has another type with the name {}, "
                    "with the fields {}. Use RESTORE TABLE ... WITH types = {{'{}': '<new name>'}} to give the restored type another name, or restore the "
                    "table into a keyspace that doesn't have a type with this name",
                    source.name(), t.name, describe_fields(wanted), ks.name(), name, describe_fields(existing), t.name));
        }
        if (existing.fields.size() > wanted.fields.size()) {
            ret.extended.emplace(name, t.name);
        }
        if (!std::ranges::starts_with(existing.fields | std::views::keys, wanted.fields | std::views::keys)) {
            ret.warnings.push_back(fmt::format("{} used a user-defined type {} with the fields {}. The type {} now has fields with other names in the keyspace {}, {}, "
                    "and the new table uses it", source.name(), t.name, describe_fields(t), name, ks.name(), describe_fields(existing)));
        }
        ret.all.add_alias(to_bytes(t.name), existing_type);
    }
    co_return ret;
}

// If a type in the partition key has new fields, an old key and the same key with
// nulls in these fields are different keys: a query couldn't find the restored
// row by its key. ALTER TYPE refuses to add a field in this case, but now the
// source may not exist, or the type may be in another keyspace.
static void check_partition_key_types(const schema& s, const sstring& keyspace_name, const restored_types& types, const restore_source& source) {
    for (const auto& column : s.partition_key_columns()) {
        for (const auto& [name, old_name] : types.extended) {
            if (column.type->references_user_type(keyspace_name, to_bytes(name))) {
                throw cannot_restore(fmt::format("{} used a user-defined type {} in its partition key, but in the keyspace {} the type {} now has more fields. "
                        "Use RESTORE TABLE ... WITH types = {{'{}': '<new name>'}} to give the restored type another name, or restore the table into a "
                        "keyspace that doesn't have a type with this name",
                        source.name(), old_name, keyspace_name, name, old_name));
            }
        }
    }
}

// Checks a source that exists. A source that was dropped had no such problem
// when it was dropped.
static future<> check_current_source(cql3::query_processor& qp, const restore_source& s) {
    const auto& source = *s.current;
    check_not_being_restored(source);
    if (!find_restorable_ranges(s.history).empty()) {
        // It doesn't matter if its continuous backup was disabled since then.
        co_return;
    }
    const auto ks = qp.db().find_keyspace(source.ks_name()).metadata();
    if (auto reason = unsupported_reason(*ks, source)) {
        throw cannot_restore(fmt::format("{}.{} can't have a continuous backup: {}", source.ks_name(), source.cf_name(), *reason));
    }
    if (!(co_await read_table_settings(qp, *ks, source)).enabled) {
        throw backup_unavailable(fmt::format("continuous backup is not enabled for {}.{}", source.ks_name(), source.cf_name()));
    }
}

// The object storage that has the archive and the bases.
static future<archive_storage> open_storage(cql3::query_processor& qp) {
    auto loc = co_await read_location(qp);
    if (!loc) {
        throw backup_unavailable("continuous_backup_location is not set");
    }
    auto client = qp.db().real_database().get_user_sstables_manager().get_endpoint_client(loc->endpoint);
    co_return archive_storage{.loc = std::move(*loc), .client = std::move(client)};
}

// The backup of a period can be read only while continuous_backup_location is
// what it was then.
static future<> check_location(cql3::query_processor& qp, const restore_source& source, const backup_period& period) {
    const auto location = co_await read_location_text(qp);
    if (period.location && location != period.location) {
        throw backup_unavailable(fmt::format("the backup of {} is in {}, but continuous_backup_location is now {}. Set it to that location again for the restore",
                source.name(), location_option_of(*period.location), location ? location_option_of(*location) : "not set"));
    }
}

// The name for an index of the new table, as in Cassandra's CREATE TABLE ... LIKE:
// if the name of the source's index is a default one, which begins with the name
// of the source, the new index gets the default name for the new table.
// Otherwise, it keeps its name.
static std::optional<sstring> default_index_name(const sstring& name, const sstring& source_table_name, const sstring& table_name) {
    if (!name.starts_with(source_table_name + "_")) {
        return std::nullopt;
    }
    auto suffix = std::string_view(name).substr(source_table_name.size());
    // A default name can also have a number.
    if (const auto end = suffix.find_last_not_of("0123456789") + 1; end < suffix.size() && suffix.substr(0, end).ends_with("_idx_")) {
        suffix = suffix.substr(0, end - 1);
    }
    if (!suffix.ends_with("_idx") || table_name.size() + suffix.size() > schema::NAME_LENGTH) {
        return std::nullopt;
    }
    return fmt::format("{}{}", table_name, suffix);
}

// Throws if this view of the source can't be created now. Its WHERE may call a
// user-defined function that was dropped since then: nothing prevents dropping a
// function that a view uses. Then the view could never be built, so the restore
// would never end.
static void check_view_definition(data_dictionary::database db, const restore_source& source, const view_ptr& view, const schema_ptr& base) {
    const auto& where = view->view_info()->where_clause();
    if (where.empty()) {
        return;
    }
    cql3::prepare_context ctx;
    ctx.set_bound_variables({}, cql3::internal_dialect());
    try {
        cql3::restrictions::analyze_view_restrictions(db, base, cql3::util::where_clause_to_relations(where, cql3::internal_dialect()), ctx);
    } catch (const exceptions::request_validation_exception& e) {
        throw cannot_restore(fmt::format("{} had a materialized view {}, which can't be created now: {}. Use RESTORE TABLE ... WITH views = {{'{}': null}} to not restore this view",
                source.name(), view->cf_name(), e.what(), view->cf_name()));
    }
}

// The secondary indexes and materialized views of the new table: those that the
// source had, with new IDs. A materialized view keeps its name, because its
// users need to know it, so if the name is taken the restore is refused. The
// user can choose other names, or to not restore some of them.
static restored_views choose_views(cql3::query_processor& qp, const restore_source& source, const table_definition& definition, const restore& r,
        const restored_names& names, std::vector<sstring>& warnings) {
    const auto db = qp.db();
    restored_views ret;
    std::set<sstring> new_names{r.table_name};
    auto index_names = db.existing_index_names(r.keyspace_name);
    // Other tables that are being restored may not have their views yet.
    if (const auto ks = db.try_find_keyspace(r.keyspace_name)) {
        for (const auto& other : ks->metadata()->tables()) {
            if (is_being_restored(*other)) {
                new_names.insert_range(view_names_after_restore(*other));
                for (const auto& index : cql_indexes_after_restore(*other)) {
                    index_names.insert(index.name());
                }
            }
        }
    }
    const auto is_free = [&] (const sstring& name) { return !new_names.contains(name) && !db.has_schema(r.keyspace_name, name); };
    const auto add_view = [&] (const view_ptr& view, const sstring& name) {
        schema_builder builder(view);
        builder.set_uuid(table_id(utils::UUID_gen::get_time_UUID()));
        builder.set_name(r.keyspace_name, name);
        builder.with_view_info(r.table, r.table_name, view->view_info()->include_all_columns(), view->view_info()->where_clause(),
                db::view::base_dependent_view_info(false, false, false));
        ret.views.push_back(view_ptr(builder.build()));
        new_names.insert(name);
    };
    const auto base = schema_builder(definition.schema).set_name(r.keyspace_name, r.table_name).build();
    std::map<sstring, view_ptr> views;
    for (const auto& view : definition.views) {
        views.emplace(view->cf_name(), view);
    }
    std::vector<std::pair<index_metadata, view_ptr>> indexes;
    for (const auto& index : definition.schema->indices()) {
        const auto view = views.extract(secondary_index::index_table_name(index.name()));
        indexes.emplace_back(index, view ? view.mapped() : view_ptr(nullptr));
    }
    check_names_exist(source, "materialized view", names.views, [&] (const sstring& name) { return views.contains(name); });
    check_names_exist(source, "index", names.indexes, [&] (const sstring& name) {
        return std::ranges::any_of(indexes, [&] (const auto& i) { return i.first.name() == name; });
    });
    for (const auto& [old_name, view] : views) {
        const auto chosen = find_chosen_name("materialized view", names.views, old_name);
        if (chosen.is_chosen && !chosen.name) {
            continue;
        }
        const auto name = chosen.name.value_or(old_name);
        if (chosen.name && !is_free(name)) {
            throw cannot_restore(fmt::format("the materialized view {} can't have the name {}, because this name is taken in the keyspace {}",
                    old_name, name, r.keyspace_name));
        }
        if (!is_free(name)) {
            throw cannot_restore(fmt::format("{} had a materialized view {}, and the keyspace {} already has a table or a view with this name. "
                    "Use RESTORE TABLE ... WITH views = {{'{}': '<new name>'}} to give the restored view another name, or WITH views = {{'{}': null}} "
                    "to not restore it, or restore the table into another keyspace",
                    source.name(), name, r.keyspace_name, name, name));
        }
        check_view_definition(db, source, view, base);
        add_view(view, name);
    }
    const auto is_free_for_index = [&] (const sstring& name) {
        return !index_names.contains(name) && is_free(secondary_index::index_table_name(name));
    };
    // First those whose name the user chose, so that no other index takes it.
    std::ranges::stable_partition(indexes, [&] (const auto& i) { return find_chosen_name("index", names.indexes, i.first.name()).is_chosen; });
    for (const auto& [index, view] : indexes) {
        const auto chosen = find_chosen_name("index", names.indexes, index.name());
        if (chosen.is_chosen && !chosen.name) {
            continue;
        }
        if (chosen.name && !is_free_for_index(*chosen.name)) {
            throw cannot_restore(fmt::format("the index {} can't have the name {}, because this name is taken in the keyspace {}",
                    index.name(), *chosen.name, r.keyspace_name));
        }
        const auto default_name = default_index_name(index.name(), source.history.table_name, r.table_name);
        const auto name = chosen.name ? *chosen.name : find_free_name(default_name.value_or(index.name()), is_free_for_index);
        if (!chosen.name && !default_name && name != index.name()) {
            warnings.push_back(fmt::format("the name of the index {} is taken in the keyspace {}, so this index of the new table is {}",
                    index.name(), r.keyspace_name, name));
        }
        index_names.insert(name);
        ret.indexes.emplace_back(name, index.options(), index.kind(), index_metadata::is_local_index(index.local()));
        if (view) {
            add_view(view, secondary_index::index_table_name(name));
        }
    }
    if (!ret.views.empty()) {
        try {
            db::view::validate_view_keyspace(db, r.keyspace_name, qp.proxy().get_token_metadata_ptr());
        } catch (const exceptions::invalid_request_exception& e) {
            throw cannot_restore(fmt::format("{} had materialized views or secondary indexes, and the keyspace {} can't have them. "
                    "Use RESTORE TABLE ... WITH views = null AND indexes = null to restore the table without them, or restore it into another keyspace. {}",
                    source.name(), r.keyspace_name, e.what()));
        }
    }
    return ret;
}

// After choosing the base, decides if it's better to restore without it, and adds
// warnings about what it can't restore exactly. `is_requested` means that the
// user chose it.
static void check_base_of_plan(restore_plan& plan, const backup_period& period, bool is_requested) {
    if (plan.from_base && plan.from_base->max_write_timestamp && *plan.from_base->max_write_timestamp > plan.until) {
        if (is_requested) {
            plan.warnings.push_back(fmt::format("the requested snapshot has writes with a later timestamp than the requested time, up to {}. The restored "
                    "table will have such writes too, and may be missing data that they replaced or deleted", format_time(*plan.from_base->max_write_timestamp)));
        } else if (period.starts_empty && !period.older_writes_until) {
            // Slower, but exact.
            plan.from_base.reset();
        } else {
            plan.warnings.push_back(fmt::format("every snapshot of the table that can be used has writes with a later timestamp than the requested time, "
                    "up to {}. The restored table will have such writes too, and may be missing data that they replaced or deleted",
                    format_time(*plan.from_base->max_write_timestamp)));
        }
    }
    if (!plan.from_base && period.older_writes_until) {
        plan.after = period.older_writes_until;
        plan.warnings.push_back(fmt::format("the table was truncated (or created with the ID of an older table) at {}, and no snapshot of the table was "
                "backed up between then and the requested time. Restoring only the writes whose timestamp is after {}. If data with older timestamps "
                "was written to the table later, it is not restored, and writes that were made during the TRUNCATE are restored even if it deleted them",
                format_time(period.first_time()), format_time(*plan.after)));
    }
}

future<restore_plan> plan_restore(cql3::query_processor& qp, const sstring& source_keyspace_name, const sstring& source_table_name,
        std::optional<api::timestamp_type> restore_timestamp, abort_source& as, const std::optional<sstring>& base_name) {
    if (!qp.db().features().point_in_time_recovery) {
        throw cannot_restore("not all the nodes in the cluster support it yet");
    }
    const auto sources = co_await find_sources(qp, source_keyspace_name, source_table_name);
    // This node's clock may be behind that of the node that began the backup, or
    // dropped the table.
    const auto& last_periods = sources.back().history.periods;
    const auto now = std::max(api::new_timestamp(), last_periods.empty() ? api::min_timestamp : last_periods.back().end.value_or(last_periods.back().first_time()));
    if (restore_timestamp && *restore_timestamp > now) {
        if (*restore_timestamp - now > max_future_time) {
            throw invalid_restore_time("the time to restore to is in the future");
        }
        restore_timestamp = now;
    }
    const auto& source = choose_source(sources, restore_timestamp);
    if (source.current) {
        co_await check_current_source(qp, source);
    }
    const auto ranges = find_restorable_ranges(source.history);
    if (ranges.empty()) {
        throw backup_unavailable(fmt::format("continuous backup was enabled for {}.{} after it was created, and no snapshot of the table "
                "was backed up yet. Try again in a few minutes", source_keyspace_name, source_table_name));
    }
    const auto latest = std::min(now, ranges.back().latest.value_or(now));
    const auto until = restore_timestamp.value_or(latest);
    const auto& range = find_range(source.history, ranges, until);
    co_await check_location(qp, source, range.period);
    restore_plan plan{
        .source_table = source.history.table,
        .until = until,
        .period_start = range.period.start,
        .after = std::nullopt,
        .from_base = std::nullopt,
        .warnings = {},
    };
    if (const auto& last = range.period; !restore_timestamp && last.end && last.end != last.dropped) {
        const bool enabled = !source.history.periods.back().end;
        plan.warnings.push_back(fmt::format("{}{}. Restoring the table to its state before that", describe_end(source.history, last),
                enabled ? ", and no snapshot of the table was backed up since then" : ""));
    }
    if (until < range.period.start) {
        plan.warnings.push_back(fmt::format("the backup of the table has the wrong start time {}, probably because the clock of some node was ahead and was "
                "corrected later. Writes that got their timestamps from this clock seem to be later than they really were, so they may be missing from "
                "the restored table", format_time(range.period.start)));
    }
    if (range.period.loading) {
        plan.warnings.push_back(fmt::format("sstables began to be loaded into the table (for example by nodetool refresh) at {}, before the requested "
                "time, and this was not known to end by then. The restored table may have only some of their data", format_time(range.period.first_time())));
    }
    if (base_name) {
        const auto storage = co_await open_storage(qp);
        try {
            plan.from_base = co_await find_requested_base(storage, source.history, range.period, until, *base_name, as);
        } catch (const std::invalid_argument& e) {
            throw cannot_restore(e.what());
        }
    } else if (range.period.first_base && *range.period.first_base <= until) {
        plan.from_base = co_await find_base(co_await open_storage(qp), source.history, range.period, until, as);
        if (!plan.from_base) {
            if (!range.period.starts_empty) {
                throw cannot_restore(fmt::format("the object storage has no snapshot of {}.{} from {} or earlier that can be read",
                        source_keyspace_name, source_table_name, format_time(until)));
            }
            rlogger.warn("Found no snapshot of {}.{} from {} or earlier, although there was one. Restoring the table only from the archived commitlog",
                    source_keyspace_name, source_table_name, format_time(until));
        }
    }
    check_base_of_plan(plan, range.period, bool(base_name));
    co_return plan;
}

future<restore> start_restore(cql3::query_processor& qp, sstring source_keyspace_name, sstring source_table_name,
        sstring keyspace_name, sstring table_name, const std::optional<restore_plan>& plan, service::group0_batch& mc,
        const alternator_target* alternator, const restored_names& names) {
    const auto db = qp.db();
    if (!db.features().point_in_time_recovery) {
        throw cannot_restore("not all the nodes in the cluster support it yet");
    }

    if (alternator::is_alternator_keyspace(source_keyspace_name) != bool(alternator)
            || alternator::is_alternator_keyspace(keyspace_name) != bool(alternator)) {
        throw cannot_restore("an Alternator table can only be restored with RestoreTableToPointInTime, into another Alternator table");
    }

    // The source. If there may be several, only the plan can tell which one it is.
    const auto sources = co_await find_sources(qp, source_keyspace_name, source_table_name);
    if (const auto& source = plan ? choose_source(sources, *plan) : sources.front(); source.current) {
        co_await check_current_source(qp, source);
    }

    // The new table.
    const auto existing_ks = db.try_find_keyspace(keyspace_name);
    if (!existing_ks && !alternator) {
        throw cannot_restore(fmt::format("the keyspace {} doesn't exist", keyspace_name));
    }
    const lw_shared_ptr<data_dictionary::keyspace_metadata> ks = existing_ks ? existing_ks->metadata() : alternator->keyspace;
    // Also if it is being restored.
    if (db.has_schema(keyspace_name, table_name)) {
        throw exceptions::already_exists_exception(keyspace_name, table_name);
    }
    if (existing_ks && existing_ks->get_replication_strategy().get_replication_factor(*qp.proxy().get_token_metadata_ptr()) == 0) {
        // Such a table can be created, but not written to.
        throw cannot_restore(fmt::format("the keyspace {} has no replicas", keyspace_name));
    }
    // The other direction is refused by ALTER KEYSPACE.
    if (co_await qp.ongoing_rf_change(mc.guard(), keyspace_name)) {
        throw cannot_restore(fmt::format("the replication of the keyspace {} is being changed, try again when this ends", keyspace_name));
    }
    if (!plan) {
        throw restore_plan_needed();
    }
    const auto& source = choose_source(sources, *plan);
    co_await check_location(qp, source, *std::ranges::find(source.history.periods, plan->period_start, &backup_period::start));
    const auto saved_definition = alternator ? co_await find_last_definition(qp, source) : co_await find_definition(qp, source, plan->until);
    const auto types = co_await find_types(*ks, source, saved_definition.types, names.types);
    const auto definition = co_await load_table_definition(db, saved_definition, types.all);
    check_partition_key_types(*definition.schema, keyspace_name, types, source);

    restore r{
        .state = restore::status::restoring,
        .keyspace_name = keyspace_name,
        .table_name = table_name,
        .table = table_id(utils::UUID_gen::get_time_UUID()),
        .source_keyspace_name = source_keyspace_name,
        .source_table_name = source_table_name,
        .source_table = source.history.table,
        .restore_timestamp = plan->until,
        .restore_after = plan->after,
        .base_name = plan->from_base ? plan->from_base->name : sstring(),
        .start_time = db_clock::now(),
    };
    auto warnings = plan->warnings;
    warnings.insert(warnings.end(), types.warnings.begin(), types.warnings.end());
    if (!alternator) {
        if (const auto since = known_since(*definition.schema); since > plan->until) {
            warnings.push_back(fmt::format("the columns and options that the table had at the requested time are not known any more, because they were "
                    "changed later, and the retention period passed since then. The new table gets those that the table had at {}", format_time(since)));
        }
    }
    // Otherwise it is easy to miss that secrets are now also in a table that
    // isn't encrypted.
    if (!is_encrypted(*definition.schema) && is_encrypted(source.current ? *source.current
            : *(co_await load_table_definition(db, co_await find_last_definition(qp, source), types.all)).schema)) {
        warnings.push_back(fmt::format("the table {} had no scylla_encryption_options at the requested time, so the new table doesn't have them either. "
                "To encrypt it, set them with ALTER TABLE after the restore, and then run nodetool upgradesstables -a on each node", source.name()));
    }
    const auto views = alternator ? restored_views() : choose_views(qp, source, definition, r, names, warnings);
    r.warnings = fmt::to_string(fmt::join(warnings, "\n"));
    const auto s = make_restored_schema(definition.schema, r, plan->from_base, alternator, views);
    if (auto reason = unsupported_reason(*ks, *s)) {
        throw cannot_restore(fmt::format("the new table can't have a continuous backup: {}", *reason));
    }
    utils::chunked_vector<mutation> muts;
    if (!existing_ks) {
        muts = service::prepare_new_keyspace_announcement(qp.proxy().local_db(), ks, mc.write_timestamp());
    }
    for (const auto& type : types.missing) {
        mc.add_mutations(co_await service::prepare_new_type_announcement(qp.proxy(), type, mc.write_timestamp()));
    }
    co_await service::prepare_new_column_family_announcement(muts, qp.proxy(), *ks, s, mc.write_timestamp());
    if (alternator) {
        // As in CreateTable, a new table doesn't have continuous backup.
        muts.push_back(db::schema_tables::make_scylla_table_configs_mutation(keyspace_name, table_name,
                {{sstring(db::cluster_config_registry::option_name::continuous_backup_enabled), "false"}}, mc.write_timestamp()));
    } else {
        // If the keyspace or the cluster has continuous backup, the new table
        // has it too. But the restored writes are not a part of its own backup.
        co_await record_create_table(qp, *ks, *s, std::nullopt, new_table_data::other, muts, mc.write_timestamp());
    }
    mc.add_mutations(std::move(muts));
    co_await add_restore_mutation(qp, r, mc);
    co_await add_views_mutation(qp, r, views.views, mc);
    co_return r;
}

// Shows the restores as tasks, on every node.
class restore_virtual_task final : public tasks::task_manager::virtual_task::impl {
    restorer& _restorer;
public:
    restore_virtual_task(tasks::task_manager::module_ptr module, restorer& r)
        : tasks::task_manager::virtual_task::impl(std::move(module))
        , _restorer(r)
    {}

    tasks::task_manager::task_group get_group() const noexcept override {
        return tasks::task_manager::task_group::table_restore_group;
    }

    future<std::optional<tasks::virtual_task_hint>> contains(tasks::task_id id) const override {
        if (id.uuid().is_timestamp() && co_await _restorer.find(table_id(id.uuid()))) {
            co_return tasks::virtual_task_hint{};
        }
        co_return std::nullopt;
    }

    future<tasks::is_abortable> is_abortable(tasks::virtual_task_hint) const override {
        return make_ready_future<tasks::is_abortable>(tasks::is_abortable::yes);
    }

    future<std::optional<tasks::task_status>> get_status(tasks::task_id id, tasks::virtual_task_hint hint) override {
        const auto r = co_await _restorer.find(table_id(id.uuid()));
        if (!r) {
            co_return std::nullopt;
        }
        const auto stats = make_stats(*r);
        co_return tasks::task_status{
            .task_id = stats.task_id,
            .type = stats.type,
            .kind = stats.kind,
            .scope = stats.scope,
            .state = stats.state,
            .is_abortable = tasks::is_abortable::yes,
            .start_time = stats.start_time,
            .end_time = stats.end_time,
            .error = r->error,
            .parent_id = tasks::task_id::create_null_id(),
            .sequence_number = stats.sequence_number,
            .shard = stats.shard,
            .keyspace = stats.keyspace,
            .table = stats.table,
        };
    }

    future<std::optional<tasks::task_status>> wait(tasks::task_id id, tasks::virtual_task_hint hint) override {
        co_await _restorer.wait(table_id(id.uuid()), get_module()->abort_source());
        co_return co_await get_status(id, std::move(hint));
    }

    future<> abort(tasks::task_id id, tasks::virtual_task_hint) noexcept override {
        return _restorer.abort(table_id(id.uuid()));
    }

    future<std::vector<tasks::task_stats>> get_stats() override {
        co_return co_await _restorer.list() | std::views::transform(make_stats) | std::ranges::to<std::vector>();
    }

private:
    static tasks::task_stats make_stats(const restore& r) {
        using enum tasks::task_manager::task_state;
        return tasks::task_stats{
            .task_id = tasks::task_id(r.table.uuid()),
            .type = "restore",
            .kind = tasks::task_kind::cluster,
            .scope = "table",
            .state = r.state == restore::status::restoring ? running : r.state == restore::status::done ? done : failed,
            .sequence_number = 0,
            .keyspace = r.keyspace_name,
            .table = r.table_name,
            .shard = 0,
            .start_time = r.start_time,
            .end_time = r.end_time,
        };
    }
};

restorer::restorer(cql3::query_processor& qp, service::migration_manager& mm, service::raft_group0& group0, const auth::service& auth,
        sharded<replayer>& replayer, service::storage_service& ss, tasks::task_manager& tm)
    : _qp(qp)
    , _mm(mm)
    , _group0(group0)
    , _auth(auth)
    , _replayer(replayer.local())
    , _ss(ss)
    , _task_module(tm.make_module("table_restore"))
{
    if (this_shard_id() == 0) {
        _task_module->make_virtual_task<restore_virtual_task>(*this);
    }
}

restorer::~restorer() = default;

future<> restorer::start_coordinator() {
    _mm.get_notifier().register_listener(this);
    _leadership_observer.emplace(_group0.observe_leadership([this] (bool is_leader) {
        _is_leader = is_leader;
        if (!is_leader) {
            for (auto& [id, as] : _running) {
                as.request_abort();
            }
        }
        wake_up();
    }));
    _coordinator_fiber = coordinator_fiber();
    return make_ready_future<>();
}

future<> restorer::stop() {
    co_await _task_module->stop();
    if (this_shard_id() != 0) {
        co_return;
    }
    _leadership_observer.reset();
    co_await _mm.get_notifier().unregister_listener(this);
    _as.request_abort();
    for (auto& [id, as] : _running) {
        as.request_abort();
    }
    wake_up();
    co_await std::move(_coordinator_fiber);
    co_await _gate.close();
}

void restorer::wake_up() noexcept {
    _update_needed = true;
    _changed.broadcast();
}

void restorer::on_create_column_family(const sstring& ks_name, const sstring& cf_name) {
    wake_up();
}

void restorer::on_update_column_family(const sstring& ks_name, const sstring& cf_name, bool columns_changed) {
    wake_up();
}

void restorer::on_drop_column_family(const sstring& ks_name, const sstring& cf_name) {
    wake_up();
}

// These are called in a seastar thread.
void restorer::on_before_update_column_family(const schema& new_schema, const schema& old_schema, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    record_schema_change(_qp, old_schema, mutations, timestamp).get();
}

// The saved definition of a table also has its views, including those of its
// indexes.
static void record_view_change(cql3::query_processor& qp, const schema& view, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    if (const auto base = qp.db().try_find_table(view.view_info()->base_id())) {
        record_schema_change(qp, *base->schema(), mutations, timestamp).get();
    }
}

void restorer::on_before_create_column_family(const data_dictionary::keyspace_metadata& ks, const schema& s, utils::chunked_vector<mutation>& mutations,
        api::timestamp_type timestamp) {
    if (s.is_view()) {
        record_view_change(_qp, s, mutations, timestamp);
    }
}

void restorer::on_before_drop_column_family(const schema& s, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    if (s.is_view()) {
        record_view_change(_qp, s, mutations, timestamp);
    } else {
        record_drop_table(_qp, s, mutations, timestamp).get();
    }
}

void restorer::on_before_drop_keyspace(const sstring& ks_name, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) {
    const auto ks = _qp.db().find_keyspace(ks_name).metadata();
    for (const auto& [name, s] : ks->cf_meta_data()) {
        record_drop_table(_qp, *s, mutations, timestamp).get();
    }
}

future<> restorer::coordinator_fiber() {
    while (true) {
        co_await _changed.when([this] { return _as.abort_requested() || (_is_leader && _update_needed); });
        if (_as.abort_requested()) {
            co_return;
        }
        _update_needed = false;
        try {
            co_await update_running();
            continue;
        } catch (...) {
            rlogger.warn("Failed to read the state of the restores, will try again: {}", std::current_exception());
        }
        _update_needed = true;
        try {
            co_await sleep_abortable(std::chrono::seconds(1), _as);
        } catch (const sleep_aborted&) {
        }
    }
}

future<> restorer::update_running() {
    std::vector<restore> restoring;
    co_await for_each_restore(_qp, [&] (restore r) {
        if (r.state == restore::status::restoring) {
            restoring.push_back(std::move(r));
        }
    });
    const auto db = _qp.db();
    for (auto& [table, as] : _running) {
        auto it = std::ranges::find(restoring, table, &restore::table);
        if (it == restoring.end() || !db.try_find_table(it->table)) {
            as.request_abort();
        }
    }
    for (auto& r : restoring) {
        if (!_is_leader || _as.abort_requested()) {
            break;
        }
        auto [it, added] = _running.try_emplace(r.table);
        if (!added) {
            continue;
        }
        auto holder = _gate.hold();
        // Waited for by _gate. Doesn't fail.
        (void)run(std::move(r), it->second).finally([this, table = it->first, holder = std::move(holder)] {
            _running.erase(table);
            // It may have been stopped because this node stopped to be the
            // leader, and now it is again.
            wake_up();
        });
    }
}

future<> restorer::run(restore r, abort_source& as) {
    // Let the caller finish with _running.
    co_await yield();
    rlogger.info("Restoring {}.{} from {}.{} to the write timestamp {} (table id {})", r.keyspace_name, r.table_name,
            r.source_keyspace_name, r.source_table_name, r.restore_timestamp, r.table);
    if (!r.warnings.empty()) {
        rlogger.warn("The restore of {}.{} has problems: {}", r.keyspace_name, r.table_name, r.warnings);
    }
    std::optional<replayer::progress> progress;
    bool replayed = false;
    // How many times it failed without any progress between them.
    int failures = 0;
    // Of `progress`, after the last failure.
    uint64_t saves = 0;
    db_clock::time_point waiting_since;
    // Usually a failure is short, for example when a node restarts.
    constexpr std::chrono::milliseconds first_delay{100}, max_delay{30'000};
    for (auto delay = first_delay; !as.abort_requested(); delay = std::min(delay * 2, max_delay)) {
        auto result = restore_result::success;
        sstring temporary_error;
        try {
            // A new leader may not have applied yet the last commands of the
            // previous one, which may have made the table ready.
            co_await _group0.group0_server_with_timeouts().read_barrier(&as, service::raft_timeout{});
            if (auto current = co_await find_unended(r); current && current->base_name != r.base_name) {
                // Another leader replaced the base. This can happen after we
                // read `r`, because a command of the previous leader may
                // succeed a little after it stopped being the leader.
                r = std::move(*current);
                progress.reset();
            }
            const auto table = _qp.db().try_find_table(r.table);
            if (!table) {
                result = restore_result::dropped;
            } else if (!replayed && table->views().empty() && is_being_restored(*table->schema())) {
                // Otherwise, another leader already restored the data. It may
                // also have made the table ready, and then users may have
                // written to it.
                if (!progress) {
                    const auto saved = co_await read_progress(_qp, r);
                    progress = saved ? _replayer.resume(r.table, *saved) : replayer::progress{};
                    // The previous leader may have waited for something.
                    progress->waiting = !r.error.empty();
                }
                const auto left = progress->left.size();
                const auto writes = progress->writes;
                try {
                    co_await restore_data(r, *progress, as);
                    replayed = true;
                } catch (...) {
                    if (progress->left.size() != left || progress->writes != writes) {
                        delay = first_delay;
                        failures = 0;
                    }
                    throw;
                }
            }
            if (result == restore_result::success) {
                co_await build_indexes(r, as);
                co_await make_table_ready(r, as);
            }
            if (co_await end(r, result, "", as)) {
                co_return;
            }
        } catch (...) {
            if (as.abort_requested()) {
                break;
            }
            rlogger.warn("Failed to restore {}.{} (table id {}), will try again: {}", r.keyspace_name, r.table_name, r.table, std::current_exception());
            temporary_error = printable_error(std::current_exception());
        }
        if (!temporary_error.empty()) {
            const auto saves_now = progress ? progress->saves : 0;
            if (++failures == 1 || saves_now != saves) {
                waiting_since = db_clock::now();
            }
            saves = saves_now;
            // One failure isn't interesting: usually the next attempt succeeds.
            if (failures >= 2) {
                co_await show_waiting(r, waiting_since, temporary_error, as);
                if (progress) {
                    progress->waiting = true;
                }
            }
        }
        try {
            co_await sleep_abortable(delay, as);
        } catch (const sleep_aborted&) {
        }
    }
    rlogger.info("Stopped restoring {}.{} on this node (table id {})", r.keyspace_name, r.table_name, r.table);
}

// The history of the table that is being restored, and its period that has the
// requested time, or nullopt if this is not kept any more.
static future<std::optional<std::pair<backup_history, backup_period>>> find_source_period(cql3::query_processor& qp, const restore& r) {
    std::optional<std::pair<backup_history, backup_period>> ret;
    // There may have been other tables with this name, even with the same ID.
    for (const auto& history : co_await read_backup_histories(qp, r.source_keyspace_name, r.source_table_name)) {
        for (const auto& p : history.periods) {
            if (history.table == r.source_table && p.first_time() <= r.restore_timestamp) {
                ret.emplace(history, p);
            }
        }
    }
    co_return ret;
}

future<> restorer::restore_data(restore& r, replayer::progress& progress, abort_source& as) {
    co_await utils::get_local_injector().inject("pitr_restore_pause", utils::wait_for_message(std::chrono::minutes(5), &as));
    utils::get_local_injector().inject("pitr_restore_temporary_failure", [] { throw std::runtime_error("injected failure"); });
    // The nodes that replay need to know the table.
    co_await _group0.client().send_group0_read_barrier_to_live_members();
    if (!r.base_name.empty() && !progress.base) {
        co_await load_base(r, progress, as);
    }
    const auto save = [&] { return save_progress(r, progress, as); };
    // If it isn't known any more, it was at least the retention period ago.
    const auto source = co_await find_source_period(_qp, r);
    const auto since = source ? source->second.first_time() : api::min_timestamp;
    co_await _replayer.replay_in_cluster(r.table, r.source_table, since, r.restore_after.value_or(api::missing_timestamp), r.restore_timestamp, progress, save, as);
    // If this node became the leader during the restore, the requests of the
    // previous leader may still be running.
    co_await _replayer.stop_in_cluster(r.table, as);
    check_base_nodes(progress);
    // The previous leader may also have made the table ready just now.
    if (const auto table = _qp.db().try_find_table(r.table); table && is_being_restored(*table->schema())) {
        // The tablets whose repair was requested and didn't end.
        const auto count_left = [&] -> future<size_t> {
            size_t count = 0;
            if (const auto tm = _ss.get_token_metadata_ptr(); tm->tablets().has_tablet_map(r.table)) {
                co_await tm->tablets().get_tablet_map(r.table).for_each_tablet([&] (locator::tablet_id, const locator::tablet_info& info) -> future<> {
                    count += bool(info.repair_task_info.get());
                    co_await coroutine::maybe_yield();
                });
            }
            co_return count;
        };
        auto repair = repair_restored_table(_ss, r.table, make_ready_schema(_qp.db(), table->schema())->tombstone_gc_options().mode(),
                [&] (locator::host_id host) { return !progress.base && _replayer.has_no_data(progress, host); }, progress.repair, save, as);
        co_await show_if_stuck(r, "repair the restored table", count_left, std::move(repair), as);
    }
    check_base_nodes(progress);
}

// Adds warnings to those that the restore already has. Returns false if there is
// nothing to change.
static bool append_warnings(restore& r, const std::set<sstring>& warnings) {
    // Another leader may have already added some of them.
    const auto old_lines = std::views::split(std::string_view(r.warnings), '\n')
            | std::views::transform([] (auto line) { return std::string_view(line); })
            | std::views::filter([] (auto line) { return !line.empty(); }) | std::ranges::to<std::vector<std::string>>();
    auto lines = old_lines;
    for (const auto& w : warnings) {
        if (std::ranges::contains(lines, std::string_view(w))) {
            continue;
        }
        if (lines.size() >= max_warnings) {
            // The log has all of them.
            break;
        }
        lines.push_back(w);
    }
    if (lines.size() == old_lines.size()) {
        return false;
    }
    r.warnings = fmt::to_string(fmt::join(lines, "\n"));
    return true;
}

// The nodes that the cluster waits for. A node that was excluded will not
// return, so nothing waits for it.
static std::vector<locator::host_id> nodes_down(const service::storage_service& ss) {
    std::vector<locator::host_id> ret;
    ss.get_token_metadata_ptr()->get_topology().for_each_node([&] (const locator::node& node) {
        if (node.is_member() && !node.is_excluded() && !ss.gossiper().is_alive(node.host_id())) {
            ret.push_back(node.host_id());
        }
    });
    return ret;
}

future<> restorer::show_if_stuck(const restore& r, std::string_view what, noncopyable_function<future<size_t>()> count_left, future<> step, abort_source& as) {
    // While all the nodes are up it is probably only slow.
    const auto ms = utils::get_local_injector().inject_parameter<int64_t>("pitr_restore_stuck_after_ms");
    const lowres_clock::duration stuck_after = ms ? std::chrono::milliseconds(*ms) : std::chrono::minutes(1);
    const auto stuck_after_if_all_up = stuck_after * 10;
    const auto check_interval = stuck_after / 6;

    bool ended = false;
    condition_variable end;
    bool shown = false;
    auto watch = [&] () -> future<> {
        std::optional<size_t> last_left;
        auto since = lowres_clock::now();
        auto shown_since = db_clock::now();
        while (!ended) {
            try {
                co_await end.when(check_interval);
            } catch (const condition_variable_timed_out&) {
            }
            if (ended) {
                break;
            }
            try {
                if (const auto left = co_await count_left(); left != last_left) {
                    last_left = left;
                    since = lowres_clock::now();
                    shown_since = db_clock::now();
                    if (std::exchange(shown, false)) {
                        co_await set_error(r, "", as);
                    }
                    continue;
                }
                const auto down = nodes_down(_ss);
                if (lowres_clock::now() - since < (down.empty() ? stuck_after_if_all_up : stuck_after)) {
                    continue;
                }
                shown = true;
                co_await show_waiting(r, shown_since, fmt::format("to {}. {}", what, down.empty()
                        ? "All the nodes are up, so it may just be slow"
                        : fmt::format("It may be waiting for the nodes that are down: {}. Then it will continue when they are up, removed from the cluster, or excluded",
                                fmt::join(down, ", "))), as);
            } catch (...) {
                rlogger.debug("Failed to check if the restore of {}.{} is stuck: {}", r.keyspace_name, r.table_name, std::current_exception());
            }
        }
    };
    auto watching = watch();
    auto f = co_await coroutine::as_future(std::move(step));
    ended = true;
    end.signal();
    co_await std::move(watching);
    if (shown) {
        // If the step failed, this isn't what the restore waits for now.
        try {
            co_await set_error(r, "", as);
        } catch (...) {
            rlogger.debug("Failed to clear an error of the restore of {}.{}: {}", r.keyspace_name, r.table_name, std::current_exception());
        }
    }
    f.get();
}

future<> restorer::load_base(restore& r, replayer::progress& progress, abort_source& as) {
    const auto storage = co_await open_storage(_qp);
    loaded_sstables loaded;
    while (!r.base_name.empty()) {
        bad_base bad{.name = r.base_name};
        sstring why;
        // Whether it failed for so long that it is better to continue without
        // some of the data.
        std::optional<bool> no_patience_any_more;
        const auto no_patience = [&] {
            // First called after the failure. The attempt itself may be long.
            if (!no_patience_any_more) {
                const auto now = lowres_clock::now();
                if (!progress.base_fails_since) {
                    progress.base_fails_since = now;
                }
                no_patience_any_more = now - *progress.base_fails_since >= restore_patience();
            }
            return *no_patience_any_more;
        };
        std::optional<base> b;
        try {
            b = co_await read_base(storage, r.source_keyspace_name, r.source_table_name, r.base_name, as);
        } catch (const bad_base_error& e) {
            why = e.what();
        }
        if (b && progress.base_loaded) {
            // By a previous leader, and progress.base_nodes has the nodes since then.
            progress.base = std::move(b->positions);
            co_return;
        }
        const auto table = _qp.db().try_find_table(r.table);
        if (!table) {
            throw std::runtime_error("the restored table was dropped");
        }
        const auto s = table->schema();
        if (b) {
            // Also those that don't have a replica now: a tablet may move to them.
            progress.base_nodes.clear();
            _ss.get_token_metadata_ptr()->get_topology().for_each_node([&] (const locator::node& node) {
                if (node.is_member() && !node.is_excluded()) {
                    progress.base_nodes.insert(node.host_id());
                }
            });
            std::exception_ptr error;
            const auto what = fmt::format("load the snapshot {}", r.base_name);
            // The tablets that don't have yet what they should have.
            const auto count_left = [&] -> future<size_t> {
                const auto& tablets = _ss.get_token_metadata().tablets();
                co_return tablets.has_tablet_map(r.table) ? tablets.get_tablet_map(r.table).transitions().size() : 0;
            };
            try {
                co_await show_if_stuck(r, what, count_left, db::pitr::load_base(_ss, _qp, storage, *b, s, loaded, as), as);
            } catch (...) {
                error = std::current_exception();
            }
            if (!error) {
                co_await utils::get_local_injector().inject("pitr_restore_pause_after_base", utils::wait_for_message(std::chrono::minutes(5), &as));
                progress.base = std::move(b->positions);
                progress.base_loaded = true;
                progress.base_fails_since.reset();
                co_return;
            }
            as.check();
            auto find = [&] () -> future<> {
                bad.sstables = co_await find_bad_sstables(_ss, _qp, storage, *b, s, no_patience(), loaded, as);
            };
            co_await show_if_stuck(r, what, count_left, find(), as);
            if (bad.sstables.empty()) {
                std::rethrow_exception(std::move(error));
            }
            if (no_patience()) {
                // Maybe nothing is wrong with them, and the problem is only very
                // long.
                try {
                    co_await check_key_server(_qp.proxy().get_db(), storage, *b, r.table, bad.sstables);
                } catch (...) {
                    // Looking for damaged sstables is slow, so don't do it again
                    // in each attempt.
                    progress.base_fails_since = lowres_clock::now();
                    throw;
                }
            }
            why = fmt::format("{} of its {} sstables are missing or damaged, for example {} (the error was: {})", bad.sstables.size(), b->sstables.size(),
                    *bad.sstables.begin(), printable_error(error));
        }
        bad.tablets = _ss.get_token_metadata_ptr()->tablets().get_tablet_map(r.table).tablet_count();
        const auto problem = fmt::format("the snapshot {} can't be used, because {}", r.base_name, why);
        if (co_await replace_base(r, progress, storage, bad, problem, !b && no_patience(), as)) {
            continue;
        }
        if (!no_patience()) {
            throw std::runtime_error(fmt::format("{}, and there is no earlier snapshot without this problem. If this isn't solved, the restore will "
                    "continue later without this data", problem));
        }
        // Maybe it failed only now, for example because a node just crashed and
        // we don't know it yet. So check again after a while.
        if (!std::ranges::all_of(bad.sstables, [&] (const auto& id) { return progress.bad_sstables.contains(id); })) {
            progress.bad_sstables = bad.sstables;
            progress.base_fails_since = lowres_clock::now() - restore_patience() * 9 / 10;
            throw std::runtime_error(fmt::format("{}, and there is no earlier snapshot without this problem. If this isn't solved, the restore will "
                    "soon continue without this data", problem));
        }
        // find_bad_sstables() already loaded all the others.
        rlogger.warn("Restoring {}.{} without these sstables of the snapshot {}: {}", r.keyspace_name, r.table_name, r.base_name, fmt::join(bad.sstables, ", "));
        co_await add_warnings(r, {fmt::format("{}, and there is no earlier snapshot without this problem. What these sstables had may be missing "
                "from the restored table", problem)}, as);
        progress.base = std::move(b->positions);
        progress.base_loaded = true;
        progress.base_fails_since.reset();
        co_return;
    }
}

future<bool> restorer::replace_base(restore& r, replayer::progress& progress, const archive_storage& storage, const bad_base& bad, std::string_view problem,
        bool even_partly, abort_source& as) {
    const auto source = co_await find_source_period(_qp, r);
    const auto* period = source ? &source->second : nullptr;
    restore_plan plan{.source_table = r.source_table, .until = r.restore_timestamp};
    if (period) {
        plan.from_base = co_await find_base(storage, source->first, *period, r.restore_timestamp, as, &bad);
    }
    const bool partly = !plan.from_base && !(period && period->starts_empty);
    if (partly && !even_partly) {
        co_return false;
    }
    if (period) {
        check_base_of_plan(plan, *period, false);
    }
    // What was already loaded can stay: it is a part of what the table should
    // have.
    std::set<sstring> warnings(plan.warnings.begin(), plan.warnings.end());
    if (partly) {
        warnings.insert(fmt::format("{}, and there is no earlier snapshot without this problem. What was written before continuous backup was enabled{} "
                "may be missing from the restored table", problem, period ? fmt::format(" at {}", format_time(period->first_time())) : ""));
    } else {
        warnings.insert(fmt::format("{}. Restoring {}{}", problem,
                plan.from_base ? fmt::format("from the snapshot {} instead", plan.from_base->name) : "only from the archived commitlog",
                plan.warnings.empty() ? ", which takes longer but restores the same data" : ""));
    }
    rlogger.warn("The restore of {}.{} has problems: {}", r.keyspace_name, r.table_name, fmt::join(warnings, "\n"));
    while (true) {
        try {
            service::group0_batch mc(co_await _mm.start_group0_operation(std::nullopt, &as));
            auto current = co_await find_unended(r);
            if (!current) {
                throw std::runtime_error("the restore ended");
            }
            current->base_name = plan.from_base ? plan.from_base->name : sstring();
            current->restore_after = plan.after;
            current->error = {};
            append_warnings(*current, warnings);
            co_await add_restore_mutation(_qp, *current, mc);
            co_await add_progress_mutation(_qp, r, std::nullopt, mc);
            co_await commit(std::move(mc), r, "Replace the snapshot used by the restore of", as);
            r = std::move(*current);
            break;
        } catch (const service::group0_concurrent_modification&) {
            rlogger.debug("Concurrent change of group0 while changing the snapshot of the restore of {}.{}, trying again", r.keyspace_name, r.table_name);
        }
    }
    // It was relative to the previous base.
    progress = {};
    co_return true;
}

void restorer::check_base_nodes(replayer::progress& progress) const {
    if (!progress.base) {
        return;
    }
    const auto tm = _ss.get_token_metadata_ptr();
    for (auto host : progress.base_nodes) {
        const auto* node = tm->get_topology().find_node(host);
        if (!node || !node->is_member() || node->is_excluded()) {
            progress.base.reset();
            progress.base_loaded = false;
            throw std::runtime_error(fmt::format("node {} left the cluster before the restored table was repaired, loading the base again", host));
        }
    }
}

future<std::optional<restore>> restorer::find_unended(const restore& r) {
    auto current = co_await find_restore(_qp, r.keyspace_name, r.table_name);
    if (current && (current->table != r.table || current->state != restore::status::restoring)) {
        current.reset();
    }
    co_return current;
}

future<> restorer::commit(service::group0_batch mc, const restore& r, std::string_view what, abort_source& as) {
    auto [muts, guard] = co_await std::move(mc).extract();
    co_await _mm.announce(std::move(muts), std::move(guard), fmt::format("{} {}.{}", what, r.keyspace_name, r.table_name), std::nullopt, &as);
}

future<std::vector<view_ptr>> restorer::add_views(const restore& r, schema_ptr base, service::group0_batch& mc, std::set<sstring>& warnings) {
    const auto indexes = cql_indexes_after_restore(*base);
    const auto views = co_await load_views(_qp.db(), co_await read_views(_qp, r), _qp.db().find_keyspace(base->ks_name()).metadata()->user_types());
    std::vector<view_ptr> ret;
    for (const auto& view : views) {
        // When the restore started, the name was free. Now the data is already
        // restored, so it is better to end the restore than to fail it.
        if (_qp.db().has_schema(view->ks_name(), view->cf_name())) {
            const bool of_index = std::ranges::contains(indexes, view->cf_name(), [] (const index_metadata& i) { return secondary_index::index_table_name(i.name()); });
            warnings.insert(fmt::format("the {} was not created, because during the restore another table or view got the name {}",
                    of_index ? fmt::format("index {}", secondary_index::index_name_from_table_name(view->cf_name())) : fmt::format("view {}", view->cf_name()),
                    view->cf_name()));
            continue;
        }
        schema_builder builder(view);
        builder.with_view_info(base, view->view_info()->include_all_columns(), view->view_info()->where_clause());
        ret.push_back(view_ptr(builder.build()));
    }
    schema_builder builder(base);
    bool has_indexes = false;
    for (const auto& index : indexes) {
        if (std::ranges::contains(ret, secondary_index::index_table_name(index.name()), &schema::cf_name)) {
            builder.with_index(index);
            has_indexes = true;
        }
    }
    if (has_indexes) {
        mc.add_mutations(co_await service::prepare_column_family_update_announcement(_mm.get_storage_proxy(), builder.build(), {}, mc.write_timestamp()));
    }
    co_return ret;
}

future<> restorer::build_indexes(const restore& r, abort_source& as) {
    std::vector<view_ptr> views;
    while (true) {
        try {
            std::set<sstring> warnings;
            service::group0_batch mc(co_await _mm.start_group0_operation(std::nullopt, &as));
            const auto table = _qp.db().try_find_table(r.table);
            auto current = co_await find_unended(r);
            if (!table || !is_being_restored(*table->schema()) || !current) {
                co_return;
            }
            views = table->views();
            if (!views.empty()) {
                // Created by another leader.
                rlogger.info("Continuing to build the indexes of the restored table {}.{} (table id {})", r.keyspace_name, r.table_name, r.table);
                break;
            }
            if (alternator::is_alternator_keyspace(r.keyspace_name)) {
                views = alternator::make_index_views(table->schema(), indexes_after_restore(*table->schema()), _qp.db().features());
            } else {
                views = co_await add_views(r, table->schema(), mc, warnings);
            }
            if (append_warnings(*current, warnings)) {
                co_await add_restore_mutation(_qp, *current, mc);
            } else if (views.empty()) {
                break;
            }
            for (const auto& view : views) {
                mc.add_mutations(co_await service::prepare_new_view_announcement(_mm.get_storage_proxy(), view, mc.write_timestamp()));
            }
            co_await commit(std::move(mc), r, "Create the indexes of the restored table", as);
            rlogger.info("Building {} indexes of the restored table {}.{} (table id {})", views.size(), r.keyspace_name, r.table_name, r.table);
            break;
        } catch (const service::group0_concurrent_modification&) {
            rlogger.debug("Concurrent change of group0 while creating the indexes of {}.{}, trying again", r.keyspace_name, r.table_name);
        }
    }
    co_await set_error(r, "", as);
    // The pieces of work that are left. The coordinator gives them to the nodes.
    const auto count_left = [&] -> future<size_t> {
        size_t count = views.size();
        const auto& tasks = _qp.proxy().view_building_state_machine().building_state.tasks_state;
        if (const auto it = tasks.find(r.table); it != tasks.end()) {
            for (const auto& [replica, replica_tasks] : it->second) {
                for (const auto& [view, view_tasks] : replica_tasks.view_tasks) {
                    count += view_tasks.size();
                }
            }
        }
        co_return count;
    };
    co_await show_if_stuck(r, "build the indexes and the materialized views", count_left, wait_for_views(views, as), as);
}

future<> restorer::wait_for_views(std::vector<view_ptr>& views, abort_source& as) {
    // Checking is cheap, because this node has the status of all the nodes.
    for (auto delay = std::chrono::milliseconds(10); ; delay = std::min(delay * 3 / 2, std::chrono::milliseconds(1000))) {
        // The restore is aborted if the table is dropped.
        as.check();
        // Forget the views that all the nodes finished building.
        while (!views.empty()) {
            const auto& view = views.back();
            const auto statuses = co_await _qp.proxy().system_keyspace().get_view_build_status({view->ks_name(), view->cf_name()});
            const auto hosts = _qp.proxy().get_token_metadata_ptr()->get_topology().get_all_host_ids();
            const bool built = std::ranges::all_of(hosts, [&] (locator::host_id host) {
                const auto status = statuses.find(host);
                return status != statuses.end() && status->second == db::view::build_status::SUCCESS;
            });
            if (!built) {
                break;
            }
            views.pop_back();
        }
        if (views.empty()) {
            co_return;
        }
        co_await sleep_abortable(delay, as);
    }
}

future<> restorer::update_schema(const restore& r, std::string_view what, noncopyable_function<schema_ptr(const schema_ptr&)> make_schema,
        abort_source& as) {
    while (true) {
        try {
            service::group0_batch mc(co_await _mm.start_group0_operation(std::nullopt, &as));
            const auto table = _qp.db().try_find_table(r.table);
            if (!table || !is_being_restored(*table->schema()) || !co_await find_unended(r)) {
                co_return;
            }
            mc.add_mutations(co_await service::prepare_column_family_update_announcement(_mm.get_storage_proxy(),
                    make_schema(table->schema()), {}, mc.write_timestamp()));
            co_await commit(std::move(mc), r, what, as);
            co_return;
        } catch (const service::group0_concurrent_modification&) {
            rlogger.debug("Concurrent change of group0 while changing the schema of the restored table {}.{}, trying again", r.keyspace_name, r.table_name);
        }
    }
}

future<> restorer::add_warnings(const restore& r, const std::set<sstring>& warnings, abort_source& as) {
    while (true) {
        try {
            service::group0_batch mc(co_await _mm.start_group0_operation(std::nullopt, &as));
            auto current = co_await find_unended(r);
            if (!current) {
                co_return;
            }
            if (!append_warnings(*current, warnings)) {
                co_return;
            }
            co_await add_restore_mutation(_qp, *current, mc);
            co_await commit(std::move(mc), r, "Add warnings to the restore of", as);
            co_return;
        } catch (const service::group0_concurrent_modification&) {
            rlogger.debug("Concurrent change of group0 while adding warnings to the restore of {}.{}, trying again", r.keyspace_name, r.table_name);
        }
    }
}

static sstring waiting_text(db_clock::time_point since, std::string_view error) {
    return fmt::format("Waiting since {:%Y-%m-%dT%H:%M:%SZ}, still trying: {}", fmt::gmtime(db_clock::to_time_t(since)), error);
}

future<> restorer::save_progress(const restore& r, replayer::progress& progress, abort_source& as) {
    // If this fails, replay_in_cluster() will save it the next time.
    progress.changed = true;
    while (true) {
        try {
            service::group0_batch mc(co_await _mm.start_group0_operation(std::nullopt, &as));
            auto current = co_await find_unended(r);
            if (!current) {
                co_return;
            }
            if (current->base_name != r.base_name) {
                // By another leader. This progress is relative to the old base,
                // so run() will begin again.
                throw std::runtime_error("the restore now uses another snapshot");
            }
            const auto error = progress.key_problem.empty() ? sstring() : waiting_text(progress.key_problem_since, progress.key_problem);
            const bool waited = std::exchange(current->error, error) != error;
            if (append_warnings(*current, progress.warnings) || waited) {
                co_await add_restore_mutation(_qp, *current, mc);
            }
            co_await add_progress_mutation(_qp, r, _replayer.save(r.table, progress), mc);
            co_await commit(std::move(mc), r, "Save the progress of the restore of", as);
            progress.changed = false;
            progress.waiting = false;
            ++progress.saves;
            co_return;
        } catch (const service::group0_concurrent_modification&) {
            rlogger.debug("Concurrent change of group0 while saving the progress of the restore of {}.{}, trying again", r.keyspace_name, r.table_name);
        }
    }
}

future<> restorer::set_error(const restore& r, sstring error, abort_source& as) {
    while (true) {
        // Usually there is nothing to change, and then no need for group0.
        if (const auto current = co_await find_unended(r); !current || current->error == error) {
            co_return;
        }
        try {
            service::group0_batch mc(co_await _mm.start_group0_operation(std::nullopt, &as));
            auto current = co_await find_unended(r);
            if (!current) {
                co_return;
            }
            current->error = error;
            co_await add_restore_mutation(_qp, *current, mc);
            co_await commit(std::move(mc), r, error.empty() ? "Clear the error of the restore of" : "Show why there is no progress in the restore of", as);
            co_return;
        } catch (const service::group0_concurrent_modification&) {
            rlogger.debug("Concurrent change of group0 while changing the error of the restore of {}.{}, trying again", r.keyspace_name, r.table_name);
        }
    }
}

future<> restorer::show_waiting(const restore& r, db_clock::time_point since, std::string_view error, abort_source& as) {
    try {
        co_await set_error(r, waiting_text(since, error), as);
    } catch (...) {
        // It is also in the log.
        rlogger.debug("Failed to show an error of the restore of {}.{}: {}", r.keyspace_name, r.table_name, std::current_exception());
    }
}

future<> restorer::make_table_ready(const restore& r, abort_source& as) {
    std::set<sstring> warnings;
    co_await update_schema(r, "Make ready the restored table", [&] (const schema_ptr& s) {
        warnings.clear();
        return make_ready_schema(_qp.db(), s, &warnings);
    }, as);
    if (!warnings.empty()) {
        co_await add_warnings(r, warnings, as);
    }
    co_await utils::get_local_injector().inject("pitr_restore_pause_when_ready", utils::wait_for_message(std::chrono::minutes(5), &as));
    // A user who sees that the restore is done can use the table immediately,
    // on any node.
    co_await _group0.client().send_group0_read_barrier_to_live_members();
}

future<bool> restorer::end(const restore& r, restore_result result, sstring error, abort_source& as) {
    while (true) {
        try {
            service::group0_batch mc(co_await _mm.start_group0_operation(std::nullopt, &as));
            auto current = co_await find_unended(r);
            if (!current) {
                co_return true;
            }
            const auto table = _qp.db().try_find_table(r.table);
            if (table && result == restore_result::dropped) {
                // The caller saw the state in the middle of applying the
                // command that created the table.
                co_return false;
            }
            if (table && result != restore_result::success && !is_being_restored(*table->schema())) {
                // Too late: the table is ready, and users may have written to
                // it. The leader will soon end the restore successfully.
                co_return true;
            }
            if (!table) {
                result = restore_result::dropped;
                error = "the table was dropped";
            }
            const bool success = result == restore_result::success;
            current->state = success ? restore::status::done : restore::status::aborted;
            current->error = error;
            current->end_time = db_clock::now();
            if (table && !success) {
                if (alternator::is_alternator_keyspace(r.keyspace_name)) {
                    co_await alternator::drop_table(_mm.get_storage_proxy(), _auth, *table, mc);
                } else {
                    // It may already have its materialized views.
                    mc.add_mutations(co_await service::prepare_column_family_drop_announcement(_mm.get_storage_proxy(),
                            r.keyspace_name, r.table_name, mc.write_timestamp(), service::drop_views::yes));
                    co_await auth::revoke_all(_auth, auth::make_data_resource(r.keyspace_name, r.table_name), mc);
                }
            }
            co_await add_restore_mutation(_qp, *current, mc);
            co_await add_views_mutation(_qp, *current, {}, mc);
            co_await add_progress_mutation(_qp, *current, std::nullopt, mc);
            co_await commit(std::move(mc), r, "End the restore of", as);
            if (success) {
                rlogger.info("Restored {}.{} (table id {})", r.keyspace_name, r.table_name, r.table);
            } else {
                rlogger.info("Aborted the restore of {}.{} (table id {}): {}", r.keyspace_name, r.table_name, r.table, error);
            }
            co_return true;
        } catch (const service::group0_concurrent_modification&) {
            rlogger.debug("Concurrent change of group0 while ending the restore of {}.{}, trying again", r.keyspace_name, r.table_name);
        }
    }
}

[[noreturn]] static void throw_as_cql_error(const alternator::api_error& e) {
    if (e._http_code == http::reply::status_type::bad_request) {
        throw exceptions::invalid_request_exception(e._msg);
    }
    throw e;
}

future<restore> restorer::start(sstring source_keyspace_name, sstring source_table_name, sstring keyspace_name, sstring table_name,
        std::optional<api::timestamp_type> restore_timestamp, std::optional<sstring> base_name) {
    auto holder = _gate.hold();
    const bool is_alternator = alternator::is_alternator_keyspace(keyspace_name);
    if (is_alternator != alternator::is_alternator_keyspace(source_keyspace_name)) {
        throw cannot_restore("an Alternator table can only be restored into another Alternator table, and a CQL table into another CQL table");
    }
    if (is_alternator) {
        for (const auto& [ks, table] : {std::tie(keyspace_name, table_name), std::tie(source_keyspace_name, source_table_name)}) {
            if (ks != sstring(alternator::executor::KEYSPACE_NAME_PREFIX) + table) {
                throw cannot_restore(fmt::format("{}.{} is not a name of an Alternator table: the keyspace should be {}{}",
                        ks, table, alternator::executor::KEYSPACE_NAME_PREFIX, table));
            }
        }
        try {
            alternator::validate_table_name(table_name);
        } catch (const alternator::api_error& e) {
            throw exceptions::invalid_request_exception(e._msg);
        }
    } else {
        cql3::statements::validate_new_table_name(table_name);
    }
    std::optional<restore_plan> plan;
    for (auto retries = _mm.get_concurrent_ddl_retries(); ; --retries) {
        restore r;
        service::group0_batch mc(co_await _mm.start_group0_operation(std::nullopt, &_as));
        bool plan_needed = false;
        try {
            if (is_alternator) {
                auto started = co_await alternator::start_restore(_mm.get_storage_proxy(), _ss.gossiper(), _qp, std::string(source_table_name),
                        std::string(table_name), plan, rjson::empty_object(), mc);
                r = std::move(started.restore);
            } else {
                r = co_await start_restore(_qp, source_keyspace_name, source_table_name, keyspace_name, table_name, plan, mc);
            }
        } catch (const restore_plan_needed&) {
            if (!retries) {
                throw;
            }
            plan_needed = true;
        } catch (const alternator::api_error& e) {
            throw_as_cql_error(e);
        }
        if (plan_needed) {
            { auto release = std::move(mc); }
            try {
                plan = is_alternator
                        ? co_await alternator::plan_restore(_mm.get_storage_proxy(), _qp, std::string(source_table_name), restore_timestamp, _as, base_name)
                        : co_await plan_restore(_qp, source_keyspace_name, source_table_name, restore_timestamp, _as, base_name);
            } catch (const alternator::api_error& e) {
                throw_as_cql_error(e);
            }
            continue;
        }
        try {
            co_await commit(std::move(mc), r, "Start to restore", _as);
        } catch (const service::group0_concurrent_modification&) {
            if (!retries) {
                throw;
            }
            rlogger.debug("Concurrent change of group0 while starting to restore {}.{}, trying again", keyspace_name, table_name);
            continue;
        }
        // Now the caller can follow the restore on any node.
        co_await _group0.client().send_group0_read_barrier_to_live_members();
        co_return r;
    }
}

future<std::optional<restore>> restorer::find(table_id table) {
    auto holder = _gate.hold();
    std::optional<restore> found;
    co_await for_each_restore(_qp, [&] (restore r) {
        if (r.table == table) {
            found = std::move(r);
        }
    });
    co_return found;
}

future<std::vector<restore>> restorer::list() {
    auto holder = _gate.hold();
    std::vector<restore> restores;
    co_await for_each_restore(_qp, [&] (restore r) {
        restores.push_back(std::move(r));
    });
    co_return restores;
}

future<> restorer::wait(table_id table, abort_source& as) {
    auto holder = _gate.hold();
    auto sub = as.subscribe([this] () noexcept { _changed.broadcast(); });
    while (true) {
        as.check();
        const auto r = co_await find(table);
        if (!r || r->state != restore::status::restoring) {
            co_return;
        }
        try {
            // The end of a restore usually changes the schema, which wakes us
            // up. Not if the user dropped the table before.
            co_await _changed.when(std::chrono::seconds(1));
        } catch (const condition_variable_timed_out&) {
        }
    }
}

future<> restorer::abort(table_id table) {
    auto holder = _gate.hold();
    if (auto r = co_await find(table)) {
        co_await end(*r, restore_result::aborted, "aborted by the user", _as);
    }
}

}
