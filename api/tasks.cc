/*
 * Copyright (C) 2022-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <atomic>
#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/exception.hh>
#include <fmt/ranges.h>

#include "api/api.hh"
#include "api/data_dictionary.hh"
#include "api/storage_service.hh"
#include "api/scrub_status.hh"
#include "api/api-doc/tasks.json.hh"
#include "api/api-doc/storage_service.json.hh"
#include "compaction/compaction_manager.hh"
#include "compaction/task_manager_module.hh"
#include "tasks/task_manager.hh"
#include "replica/database.hh"
#include "service/storage_service.hh"

using namespace seastar::httpd;

extern logging::logger apilog;

namespace api {

namespace t = httpd::tasks_json;
namespace ss = httpd::storage_service_json;
using namespace json;

using ks_cf_func = std::function<future<json::json_return_type>(http_context&, std::unique_ptr<http::request>, sstring, std::vector<table_info>)>;

static auto wrap_ks_cf(http_context &ctx, ks_cf_func f) {
    return [&ctx, f = std::move(f)](std::unique_ptr<http::request> req) {
        auto [keyspace, table_infos] = parse_table_infos(ctx, *req);
        return f(ctx, std::move(req), std::move(keyspace), std::move(table_infos));
    };
}

static future<tasks::task_manager::task_ptr> force_keyspace_compaction(http_context& ctx, sharded<replica::database>& db, std::unique_ptr<http::request> req) {
    auto [ keyspace, table_infos ] = parse_table_infos(ctx, *req, "cf");
    auto flush = get_query_param<bool>(*req, "flush_memtables", true);
    auto consider_only_existing_data = get_query_param<bool>(*req, "consider_only_existing_data");
    apilog.info("force_keyspace_compaction: keyspace={} tables={}, flush={} consider_only_existing_data={}", keyspace, table_infos, flush, consider_only_existing_data);

    auto& compaction_module = db.local().get_compaction_manager().get_task_manager_module();
    std::optional<compaction::flush_mode> fmopt;
    if (!flush && !consider_only_existing_data) {
        fmopt = compaction::flush_mode::skip;
    }
    return compaction_module.start_major_keyspace_compaction(db, std::move(keyspace), table_infos, fmopt, consider_only_existing_data);
}

// Without any of the include_outdated_* parameters, the legacy
// exclude_current_version parameter selects between rewriting all sstables
// and rewriting the ones on an older sstable version. It cannot be combined
// with the include_outdated_* parameters.
static compaction::sstable_upgrade_filter parse_sstable_upgrade_filter(const http::request& req) {
    const auto exclude_current_version = try_get_query_param<bool>(req, "exclude_current_version");
    const auto outdated_sstable_version = try_get_query_param<bool>(req, "include_outdated_sstable_version");
    const auto outdated_schema_version = try_get_query_param<bool>(req, "include_outdated_schema_version");
    const auto outdated_features = try_get_query_param<bool>(req, "include_outdated_features");

    if (!outdated_sstable_version && !outdated_schema_version && !outdated_features) {
        const bool legacy_outdated_sstable_version = exclude_current_version.value_or(false);
        return {.all = !legacy_outdated_sstable_version, .outdated_sstable_version = legacy_outdated_sstable_version};
    }
    if (exclude_current_version) {
        throw httpd::bad_param_exception("exclude_current_version cannot be combined with the include_outdated_* parameters");
    }
    return {
        .outdated_sstable_version = outdated_sstable_version.value_or(false),
        .outdated_schema_version = outdated_schema_version.value_or(false),
        .outdated_features = outdated_features.value_or(false),
    };
}

static future<tasks::task_manager::task_ptr> upgrade_sstables(sharded<replica::database>& db, std::unique_ptr<http::request> req, sstring keyspace, std::vector<table_info> table_infos) {
    const auto filter = parse_sstable_upgrade_filter(*req);

    apilog.info("upgrade_sstables: keyspace={} tables={} all={} outdated_sstable_version={} outdated_schema_version={} outdated_features={}",
            keyspace, table_infos, filter.all, filter.outdated_sstable_version, filter.outdated_schema_version, filter.outdated_features);

    auto& compaction_module = db.local().get_compaction_manager().get_task_manager_module();
    return compaction_module.start_upgrade_sstables_keyspace_compaction(db, std::move(keyspace), std::move(table_infos), filter);
}

static future<tasks::task_manager::task_ptr> force_keyspace_cleanup(http_context& ctx, sharded<replica::database>& db, std::unique_ptr<http::request> req) {
    auto [keyspace, table_infos] = parse_table_infos(ctx, *req);
    auto& ks = db.local().find_keyspace(keyspace);
    const auto& rs = ks.get_replication_strategy();
    if (rs.is_local() || !rs.is_vnode_based()) {
        auto reason = rs.is_local() ? "require" : "support";
        apilog.info("Keyspace {} does not {} cleanup", keyspace, reason);
        co_return nullptr;
    }
    apilog.info("force_keyspace_cleanup: keyspace={} tables={}", keyspace, table_infos);
    const auto my_id = db.local().get_token_metadata().get_my_id();
    if (!db.local().vnodes_cleanup_allowed() || ks.get_static_effective_replication_map()->has_pending_ranges(my_id)) {
        auto msg = "Can not perform cleanup operation when topology changes";
        apilog.warn("force_keyspace_cleanup: keyspace={} tables={}: {}", keyspace, table_infos, msg);
        co_await coroutine::return_exception(std::runtime_error(msg));
    }

    auto& compaction_module = db.local().get_compaction_manager().get_task_manager_module();
    co_return co_await compaction_module.start_cleanup_keyspace_compaction(db, std::move(keyspace), table_infos, compaction::flush_mode::all_tables, tasks::is_user_task::yes);
}

// The name of the snapshot that scrub takes before it starts, with the time in
// milliseconds. Two scrubs of a table that start in the same millisecond must
// not get the same name, because the snapshot of the second would fail with
// "snapshot already exists". So if the clock hasn't advanced since the
// previous scrub, use the previous scrub's time plus one millisecond. The
// requests of the REST API can be handled on any shard, so the previous time
// is kept in an atomic variable shared by all shards.
static sstring pre_scrub_snapshot_tag() {
    static std::atomic<int64_t> previous{0};
    const int64_t now = db_clock::now().time_since_epoch().count();
    int64_t prev = previous.load(std::memory_order_relaxed);
    int64_t t;
    do {
        t = std::max(now, prev + 1);
    } while (!previous.compare_exchange_weak(prev, t, std::memory_order_relaxed));
    return fmt::format("pre-scrub-{:d}", t);
}

static scrub_info parse_scrub_options(const http_context& ctx, std::unique_ptr<http::request> req) {
    scrub_info info;
    auto [ keyspace, table_infos ] = parse_table_infos(ctx, *req, "cf");
    info.keyspace = std::move(keyspace);
    info.column_families = table_infos | std::views::transform(&table_info::name) | std::ranges::to<std::vector>();
    auto scrub_mode_str = req->get_query_param("scrub_mode");
    auto scrub_mode = compaction::compaction_type_options::scrub::mode::validate;

    if (scrub_mode_str.empty()) {
        const auto skip_corrupted = get_query_param<bool>(*req, "skip_corrupted");

        if (skip_corrupted) {
            scrub_mode = compaction::compaction_type_options::scrub::mode::skip;
        }
    } else {
        if (scrub_mode_str == "ABORT") {
            scrub_mode = compaction::compaction_type_options::scrub::mode::abort;
        } else if (scrub_mode_str == "SKIP") {
            scrub_mode = compaction::compaction_type_options::scrub::mode::skip;
        } else if (scrub_mode_str == "SEGREGATE") {
            scrub_mode = compaction::compaction_type_options::scrub::mode::segregate;
        } else if (scrub_mode_str == "VALIDATE") {
            scrub_mode = compaction::compaction_type_options::scrub::mode::validate;
        } else {
            throw httpd::bad_param_exception(fmt::format("Unknown argument for 'scrub_mode' parameter: {}", scrub_mode_str));
        }
    }

    if (!get_query_param<bool>(*req, "disable_snapshot") && !info.column_families.empty()) {
        info.snapshot_tag = pre_scrub_snapshot_tag();
    }

    info.opts = {
        .operation_mode = scrub_mode,
    };
    const sstring quarantine_mode_str = get_query_param<sstring>(*req, "quarantine_mode", "INCLUDE");
    if (quarantine_mode_str == "INCLUDE") {
        info.opts.quarantine_operation_mode = compaction::compaction_type_options::scrub::quarantine_mode::include;
    } else if (quarantine_mode_str == "EXCLUDE") {
        info.opts.quarantine_operation_mode = compaction::compaction_type_options::scrub::quarantine_mode::exclude;
    } else if (quarantine_mode_str == "ONLY") {
        info.opts.quarantine_operation_mode = compaction::compaction_type_options::scrub::quarantine_mode::only;
    } else {
        throw httpd::bad_param_exception(fmt::format("Unknown argument for 'quarantine_mode' parameter: {}", quarantine_mode_str));
    }

    if (get_query_param<bool>(*req, "drop_unfixable_sstables")) {
        if(scrub_mode != compaction::compaction_type_options::scrub::mode::segregate) {
            throw httpd::bad_param_exception("The 'drop_unfixable_sstables' parameter is only valid when 'scrub_mode' is 'SEGREGATE'");
        }
        info.opts.drop_unfixable = compaction::compaction_type_options::scrub::drop_unfixable_sstables::yes;
    }

    if (req->get_query_param("quarantine_invalid_sstables") != "") {
        if (scrub_mode != compaction::compaction_type_options::scrub::mode::validate) {
            throw httpd::bad_param_exception("The 'quarantine_invalid_sstables' parameter is only valid when 'scrub_mode' is 'VALIDATE'");
        }
        info.opts.quarantine_sstables = compaction::compaction_type_options::scrub::quarantine_invalid_sstables(get_query_param<bool>(*req, "quarantine_invalid_sstables", true));
    }

    return info;
}

void set_tasks_compaction_module(http_context& ctx, routes& r, sharded<replica::database>& db, sharded<db::snapshot_ctl>& snap_ctl) {
    t::force_keyspace_compaction_async.set(r, [&ctx, &db](std::unique_ptr<http::request> req) -> future<json::json_return_type> {
        auto task = co_await force_keyspace_compaction(ctx, db, std::move(req));
        co_return json::json_return_type(task->get_status().id.to_sstring());
    });

    ss::force_keyspace_compaction.set(r, [&ctx, &db](std::unique_ptr<http::request> req) -> future<json::json_return_type> {
        auto task = co_await force_keyspace_compaction(ctx, db, std::move(req));
        co_await task->done();
        co_return json_void();
    });

    t::perform_keyspace_offstrategy_compaction_async.set(r, wrap_ks_cf(ctx, [&db] (http_context& ctx, std::unique_ptr<http::request> req, sstring keyspace, std::vector<table_info> table_infos) -> future<json::json_return_type> {
        apilog.info("perform_keyspace_offstrategy_compaction: keyspace={} tables={}", keyspace, table_infos);
        auto& compaction_module = db.local().get_compaction_manager().get_task_manager_module();
        auto task = co_await compaction_module.start_offstrategy_keyspace_compaction(db, std::move(keyspace), std::move(table_infos), nullptr);

        co_return json::json_return_type(task->get_status().id.to_sstring());
    }));

    ss::perform_keyspace_offstrategy_compaction.set(r, wrap_ks_cf(ctx, [&db] (http_context& ctx, std::unique_ptr<http::request> req, sstring keyspace, std::vector<table_info> table_infos) -> future<json::json_return_type> {
        apilog.info("perform_keyspace_offstrategy_compaction: keyspace={} tables={}", keyspace, table_infos);
        bool res = false;
        auto& compaction_module = db.local().get_compaction_manager().get_task_manager_module();
        auto task = co_await compaction_module.start_offstrategy_keyspace_compaction(db, std::move(keyspace), std::move(table_infos), &res);
        co_await task->done();
        co_return json::json_return_type(res);
    }));

    t::upgrade_sstables_async.set(r, wrap_ks_cf(ctx, [&db] (http_context& ctx, std::unique_ptr<http::request> req, sstring keyspace, std::vector<table_info> table_infos) -> future<json::json_return_type> {
        auto task = co_await upgrade_sstables(db, std::move(req), std::move(keyspace), std::move(table_infos));
        co_return json::json_return_type(task->get_status().id.to_sstring());
    }));

    ss::upgrade_sstables.set(r, wrap_ks_cf(ctx, [&db] (http_context& ctx, std::unique_ptr<http::request> req, sstring keyspace, std::vector<table_info> table_infos) -> future<json::json_return_type> {
        auto task = co_await upgrade_sstables(db, std::move(req), std::move(keyspace), std::move(table_infos));
        co_await task->done();
        co_return json::json_return_type(0);
    }));

    t::scrub_async.set(r, [&ctx, &db, &snap_ctl] (std::unique_ptr<http::request> req) -> future<json::json_return_type> {
        auto info = parse_scrub_options(ctx, std::move(req));

        if (!info.snapshot_tag.empty()) {
            db::snapshot_options opts = {.skip_flush = false};
            co_await snap_ctl.local().take_column_family_snapshot(info.keyspace, info.column_families, info.snapshot_tag, opts);
        }

        auto& compaction_module = db.local().get_compaction_manager().get_task_manager_module();
        auto task = co_await compaction_module.start_scrub_sstables_keyspace_compaction(db, std::move(info.keyspace), std::move(info.column_families), info.opts, nullptr);

        co_return json::json_return_type(task->get_status().id.to_sstring());
    });

    ss::scrub.set(r, [&ctx, &db, &snap_ctl] (std::unique_ptr<http::request> req) -> future<json::json_return_type> {
        auto info = parse_scrub_options(ctx, std::move(req));

        if (!info.snapshot_tag.empty()) {
            db::snapshot_options opts = {.skip_flush = false};
            co_await snap_ctl.local().take_column_family_snapshot(info.keyspace, info.column_families, info.snapshot_tag, opts);
        }

        compaction::compaction_stats stats;
        auto& compaction_module = db.local().get_compaction_manager().get_task_manager_module();
        auto task = co_await compaction_module.start_scrub_sstables_keyspace_compaction(db, info.keyspace, info.column_families, info.opts, &stats);
        try {
            co_await task->done();
            if (stats.validation_errors) {
                co_return json::json_return_type(static_cast<int>(scrub_status::validation_errors));
            }
        } catch (const compaction::compaction_aborted_exception&) {
            co_return json::json_return_type(static_cast<int>(scrub_status::aborted));
        } catch (...) {
            apilog.error("scrub keyspace={} tables={} failed: {:t}", info.keyspace, info.column_families, std::current_exception());
            throw;
        }

        co_return json::json_return_type(static_cast<int>(scrub_status::successful));
    });

    t::force_keyspace_cleanup_async.set(r, [&ctx, &db](std::unique_ptr<http::request> req) -> future<json::json_return_type> {
        tasks::task_id id = tasks::task_id::create_null_id();
        auto task = co_await force_keyspace_cleanup(ctx, db, std::move(req));
        if (task) {
            id = task->get_status().id;
        }
        co_return json::json_return_type(id.to_sstring());
    });
    ss::force_keyspace_cleanup.set(r, [&ctx, &db](std::unique_ptr<http::request> req) -> future<json::json_return_type> {
        auto task = co_await force_keyspace_cleanup(ctx, db, std::move(req));
        if (task) {
            co_await task->done();
        }
        co_return json::json_return_type(0);
    });

    ss::force_compaction.set(r, [&db] (std::unique_ptr<http::request> req) -> future<json::json_return_type> {
        auto flush = get_query_param<bool>(*req, "flush_memtables", true);
        auto consider_only_existing_data = get_query_param<bool>(*req, "consider_only_existing_data");
        apilog.info("force_compaction: flush={} consider_only_existing_data={}", flush, consider_only_existing_data);

        auto& compaction_module = db.local().get_compaction_manager().get_task_manager_module();
        std::optional<compaction::flush_mode> fmopt;
        if (!flush && !consider_only_existing_data) {
            fmopt = compaction::flush_mode::skip;
        }
        auto task = co_await compaction_module.start_global_major_compaction(db, fmopt, consider_only_existing_data);
        co_await task->done();
        co_return json_void();
    });
}

void unset_tasks_compaction_module(http_context& ctx, httpd::routes& r) {
    t::force_keyspace_compaction_async.unset(r);
    ss::force_keyspace_compaction.unset(r);
    t::perform_keyspace_offstrategy_compaction_async.unset(r);
    ss::perform_keyspace_offstrategy_compaction.unset(r);
    t::upgrade_sstables_async.unset(r);
    ss::upgrade_sstables.unset(r);
    t::scrub_async.unset(r);
    ss::scrub.unset(r);
    t::force_keyspace_cleanup_async.unset(r);
    ss::force_keyspace_cleanup.unset(r);
    ss::force_compaction.unset(r);
}

}
