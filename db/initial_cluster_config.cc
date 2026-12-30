/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/initial_cluster_config.hh"

#include <algorithm>
#include <ranges>
#include <stdexcept>

#include <seastar/core/coroutine.hh>
#include <seastar/util/file.hh>

#include "cql3/dialect.hh"
#include "cql3/util.hh"
#include "cql3/query_processor.hh"
#include "cql3/statements/alter_cluster_config_statement.hh"
#include "cql3/statements/raw/parsed_statement.hh"
#include "db/cluster_config_registry.hh"
#include "db/config.hh"
#include "db/system_keyspace.hh"
#include "utils/log.hh"
#include "exceptions/exceptions.hh"
#include "service/client_state.hh"
#include "service/query_state.hh"

namespace db {

static logging::logger initial_config_logger("initial_cluster_config");

namespace {

using statement = initial_cluster_config::statement;
using statement_scope = statement::scope;

// The statement's target in CQL spelling. Names are quoted where CQL needs it, so two
// different targets never render the same.
sstring target(const statement& st) {
    switch (st.get_scope()) {
    case statement_scope::cluster:
        return "CLUSTER";
    case statement_scope::datacenter:
        return format("DATACENTER {}", cql3::util::maybe_quote(*st.dc_name()));
    case statement_scope::rack:
        return format("RACK {} {}", cql3::util::maybe_quote(*st.dc_name()), cql3::util::maybe_quote(*st.rack_name()));
    case statement_scope::node:
        return "NODE";
    }
    __builtin_unreachable();
}

[[noreturn]] void reject(std::string_view reason) {
    throw std::invalid_argument(fmt::format("Invalid initial cluster config: {}", reason));
}

void validate(const statement& st) {
    if (st.get_scope() == statement_scope::node) {
        reject("ALTER NODE is not accepted, a new cluster has no host ids to refer to");
    }
    if (!st.value()) {
        reject(format("option '{}' is set to null, there is nothing to remove in a new cluster", st.config_name()));
    }
    try {
        statement::validate_option(st.get_scope(), st.config_name(), st.value());
    } catch (const exceptions::invalid_request_exception& e) {
        reject(e.what());
    }
}

}

initial_cluster_config::initial_cluster_config() = default;
initial_cluster_config::initial_cluster_config(initial_cluster_config&&) noexcept = default;
initial_cluster_config& initial_cluster_config::operator=(initial_cluster_config&&) noexcept = default;
initial_cluster_config::~initial_cluster_config() = default;

initial_cluster_config initial_cluster_config::parse(std::string_view text) {
    initial_cluster_config result;
    std::vector<std::unique_ptr<cql3::statements::raw::parsed_statement>> parsed;
    try {
        // Text with no statement, only comments for example, is an empty config.
        // The text is written by a user, so the limits of the default dialect apply.
        parsed = cql3::query_processor::parse_statements(text, cql3::dialect{}, cql3::query_processor::allow_empty::yes);
    } catch (const exceptions::cassandra_exception& e) {
        reject(e.what());
    }
    for (auto& raw : parsed) {
        auto* alter = dynamic_cast<statement*>(raw.get());
        if (!alter) {
            reject("only ALTER CLUSTER, ALTER DATACENTER and ALTER RACK statements are accepted");
        }
        raw.release();
        std::unique_ptr<statement> st(alter);
        validate(*st);
        result.add(std::move(st));
    }
    return result;
}

void initial_cluster_config::add(std::unique_ptr<statement> st) {
    // All statements are written with one timestamp, so two values for the same option
    // at the same target would not have a defined winner.
    const auto same_setting = [&] (const std::unique_ptr<statement>& other) {
        return other->get_scope() == st->get_scope() && other->dc_name() == st->dc_name()
                && other->rack_name() == st->rack_name() && other->config_name() == st->config_name();
    };
    if (std::ranges::any_of(_statements, same_setting)) {
        reject(format("option '{}' is set more than once at {} scope", st->config_name(), target(*st)));
    }
    _statements.push_back(std::move(st));
}

bool initial_cluster_config::is_set(const db::config& cfg) {
    return !cfg.initial_cluster_config_file().empty();
}

future<initial_cluster_config> initial_cluster_config::load(const db::config& cfg) {
    const auto& path = cfg.initial_cluster_config_file();
    if (path.empty()) {
        co_return initial_cluster_config();
    }
    sstring text;
    try {
        text = co_await seastar::util::read_entire_file_contiguous(std::filesystem::path(path));
    } catch (...) {
        reject(fmt::format("cannot read '{}': {}", path, std::current_exception()));
    }
    co_return parse(text);
}

future<utils::chunked_vector<mutation>> initial_cluster_config::make_mutations(cql3::query_processor& qp, api::timestamp_type timestamp) const {
    service::query_state state(service::client_state::for_internal_calls(), empty_service_permit());
    utils::chunked_vector<mutation> result;
    for (const auto& st : _statements) {
        auto mutations = co_await st->make_mutations(qp, state, timestamp);
        std::move(mutations.begin(), mutations.end(), std::back_inserter(result));
    }
    co_return result;
}

sstring initial_cluster_config::fingerprint() const {
    auto lines = _statements | std::views::transform([] (const auto& st) {
        const auto* option = cluster_config_registry::find(st->config_name());
        return format("{}: {} = {}", target(*st), st->config_name(), cluster_config_registry::canonicalize_value(*option, st->value()->text));
    }) | std::ranges::to<std::vector<sstring>>();
    std::ranges::sort(lines);
    // A value cannot contain a line break, so the lines cannot run into each other.
    return fmt::to_string(fmt::join(lines, "\n"));
}

future<> initial_cluster_config::warn_if_differs_from_cluster(const db::config& cfg, db::system_keyspace& sys_ks) {
    if (!is_set(cfg)) {
        co_return;
    }
    static const auto no_effect = "It has no effect. Use CQL to change the cluster's configuration.";
    // For the log, on one line.
    const auto show = [] (std::string_view fingerprint) {
        return fmt::to_string(fmt::join(fingerprint | std::views::split('\n') | std::views::transform([] (auto&& line) {
            return std::string_view(line);
        }), "; "));
    };
    std::optional<sstring> created_with;
    try {
        created_with = co_await sys_ks.get_initial_cluster_config();
    } catch (...) {
        initial_config_logger.warn("The record of the initial cluster config the cluster was created with cannot be read ({}),"
                " so the initial cluster config of this node was not compared with it. {}", std::current_exception(), no_effect);
        co_return;
    }
    if (!created_with) {
        initial_config_logger.warn("This node has an initial cluster config, but the cluster has no record of the one it was"
                " created with. {}", no_effect);
        co_return;
    }
    sstring mine;
    try {
        mine = (co_await load(cfg)).fingerprint();
    } catch (...) {
        initial_config_logger.warn("The initial cluster config of this node cannot be read ({}); the cluster was created with [{}]. {}",
                std::current_exception(), show(*created_with), no_effect);
        co_return;
    }
    if (mine != *created_with) {
        initial_config_logger.warn("The initial cluster config of this node [{}] differs from the one the cluster was created"
                " with [{}]. {}", show(mine), show(*created_with), no_effect);
    }
}

std::vector<sstring> initial_cluster_config::describe() const {
    std::vector<sstring> result;
    result.reserve(_statements.size());
    for (const auto& st : _statements) {
        result.push_back(format("{}: {} = {}", target(*st), st->config_name(), st->value()->text));
    }
    return result;
}

}
