/*
 * Copyright (C) 2016-present ScyllaDB
 *
 * Modified by ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <optional>
#include <type_traits>

#include <seastar/util/noncopyable_function.hh>

#include "cql3/dialect.hh"
#include "cql3/uninitialized.hh"
#include "utils/chunked_string.hh"

namespace cql3_parser {
class CqlParser;
}

namespace cql3::util {

void do_with_parser_impl(utils::chunked_string_view cql, dialect d, noncopyable_function<void (cql3_parser::CqlParser& p)> func,
        noncopyable_function<void()>* on_token);

// Callers name parser rules (e.g. &cql3_parser::CqlParser::query), so they
// include "cql3/CqlParser.hpp" themselves.
// on_token, if set, runs on a token when the reactor needs the CPU, so that
// a long parse can yield. Such a parse runs on the caller's stack.
template <typename Func, typename Result = cql3_parser::unwrap_uninitialized_t<std::invoke_result_t<Func, cql3_parser::CqlParser&>>>
Result do_with_parser(utils::chunked_string_view cql, dialect d, Func&& f, noncopyable_function<void()>* on_token = nullptr) {
    std::optional<Result> ret;
    do_with_parser_impl(cql, d, [&] (cql3_parser::CqlParser& parser) {
        ret.emplace(f(parser));
    }, on_token);
    return std::move(*ret);
}

}
