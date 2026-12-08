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

namespace seastar {
class lowres_clock;
}

namespace utils {
template <typename Clock> class reusable_buffer;
}

namespace cql3_parser {
class CqlParser;
}

namespace cql3::util {

// Stack size of a thread that parses with a hook, see do_with_parser(). It
// is Seastar's default for a thread, except in debug builds, where the parser
// needs far more stack.
#ifdef DEBUG
constexpr size_t parser_thread_stack_size = 1 << 20;
#else
constexpr size_t parser_thread_stack_size = 128 * 1024;
#endif

// The buffer that a parse linearizes its text into.
using parser_buffer = utils::reusable_buffer<seastar::lowres_clock>;

void do_with_parser_impl(utils::chunked_string_view cql, dialect d, noncopyable_function<void (cql3_parser::CqlParser& p)> func,
        noncopyable_function<void()>* on_token, parser_buffer* buffer);

// Callers name parser rules (e.g. &cql3_parser::CqlParser::query), so they
// include "cql3/CqlParser.hpp" themselves.
// on_token, if set, runs on a token when the reactor needs the CPU, so that
// a long parse can yield. Such a parse runs on the caller's stack. It holds
// its buffer while it yields, so it passes a buffer of its own.
template <typename Func, typename Result = cql3_parser::unwrap_uninitialized_t<std::invoke_result_t<Func, cql3_parser::CqlParser&>>>
Result do_with_parser(utils::chunked_string_view cql, dialect d, Func&& f, noncopyable_function<void()>* on_token = nullptr,
        parser_buffer* buffer = nullptr) {
    std::optional<Result> ret;
    do_with_parser_impl(cql, d, [&] (cql3_parser::CqlParser& parser) {
        ret.emplace(f(parser));
    }, on_token, buffer);
    return std::move(*ret);
}

}
