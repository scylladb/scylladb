/*
 * Copyright (C) 2019-present ScyllaDB
 *
 * Modified by ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "abstract_function.hh"
#include "cql3/description.hh"
#include "scalar_function.hh"
#include "lang/lua.hh"

namespace wasm {
struct context;
}

namespace cql3 {
namespace functions {


class user_function final : public abstract_function, public scalar_function {
public:
    struct lua_context {
        sstring bitcode;
        // FIXME: We should not need a copy in each function. It is here
        // because user_function::execute is only passed the
        // the runtime arguments.  We could
        // avoid it by having a runtime->execute(user_function) instead,
        // but that is a large refactoring. We could also store a
        // lua_runtime in a thread_local variable, but that is one extra
        // global.
        lua::runtime_config cfg;
    };

    // A function stored in the schema whose code failed to compile when
    // loading it (e.g., because a limit became stricter since the function
    // was created). Calling it fails with this error, but it can be dropped
    // or replaced.
    struct failed_context {
        sstring error;
    };

    // The Wasm context is held by pointer so that this header doesn't need
    // lang/wasm.hh, which brings in the generated Rust bindings and their
    // textual standard library includes. std::shared_ptr captures the deleter
    // where the context is created (lang/manager.cc), so destroying a
    // user_function doesn't need the complete type.
    using context = std::variant<lua_context, std::shared_ptr<wasm::context>, failed_context>;

private:
    std::vector<sstring> _arg_names;
    sstring _body;
    sstring _language;
    bool _called_on_null_input;
    context _ctx;

public:
    user_function(function_name name, std::vector<data_type> arg_types, std::vector<sstring> arg_names, sstring body,
            sstring language, data_type return_type, bool called_on_null_input, context ctx);

    const std::vector<sstring>& arg_names() const { return _arg_names; }

    const sstring& body() const { return _body; }

    const sstring& language() const { return _language; }

    bool called_on_null_input() const { return _called_on_null_input; }

    virtual bool is_pure() const override;
    virtual bool is_native() const override;
    virtual bool is_aggregate() const override;
    virtual bool requires_thread() const override;
    virtual managed_bytes_opt execute(std::span<const managed_bytes_opt> parameters) override;

    description describe(with_create_statement) const;
};

// The name of the type of a user-defined function's argument or return value,
// or of a user-defined aggregate's argument or state, as it is written in
// CREATE FUNCTION or CREATE AGGREGATE. A user-defined type or a tuple there is
// always frozen, but is written without frozen<> (which CREATE FUNCTION
// refuses for a user-defined type). A collection, however, may be declared
// frozen or not, so a frozen collection is written with frozen<>.
sstring signature_type_name(const data_type& type);

}
}
