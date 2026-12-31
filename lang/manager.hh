/*
 * Copyright (C) 2024-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <unordered_map>
#include <seastar/core/sharded.hh>
#include "rust/wasmtime_bindings.hh"
#include "lang/wasm_instance_cache.hh"
#include "lang/wasm_alien_thread_runner.hh"
#include "cql3/functions/user_function.hh"

namespace wasm {
struct context;
}

namespace lang {

// Wasm modules compiled by manager::precompile(), by their source code.
class precompiled_modules {
    std::unordered_map<std::string, rust::Box<wasmtime::Module>> _modules;
    friend class manager;
};

class manager : public seastar::peering_sharded_service<manager> {
    std::shared_ptr<rust::Box<wasmtime::Engine>> _engine;
    std::optional<wasm::instance_cache> _instance_cache;
    std::shared_ptr<wasm::alien_thread_runner> _alien_runner;

public:
    const uint64_t wasm_yield_fuel;
    const uint64_t wasm_total_fuel;

    const unsigned lua_max_bytes;
    const unsigned lua_max_contiguous;
    const std::chrono::milliseconds lua_timeout;

public:
    struct wasm_config {
        size_t udf_memory_limit;
        size_t cache_size;
        size_t cache_instance_size;
        std::chrono::milliseconds cache_timer_period;
        uint64_t yield_fuel;
        uint64_t total_fuel;
    };
    struct lua_config {
        unsigned max_bytes;
        unsigned max_contiguous;
        std::chrono::milliseconds timeout;
    };
    struct config {
        std::optional<wasm_config> wasm;
        lua_config lua;
    };
    manager(config);
    future<> start();
    future<> stop();
    void remove(const db::functions::function_name& name, const std::vector<data_type>& arg_types) noexcept {
        _instance_cache->remove(name, arg_types);
    }

    using context = std::optional<cql3::functions::user_function::context>;
    // If "precompiled" isn't null and has the compiled code of this script,
    // it is used (shared, not copied) instead of compiling the script again.
    future<context> create(sstring language, sstring name, const std::vector<sstring>& arg_names, std::string script,
            const precompiled_modules* precompiled = nullptr);
    // Compile each of the given Wasm sources once, so that create() on all
    // shards can use the result instead of compiling each source on each
    // shard. Wasm compilation is slow, and all of it is done by one thread
    // (the alien thread runner), so compiling the same source on every shard
    // would make creating a function take time proportional to the number of
    // shards. Sources which fail to compile are left out, and create() will
    // compile them again and report the error. The result may be read
    // concurrently from all shards.
    future<precompiled_modules> precompile(std::vector<std::string> wasm_sources);
};

} // lang namespace
