/*
 * Copyright (C) 2014-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "utils/assert.hh"
#include "functions.hh"
#include "token_fct.hh"
#include "cql3/ut_name.hh"
#include "cql3/functions/aggregate_fcts.hh"
#include "cql3/functions/bytes_conversion_fcts.hh"
#include "cql3/functions/castas_fcts.hh"
#include "cql3/functions/time_uuid_fcts.hh"
#include "cql3/functions/user_function.hh"
#include "cql3/functions/user_aggregate.hh"
#include "cql3/functions/uuid_fcts.hh"
#include "cql3/functions/vector_similarity_fcts.hh"
#include "cql3/functions/scoring_fcts.hh"
#include "data_dictionary/data_dictionary.hh"
#include "as_json_function.hh"
#include "cql3/prepare_context.hh"
#include "user_aggregate.hh"
#include "cql3/expr/expression.hh"
#include "types/json_utils.hh"
#include "types/set.hh"
#include "types/listlike_partial_deserializing_iterator.hh"

#include "error_injection_fcts.hh"
#include "format_fcts.hh"

auto fmt::formatter<std::vector<data_type>>::format(const std::vector<data_type>& arg_types, fmt::format_context& ctx) const
        -> decltype(ctx.out()) {
    auto out = ctx.out();
    for (size_t i = 0; i < arg_types.size(); ++i) {
        if (i > 0) {
            out = fmt::format_to(out, ", ");
        }
        out = fmt::format_to(out, "{}", arg_types[i]->as_cql3_type());
    }
    return out;
}

namespace cql3 {
namespace functions {

logging::logger log("cql3_fuctions");

static auto SET_INTERSECTION_FUNCTION_NAME = function_name::native_function("set_intersection");

bool abstract_function::requires_thread() const { return false; }

bool as_json_function::requires_thread() const { return false; }

static bool same_signature(const shared_ptr<function>& f1, const shared_ptr<function>& f2) {
    if (f1 == nullptr || f2 == nullptr) {
        return false;
    }
    return f1->name() == f2->name() && f1->arg_types() == f2->arg_types();
}

std::unordered_multimap<function_name, shared_ptr<function>>
functions::init() noexcept {
    // It is possible that this function will fail with a
    // std::bad_alloc causing std::unexpected to be called. Since
    // this is used during initialization, we would have to abort
    // somehow. We could add a try/catch to print a better error
    // message before aborting, but that would produce a core file
    // that has less information in it. Given how unlikely it is that
    // we will run out of memory this early, having a better core dump
    // if we do seems like a good trade-off.
    memory::scoped_critical_alloc_section dfg;

    std::unordered_multimap<function_name, shared_ptr<function>> ret;
    auto declare = [&ret] (shared_ptr<function> f) { ret.emplace(f->name(), f); };
    // Cassandra 5 (CASSANDRA-18037) gave snake_case names to the native
    // functions whose names were several words run together - e.g.,
    // to_timestamp instead of totimestamp - and kept the old names as
    // deprecated aliases. The old name is always the new one without its
    // underscores, so declare_snake_case() declares the already-declared
    // functions with the old name under the new name too.
    auto declare_snake_case = [&ret] (std::string_view snake_case_name) {
        std::string old_name(snake_case_name);
        std::erase(old_name, '_');
        auto [begin, end] = ret.equal_range(function_name::native_function(old_name));
        if (begin == end) {
            utils::on_internal_error(seastar::format("no function {} to declare as {}", old_name, snake_case_name));
        }
        std::vector<shared_ptr<function>> renamed;
        for (auto it = begin; it != end; ++it) {
            renamed.push_back(dynamic_pointer_cast<native_scalar_function>(it->second)->renamed(sstring(snake_case_name)));
        }
        for (auto& f : renamed) {
            ret.emplace(f->name(), std::move(f));
        }
    };
    declare(aggregate_fcts::make_count_rows_function());
    declare(time_uuid_fcts::make_now_fct());
    declare(time_uuid_fcts::make_min_timeuuid_fct());
    declare(time_uuid_fcts::make_max_timeuuid_fct());
    declare(time_uuid_fcts::make_date_of_fct());
    declare(time_uuid_fcts::make_unix_timestamp_of_fct());
    declare(time_uuid_fcts::make_currenttimestamp_fct());
    declare(time_uuid_fcts::make_currentdate_fct());
    declare(time_uuid_fcts::make_currenttime_fct());
    declare(time_uuid_fcts::make_currenttimeuuid_fct());
    declare(time_uuid_fcts::make_timeuuidtodate_fct());
    declare(time_uuid_fcts::make_timestamptodate_fct());
    declare(time_uuid_fcts::make_timeuuidtotimestamp_fct());
    declare(time_uuid_fcts::make_datetotimestamp_fct());
    declare(time_uuid_fcts::make_timeuuidtounixtimestamp_fct());
    declare(time_uuid_fcts::make_timestamptounixtimestamp_fct());
    declare(time_uuid_fcts::make_datetounixtimestamp_fct());
    declare(make_uuid_fct());

    for (auto&& type : cql3_type::values()) {
        // Note: because text and varchar ends up being synonymous, our automatic makeToBlobFunction doesn't work
        // for varchar, so we special case it below. We also skip blob for obvious reasons.
        if (type == cql3_type::blob) {
            continue;
        }

        declare(make_to_blob_function(type.get_type()));
        declare(make_from_blob_function(type.get_type()));
        declare_snake_case(type.to_string() + "_as_blob");
        declare_snake_case("blob_as_" + type.to_string());
    }

    declare(make_varchar_as_blob_fct());
    declare(make_blob_as_varchar_fct());
    declare_snake_case("varchar_as_blob");
    declare_snake_case("blob_as_varchar");
    for (auto name : {"min_timeuuid", "max_timeuuid", "current_timestamp", "current_date", "current_time",
            "current_timeuuid", "to_date", "to_timestamp", "to_unix_timestamp"}) {
        declare_snake_case(name);
    }
    add_agg_functions(ret);

    declare(error_injection::make_enable_injection_function());
    declare(error_injection::make_disable_injection_function());
    declare(error_injection::make_enabled_injections_function());

    declare(make_bm25_function());
    declare(make_bm25_score_function());
    declare(make_bm25_rank_function());
    declare(make_bm25_highlight_function());

    // also needed for smp:
#if 0
    MigrationManager.instance.register(new FunctionsMigrationListener());
#endif
    return ret;
}

void functions::add_function(shared_ptr<function> func) {
    if (find(func->name(), func->arg_types())) {
        throw std::logic_error(format("duplicated function {}", func));
    }
    _declared.emplace(func->name(), func);
}

void functions::with_udf_iter(const function_name& name, const std::vector<data_type>& arg_types, std::function<void(declared_t::iterator)> f) {
    auto cit = find_iter(name, arg_types);
    if (cit == _declared.end() || cit->second->is_native()) {
        log.error("attempted to remove or alter non existent user defined function {}({})", name, arg_types);
        return;
    }
    // erase here is only to convert from const_iterator to iterator
    auto it = _declared.erase(cit, cit);
    f(it);
}

void functions::replace_function(shared_ptr<function> func) {
    with_udf_iter(func->name(), func->arg_types(), [func] (declared_t::iterator it) {
        it->second = std::move(func);
    });
    auto scalar_func = dynamic_pointer_cast<scalar_function>(func);
    if (!scalar_func) {
        return;
    }
    for (auto& fit : _declared) {
        auto aggregate = dynamic_pointer_cast<user_aggregate>(fit.second);
        if (aggregate && (same_signature(aggregate->sfunc(), scalar_func)
            || (same_signature(aggregate->finalfunc(), scalar_func))
            || (same_signature(aggregate->reducefunc(), scalar_func))))
        {
            // we need to replace at least one underlying function
            shared_ptr<scalar_function> sfunc = same_signature(aggregate->sfunc(), scalar_func) ? scalar_func : aggregate->sfunc();
            shared_ptr<scalar_function> finalfunc = same_signature(aggregate->finalfunc(), scalar_func) ? scalar_func : aggregate->finalfunc();
            shared_ptr<scalar_function> reducefunc = same_signature(aggregate->reducefunc(), scalar_func) ? scalar_func : aggregate->reducefunc();
            fit.second = ::make_shared<user_aggregate>(aggregate->name(), aggregate->initcond(), sfunc, reducefunc, finalfunc);
        }
    }
}

void functions::remove_function(const function_name& name, const std::vector<data_type>& arg_types) {
    with_udf_iter(name, arg_types, [this] (declared_t::iterator it) { _declared.erase(it); });
}

std::optional<function_name> functions::used_by_user_aggregate(shared_ptr<user_function> func) const {
    for (const shared_ptr<function>& fptr : _declared | std::views::values) {
        auto aggregate = dynamic_pointer_cast<user_aggregate>(fptr);
        if (aggregate && (same_signature(aggregate->sfunc(), func)
            || (same_signature(aggregate->finalfunc(), func))
            || (same_signature(aggregate->reducefunc(), func))))
        {
            return aggregate->name();
        }
    }
    return {};
}

std::optional<function_name> functions::used_by_user_function(const ut_name& user_type) const {
    for (const shared_ptr<function>& fptr : _declared | std::views::values) {
        for (auto& arg_type : fptr->arg_types()) {
            if (arg_type->references_user_type(user_type.get_keyspace(), user_type.get_user_type_name())) {
                return fptr->name();
            }
        }
        if (fptr->return_type()->references_user_type(user_type.get_keyspace(), user_type.get_user_type_name())) {
            return fptr->name();
        }
    }
    return {};
}

lw_shared_ptr<column_specification>
functions::make_arg_spec(const sstring& receiver_ks, std::optional<const std::string_view> receiver_cf_opt,
        const function& fun, size_t i) const {
    auto&& name = fmt::to_string(fun.name());
    const std::string_view receiver_cf = receiver_cf_opt.has_value() ? *receiver_cf_opt : "<unknown_col_family>";
    std::transform(name.begin(), name.end(), name.begin(), ::tolower);
    return make_lw_shared<column_specification>(receiver_ks,
                                   receiver_cf,
                                   ::make_shared<column_identifier>(seastar::format("arg{:d}({})", i, name), true),
                                   fun.arg_types()[i]);
}

inline
shared_ptr<function>
make_to_json_function(sstring name, data_type t) {
    return make_native_scalar_function<true>(std::move(name), utf8_type, {t},
            [t](std::span<const managed_bytes_opt> parameters) -> managed_bytes_opt {
        // FIXME: to_json_string() linearizes its input
        auto json = parameters[0]
                ? to_json_string(*t, managed_bytes_view(*parameters[0]))
                : sstring("null");
        return managed_bytes(utf8_type->decompose(json));
    });
}

inline
shared_ptr<function>
make_from_json_function(sstring name, data_dictionary::database db, const sstring& keyspace, data_type t) {
    return make_native_scalar_function<true>(std::move(name), t, {utf8_type},
            [keyspace, t](std::span<const managed_bytes_opt> parameters) -> managed_bytes_opt {
        try {
            // FIXME: avoid linearization of the parameter
            auto raw_json = parameters[0] ? to_bytes(*parameters[0]) : to_bytes("null");
            rjson::value json_value = rjson::parse(utf8_type->to_string(raw_json));
            managed_bytes_opt parsed_json_value;
            if (!json_value.IsNull()) {
                parsed_json_value.emplace(from_json_object(*t, json_value));
            }
            return parsed_json_value;
        } catch(rjson::error& e) {
            throw exceptions::function_execution_exception("fromJson",
                format("Failed parsing fromJson parameter: {}", e.what()), keyspace, {t->name()});
        }
    });
}

static shared_ptr<function> get_dynamic_aggregate(const function_name &name, const std::variant<std::vector<data_type>, std::vector<shared_ptr<assignment_testable>>>& provided_args) {
    static const function_name MIN_NAME = function_name::native_function("min");
    static const function_name MAX_NAME = function_name::native_function("max");
    static const function_name COUNT_NAME = function_name::native_function("count");
    static const function_name COUNT_ROWS_NAME = function_name::native_function("countRows");

    auto get_arguments = [&] (const sstring& function_name) {
        return std::visit(overloaded_functor {
            [&] (const std::vector<data_type>& args) {
                return args;
            },
            [&] (const std::vector<shared_ptr<assignment_testable>>& args) {
                std::vector<data_type> arg_types;
                for (const auto& arg : args) {
                    auto arg_type_opt = arg->assignment_testable_type_opt();
                    if (!arg_type_opt) {
                        throw exceptions::invalid_request_exception(format("{}() function is only valid when argument types are known", function_name));
                    }
                    arg_types.push_back(*arg_type_opt);
                }
                return arg_types;
            }
        }, provided_args);
    };

    if (name.has_keyspace()
                ? name == MIN_NAME
                : name.name == MIN_NAME.name) {
        auto arg_types = get_arguments(MIN_NAME.name);
        if (arg_types.size() != 1) {
            throw std::runtime_error("min() function requires only 1 argument");
        }

        auto& arg = arg_types[0];
        return aggregate_fcts::make_min_function(arg);
    } else if (name.has_keyspace()
                ? name == MAX_NAME
                : name.name == MAX_NAME.name) {
        auto arg_types = get_arguments(MAX_NAME.name);
        if (arg_types.size() != 1) {
            throw std::runtime_error("max() function requires only 1 argument");
        }

        auto& arg = arg_types[0];
        return aggregate_fcts::make_max_function(arg);
    } else if (name.has_keyspace()
                ? name == COUNT_NAME
                : name.name == COUNT_NAME.name) {
        auto arg_types = get_arguments(COUNT_NAME.name);
        if (arg_types.size() != 1) {
            throw std::runtime_error("count() function requires only 1 argument");
        }

        auto& arg = arg_types[0];
        return aggregate_fcts::make_count_function(arg);
    } else if (name.has_keyspace()
                ? name == COUNT_ROWS_NAME
                : name.name == COUNT_ROWS_NAME.name) {
        auto arg_types = get_arguments(COUNT_ROWS_NAME.name);
        if (arg_types.size() != 1 && arg_types.size() != 0) {
            throw std::runtime_error(format("countRows() function requires 0 or 1 argument, proveded {}", arg_types.size()));
        }

        if (arg_types.size() == 0) {
            return aggregate_fcts::make_count_rows_function();
        }
        auto& arg = arg_types[0];
        if (arg->is_collection() || arg->is_tuple() || arg->is_user_type()) {
            return aggregate_fcts::make_count_rows_function();
        }
    } 
    return {};
}

static
shared_ptr<function>
get_set_intersection_function(data_dictionary::database db,
        const sstring& keyspace,
        const function_name& name,
        const std::vector<shared_ptr<assignment_testable>>& provided_args,
        const sstring& receiver_ks,
        std::optional<const std::string_view> receiver_cf,
        const column_specification* receiver) {
    if (provided_args.size() != 2) {
        throw exceptions::invalid_request_exception("set_intersection() accepts 2 arguments only");
    }
    auto known_arg_types = provided_args
            | std::views::filter([] (const shared_ptr<assignment_testable>& arg) { return arg->assignment_testable_type_opt().has_value(); })
            | std::views::transform([] (const shared_ptr<assignment_testable>& arg) -> data_type { return *arg->assignment_testable_type_opt(); })
            | std::ranges::to<std::vector>();

    if (known_arg_types.empty()) {
        throw exceptions::invalid_request_exception("set_intersection() can only be called if at least one argument type is known");
    }

    auto known_set_types = known_arg_types
        | std::views::transform([] (const data_type& arg_type) {
            return dynamic_pointer_cast<const set_type_impl>(arg_type);
        })
        | std::ranges::to<std::vector>();

    if (!std::ranges::all_of(known_set_types, [] (data_type t) { return t != nullptr; })) {
        throw exceptions::invalid_request_exception("set_intersection() can only be called if both arguments are of set type");
    }

    // Normalize everything to be a frozen set
    for (auto& set_type : known_set_types) {
        set_type = dynamic_pointer_cast<const set_type_impl>(set_type->freeze());
    }

    auto unique_remove = std::ranges::unique(known_set_types);
    known_set_types.erase(unique_remove.begin(), unique_remove.end());

    if (known_set_types.size() != 1) {
        throw exceptions::invalid_request_exception(fmt::format("set_intersection() can only be called if both arguments are of the same set type: {}",
                known_set_types | std::views::transform(&abstract_type::name)));
    }

    auto set_type = known_set_types.front();
    auto element_type = set_type->get_elements_type();

    return make_native_scalar_function<true>("set_intersection", set_type, {set_type, set_type},
            [set_type, element_type] (std::span<const managed_bytes_opt> parameters) -> managed_bytes_opt {
        if (!parameters[0].has_value() || !parameters[1].has_value()) {
            return {};
        }
        auto set_as_range = [&] (const managed_bytes_opt& serialized_set, managed_bytes_view& buffer) {
            buffer = managed_bytes_view(*serialized_set);
            return std::ranges::subrange<listlike_partial_deserializing_iterator>(
                    listlike_partial_deserializing_iterator::begin(buffer),
                    listlike_partial_deserializing_iterator::end(buffer));
        };
        auto element_less = [&] (managed_bytes_view_opt v1, managed_bytes_view_opt v2) {
            if (!v1 || !v2) {
                on_internal_error(log, "set_intersection: unexpected null value");
            }
            return element_type->compare(*v1, *v2) < 0;
        };
        std::vector<managed_bytes_view_opt> result_vector;
        managed_bytes_view buffer1, buffer2;
        std::ranges::set_intersection(
                set_as_range(parameters[0], buffer1),
                set_as_range(parameters[1], buffer2),
                std::back_inserter(result_vector),
                element_less);
        return set_type->pack_fragmented(result_vector.begin(), result_vector.end(), result_vector.size());
    });
}

shared_ptr<function>
functions::get(data_dictionary::database db,
        const sstring& keyspace,
        const function_name& name,
        const std::vector<shared_ptr<assignment_testable>>& provided_args,
        const sstring& receiver_ks,
        std::optional<const std::string_view> receiver_cf,
        const column_specification* receiver) const {
    return try_get(db, keyspace, name, provided_args, receiver_ks, receiver_cf, receiver).value();
}

static function_resolution resolution_failed(sstring message) {
    return utils::exception_container<exceptions::invalid_request_exception>(
            exceptions::invalid_request_exception(std::move(message)));
}

// The functions which implement CAST(x AS type) can also be called by name,
// as in Cassandra: by the name which Cassandra 5 gave them, cast_as_<type>
// (e.g., cast_as_int), or by their old name, castAs<Type> (e.g., castAsInt),
// which must be quoted in CQL because it isn't lowercase. If func_name is one
// of these names, returns the type it casts to; otherwise, std::nullopt.
static std::optional<data_type> cast_function_type(const function_name& func_name) {
    if (func_name.keyspace != db::system_keyspace_name()) {
        return std::nullopt;
    }
    std::string_view name = func_name.name;
    bool capitalized;
    if (name.starts_with("cast_as_")) {
        name.remove_prefix(8);
        capitalized = false;
    } else if (name.starts_with("castAs")) {
        name.remove_prefix(6);
        capitalized = true;
    } else {
        return std::nullopt;
    }
    // name is now the type's name, e.g., "int", or "Int" for the old name.
    // There are cast functions only for the types which CAST can convert
    // other types to (as in Cassandra), so other names, e.g., cast_as_blob,
    // remain unknown functions.
    static thread_local const std::array<cql3_type, 12> cast_target_types = {
        cql3_type::tinyint, cql3_type::smallint, cql3_type::int_, cql3_type::bigint,
        cql3_type::float_, cql3_type::double_, cql3_type::decimal, cql3_type::varint,
        cql3_type::ascii, cql3_type::text, cql3_type::date, cql3_type::timestamp,
    };
    for (const auto& t : cast_target_types) {
        std::string_view type_name = t.to_string();
        if (name.size() == type_name.size() &&
                name[0] == (capitalized ? std::toupper(type_name[0]) : type_name[0]) &&
                name.substr(1) == type_name.substr(1)) {
            return t.get_type();
        }
    }
    return std::nullopt;
}

// format_bytes() and format_time() take a value of one of several types,
// optionally followed by one or two units, so the function is built for the
// types of the actual arguments, like toJson(). A literal is an exact match
// for one of the accepted types: an integer literal for int, bigint or
// varint (by its size), and a string literal for text. A bind marker or null
// has no type of its own, and is taken as an int, as in Cassandra. A
// timestamp is read as a varint - the number of milliseconds since the epoch -
// as Cassandra also does. Any other type is rejected.
static function_resolution
get_format_function(data_dictionary::database db,
        const sstring& keyspace,
        const schema* schema_opt,
        const function_name& name,
        const std::vector<shared_ptr<assignment_testable>>& provided_args,
        const sstring& receiver_ks,
        std::optional<const std::string_view> receiver_cf) {
    if (provided_args.empty() || provided_args.size() > 3) {
        return resolution_failed(fmt::format("Invalid number of arguments for function {}([int|tinyint|smallint|bigint|varint|ascii|text], [ascii], [ascii])", name));
    }
    auto test = [&] (const data_type& t) {
        auto spec = column_specification(receiver_ks, sstring(receiver_cf.value_or("")),
                ::make_shared<column_identifier>(fmt::format("arg0({})", name.name), true), t);
        return provided_args[0]->test_assignment(db, keyspace, schema_opt, spec);
    };
    data_type value_type;
    for (const auto& t : format_value_types()) {
        if (test(t) == assignment_testable::test_result::EXACT_MATCH) {
            value_type = t;
            break;
        }
    }
    if (!value_type) {
        for (const auto& t : {int32_type, varint_type}) {
            if (is_assignable(test(t))) {
                value_type = t;
                break;
            }
        }
    }
    if (!value_type) {
        return resolution_failed(fmt::format("Function {} requires its first argument to be of type int, tinyint, smallint, bigint, varint, ascii or text", name));
    }
    // Cassandra's units are ascii, so its format_time() can't accept the
    // unit "µs" which it documents. Scylla's units are text, so it can.
    std::vector<data_type> arg_types(provided_args.size(), utf8_type);
    arg_types[0] = value_type;
    return name.name == "format_bytes"
            ? make_format_bytes_function(std::move(arg_types))
            : make_format_time_function(std::move(arg_types));
}

function_resolution
functions::try_get(data_dictionary::database db,
        const sstring& keyspace,
        const function_name& name,
        const std::vector<shared_ptr<assignment_testable>>& provided_args,
        const sstring& receiver_ks,
        std::optional<const std::string_view> receiver_cf,
        const column_specification* receiver,
        const schema* receiver_schema) const {

    static const function_name TOKEN_FUNCTION_NAME = function_name::native_function("token");
    static const function_name TO_JSON_FUNCTION_NAME = function_name::native_function("tojson");
    static const function_name FROM_JSON_FUNCTION_NAME = function_name::native_function("fromjson");
    // The snake_case names that Cassandra 5 gave these functions (see init()).
    static const function_name TO_JSON_SNAKE_CASE_FUNCTION_NAME = function_name::native_function("to_json");
    static const function_name FROM_JSON_SNAKE_CASE_FUNCTION_NAME = function_name::native_function("from_json");
    static const function_name FORMAT_BYTES_FUNCTION_NAME = function_name::native_function("format_bytes");
    static const function_name FORMAT_TIME_FUNCTION_NAME = function_name::native_function("format_time");

    auto schema = std::invoke([&] () -> schema_ptr {
        if (receiver_schema) {
            return receiver_schema->shared_from_this();
        } else if (receiver_cf.has_value() && db.has_schema(receiver_ks, *receiver_cf)) {
            return db.find_schema(receiver_ks, *receiver_cf);
        } else {
            return nullptr;
        }
    });

    const auto func_name = name.has_keyspace() ? name : name.as_native_function();
    if (func_name == RRF_FUNCTION_NAME) {
        // Variadic: one argument per search being fused, so the signature is built per call site.
        if (provided_args.size() < 2) {
            return resolution_failed(format("{}() fuses the answers of several searches and needs at least two", func_name));
        }
        auto fun = make_rrf_function(provided_args.size());
        if (auto err = check_types(db, keyspace, schema.get(), fun, provided_args, receiver_ks, receiver_cf)) {
            return resolution_failed(std::move(*err));
        }
        return fun;
    }

    if (SIMILARITY_FUNCTIONS.contains(func_name) || is_ann_function_name(func_name)) {
        auto arg_types = retrieve_vector_arg_types(func_name, provided_args);
        shared_ptr<function> fun = is_ann_function_name(func_name)
                ? make_ann_function(func_name, arg_types)
                : ::make_shared<vector_similarity_fct>(func_name.name, arg_types);
        if (auto err = check_types(db, keyspace, schema.get(), fun, provided_args, receiver_ks, receiver_cf)) {
            return resolution_failed(std::move(*err));
        }
        return fun;
    }

    if (name.has_keyspace()
                ? name == TOKEN_FUNCTION_NAME
                : name.name == TOKEN_FUNCTION_NAME.name) {

        if (!receiver_cf.has_value()) {
            return resolution_failed("functions::get for token doesn't have a known column family");
        }
        if (schema == nullptr) {
            return resolution_failed(seastar::format("functions::get for token cannot find {} table", *receiver_cf));
        }
        auto fun = ::make_shared<token_fct>(schema);
        if (auto err = check_types(db, keyspace, schema.get(), fun, provided_args, receiver_ks, receiver_cf)) {
            return resolution_failed(std::move(*err));
        }
        return fun;
    }

    if (func_name == FORMAT_BYTES_FUNCTION_NAME || func_name == FORMAT_TIME_FUNCTION_NAME) {
        auto fun = get_format_function(db, keyspace, schema.get(), func_name, provided_args, receiver_ks, receiver_cf);
        if (fun.has_value()) {
            if (auto err = check_types(db, keyspace, schema.get(), fun.value(), provided_args, receiver_ks, receiver_cf)) {
                return resolution_failed(std::move(*err));
            }
        }
        return fun;
    }

    if (func_name == TO_JSON_FUNCTION_NAME || func_name == TO_JSON_SNAKE_CASE_FUNCTION_NAME) {
        if (provided_args.size() != 1) {
            return resolution_failed("toJson() accepts 1 argument only");
        }
        auto arg_type_opt = provided_args[0]->assignment_testable_type_opt();
        if (!arg_type_opt) {
            return resolution_failed("toJson() is only valid when its argument type is known");
        }
        return make_to_json_function(func_name.name, *arg_type_opt);
    }

    if (func_name == FROM_JSON_FUNCTION_NAME || func_name == FROM_JSON_SNAKE_CASE_FUNCTION_NAME) {
        if (provided_args.size() != 1) {
            return resolution_failed("fromJson() accepts 1 argument only");
        }
        if (!receiver) {
            return resolution_failed("fromJson() can only be called if receiver type is known");
        }
        return make_from_json_function(func_name.name, db, keyspace, receiver->type);
    }

    if (auto cast_type = cast_function_type(func_name)) {
        if (provided_args.size() != 1) {
            return resolution_failed(format("{}() accepts 1 argument only", func_name.name));
        }
        auto arg_type_opt = provided_args[0]->assignment_testable_type_opt();
        if (!arg_type_opt) {
            return resolution_failed(format("{}() is only valid when its argument type is known", func_name.name));
        }
        // The same function that CAST(x AS type) uses, so the result
        // column is also named "cast(x as type)".
        try {
            return get_castas_fctn_as_cql3_function(*cast_type, *arg_type_opt);
        } catch (const exceptions::invalid_request_exception& e) {
            return resolution_failed(e.what());
        }
    }

    // FIXME: add proper support for generic functions
    if (name.has_keyspace()
                ? name == SET_INTERSECTION_FUNCTION_NAME
                : name.name == SET_INTERSECTION_FUNCTION_NAME.name) {
        return get_set_intersection_function(db, keyspace, name, provided_args, receiver_ks, receiver_cf, receiver);
    }


    auto aggr_fun = get_dynamic_aggregate(name, provided_args);
    if (aggr_fun) {
        return aggr_fun;
    }

    std::vector<shared_ptr<function>> candidates;
    auto&& add_declared = [&] (function_name fn) {
        auto&& fns = _declared.equal_range(fn);
        for (auto i = fns.first; i != fns.second; ++i) {
            candidates.push_back(i->second);
        }
    };
    if (!name.has_keyspace()) {
        // add 'SYSTEM' (native) candidates
        add_declared(name.as_native_function());
        // Skip the duplicate when the current keyspace is already the system
        // keyspace: there `function_name(keyspace, name.name)` equals the native
        // name and would add the same `_declared` entries again, causing a
        // spurious "Ambiguous call" error.
        if (keyspace != db::system_keyspace_name()) {
            add_declared(function_name(keyspace, name.name));
        }
    } else {
        // function name is fully qualified (keyspace + name)
        add_declared(name);
    }

    if (candidates.empty()) {
        return shared_ptr<function>{};
    }

    // Fast path if there is only one choice
    if (candidates.size() == 1) {
        auto fun = std::move(candidates[0]);
        if (auto err = check_types(db, keyspace, schema.get(), fun, provided_args, receiver_ks, receiver_cf)) {
            return resolution_failed(std::move(*err));
        }
        return fun;
    }

    std::vector<shared_ptr<function>> exact_matches;
    std::vector<shared_ptr<function>> compatibles;
    for (auto&& to_test : candidates) {
        auto r = match_arguments(db, keyspace, schema.get(), to_test, provided_args, receiver_ks, receiver_cf);
        switch (r) {
            case assignment_testable::test_result::EXACT_MATCH:
                exact_matches.push_back(std::move(to_test));
                break;
            case assignment_testable::test_result::WEAKLY_ASSIGNABLE:
                compatibles.push_back(std::move(to_test));
                break;
            default:
                ;
        };
    }

    // We favor exact matches over merely-assignable ones, but several exact matches - for
    // example a native function and a user function of the same signature - are just as
    // ambiguous as several assignable ones.
    auto& matches = !exact_matches.empty() ? exact_matches : compatibles;

    if (matches.empty()) {
        return resolution_failed(
                seastar::format("Invalid call to function {}, none of its type signatures match (known type signatures: {})",
                                                        name, fmt::join(candidates, ", ")));
    }

    if (matches.size() > 1) {
        return resolution_failed(
                seastar::format("Ambiguous call to function {} (can be matched by following signatures: {}): use type casts to disambiguate",
                    name, fmt::join(matches, ", ")));
    }

    return std::move(matches[0]);
}

template<typename F>
std::vector<shared_ptr<F>> functions::get_filtered_transformed(const sstring& keyspace) const {
    auto filter = [&] (const std::pair<const function_name, shared_ptr<function>>& d) -> bool {
        return d.first.keyspace == keyspace && dynamic_cast<F*>(d.second.get());
    };
    auto transformer = [] (const std::pair<const function_name, shared_ptr<function>>& d) -> shared_ptr<F> {
        return dynamic_pointer_cast<F>(d.second);
    };
    
    return _declared
        | std::views::filter(filter)
        | std::views::transform(transformer)
        | std::ranges::to<std::vector>();
}

std::vector<shared_ptr<user_function>>
functions::get_user_functions(const sstring& keyspace) const {
    return get_filtered_transformed<user_function>(keyspace);
}

std::vector<shared_ptr<user_aggregate>>
functions::get_user_aggregates(const sstring& keyspace) const {
    return get_filtered_transformed<user_aggregate>(keyspace);
}

std::ranges::subrange<functions::declared_t::const_iterator>
functions::find(const function_name& name) const {
    throwing_assert(name.has_keyspace()); // : "function name not fully qualified";
    auto pair = _declared.equal_range(name);
    return std::ranges::subrange(pair.first, pair.second);
}

functions::declared_t::const_iterator
functions::find_iter(const function_name& name, const std::vector<data_type>& arg_types) const {
    auto range = find(name);
    auto i = std::find_if(range.begin(), range.end(), [&] (const std::pair<const function_name, shared_ptr<function>>& d) {
        return type_equals(d.second->arg_types(), arg_types);
    });
    if (i == range.end()) {
        return _declared.end();
    }
    return i;
}

shared_ptr<function>
functions::find(const function_name& name, const std::vector<data_type>& arg_types) const {
    auto i = find_iter(name, arg_types);
    if (i != _declared.end()) {
        return i->second;
    }
    return {};
}

// This function is created only for mapreduce_service use, thus it only checks for
// aggregate functions if no declared function was found.
//
// The reason for this function is, there is no serialization of `cql3::selection::selection`,
// so functions lying underneath these selections has to be refound.
//
// Most of this code is copied from `functions::get()`, however `functions::get()` requires to 
// mock or serialize expressions and `functions::find()` is not enough,
// because it does not search for dynamic aggregate functions
shared_ptr<function>
functions::mock_get(const function_name &name, const std::vector<data_type>& arg_types) const {
    auto func = find(name, arg_types);
    if (!func) {
        func = get_dynamic_aggregate(name, arg_types);
    }
    return func;
}

// This method and matchArguments are somewhat duplicate, but this method allows us to provide more precise errors in the common
// case where there is no override for a given function. This is thus probably worth the minor code duplication.
std::optional<sstring>
functions::check_types(data_dictionary::database db,
                          const sstring& keyspace,
                          const schema* schema_opt,
                          shared_ptr<function> fun,
                          const std::vector<shared_ptr<assignment_testable>>& provided_args,
                          const sstring& receiver_ks,
                          std::optional<const std::string_view> receiver_cf) const {
    if (provided_args.size() != fun->arg_types().size()) {
        return format("Invalid number of arguments in call to function {}: {:d} required but {:d} provided",
                        fun->name(), fun->arg_types().size(), provided_args.size());
    }

    for (size_t i = 0; i < provided_args.size(); ++i) {
        auto&& provided = provided_args[i];

        // If the concrete argument is a bind variables, it can have any type.
        // We'll validate the actually provided value at execution time.
        if (!provided) {
            continue;
        }

        auto&& expected = make_arg_spec(receiver_ks, receiver_cf, *fun, i);
        if (!is_assignable(provided->test_assignment(db, keyspace, schema_opt, *expected))) {
            return format("Type error: {} cannot be passed as argument {:d} of function {} of type {}",
                            provided, i, fun->name(), expected->type->as_cql3_type());
        }
    }
    return std::nullopt;
}

void
functions::validate_types(data_dictionary::database db,
                          const sstring& keyspace,
                          const schema* schema_opt,
                          shared_ptr<function> fun,
                          const std::vector<shared_ptr<assignment_testable>>& provided_args,
                          const sstring& receiver_ks,
                          std::optional<const std::string_view> receiver_cf) const {
    if (auto err = check_types(db, keyspace, schema_opt, fun, provided_args, receiver_ks, receiver_cf)) {
        throw exceptions::invalid_request_exception(std::move(*err));
    }
}

assignment_testable::test_result
functions::match_arguments(data_dictionary::database db, const sstring& keyspace,
        const schema* schema_opt,
        shared_ptr<function> fun,
        const std::vector<shared_ptr<assignment_testable>>& provided_args,
        const sstring& receiver_ks,
        std::optional<const std::string_view> receiver_cf) const {
    if (provided_args.size() != fun->arg_types().size()) {
        return assignment_testable::test_result::NOT_ASSIGNABLE;
    }

    // It's an exact match if all are exact match, but is not assignable as soon as any is non assignable.
    auto res = assignment_testable::test_result::EXACT_MATCH;
    for (size_t i = 0; i < provided_args.size(); ++i) {
        auto&& provided = provided_args[i];
        if (!provided) {
            res = assignment_testable::test_result::WEAKLY_ASSIGNABLE;
            continue;
        }
        auto&& expected = make_arg_spec(receiver_ks, receiver_cf, *fun, i);
        auto arg_res = provided->test_assignment(db, keyspace, schema_opt, *expected);
        if (arg_res == assignment_testable::test_result::NOT_ASSIGNABLE) {
            return assignment_testable::test_result::NOT_ASSIGNABLE;
        }
        if (arg_res == assignment_testable::test_result::WEAKLY_ASSIGNABLE) {
            res = assignment_testable::test_result::WEAKLY_ASSIGNABLE;
        }
    }
    return res;
}

bool
functions::type_equals(const std::vector<data_type>& t1, const std::vector<data_type>& t2) const {
    return t1 == t2;
}

static thread_local functions f;

const functions& instance() {
    return f;
}

void change_batch::commit() {
    if (_declared.empty()) {
        return;
    }
    f._declared = std::move(_declared);
}

void change_batch::clear_functions() noexcept {
    _declared = init();
}

}
}


