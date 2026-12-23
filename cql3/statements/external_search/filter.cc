/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "cql3/statements/external_search/filter.hh"

#include "cql3/restrictions/statement_restrictions.hh"
#include "cql3/query_options.hh"
#include "cql3/expr/expr-utils.hh"
#include "cql3/expr/evaluate.hh"
#include "types/json_utils.hh"
#include "types/list.hh"
#include "types/tuple.hh"
#include "utils/big_decimal.hh"

namespace cql3 {

namespace statements {

namespace external_search {

namespace {

std::optional<sstring> to_single_column_op_string(expr::oper_t op) {
    switch (op) {
    case expr::oper_t::EQ:
        return "==";
    case expr::oper_t::LT:
        return "<";
    case expr::oper_t::LTE:
        return "<=";
    case expr::oper_t::GT:
        return ">";
    case expr::oper_t::GTE:
        return ">=";
    case expr::oper_t::IN:
        return "IN";
    default:
        return std::nullopt;
    }
}

std::optional<sstring> to_multi_column_op_string(expr::oper_t op) {
    switch (op) {
    case expr::oper_t::EQ:
        return "()==()";
    case expr::oper_t::LT:
        return "()<()";
    case expr::oper_t::LTE:
        return "()<=()";
    case expr::oper_t::GT:
        return "()>()";
    case expr::oper_t::GTE:
        return "()>=()";
    case expr::oper_t::IN:
        return "()IN()";
    default:
        return std::nullopt;
    }
}

rjson::value value_to_json(const data_type& type, const raw_value& val) {
    if (val.is_null()) {
        return rjson::null_value();
    }
    auto base_type = type->is_reversed() ? type->underlying_type() : type;
    // For decimal and varint types, rjson::parse() on the JSON string would
    // parse through a double, losing precision for large values. Instead,
    // produce the numeric string directly and wrap it with rjson::from_string()
    // which preserves the exact digits.
    // TODO: once to_json_string() uses a lossless representation for these
    // types (SCYLLADB-1574), revert its common use.
    if ((base_type == decimal_type || base_type == varint_type) && val.is_empty_value()) {
        return rjson::empty_string();
    }
    if (base_type == decimal_type) {
        auto bd = value_cast<big_decimal>(base_type->deserialize(to_bytes(val.view())));
        return rjson::from_string(bd.to_string_canonical());
    }
    if (base_type == varint_type) {
        auto json_str = to_json_string(*base_type, to_bytes(val.view()));
        return rjson::from_string(json_str);
    }
    // Decimal and varint elements need the same care, so convert one element at a time.
    if (base_type->is_list()) {
        const auto& element_type = static_cast<const list_type_impl&>(*base_type).get_elements_type();
        auto arr = rjson::empty_array();
        for (auto& element : expr::get_list_elements(val)) {
            rjson::push_back(arr, value_to_json(element_type, raw_value::make_value(std::move(element))));
        }
        return arr;
    }
    if (base_type->is_tuple() && !base_type->is_user_type()) {
        const auto& element_types = static_cast<const tuple_type_impl&>(*base_type).all_types();
        auto elements = expr::get_tuple_elements(val, *base_type);
        // A tuple value may have fewer elements than its type; the missing ones are null.
        elements.resize(element_types.size());
        auto arr = rjson::empty_array();
        for (size_t i = 0; i < element_types.size(); ++i) {
            rjson::push_back(arr, value_to_json(element_types[i], raw_value::make_value(std::move(elements[i]))));
        }
        return arr;
    }
    auto json_str = to_json_string(*base_type, to_bytes(val.view()));
    return rjson::parse(json_str);
}

rjson::value lhs_to_json(const expr::column_value& col) {
    return rjson::from_string(col.col->name_as_text());
}

rjson::value lhs_to_json(const expr::tuple_constructor& lhs_tuple) {
    auto arr = rjson::empty_array();
    for (const auto& elem : lhs_tuple.elements) {
        if (auto* cv = expr::as_if<expr::column_value>(&elem)) {
            rjson::push_back(arr, rjson::from_string(cv->col->name_as_text()));
        } else {
            throw exceptions::invalid_request_exception(sstring("Unsupported restriction: non-column element in tuple: ") + to_string(elem));
        }
    }
    return arr;
}

// A bind marker, or a function whose result changes between calls
// like the current time, gives its value only when the query runs.
bool is_known_only_at_execution(const expr::expression& e) {
    return expr::contains_bind_marker(e) || expr::contains_nonpure_function(e);
}

prepared_restriction make_prepared_restriction(const sstring& op_str, rjson::value lhs_json, const expr::expression& rhs_expr) {
    auto rhs_type = expr::type_of(rhs_expr);
    if (is_known_only_at_execution(rhs_expr)) {
        return prepared_restriction{
                .type_json = rjson::from_string(op_str), .lhs_json = std::move(lhs_json), .rhs = prepared_rhs{std::move(rhs_type), rhs_expr}};
    } else {
        auto rhs_val = expr::evaluate(rhs_expr, query_options({}));
        return prepared_restriction{.type_json = rjson::from_string(op_str), .lhs_json = std::move(lhs_json), .rhs = value_to_json(rhs_type, rhs_val)};
    }
}

void single_column_restriction_to_prepared(
        const expr::binary_operator& binop, const expr::column_value& col, std::vector<prepared_restriction>& restrictions) {
    auto op_str = to_single_column_op_string(binop.op);
    if (!op_str) {
        throw exceptions::invalid_request_exception(sstring("Unsupported operator in restriction on column ") + col.col->name_as_text());
    }

    restrictions.push_back(make_prepared_restriction(*op_str, lhs_to_json(col), binop.rhs));
}

void multi_column_restriction_to_prepared(
        const expr::binary_operator& binop, const expr::tuple_constructor& lhs_tuple, std::vector<prepared_restriction>& restrictions) {
    auto op_str = to_multi_column_op_string(binop.op);
    if (!op_str) {
        throw exceptions::invalid_request_exception(sstring("Unsupported operator in restriction on columns ") + to_string(lhs_tuple));
    }

    restrictions.push_back(make_prepared_restriction(*op_str, lhs_to_json(lhs_tuple), binop.rhs));
}

void binary_operator_to_prepared(const expr::binary_operator& binop, std::vector<prepared_restriction>& restrictions) {
    if (auto* cv = expr::as_if<expr::column_value>(&binop.lhs)) {
        single_column_restriction_to_prepared(binop, *cv, restrictions);
        return;
    }

    if (auto* tuple = expr::as_if<expr::tuple_constructor>(&binop.lhs)) {
        multi_column_restriction_to_prepared(binop, *tuple, restrictions);
        return;
    }

    throw exceptions::invalid_request_exception(sstring("Unsupported restriction: ") + to_string(binop));
}

void expression_to_prepared(const expr::expression& expr, std::vector<prepared_restriction>& restrictions) {
    expr::for_each_expression<expr::binary_operator>(expr, [&](const expr::binary_operator& binop) {
        binary_operator_to_prepared(binop, restrictions);
    });
}

rjson::value restriction_to_json(const prepared_restriction& r, const query_options& options) {
    auto obj = rjson::empty_object();
    rjson::add(obj, "type", rjson::copy(r.type_json));
    rjson::add(obj, "lhs", rjson::copy(r.lhs_json));
    rjson::add(obj, "rhs", r.rhs_to_json(options));
    return obj;
}

rjson::value restrictions_to_json(const std::vector<prepared_restriction>& restrictions, bool allow_filtering, const query_options& options) {
    auto result = rjson::empty_object();

    if (restrictions.empty() && !allow_filtering) {
        return result;
    }

    auto restrictions_arr = rjson::empty_array();
    for (const auto& r : restrictions) {
        rjson::push_back(restrictions_arr, restriction_to_json(r, options));
    }

    rjson::add(result, "restrictions", std::move(restrictions_arr));
    rjson::add(result, "allow_filtering", rjson::value(allow_filtering));

    return result;
}

} // anonymous namespace

rjson::value prepared_restriction::rhs_to_json(const query_options& options) const {
    return std::visit(
            [&](const auto& v) -> rjson::value {
                using T = std::decay_t<decltype(v)>;
                if constexpr (std::is_same_v<T, rjson::value>) {
                    return rjson::copy(v);
                } else {
                    const auto& [type, expr] = v;
                    auto val = expr::evaluate(expr, options);
                    return value_to_json(type, val);
                }
            },
            rhs);
}

rjson::value prepared_filter::to_json(const query_options& options) const {
    if (_cached_json) {
        return rjson::copy(_cached_json.value());
    }

    return restrictions_to_json(_restrictions, _allow_filtering, options);
}

prepared_filter prepare_filter(const restrictions::select_restrictions& restrictions, bool allow_filtering) {
    if (restrictions.is_empty()) {
        return prepared_filter({}, allow_filtering);
    }

    std::vector<prepared_restriction> prepared_restrictions;

    auto& partition_key_restrictions = restrictions.get_partition_key_restrictions();
    auto& clustering_columns_restrictions = restrictions.get_clustering_columns_restrictions();
    auto& nonprimary_key_restrictions = restrictions.get_nonprimary_key_restrictions();

    expression_to_prepared(partition_key_restrictions, prepared_restrictions);
    expression_to_prepared(clustering_columns_restrictions, prepared_restrictions);
    expression_to_prepared(nonprimary_key_restrictions, prepared_restrictions);

    bool known_only_at_execution = is_known_only_at_execution(partition_key_restrictions)
            || is_known_only_at_execution(clustering_columns_restrictions)
            || is_known_only_at_execution(nonprimary_key_restrictions);

    if (!known_only_at_execution) {
        auto cached_json = restrictions_to_json(prepared_restrictions, allow_filtering, cql3::query_options({}));
        return prepared_filter(std::move(prepared_restrictions), allow_filtering, std::move(cached_json));
    }

    return prepared_filter(std::move(prepared_restrictions), allow_filtering);
}

} // namespace external_search

} // namespace statements

} // namespace cql3
