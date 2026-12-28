/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "boost_test_macros.hh"
#include <seastar/testing/macros.hh>
#include <seastar/testing/main.hh>

#include "cql3/restrictions/statement_restrictions.hh"
#include "exceptions/exceptions.hh"
#include "test/lib/exception_utils.hh"
#include "cql3/expr/expr-utils.hh"
#include "cql3/util.hh"
#include "test/lib/cql_assertions.hh"
#include "test/lib/cql_test_env.hh"
#include "types/types.hh"
#include "utils/big_decimal.hh"
#include "utils/rjson.hh"
#include "cql3/statements/external_search/filter.hh"
#include "replica/database.hh"
#include "types/tuple.hh"
#include "types/list.hh"

import seastar;
import seastar.testing;
import boost.test;

BOOST_AUTO_TEST_SUITE(filter_test)

using namespace cql3;

namespace {

/// Helper to create statement_restrictions from a WHERE clause string
shared_ptr<const restrictions::select_restrictions> make_restrictions(
        std::string_view where_clause, cql_test_env& env, const sstring& table_name = "t", const sstring& keyspace_name = "ks") {
    prepare_context ctx;

    auto where_expr = expr::conjunction{expr::boolean_factors(cql3::util::where_clause_to_relations(where_clause, cql3::dialect{}))};
    size_t max_bind_index = 0;
    bool has_bind_markers = false;
    expr::for_each_expression<expr::bind_variable>(where_expr, [&](const expr::bind_variable& bv) {
        has_bind_markers = true;
        max_bind_index = std::max(max_bind_index, static_cast<size_t>(bv.bind_index));
    });
    std::vector<shared_ptr<cql3::column_identifier>> bind_names(has_bind_markers ? max_bind_index + 1 : 0);
    ctx.set_bound_variables(bind_names, cql3::internal_dialect());

    return restrictions::analyze_select_restrictions(env.data_dictionary(), env.local_db().find_schema(keyspace_name, table_name),
            where_expr,
            ctx,
            /*selects_only_static_columns=*/false,
            /*allow_filtering=*/true, restrictions::check_indexes::yes);
}

query_options make_query_options(std::vector<raw_value> values) {
    return query_options(raw_value_vector_with_unset(std::move(values)));
}

/// Helper to get JSON string from restrictions
sstring get_restrictions_json(const restrictions::select_restrictions& restr, bool allow_filtering = false) {
    return rjson::print(statements::external_search::prepare_filter(restr, allow_filtering).to_json(query_options({})));
}

} // anonymous namespace

SEASTAR_TEST_CASE(to_json_empty_restrictions) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk int, ck int, v vector<float, 3>, primary key(pk, ck))");

        auto schema = e.local_db().find_schema("ks", "t");
        shared_ptr<const restrictions::select_restrictions> restr = restrictions::make_empty_select_restrictions(schema);
        auto json = rjson::print(statements::external_search::prepare_filter(*restr, false).to_json(query_options({})));

        BOOST_CHECK_EQUAL(json, "{}");
    });
}

SEASTAR_TEST_CASE(to_json_with_allow_filtering) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk int, ck int, v vector<float, 3>, primary key(pk, ck))");

        auto restr = make_restrictions("pk=1", e);
        auto json = get_restrictions_json(*restr, true);

        auto expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":1}],"allow_filtering":true})json";
        BOOST_CHECK_EQUAL(json, expected);
    });
}

SEASTAR_TEST_CASE(to_json_single_column_eq) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk int, ck int, v vector<float, 3>, primary key(pk, ck))");

        auto restr = make_restrictions("pk=42", e);
        auto json = get_restrictions_json(*restr, false);

        auto expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":42}],"allow_filtering":false})json";
        BOOST_CHECK_EQUAL(json, expected);
    });
}

SEASTAR_TEST_CASE(to_json_single_column_lt) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk int, ck int, v vector<float, 3>, primary key(pk, ck))");

        auto restr = make_restrictions("pk=1 and ck<100", e);
        auto json = get_restrictions_json(*restr, true);

        auto expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":1},{"type":"<","lhs":"ck","rhs":100}],"allow_filtering":true})json";
        BOOST_CHECK_EQUAL(json, expected);
    });
}

SEASTAR_TEST_CASE(to_json_single_column_gt) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk int, ck int, v vector<float, 3>, primary key(pk, ck))");

        auto restr = make_restrictions("pk=1 and ck>50", e);
        auto json = get_restrictions_json(*restr, true);

        auto expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":1},{"type":">","lhs":"ck","rhs":50}],"allow_filtering":true})json";
        BOOST_CHECK_EQUAL(json, expected);
    });
}

SEASTAR_TEST_CASE(to_json_single_column_lte) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk int, ck int, v vector<float, 3>, primary key(pk, ck))");

        auto restr = make_restrictions("pk=1 and ck<=75", e);
        auto json = get_restrictions_json(*restr, true);

        auto expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":1},{"type":"<=","lhs":"ck","rhs":75}],"allow_filtering":true})json";
        BOOST_CHECK_EQUAL(json, expected);
    });
}

SEASTAR_TEST_CASE(to_json_single_column_gte) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk int, ck int, v vector<float, 3>, primary key(pk, ck))");

        auto restr = make_restrictions("pk=1 and ck>=25", e);
        auto json = get_restrictions_json(*restr, true);

        auto expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":1},{"type":">=","lhs":"ck","rhs":25}],"allow_filtering":true})json";
        BOOST_CHECK_EQUAL(json, expected);
    });
}

SEASTAR_TEST_CASE(to_json_single_column_in) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk int, ck int, v vector<float, 3>, primary key(pk, ck))");

        auto restr = make_restrictions("pk=1 and ck in (1, 2, 3)", e);
        auto json = get_restrictions_json(*restr, true);

        auto expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":1},{"type":"IN","lhs":"ck","rhs":[1,2,3]}],"allow_filtering":true})json";
        BOOST_CHECK_EQUAL(json, expected);
    });
}

SEASTAR_TEST_CASE(to_json_string_value) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk text, ck int, v vector<float, 3>, primary key(pk, ck))");

        auto restr = make_restrictions("pk='hello'", e);
        auto json = get_restrictions_json(*restr, false);

        auto expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":"hello"}],"allow_filtering":false})json";
        BOOST_CHECK_EQUAL(json, expected);
    });
}

SEASTAR_TEST_CASE(to_json_multi_column_eq) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk int, ck1 int, ck2 int, v vector<float, 3>, primary key(pk, ck1, ck2))");

        auto restr = make_restrictions("pk=1 and (ck1, ck2)=(10, 20)", e);
        auto json = get_restrictions_json(*restr, true);

        auto expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":1},{"type":"()==()","lhs":["ck1","ck2"],"rhs":[10,20]}],"allow_filtering":true})json";
        BOOST_CHECK_EQUAL(json, expected);
    });
}

SEASTAR_TEST_CASE(to_json_multi_column_lt) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk int, ck1 int, ck2 int, v vector<float, 3>, primary key(pk, ck1, ck2))");

        auto restr = make_restrictions("pk=1 and (ck1, ck2)<(10, 20)", e);
        auto json = get_restrictions_json(*restr, true);

        auto expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":1},{"type":"()<()","lhs":["ck1","ck2"],"rhs":[10,20]}],"allow_filtering":true})json";
        BOOST_CHECK_EQUAL(json, expected);
    });
}

SEASTAR_TEST_CASE(to_json_multi_column_gt) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk int, ck1 int, ck2 int, v vector<float, 3>, primary key(pk, ck1, ck2))");

        auto restr = make_restrictions("pk=1 and (ck1, ck2)>(10, 20)", e);
        auto json = get_restrictions_json(*restr, true);

        auto expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":1},{"type":"()>()","lhs":["ck1","ck2"],"rhs":[10,20]}],"allow_filtering":true})json";
        BOOST_CHECK_EQUAL(json, expected);
    });
}

SEASTAR_TEST_CASE(to_json_multi_column_lte) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk int, ck1 int, ck2 int, v vector<float, 3>, primary key(pk, ck1, ck2))");

        auto restr = make_restrictions("pk=1 and (ck1, ck2)<=(10, 20)", e);
        auto json = get_restrictions_json(*restr, true);

        auto expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":1},{"type":"()<=()","lhs":["ck1","ck2"],"rhs":[10,20]}],"allow_filtering":true})json";
        BOOST_CHECK_EQUAL(json, expected);
    });
}

SEASTAR_TEST_CASE(to_json_multi_column_gte) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk int, ck1 int, ck2 int, v vector<float, 3>, primary key(pk, ck1, ck2))");

        auto restr = make_restrictions("pk=1 and (ck1, ck2)>=(10, 20)", e);
        auto json = get_restrictions_json(*restr, true);

        auto expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":1},{"type":"()>=()","lhs":["ck1","ck2"],"rhs":[10,20]}],"allow_filtering":true})json";
        BOOST_CHECK_EQUAL(json, expected);
    });
}

SEASTAR_TEST_CASE(to_json_multi_column_in) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk int, ck1 int, ck2 int, v vector<float, 3>, primary key(pk, ck1, ck2))");

        auto restr = make_restrictions("pk=1 and (ck1, ck2) in ((1, 2), (3, 4))", e);
        auto json = get_restrictions_json(*restr, true);

        auto expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":1},{"type":"()IN()","lhs":["ck1","ck2"],"rhs":[[1,2],[3,4]]}],"allow_filtering":true})json";
        BOOST_CHECK_EQUAL(json, expected);
    });
}

SEASTAR_TEST_CASE(to_json_multiple_restrictions) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk int, ck int, v vector<float, 3>, primary key(pk, ck))");

        auto restr = make_restrictions("pk=1 and ck>=10 and ck<100", e);
        auto json = get_restrictions_json(*restr, true);

        auto expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":1},{"type":">=","lhs":"ck","rhs":10},{"type":"<","lhs":"ck","rhs":100}],"allow_filtering":true})json";
        BOOST_CHECK_EQUAL(json, expected);
    });
}

SEASTAR_TEST_CASE(to_json_with_boolean_value) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk int, ck boolean, v vector<float, 3>, primary key(pk, ck))");

        auto restr = make_restrictions("ck=true", e);
        auto json = get_restrictions_json(*restr, true);

        auto expected = R"json({"restrictions":[{"type":"==","lhs":"ck","rhs":true}],"allow_filtering":true})json";
        BOOST_CHECK_EQUAL(json, expected);
    });
}

SEASTAR_TEST_CASE(to_json_bind_marker_partition_key) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk int, ck int, v vector<float, 3>, primary key(pk, ck))");

        auto restr = make_restrictions("pk=?", e);
        auto filter = statements::external_search::prepare_filter(*restr, false);

        std::vector<raw_value> bind_values = {raw_value::make_value(int32_type->decompose(42))};
        auto options = make_query_options(std::move(bind_values));
        auto json = rjson::print(filter.to_json(options));

        auto expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":42}],"allow_filtering":false})json";
        BOOST_CHECK_EQUAL(json, expected);
    });
}

SEASTAR_TEST_CASE(to_json_bind_marker_clustering_key) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk int, ck int, v vector<float, 3>, primary key(pk, ck))");

        auto restr = make_restrictions("pk=? and ck>?", e);
        auto filter = statements::external_search::prepare_filter(*restr, true);

        std::vector<raw_value> bind_values = {
            raw_value::make_value(int32_type->decompose(1)),
            raw_value::make_value(int32_type->decompose(50))};
        auto options = make_query_options(std::move(bind_values));
        auto json = rjson::print(filter.to_json(options));

        auto expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":1},{"type":">","lhs":"ck","rhs":50}],"allow_filtering":true})json";
        BOOST_CHECK_EQUAL(json, expected);
    });
}

SEASTAR_TEST_CASE(to_json_bind_marker_different_values) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk int, ck int, v vector<float, 3>, primary key(pk, ck))");

        auto restr = make_restrictions("pk=?", e);
        auto filter = statements::external_search::prepare_filter(*restr, false);

        std::vector<raw_value> bind_values1 = {raw_value::make_value(int32_type->decompose(100))};
        auto options1 = make_query_options(std::move(bind_values1));
        auto json1 = rjson::print(filter.to_json(options1));
        auto expected1 = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":100}],"allow_filtering":false})json";
        BOOST_CHECK_EQUAL(json1, expected1);

        std::vector<raw_value> bind_values2 = {raw_value::make_value(int32_type->decompose(200))};
        auto options2 = make_query_options(std::move(bind_values2));
        auto json2 = rjson::print(filter.to_json(options2));
        auto expected2 = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":200}],"allow_filtering":false})json";
        BOOST_CHECK_EQUAL(json2, expected2);
    });
}

SEASTAR_TEST_CASE(to_json_bind_marker_string_value) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk text, ck int, v vector<float, 3>, primary key(pk, ck))");

        auto restr = make_restrictions("pk=?", e);
        auto filter = statements::external_search::prepare_filter(*restr, false);

        std::vector<raw_value> bind_values = {raw_value::make_value(utf8_type->decompose("hello_world"))};
        auto options = make_query_options(std::move(bind_values));
        auto json = rjson::print(filter.to_json(options));

        auto expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":"hello_world"}],"allow_filtering":false})json";
        BOOST_CHECK_EQUAL(json, expected);
    });
}

SEASTAR_TEST_CASE(to_json_mixed_literals_and_bind_markers) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk int, ck int, v vector<float, 3>, primary key(pk, ck))");

        auto restr = make_restrictions("pk=1 and ck>?", e);
        auto filter = statements::external_search::prepare_filter(*restr, true);

        std::vector<raw_value> bind_values = {raw_value::make_value(int32_type->decompose(25))};
        auto options = make_query_options(std::move(bind_values));
        auto json = rjson::print(filter.to_json(options));

        auto expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":1},{"type":">","lhs":"ck","rhs":25}],"allow_filtering":true})json";
        BOOST_CHECK_EQUAL(json, expected);
    });
}

SEASTAR_TEST_CASE(to_json_bind_marker_in_list) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk int, ck int, v vector<float, 3>, primary key(pk, ck))");

        auto restr = make_restrictions("pk=1 and ck in ?", e);
        auto filter = statements::external_search::prepare_filter(*restr, true);

        auto list_type = list_type_impl::get_instance(int32_type, true);
        auto list_val = make_list_value(list_type, {data_value(10), data_value(20), data_value(30)});

        std::vector<raw_value> bind_values = {raw_value::make_value(list_val.serialize_nonnull())};
        auto options = make_query_options(std::move(bind_values));
        auto json = rjson::print(filter.to_json(options));

        auto expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":1},{"type":"IN","lhs":"ck","rhs":[10,20,30]}],"allow_filtering":true})json";
        BOOST_CHECK_EQUAL(json, expected);
    });
}

SEASTAR_TEST_CASE(to_json_bind_marker_multi_column) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk int, ck1 int, ck2 int, v vector<float, 3>, primary key(pk, ck1, ck2))");

        auto restr = make_restrictions("pk=1 and (ck1, ck2)>?", e);
        auto filter = statements::external_search::prepare_filter(*restr, true);

        auto tuple_type = tuple_type_impl::get_instance({int32_type, int32_type});
        auto tuple_val = make_tuple_value(tuple_type, {data_value(10), data_value(20)});

        std::vector<raw_value> bind_values = {raw_value::make_value(tuple_val.serialize_nonnull())};
        auto options = make_query_options(std::move(bind_values));
        auto json = rjson::print(filter.to_json(options));

        auto expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":1},{"type":"()>()","lhs":["ck1","ck2"],"rhs":[10,20]}],"allow_filtering":true})json";
        BOOST_CHECK_EQUAL(json, expected);
    });
}

SEASTAR_TEST_CASE(to_json_no_bind_markers_uses_cache) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk int, ck int, v vector<float, 3>, primary key(pk, ck))");

        auto restr = make_restrictions("pk=42", e);
        auto filter = statements::external_search::prepare_filter(*restr, false);

        auto options1 = query_options({});
        auto json1 = rjson::print(filter.to_json(options1));

        std::vector<raw_value> bind_values = {raw_value::make_value(int32_type->decompose(999))};
        auto options2 = query_options(db::consistency_level::ONE, raw_value_vector_with_unset(std::move(bind_values)), query_options::specific_options::DEFAULT);
        auto json2 = rjson::print(filter.to_json(options2));

        auto expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":42}],"allow_filtering":false})json";
        BOOST_CHECK_EQUAL(json1, expected);
        BOOST_CHECK_EQUAL(json2, expected);
    });
}

SEASTAR_TEST_CASE(to_json_nonpure_function_evaluated_per_query) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk int, ck timeuuid, v vector<float, 3>, primary key(pk, ck))");

        auto restr = make_restrictions("pk=1 and ck<now()", e);
        auto filter = statements::external_search::prepare_filter(*restr, false);

        auto json1 = rjson::print(filter.to_json(query_options({})));
        auto json2 = rjson::print(filter.to_json(query_options({})));
        BOOST_CHECK_NE(json1, json2);
    });
}

SEASTAR_TEST_CASE(to_json_nonprimary_key_eq) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk int, ck int, r int, v vector<float, 3>, primary key(pk, ck))");

        auto restr = make_restrictions("pk=1 and r=42", e);
        auto json = get_restrictions_json(*restr, true);

        auto expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":1},{"type":"==","lhs":"r","rhs":42}],"allow_filtering":true})json";
        BOOST_CHECK_EQUAL(json, expected);
    });
}

SEASTAR_TEST_CASE(to_json_nonprimary_key_range) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk int, ck int, r int, v vector<float, 3>, primary key(pk, ck))");

        auto restr = make_restrictions("pk=1 and r>10 and r<100", e);
        auto json = get_restrictions_json(*restr, true);

        auto expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":1},{"type":">","lhs":"r","rhs":10},{"type":"<","lhs":"r","rhs":100}],"allow_filtering":true})json";
        BOOST_CHECK_EQUAL(json, expected);
    });
}

SEASTAR_TEST_CASE(to_json_nonprimary_key_bind_marker) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk int, ck int, r int, v vector<float, 3>, primary key(pk, ck))");

        auto restr = make_restrictions("pk=1 and r=?", e);
        auto filter = statements::external_search::prepare_filter(*restr, true);

        std::vector<raw_value> bind_values = {raw_value::make_value(int32_type->decompose(99))};
        auto options = make_query_options(std::move(bind_values));
        auto json = rjson::print(filter.to_json(options));

        auto expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":1},{"type":"==","lhs":"r","rhs":99}],"allow_filtering":true})json";
        BOOST_CHECK_EQUAL(json, expected);
    });
}

// Decimal and varint filter values must be serialized as JSON strings, not
// bare JSON numbers - to avoid precision loss.
SEASTAR_TEST_CASE(to_json_decimal) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk decimal, ck int, v vector<float, 3>, primary key(pk, ck))");

        // Basic literal value.
        auto restr = make_restrictions("pk=1.23", e);
        auto json = get_restrictions_json(*restr, false);
        auto expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":"1.23"}],"allow_filtering":false})json";
        BOOST_CHECK_EQUAL(json, expected);

        // Value exceeding double precision (more than 15-16 significant digits).
        restr = make_restrictions("pk=98765432109876543210.12345", e);
        json = get_restrictions_json(*restr, false);
        expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":"98765432109876543210.12345"}],"allow_filtering":false})json";
        BOOST_CHECK_EQUAL(json, expected);

        // Same value via bind marker.
        restr = make_restrictions("pk=?", e);
        auto filter = statements::external_search::prepare_filter(*restr, false);
        std::vector<raw_value> bind_values = {
            raw_value::make_value(decimal_type->decompose(big_decimal("98765432109876543210.12345")))};
        auto options = make_query_options(std::move(bind_values));
        json = rjson::print(filter.to_json(options));
        BOOST_CHECK_EQUAL(json, expected);

        // Integer decimal exceeding uint64_max (18446744073709551615).
        restr = make_restrictions("pk=98765432109876543210", e);
        json = get_restrictions_json(*restr, false);
        expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":"98765432109876543210"}],"allow_filtering":false})json";
        BOOST_CHECK_EQUAL(json, expected);

        // Exact representation: "1.230" (scale=3, unscaled=1230) must stay
        // "1.230", not be normalized to "1.23". These are different partition
        // keys because the wire format differs.
        restr = make_restrictions("pk=?", e);
        auto filter2 = statements::external_search::prepare_filter(*restr, false);
        std::vector<raw_value> bind_values2 = {
            raw_value::make_value(decimal_type->decompose(big_decimal("1.230")))};
        auto options2 = make_query_options(std::move(bind_values2));
        json = rjson::print(filter2.to_json(options2));
        expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":"1.230"}],"allow_filtering":false})json";
        BOOST_CHECK_EQUAL(json, expected);
    });
}

SEASTAR_TEST_CASE(to_json_varint) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk varint, ck int, v vector<float, 3>, primary key(pk, ck))");

        // Value exceeding uint64_max (18446744073709551615).
        auto restr = make_restrictions("pk=98765432109876543210", e);
        auto json = get_restrictions_json(*restr, false);
        auto expected = R"json({"restrictions":[{"type":"==","lhs":"pk","rhs":"98765432109876543210"}],"allow_filtering":false})json";
        BOOST_CHECK_EQUAL(json, expected);

        // Same value via bind marker.
        restr = make_restrictions("pk=?", e);
        auto filter = statements::external_search::prepare_filter(*restr, false);
        std::vector<raw_value> bind_values = {
            raw_value::make_value(varint_type->decompose(utils::multiprecision_int("98765432109876543210")))};
        auto options = make_query_options(std::move(bind_values));
        json = rjson::print(filter.to_json(options));
        BOOST_CHECK_EQUAL(json, expected);
    });
}

// `single_column_restriction_to_prepared` throws when the operator is not
// supported for serialization (e.g. LIKE is valid CQL but has no JSON filter
// representation).
SEASTAR_TEST_CASE(prepare_filter_throws_on_unsupported_single_column_operator) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk int, ck int, s text, v vector<float, 3>, primary key(pk, ck))");

        auto restr = make_restrictions("pk=1 AND s LIKE 'abc%'", e);
        BOOST_CHECK_EXCEPTION(
            statements::external_search::prepare_filter(*restr, true),
            exceptions::invalid_request_exception,
            exception_predicate::message_contains("Unsupported operator in restriction on column s"));
    });
}

// Regression test: `binary_operator_to_prepared` used to silently drop
// restrictions whose LHS was a subscript expression (e.g. map_col['key']),
// causing the filter to be omitted from vector ANN queries instead of
// reporting an error.
SEASTAR_TEST_CASE(prepare_filter_throws_on_map_subscript_restriction) {
    return do_with_cql_env_thread([](cql_test_env& e) {
        cquery_nofail(e, "create table ks.t(pk text, metadata_s map<text, text>, v vector<float, 3>, primary key(pk))");

        auto restr = make_restrictions("metadata_s['source']='docs'", e);
        BOOST_CHECK_EXCEPTION(
            statements::external_search::prepare_filter(*restr, true),
            exceptions::invalid_request_exception,
            exception_predicate::message_contains("Unsupported restriction"));
    });
}

BOOST_AUTO_TEST_SUITE_END()
