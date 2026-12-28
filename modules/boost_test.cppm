/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

// C++20 module interface unit for Boost.Test.
//
// Modules don't export macros, so a test gets them from boost_test_macros.hh,
// which the build generates from this file's includes (see
// scripts/extract-module-macros.py):
//
//   #include "boost_test_macros.hh"
//   import boost.test;
//
// It isn't a partition of the boost module, so that only tests link the test
// framework.

module;

#include "import_std.hh"

#include <boost/test/unit_test.hpp>
#include <boost/test/data/test_case.hpp>
#include <boost/test/framework.hpp>
#include <boost/test/tools/output_test_stream.hpp>
#include <boost/test/tree/traverse.hpp>
#include <boost/test/tree/visitor.hpp>

export module boost.test;

export namespace boost::unit_test {

using unit_test::const_string;
using unit_test::data::operator+;
using unit_test::expected_failures;
using unit_test::global_fixture;
using unit_test::label;
using unit_test::lazy_ostream;
using unit_test::log_level;
using unit_test::operator<<;
using unit_test::precondition;
using unit_test::test_case;
using unit_test::test_suite;
using unit_test::test_tree_visitor;
using unit_test::test_unit;
using unit_test::test_unit_id;
using unit_test::traverse_test_tree;
using unit_test::unit_test_main;

}

export namespace boost::unit_test::data {

using data::make;
using data::operator==;
using data::operator!=;
using data::operator<;
using data::operator<=;
using data::operator>;
using data::operator>=;
using data::operator<<;
using data::operator*;
using data::operator+;

}

export namespace boost::unit_test::framework {

using framework::current_test_case;
using framework::current_test_unit;
using framework::finalize_setup_phase;
using framework::master_test_suite;
using framework::test_in_progress;

}

export namespace boost::test_tools {

using test_tools::assertion_result;
using test_tools::check_is_close_t;
using test_tools::check_is_small_t;
using test_tools::output_test_stream;
using test_tools::per_element;
using test_tools::tolerance;
using test_tools::operator<<;

}

// Not for direct use: the macros expand to these, in the test's translation
// unit.
export namespace boost {

using boost::ignore_unused;
using boost::wrap_stringstream;
using boost::operator<<;

}

export namespace boost::unit_test {

using unit_test::make_test_case;
using unit_test::log_messages;
using unit_test::readonly_property;
using unit_test::setup_conditional;
using unit_test::teardown_conditional;
using unit_test::unit_test_log_t;

// Boost defines this one with internal linkage, so it can't be exported.
inline unit_test_log_t& unit_test_log = unit_test_log_t::instance();

}

export namespace boost::unit_test::ut_detail {

using ut_detail::auto_test_unit_registrar;
using ut_detail::nil_t;
using ut_detail::template_test_case_gen;
using ut_detail::global_configuration_impl;
using ut_detail::global_fixture_impl;

}

export namespace boost::unit_test::decorator {

using decorator::base;
using decorator::collector_t;
using decorator::stack_decorator;

}

export namespace boost::unit_test::framework {

using framework::add_context;

}

export namespace boost::math::fpc {

using fpc::percent_tolerance;
using fpc::operator<<;

}

export namespace boost::unit_test::log {

using log::begin;
using log::end;

}

export namespace boost::unit_test::data::ds_detail {

using ds_detail::make_test_case_gen;
using ds_detail::seed;

}

export namespace boost::test_tools::assertion {

using assertion::seed;

}

export namespace boost::test_tools::tt_detail {

using tt_detail::check_frwd;
using tt_detail::check_type;
using tt_detail::context_frame;
using tt_detail::assertion_evaluate;
using tt_detail::assertion_text;
using tt_detail::assertion_type;
using tt_detail::bitwise_equal_impl;
using tt_detail::is_defined_impl;
using tt_detail::operator<<;
using tt_detail::equal_coll_impl;
using tt_detail::equal_impl_frwd;
using tt_detail::ge_impl;
using tt_detail::gt_impl;
using tt_detail::le_impl;
using tt_detail::lt_impl;
using tt_detail::ne_impl;
using tt_detail::print_log_value;
using tt_detail::print_helper;
using tt_detail::report_assertion;
using tt_detail::tool_level;
using enum tt_detail::check_type;
using enum tt_detail::tool_level;

}

// BOOST_AUTO_TEST_CASE derives from it, unless a suite's fixture hides it.
export using ::BOOST_AUTO_TEST_CASE_FIXTURE;
