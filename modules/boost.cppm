/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

// C++20 module for Boost.
//
// This is one module rather than a partition per library because each
// partition would carry its own copy of the standard library's declarations,
// and every importer would load all the copies.

module;

#include "import_std.hh"

// algorithm
#include <boost/algorithm/string.hpp>
#include <boost/algorithm/string/split.hpp>
#include <boost/algorithm/string/classification.hpp>
#include <boost/algorithm/string/replace.hpp>
#include <boost/algorithm/string/predicate.hpp>
#include <boost/algorithm/string/erase.hpp>
#include <boost/algorithm/string/trim_all.hpp>
#include <boost/algorithm/string/case_conv.hpp>
#include <boost/algorithm/string/trim.hpp>
#include <boost/algorithm/cxx11/is_sorted.hpp>
#include <boost/algorithm/cxx11/iota.hpp>
#include <boost/algorithm/string/join.hpp>

// container
#include <boost/container/static_vector.hpp>
#include <boost/container/deque.hpp>

// intrusive
#include <boost/intrusive/list.hpp>
#include <boost/intrusive/slist.hpp>
#include <boost/intrusive/set.hpp>
#include <boost/intrusive/unordered_set.hpp>
#include <boost/intrusive/parent_from_member.hpp>

// range
#include <boost/range/join.hpp>
#include <boost/range/combine.hpp>
#include <boost/range/irange.hpp>
#include <boost/range/size.hpp>
#include <boost/range/numeric.hpp>
#include <boost/range/iterator_range_core.hpp>
#include <boost/range/algorithm.hpp>
#include <boost/range/algorithm/copy.hpp>
#include <boost/range/algorithm/equal.hpp>
#include <boost/range/algorithm/for_each.hpp>
#include <boost/range/algorithm/heap_algorithm.hpp>
#include <boost/range/algorithm/reverse.hpp>
#include <boost/range/algorithm/set_algorithm.hpp>
#include <boost/range/algorithm/unique.hpp>
#include <boost/range/algorithm/find_end.hpp>
#include <boost/range/algorithm/partition.hpp>
#include <boost/range/algorithm_ext.hpp>
#include <boost/range/algorithm_ext/push_back.hpp>
#include <boost/range/adaptor/transformed.hpp>
#include <boost/range/adaptor/map.hpp>

// multiprecision
#include <climits>

#include <boost/multiprecision/cpp_int.hpp>

// regex
#include <boost/regex.hpp>
#include <boost/regex/icu.hpp>

// icl
#include <boost/icl/interval.hpp>
#include <boost/icl/interval_map.hpp>
#include <boost/icl/interval_set.hpp>

// program_options
#include <boost/program_options.hpp>

// outcome
#include <boost/outcome/bad_access.hpp>
#include <boost/outcome/basic_result.hpp>
#include <boost/outcome/config.hpp>
#include <boost/outcome/policy/base.hpp>
#include <boost/outcome/std_result.hpp>

// signals2
#include <boost/signals2/connection.hpp>
#include <boost/signals2/signal_type.hpp>
#include <boost/signals2/dummy_mutex.hpp>

// misc
#include <boost/lexical_cast.hpp>
#include <boost/functional/hash.hpp>
#include <boost/date_time/posix_time/posix_time.hpp>
#include <boost/date_time/c_local_time_adjustor.hpp>
#include <boost/date_time/gregorian/gregorian_types.hpp>
#include <boost/date_time/gregorian/greg_date.hpp>
#include <boost/dynamic_bitset.hpp>
#include <boost/io/ios_state.hpp>
#include <boost/iterator/transform_iterator.hpp>
#include <boost/iterator/counting_iterator.hpp>
#include <boost/locale/encoding_utf.hpp>
#include <boost/locale/encoding.hpp>
#include <boost/make_shared.hpp>
#include <boost/smart_ptr/intrusive_ptr.hpp>
#include <boost/circular_buffer.hpp>
#include <boost/heap/binomial_heap.hpp>
#include <boost/implicit_cast.hpp>
#include <boost/mp11/algorithm.hpp>
#include <boost/units/detail/utility.hpp>
#include <boost/variant/variant.hpp>
#include <boost/any.hpp>
#include <boost/accumulators/accumulators.hpp>
#include <boost/accumulators/statistics/stats.hpp>
#include <boost/accumulators/statistics/max.hpp>
#include <boost/accumulators/statistics/mean.hpp>
#include <boost/accumulators/statistics/p_square_quantile.hpp>
#include <boost/accumulators/statistics/extended_p_square.hpp>
#include <boost/accumulators/statistics/extended_p_square_quantile.hpp>
#include <boost/accumulators/framework/accumulator_set.hpp>
#include <boost/accumulators/framework/features.hpp>
#include <boost/accumulators/statistics/error_of_mean.hpp>
#include <boost/version.hpp>
#include <boost/move/detail/placement_new.hpp>

export module boost;

// algorithm

export namespace boost {
    // boost/algorithm/string — brought into boost:: by the library
    using boost::split;
    using boost::is_any_of;
    using boost::iequals;
    using boost::equals;
    using boost::trim;
    using boost::trim_copy;
    using boost::trim_all;
    using boost::to_lower;
    using boost::to_lower_copy;
    using boost::to_upper;
    using boost::to_upper_copy;
    using boost::erase_all;
    using boost::replace_all;
    using boost::replace_all_copy;
    using boost::token_compress_on;

    namespace algorithm {
        using boost::algorithm::split;
        using boost::algorithm::is_any_of;
        using boost::algorithm::iequals;
        using boost::algorithm::replace_all;
        using boost::algorithm::replace_all_copy;
        using boost::algorithm::erase_all;
        using boost::algorithm::to_lower;
        using boost::algorithm::trim;
        using boost::algorithm::iota;
        using boost::algorithm::join;
    }
}

// container

export namespace boost::container {
    using boost::container::static_vector;
    using boost::container::deque;
}

using ::operator new;

// intrusive

export namespace boost::intrusive {
    using boost::intrusive::list;
    using boost::intrusive::list_base_hook;
    using boost::intrusive::list_member_hook;
    using boost::intrusive::slist;
    using boost::intrusive::slist_member_hook;
    using boost::intrusive::set;
    using boost::intrusive::multiset;
    using boost::intrusive::set_member_hook;
    using boost::intrusive::unordered_set;
    using boost::intrusive::unordered_set_base_hook;
    using boost::intrusive::store_hash;
    using boost::intrusive::power_2_buckets;
    using boost::intrusive::compare_hash;
    using boost::intrusive::bucket_traits;
    using boost::intrusive::equal;
    using boost::intrusive::hash;
    using boost::intrusive::member_hook;
    using boost::intrusive::base_hook;
    using boost::intrusive::constant_time_size;
    using boost::intrusive::link_mode;
    using boost::intrusive::link_mode_type;
    using boost::intrusive::auto_unlink;
    using boost::intrusive::normal_link;
    using boost::intrusive::cache_last;
    using boost::intrusive::compare;
    using boost::intrusive::get_parent_from_member;
}

export namespace boost::intrusive::detail {
    using boost::intrusive::detail::destructor_impl;
}

// range

export namespace boost {
    using boost::get;
    using boost::join;
    using boost::combine;
    using boost::irange;
    using boost::size;
    using boost::make_iterator_range;
    using boost::copy_range;
    using boost::unique;
    using boost::reverse;
    using boost::equal;
    using boost::for_each;
    using boost::set_intersection;
    using boost::partition;

    namespace range {
        using boost::range::join;
        using boost::range::combine;
        using boost::range::copy;
        using boost::range::find_end;
        using boost::range::partition;
    }

    // boost::adaptors::{transformed,map_values,map_keys} are const objects
    // declared in an unnamed namespace and so have internal linkage;
    // they cannot be re-exported through `using`.  Provide externally-
    // linked replicas under a `_v` suffix so importer TUs can reach them
    // without falling back to textual includes of <boost/range/adaptor/*.hpp>.
    namespace adaptors {
        inline const range_detail::forwarder<range_detail::transform_holder> transformed_v{};
        inline const range_detail::map_values_forwarder map_values_v{};
        inline const range_detail::map_keys_forwarder map_keys_v{};
    }

    // operator| for the adaptors lives in boost::range_detail; re-export
    // it so ADL through the holder types finds it in importer TUs.
    namespace range_detail {
        using boost::range_detail::operator|;
    }

    // Postfix operator++ for iterator_facade-derived iterators (such as the
    // one boost::irange returns) is a namespace-scope function template in
    // boost::iterators, so ADL in an importer TU only finds it if exported.
    namespace iterators {
        using boost::iterators::operator++;
    }
}

// multiprecision

export namespace boost::multiprecision {
    using boost::multiprecision::cpp_int;
    using boost::multiprecision::limb_type;

    // boost::multiprecision::bits_per_limb is a non-inline `constexpr`
    // variable, so it has internal linkage and cannot be re-exported from
    // a module.  Provide an externally-linked replica under a different
    // name so importer TUs can reach it without falling back to a textual
    // include of <boost/multiprecision/cpp_int.hpp>.
    inline constexpr std::size_t bits_per_limb_v =
        sizeof(limb_type) * CHAR_BIT;
    using boost::multiprecision::cpp_rational;
    using boost::multiprecision::uint128_t;
    using boost::multiprecision::pow;
    using boost::multiprecision::abs;
    using boost::multiprecision::sign;
    using boost::multiprecision::msb;
    using boost::multiprecision::export_bits;
    using boost::multiprecision::import_bits;
    using boost::multiprecision::numerator;
    using boost::multiprecision::denominator;
    using boost::multiprecision::operator+;
    using boost::multiprecision::operator-;
    using boost::multiprecision::operator*;
    using boost::multiprecision::operator/;
    using boost::multiprecision::operator%;
    using boost::multiprecision::operator==;
    using boost::multiprecision::operator!=;
    using boost::multiprecision::operator<;
    using boost::multiprecision::operator>;
    using boost::multiprecision::operator<=;
    using boost::multiprecision::operator>=;
    using boost::multiprecision::operator<<;
    using boost::multiprecision::operator>>;
    using boost::multiprecision::operator&;
    using boost::multiprecision::operator|;
    using boost::multiprecision::operator^;

    // bits_per_limb is a constexpr variable with internal linkage in
    // Boost, so it cannot be exported from a module.  It remains
    // available through textual #include in headers.
}

// boost::multiprecision::backends::cpp_int_backend::do_assign_float<F> is
// instantiated whenever an importer constructs or assigns to a cpp_int from
// an arithmetic type.  Its body calls `eval_left_shift(*this, ...)` and
// `eval_right_shift(*this, ...)` *unqualified*, relying on ADL through
// cpp_int_backend's namespace (boost::multiprecision::backends).  Unlike
// eval_add / eval_subtract — which the same function pulls in with explicit
// `using default_ops::eval_*;` declarations — the shift helpers have no
// such using-declaration in Boost.  With a textual include the corresponding
// overloads in boost::multiprecision::backends are simply visible at the
// instantiation point, but with `import boost;` clang fails ADL on them
// (likely a clang/modules reachability limitation for entities declared in
// the global module fragment).  Re-exporting the shift helpers (and the
// add/subtract counterparts for symmetry) from the partition makes them
// reachable to ADL in importer translation units.
export namespace boost::multiprecision::backends {
    using boost::multiprecision::backends::eval_abs;
    using boost::multiprecision::backends::eval_add;
    using boost::multiprecision::backends::eval_bit_flip;
    using boost::multiprecision::backends::eval_bit_set;
    using boost::multiprecision::backends::eval_bit_test;
    using boost::multiprecision::backends::eval_bit_unset;
    using boost::multiprecision::backends::eval_bitwise_and;
    using boost::multiprecision::backends::eval_bitwise_or;
    using boost::multiprecision::backends::eval_bitwise_xor;
    using boost::multiprecision::backends::eval_complement;
    using boost::multiprecision::backends::eval_convert_to;
    using boost::multiprecision::backends::eval_decrement;
    using boost::multiprecision::backends::eval_divide;
    using boost::multiprecision::backends::eval_eq;
    using boost::multiprecision::backends::eval_gcd;
    using boost::multiprecision::backends::eval_get_sign;
    using boost::multiprecision::backends::eval_gt;
    using boost::multiprecision::backends::eval_increment;
    using boost::multiprecision::backends::eval_integer_modulus;
    using boost::multiprecision::backends::eval_is_zero;
    using boost::multiprecision::backends::eval_lcm;
    using boost::multiprecision::backends::eval_left_shift;
    using boost::multiprecision::backends::eval_lsb;
    using boost::multiprecision::backends::eval_lt;
    using boost::multiprecision::backends::eval_modulus;
    using boost::multiprecision::backends::eval_msb;
    using boost::multiprecision::backends::eval_multiply;
    using boost::multiprecision::backends::eval_qr;
    using boost::multiprecision::backends::eval_right_shift;
    using boost::multiprecision::backends::eval_subtract;
    using boost::multiprecision::backends::divide_unsigned_helper;
}

// regex

export namespace boost {
    using boost::regex;
    using boost::smatch;
    using boost::cmatch;
    using boost::match_results;
    using boost::regex_match;
    using boost::regex_search;
    using boost::regex_replace;
    using boost::regex_error;
    using boost::sregex_iterator;
    using boost::sub_match;
    using boost::operator<<;

    // ICU support
    using boost::u32regex;
    using boost::make_u32regex;
    using boost::u32regex_match;

    namespace regex_constants {
        using boost::regex_constants::match_continuous;
        using boost::regex_constants::icase;
    }
}

// icl

export namespace boost::icl {
    using boost::icl::interval_map;
    using boost::icl::interval_set;
    using boost::icl::interval;
    using boost::icl::left_open_interval;

    // Combiners / policies
    using boost::icl::partial_absorber;
    using boost::icl::inplace_max;
    using boost::icl::inter_section;

    // Free functions
    using boost::icl::is_left_closed;
    using boost::icl::is_right_closed;
    using boost::icl::contains;
    using boost::icl::within;

    // Bounds
    using boost::icl::interval_bounds;

    // Operators on interval_map / interval_set (must be re-exported for
    // unqualified-name lookup in importers).
    using boost::icl::operator+=;
    using boost::icl::operator-=;
    using boost::icl::operator&=;
    using boost::icl::operator|=;
    using boost::icl::operator==;
    using boost::icl::operator!=;
    using boost::icl::operator<<;
}

// program_options

export namespace boost::program_options {
    using boost::program_options::variables_map;
    using boost::program_options::options_description;
    using boost::program_options::options_description_easy_init;
    using boost::program_options::positional_options_description;
    using boost::program_options::parsed_options;
    using boost::program_options::option_description;
    using boost::program_options::variable_value;
    using boost::program_options::value_semantic;

    // Free functions
    using boost::program_options::value;
    using boost::program_options::bool_switch;
    using boost::program_options::store;
    using boost::program_options::notify;
    using boost::program_options::command_line_parser;
    using boost::program_options::parse_command_line;
    using boost::program_options::parse_config_file;

    using boost::program_options::option;
    using boost::program_options::typed_value;

    // Exceptions
    using boost::program_options::invalid_option_value;
    using boost::program_options::error;

    namespace command_line_style {
        using boost::program_options::command_line_style::allow_long;
        using boost::program_options::command_line_style::allow_short;
        using boost::program_options::command_line_style::allow_dash_for_short;
        using boost::program_options::command_line_style::allow_slash_for_short;
        using boost::program_options::command_line_style::long_allow_adjacent;
        using boost::program_options::command_line_style::long_allow_next;
        using boost::program_options::command_line_style::short_allow_adjacent;
        using boost::program_options::command_line_style::short_allow_next;
        using boost::program_options::command_line_style::allow_sticky;
        using boost::program_options::command_line_style::allow_guessing;
        using boost::program_options::command_line_style::long_case_insensitive;
        using boost::program_options::command_line_style::short_case_insensitive;
        using boost::program_options::command_line_style::case_insensitive;
        using boost::program_options::command_line_style::allow_long_disguise;
        using boost::program_options::command_line_style::unix_style;
        using boost::program_options::command_line_style::default_style;
    }
}

// outcome

export namespace boost::outcome_v2 {
    using BOOST_OUTCOME_V2_NAMESPACE::success;
    using BOOST_OUTCOME_V2_NAMESPACE::failure;
    using BOOST_OUTCOME_V2_NAMESPACE::basic_result;
    using BOOST_OUTCOME_V2_NAMESPACE::is_basic_result;
    using BOOST_OUTCOME_V2_NAMESPACE::bad_result_access;

    namespace policy {
        using BOOST_OUTCOME_V2_NAMESPACE::policy::base;
    }
}

// signals2

export namespace boost::signals2 {
    using boost::signals2::signal_type;
    using boost::signals2::scoped_connection;
    using boost::signals2::dummy_mutex;

    namespace keywords {
        using boost::signals2::keywords::mutex_type;
    }
}

// misc

export namespace boost {
    // lexical_cast
    using boost::lexical_cast;
    using boost::bad_lexical_cast;

    // functional/hash
    using boost::hash;
    using boost::hash_combine;
    using boost::hash_value;

    // dynamic_bitset
    using boost::dynamic_bitset;

    // iterator
    using boost::transform_iterator;
    using boost::counting_iterator;
    using boost::make_transform_iterator;
    using boost::make_counting_iterator;

    // boost::iterator_facade defines its comparison/arithmetic operators
    // as hidden friends in namespace boost::iterators.  Re-export them so
    // ADL on a transform_iterator (etc.) value finds them in importer TUs.
    namespace iterators {
        using boost::iterators::operator==;
        using boost::iterators::operator!=;
        using boost::iterators::operator<;
        using boost::iterators::operator<=;
        using boost::iterators::operator>;
        using boost::iterators::operator>=;
        using boost::iterators::operator-;
        using boost::iterators::operator+;
    }

    // make_shared
    using boost::make_shared;

    // boost::intrusive_ptr and its comparison operators, which are
    // namespace-scope templates in boost.
    using boost::intrusive_ptr;
    using boost::get_pointer;
    using boost::static_pointer_cast;
    using boost::const_pointer_cast;
    using boost::dynamic_pointer_cast;
    using boost::operator==;
    using boost::operator!=;
    using boost::operator<;

    // circular_buffer
    using boost::circular_buffer;

    // implicit_cast
    using boost::implicit_cast;

    // variant
    using boost::variant;
    using boost::apply_visitor;
    using boost::static_visitor;

    // any
    using boost::any;
    using boost::any_cast;
    using boost::unsafe_any_cast;

    // typeindex (used by boost::any internally; the operators on
    // type_index_facade<> live in boost::typeindex, so they must be
    // re-exported for unqualified-name lookup in importers).
    namespace typeindex {
        using boost::typeindex::type_info;
        using boost::typeindex::type_id;
        using boost::typeindex::type_index;
        using boost::typeindex::stl_type_index;
        using boost::typeindex::operator==;
        using boost::typeindex::operator!=;
        using boost::typeindex::operator<;
        using boost::typeindex::operator<=;
        using boost::typeindex::operator>;
        using boost::typeindex::operator>=;
    }

    namespace posix_time {
        using boost::posix_time::ptime;
        using boost::posix_time::time_duration;
        using boost::posix_time::milliseconds;
        using boost::posix_time::from_time_t;
        using boost::posix_time::time_input_facet;
        using boost::posix_time::time_facet;
        using boost::posix_time::second_clock;
        using boost::posix_time::operator<<;
        using boost::posix_time::operator>>;
        using boost::posix_time::operator-;
        using boost::posix_time::operator+=;
        // boost::date_time::time_facet<ptime>::put() ends up calling
        // `to_tm(time_arg)` *unqualified*, where `time_arg` is a ptime, so
        // ADL searches boost::posix_time.  Same clang/modules reachability
        // limitation as boost::multiprecision::backends::eval_*: the
        // declaration in the GMF isn't found by ADL from an importer TU
        // unless we re-export it.
        using boost::posix_time::to_tm;
    }

    namespace gregorian {
        using boost::gregorian::date;
        using boost::gregorian::bad_year;
        // Counterpart to boost::posix_time::to_tm above: gregorian::to_tm is
        // called from inside posix_time::to_tm, again via ADL on a
        // gregorian::date argument.
        using boost::gregorian::to_tm;
    }

    namespace date_time {
        using boost::date_time::c_local_adjustor;
    }

    namespace io {
        using boost::io::ios_flags_saver;
    }

    namespace locale::conv {
        using boost::locale::conv::utf_to_utf;
        using boost::locale::conv::stop;
    }

    namespace heap {
        using boost::heap::binomial_heap;
        using boost::heap::compare;
        using boost::heap::allocator;
        using boost::heap::constant_time_size;
    }

    namespace mp11 {
        using boost::mp11::mp_with_index;
        using boost::mp11::mp_contains;
    }

    namespace units::detail {
        using boost::units::detail::demangle;
    }

    namespace accumulators {
        using boost::accumulators::accumulator_set;
        using boost::accumulators::features;
        using boost::accumulators::extractor;

        // boost::accumulators::extract::{mean,error_of} are const variables
        // with internal linkage and so cannot be re-exported through a
        // `using`-declaration.  Provide externally-linked replicas.
        inline constexpr extractor<tag::mean> mean_v{};
        template <class Feature>
        inline constexpr extractor<tag::error_of<Feature>> error_of_v{};

        namespace tag {
            using boost::accumulators::tag::mean;
            using boost::accumulators::tag::max;
            using boost::accumulators::tag::extended_p_square_quantile;
            using boost::accumulators::tag::error_of;
        }
    }
}

using ::operator new;

// Importers can use a specialization of a standard template only if it is
// declared here: as std comes from its own module, nothing else in this one
// refers to it. A missing numeric_limits would go unnoticed, as the unspecialized
// template says that everything is zero.
namespace std {
    template <typename T>
    struct hash<boost::intrusive_ptr<T>>;

    template <typename Block, typename AllocatorOrContainer>
    struct hash<boost::dynamic_bitset<Block, AllocatorOrContainer>>;

    template <std::size_t MinBits, std::size_t MaxBits, boost::multiprecision::cpp_integer_type SignType, boost::multiprecision::cpp_int_check_type Checked, class Allocator, boost::multiprecision::expression_template_option ExpressionTemplates>
    class numeric_limits<boost::multiprecision::number<boost::multiprecision::cpp_int_backend<MinBits, MaxBits, SignType, Checked, Allocator>, ExpressionTemplates>>;

    template <class IntBackend, boost::multiprecision::expression_template_option ExpressionTemplates>
    class numeric_limits<boost::multiprecision::number<boost::multiprecision::rational_adaptor<IntBackend>, ExpressionTemplates>>;
}
