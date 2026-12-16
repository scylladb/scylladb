/*
 * Copyright (C) 2016-present ScyllaDB
 *
 * Modified by ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

export module scylla:cql3.util;

import std.compat;
import :seastarx;
import :schema.schema;
import :cql3.column_identifier;
import :cql3.cql3_type;
import :cql3.dialect;
import :types.types;
import :utils.small_vector;
import :utils.chunked_vector;
import :utils.mutable_view;
import :bytes_fwd;
import :bytes;

export {

namespace utils {
template <mutable_view> class chunked_string_basic_view;
using chunked_string_view = chunked_string_basic_view<mutable_view::no>;
}

namespace cql3 {

extern "C++" class cql_config;
extern "C++" class query_options;
extern "C++" class attributes;

namespace expr {
extern "C++" class expression;
}

namespace statements::raw {
extern "C++" class parsed_statement;
extern "C++" class select_statement;
}

namespace util {

// Type-erased entry points into the CQL parser. They keep the generated parser,
// and with it the ANTLR3 runtime, out of the translation units that only need
// to parse something. See cql3/parser.hh for direct access to the parser.

std::unique_ptr<statements::raw::parsed_statement> parse_statement(utils::chunked_string_view cql, dialect d);

std::vector<std::unique_ptr<statements::raw::parsed_statement>> parse_statements(utils::chunked_string_view cql, dialect d);

std::unique_ptr<statements::raw::select_statement> parse_select_statement(utils::chunked_string_view cql, dialect d);

expr::expression parse_term(utils::chunked_string_view cql, dialect d);

::shared_ptr<column_identifier::raw> parse_column_identifier(utils::chunked_string_view cql, dialect d);

// Parses a type as stored in the schema tables (the parser's comparator_type
// rule in internal mode).
::shared_ptr<cql3_type::raw> parse_internal_type(utils::chunked_string_view cql, dialect d);

sstring relations_to_where_clause(const expr::expression& e);

expr::expression where_clause_to_relations(const std::string_view& where_clause, dialect d);

sstring rename_columns_in_where_clause(const std::string_view& where_clause, std::vector<std::pair<::shared_ptr<column_identifier>, ::shared_ptr<column_identifier>>> renames, dialect d);

/// build a CQL "select" statement with the desired parameters.
/// If select_all_columns==true, all columns are selected and the value of
/// selected_columns is ignored.
extern "C++" std::unique_ptr<cql3::statements::raw::select_statement> build_select_statement(
        const std::string_view& cf_name,
        const std::string_view& where_clause,
        bool select_all_columns,
        const utils::chunked_vector<column_definition>& selected_columns);

/// maybe_quote() takes an identifier - the name of a column, table or
/// keyspace name - and transforms it to a string which can be used in CQL
/// commands. Namely, if the identifier is not entirely lower-case (including
/// digits and underscores), it needs to be quoted to be represented in CQL.
/// Without this quoting, CQL folds uppercase letters to lower case, and
/// forbids non-alpha-numeric characters in identifier names.
/// Quoting involves wrapping the string in double-quotes ("). A double-quote
/// character itself is quoted by doubling it.
/// maybe_quote() also quotes reserved CQL keywords (e.g., "to", "where")
/// but doesn't quote *unreserved* keywords (like ttl, int or as).
/// Note that this means that if new reserved keywords are added to the
/// parser, a saved output of maybe_quote() may no longer be parsable by
/// parser. To avoid this forward-compatibility issue, use quote() instead
/// of maybe_quote() - to unconditionally quote an identifier even if it is
/// lowercase and not (yet) a keyword.
sstring maybe_quote(const std::string_view s);

/// quote() takes an identifier - the name of a column, table or keyspace -
/// and transforms it to a string which can be safely used in CQL commands.
/// Quoting involves wrapping the name in double-quotes ("). A double-quote
/// character itself is quoted by doubling it.
/// Quoting is necessary when the identifier contains non-alpha-numeric
/// characters, when it contains uppercase letters (which will be folded to
/// lowercase if not quoted), or when the identifier is one of many CQL
/// keywords. But it's allowed - and easier - to just unconditionally
/// quote the identifier name in CQL, so that is what this function does does.
sstring quote(const std::string_view s);

/// single_quote() takes a string and transforms it to a string 
/// which can be safely used in CQL commands.
/// Single quoting involves wrapping the name in single-quotes ('). A sigle-quote
/// character itself is quoted by doubling it.
/// Single quoting is necessary for dates, IP addresses or string literals.
sstring single_quote(const std::string_view s);

// Check whether timestamp is not too far in the future as this probably
// indicates its incorrectness (for example using other units than microseconds).
void validate_timestamp(const cql_config& cql_cfg, const query_options& options, const std::unique_ptr<attributes>& attrs);

template<typename T>
std::vector<T> to_vector(const std::vector<data_value>& values) {
    std::vector<T> ann_vector;
    ann_vector.reserve(values.size());
    std::ranges::transform(values, std::back_inserter(ann_vector), [](const auto& v) { return value_cast<T>(v); });
    return ann_vector;
}

} // namespace util

} // namespace cql3

} // export
