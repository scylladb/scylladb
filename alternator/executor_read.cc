/*
 * Copyright 2019-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

// This file implements the Alternator read operations: GetItem, BatchGetItem,
// Query (including vector search) and Scan.
// Public entry points:
//   * executor::get_item()
//   * executor::batch_get_item()
//   * executor::scan()
//   * executor::query()
//   * executor::search_vectors()
// Major internal functions:
//   * do_query(): the common code for Query and Scan
// and a number of helper functions for parsing common parameters of read
// requests such as TableName, IndexName, Select, FilterExpression,
// ConsistentRead, ProjectionExpression, and more.

#include "alternator/executor.hh"
#include "alternator/executor_util.hh"
#include "alternator/conditions.hh"
#include "alternator/expressions.hh"
#include "alternator/consumed_capacity.hh"
#include "alternator/serialization.hh"
#include "alternator/attribute_path.hh"
#include "auth/permission.hh"
#include "cql3/selection/selection.hh"
#include "cql3/result_set.hh"
#include "db/tags/utils.hh"
#include "query/query-request.hh"
#include "schema/schema.hh"
#include "service/client_state.hh"
#include "service/pager/query_pagers.hh"
#include "service/storage_proxy.hh"
#include "index/secondary_index.hh"
#include "cql3/statements/index_target.hh"
#include "utils/assert.hh"
#include "utils/overloaded_functor.hh"
#include "utils/error_injection.hh"
#include "utils/base64.hh"
#include "vector_search/vector_store_client.hh"
#include "audit/audit.hh"
#include "view_info.hh"
#include <seastar/core/abort_on_expiry.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <boost/range/algorithm/find_end.hpp>
#include <charconv>
#include <stdexcept>

using namespace std::chrono_literals;

namespace alternator {

extern logging::logger elogger; // from executor.cc

// make_streamed_with_extra_array() is variant of make_streamed() above, which
// builds a streaming response (a function writing to an output stream) from a
// JSON object (rjson::value) but adds to it at the end an additional array.
// The extra array is given a separate chunked_vector to avoid putting it
// inside the rjson::value - because RapidJSON does contiguous allocations for
// arrays which we want to avoid for potentially long arrays in Query/Scan
// responses (see #23535).
// If we ever fix RapidJSON to avoid contiguous allocations for arrays, or
// replace it entirely (#24458), we can remove this function and the function
// rjson::print_with_extra_array() which it calls.
static body_writer make_streamed_with_extra_array(rjson::value&& value,
        std::string array_name, utils::chunked_vector<rjson::value>&& array) {
    return [value = std::move(value), array_name = std::move(array_name), array = std::move(array)](output_stream<char>&& _out) mutable -> future<> {
        auto out = std::move(_out);
        std::exception_ptr ex;
        try {
            co_await rjson::print_with_extra_array(value, array_name, array, out);
        } catch (...) {
            ex = std::current_exception();
        }
        co_await out.close();
        co_await rjson::destroy_gently(std::move(value));
        // TODO: can/should we also destroy the array gently?
        if (ex) {
            co_await coroutine::return_exception_ptr(std::move(ex));
        }
    };
}

// select_type represents how the Select parameter of Query/Scan selects what
// to return. It is also used by calculate_attrs_to_get() to know whether to
// return no attributes (count), or specific attributes.
enum class select_type { regular, count, projection };

// Check according to the request's "ConsistentRead" field, which consistency
// level we need to use for the read. The field can be True for strongly
// consistent reads, or False for eventually consistent reads, or if this
// field is absence, we default to eventually consistent reads.
// In Scylla, eventually-consistent reads are implemented as consistency
// level LOCAL_ONE, and strongly-consistent reads as LOCAL_QUORUM.
static db::consistency_level get_read_consistency(const rjson::value& request) {
    const rjson::value* consistent_read_value = rjson::find(request, "ConsistentRead");
    bool consistent_read = false;
    if (consistent_read_value && !consistent_read_value->IsNull()) {
        if (consistent_read_value->IsBool()) {
            consistent_read = consistent_read_value->GetBool();
        } else {
            throw api_error::validation("ConsistentRead flag must be a boolean");
        }
    }
    return consistent_read ? db::consistency_level::LOCAL_QUORUM : db::consistency_level::LOCAL_ONE;
}

// attrs_to_get saves for each top-level attribute an attrs_to_get_node,
// a hierarchy of subparts that need to be kept. The following function
// calculate_attrs_to_get() takes either AttributesToGet or
// ProjectionExpression parameters (having both is *not* allowed),
// and returns the list of cells we need to read, or a disengaged optional
// when *all* attributes are to be returned.
// However, in our current implementation, only top-level attributes are
// stored as separate cells - a nested document is stored serialized together
// (as JSON) in the same cell. So this function return a map - each key is the
// top-level attribute we will need need to read, and the value for each
// top-level attribute is the partial hierarchy (struct hierarchy_filter)
// that we will need to extract from that serialized JSON.
// For example, if ProjectionExpression lists a.b and a.c[2], we
// return one top-level attribute name, "a", with the value "{b, c[2]}".
static std::optional<attrs_to_get> calculate_attrs_to_get(const rjson::value& req, parsed::expression_cache& parsed_expression_cache, std::unordered_set<std::string>& used_attribute_names, select_type select = select_type::regular) {
    if (select == select_type::count) {
        // An empty map asks to retrieve no attributes. Note that this is
        // different from a disengaged optional which means retrieve all.
        return attrs_to_get();
    }
    // FIXME: also need to handle select_type::projection
    const bool has_attributes_to_get = req.HasMember("AttributesToGet");
    const bool has_projection_expression = req.HasMember("ProjectionExpression");
    if (has_attributes_to_get && has_projection_expression) {
        throw api_error::validation(
                format("GetItem does not allow both ProjectionExpression and AttributesToGet to be given together"));
    }
    if (has_attributes_to_get) {
        const rjson::value& attributes_to_get = req["AttributesToGet"];
        attrs_to_get ret;
        for (auto it = attributes_to_get.Begin(); it != attributes_to_get.End(); ++it) {
            attribute_path_map_add("AttributesToGet", ret, rjson::to_string(*it));
            validate_attr_name_length("AttributesToGet", it->GetStringLength(), false);
        }
        if (ret.empty()) {
            throw api_error::validation("Empty AttributesToGet is not allowed. Consider using Select=COUNT instead.");
        }
        return ret;
    } else if (has_projection_expression) {
        const rjson::value& projection_expression = req["ProjectionExpression"];
        const rjson::value* expression_attribute_names = rjson::find(req, "ExpressionAttributeNames");
        std::vector<parsed::path> paths_to_get;
        try {
            paths_to_get = parsed_expression_cache.parse_projection_expression(rjson::to_string_view(projection_expression));
        } catch(expressions_syntax_error& e) {
            throw api_error::validation(e.what());
        }
        resolve_projection_expression(paths_to_get, expression_attribute_names, used_attribute_names);
        attrs_to_get ret;
        for (const parsed::path& p : paths_to_get) {
            attribute_path_map_add("ProjectionExpression", ret, p);
        }
        return ret;
    }
    // A disengaged optional asks to read everything
    return std::nullopt;
}

// get_table_or_view() is similar to to get_table(), except it returns either
// a table or a materialized view from which to read, based on the TableName
// and optional IndexName in the request. Only requests like Query and Scan
// which allow IndexName should use this function.
// Besides the schema and its type, it returns the IndexName (empty when
// reading the base table), which refers to the request, so it is only valid
// as long as the request isn't modified or moved.
enum class table_or_view_type { base, lsi, gsi };
static std::tuple<schema_ptr, table_or_view_type, std::string_view>
get_table_or_view(service::storage_proxy& proxy, const rjson::value& request) {
    table_or_view_type type = table_or_view_type::base;
    std::string table_name = get_table_name(request);

    if (schema_ptr s = try_get_internal_table(proxy.data_dictionary(), table_name)) {
        return {s, type, {}};
    }

    std::string keyspace_name = executor::KEYSPACE_NAME_PREFIX + table_name;
    const rjson::value* index_name = rjson::find(request, "IndexName");
    std::string orig_table_name;
    if (index_name) {
        if (index_name->IsString()) {
            orig_table_name = std::move(table_name);
            table_name = view_name(orig_table_name, rjson::to_string_view(*index_name));
            type = table_or_view_type::gsi;
        } else {
            throw api_error::validation(
                    fmt::format("Non-string IndexName '{}'", rjson::to_string_view(*index_name)));
        }
        // If no tables for global indexes were found, the index may be local
        if (!proxy.data_dictionary().has_schema(keyspace_name, table_name)) {
            type = table_or_view_type::lsi;
            table_name = lsi_name(orig_table_name, rjson::to_string_view(*index_name));
        }
    }

    try {
        return { proxy.data_dictionary().find_schema(keyspace_name, table_name), type,
                index_name ? rjson::to_string_view(*index_name) : std::string_view() };
    } catch(data_dictionary::no_such_column_family&) {
        if (index_name) {
            // DynamoDB returns a different error depending on whether the
            // base table doesn't exist (ResourceNotFoundException) or it
            // does exist but the index does not (ValidationException).
            auto base_table = proxy.data_dictionary().try_find_table(keyspace_name, orig_table_name);
            if (base_table) {
                // If the given IndexName is a vector index, not a GSI or LSI,
                // give a more helpful message than just an index not found.
                if (base_table->schema()->has_index(rjson::to_sstring(*index_name))) {
                    throw api_error::validation(
                        fmt::format("IndexName '{}' is a vector index for table '{}. Use SearchVectors, not Query, on this index type.", rjson::to_string_view(*index_name), orig_table_name));
                }
                throw api_error::validation(
                    fmt::format("Requested resource not found: Index '{}' for table '{}'", rjson::to_string_view(*index_name), orig_table_name));
            } else {
                throw api_error::resource_not_found(
                    fmt::format("Requested resource not found: Table: {} not found", orig_table_name));
            }
        } else {
            throw api_error::resource_not_found(
                fmt::format("Requested resource not found: Table: {} not found", table_name));
        }
    }
}


// Parse the "Select" parameter of a Scan or Query operation, throwing a
// ValidationException in various forbidden combinations of options and
// finally returning one of three options:
// 1. regular - the default scan behavior of returning all or specific
//    attributes ("ALL_ATTRIBUTES" or "SPECIFIC_ATTRIBUTES").
// 2. count - just count the items ("COUNT")
// 3. projection - return projected attributes ("ALL_PROJECTED_ATTRIBUTES")
// An ValidationException is thrown when recognizing an invalid combination
// of options - such as ALL_PROJECTED_ATTRIBUTES for a base table, or
// SPECIFIC_ATTRIBUTES without ProjectionExpression or AttributesToGet.
static select_type parse_select(const rjson::value& request, table_or_view_type table_type) {
    const rjson::value* select_value = rjson::find(request, "Select");
    const bool has_attributes_to_get = request.HasMember("AttributesToGet");
    const bool has_projection_expression = request.HasMember("ProjectionExpression");
    if (!select_value) {
        // "Select" is not specified:
        // If ProjectionExpression or AttributesToGet are present,
        // then Select defaults to SPECIFIC_ATTRIBUTES:
        if (has_projection_expression || has_attributes_to_get) {
            return select_type::regular;
        }
        // Otherwise, "Select" defaults to ALL_ATTRIBUTES on a base table,
        // or ALL_PROJECTED_ATTRIBUTES on an index. This is explicitly
        // documented in the DynamoDB API reference.
        return table_type == table_or_view_type::base ?
            select_type::regular : select_type::projection;
    }
    if (!select_value->IsString()) {
        throw api_error::validation("Select parameter must be a string");
    }
    std::string_view select = rjson::to_string_view(*select_value);
    if (select == "SPECIFIC_ATTRIBUTES") {
        if (has_projection_expression || has_attributes_to_get) {
            return select_type::regular;
        }
        throw api_error::validation("Select=SPECIFIC_ATTRIBUTES requires AttributesToGet or ProjectionExpression");
    }
    if (has_projection_expression || has_attributes_to_get) {
        throw api_error::validation("AttributesToGet or ProjectionExpression require Select to be either SPECIFIC_ATTRIBUTES or missing");
    }
    if (select == "COUNT") {
        return select_type::count;
    }
    if (select == "ALL_ATTRIBUTES") {
        return select_type::regular;
    }
    if (select == "ALL_PROJECTED_ATTRIBUTES") {
        if (table_type == table_or_view_type::base) {
            throw api_error::validation("ALL_PROJECTED_ATTRIBUTES only allowed for indexes");
        }
        return select_type::projection;
    }
    throw api_error::validation(fmt::format("Unknown Select value '{}'. Allowed choices: ALL_ATTRIBUTES, SPECIFIC_ATTRIBUTES, ALL_PROJECTED_ATTRIBUTES, COUNT",
        select));
}

// For a Query or Scan of an index with KEYS_ONLY projection, decides
// whether the items must be read from the base table, because the request
// asks for attributes which the index does not project: Select=ALL_ATTRIBUTES,
// or SPECIFIC_ATTRIBUTES (AttributesToGet or ProjectionExpression) which
// include a non-key attribute. Returns the base table's schema if so, or
// nullptr if the index has all that the request asks for (or the request
// isn't on a KEYS_ONLY index). Only an LSI can read the items from the base
// table, because it shares the base table's partitions, so for a GSI such a
// request throws a ValidationException.
static schema_ptr keys_only_base_schema(service::storage_proxy& proxy, const schema_ptr& schema,
        table_or_view_type table_type, std::string_view index_name, select_type select,
        const std::optional<attrs_to_get>& attrs) {
    // Only select_type::regular (ALL_ATTRIBUTES or SPECIFIC_ATTRIBUTES) can
    // ask for attributes which the index doesn't have.
    if (table_type == table_or_view_type::base || select != select_type::regular || !projection_is_keys_only(*schema)) {
        return nullptr;
    }
    if (attrs) {
        // The view of a KEYS_ONLY index has only key columns, so an
        // attribute is projected if the view has a column for it.
        auto not_projected = std::ranges::find_if(*attrs, [&] (const auto& attr) {
            return !schema->get_column_definition(to_bytes(attr.first));
        });
        if (not_projected == attrs->end()) {
            return nullptr;
        }
        if (table_type == table_or_view_type::gsi) {
            throw api_error::validation(fmt::format("GSI {} does not project attribute '{}'. "
                    "Use Select=ALL_PROJECTED_ATTRIBUTES or restrict the query to projected attributes.",
                    index_name, not_projected->first));
        }
    } else if (table_type == table_or_view_type::gsi) {
        throw api_error::validation(fmt::format("Select=ALL_ATTRIBUTES is not supported on GSI {}, whose ProjectionType is KEYS_ONLY. "
                "Use Select=ALL_PROJECTED_ATTRIBUTES, or request only key attributes with ProjectionExpression or AttributesToGet.",
                index_name));
    }
    return proxy.data_dictionary().find_schema(schema->view_info()->base_id());
}

// "filter" represents a condition that can be applied to individual items
// read by a Query or Scan operation, to decide whether to keep the item.
// A filter is constructed from a Query or Scan request. This uses the
// relevant fields in the query (FilterExpression or QueryFilter/ScanFilter +
// ConditionalOperator). These fields are pre-checked and pre-parsed as much
// as possible, to ensure that later checking of many items is efficient.
class filter {
private:
    // Holding QueryFilter/ScanFilter + ConditionalOperator:
    struct conditions_filter {
        bool require_all;
        rjson::value conditions;
    };
    // Holding a parsed FilterExpression:
    struct expression_filter {
        parsed::condition_expression expression;
    };
    std::optional<std::variant<conditions_filter, expression_filter>> _imp;
public:
    // Filtering for Scan and Query are very similar, but there are some
    // small differences, especially the names of the request attributes.
    enum class request_type { SCAN, QUERY };
    // Note that a filter does not store pointers to the query used to
    // construct it.
    filter() = default;  // constructs an empty (pass-all) filter
    filter(parsed::expression_cache& parsed_expression_cache, const rjson::value& request, request_type rt,
            std::unordered_set<std::string>& used_attribute_names,
            std::unordered_set<std::string>& used_attribute_values);
    bool check(const rjson::value& item) const;
    bool filters_on(std::string_view attribute) const;
    // for_filters_on() runs the given function on the attributes that the
    // filter works on. It may run for the same attribute more than once if
    // used more than once in the filter.
    void for_filters_on(const noncopyable_function<void(std::string_view)>& func) const;
    operator bool() const { return bool(_imp); }
    // Tells whether this filter came from the legacy QueryFilter/ScanFilter
    // parameter rather than from FilterExpression. Used only to name the
    // right parameter in error messages.
    bool is_legacy_conditions() const {
        return _imp && std::holds_alternative<conditions_filter>(*_imp);
    }
};

filter::filter(parsed::expression_cache& parsed_expression_cache, const rjson::value& request, request_type rt,
        std::unordered_set<std::string>& used_attribute_names,
        std::unordered_set<std::string>& used_attribute_values) {
    const rjson::value* expression = rjson::find(request, "FilterExpression");
    const char* conditions_attribute = (rt == request_type::SCAN) ? "ScanFilter" : "QueryFilter";
    const rjson::value* conditions = rjson::find(request, conditions_attribute);
    auto conditional_operator = get_conditional_operator(request);
    if (conditional_operator != conditional_operator_type::MISSING &&
        (!conditions || (conditions->IsObject() && conditions->GetObject().ObjectEmpty()))) {
            throw api_error::validation(
                    format("'ConditionalOperator' parameter cannot be specified for missing or empty {}",
                            conditions_attribute));
    }
    if (expression && conditions) {
        throw api_error::validation(
                format("FilterExpression and {} are not allowed together", conditions_attribute));
    }
    if (expression) {
        if (!expression->IsString()) {
            throw api_error::validation("FilterExpression must be a string");
        }
        if (expression->GetStringLength() == 0) {
            throw api_error::validation("FilterExpression must not be empty");
        }
        if (rjson::find(request, "AttributesToGet")) {
            throw api_error::validation("Cannot use both old-style and new-style parameters in same request: FilterExpression and AttributesToGet");
        }
        try {
            auto parsed = parsed_expression_cache.parse_condition_expression(rjson::to_string_view(*expression), "FilterExpression");
            const rjson::value* expression_attribute_names = rjson::find(request, "ExpressionAttributeNames");
            const rjson::value* expression_attribute_values = rjson::find(request, "ExpressionAttributeValues");
            resolve_condition_expression(parsed,
                    expression_attribute_names, expression_attribute_values,
                    used_attribute_names, used_attribute_values);
            validate_filter_expression(parsed);
            _imp = expression_filter { std::move(parsed) };
        } catch(expressions_syntax_error& e) {
            throw api_error::validation(e.what());
        }
    }
    if (conditions) {
        if (rjson::find(request, "ProjectionExpression")) {
            throw api_error::validation(format("Cannot use both old-style and new-style parameters in same request: {} and ProjectionExpression", conditions_attribute));
        }
        bool require_all = conditional_operator != conditional_operator_type::OR;
        _imp = conditions_filter { require_all, rjson::copy(*conditions) };
    }
}

bool filter::check(const rjson::value& item) const {
    if (!_imp) {
        return true;
    }
    return std::visit(overloaded_functor {
        [&] (const conditions_filter& f) -> bool {
            return verify_condition(f.conditions, f.require_all, &item);
        },
        [&] (const expression_filter& f) -> bool {
            return verify_condition_expression(f.expression, &item);
        }
    }, *_imp);
}

bool filter::filters_on(std::string_view attribute) const {
    if (!_imp) {
        return false;
    }
    return std::visit(overloaded_functor {
        [&] (const conditions_filter& f) -> bool {
            for (auto it = f.conditions.MemberBegin(); it != f.conditions.MemberEnd(); ++it) {
                if (rjson::to_string_view(it->name) == attribute) {
                    return true;
                }
            }
            return false;
        },
        [&] (const expression_filter& f) -> bool {
            return condition_expression_on(f.expression, attribute);
        }
    }, *_imp);
}

void filter::for_filters_on(const noncopyable_function<void(std::string_view)>& func) const {
    if (_imp) {
        std::visit(overloaded_functor {
            [&] (const conditions_filter& f) -> void {
                for (auto it = f.conditions.MemberBegin(); it != f.conditions.MemberEnd(); ++it) {
                    func(rjson::to_string_view(it->name));
                }
            },
            [&] (const expression_filter& f) -> void {
                return for_condition_expression_on(f.expression, func);
            }
        }, *_imp);
    }
}

// For a Query on an index (GSI or LSI) with non-ALL projection, validate
// that all attributes used by the filter are key columns projected into the
// index. DynamoDB rejects such a Query even on an LSI with
// Select=ALL_ATTRIBUTES, where the full items are read from the base table
// anyway. DynamoDB does not do this check for Scan.
// FIXME: this implementation is for ProjectionType=KEYS_ONLY only; When we
// implement ProjectionType=INCLUDE, we will need to implement a check for
// it as well.
static void validate_only_projected_attrs_in_filter(const schema& s, std::string_view index_name, const filter& f) {
    if (!projection_is_keys_only(s)) {
        return;
    }
    f.for_filters_on([&] (std::string_view attr) {
        const column_definition* cdef = s.get_column_definition(to_bytes(attr));
        if (!cdef || (!cdef->is_partition_key() && !cdef->is_clustering_key())) {
            throw api_error::validation(
                fmt::format("Secondary index {} does not project one or more filter attributes: {}",
                       index_name, attr));
        }
    });
}

class describe_items_visitor {
    typedef std::vector<const column_definition*> columns_t;
    const columns_t& _columns;
    const std::optional<attrs_to_get>& _attrs_to_get;
    std::unordered_set<std::string> _extra_filter_attrs;
    const filter& _filter;
    typename columns_t::const_iterator _column_it;
    rjson::value _item;
    // _items is a chunked_vector<rjson::value> instead of a RapidJson array
    // (rjson::value) because unfortunately RapidJson arrays are stored
    // contiguously in memory, and cause large allocations when a Query/Scan
    // returns a long list of short items (issue #23535).
    utils::chunked_vector<rjson::value> _items;
    size_t _scanned_count;

public:
    describe_items_visitor(const columns_t& columns, const std::optional<attrs_to_get>& attrs_to_get, filter& filter)
            : _columns(columns)
            , _attrs_to_get(attrs_to_get)
            , _filter(filter)
            , _column_it(columns.begin())
            , _item(rjson::empty_object())
            , _scanned_count(0)
    {
        // _filter.check() may need additional attributes not listed in
        // _attrs_to_get (i.e., not requested as part of the output).
        // We list those in _extra_filter_attrs. We will include them in
        // the JSON but take them out before finally returning the JSON.
        if (_attrs_to_get) {
            _filter.for_filters_on([&] (std::string_view attr) {
                std::string a(attr); // no heterogeneous maps searches :-(
                if (!_attrs_to_get->contains(a)) {
                    _extra_filter_attrs.emplace(std::move(a));
                }
            });
        }
    }

    void start_row() {
        _column_it = _columns.begin();
    }

    void accept_value(managed_bytes_view_opt result_bytes_view) {
        if (!result_bytes_view) {
            ++_column_it;
            return;
        }
        result_bytes_view->with_linearized([this] (bytes_view bv) {
            const sstring& column_name = (*_column_it)->name_as_text();
            if (column_name != executor::ATTRS_COLUMN_NAME) {
                if (!_attrs_to_get || _attrs_to_get->contains(column_name) || _extra_filter_attrs.contains(column_name)) {
                    if (!_item.HasMember(column_name.c_str())) {
                        rjson::add_with_string_name(_item, column_name, rjson::empty_object());
                    }
                    rjson::value& field = _item[column_name.c_str()];
                    rjson::add_with_string_name(field, type_to_string((*_column_it)->type), json_key_column_value(bv, **_column_it));
                }
            } else {
                auto deserialized = attrs_type()->deserialize(bv);
                const auto& keys_and_values = value_cast<map_type_impl::native_type>(deserialized);
                for (const auto& entry : keys_and_values) {
                    const sstring& attr_name = value_cast<sstring>(entry.first);
                    if (!_attrs_to_get || _attrs_to_get->contains(attr_name) || _extra_filter_attrs.contains(attr_name)) {
                        const bytes& value = value_cast<bytes>(entry.second);
                        // Even if _attrs_to_get asked to keep only a part of a
                        // top-level attribute, we keep the entire attribute
                        // at this stage, because the item filter might still
                        // need the other parts (it was easier for us to keep
                        // extra_filter_attrs at top-level granularity). We'll
                        // filter the unneeded parts after item filtering.
                        rjson::add_with_string_name(_item, attr_name, deserialize_item(value));
                    }
                }
            }
        });
        ++_column_it;
    }

    void end_row() {
        if (_filter.check(_item)) {
            // As noted above, we kept entire top-level attributes listed in
            // _attrs_to_get. We may need to only keep parts of them.
            if (_attrs_to_get) {
                for (const auto& attr: *_attrs_to_get) {
                    // If !attr.has_value() it means we were asked not to keep
                    // attr entirely, but just parts of it.
                    if (!attr.second.has_value()) {
                        rjson::value* toplevel= rjson::find(_item, attr.first);
                        if (toplevel && !hierarchy_filter(*toplevel, attr.second)) {
                            rjson::remove_member(_item, attr.first);
                        }
                    }
                }
            }
            // Remove the extra attributes _extra_filter_attrs which we had
            // to add just for the filter, and not requested to be returned:
            for (const auto& attr : _extra_filter_attrs) {
                rjson::remove_member(_item, attr);
            }

            _items.push_back(std::move(_item));
        }
        _item = rjson::empty_object();
        ++_scanned_count;
    }

    utils::chunked_vector<rjson::value> get_items() && {
        return std::move(_items);
    }

    size_t get_scanned_count() {
        return _scanned_count;
    }
};

// describe_items() returns a JSON object that includes members "Count"
// and "ScannedCount", but *not* "Items" - that is returned separately
// as a chunked_vector to avoid large contiguous allocations which
// RapidJSON does of its array. The caller should add "Items" to the
// returned JSON object if needed, or print it separately.
// The returned chunked_vector (the items) is std::optional<>, because
// the user may have requested only to count items, and not return any
// items - which is different from returning an empty list of items.
static future<std::tuple<rjson::value, std::optional<utils::chunked_vector<rjson::value>>, size_t>> describe_items(
        const cql3::selection::selection& selection,
        std::unique_ptr<cql3::result_set> result_set,
        std::optional<attrs_to_get>&& attrs_to_get,
        filter&& filter) {
    describe_items_visitor visitor(selection.get_columns(), attrs_to_get, filter);
    co_await result_set->visit_gently(visitor);
    auto scanned_count = visitor.get_scanned_count();
    utils::chunked_vector<rjson::value> items = std::move(visitor).get_items();
    rjson::value items_descr = rjson::empty_object();
    auto size = items.size();
    rjson::add(items_descr, "Count", rjson::value(size));
    rjson::add(items_descr, "ScannedCount", rjson::value(scanned_count));
    // If attrs_to_get && attrs_to_get->empty(), this means the user asked not
    // to get any attributes (i.e., a Scan or Query with Select=COUNT) and we
    // shouldn't return "Items" at all.
    // TODO: consider optimizing the case of Select=COUNT without a filter.
    // In that case, we currently build a list of empty items and here drop
    // it. We could just count the items and not bother with the empty items.
    // (However, remember that when we do have a filter, we need the items).
    std::optional<utils::chunked_vector<rjson::value>> opt_items;
    if (!attrs_to_get || !attrs_to_get->empty()) {
        opt_items = std::move(items);
    }
    co_return std::tuple(std::move(items_descr), std::move(opt_items), size);
}

// A Number is stored in the form in which it was written - e.g., the number
// written as "1.0" is stored with unscaled value 10 and scale 1 - but
// json_key_column_value() prints it in normalized form ("1"). A partition
// key's token is the hash of its stored form, so a partition key parsed back
// from its normalized form may not find the partition where it came from.
// So for LastEvaluatedKey, which the next page parses back, we print the
// partition key's numbers in a form that parses back to the same stored
// form: the usual normalized form if it does (as it does for a number
// written in normalized form), and otherwise to_string_canonical(), which
// prints each stored form differently. See SCYLLADB-7262.
static rjson::value json_partition_key_column_value(bytes_view cell, const column_definition& column) {
    rjson::value ret = json_key_column_value(cell, column);
    if (column.type == decimal_type &&
            bytes_view(decimal_type->decompose(big_decimal(rjson::to_string_view(ret)))) != cell) {
        ret = rjson::from_string(value_cast<big_decimal>(decimal_type->deserialize(cell)).to_string_canonical());
    }
    return ret;
}

static rjson::value encode_paging_state(const schema& schema, const service::pager::paging_state& paging_state) {
    rjson::value last_evaluated_key = rjson::empty_object();
    std::vector<bytes> exploded_pk = paging_state.get_partition_key().explode();
    auto exploded_pk_it = exploded_pk.begin();
    for (const column_definition& cdef : schema.partition_key_columns()) {
        rjson::add_with_string_name(last_evaluated_key, std::string_view(cdef.name_as_text()), rjson::empty_object());
        rjson::value& key_entry = last_evaluated_key[cdef.name_as_text()];
        rjson::add_with_string_name(key_entry, type_to_string(cdef.type), json_partition_key_column_value(*exploded_pk_it, cdef));
        ++exploded_pk_it;
    }
    auto pos = paging_state.get_position_in_partition();
    // In an Alternator table, the page ends on an item (or a deleted item),
    // whose key attributes are all we put in LastEvaluatedKey. It can only
    // end between items - just before or just after a key - on a range
    // tombstone (a deletion of a range of sort keys), and Alternator never
    // writes those. But they can be written through CQL, and then we can't
    // represent the position in LastEvaluatedKey: The next page would start
    // after the key, so it would skip a live item with this key if the page
    // ended just before it, and could also restart at the same place again
    // and again. So we refuse this query - retrying it wouldn't help. The
    // region and weight fields, which we add below for non-Alternator tables,
    // could represent this position (see also SCYLLADB-5293).
    if (is_alternator_keyspace(schema.ks_name()) && pos.has_key() && pos.get_bound_weight() != bound_weight::equal) {
        throw api_error::validation("Cannot page through a range tombstone (a deletion of a range of sort keys), "
                "which Alternator doesn't write - it may have been written through CQL");
    }
    if (pos.has_key()) {
        // A base table has at most one clustering key column, but the views
        // backing GSIs and LSIs carry the base table's key columns as extra
        // clustering key columns, composite GSI range keys have up to four,
        // and Alternator's internal access to system tables may also see
        // multiple clustering key columns. So we need to handle that case
        // here.
        auto cdef_it = schema.clustering_key_columns().begin();
        for(const auto &exploded_ck : pos.key().explode()) {
            rjson::add_with_string_name(last_evaluated_key, std::string_view(cdef_it->name_as_text()), rjson::empty_object());
            rjson::value& key_entry = last_evaluated_key[cdef_it->name_as_text()];
            rjson::add_with_string_name(key_entry, type_to_string(cdef_it->type), json_key_column_value(exploded_ck, *cdef_it));
            ++cdef_it;
        }
    }
    // To avoid possible conflicts (and thus having to reserve these names) we
    // avoid adding the weight and region fields of the position to the paging
    // state. Alternator will never need these as it doesn't write range
    // tombstones (the only thing that can generate a position other than at(row)),
    // and refuses to page through range tombstones written through CQL (see above).
    // We conditionally include these fields when reading CQL tables through alternator.
    if (!is_alternator_keyspace(schema.ks_name()) && (!pos.has_key() || pos.get_bound_weight() != bound_weight::equal)) {
        rjson::add_with_string_name(last_evaluated_key, scylla_paging_region, rjson::empty_object());
        rjson::add(last_evaluated_key[scylla_paging_region.data()], "S", rjson::from_string(fmt::to_string(pos.region())));
        rjson::add_with_string_name(last_evaluated_key, scylla_paging_weight, rjson::empty_object());
        rjson::add(last_evaluated_key[scylla_paging_weight.data()], "N", static_cast<int>(pos.get_bound_weight()));
    }
    return last_evaluated_key;
}

// Check that ExclusiveStartKey contains only key attributes of the table or
// index being read - the attributes which encode_paging_state() puts in
// LastEvaluatedKey. For an index, these are the index's key attributes and
// the base table's key attributes. When reading a non-Alternator CQL table
// (e.g., a system table), LastEvaluatedKey may also contain the region and
// weight of the position, so these are allowed too.
static void check_exclusive_start_key_attributes(const rjson::value& exclusive_start_key, const schema& schema) {
    if (!exclusive_start_key.IsObject()) {
        throw api_error::validation("The provided starting key is invalid: ExclusiveStartKey must be a map");
    }
    const bool is_alternator_ks = is_alternator_keyspace(schema.ks_name());
    for (const auto& member : exclusive_start_key.GetObject()) {
        std::string_view name = rjson::to_string_view(member.name);
        const column_definition* cdef = schema.get_column_definition(to_bytes(name));
        if ((cdef && cdef->is_primary_key()) ||
                (!is_alternator_ks && (name == scylla_paging_region || name == scylla_paging_weight))) {
            continue;
        }
        throw api_error::validation(fmt::format(
                "The provided starting key is invalid: {} is not a key attribute", name));
    }
}

// The last clustering key which the query's range allows, in the query's
// direction: the range's bound in this direction, if it is inclusive and has
// all the clustering key columns. A bound which is only a prefix (e.g., in an
// index, whose clustering key also has the base table's key) matches many
// keys, so none of them is the last one. If a page ends on this key, nothing
// can follow it, so do_query() doesn't return a LastEvaluatedKey, and a Query
// refuses this key as ExclusiveStartKey.
static std::optional<clustering_key> last_clustering_key(const schema& schema,
        const std::vector<query::clustering_range>& ck_bounds, bool reversed) {
    if (ck_bounds.empty()) {
        return std::nullopt;
    }
    const auto& bound = reversed ? ck_bounds.front().start() : ck_bounds.back().end();
    if (bound && bound->is_inclusive() && bound->value().size(schema) == schema.clustering_key_size()) {
        return bound->value();
    }
    return std::nullopt;
}

// Check that a Query's ExclusiveStartKey is inside the boundaries of the
// query's key conditions: It must be in the partition being queried, and its
// sort key must match the query's sort key condition. Moreover, it can't be
// the last sort key which the condition allows (in the query's direction),
// because no item can follow it - do_query() doesn't return such a
// LastEvaluatedKey.
static void check_exclusive_start_key_in_query_bounds(const rjson::value& exclusive_start_key, schema_ptr schema,
        const dht::partition_range_vector& partition_ranges, const std::vector<query::clustering_range>& ck_bounds,
        bool forward) {
    // A Query of a table without a clustering key reads a single item, so
    // starting after that item (ExclusiveStartKey is exclusive) makes no
    // sense. do_query() never returns a LastEvaluatedKey for such a query.
    // For an index, the schema is the view's, which has no clustering key
    // only for a GSI whose key is the partition key of a table without a
    // sort key - other indexes have the base table's key in their clustering
    // key, so can have many items per partition.
    if (schema->clustering_key_size() == 0) {
        throw api_error::validation("The provided exclusive start key is invalid: "
                "ExclusiveStartKey cannot be used in a Query which reads at most one item");
    }
    auto ring_pos = dht::ring_position(dht::decorate_key(*schema, pk_from_json(exclusive_start_key, schema)));
    bool in_partition = std::ranges::any_of(partition_ranges, [&] (const dht::partition_range& range) {
        return range.contains(ring_pos, dht::ring_position_comparator(*schema));
    });
    if (!in_partition) {
        throw api_error::validation("The provided starting key is outside query boundaries based on provided conditions");
    }
    // When reading a non-Alternator CQL table, ExclusiveStartKey may be a
    // position which isn't a row (see pos_from_json()), so we only check the
    // sort key of Alternator tables.
    if (!is_alternator_keyspace(schema->ks_name())) {
        return;
    }
    clustering_key ck = ck_from_json(exclusive_start_key, schema);
    // A bound may be a prefix of the clustering key (e.g., for a GSI, whose
    // clustering key also has the base table's key columns), so we compare
    // only that prefix.
    auto cmp = clustering_key_prefix::prefix_equal_tri_compare(*schema);
    bool in_range = std::ranges::any_of(ck_bounds, [&] (const query::clustering_range& range) {
        if (range.start()) {
            auto c = cmp(ck, range.start()->value());
            if (c < 0 || (c == 0 && !range.start()->is_inclusive())) {
                return false;
            }
        }
        if (range.end()) {
            auto c = cmp(ck, range.end()->value());
            if (c > 0 || (c == 0 && !range.end()->is_inclusive())) {
                return false;
            }
        }
        return true;
    });
    // The query reads the keys after the start key (in its direction), and
    // there are none if it is the last key which the range allows.
    auto last_key = last_clustering_key(*schema, ck_bounds, !forward);
    if (!in_range || (last_key && ck.equal(*schema, *last_key))) {
        throw api_error::validation("The provided starting key does not match the range key predicate");
    }
}

// RapidJSON allocates arrays contiguously in memory, so we want to avoid
// returning a large number of items as a single rapidjson array, and use
// a chunked_vector instead. The following constant is an arbitrary cutoff
// point for when to switch from a rapidjson array to a chunked_vector.
static constexpr int max_items_for_rapidjson_array = 256;

// restrict_to_attrs() trims an item, which was read with more attributes
// than were asked for (for example, the full base table row), down to
// exactly what attrs asks for, honoring nested ProjectionExpression
// sub-paths (e.g. "a.b") via hierarchy_filter().
static void restrict_to_attrs(rjson::value& item, const attrs_to_get& attrs) {
    for (const auto& [attr_name, subpath] : attrs) {
        if (!subpath.has_value()) {
            if (rjson::value* toplevel = rjson::find(item, attr_name)) {
                if (!hierarchy_filter(*toplevel, subpath)) {
                    rjson::remove_member(item, attr_name);
                }
            }
        }
    }
    std::vector<std::string> to_remove;
    for (auto it = item.MemberBegin(); it != item.MemberEnd(); ++it) {
        std::string key(it->name.GetString(), it->name.GetStringLength());
        if (!attrs.contains(key)) {
            to_remove.push_back(std::move(key));
        }
    }
    for (const auto& key : to_remove) {
        rjson::remove_member(item, key);
    }
}

// The primary key of a base-table item to read with read_items_from_base_table().
struct base_table_key {
    dht::decorated_key partition;
    // Ignored if the base table has no clustering key.
    clustering_key clustering;
};

// read_items_from_base_table() reads from the base table the full items
// whose keys were found in an index that doesn't hold all their attributes,
// such as a KEYS_ONLY LSI or a vector index. For each keys[i], in order, it
// calls item_callback(i, item, item_bytes), where item is the item restricted
// to attrs_to_get (or nullopt if the base table has no item with this key),
// and item_bytes is the item's size. item_callback may return
// stop_iteration::yes to skip reading the remaining keys. If a read fails,
// its error is returned and the remaining keys are not read.
// FIXME: this reads the items one at a time, sequentially, which is very
// inefficient. We should read them in parallel or in batches, while still
// calling item_callback in the order of the keys.
static future<std::optional<api_error>> read_items_from_base_table(
        service::storage_proxy& proxy,
        schema_ptr base_schema,
        std::vector<base_table_key> keys,
        const std::optional<attrs_to_get>& attrs_to_get,
        db::consistency_level cl,
        db::timeout_clock::time_point timeout,
        service::client_state& client_state,
        tracing::trace_state_ptr trace_state,
        service_permit permit,
        noncopyable_function<stop_iteration(size_t i, std::optional<rjson::value> item, uint64_t item_bytes)> item_callback) {
    auto selection = cql3::selection::selection::wildcard(base_schema);
    auto regular_columns = base_schema->regular_columns()
            | std::views::transform(&column_definition::id)
            | std::ranges::to<query::column_id_vector>();
    for (size_t i = 0; i < keys.size(); ++i) {
        std::vector<query::clustering_range> bounds{
                base_schema->clustering_key_size() > 0
                    ? query::clustering_range::make_singular(std::move(keys[i].clustering))
                    : query::clustering_range::make_open_ended_both_sides()};
        auto partition_slice = query::partition_slice(std::move(bounds), {},
                regular_columns, selection->get_query_options());
        auto max_result_size = proxy.get_max_result_size(partition_slice);
        auto command = ::make_lw_shared<query::read_command>(
                base_schema->id(), base_schema->version(), std::move(partition_slice),
                max_result_size, query::tombstone_limit(proxy.get_tombstone_limit()));
        service::storage_proxy::result<service::storage_proxy::coordinator_query_result> rqr =
                co_await proxy.query_result(base_schema, command,
                        {dht::partition_range(std::move(keys[i].partition))}, cl,
                        service::storage_proxy::coordinator_query_options(
                                timeout, permit, client_state, trace_state));
        if (!rqr) {
            co_return create_api_error_from_coordinators_exception(std::move(rqr).assume_error());
        }
        auto qr = std::move(rqr).assume_value();
        uint64_t item_bytes = 0;
        auto item = describe_single_item(base_schema, command->slice,
                *selection, *qr.query_result, attrs_to_get, &item_bytes);
        if (item_callback(i, std::move(item), item_bytes) == stop_iteration::yes) {
            break;
        }
        co_await coroutine::maybe_yield();
    }
    co_return std::nullopt;
}

// do_query_lsi_with_base_fetch() handles the case of a Query or Scan on an
// LSI with KEYS_ONLY projection when the user requested ALL_ATTRIBUTES or
// SPECIFIC_ATTRIBUTES which includes non-projected attributes. Because the
// LSI view does not contain the ":attrs" column, querying it directly would
// only return key columns. The correct approach is:
//   1. Query the LSI view to get results in LSI sort-key order.
//   2. If the filter uses only attributes which the LSI has, apply it to
//      each LSI result row.
//   3. For each remaining row, extract the base-table primary key (p, c),
//      and read the item from the base table to retrieve all attributes.
//      If step 2 did not apply the filter, apply it to this item.
// This preserves the LSI sort order while returning full item data.
static future<executor::request_return_type> do_query_lsi_with_base_fetch(
        service::storage_proxy& proxy,
        schema_ptr lsi_schema,
        schema_ptr base_schema,
        const rjson::value* exclusive_start_key,
        dht::partition_range_vector partition_ranges,
        std::vector<query::clustering_range> ck_bounds,
        std::optional<attrs_to_get> attrs_to_get,
        uint32_t limit,
        db::consistency_level cl,
        filter filter,
        query::partition_slice::option_set custom_opts,
        service::client_state& client_state,
        alternator::stats& stats,
        tracing::trace_state_ptr trace_state,
        service_permit permit,
        bool enforce_authorization,
        bool warn_authorization) {
    lw_shared_ptr<const service::pager::paging_state> old_paging_state = nullptr;

    tracing::trace(trace_state, "Performing a database query on an LSI, and reading full items from the base table");

    // The LSI read and all the base-table reads share one timeout.
    const auto timeout = executor::default_timeout();

    auto query_schema = lsi_schema;
    const bool reversed = custom_opts.contains<query::partition_slice::option::reversed>();
    // If a page ends on last_key, nothing can follow it, so we don't return
    // a LastEvaluatedKey (see last_clustering_key()).
    const std::optional<clustering_key> last_key = last_clustering_key(*lsi_schema, ck_bounds, reversed);
    if (reversed) {
        query_schema = lsi_schema->get_reversed();
        std::reverse(ck_bounds.begin(), ck_bounds.end());
        for (auto& bound : ck_bounds) {
            bound = query::reverse(bound);
        }
    }

    if (exclusive_start_key) {
        partition_key pk = pk_from_json(*exclusive_start_key, lsi_schema);
        auto pos = position_in_partition::for_partition_start();
        if (lsi_schema->clustering_key_size() > 0) {
            pos = pos_from_json(*exclusive_start_key, lsi_schema);
        }
        old_paging_state = make_lw_shared<service::pager::paging_state>(pk, pos, query::max_partitions, query_id::create_null_id(), service::pager::paging_state::replicas_per_token_range{}, std::nullopt, 0, std::nullopt);
    }

    co_await verify_permission(enforce_authorization, warn_authorization, client_state, lsi_schema, auth::permission::SELECT, stats);
    co_await verify_permission(enforce_authorization, warn_authorization, client_state, base_schema, auth::permission::SELECT, stats);

    // Step 1: Query the LSI to get key-only rows in LSI sort order.
    // The LSI is KEYS_ONLY so it has no ":attrs" column, but it does have
    // all the key columns: the base table's partition and sort keys, and the
    // LSI's sort key. We need the base table's keys to read the base table.
    auto lsi_regular_columns =
            lsi_schema->regular_columns() | std::views::transform(&column_definition::id)
            | std::ranges::to<query::column_id_vector>();
    auto lsi_static_columns =
            lsi_schema->static_columns() | std::views::transform(&column_definition::id)
            | std::ranges::to<query::column_id_vector>();
    auto lsi_selection = cql3::selection::selection::wildcard(lsi_schema);
    query::partition_slice::option_set opts = lsi_selection->get_query_options();
    opts.add(custom_opts);
    auto lsi_partition_slice = query::partition_slice(ck_bounds, std::move(lsi_static_columns), std::move(lsi_regular_columns), opts);
    auto lsi_command = ::make_lw_shared<query::read_command>(query_schema->id(), query_schema->version(), lsi_partition_slice, proxy.get_max_result_size(lsi_partition_slice),
        query::tombstone_limit(proxy.get_tombstone_limit()));

    auto query_state_ptr = std::make_unique<service::query_state>(client_state, trace_state, permit);
    lsi_command->slice.options.set<query::partition_slice::option::allow_short_read>();
    auto query_options = std::make_unique<cql3::query_options>(cl, std::vector<cql3::raw_value>{});
    query_options = std::make_unique<cql3::query_options>(std::move(query_options), std::move(old_paging_state));
    auto p = service::pager::query_pagers::pager(proxy, query_schema, lsi_selection, *query_state_ptr, *query_options, lsi_command, std::move(partition_ranges), nullptr);

    // The LSI page read below is limited to the usual page size, but since
    // it holds only keys, it may hold many more rows than the page size
    // allows for full items. So we stop reading from the base table when
    // the items we read reach the page size, and return a LastEvaluatedKey
    // pointing to the last LSI row we used.
    // But the size of the items alone isn't a good enough limit: Each base
    // read is a separate request, done one after another, and all of them
    // share the timeout of this one Query or Scan request. When items are
    // small, a page of up to a megabyte of keys could need tens of
    // thousands of base reads. The request could then time out, and the
    // client's retry would time out the same way, so it would never make
    // progress. Returning a shorter page with a LastEvaluatedKey avoids
    // this. So we count each base read as at least min_base_read_bytes
    // toward the page size, even if the item is smaller or wasn't found.
    // We chose 4 KB because DynamoDB also charges a read of a small item as
    // a read of 4 KB (one "read capacity unit"). With the default page size
    // of 1 MB, a page then does at most 256 base reads, which should take
    // much less time than the request's timeout.
    constexpr uint64_t min_base_read_bytes = 4096;
    const uint64_t page_size = proxy.get_max_result_size(lsi_partition_slice).get_page_size();
    // Because each base read counts at least min_base_read_bytes toward
    // page_size, a page never does more than max_base_reads of them. So we
    // also read at most this many rows from the LSI: the next page would
    // need to read again any LSI rows after the last one we use.
    const size_t max_base_reads = (page_size + min_base_read_bytes - 1) / min_base_read_bytes;

    // Fetch up to limit rows from the LSI, but no more than max_base_reads
    // (no filter applied at this stage).
    std::unique_ptr<cql3::result_set> lsi_rs = co_await p->fetch_page(
            uint32_t(std::min<uint64_t>(limit, max_base_reads)), gc_clock::now(), timeout);
    if (!p->is_exhausted()) {
        auto state = p->state(std::nullopt);
        if (!last_key || position_in_partition::tri_compare(*lsi_schema)(
                state->get_position_in_partition(), position_in_partition::for_key(*last_key)) != 0) {
            // No plan to record: this pager was pointed at the LSI to read here,
            // rather than by a CQL plan a resumed page could pick differently.
            lsi_rs->get_metadata().set_paging_state(std::move(state));
        }
    }
    auto paging_state = lsi_rs->get_metadata().paging_state();

    // Extract key-only items from LSI result set.
    // We don't apply attrs_to_get here - we need all key columns
    // to reconstruct the base table primary key. We also don't
    // apply the filter here, but in the loop below, before reading each
    // item from the base table.
    std::optional<alternator::attrs_to_get> all_attrs;  // disengaged, asks for all attributes
    alternator::filter empty_filter;  // default-constructed, passes all items
    describe_items_visitor lsi_visitor(lsi_selection->get_columns(), all_attrs, empty_filter);
    co_await lsi_rs->visit_gently(lsi_visitor);
    auto lsi_items = std::move(lsi_visitor).get_items();

    // Step 2: Apply the filter on each LSI item before reading from the base
    // table, if the filter only uses attributes which the LSI has. Filtering
    // here avoids unnecessary base table reads for items that won't pass the
    // filter. In a Query, this is always the case, because DynamoDB rejects
    // a Query whose filter uses attributes which the LSI does not project.
    // But a Scan's filter may use such attributes, and the filter sees the
    // item as it was read - here the full item from the base table. So such
    // a filter is checked in step 3, on the item read from the base table.
    bool filter_on_lsi_item = true;
    filter.for_filters_on([&] (std::string_view attr) {
        if (!lsi_schema->get_column_definition(to_bytes(attr))) {
            filter_on_lsi_item = false;
        }
    });
    // We take the base table's primary key from the LSI row's serialized
    // values of the base table's key columns, not from lsi_items: the JSON
    // form of a number doesn't always keep its serialized form (e.g., the
    // number written as "1.0" is printed as "1"), and the partition key's
    // token is computed from the serialized form, so a key parsed back from
    // JSON may not find the item.
    auto key_positions = [&] (auto&& base_key_columns) {
        return base_key_columns | std::views::transform([&] (const column_definition& cdef) {
            return lsi_selection->index_of(*lsi_schema->get_column_definition(cdef.name()));
        }) | std::ranges::to<std::vector<int32_t>>();
    };
    const auto pk_positions = key_positions(base_schema->partition_key_columns());
    const auto ck_positions = key_positions(base_schema->clustering_key_columns());
    auto key_components = [] (const std::vector<managed_bytes_opt>& row, const std::vector<int32_t>& positions) {
        return positions | std::views::transform([&] (int32_t pos) { return *row[pos]; })
                | std::ranges::to<std::vector<managed_bytes>>();
    };
    const auto& lsi_rows = lsi_rs->rows();
    std::vector<base_table_key> base_keys;
    // lsi_item_indexes[i] is the position in lsi_items of base_keys[i].
    std::vector<size_t> lsi_item_indexes;
    for (size_t j = 0; j < lsi_items.size(); ++j) {
        if (!filter_on_lsi_item || filter.check(lsi_items[j])) {
            // lsi_items[j] was made from lsi_rows[j].
            base_keys.emplace_back(
                    dht::decorate_key(*base_schema, partition_key::from_exploded(*base_schema, key_components(lsi_rows[j], pk_positions))),
                    clustering_key::from_exploded(*base_schema, key_components(lsi_rows[j], ck_positions)));
            lsi_item_indexes.push_back(j);
        }
        co_await coroutine::maybe_yield();
    }

    // Step 3: Read the full items from the base table.
    utils::chunked_vector<rjson::value> items;
    // The number of LSI items used, including those rejected by the filter.
    size_t scanned_count = lsi_items.size();
    uint64_t read_bytes = 0;
    // Like the other per-table statistics of this request, the base-table
    // reads are counted on the LSI, so users can see which LSI causes them.
    auto per_table_stats = get_stats_from_schema(proxy, *lsi_schema);
    // The names of the LSI's key attributes which aren't keys of the base
    // table - i.e., the LSI's sort key.
    std::vector<std::string_view> lsi_only_keys;
    for (const column_definition& cdef : lsi_schema->primary_key_columns()) {
        const column_definition* base_cdef = base_schema->get_column_definition(cdef.name());
        if (!base_cdef || !base_cdef->is_primary_key()) {
            lsi_only_keys.push_back(cdef.name_as_text());
        }
    }
    // The item read from the base table may differ from the LSI row which
    // selected it: The two reads are separate, so a write may come between
    // them, and with ConsistentRead=false they may also be served by
    // different replicas. If the item's LSI sort key isn't the one in the
    // LSI row, the item doesn't belong at this position of the LSI - it may
    // not match the key condition, or may no longer be in the LSI at all -
    // so we skip it. When the LSI sort key matches, a filter checked on the
    // LSI row in step 2 also holds for the item, because such a filter only
    // uses key attributes. attrs_to_get may not include the LSI sort key,
    // or the attributes which a filter checked here uses, so we read the
    // whole item from the base table, and trim it to attrs_to_get only after
    // these checks.
    auto item_matches_lsi_row = [&] (const rjson::value& item, const rjson::value& lsi_row) {
        for (std::string_view name : lsi_only_keys) {
            const rjson::value* item_value = rjson::find(item, name);
            const rjson::value* lsi_value = rjson::find(lsi_row, name);
            if (!item_value || !lsi_value || *item_value != *lsi_value) {
                return false;
            }
        }
        return true;
    };
    auto err = co_await read_items_from_base_table(proxy, base_schema, std::move(base_keys), std::nullopt,
            cl, timeout, client_state, trace_state, permit,
            [&] (size_t i, std::optional<rjson::value> item, uint64_t item_bytes) {
        ++stats.lsi_reads_from_base_table;
        ++per_table_stats->lsi_reads_from_base_table;
        if (item && item_matches_lsi_row(*item, lsi_items[lsi_item_indexes[i]]) &&
                (filter_on_lsi_item || filter.check(*item))) {
            if (attrs_to_get) {
                restrict_to_attrs(*item, *attrs_to_get);
            }
            items.push_back(std::move(*item));
        }
        read_bytes += std::max(item_bytes, min_base_read_bytes);
        if (read_bytes >= page_size) {
            scanned_count = lsi_item_indexes[i] + 1;
            return stop_iteration::yes;
        }
        return stop_iteration::no;
    });
    if (err) {
        co_return std::move(*err);
    }
    const int matched_count = items.size();
    // If we stopped before using all of lsi_items, the page continues after
    // the last one we used, so we replace the pager's paging state by one
    // pointing at its LSI row. As for the base table's key above, we take
    // the key from the row's serialized values, not from lsi_items. If we
    // used all of them, the pager's own paging state (if any) already
    // continues at the right place.
    if (scanned_count < lsi_items.size()) {
        const auto& row = lsi_rows[scanned_count - 1];
        paging_state = make_lw_shared<service::pager::paging_state>(
                partition_key::from_exploded(*lsi_schema, key_components(row, key_positions(lsi_schema->partition_key_columns()))),
                position_in_partition::for_key(clustering_key::from_exploded(*lsi_schema,
                        key_components(row, key_positions(lsi_schema->clustering_key_columns())))),
                query::max_partitions, query_id::create_null_id(), service::pager::paging_state::replicas_per_token_range{},
                std::nullopt, 0, std::nullopt);
    }

    if (filter) {
        stats.cql_stats.filtered_rows_read_total += scanned_count;
        stats.cql_stats.filtered_rows_matched_total += matched_count;
    }
    rjson::value response = rjson::empty_object();
    rjson::add(response, "Count", rjson::value(matched_count));
    rjson::add(response, "ScannedCount", rjson::value(scanned_count));
    if (paging_state) {
        rjson::add(response, "LastEvaluatedKey", encode_paging_state(*lsi_schema, *paging_state));
    }
    stats.returned_items += items.size();
    stats.returned_items_histogram.add(items.size());
    per_table_stats->returned_items += items.size();
    per_table_stats->returned_items_histogram.add(items.size());
    if (items.size() >= max_items_for_rapidjson_array) {
        co_return make_streamed_with_extra_array(std::move(response), "Items", std::move(items));
    }
    rjson::value items_json = rjson::empty_array();
    for (auto& item : items) {
        rjson::push_back(items_json, std::move(item));
    }
    rjson::add(response, "Items", std::move(items_json));
    if (is_big(response)) {
        co_return make_streamed(std::move(response));
    }
    co_return rjson::print(std::move(response));
}

static future<executor::request_return_type> do_query(service::storage_proxy& proxy,
        schema_ptr table_schema,
        const rjson::value* exclusive_start_key,
        dht::partition_range_vector partition_ranges,
        std::vector<query::clustering_range> ck_bounds,
        std::optional<attrs_to_get> attrs_to_get,
        uint32_t limit,
        db::consistency_level cl,
        filter filter,
        query::partition_slice::option_set custom_opts,
        service::client_state& client_state,
        alternator::stats& stats,
        tracing::trace_state_ptr trace_state,
        service_permit permit,
        bool enforce_authorization,
        bool warn_authorization) {
    lw_shared_ptr<const service::pager::paging_state> old_paging_state = nullptr;

    tracing::trace(trace_state, "Performing a database query");

    // Reverse the schema and the clustering bounds as the underlying code expects
    // reversed queries in the native reversed format.
    auto query_schema = table_schema;
    const bool reversed = custom_opts.contains<query::partition_slice::option::reversed>();
    // If a page ends on last_key, nothing can follow it, so we don't return
    // a LastEvaluatedKey (see last_clustering_key()).
    const std::optional<clustering_key> last_key = last_clustering_key(*table_schema, ck_bounds, reversed);
    if (reversed) {
        query_schema = table_schema->get_reversed();

        std::reverse(ck_bounds.begin(), ck_bounds.end());
        for (auto& bound : ck_bounds) {
            bound = query::reverse(bound);
        }
    }

    if (exclusive_start_key) {
        partition_key pk = pk_from_json(*exclusive_start_key, table_schema);
        auto pos = position_in_partition::for_partition_start();
        if (table_schema->clustering_key_size() > 0) {
            pos = pos_from_json(*exclusive_start_key, table_schema);
        }
        old_paging_state = make_lw_shared<service::pager::paging_state>(pk, pos, query::max_partitions, query_id::create_null_id(), service::pager::paging_state::replicas_per_token_range{}, std::nullopt, 0, std::nullopt);
    }

    co_await verify_permission(enforce_authorization, warn_authorization, client_state, table_schema, auth::permission::SELECT, stats);

    auto regular_columns =
            table_schema->regular_columns() | std::views::transform(&column_definition::id)
            | std::ranges::to<query::column_id_vector>();
    auto static_columns =
            table_schema->static_columns() | std::views::transform(&column_definition::id)
            | std::ranges::to<query::column_id_vector>();
    auto selection = cql3::selection::selection::wildcard(table_schema);
    query::partition_slice::option_set opts = selection->get_query_options();
    opts.add(custom_opts);
    auto partition_slice = query::partition_slice(std::move(ck_bounds), std::move(static_columns), std::move(regular_columns), opts);
    auto command = ::make_lw_shared<query::read_command>(query_schema->id(), query_schema->version(), partition_slice, proxy.get_max_result_size(partition_slice),
        query::tombstone_limit(proxy.get_tombstone_limit()));

    elogger.trace("Executing read query (reversed {}): table schema {}, query schema {}", partition_slice.is_reversed(), table_schema->version(), query_schema->version());

    auto query_state_ptr = std::make_unique<service::query_state>(client_state, trace_state, std::move(permit));

    // FIXME: should be moved above, set on opts, so get_max_result_size knows it?
    command->slice.options.set<query::partition_slice::option::allow_short_read>();
    auto query_options = std::make_unique<cql3::query_options>(cl, std::vector<cql3::raw_value>{});
    query_options = std::make_unique<cql3::query_options>(std::move(query_options), std::move(old_paging_state));
    // A read of a single partition of a table (or index) without a clustering
    // key reads at most one row. A page can't end before this row - although
    // reading a tombstone of the partition may reach query_tombstone_page_limit,
    // reading a live row cancels this stop. So when the pager isn't exhausted
    // (e.g., the page reached its limit of one row), nothing is left to read
    // anyway, and we don't return a LastEvaluatedKey - a Query doesn't accept
    // an ExclusiveStartKey in this case (see
    // check_exclusive_start_key_in_query_bounds()).
    const bool single_row_read = table_schema->clustering_key_size() == 0
            && partition_ranges.size() == 1 && partition_ranges.front().is_singular();
    auto p = service::pager::query_pagers::pager(proxy, query_schema, selection, *query_state_ptr, *query_options, command, std::move(partition_ranges), nullptr);

    std::unique_ptr<cql3::result_set> rs = co_await p->fetch_page(limit, gc_clock::now(), executor::default_timeout());
    if (!p->is_exhausted() && !single_row_read) {
        auto state = p->state(std::nullopt);
        if (!last_key || position_in_partition::tri_compare(*table_schema)(
                state->get_position_in_partition(), position_in_partition::for_key(*last_key)) != 0) {
            // No plan to record: this pager was pointed at the table or index to scan
            // here, rather than by a CQL plan a resumed page could pick differently.
            rs->get_metadata().set_paging_state(std::move(state));
        }
    }
    auto paging_state = rs->get_metadata().paging_state();
    bool has_filter = filter;
    auto [items_descr, opt_items, size] = co_await describe_items(*selection, std::move(rs), std::move(attrs_to_get), std::move(filter));
    if (paging_state) {
        rjson::add(items_descr, "LastEvaluatedKey", encode_paging_state(*table_schema, *paging_state));
    }
    if (has_filter) {
        stats.cql_stats.filtered_rows_read_total += p->stats().rows_read_total;
        // update our "filtered_row_matched_total" for all the rows matched, despited the filter
        stats.cql_stats.filtered_rows_matched_total += size;
    }
    if (opt_items) {
        // Note we only update the "returned items" statistics if opt_items is
        // set, meaning that we were asked to return items (Select != COUNT).
        stats.returned_items += size;
        stats.returned_items_histogram.add(size);
        auto per_table_stats = get_stats_from_schema(proxy, *table_schema);
        per_table_stats->returned_items += size;
        per_table_stats->returned_items_histogram.add(size);
        if (opt_items->size() >= max_items_for_rapidjson_array) {
            // There are many items, better print the JSON and the array of
            // items (opt_items) separately to avoid RapidJSON's contiguous
            // allocation of arrays.
            co_return make_streamed_with_extra_array(std::move(items_descr), "Items", std::move(*opt_items));
        }
        // There aren't many items in the chunked vector opt_items,
        // let's just insert them into the JSON object and print the
        // full JSON normally.
        rjson::value items_json = rjson::empty_array();
        for (auto& item : *opt_items) {
            rjson::push_back(items_json, std::move(item));
        }
        rjson::add(items_descr, "Items", std::move(items_json));
    }
    if (is_big(items_descr)) {
        co_return make_streamed(std::move(items_descr));
    }
    co_return rjson::print(std::move(items_descr));
}

static dht::token token_for_segment(int segment, int total_segments) {
    throwing_assert(total_segments > 1 && segment >= 0 && segment < total_segments);
    uint64_t delta = std::numeric_limits<uint64_t>::max() / total_segments;
    return dht::token::from_int64(std::numeric_limits<int64_t>::min() + delta * segment);
}

static dht::partition_range get_range_for_segment(int segment, int total_segments) {
    if (total_segments == 1) {
        return dht::partition_range::make_open_ended_both_sides();
    }
    if (segment == 0) {
        dht::token ending_token = token_for_segment(1, total_segments);
        return dht::partition_range::make_ending_with(
                dht::partition_range::bound(dht::ring_position::ending_at(ending_token), false));
    } else if (segment == total_segments - 1) {
        dht::token starting_token = token_for_segment(segment, total_segments);
        return dht::partition_range::make_starting_with(
                dht::partition_range::bound(dht::ring_position::starting_at(starting_token)));
    } else {
        dht::token starting_token = token_for_segment(segment, total_segments);
        dht::token ending_token = token_for_segment(segment + 1, total_segments);
        return dht::partition_range::make(
            dht::partition_range::bound(dht::ring_position::starting_at(starting_token)),
            dht::partition_range::bound(dht::ring_position::ending_at(ending_token), false)
        );
    }
}

future<executor::request_return_type> executor::scan(client_state& client_state, tracing::trace_state_ptr trace_state, service_permit permit, rjson::value request, std::unique_ptr<audit::audit_info_alternator>& audit_info) {
    _stats.api_operations.scan++;
    elogger.trace("Scanning {}", request);

    auto [schema, table_type, index_name] = get_table_or_view(_proxy, request);
    db::consistency_level cl = get_read_consistency(request);
    maybe_audit(audit_info, audit::statement_category::QUERY, schema->ks_name(), schema->cf_name(), "Scan", request, cl);
    tracing::add_alternator_table_name(trace_state, schema->cf_name());
    lw_shared_ptr<stats> per_table_stats = get_stats_from_schema(_proxy, *schema);
    per_table_stats->api_operations.scan++;
    auto start_time = std::chrono::steady_clock::now();
    auto segment = get_int_attribute(request, "Segment");
    auto total_segments = get_int_attribute(request, "TotalSegments");
    if (segment || total_segments) {
        if (!segment || !total_segments) {
            return make_ready_future<request_return_type>(api_error::validation(
                    "Both Segment and TotalSegments attributes need to be present for a parallel scan"));
        }
        if (*segment < 0 || *segment >= *total_segments) {
            return make_ready_future<request_return_type>(api_error::validation(
                    "Segment must be non-negative and less than TotalSegments"));
        }
        if (*total_segments < 0 || *total_segments > 1000000) {
            return make_ready_future<request_return_type>(api_error::validation(
                    "TotalSegments must be non-negative and less or equal to 1000000"));
        }
    }

    rjson::value* exclusive_start_key = rjson::find(request, "ExclusiveStartKey");
    if (exclusive_start_key) {
        check_exclusive_start_key_attributes(*exclusive_start_key, *schema);
    }

    if (table_type == table_or_view_type::gsi && cl != db::consistency_level::LOCAL_ONE) {
        return make_ready_future<request_return_type>(api_error::validation(
                "Consistent reads are not allowed on global indexes (GSI)"));
    }
    rjson::value* limit_json = rjson::find(request, "Limit");
    uint32_t limit = limit_json ? limit_json->GetUint64() : std::numeric_limits<uint32_t>::max();
    if (limit <= 0) {
        return make_ready_future<request_return_type>(api_error::validation("Limit must be greater than 0"));
    }

    select_type select = parse_select(request, table_type);
    std::unordered_set<std::string> used_attribute_names;
    std::unordered_set<std::string> used_attribute_values;
    auto attrs_to_get = calculate_attrs_to_get(request, *_parsed_expression_cache, used_attribute_names, select);
    // Set if we need to read the items from the base table.
    schema_ptr lsi_base_schema = keys_only_base_schema(_proxy, schema, table_type, index_name, select, attrs_to_get);

    dht::partition_range_vector partition_ranges;
    if (segment) {
        auto range = get_range_for_segment(*segment, *total_segments);
        if (exclusive_start_key) {
            auto ring_pos = dht::ring_position{dht::decorate_key(*schema, pk_from_json(*exclusive_start_key, schema))};
            if (!range.contains(ring_pos, dht::ring_position_comparator(*schema))) {
                return make_ready_future<request_return_type>(api_error::validation(
                    format("The provided starting key is invalid: Invalid ExclusiveStartKey. Please use ExclusiveStartKey "
                           "with correct Segment. TotalSegments: {} Segment: {}", *total_segments, *segment)));
            }
        }
        partition_ranges.push_back(range);
    } else {
        partition_ranges.push_back(dht::partition_range::make_open_ended_both_sides());
    }
    std::vector<query::clustering_range> ck_bounds{query::clustering_range::make_open_ended_both_sides()};

    filter filter(*_parsed_expression_cache, request, filter::request_type::SCAN, used_attribute_names, used_attribute_values);
    // Note: Unlike Query, Scan does allow a filter on the key attributes.
    // For some *specific* cases of key filtering, such an equality test on
    // partition key or comparison operator for the sort key, we could have
    // optimized the filtering by modifying partition_ranges and/or
    // ck_bounds. We haven't done this optimization yet.

    // Unlike Query, Scan accepts a filter on attributes which the index
    // does not project, so we don't call validate_only_projected_attrs_in_filter().
    // The filter sees the item as it was read, so such an attribute is
    // missing unless the item is read from the base table.

    const rjson::value* expression_attribute_names = rjson::find(request, "ExpressionAttributeNames");
    const rjson::value* expression_attribute_values = rjson::find(request, "ExpressionAttributeValues");
    verify_all_are_used(expression_attribute_names, used_attribute_names, "ExpressionAttributeNames", "Scan");
    verify_all_are_used(expression_attribute_values, used_attribute_values, "ExpressionAttributeValues", "Scan");

    auto f = lsi_base_schema
        ? do_query_lsi_with_base_fetch(_proxy, schema, lsi_base_schema, exclusive_start_key,
                std::move(partition_ranges), std::move(ck_bounds), std::move(attrs_to_get), limit, cl,
                std::move(filter), query::partition_slice::option_set(), client_state, _stats, trace_state, std::move(permit),
                _enforce_authorization, _warn_authorization)
        : do_query(_proxy, schema, exclusive_start_key, std::move(partition_ranges), std::move(ck_bounds), std::move(attrs_to_get), limit, cl,
                std::move(filter), query::partition_slice::option_set(), client_state, _stats, trace_state, std::move(permit), _enforce_authorization, _warn_authorization);
    return f.then([this, per_table_stats, start_time] (request_return_type result) {
        auto duration = std::chrono::steady_clock::now() - start_time;
        _stats.api_operations.scan_latency.mark(duration);
        per_table_stats->api_operations.scan_latency.mark(duration);
        return result;
    });
}

static dht::partition_range calculate_pk_bound(schema_ptr schema, const column_definition& pk_cdef, const rjson::value& comp_definition, const rjson::value& attrs) {
    auto op = get_comparison_operator(comp_definition);
    if (op != comparison_operator_type::EQ) {
        throw api_error::validation(format("Hash key can only be restricted with equality operator (EQ). {} not supported.", comp_definition));
    }
    if (attrs.Size() != 1) {
        throw api_error::validation(format("A single attribute is required for a hash key EQ restriction: {}", attrs));
    }
    bytes raw_value = get_key_from_typed_value(attrs[0], pk_cdef);
    partition_key pk = partition_key::from_singular_bytes(*schema, std::move(raw_value));
    auto decorated_key = dht::decorate_key(*schema, pk);
    return dht::partition_range(decorated_key);
}

// Builds the clustering range matching begins_with(col, target) on a sort key.
//
// prefix_values holds the raw values of the sort key columns that precede col
// and were constrained by equality. It is often empty - that is the case for a
// begins_with() on the first, or only, sort key column.
//
// A prefix match is a half-open range: from the prefix itself up to, but not
// including, the smallest string larger than every string starting with that
// prefix. That successor is target with its last non-\xFF byte incremented and
// everything after it dropped - so for target "abc" the range is ["abc", "abd"),
// which contains "abc", "abcz" and "abcdef", but not "abd" itself.
//
// A target made up entirely of \xFF bytes is the special case: no byte can be
// incremented, so it has no such successor. But \xFF is the largest byte, so
// every string larger than that target also starts with it, and we can simply
// end the range at the end of the prefix - see the comments in the if() below.
//
// target must not be empty - get_key_from_typed_value() rejects empty key
// values before we get here.
static query::clustering_range get_clustering_range_for_begins_with(std::vector<bytes>&& prefix_values, bytes&& target, schema_ptr schema) {
    auto it = boost::range::find_end(target, bytes("\xFF"), std::not_equal_to<bytes::value_type>());
    if (it == target.end()) {
        // target is \xFF...\xFF, so there is no byte to increment. Instead we
        // use prefix_values on its own as the upper bound: a clustering key
        // shorter than the full sort key is a prefix bound, and as an inclusive
        // upper bound it means "prefix_values followed by +inf in every
        // remaining column". The range is therefore
        // [(prefix_values, \xFF...\xFF), (prefix_values, +inf, ..., +inf)],
        // which holds exactly the rows whose column is >= \xFF...\xFF - and
        // since \xFF is the largest byte, those are exactly the rows whose
        // column begins with target.
        clustering_key upper_bound_key = clustering_key::from_exploded(*schema, prefix_values);
        prefix_values.push_back(std::move(target));
        clustering_key ck = clustering_key::from_exploded(*schema, prefix_values);
        return query::clustering_range::make(query::clustering_range::bound(std::move(ck)), query::clustering_range::bound(std::move(upper_bound_key)));
    }
    std::vector<bytes> lower_values(prefix_values);
    lower_values.push_back(target);
    clustering_key ck = clustering_key::from_exploded(*schema, lower_values);
    ++*it;
    target.resize(std::distance(target.begin(), it) + 1);
    prefix_values.push_back(std::move(target));
    clustering_key upper_limit = clustering_key::from_exploded(*schema, prefix_values);
    // The usual case: a half-open range ending at the incremented target, e.g.
    // [(prefix_values, "abc"), (prefix_values, "abd")) for target "abc".
    return query::clustering_range::make(query::clustering_range::bound(std::move(ck)), query::clustering_range::bound(std::move(upper_limit), false));
}

static query::clustering_range calculate_ck_bound(schema_ptr schema, const column_definition& ck_cdef, const rjson::value& comp_definition, const rjson::value& attrs) {
    auto op = get_comparison_operator(comp_definition);
    const size_t expected_attrs_size = (op == comparison_operator_type::BETWEEN) ? 2 : 1;
    if (attrs.Size() != expected_attrs_size) {
        throw api_error::validation(format("{} arguments expected for a sort key restriction: {}", expected_attrs_size, attrs));
    }
    bytes raw_value = get_key_from_typed_value(attrs[0], ck_cdef);
    clustering_key ck = clustering_key::from_single_value(*schema, raw_value);
    switch (op) {
    case comparison_operator_type::EQ:
        return query::clustering_range(ck);
    case comparison_operator_type::LE:
        return query::clustering_range::make_ending_with(query::clustering_range::bound(ck));
    case comparison_operator_type::LT:
        return query::clustering_range::make_ending_with(query::clustering_range::bound(ck, false));
    case comparison_operator_type::GE:
        return query::clustering_range::make_starting_with(query::clustering_range::bound(ck));
    case comparison_operator_type::GT:
        return query::clustering_range::make_starting_with(query::clustering_range::bound(ck, false));
    case comparison_operator_type::BETWEEN: {
        bytes raw_upper_limit = get_key_from_typed_value(attrs[1], ck_cdef);
        clustering_key upper_limit = clustering_key::from_single_value(*schema, raw_upper_limit);
        return query::clustering_range::make(query::clustering_range::bound(ck), query::clustering_range::bound(upper_limit));
    }
    case comparison_operator_type::BEGINS_WITH: {
        // raw_value cannot be empty here - get_key_from_typed_value() above
        // rejects empty key values.
        // NOTICE(sarna): A range starting with given prefix and ending (non-inclusively) with a string "incremented" by a single
        // character at the end. Throws for NUMBER instances.
        if (!ck_cdef.type->is_compatible_with(*utf8_type)) {
            throw api_error::validation(fmt::format("BEGINS_WITH operator cannot be applied to type {}", type_to_string(ck_cdef.type)));
        }
        // KeyConditions supports only a single sort key column, so there are
        // no preceding equality-constrained columns to pass as a prefix.
        return get_clustering_range_for_begins_with({}, std::move(raw_value), schema);
    }
    default:
        throw api_error::validation(format("Operator {} not supported for sort key", comp_definition));
    }
}

// Calculates primary key bounds from KeyConditions.
// number_of_user_specified_range_keys is the number of leading clustering
// columns that make up the RANGE key the user asked for.
static std::pair<dht::partition_range_vector, std::vector<query::clustering_range>>
calculate_bounds_conditions(schema_ptr schema, uint8_t number_of_user_specified_range_keys, const rjson::value& conditions) {
    dht::partition_range_vector partition_ranges;
    std::vector<query::clustering_range> ck_bounds;

    for (auto it = conditions.MemberBegin(); it != conditions.MemberEnd(); ++it) {
        sstring key = rjson::to_sstring(it->name);
        const rjson::value& condition = it->value;

        const rjson::value& comp_definition = rjson::get(condition, "ComparisonOperator");
        const rjson::value& attr_list = rjson::get(condition, "AttributeValueList");

        const column_definition& pk_cdef = schema->partition_key_columns().front();
        if (key == pk_cdef.name_as_text()) {
            if (!partition_ranges.empty()) {
                throw api_error::validation("Currently only a single restriction per key is allowed");
            }
            partition_ranges.push_back(calculate_pk_bound(schema, pk_cdef, comp_definition, attr_list));
        }
        // KeyConditions is rejected earlier for composite keys, so this is 0 or 1.
        for (const auto& ck_cdef : schema->clustering_key_columns() | std::views::take(number_of_user_specified_range_keys)) {
            if (key == ck_cdef.name_as_text()) {
                if (!ck_bounds.empty()) {
                    throw api_error::validation("Currently only a single restriction per key is allowed");
                }
                ck_bounds.push_back(calculate_ck_bound(schema, ck_cdef, comp_definition, attr_list));
            }
        }
    }

    // Validate that a query's conditions must be on the hash key, and
    // optionally also on the sort key if it exists.
    if (partition_ranges.empty()) {
        throw api_error::validation(format("Query missing condition on hash key '{}'", schema->partition_key_columns().front().name_as_text()));
    }
    if (number_of_user_specified_range_keys == 0) {
        if (conditions.MemberCount() != 1) {
            throw api_error::validation("Only one condition allowed in table with only hash key");
        }
    } else {
        if (conditions.MemberCount() == 2 && ck_bounds.empty()) {
            throw api_error::validation(format("Query missing condition on sort key '{}'", schema->clustering_key_columns().front().name_as_text()));
        } else if (conditions.MemberCount() > 2) {
            throw api_error::validation("Only one or two conditions allowed in table with hash key and sort key");
        }
    }

    if (ck_bounds.empty()) {
        ck_bounds.push_back(query::clustering_range::make_open_ended_both_sides());
    }

    return {std::move(partition_ranges), std::move(ck_bounds)};
}

// Extract the top-level column name specified in a KeyConditionExpression.
// If a nested attribute path is given, a ValidationException is generated.
// If the column name is a #reference to ExpressionAttributeNames, the
// reference is resolved.
// Note this function returns a string_view, which may refer to data in the
// given parsed::value or expression_attribute_names.
static std::string_view get_toplevel(const parsed::value& v,
        const rjson::value* expression_attribute_names,
        std::unordered_set<std::string>& used_attribute_names)
{
    const parsed::path& path = std::get<parsed::path>(v._value);
    if (path.has_operators()) {
        throw api_error::validation("KeyConditionExpression does not support nested attributes");
    }
    std::string_view column_name = path.root();
    if (column_name.size() > 0 && column_name[0] == '#') {
        used_attribute_names.emplace(column_name);
        if (!expression_attribute_names) {
            throw api_error::validation(
                    fmt::format("ExpressionAttributeNames missing, entry '{}' required by KeyConditionExpression",
                            column_name));
        }
        const rjson::value* value = rjson::find(*expression_attribute_names, column_name);
        if (!value || !value->IsString()) {
            throw api_error::validation(
                    fmt::format("ExpressionAttributeNames missing entry '{}' required by KeyConditionExpression",
                            column_name));
        }
        column_name = rjson::to_string_view(*value);
    }
    return column_name;
}

// Extract a constant value specified in a KeyConditionExpression.
// This constant was originally parsed as a reference (:name) to a member of
// ExpressionAttributeValues, but at this point, after resolve_value(), it
// was already converted into a JSON value.
// This function decodes the value (using its given expected type) into bytes
// which Scylla uses as the actual key value. If the value has the wrong type,
// or the input had other problems, a ValidationException is thrown.
static bytes get_constant_value(const parsed::value& v,
        const column_definition& column)
{
    const parsed::constant& constant = std::get<parsed::constant>(v._value);
    const parsed::constant::literal& lit = std::get<parsed::constant::literal>(constant._value);
    return get_key_from_typed_value(*lit, column);
}

// condition_expression_and_list extracts a list of ANDed primitive conditions
// from a condition_expression. This is useful for KeyConditionExpression,
// which may not use OR or NOT. If the given condition_expression does use
// OR or NOT, this function throws a ValidationException.
static void condition_expression_and_list(
        const parsed::condition_expression& condition_expression,
        std::vector<const parsed::primitive_condition*>& conditions)
{
    if (condition_expression._negated) {
        throw api_error::validation("KeyConditionExpression cannot use NOT");
    }
    std::visit(overloaded_functor {
        [&] (const parsed::primitive_condition& cond) {
            conditions.push_back(&cond);
        },
        [&] (const parsed::condition_expression::condition_list& list) {
            if (list.op == '|' && list.conditions.size() > 1) {
                throw api_error::validation("KeyConditionExpression cannot use OR");
            }
            for (const parsed::condition_expression& cond : list.conditions) {
                condition_expression_and_list(cond, conditions);
            }
        }
    }, condition_expression._expression);
}

// Calculates primary key bounds from KeyConditionExpression.
// number_of_user_specified_range_keys is the number of leading clustering
// columns that make up the RANGE key the user asked for.
static std::pair<dht::partition_range_vector, std::vector<query::clustering_range>>
calculate_bounds_condition_expression(schema_ptr schema,
        uint8_t number_of_user_specified_range_keys,
        const rjson::value& expression,
        const rjson::value* expression_attribute_values,
        std::unordered_set<std::string>& used_attribute_values,
        const rjson::value* expression_attribute_names,
        std::unordered_set<std::string>& used_attribute_names,
        parsed::expression_cache& parsed_expression_cache)
{
    if (!expression.IsString()) {
        throw api_error::validation("KeyConditionExpression must be a string");
    }
    if (expression.GetStringLength() == 0) {
        throw api_error::validation("KeyConditionExpression must not be empty");
    }
    // We parse the KeyConditionExpression with the same parser we use for
    // ConditionExpression. But KeyConditionExpression only supports a subset
    // of the ConditionExpression features, so we have many additional
    // verifications below that the key condition is legal. Briefly, a valid
    // key condition must contain an equality condition on each partition key
    // column, and at most one sort-key range.
    parsed::condition_expression p;
    try {
        p = parsed_expression_cache.parse_condition_expression(rjson::to_string_view(expression), "KeyConditionExpression");
    } catch(expressions_syntax_error& e) {
        throw api_error::validation(e.what());
    }
    resolve_condition_expression(p,
            expression_attribute_names, expression_attribute_values,
            used_attribute_names, used_attribute_values);
    std::vector<const parsed::primitive_condition*> conditions;
    condition_expression_and_list(p, conditions);

    uint8_t pk_size = schema->partition_key_size();
    uint8_t total_size = pk_size + number_of_user_specified_range_keys;

    // Scylla allows an equality constraint on every column of the partition
    // key, plus constraints on a *prefix* of the sort key columns: with N sort
    // key columns the query may constrain the first M (M <= N) and leave the
    // rest unconstrained, but it may not skip one in the middle (constraining
    // the 1st and 3rd, say). The first M-1 of those must be equalities; only
    // the last constrained column may instead carry a range constraint -
    // BETWEEN, begins_with(), or an inequality.
    // Base tables and LSIs always have exactly one partition key column and at
    // most one sort key column, but GSIs may have a composite partition key
    // made of up to 4 HASH columns, and a composite sort key made of up to 4
    // RANGE columns - so below we look up both partition key and sort key
    // conditions by name.

    // Describes the (at most one) non-equality condition allowed on the
    // sort key - a BETWEEN, a begins_with(), or an inequality (<, <=, >, >=).
    // It must be on the last sort key position that has any condition on it.
    enum class sk_range_kind { BETWEEN, BEGINS_WITH, INEQUALITY };
    struct sk_range_condition {
        sk_range_kind kind;
        parsed::primitive_condition::type op = parsed::primitive_condition::type::UNDEFINED;
        int toplevel_ind = 0;
        bytes value1;
        bytes value2; // only used for BETWEEN (the upper bound)
    };
    // A single restriction slot for one partition key or sort key column.
    // restrictions is indexed in schema key order: the first pk_size slots are
    // the partition key, the remaining number_of_user_specified_range_keys
    // slots are the sort key -
    // so a slot's index doubles as its key position, and comparing an index
    // against pk_size tells HASH from RANGE. At most 1 sort key restriction
    // ever has "range" set.
    struct key_restriction {
        const column_definition* column;
        std::optional<bytes> eq_value;
        std::optional<sk_range_condition> range;
    };
    std::vector<key_restriction> restrictions;
    restrictions.reserve(total_size);
    for (const column_definition& cdef : schema->partition_key_columns()) {
        restrictions.push_back(key_restriction{.column = &cdef});
    }
    for (const column_definition& cdef : schema->clustering_key_columns() | std::views::take(number_of_user_specified_range_keys)) {
        restrictions.push_back(key_restriction{.column = &cdef});
    }
    // Finds the position in restrictions of the given column name, if it is a
    // key column at all.
    auto find_restriction_pos = [&restrictions] (std::string_view key) -> std::optional<uint8_t> {
        auto it = std::ranges::find_if(
            restrictions,
            [&key] (const key_restriction& r) {
                return r.column->name_as_text() == key;
            }
        );
        if (it == restrictions.end()) {
            return std::nullopt;
        }
        return static_cast<uint8_t>(std::ranges::distance(restrictions.begin(), it));
    };

    dht::partition_range_vector partition_ranges;
    std::vector<query::clustering_range> ck_bounds;
    // Index in restrictions of the single range condition.
    std::optional<uint8_t> range_index;
    for (const parsed::primitive_condition* condp : conditions) {
        const parsed::primitive_condition& cond = *condp;
        // In all comparison operators, one operand must be a column name,
        // the other is a constant (value reference). We remember which is
        // which in toplevel_ind, and also the column name in key (not just
        // for comparison operators).
        std::string_view key;
        int toplevel_ind;
        switch (cond._values.size()) {
        case 1: {
            // The only legal single-value condition is a begin_with() function,
            // and it must have two parameters - a top-level attribute and a
            // value reference..
            const parsed::value::function_call *f = std::get_if<parsed::value::function_call>(&cond._values[0]._value);
            if (!f) {
                throw api_error::validation("KeyConditionExpression cannot be just a value");
            }
            if (f->_function_name != "begins_with") {
                throw api_error::validation(
                        fmt::format("KeyConditionExpression function '{}' not supported",f->_function_name));
            }
            if (f->_parameters.size() != 2 || !f->_parameters[0].is_path() ||
                    !f->_parameters[1].is_constant()) {
                throw api_error::validation(
                        "KeyConditionExpression begins_with() takes attribute and value");
            }
            key = get_toplevel(f->_parameters[0], expression_attribute_names, used_attribute_names);
            toplevel_ind = -1;
            break;
        }
        case 2:
            if (cond._values[0].is_path() && cond._values[1].is_constant()) {
                toplevel_ind = 0;
            } else if (cond._values[1].is_path() && cond._values[0].is_constant()) {
                toplevel_ind = 1;
            } else {
                throw api_error::validation("KeyConditionExpression must compare attribute with constant");
            }
            key = get_toplevel(cond._values[toplevel_ind],  expression_attribute_names, used_attribute_names);
            break;
        case 3:
            // Only BETWEEN has three operands. First must be a column name,
            // two other must be value references (constants):
            if (cond._op != parsed::primitive_condition::type::BETWEEN) {
                // Shouldn't happen unless we have a bug in the parser
                throw std::logic_error(format("Wrong number of values {} in primitive_condition", cond._values.size()));
            }
            if (cond._values[0].is_path() && cond._values[1].is_constant() && cond._values[2].is_constant()) {
                toplevel_ind = 0;
                key = get_toplevel(cond._values[0], expression_attribute_names, used_attribute_names);
            } else {
                throw api_error::validation("KeyConditionExpression must compare attribute with constants");
            }
            break;
        default:
            // Shouldn't happen unless we have a bug in the parser
            throw std::logic_error(format("Wrong number of values {} in primitive_condition", cond._values.size()));
        }
        if (cond._op == parsed::primitive_condition::type::IN) {
            throw api_error::validation("KeyConditionExpression does not support IN operator");
        } else if (cond._op == parsed::primitive_condition::type::NE) {
            throw api_error::validation("KeyConditionExpression does not support NE operator");
        }
        std::optional<uint8_t> pos = find_restriction_pos(key);
        if (!pos) {
            throw api_error::validation(fmt::format(
                    "KeyConditionExpression condition on non-key attribute {}", key));
        }
        key_restriction& restriction = restrictions[*pos];
        if (cond._op == parsed::primitive_condition::type::EQ) {
            // the EQ operator (=) is the only one which can be used for both
            // the partition key and sort key:
            if (restriction.eq_value || restriction.range) {
                throw api_error::validation(
                        "KeyConditionExpression allows only one condition for each key");
            }
            restriction.eq_value = get_constant_value(cond._values[!toplevel_ind], *restriction.column);
            continue;
        }
        // If we're still here, it's any other operator besides EQ, and these
        // are allowed *only* on the sort key:
        if (*pos < pk_size) {
            throw api_error::validation(
                    fmt::format("KeyConditionExpression: HASH key {} must use an equality (=) condition, other conditions are not supported", key));
        }
        if (restriction.eq_value || range_index) {
            throw api_error::validation(
                    "KeyConditionExpression: the RANGE key allows only one non-equality condition");
        }
        if (cond._op == parsed::primitive_condition::type::BETWEEN) {
            restriction.range = sk_range_condition{
                .kind = sk_range_kind::BETWEEN,
                .value1 = get_constant_value(cond._values[1], *restriction.column),
                .value2 = get_constant_value(cond._values[2], *restriction.column),
            };
        } else if (cond._values.size() == 1) {
            // We already verified above, that this case this can only be a
            // function call to begins_with(), with the first parameter the
            // key, the second the value reference.
            bytes raw_value = get_constant_value(
                    std::get<parsed::value::function_call>(cond._values[0]._value)._parameters[1], *restriction.column);
            if (!restriction.column->type->is_compatible_with(*utf8_type)) {
                // begins_with() supported on bytes and strings (both stored
                // in the database as strings) but not on numbers.
                throw api_error::validation(
                        fmt::format("KeyConditionExpression begins_with() not supported on type {}",
                                type_to_string(restriction.column->type)));
            }
            restriction.range = sk_range_condition{
                .kind = sk_range_kind::BEGINS_WITH,
                .value1 = std::move(raw_value),
            };
        } else {
            // All remaining operators (LT, LE, GT, GE) have one value
            // reference parameter in index !toplevel_ind.
            restriction.range = sk_range_condition{
                .kind = sk_range_kind::INEQUALITY,
                .op = cond._op,
                .toplevel_ind = toplevel_ind,
                .value1 = get_constant_value(cond._values[!toplevel_ind], *restriction.column),
            };
        }
        range_index = *pos;
    }

    std::vector<bytes> raw_pk_values;
    raw_pk_values.reserve(pk_size);
    for (uint8_t i = 0; i < pk_size; ++i) {
        if (!restrictions[i].eq_value) {
            throw api_error::validation(
                    format("KeyConditionExpression: HASH key {} must have an equality (=) condition", restrictions[i].column->name_as_text()));
        }
        raw_pk_values.push_back(std::move(*restrictions[i].eq_value));
    }
    partition_key pk = partition_key::from_exploded(*schema, raw_pk_values);
    auto decorated_key = dht::decorate_key(*schema, pk);
    partition_ranges.push_back(dht::partition_range(std::move(decorated_key)));

    std::optional<uint8_t> max_sk_index_set;
    std::optional<uint8_t> first_unset_idx;
    // pk_size is at least 1 (every table has a partition key; a composite
    // GSI HASH key has up to 4 columns), and restrictions.size() is pk_size
    // plus up to 4 genuine RANGE key columns - so the backwards unsigned
    // loop counter cannot wrap.
    for (uint8_t i = static_cast<uint8_t>(restrictions.size()) - 1; i >= pk_size; --i) {
        const key_restriction& r = restrictions[i];
        if (!r.eq_value && !r.range) {
            first_unset_idx = i;
        }
        if (r.range && max_sk_index_set) {
            throw api_error::validation(
                    format("KeyConditionExpression: RANGE key attribute {} must have an equality (=) "
                            "condition, because the later attribute {} has a condition",
                            r.column->name_as_text(),
                            restrictions[*max_sk_index_set].column->name_as_text()));
        }
        if ((r.eq_value || r.range) && !max_sk_index_set) {
            max_sk_index_set = i;
        }
    }
    if (first_unset_idx && max_sk_index_set
        && *first_unset_idx < *max_sk_index_set) {
        throw api_error::validation(
                format("KeyConditionExpression: RANGE key attribute {} must have an equality (=) "
                        "condition, because the later attribute {} has a condition",
                        restrictions[*first_unset_idx].column->name_as_text(),
                        restrictions[*max_sk_index_set].column->name_as_text()));
    }

    if (!max_sk_index_set) {
        // No sort key condition at all - a hash-only query.
        ck_bounds.push_back(query::clustering_range::make_open_ended_both_sides());
    } else if (!range_index) {
        // All restricted sort key positions (pk_size..max_sk_index_set) are EQ.
        // Build a clustering key prefix match.
        std::vector<bytes> raw_ck_values;
        raw_ck_values.reserve(*max_sk_index_set - pk_size + 1);
        for (uint8_t i = pk_size; i <= *max_sk_index_set; ++i) {
            raw_ck_values.push_back(std::move(*restrictions[i].eq_value));
        }
        clustering_key ck = clustering_key::from_exploded(*schema, raw_ck_values);
        ck_bounds.push_back(query::clustering_range(std::move(ck)));
    } else {
        sk_range_condition& sk_range = *restrictions[*range_index].range;
        // sk_range.value1 can't be empty - validated by the parser.
        std::vector<bytes> prefix_values;
        prefix_values.reserve(*range_index - pk_size);
        for (uint8_t i = pk_size; i < *range_index; ++i) {
            prefix_values.push_back(std::move(*restrictions[i].eq_value));
        }
        switch (sk_range.kind) {
        case sk_range_kind::BETWEEN: {
            std::vector<bytes> lo_values(prefix_values);
            lo_values.push_back(std::move(sk_range.value1));
            std::vector<bytes> hi_values = std::move(prefix_values);
            hi_values.push_back(std::move(sk_range.value2));
            clustering_key ck1 = clustering_key::from_exploded(*schema, lo_values);
            clustering_key ck2 = clustering_key::from_exploded(*schema, hi_values);
            ck_bounds.push_back(query::clustering_range::make(
                    query::clustering_range::bound(std::move(ck1)), query::clustering_range::bound(std::move(ck2))));
            break;
        }
        case sk_range_kind::BEGINS_WITH: {
            ck_bounds.push_back(get_clustering_range_for_begins_with(std::move(prefix_values), std::move(sk_range.value1), schema));
            break;
        }
        case sk_range_kind::INEQUALITY: {
            clustering_key prefix_bound_key = clustering_key::from_exploded(*schema, prefix_values);
            prefix_values.push_back(std::move(sk_range.value1));
            clustering_key ck = clustering_key::from_exploded(*schema, prefix_values);
            // One end of the range is ck = (prefix_values, value), inclusive
            // or exclusive depending on the operator. The other end is
            // prefix_bound_key = (prefix_values) alone: a clustering prefix
            // used as an inclusive start bound means
            // (prefix_values, -inf, ..., -inf) and as an inclusive end bound
            // (prefix_values, +inf, ..., +inf), so it spans exactly the rows
            // sharing prefix_values. The resulting ranges are:
            //   col <  v: [(prefix_values, -inf, ..., -inf), ck)
            //   col <= v: [(prefix_values, -inf, ..., -inf), ck]
            //   col >  v: (ck, (prefix_values, +inf, ..., +inf)]
            //   col >= v: [ck, (prefix_values, +inf, ..., +inf)]
            // With empty prefix_values the other end of the range is unbounded.
            if ((sk_range.op == parsed::primitive_condition::type::LT && sk_range.toplevel_ind == 0) ||
                (sk_range.op == parsed::primitive_condition::type::GT && sk_range.toplevel_ind == 1)) {
                ck_bounds.push_back(query::clustering_range::make(query::clustering_range::bound(std::move(prefix_bound_key)), query::clustering_range::bound(std::move(ck), false)));
            } else if ((sk_range.op == parsed::primitive_condition::type::GT && sk_range.toplevel_ind == 0) ||
                    (sk_range.op == parsed::primitive_condition::type::LT && sk_range.toplevel_ind == 1)) {
                ck_bounds.push_back(query::clustering_range::make(query::clustering_range::bound(std::move(ck), false), query::clustering_range::bound(std::move(prefix_bound_key))));
            } else if ((sk_range.op == parsed::primitive_condition::type::LE && sk_range.toplevel_ind == 0) ||
                    (sk_range.op == parsed::primitive_condition::type::GE && sk_range.toplevel_ind == 1)) {
                ck_bounds.push_back(query::clustering_range::make(query::clustering_range::bound(std::move(prefix_bound_key)), query::clustering_range::bound(std::move(ck))));
            } else if ((sk_range.op == parsed::primitive_condition::type::GE && sk_range.toplevel_ind == 0) ||
                    (sk_range.op == parsed::primitive_condition::type::LE && sk_range.toplevel_ind == 1)) {
                ck_bounds.push_back(query::clustering_range::make(query::clustering_range::bound(std::move(ck)), query::clustering_range::bound(std::move(prefix_bound_key))));
            } else {
                // Shouldn't happen unless we have a bug in the parser
                throw std::logic_error(format("Unexpected operator {} for RANGE-key range condition",
                        static_cast<int>(sk_range.op)));
            }
            break;
        }
        default:
            // Shouldn't happen unless we have a bug in the parser
            throw std::logic_error(format("Unknown sk_range_kind {} for sort-key range condition", static_cast<int>(sk_range.kind)));
        }
    }
    return {std::move(partition_ranges), std::move(ck_bounds)};
}

// Parses a JSON array of DynamoDB typed numbers (e.g., [{"N":"1"},{"N":"2"}])
// into an std::vector<float>. Throws api_error::validation if the value
// is invalid (e.g., contains non-numbers) or the vector's length doesn't
// match the required dimensions.
static std::vector<float> parse_vector_array_of_dynamodb_numbers(const rjson::value& value, int dimensions, std::string_view source) {
    std::vector<float> out;
    throwing_assert(value.IsArray());
    const auto& arr = value.GetArray();
    if ((int)arr.Size() != dimensions) {
        throw api_error::validation(
            format("{} length {} does not match index Dimensions {}",
                source, arr.Size(), dimensions));
    }
    out.reserve(arr.Size());
    for (const rjson::value& elem : arr) {
        if (!elem.IsObject()) {
            throw api_error::validation(
                format("{} must contain only numbers", source));
        }
        const rjson::value* n_val = rjson::find(elem, "N");
        if (!n_val || !n_val->IsString()) {
            throw api_error::validation(
                format("{} must contain only numbers", source));
        }
        std::string_view num_str = rjson::to_string_view(*n_val);
        float f;
        auto [ptr, ec] = std::from_chars(num_str.data(), num_str.data() + num_str.size(), f);
        if (ec != std::errc{} || ptr != num_str.data() + num_str.size() || !std::isfinite(f)) {
            throw api_error::validation(
                format("{} element '{}' is not a valid number", source, num_str));
        }
        out.push_back(f);
    }
    return out;
}

// Parses a JSON array of JSON numbers (e.g., [1, 2]) into an std::vector<float>.
// Throws api_error::validation if the value is invalid (e.g., contains non-
// numbers) or the vector's length doesn't match the required dimensions.
static std::vector<float> parse_vector_array_of_json_numbers(const rjson::value& value, int dimensions, std::string_view source) {
    std::vector<float> out;
    throwing_assert(value.IsArray());
    const auto& arr = value.GetArray();
    if ((int)arr.Size() != dimensions) {
        throw api_error::validation(
            format("{} length {} does not match index Dimensions {}",
                source, arr.Size(), dimensions));
    }
    out.reserve(arr.Size());
    for (const rjson::value& elem : arr) {
        if (!elem.IsNumber()) {
            throw api_error::validation(
                format("{} must contain only numbers", source));
        }
        float f = static_cast<float>(elem.GetDouble());
        if (!std::isfinite(f)) {
            throw api_error::validation(
                format("{} element '{}' cannot be represented as a 32-bit float",
                    source, elem.GetDouble()));
        }
        out.push_back(f);
    }
    return out;
}

// Parses a vector value (of type "FLOAT32VECTOR" or "L"-of-"N") into an
// std::vector<float>. Throws api_error::validation if the value is invalid
// or the vector's length doesn't match the required dimensions.
static std::vector<float> parse_vector(const rjson::value& value, int dimensions, std::string_view source) {
    if (value.IsArray()) {
        // A direct JSON array of DynamoDB-encoded numbers, e.g., [{"N":"1"},
        // {"N":"2"}]. We can get this when parsing the SearchVector parameter.
        return parse_vector_array_of_dynamodb_numbers(value, dimensions, source);
    }
    // If value was not an array, it needs to be a typed value, with type either
    // "FLOAT32VECTOR" or "L" (list of "N" numbers).
    if (!value.IsObject() || value.MemberCount() != 1) {
        throw api_error::validation(format("{} must be a value with type 'FLOAT32VECTOR' or 'L'", source));
    }
    const auto& member = *value.MemberBegin();
    std::string_view type_name = rjson::to_string_view(member.name);
    if (type_name == float32vector_type_name) {
        // "FLOAT32VECTOR" type: array of JSON floating-point numbers.
        if (!member.value.IsArray()) {
            throw api_error::validation(
                format("{} FLOAT32VECTOR must be a list of numbers", source));
        }
        return parse_vector_array_of_json_numbers(member.value, dimensions, source);
    }
    // Remaining legal option is "L" type (list of "N" numbers).
    if (type_name != "L" || !member.value.IsArray()) {
        throw api_error::validation(
            format("{} must be a list of numbers", source));
    }
    return parse_vector_array_of_dynamodb_numbers(member.value, dimensions, source);
}

// Converts a DynamoDB typed value (e.g. {"S": "hello"} or {"N": "42"}) to a
// JSON value in the format expected by the vector store pre-filter.
// The value's DynamoDB type tag must match expected_type (the SearchSchema
// attribute's declared AttributeType); a mismatch triggers a
// ValidationException. Only the types S (string), N (number) and B (binary) -
// the three types allowed by validate_search_schema() for a SearchSchema
// HASH or INLINE_FILTER attribute - are supported; any other type (L, M, SS,
// NS, BS, BOOL, NULL, ...) triggers a ValidationException.
static rjson::value value_to_prefilter_json(const rjson::value& value, const std::string& attribute_name, const std::string& expected_type) {
    if (!value.IsObject() || value.MemberCount() != 1) {
        throw api_error::validation(
            "value in SearchConditionExpression must be a typed DynamoDB value");
    }
    auto it = value.MemberBegin();
    std::string_view type_tag = rjson::to_string_view(it->name);
    const rjson::value& inner = it->value;
    if (type_tag != expected_type) {
        throw api_error::validation(fmt::format(
            "Type mismatch in SearchConditionExpression: "
            "expected type {} for attribute {}, got type {}",
            expected_type, attribute_name, type_tag));
    }
    if (type_tag == "S") {
        if (!inner.IsString()) {
            throw api_error::validation("S type value must be a string");
        }
        return rjson::copy(inner);
    } else if (type_tag == "N") {
        if (!inner.IsString()) {
            throw api_error::validation("N type value must be a string");
        }
        // Return the number string as-is to preserve full "decimal" type
        // precision and range, not 64-bit double. The vector store will
        // parse this string as BigDecimal.
        return rjson::copy(inner);
    } else if (type_tag == "B") {
        if (!inner.IsString()) {
            throw api_error::validation("B type value must be a string");
        }
        // Decode the DynamoDB-style base64 value into raw bytes, then
        // re-encode as the "0x"-prefixed hex string the vector store expects
        // for a Blob filter value - the same convention already used (in
        // reverse) by decode_fc_column_value() below to decode a B-typed
        // filtering column coming back from the vector store.
        bytes raw_bytes = *unwrap_bytes(inner, true);
        return rjson::from_string(fmt::format("0x{}", to_hex(raw_bytes)));
    }
    throw api_error::validation(format(
        "Type '{}' is not supported in SearchConditionExpression; "
        "only S (string), N (number) and B (binary) are supported", type_tag));
}

// Converts a single primitive condition from a parsed SearchConditionExpression
// to the vector store's pre-filter JSON format, appended to restrictions_arr.
// attribute_types maps the vector index's SearchSchema attribute names to
// their declared AttributeType (see search_schema_info::attribute_types);
// any attribute not in this map at all (i.e. not declared in SearchSchema)
// triggers a ValidationException.
static void primitive_condition_to_prefilter(
        const parsed::primitive_condition& cond,
        const search_schema_info& ss_info,
        bool extra_operators,
        rjson::value& restrictions_arr)
{
    using ctype = parsed::primitive_condition::type;

    // Return the attribute name and declared AttributeType for a
    // parsed::value that must be a top-level attribute path referencing a
    // SearchSchema attribute of the vector index.
    auto require_search_schema_col = [&](const parsed::value& v) -> std::pair<const std::string&, const std::string&> {
        const parsed::path& path = std::get<parsed::path>(v._value);
        if (path.has_operators()) {
            throw api_error::validation(
                "SearchConditionExpression does not support nested attribute paths");
        }
        auto it = ss_info.attribute_types.find(path.root());
        if (it == ss_info.attribute_types.end()) {
            throw api_error::validation(format(
                "SearchConditionExpression references attribute '{}' which is not declared in the "
                "vector index's SearchSchema; only SearchSchema attributes can "
                "be used for filtering", path.root()));
        }
        return {it->first, it->second};
    };

    // Extract the resolved DynamoDB JSON value from a parsed::constant literal.
    auto require_resolved_val = [](const parsed::value& v) -> const rjson::value& {
        if (!v.is_constant()) {
            throw api_error::validation(
                "value in SearchConditionExpression must be a constant");
        }
        const parsed::constant& c = std::get<parsed::constant>(v._value);
        // We're after resolve_condition_expression(), so only literals remain
        // not ":name" references.
        throwing_assert(std::holds_alternative<parsed::constant::literal>(c._value));
        return *std::get<parsed::constant::literal>(c._value);
    };

    // The DynamoDB Vector Search API only allows the "=" comparator in
    // SearchConditionExpression - unlike KeyConditionExpression/
    // FilterExpression, it has no support for <, <=, >, >=, IN or BETWEEN,
    // even though the vector store can evaluate them. DynamoDB's own
    // documentation says these are "not yet available", so the
    // alternator_vector_search_extra_operators configuration option enables
    // them for users who want them before DynamoDB catches up.
    if (!extra_operators && cond._op != ctype::EQ) {
        throw api_error::validation(
            "SearchConditionExpression only supports the \"=\" comparator");
    }
    // Even with that option enabled, the extra operators are allowed only on
    // INLINE_FILTER attributes: the SearchSchema's HASH attribute partitions
    // the vector index, so - like a query's partition key - it can only be
    // matched for equality.
    auto check_op_allowed_on = [&] (const std::string& col_name) {
        if (cond._op != ctype::EQ && ss_info.hash_attribute && *ss_info.hash_attribute == col_name) {
            throw api_error::validation(format(
                "SearchConditionExpression only supports the \"=\" comparator for '{}', "
                "the SearchSchema HASH attribute", col_name));
        }
    };

    if (cond._op == ctype::EQ || cond._op == ctype::LT || cond._op == ctype::LE ||
            cond._op == ctype::GT || cond._op == ctype::GE) {
        // Binary comparison: one operand is a column path, the other a constant.
        throwing_assert(cond._values.size() == 2);
        bool col_left = cond._values[0].is_path();
        bool col_right = cond._values[1].is_path();
        if ((!col_left && !col_right) || (col_left && col_right)) {
            throw api_error::validation(
                "SearchConditionExpression comparison must compare an attribute to a constant");
        }
        const parsed::value& col_v   = col_left ? cond._values[0] : cond._values[1];
        const parsed::value& const_v = col_left ? cond._values[1] : cond._values[0];
        auto [col_name, expected_type] = require_search_schema_col(col_v);
        check_op_allowed_on(col_name);

        // The vector store only supports comparisons of the form
        // "col OP const" where the column name is on the left, so we need to
        // rewrite "const < col" to "col > const", flipping the comparison
        // direction.
        const char* op_str;
        if (col_left) {
            switch (cond._op) {
            case ctype::EQ: op_str = "=="; break;
            case ctype::LT: op_str = "<";  break;
            case ctype::LE: op_str = "<="; break;
            case ctype::GT: op_str = ">";  break;
            case ctype::GE: op_str = ">="; break;
            // The outer "if" guarantees cond._op is one of EQ/LT/LE/GT/GE;
            // the default cases below are unreachable by construction.
            default: on_internal_error(elogger, "can't happen");
            }
        } else {
            switch (cond._op) {
            case ctype::EQ: op_str = "=="; break;
            case ctype::LT: op_str = ">";  break; // const < col -> col > const
            case ctype::LE: op_str = ">="; break; // const <= col -> col >= const
            case ctype::GT: op_str = "<";  break; // const > col -> col < const
            case ctype::GE: op_str = "<="; break; // const >= col -> col <= const
            default: on_internal_error(elogger, "can't happen");
            }
        }
        auto rhs_json = value_to_prefilter_json(require_resolved_val(const_v), col_name, expected_type);
        auto restriction = rjson::empty_object();
        rjson::add(restriction, "type", rjson::from_string(op_str));
        rjson::add(restriction, "lhs", rjson::from_string(col_name));
        rjson::add(restriction, "rhs", std::move(rhs_json));
        rjson::push_back(restrictions_arr, std::move(restriction));

    } else if (cond._op == ctype::IN) {
        // IN operator: first value is the column, the remaining are constants.
        if (cond._values.empty() || !cond._values[0].is_path()) {
            throw api_error::validation(
                "SearchConditionExpression IN must have an attribute name as its first operand");
        }
        auto [col_name, expected_type] = require_search_schema_col(cond._values[0]);
        check_op_allowed_on(col_name);
        auto rhs_arr = rjson::empty_array();
        for (size_t i = 1; i < cond._values.size(); ++i) {
            rjson::push_back(rhs_arr, value_to_prefilter_json(
                    require_resolved_val(cond._values[i]), col_name, expected_type));
        }
        auto restriction = rjson::empty_object();
        rjson::add(restriction, "type", rjson::from_string("IN"));
        rjson::add(restriction, "lhs", rjson::from_string(col_name));
        rjson::add(restriction, "rhs", std::move(rhs_arr));
        rjson::push_back(restrictions_arr, std::move(restriction));

    } else if (cond._op == ctype::BETWEEN) {
        // a BETWEEN b AND c is expanded to two restrictions: a >= b AND a <= c.
        if (cond._values.size() != 3 || !cond._values[0].is_path() ||
                !cond._values[1].is_constant() || !cond._values[2].is_constant()) {
            throw api_error::validation(
                "SearchConditionExpression BETWEEN must have an attribute and two constant bounds");
        }
        auto [col_name, expected_type] = require_search_schema_col(cond._values[0]);
        check_op_allowed_on(col_name);
        auto lower_json = value_to_prefilter_json(require_resolved_val(cond._values[1]), col_name, expected_type);
        auto upper_json = value_to_prefilter_json(require_resolved_val(cond._values[2]), col_name, expected_type);
        auto col_json = rjson::from_string(col_name);

        auto restr_ge = rjson::empty_object();
        rjson::add(restr_ge, "type", rjson::from_string(">="));
        rjson::add(restr_ge, "lhs", rjson::copy(col_json));
        rjson::add(restr_ge, "rhs", std::move(lower_json));
        rjson::push_back(restrictions_arr, std::move(restr_ge));

        auto restr_le = rjson::empty_object();
        rjson::add(restr_le, "type", rjson::from_string("<="));
        rjson::add(restr_le, "lhs", std::move(col_json));
        rjson::add(restr_le, "rhs", std::move(upper_json));
        rjson::push_back(restrictions_arr, std::move(restr_le));

    } else {
        throw api_error::validation(
            "SearchConditionExpression uses an unsupported operator; supported "
            "operators are =, <, <=, >, >=, IN, BETWEEN");
    }
}

// Parses a SearchConditionExpression from a vector search request and builds
// a pre-filter JSON object for the vector store (same format as the CQL
// filter in vector_search/filter.cc). The expression may only reference
// attributes declared in the vector index's SearchSchema (ss_info) - its
// HASH and INLINE_FILTER attributes. Returns an empty JSON object if no
// SearchConditionExpression is present.
static rjson::value parse_vector_search_prefilter(
        parsed::expression_cache& parsed_expr_cache,
        const rjson::value& request,
        const search_schema_info& ss_info,
        bool extra_operators,
        std::unordered_set<std::string>& used_attribute_names,
        std::unordered_set<std::string>& used_attribute_values)
{
    const rjson::value* search_cond_expr = rjson::find(request, "SearchConditionExpression");
    if (!search_cond_expr) {
        return rjson::empty_object();
    }
    if (!search_cond_expr->IsString()) {
        throw api_error::validation("SearchConditionExpression must be a string");
    }
    if (search_cond_expr->GetStringLength() == 0) {
        throw api_error::validation("SearchConditionExpression must not be empty");
    }

    parsed::condition_expression parsed_expr;
    try {
        parsed_expr = parsed_expr_cache.parse_condition_expression(
                rjson::to_string_view(*search_cond_expr), "SearchConditionExpression");
    } catch (expressions_syntax_error& e) {
        throw api_error::validation(e.what());
    }

    const rjson::value* attr_names  = rjson::find(request, "ExpressionAttributeNames");
    const rjson::value* attr_values = rjson::find(request, "ExpressionAttributeValues");
    resolve_condition_expression(parsed_expr, attr_names, attr_values,
            used_attribute_names, used_attribute_values);

    // Flatten the expression into AND-connected primitive conditions.
    // OR and NOT are rejected by condition_expression_and_list().
    std::vector<const parsed::primitive_condition*> conditions;
    condition_expression_and_list(parsed_expr, conditions);

    auto restrictions_arr = rjson::empty_array();
    for (const parsed::primitive_condition* cond : conditions) {
        primitive_condition_to_prefilter(*cond, ss_info, extra_operators, restrictions_arr);
    }

    if (restrictions_arr.Empty()) {
        return rjson::empty_object();
    }

    auto result = rjson::empty_object();
    rjson::add(result, "restrictions", std::move(restrictions_arr));
    rjson::add(result, "allow_filtering", rjson::value(true));
    return result;
}

// Converts a similarity score (float) to a JSON value. JSON does not support
// infinite or NaN values, so if the score is infinite (which can happen with
// the DOT_PRODUCT similarity function on non-normalized vectors) we clamp to
// the nearest representable finite float.
static rjson::value similarity_to_json(float s) {
    if (!std::isfinite(s)) {
        s = s > 0 ? std::numeric_limits<float>::max() : std::numeric_limits<float>::lowest();
    }
    return rjson::value(s);
}

// DynamoDB has the same three "distance functions" as ScyllaDB's vector store,
// but the numeric values that we get back as "similarity" from the vector
// store (see vector_search::primary_key::similarity) is different from the
// "distance" that DynamoDB's SearchVectors defines. It's quite easy to convert
// between the two, but there is a different conversion function for each
// similarity function:
static float score_from_similarity_cosine(float similarity) {
    // score is the cosine distance 1-cos_sim, in [0, 2].
    // similarity == (1+cos_sim)/2, so score == 2*(1-similarity).
    return 2.0f * (1.0f - similarity);
}
static float score_from_similarity_euclidean(float similarity) {
    // score is the raw (non-squared) L2 distance.
    // similarity == 1/(1+score^2), so score == sqrt(1/similarity - 1).
    // If for some reason similarity is slightly above 1.0 (can't happen
    // realistically...) 1.0f / similarity - 1.0f will be slightly negative
    // and sqrt() will return NaN - but this is a case of maximual similarity
    // where we prefer to return minimal distance (0), not NaN. So just
    // in case, we clamp the sqrt argument at 0.0f.
    return std::sqrt(std::max(0.0f, 1.0f / similarity - 1.0f));
}
static float score_from_similarity_dot_product(float similarity) {
    // Score is the raw dot product (higher = more similar, unlike
    // the other two DistanceFunctions).
    // similarity == (1+dot_product)/2, so dot_product == 2*similarity - 1.
    return 2.0f * similarity - 1.0f;
}

// Picks, once per request, which of the above conversion functions to use
// for a given index's DistanceFunction - so we don't need to compare the
// DistanceFunction string again for every single result.
using score_from_similarity_fn = float (*)(float);
static score_from_similarity_fn pick_score_from_similarity(std::string_view distance_function) {
    if (distance_function == "EUCLIDEAN") {
        return score_from_similarity_euclidean;
    } else if (distance_function == "DOT_PRODUCT") {
        return score_from_similarity_dot_product;
    } else {
        return score_from_similarity_cosine;
    }
}

future<executor::request_return_type> executor::query(client_state& client_state, tracing::trace_state_ptr trace_state, service_permit permit, rjson::value request, std::unique_ptr<audit::audit_info_alternator>& audit_info) {
    _stats.api_operations.query++;
    elogger.trace("Querying {}", request);

    auto [schema, table_type, index_name] = get_table_or_view(_proxy, request);
    db::consistency_level cl = get_read_consistency(request);
    maybe_audit(audit_info, audit::statement_category::QUERY, schema->ks_name(), schema->cf_name(), "Query", request, cl);

    lw_shared_ptr<stats> per_table_stats = get_stats_from_schema(_proxy, *schema);
    per_table_stats->api_operations.query++;
    tracing::add_alternator_table_name(trace_state, schema->cf_name());
    auto start_time = std::chrono::steady_clock::now();

    rjson::value* exclusive_start_key = rjson::find(request, "ExclusiveStartKey");
    if (exclusive_start_key) {
        check_exclusive_start_key_attributes(*exclusive_start_key, *schema);
    }
    if (table_type == table_or_view_type::gsi && cl != db::consistency_level::LOCAL_ONE) {
        return make_ready_future<request_return_type>(api_error::validation(
                "Consistent reads are not allowed on global indexes (GSI)"));
    }
    rjson::value* limit_json = rjson::find(request, "Limit");
    uint32_t limit = limit_json ? limit_json->GetUint64() : std::numeric_limits<uint32_t>::max();
    if (limit <= 0) {
        return make_ready_future<request_return_type>(api_error::validation("Limit must be greater than 0"));
    }

    const bool forward = get_bool_attribute(request, "ScanIndexForward", true);

    rjson::value* key_conditions = rjson::find(request, "KeyConditions");
    rjson::value* key_condition_expression = rjson::find(request, "KeyConditionExpression");
    std::unordered_set<std::string> used_attribute_values;
    std::unordered_set<std::string> used_attribute_names;
    if (key_conditions && key_condition_expression) {
        throw api_error::validation("Query does not allow both "
                "KeyConditions and KeyConditionExpression to be given together");
    } else if (!key_conditions && !key_condition_expression) {
        throw api_error::validation("Query must have one of "
                "KeyConditions or KeyConditionExpression");
    }

    uint8_t pk_size = schema->partition_key_size();

    // How many of the schema's leading clustering columns are the RANGE key
    // the user actually asked for. This is computed for every table we query,
    // not just for GSIs: for a base table it is simply that table's own
    // sort key, so 0 or 1 columns and every clustering column is the user's.
    // Views are where the two can differ - Scylla appends the base table's
    // key columns to every view's key, because a view's key must contain the
    // whole base key, so the views backing GSIs and LSIs carry trailing
    // clustering columns the user never asked for (for an LSI, which has no
    // tag, genuine_range_key_count()'s fallback of at most one genuine range
    // key is exactly right). Those exist solely for
    // materialized-view correctness and must stay invisible through the API.
    // The schema alone cannot tell the two apart - the count comes from a tag
    // written when the GSI was created (see genuine_range_key_count()).
    uint8_t number_of_user_specified_range_keys = genuine_range_key_count(*schema, db::get_tags_of_table(schema));

    // Reject a GSI or any other composite table (like alternator system tables).
    // FIXME: DynamoDB does accept the legacy KeyConditions parameter on a
    // composite-key GSI - only Alternator refuses it, deliberately: there we
    // support just the newer KeyConditionExpression. This is a known (and very
    // low priority) compatibility hole, tracked by issue #31393 and by the
    // xfailing test
    // test/alternator/test_gsi_composite_keys.py::test_gsi_composite_keyconditions.
    if (key_conditions && (pk_size > 1 || number_of_user_specified_range_keys > 1)) {
        if (table_type == table_or_view_type::gsi) {
            return make_ready_future<executor::request_return_type>(api_error::validation(
                "Legacy KeyConditions are not supported for composite key GSIs in Alternator"));
        }
        return make_ready_future<executor::request_return_type>(api_error::validation(
            "Legacy KeyConditions are not supported for composite keys in Alternator"));
    }

    const rjson::value* expression_attribute_names = rjson::find(request, "ExpressionAttributeNames");
    const rjson::value* expression_attribute_values = rjson::find(request, "ExpressionAttributeValues");

    // exactly one of key_conditions or key_condition_expression
    auto [partition_ranges, ck_bounds] = key_conditions
                ? calculate_bounds_conditions(schema, number_of_user_specified_range_keys, *key_conditions)
                : calculate_bounds_condition_expression(schema, number_of_user_specified_range_keys, *key_condition_expression,
                        expression_attribute_values,
                        used_attribute_values,
                        expression_attribute_names,
                        used_attribute_names, *_parsed_expression_cache);
    if (exclusive_start_key) {
        check_exclusive_start_key_in_query_bounds(*exclusive_start_key, schema, partition_ranges, ck_bounds, forward);
    }

    filter filter(*_parsed_expression_cache, request, filter::request_type::QUERY,
            used_attribute_names, used_attribute_values);

    // A query is not allowed to filter on the partition key or the sort key.
    // The partition key may have up to 4 columns (composite GSI hash key);
    // the sort key may also have up to 4 genuine columns (composite GSI
    // range key). Like DynamoDB, name the offending parameter - the legacy
    // QueryFilter or the newer FilterExpression - in the error message.
    const char* filter_param = filter.is_legacy_conditions() ? "QueryFilter" : "Filter expression";
    for (const column_definition& cdef : schema->partition_key_columns()) {
        if (filter.filters_on(cdef.name_as_text())) {
            return make_ready_future<request_return_type>(api_error::validation(
                    format("{} can only contain non-primary key attributes: Partition key attribute: {}", filter_param, cdef.name_as_text())));
        }
    }
    for (const column_definition& cdef : schema->clustering_key_columns() | std::views::take(number_of_user_specified_range_keys)) {
        if (filter.filters_on(cdef.name_as_text())) {
            return make_ready_future<request_return_type>(api_error::validation(
                    format("{} can only contain non-primary key attributes: Sort key attribute: {}", filter_param, cdef.name_as_text())));
        }
    }

    if (table_type == table_or_view_type::gsi || table_type == table_or_view_type::lsi) {
        validate_only_projected_attrs_in_filter(*schema, index_name, filter);
    }

    select_type select = parse_select(request, table_type);
    auto attrs_to_get = calculate_attrs_to_get(request, *_parsed_expression_cache, used_attribute_names, select);
    // Set if we need to read the items from the base table.
    schema_ptr lsi_base_schema = keys_only_base_schema(_proxy, schema, table_type, index_name, select, attrs_to_get);
    verify_all_are_used(expression_attribute_names, used_attribute_names, "ExpressionAttributeNames", "Query");
    verify_all_are_used(expression_attribute_values, used_attribute_values, "ExpressionAttributeValues", "Query");

    query::partition_slice::option_set opts;
    opts.set_if<query::partition_slice::option::reversed>(!forward);

    auto f = lsi_base_schema
        ? do_query_lsi_with_base_fetch(_proxy, schema, lsi_base_schema, exclusive_start_key,
                std::move(partition_ranges), std::move(ck_bounds), std::move(attrs_to_get), limit, cl,
                std::move(filter), opts, client_state, _stats, std::move(trace_state), std::move(permit),
                _enforce_authorization, _warn_authorization)
        : do_query(_proxy, schema, exclusive_start_key, std::move(partition_ranges), std::move(ck_bounds), std::move(attrs_to_get), limit, cl,
                std::move(filter), opts, client_state, _stats, std::move(trace_state), std::move(permit), _enforce_authorization, _warn_authorization);
    return f.then([this, per_table_stats, start_time] (request_return_type result) {
        auto duration = std::chrono::steady_clock::now() - start_time;
        _stats.api_operations.query_latency.mark(duration);
        per_table_stats->api_operations.query_latency.mark(duration);
        return result;
    });
}

// Decode the indexed vector, which the vector store returns - when ann()'s
// return_columns asks for it - as a JSON array of numbers reconstructed from
// the index, i.e. the 32-bit floats the index holds rather than the possibly
// higher-precision numbers which were written. We return it as a list ("L")
// of numbers ("N"), as DynamoDB does, even if the item's attribute was
// written as the ScyllaDB-only FLOAT32VECTOR type.
static rjson::value decode_vector_column_value(const std::string& attr_name, const rjson::value& raw) {
    if (!raw.IsArray()) {
        throw api_error::internal(format("Vector store returned a non-array value for vector column '{}'", attr_name));
    }
    rjson::value list = rjson::empty_array();
    for (const rjson::value& element : raw.GetArray()) {
        if (!element.IsNumber()) {
            throw api_error::internal(format("Vector store returned a non-numeric element for vector column '{}'", attr_name));
        }
        rjson::value number = rjson::empty_object();
        rjson::add_with_string_name(number, "N", rjson::from_string(fmt::format("{}", element.GetFloat())));
        rjson::push_back(list, std::move(number));
    }
    rjson::value wrapped = rjson::empty_object();
    rjson::add_with_string_name(wrapped, "L", std::move(list));
    return wrapped;
}

// Decode a single "fc" (filtering column) column's value, as returned in
// vector_search::primary_key::column_values (see ann()'s return_columns),
// into Alternator's typed JSON attribute-value representation ({"S": ...},
// {"N": ...}, etc.)
//
// Two kinds of "fc" column exist, requiring different decoding - see
// compute_extra_fc_attributes() in executor.cc:
//  * A SearchSchema HASH/INLINE_FILTER attribute has a declared type (S, N
//    or B, recorded in ss_info.attribute_types). The vector store decodes
//    its stored value into that CQL type (Text/Decimal/Blob respectively)
//    and returns it as a plain JSON string - the text itself for S, the
//    decimal digits for N, or "0x"-prefixed hex bytes for B (see the
//    vector store's parse_alternator_scalar()). We just need to re-wrap
//    that string into Alternator's typed JSON.
//  * A Projection NonKeyAttribute with no declared type has no known CQL
//    type, so the vector store just stores (and returns) the *original*
//    self-describing serialized attribute value exactly as it appears in
//    the base table's ":attrs" map, as a "0x"-prefixed hex Blob (see the
//    vector store's db_index.rs comment on a filtering column added purely
//    for an Alternator Projection's sake). deserialize_item() - the same
//    function used to decode ":attrs" map entries elsewhere in this file -
//    turns that back into Alternator's typed JSON directly.
static rjson::value decode_fc_column_value(const std::string& attr_name, const rjson::value& raw, const search_schema_info& ss_info) {
    if (!raw.IsString()) {
        throw api_error::internal(format("Vector store returned a non-string value for filtering column '{}'", attr_name));
    }
    std::string_view hex_or_text = rjson::to_string_view(raw);
    // from_hex() throws std::invalid_argument on a string which isn't valid
    // hex, so check the prefix and convert in one place.
    auto hex_to_bytes = [&attr_name] (std::string_view hex) {
        if (!hex.starts_with("0x")) {
            throw api_error::internal(format("Vector store returned a malformed hex value for filtering column '{}'", attr_name));
        }
        try {
            return from_hex(hex.substr(2));
        } catch (const std::invalid_argument&) {
            throw api_error::internal(format("Vector store returned a malformed hex value for filtering column '{}'", attr_name));
        }
    };
    auto type_it = ss_info.attribute_types.find(attr_name);
    if (type_it == ss_info.attribute_types.end()) {
        bytes raw_bytes = hex_to_bytes(hex_or_text);
        return deserialize_item(bytes_view(raw_bytes));
    }
    rjson::value wrapped = rjson::empty_object();
    if (type_it->second == "B") {
        bytes raw_bytes = hex_to_bytes(hex_or_text);
        rjson::add_with_string_name(wrapped, "B", rjson::from_string(base64_encode(raw_bytes)));
    } else {
        // "S" and "N" both come back as a plain JSON string that Alternator
        // already stores/expects verbatim (N is a decimal-digit string too).
        rjson::add_with_string_name(wrapped, type_it->second, rjson::copy(raw));
    }
    return wrapped;
}

// Convert a failure of an ann() call to the vector store into the api_error
// to return to the client. Most of these failures - the vector store being
// unreachable, its address not resolving, the request timing out, or the
// reply being unparsable - are considered temporary failures, so we return
// api_error::internal (InternalServerError) to indicate a temporary failure
// and suggest to the client that they can retry the request.
// We return a permanent failure (ValidationException) only if the vector
// store is disabled in the configuration, or the vector store itself reported
// an error with a 4xx status code.
static api_error api_error_from_vector_store_error(const vector_search::vector_store_client::ann_error& error) {
    const sstring msg = std::visit(vector_search::error_visitor{}, error);
    return std::visit(overloaded_functor{
        [&msg] (const vector_search::disabled_error&) {
            return api_error::validation(msg);
        },
        [&msg] (const vector_search::service_error& e) {
            return e.status >= seastar::http::reply::status_type::internal_server_error
                    ? api_error::internal(msg)
                    : api_error::validation(msg);
        },
        [&msg] (const auto&) {
            return api_error::internal(msg);
        },
    }, error);
}

// The SearchVectors operation. This is a new API introduced by DynamoDB for
// doing vector search, and is separate request from the classic Query
// operation.
future<executor::request_return_type> executor::search_vectors(client_state& client_state, tracing::trace_state_ptr trace_state, service_permit permit, rjson::value request, std::unique_ptr<audit::audit_info_alternator>& audit_info) {
    _stats.api_operations.search_vectors++;
    schema_ptr base_schema = get_table(_proxy, request);
    maybe_audit(audit_info, audit::statement_category::QUERY, base_schema->ks_name(), base_schema->cf_name(), "SearchVectors", request, db::consistency_level::LOCAL_ONE);
    lw_shared_ptr<alternator::stats> per_table_stats = get_stats_from_schema(_proxy, *base_schema);
    per_table_stats->api_operations.search_vectors++;
    tracing::add_alternator_table_name(trace_state, base_schema->cf_name());
    auto mark_latency = [this, &per_table_stats, start_time = std::chrono::steady_clock::now()]() {
        auto duration = std::chrono::steady_clock::now() - start_time;
        _stats.api_operations.search_vectors_latency.mark(duration);
        per_table_stats->api_operations.search_vectors_latency.mark(duration);
    };

    // If vector search is requested, IndexName must be given and must
    // refer to a vector index - not to a GSI or LSI.
    const rjson::value* index_name_v = rjson::find(request, "IndexName");
    if (!index_name_v || !index_name_v->IsString()) {
        co_return api_error::validation(
            "SearchVectors requires IndexName referring to a vector index");
    }
    std::string_view index_name = rjson::to_string_view(*index_name_v);
    int dimensions = 0;
    bool is_vector = false;
    score_from_similarity_fn score_from_similarity = nullptr;
    search_schema_info ss_info;
    std::optional<std::vector<std::string>> projection;
    std::string vector_attribute_name;
    for (const index_metadata& im : base_schema->indices()) {
        if (im.name() == index_name) {
            const auto& opts = im.options();
            // The only secondary index we expect to see is a vector index.
            // We also expect it to have a valid "dimensions".
            auto it = opts.find(db::index::secondary_index::custom_class_option_name);
            if (it == opts.end() || it->second != "vector_index") {
                on_internal_error(elogger, fmt::format("IndexName '{}' is a secondary index but not a vector index.", index_name));
            }
            it = opts.find("dimensions");
            if (it != opts.end()) {
                try {
                    dimensions = std::stoi(it->second);
                } catch (std::logic_error&) {}
            }
            throwing_assert(dimensions > 0);
            it = opts.find("similarity_function");
            if (it != opts.end()) {
                score_from_similarity = pick_score_from_similarity(it->second);
            }
            throwing_assert(score_from_similarity);
            ss_info = get_search_schema_info(im);
            projection = get_vector_index_non_key_attributes(im);
            if (auto target_it = opts.find(cql3::statements::index_target::target_option_name); target_it != opts.end()) {
                vector_attribute_name = get_vector_index_target_column(target_it->second);
            }
            is_vector = true;
            break;
        }
    }
    if (!is_vector) {
        co_return api_error::validation(
            format("SearchVectors IndexName '{}' is not a vector index.", index_name));
    }
    // SearchVector is a required parameter of SearchVectors.
    // SearchVector should be a DynamoDB value of type "L" (a list of "N"
    // numbers) or the Alternator-specific "FLOAT32VECTOR" type (an array of
    // JSON floats). The number of elements must be exactly the "dimensions"
    // defined for this vector index. We'll now validate all these assumptions
    // and parse all the numbers in the vector into an std::vector<float>
    // search_vec - the type that ann() wants.
    const rjson::value* search_vector = rjson::find(request, "SearchVector");
    if (!search_vector) {
        co_return api_error::validation(
            "SearchVectors requires a SearchVector parameter");
    }
    std::vector<float> search_vec = parse_vector(*search_vector, dimensions, "SearchVector");

    // TopK - the number of nearest neighbors to return - is mandatory for
    // vector search:
    const rjson::value* topk_json = rjson::find(request, "TopK");
    if (!topk_json || !topk_json->IsUint()) {
        co_return api_error::validation("SearchVectors requires a positive integer TopK parameter");
    }
    uint32_t topk = topk_json->GetUint();
    // The maximum TopK for vector search matches the CQL constant
    // max_query_limit in external_index_select_statement.
    static constexpr uint32_t max_topk = 1000;
    if (topk == 0 || topk > max_topk) {
        co_return api_error::validation(
            format("TopK must be between 1 and {}", max_topk));
    }

    // SearchVectors is not "Query", and doesn't support these options which
    // Query supports: Limit (use TopK), ConsistentRead, ExclusiveStartKey,
    // ScanIndexForward, Select (use BaseRead instead - see below) and
    // AttributesToGet (use ProjectionExpression).
    static constexpr std::string_view unsupported_query_params[] = {
        "Limit", "ConsistentRead", "ExclusiveStartKey", "ScanIndexForward", "Select",
        "AttributesToGet"};
    for (std::string_view unsupported : unsupported_query_params) {
        if (rjson::find(request, unsupported)) {
            co_return api_error::validation(
                format("SearchVectors does not support the {} parameter", unsupported));
        }
    }

    std::unordered_set<std::string> used_attribute_names;
    std::unordered_set<std::string> used_attribute_values;
    // BaseRead is an Alternator-only extension:
    // * BaseRead=false (the default) is the DynamoDB-compatible mode:
    //   the response is built entirely out of the results of a query to
    //   the vector store, and can contain only attributes projected
    //   into the vector index. A ProjectionExpression naming anything else
    //   is silently ignored, just like a ProjectionExpression naming an
    //   attribute the item doesn't have.
    // * BaseRead=true asks the vector store *only* for the items keys, and
    //   then reads the full items from the base table and uses them to
    //   return any requested non-key attributes. This allows
    //   ProjectionExpression to name any base table attribute, not just
    //   ones projected into the index, and also returns up-to-date
    //   data from the base table even for projected attributes.
    // With no explicit ProjectionExpression, both modes aim to return
    // "the entire item" - but this means different things in the two modes:
    // BaseRead=false's "entire item" is the vector index's own copy (which
    // only has the projected attributes), while BaseRead=true's is the full
    // item from the base table.
    const rjson::value* base_read_v = rjson::find(request, "BaseRead");
    bool base_read = false;
    if (base_read_v && !base_read_v->IsNull()) {
        if (!base_read_v->IsBool()) {
            co_return api_error::validation("BaseRead parameter must be a boolean");
        }
        base_read = base_read_v->GetBool();
    }
    // What ends up in the response Item is decided below by attrs_to_get_opt
    // - an attrs_to_get, the same "which attributes to keep" map type used
    // by GetItem/Query/Scan (std::nullopt there means "no restriction,
    // return the whole item"). The next few variables - base_key_attrs,
    // vector_store_attrs and projection_type_all - are just schema/index
    // facts reused by more than one branch below when computing
    // attrs_to_get_opt and deciding whether a base-table read is needed;
    // they don't decide anything by themselves.
    //
    // base_key_attrs: the smallest possible projection - just the base
    // table's own primary key column names (partition + clustering). These
    // are schema column names, not user input, so there's no risk of
    // duplicates or overlapping paths to guard against here - a plain map
    // insertion (not attribute_path_map_add(), which exists for that) is
    // all that's needed.
    // attrs_to_get_node holds a std::unique_ptr internally (for nested
    // ProjectionExpression paths), so attrs_to_get as a whole is move-only -
    // make_base_key_attrs() is called twice below (for base_key_attrs and to
    // seed vector_store_attrs) rather than building it once and copying it.
    auto make_base_key_attrs = [&] {
        return base_schema->primary_key_columns()
            | std::views::transform([] (const column_definition& cdef) {
                return std::make_pair<std::string, alternator::attrs_to_get_node>(cdef.name_as_text(), {}); })
            | std::ranges::to<alternator::attrs_to_get>();
    };
    alternator::attrs_to_get base_key_attrs = make_base_key_attrs();
    // vector_store_attrs: every attribute name this specific vector index
    // actually stores and can answer about an item, without ever reading
    // the base table - base_key_attrs, plus the SearchSchema's
    // HASH/INLINE_FILTER attributes, plus (for ProjectionType=INCLUDE) the
    // Projection's NonKeyAttributes.
    alternator::attrs_to_get vector_store_attrs = make_base_key_attrs();
    if (ss_info.hash_attribute && !vector_store_attrs.contains(*ss_info.hash_attribute)) {
        vector_store_attrs.emplace(*ss_info.hash_attribute, alternator::attrs_to_get_node{});
    }
    for (const std::string& attr : ss_info.inline_filter_attributes) {
        if (!vector_store_attrs.contains(attr)) {
            vector_store_attrs.emplace(attr, alternator::attrs_to_get_node{});
        }
    }
    if (projection) {
        for (const std::string& attr : *projection) {
            if (!vector_store_attrs.contains(attr)) {
                vector_store_attrs.emplace(attr, alternator::attrs_to_get_node{});
            }
        }
    }
    // projection_type_all: true for ProjectionType=ALL, i.e. the index's
    // Projection setting (fixed when the index was created) declares every
    // attribute of the item projected - see get_vector_index_non_key_attributes()
    // in executor_util.cc for why an engaged-but-empty projection means ALL
    // (as opposed to a disengaged projection, which means KEYS_ONLY).
    // Because there's no finite list of "every attribute" to fetch from the
    // vector store (see vector_store_attrs above), this is the one case
    // where the default (no explicit ProjectionExpression) response needs a
    // base-table read even under BaseRead=false - see the base-table
    // fallback further down.
    bool projection_type_all = projection.has_value() && projection->empty();

    // set attrs_to_get_opt to the list of attributes that should be returned
    // in the response (or unset if *all* attributes are request). The user
    // can set this list *explicitly* via the ProjectionExpression parameter.
    // If it wasn't given, the default list of attributes to return is
    // vector_store_attrs.
    std::optional<alternator::attrs_to_get> explicit_attrs =
        calculate_attrs_to_get(request, *_parsed_expression_cache, used_attribute_names);
    const bool has_explicit_attrs = explicit_attrs.has_value();
    std::optional<alternator::attrs_to_get> attrs_to_get_opt;
    if (has_explicit_attrs) {
        attrs_to_get_opt = std::move(explicit_attrs);
        if (!base_read && !projection_type_all) {
            // In DynamoDB-compatible (BaseRead=false) mode, an explicit
            // ProjectionExpression still can't reach outside what's
            // actually projected into the vector index: real
            // DynamoDB's vector index storage physically doesn't have
            // anything else. The one exception is the vector attribute
            // itself, which can always be requested explicitly (see
            // test_searchvectors_projectionexpression_vs_projectiontype).
            // An attribute outside this set is silently omitted, not an
            // error - the same way a ProjectionExpression naming an
            // attribute the item doesn't have is silently omitted.
            // (ProjectionType=ALL is excluded from this restriction because
            // vector_store_attrs there isn't the real projected set - see
            // projection_type_all above - so nothing should be filtered out
            // by it; the base-table fallback below handles ALL instead.)
            std::erase_if(*attrs_to_get_opt, [&] (const auto& kv) {
                return kv.first != vector_attribute_name && !vector_store_attrs.contains(kv.first);
            });
        }
        // BaseRead=true: no restriction at all - that's the whole point.
    } else {
        // No explicit request: both BaseRead values mean the same thing
        // conceptually - "the entire item" - just a different copy of it.
        //   BaseRead=false: vector_store_attrs, the vector index's own copy
        //   - which only ever has the projected attributes to begin with,
        //   so that's its "entire item" (disengaged for ProjectionType=ALL,
        //   which has no finite list - see projection_type_all above - so
        //   this falls through to the base-table fallback below just like
        //   an explicit request naming an unavailable attribute would).
        //   BaseRead=true: the base table's row, in full (std::nullopt) -
        //   the only way to ask for "everything" without knowing every
        //   attribute name in advance, recovering the old Select=
        //   ALL_ATTRIBUTES' role.
        attrs_to_get_opt = (!base_read && !projection_type_all)
            ? std::optional(std::move(vector_store_attrs)) : std::nullopt;
    }

    // SearchConditionExpression: pre-filter sent to the vector store before
    // ANN search. Only attributes declared in the vector index's
    // SearchSchema are allowed.
    rjson::value pre_filter = parse_vector_search_prefilter(
            *_parsed_expression_cache, request, ss_info,
            _proxy.data_dictionary().get_config().alternator_vector_search_extra_operators(),
            used_attribute_names, used_attribute_values);

    // FilterExpression: post-filter the vector search results. This is an
    // Alternator-only extension that does not exist in DynamoDB, and was
    // inspired by the same feature in Query on GSI/LSI.
    filter flt(*_parsed_expression_cache, request, filter::request_type::QUERY,
               used_attribute_names, used_attribute_values);
    // QueryFilter (the old-style API) is not supported for vector searches.
    // Use FilterExpression instead.
    if (rjson::find(request, "QueryFilter")) {
        co_return api_error::validation(
            "SearchVectors does not support QueryFilter; use FilterExpression instead");
    }

    const rjson::value* expression_attribute_names = rjson::find(request, "ExpressionAttributeNames");
    verify_all_are_used(expression_attribute_names, used_attribute_names, "ExpressionAttributeNames", "SearchVectors");
    const rjson::value* expression_attribute_values = rjson::find(request, "ExpressionAttributeValues");
    verify_all_are_used(expression_attribute_values, used_attribute_values, "ExpressionAttributeValues", "SearchVectors");

    // Verify the user has SELECT permission on the base table, as we
    // do for every type of read operation after validating the input
    // parameters.
    co_await verify_permission(_enforce_authorization, _warn_authorization,
            client_state, base_schema, auth::permission::SELECT, _stats);

    // The search implementation below has two distinct paths: the fast_path
    // performs only *only* an ANN request on the vector store, while the
    // !fast_path case asks the ANN to only return keys - and then goes back
    // to the base-table to fetch the full items (or parts of them).
    // Ideal, the "BaseRead" flag is exactly what should determine fast_path,
    // i.e., we should just have fast_path = !base_read. However, there are
    // a few additional cases:
    // 1. If the requested attributes are JUST the key columns, we really
    //    don't need to read anything beyond what the vector store's ANN
    //    results already give us - keys can't differ between the vector
    //    index and the base table. This holds regardless of BaseRead (so it
    //    can turn a would-be-slow BaseRead=true request into a fast one)
    //    and regardless of ProjectionType, including ALL, as long as
    //    attrs_to_get_opt reduces to just the keys - in practice this only
    //    ever happens for an explicit ProjectionExpression naming just the
    //    keys: the *default* (no explicit request) either
    //    already satisfies the main fast_path condition below on its own
    //    (BaseRead=false, ProjectionType != ALL), or - under BaseRead=true -
    //    is now the full item, not just the keys (see above), so it's never
    //    eligible for this shortcut either. This condition is checked below
    //    in a separate if() (after vs_return_columns is computed) that can
    //    turn fast_path on but never off, leaving vs_return_columns empty in
    //    that case - nothing beyond the keys is needed from the vector store
    //    either.
    // 2. If ProjectionType=ALL (projection_type_all), we currently CANNOT
    //    use the fast path even if BaseRead=false. This is because currently
    //    the vector store cannot store all attributes - just a list of named
    //    attributes. In this case we call back to !fast_path even if
    //    BaseRead=false, disobeying the BaseRead=false flag. Unfortunately
    //    we have no choice - the only other option would be to not allow
    //    BaseRead=false at all when ProjectionType=ALL.

    bool fast_path = !base_read && !projection_type_all;

    // vs_return_columns: the list of SearchSchema and Projection attributes
    // to ask the vector store to return alongside the primary keys - i.e.
    // the value passed as ann()'s own "return_columns" parameter. It is
    // empty in the slow path (we then ask the vector store just for keys),
    // and in the fast path it currently lists *all* attributes that the
    // vector store is known to hold (the SearchSchema and Projection
    // attributes).
    // FIXME: when there's an explicit ProjectionExpression and/or a
    // FilterExpression, vs_return_columns could be trimmed down to
    // just the attributes either of them actually references, instead of
    // always asking the vector store for everything it has. The current code
    // is correct - the extra attributes just get discarded afterward by
    // restrict_to_attrs() - but wastes vector store work
    // when the real request is narrow than the full projected set.
    std::vector<std::string> vs_return_columns;
    if (fast_path) {
        // If one of the attributes we want the vector store to give us is
        // both a base key and a SearchSchema attribute, we should not list it
        // in vs_return_columns, as the vector store already includes the key
        // columns in it's main response, and it's a waste to have it twice
        // (and will also cause us to produce response JSONs with duplicate
        // members).
        auto is_base_key = [&](const std::string& attr) {
            const column_definition* cdef = base_schema->get_column_definition(to_bytes(attr));
            return cdef && cdef->is_primary_key();
        };
        if (ss_info.hash_attribute && !is_base_key(*ss_info.hash_attribute)) {
            vs_return_columns.push_back(*ss_info.hash_attribute);
        }
        for (const std::string& attr : ss_info.inline_filter_attributes) {
            if (!is_base_key(attr)) {
                vs_return_columns.push_back(attr);
            }
        }
        if (projection) {
            for (const std::string& attr : *projection) {
                if (std::ranges::contains(vs_return_columns, attr) ||
                        attr == vector_attribute_name) {
                    continue;
                }
                if (!is_base_key(attr)) {
                    vs_return_columns.push_back(attr);
                }
            }
        }
        // If this request explicitly asked for the indexed vector, ask the
        // vector store to return it too - it reconstructs it from the index,
        // so unlike the attributes above we ask for it only when wanted. Only
        // an explicit ProjectionExpression counts: like DynamoDB, the default
        // response does not include the vector attribute even when the
        // index's Projection happens to list it.
        if (has_explicit_attrs && attrs_to_get_opt->contains(vector_attribute_name)) {
            vs_return_columns.push_back(vector_attribute_name);
        }
    }

    // Set fast_path = true in "additional case 1" described above (the
    // case where the request just needs keys), even if base_read=true.
    // If we have a FilterExpression, we won't use this shortcut because
    // the filter *may* reference attributes beyond the keys (FIXME: we
    // can check if it actually does, rather than just disqualifying
    // this optimization whenever a FilterExpression exists).
    if (!flt) {
        if (attrs_to_get_opt &&
            std::ranges::all_of(*attrs_to_get_opt, [&] (const auto& kv) {
                return base_key_attrs.contains(kv.first);
            })) {
            fast_path = true;
        }
    }

    // Query the vector store for the approximate nearest neighbors.
    // Each returned item includes a key, a score, and optionally additional
    // attributes specified by vs_return_columns.
    auto timeout = executor::default_timeout();
    abort_on_expiry aoe(timeout);
    // Note that we need routing=false so that the vector store will use
    // the specific index_name chosen by the user, and not route the request
    // to a different index on the same column just because it's newer
    // (which is what CQL wants).
    auto pkeys_result = co_await _vsc.ann(
            base_schema->ks_name(), std::string(index_name), base_schema,
            std::move(search_vec), topk, pre_filter, aoe.abort_source(), /*routing=*/false, vs_return_columns);
    if (!pkeys_result.has_value()) {
        co_return api_error_from_vector_store_error(pkeys_result.error());
    }
    std::vector<vector_search::primary_key>& pkeys = pkeys_result.value();
    _stats.vector_search.items_from_vs += pkeys.size();
    per_table_stats->vector_search.items_from_vs += pkeys.size();

    // fast_path: skip fetching from the base table entirely, and build items
    // directly from the key columns returned by the vector store plus
    // (when applicable) vs_return_columns's values, also returned by the
    // vector store (see vs_return_columns above). See the fast_path
    // computation above for exactly when this applies; any other case
    // needs the base-table fallback below.
    if (fast_path) {
        rjson::value search_results = rjson::empty_array();
        for (const auto& pkey : pkeys) {
            rjson::value item = rjson::empty_object();
            std::vector<bytes> exploded_pk = pkey.partition.key().explode();
            auto exploded_pk_it = exploded_pk.begin();
            for (const column_definition& cdef : base_schema->partition_key_columns()) {
                rjson::value key_val = rjson::empty_object();
                rjson::add_with_string_name(key_val, type_to_string(cdef.type), json_key_column_value(*exploded_pk_it, cdef));
                rjson::add_with_string_name(item, std::string_view(cdef.name_as_text()), std::move(key_val));
                ++exploded_pk_it;
            }
            if (base_schema->clustering_key_size() > 0) {
                std::vector<bytes> exploded_ck = pkey.clustering.explode();
                auto exploded_ck_it = exploded_ck.begin();
                for (const column_definition& cdef : base_schema->clustering_key_columns()) {
                    rjson::value key_val = rjson::empty_object();
                    rjson::add_with_string_name(key_val, type_to_string(cdef.type), json_key_column_value(*exploded_ck_it, cdef));
                    rjson::add_with_string_name(item, std::string_view(cdef.name_as_text()), std::move(key_val));
                    ++exploded_ck_it;
                }
            }
            for (const std::string& attr : vs_return_columns) {
                auto it = pkey.column_values.find(attr);
                if (it != pkey.column_values.end()) {
                    rjson::add_with_string_name(item, attr,
                            attr == vector_attribute_name
                                ? decode_vector_column_value(attr, it->second)
                                : decode_fc_column_value(attr, it->second, ss_info));
                }
            }
            if (flt && !flt.check(item)) {
                continue;
            }
            // For the default (no explicit ProjectionExpression) case,
            // item already matches
            // attrs_to_get_opt precisely - vs_return_columns is exactly
            // vector_store_attrs's non-key attributes - so this is a no-op.
            // For an explicit request, vs_return_columns may be a superset of
            // what was actually asked for (it always includes everything
            // available, to give FilterExpression above the full picture),
            // so trim it down now.
            if (has_explicit_attrs) {
                restrict_to_attrs(item, *attrs_to_get_opt);
            }
            rjson::value entry = rjson::empty_object();
            rjson::add(entry, "Item", std::move(item));
            rjson::add(entry, "Score", similarity_to_json(score_from_similarity(pkey.similarity)));
            rjson::push_back(search_results, std::move(entry));
        }
        auto count = static_cast<int>(search_results.Size());
        _stats.vector_search.returned_items += count;
        per_table_stats->vector_search.returned_items += count;
        _stats.returned_items += count;
        _stats.returned_items_histogram.add(count);
        per_table_stats->returned_items += count;
        per_table_stats->returned_items_histogram.add(count);
        rjson::value response = rjson::empty_object();
        rjson::add(response, "SearchResults", std::move(search_results));
        mark_latency();
        co_return rjson::print(std::move(response));
    }

    // If we're here, we're in the slow path (!fast_path) case - basically the
    // BaseRead=true case with a few footnotes already described above.
    // We have received from the vector store only the keys for each of the
    // matching item, and now we go back to the base table to fetch the items
    // with those keys and build the full response.
    // When a filter is present, we always fetch the full item so that all
    // attributes are available for filter evaluation, regardless of the
    // projection required for the final response.
    std::optional<alternator::attrs_to_get> attrs_to_get =
            flt ? std::nullopt : std::move(attrs_to_get_opt);

    rjson::value search_results = rjson::empty_array();

    // Read the items from the base table, in the order returned by the
    // vector store, to preserve vector-distance ordering in the response.
    _stats.vector_search.items_from_base_table += pkeys.size();
    per_table_stats->vector_search.items_from_base_table += pkeys.size();
    std::vector<base_table_key> base_keys;
    base_keys.reserve(pkeys.size());
    for (auto& pkey : pkeys) {
        base_keys.emplace_back(std::move(pkey.partition), std::move(pkey.clustering));
    }
    auto err = co_await read_items_from_base_table(_proxy, base_schema, std::move(base_keys), attrs_to_get,
            // Note we use LOCAL_QUORUM (ConsistentRead=true) to ensure the
            // base-table read doesn't pick up stale data. This is not
            // currently configurable - SearchVectors doesn't have a
            // ConsistentRead option.
            db::consistency_level::LOCAL_QUORUM,
            timeout, client_state, trace_state, permit,
            [&] (size_t i, std::optional<rjson::value> opt_item, uint64_t) {
        if (opt_item && (!flt || flt.check(*opt_item))) {
            // If a filter caused us to fall through here instead of
            // taking the fast-path early-exit above, attrs_to_get was
            // overridden to fetch the full item (so the filter had every
            // attribute available to check), and the projection this
            // request actually asked for (attrs_to_get_opt) was never
            // applied - apply it now, via the same restrict_to_attrs
            // used by the fast path above. When there was no filter,
            // attrs_to_get already equals attrs_to_get_opt, so opt_item
            // is already correctly restricted and this is a no-op.
            if (flt && attrs_to_get_opt) {
                restrict_to_attrs(*opt_item, *attrs_to_get_opt);
            }
            if (!has_explicit_attrs) {
                // Whenever there was no explicit ProjectionExpression,
                // the vector attribute itself is never included by
                // default - regardless of BaseRead -
                // matching DynamoDB's documented SearchVectors behavior
                // ("Vector data is large, and you typically don't need
                // it in the response... To include the vector
                // attribute, request it with a ProjectionExpression.").
                // It can still always be requested explicitly. When
                // attrs_to_get_opt is engaged (i.e. vector_store_attrs,
                // for ProjectionType=KEYS_ONLY/INCLUDE) it never includes
                // it anyway, so this is a no-op - it was never there to
                // begin with, or was already dropped by the
                // attrs_to_get_opt filtering above.
                rjson::remove_member(*opt_item, vector_attribute_name);
            }
            rjson::value entry = rjson::empty_object();
            rjson::add(entry, "Item", std::move(*opt_item));
            rjson::add(entry, "Score", similarity_to_json(score_from_similarity(pkeys[i].similarity)));
            rjson::push_back(search_results, std::move(entry));
        }
        return stop_iteration::no;
    });
    if (err) {
        co_return std::move(*err);
    }

    auto count = static_cast<int>(search_results.Size());
    _stats.vector_search.returned_items += count;
    per_table_stats->vector_search.returned_items += count;
    _stats.returned_items += count;
    _stats.returned_items_histogram.add(count);
    per_table_stats->returned_items += count;
    per_table_stats->returned_items_histogram.add(count);
    rjson::value response = rjson::empty_object();
    rjson::add(response, "SearchResults", std::move(search_results));
    mark_latency();
    co_return rjson::print(std::move(response));
}

// Converts a multi-row selection result to JSON compatible with DynamoDB.
// For each row, this method calls item_callback, which takes the size of
// the item as the parameter.
static future<std::vector<rjson::value>> describe_multi_item(schema_ptr schema,
        const query::partition_slice&& slice,
        shared_ptr<cql3::selection::selection> selection,
        foreign_ptr<lw_shared_ptr<query::result>> query_result,
        shared_ptr<const std::optional<attrs_to_get>> attrs_to_get,
        noncopyable_function<void(uint64_t)> item_callback) {
    cql3::selection::result_set_builder builder(*selection, gc_clock::now());
    query::result_view::consume(*query_result, slice, cql3::selection::result_set_builder::visitor(builder, *schema, *selection));
    auto result_set = builder.build();
    std::vector<rjson::value> ret;
    for (auto& result_row : result_set->rows()) {
        rjson::value item = rjson::empty_object();
        uint64_t item_length_in_bytes = 0;
        describe_single_item(*selection, result_row, *attrs_to_get, item, &item_length_in_bytes);
        if (item_callback) {
            item_callback(item_length_in_bytes);
        }
        ret.push_back(std::move(item));
        co_await coroutine::maybe_yield();
    }
    co_return ret;
}

// describe_item() wraps the result of describe_single_item() by a map
// as needed by the GetItem request. It should not be used for other purposes,
// use describe_single_item() instead.
static rjson::value describe_item(schema_ptr schema,
        const query::partition_slice& slice,
        const cql3::selection::selection& selection,
        const query::result& query_result,
        const std::optional<attrs_to_get>& attrs_to_get,
        consumed_capacity_counter& consumed_capacity,
        uint64_t& metric) {
    std::optional<rjson::value> opt_item = describe_single_item(std::move(schema), slice, selection, std::move(query_result), attrs_to_get, &consumed_capacity._total_bytes);
    rjson::value item_descr = rjson::empty_object();
    if (opt_item) {
        rjson::add(item_descr, "Item", std::move(*opt_item));
    }
    consumed_capacity.add_consumed_capacity_to_response_if_needed(item_descr);
    metric += consumed_capacity.get_half_units();
    return item_descr;
}

future<executor::request_return_type> executor::get_item(client_state& client_state, tracing::trace_state_ptr trace_state, service_permit permit, rjson::value request, std::unique_ptr<audit::audit_info_alternator>& audit_info) {
    _stats.api_operations.get_item++;
    auto start_time = std::chrono::steady_clock::now();
    elogger.trace("Getting item {}", request);

    schema_ptr schema = get_table(_proxy, request);
    lw_shared_ptr<stats> per_table_stats = get_stats_from_schema(_proxy, *schema);
    per_table_stats->api_operations.get_item++;
    tracing::add_alternator_table_name(trace_state, schema->cf_name());

    rjson::value& query_key = request["Key"];
    db::consistency_level cl = get_read_consistency(request);

    maybe_audit(audit_info, audit::statement_category::QUERY, schema->ks_name(), schema->cf_name(), "GetItem", request, cl);

    partition_key pk = pk_from_json(query_key, schema);
    dht::partition_range_vector partition_ranges{dht::partition_range(dht::decorate_key(*schema, pk))};

    std::vector<query::clustering_range> bounds;
    if (schema->clustering_key_size() == 0) {
        bounds.push_back(query::clustering_range::make_open_ended_both_sides());
    } else {
        clustering_key ck = ck_from_json(query_key, schema);
        bounds.push_back(query::clustering_range::make_singular(std::move(ck)));
    }
    check_key(query_key, schema);

    //TODO(sarna): It would be better to fetch only some attributes of the map, not all
    auto regular_columns =
            schema->regular_columns() | std::views::transform(&column_definition::id)
            | std::ranges::to<query::column_id_vector>();

    auto selection = cql3::selection::selection::wildcard(schema);

    auto partition_slice = query::partition_slice(std::move(bounds), {}, std::move(regular_columns), selection->get_query_options());
    auto command = ::make_lw_shared<query::read_command>(schema->id(), schema->version(), partition_slice, _proxy.get_max_result_size(partition_slice),
            query::tombstone_limit(_proxy.get_tombstone_limit()));

    std::unordered_set<std::string> used_attribute_names;
    auto attrs_to_get = calculate_attrs_to_get(request, *_parsed_expression_cache, used_attribute_names);
    const rjson::value* expression_attribute_names = rjson::find(request, "ExpressionAttributeNames");
    verify_all_are_used(expression_attribute_names, used_attribute_names, "ExpressionAttributeNames", "GetItem");
    rcu_consumed_capacity_counter add_capacity(request, cl == db::consistency_level::LOCAL_QUORUM);
    co_await verify_permission(_enforce_authorization, _warn_authorization, client_state, schema, auth::permission::SELECT, _stats);
    service::storage_proxy::result<service::storage_proxy::coordinator_query_result> rqr =
            co_await _proxy.query_result(
                schema, std::move(command), std::move(partition_ranges), cl,
                service::storage_proxy::coordinator_query_options(executor::default_timeout(), std::move(permit), client_state, trace_state));
    if (!rqr) {
        co_return create_api_error_from_coordinators_exception(std::move(rqr).assume_error());
    }
    auto qr = std::move(rqr).assume_value();
    per_table_stats->api_operations.get_item_latency.mark(std::chrono::steady_clock::now() - start_time);
    _stats.api_operations.get_item_latency.mark(std::chrono::steady_clock::now() - start_time);
    uint64_t rcu_half_units = 0;
    rjson::value res = describe_item(schema, partition_slice, *selection, *qr.query_result, std::move(attrs_to_get), add_capacity, rcu_half_units);
    per_table_stats->rcu_half_units_total += rcu_half_units;
    _stats.rcu_half_units_total += rcu_half_units;
    // Update item size metrics only if we found an item.
    if (qr.query_result->row_count().value_or(0) > 0) {
        per_table_stats->operation_sizes.get_item_op_size_kb.add(bytes_to_kb_ceil(add_capacity._total_bytes));
    }
    co_return rjson::print(std::move(res));
}

future<executor::request_return_type> executor::batch_get_item(client_state& client_state, tracing::trace_state_ptr trace_state, service_permit permit, rjson::value request, std::unique_ptr<audit::audit_info_alternator>& audit_info) {
    // FIXME: In this implementation, an unbounded batch size can cause
    // unbounded response JSON object to be buffered in memory, unbounded
    // parallelism of the requests, and unbounded amount of non-preemptable
    // work in the following loops. So we should limit the batch size, and/or
    // the response size, as DynamoDB does.
    _stats.api_operations.batch_get_item++;
    rjson::value& request_items = request["RequestItems"];
    if (request_items.MemberCount() == 0) {
        throw api_error::validation("BatchGetItem requires at least one table in RequestItems");
    }
    auto start_time = std::chrono::steady_clock::now();
    // We need to validate all the parameters before starting any asynchronous
    // query, and fail the entire request on any parse error. So we parse all
    // the input into our own vector "requests", each element a table_requests
    // listing all the request aimed at a single table. For efficiency, inside
    // each table_requests we further group together all reads going to the
    // same partition, so we can later send them together.
    bool should_add_rcu = rcu_consumed_capacity_counter::should_add_capacity(request);
    struct table_requests {
        schema_ptr schema;
        db::consistency_level cl;
        ::shared_ptr<const std::optional<alternator::attrs_to_get>> attrs_to_get;
        // clustering_keys keeps a sorted set of clustering keys. It must
        // be sorted for the read below (see #10827). Additionally each
        // clustering key is mapped to the original rjson::value "Key".
        using clustering_keys = std::map<clustering_key, rjson::value*, clustering_key::less_compare>;
        std::unordered_map<partition_key, clustering_keys, partition_key::hashing, partition_key::equality> requests;
        uint item_count = 0;
        table_requests(schema_ptr s)
            : schema(std::move(s))
            , requests(8, partition_key::hashing(*schema), partition_key::equality(*schema))
        {}
        void add(rjson::value& key) {
            auto pk = pk_from_json(key, schema);
            auto it = requests.find(pk);
            if (it == requests.end()) {
                it = requests.emplace(pk, clustering_key::less_compare(*schema)).first;
            }
            auto ck = ck_from_json(key, schema);
            if (auto [_, inserted] = it->second.emplace(ck, &key); !inserted) {
                throw api_error::validation("Provided list of item keys contains duplicates");
            }
            item_count++;
        }
    };
    std::vector<table_requests> requests;
    uint batch_size = 0;
    for (auto it = request_items.MemberBegin(); it != request_items.MemberEnd(); ++it) {
        table_requests rs(get_table_from_batch_request(_proxy, it));
        lw_shared_ptr<stats> per_table_stats = get_stats_from_schema(_proxy, *rs.schema);
        per_table_stats->api_operations.batch_get_item++;
        tracing::add_alternator_table_name(trace_state, rs.schema->cf_name());
        rs.cl = get_read_consistency(it->value);
        std::unordered_set<std::string> used_attribute_names;
        rs.attrs_to_get = ::make_shared<const std::optional<attrs_to_get>>(calculate_attrs_to_get(it->value, *_parsed_expression_cache, used_attribute_names));
        const rjson::value* expression_attribute_names = rjson::find(it->value, "ExpressionAttributeNames");
        verify_all_are_used(expression_attribute_names, used_attribute_names,"ExpressionAttributeNames", "GetItem");
        auto& keys = (it->value)["Keys"];
        for (rjson::value& key : keys.GetArray()) {
            rs.add(key);
            check_key(key, rs.schema);
        }
        batch_size += rs.item_count;
        requests.emplace_back(std::move(rs));
    }

    for (const table_requests& tr : requests) {
        co_await verify_permission(_enforce_authorization, _warn_authorization, client_state, tr.schema, auth::permission::SELECT, _stats);
    }

    _stats.api_operations.batch_get_item_batch_total += batch_size;
    _stats.api_operations.batch_get_item_histogram.add(batch_size);
    // If we got here, all "requests" are valid, so let's start the
    // requests for the different partitions all in parallel.
    using batch_get_item_result = service::storage_proxy::result<std::vector<rjson::value>>;
    std::vector<future<batch_get_item_result>> response_futures;
    std::vector<uint64_t> consumed_rcu_half_units_per_table(requests.size());
    for (size_t i = 0; i < requests.size(); i++) {
        const table_requests& rs = requests[i];
        bool is_quorum = rs.cl == db::consistency_level::LOCAL_QUORUM;
        lw_shared_ptr<stats> per_table_stats = get_stats_from_schema(_proxy, *rs.schema);
        per_table_stats->api_operations.batch_get_item_batch_total += rs.item_count;
        per_table_stats->api_operations.batch_get_item_histogram.add(rs.item_count);
        for (const auto& [pk, cks] : rs.requests) {
            dht::partition_range_vector partition_ranges{dht::partition_range(dht::decorate_key(*rs.schema, pk))};
            std::vector<query::clustering_range> bounds;
            if (rs.schema->clustering_key_size() == 0) {
                bounds.push_back(query::clustering_range::make_open_ended_both_sides());
            } else {
                for (auto& ck : cks) {
                    bounds.push_back(query::clustering_range::make_singular(ck.first));
                }
            }
            auto regular_columns =
                    rs.schema->regular_columns() | std::views::transform(&column_definition::id)
                    | std::ranges::to<query::column_id_vector>();
            auto selection = cql3::selection::selection::wildcard(rs.schema);
            auto partition_slice = query::partition_slice(std::move(bounds), {}, std::move(regular_columns), selection->get_query_options());
            auto command = ::make_lw_shared<query::read_command>(rs.schema->id(), rs.schema->version(), partition_slice, _proxy.get_max_result_size(partition_slice),
                    query::tombstone_limit(_proxy.get_tombstone_limit()));
            command->allow_limit = db::allow_per_partition_rate_limit::yes;
            const auto item_callback = [is_quorum, per_table_stats, &rcus_per_table = consumed_rcu_half_units_per_table[i]](uint64_t size) {
                rcus_per_table += rcu_consumed_capacity_counter::get_half_units(size, is_quorum);
                // Update item size only if the item exists.
                if (size > 0) {
                    per_table_stats->operation_sizes.batch_get_item_op_size_kb.add(bytes_to_kb_ceil(size));
                }
            };
            future<batch_get_item_result> f = 
                    _proxy.query_result(rs.schema, std::move(command), std::move(partition_ranges), rs.cl,
                        service::storage_proxy::coordinator_query_options(executor::default_timeout(), permit, client_state, trace_state)).then(
                    [schema = rs.schema, partition_slice = std::move(partition_slice), selection = std::move(selection), attrs_to_get = rs.attrs_to_get, item_callback = std::move(item_callback)] (service::storage_proxy::result<service::storage_proxy::coordinator_query_result> rqr) mutable -> future<batch_get_item_result> {
                if (!rqr) {
                    return make_ready_future<batch_get_item_result>(std::move(rqr).as_failure());
                }
                auto qr = std::move(rqr).assume_value();
                utils::get_local_injector().inject("alternator_batch_get_item", [] { throw std::runtime_error("batch_get_item injection"); });
                return describe_multi_item(std::move(schema), std::move(partition_slice), std::move(selection), std::move(qr.query_result), std::move(attrs_to_get), std::move(item_callback)).then([] (std::vector<rjson::value> result) {
                    return make_ready_future<batch_get_item_result>(std::move(result));
                });
            });
            response_futures.push_back(std::move(f));
        }
    }

    // Wait for all requests to complete, and then return the response.
    // In case of full failure (no reads succeeded), an arbitrary error
    // from one of the operations will be returned.
    bool some_succeeded = false;
    std::optional<exceptions::coordinator_exception_container> query_error;
    std::exception_ptr eptr;
    audit::audit_table_set audited_table_names;
    bool only_audited_tables = true;
    bool should_audit = _audit.local_is_initialized() && _audit.local().will_log(audit::statement_category::QUERY);
    rjson::value response = rjson::empty_object();
    rjson::add(response, "Responses", rjson::empty_object());
    rjson::add(response, "UnprocessedKeys", rjson::empty_object());
    auto fut_it = response_futures.begin();
    rjson::value consumed_capacity = rjson::empty_array();
    auto add_unprocessed_keys = [&] (const std::string& table, const auto& cks) {
        // Read failed on item represented by `cks` key(s), we need to add it to UnprocessedKeys field in reply object.
        // We create `UnprocessedKeys` object on first failure - multiple items might fail for the same BatchGetItem call.
        if (!response["UnprocessedKeys"].HasMember(table)) {
            // Add the table's entry in UnprocessedKeys. Need to copy all the table's parameters from the request except the
            // Keys field, which we start empty and then build below.
            rjson::add_with_string_name(response["UnprocessedKeys"], table, rjson::empty_object());
            rjson::value& unprocessed_item = response["UnprocessedKeys"][table];
            rjson::value& request_item = request_items[table];
            for (auto it = request_item.MemberBegin(); it != request_item.MemberEnd(); ++it) {
                if (it->name != "Keys") {
                    rjson::add_with_string_name(unprocessed_item,
                        rjson::to_string_view(it->name), rjson::copy(it->value));
                }
            }
            rjson::add_with_string_name(unprocessed_item, "Keys", rjson::empty_array());
        }
        for (auto& ck : cks) {
            rjson::push_back(response["UnprocessedKeys"][table]["Keys"], std::move(*ck.second));
        }
    };
    for (size_t i = 0; i < requests.size(); i++) {
        const table_requests& rs = requests[i];
        std::string table = rs.schema->cf_name();
        if (should_audit) {
            if (_audit.local().will_log(audit::statement_category::QUERY, rs.schema->ks_name(), table)) {
                audited_table_names.emplace(rs.schema->ks_name(), table);
            } else {
                only_audited_tables = false;
            }
        }
        for (const auto& [_, cks] : rs.requests) {
            auto& fut = *fut_it;
            ++fut_it;
            try {
                // The future here (`storage_proxy::result`, which is a `bo::result`) might contain an error as value
                // or it might contain an exception (which will be rethrown on `co_await` call).
                // We need to handle both failures in the same way.
                batch_get_item_result result = co_await std::move(fut);
                if (!result) {
                    if (!query_error) {
                        query_error.emplace(std::move(result).assume_error());
                    }
                    add_unprocessed_keys(table, cks);
                    continue;
                }
                std::vector<rjson::value> results = std::move(result).assume_value();
                some_succeeded = true;
                if (!response["Responses"].HasMember(table)) {
                    rjson::add_with_string_name(response["Responses"], table, rjson::empty_array());
                }
                for (rjson::value& json : results) {
                    rjson::push_back(response["Responses"][table], std::move(json));
                }
            } catch(...) {
                eptr = std::current_exception();
                add_unprocessed_keys(table, cks);
            }
        }
        uint64_t rcu_half_units = consumed_rcu_half_units_per_table[i];
        _stats.rcu_half_units_total += rcu_half_units;
        lw_shared_ptr<stats> per_table_stats = get_stats_from_schema(_proxy, *rs.schema);
        per_table_stats->rcu_half_units_total += rcu_half_units;
        if (should_add_rcu) {
            rjson::value entry = rjson::empty_object();
            rjson::add(entry, "TableName", table);
            rjson::add(entry, "CapacityUnits", rcu_half_units*0.5);
            rjson::push_back(consumed_capacity, std::move(entry));
        }
    }

    if (should_add_rcu) {
        rjson::add(response, "ConsumedCapacity", std::move(consumed_capacity));
    }
    elogger.trace("Unprocessed keys: {}", response["UnprocessedKeys"]);
    // NOTE: Each table in the batch has its own CL (set by get_read_consistency()),
    // but the audit entry records a single CL for the whole batch. We use ANY as a
    // placeholder to indicate "mixed / not applicable".
    // FIXME: Auditing is executed only for a complete success
    if (!audited_table_names.empty()) {
        if (!only_audited_tables) {
            // Filter out non-audited tables from the request body for privacy
            filter_batch_request_items_by_tbl_name(request, audited_table_names);
        }
        auto audit_table_names = print_names_for_audit(audited_table_names);
        maybe_audit(audit_info, audit::statement_category::QUERY, "",
                    audit_table_names, "BatchGetItem", request, db::consistency_level::ANY, std::move(audited_table_names));
    }
    if (!some_succeeded && eptr) {
        co_await coroutine::return_exception_ptr(std::move(eptr));
    }
    if (!some_succeeded && query_error) {
        co_return create_api_error_from_coordinators_exception(*query_error);
    }
    auto duration = std::chrono::steady_clock::now() - start_time;
    _stats.api_operations.batch_get_item_latency.mark(duration);
    for (const table_requests& rs : requests) {
        lw_shared_ptr<stats> per_table_stats = get_stats_from_schema(_proxy, *rs.schema);
        per_table_stats->api_operations.batch_get_item_latency.mark(duration);
    }
    if (is_big(response)) {
        co_return make_streamed(std::move(response));
    } else {
        co_return rjson::print(std::move(response));
    }
}

} // namespace alternator
