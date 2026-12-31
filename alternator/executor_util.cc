/*
 * Copyright 2019-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "alternator/executor_util.hh"
#include "alternator/executor.hh"
#include "alternator/error.hh"
#include "auth/resource.hh"
#include "auth/service.hh"
#include "cdc/log.hh"
#include "cql3/statements/index_target.hh"
#include "data_dictionary/data_dictionary.hh"
#include "db/tags/utils.hh"
#include "replica/database.hh"
#include "schema/schema.hh"
#include "cql3/selection/selection.hh"
#include "cql3/result_set.hh"
#include "serialization.hh"
#include "service/storage_proxy.hh"
#include "types/map.hh"
#include "utils/assert.hh"
#include "utils/signed_size.hh"
#include "utils/overloaded_functor.hh"
#include <fmt/format.h>
#include <seastar/http/request.hh>
#include <seastar/http/reply.hh>

namespace alternator {

extern logging::logger elogger; // from executor.cc

std::expected<optional_tablet_routing_request, api_error> parse_tablet_routing_request(const http::request& request) {
    // The pinned Seastar header map hashes a copy of an owning sstring. Scanning
    // views avoids both that allocation and the temporary long header name.
    // HTTP limits the combined header size, and most names differ in length.
    constexpr std::string_view name = "x-scylla-tablet-version";
    constexpr std::string_view short_name = "x-scylla-t-v";
    const auto matches = [] (std::string_view key, std::string_view expected) {
        return key.size() == expected.size() && std::ranges::equal(key, expected, [] (char actual, char expected) {
            return (actual >= 'A' && actual <= 'Z' ? actual + ('a' - 'A') : actual) == expected;
        });
    };
    std::optional<std::string_view> header;
    std::optional<std::string_view> short_header;
    for (const auto& [key, value] : request._headers) {
        if (matches(key, name)) {
            header = std::string_view(value);
        } else if (matches(key, short_name)) {
            short_header = std::string_view(value);
        }
    }
    auto parsed = parse_tablet_routing_request(header ? header : short_header);
    if (!parsed || !header || !short_header) {
        return parsed;
    }
    auto short_parsed = parse_tablet_routing_request(short_header);
    if (!short_parsed) {
        return short_parsed;
    }
    if (parsed->has_value() != short_parsed->has_value() ||
            (*parsed && (**parsed).block != (**short_parsed).block)) {
        return std::unexpected(api_error::validation("X-Scylla-Tablet-Version and X-Scylla-T-V specify conflicting routing requests"));
    }
    return parsed;
}

std::expected<optional_tablet_routing_request, api_error> parse_tablet_routing_request(std::optional<std::string_view> header) {
    if (!header) {
        return std::nullopt;
    }
    auto value = *header;
    const auto first = value.find_first_not_of(" \t");
    if (first == std::string_view::npos) {
        return std::unexpected(api_error::validation("Empty Alternator tablet version"));
    }
    value = value.substr(first, value.find_last_not_of(" \t") - first + 1);
    const auto colon = value.find(':');
    if (colon == std::string_view::npos || colon == 0 ||
            !std::ranges::all_of(value.substr(0, colon), [] (char c) { return c >= '0' && c <= '9'; })) {
        return std::unexpected(api_error::validation("Alternator tablet version must start with an unsigned decimal protocol number and ':'"));
    }
    // Compare decimal strings to support future protocol numbers without overflow.
    auto protocol = value.substr(0, colon);
    protocol.remove_prefix(std::min(protocol.find_first_not_of('0'), protocol.size()));
    if (protocol != "2") {
        return std::nullopt;
    }
    value.remove_prefix(colon + 1);
    if (value == "-") {
        return tablet_routing_request{std::nullopt};
    }
    const auto hex = [] (char c) -> int {
        if (c >= '0' && c <= '9') {
            return c - '0';
        }
        if (c >= 'a' && c <= 'f') {
            return c - 'a' + 10;
        }
        if (c >= 'A' && c <= 'F') {
            return c - 'A' + 10;
        }
        return -1;
    };
    if (value.size() != 2 || hex(value[0]) < 0 || hex(value[1]) < 0) {
        return std::unexpected(api_error::validation("Alternator tablet version protocol 2 requires '-' or exactly two hexadecimal digits"));
    }
    return tablet_routing_request{locator::tablet_version_block{(hex(value[0]) << 4) | hex(value[1])}};
}

sstring format_tablet_routing_info(const tablet_routing_response& response) {
    const auto& info = response.info;
    // Common replication factors fit in the buffer's inline storage. Reserve
    // once for larger sets, including the widest token and shard numbers.
    fmt::memory_buffer header;
    header.reserve(128 + 48 * info.tablet_replicas.size());
    fmt::format_to(std::back_inserter(header), "2;start={};end={};version={:016x};mode={};replicas=\"",
        dht::token::to_int64(info.token_range.first), dht::token::to_int64(info.token_range.second), info.hash.value(),
        response.mode == tablet_routing_mode::strong ? "strong" : "regular");
    bool first = true;
    for (const auto& replica : info.tablet_replicas) {
        fmt::format_to(std::back_inserter(header), "{}{}/{}", first ? "" : " ", replica.host, replica.shard);
        first = false;
    }
    header.push_back('"');
    return sstring(header.data(), header.size());
}

void add_tablet_routing_header(http::reply& reply, const tablet_routing_response& response) {
    try {
        reply._headers.insert_or_assign(sstring(tablet_info_header), format_tablet_routing_info(response));
    } catch (...) {
        // Header allocation is advisory too; the data operation has completed.
        elogger.trace("Tablet routing header omitted: {}", std::current_exception());
    }
}

std::optional<int> get_int_attribute(const rjson::value& value, std::string_view attribute_name) {
    const rjson::value* attribute_value = rjson::find(value, attribute_name);
    if (!attribute_value)
        return {};
    if (!attribute_value->IsInt()) {
        throw api_error::validation(fmt::format("Expected integer value for attribute {}, got: {}",
                attribute_name, *attribute_value));
    }
    return attribute_value->GetInt();
}

std::string get_string_attribute(const rjson::value& value, std::string_view attribute_name, std::optional<std::string_view> default_return) {
    const rjson::value* attribute_value = rjson::find(value, attribute_name);
    if (!attribute_value) {
        if (default_return) {
            return std::string{*default_return};
        }
        throw api_error::validation(fmt::format("Missing attribute {}", attribute_name));
    }
    if (!attribute_value->IsString()) {
        throw api_error::validation(fmt::format("Expected string value for attribute {}, got: {}",
                attribute_name, *attribute_value));
    }
    return rjson::to_string(*attribute_value);
}

std::string get_non_empty_string_attribute(const rjson::value& value, std::string_view attribute_name, std::optional<std::string_view> default_return) {
    const rjson::value* attribute_value = rjson::find(value, attribute_name);
    if (!attribute_value) {
        if (default_return) {
            return std::string{*default_return};
        }
        throw api_error::validation(fmt::format("Missing attribute {}", attribute_name));
    }
    if (!attribute_value->IsString()) {
        throw api_error::validation(fmt::format("Expected string value for attribute {}, got: {}",
                attribute_name, *attribute_value));
    }
    auto val = rjson::to_string(*attribute_value);
    if (val.empty()) {
        throw api_error::validation(fmt::format("Expected non-empty string value for attribute {}, got empty string", attribute_name));
    }
    return val;
}

bool get_bool_attribute(const rjson::value& value, std::string_view attribute_name, bool default_return) {
    const rjson::value* attribute_value = rjson::find(value, attribute_name);
    if (!attribute_value) {
        return default_return;
    }
    if (!attribute_value->IsBool()) {
        throw api_error::validation(fmt::format("Expected boolean value for attribute {}, got: {}",
                attribute_name, *attribute_value));
    }
    return attribute_value->GetBool();
}

std::optional<std::string> find_table_name(const rjson::value& request) {
    const rjson::value* table_name_value = rjson::find(request, "TableName");
    if (!table_name_value) {
        return std::nullopt;
    }
    if (!table_name_value->IsString()) {
        throw api_error::validation("Non-string TableName field in request");
    }
    std::string table_name = rjson::to_string(*table_name_value);
    return table_name;
}

std::string get_table_name(const rjson::value& request) {
    auto name = find_table_name(request);
    if (!name) {
        throw api_error::validation("Missing TableName field in request");
    }
    return *name;
}

schema_ptr find_table(service::storage_proxy& proxy, const rjson::value& request) {
    auto table_name = find_table_name(request);
    if (!table_name) {
        return nullptr;
    }
    return find_table(proxy, *table_name);
}

schema_ptr find_table(service::storage_proxy& proxy, std::string_view table_name) {
    try {
        return proxy.data_dictionary().find_schema(sstring(executor::KEYSPACE_NAME_PREFIX) + sstring(table_name), table_name);
    } catch(data_dictionary::no_such_column_family&) {
        // DynamoDB returns validation error even when table does not exist
        // and the table name is invalid.
        validate_table_name(table_name);

        throw api_error::resource_not_found(
                fmt::format("Requested resource not found: Table: {} not found", table_name));
    }
}

schema_ptr get_table(service::storage_proxy& proxy, const rjson::value& request) {
    auto schema = find_table(proxy, request);
    if (!schema) {
        // if we get here then the name was missing, since syntax or missing actual CF
        // checks throw. Slow path, but just call get_table_name to generate exception.
        get_table_name(request);
    }
    return schema;
}

map_type attrs_type() {
    static thread_local auto t = map_type_impl::get_instance(utf8_type, bytes_type, true);
    return t;
}

const std::map<sstring, sstring>& get_tags_of_table_or_throw(schema_ptr schema) {
    auto tags_ptr = db::get_tags_of_table(schema);
    if (tags_ptr) {
        return *tags_ptr;
    } else {
        throw api_error::validation(format("Table {} does not have valid tagging information", schema->ks_name()));
    }
}

bool is_alternator_keyspace(std::string_view ks_name) {
    return ks_name.starts_with(executor::KEYSPACE_NAME_PREFIX);
}

extern const sstring NUMBER_OF_USER_SPECIFIED_GSI_RANGE_KEYS_TAG_KEY;
extern const sstring SPURIOUS_RANGE_KEY_ADDED_TO_GSI_AND_USER_DIDNT_SPECIFY_RANGE_KEY_TAG_KEY;

uint8_t genuine_range_key_count(const schema& schema, const std::map<sstring, sstring>* tags) {
    // When a GSI doesn't carry the NUMBER_OF_USER_SPECIFIED_GSI_RANGE_KEYS_TAG_KEY
    // tag, to preserve the behavior of legacy tables we translate the presence of
    // SPURIOUS_RANGE_KEY_ADDED_TO_GSI_AND_USER_DIDNT_SPECIFY_RANGE_KEY_TAG_KEY
    // to "0" in NUMBER_OF_USER_SPECIFIED_GSI_RANGE_KEYS_TAG_KEY
    // and absence of the tag to "suppress nothing".
    if (tags != nullptr) {
        auto it = tags->find(NUMBER_OF_USER_SPECIFIED_GSI_RANGE_KEYS_TAG_KEY);
        if (it != tags->end() && !it->second.empty()) {
            unsigned long parsed;
            auto [ptr, ec] = std::from_chars(it->second.data(), it->second.data() + it->second.size(), parsed);
            if (ec != std::errc{}
                || ptr != it->second.end()
                || parsed > 4
                || parsed > static_cast<unsigned long>(schema.clustering_key_size())) {
                // This should never happen, because this tag is only ever
                // written by our own code (as std::to_string() of a size_t),
                // never user-facing, and validated at GSI creation/update
                // time. If it does happen anyway (e.g., due to a corrupted
                // tag), report all of the clustering columns as RANGE keys.
                elogger.error(
                        "Unexpected {} tag value '{}' for table {}.{}, falling back to reporting all clustering columns as RANGE keys",
                        NUMBER_OF_USER_SPECIFIED_GSI_RANGE_KEYS_TAG_KEY, it->second, schema.ks_name(), schema.cf_name());
                return static_cast<uint8_t>(schema.clustering_key_size());
            }
            return static_cast<uint8_t>(parsed);
        } else if (tags->contains(SPURIOUS_RANGE_KEY_ADDED_TO_GSI_AND_USER_DIDNT_SPECIFY_RANGE_KEY_TAG_KEY)) {
            return 0;
        }
    }
    // Preserve behavior of reporting at most 1 column when there is no
    // SPURIOUS_... tag. In test_table_gsi_5 before scylla 2026.4 there *is*
    // specified RANGE key column thus there is *no* SPURIOUS_... tag, but we
    // can't report all the mv's clustering keys, there are still base table key
    // columns appended! Clamping the reporting keys to 1 is correct,
    // historically if there was a user-specified RANGE key it was at most 1.
    return std::min(uint8_t{1}, static_cast<uint8_t>(schema.clustering_key_size()));
}

void describe_key_schema(rjson::value& parent, const schema& schema, std::unordered_map<std::string, std::string>* attribute_types, const std::map<sstring, sstring>* tags) {
    rjson::value key_schema = rjson::empty_array();

    for (const column_definition& cdef : schema.partition_key_columns()) {
        rjson::value key = rjson::empty_object();
        rjson::add(key, "AttributeName", rjson::from_string(cdef.name_as_text()));
        rjson::add(key, "KeyType", "HASH");
        rjson::push_back(key_schema, std::move(key));
        if (attribute_types) {
            (*attribute_types)[cdef.name_as_text()] = type_to_string(cdef.type);
        }
    }
    // NOTE: user requested key will always come first.
    // There can be at most 1 user-specified key for a non-composite GSI table.
    // The single key GSIs (before scylla 2026.4) should still report at most 1.
    // There might be more keys following it, which were added, but those were
    // not requested by the user, so we ignore them.
    uint8_t range_keys_to_report = genuine_range_key_count(schema, tags);
    for (const column_definition& cdef : schema.clustering_key_columns() | std::views::take(range_keys_to_report)) {
        rjson::value key = rjson::empty_object();
        rjson::add(key, "AttributeName", rjson::from_string(cdef.name_as_text()));
        rjson::add(key, "KeyType", "RANGE");
        rjson::push_back(key_schema, std::move(key));
        if (attribute_types) {
            (*attribute_types)[cdef.name_as_text()] = type_to_string(cdef.type);
        }
    }
    rjson::add(parent, "KeySchema", std::move(key_schema));
}

search_schema_info get_search_schema_info(const index_metadata& index) {
    search_schema_info info;
    const index_options_map& opts = index.options();
    // "alternator_attribute_types" is unset if the vector index doesn't have a
    // SearchSchema, so we can return quickly, skipping the rest of the code.
    auto types_it = opts.find("alternator_attribute_types");
    if (types_it == opts.end()) {
        return info;
    }
    if (std::optional<rjson::value> types_json = rjson::try_parse(types_it->second); types_json && types_json->IsObject()) {
        for (const auto& m : types_json->GetObject()) {
            info.attribute_types[rjson::to_string(m.name)] = rjson::to_string(m.value);
        }
    }
    if (auto target_it = opts.find(cql3::statements::index_target::target_option_name); target_it != opts.end()) {
        if (std::optional<rjson::value> json_value = rjson::try_parse(target_it->second); json_value && json_value->IsObject()) {
            if (const rjson::value* pk = rjson::find(*json_value, "pk"); pk && pk->IsArray() && !pk->Empty()) {
                info.hash_attribute = rjson::to_string((*pk)[0]);
            }
            if (const rjson::value* fc = rjson::find(*json_value, "fc"); fc && fc->IsArray()) {
                for (const rjson::value& attr : fc->GetArray()) {
                    std::string name = rjson::to_string(attr);
                    // "fc" may also list plain projected attributes added by
                    // compute_extra_fc_attributes()/build_vector_index_target()
                    // for Projection's sake, alongside genuine SearchSchema
                    // INLINE_FILTER attributes. Only the latter have a
                    // declared type in "alternator_attribute_types" - that's what
                    // tells the two apart here.
                    if (info.attribute_types.contains(name)) {
                        info.inline_filter_attributes.push_back(std::move(name));
                    }
                }
            }
        }
    }
    return info;
}

std::optional<std::vector<std::string>> get_vector_index_non_key_attributes(const index_metadata& index) {
    const index_options_map& opts = index.options();
    auto it = opts.find("alternator_non_key_attributes");
    if (it == opts.end()) {
        return std::nullopt;
    }
    std::vector<std::string> non_key_attributes;
    if (std::optional<rjson::value> json_value = rjson::try_parse(it->second); json_value && json_value->IsArray()) {
        for (const rjson::value& attr : json_value->GetArray()) {
            non_key_attributes.emplace_back(rjson::to_string(attr));
        }
    }
    return non_key_attributes;
}

std::string get_vector_index_target_column(std::string_view target) {
    // build_vector_index_target() always writes this JSON, so anything else
    // means a corrupt schema - there is no other encoding to fall back to.
    std::optional<rjson::value> json_value = rjson::try_parse(target);
    throwing_assert(json_value && json_value->IsObject());
    const rjson::value* tc = rjson::find(*json_value, "tc");
    throwing_assert(tc && tc->IsString());
    return rjson::to_string(*tc);
}

// Check if the given string has valid characters for a table name, i.e. only
// a-z, A-Z, 0-9, _ (underscore), - (dash), . (dot). Note that this function
// does not check the length of the name - instead, use validate_table_name()
// to validate both the characters and the length.
static bool valid_table_name_chars(std::string_view name) {
    for (auto c : name) {
        if ((c < 'a' || c > 'z') &&
            (c < 'A' || c > 'Z') &&
            (c < '0' || c > '9') &&
            c != '_' &&
            c != '-' &&
            c != '.') {
            return false;
        }
    }
    return true;
}

std::string view_name(std::string_view table_name, std::string_view index_name, const std::string& delim, bool validate_len) {
    if (index_name.length() < 3) {
        throw api_error::validation("IndexName must be at least 3 characters long");
    }
    if (!valid_table_name_chars(index_name)) {
        throw api_error::validation(
                fmt::format("IndexName '{}' must satisfy regular expression pattern: [a-zA-Z0-9_.-]+", index_name));
    }
    std::string ret = std::string(table_name) + delim + std::string(index_name);
    if (ret.length() > max_auxiliary_table_name_length && validate_len) {
        throw api_error::validation(
                fmt::format("The total length of TableName ('{}') and IndexName ('{}') cannot exceed {} characters",
                        table_name, index_name, max_auxiliary_table_name_length - delim.size()));
    }
    return ret;
}

std::string gsi_name(std::string_view table_name, std::string_view index_name, bool validate_len) {
    return view_name(table_name, index_name, ":", validate_len);
}

std::string lsi_name(std::string_view table_name, std::string_view index_name, bool validate_len) {
    return view_name(table_name, index_name, "!:", validate_len);
}

void check_key(const rjson::value& key, const schema_ptr& schema) {
    if (key.MemberCount() != (schema->clustering_key_size() == 0 ? 1 : 2)) {
        throw api_error::validation("Given key attribute not in schema");
    }
}

void verify_all_are_used(const rjson::value* field,
        const std::unordered_set<std::string>& used, const char* field_name, const char* operation) {
    if (!field) {
        return;
    }
    for (auto it = field->MemberBegin(); it != field->MemberEnd(); ++it) {
        if (!used.contains(rjson::to_string(it->name))) {
            throw api_error::validation(
                format("{} has spurious '{}', not used in {}",
                    field_name, rjson::to_string_view(it->name), operation));
        }
    }
}

// This function increments the authorization_failures counter, and may also
// log a warn-level message and/or throw an access_denied exception, depending
// on what enforce_authorization and warn_authorization are set to.
// Note that if enforce_authorization is false, this function will return
// without throwing. So a caller that doesn't want to continue after an
// authorization_error must explicitly return after calling this function.
static void authorization_error(stats& stats, bool enforce_authorization, bool warn_authorization, std::string msg) {
    stats.authorization_failures++;
    if (enforce_authorization) {
        if (warn_authorization) {
            elogger.warn("alternator_warn_authorization=true: {}", msg);
        }
        throw api_error::access_denied(std::move(msg));
    } else {
        if (warn_authorization) {
            elogger.warn("If you set alternator_enforce_authorization=true the following will be enforced: {}", msg);
        }
    }
}

future<> verify_permission(
    bool enforce_authorization,
    bool warn_authorization,
    const service::client_state& client_state,
    const schema_ptr& schema,
    auth::permission permission_to_check,
    stats& stats) {
    if (!enforce_authorization && !warn_authorization) {
        co_return;
    }
    // Unfortunately, the fix for issue #23218 did not modify the function
    // that we use here - check_has_permissions(). So if we want to allow
    // writes to internal tables (from try_get_internal_table()) only to a
    // superuser, we need to explicitly check it here.
    if (permission_to_check == auth::permission::MODIFY && is_internal_keyspace(schema->ks_name())) {
        if (!client_state.user() ||
            !client_state.user()->name ||
            !co_await client_state.get_auth_service()->underlying_role_manager().is_superuser(*client_state.user()->name)) {
                sstring username = "<anonymous>";
                if (client_state.user() && client_state.user()->name) {
                    username = client_state.user()->name.value();
                }
                authorization_error(stats, enforce_authorization, warn_authorization, fmt::format(
                    "Write access denied on internal table {}.{} to role {} because it is not a superuser",
                    schema->ks_name(), schema->cf_name(), username));
                co_return;
        }
    }
    auto resource = auth::make_data_resource(schema->ks_name(), schema->cf_name());
    if (!client_state.user() || !client_state.user()->name ||
        !co_await client_state.check_has_permission(auth::command_desc(permission_to_check, resource))) {
        sstring username = "<anonymous>";
        if (client_state.user() && client_state.user()->name) {
            username = client_state.user()->name.value();
        }
        // Using exceptions for errors makes this function faster in the
        // success path (when the operation is allowed).
        authorization_error(stats, enforce_authorization, warn_authorization, fmt::format(
            "{} access on table {}.{} is denied to role {}, client address {}",
            auth::permissions::to_string(permission_to_check),
            schema->ks_name(), schema->cf_name(), username, client_state.get_client_address()));
    }
}

// Similar to verify_permission() above, but for operations which do not
// operate on any specific table, so require permissions on a root resource,
// such as ALL KEYSPACES, which resource_name names in the error message.
static future<> verify_root_permission(bool enforce_authorization, bool warn_authorization, const service::client_state& client_state,
        const auth::resource& resource, std::string_view resource_name, auth::permission permission_to_check, stats& stats) {
    if (!enforce_authorization && !warn_authorization) {
        co_return;
    }
    if (!client_state.user() || !client_state.user()->name ||
        !co_await client_state.check_has_permission(auth::command_desc(permission_to_check, resource))) {
        sstring username = "<anonymous>";
        if (client_state.user() && client_state.user()->name) {
            username = client_state.user()->name.value();
        }
        authorization_error(stats, enforce_authorization, warn_authorization, fmt::format(
            "{} access on {} is denied to role {}", auth::permissions::to_string(permission_to_check), resource_name, username));
    }
}

future<> verify_create_permission(bool enforce_authorization, bool warn_authorization, const service::client_state& client_state, stats& stats) {
    return verify_root_permission(enforce_authorization, warn_authorization, client_state,
            auth::root_data_resource(), "ALL KEYSPACES", auth::permission::CREATE, stats);
}

future<> verify_object_storage_permission(bool enforce_authorization, bool warn_authorization, const service::client_state& client_state, auth::permission permission_to_check, stats& stats) {
    return verify_root_permission(enforce_authorization, warn_authorization, client_state,
            auth::root_object_storage_resource(), "ALL OBJECT STORAGE", permission_to_check, stats);
}

schema_ptr try_get_internal_table(const data_dictionary::database& db, std::string_view table_name) {
    size_t it = table_name.find(executor::INTERNAL_TABLE_PREFIX);
    if (it != 0) {
        return schema_ptr{};
    }
    table_name.remove_prefix(executor::INTERNAL_TABLE_PREFIX.size());
    size_t delim = table_name.find_first_of('.');
    if (delim == std::string_view::npos) {
        return schema_ptr{};
    }
    std::string_view ks_name = table_name.substr(0, delim);
    table_name.remove_prefix(ks_name.size() + 1);
    // Only internal keyspaces can be accessed to avoid leakage
    auto ks = db.try_find_keyspace(ks_name);
    if (!ks || !ks->is_internal()) {
        return schema_ptr{};
    }
    try {
        return db.find_schema(ks_name, table_name);
    } catch (data_dictionary::no_such_column_family&) {
        // DynamoDB returns validation error even when table does not exist
        // and the table name is invalid.
        validate_table_name(table_name);
        throw api_error::resource_not_found(
            fmt::format("Requested resource not found: Internal table: {}.{} not found", ks_name, table_name));
    }
}

schema_ptr get_table_from_batch_request(const service::storage_proxy& proxy, const rjson::value::ConstMemberIterator& batch_request) {
    sstring table_name = rjson::to_sstring(batch_request->name); // JSON keys are always strings
    try {
        return proxy.data_dictionary().find_schema(sstring(executor::KEYSPACE_NAME_PREFIX) + table_name, table_name);
    } catch(data_dictionary::no_such_column_family&) {
        // DynamoDB returns validation error even when table does not exist
        // and the table name is invalid.
        validate_table_name(table_name);
        throw api_error::resource_not_found(format("Requested resource not found: Table: {} not found", table_name));
    }
}

lw_shared_ptr<stats> get_stats_from_schema(service::storage_proxy& sp, const schema& schema) {
    try {
        replica::table& table = sp.local_db().find_column_family(schema.id());
        if (!table.get_stats().alternator_stats) {
            table.get_stats().alternator_stats = seastar::make_shared<table_stats>(schema.ks_name(), schema.cf_name());
        }
        return table.get_stats().alternator_stats->_stats;
    } catch (std::runtime_error&) {
        // If we're here it means that a table we are currently working on was deleted before the
        // operation completed, returning a temporary object is fine, if the table get deleted so will its metrics
        return make_lw_shared<stats>();
    }
}

void describe_single_item(const cql3::selection::selection& selection,
    const std::vector<managed_bytes_opt>& result_row,
    const std::optional<attrs_to_get>& attrs_to_get,
    rjson::value& item,
    uint64_t* item_length_in_bytes,
    bool include_all_embedded_attributes)
{
    const auto& columns = selection.get_columns();
    auto column_it = columns.begin();
    for (const managed_bytes_opt& cell : result_row) {
        if (!cell) {
            ++column_it;
            continue;
        }
        const sstring& column_name = (*column_it)->name_as_text();
        if (column_name != executor::ATTRS_COLUMN_NAME) {
            if (item_length_in_bytes) {
                (*item_length_in_bytes) += column_name.length() + cell->size();
            }
            if (!attrs_to_get || attrs_to_get->contains(column_name)) {
                // item is expected to start empty, and column_name are unique
                // so add() makes sense
                rjson::add_with_string_name(item, column_name, rjson::empty_object());
                rjson::value& field = item[column_name.c_str()];
                cell->with_linearized([&] (bytes_view linearized_cell) {
                    rjson::add_with_string_name(field, type_to_string((*column_it)->type), json_key_column_value(linearized_cell, **column_it));
                });
            }
        } else {
            auto deserialized = attrs_type()->deserialize(*cell);
            const auto& keys_and_values = value_cast<map_type_impl::native_type>(deserialized);
            for (const auto& entry : keys_and_values) {
                const sstring& attr_name = value_cast<sstring>(entry.first);
                if (item_length_in_bytes) {
                    (*item_length_in_bytes) += attr_name.length();
                }
                const bytes& value = value_cast<bytes>(entry.second);
                if (item_length_in_bytes && value.length()) {
                    // ScyllaDB uses one extra byte compared to DynamoDB for the bytes length
                    (*item_length_in_bytes) += value.length() - 1;
                }
                const attrs_to_get_node* node = nullptr;
                if (attrs_to_get) {
                    auto it = attrs_to_get->find(attr_name);
                    if (it != attrs_to_get->end()) {
                        node = &it->second;
                    } else if (!include_all_embedded_attributes) {
                        continue;
                    }
                }
                rjson::value v = deserialize_item(value);
                // A nested projection keeps only part of v; false means nothing is left.
                if (node && !hierarchy_filter(v, *node)) {
                    continue;
                }
                // item starts empty and names are unique, so add() is safe.
                rjson::add_with_string_name(item, attr_name, std::move(v));
            }
        }
        ++column_it;
    }
}

std::optional<rjson::value> describe_single_item(schema_ptr schema,
        const query::partition_slice& slice,
        const cql3::selection::selection& selection,
        const query::result& query_result,
        const std::optional<attrs_to_get>& attrs_to_get,
        uint64_t* item_length_in_bytes) {
    rjson::value item = rjson::empty_object();

    cql3::selection::result_set_builder builder(selection, gc_clock::now());
    query::result_view::consume(query_result, slice, cql3::selection::result_set_builder::visitor(builder, *schema, selection));

    auto result_set = builder.build();
    if (result_set->empty()) {
        if (item_length_in_bytes) {
            // empty results is counted as having a minimal length (e.g. 1 byte).
            (*item_length_in_bytes) += 1;
        }
        // If there is no matching item, we're supposed to return an empty
        // object without an Item member - not one with an empty Item member
        return {};
    }
    if (result_set->size() > 1) {
        // If the result set contains multiple rows, the code should have
        // called describe_multi_item(), not this function.
        throw std::logic_error("describe_single_item() asked to describe multiple items");
    }
    describe_single_item(selection, *result_set->rows().begin(), attrs_to_get, item, item_length_in_bytes);
    return item;
}

static void check_big_array(const rjson::value& val, int& size_left);
static void check_big_object(const rjson::value& val, int& size_left);

// For simplicity, we use a recursive implementation. This is fine because
// Alternator limits the depth of JSONs it reads from inputs, and doesn't
// add more than a couple of levels in its own output construction.
bool is_big(const rjson::value& val, int big_size) {
    if (val.IsString()) {
        return utils::signed_size_t(val.GetStringLength()) > big_size;
    } else if (val.IsObject()) {
        check_big_object(val, big_size);
        return big_size < 0;
    } else if (val.IsArray()) {
        check_big_array(val, big_size);
        return big_size < 0;
    }
    return false;
}

static void check_big_array(const rjson::value& val, int& size_left) {
    // Assume a fixed size of 10 bytes for each number, boolean, etc., or
    // beginning of a sub-object. This doesn't have to be accurate.
    size_left -= 10 * val.Size();
    for (const auto& v : val.GetArray()) {
        if (size_left < 0) {
            return;
        }
        // Note that we avoid recursive calls for the leaves (anything except
        // array or object) because usually those greatly outnumber the trunk.
        if (v.IsString()) {
            size_left -= v.GetStringLength();
        } else if (v.IsObject()) {
            check_big_object(v, size_left);
        } else if (v.IsArray()) {
            check_big_array(v, size_left);
        }
    }
}

static void check_big_object(const rjson::value& val, int& size_left) {
    size_left -= 10 * val.MemberCount();
    for (const auto& m : val.GetObject()) {
        if (size_left < 0) {
            return;
        }
        size_left -= m.name.GetStringLength();
        if (m.value.IsString()) {
            size_left -= m.value.GetStringLength();
        } else if (m.value.IsObject()) {
            check_big_object(m.value, size_left);
        } else if (m.value.IsArray()) {
            check_big_array(m.value, size_left);
        }
    }
}

void validate_table_name(std::string_view name, const char* source) {
    if (name.length() < 3 || name.length() > max_table_name_length) {
        throw api_error::validation(
                format("{} must be at least 3 characters long and at most {} characters long", source, max_table_name_length));
    }
    if (!valid_table_name_chars(name)) {
        throw api_error::validation(
                format("{} must satisfy regular expression pattern: [a-zA-Z0-9_.-]+", source));
    }
}

void validate_cdc_log_name_length(std::string_view table_name) {
    if (cdc::log_name(table_name).length() > max_auxiliary_table_name_length) {
        // CDC will add cdc_log_suffix ("_scylla_cdc_log") to the table name
        // to create its log table, and this will exceed the maximum allowed
        // length. To provide a more helpful error message, we assume that
        // cdc::log_name() always adds a suffix of the same length.
        int suffix_len = cdc::log_name(table_name).length() - table_name.length();
        throw api_error::validation(fmt::format("Streams or vector search cannot be enabled on a table whose name is longer than {} characters: {}",
            max_auxiliary_table_name_length - suffix_len, table_name));
    }
}

body_writer make_streamed(rjson::value&& value) {
    return [value = std::move(value)](output_stream<char>&& _out) mutable -> future<> {
        auto out = std::move(_out);
        std::exception_ptr ex;
        try {
            co_await rjson::print(value, out);
        } catch (...) {
            ex = std::current_exception();
        }
        co_await out.close();
        co_await rjson::destroy_gently(std::move(value));
        if (ex) {
            co_await coroutine::return_exception_ptr(std::move(ex));
        }
    };
}

void filter_batch_request_items_by_tbl_name(rjson::value& request, const audit::audit_table_set& tbl_name_filter) {
    rjson::value& items = request["RequestItems"];
    for (auto it = items.MemberBegin(); it != items.MemberEnd(); ) {
        auto table_name = rjson::to_string_view(it->name);
        auto found = std::ranges::any_of(tbl_name_filter, [table_name] (const auto& table) {
            return table.second == table_name;
        });
        if (!found) {
            it = items.EraseMember(it);
        } else {
            ++it;
        }
    }
}

api_error create_api_error_from_coordinators_exception(const exceptions::coordinator_exception_container& exc) {
    return exc.accept(overloaded_functor {
        [] (const exceptions::rate_limit_exception& ex) {
            return api_error::request_limit_exceeded(ex.what());
        },
        [] (const exceptions::overloaded_exception& ex) {
            return api_error::request_limit_exceeded(ex.what());
        },
        [] (const auto& ex) {
            return api_error::internal(format("Internal server error: {}", ex.what()));
        }
    });
}
} // namespace alternator
