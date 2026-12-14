/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

// Tests for bson_type_impl — the CQL type system integration layer.
// The lower-level bson::writer / bson::document tests are in bson_test.cc.

#include "test/lib/scylla_test_case.hh"

#include "types/types.hh"
#include "types/concrete_types.hh"
#include "types/json_utils.hh"
#include "utils/bson.hh"
#include "exceptions/exceptions.hh"
#include "db/marshal/type_parser.hh"
#include "cql3/functions/castas_fcts.hh"
#include "lang/lua_scylla_types.hh"
#include "test/lib/cql_test_env.hh"
#include "test/lib/cql_assertions.hh"
#include "transport/messages/result_message.hh"
#include <seastar/core/memory.hh>
#include <seastar/util/defer.hh>
#include <lua.hpp>

namespace {

// Helper: create a data_value from a bson::document.
// bson::document is not in data_value's explicit constructor list,
// so we must go through concrete_type<bson::document>::make_value().
data_value make_bson_dv(bson::document doc) {
    return static_cast<const bson_type_impl&>(*bson_type).make_value(std::move(doc));
}

bytes to_bytes(const bson::document& doc) {
    return ::to_bytes(managed_bytes_view(doc.as_managed_bytes()));
}

// Build the value {"hello": "world"}, and return its raw bytes.
bytes hello_world_bson() {
    bson::writer w;
    w.add_string("hello", "world");
    return to_bytes(std::move(w).finish());
}

// Build the empty document value (5 bytes).
bytes empty_bson() {
    bson::writer w;
    return to_bytes(std::move(w).finish());
}

// Build the value {"n": <value>}.
bytes int32_bson(int32_t value) {
    bson::writer w;
    w.add_int32("n", value);
    return to_bytes(std::move(w).finish());
}

} // anonymous namespace

// bson_type is a distinct type from bytes_type.
SEASTAR_THREAD_TEST_CASE(bson_type_identity) {
    BOOST_REQUIRE(bson_type != bytes_type);
    BOOST_REQUIRE_EQUAL(bson_type->name(), "com.scylladb.db.marshal.BsonType");
}

// data_type_for_v<bson::document> maps to bson_type, not bytes_type.
SEASTAR_THREAD_TEST_CASE(bson_data_type_for) {
    BOOST_REQUIRE(data_type_for_v<bson::document> == bson_type);
    BOOST_REQUIRE(data_type_for_v<bytes> == bytes_type);
    BOOST_REQUIRE(data_type_for_v<bson::document> != data_type_for_v<bytes>);
}

// parse_type resolves the Java class name to bson_type.
SEASTAR_THREAD_TEST_CASE(bson_parse_type) {
    auto parsed = db::marshal::type_parser::parse(sstring("com.scylladb.db.marshal.BsonType"));
    BOOST_REQUIRE(parsed == bson_type);
}

// Serialize/deserialize round-trip through decompose → deserialize → value_cast.
SEASTAR_THREAD_TEST_CASE(bson_serialize_deserialize_round_trip) {
    auto raw = hello_world_bson();
    auto doc = bson::document::from_managed_bytes_unsafe(managed_bytes(raw));

    // decompose: native → serialized bytes
    auto dv = make_bson_dv(std::move(doc));
    auto serialized = bson_type->decompose(dv);

    // deserialize: serialized bytes → data_value → native
    auto deserialized = bson_type->deserialize(serialized);
    auto& recovered = value_cast<bson::document>(deserialized);

    // The recovered document should have the same bytes.
    auto recovered_bytes = to_bytes(managed_bytes_view(recovered.as_managed_bytes()));
    BOOST_REQUIRE_EQUAL(recovered_bytes, raw);
}

// Empty serialized value round-trips correctly.
SEASTAR_THREAD_TEST_CASE(bson_serialize_deserialize_empty) {
    bson::document doc; // default-constructed, empty
    BOOST_REQUIRE(doc.empty());

    auto serialized = bson_type->decompose(make_bson_dv(std::move(doc)));
    BOOST_REQUIRE(serialized.empty());

    auto deserialized = bson_type->deserialize(serialized);
    auto& recovered = value_cast<bson::document>(deserialized);
    BOOST_REQUIRE(recovered.empty());
}

// The empty document (the smallest document) round-trips.
SEASTAR_THREAD_TEST_CASE(bson_serialize_deserialize_minimal_doc) {
    auto raw = empty_bson();
    BOOST_REQUIRE_EQUAL(raw.size(), 5u);

    auto doc = bson::document::from_managed_bytes_unsafe(managed_bytes(raw));
    auto serialized = bson_type->decompose(make_bson_dv(std::move(doc)));
    auto deserialized = bson_type->deserialize(serialized);
    auto& recovered = value_cast<bson::document>(deserialized);

    auto recovered_bytes = to_bytes(managed_bytes_view(recovered.as_managed_bytes()));
    BOOST_REQUIRE_EQUAL(recovered_bytes, raw);
}

// A value is a BSON document as the specification lays it out: a 4-byte
// length, the elements, and the document terminator.
SEASTAR_THREAD_TEST_CASE(bson_value_layout) {
    auto raw = int32_bson(42);
    BOOST_REQUIRE_EQUAL(raw, bytes({0x0c, 0x00, 0x00, 0x00, 0x10, 'n', 0x00, 0x2a, 0x00, 0x00, 0x00, 0x00}));
}

// Validation accepts documents, whatever their keys are, and the empty value.
SEASTAR_THREAD_TEST_CASE(bson_validate_accepts_documents) {
    bson_type->validate(hello_world_bson());
    bson_type->validate(empty_bson());
    bson_type->validate(int32_bson(42));

    // A document with an empty key, and one with the keys of an array, are
    // documents like any other.
    bson::writer empty_key;
    empty_key.add_int32("", 1);
    bson_type->validate(to_bytes(std::move(empty_key).finish()));
    bson::writer array_keys;
    array_keys.add_int32("0", 1);
    array_keys.add_int32("1", 2);
    bson_type->validate(to_bytes(std::move(array_keys).finish()));

    bson_type->validate(bytes());
}

// Validation rejects what is not a well-formed document.
SEASTAR_THREAD_TEST_CASE(bson_validate_rejects_malformed_values) {
    BOOST_REQUIRE_THROW(bson_type->validate(bytes({0x01, 0x02, 0x03})), marshal_exception);

    // Bytes after the document.
    const bytes trailing = hello_world_bson() + bytes({0x00});
    BOOST_REQUIRE_THROW(bson_type->validate(trailing), marshal_exception);

    // A document that is cut short.
    auto truncated = hello_world_bson();
    truncated.resize(truncated.size() - 1);
    BOOST_REQUIRE_THROW(bson_type->validate(truncated), marshal_exception);
}

// Documents and arrays may be nested up to bson::max_nesting_depth deep.
SEASTAR_THREAD_TEST_CASE(bson_validate_nesting_depth) {
    auto nested = [] (unsigned depth) {
        bson::writer innermost;
        auto doc = std::move(innermost).finish();
        for (unsigned i = 1; i < depth; ++i) {
            bson::writer w;
            w.add_document("d", doc);
            doc = std::move(w).finish();
        }
        return to_bytes(doc);
    };
    bson_type->validate(nested(bson::max_nesting_depth));
    BOOST_REQUIRE_THROW(bson_type->validate(nested(bson::max_nesting_depth + 1)), marshal_exception);
}

// A value may be up to bson::max_document_size long.
SEASTAR_THREAD_TEST_CASE(bson_validate_size) {
    // A document holding one binary element whose data fills it to `size`.
    auto document_of_size = [] (size_t size) {
        // The document's length and terminator, and the element's type, key ("b"), length and subtype.
        static constexpr size_t overhead = 4 + 1 + 1 + 2 + 4 + 1;
        bson::writer w;
        w.add_binary("b", bytes(bytes::initialized_later(), size - overhead));
        auto doc = std::move(w).finish();
        BOOST_REQUIRE_EQUAL(doc.size(), size);
        return doc.as_managed_bytes();
    };
    bson_type->validate(managed_bytes_view(document_of_size(bson::max_document_size)));
    BOOST_REQUIRE_THROW(bson_type->validate(managed_bytes_view(document_of_size(bson::max_document_size + 1))), marshal_exception);
}

// A value is validated, and its members are found, across the fragments of
// a large value.
SEASTAR_THREAD_TEST_CASE(bson_validate_fragmented) {
    static constexpr size_t member_count = 40'000;
    bson::writer members;
    for (size_t i = 0; i < member_count; ++i) {
        // Multi-byte characters, so that some straddle two fragments.
        members.add_string(fmt::format("κλειδί{}", i), fmt::format("τιμή{}", i));
    }
    const managed_bytes value = std::move(members).finish().as_managed_bytes();
    BOOST_REQUIRE(managed_bytes_view(value).current_fragment().size() < value.size());
    bson_type->validate(managed_bytes_view(value));

    auto last = bson::reader(managed_bytes_view(value)).find(fmt::format("κλειδί{}", member_count - 1));
    BOOST_REQUIRE(last);
    BOOST_REQUIRE_EQUAL(last->as_string(), fmt::format("τιμή{}", member_count - 1));
    BOOST_REQUIRE(!bson::reader(managed_bytes_view(value)).find("missing"));
    auto nth = bson::reader(managed_bytes_view(value)).find_nth(12345);
    BOOST_REQUIRE(nth);
    BOOST_REQUIRE_EQUAL(nth->key, "κλειδί12345");
    BOOST_REQUIRE(!bson::reader(managed_bytes_view(value)).find_nth(member_count));

    // Break a character in the middle of the value.
    managed_bytes broken = value;
    managed_bytes_mutable_view broken_view(broken);
    broken_view.remove_prefix(value.size() / 2);
    while (static_cast<uint8_t>(broken_view.current_fragment()[0]) < 0x80) {
        broken_view.remove_prefix(1);
    }
    broken_view.current_fragment()[0] = static_cast<bytes::value_type>(0xff);
    BOOST_REQUIRE_THROW(bson_type->validate(managed_bytes_view(broken)), marshal_exception);
}

// from_string accepts hex input and produces the correct bytes.
SEASTAR_THREAD_TEST_CASE(bson_from_string) {
    auto raw = hello_world_bson();
    auto hex = to_hex(raw);

    auto parsed = bson_type->from_string(hex);
    BOOST_REQUIRE(bson_type->equal(parsed, raw));
}

// from_string rejects hex input that is not a valid document.
SEASTAR_THREAD_TEST_CASE(bson_from_string_validates) {
    BOOST_REQUIRE_THROW(bson_type->from_string("010203"), marshal_exception);
}

// to_string produces hex output that round-trips through from_string.
SEASTAR_THREAD_TEST_CASE(bson_to_string) {
    auto raw = hello_world_bson();
    auto str = bson_type->to_string(raw);
    auto round_tripped = bson_type->from_string(str);
    BOOST_REQUIRE(bson_type->equal(round_tripped, raw));
}

// to_string of empty value produces empty string.
SEASTAR_THREAD_TEST_CASE(bson_to_string_empty) {
    bytes empty;
    auto str = bson_type->to_string(empty);
    BOOST_REQUIRE_EQUAL(str, "");
}

// Unsigned byte-order comparison.
SEASTAR_THREAD_TEST_CASE(bson_compare) {
    // {"a": 1} vs {"a": 2} — should differ in the int32 value byte.
    bson::writer w1;
    w1.add_int32("a", 1);
    auto b1 = bson_type->decompose(make_bson_dv(std::move(w1).finish()));

    bson::writer w2;
    w2.add_int32("a", 2);
    auto b2 = bson_type->decompose(make_bson_dv(std::move(w2).finish()));

    BOOST_REQUIRE(bson_type->less(b1, b2));
    BOOST_REQUIRE(!bson_type->less(b2, b1));
    BOOST_REQUIRE(!bson_type->less(b1, b1));
}

// Equal documents compare equal.
SEASTAR_THREAD_TEST_CASE(bson_compare_equal) {
    auto raw = hello_world_bson();
    BOOST_REQUIRE(bson_type->equal(raw, raw));
    BOOST_REQUIRE(!bson_type->less(raw, raw));
}

// Empty values sort before non-empty.
SEASTAR_THREAD_TEST_CASE(bson_compare_empty) {
    bytes empty;
    auto raw = hello_world_bson();

    BOOST_REQUIRE(bson_type->less(empty, raw));
    BOOST_REQUIRE(!bson_type->less(raw, empty));
}

// JSON: to_json_string produces a human-readable JSON object.
SEASTAR_THREAD_TEST_CASE(bson_to_json_hello_world) {
    auto raw = hello_world_bson();
    auto bson = to_json_string(*bson_type, raw);
    BOOST_REQUIRE_EQUAL(bson, "{\"hello\": \"world\"}");
}

// JSON: to_json_string with multiple element types.
SEASTAR_THREAD_TEST_CASE(bson_to_json_mixed_types) {
    bson::writer w;
    w.add_int32("i", 42);
    w.add_string("s", "test");
    w.add_bool("b", true);
    w.add_null("n");
    w.add_double("d", 3.14);
    auto doc = std::move(w).finish();
    auto raw = to_bytes(doc);
    auto bson = to_json_string(*bson_type, raw);
    // Verify it starts and ends correctly and contains all keys
    BOOST_REQUIRE(bson.find("\"i\": 42") != sstring::npos);
    BOOST_REQUIRE(bson.find("\"s\": \"test\"") != sstring::npos);
    BOOST_REQUIRE(bson.find("\"b\": true") != sstring::npos);
    BOOST_REQUIRE(bson.find("\"n\": null") != sstring::npos);
    BOOST_REQUIRE(bson.find("\"d\": 3.14") != sstring::npos);
}

// JSON: to_json_string with nested document.
SEASTAR_THREAD_TEST_CASE(bson_to_json_nested) {
    bson::writer inner;
    inner.add_int32("x", 1);
    auto inner_doc = std::move(inner).finish();
    bson::writer outer;
    outer.add_document("nested", inner_doc);
    auto doc = std::move(outer).finish();
    auto raw = to_bytes(doc);
    auto bson = to_json_string(*bson_type, raw);
    BOOST_REQUIRE_EQUAL(bson, "{\"nested\": {\"x\": 1}}");
}

// JSON: to_json_string with array.
SEASTAR_THREAD_TEST_CASE(bson_to_json_array) {
    bson::writer arr;
    arr.add_int32("0", 10);
    arr.add_int32("1", 20);
    arr.add_int32("2", 30);
    auto arr_doc = std::move(arr).finish();
    bson::writer outer;
    outer.add_array("nums", arr_doc);
    auto doc = std::move(outer).finish();
    auto raw = to_bytes(doc);
    auto bson = to_json_string(*bson_type, raw);
    BOOST_REQUIRE_EQUAL(bson, "{\"nums\": [10, 20, 30]}");
}

// JSON: to_json_string with empty document.
SEASTAR_THREAD_TEST_CASE(bson_to_json_empty_doc) {
    auto raw = empty_bson();
    auto bson = to_json_string(*bson_type, raw);
    BOOST_REQUIRE_EQUAL(bson, "{}");
}

// JSON: to_json_string with int64.
SEASTAR_THREAD_TEST_CASE(bson_to_json_int64) {
    bson::writer w;
    w.add_int64("big", int64_t(1) << 40);
    auto doc = std::move(w).finish();
    auto raw = to_bytes(doc);
    auto bson = to_json_string(*bson_type, raw);
    BOOST_REQUIRE_EQUAL(bson, "{\"big\": 1099511627776}");
}

// JSON: to_json_string with boolean false.
SEASTAR_THREAD_TEST_CASE(bson_to_json_bool_false) {
    bson::writer w;
    w.add_bool("f", false);
    auto doc = std::move(w).finish();
    auto raw = to_bytes(doc);
    auto bson = to_json_string(*bson_type, raw);
    BOOST_REQUIRE_EQUAL(bson, "{\"f\": false}");
}

// JSON: to_json_string with string needing escaping.
SEASTAR_THREAD_TEST_CASE(bson_to_json_escape) {
    bson::writer w;
    w.add_string("s", "hello\"world\n");
    auto doc = std::move(w).finish();
    auto raw = to_bytes(doc);
    auto bson = to_json_string(*bson_type, raw);
    BOOST_REQUIRE_EQUAL(bson, "{\"s\": \"hello\\\"world\\n\"}");
}

// JSON: to_json_type() is an object, as a bson value is a document.
SEASTAR_THREAD_TEST_CASE(bson_to_json_type) {
    auto json_type = [] (bytes raw) {
        return to_json_type(*bson_type, managed_bytes_view(managed_bytes(raw)));
    };
    BOOST_REQUIRE(json_type(hello_world_bson()) == rjson::type::kObjectType);
    BOOST_REQUIRE(json_type(empty_bson()) == rjson::type::kObjectType);
    BOOST_REQUIRE(json_type(bytes()) == rjson::type::kNullType);
}

namespace {

// A bson value is a document, so these convert a JSON value as a member, "v",
// of one.
bytes member_from_json(std::string_view json_text) {
    return from_json_object(*bson_type, rjson::parse(fmt::format(R"({{"v": {}}})", json_text)));
}

// Converts JSON text to a member of a bson value, and back to JSON text.
sstring json_round_trip(std::string_view json_text) {
    const sstring document = to_json_string(*bson_type, member_from_json(json_text));
    static constexpr std::string_view prefix = R"({"v": )";
    BOOST_REQUIRE(document.starts_with(prefix) && document.ends_with("}"));
    return document.substr(prefix.size(), document.size() - prefix.size() - 1);
}

// Converts JSON text to a member of a bson value, and returns its BSON type.
bson::type json_bson_type(std::string_view json_text) {
    const bytes serialized = member_from_json(json_text);
    return bson::reader(single_fragmented_view(serialized)).next().type;
}

} // anonymous namespace

// Comparison follows MongoDB: values of different kinds are ordered by the
// class of their type, and each group below is in ascending order.
SEASTAR_THREAD_TEST_CASE(bson_compare_in_mongodb_order) {
    const std::vector<std::string_view> ascending = {
        R"({"$minKey": 1})",
        "null",
        // Numbers, by value whatever their type. The double nearest to 0.1 is
        // a little above it, and 2^53 + 1 is not a double.
        R"({"$numberDouble": "NaN"})",
        R"({"$numberDouble": "-Infinity"})",
        R"({"$numberDecimal": "-1E+400"})",
        R"({"$numberLong": "-9223372036854775808"})",
        R"({"$numberDouble": "-1.5"})",
        R"({"$numberDouble": "-0.1"})",
        R"({"$numberDecimal": "-0.1"})",
        "0",
        R"({"$numberDecimal": "1E-400"})",
        R"({"$numberDouble": "5E-324"})",
        R"({"$numberDecimal": "0.1"})",
        R"({"$numberDouble": "0.1"})",
        "1",
        R"({"$numberDouble": "9007199254740992"})",
        R"({"$numberLong": "9007199254740993"})",
        R"({"$numberDecimal": "1E+400"})",
        R"({"$numberDouble": "Infinity"})",
        // Strings, by their bytes.
        R"("")",
        R"("a")",
        R"("a\u0000")",
        R"("ab")",
        R"("b")",
        // Documents: member by member, each by type class, then name, then value.
        "{}",
        R"({"a": 1})",
        R"({"a": 1, "b": 1})",
        R"({"a": 2})",
        R"({"b": 1})",
        R"({"a": "x"})",
        // Arrays.
        "[]",
        "[1]",
        "[1, 2]",
        "[2]",
        R"(["a"])",
        // Binary data: by length, then subtype, then bytes.
        R"({"$binary": {"base64": "/w==", "subType": "00"}})",
        R"({"$binary": {"base64": "AA==", "subType": "01"}})",
        R"({"$binary": {"base64": "AAA=", "subType": "00"}})",
        R"({"$oid": "000000000000000000000001"})",
        R"({"$oid": "ffffffffffffffffffffffff"})",
        "false",
        "true",
        R"({"$date": {"$numberLong": "-1"}})",
        R"({"$date": {"$numberLong": "0"}})",
        R"({"$timestamp": {"t": 1, "i": 2}})",
        R"({"$timestamp": {"t": 2, "i": 1}})",
        R"({"$regularExpression": {"pattern": "a", "options": ""}})",
        R"({"$regularExpression": {"pattern": "a", "options": "i"}})",
        R"({"$regularExpression": {"pattern": "b", "options": ""}})",
        R"({"$code": "x"})",
        R"({"$maxKey": 1})",
    };
    std::vector<bytes> values;
    for (std::string_view json_text : ascending) {
        values.push_back(member_from_json(json_text));
    }
    for (size_t i = 0; i < values.size(); ++i) {
        for (size_t j = 0; j < values.size(); ++j) {
            BOOST_REQUIRE_MESSAGE(bson_type->compare(values[i], values[j]) == (i <=> j),
                    fmt::format("comparing {} with {}", ascending[i], ascending[j]));
            BOOST_REQUIRE_EQUAL(bson_type->equal(values[i], values[j]), i == j);
        }
    }
}

// Numbers are equal when their values are, whatever their types, and equal
// values hash alike.
SEASTAR_THREAD_TEST_CASE(bson_equal_numbers_of_different_types) {
    const std::vector<std::vector<std::string_view>> groups_of_equal_values = {
        {"1", R"({"$numberLong": "1"})", R"({"$numberDouble": "1.0"})", R"({"$numberDecimal": "1"})",
                R"({"$numberDecimal": "1.0"})", R"({"$numberDecimal": "10E-1"})"},
        {"0", R"({"$numberDouble": "-0.0"})", R"({"$numberDecimal": "-0"})", R"({"$numberDecimal": "0E+10"})"},
        {"100", R"({"$numberDecimal": "1E+2"})", R"({"$numberDouble": "100.0"})"},
        {R"({"$numberDouble": "0.5"})", R"({"$numberDecimal": "0.50"})"},
        {R"({"$numberDouble": "NaN"})", R"({"$numberDecimal": "NaN"})"},
        {R"({"$numberDouble": "Infinity"})", R"({"$numberDecimal": "Infinity"})"},
        // Inside a document and an array as well.
        {R"({"a": [1, {"b": 2}]})", R"({"a": [{"$numberDouble": "1.0"}, {"b": {"$numberLong": "2"}}]})"},
    };
    for (const auto& group : groups_of_equal_values) {
        for (std::string_view first : group) {
            for (std::string_view second : group) {
                const bytes first_value = member_from_json(first);
                const bytes second_value = member_from_json(second);
                BOOST_REQUIRE_MESSAGE(bson_type->equal(first_value, second_value), fmt::format("{} equals {}", first, second));
                BOOST_REQUIRE(bson_type->compare(first_value, second_value) == std::strong_ordering::equal);
                BOOST_REQUIRE_EQUAL(bson_type->hash(first_value), bson_type->hash(second_value));
            }
        }
    }
    // The types are kept: equal values are still different bytes.
    BOOST_REQUIRE(member_from_json("1") != member_from_json(R"({"$numberDouble": "1.0"})"));
}

// JSON: from_json_object converts a JSON object to a document.
SEASTAR_THREAD_TEST_CASE(bson_from_json) {
    auto parsed = from_json_object(*bson_type, rjson::parse(R"({"hello": "world"})"));
    BOOST_REQUIRE(bson_type->equal(parsed, hello_world_bson()));
}

// JSON: a plain number becomes the narrowest of int32, int64 and double that
// is written like it.
SEASTAR_THREAD_TEST_CASE(bson_from_json_number_types) {
    BOOST_REQUIRE(json_bson_type("5") == bson::type::int32);
    BOOST_REQUIRE(json_bson_type("-2147483648") == bson::type::int32);
    BOOST_REQUIRE(json_bson_type("2147483648") == bson::type::int64);
    BOOST_REQUIRE(json_bson_type("5.0") == bson::type::double_value);
    BOOST_REQUIRE(json_bson_type("1e3") == bson::type::double_value);
    BOOST_REQUIRE(bson_type->equal(from_json_object(*bson_type, rjson::parse(R"({"n": 42})")), int32_bson(42)));
}

// JSON: the canonical extended JSON number wrappers name the type.
SEASTAR_THREAD_TEST_CASE(bson_from_json_canonical_numbers) {
    BOOST_REQUIRE(json_bson_type(R"({"$numberInt": "5"})") == bson::type::int32);
    BOOST_REQUIRE(json_bson_type(R"({"$numberLong": "5"})") == bson::type::int64);
    BOOST_REQUIRE(json_bson_type(R"({"$numberDouble": "5"})") == bson::type::double_value);
    BOOST_REQUIRE_EQUAL(json_round_trip(R"({"$numberLong": "5000000000"})"), "5000000000");
    BOOST_REQUIRE_EQUAL(json_round_trip(R"({"$numberDouble": "2.5"})"), "2.5");
}

// JSON: what to_json_string() writes, from_json_object() reads back.
SEASTAR_THREAD_TEST_CASE(bson_json_round_trip) {
    for (std::string_view json_text : {
            R"("hi")",
            R"(5)",
            R"(5000000000)",
            R"(5.0)",
            R"(1.5)",
            R"(3.141592653589793)",
            R"(1e+300)",
            R"(true)",
            R"(null)",
            R"([1, "a", null, true])",
            R"({"a": {"b": [1.25]}})",
            R"({"$oid": "507f1f77bcf86cd799439011"})",
            R"({"$date": {"$numberLong": "1700000000000"}})",
            R"({"$binary": {"base64": "AQID", "subType": "80"}})",
            R"({"$regularExpression": {"pattern": "^a", "options": "im"}})",
            R"({"$timestamp": {"t": 1, "i": 2}})",
            R"({"$numberDecimal": "1.50"})",
            R"({"$numberDouble": "NaN"})",
            R"({"$numberDouble": "Infinity"})",
            R"({"$numberDouble": "-Infinity"})",
            R"({"$code": "x = 1"})",
            R"({"$minKey": 1})",
            R"({"$maxKey": 1})",
            R"({"doc": {"when": {"$date": {"$numberLong": "0"}}, "id": {"$oid": "000000000000000000000000"}}})",
    }) {
        BOOST_REQUIRE_EQUAL(json_round_trip(json_text), json_text);
    }
}

// JSON: a date may be given as text or as a number of milliseconds.
SEASTAR_THREAD_TEST_CASE(bson_from_json_date_forms) {
    static constexpr std::string_view canonical = R"({"$date": {"$numberLong": "1700000000000"}})";
    BOOST_REQUIRE_EQUAL(json_round_trip(R"({"$date": "2023-11-14T22:13:20Z"})"), canonical);
    BOOST_REQUIRE_EQUAL(json_round_trip(R"({"$date": 1700000000000})"), canonical);
}

// JSON: a decimal128 is written as a decimal number, with the exponent it
// was given.
SEASTAR_THREAD_TEST_CASE(bson_json_decimal128) {
    for (std::string_view decimal : {
            "0", "-0", "1", "-1", "1.50", "0.000001234", "1.234E-7", "1E+3", "1.5E+3", "0E-6176",
            "9.999999999999999999999999999999999E+6144", "1E-6176", "NaN", "Infinity", "-Infinity",
    }) {
        auto json_text = fmt::format(R"({{"$numberDecimal": "{}"}})", decimal);
        BOOST_REQUIRE_EQUAL(json_round_trip(json_text), json_text);
    }
    // Other spellings of the same values.
    BOOST_REQUIRE_EQUAL(json_round_trip(R"({"$numberDecimal": "1500"})"), R"({"$numberDecimal": "1500"})");
    BOOST_REQUIRE_EQUAL(json_round_trip(R"({"$numberDecimal": "+1.5e3"})"), R"({"$numberDecimal": "1.5E+3"})");
    BOOST_REQUIRE_EQUAL(json_round_trip(R"({"$numberDecimal": "inf"})"), R"({"$numberDecimal": "Infinity"})");
    // 35 significant digits do not fit, unless the excess is trailing zeros.
    BOOST_REQUIRE_EQUAL(json_round_trip(R"({"$numberDecimal": "12345678901234567890123456789012340"})"),
            R"({"$numberDecimal": "1.234567890123456789012345678901234E+34"})");
    BOOST_REQUIRE_THROW(json_round_trip(R"({"$numberDecimal": "12345678901234567890123456789012345"})"), marshal_exception);
    BOOST_REQUIRE_THROW(json_round_trip(R"({"$numberDecimal": "1E+6145"})"), marshal_exception);
    BOOST_REQUIRE_THROW(json_round_trip(R"({"$numberDecimal": "1E-6177"})"), marshal_exception);
    BOOST_REQUIRE_THROW(json_round_trip(R"({"$numberDecimal": "1.5x"})"), marshal_exception);
    BOOST_REQUIRE_THROW(json_round_trip(R"({"$numberDecimal": ""})"), marshal_exception);
}

// JSON: a double is written with all the digits it needs to read back as
// the same double.
SEASTAR_THREAD_TEST_CASE(bson_to_json_double_precision) {
    bson::writer w;
    w.add_double("d", 0.1 + 0.2);
    BOOST_REQUIRE_EQUAL(to_json_string(*bson_type, to_bytes(std::move(w).finish())), R"({"d": 0.30000000000000004})");
}

// JSON: an object that starts like an extended JSON wrapper, but is not a
// well-formed one, is rejected; one with an unknown "$" key is a document.
SEASTAR_THREAD_TEST_CASE(bson_from_json_malformed_wrappers) {
    for (std::string_view json_text : {
            R"({"$oid": "xyz"})",
            R"({"$oid": "507f1f77bcf86cd79943901g"})",
            R"({"$numberInt": 5})",
            R"({"$numberInt": "5000000000"})",
            R"({"$numberLong": "5x"})",
            R"({"$numberDouble": "five"})",
            R"({"$date": true})",
            R"({"$binary": {"base64": "AQID"}})",
            R"({"$binary": {"base64": "AQID", "subType": "100"}})",
            R"({"$regularExpression": {"pattern": "a"}})",
            R"({"$regularExpression": {"pattern": "a", "options": "z"}})",
            R"({"$timestamp": {"t": -1, "i": 2}})",
            R"({"$minKey": 2})",
            R"({"$code": 1})",
    }) {
        BOOST_REQUIRE_THROW(json_round_trip(json_text), marshal_exception);
    }
    BOOST_REQUIRE_EQUAL(json_round_trip(R"({"$foo": 1})"), R"({"$foo": 1})");
    BOOST_REQUIRE_EQUAL(json_round_trip(R"({"$oid": "507f1f77bcf86cd799439011", "x": 1})"),
            R"({"$oid": "507f1f77bcf86cd799439011", "x": 1})");
}

// --- CAST function tests ---

// CAST(bson AS text) produces JSON text.
SEASTAR_THREAD_TEST_CASE(bson_cast_to_text) {
    auto raw = hello_world_bson();
    auto doc = bson::document::from_managed_bytes_unsafe(managed_bytes(raw));
    auto dv = make_bson_dv(std::move(doc));

    auto fn = cql3::functions::get_castas_fctn(utf8_type, bson_type);
    auto result = fn(std::move(dv));
    auto& s = value_cast<sstring>(result);
    BOOST_REQUIRE_EQUAL(s, R"({"hello": "world"})");
}

// CAST(bson AS ascii) also produces JSON text.
SEASTAR_THREAD_TEST_CASE(bson_cast_to_ascii) {
    auto raw = hello_world_bson();
    auto doc = bson::document::from_managed_bytes_unsafe(managed_bytes(raw));
    auto dv = make_bson_dv(std::move(doc));

    auto fn = cql3::functions::get_castas_fctn(ascii_type, bson_type);
    auto result = fn(std::move(dv));
    auto& s = value_cast<sstring>(result);
    BOOST_REQUIRE_EQUAL(s, R"({"hello": "world"})");
}

// CAST(text AS bson) parses JSON text to bson::document.
SEASTAR_THREAD_TEST_CASE(bson_cast_from_text) {
    auto raw = hello_world_bson();
    auto text_dv = data_value(sstring(R"({"hello": "world"})"));

    auto fn = cql3::functions::get_castas_fctn(bson_type, utf8_type);
    auto result = fn(std::move(text_dv));
    auto& doc = value_cast<bson::document>(result);
    auto result_bytes = to_bytes(managed_bytes_view(doc.as_managed_bytes()));
    BOOST_REQUIRE_EQUAL(result_bytes, raw);
}

// CAST(text AS bson) round-trips with CAST(bson AS text).
SEASTAR_THREAD_TEST_CASE(bson_cast_text_round_trip) {
    auto raw = hello_world_bson();
    auto doc = bson::document::from_managed_bytes_unsafe(managed_bytes(raw));
    auto dv = make_bson_dv(std::move(doc));

    auto to_text = cql3::functions::get_castas_fctn(utf8_type, bson_type);
    auto from_text = cql3::functions::get_castas_fctn(bson_type, utf8_type);

    auto text_result = to_text(std::move(dv));
    auto bson_result = from_text(std::move(text_result));
    auto& recovered = value_cast<bson::document>(bson_result);
    auto recovered_bytes = to_bytes(managed_bytes_view(recovered.as_managed_bytes()));
    BOOST_REQUIRE_EQUAL(recovered_bytes, raw);
}

// CAST(bson AS blob) extracts raw bytes.
SEASTAR_THREAD_TEST_CASE(bson_cast_to_blob) {
    auto raw = hello_world_bson();
    auto doc = bson::document::from_managed_bytes_unsafe(managed_bytes(raw));
    auto dv = make_bson_dv(std::move(doc));

    auto fn = cql3::functions::get_castas_fctn(bytes_type, bson_type);
    auto result = fn(std::move(dv));
    auto& b = value_cast<bytes>(result);
    BOOST_REQUIRE_EQUAL(b, raw);
}

// CAST(blob AS bson) wraps raw bytes as bson::document.
SEASTAR_THREAD_TEST_CASE(bson_cast_from_blob) {
    auto raw = hello_world_bson();
    auto blob_dv = data_value(bytes(raw));

    auto fn = cql3::functions::get_castas_fctn(bson_type, bytes_type);
    auto result = fn(std::move(blob_dv));
    auto& doc = value_cast<bson::document>(result);
    auto result_bytes = to_bytes(managed_bytes_view(doc.as_managed_bytes()));
    BOOST_REQUIRE_EQUAL(result_bytes, raw);
}

// CAST(bson AS blob) round-trips with CAST(blob AS bson).
SEASTAR_THREAD_TEST_CASE(bson_cast_blob_round_trip) {
    auto raw = hello_world_bson();
    auto doc = bson::document::from_managed_bytes_unsafe(managed_bytes(raw));
    auto dv = make_bson_dv(std::move(doc));

    auto to_blob = cql3::functions::get_castas_fctn(bytes_type, bson_type);
    auto from_blob = cql3::functions::get_castas_fctn(bson_type, bytes_type);

    auto blob_result = to_blob(std::move(dv));
    auto bson_result = from_blob(std::move(blob_result));
    auto& recovered = value_cast<bson::document>(bson_result);
    auto recovered_bytes = to_bytes(managed_bytes_view(recovered.as_managed_bytes()));
    BOOST_REQUIRE_EQUAL(recovered_bytes, raw);
}

// CAST(empty_bson AS blob) produces empty bytes.
SEASTAR_THREAD_TEST_CASE(bson_cast_empty_to_blob) {
    bson::document doc; // default-constructed, empty
    auto dv = make_bson_dv(std::move(doc));

    auto fn = cql3::functions::get_castas_fctn(bytes_type, bson_type);
    auto result = fn(std::move(dv));
    auto& b = value_cast<bytes>(result);
    BOOST_REQUIRE(b.empty());
}

// Unsupported casts throw invalid_request_exception.
SEASTAR_THREAD_TEST_CASE(bson_cast_unsupported) {
    BOOST_REQUIRE_THROW(
        cql3::functions::get_castas_fctn(int32_type, bson_type),
        exceptions::invalid_request_exception);
    BOOST_REQUIRE_THROW(
        cql3::functions::get_castas_fctn(bson_type, int32_type),
        exceptions::invalid_request_exception);
}

// CAST(garbage_text AS bson) rejects text that is not JSON.
SEASTAR_THREAD_TEST_CASE(bson_cast_from_text_rejects_invalid) {
    auto fn = cql3::functions::get_castas_fctn(bson_type, utf8_type);
    BOOST_REQUIRE_THROW(fn(data_value(sstring("{hello"))), exceptions::invalid_request_exception);
    BOOST_REQUIRE_THROW(fn(data_value(sstring(R"({"$oid": "xyz"})"))), marshal_exception);
}

// CAST(garbage_blob AS bson) rejects invalid BSON.
SEASTAR_THREAD_TEST_CASE(bson_cast_from_blob_rejects_invalid) {
    auto blob_dv = data_value(bytes{0x01, 0x02, 0x03});
    auto fn = cql3::functions::get_castas_fctn(bson_type, bytes_type);
    BOOST_REQUIRE_THROW(fn(std::move(blob_dv)), marshal_exception);
}

// CAST(blob AS bson) rejects bytes that are not a valid document.
SEASTAR_THREAD_TEST_CASE(bson_cast_rejects_invalid_document) {
    auto truncated = hello_world_bson();
    truncated.resize(truncated.size() - 1);

    auto from_blob = cql3::functions::get_castas_fctn(bson_type, bytes_type);
    BOOST_REQUIRE_THROW(from_blob(data_value(truncated)), marshal_exception);
}

// --- Lua UDF integration tests ---

namespace {

// RAII wrapper for a Lua state used in tests.
struct lua_state_guard {
    lua_State* l;
    lua_state_guard() : l(luaL_newstate()) {
        BOOST_REQUIRE(l != nullptr);
        lua::register_metatables(l);
    }
    ~lua_state_guard() { lua_close(l); }
    operator lua_State*() const { return l; }
};

} // anonymous namespace

// Lua: push a simple BSON document and read it back.
SEASTAR_THREAD_TEST_CASE(bson_lua_round_trip_simple) {
    lua_state_guard L;
    bson::writer w;
    w.add_string("name", "alice");
    w.add_int32("age", 30);
    auto doc = std::move(w).finish();
    auto dv = make_bson_dv(doc);

    lua::push_data_value(L, dv);

    // The value on the stack should be a table
    BOOST_REQUIRE_EQUAL(lua_type(L, -1), LUA_TTABLE);

    // Check the "name" field
    lua_getfield(L, -1, "name");
    BOOST_REQUIRE_EQUAL(lua_type(L, -1), LUA_TSTRING);
    size_t len;
    const char* s = lua_tolstring(L, -1, &len);
    BOOST_REQUIRE_EQUAL(std::string_view(s, len), "alice");
    lua_pop(L, 1);

    // Check the "age" field
    lua_getfield(L, -1, "age");
    BOOST_REQUIRE_EQUAL(lua_type(L, -1), LUA_TNUMBER);
    BOOST_REQUIRE_EQUAL(lua_tointeger(L, -1), 30);
    lua_pop(L, 1);

    // Now read it back as a BSON document
    auto result = lua::pop_data_value(L, bson_type);
    auto& result_doc = value_cast<bson::document>(result);
    BOOST_REQUIRE(!result_doc.empty());
}

// Lua: push a BSON document with nested document.
SEASTAR_THREAD_TEST_CASE(bson_lua_nested_document) {
    lua_state_guard L;
    bson::writer inner;
    inner.add_int32("x", 42);
    auto inner_doc = std::move(inner).finish();
    bson::writer outer;
    outer.add_document("nested", inner_doc);
    auto doc = std::move(outer).finish();
    auto dv = make_bson_dv(doc);

    lua::push_data_value(L, dv);

    // Check nested.x
    lua_getfield(L, -1, "nested");
    BOOST_REQUIRE_EQUAL(lua_type(L, -1), LUA_TTABLE);
    lua_getfield(L, -1, "x");
    BOOST_REQUIRE_EQUAL(lua_tointeger(L, -1), 42);
    lua_pop(L, 3);
}

// Lua: push a BSON array → sequential Lua table.
SEASTAR_THREAD_TEST_CASE(bson_lua_array) {
    lua_state_guard L;
    bson::writer arr;
    arr.add_int32("0", 10);
    arr.add_int32("1", 20);
    arr.add_int32("2", 30);
    auto arr_doc = std::move(arr).finish();
    bson::writer outer;
    outer.add_array("nums", arr_doc);
    auto doc = std::move(outer).finish();
    auto dv = make_bson_dv(doc);

    lua::push_data_value(L, dv);

    lua_getfield(L, -1, "nums");
    BOOST_REQUIRE_EQUAL(lua_type(L, -1), LUA_TTABLE);
    // Lua arrays are 1-indexed
    lua_rawgeti(L, -1, 1);
    BOOST_REQUIRE_EQUAL(lua_tointeger(L, -1), 10);
    lua_pop(L, 1);
    lua_rawgeti(L, -1, 2);
    BOOST_REQUIRE_EQUAL(lua_tointeger(L, -1), 20);
    lua_pop(L, 1);
    lua_rawgeti(L, -1, 3);
    BOOST_REQUIRE_EQUAL(lua_tointeger(L, -1), 30);
    lua_pop(L, 2);
    lua_pop(L, 1);
}

// Lua: push BSON with various scalar types.
SEASTAR_THREAD_TEST_CASE(bson_lua_scalar_types) {
    lua_state_guard L;
    bson::writer w;
    w.add_double("d", 3.14);
    w.add_bool("b", true);
    w.add_null("n");
    w.add_int64("big", int64_t(1) << 40);
    auto doc = std::move(w).finish();
    auto dv = make_bson_dv(doc);

    lua::push_data_value(L, dv);

    lua_getfield(L, -1, "d");
    BOOST_REQUIRE_CLOSE(lua_tonumber(L, -1), 3.14, 0.001);
    lua_pop(L, 1);

    lua_getfield(L, -1, "b");
    BOOST_REQUIRE_EQUAL(lua_toboolean(L, -1), 1);
    lua_pop(L, 1);

    lua_getfield(L, -1, "n");
    BOOST_REQUIRE_EQUAL(lua_type(L, -1), LUA_TNIL);
    lua_pop(L, 1);

    lua_getfield(L, -1, "big");
    BOOST_REQUIRE_EQUAL(lua_tointeger(L, -1), int64_t(1) << 40);
    lua_pop(L, 2);
}

// Lua: round-trip a Lua table → BSON document → verify contents.
SEASTAR_THREAD_TEST_CASE(bson_lua_from_table) {
    lua_state_guard L;

    // Build a Lua table {name="bob", score=100}
    lua_createtable(L, 0, 2);
    lua_pushstring(L, "bob");
    lua_setfield(L, -2, "name");
    lua_pushinteger(L, 100);
    lua_setfield(L, -2, "score");

    auto result = lua::pop_data_value(L, bson_type);
    auto& doc = value_cast<bson::document>(result);

    // Verify using the reader
    auto raw = to_bytes(managed_bytes_view(doc.as_managed_bytes()));
    auto bson = to_json_string(*bson_type, raw);
    // Key order in Lua tables is unspecified, so check both fields exist
    BOOST_REQUIRE(bson.find("\"name\": \"bob\"") != sstring::npos);
    BOOST_REQUIRE(bson.find("\"score\": 100") != sstring::npos);
}

// Lua: an array table inside a table becomes a BSON array.
SEASTAR_THREAD_TEST_CASE(bson_lua_from_array_table) {
    lua_state_guard L;

    // Build the Lua table {values = {10, 20, 30}}
    lua_createtable(L, 0, 1);
    lua_createtable(L, 3, 0);
    lua_pushinteger(L, 10);
    lua_rawseti(L, -2, 1);
    lua_pushinteger(L, 20);
    lua_rawseti(L, -2, 2);
    lua_pushinteger(L, 30);
    lua_rawseti(L, -2, 3);
    lua_setfield(L, -2, "values");

    auto result = lua::pop_data_value(L, bson_type);
    auto& doc = value_cast<bson::document>(result);

    // The array has 0-based string keys
    auto mbv = managed_bytes_view(doc.as_managed_bytes());
    with_simplified(mbv, [](auto view) {
        auto array = bson::reader(view).next();
        BOOST_REQUIRE_EQUAL(array.key, "values");
        BOOST_REQUIRE(array.type == bson::type::array);
        bson::reader rdr(array.as_document());
        auto e0 = rdr.next();
        BOOST_REQUIRE_EQUAL(e0.key, "0");
        BOOST_REQUIRE_EQUAL(e0.as_int32(), 10);
        auto e1 = rdr.next();
        BOOST_REQUIRE_EQUAL(e1.key, "1");
        BOOST_REQUIRE_EQUAL(e1.as_int32(), 20);
        auto e2 = rdr.next();
        BOOST_REQUIRE_EQUAL(e2.key, "2");
        BOOST_REQUIRE_EQUAL(e2.as_int32(), 30);
        BOOST_REQUIRE(!rdr.has_next());
    });
}

// Lua: full push/pop round-trip preserves structure.
SEASTAR_THREAD_TEST_CASE(bson_lua_full_round_trip) {
    lua_state_guard L;
    bson::writer w;
    w.add_string("key", "value");
    w.add_int32("num", 42);
    auto original_doc = std::move(w).finish();
    auto original_bytes = to_bytes(managed_bytes_view(original_doc.as_managed_bytes()));
    auto dv = make_bson_dv(original_doc);

    // Push to Lua, then pop back
    lua::push_data_value(L, dv);
    auto result = lua::pop_data_value(L, bson_type);
    auto& result_doc = value_cast<bson::document>(result);

    // Verify contents via JSON (key order may differ)
    auto result_bytes = to_bytes(managed_bytes_view(result_doc.as_managed_bytes()));
    auto result_json = to_json_string(*bson_type, result_bytes);
    BOOST_REQUIRE(result_json.find("\"key\": \"value\"") != sstring::npos);
    BOOST_REQUIRE(result_json.find("\"num\": 42") != sstring::npos);
}

// Lua: empty BSON document → empty Lua table → empty BSON document.
SEASTAR_THREAD_TEST_CASE(bson_lua_empty_document) {
    lua_state_guard L;
    bson::writer w;
    auto doc = std::move(w).finish();
    auto dv = make_bson_dv(doc);

    lua::push_data_value(L, dv);
    BOOST_REQUIRE_EQUAL(lua_type(L, -1), LUA_TTABLE);

    // Empty table should produce a document (not array)
    auto result = lua::pop_data_value(L, bson_type);
    auto& result_doc = value_cast<bson::document>(result);
    auto result_bytes = to_bytes(managed_bytes_view(result_doc.as_managed_bytes()));
    auto result_json = to_json_string(*bson_type, result_bytes);
    BOOST_REQUIRE_EQUAL(result_json, "{}");
}

// Lua: nested table round-trip.
SEASTAR_THREAD_TEST_CASE(bson_lua_nested_table_round_trip) {
    lua_state_guard L;

    // Build {outer: {inner: 99}}
    lua_createtable(L, 0, 1);
    lua_createtable(L, 0, 1);
    lua_pushinteger(L, 99);
    lua_setfield(L, -2, "inner");
    lua_setfield(L, -2, "outer");

    auto result = lua::pop_data_value(L, bson_type);
    auto& doc = value_cast<bson::document>(result);
    auto raw = to_bytes(managed_bytes_view(doc.as_managed_bytes()));
    auto bson = to_json_string(*bson_type, raw);
    BOOST_REQUIRE_EQUAL(bson, "{\"outer\": {\"inner\": 99}}");
}

// Lua: a bson value is a document, so a scalar or an array table is not one.
SEASTAR_THREAD_TEST_CASE(bson_lua_rejects_non_document) {
    lua_state_guard L;
    lua_pushstring(L, "not a table");
    BOOST_REQUIRE_THROW(lua::pop_data_value(L, bson_type), exceptions::invalid_request_exception);

    lua_pushinteger(L, 42);
    BOOST_REQUIRE_THROW(lua::pop_data_value(L, bson_type), exceptions::invalid_request_exception);

    lua_createtable(L, 1, 0);
    lua_pushinteger(L, 10);
    lua_rawseti(L, -2, 1);
    BOOST_REQUIRE_THROW(lua::pop_data_value(L, bson_type), exceptions::invalid_request_exception);
}

// Lua: strings that aren't valid UTF-8, and keys containing a NUL, are rejected.
SEASTAR_THREAD_TEST_CASE(bson_lua_rejects_invalid_values) {
    lua_state_guard L;
    lua_createtable(L, 0, 1);
    lua_pushlstring(L, "\xff\xfe", 2);
    lua_setfield(L, -2, "s");
    BOOST_REQUIRE_THROW(lua::pop_data_value(L, bson_type), exceptions::invalid_request_exception);

    lua_createtable(L, 0, 1);
    lua_pushinteger(L, 1);
    lua_setfield(L, -2, "\xff");
    BOOST_REQUIRE_THROW(lua::pop_data_value(L, bson_type), exceptions::invalid_request_exception);

    lua_createtable(L, 0, 1);
    lua_pushlstring(L, "a\0b", 3);
    lua_pushinteger(L, 1);
    lua_rawset(L, -3);
    BOOST_REQUIRE_THROW(lua::pop_data_value(L, bson_type), exceptions::invalid_request_exception);
}

// Large values. A bson value can be 16 MiB long, far more than the largest
// allocation that is safe to make in one piece, so working with one must not
// need a contiguous buffer for the value, or for a large part of it.
//
// The tests below build a value of about 1.4 MiB, with many small members
// and with a large string, a large blob, a large document and a large array,
// and check that operations on it make no large allocation.
//
// ASAN replaces the allocator, so the allocations can't be counted with it.
#ifndef SEASTAR_ASAN_ENABLED

namespace {

constexpr size_t large_allocation_threshold = 128 * 1024;
constexpr int large_value_member_count = 20000;
constexpr size_t large_value_string_size = 300 * 1024;

// Runs `operation`, and fails the test if it made an allocation larger than
// large_allocation_threshold.
template <typename Operation>
auto without_large_allocation(std::string_view description, Operation&& operation) {
    const seastar::memory::scoped_large_allocation_warning_threshold threshold{large_allocation_threshold + 1};
    const auto large_allocations_before = seastar::memory::stats().large_allocations();
    auto report = seastar::defer([&] () noexcept {
        const auto large_allocations = seastar::memory::stats().large_allocations() - large_allocations_before;
        BOOST_CHECK_MESSAGE(large_allocations == 0, fmt::format("{} made {} large allocation(s)", description, large_allocations));
    });
    return operation();
}

bson::document many_small_members() {
    bson::writer w;
    for (int i = 0; i < large_value_member_count; ++i) {
        w.add_int32(fmt::format("k{}", i), i);
    }
    return std::move(w).finish();
}

bson::document many_array_elements() {
    bson::writer w;
    for (int i = 0; i < large_value_member_count; ++i) {
        w.add_int32(fmt::to_string(i), i);
    }
    return std::move(w).finish();
}

// The large value: small members first and last, so that finding the last
// one walks over all the large members.
bson::document large_bson_value() {
    const sstring large_string(large_value_string_size, 'x');
    const bytes large_blob(bytes::initialized_later(), large_value_string_size);
    const auto large_document = many_small_members();
    const auto large_array = many_array_elements();
    return without_large_allocation("writing a large bson value", [&] {
        bson::writer w;
        w.add_int32("first", 1);
        w.add_string("s", large_string);
        w.add_binary("b", large_blob);
        w.add_document("d", large_document);
        w.add_array("a", large_array);
        w.add_int32("last", 2);
        return std::move(w).finish();
    });
}

} // anonymous namespace

SEASTAR_THREAD_TEST_CASE(bson_large_value_write) {
    const auto value = large_bson_value();
    BOOST_REQUIRE_GT(value.as_managed_bytes().size(), 1024 * 1024);
}

SEASTAR_THREAD_TEST_CASE(bson_large_value_validate) {
    const auto value = large_bson_value();
    const auto view = managed_bytes_view(value.as_managed_bytes());
    without_large_allocation("validating a large bson value", [&] {
        bson::validate(view);
        bson_type->validate(view);
    });
}

SEASTAR_THREAD_TEST_CASE(bson_large_value_read) {
    const auto value = large_bson_value();
    without_large_allocation("reading a large bson value", [&] {
        with_simplified(managed_bytes_view(value.as_managed_bytes()), [] (auto view) {
            size_t member_count = 0;
            for (auto&& member : bson::reader(view)) {
                (void)member;
                ++member_count;
            }
            BOOST_REQUIRE_EQUAL(member_count, 6);

            BOOST_REQUIRE_EQUAL(bson::reader(view).find("last")->as_int32(), 2);
            BOOST_REQUIRE_EQUAL(bson::reader(view).find("s")->value.size_bytes(), 4 + large_value_string_size + 1);
            BOOST_REQUIRE_EQUAL(bson::reader(view).find("b")->as_binary().size_bytes(), large_value_string_size);

            const auto document = bson::reader(view).find("d")->as_document();
            const auto last_key = fmt::format("k{}", large_value_member_count - 1);
            BOOST_REQUIRE_EQUAL(bson::reader(document).find(last_key)->as_int32(), large_value_member_count - 1);

            const auto array = bson::reader(view).find("a")->as_document();
            BOOST_REQUIRE_EQUAL(bson::reader(array).find_nth(large_value_member_count - 1)->as_int32(), large_value_member_count - 1);
        });
    });
}

SEASTAR_THREAD_TEST_CASE(bson_large_value_compare_and_hash) {
    const auto value = large_bson_value();
    const auto other = large_bson_value();
    const auto view = managed_bytes_view(value.as_managed_bytes());
    const auto other_view = managed_bytes_view(other.as_managed_bytes());
    without_large_allocation("comparing and hashing a large bson value", [&] {
        BOOST_REQUIRE(bson_type->equal(view, other_view));
        BOOST_REQUIRE(bson_type->compare(view, other_view) == std::strong_ordering::equal);
        BOOST_REQUIRE_EQUAL(bson_type->hash(view), bson_type->hash(other_view));
    });
}

SEASTAR_TEST_CASE(bson_large_value_cql) {
    return do_with_cql_env_thread([] (cql_test_env& e) {
        e.execute_cql("CREATE TABLE t (p int PRIMARY KEY, doc bson, v int)").get();
        const auto value = large_bson_value();
        const auto insert = e.prepare("INSERT INTO t (p, doc, v) VALUES (1, ?, 0)").get();
        without_large_allocation("INSERT of a large bson value", [&] {
            e.execute_prepared(insert, {cql3::raw_value::make_value(value.as_managed_bytes())}).get();
        });
        const auto last_member = large_value_member_count - 1;
        const std::vector<sstring> statements = {
            "SELECT doc FROM t WHERE p = 1",
            "SELECT (int)doc.last FROM t WHERE p = 1",
            "SELECT doc.last FROM t WHERE p = 1",
            "SELECT (text)doc.s FROM t WHERE p = 1",
            "SELECT doc.s FROM t WHERE p = 1",
            "SELECT (blob)doc.b FROM t WHERE p = 1",
            "SELECT doc.b FROM t WHERE p = 1",
            "SELECT (bson)doc.d FROM t WHERE p = 1",
            "SELECT doc.d FROM t WHERE p = 1",
            "SELECT doc.a FROM t WHERE p = 1",
            fmt::format("SELECT (int)doc.d.k{} FROM t WHERE p = 1", last_member),
            fmt::format("SELECT (int)doc.a[{}] FROM t WHERE p = 1", last_member),
            "SELECT CAST(doc AS blob) FROM t WHERE p = 1",
            "SELECT CAST(CAST(doc AS blob) AS bson) FROM t WHERE p = 1",
            "SELECT p FROM t WHERE (int)doc.last = 2 ALLOW FILTERING",
            fmt::format("SELECT p FROM t WHERE (int)doc.d.k{0} = {0} ALLOW FILTERING", last_member),
        };
        for (const auto& statement : statements) {
            // Prepare first, so that only the execution is measured.
            const auto prepared = e.prepare(statement).get();
            const auto result = without_large_allocation(statement, [&] {
                return e.execute_prepared(prepared, {}).get();
            });
            assert_that(result).is_rows().with_size(1);
        }
    });
}

#endif // SEASTAR_ASAN_ENABLED
