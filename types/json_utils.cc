/*
 * Copyright (C) 2019-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "types/json_utils.hh"
#include "types/concrete_types.hh"
#include "utils/bson.hh"
#include "utils/base64.hh"
#include "mutation/counters.hh"
#include "types/vector.hh"
#include "utils/rjson.hh"
#include "types/list.hh"
#include "types/map.hh"
#include "types/set.hh"
#include "types/tuple.hh"
#include "types/user.hh"
#include "types/listlike_partial_deserializing_iterator.hh"
#include "utils/managed_bytes.hh"
#include "utils/chunked_string.hh"
#include "exceptions/exceptions.hh"
#include <algorithm>
#include <array>
#include <charconv>
#include <cmath>
#include <limits>
#include <utility>
#include <boost/algorithm/string/trim_all.hpp>
#include <boost/algorithm/string.hpp>

static inline bool is_control_char(char c) {
    return c >= 0 && c <= 0x1F;
}

static inline bool needs_escaping(const sstring& s) {
    return std::any_of(s.begin(), s.end(), [](char c) {return is_control_char(c) || c == '"' || c == '\\';});
}


static sstring quote_json_string(const sstring& value) {
    if (!needs_escaping(value)) {
        return format("\"{}\"", value);
    }
    std::ostringstream oss;
    oss << std::hex << std::uppercase << std::setfill('0');
    oss.put('"');
    for (char c : value) {
        switch (c) {
        case '"':
            oss.put('\\').put('"');
            break;
        case '\\':
            oss.put('\\').put('\\');
            break;
        case '\b':
            oss.put('\\').put('b');
            break;
        case '\f':
            oss.put('\\').put('f');
            break;
        case '\n':
            oss.put('\\').put('n');
            break;
        case '\r':
            oss.put('\\').put('r');
            break;
        case '\t':
            oss.put('\\').put('t');
            break;
        default:
            if (is_control_char(c)) {
                oss.put('\\').put('u') << std::setw(4) << static_cast<int>(c);
            } else {
                oss.put(c);
            }
            break;
        }
    }
    oss.put('"');
    return std::move(oss).str();
}


static bytes bson_value_from_json(const rjson::value& value);

template <typename T> static T to_int(const rjson::value& value) {
    int64_t result;

    if (value.IsInt64()) {
        result = value.GetInt64();
    } else if (value.IsInt()) {
        result = value.GetInt();
    } else if (value.IsUint()) {
        result = value.GetUint();
    } else if (value.IsUint64()) {
        uint64_t u64_result = value.GetUint64();

        if (std::cmp_greater(std::numeric_limits<T>::min(), u64_result) 
        || std::cmp_greater(u64_result, std::numeric_limits<T>::max())) {
            throw marshal_exception(format("Value {} out of range", u64_result));
        }
        return u64_result;
    } else if (value.IsDouble()) {
        // We allow specifying integer constants
        // using scientific notation (for example 1.3e8)
        // and floating-point numbers ending with .0 (for example 12.0),
        // but not floating-point numbers with fractional part (12.34).
        //
        // The reason is that JSON standard does not have separate
        // types for integers and floating-point numbers, only
        // a single "number" type. Some serializers may
        // produce an integer in that floating-point format.
        double double_value = value.GetDouble();

        // Check if the value contains disallowed fractional part (.34 from 12.34).
        // With RapidJSON and an integer value in range [-(2^53)+1, (2^53)-1], 
        // the fractional part will be zero as the entire value
        // fits in 53-bit significand. RapidJSON's parsing code does not lose accuracy:
        // when parsing a number like 12.34e8, it accumulates 1234 to a int64_t number,
        // then converts it to double and multiples by power of 10, never having any
        // digit in fractional part.
        double integral;
        double fractional = std::modf(double_value, &integral);
        if (fractional != 0.0 && fractional != -0.0) {
            throw marshal_exception(format("Incorrect JSON floating-point value "
                "for int64 type: {} (it should not contain fractional part {})", value, fractional));
        }

        // At this point we know that `double_value` is an integer.
        // Now we only have to check that it's within the target type's limits.
        //
        // It's tempting to check that `double_value <= std::numeric_limits<T>::max()`,
        // but that's wrong because the right side might not be exactly representable as a double,
        // and can get rounded up. 
        //
        // For example, in the C++ expression `std::ldexp(1, 64) <= std::numeric_limits<uint64_t>::max()`,
        // the right side will (most likely) be rounded up to `std::ldexp(1, 64)`, and the comparison
        // will evaluate to `true` even though `std::ldexp(1, 64)` doesn't fit into `uint64_t`.
        //
        // So we have to be careful.
        // Instead of `double_value <= std::numeric_limits<T>::max()`,
        // we use `double_value < max_limit`, where `max_limit` is a `double` *mathematically*
        // equal to `std::numeric_limits<T>::max() + 1`. This value is a power of 2, so it's
        // exactly representable in `double`.
        //
        // The formula for `max_limit` is carefully constructed so that float arithmetic
        // happens on powers of 2, without any rounding.
        constexpr double max_limit = 2.0 * ((std::numeric_limits<T>::max() / 2) + 1);
        if (std::numeric_limits<T>::min() > double_value || double_value >= max_limit) {
            throw marshal_exception(format("Value {} out of range", double_value));
        }

        return double_value;
    }
    else {
        throw marshal_exception(format("Incorrect JSON value for int64 type: {}", value));
    }

    if (std::cmp_greater(std::numeric_limits<T>::min(), result) 
        || std::cmp_greater(result, std::numeric_limits<T>::max())) {
        throw marshal_exception(format("Value {} out of range", result));
    }

    return result;
}

static std::string_view validated_to_string_view(const rjson::value& v, const char* type_name) {
    if (!v.IsString()) {
        throw marshal_exception(format("{} must be represented as string in JSON, instead got '{}'", type_name, v));
    }
    return rjson::to_string_view(v); 
}

static bytes from_json_object_aux(const map_type_impl& t, const rjson::value& value) {
    if (!value.IsObject()) {
        throw marshal_exception("map_type must be represented as JSON Object");
    }
    std::map<bytes, bytes, serialized_compare> raw_map(t.get_keys_type()->as_less_comparator());
    for (auto it = value.MemberBegin(); it != value.MemberEnd(); ++it) {
        bytes value = from_json_object(*t.get_values_type(), it->value);
        // For all native (non-collection, non-tuple) key types, they are
        // represented as a string in JSON. For more elaborate types, they
        // can also be a string representation of another JSON type, which
        // needs to be reparsed as JSON. For example,
        // map<frozen<list<int>>, int> will be represented as:
        // { "[1, 3, 6]": 3, "[]": 0, "[1, 2]": 2 }
        if (t.get_keys_type()->underlying_type()->is_native()) {
            raw_map.emplace(from_json_object(*t.get_keys_type(), it->name), std::move(value));
        } else {
            try {
                rjson::value map_key = rjson::parse(rjson::to_string_view(it->name));
                raw_map.emplace(from_json_object(*t.get_keys_type(), map_key), std::move(value));
            } catch (rjson::error& e) {
                throw marshal_exception(format("Failed parsing map_key {}: {}", it->name, e.what()));
            }
        }
    }
    return map_type_impl::serialize_to_bytes(raw_map);
}

static bytes from_json_object_aux(const set_type_impl& t, const rjson::value& value) {
    if (!value.IsArray()) {
        throw marshal_exception("set_type must be represented as JSON Array");
    }
    std::set<bytes, serialized_compare> raw_set(t.get_elements_type()->as_less_comparator());
    for (const rjson::value& v : value.GetArray()) {
        raw_set.emplace(from_json_object(*t.get_elements_type(), v));
    }
    return collection_type_impl::pack(raw_set.begin(), raw_set.end(), raw_set.size());
}

static bytes from_json_object_aux(const list_type_impl& t, const rjson::value& value) {
    std::vector<bytes> values;
    if (!value.IsArray()) {
        throw marshal_exception("list_type must be represented as JSON Array");
    }
    for (const rjson::value& v : value.GetArray()) {
        values.emplace_back(from_json_object(*t.get_elements_type(), v));
    }
    return collection_type_impl::pack(values.begin(), values.end(), values.size());
}

static bytes from_json_object_aux(const tuple_type_impl& t, const rjson::value& value) {
    if (!value.IsArray()) {
        throw marshal_exception("tuple_type must be represented as JSON Array");
    }
    if (value.Size() > t.all_types().size()) {
        throw marshal_exception(
                format("Too many values ({}) for tuple with size {}", value.Size(), t.all_types().size()));
    }
    std::vector<bytes_opt> raw_tuple;
    raw_tuple.reserve(value.Size());
    auto ti = t.all_types().begin();
    for (auto vi = value.Begin(); vi != value.End(); ++vi, ++ti) {
        // A JSON null sets this component to null, as in a user type (but
        // unlike in a list or set, whose elements cannot be null).
        if (vi->IsNull()) {
            raw_tuple.emplace_back(std::nullopt);
        } else {
            raw_tuple.emplace_back(from_json_object(**ti, *vi));
        }
    }
    return t.build_value(std::move(raw_tuple));
}

static bytes from_json_object_aux(const vector_type_impl& t, const rjson::value& value) {
    if (!value.IsArray()) {
        throw marshal_exception("vector_type must be represented as JSON Array");
    }
    
    if (value.Size() > t.get_dimension()) {
        throw marshal_exception(
                format("Too many values ({}) for vector with size {}", value.Size(), t.get_dimension()));
    }
    
    if (value.Size() < t.get_dimension()) {
        throw marshal_exception(
                format("Too few values ({}) for vector with size {}", value.Size(), t.get_dimension()));
    }

    std::vector<bytes> raw_vector;
    raw_vector.reserve(value.Size());

    auto type = t.get_elements_type();

    for (auto vi = value.Begin(); vi != value.End(); ++vi) {
        raw_vector.emplace_back(from_json_object(*type, *vi));
    }
    return vector_type_impl::build_value(std::move(raw_vector), t.value_length_if_fixed());
}

static bytes from_json_object_aux(const user_type_impl& ut, const rjson::value& value) {
    if (!value.IsObject()) {
        throw marshal_exception("user_type must be represented as JSON Object");
    }

    // As with column names in INSERT JSON, a field name in quotes (e.g.,
    // "\"Foo\"") is case-sensitive, and other field names are case-insensitive
    // (i.e., converted to lowercase). So two different names may refer to the
    // same field (e.g., "a" and "A"); this, like a repeated name, is an error,
    // rather than silently ignoring one of the values.
    std::unordered_map<sstring, const rjson::value*> fields;
    for (auto vi = value.MemberBegin(); vi != value.MemberEnd(); ++vi) {
        sstring name(rjson::to_string_view(vi->name));
        if (name.size() > 1 && name.front() == '"' && name.back() == '"') {
            name = name.substr(1, name.size() - 2);
        } else {
            std::transform(name.begin(), name.end(), name.begin(), [] (unsigned char c) { return std::tolower(c); });
        }
        if (!fields.emplace(name, &vi->value).second) {
            throw marshal_exception(fmt::format(
                    "Duplicate field {} for user type {}", name, ut.get_name_as_string()));
        }
    }

    std::vector<bytes_opt> raw_tuple;
    for (unsigned i = 0; i < ut.field_names().size(); ++i) {
        auto t = ut.all_types()[i];
        auto it = fields.find(ut.field_name_as_string(i));
        if (it == fields.end() || it->second->IsNull()) {
            raw_tuple.push_back(bytes_opt{});
        } else {
            raw_tuple.push_back(from_json_object(*t, *it->second));
        }
        if (it != fields.end()) {
            fields.erase(it);
        }
    }

    if (!fields.empty()) {
        throw marshal_exception(seastar::format(
                "Extraneous field definition for user type {}: {}", ut.get_name_as_string(), fields.begin()->first));
    }
    return ut.build_value(std::move(raw_tuple));
}

namespace {
struct from_json_object_visitor {
    const rjson::value& value;
    ;
    bytes operator()(const reversed_type_impl& t) { return from_json_object(*t.underlying_type(), value); }
    template <typename T> bytes operator()(const integer_type_impl<T>& t) {
        if (value.IsString()) {
            return to_bytes(t.from_string(rjson::to_string_view(value)));
        }

        return t.decompose(to_int<T>(value));
    }
    bytes operator()(const string_type_impl& t) {
        return to_bytes(t.from_string(validated_to_string_view(value, "string_type")));
    }
    bytes operator()(const bytes_type_impl& t) {
        std::string_view string_v = validated_to_string_view(value, "bytes_type");
        if (string_v.size() < 2 || string_v[0] != '0' || string_v[1] != 'x') {
            throw marshal_exception("Blob JSON strings must start with 0x");
        }
        try {
            return to_bytes(bytes_type->from_string(string_v.substr(2)));
        } catch (const std::invalid_argument& e) {
            throw marshal_exception(fmt::format("Value '{}' is not a valid blob representation: {}", string_v, e.what()));
        }
    }
    bytes operator()(const bson_type_impl& t) {
        return bson_value_from_json(value);
    }
    bytes operator()(const boolean_type_impl& t) {
        if (!value.IsBool()) {
            if (value.IsString()) {
                std::string str(rjson::to_string_view(value));
                boost::trim_all(str);
                boost::to_lower(str);

                if (str == "true") {
                    return t.decompose(true);
                } else if (str == "false") {
                    return t.decompose(false);
                }
            }
            throw marshal_exception(format("Invalid JSON object {}", value));
        }
        return t.decompose(value.GetBool());
    }
    bytes operator()(const timestamp_date_base_class& t) {
        if (!value.IsString() && !value.IsNumber()) {
            throw marshal_exception("timestamp_type must be represented as string or integer");
        }
        if (value.IsNumber()) {
            return long_type->decompose(to_int<int64_t>(value));
        }
        return to_bytes(t.from_string(rjson::to_string_view(value)));
    }
    bytes operator()(const timeuuid_type_impl& t) { return to_bytes(t.from_string(validated_to_string_view(value, "timeuuid_type"))); }
    bytes operator()(const simple_date_type_impl& t) { return to_bytes(t.from_string(validated_to_string_view(value, "simple_date_type"))); }
    bytes operator()(const time_type_impl& t) { return to_bytes(t.from_string(validated_to_string_view(value, "time_type"))); }
    bytes operator()(const uuid_type_impl& t) { return to_bytes(t.from_string(validated_to_string_view(value, "uuid_type"))); }
    bytes operator()(const inet_addr_type_impl& t) { return to_bytes(t.from_string(validated_to_string_view(value, "inet_addr_type"))); }
    template <typename T> bytes operator()(const floating_type_impl<T>& t) {
        if (value.IsString()) {
            return to_bytes(t.from_string(rjson::to_string_view(value)));
        }
        if (!value.IsNumber()) {
            throw marshal_exception("JSON value must be represented as double or string");
        }
        if constexpr (std::is_same<T, float>::value) {
            return t.decompose(value.GetFloat());
        } else if constexpr (std::is_same<T, double>::value) {
            return t.decompose(value.GetDouble());
        } else {
            throw marshal_exception("Only float/double types can be parsed from JSON floating point object");
        }
    }
    bytes operator()(const varint_type_impl& t) {
        if (value.IsString()) {
            return to_bytes(t.from_string(rjson::to_string_view(value)));
        }
        return to_bytes(t.from_string(rjson::print(value)));
    }
    bytes operator()(const decimal_type_impl& t) {
        if (value.IsString()) {
            return to_bytes(t.from_string(rjson::to_string_view(value)));
        } else if (!value.IsNumber()) {
            throw marshal_exception(
                    format("{} must be represented as numeric or string in JSON", value));
        }

        return to_bytes(t.from_string(rjson::print(value)));
    }
    bytes operator()(const counter_type_impl& t) {
        if (!value.IsNumber()) {
            throw marshal_exception("Counters must be represented as JSON integer");
        }
        return counter_cell_view::total_value_type()->decompose(to_int<int64_t>(value));
    }
    bytes operator()(const duration_type_impl& t) { return to_bytes(t.from_string(validated_to_string_view(value, "duration_type"))); }
    bytes operator()(const empty_type_impl& t) { return bytes(); }
    bytes operator()(const map_type_impl& t) { return from_json_object_aux(t, value); }
    bytes operator()(const set_type_impl& t) { return from_json_object_aux(t, value); }
    bytes operator()(const list_type_impl& t) { return from_json_object_aux(t, value); }
    bytes operator()(const tuple_type_impl& t) { return from_json_object_aux(t, value); }
    bytes operator()(const vector_type_impl& t) { return from_json_object_aux(t, value); }
    bytes operator()(const user_type_impl& t) { return from_json_object_aux(t, value); }
};
}

bytes from_json_object(const abstract_type& t, const rjson::value& value) {
    return visit(t, from_json_object_visitor{value});
}

template <typename T> static T compose_value(const integer_type_impl<T>& t, bytes_view bv) {
    if (bv.size() != sizeof(T)) {
        throw marshal_exception(format("Size mismatch for type {}: got {:d} bytes", t.name(), bv.size()));
    }
    return read_be<T>(reinterpret_cast<const char*>(bv.data()));
}

static sstring to_json_string_aux(const map_type_impl& t, bytes_view bv) {
    std::ostringstream out;

    out << '{';
    auto size = read_collection_size(bv);
    for (int i = 0; i < size; ++i) {
        auto kb = read_collection_key(bv);
        auto vb = read_collection_value_nonnull(bv);

        if (i > 0) {
            out << ", ";
        }

        // Keys in a JSON map must be strings. If the key's JSON representation
        // isn't a string (e.g., a number, or a tuple's array), we turn it into
        // a string - which must escape the quotes inside it, e.g., of the
        // strings in a tuple.
        sstring string_key = to_json_string(*t.get_keys_type(), kb);
        if (string_key.empty() || string_key[0] != '"') {
            string_key = quote_json_string(string_key);
        }
        out << string_key;
        out << ": ";
        out << to_json_string(*t.get_values_type(), vb);
    }
    out << '}';
    return std::move(out).str();
}

static sstring to_json_string_aux(const set_type_impl& t, bytes_view bv) {
    using llpdi = listlike_partial_deserializing_iterator;
    std::ostringstream out;
    bool first = true;
    out << '[';
    managed_bytes_view mbv(bv);
    std::for_each(llpdi::begin(mbv), llpdi::end(mbv), [&first, &out, &t] (const managed_bytes_view_opt& e) {
        if (first) {
            first = false;
        } else {
            out << ", ";
        }
        if (e) {
            out << to_json_string(*t.get_elements_type(), *e);
        } else {
            // Impossible in sets, but let's not insist here.
            out << "null";
        }
    });
    out << ']';
    return std::move(out).str();
}

static sstring to_json_string_aux(const list_type_impl& t, bytes_view bv) {
    using llpdi = listlike_partial_deserializing_iterator;
    std::ostringstream out;
    bool first = true;
    out << '[';
    managed_bytes_view mbv(bv);
    std::for_each(llpdi::begin(mbv), llpdi::end(mbv), [&first, &out, &t] (const managed_bytes_view_opt& e) {
        if (first) {
            first = false;
        } else {
            out << ", ";
        }
        if (e) {
            out << to_json_string(*t.get_elements_type(), *e);
        } else {
            out << "null";
        }
    });
    out << ']';
    return std::move(out).str();
}

static sstring to_json_string_aux(const tuple_type_impl& t, bytes_view bv) {
    std::ostringstream out;
    out << '[';

    auto ti = t.all_types().begin();
    auto vi = tuple_deserializing_iterator::start(bv);
    while (ti != t.all_types().end() && vi != tuple_deserializing_iterator::finish(bv)) {
        if (ti != t.all_types().begin()) {
            out << ", ";
        }
        if (*vi) {
            // TODO(sarna): We can avoid copying if to_json_string accepted bytes_view
            out << to_json_string(**ti, **vi);
        } else {
            out << "null";
        }
        ++ti;
        ++vi;
    }
    // A tuple value may be serialized with fewer components than its type
    // has (e.g., when written as the CQL literal (1) for a tuple<int, text>).
    // The missing components are null, so print them as such.
    for (; ti != t.all_types().end(); ++ti) {
        if (ti != t.all_types().begin()) {
            out << ", ";
        }
        out << "null";
    }

    out << ']';
    return std::move(out).str();
}

static sstring to_json_string_aux(const vector_type_impl& t, bytes_view bv) {
    std::ostringstream out;
    auto fv = basic_single_fragmented_view<mutable_view::no>(bv);

    out << '[';

    for (size_t i = 0; i < t.get_dimension(); ++i) {
        if (i != 0) {
            out << ", ";
        }

        out << to_json_string(*t.get_elements_type(), read_vector_element(fv, *t.get_elements_type()->value_length_if_fixed()).current_fragment());
    }

    out << ']';
    return std::move(out).str();
}

sstring json_key_for_name(std::string_view name) {
    if (std::ranges::any_of(name, [] (unsigned char c) { return std::isupper(c); }) ||
            (name.size() > 1 && name.front() == '"' && name.back() == '"')) {
        return quote_json_string(fmt::format("\"{}\"", name));
    }
    return quote_json_string(sstring(name));
}

static sstring to_json_string_aux(const user_type_impl& t, bytes_view bv) {
    std::ostringstream out;
    out << '{';

    auto vi = tuple_deserializing_iterator::start(bv);
    auto vend = tuple_deserializing_iterator::finish(bv);
    for (size_t i = 0; i < t.size(); ++i) {
        if (i > 0) {
            out << ", ";
        }
        out << json_key_for_name(t.field_name_as_string(i)) << ": ";
        // A value may have fewer fields than its type, if fields were added
        // to the type (with ALTER TYPE) after the value was written. These
        // missing fields are null.
        if (vi != vend && *vi) {
            //TODO(sarna): We can avoid copying if to_json_string accepted bytes_view
            out << to_json_string(*t.all_types()[i], **vi);
        } else {
            out << "null";
        }
        if (vi != vend) {
            ++vi;
        }
    }

    out << '}';
    return std::move(out).str();
}

// The largest significand of a decimal128: 34 decimal digits.
static constexpr unsigned __int128 decimal128_max_significand = [] {
    unsigned __int128 v = 1;
    for (int i = 0; i < 34; ++i) {
        v *= 10;
    }
    return v - 1;
}();
static constexpr int decimal128_exponent_bias = 6176;
static constexpr int decimal128_max_exponent = 6111;
static constexpr int decimal128_min_exponent = -6176;

// Formats a decimal128 (IEEE 754-2008 in the BID encoding, little-endian, as
// BSON stores it) the way MongoDB Extended JSON does: the "to-scientific-string"
// form of the General Decimal Arithmetic Specification.
static sstring decimal128_to_string(const std::array<uint8_t, 16>& encoded) {
    const uint64_t low = seastar::read_le<uint64_t>(reinterpret_cast<const char*>(encoded.data()));
    const uint64_t high = seastar::read_le<uint64_t>(reinterpret_cast<const char*>(encoded.data() + 8));
    const bool negative = high >> 63;
    const unsigned combination = (high >> 58) & 0x1f;
    if (combination == 0x1f) {
        return "NaN";
    }
    if (combination == 0x1e) {
        return negative ? "-Infinity" : "Infinity";
    }
    int exponent;
    unsigned __int128 significand;
    if (((high >> 61) & 3) == 3) {
        // This form has implicit leading significand bits that put it above
        // 34 digits. Such a value is not canonical, and reads as zero.
        exponent = (high >> 47) & 0x3fff;
        significand = 0;
    } else {
        exponent = (high >> 49) & 0x3fff;
        significand = (static_cast<unsigned __int128>(high & 0x1ffffffffffffULL) << 64) | low;
        if (significand > decimal128_max_significand) {
            significand = 0;
        }
    }
    exponent -= decimal128_exponent_bias;

    std::string digits;
    do {
        digits.push_back('0' + static_cast<int>(significand % 10));
        significand /= 10;
    } while (significand != 0);
    std::ranges::reverse(digits);

    std::string out = negative ? "-" : "";
    const int adjusted_exponent = exponent + static_cast<int>(digits.size()) - 1;
    if (exponent <= 0 && adjusted_exponent >= -6) {
        const int digits_before_point = static_cast<int>(digits.size()) + exponent;
        if (exponent == 0) {
            out += digits;
        } else if (digits_before_point > 0) {
            out += digits.substr(0, digits_before_point);
            out += '.';
            out += digits.substr(digits_before_point);
        } else {
            out += "0.";
            out.append(-digits_before_point, '0');
            out += digits;
        }
    } else {
        out += digits[0];
        if (digits.size() > 1) {
            out += '.';
            out += digits.substr(1);
        }
        out += fmt::format("E{}{}", adjusted_exponent < 0 ? '-' : '+', std::abs(adjusted_exponent));
    }
    return out;
}

// Parses the string form of a decimal128 (see decimal128_to_string()).
// A string that a decimal128 cannot hold exactly is rejected, not rounded.
static std::array<uint8_t, 16> decimal128_from_string(std::string_view text) {
    const auto invalid = [&] (std::string_view why) {
        return marshal_exception(fmt::format("Invalid decimal128 value '{}': {}", text, why));
    };
    std::string_view s = text;
    bool negative = false;
    if (!s.empty() && (s[0] == '-' || s[0] == '+')) {
        negative = s[0] == '-';
        s.remove_prefix(1);
    }
    uint64_t high;
    uint64_t low = 0;
    if (boost::iequals(s, "nan")) {
        high = 0x7c00000000000000ULL;
    } else if (boost::iequals(s, "inf") || boost::iequals(s, "infinity")) {
        high = 0x7800000000000000ULL | (static_cast<uint64_t>(negative) << 63);
    } else {
        std::string digits;
        int64_t exponent = 0;
        size_t pos = 0;
        while (pos < s.size() && std::isdigit(static_cast<unsigned char>(s[pos]))) {
            digits.push_back(s[pos++]);
        }
        if (pos < s.size() && s[pos] == '.') {
            ++pos;
            while (pos < s.size() && std::isdigit(static_cast<unsigned char>(s[pos]))) {
                digits.push_back(s[pos++]);
                --exponent;
            }
        }
        if (digits.empty()) {
            throw invalid("it has no digits");
        }
        if (pos < s.size() && (s[pos] == 'e' || s[pos] == 'E')) {
            ++pos;
            // std::from_chars() does not accept a leading '+'.
            if (pos < s.size() && s[pos] == '+' && pos + 1 < s.size() && s[pos + 1] != '-') {
                ++pos;
            }
            int64_t written_exponent = 0;
            auto [end, ec] = std::from_chars(s.data() + pos, s.data() + s.size(), written_exponent);
            if (ec != std::errc() || end != s.data() + s.size() || std::abs(written_exponent) > 1'000'000) {
                throw invalid("its exponent is malformed or out of range");
            }
            exponent += written_exponent;
        } else if (pos != s.size()) {
            throw invalid("it has trailing characters");
        }
        digits.erase(0, std::min(digits.find_first_not_of('0'), digits.size() - 1));
        const bool is_zero = digits == "0";
        if (is_zero) {
            exponent = std::clamp<int64_t>(exponent, decimal128_min_exponent, decimal128_max_exponent);
        }
        // Zeros can move between the significand and the exponent without
        // changing the value; anything else would lose precision.
        while (digits.size() > 34 || exponent < decimal128_min_exponent) {
            if (digits.size() == 1 || digits.back() != '0') {
                throw invalid("it cannot be represented exactly");
            }
            digits.pop_back();
            ++exponent;
        }
        while (exponent > decimal128_max_exponent) {
            if (digits.size() == 34) {
                throw invalid("it cannot be represented exactly");
            }
            digits.push_back('0');
            --exponent;
        }
        unsigned __int128 significand = 0;
        for (char digit : digits) {
            significand = significand * 10 + (digit - '0');
        }
        high = (static_cast<uint64_t>(negative) << 63)
                | (static_cast<uint64_t>(exponent + decimal128_exponent_bias) << 49)
                | static_cast<uint64_t>(significand >> 64);
        low = static_cast<uint64_t>(significand);
    }
    std::array<uint8_t, 16> encoded;
    seastar::write_le<uint64_t>(reinterpret_cast<char*>(encoded.data()), low);
    seastar::write_le<uint64_t>(reinterpret_cast<char*>(encoded.data() + 8), high);
    return encoded;
}

// Formats a finite double as a JSON number that parses back to the same
// double, and that is recognizably not an integer (5.0, not 5), so that it
// stays a double when read back.
static sstring finite_double_to_json(double d) {
    auto text = fmt::to_string(d);
    if (text.find_first_of(".e") == std::string::npos) {
        text += ".0";
    }
    return text;
}

// Convert a BSON value to a JSON string representation, using the BSON reader.
// Handles documents (as JSON objects), arrays, and all scalar types.
//
// The output is MongoDB Extended JSON: values that JSON can express are
// written plainly (the "relaxed" style), and the others as "$"-keyed wrapper
// objects. bson_from_json() reads it back.
template <FragmentedView View>
static void bson_value_to_json(std::ostringstream& out, bson::type t, const bson::element<View>& elem);

template <FragmentedView View>
static void bson_doc_to_json(std::ostringstream& out, View view, bool is_array) {
    bson::reader rdr(view);
    out << (is_array ? '[' : '{');
    bool first = true;
    for (auto&& e : rdr) {
        if (!first) {
            out << ", ";
        }
        first = false;
        if (!is_array) {
            out << quote_json_string(e.key) << ": ";
        }
        bson_value_to_json(out, e.type, e);
    }
    out << (is_array ? ']' : '}');
}

template <FragmentedView View>
static void bson_value_to_json(std::ostringstream& out, bson::type t, const bson::element<View>& elem) {
    switch (t) {
    case bson::type::double_value: {
        double d = elem.as_double();
        if (std::isnan(d)) {
            out << "{\"$numberDouble\": \"NaN\"}";
        } else if (std::isinf(d)) {
            out << "{\"$numberDouble\": \"" << (d < 0 ? "-Infinity" : "Infinity") << "\"}";
        } else {
            out << finite_double_to_json(d);
        }
        break;
    }
    case bson::type::string:
        out << quote_json_string(elem.as_string());
        break;
    case bson::type::javascript:
        out << "{\"$code\": " << quote_json_string(elem.as_string()) << "}";
        break;
    case bson::type::document:
        bson_doc_to_json(out, elem.as_document(), false);
        break;
    case bson::type::array:
        bson_doc_to_json(out, elem.as_document(), true);
        break;
    case bson::type::binary: {
        const auto data = linearized(elem.as_binary());
        out << "{\"$binary\": {\"base64\": \"" << base64_encode(data)
            << "\", \"subType\": \"" << fmt::format("{:02x}", elem.binary_subtype()) << "\"}}";
        break;
    }
    case bson::type::object_id: {
        auto oid = elem.as_object_id();
        uint8_t buf[12];
        auto tmp = oid;
        read_fragmented(tmp, 12, reinterpret_cast<bytes::value_type*>(buf));
        out << "{\"$oid\": \"";
        for (int i = 0; i < 12; ++i) {
            out << fmt::format("{:02x}", buf[i]);
        }
        out << "\"}";
        break;
    }
    case bson::type::boolean:
        out << (elem.as_bool() ? "true" : "false");
        break;
    case bson::type::datetime:
        out << "{\"$date\": {\"$numberLong\": \"" << elem.as_datetime() << "\"}}";
        break;
    case bson::type::null:
        out << "null";
        break;
    case bson::type::regex:
        out << "{\"$regularExpression\": {\"pattern\": "
            << quote_json_string(elem.as_regex_pattern())
            << ", \"options\": "
            << quote_json_string(elem.as_regex_options())
            << "}}";
        break;
    case bson::type::int32:
        out << elem.as_int32();
        break;
    case bson::type::timestamp: {
        uint64_t ts = elem.as_timestamp();
        uint32_t t_val = static_cast<uint32_t>(ts >> 32);
        uint32_t i_val = static_cast<uint32_t>(ts & 0xFFFFFFFF);
        out << "{\"$timestamp\": {\"t\": " << t_val << ", \"i\": " << i_val << "}}";
        break;
    }
    case bson::type::int64:
        out << elem.as_int64();
        break;
    case bson::type::decimal128: {
        std::array<uint8_t, 16> encoded;
        auto encoded_view = elem.as_decimal128();
        read_fragmented(encoded_view, encoded.size(), reinterpret_cast<bytes::value_type*>(encoded.data()));
        out << "{\"$numberDecimal\": \"" << decimal128_to_string(encoded) << "\"}";
        break;
    }
    case bson::type::max_key:
        out << "{\"$maxKey\": 1}";
        break;
    case bson::type::min_key:
        out << "{\"$minKey\": 1}";
        break;
    }
}

// A bson value is a document, so its JSON form is a JSON object.
static sstring bson_to_json_string(bytes_view bv) {
    if (bv.empty()) {
        return "null";
    }
    std::ostringstream out;
    bson_doc_to_json(out, single_fragmented_view(bv), false);
    return std::move(out).str();
}

// The JSON type of bson_to_json_string()'s output.
static rjson::type bson_to_json_type(managed_bytes_view bv) {
    return bv.empty() ? rjson::type::kNullType : rjson::type::kObjectType;
}

// --- JSON to BSON ---
//
// Reads MongoDB Extended JSON, in both its styles: "relaxed", where a number
// is written plainly, and "canonical", where it is written as a wrapper
// object that names its type ({"$numberLong": "5"}). bson_value_to_json()
// writes the relaxed style, so its output reads back as the same value, with
// one exception: an int64 that fits in 32 bits reads back as an int32.

static void bson_add_json_value(bson::writer& w, std::string_view key, const rjson::value& value);

static marshal_exception invalid_extended_json(std::string_view wrapper, std::string_view expected) {
    return marshal_exception(fmt::format("Invalid extended JSON: the value of {} must be {}", wrapper, expected));
}

// Returns the member of an object by name, or nullptr.
static const rjson::value* json_member(const rjson::value& object, std::string_view name) {
    for (auto it = object.MemberBegin(); it != object.MemberEnd(); ++it) {
        if (rjson::to_string_view(it->name) == name) {
            return &it->value;
        }
    }
    return nullptr;
}

template <typename Number>
static Number number_from_extended_json(const rjson::value& value, std::string_view wrapper, std::string_view expected) {
    if (!value.IsString()) {
        throw invalid_extended_json(wrapper, expected);
    }
    const auto text = rjson::to_string_view(value);
    Number number;
    auto [end, ec] = std::from_chars(text.data(), text.data() + text.size(), number);
    if (ec != std::errc() || end != text.data() + text.size()) {
        throw invalid_extended_json(wrapper, expected);
    }
    return number;
}

static int64_t datetime_from_extended_json(const rjson::value& value) {
    static constexpr std::string_view expected = "a string holding a date, a number of milliseconds, or {\"$numberLong\": \"<milliseconds>\"}";
    if (value.IsString()) {
        return timestamp_from_string(rjson::to_string_view(value));
    }
    if (value.IsInt64()) {
        return value.GetInt64();
    }
    if (value.IsObject() && value.MemberCount() == 1) {
        if (auto* milliseconds = json_member(value, "$numberLong")) {
            return number_from_extended_json<int64_t>(*milliseconds, "$date.$numberLong", "a string holding a 64-bit integer");
        }
    }
    throw invalid_extended_json("$date", expected);
}

static uint32_t timestamp_part_from_extended_json(const rjson::value& timestamp, std::string_view part) {
    auto* value = json_member(timestamp, part);
    if (!value || !value->IsUint()) {
        throw invalid_extended_json("$timestamp", "{\"t\": <unsigned 32-bit integer>, \"i\": <unsigned 32-bit integer>}");
    }
    return value->GetUint();
}

// If `object` is one of the wrapper objects of extended JSON, adds the value
// that it stands for, and returns true. An object whose first key is not a
// wrapper's is an ordinary document. One that starts as a wrapper but is not
// a well-formed one is an error; storing it as a document would silently
// change the meaning of a value that was meant to be, say, a date.
static bool bson_add_extended_json_value(bson::writer& w, std::string_view key, const rjson::value& object) {
    if (object.MemberCount() != 1) {
        return false;
    }
    const auto wrapper = rjson::to_string_view(object.MemberBegin()->name);
    const rjson::value& value = object.MemberBegin()->value;
    if (wrapper == "$numberInt") {
        w.add_int32(key, number_from_extended_json<int32_t>(value, wrapper, "a string holding a 32-bit integer"));
    } else if (wrapper == "$numberLong") {
        w.add_int64(key, number_from_extended_json<int64_t>(value, wrapper, "a string holding a 64-bit integer"));
    } else if (wrapper == "$numberDouble") {
        static constexpr std::string_view expected = "a string holding a number, \"NaN\", \"Infinity\" or \"-Infinity\"";
        if (!value.IsString()) {
            throw invalid_extended_json(wrapper, expected);
        }
        const auto text = rjson::to_string_view(value);
        if (text == "NaN") {
            w.add_double(key, std::numeric_limits<double>::quiet_NaN());
        } else if (text == "Infinity") {
            w.add_double(key, std::numeric_limits<double>::infinity());
        } else if (text == "-Infinity") {
            w.add_double(key, -std::numeric_limits<double>::infinity());
        } else {
            w.add_double(key, number_from_extended_json<double>(value, wrapper, expected));
        }
    } else if (wrapper == "$numberDecimal") {
        if (!value.IsString()) {
            throw invalid_extended_json(wrapper, "a string holding a decimal number");
        }
        const auto encoded = decimal128_from_string(rjson::to_string_view(value));
        w.add_decimal128(key, bytes_view(reinterpret_cast<const bytes::value_type*>(encoded.data()), encoded.size()));
    } else if (wrapper == "$oid") {
        static constexpr std::string_view expected = "a string of 24 hexadecimal digits";
        if (!value.IsString() || value.GetStringLength() != 24) {
            throw invalid_extended_json(wrapper, expected);
        }
        try {
            w.add_object_id(key, from_hex(rjson::to_string_view(value)));
        } catch (const std::invalid_argument&) {
            throw invalid_extended_json(wrapper, expected);
        }
    } else if (wrapper == "$date") {
        w.add_datetime(key, datetime_from_extended_json(value));
    } else if (wrapper == "$binary") {
        static constexpr std::string_view expected = "{\"base64\": <string>, \"subType\": <string of one or two hexadecimal digits>}";
        const rjson::value* base64 = value.IsObject() ? json_member(value, "base64") : nullptr;
        const rjson::value* sub_type = value.IsObject() ? json_member(value, "subType") : nullptr;
        if (!base64 || !sub_type || value.MemberCount() != 2 || !base64->IsString() || !sub_type->IsString()) {
            throw invalid_extended_json(wrapper, expected);
        }
        const auto sub_type_text = rjson::to_string_view(*sub_type);
        uint8_t sub_type_code;
        auto [end, ec] = std::from_chars(sub_type_text.data(), sub_type_text.data() + sub_type_text.size(), sub_type_code, 16);
        if (ec != std::errc() || end != sub_type_text.data() + sub_type_text.size() || sub_type_text.size() > 2) {
            throw invalid_extended_json(wrapper, expected);
        }
        bytes data;
        try {
            data = base64_decode(rjson::to_string_view(*base64));
        } catch (const std::exception&) {
            throw invalid_extended_json(wrapper, expected);
        }
        w.add_binary(key, data, sub_type_code);
    } else if (wrapper == "$regularExpression") {
        const rjson::value* pattern = value.IsObject() ? json_member(value, "pattern") : nullptr;
        const rjson::value* options = value.IsObject() ? json_member(value, "options") : nullptr;
        if (!pattern || !options || value.MemberCount() != 2 || !pattern->IsString() || !options->IsString()) {
            throw invalid_extended_json(wrapper, "{\"pattern\": <string>, \"options\": <string>}");
        }
        w.add_regex(key, rjson::to_string_view(*pattern), rjson::to_string_view(*options));
    } else if (wrapper == "$timestamp") {
        if (!value.IsObject() || value.MemberCount() != 2) {
            throw invalid_extended_json(wrapper, "{\"t\": <unsigned 32-bit integer>, \"i\": <unsigned 32-bit integer>}");
        }
        const uint64_t seconds = timestamp_part_from_extended_json(value, "t");
        const uint64_t increment = timestamp_part_from_extended_json(value, "i");
        w.add_timestamp(key, (seconds << 32) | increment);
    } else if (wrapper == "$code") {
        if (!value.IsString()) {
            throw invalid_extended_json(wrapper, "a string");
        }
        w.add_javascript(key, rjson::to_string_view(value));
    } else if (wrapper == "$minKey" || wrapper == "$maxKey") {
        if (!value.IsInt() || value.GetInt() != 1) {
            throw invalid_extended_json(wrapper, "1");
        }
        if (wrapper == "$minKey") {
            w.add_min_key(key);
        } else {
            w.add_max_key(key);
        }
    } else {
        return false;
    }
    return true;
}

static void bson_add_json_value(bson::writer& w, std::string_view key, const rjson::value& value) {
    if (value.IsNull()) {
        w.add_null(key);
    } else if (value.IsBool()) {
        w.add_bool(key, value.GetBool());
    } else if (value.IsString()) {
        w.add_string(key, rjson::to_string_view(value));
    } else if (value.IsInt()) {
        w.add_int32(key, value.GetInt());
    } else if (value.IsInt64()) {
        w.add_int64(key, value.GetInt64());
    } else if (value.IsNumber()) {
        w.add_double(key, value.GetDouble());
    } else if (value.IsArray()) {
        bson::writer elements;
        size_t index = 0;
        for (const auto& element : value.GetArray()) {
            bson_add_json_value(elements, fmt::to_string(index++), element);
        }
        w.add_array(key, std::move(elements).finish());
    } else if (!bson_add_extended_json_value(w, key, value)) {
        bson::writer members;
        for (auto it = value.MemberBegin(); it != value.MemberEnd(); ++it) {
            bson_add_json_value(members, rjson::to_string_view(it->name), it->value);
        }
        w.add_document(key, std::move(members).finish());
    }
}

// Converts a JSON value to a bson value. A bson value is a document, so the
// JSON value must be an object, and not one of the objects with which extended
// JSON writes a scalar, such as {"$numberLong": "5"}.
static bytes bson_value_from_json(const rjson::value& value) {
    bson::writer holder;
    bson_add_json_value(holder, "", value);
    const auto held = std::move(holder).finish();
    auto serialized = with_simplified(managed_bytes_view(held.as_managed_bytes()), [] (auto view) {
        const auto element = bson::reader(view).next();
        if (element.type != bson::type::document) {
            throw marshal_exception("A bson value is a document, so its JSON form must be an object that is not an extended JSON scalar");
        }
        return linearized(element.as_document());
    });
    // The writer produces well-formed documents; this checks their contents,
    // such as the options of a regular expression.
    bson::validate(serialized);
    return serialized;
}

namespace {
// Most types allow an "empty" value (for historical reasons), which is not
// the same as null. In JSON, such an empty value is printed as an empty string.
const sstring empty_json_string = "\"\"";

struct to_json_string_visitor {
    bytes_view bv;
    sstring operator()(const reversed_type_impl& t) { return to_json_string(*t.underlying_type(), bv); }
    template <typename T> sstring operator()(const integer_type_impl<T>& t) {
        if (bv.empty()) {
            return empty_json_string;
        }
        return to_sstring(compose_value(t, bv));
    }
    template <typename T> sstring operator()(const floating_type_impl<T>& t) {
        if (bv.empty()) {
            return empty_json_string;
        }
        auto v = t.deserialize(bv);
        T d = value_cast<T>(v);
        if (std::isnan(d) || std::isinf(d)) {
            return "null";
        }
        return to_sstring(d);
    }
    sstring operator()(const uuid_type_impl& t) { return quote_json_string(t.to_string(bv)); }
    sstring operator()(const inet_addr_type_impl& t) { return quote_json_string(t.to_string(bv)); }
    sstring operator()(const string_type_impl& t) { return quote_json_string(t.to_string(bv)); }
    sstring operator()(const bytes_type_impl& t) { return quote_json_string("0x" + t.to_string(bv)); }
    sstring operator()(const bson_type_impl& t) { return bson_to_json_string(bv); }
    sstring operator()(const boolean_type_impl& t) { return bv.empty() ? empty_json_string : t.to_string(bv); }
    sstring operator()(const timestamp_date_base_class& t) {
        if (bv.empty()) {
            return empty_json_string;
        }
        return quote_json_string(timestamp_to_json_string(t, bv));
    }
    sstring operator()(const timeuuid_type_impl& t) { return quote_json_string(t.to_string(bv)); }
    sstring operator()(const map_type_impl& t) { return to_json_string_aux(t, bv); }
    sstring operator()(const set_type_impl& t) { return to_json_string_aux(t, bv); }
    sstring operator()(const list_type_impl& t) { return to_json_string_aux(t, bv); }
    sstring operator()(const tuple_type_impl& t) { return to_json_string_aux(t, bv); }
    sstring operator()(const vector_type_impl& t) { return to_json_string_aux(t, bv); }
    sstring operator()(const user_type_impl& t) { return to_json_string_aux(t, bv); }
    sstring operator()(const simple_date_type_impl& t) { return quote_json_string(t.to_string(bv)); }
    sstring operator()(const time_type_impl& t) { return quote_json_string(t.to_string(bv)); }
    sstring operator()(const empty_type_impl& t) { return "null"; }
    sstring operator()(const duration_type_impl& t) {
        auto v = t.deserialize(bv);
        if (v.is_null()) {
            throw exceptions::invalid_request_exception("Cannot create JSON string - deserialization error");
        }
        return quote_json_string(t.to_string(bv));
    }
    sstring operator()(const counter_type_impl& t) {
        // It will be called only from cql3 layer while processing query results.
        return to_json_string(*counter_cell_view::total_value_type(), bv);
    }
    sstring operator()(const decimal_type_impl& t) {
        if (bv.empty()) {
            return empty_json_string;
        }
        auto v = t.deserialize(bv);
        return value_cast<big_decimal>(v).to_string();
    }
    sstring operator()(const varint_type_impl& t) {
        if (bv.empty()) {
            return empty_json_string;
        }
        auto v = t.deserialize(bv);
        return value_cast<utils::multiprecision_int>(v).str();
    }
};
}

sstring to_json_string(const abstract_type& t, bytes_view bv) {
    return visit(t, to_json_string_visitor{bv});
}

sstring to_json_string(const abstract_type& t, const managed_bytes_view& mbv) {
    return visit(t, to_json_string_visitor{linearized(mbv)});
}

namespace {
struct to_json_type_visitor {
    managed_bytes_view bv;
    rjson::type operator()(const reversed_type_impl& t) { return to_json_type(*t.underlying_type(), bv); }
    template <typename T> rjson::type operator()(const integer_type_impl<T>& t) { return rjson::type::kNumberType; }
    template <typename T> rjson::type operator()(const floating_type_impl<T>& t) {
        if (bv.empty()) {
            throw exceptions::invalid_request_exception("Cannot create JSON string - deserialization error");
        }
        auto v = t.deserialize(linearized(bv));
        T d = value_cast<T>(v);
        if (std::isnan(d) || std::isinf(d)) {
            return rjson::type::kNullType;
        }
        return rjson::type::kNumberType;
    }
    rjson::type operator()(const uuid_type_impl& t) { return rjson::type::kStringType; }
    rjson::type operator()(const inet_addr_type_impl& t) { return rjson::type::kStringType; }
    rjson::type operator()(const string_type_impl& t) { return rjson::type::kStringType; }
    rjson::type operator()(const bytes_type_impl& t) { return rjson::type::kStringType; }
    rjson::type operator()(const bson_type_impl& t) { return bson_to_json_type(bv); }
    rjson::type operator()(const boolean_type_impl& t) {
        const auto val = t.to_string(linearized(bv));
        return val == "true" ? rjson::type::kTrueType : rjson::type::kFalseType;
    }
    rjson::type operator()(const timestamp_date_base_class& t) { return rjson::type::kStringType; }
    rjson::type operator()(const timeuuid_type_impl& t) { return rjson::type::kStringType; }
    rjson::type operator()(const map_type_impl& t) { return rjson::type::kObjectType; }
    rjson::type operator()(const set_type_impl& t) { return rjson::type::kArrayType; }
    rjson::type operator()(const list_type_impl& t) { return rjson::type::kArrayType; }
    rjson::type operator()(const tuple_type_impl& t) { return rjson::type::kArrayType; }
    rjson::type operator()(const vector_type_impl& t) { return rjson::type::kArrayType; }
    rjson::type operator()(const user_type_impl& t) { return rjson::type::kObjectType; }
    rjson::type operator()(const simple_date_type_impl& t) { return rjson::type::kStringType; }
    rjson::type operator()(const time_type_impl& t) { return rjson::type::kStringType; }
    rjson::type operator()(const empty_type_impl& t) { return rjson::type::kNullType; }
    rjson::type operator()(const duration_type_impl& t) { return rjson::type::kStringType; }
    rjson::type operator()(const counter_type_impl& t) { return rjson::type::kNumberType; }
    rjson::type operator()(const decimal_type_impl& t) { return rjson::type::kNumberType; }
    rjson::type operator()(const varint_type_impl& t) { return rjson::type::kNumberType; }
};
}

rjson::type to_json_type(const abstract_type &t, managed_bytes_view bv) {
    return visit(t, to_json_type_visitor(bv));
}
