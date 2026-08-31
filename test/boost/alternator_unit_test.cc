/*
 * Copyright (C) 2020-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "test/lib/scylla_test_case.hh"

#include <chrono>
#include <exception>
#include <new>
#include <optional>

#include <seastar/core/deleter.hh>
#include <seastar/core/memory.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/temporary_buffer.hh>
#include <seastar/core/thread.hh>
#include <seastar/util/alloc_failure_injector.hh>
#include <seastar/util/defer.hh>
#include <seastar/util/later.hh>
#include <seastar/util/memory-data-source.hh>
#include "utils/base64.hh"
#include "utils/rjson.hh"
#include "alternator/serialization.hh"
#include "alternator/error.hh"

#include "cdc/generation.hh"
#include "alternator/executor.hh"
#include "alternator/executor_util.hh"
#include "alternator/server.hh"
#include "dht/token-sharding.hh"
#include "alternator/expressions.hh"
#include "alternator/streams.hh"
#include "schema/schema_builder.hh"
#include "types/types.hh"
#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/core/with_timeout.hh>

namespace alternator {
    const cdc::stream_id& find_parent_shard_in_previous_generation(db_clock::time_point prev_timestamp, const utils::chunked_vector<cdc::stream_id>& prev_streams, const cdc::stream_id& child);
    extern const sstring SPURIOUS_RANGE_KEY_ADDED_TO_GSI_AND_USER_DIDNT_SPECIFY_RANGE_KEY_TAG_KEY;
    extern const sstring NUMBER_OF_USER_SPECIFIED_GSI_RANGE_KEYS_TAG_KEY;
}

BOOST_AUTO_TEST_CASE(test_yieldable_json_parsing_uses_content_size) {
    // Regression test for #31298, part of #5943: the threshold applies to the
    // sum of chunk bytes, not to the number of chunks.
    using json_parser = alternator::server::json_parser;
    constexpr auto threshold = json_parser::yieldable_parsing_threshold;
    alternator::chunked_content content;
    BOOST_REQUIRE(!json_parser::should_parse_json_yieldably(content));

    content.emplace_back(threshold - 1);
    BOOST_REQUIRE(!json_parser::should_parse_json_yieldably(content));
    content.clear();

    content.emplace_back(threshold);
    BOOST_REQUIRE(json_parser::should_parse_json_yieldably(content));
    content.clear();

    content.emplace_back(threshold / 2);
    content.emplace_back(threshold / 2 - 1);
    BOOST_REQUIRE(!json_parser::should_parse_json_yieldably(content));

    content.emplace_back(1);
    BOOST_REQUIRE(json_parser::should_parse_json_yieldably(content));
}

SEASTAR_THREAD_TEST_CASE(test_yieldable_json_parsing_preserves_scheduling_group) {
    auto run = async([] {
        // #31298 makes the threaded path normal for large requests; it must keep
        // charging parsing CPU to the authenticated user's service level.
        const auto sg1 = create_scheduling_group("alternator_json_parser_test_1", 100).get();
        auto destroy_sg1 = defer([&] noexcept { destroy_scheduling_group(sg1).get(); });
        const auto sg2 = create_scheduling_group("alternator_json_parser_test_2", 100).get();
        auto destroy_sg2 = defer([&] noexcept { destroy_scheduling_group(sg2).get(); });

        alternator::server::json_parser parser;
        auto stop_parser = defer([&] noexcept { parser.stop().get(); });
        auto make_content = [] (std::optional<scheduling_group>& parsed_in) {
            std::string document = R"({"value":")";
            document.append(alternator::server::json_parser::yieldable_parsing_threshold, 'x');
            document += R"("})";
            temporary_buffer<char> buffer(document.data(), document.size());
            auto* data = buffer.get_write();
            auto size = buffer.size();
            // chunked_content_stream releases this buffer while parsing it, so
            // the deleter observes the parser thread's actual scheduling group.
            auto deleter = make_deleter(buffer.release(), [&parsed_in] () noexcept {
                parsed_in = current_scheduling_group();
            });
            alternator::chunked_content content;
            content.emplace_back(data, size, std::move(deleter));
            return content;
        };

        auto parse_in_group = [&parser, &make_content] (scheduling_group sg) {
            std::optional<scheduling_group> parsed_in;
            auto value = with_scheduling_group(sg, [&parser, content = make_content(parsed_in)] () mutable {
                return parser.parse(std::move(content));
            }).get();
            BOOST_REQUIRE(parsed_in);
            BOOST_REQUIRE(*parsed_in == sg);
            return value;
        };

        BOOST_REQUIRE(parse_in_group(current_scheduling_group()).IsObject());
        BOOST_REQUIRE(parse_in_group(sg1).IsObject());
        BOOST_REQUIRE(parse_in_group(sg2).IsObject());
    });
    // A timeout retains the owned fixture without cancelling its live parses.
    with_timeout(lowres_clock::now() + std::chrono::seconds(30), std::move(run)).get();
}

SEASTAR_THREAD_TEST_CASE(test_yieldable_json_parsing_rejects_deep_nesting) {
    auto run = async([] {
        // A deeply nested request large enough for threaded parsing must return
        // rjson::error from the nesting guard through either path, rather than
        // overflow the parser thread's stack, including under ASAN.
        constexpr size_t nested_levels = 4000;
        std::string document;
        document.reserve(nested_levels * 5 + 2);
        for (size_t i = 0; i < nested_levels; ++i) {
            document += R"({"":)";
        }
        document += "{}";
        document.append(nested_levels, '}');

        alternator::server::json_parser parser;
        auto stop_parser = defer([&] noexcept { parser.stop().get(); });
        auto make_content = [&document] {
            alternator::chunked_content content;
            content.emplace_back(document.data(), document.size());
            return content;
        };

        BOOST_REQUIRE(alternator::server::json_parser::should_parse_json_yieldably(make_content()));
        BOOST_REQUIRE_THROW(parser.parse(make_content()).get(), rjson::error);

        const auto sg = create_scheduling_group("alternator_json_nested_test", 100).get();
        auto destroy_sg = defer([&] noexcept { destroy_scheduling_group(sg).get(); });
        BOOST_REQUIRE_THROW(with_scheduling_group(sg, [&parser, content = make_content()] () mutable {
            return parser.parse(std::move(content));
        }).get(), rjson::error);
    });
    // A timeout retains the owned fixture without cancelling its live parses.
    with_timeout(lowres_clock::now() + std::chrono::seconds(30), std::move(run)).get();
}

SEASTAR_THREAD_TEST_CASE(test_yieldable_json_parsing_has_per_group_admission) {
    // Regression for #31318: a parse yielding in one service level must not
    // hold up another service level, even with more requests queued behind it.
    auto run = async([] {
        const auto worker_group = current_scheduling_group();
        const auto other_group = create_scheduling_group("alternator_json_admission_test", 100).get();
        auto destroy_group = defer([&] noexcept { destroy_scheduling_group(other_group).get(); });
        alternator::server::json_parser parser;
        auto stop_parser = defer([&] noexcept { parser.stop().get(); });

        auto make_content = [] (bool malformed = false) {
            std::string document = R"({"value":")";
            document.append(alternator::server::json_parser::yieldable_parsing_threshold, 'x');
            document += malformed ? "\"" : "\"}";
            alternator::chunked_content content;
            content.emplace_back(document.data(), document.size());
            return content;
        };
        auto parse_in_group = [&parser] (scheduling_group group, alternator::chunked_content content) {
            return with_scheduling_group(group, [&parser, content = std::move(content)] () mutable {
                return parser.parse(std::move(content));
            }).discard_result();
        };
        auto drain_future = [] (future<>& f, std::exception_ptr& error) noexcept {
            try {
                f.get();
            } catch (...) {
                error = std::current_exception();
            }
        };

        enum class failure_phase { none, before_parse, after_parse };
        // Exercise both worker paths, parse outcomes, and setup unwinding before
        // and after parsing starts. Release any held parse before draining it.
        for (auto blocked_group : {worker_group, other_group}) {
            const auto unblocked_group = blocked_group == worker_group ? other_group : worker_group;
            for (bool malformed : {false, true}) {
                for (auto phase : {failure_phase::none, failure_phase::before_parse, failure_phase::after_parse}) {
                    promise<> entered;
                    promise<> resume;
                    promise<> queued_started;
                    promise<> blocked_finished;
                    // Allocate shared completion state before starting a parse.
                    shared_promise<> independent;
                    future<> blocked = make_ready_future<>();
                    future<> queued = make_ready_future<>();
                    future<> unblocked = make_ready_future<>();
                    std::exception_ptr blocked_error;
                    std::exception_ptr queued_error;
                    std::exception_ptr unblocked_error;
                    bool independent_progress = false;
                    bool same_group_serialized = false;
                    bool setup_failed = false;
                    bool entered_parser = false;
                    bool deleted_outside_parser = false;
                    try {
                        auto drain = defer([&] noexcept {
                            drain_future(blocked, blocked_error);
                            drain_future(queued, queued_error);
                            drain_future(unblocked, unblocked_error);
                        });
                        auto release = defer([&] noexcept { resume.set_value(); });
                        // yield() schedules setup outside any Seastar thread, so
                        // the hook can distinguish setup cleanup from real parsing.
                        blocked = seastar::yield().then([&, content = make_content(malformed)] () mutable {
                            BOOST_REQUIRE(!thread::running_in_thread());
                            auto buffer = std::move(content.front());
                            content.clear();
                            auto* data = buffer.get_write();
                            auto size = buffer.size();
                            auto deleter = make_deleter(buffer.release(), [&] () noexcept {
                                if (!thread::running_in_thread()) {
                                    deleted_outside_parser = true;
                                    return;
                                }
                                entered_parser = true;
                                entered.set_value();
                                resume.get_future().get();
                            });
                            auto& injector = memory::local_failure_injector();
                            auto cancel_injection = defer([&] noexcept { injector.cancel(); });
                            if (phase == failure_phase::before_parse) {
#ifdef SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION
                                // clear() freed the chunked vector's backing store.
                                // Fail its next emplacement, with the hook still local.
                                injector.fail_after(0);
#else
                                // Builds without allocation injection model the same unwind.
                                throw std::bad_alloc();
#endif
                            }
                            content.emplace_back(data, size, std::move(deleter));
                            injector.cancel();
                            return parse_in_group(blocked_group, std::move(content));
                        }).then_wrapped([&] (future<> f) noexcept {
                            blocked_finished.set_value();
                            return f;
                        });
                        if (phase == failure_phase::before_parse) {
                            // Observe failure before the release guard runs. Otherwise
                            // that guard could hide a deleter waiting during setup.
                            with_timeout(lowres_clock::now() + std::chrono::seconds(5), blocked_finished.get_future()).get();
                        } else {
                            with_timeout(lowres_clock::now() + std::chrono::seconds(5), entered.get_future()).get();
                            if (phase == failure_phase::after_parse) {
                                // Model a later input/shared-state allocation failing.
                                throw std::bad_alloc();
                            }
                            queued = with_scheduling_group(blocked_group, [&parser, &queued_started, content = make_content()] () mutable {
                                queued_started.set_value();
                                return parser.parse(std::move(content)).discard_result();
                            });
                            with_timeout(lowres_clock::now() + std::chrono::seconds(5), queued_started.get_future()).get();
                            unblocked = parse_in_group(unblocked_group, make_content()).then_wrapped([&] (future<> f) noexcept {
                                if (f.failed()) {
                                    independent.set_exception(f.get_exception());
                                } else {
                                    independent.set_value();
                                }
                            });
                            try {
                                // A failure watchdog, not a delay used for ordering.
                                independent.get_shared_future(lowres_clock::now() + std::chrono::seconds(5)).get();
                                independent_progress = true;
                            } catch (...) {
                                // Release and drain before reporting the failed check.
                            }
                            same_group_serialized = !queued.available();
                        }
                    } catch (const std::bad_alloc&) {
                        setup_failed = true;
                    }

                    BOOST_TEST_CONTEXT("persistent worker blocked: " << (blocked_group == worker_group)
                            << ", malformed: " << malformed << ", failure phase: " << static_cast<int>(phase)) {
                        BOOST_REQUIRE_EQUAL(setup_failed, phase == failure_phase::after_parse);
                        if (phase == failure_phase::none) {
                            BOOST_REQUIRE(independent_progress);
                            BOOST_REQUIRE(same_group_serialized);
                        }
                        BOOST_REQUIRE(!queued_error);
                        BOOST_REQUIRE(!unblocked_error);
                        if (phase == failure_phase::before_parse) {
                            BOOST_REQUIRE(deleted_outside_parser);
                            BOOST_REQUIRE(!entered_parser);
                            BOOST_REQUIRE(blocked_error);
                            BOOST_REQUIRE_THROW(std::rethrow_exception(blocked_error), std::bad_alloc);
                        } else if (malformed) {
                            BOOST_REQUIRE(blocked_error);
                            BOOST_REQUIRE_THROW(std::rethrow_exception(blocked_error), rjson::error);
                        } else {
                            BOOST_REQUIRE(!blocked_error);
                        }
                    }
                }
            }
        }
    });
    // Bound setup, recovery and teardown as well as independent progress.
    // A timeout retains the async fixture until it finishes, keeping the parser
    // and scheduling group alive if a regression prevents a parse from draining.
    with_timeout(lowres_clock::now() + std::chrono::seconds(30), std::move(run)).get();
}

// Builds a schema_ptr simulating a GSI with an irrelevant to the user
// "base_range" column appended simulating materialized view's correctness
// requirement regarding base table HASH and RANGE keys.
static schema_ptr make_old_style_gsi_schema_without_user_range_key() {
    schema_builder builder(1, "test_ks", "test_gsi");
    builder.with_column("gsi_hash", utf8_type, column_kind::partition_key);
    builder.with_column("base_range", utf8_type, column_kind::clustering_key);
    return builder.build();
}

static schema_ptr make_table_schema_without_any_range_key() {
    schema_builder builder(1, "test_ks", "only_hash_table");
    builder.with_column("only_hash", utf8_type, column_kind::partition_key);
    return builder.build();
}

BOOST_AUTO_TEST_CASE(test_genuine_range_key_count_old_tag_only) {
    schema_ptr schema = make_old_style_gsi_schema_without_user_range_key();
    std::map<sstring, sstring> tags{
        {alternator::SPURIOUS_RANGE_KEY_ADDED_TO_GSI_AND_USER_DIDNT_SPECIFY_RANGE_KEY_TAG_KEY, "true"},
    };
    // Only the legacy tag is present, simulating a GSI created before the new
    // tag existed. It must be translated to "0 genuine range keys".
    BOOST_REQUIRE_EQUAL(alternator::genuine_range_key_count(*schema, &tags), 0);

    // No tags / empty tags should be translated to default 1 range key reported.
    BOOST_REQUIRE_EQUAL(alternator::genuine_range_key_count(*schema, nullptr), 1);
    std::map<sstring, sstring> no_tags;
    BOOST_REQUIRE_EQUAL(alternator::genuine_range_key_count(*schema, &no_tags), 1);
}

// Reproduces a corrupted/undecodable
// NUMBER_OF_USER_SPECIFIED_GSI_RANGE_KEYS_TAG_KEY tag value, which falls back
// to reporting all of the clustering columns as RANGE keys.
BOOST_AUTO_TEST_CASE(test_genuine_range_key_count_undecodable_tag_value) {
    schema_ptr schema = make_old_style_gsi_schema_without_user_range_key();
    const uint8_t all_clustering_columns = static_cast<uint8_t>(schema->clustering_key_size());

    std::map<sstring, sstring> non_numeric_tag{
        {alternator::NUMBER_OF_USER_SPECIFIED_GSI_RANGE_KEYS_TAG_KEY, "not_a_number"},
    };
    BOOST_REQUIRE_EQUAL(alternator::genuine_range_key_count(*schema, &non_numeric_tag), all_clustering_columns);

    // Out-of-range values (valid GSIs only ever have 0 to 4 user-specified
    // range keys) should be treated the same way as non-numeric ones.
    std::map<sstring, sstring> out_of_range_tag{
        {alternator::NUMBER_OF_USER_SPECIFIED_GSI_RANGE_KEYS_TAG_KEY, "5"},
    };
    BOOST_REQUIRE_EQUAL(alternator::genuine_range_key_count(*schema, &out_of_range_tag), all_clustering_columns);

    std::map<sstring, sstring> valid_prefix_invalid_tag{
        {alternator::NUMBER_OF_USER_SPECIFIED_GSI_RANGE_KEYS_TAG_KEY, "1junk"},
    };
    BOOST_REQUIRE_EQUAL(alternator::genuine_range_key_count(*schema, &valid_prefix_invalid_tag), all_clustering_columns);

    std::map<sstring, sstring> not_exact_to_string_tag{
        {alternator::NUMBER_OF_USER_SPECIFIED_GSI_RANGE_KEYS_TAG_KEY, " 1"},
    };
    BOOST_REQUIRE_EQUAL(alternator::genuine_range_key_count(*schema, &not_exact_to_string_tag), all_clustering_columns);
}

BOOST_AUTO_TEST_CASE(test_describe_key_schema_old_tag_only) {
    schema_ptr schema = make_old_style_gsi_schema_without_user_range_key();
    std::map<sstring, sstring> tags{
        {alternator::SPURIOUS_RANGE_KEY_ADDED_TO_GSI_AND_USER_DIDNT_SPECIFY_RANGE_KEY_TAG_KEY, "true"},
    };
    std::unordered_map<std::string, std::string> attribute_types;
    rjson::value parent = rjson::empty_object();
    alternator::describe_key_schema(parent, *schema, &attribute_types, &tags);

    const rjson::value* key_schema = rjson::find(parent, "KeySchema");
    BOOST_REQUIRE(key_schema);
    BOOST_REQUIRE(key_schema->IsArray());
    // Only the HASH key should be reported.
    BOOST_REQUIRE_EQUAL(key_schema->Size(), 1u);
    const rjson::value& hash_entry = (*key_schema)[0];
    BOOST_REQUIRE_EQUAL(rjson::to_string_view(hash_entry["AttributeName"]), "gsi_hash");
    BOOST_REQUIRE_EQUAL(rjson::to_string_view(hash_entry["KeyType"]), "HASH");

    BOOST_REQUIRE_EQUAL(attribute_types.size(), 1u);
    BOOST_REQUIRE(attribute_types.contains("gsi_hash"));
    BOOST_REQUIRE(!attribute_types.contains("base_range"));
}

BOOST_AUTO_TEST_CASE(test_describe_key_schema_without_old_tag) {
    schema_ptr schema = make_old_style_gsi_schema_without_user_range_key();
    std::unordered_map<std::string, std::string> attribute_types;
    rjson::value parent = rjson::empty_object();
    alternator::describe_key_schema(parent, *schema, &attribute_types, nullptr);

    const rjson::value* key_schema = rjson::find(parent, "KeySchema");
    BOOST_REQUIRE(key_schema);
    BOOST_REQUIRE(key_schema->IsArray());
    // Both HASH and RANGE keys should be reported (preserved default behavior).
    BOOST_REQUIRE_EQUAL(key_schema->Size(), 2u);
    const rjson::value& hash_entry = (*key_schema)[0];
    BOOST_REQUIRE_EQUAL(rjson::to_string_view(hash_entry["AttributeName"]), "gsi_hash");
    BOOST_REQUIRE_EQUAL(rjson::to_string_view(hash_entry["KeyType"]), "HASH");
    const rjson::value& range_entry = (*key_schema)[1];
    BOOST_REQUIRE_EQUAL(rjson::to_string_view(range_entry["AttributeName"]), "base_range");
    BOOST_REQUIRE_EQUAL(rjson::to_string_view(range_entry["KeyType"]), "RANGE");

    BOOST_REQUIRE_EQUAL(attribute_types.size(), 2u);
    BOOST_REQUIRE(attribute_types.contains("gsi_hash"));
    BOOST_REQUIRE(attribute_types.contains("base_range"));
}

BOOST_AUTO_TEST_CASE(test_only_hash_table_without_tag) {
    schema_ptr schema = make_table_schema_without_any_range_key();

    BOOST_REQUIRE_EQUAL(0, alternator::genuine_range_key_count(*schema, nullptr));
}

BOOST_AUTO_TEST_CASE(test_extract_table_name_from_arn_simple_new_format) {
    std::string_view arn = "arn:aws:dynamodb:us-east-1:797456418907:table/ks_space@dynamodb_streams_verification_table_rc/stream/2025-12-18T17:38:48.952";

    auto parts = alternator::parse_arn(arn, "StreamArn", "stream", "/stream/");
    BOOST_REQUIRE_EQUAL(parts.table_name, "dynamodb_streams_verification_table_rc");
    BOOST_REQUIRE_EQUAL(parts.keyspace_name, "ks_space");
    BOOST_REQUIRE_EQUAL(parts.postfix, "/stream/2025-12-18T17:38:48.952");
}

BOOST_AUTO_TEST_CASE(test_extract_table_name_from_arn_simple_old_format) {
    std::string_view arn = "arn:scylla:service:region:account-id:table/resource";

    auto parts = alternator::parse_arn(arn, "ResourceArn", "table", "");
    BOOST_REQUIRE_EQUAL(parts.table_name, "resource");
    BOOST_REQUIRE_EQUAL(parts.keyspace_name, "region");
    BOOST_REQUIRE_EQUAL(parts.postfix, "");
}

BOOST_AUTO_TEST_CASE(test_extract_table_name_from_arn_no_table) {
    std::string_view arn = "arn:aws:dynamodb:us-east-1:797456418907:foo/dynamodb_streams_verification_table_rc/stream/2025-12-18T17:38:48.952";

    BOOST_REQUIRE_THROW(alternator::parse_arn(arn, "", "", ""), alternator::api_error);
}

BOOST_AUTO_TEST_CASE(test_extract_table_name_from_arn_no_keyspace) {
    std::string_view arn = "arn:aws:dynamodb:us-east-1:797456418907:table/dynamodb_streams_verification_table_rc";

    BOOST_REQUIRE_THROW(alternator::parse_arn(arn, "", "", ""), alternator::api_error);
}

BOOST_AUTO_TEST_CASE(test_extract_table_name_from_arn_wrong_postfix) {
    std::string_view arn = "arn:aws:dynamodb:us-east-1:797456418907:table/dynamodb_streams_verification_table_rc/stream/2025-12-18T17:38:48.952";

    BOOST_REQUIRE_THROW(alternator::parse_arn(arn, "", "", "/cakes"), alternator::api_error);
}

BOOST_AUTO_TEST_CASE(test_extract_table_name_from_arn_not_enough_colons_1) {
    std::string_view arn = "arn:aws:dynamodb:us-east-1:797456418907";

    BOOST_REQUIRE_THROW(alternator::parse_arn(arn, "", "", ""), alternator::api_error);
}

BOOST_AUTO_TEST_CASE(test_extract_table_name_from_arn_not_enough_colons_2) {
    std::string_view arn = "arn";

    BOOST_REQUIRE_THROW(alternator::parse_arn(arn, "", "", ""), alternator::api_error);
}

BOOST_AUTO_TEST_CASE(test_extract_table_name_from_arn_empty) {
    std::string_view arn = "";

    BOOST_REQUIRE_THROW(alternator::parse_arn(arn, "", "", ""), alternator::api_error);
}

static std::map<std::string, std::string> strings {
    {"", ""},
    {"a", "YQ=="},
    {"ab", "YWI="},
    {"abc", "YWJj"},
    {"abcd", "YWJjZA=="},
    {"abcde", "YWJjZGU="},
    {"abcdef", "YWJjZGVm"},
    {"abcdefg", "YWJjZGVmZw=="},
    {"abcdefgh", "YWJjZGVmZ2g="},
};

BOOST_AUTO_TEST_CASE(test_base64_encode_decode) {
    for (auto& [str, encoded] : strings) {
        BOOST_REQUIRE_EQUAL(base64_encode(to_bytes_view(str)), encoded);
        auto decoded = base64_decode(encoded);
        BOOST_REQUIRE_EQUAL(to_bytes_view(str), bytes_view(decoded));
    }
}

BOOST_AUTO_TEST_CASE(test_base64_decoded_len) {
    for (auto& [str, encoded] : strings) {
        BOOST_REQUIRE_EQUAL(str.size(), base64_decoded_len(encoded));
    }
}

BOOST_AUTO_TEST_CASE(test_base64_begins_with) {
    for (auto& [str, encoded] : strings) {
        for (size_t i = 0; i < str.size(); ++i) {
            std::string prefix(str.c_str(), i);
            std::string encoded_prefix = base64_encode(to_bytes_view(prefix));
            BOOST_REQUIRE(base64_begins_with(encoded, encoded_prefix));
        }
    }
    std::string str1 = "ABCDEFGHIJKL123456";
    std::string str2 = "ABCDEFGHIJKL1234567";
    std::string str3 = "ABCDEFGHIJKL12345678";
    std::string encoded_str1 = base64_encode(to_bytes_view(str1));
    std::string encoded_str2 = base64_encode(to_bytes_view(str2));
    std::string encoded_str3 = base64_encode(to_bytes_view(str3));
    std::vector<std::string> non_prefixes = {
        "B", "AC", "ABD", "ACD", "ABCE", "ABCEG", "ABCDEFGHIJKLM", "ABCDEFGHIJKL123456789"
    };
    for (auto& non_prefix : non_prefixes) {
        std::string encoded_non_prefix = base64_encode(to_bytes_view(non_prefix));
        BOOST_REQUIRE(!base64_begins_with(encoded_str1, encoded_non_prefix));
        BOOST_REQUIRE(!base64_begins_with(encoded_str2, encoded_non_prefix));
        BOOST_REQUIRE(!base64_begins_with(encoded_str3, encoded_non_prefix));
    }
}

BOOST_AUTO_TEST_CASE(test_allocator_fail_gracefully) {
    // Allocation size is set to a ridiculously high value to ensure
    // that it will immediately fail - trying to lazily allocate just
    // a little more than total memory may still succeed.
    static size_t too_large_alloc_size = memory::stats().total_memory() * 1024 * 1024;
    rjson::allocator allocator;
    // Impossible allocation should throw
    BOOST_REQUIRE_THROW(allocator.Malloc(too_large_alloc_size), rjson::error);
    // So should impossible reallocation
    void* memory = allocator.Malloc(1);
    auto release = defer([memory] noexcept { rjson::allocator::Free(memory); });
    BOOST_REQUIRE_THROW(allocator.Realloc(memory, 1, too_large_alloc_size), rjson::error);
    // Internal rapidjson stack should also throw
    // and also be destroyed gracefully later
    rapidjson::internal::Stack stack(&allocator, 0);
    BOOST_REQUIRE_THROW(stack.Push<char>(too_large_alloc_size), rjson::error);
}

// Split a string into one-byte buffers, in a chunked_content or in a
// std::vector of buffers.
template <typename Chunks>
static Chunks split_into_one_byte_buffers(std::string_view s) {
    Chunks chunks;
    for (char c : s) {
        chunks.emplace_back(&c, 1);
    }
    return chunks;
}

// Test that rjson::parse() and rjson::parse_yieldable() of the content split
// into one-byte buffers give the same value as parsing the whole string.
SEASTAR_THREAD_TEST_CASE(test_rjson_parse_chunked_content) {
    // The second document has more one-byte buffers than one chunk of a
    // chunked_vector holds, so the parser crosses a chunk boundary.
    std::string long_array = "[0";
    for (int i = 1; i < 5000; ++i) {
        long_array += fmt::format(",{}", i);
    }
    long_array += "]";
    for (std::string_view json : {std::string_view(R"({"a": [1, 2.5, "xyz"], "b": {"c": null, "d": true}})"), std::string_view(long_array)}) {
        const sstring expected = rjson::print(rjson::parse(json));
        BOOST_REQUIRE_EQUAL(rjson::print(rjson::parse(split_into_one_byte_buffers<rjson::chunked_content>(json))), expected);
        BOOST_REQUIRE_EQUAL(rjson::print(rjson::parse_yieldable(split_into_one_byte_buffers<rjson::chunked_content>(json))), expected);
    }
    // Check that an empty content is a parse error, not a crash.
    BOOST_REQUIRE_THROW(rjson::parse(rjson::chunked_content()), rjson::error);
    BOOST_REQUIRE_THROW(rjson::parse_yieldable(rjson::chunked_content()), rjson::error);
}

// Test that rjson::read_entire_stream() reads all of a stream's buffers,
// and that rjson::parse() of the result gives the original document.
SEASTAR_THREAD_TEST_CASE(test_rjson_read_entire_stream) {
    std::string_view json = R"({"a": [1, 2.5, "xyz"], "b": {"c": null, "d": true}})";
    auto in = util::as_input_stream(split_into_one_byte_buffers<std::vector<temporary_buffer<char>>>(json));
    rjson::chunked_content content = rjson::read_entire_stream(in).get();
    // Check that each one-byte buffer of the stream was read.
    BOOST_REQUIRE_EQUAL(content.size(), json.size());
    BOOST_REQUIRE_EQUAL(rjson::print(rjson::parse(std::move(content))), rjson::print(rjson::parse(json)));
    // Check that an empty stream gives an empty content.
    auto empty_in = util::as_input_stream(std::vector<temporary_buffer<char>>());
    BOOST_REQUIRE(rjson::read_entire_stream(empty_in).get().empty());
}

// Test that a chunked_content of many small buffers, such as a 16 MB request
// body which arrives in 1 KB pieces, does not need a large contiguous
// allocation for its list of buffers. Reproduces SCYLLADB-7103.
SEASTAR_THREAD_TEST_CASE(test_chunked_content_many_buffers_no_large_allocation) {
    // Allocations of up to 128 KB (e.g., a chunked_vector chunk) are fine.
    constexpr size_t large_allocation_threshold = 128 * 1024 + 1;
    rjson::chunked_content content;
    [[maybe_unused]] const auto stats_before = memory::stats();
    {
        const memory::scoped_large_allocation_warning_threshold _{large_allocation_threshold};
        for (size_t i = 0; i < 16 * 1024; ++i) {
            content.emplace_back(1);
        }
    }
    [[maybe_unused]] const auto stats_after = memory::stats();
    BOOST_REQUIRE_EQUAL(content.size(), 16 * 1024);
#ifndef SEASTAR_DEFAULT_ALLOCATOR // large allocations are counted only by the seastar allocator
    BOOST_REQUIRE_EQUAL(stats_after.large_allocations(), stats_before.large_allocations());
#endif
}

// Test the alternator::internal::magnitude_and_precision() function which we
// use to used to check if a number exceeds DynamoDB's limits on magnitude and
// precision (for issue #6794). This just tests the internal implementation -
// we also have end-to-end tests trying to insert various numbers with bad
// magnitude and precision to the database in test/alternator/test_number.py.
BOOST_AUTO_TEST_CASE(test_magnitude_and_precision) {
    struct expected {
        const char* number;
        int magnitude;
        int precision;
    };
    std::vector<expected> tests = {
        // number     magnitude, precision
        {"0",         0, 0},
        {"0e10",      0, 0},
        {"0e-10",     0, 0},
        {"0e+10",     0, 0},
        {"0.0",       0, 0},
        {"0.00e10",   0, 0},
        {"1",         0, 1},
        {"12.",       1, 2},
        {"1.1",       0, 2},
        {"12.3",      1, 3},
        {"12.300",    1, 3},
        {"0.3",       -1, 1},
        {".3",        -1, 1},
        {"3e-1",      -1, 1},
        {"0.00012",   -4, 2},
        {"1.2e-4",    -4, 2},
        {"1.2E-4",    -4, 2},
        {"12.345e50", 51, 5},
        {"12.345e-50",-49, 5},
        {"123000000", 8, 3},
        {"123000000.000e+5", 13, 3},
        {"10.01",     1, 4},
        {"1.001e1",   1, 4},
        {"1e5",       5, 1},
        {"1e+5",      5, 1},
        {"1e-5",      -5, 1},
        {"123e-7",    -5, 3},
        // These are important edge cases: DynamoDB considers 1e126 to be
        // overflowing but 9.9999e125 is considered to have magnitude 125
        // and ok. Conversely, 1e-131 is underflowing and 0.9e-130 is too.
        {"9.99999e125", 125, 6},
        {"0.99999e-130", -131, 5},
        {"0.9e-130", -131, 1},
        // Although 1e1000 is not allowed, 0e0000 is allowed - it's just 0.
        {"0e1000",    0, 0},
    };
    // prefixes that should do nothing to a number
    std::vector<std::string> prefixes = {
        "",
        "0",
        "+",
        "-",
        "+0000",
        "-0000"
    };
    for (expected test : tests) {
        for (std::string prefix : prefixes) {
            std::string number = prefix + test.number;
            auto res = alternator::internal::get_magnitude_and_precision(number);
            BOOST_CHECK_MESSAGE(res.magnitude == test.magnitude,
                seastar::format("{}: expected magnitude {}, got {}", number, test.magnitude, res.magnitude));
            BOOST_CHECK_MESSAGE(res.precision == test.precision,
                seastar::format("{}: expected precision {}, got {}", number, test.precision, res.precision));
        }
    }
    // Huge exponents like 1e1000000 are not guaranteed to return that
    // specific number as magnitude, but is guaranteed to return some
    // other high magnitude that the caller can complain is excessive.
    auto res = alternator::internal::get_magnitude_and_precision("1e1000000");
    BOOST_CHECK(res.magnitude > 1000);
    res = alternator::internal::get_magnitude_and_precision("1e-1000000");
    BOOST_CHECK(res.magnitude < -1000);
    // Even if an exponent so huge that it doesn't even fit in a 32-bit
    // integer, we shouldn't fail to recognize its excessive magnitude:
    res = alternator::internal::get_magnitude_and_precision("1e1000000000000");
    BOOST_CHECK(res.magnitude > 1000);
    res = alternator::internal::get_magnitude_and_precision("1e-1000000000000");
    BOOST_CHECK(res.magnitude < -1000);
}

// parsed expression cache tests:

// ANTLR3 leaks memory when it tries to recover from missing token.
// - it creates a "fake" token, if it allows to continue parsing.
// Leak was reported by ASAN, when running this test in debug mode - 
// the test passed but the leak is discovered when the test file exits.
// Reproduces #25878
BOOST_AUTO_TEST_CASE(missing_tokens_memory_leak) {
    BOOST_REQUIRE_THROW(alternator::parse_update_expression("SET a :v"), alternator::expressions_syntax_error); // missing '='
    BOOST_REQUIRE_THROW(alternator::parse_update_expression("DELETE a v"), alternator::expressions_syntax_error); // missing ':'
    BOOST_REQUIRE_THROW(alternator::parse_update_expression("ADD a v"), alternator::expressions_syntax_error); // missing ':'
    
    BOOST_REQUIRE_THROW(alternator::parse_condition_expression("size(a < 5", "Test"), alternator::expressions_syntax_error); // missing ')'
    BOOST_REQUIRE_THROW(alternator::parse_condition_expression("a IN :x)", "Test"), alternator::expressions_syntax_error); // missing '('
    BOOST_REQUIRE_THROW(alternator::parse_condition_expression("a IN (:x", "Test"), alternator::expressions_syntax_error); // missing ')'
    BOOST_REQUIRE_THROW(alternator::parse_condition_expression("a BETWEEN :x AN :y", "Test"), alternator::expressions_syntax_error); // missing 'AND'
    BOOST_REQUIRE_THROW(alternator::parse_condition_expression("a BETWEEN :x :y", "Test"), alternator::expressions_syntax_error); // missing 'AND'

    BOOST_REQUIRE_THROW(alternator::parse_projection_expression("a[0.b"), alternator::expressions_syntax_error); // missing ']'
}

// Tests of inputs that cause exceptions inside the expression parser.
// ANTR3 itself doesn't use exceptions, but we do in additional checks.
// Apart from correct response, which may be tested in Python tests,
// main concern here is if this can cause memory leaks
// similar to issue in the above test.
BOOST_AUTO_TEST_CASE(exception_at_expression_parsing) {
    // std::stoi throws std::out_of_range if the number is too big
    BOOST_REQUIRE_THROW(alternator::parse_projection_expression("a[99999999999999999]") , alternator::expressions_syntax_error);

    // Path depth limit exceeded should throw expressions_syntax_error
    // alternator::parsed::path::depth_limit is private, so try with some arbitrary long path:
    std::string long_path = "a";
    for (int i = 0; i < 100; ++i) {
        long_path += ".a";
    }
    BOOST_REQUIRE_THROW(alternator::parse_projection_expression(long_path), alternator::expressions_syntax_error);

    // Appending duplicate update actions throws expressions_syntax_error
    BOOST_REQUIRE_THROW(alternator::parse_update_expression("SET a = :v SET b = :w"), alternator::expressions_syntax_error);

    // Single non-function condition throws expressions_syntax_error
    BOOST_REQUIRE_THROW(alternator::parse_condition_expression("a OR b", "TEST"), alternator::expressions_syntax_error);
}

using exp_type = alternator::stats::expression_types;
static int exp_type_i(exp_type type) {
    if (static_cast<int>(type) >= exp_type::NUM_EXPRESSION_TYPES)
        BOOST_FAIL("Invalid expression type");
    return static_cast<int>(type);
}
static std::string_view str(exp_type type) {
    constexpr static std::string_view exp_type_s[exp_type::NUM_EXPRESSION_TYPES] = { "projection", "update", "condition" };
    return exp_type_s[exp_type_i(type)];
};
static uint64_t& hits_counter(alternator::stats& stats, exp_type type) {
    return stats.expression_cache.requests[exp_type_i(type)].hits;
}
static uint64_t& misses_counter(alternator::stats& stats, exp_type type) {
    return stats.expression_cache.requests[exp_type_i(type)].misses;
}
enum class expecting_exception { yes, no };
static expecting_exception hit(alternator::stats& stats, exp_type type) {
    hits_counter(stats, type)++;
    return expecting_exception::no;
}
static expecting_exception miss(alternator::stats& stats, exp_type type) {
    misses_counter(stats, type)++;
    return expecting_exception::no;
}
static expecting_exception eviction_miss(alternator::stats& stats, exp_type type) {
    stats.expression_cache.evictions++;
    return miss(stats, type);
}
static expecting_exception invalid(alternator::stats& stats, exp_type type) {
    return expecting_exception::yes;
}
struct test_cache {
    alternator::stats stats;
    alternator::stats expected_stats;
    utils::updateable_value_source<uint32_t> max_cache_entries;
    std::unique_ptr<alternator::parsed::expression_cache> cache;
    test_cache(int size) : max_cache_entries(size), cache(std::make_unique<alternator::parsed::expression_cache>(alternator::parsed::expression_cache::config{
        .max_cache_entries = utils::updateable_value<uint32_t>(max_cache_entries)
    }, stats)) {}

    std::string validate_stats(const std::string& msg) {
        for (int t = 0; t < exp_type::NUM_EXPRESSION_TYPES; t++) {
            exp_type type = static_cast<exp_type>(t);
            if(hits_counter(stats, type) != hits_counter(expected_stats, type)) {
                return format("{}: expected {} {} hits, got {}", msg, hits_counter(expected_stats, type), str(type), hits_counter(stats, type));
            }
            if(misses_counter(stats, type) != misses_counter(expected_stats, type)) {
                return format("{}: expected {} {} misses, got {}", msg, misses_counter(expected_stats, type), str(type), misses_counter(stats, type));
            }
        }
        if(stats.expression_cache.evictions != expected_stats.expression_cache.evictions) {
            return format("{}: expected {} evictions, got {}", msg, expected_stats.expression_cache.evictions, stats.expression_cache.evictions);
        }
        return std::string();
    }
    void check_stats(const std::string& msg) {
        std::string v = validate_stats(msg);
        BOOST_REQUIRE_MESSAGE(v.empty(), v);
    }
    seastar::future<> wait_check_stats(const std::string& msg) {
        for (int attempt = 0; attempt < 100; attempt++) {
            std::string v = validate_stats(msg);
            if (v.empty()) {
                co_return;
            }
            co_await seastar::sleep(std::chrono::milliseconds(10));
        }
        check_stats(msg); // Final check after all attempts
    }
    void try_parse(const std::string& expr, exp_type type, expecting_exception (*expected_cache_behavior)(alternator::stats&, exp_type)) {
        try {
            switch (type) {
            case exp_type::PROJECTION_EXPRESSION:
                (void)(cache->parse_projection_expression(expr));
                break;
            case exp_type::UPDATE_EXPRESSION:
                (void)(cache->parse_update_expression(expr));
                break;
            case exp_type::CONDITION_EXPRESSION:
                (void)(cache->parse_condition_expression(expr, "Test"));
                break;
            default:
                BOOST_FAIL("Invalid expression type");
            }
            if (expected_cache_behavior(expected_stats, type) == expecting_exception::yes) {
                BOOST_FAIL(format("Expected exception for {} expression: {}, but none was thrown.", str(type), expr));
            }
        } catch (const alternator::expressions_syntax_error& ex) {
            if (expected_cache_behavior(expected_stats, type) == expecting_exception::no) {
                BOOST_FAIL(format("Unexpected syntax exception for {} expression: {}, {}", str(type), expr, ex.what()));
            }
        } catch (const std::exception& ex) {
            BOOST_FAIL(format("Unexpected exception for {} expression: {}, {}", str(type), expr, ex.what()));
        }
        check_stats(format("after parsing {} expression: {}", str(type), expr));
    }
};

// Basic cache functionality test: hits, misses, evictions.
SEASTAR_TEST_CASE(test_parsed_expression_cache) {
    test_cache cache(3);

    // New entries
    cache.try_parse("a", exp_type::PROJECTION_EXPRESSION, miss);
    cache.try_parse("a", exp_type::PROJECTION_EXPRESSION, hit);
    cache.try_parse("SET a=:v", exp_type::UPDATE_EXPRESSION, miss);
    cache.try_parse("SET a=:v", exp_type::UPDATE_EXPRESSION, hit);
    cache.try_parse("a=:v", exp_type::CONDITION_EXPRESSION, miss);
    cache.try_parse("a=:v", exp_type::CONDITION_EXPRESSION, hit);

    // Cache full - evicting old entrires
    cache.try_parse("b", exp_type::PROJECTION_EXPRESSION, eviction_miss);
    cache.try_parse("b", exp_type::PROJECTION_EXPRESSION, hit);
    cache.try_parse("SET b=:v", exp_type::UPDATE_EXPRESSION, eviction_miss);
    cache.try_parse("SET b=:v", exp_type::UPDATE_EXPRESSION, hit);
    cache.try_parse("b=:v", exp_type::CONDITION_EXPRESSION, eviction_miss);
    cache.try_parse("b=:v", exp_type::CONDITION_EXPRESSION, hit);

    // Keys existing in cache, but invalid (for a given type) - raise exception
    cache.try_parse("b", exp_type::UPDATE_EXPRESSION, invalid);
    cache.try_parse("b", exp_type::CONDITION_EXPRESSION, invalid);
    cache.try_parse("SET b=:v", exp_type::PROJECTION_EXPRESSION, invalid);
    cache.try_parse("SET b=:v", exp_type::CONDITION_EXPRESSION, invalid);
    cache.try_parse("b=:v", exp_type::PROJECTION_EXPRESSION, invalid);
    cache.try_parse("b=:v", exp_type::UPDATE_EXPRESSION, invalid);

    // Invalid expressions should not affect cache state
    cache.try_parse("b", exp_type::PROJECTION_EXPRESSION, hit);
    cache.try_parse("SET b=:v", exp_type::UPDATE_EXPRESSION, hit);
    cache.try_parse("b=:v", exp_type::CONDITION_EXPRESSION, hit);

    co_return;
}

// Test that same strings can't be parsed to different expression types.
SEASTAR_TEST_CASE(test_parsed_expression_cache_invalid_requests) {
    test_cache cache(2000);

    auto inv_expr = {"", " ", "SET", "set", ":v", "1"};
    for (auto expr : inv_expr) {
        cache.try_parse(expr, exp_type::PROJECTION_EXPRESSION, invalid);
        cache.try_parse(expr, exp_type::UPDATE_EXPRESSION, invalid);
        cache.try_parse(expr, exp_type::CONDITION_EXPRESSION, invalid);
    }
    auto projection = {"a", "a, b", "a.b", "a.#b", "#a[1]", "a[1].b"};
    for (auto expr : projection) {
        cache.try_parse(expr, exp_type::UPDATE_EXPRESSION, invalid);
        cache.try_parse(expr, exp_type::CONDITION_EXPRESSION, invalid);
        cache.try_parse(expr, exp_type::PROJECTION_EXPRESSION, miss);
    }
    auto condition = {"a=:v", "size(a)", "a IN (:v)", "a > :v", "a = :v AND b = :w", "a = :v OR b = :w", "NOT a = :v", "(a = :v)"};
    for (auto expr : condition) {
        cache.try_parse(expr, exp_type::PROJECTION_EXPRESSION, invalid);
        cache.try_parse(expr, exp_type::UPDATE_EXPRESSION, invalid);
        cache.try_parse(expr, exp_type::CONDITION_EXPRESSION, miss);
    }
    auto update = {"SET a=:v", "SET a=:v, b = :1", "ADD a[1] :v", "REMOVE a[1]", "DELETE a :v", "DELETE a :v, b :w REMOVE c", "SET a=:v REMOVE b ADD c :w"};
    for (auto expr : update) {
        cache.try_parse(expr, exp_type::PROJECTION_EXPRESSION, invalid);
        cache.try_parse(expr, exp_type::CONDITION_EXPRESSION, invalid);
        cache.try_parse(expr, exp_type::UPDATE_EXPRESSION, miss);
    }
    co_return;
}

// Test resizing the cache at runtime.
SEASTAR_TEST_CASE(test_parsed_expression_cache_resize) {
    test_cache cache(3);

    cache.try_parse("a", exp_type::PROJECTION_EXPRESSION, miss);
    cache.try_parse("b", exp_type::PROJECTION_EXPRESSION, miss);
    cache.try_parse("c", exp_type::PROJECTION_EXPRESSION, miss);
    cache.try_parse("d", exp_type::PROJECTION_EXPRESSION, eviction_miss);

    cache.max_cache_entries.set(4);
    cache.try_parse("e", exp_type::PROJECTION_EXPRESSION, miss);

    cache.max_cache_entries.set(2);
    cache.expected_stats.expression_cache.evictions += 2;
    cache.check_stats("after resizing cache to 2 entries");

    cache.max_cache_entries.set(0);
    cache.expected_stats.expression_cache.evictions += 2;
    cache.check_stats("after disabling cache");

    // for resizes down with more then 3000 evictions the change may be asynchronous
    size_t large_size = 30000;
    size_t first_reduce = 75*large_size/100;
    cache.max_cache_entries.set(large_size);
    for (size_t i = 0; i < large_size; i++) {
        cache.try_parse(seastar::format("expr{}", i), exp_type::PROJECTION_EXPRESSION, miss);
        co_await coroutine::maybe_yield();
    }
    cache.max_cache_entries.set(first_reduce);
    cache.expected_stats.expression_cache.evictions += (large_size - first_reduce);
    co_await cache.wait_check_stats("async, after resizing cache");
    for (size_t i = 0; i < first_reduce; i++) {
        cache.try_parse(seastar::format("expr{}", i), exp_type::PROJECTION_EXPRESSION, eviction_miss);
        co_await coroutine::maybe_yield();
    }
    cache.max_cache_entries.set(0);
    cache.expected_stats.expression_cache.evictions += first_reduce;
    co_await cache.wait_check_stats("async, after disabling cache");

    cache.max_cache_entries.set(large_size);
    for (size_t i = 0; i < large_size; i++) {
        cache.try_parse(seastar::format("expr{}", i), exp_type::PROJECTION_EXPRESSION, miss);
        co_await coroutine::maybe_yield();
    }
    cache.max_cache_entries.set(1000);
    co_await cache.cache->stop();
    cache.cache.reset();

    co_return;
}

static cdc::stream_id generate_stream_id_from_int(std::int64_t val)
{
    auto token = dht::token::from_int64(val);
    return cdc::stream_id{ token, 1 };
}

static utils::chunked_vector<cdc::stream_id> generate_streams_generation(std::initializer_list<std::int64_t> vals)
{
    utils::chunked_vector<cdc::stream_id> gen;
    for (auto val : vals) {
        gen.push_back(generate_stream_id_from_int(val));
    }
    return gen;
}

BOOST_AUTO_TEST_CASE(find_parent_shard_in_previous_generation) {

    auto gen = generate_streams_generation({ -10, 10 });

    BOOST_CHECK(alternator::find_parent_shard_in_previous_generation({}, gen, generate_stream_id_from_int(-20)) == gen[0]);
    BOOST_CHECK(alternator::find_parent_shard_in_previous_generation({}, gen, generate_stream_id_from_int(-10)) == gen[0]);
    BOOST_CHECK(alternator::find_parent_shard_in_previous_generation({}, gen, generate_stream_id_from_int(0)) == gen[1]);
    BOOST_CHECK(alternator::find_parent_shard_in_previous_generation({}, gen, generate_stream_id_from_int(10)) == gen[1]);
    BOOST_CHECK(alternator::find_parent_shard_in_previous_generation({}, gen, generate_stream_id_from_int(20)) == gen[0]);
}

BOOST_AUTO_TEST_CASE(find_parent_shard_in_previous_generation_one_value) {
    auto gen = generate_streams_generation({ -10 });

    BOOST_CHECK(alternator::find_parent_shard_in_previous_generation({}, gen, generate_stream_id_from_int(-20)) == gen[0]);
    BOOST_CHECK(alternator::find_parent_shard_in_previous_generation({}, gen, generate_stream_id_from_int(-10)) == gen[0]);
    BOOST_CHECK(alternator::find_parent_shard_in_previous_generation({}, gen, generate_stream_id_from_int(0)) == gen[0]);
}

namespace {
    auto sid(std::int64_t token) {
        return cdc::stream_id{ dht::token{ token }, 0 };
    }
    auto stream_ids(std::initializer_list<cdc::stream_id> ids) {
        utils::chunked_vector<cdc::stream_id> result;
        result.reserve(ids.size());
        for (const auto& id : ids) {
            result.push_back(id);
        }
        return result;
    }
    auto sids(std::initializer_list<std::int64_t> tokens) {
        utils::chunked_vector<cdc::stream_id> result;
        for (auto t : tokens) {
            result.push_back(sid(t));
        }
        return result;
    }
    utils::chunked_vector<cdc::stream_id> to_sids(alternator::stream_id_range range) {
        utils::chunked_vector<cdc::stream_id> result;
        range.prepare_for_iterating();
        for (auto &sid : range) {
            result.push_back(sid);
        }
        return result;
    }
    utils::chunked_vector<cdc::stream_id> vec(const utils::chunked_vector<cdc::stream_id> &vec, int start = 0, int end = 0x7fffffff, int start2 = 0, int end2 = 0) {
        auto update_start_end = [&](int &start, int &end) {
            if (start < 0) start += (int)vec.size();
            if (end < 0) end += (int)vec.size();
            if (start < 0) start = 0;
            if (start > (int)vec.size()) start = (int)vec.size();
            if (end < 0) end = 0;
            if (end > (int)vec.size()) end = (int)vec.size();
        };
        update_start_end(start, end);
        update_start_end(start2, end2);
        utils::chunked_vector<cdc::stream_id> result;
        while(start < end) {
            result.push_back(vec[start++]);
        }
        while(start2 < end2) {
            result.push_back(vec[start2++]);
        }
        return result;
    }
    utils::chunked_vector<cdc::stream_id> sorted_vec(utils::chunked_vector<cdc::stream_id> v, int start = 0, int end = 0x7fffffff, int start2 = 0, int end2 = 0) {
        std::sort(v.begin(), v.end(), [](const cdc::stream_id &a, const cdc::stream_id &b) {
            return a.token() < b.token();
        });
        auto v2 = vec(v, start, end, start2, end2);
        std::sort(v2.begin(), v2.end(), [](const cdc::stream_id &a, const cdc::stream_id &b) {
            return compare_unsigned(a.to_bytes(), b.to_bytes()) < 0;
        });
        return v2;
    }
}

namespace cdc {
    // must be in cdc namespace so ADL could work and BOOST could find it
    std::ostream & operator <<(std::ostream &os, const std::vector<stream_id> &vec) {
        os << "[";
        bool first = true;
        for (auto &sid : vec) {
            if (!first) {
                os << ", ";
            }
            first = false;
            os << sid.token();
        }
        os << "]";
        return os;
    }
}
namespace utils {
    std::ostream & operator <<(std::ostream &os, const utils::chunked_vector<cdc::stream_id> &vec) {
        os << "[";
        bool first = true;
        for (auto &sid : vec) {
            if (!first) {
                os << ", ";
            }
            first = false;
            os << sid.token();
        }
        os << "]";
        return os;
    }
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_tablets_simple) {
    auto parent_streams = sids({ -50, 50, std::numeric_limits<std::int64_t>::max() });
    auto current_streams = sids({ -50, 50, std::numeric_limits<std::int64_t>::max() });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], true));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], true));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 1, 2));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[2], true));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 2, 3));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_tablets_starting_pos_1) {
    auto parent_streams = sids({ -150, 200, std::numeric_limits<std::int64_t>::max() });
    auto current_streams = sids({ -200, -150, -100, -50, 0, 50, 100, 150, 200, 250, std::numeric_limits<std::int64_t>::max() });
    auto starting_pos = current_streams[5]; // 50, we need to pick it now, because find_children_range_from_parent_token will sort and move current_streams

    // we expect to get 100, 150, 200, -100, -50
    auto expected_result = sorted_vec(current_streams, 2, 4, 6, 9);

    // we search for children of parent at token 200, which means all children that touch range (-150, 200]
    // the range will be (-150, 200], but sorted unsigned, so (0, 200] and (-150, 0) -> 0, 50, 100, 150, 200, -100, -50
    auto range = alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], true);

    // let's start from 50 - this skips 0 and 50 as starting point is exclusive
    range.set_starting_position(starting_pos);

    // we should get 100, 150, 200, -100, -50
    auto range_sids = to_sids(range);
    BOOST_REQUIRE(range_sids == expected_result);
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_tablets_starting_pos_2) {
    auto parent_streams = sids({ -150, 200, std::numeric_limits<std::int64_t>::max() });
    auto current_streams = sids({ -200, -150, -100, -50, 0, 50, 100, 150, 200, 250, std::numeric_limits<std::int64_t>::max() });
    auto starting_pos = current_streams[2]; // -100, we need to pick it now, because find_children_range_from_parent_token will sort and move current_streams

    // we expect to get -50
    auto expected_result = sorted_vec(current_streams, 3, 4);

    // we search for children of parent at token 200, which means all children that touch range (-150, 200]
    // the range will be (-150, 200], but sorted unsigned, so (0, 200] and (-150, 0) -> 0, 50, 100, 150, 200, -100, -50
    auto range = alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], true);

    // let's start from -100 - this leaves only -50 and skips everything before it
    range.set_starting_position(starting_pos);

    // we should get -50
    auto range_sids = to_sids(range);
    BOOST_REQUIRE(range_sids == expected_result);
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_tablets_merge_1) {
    auto parent_streams = sids({ 0, 50, std::numeric_limits<std::int64_t>::max() });
    auto current_streams = sids({ 0, std::numeric_limits<std::int64_t>::max() });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], true));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], true));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 1, 2));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[2], true));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 1, 2));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_tablets_merge_2) {
    auto parent_streams = sids({ 0, 50, std::numeric_limits<std::int64_t>::max() });
    auto current_streams = sids({ 50, std::numeric_limits<std::int64_t>::max() });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], true));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], true));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[2], true));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 1, 2));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_tablets_merge_into_one) {
    auto parent_streams = sids({ -100, -50, 25, 50, std::numeric_limits<std::int64_t>::max() });
    auto current_streams = sids({ std::numeric_limits<std::int64_t>::max() });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], true));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], true));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[2], true));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[3], true));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[4], true));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_tablets_split_1) {
    auto parent_streams = sids({ 0, 50, std::numeric_limits<std::int64_t>::max() });
    auto current_streams = sids({ 0, 25, 50, std::numeric_limits<std::int64_t>::max() });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], true));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], true));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 1, 3));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[2], true));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 3, 4));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_tablets_split_2) {
    auto parent_streams = sids({ 0, 50, std::numeric_limits<std::int64_t>::max() });
    auto current_streams = sids({ -25, 0, 50, std::numeric_limits<std::int64_t>::max() });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], true));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 2));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], true));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 2, 3));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[2], true));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 3, 4));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_tablets_split_3) {
    auto parent_streams = sids({ 0, 50, std::numeric_limits<std::int64_t>::max() });
    auto current_streams = sids({ 0, 50, 75, std::numeric_limits<std::int64_t>::max() });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], true));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], true));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 1, 2));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[2], true));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 2, 4));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_tablets_split_from_one) {
    auto parent_streams = sids({ std::numeric_limits<std::int64_t>::max() });
    auto current_streams = sids({ -100, -50, 50, 75, std::numeric_limits<std::int64_t>::max() });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], true));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 5));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_tablets_split_and_merge) {
    auto parent_streams = sids({ 0, 50, 100, std::numeric_limits<std::int64_t>::max() });
    auto current_streams = sids({ 25, 75, std::numeric_limits<std::int64_t>::max() });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], true));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], true));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 2));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[2], true));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 1, 3));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[3], true));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 2, 3));
}







BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_simple) {
    auto parent_streams = sids({ -50, 50 });
    auto current_streams = sids({ -50, 50 });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 1, 2));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_starting_pos_1) {
    auto parent_streams = sids({ -150, 200 });
    auto current_streams = sids({ -200, -150, -100, -50, 0, 50, 100, 150, 200, 250 });
    auto starting_pos = current_streams[5]; // 50, we need to pick it now, because find_children_range_from_parent_token will sort and move current_streams

    // we expect to get 100, 150, 200, -100, -50
    auto expected_result = sorted_vec(current_streams, 2, 4, 6, 9);

    // we search for children of parent at token 200, which means all children that touch range (-150, 200]
    // the range will be (-150, 200], but sorted unsigned, so (0, 200] and (-150, 0) -> 0, 50, 100, 150, 200, -100, -50
    auto range = alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], false);

    // let's start from 50 - this skips 0 and 50 as starting point is exclusive
    range.set_starting_position(starting_pos);

    // we should get 100, 150, 200, -100, -50
    auto range_sids = to_sids(range);
    BOOST_REQUIRE(range_sids == expected_result);
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_starting_pos_2) {
    auto parent_streams = sids({ -150, 200 });
    auto current_streams = sids({ -200, -150, -100, -50, 0, 50, 100, 150, 200, 250 });
    auto starting_pos = current_streams[2]; // -100, we need to pick it now, because find_children_range_from_parent_token will sort and move current_streams

    // we expect to get -50
    auto expected_result = sorted_vec(current_streams, 3, 4);

    // we search for children of parent at token 200, which means all children that touch range (-150, 200]
    // the range will be (-150, 200], but sorted unsigned, so (0, 200] and (-150, 0) -> 0, 50, 100, 150, 200, -100, -50
    auto range = alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], false);

    // let's start from -100 - this leaves only -50 and skips everything before it
    range.set_starting_position(starting_pos);

    // we should get -50
    auto range_sids = to_sids(range);
    BOOST_REQUIRE(range_sids == expected_result);
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_starting_pos_3_wrap_around) {
    auto parent_streams = sids({ -50, 50 });
    auto current_streams = sids({ -200, -150, -100, -50, 0, 50, 100, 150, 200, 250 });
    auto starting_pos = current_streams[1]; // -150, we need to pick it now, because find_children_range_from_parent_token will sort and move current_streams

    // we expect to get -100, -50
    auto expected_result = sorted_vec(current_streams, 2, 4);

    // we search for children of parent at token -50, which means all children that touch range (-inf, -50] and (50, +inf) - wraps around
    // sorted unsigned -> (50, +inf) (-inf, -50] -> -> 50, 100, 150, 200, 250, -200, -150, -100, -50
    auto range = alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false);

    // let's start from -150 - this leaves only -100 and -50 and skips everything before it
    range.set_starting_position(starting_pos);

    // we should get -100, -50
    auto range_sids = to_sids(range);
    BOOST_REQUIRE(range_sids == expected_result);
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_starting_pos_4_wrap_around) {
    auto parent_streams = sids({ -50, 50 });
    auto current_streams = sids({ -200, -150, -100, -50, 0, 50, 100, 150, 200, 250 });
    auto starting_pos = current_streams[6]; // 100, we need to pick it now, because find_children_range_from_parent_token will sort and move current_streams

    // we expect to get 150, 200, 250, -200, -150, -100, -50
    auto expected_result = sorted_vec(current_streams, 7, 10, 0, 4);

    // we search for children of parent at token -50, which means all children that touch range (-inf, -50] and (50, +inf) - wraps around
    // sorted unsigned -> (50, +inf) (-inf, -50] -> -> 50, 100, 150, 200, 250, -200, -150, -100, -50
    auto range = alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false);

    // let's start from 100 - this leaves only 150, 200, 250, -200, -150, -100, -50
    range.set_starting_position(starting_pos);

    // we should get 150, 200, 250, -200, -150, -100, -50
    auto range_sids = to_sids(range);

    BOOST_REQUIRE(range_sids == expected_result);
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_merge_1) {
    auto parent_streams = sids({ 0, 25, 50, 75 });
    auto current_streams = sids({ 25, 50, 75 });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[2], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 1, 2));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[3], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 2, 3));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_merge_2) {
    auto parent_streams = sids({ 0, 25, 50, 75 });
    auto current_streams = sids({ 0, 50, 75 });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 1, 2));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[2], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 1, 2));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[3], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 2, 3));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_merge_3) {
    auto parent_streams = sids({ 0, 25, 50, 75 });
    auto current_streams = sids({ 0, 25, 75 });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 1, 2));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[2], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 2, 3));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[3], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 2, 3));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_merge_4) {
    auto parent_streams = sids({ 0, 25, 50, 75 });
    auto current_streams = sids({ 0, 25, 50 });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 1, 2));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[2], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 2, 3));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[3], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_merge_into_one_1) {
    auto parent_streams = sids({ 0, 25, 50 });
    auto current_streams = sids({ -50 });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[2], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_merge_into_one_2) {
    auto parent_streams = sids({ 0, 25, 50 });
    auto current_streams = sids({ 0 });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[2], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_merge_into_one_3) {
    auto parent_streams = sids({ 0, 25, 50 });
    auto current_streams = sids({ 10 });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[2], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_merge_into_one_4) {
    auto parent_streams = sids({ 0, 25, 50 });
    auto current_streams = sids({ 25 });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[2], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_merge_into_one_5) {
    auto parent_streams = sids({ 0, 25, 50 });
    auto current_streams = sids({ 50 });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[2], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_merge_into_one_6) {
    auto parent_streams = sids({ 0, 25, 50 });
    auto current_streams = sids({ 110 });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[2], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));
}


BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_split_1) {
    auto parent_streams = sids({ 0, 50, 100 });
    auto current_streams = sids({ -25, 0, 50, 100 });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 2));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 2, 3));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[2], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 3, 4));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_split_2) {
    auto parent_streams = sids({ 0, 50, 100 });
    auto current_streams = sids({ 0, 25, 50, 100 });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 1, 3));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[2], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 3, 4));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_split_3) {
    auto parent_streams = sids({ 0, 50, 100 });
    auto current_streams = sids({ 0, 50, 75, 100 });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 1, 2));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[2], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 2, 4));
}

// Regression test for duplicate-token CHILD_SHARDS selection.
//
// Multiple current-generation stream ids can legitimately share the same token
// in CDC generation for small vnodes.  This test verifies that
// find_children_range_from_parent_token returns all such children rather than
// collapsing them to one.
//
// Setup: a static_sharder with 3 shards and ignore_msb=0 (one contiguous
// shard-pattern repetition across the ring).  We pick the tiny vnode at the
// very end of the ring — range (max-1, max] — which is so small that only
// shard 2 actually owns the single token inside it (last_token() maps to
// shard 2).  For shards 0 and 1, find_first_token_for_shard finds no token
// in the range and falls back to the vnode-end token (last_token()).  This is
// the standard CDC behaviour for shard slots without a token in a small vnode:
// their representative stream id uses the vnode end token.  The result is
// three distinct stream ids that all share the same token, which is exactly
// the scenario this regression test covers.
BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_duplicate_end_token_realistic) {

    auto prev_token = [] (dht::token t) {
        return dht::token::from_int64(dht::token::to_int64(t) - 1);
    };

    dht::static_sharder sharder(3, 0); // 3 shards, ignore_msb=0 → single shard-pattern repetition
    auto end = dht::last_token();
    auto start = prev_token(end);
    auto current_streams = stream_ids({
        cdc::stream_id(dht::find_first_token_for_shard(sharder, start, end, 0), 7),
        cdc::stream_id(dht::find_first_token_for_shard(sharder, start, end, 1), 7),
        cdc::stream_id(dht::find_first_token_for_shard(sharder, start, end, 2), 7),
    });

    BOOST_REQUIRE(current_streams.size() == 3);
    BOOST_REQUIRE_EQUAL(current_streams[0].token(), end);
    BOOST_REQUIRE_EQUAL(current_streams[1].token(), end);
    BOOST_REQUIRE_EQUAL(current_streams[2].token(), end);

    auto parent_streams = sids({ 0, std::numeric_limits<std::int64_t>::max() });

    // CHILD_SHARDS orders equal-token children by full stream id, so sort the
    // expected result the same way before comparing.
    auto expected = current_streams;
    std::sort(expected.begin(), expected.end(), [](const cdc::stream_id& a, const cdc::stream_id& b) {
        return compare_unsigned(a.to_bytes(), b.to_bytes()) < 0;
    });

    auto got = to_sids(alternator::find_children_range_from_parent_token(
            parent_streams,
            current_streams,
            parent_streams[1],
            false));

    BOOST_REQUIRE_MESSAGE(
            got == expected,
            format("The parent shard should include all {} current shard streams for this one-token vnode, but the selection returned only {} of them.",
                    expected.size(), got.size()));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_split_4) {
    auto parent_streams = sids({ 0, 50, 100 });
    auto current_streams = sids({ 0, 50, 100, 125 });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1, 3, 4));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 1, 2));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[2], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 2, 3));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_split_from_one_1) {
    auto parent_streams = sids({ -10 });
    auto current_streams = sids({ 0, 50, 75 });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 3));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_split_from_one_2) {
    auto parent_streams = sids({ 0 });
    auto current_streams = sids({ 0, 50, 75 });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 3));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_split_from_one_3) {
    auto parent_streams = sids({ 25 });
    auto current_streams = sids({ 0, 50, 75 });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 3));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_split_from_one_4) {
    auto parent_streams = sids({ 50 });
    auto current_streams = sids({ 0, 50, 75 });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 3));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_split_from_one_5) {
    auto parent_streams = sids({ 60 });
    auto current_streams = sids({ 0, 50, 75 });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 3));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_split_from_one_6) {
    auto parent_streams = sids({ 75 });
    auto current_streams = sids({ 0, 50, 75 });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 3));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_split_from_one_7) {
    auto parent_streams = sids({ 100 });
    auto current_streams = sids({ 0, 50, 75 });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 3));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_split_and_merge_1) {
    auto parent_streams = sids({ 0, 50, 100 });
    auto current_streams = sids({ 25, 75 });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 2));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[2], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 2));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_split_and_merge_2) {
    auto parent_streams = sids({ -100, -50, 25, 50, 100, 200 });
    auto current_streams = sids({ 25, 75 });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[2], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[3], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 1, 2));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[4], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 2));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[5], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_split_and_merge_3) {
    auto parent_streams = sids({ -275, -75 });
    auto current_streams = sids({ -400, -300, -200, -100, -50, -10, 0, 10, 50, 100, 200, 300, 400 });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 3, 4, 13));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 2, 5));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_split_and_merge_4) {
    auto parent_streams = sids({ 75, 275 });
    auto current_streams = sids({ -100, -50, -10, 0, 10, 50, 100, 200, 300, 400 });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 7, 8, 10));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 6, 9));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_split_and_merge_5) {
    auto parent_streams = sids({ 0, 10 });
    auto current_streams = sids({ -20, -10 });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 2));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 1));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_split_and_merge_6) {
    auto parent_streams = sids({ -20 });
    auto current_streams = sids({ -20, 0 });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 2));
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_split_and_merge_7) {
    auto parent_streams = sids({ -20, -10 });
    auto current_streams = sids({ -20, 0 });

    auto range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[0], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 0, 2));

    range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[1], false));
    BOOST_REQUIRE(vec(range) == sorted_vec(current_streams, 1, 2));
}

namespace {
    struct encapsulated_range {
        const int from, to;

        explicit operator bool () const {
            return from < to;
        }
        encapsulated_range operator & (encapsulated_range other) const {
            auto f = std::max(from, other.from);
            auto t = std::min(to, other.to);
            if (f >= t) {
                return {0, 0};
            }
            return {f, t};
        }
        // friend std::ostream &operator << (std::ostream &o, const encapsulated_range &r) {
        //     o << "[" << r.from << ", " << r.to << ")";
        //     return o;
        // }
    };
}

BOOST_AUTO_TEST_CASE(test_find_children_range_from_parent_vnodes_brute_force_all_combinations) {
    constexpr int N = 8;
    constexpr int S = -(N / 2);
    std::vector<int> parent_streams_values, current_streams_values;
    utils::chunked_vector<cdc::stream_id> parent_streams, current_streams, expected;
    size_t prepare_iteration = std::numeric_limits<size_t>::max();

    auto get_encapsulated_range = [](const std::vector<int>& v, size_t index) -> std::pair<encapsulated_range, encapsulated_range>{
        auto end = v[index];
        if (index > 0) {
            auto start = v[index - 1];
            return { encapsulated_range{start, end} , encapsulated_range{end, end} };
        }
        auto start = v.back();
        return { encapsulated_range{start, std::numeric_limits<int>::max()}, encapsulated_range{std::numeric_limits<int>::min(), end} };
    };
    auto prepare = [&](size_t iteration) {
        if (prepare_iteration != iteration) {
            parent_streams_values.clear();
            current_streams_values.clear();
            parent_streams.clear();
            current_streams.clear();
            for(auto i = 0; i < N; ++i) {
                if (iteration & (1 << i)) {
                    parent_streams_values.push_back((S + i) * 10);
                    parent_streams.push_back(sid(parent_streams_values.back()));
                }
                if (iteration & (1 << (N + i))) {
                    current_streams_values.push_back((S + i) * 10);
                    current_streams.push_back(sid(current_streams_values.back()));
                }
            }
            prepare_iteration = iteration;
        }
    };

    auto run = [&](size_t iteration, size_t parent_index) {
        prepare(iteration);
        if (current_streams.empty() || parent_streams.empty()) {
            return;
        }
        // std::cout << "running iteration " << iteration << " parent_index " << parent_index << std::endl;
        // std::cout << "parents [";
        // for(auto v : parent_streams_values) {
        //     if (v != parent_streams_values.front()) {
        //         std::cout << ", ";
        //     }
        //     std::cout << v;
        // }
        // std::cout << "]" << std::endl;
        // std::cout << "currents [";
        // for(auto v : current_streams_values) {
        //     if (v != current_streams_values.front()) {
        //         std::cout << ", ";
        //     }
        //     std::cout << v;
        // }
        //std::cout << "]" << std::endl;
        auto [ range1, range2 ] = get_encapsulated_range(parent_streams_values, parent_index);

        expected.clear();
        for(auto i = 0u; i < current_streams_values.size(); ++i) {
            auto [ range3, range4 ] = get_encapsulated_range(current_streams_values, i);

            if (range1 & range3 || range1 & range4 || range2 & range3 || range2 & range4) {
                expected.push_back(current_streams[i]);
                // std::cout << "range1 " << range1 << " range2 " << range2 << " range3 " << range3 << " range4 " << range4 << " range1 & range3 " << (range1 & range3) << " range1 & range4 " << (range1 & range4) << " range2 & range3 " << (range2 & range3) << " range2 & range4 " << (range2 & range4) << std::endl;
            }
        }
        std::sort(expected.begin(), expected.end(), [](const cdc::stream_id &a, const cdc::stream_id &b) {
            return compare_unsigned(a.to_bytes(), b.to_bytes()) < 0;
        });
        BOOST_REQUIRE(!expected.empty());

        auto old_current_streams = current_streams;
        auto old_parent_streams = parent_streams;
        utils::chunked_vector<cdc::stream_id> range;
        try {
            range = to_sids(alternator::find_children_range_from_parent_token(parent_streams, current_streams, parent_streams[parent_index], false));
        }
        catch(...) {

            BOOST_REQUIRE_MESSAGE(false,
                                "iteration " << iteration << " parent_index " << parent_index
                            );
        }
        auto produced = vec(range);

        if (produced != expected) {
            std::cout << "produced " << produced << std::endl;
            std::cout << "expected " << expected << std::endl;

            BOOST_REQUIRE_MESSAGE(produced == expected,
                                "produced " << produced << "\n" <<
                                "expected " << expected << "\n" <<
                                "iteration " << iteration << " parent_index " << parent_index
                            );
        }

        std::sort(parent_streams.begin(), parent_streams.end(), [](const cdc::stream_id &a, const cdc::stream_id &b) {
            return a.token() < b.token();
        });
        std::sort(current_streams.begin(), current_streams.end(), [](const cdc::stream_id &a, const cdc::stream_id &b) {
            return a.token() < b.token();
        });
        BOOST_REQUIRE_MESSAGE(parent_streams == old_parent_streams,
                            "parent streams modified!\n" <<
                            "produced " << parent_streams << "\n" <<
                            "expected " << old_parent_streams << "\n" <<
                            "iteration " << iteration << " parent_index " << parent_index
                        );
        BOOST_REQUIRE_MESSAGE(current_streams == old_current_streams,
                            "current streams modified!\n" <<
                            "produced " << current_streams << "\n" <<
                            "expected " << old_current_streams << "\n" <<
                            "iteration " << iteration << " parent_index " << parent_index
                        );
    };

    // run(2310, 0); // if you need to debug a specific case
    for(auto iteration = 0u; iteration < (1 << (2 * N)); ++iteration) {
        prepare(iteration);
        for(auto parent_index = 0u; parent_index < parent_streams.size(); ++parent_index) {
            run(iteration, parent_index);
        }
    }
}
