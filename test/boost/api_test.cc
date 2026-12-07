/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <seastar/core/memory.hh>

#include "api/failure_detector.hh"
#include "api/storage_service.hh"
#include "api/api-doc/storage_service.json.hh"
#include "gms/endpoint_state.hh"
#include "test/lib/log.hh"
#include "test/lib/scylla_test_case.hh"
#include "utils/memory_data_sink.hh"
#include "utils/rjson.hh"

namespace ss = httpd::storage_service_json;

// Reproduces SCYLLADB-5320: listing the snapshots (GET /storage_service/snapshots)
// must not build a contiguous array with one entry per table of the snapshot.
SEASTAR_TEST_CASE(test_get_snapshot_details_no_large_allocation) {
    constexpr size_t large_allocation_threshold = 128 * 1024;
    // The lowest number of tables for which a contiguous array of
    // response entries exceeds the threshold.
    const size_t nr_tables = large_allocation_threshold / sizeof(ss::snapshot) + 1;
    testlog.info("sizeof(ss::snapshot)={} nr_tables={}", sizeof(ss::snapshot), nr_tables);

    std::unordered_map<sstring, db::snapshot_ctl::db_snapshot_details> details;
    auto& tables = details["snap"];
    for (size_t i = 0; i < nr_tables; ++i) {
        tables.push_back({.ks = "ks", .cf = format("cf{}", i), .details = {.total = 2, .live = 1}});
    }

    memory_data_sink_buffers bufs;
    [[maybe_unused]] const auto stats_before = memory::stats();
    {
        const memory::scoped_large_allocation_warning_threshold _{large_allocation_threshold + 1};
        // Use a small stream buffer so that it doesn't count as a large allocation.
        co_await api::get_snapshot_details(std::move(details), output_stream<char>(data_sink(std::make_unique<memory_data_sink>(bufs)), 4096));
    }
    [[maybe_unused]] const auto stats_after = memory::stats();

    sstring response;
    for (const auto& buf : bufs.buffers()) {
        response.append(buf.get(), buf.size());
    }
    auto json = rjson::parse(response);
    BOOST_REQUIRE(json.IsArray());
    BOOST_REQUIRE_EQUAL(json.Size(), 1);
    BOOST_REQUIRE_EQUAL(rjson::to_string_view(json[0]["key"]), "snap");
    const auto& value = json[0]["value"];
    BOOST_REQUIRE(value.IsArray());
    BOOST_REQUIRE_EQUAL(value.Size(), nr_tables);
    BOOST_REQUIRE_EQUAL(rjson::to_string_view(value[nr_tables - 1]["cf"]), format("cf{}", nr_tables - 1));

#ifndef SEASTAR_DEFAULT_ALLOCATOR // large allocations are counted only by the seastar allocator
    BOOST_CHECK_EQUAL(stats_after.large_allocations(), stats_before.large_allocations());
#endif
}

static sstring concat_buffers(const memory_data_sink_buffers& bufs) {
    sstring response;
    for (const auto& buf : bufs.buffers()) {
        response.append(buf.get(), buf.size());
    }
    return response;
}

// Reproduces SCYLLADB-6965: showing one gossip endpoint state (GET /failure_detector/endpoints/states/{addr})
// must not copy an application state value, such as CACHE_HITRATES, into one contiguous buffer.
SEASTAR_TEST_CASE(test_write_endpoint_state_no_large_allocation) {
    constexpr size_t large_allocation_threshold = 128 * 1024;
    // CACHE_HITRATES has one entry per table. The quotes and the backslashes check that the value is escaped.
    std::string value;
    for (size_t i = 0; value.size() <= 2 * large_allocation_threshold; ++i) {
        value += fmt::format("ks.\"cf\\{}\":0.500000;", i);
    }
    testlog.info("value size={}", value.size());

    gms::endpoint_state eps(gms::heart_beat_state(gms::generation_type(3), gms::version_type(5)), gms::inet_address("127.0.0.1"));
    eps.add_application_state(gms::application_state::CACHE_HITRATES, gms::versioned_value(utils::chunked_string(value), gms::version_type(7)));
    eps.add_application_state(gms::application_state::TOKENS, gms::versioned_value(utils::chunked_string("secret"), gms::version_type(8)));
    const auto expected = fmt::format("  generation:3\n  heartbeat:5\n  CACHE_HITRATES:7:{}\n  TOKENS:8:<hidden>\n", value);

    memory_data_sink_buffers bufs;
    [[maybe_unused]] const auto stats_before = memory::stats();
    {
        const memory::scoped_large_allocation_warning_threshold _{large_allocation_threshold + 1};
        // Use a small stream buffer so that it doesn't count as a large allocation.
        co_await api::write_endpoint_state(std::move(eps), output_stream<char>(data_sink(std::make_unique<memory_data_sink>(bufs)), 4096));
    }
    [[maybe_unused]] const auto stats_after = memory::stats();

    auto json = rjson::parse(concat_buffers(bufs));
    BOOST_REQUIRE(json.IsString());
    BOOST_REQUIRE(rjson::to_string_view(json) == expected);

#ifndef SEASTAR_DEFAULT_ALLOCATOR // large allocations are counted only by the seastar allocator
    BOOST_CHECK_EQUAL(stats_after.large_allocations(), stats_before.large_allocations());
#endif
}

// An endpoint with no TOKENS application state shows that TOKENS is not present.
SEASTAR_TEST_CASE(test_write_endpoint_state_without_tokens) {
    memory_data_sink_buffers bufs;
    co_await api::write_endpoint_state(gms::endpoint_state(gms::inet_address("127.0.0.2")),
            output_stream<char>(data_sink(std::make_unique<memory_data_sink>(bufs)), 4096));

    BOOST_REQUIRE_EQUAL(concat_buffers(bufs), "\"  generation:0\\n  heartbeat:0\\n  TOKENS: not present\\n\"");
}
