/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "alternator/export_service.hh"

#include <algorithm>
#include <charconv>

#include <seastar/core/coroutine.hh>

#include "mutation/canonical_mutation.hh"
#include "service/raft/group0_state_machine.hh"
#include "service/raft/raft_group0_client.hh"
#include "utils/chunked_vector.hh"
#include "utils/log.hh"
#include "utils/UUID_gen.hh"

namespace alternator {

static logging::logger elogger("alternator-export-service");

using export_entry = db::system_keyspace::alternator_export_entry;

// The variant bits of a UUID, in its least significant half.
static constexpr uint64_t uuid_variant_bits = uint64_t(1) << 63;

static uint32_t random_bits() {
    return uint32_t(utils::make_random_uuid().get_least_significant_bits());
}

export_id make_export_id(db_clock::time_point accepted_at) {
    auto millis = std::chrono::duration_cast<std::chrono::milliseconds>(accepted_at.time_since_epoch());
    return export_id(utils::UUID_gen::get_time_UUID(millis, int64_t(uuid_variant_bits | random_bits())));
}

sstring export_id_to_string(export_id export_id) {
    auto millis = utils::UUID_gen::unix_timestamp(export_id.uuid()).count();
    return fmt::format("{:014d}-{:08x}", millis, uint32_t(export_id.uuid().get_least_significant_bits()));
}

std::optional<export_id> export_id_from_string(std::string_view export_id) {
    static constexpr size_t digit_count = 14;
    static constexpr size_t hex_digit_count = 8;
    if (export_id.size() != digit_count + 1 + hex_digit_count || export_id[digit_count] != '-') {
        return std::nullopt;
    }
    auto is_digit = [] (char c) { return c >= '0' && c <= '9'; };
    auto is_hex_digit = [] (char c) { return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'); };
    auto millis_part = export_id.substr(0, digit_count);
    auto random_part = export_id.substr(digit_count + 1);
    if (!std::ranges::all_of(millis_part, is_digit) || !std::ranges::all_of(random_part, is_hex_digit)) {
        return std::nullopt;
    }
    int64_t millis = 0;
    uint32_t random = 0;
    std::from_chars(millis_part.data(), millis_part.data() + millis_part.size(), millis);
    std::from_chars(random_part.data(), random_part.data() + random_part.size(), random, 16);
    if (!utils::UUID_gen::is_valid_unix_timestamp(std::chrono::milliseconds(millis))) {
        return std::nullopt;
    }
    return alternator::export_id(utils::UUID_gen::get_time_UUID(std::chrono::milliseconds(millis), int64_t(uuid_variant_bits | random)));
}

// How long a ClientToken refers to its export after the request, as in DynamoDB.
static constexpr auto client_token_retention = std::chrono::hours(8);

// Runs `make_mutations` under a group0 guard, and applies the mutations that it returns as one group0
// command. Under the guard, the local group0 state is up to date, so the check of the state and the
// change are atomic. Retries on a concurrent change of group0. Returns false if `make_mutations`
// returned nothing, and applies nothing then. Runs on shard 0.
template <typename Func>
static future<bool> group0_update(service::raft_group0_client& client, abort_source& as, std::string_view description, Func make_mutations) {
    while (true) {
        auto guard = co_await client.start_operation(as, service::raft_timeout{});
        std::optional<utils::chunked_vector<canonical_mutation>> mutations = co_await make_mutations(guard.write_timestamp());
        if (!mutations) {
            co_return false;
        }
        auto cmd = client.prepare_command(service::write_mutations{std::move(*mutations)}, guard, description);
        try {
            co_await client.add_entry(std::move(cmd), std::move(guard), as);
            co_return true;
        } catch (const service::group0_concurrent_modification&) {
            elogger.debug("{}: concurrent modification of group0, retrying", description);
        }
    }
}

export_service::export_service(sharded<db::system_keyspace>& sys_ks, service::raft_group0_client& group0_client)
    : _sys_ks(sys_ks)
    , _group0_client(group0_client)
{}

future<> export_service::stop() {
    _as.request_abort();
    co_await _gate.close();
}

future<export_service::accept_result> export_service::accept(export_entry entry) {
    if (this_shard_id() != 0) {
        // group0 commands run on shard 0.
        co_return co_await container().invoke_on(0, [entry = std::move(entry)] (export_service& es) mutable {
            return es.accept(std::move(entry));
        });
    }
    auto holder = _gate.hold();
    std::optional<accept_result> earlier;
    co_await group0_update(_group0_client, _as, fmt::format("record Alternator export {}", entry.export_id),
            [&] (api::timestamp_type ts) -> future<std::optional<utils::chunked_vector<canonical_mutation>>> {
        auto& sys_ks = _sys_ks.local();
        if (auto token = co_await sys_ks.get_alternator_export_client_token(entry.client_token)) {
            earlier = accept_result{.export_id = token->export_id, .request = token->request, .created = false};
            co_return std::nullopt;
        }
        // An export id has 32 random bits, so two requests in one millisecond can get the same id.
        if (co_await sys_ks.get_alternator_export(entry.export_id)) {
            throw std::runtime_error(fmt::format("Export id {} is in use. Send the request again", entry.export_id));
        }
        utils::chunked_vector<canonical_mutation> mutations;
        mutations.emplace_back(co_await sys_ks.make_alternator_export_mutation(entry, ts));
        mutations.emplace_back(co_await sys_ks.make_alternator_export_client_token_mutation(entry, entry.accepted_at + client_token_retention, ts));
        co_return mutations;
    });
    if (earlier) {
        co_return std::move(*earlier);
    }
    co_return accept_result{.export_id = entry.export_id, .request = entry.request, .created = true};
}

} // namespace alternator
