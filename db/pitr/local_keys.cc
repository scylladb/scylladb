/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/local_keys.hh"

#include <algorithm>
#include <chrono>
#include <ranges>
#include <stdexcept>

#include <fmt/format.h>
#include <fmt/ranges.h>
#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <seastar/core/abort_on_expiry.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/coroutine/parallel_for_each.hh>

#include "cql3/query_processor.hh"
#include "data_dictionary/data_dictionary.hh"
#include "data_dictionary/keyspace_metadata.hh"
#include "db/config.hh"
#include "db/data_key_provider.hh"
#include "db/extensions.hh"
#include "db/pitr/pitr.hh"
#include "db/pitr/section_cipher.hh"
#include "gms/gossiper.hh"
#include "idl/pitr_replay.dist.hh"
#include "locator/token_metadata.hh"
#include "schema/schema.hh"
#include "service/storage_service.hh"
#include "utils/log.hh"

namespace db::pitr {

static logging::logger klogger("pitr_keys");

// A statement waits for the answers, and other schema changes wait for it.
static constexpr std::chrono::seconds answer_timeout{2};

// 3DES has 112 bits of security. DES has 56.
static constexpr size_t min_key_size = 112 / 8;

// How many names a warning lists.
static constexpr size_t max_listed = 10;

using key_options = std::map<sstring, sstring>;

bytes answer_key_challenge(bytes_view key, bytes_view challenge) {
    // The challenge is also random, so this doesn't need a salt.
    const bytes no_salt(bytes::initialized_later(), 0);
    auto derived = derive_key(key, no_salt, "scylla pitr key comparison v1");
    bytes ret(bytes::initialized_later(), 32);
    const auto* ok = HMAC(EVP_sha256(), derived.data(), int(derived.size()), reinterpret_cast<const uint8_t*>(challenge.data()), challenge.size(),
            reinterpret_cast<uint8_t*>(ret.data()), nullptr);
    OPENSSL_cleanse(derived.data(), derived.size());
    if (!ok) {
        throw std::runtime_error("HMAC failed");
    }
    return ret;
}

future<std::vector<std::optional<bytes>>> answer_key_challenge(const db::extensions& exts, bytes challenge, std::vector<key_options> keys) {
    std::vector<std::optional<bytes>> ret;
    auto* provider = exts.get_data_key_provider();
    for (const auto& options : keys) {
        auto key = provider ? co_await provider->existing_local_key(options) : std::nullopt;
        ret.push_back(key.transform([&] (const bytes& k) { return k.size() < min_key_size ? bytes() : answer_key_challenge(bytes_view(k), challenge); }));
    }
    co_return ret;
}

namespace {

std::string list(std::vector<std::string> names) {
    std::ranges::sort(names);
    const auto count = names.size();
    names.resize(std::min(count, max_listed));
    return fmt::format("{}{}", fmt::join(names, ", "), count > max_listed ? fmt::format(" and {} more", count - max_listed) : "");
}

struct answers {
    // By the node's address. The answers are in the order of the keys.
    std::map<std::string, std::vector<std::optional<bytes>>> nodes;
    std::vector<std::string> unknown;
};

future<answers> ask_all_nodes(cql3::query_processor& qp, const std::vector<key_options>& keys) {
    auto& ss = qp.storage_service();
    const auto challenge = section_cipher::random_salt();
    std::map<std::string, locator::host_id> hosts;
    answers ret;
    // Don't keep the token metadata while waiting for the answers: a change of
    // the topology waits until nobody uses the old version.
    ss.get_token_metadata_ptr()->get_topology().for_each_node([&] (const locator::node& node) {
        if (node.is_member()) {
            const auto address = ss.gossiper().get_address_map().find(node.host_id());
            auto name = address ? fmt::to_string(*address) : fmt::to_string(node.host_id());
            if (ss.gossiper().is_alive(node.host_id())) {
                hosts.emplace(std::move(name), node.host_id());
            } else {
                ret.unknown.push_back(std::move(name));
            }
        }
    });
    const auto me = ss.get_token_metadata_ptr()->get_topology().my_host_id();
    abort_on_expiry<lowres_clock> timeout(lowres_clock::now() + answer_timeout);
    co_await coroutine::parallel_for_each(hosts, [&] (const auto& h) -> future<> {
        const auto& [name, host] = h;
        try {
            auto answer = host == me
                    ? co_await answer_key_challenge(qp.db().get_config().extensions(), challenge, keys)
                    : co_await ser::pitr_replay_rpc_verbs::send_pitr_key_challenge(&ss.messaging(), host, timeout.abort_source(), challenge, keys);
            if (answer.size() != keys.size()) {
                throw std::runtime_error(fmt::format("{} answers for {} keys", answer.size(), keys.size()));
            }
            ret.nodes.emplace(name, std::move(answer));
        } catch (...) {
            klogger.warn("Cannot check the encryption keys of node {}: {}", name, std::current_exception());
            ret.unknown.push_back(name);
        }
    });
    co_return ret;
}

// Which nodes have different keys, or an empty string if none do.
std::string describe_differences(const answers& answers, size_t key) {
    std::map<bytes, std::vector<std::string>> by_key;
    std::vector<std::string> without;
    for (const auto& [node, a] : answers.nodes) {
        if (!a[key]) {
            without.push_back(node);
        } else if (!a[key]->empty()) {
            by_key[*a[key]].push_back(node);
        }
    }
    if (by_key.size() + !without.empty() < 2) {
        return {};
    }
    // Sorted by the nodes, because the answers are random.
    auto groups = by_key | std::views::values | std::ranges::to<std::vector>();
    std::ranges::sort(groups);
    std::vector<std::string> parts;
    for (const auto& group : groups) {
        parts.push_back(fmt::format("{} {} {} key", list(group), group.size() > 1 ? "have" : "has", parts.empty() ? "one" : "another"));
    }
    if (!without.empty()) {
        parts.push_back(fmt::format("{} {} no key", list(without), without.size() > 1 ? "have" : "has"));
    }
    return fmt::format("{}", fmt::join(parts, ", "));
}

db::data_key_provider* get_provider(cql3::query_processor& qp) {
    return qp.db().get_config().extensions().get_data_key_provider();
}

// The tables that may use each of the keys. Empty options are of the key of
// user_info_encryption.
using tables_by_key = std::map<key_options, std::vector<std::string>>;

void add_tables(tables_by_key& ret, const db::data_key_provider& provider, const data_dictionary::keyspace_metadata& ks,
        const std::unordered_map<sstring, schema_ptr>& tables) {
    if (keyspace_unsupported_reason(ks)) {
        return;
    }
    // For new tables.
    ret.try_emplace({});
    for (const auto& [name, s] : tables) {
        if (!unsupported_reason(ks, *s)) {
            if (const auto options = provider.local_key_options(*s)) {
                ret[*options].push_back(fmt::format("{}.{}", s->ks_name(), s->cf_name()));
            }
        }
    }
}

future<std::optional<sstring>> make_warning(cql3::query_processor& qp, tables_by_key keys) {
    if (keys.empty()) {
        co_return std::nullopt;
    }
    auto answers = co_await ask_all_nodes(qp, keys | std::views::keys | std::ranges::to<std::vector>());
    // Most clusters don't use such a key for user_info_encryption, or don't use
    // it at all. Empty options are the first key.
    if (keys.begin()->first.empty() && std::ranges::none_of(answers.nodes | std::views::values, [] (const auto& a) { return a[0].has_value(); })) {
        keys.erase(keys.begin());
        for (auto& a : answers.nodes | std::views::values) {
            a.erase(a.begin());
        }
        if (keys.empty()) {
            co_return std::nullopt;
        }
    }
    auto describe = [] (const std::vector<std::string>& tables) {
        return tables.empty() ? std::string("new tables") : list(tables);
    };
    std::vector<std::string> tables;
    for (const auto& t : keys | std::views::values) {
        tables.insert(tables.end(), t.begin(), t.end());
    }
    auto ret = fmt::format("The encryption key of {} is in a local file of each node (LocalFileSystemKeyProviderFactory). "
            "The backup can be restored only with this key. So all the nodes should have the same key file, and a copy of it should be kept "
            "for as long as the backup.", describe(tables));
    size_t key = 0;
    size_t different = 0;
    for (const auto& t : keys | std::views::values) {
        if (const auto differences = describe_differences(answers, key++); !differences.empty() && ++different <= max_listed) {
            ret += fmt::format(" Now the nodes don't have the same key for {}: {}.", describe(t), differences);
        }
    }
    if (different > max_listed) {
        ret += fmt::format(" This is so for {} more keys.", different - max_listed);
    }
    if (different) {
        ret += " Don't replace a key file that is in use, because the node needs it to read its own sstables. Instead, copy the same new file "
                "to all the nodes, and change secret_key_file to its name.";
    }
    if (!answers.unknown.empty()) {
        ret += fmt::format(" The keys of these nodes could not be checked: {}.", list(answers.unknown));
    }
    klogger.warn("{}", ret);
    co_return ret;
}

}

future<std::optional<sstring>> local_keys_warning(cql3::query_processor& qp, const data_dictionary::keyspace_metadata& ks,
        const schema* old, const schema& s, enabled_option option) {
    const auto* provider = get_provider(qp);
    const auto options = provider ? provider->local_key_options(s) : std::nullopt;
    if (!options || option == false) {
        co_return std::nullopt;
    }
    if (!option && (options == (old ? provider->local_key_options(*old) : key_options()) || !(co_await read_table_settings(qp, ks, s)).enabled)) {
        co_return std::nullopt;
    }
    co_return co_await make_warning(qp, {{*options, {fmt::format("{}.{}", s.ks_name(), s.cf_name())}}});
}

future<std::optional<sstring>> local_keys_warning(cql3::query_processor& qp, const data_dictionary::keyspace_metadata& ks,
        const std::unordered_map<sstring, schema_ptr>& tables) {
    tables_by_key keys;
    if (const auto* provider = get_provider(qp)) {
        add_tables(keys, *provider, ks, tables);
    }
    return make_warning(qp, std::move(keys));
}

future<std::optional<sstring>> local_keys_warning(cql3::query_processor& qp) {
    tables_by_key keys;
    if (const auto* provider = get_provider(qp)) {
        for (const auto& ks : qp.db().get_keyspaces()) {
            add_tables(keys, *provider, *ks.metadata(), ks.metadata()->cf_meta_data());
        }
        // Also if there is no keyspace yet.
        keys.try_emplace({});
    }
    return make_warning(qp, std::move(keys));
}

}
