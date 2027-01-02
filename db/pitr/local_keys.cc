/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/local_keys.hh"

#include <algorithm>
#include <chrono>
#include <iterator>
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
#include <seastar/coroutine/maybe_yield.hh>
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

future<key_challenge_answer> answer_key_challenge(const db::extensions& exts, bytes challenge, std::vector<key_options> keys) {
    key_challenge_answer ret;
    auto* provider = exts.get_data_key_provider();
    if (provider) {
        ret.user_info_encryption = provider->describe_user_info_encryption();
    }
    for (const auto& options : keys) {
        auto key = provider ? co_await provider->existing_local_key(options) : std::nullopt;
        ret.keys.push_back(key.transform([&] (const bytes& k) { return k.size() < min_key_size ? bytes() : answer_key_challenge(bytes_view(k), challenge); }));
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
    std::map<std::string, key_challenge_answer> nodes;
    std::vector<std::string> unknown;
    // Some of the unknown nodes are up.
    bool failed = false;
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
            if (answer.keys.size() != keys.size()) {
                throw std::runtime_error(fmt::format("{} answers for {} keys", answer.keys.size(), keys.size()));
            }
            ret.nodes.emplace(name, std::move(answer));
        } catch (...) {
            klogger.info("Cannot check the encryption keys of node {}: {}", name, std::current_exception());
            ret.unknown.push_back(name);
            ret.failed = true;
        }
    });
    co_return ret;
}

// Which nodes have different keys, or an empty string if none do.
std::string describe_differences(const answers& answers, size_t key) {
    std::map<bytes, std::vector<std::string>> by_key;
    std::vector<std::string> without;
    for (const auto& [node, a] : answers.nodes) {
        if (!a.keys[key]) {
            without.push_back(node);
        } else if (!a.keys[key]->empty()) {
            by_key[*a.keys[key]].push_back(node);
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

// Which nodes have a different user_info_encryption, or an empty string if none
// do.
std::string describe_user_info_differences(const answers& answers) {
    std::map<std::optional<sstring>, std::vector<std::string>> nodes;
    for (const auto& [node, a] : answers.nodes) {
        nodes[a.user_info_encryption].push_back(node);
    }
    if (nodes.size() < 2) {
        return {};
    }
    std::vector<std::string> parts;
    for (const auto& [encryption, group] : nodes) {
        const bool many = group.size() > 1;
        parts.push_back(encryption ? fmt::format("{} {} {}", list(group), many ? "use" : "uses", *encryption)
                : fmt::format("{} {} it enabled, so what {} up isn't encrypted", list(group), many ? "don't have" : "doesn't have", many ? "they back" : "it backs"));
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

std::string describe(const std::vector<std::string>& tables) {
    return tables.empty() ? std::string("new tables") : list(tables);
}

struct comparison {
    // Those whose key is in a local file of each node.
    tables_by_key local;
    // A sentence about each key that isn't the same on all the nodes.
    std::vector<std::string> different_keys;
    // About user_info_encryption, or empty.
    std::string different_user_info;
    // The nodes that were not checked, and whether some of them are up.
    std::vector<std::string> unknown;
    bool failed = false;
};

future<comparison> compare(cql3::query_processor& qp, tables_by_key keys) {
    comparison ret;
    if (keys.empty()) {
        co_return ret;
    }
    auto answers = co_await ask_all_nodes(qp, keys | std::views::keys | std::ranges::to<std::vector>());
    ret.unknown = std::move(answers.unknown);
    ret.failed = answers.failed;
    size_t i = 0;
    for (auto& [options, tables] : keys) {
        const auto key = i++;
        if (options.empty()) {
            if (const auto differences = describe_user_info_differences(answers); !differences.empty()) {
                ret.different_user_info = fmt::format("The nodes don't have the same user_info_encryption for {}: {}.", describe(tables), differences);
            }
            // Most clusters don't use a local file for user_info_encryption, or
            // don't use it at all.
            if (std::ranges::none_of(answers.nodes | std::views::values, [&] (const auto& a) { return a.keys[key].has_value(); })) {
                continue;
            }
        }
        if (const auto differences = describe_differences(answers, key); !differences.empty()) {
            ret.different_keys.push_back(fmt::format("Now the nodes don't have the same key for {}: {}.", describe(tables), differences));
        }
        ret.local.emplace(options, std::move(tables));
        co_await coroutine::maybe_yield();
    }
    co_return ret;
}

// The sentences about all the differences.
std::vector<std::string> describe_differences(const comparison& c) {
    auto ret = c.different_keys;
    const auto count = ret.size();
    if (count > max_listed) {
        ret.resize(max_listed);
        ret.push_back(fmt::format("This is so for {} more keys.", count - max_listed));
    }
    if (count) {
        ret.push_back("Don't replace a key file that is in use, because the node needs it to read its own sstables. Instead, copy the same new file "
                "to all the nodes, and change secret_key_file to its name.");
    }
    if (!c.different_user_info.empty()) {
        ret.push_back(c.different_user_info);
    }
    return ret;
}

future<std::optional<sstring>> make_warning(cql3::query_processor& qp, tables_by_key keys) {
    const auto c = co_await compare(qp, std::move(keys));
    std::vector<std::string> sentences;
    if (!c.local.empty()) {
        std::vector<std::string> tables;
        for (const auto& t : c.local | std::views::values) {
            tables.insert(tables.end(), t.begin(), t.end());
        }
        sentences.push_back(fmt::format("The encryption key of {} is in a local file of each node (LocalFileSystemKeyProviderFactory). "
                "The backup can be restored only with this key. So all the nodes should have the same key file, and a copy of it should be kept "
                "for as long as the backup.", describe(tables)));
    }
    std::ranges::move(describe_differences(c), std::back_inserter(sentences));
    if (sentences.empty()) {
        co_return std::nullopt;
    }
    if (!c.unknown.empty()) {
        sentences.push_back(fmt::format("The keys of these nodes could not be checked: {}.", list(c.unknown)));
    }
    const sstring ret = fmt::to_string(fmt::join(sentences, " "));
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

future<encryption_differences> find_encryption_differences(cql3::query_processor& qp, const utils::chunked_vector<open_period>& tables) {
    tables_by_key keys;
    if (const auto* provider = get_provider(qp)) {
        for (const auto& t : tables) {
            if (const auto table = qp.db().try_find_table(t.table)) {
                if (const auto options = provider->local_key_options(*table->schema())) {
                    keys[*options].push_back(fmt::format("{}.{}", t.keyspace_name, t.table_name));
                }
            }
            co_await coroutine::maybe_yield();
        }
    }
    const auto c = co_await compare(qp, std::move(keys));
    co_return encryption_differences{
        .count = c.different_keys.size() + !c.different_user_info.empty(),
        .description = fmt::to_string(fmt::join(describe_differences(c), " ")),
        .incomplete = !c.unknown.empty(),
        .failed = c.failed,
    };
}

}
