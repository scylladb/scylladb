/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/base.hh"

#include <algorithm>
#include <array>
#include <bit>
#include <cctype>
#include <cerrno>
#include <limits>
#include <map>
#include <random>
#include <ranges>

#include <fmt/chrono.h>
#include <fmt/format.h>
#include <seastar/core/coroutine.hh>
#include <seastar/core/thread.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/util/closeable.hh>

#include "db/snapshot/cluster_backup.hh"
#include "db/snapshot/manifest.hh"
#include "schema/schema.hh"
#include "sstables/object_storage_client.hh"
#include "utils/exceptions.hh"
#include "utils/lister.hh"
#include "utils/log.hh"
#include "utils/rjson.hh"

namespace db::pitr {

static logging::logger blogger("pitr_base_reader");

// The names of the bases are this, the time, and 8 random digits. They are
// names of snapshots, and we delete every snapshot with such a name, so it has
// to be a name that users don't choose.
static constexpr std::string_view NAME_PREFIX = "continuous_backup-";
static constexpr std::string_view NAME_SUFFIX_FORMAT = "00000000T000000.000Z-xxxxxxxx";

// The times in the names are by the clock of the node that asked for the base,
// and the exact times are by the clocks of all the nodes.
static constexpr api::timestamp_type max_clock_difference = 60'000'000;

static std::string name_time(db_clock::time_point t) {
    const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(t.time_since_epoch()).count() % 1000;
    return fmt::format("{}{:%Y%m%dT%H%M%S}.{:03}Z", NAME_PREFIX, fmt::gmtime(db_clock::to_time_t(t)), ms);
}

// The random part is needed because a name must never be used again: the new
// base would replace the old one in the object storage. The time isn't enough,
// because the next leader's clock may be a little behind.
sstring make_base_name(db_clock::time_point now) {
    static thread_local std::random_device random;
    return fmt::format("{}-{:08x}", name_time(now), uint32_t(random()));
}

bool is_base_name(std::string_view name) {
    if (!name.starts_with(NAME_PREFIX)) {
        return false;
    }
    name.remove_prefix(NAME_PREFIX.size());
    return std::ranges::equal(name, NAME_SUFFIX_FORMAT, [] (unsigned char c, char f) {
        return f == '0' ? std::isdigit(c) != 0 : f == 'x' ? std::isxdigit(c) != 0 : c == f;
    });
}

std::string base_sstable_prefix(sstables::sstable_id id) {
    return fmt::format("{}/{}", snapshot::sstables_location(""), id);
}

// The largest number of tablets, a power of 2, for which each of the base's
// tablets is inside one tablet. Unless the table has tablets of different sizes
// (the tablet option pow2_count), this is their number in the base.
static size_t find_max_tablets(std::vector<dht::token> last_tokens) {
    std::ranges::sort(last_tokens);
    for (size_t n = std::bit_floor(std::max<size_t>(1, last_tokens.size())); n > 1; n /= 2) {
        const auto bits = std::countr_zero(n);
        // The last one always ends in the last token.
        const bool fits = std::ranges::all_of(std::views::iota(size_t(0), n - 1), [&] (size_t i) {
            seastar::thread::maybe_yield();
            return std::ranges::binary_search(last_tokens, dht::last_token_of_compaction_group(bits, i));
        });
        if (fits) {
            return n;
        }
    }
    return 1;
}

static const rjson::value& get_array(const rjson::value& v, std::string_view name) {
    const auto& array = rjson::get(v, name);
    if (!array.IsArray()) {
        throw std::runtime_error(fmt::format("'{}' is not an array", name));
    }
    return array;
}

// Like get_array(), if the array may be empty. The manifest doesn't have the
// arrays that are empty.
static const rjson::value& get_array_or_empty(const rjson::value& v, std::string_view name) {
    static thread_local const rjson::value empty = rjson::empty_array();
    return rjson::find(v, name) ? get_array(v, name) : empty;
}

static dht::token get_token(const rjson::value& v, std::string_view name) {
    return dht::token::from_int64(rjson::get<int64_t>(v, name));
}

static locator::host_id parse_host_id(std::string_view s) {
    return locator::host_id(utils::UUID(s));
}

namespace {

struct missing_base_error : public bad_base_error {
    using bad_base_error::bad_base_error;
};

struct parsed_base : public base {
    // Which table and which period of its backup this is about.
    table_id table;
    std::optional<api::timestamp_type> period_start;
};

}

// Runs in a thread.
static parsed_base parse_base(const rjson::value& manifest) {
    parsed_base ret;
    ret.summary.name = rjson::get<std::string>(rjson::get(manifest, "snapshot"), "name");
    ret.table = table_id(utils::UUID(std::string_view(rjson::get<std::string>(rjson::get(manifest, "table"), "table_id"))));

    const auto& info = rjson::get(manifest, "continuous_backup");
    ret.summary.time = rjson::get<int64_t>(info, "cut_time");
    ret.summary.max_write_timestamp = rjson::get_opt<int64_t>(info, "max_write_timestamp");
    ret.period_start = rjson::get_opt<int64_t>(info, "period_start");
    for (const auto& node : get_array(info, "nodes").GetArray()) {
        const auto& ids = get_array(node, "segment_ids");
        const auto& positions = get_array(node, "positions");
        if (ids.Size() != positions.Size()) {
            throw std::runtime_error("different numbers of segment_ids and positions");
        }
        auto& cut = ret.positions.nodes[parse_host_id(rjson::get<std::string>(node, "host_id"))];
        cut.first_object = rjson::get<uint64_t>(node, "first_object");
        cut.positions.reserve(ids.Size());
        for (unsigned shard = 0; shard < ids.Size(); ++shard) {
            cut.positions.emplace_back(shard, segment_id_type(ids[shard].GetUint64()), position_type(positions[shard].GetUint64()));
        }
        seastar::thread::maybe_yield();
    }
    for (const auto& host : get_array_or_empty(info, "left_nodes").GetArray()) {
        ret.positions.left_nodes.insert(parse_host_id(rjson::to_string_view(host)));
        seastar::thread::maybe_yield();
    }

    std::vector<dht::token> last_tokens;
    for (const auto& tablet : get_array(manifest, "tablets").GetArray()) {
        last_tokens.push_back(get_token(tablet, "last_token"));
        seastar::thread::maybe_yield();
    }
    ret.summary.max_tablets = find_max_tablets(std::move(last_tokens));

    std::unordered_map<std::string, uint32_t> node_racks;
    std::map<std::pair<std::string, std::string>, uint32_t> rack_indexes;
    for (const auto& node : get_array(manifest, "nodes").GetArray()) {
        const auto dc = rjson::get<std::string>(node, "datacenter");
        const auto rack = rjson::get<std::string>(node, "rack");
        const auto [it, added] = rack_indexes.try_emplace({dc, rack}, ret.racks.size());
        if (added) {
            ret.racks.push_back({.dc = dc, .rack = rack});
        }
        node_racks.emplace(rjson::get<std::string>(node, "host_id"), it->second);
    }
    for (const auto& sst : get_array_or_empty(manifest, "sstables").GetArray()) {
        base::sstable s{
            .id = sstables::sstable_id(utils::UUID(std::string_view(rjson::get<std::string>(sst, "id")))),
            .toc_name = rjson::get<std::string>(sst, "toc_name"),
            .first_token = get_token(sst, "first_token"),
            .last_token = get_token(sst, "last_token"),
            .repaired_at = rjson::get_opt<int64_t>(sst, "repaired_at").value_or(0),
            .data_size = rjson::get_opt<int64_t>(sst, "data_size").value_or(0),
            .index_size = rjson::get_opt<int64_t>(sst, "index_size").value_or(0),
        };
        const auto add_node = [&] (const std::string& node) {
            const auto rack = node_racks.at(node);
            if (!std::ranges::contains(s.racks, rack)) {
                s.racks.push_back(rack);
            }
        };
        add_node(rjson::get<std::string>(sst, "node"));
        // They had the same data after a repair, so it was uploaded only once.
        if (const auto* others = rjson::find(sst, "additional_nodes")) {
            for (const auto& node : others->GetArray()) {
                add_node(std::string(rjson::to_string_view(node)));
            }
        }
        ret.sstables.push_back(std::move(s));
        seastar::thread::maybe_yield();
    }
    return ret;
}

static future<parsed_base> read_manifest(const archive_storage& storage, std::string_view keyspace_name, std::string_view table_name, const sstring& base_name,
        abort_source& as) {
    const auto key = fmt::format("{}/{}", snapshot::snapshot_meta_location(storage.loc.prefix, keyspace_name, table_name, base_name),
            snapshot::manifest_filename);
    const auto object = sstables::object_name(storage.loc.bucket, key);
    rjson::chunked_content content;
    std::exception_ptr error;
    try {
        auto in = input_stream<char>(storage.client->make_download_source(object, &as));
        content = co_await with_closeable(std::move(in), [] (input_stream<char>& in) { return rjson::read_entire_stream(in); });
    } catch (...) {
        error = std::current_exception();
    }
    if (error) {
        // The error of a missing object is different in each kind of storage.
        as.check();
        if (!co_await storage.client->object_exists(object, &as)) {
            throw missing_base_error(fmt::format("{} doesn't exist", key));
        }
        std::rethrow_exception(std::move(error));
    }
    rjson::value manifest;
    parsed_base ret;
    try {
        ret = co_await seastar::async([&] {
            manifest = rjson::parse_yieldable(std::move(content));
            return parse_base(manifest);
        });
    } catch (const std::bad_alloc&) {
        error = std::current_exception();
    } catch (...) {
        error = std::make_exception_ptr(bad_base_error(fmt::format("cannot read {}: {}", key, std::current_exception())));
    }
    co_await rjson::destroy_gently(std::move(manifest));
    if (error) {
        std::rethrow_exception(std::move(error));
    }
    co_return ret;
}

future<base> read_base(const archive_storage& storage, std::string_view keyspace_name, std::string_view table_name, const sstring& base_name, abort_source& as) {
    co_return co_await read_manifest(storage, keyspace_name, table_name, base_name, as);
}

// The names of the bases with a time in this range, by their names, from the
// oldest.
static future<utils::chunked_vector<sstring>> list_bases(const archive_storage& storage, const backup_history& source, api::timestamp_type from, api::timestamp_type to, abort_source& as) {
    const auto to_name = [] (api::timestamp_type t) {
        return name_time(db_clock::time_point(std::chrono::duration_cast<db_clock::duration>(std::chrono::microseconds(t))));
    };
    const auto parent = snapshot::snapshot_meta_location(storage.loc.prefix, source.keyspace_name, source.table_name, "");
    // It compares as larger than any base from the same millisecond.
    const auto last = to_name(to) + "~";
    utils::chunked_vector<sstring> ret;
    auto lister = storage.client->make_object_lister(storage.loc.bucket, parent + std::string(NAME_PREFIX),
            [] (const std::filesystem::path&, const directory_entry&) { return true; }, &as, parent + to_name(from));
    co_await with_closeable(std::move(lister), coroutine::lambda([&] (abstract_lister& lister) -> future<> {
        while (auto entry = co_await lister.get()) {
            // <name>/manifest.json
            const auto path = fmt::format("{}{}", NAME_PREFIX, entry->name);
            const auto name = std::string_view(path).substr(0, path.find('/'));
            if (name > last) {
                break;
            }
            if (is_base_name(name) && path.ends_with(fmt::format("/{}", snapshot::manifest_filename))) {
                ret.emplace_back(name);
            }
        }
    }));
    co_return ret;
}

static bool has_writes_after(const base_summary& b, api::timestamp_type t) {
    return b.max_write_timestamp && *b.max_write_timestamp > t;
}

// Whether a restore to the time `until`, which is in this period, can use this
// base, regardless of later writes in it. A base that the period doesn't have
// yet may be of a snapshot that is still being taken.
static bool can_use(const parsed_base& b, const backup_history& source, const backup_period& period, api::timestamp_type until) {
    return b.table == source.table && b.period_start == period.start && period.last_base && b.summary.time <= std::min(until, *period.last_base);
}

static bool has_sstable_of(const base& b, const std::unordered_set<sstables::sstable_id>& ids) {
    return std::ranges::any_of(b.sstables, [&] (const base::sstable& sst) { return ids.contains(sst.id); });
}

// find_base(), but only from these bases.
static future<std::optional<base_summary>> choose_base(const archive_storage& storage, const backup_history& source, const backup_period& period, api::timestamp_type until,
        const utils::chunked_vector<sstring>& names, abort_source& as, const bad_base* bad_base) {
    if (!period.last_base) {
        co_return std::nullopt;
    }
    struct candidate {
        base_summary summary;
        // Prefer an older one: this one has later writes, or a bad sstable.
        bool is_bad;
    };
    // Reads the last of the first `n` bases that can be used, regardless of
    // is_bad, and reduces `n` so that it is the last one. Returns nullopt if
    // there is none.
    const auto read_last = [&] (size_t& n) -> future<std::optional<candidate>> {
        for (; n > 0; --n) {
            try {
                auto b = co_await read_manifest(storage, source.keyspace_name, source.table_name, names[n - 1], as);
                if (can_use(b, source, period, until) && (!bad_base || (b.summary.name < bad_base->name && b.summary.max_tablets >= bad_base->tablets))) {
                    const bool is_bad = bad_base ? has_sstable_of(b, bad_base->sstables) : has_writes_after(b.summary, until);
                    co_return candidate{std::move(b.summary), is_bad};
                }
            } catch (const missing_base_error&) {
                // It was just deleted.
            } catch (const bad_base_error& e) {
                blogger.warn("Ignoring a base of {}.{}: {}", source.keyspace_name, source.table_name, e.what());
            }
        }
        co_return std::nullopt;
    };
    size_t bad = names.size();
    const auto latest = co_await read_last(bad);
    if (!latest) {
        co_return std::nullopt;
    }
    if (!latest->is_bad) {
        co_return latest->summary;
    }
    // Those after the first base with later writes, or with this sstable,
    // probably have them too, so there is no need to read all the bases to find
    // it.
    std::optional<base_summary> best;
    size_t good = 0;
    while (bad - good > 1) {
        const auto middle = (good + bad) / 2;
        size_t n = middle;
        const auto b = co_await read_last(n);
        if (b && b->is_bad) {
            bad = n;
        } else {
            good = middle;
            if (b) {
                best = b->summary;
            }
        }
    }
    co_return best || bad_base ? best : latest->summary;
}

future<std::optional<base_summary>> find_base(const archive_storage& storage, const backup_history& source, const backup_period& period, api::timestamp_type until,
        abort_source& as, const bad_base* bad) {
    const auto first = std::min(period.start, period.first_time()) - max_clock_difference;
    const auto last = until + max_clock_difference;
    // There may be thousands of bases, so don't begin by listing all of them.
    // Usually the last one before the requested time is good. The object
    // storage can't list backwards from this time, so begin a little before it,
    // and only if there is no good base there, begin earlier.
    constexpr api::timestamp_type hour = 3600'000'000;
    const std::array starts{last - 2 * hour, last - 48 * hour, first};
    for (const auto from : starts) {
        const auto b = co_await choose_base(storage, source, period, until, co_await list_bases(storage, source, std::max(from, first), last, as), as, bad);
        if (from <= first || (b && (bad || !has_writes_after(*b, until)))) {
            co_return b;
        }
    }
    co_return std::nullopt;
}

future<base_summary> find_requested_base(const archive_storage& storage, const backup_history& source, const backup_period& period, api::timestamp_type until,
        const sstring& base_name, abort_source& as) {
    const auto name = fmt::format("the snapshot {} of {}.{}", base_name, source.keyspace_name, source.table_name);
    if (!is_base_name(base_name)) {
        throw std::invalid_argument(fmt::format("{} is not one of the snapshots that continuous backup takes automatically", name));
    }
    parsed_base b;
    try {
        b = co_await read_manifest(storage, source.keyspace_name, source.table_name, base_name, as);
    } catch (const missing_base_error&) {
        throw std::invalid_argument(fmt::format("{} doesn't exist", name));
    } catch (const bad_base_error& e) {
        throw std::invalid_argument(fmt::format("{} is damaged: {}", name, e.what()));
    }
    if (!can_use(b, source, period, until)) {
        throw std::invalid_argument(fmt::format("{} can't be used for the requested time. It should be from before this time, and the table should "
                "not have been dropped or truncated between them, and its continuous backup should not have been disabled", name));
    }
    co_return std::move(b.summary);
}

}
