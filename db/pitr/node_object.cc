/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/node_object.hh"

#include <fmt/format.h>
#include <seastar/core/coroutine.hh>
#include <seastar/core/iostream.hh>
#include <seastar/util/closeable.hh>
#include <seastar/util/short_streams.hh>

#include "marshal_exception.hh"
#include "sstables/object_storage_client.hh"
#include "utils/UUID.hh"
#include "utils/lister.hh"
#include "utils/log.hh"
#include "utils/rjson.hh"

namespace db::pitr {

static logging::logger nlogger("pitr_node_object");

// The object is much smaller.
static constexpr uint64_t max_size = 64 << 10;

static std::string key_prefix(const location& loc) {
    return archive_key(loc, "nodes/");
}

std::string node_object_key(const location& loc, locator::host_id host) {
    return fmt::format("{}{}", key_prefix(loc), host);
}

std::string to_json(const node_object& object, unsigned shards) {
    auto doc = rjson::empty_object();
    rjson::add(doc, "version", rjson::value(json_format_version));
    rjson::add(doc, "dc", rjson::from_string(object.dc));
    rjson::add(doc, "rack", rjson::from_string(object.rack));
    rjson::add(doc, "shards", rjson::value(shards));
    rjson::add(doc, "archived_until_ms", rjson::value(int64_t(object.archived_until.time_since_epoch().count())));
    rjson::add(doc, "complete", rjson::value(object.complete));
    if (object.history_until) {
        rjson::add(doc, "history_until_writetime", rjson::value(int64_t(*object.history_until)));
    }
    return rjson::print(doc);
}

future<node_object> read_node_object(const archive_storage& storage, locator::host_id host, abort_source& as) {
    const auto name = sstables::object_name(storage.loc.bucket, node_object_key(storage.loc, host));
    if (!co_await storage.client->object_exists(name, &as)) {
        co_return node_object{};
    }
    if (const auto size = co_await storage.client->get_object_size(name, &as); size > max_size) {
        nlogger.warn("The object that node {} wrote about itself to the archive has {} bytes, so it is ignored", host, size);
        co_return node_object{};
    }
    auto in = input_stream<char>(storage.client->make_download_source(name, &as));
    const auto text = co_await with_closeable(std::move(in), [] (input_stream<char>& in) {
        return util::read_entire_stream_contiguous(in);
    });
    try {
        const auto doc = rjson::parse(text);
        if (const auto version = rjson::get<int>(doc, "version"); version > json_format_version) {
            throw rjson::error(fmt::format("its format has version {}, which this version of Scylla doesn't know", version));
        }
        const auto* complete = rjson::find(doc, "complete");
        co_return node_object{
            .archived_until = db_clock::time_point(std::chrono::milliseconds(rjson::get<int64_t>(doc, "archived_until_ms"))),
            .dc = rjson::get<std::string>(doc, "dc"),
            .rack = rjson::get<std::string>(doc, "rack"),
            .complete = complete && complete->IsTrue(),
            .history_until = rjson::get_opt<int64_t>(doc, "history_until_writetime"),
        };
    } catch (const rjson::error& e) {
        nlogger.warn("The object that node {} wrote about itself to the archive can't be read, so it is ignored: {}", host, e.what());
        co_return node_object{};
    }
}

future<std::vector<locator::host_id>> list_nodes(const archive_storage& storage, abort_source& as) {
    std::vector<locator::host_id> ret;
    auto lister = storage.client->make_object_lister(storage.loc.bucket, key_prefix(storage.loc),
            [] (const std::filesystem::path&, const directory_entry&) { return true; }, &as);
    co_await with_closeable(std::move(lister), coroutine::lambda([&] (abstract_lister& lister) -> future<> {
        while (auto entry = co_await lister.get()) {
            try {
                ret.emplace_back(utils::UUID(std::string_view(entry->name)));
            } catch (const marshal_exception&) {
                // This isn't ours.
            }
        }
    }));
    co_return ret;
}

}
