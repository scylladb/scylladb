/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/archive_builder.hh"

#include <filesystem>
#include <seastar/core/coroutine.hh>
#include "db/commitlog/commitlog.hh"
#include "db/commitlog/commitlog_entry.hh"
#include "db/pitr/trim.hh"
#include "utils/log.hh"

namespace db::pitr {

static logging::logger pitr_log("pitr");

namespace {

class builder {
    const archive_builder_config& _config;
    std::unordered_map<table_schema_version, column_mapping> _mappings;
    std::unordered_map<table_id, std::optional<section_key>> _keys;
    std::optional<archive_writer> _writer;
public:
    explicit builder(const archive_builder_config& config)
        : _config(config), _writer(std::in_place)
    {}

    future<> add(commitlog::buffer_and_replay_position entry, detail::commitlog_entry_serialization_format format, uint64_t archived_until) {
        commitlog_entry_reader reader(entry.buffer, format);
        // Anything else is written only for strongly consistent tables, which
        // aren't archived.
        // The mutation may be large, so it is moved and not copied.
        auto item = std::move(reader).entry().item;
        auto* mutation = std::get_if<mutation_entry>(&item);
        if (!mutation) {
            co_return;
        }
        const auto before = _config.archive_before(mutation->mutation().column_family_id());
        if (!before) {
            co_return;
        }
        const auto version = mutation->mutation().schema_version();
        auto mapping = _mappings.find(version);
        if (mapping == _mappings.end()) {
            if (!mutation->mapping()) {
                throw std::runtime_error(fmt::format("the commitlog entry at {} of table {} has an unknown schema version {}",
                        entry.position, mutation->mutation().column_family_id(), version));
            }
            mapping = _mappings.emplace(version, *mutation->mapping()).first;
        }
        // Not before this: if a later write has the same schema, this may be the
        // only one in the segment that has the mapping.
        if (entry.position.pos < archived_until) {
            co_return;
        }
        if (*before != api::max_timestamp && (co_await write_timestamps(mutation->mutation())).min >= *before) {
            co_return;
        }
        const auto table = mutation->mutation().column_family_id();
        auto key = _keys.find(table);
        if (key == _keys.end()) {
            key = _keys.emplace(table, co_await _config.find_key(table)).first;
        }
        if (!key->second) {
            co_return;
        }
        if (_writer->size() >= _config.max_part_size || _writer->footer_size() >= enough_footer_bytes) {
            co_await _config.store(co_await finish_part(entry.position));
        }
        co_await _writer->add(entry.position, mapping->second, std::move(*mutation).mutation(), key->second->key);
    }

    // Returns the current part, which has everything until `end`, and starts
    // another one.
    future<archive_part> finish_part(db::replay_position end) {
        auto writer = std::move(*_writer);
        _writer.emplace();
        return std::move(writer).finish(end);
    }
};

future<> read_range(const archive_builder_config& config, builder& b, const commitlog::replay_state& state, const commitlog_range& range) {
    auto path = co_await config.segment_path(range.segment);
    while (true) {
        const commitlog::descriptor d(std::filesystem::path(path).filename().string());
        const auto format = d.descriptor_tag == detail::variant_format_tag
                ? detail::commitlog_entry_serialization_format::variant : detail::commitlog_entry_serialization_format::mutation;
        std::exception_ptr not_found;
        try {
            co_await commitlog::read_log_file_range(state, path, d.filename_prefix, [&b, format, &range] (commitlog::buffer_and_replay_position entry) {
                // An entry in several segments has the position of its beginning.
                const auto archived_until = entry.position.id == range.segment ? range.archived_until : 0;
                return b.add(std::move(entry), format, archived_until);
            }, range.begin, range.end, config.extensions);
            co_return;
        } catch (const std::system_error& e) {
            if (e.code() != std::error_code(ENOENT, std::system_category())) {
                throw;
            }
            not_found = std::current_exception();
        } catch (const commitlog::segment_error& e) {
            if (!range.unknown_end) {
                throw;
            }
            // The replay of this file ended here too, and reported it if data
            // was lost.
            pitr_log.debug("Finished reading {}: {}", path, e.what());
            co_return;
        }
        // The file couldn't be opened, so nothing was read. Was it moved after
        // we asked where it is?
        auto new_path = co_await config.segment_path(range.segment);
        if (new_path == path) {
            co_await coroutine::return_exception_ptr(std::move(not_found));
        }
        path = std::move(new_path);
    }
}

}

future<archive_builder_result> build_archive_parts(const archive_builder_config& config, std::span<const commitlog_range> ranges) {
    if (ranges.empty()) {
        co_return archive_builder_result();
    }
    builder b(config);
    commitlog::replay_state state;
    const auto shard = db::replay_position(ranges.front().segment).shard_id();
    uint64_t read = 0;
    size_t done = 0;
    do {
        const auto& range = ranges[done];
        co_await read_range(config, b, state, range);
        read += range.end - range.begin;
        ++done;
    } while (done < ranges.size() && (read < config.max_read || state.has_incomplete_entry(shard)));
    const auto& last = ranges[done - 1];
    co_return archive_builder_result{.done = done, .rest = co_await b.finish_part(db::replay_position(last.segment, position_type(last.end)))};
}

}
