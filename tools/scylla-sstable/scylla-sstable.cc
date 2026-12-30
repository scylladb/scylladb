/*
 * Copyright (C) 2021-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <filesystem>
#include <set>
#include <fmt/chrono.h>
#include <fmt/ostream.h>
#include <fmt/ranges.h>
#include <seastar/core/coroutine.hh>
#include <seastar/core/units.hh>
#include <seastar/util/short_streams.hh>
#include <seastar/util/closeable.hh>

#include "init.hh"
#include "compaction/compaction.hh"
#include "compaction/compaction_strategy.hh"
#include "compaction/compaction_strategy_state.hh"
#include "compaction/time_window_compaction_strategy.hh"
#include "tombstone_gc.hh"
#include "cql3/statements/raw/parsed_statement.hh"
#include "cql3/cql_config.hh"
#include "cql3/statements/modification_statement.hh"
#include "cql3/statements/select_statement.hh"
#include "cql3/query_result_printer.hh"
#include "cdc/cdc_partitioner.hh"
#include "db/config.hh"
#include "db/extensions.hh"
#include "db/large_data_handler.hh"
#include "db/corrupt_data_handler.hh"
#include "db/object_storage_endpoint_param.hh"
#include "gms/feature_service.hh"
#include "keys/keys.hh"
#include "reader_concurrency_semaphore.hh"
#include "readers/combined.hh"
#include "readers/filtering.hh"
#include "readers/generating.hh"
#include "readers/multi_range.hh"
#include "schema/schema_builder.hh"
#include "schema/compression_initializer.hh"
#include "schema/speculative_retry_initializer.hh"
#include "sstables/index_reader.hh"
#include "sstables/sstable_version.hh"
#include "sstables/sstables_manager.hh"
#include "sstables/consumer.hh"
#include "sstables/sstable_directory.hh"
#include "sstables/open_info.hh"
#include "sstables/object_storage_client.hh"
#include "release.hh"
#include "replica/database.hh"
#include "replica/schema_describe_helper.hh"
#include "replica/tablets.hh"
#include "test/lib/cql_test_env.hh"
#include "tools/json_writer.hh"
#include "tools/json_mutation_stream_parser.hh"
#include "tools/load_system_tables.hh"
#include "tools/lua_sstable_consumer.hh"
#include "tools/read_mutation.hh"
#include "tools/schema_loader.hh"
#include "tools/sstable_consumer.hh"
#include "tools/scylla-sstable/scylla-sstable.hh"
#include "tools/scylla-sstable/scylla-sstable-layout.hh"
#include "tools/utils.hh"
#include "locator/host_id.hh"
#include "mutation_writer/token_group_based_splitting_writer.hh"
#include "dht/token-sharding.hh"
#include "utils/overloaded_functor.hh"
#include "utils/pretty_printers.hh"
#include "cql3/query_processor.hh"
#include "sstables/exceptions.hh"

using namespace seastar;
using namespace sstables;

using json_writer = mutation_json::json_writer;

namespace bpo = boost::program_options;

using namespace tools::utils;

using operation_func = void(*)(schema_ptr, reader_permit, const std::vector<sstables::shared_sstable>&, sstables::sstables_manager&, const db::config&, const bpo::variables_map&);

namespace std {
// required by boost::lexical_cast<std::string>(vector<string>), which is in turn used
// by boost::program_option for printing out the default value of an option
std::ostream& operator<<(std::ostream& os, const std::vector<sstring>& v) {
    return os << fmt::format("{}", v);
}
}

namespace {

const auto app_name = "sstable";

using tools::sst_log;
using tools::sstable_path_info;
using tools::extract_from_sstable_path;
using tools::find_data_dir;
using tools::output_format;
using tools::get_output_format_from_options;

using partition_set = std::set<dht::decorated_key, dht::decorated_key::less_comparator>;

partition_set get_partitions(schema_ptr schema, const bpo::variables_map& app_config) {
    partition_set partitions{dht::decorated_key::less_comparator(schema)};
    auto pk_type = schema->partition_key_type();

    auto dk_from_hex = [&] (std::string_view hex) {
        auto pk = partition_key::from_exploded(pk_type->components(managed_bytes_view(from_hex(hex))));
        return dht::decorate_key(*schema, std::move(pk));
    };

    if (app_config.count("partition")) {
        for (const auto& pk_hex : app_config["partition"].as<std::vector<sstring>>()) {
            partitions.emplace(dk_from_hex(pk_hex));
        }
    }

    if (app_config.count("partitions-file")) {
        auto file = open_file_dma(app_config["partitions-file"].as<sstring>(), open_flags::ro).get();
        auto fstream = make_file_input_stream(file);

        temporary_buffer<char> pk_buf;
        while (auto buf = fstream.read().get()) {
            do {
                const auto it = std::find_if(buf.begin(), buf.end(), [] (char c) { return std::isspace(c); });
                const auto len = it - buf.begin();
                if (!len && !pk_buf) {
                    buf.trim_front(1); // discard extra leading whitespace
                    continue;
                }
                if (pk_buf) {
                    auto new_buf = temporary_buffer<char>(pk_buf.size() + len);
                    auto ot = new_buf.get_write();
                    ot = std::copy_n(pk_buf.begin(), pk_buf.size(), ot);
                    std::copy_n(buf.begin(), len, ot);
                    pk_buf = std::move(new_buf);
                } else {
                    pk_buf = buf.share(0, len);
                }
                buf.trim_front(len);
                if (it != buf.end()) {
                    partitions.emplace(dk_from_hex(std::string_view(pk_buf.begin(), pk_buf.size())));
                    pk_buf = {};
                    buf.trim_front(1); // remove the newline
                }
                thread::maybe_yield();
            } while (buf);
        }
        if (!pk_buf.empty()) { // last line might not have EOL
            partitions.emplace(dk_from_hex(std::string_view(pk_buf.begin(), pk_buf.size())));
        }
    }

    if (!partitions.empty()) {
        sst_log.info("filtering enabled, {} partition(s) to filter for", partitions.size());
    }

    return partitions;
}

// The table a directory holds the sstables of, deduced from its path:
// <data dir>/<keyspace>/<table>-<id>, with the sstables of a state like upload
// or staging one level below that.
sstable_path_info extract_from_table_directory(std::filesystem::path directory) {
    directory = directory.lexically_normal();
    // a trailing separator leaves an empty filename behind
    if (directory.filename().empty()) {
        directory = directory.parent_path();
    }
    // a table directory is named "<table>-<id>", the id being 32 hex characters
    auto is_table_directory = [] (const std::filesystem::path& path) {
        constexpr size_t id_size = 32;
        const auto name = path.filename().native();
        return name.size() > id_size + 1 && name[name.size() - id_size - 1] == '-';
    };
    const auto table_directory = is_table_directory(directory) ? directory : directory.parent_path();
    if (!is_table_directory(table_directory)) {
        throw std::invalid_argument(fmt::format("cannot extract information from the path of {}: it is neither the"
                " directory of a table nor one of its sub-directories", directory));
    }
    auto [table, id] = replica::parse_table_directory_name(table_directory.filename().native());
    return sstable_path_info{
            directory, table_directory.parent_path().parent_path(),
            table_directory.parent_path().filename().native(), std::move(table), id};
}

} // anonymous namespace

namespace tools {

logging::logger sst_log(format("scylla-{}", app_name));

sstable_path_info extract_from_sstable_path(const bpo::variables_map& app_config) {
    if (!app_config.count("sstables")) {
        throw std::invalid_argument("cannot extract information from sstable path, no sstable arguments");
    }

    auto sst_path = std::filesystem::path(app_config["sstables"].as<std::vector<sstring>>().front());
    sstring keyspace, table;
    auto result = sstables::parse_path(sst_path);
    if (!result) {
        // the argument can be the directory holding the sstables instead of one
        // of them, and a directory names its table just as well
        return extract_from_table_directory(std::move(sst_path));
    }
    auto [_, ks, tbl] = std::move(*result);
    keyspace = std::move(ks);
    table = std::move(tbl);
    const auto sst_dir_path = std::filesystem::path(sst_path).remove_filename();
    std::filesystem::path data_dir_path;
    // Detect whether sstable is in root table directory, or in a sub-directory
    // The last component is "" due to the trailing "/" left by "remove_filename()" above.
    // So we need to go back 2 more, to find the supposed keyspace component.
    const bool in_table_directory = keyspace == std::prev(sst_dir_path.end(), 3)->native();
    if (in_table_directory) {
        data_dir_path = sst_dir_path / ".." / "..";
    } else {
        data_dir_path = sst_dir_path / ".." / ".." / "..";
    }
    const auto table_directory = in_table_directory ? sst_dir_path.parent_path() : sst_dir_path.parent_path().parent_path();
    auto [table_name_ignored, id] = replica::parse_table_directory_name(table_directory.filename().native());
    return sstable_path_info{
            std::move(sst_path), std::move(data_dir_path), std::move(keyspace), std::move(table), id};
}

} // namespace tools

namespace {

std::pair<sstring, sstring> get_keyspace_and_table_options(const bpo::variables_map& app_config) {
    sstring keyspace_name, table_name;
    auto k_it = app_config.find("keyspace");
    auto t_it = app_config.find("table");
    if (k_it != app_config.end() || t_it != app_config.end()) {
        return std::pair(k_it->second.as<sstring>(), t_it->second.as<sstring>());
    }

    try {
        auto info = extract_from_sstable_path(app_config);
        return std::pair(info.keyspace, info.table);
    } catch (...) {
        throw std::invalid_argument("don't know which schema to load: no --keyspace and --table provided, failed to extract keyspace/table from sstable paths");
    }
}

struct path_with_source {
    fs::path path;
    sstring source;
};

path_with_source obtain_data_dir(const bpo::variables_map& app_config, const db::config& cfg) {
    if (app_config.contains("scylla-data-dir")) {
        return {.path = fs::path(app_config["scylla-data-dir"].as<sstring>()), .source = "--scylla-data-dir parameter"};
    } else if (app_config.contains("scylla-yaml-file")) {
        // at(), not [], as the configuration may not name a data dir at all
        return {.path = fs::path(cfg.data_file_directories().at(0)), .source = "--scylla-yaml-file parameter"};
    } else if (std::getenv("SCYLLA_CONF")) {
        return {.path = fs::path(cfg.data_file_directories().at(0)), .source = "SCYLLA_CONF environment variable"};
    } else if (std::getenv("SCYLLA_HOME")) {
        return {.path = fs::path(cfg.data_file_directories().at(0)), .source = "SCYLLA_HOME environment variable"};
    } else {
        const auto info = extract_from_sstable_path(app_config);
        return {.path = info.data_dir_path, .source = seastar::format("autodetected from sstable path ({})", info.sstable_path.native())};
    }
}

// The data dir the sstables being examined live in. Unlike obtain_data_dir(),
// which answers where this node keeps its data, the sstable path wins here: it
// is the data dir the user pointed the tool at, which is not necessarily the
// one the configuration names.
} // anonymous namespace

namespace tools {

std::filesystem::path find_data_dir(const bpo::variables_map& app_config, const db::config& dbcfg) {
    try {
        return extract_from_sstable_path(app_config).data_dir_path;
    } catch (...) {
        sst_log.debug("failed to extract the data dir from the sstable path: {:t}", std::current_exception());
    }
    try {
        return obtain_data_dir(app_config, dbcfg).path;
    } catch (...) {
        sst_log.debug("failed to obtain the data dir: {:t}", std::current_exception());
    }
    return {};
}

} // namespace tools

namespace {

struct schema_with_source {
    schema_ptr schema;
    sstring source;
    std::optional<fs::path> path;
    sstring obtained_from;
};

// Thrown when the schema cannot be loaded from any of the sstables named on the
// command line, because all of them are skipped, some of them as unsealed:
// there is nothing to process.
class no_sstables_left : public std::runtime_error {
public:
    size_t named;
    size_t skipped_unsealed;
    size_t skipped_incomplete;
    no_sstables_left(size_t named, size_t skipped_unsealed, size_t skipped_incomplete)
        : std::runtime_error("no sstables left to process")
        , named(named)
        , skipped_unsealed(skipped_unsealed)
        , skipped_incomplete(skipped_incomplete)
    {}
};

void report_no_sstables_left(size_t named, size_t skipped_unsealed, size_t skipped_incomplete) {
    fmt::print(std::cerr, "no sstables left to process: {} of the {} sstable(s) are not sealed"
            " and {} are incomplete, they were skipped\n", skipped_unsealed, named, skipped_incomplete);
}

// Whether the sstable the path names a component of has its temporary TOC. A
// symlink is followed, like load_sstables() does.
future<bool> sstable_path_is_unsealed(fs::path sst_path) {
    auto ed = sstables::parse_path(sst_path, "", "");
    if (!ed) {
        co_return false;
    }
    std::error_code ec;
    auto resolved_path = fs::canonical(sst_path, ec);
    if (ec) {
        resolved_path = sst_path;
    }
    co_return co_await file_exists(sstables::sstable::filename(resolved_path.parent_path().native(), "", "", ed->version, ed->generation,
            ed->format, sstables::component_type::TemporaryTOC));
}

// The schema stored in the sstables named on the command line, along with the
// sstable it was loaded from. The sstables are tried in order: one which has
// components missing -- unsealed, or deleted by a running node -- may be
// skipped when loading the sstables, so it doesn't stop the schema from being
// loaded from the rest.
std::pair<schema_ptr, fs::path> load_schema_from_named_sstables(const bpo::variables_map& app_config, db::config& cfg,
        std::string_view keyspace_name, std::string_view table_name) {
    if (!app_config.count("sstables")) {
        throw std::runtime_error("no sstables provided on the command-line");
    }
    const auto sstable_names = app_config["sstables"].as<std::vector<sstring>>();
    std::exception_ptr first_error;
    size_t unsealed = 0;
    size_t incomplete = 0;
    const auto ignore_unsealed_sstables = app_config.contains("ignore-unsealed-sstables");
    const auto ignore_incomplete_sstables = app_config.contains("ignore-incomplete-sstables");
    for (const auto& sst_name : sstable_names) {
        const auto sst_path = fs::path(sst_name);
        // the schema of an sstable which is skipped is not the one to use
        if (ignore_unsealed_sstables && sstable_path_is_unsealed(sst_path).get()) {
            ++unsealed;
            continue;
        }
        try {
            return {tools::load_schema_from_sstable(cfg, sst_path, keyspace_name, table_name).get(), sst_path};
        } catch (...) {
            auto ex = std::current_exception();
            if (!components_are_missing(ex)) {
                throw;
            }
            sst_log.debug("failed to load the schema from {}, its components are missing: {:t}", sst_name, ex);
            if (!first_error) {
                first_error = ex;
            }
            // the node can start deleting the sstable while it is being loaded
            if (ignore_unsealed_sstables && sstable_path_is_unsealed(sst_path).get()) {
                ++unsealed;
            } else if (ignore_incomplete_sstables) {
                ++incomplete;
            }
        }
    }
    // the same outcome as load_sstables() has, for the same sstables
    if (unsealed && unsealed + incomplete == sstable_names.size()) {
        throw no_sstables_left(sstable_names.size(), unsealed, incomplete);
    }
    std::rethrow_exception(first_error);
}

std::optional<schema_with_source> try_load_schema_from_user_provided_source(const bpo::variables_map& app_config, db::config& cfg) {
    sstring schema_source_opt;
    try {
        if (!app_config["schema-file"].defaulted()) {
            schema_source_opt = "schema-file";
            const auto schema_file_path = std::filesystem::path(app_config["schema-file"].as<sstring>());
            return schema_with_source{.schema = tools::load_one_schema_from_file(cfg, schema_file_path).get(),
                .source = schema_source_opt,
                .path = schema_file_path,
                .obtained_from = "--schema-file parameter"};
        }
        // All the below schema sources require this.
        const auto [keyspace_name, table_name] = get_keyspace_and_table_options(app_config);
        if (app_config.contains("system-schema")) {
            schema_source_opt = "system-schema";
            return schema_with_source{.schema = tools::load_system_schema(cfg, keyspace_name, table_name),
                .source = schema_source_opt,
                .obtained_from = "--system-schema parameter"};
        }
        if (app_config.contains("schema-tables")) {
            const auto path_with_source = obtain_data_dir(app_config, cfg);
            schema_source_opt = "schema-tables";
            return schema_with_source{.schema = tools::load_schema_from_schema_tables(cfg, path_with_source.path, keyspace_name, table_name).get(),
                .source= schema_source_opt,
                .path = path_with_source.path,
                .obtained_from = format("--schema-tables parameter (data-dir path obtained via {})", path_with_source.source)};
        }
        if (app_config.contains("sstable-schema")) {
            auto [schema, sst_path] = load_schema_from_named_sstables(app_config, cfg, keyspace_name, table_name);
            return schema_with_source{.schema = std::move(schema),
                .source= schema_source_opt,
                .path = std::move(sst_path),
                .obtained_from = "--sstable-schema parameter"};
        }
    } catch (const no_sstables_left&) {
        throw;
    } catch (...) {
        fmt::print(std::cerr, "error processing arguments: could not load schema via {}: {:t}\n", schema_source_opt, std::current_exception());
        return {};
    }
    // Should not happen, but if it does (we all know it will), let's at least have a message printed.
    fmt::print(std::cerr, "error processing arguments: could not load schema from known schema sources: unknown error\n");
    return {};
}

std::optional<schema_with_source> try_load_schema_autodetect(const bpo::variables_map& app_config, db::config& cfg) {
    try {
        const auto schema_file_path = std::filesystem::path(app_config["schema-file"].as<sstring>());
        return schema_with_source{.schema = tools::load_one_schema_from_file(cfg, schema_file_path).get(),
            .source = "schema-file",
            .path = schema_file_path,
            .obtained_from = "--schema-file parameters (default value)"};
    } catch (...) {
        sst_log.debug("Trying to read schema file from default location failed: {:t}", std::current_exception());
    }

    if (app_config.count("sstables")) {
        try {
            auto info = extract_from_sstable_path(app_config);
            return schema_with_source{.schema = tools::load_schema_from_schema_tables(cfg, info.data_dir_path, info.keyspace, info.table).get(),
                .source = "schema-tables",
                .path = info.data_dir_path,
                .obtained_from = format("sstable path ({})", info.sstable_path)};
        } catch (...) {
            sst_log.debug("Trying to find scylla data dir based on the sstable path failed: {:t}", std::current_exception());
        }
    } else {
        sst_log.debug("Trying to find scylla data dir based on sstable path failed: no sstable argument provided");
    }

    try {
        const auto [keyspace_name, table_name] = get_keyspace_and_table_options(app_config);
        const auto path_with_source = obtain_data_dir(app_config, cfg);
        return schema_with_source{.schema = tools::load_schema_from_schema_tables(cfg, path_with_source.path, keyspace_name, table_name).get(),
            .source = "schema-tables",
            .path = path_with_source.path,
            .obtained_from = format("data dir (obtained via {})", path_with_source.source)};
    } catch (...) {
        sst_log.debug("Trying to locate data dir failed: {:t}", std::current_exception());
    }

    try {
        sstring keyspace_name, table_name;
        try {
            std::tie(keyspace_name, table_name) = get_keyspace_and_table_options(app_config);
        } catch (std::invalid_argument&) {
            keyspace_name = "my_keyspace";
            table_name = "my_table";
        }
        auto [schema, sst_path] = load_schema_from_named_sstables(app_config, cfg, keyspace_name, table_name);
        return schema_with_source{.schema = std::move(schema),
            .source = "sstable's serialization header",
            .obtained_from = sst_path.native()};
    } catch (const no_sstables_left&) {
        throw;
    } catch (...) {
        sst_log.debug("Trying to load schema from the sstable itself failed: {:t}", std::current_exception());
    }

    fmt::print(std::cerr, "Failed to autodetect and load schema, try again with --logger-log-level scylla-sstable=debug to learn more or provide the schema source manually.\n"
            "If the schema is expected to come from the schema tables of a running node, they have to be on disk: nodetool flush system_schema\n");
    return {};
}

// An object storage path is not a local file, it cannot be a directory and it
// does not name a keyspace.
bool is_object_storage_path(const std::filesystem::path& path) {
    using osp = db::object_storage_endpoint_param;
    static const auto types = { osp::s3_type, osp::gs_type };
    return std::ranges::any_of(types, std::bind_front(&data_dictionary::is_object_storage_fqn, path));
}

// The argument which names a directory of sstables -- typically a table
// directory -- rather than an sstable, if that is what the tool was given.
//
// A single directory at a time: the sstables of a directory are enumerated as
// scylla enumerates them, which is neither something to mix with sstables named
// one by one, nor something to do for several tables at once, as they do not
// have to share a schema.
std::optional<sstring> get_sstable_directory_argument(const bpo::variables_map& app_config) {
    if (!app_config.count("sstables")) {
        return std::nullopt;
    }
    std::optional<sstring> directory;
    size_t files = 0;
    const auto ignore_unsealed_sstables = app_config.contains("ignore-unsealed-sstables");
    for (const auto& argument : app_config["sstables"].as<std::vector<sstring>>()) {
        if (is_object_storage_path(std::filesystem::path(argument))) {
            ++files;
            continue;
        }
        const auto ftype = file_type(argument, follow_symlink::yes).get();
        // the node deletes the temporary TOC of an sstable last, so it can be
        // all that is left of it, load_sstables() skips it
        if (!ftype && ignore_unsealed_sstables && sstable_path_is_unsealed(fs::path(argument)).get()) {
            ++files;
            continue;
        }
        if (!ftype) {
            // say so here: further down the line the path is only reported as a
            // schema which could not be autodetected, or as an sstable whose
            // components are missing
            throw std::invalid_argument(fmt::format("no such file or directory: {}", argument));
        }
        if (*ftype != directory_entry_type::directory) {
            ++files;
        } else if (directory) {
            throw std::invalid_argument(fmt::format("only a single directory of sstables can be processed at a time,"
                    " got {} and {}", *directory, argument));
        } else {
            directory = argument;
        }
    }
    if (directory && files) {
        throw std::invalid_argument("sstables arguments cannot be a mix of directories and sstable files, provide a"
                " single directory or a list of sstable files");
    }
    return directory;
}

// The sstables the given storage options hold, enumerated the way scylla
// enumerates them: a directory listing for local storage, the sstables registry
// of the node for a table living in object storage.
//
// Only sealed sstables are picked up. An sstable with components missing fails
// the scan, unless \p ignore_incomplete_sstables, in which case it is left out:
// the data dir of a running node is a moving target, the node can delete an
// sstable while the scan is running.
std::vector<sstables::shared_sstable> load_sstables_of_storage(schema_ptr schema, sstables::sstables_manager& sst_man,
        lw_shared_ptr<const data_dictionary::storage_options> storage_options, bool ignore_incomplete_sstables) {
    sstables::sstable_directory sst_dir(sst_man, schema, &schema->get_sharder(), std::move(storage_options),
            sstables::sstable_state::normal, default_io_error_handler_gen());
    auto flags = sstables::sstable_directory::process_flags::read_only();
    flags.skip_vanished_sstables = ignore_incomplete_sstables;
    flags.sstable_open_config.keep_cardinality_sketch = true;
    sst_dir.scan_sstable_dir().get();
    try {
        sst_dir.process_sstable_dir(flags).get();
    } catch (...) {
        if (components_are_missing(std::current_exception())) {
            throw_with_nested(std::runtime_error("found an sstable with components missing, it might have been deleted"
                    " while being loaded, pass --ignore-incomplete-sstables to leave such sstables out"));
        }
        throw;
    }
    return std::move(sst_dir.get_unsorted_sstables());
}

// The sstables of a directory -- typically the table directory of a node.
std::vector<sstables::shared_sstable> load_sstables_of_directory(schema_ptr schema, sstables::sstables_manager& sst_man,
        const std::filesystem::path& directory, bool ignore_incomplete_sstables) {
    return load_sstables_of_storage(schema, sst_man, make_lw_shared<const data_dictionary::storage_options>(
            data_dictionary::make_local_options(directory)), ignore_incomplete_sstables);
}

} // anonymous namespace

namespace tools {

std::vector<sstables::shared_sstable> load_sstables_of_table(schema_ptr schema, sstables::sstables_manager& sst_man,
        const db::config& dbcfg, const bpo::variables_map& app_config, reader_permit permit) {
    const auto keyspace = schema->ks_name();
    const auto table = schema->cf_name();
    const auto data_dir_path = find_data_dir(app_config, dbcfg);
    if (data_dir_path.empty()) {
        throw std::invalid_argument(fmt::format("cannot resolve the sstables of {}.{}: the scylla data dir is not"
                " known, provide it with --scylla-data-dir or --scylla-yaml-file", keyspace, table));
    }
    auto storage_options = tools::load_keyspace_storage_options(dbcfg, data_dir_path, keyspace, permit).get();
    if (!storage_options) {
        // a keyspace with no row in system_schema.scylla_keyspaces keeps its
        // sstables in the data dir
        storage_options = data_dictionary::make_local_options(
                get_table_directory(data_dir_path, keyspace, table).get());
    }
    sst_log.debug("resolving the sstables of {}.{} through its {} storage", keyspace, table,
            storage_options->type_string());

    if (auto* os = std::get_if<data_dictionary::storage_options::object_storage>(&storage_options->value);
            os && !os->location) {
        // The sstables of such a table are recorded in the registry under the
        // node owning them, so an unknown identity does not find fewer sstables,
        // it finds none. Say that, instead of reporting an empty table.
        if (!tools::load_local_node_info(dbcfg, data_dir_path, permit).get()) {
            throw std::invalid_argument(fmt::format("cannot resolve the sstables of {}.{}: they are recorded in the"
                    " sstables registry under the node owning {}, whose identity could not be read from system.local",
                    keyspace, table, data_dir_path));
        }
    }

    // the sstables of a table on object storage are enumerated from the
    // registry of the node, which is down, so serve it from its data dir
    sst_man.plug_sstables_registry(tools::make_offline_sstables_registry(dbcfg, data_dir_path, permit));
    auto unplug_registry = defer([&sst_man] noexcept { sst_man.unplug_sstables_registry(); });

    return load_sstables_of_storage(schema, sst_man,
            make_lw_shared<const data_dictionary::storage_options>(std::move(*storage_options)),
            app_config.contains("ignore-incomplete-sstables"));
}

} // namespace tools

namespace {

// The identity of the node whose data directory is being examined. A data dir
// which doesn't identify its node falls back to a made up identity, as every
// operation did before.
locator::host_id resolve_local_host_id(const bpo::variables_map& app_config, const db::config& dbcfg,
        reader_permit permit) {
    if (const auto data_dir_path = find_data_dir(app_config, dbcfg); !data_dir_path.empty()) {
        try {
            if (auto local_node = tools::load_local_node_info(dbcfg, data_dir_path, permit).get()) {
                sst_log.debug("the data dir {} belongs to node {}", data_dir_path, local_node->host_id);
                return local_node->host_id;
            }
        } catch (...) {
            sst_log.debug("failed to read the identity of the node owning {}: {:t}",
                    data_dir_path, std::current_exception());
        }
    }
    return locator::host_id::create_random_id();
}

// Whether the sstable is not sealed: its temporary TOC is there. Such an sstable
// is either still being written, or being deleted (the TOC is renamed back to
// the temporary TOC first), so the node owning it will delete it, should it
// restart. A directory scan leaves such sstables out, whether or not the TOC is
// there too. Only local sstables can be unsealed: object storage has no
// temporary TOC.
future<bool> is_unsealed(const sstables::shared_sstable& sst) {
    return file_exists(fmt::to_string(sst->get_filename(sstables::component_type::TemporaryTOC)));
}

struct loaded_sstables {
    std::vector<sstables::shared_sstable> sstables;
    // the sstables left out on request, see --ignore-unsealed-sstables and --ignore-incomplete-sstables
    size_t skipped_unsealed = 0;
    size_t skipped_incomplete = 0;
};

loaded_sstables load_sstables(schema_ptr schema, sstables::sstables_manager& sst_man, sstables::storage_manager& sstm,
        const std::vector<sstring>& sstable_names, bool ignore_incomplete_sstables, bool ignore_unsealed_sstables) {
    loaded_sstables res;
    auto& sstables = res.sstables;
    sstables.resize(sstable_names.size());

    parallel_for_each(sstable_names, [schema, &sst_man, &sstm, &sstable_names, &sstables, &res, ignore_incomplete_sstables,
            ignore_unsealed_sstables] (const sstring& sst_name) -> future<> {
        const auto i = std::distance(sstable_names.begin(), std::find(sstable_names.begin(), sstable_names.end(), sst_name));
        auto sst_path = std::filesystem::path(sst_name);

        if (const auto ftype_opt = co_await file_type(sst_path.c_str(), follow_symlink::yes)) {
            if (!ftype_opt) {
                throw std::invalid_argument(fmt::format("failed to determine type of file pointed to by provided sstable path {}", sst_path.c_str()));
            }
            if (*ftype_opt != directory_entry_type::regular) {
                throw std::invalid_argument(fmt::format("file pointed to by provided sstable path {} is not a regular file", sst_path.c_str()));
            }
        }


        using osp = db::object_storage_endpoint_param;
        static const auto os_types = { osp::s3_type, osp::gs_type };
        auto is_fqn = os_types | std::views::filter(std::bind_front(&data_dictionary::is_object_storage_fqn, sst_path));

        data_dictionary::storage_options options;
        std::optional<sstables::entry_descriptor> ed;

        if (!is_fqn.empty()) {
            auto type = is_fqn.front();
            auto endpoints = sstm.endpoints(type);
            if (endpoints.empty()) {
                throw std::invalid_argument(fmt::format(
                    "Unable to open SSTable in {}: AWS object storage configuration missing. Please provide a --scylla-yaml-file with "
                    "valid AWS object storage configuration."
                    , type
                ));
            }
            auto endpoint = endpoints.front();

            auto ed_result = sstables::parse_path(sst_path, schema->ks_name(), schema->cf_name());
            if (ed_result) {
                options = data_dictionary::make_object_storage_options(endpoint, sst_path);
                ed = std::move(*ed_result);
            } else {
                // Not the standard layout, so try the live one,
                // {prefix}/{sstable_id}/{component}.  Its object names carry no
                // version, generation or format for parse_path() to work with, so
                // the descriptor comes from the TOC object attributes below.
                // ed_result.error() describes the standard layout and would be a
                // misleading diagnosis here, so say what specifically does not
                // look like a live-layout path instead.
                std::string bucket;
                std::string object;
                if (!data_dictionary::object_storage_fqn_to_parts(sst_path, type, bucket, object)) {
                    sstables::throw_malformed_sstable_exception(fmt::format("Cannot parse {} object storage path {}", type, sst_name));
                }
                auto object_path = std::filesystem::path(object).lexically_normal();
                auto component = object_path.filename().string();
                auto parent = object_path.parent_path();
                auto sid_str = parent.filename().string();
                auto prefix = parent.parent_path();
                if (prefix.empty()) {
                    sstables::throw_malformed_sstable_exception(fmt::format(
                            "Expected a live object storage SSTable component path {{prefix}}/{{sstable_id}}/{{component}}, but {} has no prefix", sst_name));
                }
                // Parse the sstable id before going to the network: a path that does
                // not name one is not a live-layout path at all, and the TOC lookup
                // below would then fail with an unrelated error.
                auto sid_uuid = [&sid_str, &sst_name] {
                    try {
                        return utils::UUID(std::string_view(sid_str));
                    } catch (...) {
                        sstables::throw_malformed_sstable_exception(fmt::format(
                                "Expected an SSTable id in the live object storage path {}, but '{}' is not one: {}",
                                sst_name, sid_str, std::current_exception()));
                    }
                }();
                options = data_dictionary::make_object_storage_options(endpoint, type, bucket, prefix.string(), nullptr,
                        data_dictionary::storage_options::object_storage_layout::unified);

                auto toc_object = parent / "TOC.txt";
                auto attributes = co_await sstm.get_endpoint_client(endpoint)->get_object_metadata(sstables::object_name(bucket, toc_object.string()));
                auto version_it = attributes.find(sstring(sstables::object_storage_sstable_version_attribute));
                auto format_it = attributes.find(sstring(sstables::object_storage_sstable_format_attribute));
                if (version_it == attributes.end() || format_it == attributes.end()) {
                    throw std::invalid_argument(fmt::format(
                        "Unable to open live object-storage SSTable component {}: missing {} or {} object attribute on TOC.txt",
                        sst_name,
                        sstables::object_storage_sstable_version_attribute,
                        sstables::object_storage_sstable_format_attribute));
                }
                auto version = sstables::version_from_string(version_it->second);
                auto format = sstables::format_from_string(format_it->second);
                ed = sstables::entry_descriptor(sstables::generation_type(sid_uuid), sstables::sstable_id(sid_uuid),
                        version, format, sstables::sstable::component_from_sstring(version, component));
            }
        } else {
            auto ed_result = sstables::parse_path(sst_path, schema->ks_name(), schema->cf_name());
            if (!ed_result) {
                sstables::throw_malformed_sstable_exception(ed_result.error());
            }
            ed = std::move(*ed_result);
            std::exception_ptr canonical_ex;
            try {
                sst_path = std::filesystem::canonical(std::filesystem::path(sst_name));
            } catch (const std::filesystem::filesystem_error& e) {
                // the sstable can be deleted from under us, just like its components can
                if (e.code() != std::errc::no_such_file_or_directory) {
                    throw;
                }
                canonical_ex = std::current_exception();
            }
            if (canonical_ex) {
                // the node deletes the temporary TOC last, so the named component can be gone already
                if (ignore_unsealed_sstables && co_await sstable_path_is_unsealed(sst_path)) {
                    sst_log.warn("Skipping SSTable {}, it is not sealed", sst_name);
                    ++res.skipped_unsealed;
                    co_return;
                }
                if (ignore_incomplete_sstables) {
                    sst_log.warn("Skipping SSTable {}, it doesn't exist: {}", sst_name, canonical_ex);
                    ++res.skipped_incomplete;
                    co_return;
                }
                std::rethrow_exception(canonical_ex);
            }
            const auto dir_path = sst_path.parent_path();
            options = data_dictionary::make_local_options(dir_path);
        }
        const bool is_local = options.is_local_type();
        auto sst = sst_man.make_sstable(schema, sst_man.attach_table_storage(*schema, options), ed->generation, ed->sid, sstables::sstable_state::normal, ed->version, ed->format);

        // An unsealed sstable can have its TOC too, in which case it would load
        // fine, so look for the temporary TOC before loading.
        if (ignore_unsealed_sstables && is_local && co_await is_unsealed(sst)) {
            sst_log.warn("Skipping SSTable {}, it is not sealed", sst->get_filename());
            ++res.skipped_unsealed;
            co_return;
        }

        std::exception_ptr ex;
        try {
            auto open_cfg = sstables::sstable_open_config{
                .load_first_and_last_position_metadata = false,
                .keep_sharding_metadata = true,
                .keep_cardinality_sketch = true,
            };
            co_await sst->load(schema->get_sharder(), open_cfg);
        } catch (...) {
            ex = std::current_exception();
        }
        if (ex) {
            const auto incomplete = components_are_missing(ex);
            // An sstable without its TOC, but with its temporary TOC, is not
            // sealed, rather than incomplete. It also becomes unsealed while
            // being loaded, if the node starts deleting it meanwhile.
            const auto unsealed = incomplete && is_local && co_await is_unsealed(sst);
            if (unsealed && ignore_unsealed_sstables) {
                sst_log.warn("Skipping SSTable {}, it is not sealed", sst->get_filename());
                ++res.skipped_unsealed;
                co_return;
            }
            if (incomplete && ignore_incomplete_sstables) {
                sst_log.warn("Skipping SSTable {}, its components are missing: {:t}", sst->get_filename(), ex);
                ++res.skipped_incomplete;
                co_return;
            }
            // Print each individual error here since parallel_for_each
            // will propagate only one of them up the stack.
            auto msg = fmt::format("Could not load SSTable: {}{}", sst->get_filename(),
                    unsealed ? ", it is not sealed, pass --ignore-unsealed-sstables to skip it"
                    : incomplete ? ", its components are missing, pass --ignore-incomplete-sstables to skip it" : "");
            fmt::print(std::cerr, "{}: {:t}\n", msg, ex);
            try {
                std::rethrow_exception(ex);
            } catch (...) {
                throw_with_nested(std::runtime_error(msg));
            }
        }

        sstables[i] = std::move(sst);
    }).get();

    // the skipped sstables left a hole behind
    std::erase(sstables, nullptr);
    if (sstables.empty() && !res.skipped_unsealed) {
        // say so, instead of the operation reporting that no sstables were specified
        throw std::runtime_error("all the sstables are incomplete, there is nothing to process");
    }

    return res;
}

class consumer_wrapper {
public:
    using filter_type = std::function<bool(const dht::decorated_key&)>;
private:
    mutation_fragment_v2::kind _last_kind = mutation_fragment_v2::kind::partition_end;
    sstable_consumer& _consumer;
    filter_type _filter;
public:
    consumer_wrapper(sstable_consumer& consumer, filter_type filter)
        : _consumer(consumer), _filter(std::move(filter)) {
    }
    mutation_fragment_v2::kind last_kind() const {
        return _last_kind;
    }
    future<stop_iteration> operator()(mutation_fragment_v2&& mf) {
        sst_log.trace("consume {}", mf.mutation_fragment_kind());
        if (mf.is_partition_start() && _filter && !_filter(mf.as_partition_start().key())) {
            return make_ready_future<stop_iteration>(stop_iteration::yes);
        }
        _last_kind = mf.mutation_fragment_kind();
        return std::move(mf).consume(_consumer);
    }
};

} // anonymous namespace

namespace tools {

output_format get_output_format_from_options(const bpo::variables_map& opts, output_format default_format) {
    if (auto it = opts.find("output-format"); it != opts.end()) {
        const auto& value = it->second.as<std::string>();
        if (value == "text") {
            return output_format::text;
        } else if (value == "json") {
            return output_format::json;
        } else {
            throw std::invalid_argument(fmt::format("invalid value for dump option output-format: {}", value));
        }
    }
    return default_format;
}

} // namespace tools

namespace {

enum class input_format {
    cql, json
};

input_format get_input_format_from_options(const bpo::variables_map& opts, input_format default_format) {
    if (auto it = opts.find("input-format"); it != opts.end()) {
        const auto& value = it->second.as<std::string>();
        if (value == "cql") {
            return input_format::cql;
        } else if (value == "json") {
            return input_format::json;
        } else {
            throw std::invalid_argument(fmt::format("invalid value for option input-format: {}", value));
        }
    }
    return default_format;
}

} // anonymous namespace

namespace tools {

void mutation_fragment_stream_json_writer::write(const clustering_row& cr) {
    writer().StartObject();
    writer().Key("type");
    writer().String("clustering-row");
    writer().Key("key");
    writer().DataKey(_writer.schema(), cr.key());
    if (cr.tomb()) {
        writer().Key("tombstone");
        _writer.write(cr.tomb().regular());
        writer().Key("shadowable_tombstone");
        _writer.write(cr.tomb().shadowable().tomb());
    }
    if (!cr.marker().is_missing()) {
        writer().Key("marker");
        _writer.write(cr.marker());
    }
    writer().Key("columns");
    _writer.write(cr.cells(), column_kind::regular_column);
    writer().EndObject();
}

void mutation_fragment_stream_json_writer::write(const range_tombstone_change& rtc) {
    writer().StartObject();
    writer().Key("type");
    writer().String("range-tombstone-change");
    const auto pos = rtc.position();
    if (pos.has_key()) {
        writer().Key("key");
        writer().DataKey(_writer.schema(), pos.key());
    }
    writer().Key("weight");
    writer().Int(static_cast<int>(pos.get_bound_weight()));
    writer().Key("tombstone");
    _writer.write(rtc.tombstone());
    writer().EndObject();
}

void mutation_fragment_stream_json_writer::start_stream() {
    writer().StartStream();
}

void mutation_fragment_stream_json_writer::start_sstable(const sstables::sstable* const sst) {
    if (sst) {
        writer().Key(fmt::to_string(sst->get_filename()));
    } else {
        writer().Key("anonymous");
    }
    writer().StartArray();
}

void mutation_fragment_stream_json_writer::start_partition(const partition_start& ps) {
    const auto& dk = ps.key();
    _clustering_array_created = false;

    writer().StartObject();

    writer().Key("key");
    writer().DataKey(_writer.schema(), dk.key(), dk.token());

    if (ps.partition_tombstone()) {
        writer().Key("tombstone");
        _writer.write(ps.partition_tombstone());
    }
}

void mutation_fragment_stream_json_writer::partition_element(const static_row& sr) {
    writer().Key("static_row");
    _writer.write(sr.cells(), column_kind::static_column);
}

void mutation_fragment_stream_json_writer::partition_element(const clustering_row& cr) {
    if (!_clustering_array_created) {
        writer().Key("clustering_elements");
        writer().StartArray();
        _clustering_array_created = true;
    }
    write(cr);
}

void mutation_fragment_stream_json_writer::partition_element(const range_tombstone_change& rtc) {
    if (!_clustering_array_created) {
        writer().Key("clustering_elements");
        writer().StartArray();
        _clustering_array_created = true;
    }
    write(rtc);
}

void mutation_fragment_stream_json_writer::end_partition() {
    if (_clustering_array_created) {
        writer().EndArray();
    }
    writer().EndObject();
}

void mutation_fragment_stream_json_writer::end_sstable() {
    writer().EndArray();
}

void mutation_fragment_stream_json_writer::end_stream() {
    writer().EndStream();
}

} // namespace tools

namespace {

class dumping_consumer : public sstable_consumer {
    class text_dumper : public sstable_consumer {
        const schema& _schema;
    public:
        explicit text_dumper(const schema& s) : _schema(s) { }
        virtual future<> consume_stream_start() override {
            fmt::print("{{stream_start}}\n");
            return make_ready_future<>();
        }
        virtual future<stop_iteration> consume_sstable_start(const sstables::sstable* const sst) override {
            fmt::print("{{sstable_start{}}}\n", sst ? fmt::format(": filename {}", sst->get_filename()) : "");
            return make_ready_future<stop_iteration>(stop_iteration::no);
        }
        virtual future<stop_iteration> consume(partition_start&& ps) override {
            fmt::print("{}\n", ps);
            return make_ready_future<stop_iteration>(stop_iteration::no);
        }
        virtual future<stop_iteration> consume(static_row&& sr) override {
            fmt::print("{}\n", static_row::printer(_schema, sr));
            return make_ready_future<stop_iteration>(stop_iteration::no);
        }
        virtual future<stop_iteration> consume(clustering_row&& cr) override {
            fmt::print("{}\n", clustering_row::printer(_schema, cr));
            return make_ready_future<stop_iteration>(stop_iteration::no);
        }
        virtual future<stop_iteration> consume(range_tombstone_change&& rtc) override {
            fmt::print("{}\n", rtc);
            return make_ready_future<stop_iteration>(stop_iteration::no);
        }
        virtual future<stop_iteration> consume(partition_end&& pe) override {
            fmt::print("{{partition_end}}\n");
            return make_ready_future<stop_iteration>(stop_iteration::no);
        }
        virtual future<stop_iteration> consume_sstable_end() override {
            fmt::print("{{sstable_end}}\n");
            return make_ready_future<stop_iteration>(stop_iteration::no);
        }
        virtual future<> consume_stream_end() override {
            fmt::print("{{stream_end}}\n");
            return make_ready_future<>();
        }
    };
    class json_dumper : public sstable_consumer {
        tools::mutation_fragment_stream_json_writer _writer;
    public:
        explicit json_dumper(const schema& s) : _writer(s) {}
        virtual future<> consume_stream_start() override {
            _writer.start_stream();
            return make_ready_future<>();
        }
        virtual future<stop_iteration> consume_sstable_start(const sstables::sstable* const sst) override {
            _writer.start_sstable(sst);
            return make_ready_future<stop_iteration>(stop_iteration::no);
        }
        virtual future<stop_iteration> consume(partition_start&& ps) override {
            _writer.start_partition(ps);
            return make_ready_future<stop_iteration>(stop_iteration::no);
        }
        virtual future<stop_iteration> consume(static_row&& sr) override {
            _writer.partition_element(sr);
            return make_ready_future<stop_iteration>(stop_iteration::no);
        }
        virtual future<stop_iteration> consume(clustering_row&& cr) override {
            _writer.partition_element(cr);
            return make_ready_future<stop_iteration>(stop_iteration::no);
        }
        virtual future<stop_iteration> consume(range_tombstone_change&& rtc) override {
            _writer.partition_element(rtc);
            return make_ready_future<stop_iteration>(stop_iteration::no);
        }
        virtual future<stop_iteration> consume(partition_end&& pe) override {
            _writer.end_partition();
            return make_ready_future<stop_iteration>(stop_iteration::no);
        }
        virtual future<stop_iteration> consume_sstable_end() override {
            _writer.end_sstable();
            return make_ready_future<stop_iteration>(stop_iteration::no);
        }
        virtual future<> consume_stream_end() override {
            _writer.end_stream();
            return make_ready_future<>();
        }
    };

private:
    schema_ptr _schema;
    std::unique_ptr<sstable_consumer> _consumer;

public:
    explicit dumping_consumer(schema_ptr s, reader_permit, const bpo::variables_map& opts) : _schema(std::move(s)) {
        _consumer = std::make_unique<text_dumper>(*_schema);
        switch (get_output_format_from_options(opts, output_format::text)) {
            case output_format::text:
                _consumer = std::make_unique<text_dumper>(*_schema);
                break;
            case output_format::json:
                _consumer = std::make_unique<json_dumper>(*_schema);
                break;
        }
    }
    virtual future<> consume_stream_start() override { return _consumer->consume_stream_start(); }
    virtual future<stop_iteration> consume_sstable_start(const sstables::sstable* const sst) override { return _consumer->consume_sstable_start(sst); }
    virtual future<stop_iteration> consume(partition_start&& ps) override { return _consumer->consume(std::move(ps)); }
    virtual future<stop_iteration> consume(static_row&& sr) override { return _consumer->consume(std::move(sr)); }
    virtual future<stop_iteration> consume(clustering_row&& cr) override { return _consumer->consume(std::move(cr)); }
    virtual future<stop_iteration> consume(range_tombstone_change&& rtc) override { return _consumer->consume(std::move(rtc)); }
    virtual future<stop_iteration> consume(partition_end&& pe) override { return _consumer->consume(std::move(pe)); }
    virtual future<stop_iteration> consume_sstable_end() override { return _consumer->consume_sstable_end(); }
    virtual future<> consume_stream_end() override { return _consumer->consume_stream_end(); }
};

stop_iteration consume_reader(mutation_reader rd, sstable_consumer& consumer, sstables::sstable* sst, const partition_set& partitions, bool no_skips) {
    auto close_rd = deferred_close(rd);
    if (consumer.consume_sstable_start(sst).get() == stop_iteration::yes) {
        return consumer.consume_sstable_end().get();
    }
    bool skip_partition = false;
    consumer_wrapper::filter_type filter;
    if (!partitions.empty()) {
        filter = [&] (const dht::decorated_key& key) {
            const auto pass = partitions.contains(key);
            sst_log.trace("filter({})={}", key, pass);
            skip_partition = !pass;
            return pass;
        };
    }
    auto wrapper = consumer_wrapper(consumer, filter);
    while (!rd.is_end_of_stream()) {
        skip_partition = false;
        rd.consume_pausable(std::ref(wrapper)).get();
        sst_log.trace("consumer paused, skip_partition={}", skip_partition);
        if (!rd.is_end_of_stream() && !skip_partition) {
            if (wrapper.last_kind() == mutation_fragment_v2::kind::partition_end) {
                sst_log.trace("consumer returned stop_iteration::yes for partition end, stopping");
                break;
            }
            if (wrapper(mutation_fragment_v2(*rd.schema(), rd.permit(), partition_end{})).get() == stop_iteration::yes) {
                sst_log.trace("consumer returned stop_iteration::yes for synthetic partition end, stopping");
                break;
            }
            skip_partition = true;
        }
        if (skip_partition) {
            if (no_skips) {
                mutation_fragment_v2_opt mfopt;
                while ((mfopt = rd().get()) && !mfopt->is_end_of_partition());
            } else {
                rd.next_partition().get();
            }
        }
    }
    return consumer.consume_sstable_end().get();
}

void consume_sstables(schema_ptr schema, reader_permit permit, std::vector<sstables::shared_sstable> sstables, bool merge, bool use_full_scan_reader,
        std::function<stop_iteration(mutation_reader&, sstables::sstable*)> reader_consumer) {
    sst_log.trace("consume_sstables(): {} sstables, merge={}, use_full_scan_reader={}", sstables.size(), merge, use_full_scan_reader);
    if (merge) {
        std::vector<mutation_reader> readers;
        readers.reserve(sstables.size());
        for (const auto& sst : sstables) {
            if (use_full_scan_reader) {
                readers.emplace_back(sst->make_full_scan_reader(schema, permit));
            } else {
                readers.emplace_back(sst->make_reader(schema, permit, query::full_partition_range, schema->full_slice()));
            }
        }
        auto rd = make_combined_reader(schema, permit, std::move(readers));

        reader_consumer(rd, nullptr);
    } else {
        for (const auto& sst : sstables) {
            auto rd = use_full_scan_reader
                ? sst->make_full_scan_reader(schema, permit)
                : sst->make_reader(schema, permit, query::full_partition_range, schema->full_slice());

            if (reader_consumer(rd, sst.get()) == stop_iteration::yes) {
                break;
            }
        }
    }
}

class scylla_sstable_compaction_group_view : public compaction::compaction_group_view {
    struct dummy_compaction_backlog_tracker : public compaction::compaction_backlog_tracker::impl {
        virtual void replace_sstables(const std::vector<sstables::shared_sstable>& old_ssts, const std::vector<sstables::shared_sstable>& new_ssts) override { }
        virtual double backlog(const compaction::compaction_backlog_source& src, const compaction::compaction_backlog_tracker::ongoing_writes& ow, const compaction::compaction_backlog_tracker::ongoing_compactions& oc) const override { return 0.0; }
        virtual compaction::compaction_rates rates(const compaction::compaction_backlog_source& src) const override { return compaction::achieved_compaction_rates(src); }
    };

private:
    schema_ptr _schema;
    reader_permit _permit;
    sstables::sstables_manager& _sst_man;
    std::string _output_dir;
    sstables::sstable_set _main_set;
    sstables::sstable_set _maintenance_set;
    std::vector<sstables::shared_sstable> _compacted_undeleted_sstables;
    mutable compaction::compaction_strategy _compaction_strategy;
    compaction::compaction_strategy_state _compaction_strategy_state;
    tombstone_gc_state _tombstone_gc_state;
    compaction::compaction_backlog_tracker _backlog_tracker;
    std::string _group_id;
    condition_variable _staging_done_condition;
    mutable sstable_generation_generator _generation_generator;

private:
    sstables::shared_sstable do_make_sstable() const {
        const auto format = sstables::sstable_format_types::big;
        const auto version = _sst_man.get_preferred_sstable_version();
        auto generation = _generation_generator();
        auto sst_name = sstables::sstable::filename(_output_dir, _schema->ks_name(), _schema->cf_name(), version, generation, format, component_type::Data);
        if (file_exists(sst_name).get()) {
            throw std::runtime_error(fmt::format("cannot create output sstable {}, file already exists", sst_name));
        }
        auto local = data_dictionary::make_local_options(_output_dir);
        return _sst_man.make_sstable(_schema, _sst_man.attach_table_storage(*_schema, local), generation, sstables::sstable_state::normal, version, format);
    }
    sstables::sstable_writer_config do_configure_writer(sstring origin) const {
        return _sst_man.configure_writer(std::move(origin));
    }

public:
    scylla_sstable_compaction_group_view(schema_ptr schema, reader_permit permit, sstables::sstables_manager& sst_man, std::string output_dir)
        : _schema(std::move(schema))
        , _permit(std::move(permit))
        , _sst_man(sst_man)
        , _output_dir(std::move(output_dir))
        , _main_set(sstables::make_partitioned_sstable_set(_schema))
        , _maintenance_set(sstables::make_partitioned_sstable_set(_schema))
        , _compaction_strategy(compaction::make_compaction_strategy(_schema->compaction_strategy(), _schema->compaction_strategy_options()))
        , _compaction_strategy_state(compaction::compaction_strategy_state::make(_compaction_strategy))
        , _tombstone_gc_state(tombstone_gc_state::no_gc())
        , _backlog_tracker(std::make_unique<dummy_compaction_backlog_tracker>())
        , _group_id("dummy-group")
        , _generation_generator()
    { }
    virtual dht::token_range token_range() const noexcept override { return dht::token_range::make(dht::first_token(), dht::last_token()); }
    virtual const schema_ptr& schema() const noexcept override { return _schema; }
    virtual unsigned min_compaction_threshold() const noexcept override { return _schema->min_compaction_threshold(); }
    virtual std::optional<std::chrono::seconds> scrub_period() const noexcept override { return std::nullopt; }
    virtual unsigned effective_compaction_min_threshold() const noexcept override { return compaction::effective_min_threshold(min_compaction_threshold(), false); }
    virtual future<lw_shared_ptr<const sstables::sstable_set>> main_sstable_set() const override { co_return make_lw_shared<const sstables::sstable_set>(_main_set); }
    virtual future<lw_shared_ptr<const sstables::sstable_set>> maintenance_sstable_set() const override { co_return make_lw_shared<const sstables::sstable_set>(_maintenance_set); }
    lw_shared_ptr<const sstables::sstable_set> sstable_set_for_tombstone_gc(const ::schema&) const override { return make_lw_shared<const sstables::sstable_set>(_main_set); }
    virtual bool skip_memtable_for_tombstone_gc(const ::schema&) const noexcept override { return false; }
    virtual std::unordered_set<sstables::shared_sstable> fully_expired_sstables(const std::vector<sstables::shared_sstable>& sstables, gc_clock::time_point compaction_time) const override { return {}; }
    virtual const std::vector<sstables::shared_sstable>& compacted_undeleted_sstables() const noexcept override { return _compacted_undeleted_sstables; }
    virtual compaction::compaction_strategy& get_compaction_strategy() const noexcept override { return _compaction_strategy; }
    virtual compaction::compaction_strategy_state& get_compaction_strategy_state() noexcept override { return _compaction_strategy_state; }
    virtual reader_permit make_compaction_reader_permit() const override { return _permit; }
    virtual sstables::sstables_manager& get_sstables_manager() noexcept override { return _sst_man; }
    virtual sstables::shared_sstable make_sstable(sstables::sstable_state) const override { return do_make_sstable(); }
    virtual sstables::shared_sstable make_sstable(sstables::sstable_state, sstables::sstable_version_types) const override { return do_make_sstable(); }
    virtual sstables::sstable_writer_config configure_writer(sstring origin) const override { return do_configure_writer(std::move(origin)); }
    virtual api::timestamp_type min_memtable_timestamp() const override { return api::min_timestamp; }
    virtual api::timestamp_type min_memtable_live_timestamp() const override { return api::min_timestamp; }
    virtual api::timestamp_type min_memtable_live_row_marker_timestamp() const override { return api::min_timestamp; }
    virtual bool memtable_has_key(const dht::decorated_key& key) const override { return false; }
    virtual future<> on_compaction_completion(compaction::compaction_completion_desc desc, sstables::offstrategy offstrategy) override { return make_ready_future<>(); }
    virtual future<> set_run_identifier(std::vector<sstables::shared_sstable> sstables, sstables::run_id run_identifier) override {
        // The main set holds no sstables to index by run identifier.
        for (auto& sst : sstables) {
            sst->set_run_identifier(run_identifier);
        }
        return make_ready_future<>();
    }
    virtual bool is_auto_compaction_disabled_by_user() const noexcept override { return false; }
    virtual bool tombstone_gc_enabled() const noexcept override { return false; }
    virtual tombstone_gc_state get_tombstone_gc_state() const noexcept override { return _tombstone_gc_state; }
    virtual compaction::compaction_backlog_tracker& get_backlog_tracker() override { return _backlog_tracker; }
    virtual const std::string get_group_id() const noexcept override { return _group_id; }
    void add_compacted_bytes(uint64_t) noexcept override {}
    virtual seastar::condition_variable& get_staging_done_condition() noexcept override { return _staging_done_condition; }
    dht::token_range get_token_range_after_split(const dht::token& t) const noexcept override { return dht::token_range(); }
    int64_t get_sstables_repaired_at() const noexcept override { return 0; }
};

void validate_output_dir(std::filesystem::path output_dir) {
    open_file_dma(output_dir.native(), open_flags::ro).get();
}

void validate_operation(schema_ptr schema, reader_permit permit, const std::vector<sstables::shared_sstable>& sstables,
        sstables::sstables_manager& sst_man, const db::config&, const bpo::variables_map& vm) {
    if (sstables.empty()) {
        throw std::invalid_argument("no sstables specified on the command line");
    }

    abort_source abort;
    // Collect JSON output and print after validation is done, to prevent
    // interleaving with error messages from validation.
    std::stringstream json_output_stream;
    json_writer writer(json_output_stream);
    writer.StartStream();
    for (const auto& sst : sstables) {
        const auto errors = sst->validate(permit, abort, [] (sstring what) { sst_log.info("{}", what); }).get();
        writer.Key(fmt::to_string(sst->get_filename()));
        writer.StartObject();
        writer.Key("errors");
        writer.Uint64(errors);
        writer.Key("valid");
        writer.Bool(errors == 0);
        writer.EndObject();
    }
    writer.EndStream();
    fmt::print(std::cout, "{}", json_output_stream.view());
}

void scrub_operation(schema_ptr schema, reader_permit permit, const std::vector<sstables::shared_sstable>& sstables,
        sstables::sstables_manager& sst_man, const db::config&, const bpo::variables_map& vm) {
    static const std::vector<std::pair<std::string, compaction::compaction_type_options::scrub::mode>> scrub_modes{
        {"abort", compaction::compaction_type_options::scrub::mode::abort},
        {"skip", compaction::compaction_type_options::scrub::mode::skip},
        {"segregate", compaction::compaction_type_options::scrub::mode::segregate},
        {"validate", compaction::compaction_type_options::scrub::mode::validate},
    };

    if (sstables.empty()) {
        throw std::invalid_argument("no sstables specified on the command line");
    }
    compaction::compaction_type_options::scrub::mode scrub_mode;
    {
        if (!vm.count("scrub-mode")) {
            throw std::invalid_argument("missing mandatory command-line argument --scrub-mode");
        }
        const auto mode_name = vm["scrub-mode"].as<std::string>();
        auto mode_it = std::ranges::find_if(scrub_modes, [&mode_name] (const std::pair<std::string, compaction::compaction_type_options::scrub::mode>& v) {
            return v.first == mode_name;
        });
        if (mode_it == scrub_modes.end()) {
            throw std::invalid_argument(fmt::format("invalid scrub-mode: {}", mode_name));
        }
        scrub_mode = mode_it->second;
    }
    auto output_dir = vm["output-dir"].as<std::string>();
    if (scrub_mode != compaction::compaction_type_options::scrub::mode::validate) {
        validate_output_dir(output_dir);
    }

    scylla_sstable_compaction_group_view compaction_group_view(schema, permit, sst_man, output_dir);

    auto compaction_descriptor = compaction::compaction_descriptor(std::move(sstables));
    compaction_descriptor.options = compaction::compaction_type_options::make_scrub(scrub_mode, compaction::compaction_type_options::scrub::quarantine_invalid_sstables::no, compaction::compaction_type_options::scrub::drop_unfixable_sstables::no, compaction::compaction_type_options::scrub::update_scrub_time::no);
    compaction_descriptor.creator = [&compaction_group_view] (shard_id) { return compaction_group_view.make_sstable(sstables::sstable_state::normal); };
    compaction_descriptor.replacer = [] (compaction::compaction_completion_desc) { };
    compaction_descriptor.gc_state = compaction_group_view.get_tombstone_gc_state();

    auto compaction_data = compaction::compaction_data{};

    compaction::compaction_progress_monitor progress_monitor;
    compaction::compact_sstables(std::move(compaction_descriptor), compaction_data, compaction_group_view, progress_monitor).get();
}

void write_index_component(schema_ptr schema, reader_permit permit, const sstables::shared_sstable& sst, json_writer& writer) {
    auto idx_reader = sst->make_index_reader(permit);
    auto close_idx_reader = deferred_close(*idx_reader);

    writer.StartArray();

    while (!idx_reader->eof()) {
        idx_reader->read_partition_data().get();
        auto pos = idx_reader->sstable_positions().start;
        auto pkey = idx_reader->get_partition_key();

        writer.StartObject();
        if (pkey) {
            writer.Key("key");
            writer.DataKey(*schema, *pkey);
        }
        writer.Key("pos");
        if (pos.is_physical()) {
            // Physical positions (used by compressed sstables) are a
            // (chunk_position, extent_hint, offset_within_chunk) tuple rather
            // than a single logical offset, so emit them as an object.
            auto ph = pos.as_physical();
            writer.StartObject();
            writer.Key("chunk_position");
            writer.Uint64(ph.chunk_position);
            writer.Key("extent_hint");
            writer.Uint64(ph.extent_hint);
            writer.Key("offset_within_chunk");
            writer.Uint64(ph.offset_within_chunk);
            writer.EndObject();
        } else {
            writer.Uint64(pos.to_logical());
        }
        writer.EndObject();

        idx_reader->advance_to_next_partition().get();
    }
    writer.EndArray();
}

void dump_index_operation(schema_ptr schema, reader_permit permit, const std::vector<sstables::shared_sstable>& sstables,
        sstables::sstables_manager& sst_man, const db::config&, const bpo::variables_map&) {
    if (sstables.empty()) {
        throw std::invalid_argument("no sstables specified on the command line");
    }

    json_writer writer;
    writer.StartStream();
    for (auto& sst : sstables) {
        writer.Key(fmt::to_string(sst->get_filename()));
        write_index_component(schema, permit, sst, writer);
    }
    writer.EndStream();
}

template <typename Integer>
sstring disk_string_to_string(const sstables::disk_string<Integer>& ds) {
    return sstring(ds.value.begin(), ds.value.end());
}

void write_compression_info_component(const sstables::shared_sstable& sst, json_writer& writer) {
    const auto& compression = sst->get_compression();

    writer.StartObject();
    writer.Key("name");
    writer.String(disk_string_to_string(compression.name));
    writer.Key("options");
    writer.StartObject();
    for (const auto& opt : compression.options.elements) {
        writer.Key(disk_string_to_string(opt.key));
        writer.String(disk_string_to_string(opt.value));
    }
    writer.EndObject();
    writer.Key("chunk_len");
    writer.Uint(compression.uncompressed_chunk_length());
    writer.Key("data_len");
    writer.Uint64(compression.data_len);
    if (sst->uses_physical_positions()) {
        // CompressionInfo.db of `mu` stores only a random sample of the chunk offsets.
        writer.Key("sampling_denominator");
        writer.Uint(compression.sampling_denominator());
        writer.Key("sampled_offsets");
    } else {
        writer.Key("offsets");
    }
    writer.StartArray();
    sst->for_each_compression_offset([&writer] (uint64_t offset) {
        writer.Uint64(offset);
    }).get();
    writer.EndArray();
    writer.EndObject();
}

void dump_compression_info_operation(schema_ptr schema, reader_permit permit, const std::vector<sstables::shared_sstable>& sstables,
        sstables::sstables_manager& sst_man, const db::config&, const bpo::variables_map&) {
    if (sstables.empty()) {
        throw std::invalid_argument("no sstables specified on the command line");
    }

    json_writer writer;
    writer.StartStream();
    for (auto& sst : sstables) {
        writer.Key(fmt::to_string(sst->get_filename()));
        write_compression_info_component(sst, writer);
    }
    writer.EndStream();
}

void write_summary_component(schema_ptr schema, const sstables::shared_sstable& sst, json_writer& writer) {
    auto& summary = sst->get_summary();

    writer.StartObject();

    writer.Key("header");
    writer.StartObject();
    writer.Key("min_index_interval");
    writer.Uint64(summary.header.min_index_interval);
    writer.Key("size");
    writer.Uint64(summary.header.size);
    writer.Key("memory_size");
    writer.Uint64(summary.header.memory_size);
    writer.Key("sampling_level");
    writer.Uint64(summary.header.sampling_level);
    writer.Key("size_at_full_sampling");
    writer.Uint64(summary.header.size_at_full_sampling);
    writer.EndObject();

    writer.Key("positions");
    writer.StartArray();
    for (const auto& pos : summary.positions) {
        writer.Uint64(pos);
    }
    writer.EndArray();

    writer.Key("entries");
    writer.StartArray();
    for (const auto& e : summary.entries) {
        writer.StartObject();

        auto pkey = e.get_key().to_partition_key(*schema);
        writer.Key("key");
        writer.DataKey(*schema, pkey, e.get_token());
        writer.Key("position");
        writer.Uint64(e.position);

        writer.EndObject();
    }
    writer.EndArray();

    auto first_key = dht::decorate_key(*schema, sstables::key_view(summary.first_key.value).to_partition_key(*schema));
    writer.Key("first_key");
    writer.DataKey(*schema, first_key);

    auto last_key = dht::decorate_key(*schema, sstables::key_view(summary.last_key.value).to_partition_key(*schema));
    writer.Key("last_key");
    writer.DataKey(*schema, last_key);

    writer.EndObject();
}

void dump_summary_operation(schema_ptr schema, reader_permit permit, const std::vector<sstables::shared_sstable>& sstables,
        sstables::sstables_manager& sst_man, const db::config&, const bpo::variables_map&) {
    if (sstables.empty()) {
        throw std::invalid_argument("no sstables specified on the command line");
    }

    json_writer writer;
    writer.StartStream();
    for (auto& sst : sstables) {
        writer.Key(fmt::to_string(sst->get_filename()));
        write_summary_component(schema, sst, writer);
    }
    writer.EndStream();
}

class json_dumper {
    json_writer& _writer;
    sstables::sstable_version_types _version;
    std::function<std::string_view(const void* const)> _name_resolver;
    std::function<sstring(const void* const, bytes_view)> _disk_string_converter;

public:
    static sstring default_disk_string_converter(const void* const, bytes_view value) {
        return sstring(value.begin(), value.end());
    }

private:
    void visit(const void* const field, int8_t val) { _writer.Int(val); }
    void visit(const void* const field, uint8_t val) { _writer.Uint(val); }
    void visit(const void* const field, int val) { _writer.Int(val); }
    void visit(const void* const field, unsigned val) { _writer.Uint(val); }
    void visit(const void* const field, int64_t val) { _writer.Int64(val); }
    void visit(const void* const field, uint64_t val) { _writer.Uint64(val); }
    void visit(const void* const field, double val) {
        if (std::isnan(val)) {
            _writer.String("NaN");
        } else {
            _writer.Double(val);
        }
    }

    template <typename Integer>
    void visit(const void* const field, const sstables::disk_string<Integer>& val) {
        _writer.String(_disk_string_converter(field, val.value));
    }

    template <typename Contents>
    void visit(const void* const field, const std::optional<Contents>& val) {
        if (bool(val)) {
            visit(field, *val);
        } else {
            _writer.Null();
        }
    }

    template <typename Integer, typename T>
    void visit(const void* const field, const sstables::disk_array<Integer, T>& val) {
        _writer.StartArray();
        for (const auto& elem : val.elements) {
            visit(field, elem);
        }
        _writer.EndArray();
    }

    void visit(const void* const field, const sstables::disk_string_vint_size& val) {
        _writer.String(_disk_string_converter(field, val.value));
    }

    template <typename T>
    void visit(const void* const field, const sstables::disk_array_vint_size<T>& val) {
        _writer.StartArray();
        for (const auto& elem : val.elements) {
            visit(field, elem);
        }
        _writer.EndArray();
    }

    void visit(const void* const field, const utils::estimated_histogram& val) {
        _writer.StartArray();
        for (size_t i = 0; i < val.buckets.size(); i++) {
            _writer.StartObject();
            _writer.Key("offset");
            _writer.Int64(val.bucket_offsets[i == 0 ? 0 : i - 1]);
            _writer.Key("value");
            _writer.Int64(val.buckets[i]);
            _writer.EndObject();
        }
        _writer.EndArray();
    }

    void visit(const void* const field, const utils::streaming_histogram& val) {
        _writer.StartObject();
        for (const auto& [k, v] : val.bin) {
            _writer.Key(format("{}", k));
            _writer.Uint64(v);
        }
        _writer.EndObject();
    }

    void visit(const void* const field, const db::replay_position& val) {
        _writer.StartObject();
        _writer.Key("id");
        _writer.Uint64(val.id);
        _writer.Key("pos");
        _writer.Uint(val.pos);
        _writer.EndObject();
    }

    void visit(const void* const field, const sstables::commitlog_interval& val) {
        _writer.StartObject();
        _writer.Key("start");
        visit(field, val.start);
        _writer.Key("end");
        visit(field, val.end);
        _writer.EndObject();
    }

    void visit(const void* const field, const utils::UUID& uuid) {
        _writer.String(fmt::to_string(uuid));
    }

    template <typename Tag>
    void visit(const void* const field, const utils::tagged_uuid<Tag>& id) {
        visit(field, id.uuid());
    }

    template <typename Integer>
    void visit(const void* const field, const sstables::vint<Integer>& val) {
        visit(field, val.value);
    }

    void visit(const void* const field, const sstables::serialization_header::column_desc& val) {
        auto prev_name_resolver = std::exchange(_name_resolver, [&val] (const void* const field) {
            if (field == &val.name) { return "name"; }
            else if (field == &val.type_name) { return "type_name"; }
            else { throw std::invalid_argument("invalid field offset"); }
        });

        _writer.StartObject();
        const_cast<sstables::serialization_header::column_desc&>(val).describe_type(_version, std::ref(*this));
        _writer.EndObject();

        _name_resolver = std::move(prev_name_resolver);
    }

    json_dumper(json_writer& writer, sstables::sstable_version_types version, std::function<std::string_view(const void* const)> name_resolver,
        std::function<sstring(const void* const, bytes_view string)> disk_string_converter)
        : _writer(writer), _version(version), _name_resolver(std::move(name_resolver)), _disk_string_converter(std::move(disk_string_converter)) {
    }

public:
    template <typename Arg1>
    void operator()(Arg1& arg1) {
        _writer.Key(_name_resolver(&arg1));
        visit(&arg1, arg1);
    }

    template <typename Arg1, typename... Arg>
    void operator()(Arg1& arg1, Arg&... arg) {
        _writer.Key(_name_resolver(&arg1));
        visit(&arg1, arg1);
        (*this)(arg...);
    }

    template <typename T>
    static void dump(
            json_writer& writer,
            sstables::sstable_version_types version,
            const T& obj,
            std::string_view name,
            std::function<std::string_view(const void* const)> name_resolver,
            std::function<sstring(const void* const, bytes_view string)> disk_string_converter = &json_dumper::default_disk_string_converter) {
        json_dumper dumper(writer, version, std::move(name_resolver), std::move(disk_string_converter));
        writer.Key(name);
        writer.StartObject();
        const_cast<T&>(obj).describe_type(version, std::ref(dumper));
        writer.EndObject();
    }
};

void dump_validation_metadata(json_writer& writer, sstables::sstable_version_types version, const sstables::validation_metadata& metadata) {
    json_dumper::dump(writer, version, metadata, "validation", [&metadata] (const void* const field) {
        if (field == &metadata.partitioner) { return "partitioner"; }
        else if (field == &metadata.filter_chance) { return "filter_chance"; }
        else { throw std::invalid_argument("invalid field offset"); }
    });
}

void dump_compaction_metadata(json_writer& writer, sstables::sstable_version_types version, const sstables::compaction_metadata& metadata) {
    json_dumper::dump(writer, version, metadata, "compaction", [&metadata] (const void* const field) {
        if (field == &metadata.ancestors) { return "ancestors"; }
        else if (field == &metadata.cardinality) { return "cardinality"; }
        else { throw std::invalid_argument("invalid field offset"); }
    });
}

void dump_stats_metadata(json_writer& writer, sstables::sstable_version_types version, const sstables::stats_metadata& metadata) {
    json_dumper::dump(writer, version, metadata, "stats", [&metadata] (const void* const field) {
        if (field == &metadata.estimated_partition_size) { return "estimated_partition_size"; }
        else if (field == &metadata.estimated_cells_count) { return "estimated_cells_count"; }
        else if (field == &metadata.position) { return "position"; }
        else if (field == &metadata.min_timestamp) { return "min_timestamp"; }
        else if (field == &metadata.max_timestamp) { return "max_timestamp"; }
        else if (field == &metadata.min_local_deletion_time) { return "min_local_deletion_time"; }
        else if (field == &metadata.max_local_deletion_time) { return "max_local_deletion_time"; }
        else if (field == &metadata.min_ttl) { return "min_ttl"; }
        else if (field == &metadata.max_ttl) { return "max_ttl"; }
        else if (field == &metadata.compression_ratio) { return "compression_ratio"; }
        else if (field == &metadata.estimated_tombstone_drop_time) { return "estimated_tombstone_drop_time"; }
        else if (field == &metadata.sstable_level) { return "sstable_level"; }
        else if (field == &metadata.repaired_at) { return "repaired_at"; }
        else if (field == &metadata.min_column_names) { return "min_column_names"; }
        else if (field == &metadata.max_column_names) { return "max_column_names"; }
        else if (field == &metadata.has_legacy_counter_shards) { return "has_legacy_counter_shards"; }
        else if (field == &metadata.columns_count) { return "columns_count"; }
        else if (field == &metadata.rows_count) { return "rows_count"; }
        else if (field == &metadata.commitlog_lower_bound) { return "commitlog_lower_bound"; }
        else if (field == &metadata.commitlog_intervals) { return "commitlog_intervals"; }
        else if (field == &metadata.originating_host_id) { return "originating_host_id"; }
        else { throw std::invalid_argument("invalid field offset"); }
    }, [&metadata] (const void* const field, bytes_view value) {
        if (field == &metadata.min_column_names || field == &metadata.max_column_names) {
            return to_hex(value);
        }
        return json_dumper::default_disk_string_converter(field, value);
    });
}

void dump_serialization_header(json_writer& writer, sstables::sstable_version_types version, const sstables::serialization_header& metadata) {
    json_dumper::dump(writer, version, metadata, "serialization_header", [&metadata] (const void* const field) {
        if (field == &metadata.min_timestamp_base) { return "min_timestamp_base"; }
        else if (field == &metadata.min_local_deletion_time_base) { return "min_local_deletion_time_base"; }
        else if (field == &metadata.min_ttl_base) { return "min_ttl_base"; }
        else if (field == &metadata.pk_type_name) { return "pk_type_name"; }
        else if (field == &metadata.clustering_key_types_names) { return "clustering_key_types_names"; }
        else if (field == &metadata.static_columns) { return "static_columns"; }
        else if (field == &metadata.regular_columns) { return "regular_columns"; }
        else { throw std::invalid_argument("invalid field offset"); }
    });
}

void write_statistics_component(const sstables::shared_sstable& sst, json_writer& writer) {
    auto to_string = [] (sstables::metadata_type t) {
        switch (t) {
            case sstables::metadata_type::Validation: return "validation";
            case sstables::metadata_type::Compaction: return "compaction";
            case sstables::metadata_type::Stats: return "stats";
            case sstables::metadata_type::Serialization: return "serialization";
        }
        std::abort();
    };

    auto& statistics = sst->get_statistics();

    writer.StartObject();

    writer.Key("offsets");
    writer.StartObject();
    for (const auto& [k, v] : statistics.offsets.elements) {
        writer.Key(to_string(k));
        writer.Uint(v);
    }
    writer.EndObject();

    const auto version = sst->get_version();
    for (const auto& [type, _] : statistics.offsets.elements) {
        const auto& metadata_ptr = statistics.contents.at(type);
        switch (type) {
            case sstables::metadata_type::Validation:
                dump_validation_metadata(writer, version, *dynamic_cast<const sstables::validation_metadata*>(metadata_ptr.get()));
                break;
            case sstables::metadata_type::Compaction:
                dump_compaction_metadata(writer, version, *dynamic_cast<const sstables::compaction_metadata*>(metadata_ptr.get()));
                break;
            case sstables::metadata_type::Stats:
                dump_stats_metadata(writer, version, *dynamic_cast<const sstables::stats_metadata*>(metadata_ptr.get()));
                break;
            case sstables::metadata_type::Serialization:
                dump_serialization_header(writer, version, *dynamic_cast<const sstables::serialization_header*>(metadata_ptr.get()));
                break;
        }
    }

    writer.EndObject();
}

void dump_statistics_operation(schema_ptr schema, reader_permit permit, const std::vector<sstables::shared_sstable>& sstables,
        sstables::sstables_manager& sst_man, const db::config&, const bpo::variables_map&) {
    if (sstables.empty()) {
        throw std::invalid_argument("no sstables specified on the command line");
    }

    json_writer writer;
    writer.StartStream();
    for (auto& sst : sstables) {
        writer.Key(fmt::to_string(sst->get_filename()));
        write_statistics_component(sst, writer);
    }
    writer.EndStream();
}

const char* to_string(sstables::scylla_metadata_type t) {
    switch (t) {
        case sstables::scylla_metadata_type::Sharding: return "sharding";
        case sstables::scylla_metadata_type::Features: return "features";
        case sstables::scylla_metadata_type::ExtensionAttributes: return "extension_attributes";
        case sstables::scylla_metadata_type::RunIdentifier: return "run_identifier";
        case sstables::scylla_metadata_type::LargeDataStats: return "large_data_stats";
        case sstables::scylla_metadata_type::SSTableOrigin: return "sstable_origin";
        case sstables::scylla_metadata_type::ScyllaVersion: return "scylla_version";
        case sstables::scylla_metadata_type::ScyllaBuildId: return "scylla_build_id";
        case sstables::scylla_metadata_type::ExtTimestampStats: return "ext_timestamp_stats";
        case sstables::scylla_metadata_type::SSTableIdentifier: return "sstable_identifier";
        case sstables::scylla_metadata_type::Schema: return "schema";
        case sstables::scylla_metadata_type::ComponentsDigests: return "components_digests";
        case sstables::scylla_metadata_type::LargeDataRecords: return "large_data_records";
        case sstables::scylla_metadata_type::ScrubTime: return "scrub_time";
        case sstables::scylla_metadata_type::IncompatibleFeatures: return "incompatible_features";
    }
    std::abort();
}

const char* to_string(sstables::ext_timestamp_stats_type t) {
    switch (t) {
        case sstables::ext_timestamp_stats_type::min_live_timestamp: return "min_live_timestamp";
        case sstables::ext_timestamp_stats_type::min_live_row_marker_timestamp: return "min_live_row_marker_timestamp";
    }
    std::abort();
}

class scylla_metadata_visitor {
    json_writer& _writer;
    schema_ptr _schema;

    dht::token as_token(const sstables::disk_string<uint16_t>& ds) const {
        return dht::token(dht::token::kind::key, bytes_view(ds));
    }
public:
    scylla_metadata_visitor(json_writer& writer, schema_ptr schema = nullptr) : _writer(writer), _schema(std::move(schema)) { }

    void operator()(const sstables::sharding_metadata& val) const {
        _writer.StartArray();
        for (const auto& e : val.token_ranges.elements) {
            _writer.StartObject();

            _writer.Key("left");
            _writer.StartObject();
            _writer.Key("exclusive");
            _writer.Bool(e.left.exclusive);
            _writer.Key("token");
            _writer.AsString(as_token(e.left.token));
            _writer.EndObject();

            _writer.Key("right");
            _writer.StartObject();
            _writer.Key("exclusive");
            _writer.Bool(e.right.exclusive);
            _writer.Key("token");
            _writer.AsString(as_token(e.right.token));
            _writer.EndObject();

            _writer.EndObject();
        }
        _writer.EndArray();
    }
    void operator()(const sstables::scylla_metadata::components_digests& val) const {
        _writer.StartObject();
        for (const auto& [k, v] : val.map) {
            _writer.Key(fmt::format("{}", k));
            _writer.Uint(v);
        }
        _writer.EndObject();
    }
    void operator()(const sstables::sstable_enabled_features& val) const {
        std::pair<sstables::sstable_feature, const char*> all_features[] = {
                {sstables::sstable_feature::NonCompoundPIEntries, "NonCompoundPIEntries"},
                {sstables::sstable_feature::NonCompoundRangeTombstones, "NonCompoundRangeTombstones"},
                {sstables::sstable_feature::ShadowableTombstones, "ShadowableTombstones"},
                {sstables::sstable_feature::CorrectStaticCompact, "CorrectStaticCompact"},
                {sstables::sstable_feature::CorrectEmptyCounters, "CorrectEmptyCounters"},
                {sstables::sstable_feature::CorrectUDTsInCollections, "CorrectUDTsInCollections"},
                {sstables::sstable_feature::CorrectLastPiBlockWidth, "CorrectLastPiBlockWidth"},
                {sstables::sstable_feature::CorrectCardinalityEstimator, "CorrectCardinalityEstimator"},
        };
        _writer.StartObject();
        _writer.Key("mask");
        _writer.Uint64(val.enabled_features);
        _writer.Key("features");
        _writer.StartArray();
        for (const auto& [feature, name] : all_features) {
            if (val.is_enabled(feature)) {
                _writer.String(name);
            }
        }
        _writer.EndArray();
        _writer.EndObject();
    }
    void operator()(const sstables::scylla_metadata::extension_attributes& val) const {
        _writer.StartObject();
        for (const auto& [k, v] : val.map) {
            _writer.Key(disk_string_to_string(k));
            _writer.String(disk_string_to_string(v));
        }
        _writer.EndObject();
    }
    void operator()(const sstables::run_identifier& val) const {
        _writer.AsString(val.id.uuid());
    }
    void operator()(const sstables::scylla_metadata::large_data_stats& val) const {
        _writer.StartObject();
        for (const auto& [k, v] : val.map) {
            _writer.Key(fmt::format("{}", k));
            _writer.StartObject();
            _writer.Key("max_value");
            _writer.Uint64(v.max_value);
            _writer.Key("threshold");
            _writer.Uint64(v.threshold);
            _writer.Key("above_threshold");
            _writer.Uint(v.above_threshold);
            _writer.EndObject();
        }
        _writer.EndObject();
    }
    void operator()(const sstables::large_data_record& val) const {
        _writer.StartObject();
        _writer.Key("type");
        _writer.String(fmt::format("{}", val.type));
        _writer.Key("partition_key");
        auto pk = sstables::key_view(val.partition_key.value).to_partition_key(*_schema);
        _writer.String(key_to_str(pk, *_schema));
        _writer.Key("clustering_key");
        if (!val.clustering_key.value.empty()) {
            auto ck = clustering_key_prefix::from_bytes(val.clustering_key.value);
            _writer.String(key_to_str(ck, *_schema));
        } else {
            _writer.String("");
        }
        _writer.Key("column_name");
        _writer.String(disk_string_to_string(val.column_name));
        _writer.Key("value");
        _writer.Uint64(val.value);
        _writer.Key("elements_count");
        _writer.Uint64(val.elements_count);
        _writer.Key("range_tombstones");
        _writer.Uint64(val.range_tombstones);
        _writer.Key("dead_rows");
        _writer.Uint64(val.dead_rows);
        _writer.EndObject();
    }
    void operator()(const sstables::scylla_metadata::ext_timestamp_stats& val) const {
        _writer.StartObject();
        for (const auto& [k, v] : val.map) {
            _writer.Key(to_string(k));
            _writer.Int64(v);
        }
        _writer.EndObject();
    }
    template <typename Size>
    void operator()(const sstables::disk_string<Size>& val) const {
        _writer.String(disk_string_to_string(val));
    }

    template <sstables::scylla_metadata_type E, typename T>
    void operator()(const sstables::disk_tagged_union_member<sstables::scylla_metadata_type, E, T>& m) const {
        _writer.Key(to_string(E));
        (*this)(m.value);
    }

    template <typename Size, typename Members>
    void operator()(const sstables::disk_array<Size, Members>& a) const {
        _writer.StartArray();
        for (const auto& element : a.elements) {
            (*this)(element);
        }
        _writer.EndArray();
    }

    void operator()(const sstables::scylla_metadata::sstable_identifier& sid) const {
        _writer.AsString(sid.value);
    }

    void operator()(const sstables::sstable_column_description& cd) const {
        _writer.StartObject();

        _writer.Key("kind");
        _writer.Int64(static_cast<uint32_t>(cd.kind));

        _writer.Key("name");
        _writer.String(disk_string_to_string(cd.name));

        _writer.Key("type");
        _writer.String(disk_string_to_string(cd.type));

        _writer.EndObject();
    }

    void operator()(const sstables::scylla_metadata::sstable_schema& s) const {
        _writer.StartObject();

        _writer.Key("id");
        _writer.String(fmt::to_string(s.id));

        _writer.Key("version");
        _writer.String(fmt::to_string(s.version));

        _writer.Key("keyspace_name");
        _writer.String(disk_string_to_string(s.keyspace_name));

        _writer.Key("table_name");
        _writer.String(disk_string_to_string(s.table_name));

        _writer.Key("columns");
        (*this)(s.columns);

        _writer.EndObject();
    }

    void operator()(const sstables::scrub_time_type& as) const {
        _writer.Int64(as.timestamp);
    }

    void operator()(const sstables::sstable_incompatible_features& val) const {
        _writer.StartArray();
        for (auto w : val.words.elements) {
            _writer.Uint64(w);
        }
        _writer.EndArray();
    }
};

void write_scylla_metadata_component(schema_ptr schema, const sstables::shared_sstable& sst, json_writer& writer) {
    writer.StartObject();
    auto m = sst->get_scylla_metadata();
    if (m) {
        for (const auto& [k, v] : m->data.data) {
            std::visit(scylla_metadata_visitor(writer, schema), v);
        }
        if (m->digest.has_value()) {
            writer.Key("digest");
            writer.Uint(m->digest.value());
        }
    }
    writer.EndObject();
}

void dump_scylla_metadata_operation(schema_ptr schema, reader_permit permit, const std::vector<sstables::shared_sstable>& sstables,
        sstables::sstables_manager& sst_man, const db::config&, const bpo::variables_map&) {
    if (sstables.empty()) {
        throw std::invalid_argument("no sstables specified on the command line");
    }

    json_writer writer;
    writer.StartStream();
    for (auto& sst : sstables) {
        writer.Key(fmt::to_string(sst->get_filename()));
        write_scylla_metadata_component(schema, sst, writer);
    }
    writer.EndStream();
}

// An sstable_consumer that serializes the data component of a single sstable as
// a JSON array into an already-positioned writer. The caller must write the
// component key before calling consume_reader(), e.g.:
//   writer.Key("data");
//   data_component_consumer consumer(mf_writer);
//   consume_reader(rd, consumer, sst, partitions, no_skips);
class data_component_consumer : public sstable_consumer {
    tools::mutation_fragment_stream_json_writer& _writer;
public:
    explicit data_component_consumer(tools::mutation_fragment_stream_json_writer& w) : _writer(w) {}

    future<> consume_stream_start() override { return make_ready_future<>(); }
    future<stop_iteration> consume_sstable_start(const sstables::sstable* const) override {
        _writer.writer().StartArray();
        return make_ready_future<stop_iteration>(stop_iteration::no);
    }
    future<stop_iteration> consume(partition_start&& ps) override {
        _writer.start_partition(ps);
        return make_ready_future<stop_iteration>(stop_iteration::no);
    }
    future<stop_iteration> consume(static_row&& sr) override {
        _writer.partition_element(sr);
        return make_ready_future<stop_iteration>(stop_iteration::no);
    }
    future<stop_iteration> consume(clustering_row&& cr) override {
        _writer.partition_element(cr);
        return make_ready_future<stop_iteration>(stop_iteration::no);
    }
    future<stop_iteration> consume(range_tombstone_change&& rtc) override {
        _writer.partition_element(rtc);
        return make_ready_future<stop_iteration>(stop_iteration::no);
    }
    future<stop_iteration> consume(partition_end&&) override {
        _writer.end_partition();
        return make_ready_future<stop_iteration>(stop_iteration::no);
    }
    future<stop_iteration> consume_sstable_end() override {
        _writer.writer().EndArray();
        return make_ready_future<stop_iteration>(stop_iteration::no);
    }
    future<> consume_stream_end() override { return make_ready_future<>(); }
};

static const std::vector<std::string> all_dump_components = {
    "data", "index", "compression-info", "summary", "statistics", "scylla-metadata"
};

void dump_operation(schema_ptr schema, reader_permit permit, const std::vector<sstables::shared_sstable>& sstables,
        sstables::sstables_manager& sst_man, const db::config&, const bpo::variables_map& vm) {
    if (sstables.empty()) {
        throw std::invalid_argument("no sstables specified on the command line");
    }

    const bool all_components = vm.count("all-components");
    std::set<std::string> components_to_dump;
    if (!all_components) {
        if (!vm.count("components")) {
            throw std::invalid_argument("neither --components nor --all-components was specified, don't know which components to dump");
        }
        const auto& comps = vm["components"].as<std::vector<sstring>>();
        for (const auto& c : comps) {
            const auto cs = std::string(c);
            if (std::ranges::find(all_dump_components, cs) == all_dump_components.end()) {
                throw std::invalid_argument(fmt::format("unknown component: {}, valid components are: {}", c, fmt::join(all_dump_components, ", ")));
            }
            components_to_dump.insert(cs);
        }
    }

    const auto should_dump = [&](const std::string& name) {
        return all_components || components_to_dump.count(name);
    };

    const auto no_skips = false;
    const auto partitions = partition_set(dht::decorated_key::less_comparator(schema));

    // Use a single mutation_fragment_stream_json_writer so we share one json_writer
    // instance for both the outer structure and the data component serialization.
    tools::mutation_fragment_stream_json_writer mf_writer(*schema);
    auto& writer = mf_writer.writer();

    writer.StartStream();
    for (auto& sst : sstables) {
        writer.Key(fmt::to_string(sst->get_filename()));
        writer.StartObject();

        if (should_dump("data")) {
            writer.Key("data");
            data_component_consumer consumer(mf_writer);
            consume_reader(sst->make_full_scan_reader(schema, permit), consumer, sst.get(), partitions, no_skips);
        }
        if (should_dump("index")) {
            writer.Key("index");
            write_index_component(schema, permit, sst, writer);
        }
        if (should_dump("compression-info")) {
            writer.Key("compression-info");
            write_compression_info_component(sst, writer);
        }
        if (should_dump("summary")) {
            writer.Key("summary");
            write_summary_component(schema, sst, writer);
        }
        if (should_dump("statistics")) {
            writer.Key("statistics");
            write_statistics_component(sst, writer);
        }
        if (should_dump("scylla-metadata")) {
            writer.Key("scylla-metadata");
            write_scylla_metadata_component(schema, sst, writer);
        }

        writer.EndObject();
    }
    writer.EndStream();
}

void validate_checksums_operation(schema_ptr schema, reader_permit permit, const std::vector<sstables::shared_sstable>& sstables,
        sstables::sstables_manager& sst_man, const db::config&, const bpo::variables_map&) {
    if (sstables.empty()) {
        throw std::invalid_argument("no sstables specified on the command line");
    }

    // Collect JSON output and print after validation is done, to prevent
    // interleaving with error messages from validation.
    std::stringstream json_output_stream;
    json_writer writer(json_output_stream);
    writer.StartStream();
    for (auto& sst : sstables) {
        const auto res = sstables::validate_checksums_and_digests(sst, permit).get();
        writer.Key(fmt::to_string(sst->get_filename()));
        writer.StartObject();
        writer.Key("has_checksums");
        writer.Bool(res.has_checksum);
        writer.Key("has_digest");
        writer.Bool(res.has_digest);
        switch (res.status) {
        case validate_checksums_status::valid:
            writer.Key("valid");
            writer.Bool(true);
            break;
        case validate_checksums_status::invalid:
            writer.Key("valid");
            writer.Bool(false);
            break;
        case validate_checksums_status::no_checksum:
        }
        writer.EndObject();
    }
    writer.EndStream();
    fmt::print(std::cout, "{}", json_output_stream.view());
}

void decompress_operation(schema_ptr schema, reader_permit permit, const std::vector<sstables::shared_sstable>& sstables,
        sstables::sstables_manager& sst_man, const db::config&, const bpo::variables_map& vm) {
    if (sstables.empty()) {
        throw std::invalid_argument("no sstables specified on the command line");
    }

    for (const auto& sst : sstables) {
        if (!sst->get_compression()) {
            sst_log.info("Sstable {} is not compressed, nothing to do", sst->get_filename());
            continue;
        }

        auto output_filename = fmt::format("{}.decompressed", sst->get_filename());

        auto ofile = open_file_dma(output_filename, open_flags::wo | open_flags::create).get();
        file_output_stream_options options;
        options.buffer_size = 4096;
        auto ostream = make_file_output_stream(std::move(ofile), options).get();
        auto close_ostream = defer([&ostream] noexcept { ostream.close().get(); });

        // Read the whole data file decompressed and write it out. data_stream()
        // decompresses if needed and handles both compressed and uncompressed
        // files; we drain it buffer by buffer until it reports end of file (an
        // empty buffer). The consumer can't write, because the write waits,
        // so it takes one buffer and stops.
        auto istream = sst->data_stream(sst->full_range(), permit, nullptr, nullptr).get();
        auto close_istream = defer([&istream] noexcept { istream->close().get(); });
        while (true) {
            temporary_buffer<char> buf;
            istream->consume(std::nullopt, [&] (temporary_buffer<char> data) -> consumption_result<char> {
                buf = std::move(data);
                return stop_consuming<char>{temporary_buffer<char>()};
            }).get();
            if (buf.empty()) {
                break;
            }
            ostream.write(buf.get(), buf.size()).get();
        }
        ostream.flush().get();

        sst_log.info("Sstable {} decompressed into {}", sst->get_filename(), output_filename);
    }
}

void invoke_on_user_type(const data_type& t, const std::function<void(const user_type_impl&)>& f) {
    if (t->is_user_type()) {
        const auto udt = dynamic_pointer_cast<const user_type_impl>(t);

        for (const auto& field_udt : udt->get_all_referenced_user_types()) {
            invoke_on_user_type(field_udt, f);
        }

        f(*udt);
    } else if (t->is_collection()) {
        const auto collection = dynamic_pointer_cast<const collection_type_impl>(t);

        invoke_on_user_type(collection->name_comparator(), f);
        invoke_on_user_type(collection->value_comparator(), f);
    } else if (t->is_tuple()) {
        const auto tuple = dynamic_pointer_cast<const tuple_type_impl>(t);

        for (const auto& elem_type : tuple->all_types()) {
            invoke_on_user_type(elem_type, f);
        }
    }
}

// The keyspace all tables are created in, in the cql environment used by the
// query and write operations. The keyspace of the original schema is replaced
// with this, to avoid collisions with system keyspaces. It is the current
// keyspace of the cql environment, so queries don't have to name it.
constexpr std::string_view scylla_sstable_keyspace_name = "scylla_sstable";

future<replica::table&> create_table_in_cql_env(cql_test_env& env, schema_ptr sstable_schema) {
    auto& db = env.local_db();

    const auto keyspace_name = sstring(scylla_sstable_keyspace_name);
    co_await env.execute_cql(seastar::format("CREATE KEYSPACE {} WITH replication = {{'class': 'LocalStrategy'}}", keyspace_name));
    auto& keyspace = db.find_keyspace(keyspace_name);

    // Clone and modify the schema:
    // * Change keyspace name to scylla_sstable
    // * Generate a new ID
    // * Drop all properties
    //
    // This will help avoid conflicts when querying sstables of system-tables
    // and allows cql_test_env to work with a simple config (no EAR setup).
    auto builder = schema_builder(this_smp_shard_count(), keyspace_name, sstable_schema->cf_name());
    for (const auto& col_kind : {column_kind::partition_key, column_kind::clustering_key, column_kind::static_column, column_kind::regular_column}) {
        for (const auto& col : sstable_schema->columns(col_kind)) {
            builder.with_column(col.name(), col.type, col_kind, col.view_virtual());

            // Register any user types, so they are known by the time we create the table.
            invoke_on_user_type(col.type, [&keyspace] (const user_type_impl& udt) {
                keyspace.add_user_type(dynamic_pointer_cast<const user_type_impl>(udt.shared_from_this()));
            });
        }
    }
    auto schema = builder.build();

    const auto table_name = schema->cf_name();

    schema_describe_helper describe_helper = replica::make_schema_describe_helper(schema, db.as_data_dictionary());

    const auto original_schema_description = sstable_schema->describe(describe_helper, cql3::describe_option::STMTS_AND_INTERNALS);
    const auto schema_description = schema->describe(describe_helper, cql3::describe_option::STMTS_AND_INTERNALS);

    const sstring original_create_statement = original_schema_description.create_statement.value().linearize();
    const sstring schema_create_statement = schema_description.create_statement.value().linearize();

    sst_log.debug("\noriginal schema:\n{}\nreplacement schema:\n{}\n\nNote: original keyspace name of {} was replaced with {}, original id of {} was replaced with {} and all properties were dropped!\n",
            original_create_statement,
            schema_create_statement,
            sstable_schema->ks_name(),
            keyspace_name,
            sstable_schema->id(),
            schema->id());

    // This CREATE TABLE is the DESCRIBE output of the sstables' schema, not client
    // input, so like the schema loader, it runs under the internal dialect.
    co_await env.execute_cql(schema_create_statement, cql3::internal_dialect());

    // Make the keyspace implicit for all subsequent queries, so users don't
    // have to qualify the table name with it.
    co_await env.execute_cql(seastar::format("USE {}", keyspace_name));

    co_return std::ref(db.find_column_family(keyspace_name, table_name));
}

shared_ptr<cql3::cql_statement>
validate_and_prepare_query(std::string_view query, std::string_view table_name, data_dictionary::database db, std::string_view query_type) {
    std::vector<std::unique_ptr<cql3::statements::raw::parsed_statement>> raw_statements;
    try {
        raw_statements = cql3::query_processor::parse_statements(query, cql3::dialect{});
    } catch (...) {
        throw std::invalid_argument(seastar::format("failed to parse query: {:t}", std::current_exception()));
    }
    if (raw_statements.size() != 1) {
        throw std::invalid_argument(seastar::format("expected exactly 1 query, got {}", raw_statements.size()));
    }

    const auto raw_statement = raw_statements.front().get();

    if (auto cf_statement = dynamic_cast<cql3::statements::raw::cf_statement*>(raw_statement)) {
        // The keyspace is optional, it defaults to the keyspace the table was
        // created in, just like it does when the query is executed.
        cf_statement->prepare_keyspace(scylla_sstable_keyspace_name);
        if (std::string_view(cf_statement->keyspace()) != scylla_sstable_keyspace_name) {
            throw std::invalid_argument(seastar::format("query must be against the {} keyspace (or omit the keyspace altogether), got {} instead",
                        scylla_sstable_keyspace_name, std::string_view(cf_statement->keyspace())));
        }
        if (cf_statement->column_family() != table_name) {
            throw std::invalid_argument(seastar::format("query must be against {} table, got {} instead", table_name, std::string_view(cf_statement->column_family())));
        }
    } else {
        throw std::invalid_argument(fmt::format("query must be a {} query", query_type));
    }

    cql3::cql_stats cql_stats;

    try {
        auto prepared_statement = raw_statement->prepare(db, cql_stats, cql3::default_cql_config);
        return std::move(prepared_statement->statement);
    } catch (...) {
        throw std::invalid_argument(seastar::format("failed to prepare query: {:t}", std::current_exception()));
    }
}

template <typename statement_type>
void validate_query(std::string_view query, std::string_view table_name, data_dictionary::database db, std::string_view query_type) {
    auto statement = validate_and_prepare_query(query, table_name, db, query_type);

    if (dynamic_cast<statement_type*>(statement.get()) == nullptr) {
        throw std::invalid_argument(fmt::format("query must be {} query", query_type));
    }
}

future<> consume_queries(input_stream<char>&& is, std::function<future<>(std::string_view)> consumer) {
    temporary_buffer<char> buf;

    auto trimmed = [&buf] (size_t query_size) {
        if (query_size == 0) {
            return std::string_view{};
        }
        auto query = std::string_view(buf.begin(), query_size);
        while (!query.empty() && std::isspace(query.front())) {
            query.remove_prefix(1);
        }
        return query;
    };

    while (true) {
        // Attemp to extract a query from existing data.
        if (const auto separator_pos = std::ranges::find(buf, ';'); separator_pos != buf.end()) {
            const auto query_size = separator_pos - buf.begin();
            if (auto query = trimmed(query_size); !query.empty()) {
                co_await consumer(query);
            }
            buf.trim_front(query_size + 1); // include the separator too
        // Attempt to read more data.
        } else if (auto read_buf = co_await is.read(); read_buf) {
            auto new_buf = temporary_buffer<char>(buf.size() + read_buf.size());
            std::ranges::copy(buf, new_buf.get_write());
            std::ranges::copy(read_buf, new_buf.get_write() + buf.size());
            buf = std::move(new_buf);
        // Reached EOF
        } else {
            if (auto query = trimmed(buf.size()); !query.empty()) {
                co_await consumer(query);
            }
            break;
        }
    }

    co_await is.close();
}

void write_operation(schema_ptr schema, reader_permit permit, const std::vector<sstables::shared_sstable>& sstables,
        sstables::sstables_manager& manager, const db::config&, const bpo::variables_map& vm) {
    static const std::vector<std::pair<std::string, mutation_fragment_stream_validation_level>> valid_validation_levels{
        {"none", mutation_fragment_stream_validation_level::none},
        {"partition_region", mutation_fragment_stream_validation_level::partition_region},
        {"token", mutation_fragment_stream_validation_level::token},
        {"partition_key", mutation_fragment_stream_validation_level::partition_key},
        {"clustering_key", mutation_fragment_stream_validation_level::clustering_key},
    };
    if (!sstables.empty()) {
        throw std::invalid_argument("write operation does not operate on input sstables");
    }
    if (!vm.count("input-file")) {
        throw std::invalid_argument("missing required option '--input-file'");
    }
    mutation_fragment_stream_validation_level validation_level;
    {
        const auto vl_name = vm["validation-level"].as<std::string>();
        auto vl_it = std::ranges::find_if(valid_validation_levels, [&vl_name] (const std::pair<std::string, mutation_fragment_stream_validation_level>& v) {
            return v.first == vl_name;
        });
        if (vl_it == valid_validation_levels.end()) {
            throw std::invalid_argument(fmt::format("invalid validation-level {}", vl_name));
        }
        validation_level = vl_it->second;
    }
    auto input_file = vm["input-file"].as<std::string>();
    auto input_format = get_input_format_from_options(vm, input_format::cql);
    auto memory_limit = vm["memory-limit"].as<size_t>();
    auto output_dir = vm["output-dir"].as<std::string>();
    auto format = sstables::sstable_format_types::big;
    auto version = vm.contains("sstable-version")
        ? version_from_string(vm["sstable-version"].as<std::string>())
        : manager.get_preferred_sstable_version();

    auto consume_reader = [&] (mutation_reader reader, size_t partition_count_estimate) -> future<> {
        auto generation = sstables::generation_type(utils::UUID_gen::get_time_UUID());

        {
            auto sst_name = sstables::sstable::filename(output_dir, schema->ks_name(), schema->cf_name(), version, generation, format, component_type::Data);
            if (co_await file_exists(sst_name)) {
                throw std::invalid_argument(fmt::format("cannot create output sstable {}, file already exists", sst_name));
            }
        }

        auto writer_cfg = manager.configure_writer("scylla-sstable");
        writer_cfg.validation_level = validation_level;
        auto local = data_dictionary::make_local_options(output_dir);
        auto sst = manager.make_sstable(schema, manager.attach_table_storage(*schema, local), generation, sstables::sstable_state::normal, version, format);

        co_await sst->write_components(std::move(reader), partition_count_estimate, schema, writer_cfg, encoding_stats{});

        fmt::print(std::cout, "{}\n", generation);
    };

    auto ifile = open_file_dma(input_file, open_flags::ro).get();
    auto istream = make_file_input_stream(std::move(ifile));

    if (input_format == input_format::json) {
        auto parser = tools::json_mutation_stream_parser{schema, permit, std::move(istream), sst_log};
        auto reader = make_generating_reader(schema, permit, std::move(parser));
        consume_reader(std::move(reader), 1).get();
    } else {
        cache_tracker tracker;
        lw_shared_ptr<replica::memtable> mt = make_lw_shared<replica::memtable>(schema);
        auto flush_memtable = [&consume_reader, &schema, &permit, &tracker] (replica::memtable& mt) -> future<> {
            co_await consume_reader(mt.make_flush_reader(schema, permit), mt.partition_count());
            co_await mt.clear_gently(tracker);
        };
        do_with_cql_env_noreentrant_in_thread([&] (cql_test_env& env) mutable -> future<> {
            auto& db = env.local_db();
            auto& table = co_await create_table_in_cql_env(env, schema);
            auto table_schema = table.schema();

            // Disable commitlog.
            table.set_durable_writes(false);

            // We don't want to register the sstables with the table object,
            // to avoid any attempt to compact/split/merge/rewrite them.
            // Also, they were created with a foreign stable-manager (not part of
            // cql_test_env).
            // Use the virtual reader facility to isolate the sstables from
            // cql-test-env.
            table.set_virtual_writer([&] (const frozen_mutation& fm) -> future<> {
                mt->apply(fm, schema);
                sst_log.trace("applied mutation of size {}", fm.representation().size());
                if (mt->occupancy().total_space() >= memory_limit) {
                    sst_log.debug("cycling memtable with occupancy {}", mt->occupancy().total_space());
                    co_await flush_memtable(*mt);
                    mt = make_lw_shared<replica::memtable>(schema);
                }
            });

            co_await consume_queries(std::move(istream), [&] (std::string_view query) -> future<> {
                sst_log.debug("write_operation(): processing query {}", query);

                validate_query<cql3::statements::modification_statement>(query, table_schema->cf_name(), db.as_data_dictionary(), "an insert, update or delete");

                const auto result = co_await env.execute_cql(query);
                result->throw_if_exception();
            });
        });
        if (!mt->empty()) {
            flush_memtable(*mt).get();
        }
    }
}

void script_operation(schema_ptr schema, reader_permit permit, const std::vector<sstables::shared_sstable>& sstables,
        sstables::sstables_manager& manager, const db::config&, const bpo::variables_map& vm) {
    if (sstables.empty()) {
        throw std::invalid_argument("no sstables specified on the command line");
    }
    const auto merge = vm.count("merge");
    const auto partitions = partition_set(dht::decorated_key::less_comparator(schema));
    if (!vm.count("script-file")) {
        throw std::invalid_argument("missing required option '--script-file'");
    }
    const auto script_file = vm["script-file"].as<std::string>();
    auto script_params = vm["script-arg"].as<program_options::string_map>();
    auto consumer = make_lua_sstable_consumer(schema, permit, script_file, std::move(script_params)).get();
    consumer->consume_stream_start().get();
    consume_sstables(schema, permit, sstables, merge, false, [&, &consumer = *consumer] (mutation_reader& rd, sstables::sstable* sst) {
        return consume_reader(std::move(rd), consumer, sst, partitions, false);
    });
    consumer->consume_stream_end().get();
}

template <typename SstableConsumer>
void sstable_consumer_operation(schema_ptr schema, reader_permit permit, const std::vector<sstables::shared_sstable>& sstables,
        sstables::sstables_manager& sst_man, const db::config&, const bpo::variables_map& vm) {
    if (sstables.empty()) {
        throw std::invalid_argument("no sstables specified on the command line");
    }
    const auto merge = vm.count("merge");
    const auto no_skips = vm.count("no-skips");
    const auto partitions = get_partitions(schema, vm);
    const auto use_full_scan_reader = no_skips || partitions.empty();
    auto consumer = std::make_unique<SstableConsumer>(schema, permit, vm);
    consumer->consume_stream_start().get();
    consume_sstables(schema, permit, sstables, merge, use_full_scan_reader, [&, &consumer = *consumer] (mutation_reader& rd, sstables::sstable* sst) {
        return consume_reader(std::move(rd), consumer, sst, partitions, no_skips);
    });
    consumer->consume_stream_end().get();
}

void shard_of_with_vnodes(const std::vector<sstables::shared_sstable>& sstables,
                          sstables::sstables_manager& sstable_manager,
                          const bpo::variables_map& vm) {
    if (!vm.count("shards")) {
        throw std::invalid_argument("missing required option '--shards'");
    }
    unsigned shard_count = vm["shards"].as<unsigned>();
    unsigned ignore_msb_bits = vm["ignore-msb-bits"].as<unsigned>();

    json_writer writer;
    writer.StartStream();
    for (auto& sst : sstables) {
        // sst was loaded with the this_smp_shard_count() as its shard_count but that's not
        // necessarily identical to the "shards" specified in the command line.
        // reload the sst with the specified shard_count and ignore_msb_bits
        auto schema = schema_builder(sst->get_schema()).with_sharder(
            shard_count, ignore_msb_bits).build();
        auto new_sst = sstable_manager.make_sstable(
            schema,
            sstable_manager.attach_table_storage(*schema, data_dictionary::make_local_options(fs::path(sst->get_storage().prefix()))),
            sst->generation(),
            sstable_state::normal,
            sst->get_version());
        new_sst->load_owner_shards(schema->get_sharder()).get();

        writer.Key(fmt::to_string(sst->get_filename()));
        writer.StartArray();
        for (unsigned shard_id : new_sst->get_shards_for_this_sstable()) {
            writer.Uint(shard_id);
        }
        writer.EndArray();
    }
    writer.EndStream();
}

void shard_of_with_tablets(const std::vector<sstables::shared_sstable>& sstables,
                           std::filesystem::path data_dir_path,
                           table_id id,
                           const db::config& dbcfg,
                           reader_permit permit) {
    auto tablets = tools::load_system_tablets(dbcfg, data_dir_path, id,
                                              permit).get();
    if (tablets.empty()) {
        throw std::runtime_error(fmt::format("failed to find tablets for table {}", id));
    }
    json_writer writer;
    writer.StartStream();
    for (auto& sst : sstables) {
        auto key = fmt::to_string(sst->get_filename());
        writer.Key(key);
        writer.StartArray();

        // token ranges are distributed across tablets, so we just check for
        // the token range of each sstable
        auto first_token = sst->get_first_decorated_key().token();
        auto last_token = sst->get_last_decorated_key().token();
        // each tablet holds a range of (last_token(i-1), last_token(i)], where
        // "last_token" is the value of the column with the same name in
        // the "system.tablets" table, and "i" is the index of current tablet.
        auto tablet = tablets.upper_bound(first_token);
        if (auto last_tablet = tablets.lower_bound(last_token); tablet != last_tablet) {
            auto first_id = std::distance(tablets.begin(), tablet);
            auto last_id = std::distance(tablets.begin(), last_tablet);
            fmt::print(std::cerr, "sstable {} spans across multiple tablets: [{},{}]\n", key, first_id, last_id);
        }
        if (tablet == tablets.end()) {
            fmt::print(std::cerr, "unable to find replica set for sstable: {}\n", sst->get_filename());
            continue;
        }
        auto& [token, tablet_row] = *tablet;
        for (auto& replica : tablet_row.replicas) {
            writer.StartObject();
            writer.Key("host");
            writer.String(fmt::to_string(replica.host));
            writer.Key("shard");
            writer.Uint(replica.shard);
            writer.EndObject();
        }

        writer.EndArray();
    }
    writer.EndStream();
}

void shard_of_operation(schema_ptr schema, reader_permit permit,
                        const std::vector<sstables::shared_sstable>& sstables,
                        sstables::sstables_manager& sstable_manager,
                        const db::config& dbcfg,
                        const bpo::variables_map& vm) {
    // uses "tablets" by default. as new scylla installations enable "tablet" by
    // default
    if (vm.count("tablets") && vm.count("vnodes")) {
        throw std::invalid_argument("--tablets and --vnodes are mutually exclusive");
    }
    if (!vm.count("tablets") && !vm.count("vnodes")) {
        throw std::invalid_argument("Please specify '--tablets' or '--vnodes'");
    }
    if (vm.count("vnodes")) {
        shard_of_with_vnodes(sstables, sstable_manager, vm);
    } else {
        auto info = extract_from_sstable_path(vm);
        shard_of_with_tablets(sstables, info.data_dir_path, info.id, dbcfg, permit);
    }
}

class query_operation_result_visitor : public cql_transport::messages::result_message::visitor {
    output_format _output_format;
private:
    [[noreturn]] void throw_on_unexpected_message(const char* message_kind) {
        throw std::runtime_error(std::format("unexpected result message, expected rows, got {}", message_kind));
    }
public:
    query_operation_result_visitor(output_format of) : _output_format(of) { }
    virtual void visit(const cql_transport::messages::result_message::void_message&) override { throw_on_unexpected_message("void_message"); }
    virtual void visit(const cql_transport::messages::result_message::set_keyspace&) override { throw_on_unexpected_message("set_keyspace"); }
    virtual void visit(const cql_transport::messages::result_message::prepared::cql&) override { throw_on_unexpected_message("prepared::cql"); }
    virtual void visit(const cql_transport::messages::result_message::schema_change&) override { throw_on_unexpected_message("schema_change"); }
    virtual void visit(const cql_transport::messages::result_message::bounce&) override { throw_on_unexpected_message("bounce"); }
    virtual void visit(const cql_transport::messages::result_message::exception&) override { throw_on_unexpected_message("exception"); }

    virtual void visit(const cql_transport::messages::result_message::rows& rows) override {
        const auto& result = rows.rs();
        switch (_output_format) {
            case output_format::text:
                cql3::print_query_results_text(std::cout, result);
                break;
            case output_format::json:
                cql3::print_query_results_json(std::cout, result);
                break;
        }
    }
};

void query_operation(schema_ptr sstable_schema, reader_permit permit, const std::vector<sstables::shared_sstable>& sstables,
        sstables::sstables_manager& sstable_manager, const db::config&, const bpo::variables_map& vm) {
    if (vm.contains("query") && vm.contains("query-file")) {
        throw std::invalid_argument("cannot provide both -q|--query and --query-file");
    }

    if (this_smp_shard_count() > 1) {
        // Assuming smp==1 allows simplifying the code below.
        throw std::runtime_error("query operation cannot run with --smp > 1");
    }

    const auto format = get_output_format_from_options(vm, output_format::text);

    do_with_cql_env_noreentrant_in_thread([&] (cql_test_env& env) mutable -> future<> {
        auto& db = env.local_db();

        auto& table = co_await create_table_in_cql_env(env, sstable_schema);
        auto table_schema = table.schema();

        // We don't want to register the sstables with the table object,
        // to avoid any attempt to compact/split/merge/rewrite them.
        // Also, they were created with a foreign stable-manager (not part of
        // cql_test_env).
        // Use the virtual reader facility to isolate the sstables from
        // cql-test-env.
        table.set_virtual_reader(mutation_source([&] (
                schema_ptr schema,
                reader_permit permit,
                const dht::partition_range& range,
                const query::partition_slice& slice,
                tracing::trace_state_ptr tr,
                streamed_mutation::forwarding fwd_sm,
                mutation_reader::forwarding fwd_mr) -> mutation_reader {
            return make_combined_reader(
                    schema,
                    permit,
                    sstables |
                            std::views::transform([&] (const sstables::shared_sstable& sst) {
                                    return sst->make_reader(schema, permit, range, slice, tr, fwd_sm, fwd_mr);
                            }) |
                            std::ranges::to<std::vector<mutation_reader>>(),
                    fwd_sm,
                    fwd_mr);
        }));

        sstring query;
        if (vm.contains("query")) {
            query = sstring(vm["query"].as<std::string>());
        } else if (vm.contains("query-file")) {
            auto file = co_await open_file_dma(vm["query-file"].as<std::string>(), open_flags::ro);
            auto fstream = make_file_input_stream(file);
            query = co_await util::read_entire_stream_contiguous(fstream);
        } else {
            query = seastar::format("SELECT * FROM {} ", table_schema->cf_name());
        }

        validate_query<cql3::statements::select_statement>(query, table_schema->cf_name(), db.as_data_dictionary(), "a select");

        sst_log.debug("query_operation(): running query {}", query);

        const auto result = co_await env.execute_cql(query);
        result->throw_if_exception();

        query_operation_result_visitor visitor{format};
        result->accept(visitor);
    }, {});
}

void upgrade_operation(schema_ptr schema, reader_permit permit, const std::vector<sstables::shared_sstable>& sstables,
        sstables::sstables_manager& sst_man, const db::config&, const bpo::variables_map& vm) {
    if (sstables.empty()) {
        throw std::invalid_argument("no sstables specified on the command line");
    }

    const auto all = vm.count("all");

    const auto output_dir = vm["output-dir"].as<std::string>();
    validate_output_dir(output_dir);

    const auto local = data_dictionary::make_local_options(output_dir);

    const auto new_format = sstables::sstable_format_types::big;
    const auto new_version = vm.contains("sstable-version")
        ? sstables::version_from_string(vm["sstable-version"].as<std::string>())
        : sst_man.get_preferred_sstable_version();

    for (const auto& sst : sstables) {
        if (sst->get_version() == new_version && !all) {
            fmt::print(std::cout, "Nothing to do for sstable {}, skipping (use --all to force upgrade all sstables).\n", sst->get_filename());
            continue;
        }

        const auto new_generation = sstables::generation_type(utils::UUID_gen::get_time_UUID());

        auto writer_cfg = sst_man.configure_writer("scylla-sstable");
        auto new_sst = sst_man.make_sstable(schema, sst_man.attach_table_storage(*schema, local), new_generation, sstables::sstable_state::normal, new_version, new_format);

        new_sst->write_components(
                sst->make_full_scan_reader(schema, permit),
                sst->get_estimated_key_count(),
                schema,
                writer_cfg,
                sst->get_encoding_stats_for_compaction()).get();

        fmt::print(std::cout, "Upgraded sstable {} to {}.\n", sst->get_filename(), new_sst->get_filename());
    }
}

void dump_schema_operation(schema_ptr schema, reader_permit permit, const std::vector<sstables::shared_sstable>& sstables,
        sstables::sstables_manager& sst_man, const db::config&, const bpo::variables_map& vm) {
    for (const auto& col : schema->all_columns_in_select_order()) {
        invoke_on_user_type(col.type, [] (const user_type_impl& udt) {
            const auto udt_desc = udt.describe(cql3::with_create_statement::yes);
            fmt::print(std::cout, "{}\n", udt_desc.create_statement.value().linearize());
        });
    }
    auto schema_desc = schema->describe({.type = schema_describe_helper::type::table}, cql3::describe_option::STMTS);
    fmt::print(std::cout, "{}\n", schema_desc.create_statement.value().linearize());
}

struct named_mutation_source {
    sstring name;
    mutation_source source;
};

std::vector<named_mutation_source> create_mutation_sources(const std::vector<sstables::shared_sstable>& sstables, bool merge) {
    auto sources = sstables
        | std::views::transform([] (const sstables::shared_sstable& sst) { return named_mutation_source{fmt::to_string(sst->get_filename()), sst->as_mutation_source()}; })
        | std::ranges::to<std::vector<named_mutation_source>>();

    if (merge) {
        auto named_sources = std::exchange(sources, {});
        auto sources_to_merge = named_sources
            | std::views::transform([] (const named_mutation_source& ms) { return ms.source; })
            | std::ranges::to<std::vector<mutation_source>>();
        sources.push_back(named_mutation_source{"<combined>", make_combined_mutation_source(std::move(sources_to_merge))});
    }

    return sources;
}

void filter_operation(schema_ptr schema, reader_permit permit, const std::vector<sstables::shared_sstable>& sstables,
        sstables::sstables_manager& sst_man, const db::config&, const bpo::variables_map& vm) {
    if (sstables.empty()) {
        throw std::invalid_argument("no sstables specified on the command line");
    }

    if (vm.count("include") && vm.count("exclude")) {
        throw std::invalid_argument("cannot provide both --include and --exclude");
    }
    const auto include = !vm.count("exclude");

    const auto output_dir = vm["output-dir"].as<std::string>();
    validate_output_dir(output_dir);

    const auto local = data_dictionary::make_local_options(output_dir);

    const auto new_format = sstables::sstable_format_types::big;
    const auto new_version = vm.contains("sstable-version")
        ? sstables::version_from_string(vm["sstable-version"].as<std::string>())
        : sst_man.get_preferred_sstable_version();

    auto sources = create_mutation_sources(sstables, vm.count("merge"));

    const auto partitions = get_partitions(schema, vm);

    auto make_reader = [&] (const mutation_source& source) {
        // FIXME: for the include case I want to use a much more efficient
        // multi-range reader here, but cannot due to
        // https://github.com/scylladb/scylladb/issues/28317
        return make_filtering_reader(source.make_mutation_reader(schema, permit), [&] (const dht::decorated_key& dk) { return (include == partitions.contains(dk)); });
    };

    for (const auto& [name, source] : sources) {
        fmt::print(std::cout, "Filtering {}... ", name);

        auto reader = make_reader(source);
        auto close_reader = deferred_close(reader);

        // Peek the reader to see if it has any content after filtering.
        if (!reader.peek().get()) {
            fmt::print(std::cout, "no output\n");
            continue;
        }

        const auto new_generation = sstables::generation_type(utils::UUID_gen::get_time_UUID());

        auto writer_cfg = sst_man.configure_writer("scylla-sstable");
        auto new_sst = sst_man.make_sstable(schema, sst_man.attach_table_storage(*schema, local), new_generation, sstables::sstable_state::normal, new_version, new_format);

        new_sst->write_components(
                std::move(reader),
                include ? partitions.size() : 1 /* cannot estimate overlap, so just use 1, the bloom filter will be regenerated at seal time */,
                schema,
                writer_cfg,
                encoding_stats{}).get();

        close_reader.cancel();

        fmt::print(std::cout, "output written to {}\n", new_sst->get_filename());
    }
}

void split_operation(schema_ptr schema, reader_permit permit, const std::vector<sstables::shared_sstable>& sstables,
        sstables::sstables_manager& sst_man, const db::config&, const bpo::variables_map& vm) {
    if (sstables.empty()) {
        throw std::invalid_argument("no sstables specified on the command line");
    }

    if (!vm.count("split-token")) {
        throw std::invalid_argument("no split tokens specified, use --split-token");
    }

    const auto output_dir = vm["output-dir"].as<std::string>();
    validate_output_dir(output_dir);

    const auto local = data_dictionary::make_local_options(output_dir);

    const auto new_format = sstables::sstable_format_types::big;
    const auto new_version = vm.contains("sstable-version")
        ? sstables::version_from_string(vm["sstable-version"].as<std::string>())
        : sst_man.get_preferred_sstable_version();

    // Parse split tokens
    auto split_token_strings = vm["split-token"].as<std::vector<sstring>>();
    std::vector<dht::token> split_tokens;
    split_tokens.reserve(split_token_strings.size());
    for (const auto& token_str : split_token_strings) {
        try {
            split_tokens.push_back(dht::token::from_sstring(token_str));
        } catch (...) {
            throw std::invalid_argument(fmt::format("invalid token: {}", token_str));
        }
    }

    // Sort tokens to ensure proper ordering
    std::ranges::sort(split_tokens);

    auto sources = create_mutation_sources(sstables, vm.count("merge"));

    sst_log.info("Splitting {} sstable(s) by {} token(s)", sources.size(), split_tokens.size());

    // Create classifier function that maps tokens to groups
    auto classify = [split_tokens = std::move(split_tokens)] (dht::token t) -> mutation_writer::token_group_id {
        // Find the first split token that is greater than t
        // The token belongs to the group with that index
        auto it = std::ranges::upper_bound(split_tokens, t);
        return std::distance(split_tokens.begin(), it);
    };

    for (const auto& [name, source] : sources) {
        fmt::print(std::cout, "Splitting {}...\n", name);

        std::vector<std::string> output_files;

        auto consumer = [&] (mutation_reader reader) -> future<> {
            const auto new_generation = sstables::generation_type(utils::UUID_gen::get_time_UUID());
            auto new_sst = sst_man.make_sstable(schema, sst_man.attach_table_storage(*schema, local), new_generation, sstables::sstable_state::normal, new_version, new_format);

            auto writer_cfg = sst_man.configure_writer("scylla-sstable");

            co_await new_sst->write_components(
                    std::move(reader),
                    1,
                    schema,
                    writer_cfg,
                    encoding_stats{});

            output_files.push_back(fmt::to_string(new_sst->get_filename()));
        };

        auto reader = source.make_mutation_reader(schema, permit);

        mutation_writer::segregate_by_token_group(std::move(reader), classify, std::move(consumer)).get();

        fmt::print(std::cout, "  Generated {} output sstable(s):\n", output_files.size());
        for (const auto& file : output_files) {
            fmt::print(std::cout, "    {}\n", file);
        }
    }
}

const std::vector<operation_option> global_options {
    typed_option<sstring>("schema-file", "schema.cql", "use the file containing the schema description as the schema source"),
    typed_option<sstring>("keyspace", "keyspace name"),
    typed_option<sstring>("table", "table name"),
    typed_option<>("system-schema", "the table designated by --keyspace and --table is a system table, use the hard-coded in-memory hard-coded schema as the schema source"),
    typed_option<>("schema-tables", "use the schema-tables as the schema source (see --scylla-yaml-file and --scylla-data-dir)"
            ", the name of the table can be provided with --keyspace and --table or left to auto-detect if possible"),
    typed_option<>("sstable-schema", "use the schema stored in the sstable itself as the schema source"),
    typed_option<sstring>("scylla-yaml-file", "path to the scylla.yaml config file, to obtain the data directory path from,"
            " this can be also provided directly with --scylla-data-dir"),
    typed_option<sstring>("scylla-data-dir", "path to the scylla data dir (usually /var/lib/scylla/data), to read the schema tables from"),
    typed_option<>("ignore-incomplete-sstables", "skip sstables which have components missing, instead of failing;"
            " useful with the sstables of a running node, which can be deleted while being loaded"),
    typed_option<>("ignore-unsealed-sstables", "skip the sstables named on the command line which are not sealed (have a TOC.txt.tmp)"
            ", instead of failing; useful with the sstables of a running node, which can be in the middle of being"
            " written or deleted; if no sstables are left to process, the operation is not run: the output is empty"
            " and the exit code is 0, the reason is printed to stderr"),
};

const std::vector<operation_option> global_positional_options{
    typed_option<std::vector<sstring>>("sstables", "sstable(s) to process for operations that have sstable inputs, can also be provided as positional arguments", -1),
};

const std::map<operation, operation_func> operations_with_func{
/* dump-data */
    {{"dump-data",
            "Dump content of sstable(s)",
fmt::format(R"(
Dump the content of the data component. This component contains the data-proper
of the sstable. This might produce a huge amount of output. In general the
human-readable output will be larger than the binary file.

It is possible to filter the data to print via the --partition or
--partitions-file options. Both expect partition key values in the hexdump
format.

Supports both a text and JSON output. The text output uses the built-in scylla
printers, which are also used when logging mutation-related data structures.

For more information, see: {}
)", doc_link("operating-scylla/admin-tools/scylla-sstable#dump-data")),
            {
                    typed_option<std::vector<sstring>>("partition", "partition(s) to filter for, partitions are expected to be in the hex format"),
                    typed_option<sstring>("partitions-file", "file containing partition(s) to filter for, partitions are expected to be in the hex format"),
                    typed_option<>("merge", "merge all sstables into a single mutation fragment stream (use a combining reader over all sstable readers)"),
                    typed_option<>("no-skips", "don't use skips to skip to next partition when the partition filter rejects one, this is slower but works with corrupt index"),
                    typed_option<std::string>("output-format", "json", "the output-format, one of (text, json)"),
            }},
            sstable_consumer_operation<dumping_consumer>},
/* dump-index */
    {{"dump-index",
            "Dump content of sstable index(es)",
fmt::format(R"(
Dump the content of the index component. Contains the partition-index of the data
component. This is effectively a list of all the partitions in the sstable, with
their starting position in the data component and optionally a promoted index,
which contains a sampled index of the clustering rows in the partition.
Positions (both that of partition and that of rows) is valid for uncompressed
data.

For more information, see: {}
)", doc_link("operating-scylla/admin-tools/scylla-sstable#dump-index"))},
            dump_index_operation},
/* dump-compression-info */
    {{"dump-compression-info",
            "Dump content of sstable compression info(s)",
fmt::format(R"(
Dump the content of the compression-info component. Contains compression
parameters and maps positions into the uncompressed data to that into compressed
data. Note that compression happens over chunks with configurable size, so to
get data at a position in the middle of a compressed chunk, the entire chunk has
to be decompressed.

For more information, see: {}
)", doc_link("operating-scylla/admin-tools/scylla-sstable#dump-compression-info"))},
            dump_compression_info_operation},
/* dump-summary */
    {{"dump-summary",
            "Dump content of sstable summary(es)",
fmt::format(R"(
Dump the content of the summary component. The summary is a sampled index of the
content of the index-component. An index of the index. Sampling rate is chosen
such that this file is small enough to be kept in memory even for very large
sstables.

For more information, see: {}
)", doc_link("operating-scylla/admin-tools/scylla-sstable#dump-summary"))},
            dump_summary_operation},
/* dump-statistics */
    {{"dump-statistics",
            "Dump content of sstable statistics(s)",
fmt::format(R"(
Dump the content of the statistics component. Contains various metadata about the
data component. In the sstable 3 format, this component is critical for parsing
the data component.

For more information, see: {}
)", doc_link("operating-scylla/admin-tools/scylla-sstable#dump-statistics"))},
            dump_statistics_operation},
/* dump-scylla-metadata */
    {{"dump-scylla-metadata",
            "Dump content of sstable scylla metadata(s)",
fmt::format(R"(
Dump the content of the scylla-metadata component. Contains scylla-specific
metadata about the data component. This component won't be present in sstables
produced by Apache Cassandra.

For more information, see: {}
)", doc_link("operating-scylla/admin-tools/scylla-sstable#dump-scylla-metadata"))},
            dump_scylla_metadata_operation},
/* validate */
    {{"validate",
            "Validate the sstable(s), same as scrub in validate mode",
fmt::format(R"(
Validates the content of the sstable on the mutation-fragment level, see
https://docs.scylladb.com/operating-scylla/admin-tools/scylla-sstable#sstable-content
for more details.
Any parsing errors will also be detected, but after successful parsing the
validation will happen on the fragment level.

For more information, see: {}
)", doc_link("operating-scylla/admin-tools/scylla-sstable#validate"))},
            validate_operation},
/* scrub */
    {{"scrub",
            "Scrub the sstable(s), in the specified mode",
fmt::format(R"(
Read and re-write the sstable, getting rid of or fixing broken parts, depending
on the selected mode.
Output sstables are written to the directory specified via `--output-dir`.
They will be written with the BIG format and the highest supported sstable
format, with generations chosen by scylla-sstable.

For more information, see: {}
)", doc_link("operating-scylla/admin-tools/scylla-sstable#scrub")),
            {
                    typed_option<std::string>("scrub-mode", "scrub mode to use, one of (abort, skip, segregate, validate)"),
                    typed_option<std::string>("output-dir", ".", "directory to place the scrubbed sstables to"),
            }},
            scrub_operation},
/* validate-checksums */
    {{"validate-checksums",
            "Validate the checksums of the sstable(s)",
fmt::format(R"(
Validate both the whole-file and the per-chunk checksums of the data component.

For more information, see: {}
)", doc_link("operating-scylla/admin-tools/scylla-sstable#validate-checksums"))},
            validate_checksums_operation},
/* decompress */
    {{"decompress",
            "Decompress sstable(s)",
R"(
Decompress Data.db if compressed. Noop if not compressed. The decompressed data
is written to Data.db.decompressed. E.g. for an sstable:

    md-12311-big-Data.db

the output will be:

    md-12311-big-Data.db.decompressed
)"},
            decompress_operation},
/* write */
    {{"write",
            "Write an sstable",
fmt::format(R"(
Write an sstable based on the input provided via --input-file and
--input-format.

The input formats are supported: CQL and JSON

CQL
---

Write output sstable(s) based on the CQL statements provided in the input.
The following statements are supported: INSERT, UPDATE and DELETE.
The statements are expected to be separated by semicolons.
The statements do not need to be ordered in any way.
The table lives in the scylla_sstable keyspace (to avoid collisions in case the
sstables belong to a system keyspace), which is already selected when the
statements are run, so the table name doesn't have to be qualified with it (but
it can be).

Data is buffered in memory, in a memtable. This provides the required ordering
to the incoming statements. When the memtable reaches its maximum size, it is
flushed and a new output sstable is created. Consequently, multiple output
sstables can be created for large enough inputs.
The maximum size of the memtable can be controlled via the --memory-limit command
line argument, which defaults to 1MiB.

Reading the statements from the input file happens via a streaming parser, it is
safe to provide input files of any size.

JSON
----

Wite an sstable based on the JSON representation of the content. The JSON
representation has to have the same schema as that of a single sstable
from the output of the dump-data operation (corresponding to the $SSTABLE
symbol).

Note that "write" doesn't yet support all the features of the scylladb
storage engine. The following is not supported:
* Counters.
* Non-strictly atomic cells, this includes frozen multi-cell types like
  collections, tuples and UDTs.

Parsing uses a streaming json parser, it is safe to pass in input-files
of any size.

Produces a single output sstable.

Output SSTables
---------------

The output sstable(s) will use the BIG format, the highest supported sstable
format (can be changed with --sstable-version) and random UUID generation
(printed to stdout). By default it is placed in the local directory, can be
changed with --output-dir. If the output sstable clashes with an existing
sstable, the write will fail.

For more information, see: {}
)", doc_link("operating-scylla/admin-tools/scylla-sstable#write")),
            {
                    typed_option<std::string>("input-file", "the file containing the input"),
                    typed_option<std::string>("input-format", "text", "the input-format, one of (cql, json)"),
                    typed_option<size_t>("memory-limit", 1 << 20, "the maximum amount of memory in bytes to use for the memtable buffering the query results (default 1MiB)"),
                    typed_option<std::string>("output-dir", ".", "directory to place the output sstable(s) to"),
                    typed_option<std::string>("validation-level", "clustering_key", "degree of validation on the output, one of (partition_region, token, partition_key, clustering_key)"),
                    typed_option<std::string>("sstable-version", "SSTable format version, (e.g. \"me\", \"mu\")"),
            }},
            write_operation},
/* script */
    {{"script",
            "Run a script on content of an sstable",
fmt::format(R"(
Read the sstable(s) and pass the resulting fragment stream to the script
specified by `--script-file`. Currently only Lua scripts are supported.

For more information, see: {}
)", doc_link("operating-scylla/admin-tools/scylla-sstable#script")),
            {
                typed_option<>("merge", "merge all sstables into a single mutation fragment stream (use a combining reader over all sstable readers)"),
                typed_option<std::string>("script-file", "script file to load and execute"),
                typed_option<program_options::string_map>("script-arg", {}, "parameter(s) for the script"),
            }},
            script_operation},
/* shard-of */
    {{"shard-of",
            "Print out the shard which 'owns' the sstable",
            "Print out the intersection(s) of the shard-ranges and the partition ranges",
            {
                typed_option<unsigned>("shards", "the number of shards the source scylla instance has"),
                typed_option<unsigned>("ignore-msb-bits", 12u, "'murmur3_partitioner_ignore_msb_bits' set by scylla.yaml"),
                typed_option<>("tablets", "assume that tokens are distributed with tablets"),
                typed_option<>("vnodes", "assume that tokens are distributed with vnodes"),
            }},
            shard_of_operation},
/* query */
    {{"query",
            "Run a query on the content of the sstable(s)",
fmt::format(R"(
The query is run on the combined content of all input sstables.

By default, the following query is run: SELECT * FROM $table.
Custom queries can be provided either via the --query (on the command-line) or
via --query-file (in a file).
When writing queries by hand, there are some things to keep in in mind:
* The keyspace of the table is changed to scylla_sstable. This is to avoid any
  collisions in case the sstables belong to a system keyspace. The queries are
  run with this keyspace already selected, so the table name doesn't have to be
  qualified with it (but it can be).
* If the schema is read from the sstable itself, partition key columns will be
  $pk0..$pkN and clustering key columns will be $ck0..$ckN. This is because the
  in-sstable schema doesn't contain key column names.
  If the table-name wasn't provided with --table, the table name will be
  my_table.

Chose the output format with --output-format. Text is similar to CQLSH text
output, while json is similar to SELECT JSON output.
Default output format is text.

This operation needs a temporary directory to write files to -- as it sets up a
cql_test_env. This temporary directory will have a size of a couple of megabytes.
By default it will create this in /tmp, this can be changed with the `TEMPDIR`
environment variable. This temporary directory is removed on exit.

For more information, see: {}
)", doc_link("operating-scylla/admin-tools/scylla-sstable#query")),
            {
                typed_option<std::string>("query,q", "execute the query provided on the command-line"),
                typed_option<std::string>("query-file", "execute the query from the file, the file is expected to contain a single query"),
                typed_option<std::string>("output-format", "text", "the output-format, one of (text, json)"),
            }},
            query_operation},
/* upgrade */
    {{"upgrade",
            "Upgrade sstable(s) to the highest supported version and apply the latest schema",
fmt::format(R"(
This command is an offline version of nodetool upgradesstables.
Applies the latest sstable version and the latest schema to the sstables.

To apply the latest schema, it is advised to use the system schema tables as the
schema source.
It is possible to apply an altered schema to the sstable, by providing the altered
schema via the schema-file option. Do this with care as incompatible changes to
columns, can cause crashes or data-loss. Also, not all schema options can be
directly expressed in CQL. Editing schema options (the part after WITH) is safe.

The sstable version can be selected manually with the --sstable-version option,
by default the latest supported version is used. Valid options are sstable
versions which are supported for writing: mc, md, me, ms, mt, mu.

Mapping of input sstables to output sstables is printed to stdout.

For more information, see: {}
)", doc_link("operating-scylla/admin-tools/scylla-sstable#upgrade")),
            {
                typed_option<std::string>("output-dir", ".", "directory to place the output sstable(s) to"),
                typed_option<std::string>("sstable-version", "sstable version to use, defaults to the same version as ScyllaDB would"),
                typed_option<>("all", "upgrade all sstables, even if they are already at the requested version"),
                typed_option<>("ignore-component-digest-mismatch", "ignore component digest mismatches when loading sstables;"
                        " useful for recovering sstables with corrupted non-vital components or working around bugs in digest calculation"),
            }},
            upgrade_operation},
/* dump-schema */
    {{"dump-schema",
            "Dump the schema of a table or sstable",
fmt::format(R"(
Dump the schema of the table or sstable in CQL describe table format.

The schema is obtained via the regular schema sources, that all operations use.
If the schema is obtained from the system schema tables, or it is a
system-schema, no sstable argument is required.
As usual, it is possible to dump the schema from just the sstable itself.

Important note: the dumped schema will always be a `CREATE TABLE` statement,
even if the table is in fact a materialized view or an index. This schema is
enough to understand and parse the sstable data, but it may not be enough
to recreate the table or write new sstables for it.

For more information, see: {}
)", doc_link("operating-scylla/admin-tools/scylla-sstable#dump-schema")),
            {
            }},
            dump_schema_operation},
/* dump */
    {{"dump",
            "Dump one or more components of sstable(s)",
fmt::format(R"(
Dump one or more components of the sstable(s) into a single JSON object per
sstable. The output format is:

    {{"sstables": {{"/path/to/Data.db": {{"component-name": <component>, ...}}, ...}}}}

The components to dump must be specified via --components (a comma-separated
list) or --all-components (to dump all supported components). If neither is
provided, the command exits with an error.

Supported component names: {}

The "data" component uses the same format as dump-data.

For more information, see: {}
)", fmt::join(all_dump_components, ", "), doc_link("operating-scylla/admin-tools/scylla-sstable#dump")),
            {
                    typed_option<std::vector<sstring>>("components", "component(s) to dump, a comma-separated list of component names"),
                    typed_option<>("all-components", "dump all supported components"),
            }},
            dump_operation},
    {{"filter",
            "Filter the sstable(s), including/excluding specified partitions",
fmt::format(R"(
The partition list can be provided either via the --partition command line
argument, or via a file path passed to the the --partitions-file argument.
The file should contain one partition key per line.
Partition keys should be provided in the hex format.

With --include, only the specified partitions are kept from the input
sstable(s). With --exclude, the specified partitions are discarded and
won't be written to the output sstable(s).
It is possible that certain input sstable(s) won't have any content left after
the filtering. These input sstable(s) will not have a matching output sstable.

By default, each input sstable is filtered individually. Use --merge to filter
the combined content of all input sstables, producing a single output sstable.

Output sstables use the latest supported sstable format (can be changed with
--sstable-version).

For more information, see: {}
)", doc_link("operating-scylla/admin-tools/scylla-sstable#filter")),
            {
                typed_option<std::string>("output-dir", ".", "directory to place the output sstable(s) to"),
                typed_option<std::string>("sstable-version", "sstable version to use, defaults to the same version as ScyllaDB would"),
                typed_option<>("include", "include only the specified partition(s) in the output, discard the rest"),
                typed_option<>("exclude", "exclude the specified partition(s) from the output, keep the rest"),
                typed_option<>("merge", "combine all sstable(s) into a single output sstable"),
                typed_option<std::vector<sstring>>("partition", "partition(s) to filter for, partitions are expected to be in the hex format"),
                typed_option<sstring>("partitions-file", "file containing partition(s) to filter for, partitions are expected to be in the hex format"),
            }},
            filter_operation},
/* split */
    {{"split",
            "Split sstable(s) by token boundaries",
fmt::format(R"(
Split input sstable(s) into multiple output sstables based on the provided
token boundaries. The input sstable(s) are divided according to the specified
split tokens, creating one output sstable per token range.

Tokens should be provided via the --split-token option. Multiple tokens can
be specified by repeating the option. The tokens will be sorted automatically
to ensure proper ordering.

For N split tokens, N+1 output sstables will be generated:
- First sstable: from minimum token to first split token
- Middle sstables: between consecutive split tokens
- Last sstable: from last split token to maximum token

By default, each input sstable is split individually. Use --merge to split
the combined content of all input sstables, producing a single set of output
sstables.

Output sstables use the latest supported sstable format (can be changed with
--sstable-version) and are written to the directory specified by --output-dir.

For more information, see: {}
)", doc_link("operating-scylla/admin-tools/scylla-sstable#split")),
            {
                typed_option<std::string>("output-dir", ".", "directory to place the output sstable(s) to"),
                typed_option<std::string>("sstable-version", "sstable version to use, defaults to the same version as ScyllaDB would"),
                typed_option<std::vector<sstring>>("split-token,t", "token boundary for splitting (can be specified multiple times)"),
                typed_option<>("merge", "combine all input sstable(s) into a single stream before splitting"),
            }},
            split_operation},
/* layout */
    {{"layout",
            "Describe the layout of the sstables of a table",
fmt::format(R"(
Describe how the sstables of a table are organized by its compaction strategy.
Incremental and size-tiered compaction organize sstables into runs, leveled
compaction into levels and time-window compaction into time windows. The
sstables are grouped accordingly, and each group is annotated with the aggregate
of the sstables in it.

The compaction strategy, its options and the tombstone_gc mode are the ones of
the schema. --strategy and --strategy-option are shortcuts for describing the
layout in the terms of another strategy, useful when the schema is not available
-- in which case the schema loader falls back to the default, incremental
compaction. Everything else the description depends on is a property of the
schema too, so overriding the schema itself, with --schema-file, customizes all
of it.

Sstables belonging to different compaction groups are described separately, as
compaction only ever considers sstables of the same compaction group. For a
tablet-based table the compaction group is the tablet, which is looked up in
system.tablets, located in the data dir. If system.tablets lives elsewhere, its
directory can be provided with --system-tablets-dir. For a vnode-based table the
compaction group is the shard, which is derived from the sharding parameters of
the node, read from system.topology; --shards and --ignore-msb-bits provide them
when it cannot be read, and are rejected for a tablet-based table, whose
sharding is its tablet map.

The table directory, or the keyspace and the table names, can be passed instead
of the individual sstables, in which case all the sstables of the table are
described.

Chose the columns to include with --columns and the order of the sstables within
each group with --sort. The supported columns are:
{}

For more information, see: {}
)",
        tools::layout_columns_help(),
        doc_link("operating-scylla/admin-tools/scylla-sstable#layout")),
            {
                typed_option<sstring>("strategy", "the compaction strategy to describe the layout in the terms of, one of"
                        " (ics, stcs, lcs, twcs), defaults to the compaction strategy of the schema"),
                typed_option<program_options::string_map>("strategy-option", {}, "compaction strategy option(s) overriding"
                        " those of the schema, e.g. --strategy-option compaction_window_unit=HOURS"),
                typed_option<sstring>("columns", tools::default_layout_columns(),
                        "the columns to include, a comma-separated list of column names, or \"all\" for all of them"),
                typed_option<sstring>("sort", "size:desc", "the columns to order the sstables of each group by, a"
                        " comma-separated list of column[:asc|desc], in decreasing order of relevance"),
                typed_option<sstring>("system-tablets-dir", "tablet-based tables only: path to the directory containing"
                        " the sstables of system.tablets, when it cannot be located in the data dir"),
                typed_option<unsigned>("shards", "vnode-based tables only: the number of shards the source scylla"
                        " instance has, defaults to the one recorded in system.topology"),
                typed_option<unsigned>("ignore-msb-bits", "vnode-based tables only:"
                        " 'murmur3_partitioner_ignore_msb_bits' set by scylla.yaml, defaults to the one recorded in"
                        " system.topology"),
                typed_option<std::string>("output-format", "text", "the output-format, one of (text, json)"),
            }},
            tools::layout_operation},
};

} // anonymous namespace

namespace tools {

int scylla_sstable_main(int argc, char** argv) {
    constexpr auto description_template =
R"(scylla-{} - a multifunctional command-line tool to examine the content of sstables.

Usage: scylla sstable {{operation}} [--option1] [--option2] ... [{{sstable_path1}}] [{{sstable_path2}}] ...

Contains various tools (operations) to examine or produce sstables.

# Operations

The operation to execute is the mandatory, first positional argument.
Operations write their output to stdout, or file(s). Logs are written to
stderr, with a logger called {}.

The supported operations are:
{}

For more details on an operation, run: scylla sstable {{operation}} --help

# Sstables

Operations that read sstables, take the sstables to-be-examined
as positional command line arguments. Sstables will be processed by the
selected operation one-by-one. Any number of sstables can be passed but
mind the open file limits and the memory consumption. Always pass the
path to the data component of the sstables (*-Data.db) even if you want
to examine another component.
NOTE: currently you have to prefix dir local paths with `./`.

# Schema

To be able to interpret the sstables, their schema is required. There
are multiple ways to obtain the schema:
* system schema
* schema file
* schema tables
* schema from the sstable itself

## System schema

If the examined sstables belong to a system table, whose schema is
hardcoded in ScyllaDB (and thus known), it is enough to provide just
the name of said table via the --keyspace and --table command line
parameters. Alternatively, the keyspace and tablename can be deduced from
the path of the sstable, if the sstable is in its natural directory, in
ScyllaDB's data dir.
The table has to be from one of the following system keyspaces:
* system
* system_schema
* system_distributed
* system_distributed_everywhere

## Schema file

The schema to read the sstables is read from a schema.cql file. This
should contain the keyspace and table definitions, any UDTs used and
dropped columns in the form of relevant CQL statements. The keyspace
definition is allowed to be missing, in which case one will be
auto-generated. Dropped columns should be present in the form of insert
statements into the system_schema.dropped_columns table.
Example scylla.cql:

    CREATE KEYSPACE ks WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': 1}};

    CREATE TYPE ks.type1 (f1 int, f2 text);

    CREATE TABLE ks.cf (pk int PRIMARY KEY, v frozen<type1>);

    INSERT
    INTO system_schema.dropped_columns (keyspace_name, table_name, column_name, dropped_time, type)
    VALUES ('ks', 'cf', 'v2', 1631011979170675, 'int');

In general you should be able to use the output of `DESCRIBE TABLE` or
the relevant parts of `DESCRIBE KEYSPACE` of `cqlsh` as well as the
`schema.cql` produced by snapshots.

## schema tables

The schema can be read from the schema tables located on disk.
The path to the data directory can be provided via multiple ways:
* autodetected from the sstable's path -- if the sstable(s) are located in their
  native table directory.
* --scylla-data-dir
* --scylla-yaml-file -- the scylla.yaml contains the data directory path(s).
* The SCYLLA_HOME and/or SCYLLA_CONF environment variables. These allow locating
  the scylla.yaml file.

This is the most complete method, which should always result in a complete schema.

## schema from the sstable itself

The sstable stores a basic schema in the statistics component, which can be used
for most operations on the sstable. This schema should be enough for all dump-
operations.

# Examples

Dump the content of the sstable:
$ scylla sstable dump-data /path/to/md-123456-big-Data.db

Dump the content of the two sstable(s) as a unified stream:
$ scylla sstable dump-data --merge /path/to/md-123456-big-Data.db /path/to/md-123457-big-Data.db

Validate the specified sstables:
$ scylla sstable validate /path/to/md-123456-big-Data.db /path/to/md-123457-big-Data.db


)";

    const auto operations = operations_with_func | std::views::keys | std::ranges::to<std::vector>();
    tool_app_template::config app_cfg{
            .name = app_name,
            .description = seastar::format(description_template, app_name, sst_log.name(), fmt::join(operations | std::views::transform([] (const auto& op) {
                return seastar::format("* {}: {}", op.name(), op.summary());
            }), "\n")),
            .logger_name = sst_log.name(),
            .lsa_segment_pool_backend_size_mb = 100,
            .operations = std::move(operations),
            .global_options = &global_options,
            .global_positional_options = &global_positional_options,
            .db_cfg_ext = db_config_and_extensions()
    };
    tool_app_template app(std::move(app_cfg));

    return app.run_async(argc, argv, [&app] (const operation& operation, const bpo::variables_map& app_config) {
        smp::invoke_on_all([] { cdc::register_cdc_partitioner(); }).get();

        // The sstables to work on can be named one by one, or by the directory
        // holding them. Tell which it is before anything looks at the arguments.
        std::optional<sstring> sstable_directory;
        try {
            sstable_directory = get_sstable_directory_argument(app_config);
        } catch (std::invalid_argument& e) {
            fmt::print(std::cerr, "error processing arguments: {}\n", e.what());
            return 1;
        }

        schema_ptr schema;
        std::optional<schema_with_source> schema_with_source;

        auto& dbcfg = *app.cfg().db_cfg_ext->db_cfg;

        sstring scylla_yaml_path;
        sstring scylla_yaml_path_source;

        if (app_config.count("scylla-yaml-file")) {
            scylla_yaml_path = app_config["scylla-yaml-file"].as<sstring>();
            scylla_yaml_path_source = "user provided";
        } else if (std::getenv("SCYLLA_CONF") || std::getenv("SCYLLA_HOME")) {
            scylla_yaml_path = db::config::get_conf_sub("scylla.yaml").string();
            scylla_yaml_path_source = "environment provided";
        } else {
            scylla_yaml_path = db::config::get_conf_sub("scylla.yaml").string();
            scylla_yaml_path_source = "dev default";

            // On production machines, the default of ./conf/scylla.yaml will not
            // work, try /etc/scylla/scylla.yaml instead.
            if (!file_exists(scylla_yaml_path).get()) {
                scylla_yaml_path = "/etc/scylla/scylla.yaml";
                scylla_yaml_path_source = "prod default";
            }
        }

        if (file_exists(scylla_yaml_path).get()) {
            dbcfg.read_from_file(scylla_yaml_path, [] (const sstring& opt, const sstring& msg, std::optional<::utils::config_file::value_status> status) {
                sst_log.debug("error processing configuration item: {} : {}", msg, opt);
            }).get();
            dbcfg.setup_directories();
            sst_log.debug("Successfully read scylla.yaml from {} location of {}", scylla_yaml_path_source, scylla_yaml_path);
        } else {
            dbcfg.experimental_features.set(db::experimental_features_t::all());
            sst_log.debug("Failed to read scylla.yaml from {} location of {}, some functionality may be unavailable", scylla_yaml_path_source, scylla_yaml_path);
        }

        dbcfg.enable_cache(false);
        dbcfg.volatile_system_keyspace_for_testing(true);

        // Like main.cc does, enable the strongly consistent tables' support
        // in the system schema if the configuration enables this experimental
        // feature - which it does if scylla.yaml wasn't found above. Without
        // this, loading the system schema fails, because the configuration
        // asks for system tables which can't be built while it's disabled.
        // This must be done before any system schema is built.
        replica::set_strongly_consistent_tables_enabled(dbcfg.check_experimental(
                db::experimental_features_t::feature::STRONGLY_CONSISTENT_TABLES));

        // Override whatever value the option has. Setting this to `true` is correct because
        // schema loader doesn't attempt to create any keyspace and doesn't go through any
        // validation code; there is no topology either. Thanks to that, we won't run into
        // any problems due to enforcing RF-rack-valid keyspaces.
        //
        // On the other hand, we gain access to the code hidden behind the option
        dbcfg.rf_rack_valid_keyspaces(true, ::utils::config_file::config_source::CommandLine);

        // Register schema initializer for default compression settings.
        //
        // Note that the initializer determines the default compression settings
        // from the `sstable_compression_user_table_options` in scylla.yaml.
        // If we fail to locate scylla.yaml, the initializer uses the default
        // values of the config option.
        //
        // The default values of the config option, and specifically the default
        // compression algorithm, is not hardcoded; it is either LZ4 or LZ4WithDicts
        // depending on whether the dictionary compression feature is enabled.
        // Since scylla-sstable has no context about features, we optimistically
        // assume that the feature is enabled.
        register_compression_initializer(dbcfg, true);

        // Apply the configured default speculative_retry value to user
        // tables, so that schemas built here match the node's.
        register_speculative_retry_initializer(dbcfg);

        {
            unsigned schema_sources = 0;
            schema_sources += !app_config["schema-file"].defaulted();
            schema_sources += app_config.contains("system-schema");
            schema_sources += app_config.contains("schema-tables");
            schema_sources += app_config.contains("sstable-schema");

            try {
                if (!schema_sources) {
                    sst_log.debug("No user-provided schema source, attempting to auto-detect it");
                    schema_with_source = try_load_schema_autodetect(app_config, dbcfg);
                } else if (schema_sources == 1) {
                    sst_log.debug("Single schema source provided");
                    schema_with_source = try_load_schema_from_user_provided_source(app_config, dbcfg);
                }
            } catch (const no_sstables_left& e) {
                // the schema was to come from the sstables, but all of them are skipped
                report_no_sstables_left(e.named, e.skipped_unsealed, e.skipped_incomplete);
                return 0;
            }
            if (schema_sources > 1) {
                fmt::print(std::cerr, "Multiple schema sources provided, please provide exactly one of: --schema-file, --system-schema, --schema-tables or --sstable-schema (with the accompanying --keyspace and --table if necessary)\n");
            }
        }
        if (schema_with_source) {
            schema = std::move(schema_with_source->schema);
            sst_log.debug("Succesfully loaded schema from {}{}, obtained from {}",
                    schema_with_source->source,
                    schema_with_source->path ? seastar::format(" ({})", schema_with_source->path->native()) : "",
                    schema_with_source->obtained_from);
            sst_log.trace("Loaded schema: {}", schema);
        } else {
            return 1;
        }

        gms::feature_service feature_service({get_disabled_features_from_db_config(dbcfg)});
        auto scf = make_sstable_compressor_factory_for_tests_in_thread();
        cache_tracker tracker;
        sstables::directory_semaphore dir_sem(1);
        abort_source abort;

        bool ignore_component_digest_mismatch = app_config.contains("ignore-component-digest-mismatch");

        sstables::sstables_manager::config sm_cfg {
            .available_memory = 1_GiB,
            .enable_sstable_key_validation = dbcfg.enable_sstable_key_validation(),
            .data_file_directories = dbcfg.data_file_directories(),
            .format = dbcfg.sstable_format,
            .ignore_component_digest_mismatch = ignore_component_digest_mismatch,
        };
        sstables::storage_manager::config stm_cfg;
        stm_cfg.object_storage_clients_memory = 100_MiB;
        stm_cfg.skip_metrics_registration = true;
        sharded<sstables::storage_manager> sstm;
        sstm.start(std::ref(dbcfg), stm_cfg).get();
        auto stop_sstm = defer([&sstm] noexcept { sstm.stop().get(); });

        db::nop_large_data_handler large_data_handler;
        db::nop_corrupt_data_handler corrupt_data_handler(db::corrupt_data_handler::register_metrics::no);

        reader_concurrency_semaphore rcs_sem(reader_concurrency_semaphore::no_limits{}, app_name, reader_concurrency_semaphore::register_metrics::no);
        auto stop_semaphore = deferred_stop(rcs_sem);

        const auto permit = rcs_sem.make_tracking_only_permit(schema, app_name, db::no_timeout, {});

        // Whoever asks the manager for the local host id -- the compaction
        // setup and the sstable writer do, from a coroutine -- cannot wait for
        // it, so resolve it here, while still in a seastar thread.
        const auto local_host_id = resolve_local_host_id(app_config, dbcfg, permit);

        feature_service.ms_sstable.enable();
        feature_service.mt_sstable.enable();
        feature_service.mu_sstable.enable();
        sstables::sstables_manager sst_man(
            "scylla_sstable",
            large_data_handler,
            corrupt_data_handler,
            sm_cfg,
            feature_service,
            tracker,
            dir_sem,
            [local_host_id] { return local_host_id; },
            *scf,
            abort,
            dbcfg.extensions().sstable_file_io_extensions(),
            current_scheduling_group(),
            &sstm.local());
        auto close_sst_man = deferred_close(sst_man);

        std::vector<sstables::shared_sstable> sstables;
        if (sstable_directory) {
            try {
                sstables = load_sstables_of_directory(schema, sst_man, std::filesystem::path(*sstable_directory),
                        app_config.contains("ignore-incomplete-sstables"));
            } catch (...) {
                fmt::print(std::cerr, "error loading the sstables of {}: {:t}\n",
                        *sstable_directory, std::current_exception());
                return 1;
            }
        } else if (app_config.count("sstables")) {
            const auto sstable_names = app_config["sstables"].as<std::vector<sstring>>();
            if (std::set(sstable_names.begin(), sstable_names.end()).size() != sstable_names.size()) {
                fmt::print(std::cerr, "error processing arguments: duplicate sstable arguments found\n");
                return 1;
            }
            loaded_sstables loaded;
            try {
                loaded = load_sstables(schema, sst_man, sstm.local(), sstable_names,
                        app_config.contains("ignore-incomplete-sstables"), app_config.contains("ignore-unsealed-sstables"));
            } catch (...) {
                fmt::print(std::cerr, "error loading sstables: {:t}\n", std::current_exception());
                return 1;
            }
            if (loaded.sstables.empty()) {
                // Unsealed sstables are expected in the data dir of a running
                // node, having nothing left after skipping them is not an error.
                report_no_sstables_left(sstable_names.size(), loaded.skipped_unsealed, loaded.skipped_incomplete);
                return 0;
            }
            sstables = std::move(loaded.sstables);
        }

        try {
            operations_with_func.at(operation)(schema, permit, sstables, sst_man, dbcfg, app_config);
        } catch (std::invalid_argument& e) {
            fmt::print(std::cerr, "error processing arguments: {}\n", e.what());
            return 1;
        } catch (...) {
            fmt::print(std::cerr, "error running operation: {:t}\n", std::current_exception());
            return 2;
        }

        return 0;
    });
}

} // namespace tools
