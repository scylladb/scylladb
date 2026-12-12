/*
 * Copyright (C) 2024-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "tools/read_mutation.hh"
#include "readers/combined.hh"
#include "replica/database.hh"
#include "partition_slice_builder.hh"
#include "gms/feature_service.hh"
#include "db/extensions.hh"
#include "sstables/exceptions.hh"

#include <algorithm>
#include <seastar/util/closeable.hh>

sstable_manager_service::sstable_manager_service(const db::config& dbcfg, sstable_compressor_factory& scf)
    : corrupt_data_handler(db::corrupt_data_handler::register_metrics::no)
    , feature_service_impl(std::make_unique<gms::feature_service>(gms::feature_config{get_disabled_features_from_db_config(dbcfg)}, all_cluster_features()))
    , dir_sem(1)
    , sst_man("schema_loader", large_data_handler, corrupt_data_handler,
        sstables::sstables_manager::config {
            .available_memory = memory::stats().total_memory(),
            .data_file_directories = dbcfg.data_file_directories(),
        },
        feature_service, tracker, dir_sem, []{ return locator::host_id{}; }, scf, abort,
        dbcfg.extensions().sstable_file_io_extensions())
{
}

sstable_manager_service::~sstable_manager_service() = default;

future<std::filesystem::path> get_table_directory(std::filesystem::path scylla_data_path,
                                                  std::string_view keyspace_name,
                                                  std::string_view table_name) {
    auto system_tables_path = scylla_data_path / keyspace_name;
    auto system_tables_dir = co_await open_directory(system_tables_path.native());
    sstring found;
    // locate a directory named like
    //   "$scylla_data_path/system/tablets-fd4f7a4696bd3e7391bf99eb77e82a5c"
    auto h = system_tables_dir.list_directory([&] (directory_entry de) -> future<> {
        if (!found.empty()) {
            return make_ready_future();
        }
        if (!de.type) {
            throw std::runtime_error(fmt::format("failed to find directory: {}/{}: unrecognized type",
                                                 scylla_data_path, de.name));
        }
        if (*de.type != directory_entry_type::directory) {
            throw std::runtime_error(fmt::format("failed to find directory: {}/{}: not a directory",
                                                 scylla_data_path, de.name));
        }
        auto [cf_name, uuid] = replica::parse_table_directory_name(de.name);
        if (cf_name  != table_name) {
            return make_ready_future();
        }
        found = de.name;
        return make_ready_future();
    });
    co_await h.done();

    if (found.empty()) {
        throw std::runtime_error(fmt::format("failed to find directory for {}.{} under {}",
                                             keyspace_name, table_name, scylla_data_path));
    }
    co_return system_tables_path / found.c_str();
}

future<> query_system_table_offline(const db::config& dbcfg,
                                    std::filesystem::path scylla_data_path,
                                    schema_ptr schema,
                                    partition_key pk,
                                    std::optional<clustering_key> ck,
                                    reader_permit permit,
                                    std::function<void(const query::result_set_row&)> consumer,
                                    std::optional<std::filesystem::path> table_directory) {
    return async([=, pk = std::move(pk), ck = std::move(ck), consumer = std::move(consumer), &dbcfg] () mutable {
        sharded<sstable_manager_service> sst_man;
        auto scf = make_sstable_compressor_factory_for_tests_in_thread();
        sst_man.start(std::ref(dbcfg), std::ref(*scf)).get();
        auto stop_sst_man_service = deferred_stop(sst_man);

        auto directory = table_directory
                ? *table_directory
                : get_table_directory(scylla_data_path, schema->ks_name(), schema->cf_name()).get();
        auto mut = read_mutation_from_table_offline(sst_man, std::move(permit), std::move(directory),
                schema->ks_name(), [schema] { return schema; }, std::move(pk), std::move(ck));
        if (!mut) {
            return;
        }
        query::result_set result_set{*mut};
        for (const auto& row : result_set.rows()) {
            consumer(row);
        }
    });
}

mutation_opt read_mutation_from_table_offline(sharded<sstable_manager_service>& sst_man,
                                              reader_permit permit,
                                              std::filesystem::path table_path,
                                              std::string_view keyspace,
                                              std::function<schema_ptr()> table_schema,
                                              data_value primary_key,
                                              std::optional<data_value> clustering_key) {
    auto schema = table_schema();
    auto pk = partition_key::from_deeply_exploded(*schema, {std::move(primary_key)});
    auto ck = clustering_key
            ? std::optional(clustering_key::from_deeply_exploded(*schema, {std::move(*clustering_key)}))
            : std::nullopt;
    return read_mutation_from_table_offline(sst_man, std::move(permit), std::move(table_path), keyspace,
            std::move(table_schema), std::move(pk), std::move(ck));
}

static mutation_opt do_read_mutation_from_table_offline(sharded<sstable_manager_service>& sst_man,
                                              reader_permit permit,
                                              std::filesystem::path table_path,
                                              std::string_view keyspace,
                                              std::function<schema_ptr()> table_schema,
                                              partition_key pk,
                                              std::optional<clustering_key> ck) {
    sharded<sstables::sstable_directory> sst_dirs;
    sst_dirs.start(
        sharded_parameter([&sst_man] { return std::ref(sst_man.local().sst_man); }),
        sharded_parameter([&] { return table_schema(); }),
        sharded_parameter([&] { return std::ref(table_schema()->get_sharder()); }),
        table_path.native(),
        sstables::sstable_state::normal,
        sharded_parameter([] { return default_io_error_handler_gen(); })).get();
    auto stop_sst_dirs = deferred_stop(sst_dirs);

    // Must complete on all shards before any of them starts processing what it found.
    sst_dirs.invoke_on_all(&sstables::sstable_directory::scan_sstable_dir).get();

    using open_infos_t = std::vector<sstables::foreign_sstable_open_info>;
    auto sstable_open_infos = sst_dirs.map_reduce0(
        [] (sstables::sstable_directory& sst_dir) -> future<std::vector<sstables::foreign_sstable_open_info>> {
            co_await sst_dir.process_sstable_dir(sstables::sstable_directory::process_flags::read_only());
            const auto& unsorted_ssts = sst_dir.get_unsorted_sstables();
            open_infos_t open_infos;
            open_infos.reserve(unsorted_ssts.size());
            for (auto& sst : unsorted_ssts) {
                open_infos.push_back(co_await sst->get_open_info());
            }
            co_return open_infos;
        },
        open_infos_t{},
        [] (open_infos_t new_infos, open_infos_t collected) {
            std::ranges::move(new_infos, std::back_inserter(collected));
            return collected;
        }).get();
    if (sstable_open_infos.empty()) {
        return {};
    }

    std::vector<sstables::shared_sstable> sstables;
    sstables.reserve(sstable_open_infos.size());
    for (auto& open_info : sstable_open_infos) {
        auto sst = sst_dirs.local().load_foreign_sstable(open_info).get();
        sstables.push_back(std::move(sst));
    }

    auto schema = table_schema();
    auto dk = dht::decorate_key(*schema, pk);
    auto pr = dht::partition_range::make_singular(dk);
    auto pb = partition_slice_builder(*schema);
    if (ck) {
        pb.with_range(query::clustering_range::make({*ck, true}, {*ck, true}));
    }
    auto ps = pb.build();

    std::vector<mutation_reader> readers;
    readers.reserve(sstables.size());
    for (const auto& sst : sstables) {
        readers.emplace_back(sst->make_reader(schema, permit, pr, ps));
    }
    auto reader = make_combined_reader(schema, permit, std::move(readers));
    auto close_reader = deferred_close(reader);

    return read_mutation_from_mutation_reader(reader).get();
}

mutation_opt read_mutation_from_table_offline(sharded<sstable_manager_service>& sst_man,
                                              reader_permit permit,
                                              std::filesystem::path table_path,
                                              std::string_view keyspace,
                                              std::function<schema_ptr()> table_schema,
                                              partition_key pk,
                                              std::optional<clustering_key> ck) {
    // The directory of a running node is a moving target: its compaction can
    // remove an sstable the scan listed. Leaving that sstable out would miss the
    // rows moved to the compaction output, which is sealed by the time its
    // inputs are removed, so read the directory again to find it.
    constexpr int max_attempts = 10;
    for (int attempt = 1; ; ++attempt) {
        try {
            return do_read_mutation_from_table_offline(sst_man, permit, table_path, keyspace, table_schema, pk, ck);
        } catch (...) {
            if (attempt == max_attempts || !sstables::components_are_missing(std::current_exception())) {
                throw;
            }
        }
    }
}
