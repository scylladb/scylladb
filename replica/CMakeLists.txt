add_library(replica STATIC)
target_sources(replica
  PRIVATE
    distributed_loader.cc
    database.cc
    data_dictionary_snapshot.cc
    table.cc
    tablets.cc
    distributed_loader.cc
    memtable.cc
    exceptions.cc
    dirty_memory_manager.cc
    logstor/ondisk.cc
    logstor/segment_scanner.cc
    logstor/record_stream.cc
    logstor/segment_file.cc
    logstor/segment_pool.cc
    logstor/cache.cc
    logstor/single_row_partition.cc
    logstor/compaction_driver.cc
    logstor/compaction_policy.cc
    logstor/compaction_rate_controller.cc
    logstor/segment_manager.cc
    logstor/logstor.cc
    logstor/write_admission.cc
    logstor/readers.cc
    logstor/write_buffer.cc
    logstor/record_value.cc
    logstor/column_mapping_registry.cc
    logstor/record_merge.cc
    logstor/cluster_config_listener.cc
    multishard_query.cc
    mutation_dump.cc
    schema_describe_helper.cc
    querier.cc)
target_include_directories(replica
  PUBLIC
    ${CMAKE_SOURCE_DIR})
target_link_libraries(replica
  PUBLIC
    db
    absl::headers
    wasmtime_bindings
    Seastar::seastar
    xxHash::xxhash
  PRIVATE
    absl::raw_hash_set)
if (Scylla_USE_PRECOMPILED_HEADER_USE)
  target_precompile_headers(replica REUSE_FROM scylla-precompiled-header)
endif()

check_headers(check-headers replica
  GLOB_RECURSE ${CMAKE_CURRENT_SOURCE_DIR}/*.hh)
