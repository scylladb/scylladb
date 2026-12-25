add_scylla_test(UUID_test
  KIND BOOST)
add_scylla_test(url_parse_test
  KIND BOOST)
add_scylla_test(advanced_rpc_compressor_test
  KIND SEASTAR)
add_scylla_test(allocation_strategy_test
  KIND BOOST)
add_scylla_test(anchorless_list_test
  KIND BOOST)

add_scylla_test(big_decimal_test
  KIND BOOST
  LIBRARIES utils)
add_scylla_test(bptree_test
  KIND SEASTAR
  LIBRARIES utils)
add_scylla_test(btree_test
  KIND SEASTAR)
add_scylla_test(bytes_ostream_test
  KIND BOOST
  LIBRARIES Seastar::seastar_testing)
add_scylla_test(cartesian_product_test
  KIND BOOST)
add_scylla_test(chunked_managed_vector_test
  KIND SEASTAR)
add_scylla_test(chunked_vector_test
  KIND BOOST)
add_scylla_test(config_test
  KIND SEASTAR)
add_scylla_test(crc_test
  KIND BOOST)
add_scylla_test(dict_trainer_test
  KIND SEASTAR)
add_scylla_test(double_decker_test
  KIND SEASTAR)
add_scylla_test(dynamic_bitset_test
  KIND BOOST
  LIBRARIES utils)
add_scylla_test(http_error_classification_test
  KIND SEASTAR
  LIBRARIES
    encryption)
add_scylla_test(enum_option_test
  KIND BOOST)
add_scylla_test(enum_set_test
  KIND BOOST)
add_scylla_test(estimated_histogram_test
  KIND BOOST)
add_scylla_test(exception_container_test
  KIND SEASTAR)
add_scylla_test(exceptions_test
  KIND SEASTAR)
add_scylla_test(flush_queue_test
  KIND SEASTAR)
add_scylla_test(fragmented_temporary_buffer_test
  KIND SEASTAR)
add_scylla_test(hash_test
  KIND SEASTAR)
add_scylla_test(hashers_test
  KIND SEASTAR)
add_scylla_test(hyperloglog_test
  KIND BOOST)
add_scylla_test(idl_test
  KIND BOOST
  LIBRARIES idl)
add_scylla_test(input_stream_test
  KIND BOOST
  LIBRARIES Seastar::seastar_testing)
add_scylla_test(interval_index_test
  KIND BOOST)
add_scylla_test(intrusive_array_test
  KIND SEASTAR)
add_scylla_test(json_test
  KIND BOOST
  LIBRARIES cql3)
add_scylla_test(limiting_data_source_test
  KIND SEASTAR)
add_scylla_test(linearizing_input_stream_test
  KIND BOOST)
add_scylla_test(lister_test
  KIND SEASTAR)
add_scylla_test(log_heap_test
  KIND BOOST)
add_scylla_test(logalloc_standard_allocator_segment_pool_backend_test
  KIND SEASTAR)
add_scylla_test(logalloc_test
  KIND SEASTAR)
add_scylla_test(lru_string_map_test
  KIND BOOST)
add_scylla_test(managed_bytes_test
  KIND BOOST
  LIBRARIES Seastar::seastar_testing)
add_scylla_test(managed_vector_test
  KIND SEASTAR)
add_scylla_test(map_difference_test
  KIND BOOST)
add_scylla_test(moving_average_rate_test
  KIND BOOST
  LIBRARIES utils)
add_scylla_test(murmur_hash_test
  KIND BOOST)
add_scylla_test(nonwrapping_interval_test
  KIND BOOST)
add_scylla_test(observable_test
  KIND BOOST)
add_scylla_test(pretty_printers_test
  KIND BOOST)
add_scylla_test(recent_entries_map_test
  KIND SEASTAR)
add_scylla_test(result_utils_test
  KIND SEASTAR)
add_scylla_test(reusable_buffer_test
  KIND SEASTAR)
add_scylla_test(reservoir_sampling_test
  KIND BOOST)
add_scylla_test(rest_client_test
  KIND SEASTAR)
add_scylla_test(rolling_max_tracker_test
  KIND BOOST)
add_scylla_test(rust_test
  KIND BOOST
  LIBRARIES inc)
add_scylla_test(serialization_test
  KIND BOOST)
add_scylla_test(serialized_action_test
  KIND SEASTAR)
add_scylla_test(small_vector_test
  KIND SEASTAR)
add_scylla_test(sorting_test
  KIND SEASTAR)
add_scylla_test(stall_free_test
  KIND SEASTAR)
add_scylla_test(stream_compressor_test
  KIND BOOST
  LIBRARIES
    Seastar::seastar_testing
    utils)
add_scylla_test(string_format_test
  KIND BOOST)
add_scylla_test(tagged_integer_test
  KIND SEASTAR)
add_scylla_test(top_k_test
  KIND BOOST)
add_scylla_test(unique_view_test
  KIND BOOST)
add_scylla_test(scoped_item_list_test
  KIND SEASTAR)
add_scylla_test(utf8_test
  KIND BOOST
  LIBRARIES utils)
add_scylla_test(vint_serialization_test
  KIND BOOST
   LIBRARIES
     scylla-main
     utils)
add_scylla_test(vle_test
  KIND BOOST)
add_scylla_test(wrapping_interval_test
  KIND BOOST)

add_scylla_test(combined_tests
  KIND SEASTAR
  SOURCES
    combined_tests.cc
    ../cql/aggregate_fcts_test.cc
    ../auth/audit_test.cc
    ../auth/auth_cache_test.cc
    ../auth/auth_test.cc
    ../auth/client_state_test.cc
    ../repair/batchlog_manager_test.cc
    ../cql/table_helper_test.cc
    ../storage/table_streaming_reader_test.cc
    ../storage/cache_algorithm_test.cc
    ../cql/castas_fcts_test.cc
    ../cdc/cdc_test.cc
    cluster_config_manager_test.cc
    ../schema/column_mapping_test.cc
    ../storage/commitlog_cleanup_test.cc
    ../storage/commitlog_raft_replay_test.cc
    ../storage/commitlog_test.cc
    ../auth/cql_auth_query_test.cc
    ../cql/cql_functions_test.cc
    ../cql/cql_query_group_test.cc
    ../cql/cql_query_large_test.cc
    ../cql/cql_query_test.cc
    ../schema/cql_ddl_test.cc
    ../storage/database_test.cc
    ../storage/data_listeners_test.cc
    ../storage/disk_space_monitor_test.cc
    ../storage/digest_checked_data_source_test.cc
    error_injection_test.cc
    ../index/external_index_test.cc
    ../vector_search/external_search_test.cc
    ../schema/extensions_test.cc
    ../cql/filtering_test.cc
    ../raft/group0_cmd_merge_test.cc
    ../raft/group0_test.cc
    ../raft/group0_voter_calculator_test.cc
    ../repair/hints_batchlog_flusher_test.cc
    ../index/index_with_paging_test.cc
    initial_cluster_config_test.cc
    ../cql/json_cql_query_test.cc
    ../storage/large_data_guardrail_test.cc
    ../cql/large_paging_state_test.cc
    largest_k_test.cc
    loading_cache_test.cc
    ../storage/logstor_compaction_driver_test.cc
    ../storage/logstor_compaction_policy_test.cc
    ../storage/logstor_index_test.cc
    ../storage/logstor_write_buffer_test.cc
    ../storage/memtable_test.cc
    ../storage/multishard_combining_reader_as_mutation_source_test.cc
    ../storage/multishard_query_test.cc
    ../storage/mutation_reader_test.cc
    ../storage/mutation_writer_test.cc
    ../topology/network_topology_strategy_test.cc
    ../lwt/paxos_state_test.cc
    ../cql/per_partition_rate_limit_test.cc
    pluggable_test.cc
    ../storage/querier_cache_test.cc
    ../cql/query_processor_test.cc
    ../storage/reader_concurrency_semaphore_test.cc
    ../repair/repair_test.cc
    replicator_test.cc
    ../auth/role_manager_test.cc
    ../cql/restrictions_test.cc
    ../storage/row_cache_test.cc
    ../schema/schema_change_test.cc
    ../schema/schema_change_cross_shard_test.cc
    ../schema/schema_registry_test.cc
    ../storage/scrub_test.cc
    ../index/secondary_index_test.cc
    ../topology/sessions_test.cc
    simple_value_with_expiry_test.cc
    ../cql/speculative_retry_config_test.cc
    ../storage/sstable_compaction_test.cc
    ../storage/sstable_compressor_factory_test.cc
    ../storage/sstable_compression_config_test.cc
    ../storage/sstable_directory_test.cc
    ../storage/sstables_manager_subscription_test.cc
    ../storage/sstable_set_test.cc
    ../tablets/sstable_tablet_streaming_test.cc
    ../cql/statement_restrictions_test.cc
    ../cql/storage_proxy_test.cc
    ../tablets/tablets_test.cc
    ../cql/tracing_test.cc
    ../cql/user_function_test.cc
    ../cql/user_types_test.cc
    ../mv/view_build_test.cc
    ../cql/virtual_reader_test.cc
    ../cql/virtual_table_test.cc
    ../tablets/vnodes_to_tablets_migration_test.cc
  LIBRARIES
    cql3
    idl
    tools
    utils)
