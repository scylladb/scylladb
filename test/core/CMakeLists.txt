add_scylla_test(UUID_test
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
add_scylla_test(http_error_classification_test
  KIND SEASTAR
  LIBRARIES
    encryption)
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
add_scylla_test(reservoir_sampling_test
  KIND BOOST)
add_scylla_test(rest_client_test
  KIND SEASTAR)
add_scylla_test(result_utils_test
  KIND SEASTAR)
add_scylla_test(reusable_buffer_test
  KIND SEASTAR)
add_scylla_test(rolling_max_tracker_test
  KIND BOOST)
add_scylla_test(rust_test
  KIND BOOST
  LIBRARIES inc)
add_scylla_test(scoped_item_list_test
  KIND SEASTAR)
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
add_scylla_test(url_parse_test
  KIND BOOST)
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
add_scylla_test(cross_shard_barrier_test
  KIND UNIT)
add_scylla_test(lsa_async_eviction_test
  KIND UNIT)
add_scylla_test(lsa_sync_eviction_test
  KIND UNIT)
