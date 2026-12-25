add_scylla_test(atomic_cell_or_collection_block_test
  KIND SEASTAR)
add_scylla_test(bloom_filter_test
  KIND SEASTAR)
add_scylla_test(broken_sstable_test
  KIND SEASTAR)
add_scylla_test(bti_index_test
  KIND SEASTAR)
add_scylla_test(bti_key_translation_test
  KIND BOOST)
add_scylla_test(bti_node_sink_test
  KIND BOOST)
add_scylla_test(bti_page_footer_test
  KIND SEASTAR)
add_scylla_test(cache_mutation_reader_test
  KIND SEASTAR)
add_scylla_test(cached_file_test
  KIND SEASTAR)
add_scylla_test(caching_options_test
  KIND BOOST)
add_scylla_test(canonical_mutation_test
  KIND SEASTAR)
add_scylla_test(cell_locker_test
  KIND SEASTAR)
add_scylla_test(checksum_utils_test
  KIND BOOST)
add_scylla_test(clustering_ranges_walker_test
  KIND SEASTAR)
add_scylla_test(compaction_group_test
  KIND SEASTAR)
add_scylla_test(comparable_bytes_test
  KIND SEASTAR
  LIBRARIES types)
add_scylla_test(compound_test
  KIND SEASTAR)
add_scylla_test(compress_test
  KIND BOOST)
add_scylla_test(continuous_data_consumer_test
  KIND SEASTAR)
add_scylla_test(decompressing_cursor_test
  KIND SEASTAR)
add_scylla_test(dirty_memory_manager_test
  KIND SEASTAR)
add_scylla_test(encrypted_file_test
  KIND SEASTAR
  LIBRARIES
    encryption)
add_scylla_test(encryption_at_rest_test
  KIND SEASTAR
  LIBRARIES
    encryption)
add_scylla_test(frozen_mutation_test
  KIND SEASTAR)
add_scylla_test(incremental_compaction_test
  KIND SEASTAR)
add_scylla_test(index_position_resolver_test
  KIND BOOST)
add_scylla_test(index_reader_test
  KIND SEASTAR)
add_scylla_test(keys_test
  KIND BOOST
  LIBRARIES idl schema)
add_scylla_test(logstor_file_test
  KIND SEASTAR)
add_scylla_test(logstor_recovery_test
  KIND SEASTAR)
add_scylla_test(logstor_test
  KIND SEASTAR)
add_scylla_test(mutation_fragment_test
  KIND SEASTAR)
add_scylla_test(mutation_query_test
  KIND SEASTAR)
add_scylla_test(mutation_reader_another_test
  KIND SEASTAR)
add_scylla_test(mutation_test
  KIND SEASTAR)
add_scylla_test(mvcc_test
  KIND SEASTAR)
add_scylla_test(position_range_utils_test
  KIND SEASTAR)
add_scylla_test(range_tombstone_list_test
  KIND BOOST)
add_scylla_test(sstable_3_x_test
  KIND SEASTAR)
add_scylla_test(sstable_conforms_to_mutation_source_test
  KIND SEASTAR)
add_scylla_test(sstable_datafile_test
  KIND SEASTAR)
add_scylla_test(sstable_generation_test
  KIND BOOST)
add_scylla_test(sstable_inexact_index_test
  KIND SEASTAR)
add_scylla_test(sstable_move_test
  KIND SEASTAR)
add_scylla_test(sstable_mutation_test
  KIND SEASTAR)
add_scylla_test(sstable_partition_index_cache_test
  KIND SEASTAR)
add_scylla_test(sstable_position_test
  KIND BOOST)
add_scylla_test(sstable_resharding_test
  KIND SEASTAR)
add_scylla_test(sstable_test
  KIND SEASTAR)
add_scylla_test(summary_test
  KIND BOOST)
add_scylla_test(symmetric_key_test
  KIND SEASTAR
  LIBRARIES
    encryption)
add_scylla_test(trie_traversal_test
  KIND SEASTAR)
add_scylla_test(trie_writer_test
  KIND BOOST)
add_scylla_test(row_cache_alloc_stress_test
  KIND UNIT)
add_scylla_test(row_cache_stress_test
  KIND UNIT)
