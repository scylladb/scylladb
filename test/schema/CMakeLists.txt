add_scylla_test(lock_tables_metadata_test
  KIND SEASTAR)
add_scylla_test(schema_changes_test
  KIND SEASTAR)
add_scylla_test(schema_loader_test
  KIND SEASTAR
  LIBRARIES tools)
