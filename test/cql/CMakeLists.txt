add_scylla_test(counter_test
  KIND SEASTAR)
add_scylla_test(duration_test
  KIND BOOST)
add_scylla_test(expr_test
  KIND BOOST
  LIBRARIES cql3)
add_scylla_test(generic_server_test
  KIND SEASTAR)
add_scylla_test(like_matcher_test
  KIND BOOST
  LIBRARIES utils)
add_scylla_test(rate_limiter_test
  KIND SEASTAR)
add_scylla_test(transport_test
  KIND SEASTAR)
add_scylla_test(types_test
  KIND SEASTAR)
add_scylla_test(virtual_table_mutation_source_test
  KIND SEASTAR)
add_scylla_test(wasm_alloc_test
  KIND SEASTAR)
add_scylla_test(wasm_test
  KIND SEASTAR)
