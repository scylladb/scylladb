add_scylla_test(file_stream_test
  KIND SEASTAR)
add_scylla_test(hwlb_test
  KIND BOOST
  LIBRARIES db)
