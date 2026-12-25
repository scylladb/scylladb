add_scylla_test(aws_error_injection_test
  KIND SEASTAR)
add_scylla_test(aws_errors_test
  KIND BOOST
  LIBRARIES utils)
add_scylla_test(gcp_object_storage_test
  KIND SEASTAR
  LIBRARIES scylla_encryption)
add_scylla_test(object_storage_upload_test
  KIND SEASTAR)
add_scylla_test(s3_test
  KIND SEASTAR
  LIBRARIES scylla_encryption utils)
add_scylla_test(tablet_aware_restore_test
  KIND SEASTAR)
