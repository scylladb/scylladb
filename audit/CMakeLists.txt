include(add_whole_archive)

add_library(scylla_audit STATIC)
target_sources(scylla_audit
  PRIVATE
    audit.cc
    audit_cf_storage_helper.cc
    audit_composite_storage_helper.cc
    audit_rfc5424_storage_helper.cc
    audit_rule.cc
    audit_syslog_storage_helper.cc
    preprocessed_audit_rules.cc
    syslog_message.cc)
target_include_directories(scylla_audit
  PUBLIC
    ${CMAKE_SOURCE_DIR})
target_link_libraries(scylla_audit
  PUBLIC
    Seastar::seastar
    xxHash::xxhash
  PRIVATE
    cql3)

if (Scylla_USE_PRECOMPILED_HEADER_USE)
  target_precompile_headers(scylla_audit REUSE_FROM scylla-precompiled-header)
endif()
add_whole_archive(audit scylla_audit)
