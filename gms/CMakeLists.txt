add_library(gms STATIC)
target_sources(gms
  PRIVATE
    application_state.cc
    endpoint_state.cc
    feature_service.cc
    generation-number.cc
    gossip_digest_ack2.cc
    gossip_digest_ack.cc
    gossip_digest_syn.cc
    gossiper.cc
    inet_address.cc
    versioned_value.cc
    version_generator.cc)
target_include_directories(gms
  PUBLIC
    ${CMAKE_SOURCE_DIR})
target_link_libraries(gms
  PUBLIC
    Seastar::seastar
    xxHash::xxhash
  PRIVATE
    db
    absl::headers
    # feature_service.cc lists the cluster features, which are defined in
    # the components that use them (see gms/feature.hh).
    alternator
    cdc
    cql3
    index
    message
    repair
    replica
    scylla-main
    scylla_auth
    scylla_locator
    service
    sstables)
if (Scylla_USE_PRECOMPILED_HEADER_USE)
  target_precompile_headers(gms REUSE_FROM scylla-precompiled-header)
endif()

check_headers(check-headers gms
  GLOB_RECURSE ${CMAKE_CURRENT_SOURCE_DIR}/*.hh)
