add_library(repair STATIC)
target_sources(repair
  PRIVATE
    repair.cc
    row_level.cc
    hash_sketch.cc
    row_hash_provider.cc
    sketch_history.cc
    incremental.cc)
target_include_directories(repair
  PUBLIC
    ${CMAKE_SOURCE_DIR})
target_link_libraries(repair
  PUBLIC
    idl
    absl::headers
    Seastar::seastar
    xxHash::xxhash)
if (Scylla_USE_PRECOMPILED_HEADER_USE)
  target_precompile_headers(repair REUSE_FROM scylla-precompiled-header)
endif()

check_headers(check-headers repair
  GLOB_RECURSE ${CMAKE_CURRENT_SOURCE_DIR}/*.hh)
