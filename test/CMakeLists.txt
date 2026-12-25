find_package(jsoncpp REQUIRED)

add_subdirectory(lib)
add_subdirectory(perf)

#
# Add a scylla unit test
#
# add_scylla_test(<test_name>
#   [KIND <kind>]
#   [SOURCES <src>...])
#
# kind can be:
# * SEASTAR - a unit test that depends on the scylla sources and the
#   seastar test framework.
# * BOOST - a unit test that only depends on the listed sources and the
#   Boost test framework
# * UNIT - a test driven its own main(). and it depends on the
#   seastar test framework.
# test_name should map to a source file, such that ${test_name}.cc
# is a valid source file. If this isn't the case, please use the SOURCE
# param.
#
function(add_scylla_test name)
  cmake_parse_arguments(parsed_args
    ""
    "KIND"
    "LIBRARIES;SOURCES"
    ${ARGN})
  if(parsed_args_UNPARSED_ARGUMENTS)
    message(FATAL_ERROR "Unknown keywords given to 'add_scylla_test()': \"${parsed_args_UNPARSED_ARGUMENTS}\"")
  endif()

  if(parsed_args_KIND)
    set(kind ${parsed_args_KIND})
  else()
    set(kind "SEASTAR")
  endif()
  if(parsed_args_SOURCES)
    set(src "${parsed_args_SOURCES}")
  else()
    set(src "${name}.cc")
  endif()

  # CMake requires globally unique target names.  Prefix with the
  # directory path (e.g., test/manual/hint_test → test_manual_hint_test)
  # to avoid collisions between suites, while keeping the output binary
  # name matching configure.py via OUTPUT_NAME.
  cmake_path(RELATIVE_PATH CMAKE_CURRENT_SOURCE_DIR
    BASE_DIRECTORY "${CMAKE_SOURCE_DIR}"
    OUTPUT_VARIABLE dirname)
  string(REPLACE "/" "_" _target_prefix "${dirname}")
  set(target "${_target_prefix}_${name}")

  add_executable(${target} ${src})
  set_target_properties(${target} PROPERTIES OUTPUT_NAME ${name})
  add_dependencies(tests ${target})

  # A global property, not a variable: add_scylla_test() is called from the
  # suite subdirectories, so PARENT_SCOPE would only reach the scope of the
  # suite that called it, leaving the list empty here in test/.
  set_property(GLOBAL APPEND PROPERTY scylla_tests "${dirname}/${name}")

  target_include_directories(${target}
    PRIVATE
      ${CMAKE_SOURCE_DIR})
  target_link_libraries(${target}
    PRIVATE
      test-lib
      Seastar::seastar
      xxHash::xxhash)
  if(kind STREQUAL "SEASTAR")
    target_link_libraries(${target}
      PRIVATE
        Seastar::seastar_testing)
    # SEASTAR_TESTING_MAIN is provided by add_compile_definitions() in
    # the top-level CMakeLists.txt, matching configure.py's global define.
  elseif(kind STREQUAL "BOOST")
    target_link_libraries(${target}
      PRIVATE
        Boost::unit_test_framework)
  elseif(kind STREQUAL "UNIT")
    target_link_libraries(${target}
      PRIVATE
        Seastar::seastar_testing)
  else()
    message(FATAL_ERROR "unknown test KIND: ${kind}")
  endif()
  if(parsed_args_LIBRARIES)
    target_link_libraries(${target}
      PRIVATE
        ${parsed_args_LIBRARIES})
  endif()
endfunction()

option(BUILD_TESTING
  "Build the tests" ON)

if(BUILD_TESTING)
    add_custom_target(tests)
    add_dependencies(tests scylla)

    add_subdirectory(alternator)
    add_subdirectory(auth)
    add_subdirectory(backup)
    add_subdirectory(boost)
    add_subdirectory(cql)
    add_subdirectory(gossip)
    add_subdirectory(manual)
    add_subdirectory(raft)
    add_subdirectory(repair)
    add_subdirectory(resource/wasm)
    add_subdirectory(rest_api)
    add_subdirectory(schema)
    add_subdirectory(storage)
    add_subdirectory(tablets)
    add_subdirectory(topology)
    add_subdirectory(unit)
    add_subdirectory(vector_search)

    if(CMAKE_CONFIGURATION_TYPES)
      foreach(config ${CMAKE_CONFIGURATION_TYPES})
        string(APPEND build_mode
          "$<$<CONFIG:${config}>:${scylla_build_mode_${config}}>")
      endforeach()
    else()
      set(build_mode ${scylla_build_mode_${CMAKE_BUILD_TYPE}})
    endif()

    set(Scylla_TEST_REPEAT
      "1"
      CACHE
      STRING
      "How many times to repeat each unittest")
    set(Scylla_TEST_TIMEOUT
      "7200"
      CACHE
      STRING
      "How many seconds to allow for running all tests")
    add_custom_target(test
      COMMAND ./test.py --mode=${build_mode} --repeat=${Scylla_TEST_REPEAT} --timeout=${Scylla_TEST_TIMEOUT}
      WORKING_DIRECTORY ${CMAKE_SOURCE_DIR}
      USES_TERMINAL)
    add_dependencies(test tests)
endif()

if(CMAKE_CONFIGURATION_TYPES)
  set(by_products_option BYPRODUCTS test-list.phony.stamp)
endif()
get_property(scylla_tests GLOBAL PROPERTY scylla_tests)
add_custom_target(unit_test_list
  COMMAND echo -e "'$<LIST:JOIN,${scylla_tests},\\n>'"
  COMMENT "List configured unit tests"
  ${by_products_option}
  COMMAND_EXPAND_LISTS)
