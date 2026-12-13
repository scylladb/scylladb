cmake_minimum_required(VERSION 3.28)

project(scylla)

# Disable CMake's automatic -fcolor-diagnostics injection (CMake 3.24+ adds
# it for Clang+Ninja). configure.py does not add any color diagnostics flags,
# so we clear the internal CMake variable to prevent injection.
set(CMAKE_CXX_COMPILE_OPTIONS_COLOR_DIAGNOSTICS "")
set(CMAKE_C_COMPILE_OPTIONS_COLOR_DIAGNOSTICS "")

list(APPEND CMAKE_MODULE_PATH
  ${CMAKE_CURRENT_SOURCE_DIR}/cmake
  ${CMAKE_CURRENT_SOURCE_DIR}/seastar/cmake)

# Set the possible values of build type for cmake-gui
set(scylla_build_types
    "Debug" "RelWithDebInfo" "Dev" "Sanitize" "Coverage")
if(DEFINED CMAKE_BUILD_TYPE)
    set_property(CACHE CMAKE_BUILD_TYPE PROPERTY STRINGS
     ${scylla_build_types})
    if(NOT CMAKE_BUILD_TYPE)
        set(CMAKE_BUILD_TYPE "RelWithDebInfo" CACHE
            STRING "Choose the type of build." FORCE)
        message(WARNING "CMAKE_BUILD_TYPE not specified, Using 'RelWithDebInfo'")
    elseif(NOT CMAKE_BUILD_TYPE IN_LIST scylla_build_types)
        message(FATAL_ERROR "Unknown CMAKE_BUILD_TYPE: ${CMAKE_BUILD_TYPE}. "
            "Following types are supported: ${scylla_build_types}")
    endif()
endif(DEFINED CMAKE_BUILD_TYPE)

option(Scylla_ENABLE_LTO "Turn on link-time optimization for the 'release' mode." ON)

include(mode.common)
get_property(is_multi_config GLOBAL PROPERTY GENERATOR_IS_MULTI_CONFIG)
if(is_multi_config)
    foreach(config ${CMAKE_CONFIGURATION_TYPES})
        include(mode.${config})
        list(APPEND scylla_build_modes ${scylla_build_mode_${config}})
    endforeach()
    add_custom_target(mode_list
        COMMAND ${CMAKE_COMMAND} -E echo "$<JOIN:${scylla_build_modes}, >"
        COMMENT "List configured modes"
        BYPRODUCTS mode-list.phony.stamp
        COMMAND_EXPAND_LISTS)
else()
    include(mode.${CMAKE_BUILD_TYPE})
    add_custom_target(mode_list
        ${CMAKE_COMMAND} -E echo "${scylla_build_mode}"
        COMMENT "List configured modes")
endif()

include(limit_jobs)

# Configure Seastar compile options to align with Scylla
set(CMAKE_CXX_STANDARD "26" CACHE INTERNAL "")
set(CMAKE_CXX_EXTENSIONS ON CACHE INTERNAL "")
set(CMAKE_CXX_SCAN_FOR_MODULES OFF CACHE INTERNAL "")
set(CMAKE_VISIBILITY_INLINES_HIDDEN ON)

# Global defines matching configure.py
# Since gcc 13, libgcc doesn't need the exception workaround
add_compile_definitions(SEASTAR_NO_EXCEPTION_HACK)
# Hacks needed to expose internal APIs for xxhash dependencies
add_compile_definitions(XXH_PRIVATE_API)
# Tell the code whether it is built against libstdc++, rather than have it
# test __GLIBCXX__: that macro comes from the library's headers, which a C++20
# module that imports the standard library does not see.
include(CheckCXXSymbolExists)
check_cxx_symbol_exists(__GLIBCXX__ version SCYLLA_LIBSTDCXX)
if(SCYLLA_LIBSTDCXX)
  add_compile_definitions(SCYLLA_LIBSTDCXX)
endif()

# Build the bundled fmt submodule rather than relying on whatever version
# happens to be installed on the host (matching configure.py). This must come
# before Seastar is configured below: for the in-tree Seastar build, CMake
# redirects Seastar's find_package(fmt) to this subdirectory's fmt::fmt target.
# Build fmt shared in Debug/Dev and static otherwise, matching Seastar's own
# linkage so fmt symbols don't end up in both libseastar and a static libfmt.
if(CMAKE_BUILD_TYPE STREQUAL "Debug" OR CMAKE_BUILD_TYPE STREQUAL "Dev")
    set(BUILD_SHARED_LIBS ON CACHE BOOL "" FORCE)
else()
    set(BUILD_SHARED_LIBS OFF CACHE BOOL "" FORCE)
endif()
set(FMT_INSTALL OFF CACHE BOOL "" FORCE)
set(FMT_TEST OFF CACHE BOOL "" FORCE)
set(FMT_DOC OFF CACHE BOOL "" FORCE)
set(FMT_FUZZ OFF CACHE BOOL "" FORCE)
# Build fmt's own C++20 module (the fmt-module target) instead of a
# hand-written wrapper; consumers just link fmt::fmt-module and `import fmt;`.
set(FMT_MODULE ON CACHE BOOL "" FORCE)
add_subdirectory(fmt)

# SEASTAR_TESTING_MAIN is added later (after add_subdirectory(seastar) and
# add_subdirectory(abseil)) to avoid leaking into the seastar subdirectory.
# If SEASTAR_TESTING_MAIN is defined globally before seastar, it causes a
# duplicate 'main' symbol in seastar_testing.

# Look for the c-ares that Conan installed, by its config file. Only
# CMAKE_PREFIX_PATH is searched, so the host's c-ares is never picked up here:
# without a Conan package, c-ares_FOUND is false and Seastar finds c-ares on
# its own. Sets c-ares_FOUND and, when found, c-ares_ROOT and the
# c-ares::cares target.
function(find_conan_c_ares)
    find_package(c-ares CONFIG QUIET
        NO_DEFAULT_PATH
        PATHS ${CMAKE_PREFIX_PATH})
    set(c-ares_FOUND "${c-ares_FOUND}" PARENT_SCOPE)
    if(c-ares_FOUND)
        cmake_path(GET c-ares_INCLUDE_DIR PARENT_PATH c-ares_ROOT)
        set(c-ares_ROOT "${c-ares_ROOT}" PARENT_SCOPE)
    endif()
endfunction()

if(is_multi_config)
    find_package(Seastar)
    # Seastar's .pc file names the shared c-ares library by its path, which
    # leaves no rpath to find it by. Link the target of the package that
    # Conan installed, if any, so that CMake adds the rpath.
    find_conan_c_ares()
    if(c-ares_FOUND)
        target_link_libraries(Seastar::seastar INTERFACE c-ares::cares)
    endif()
    # this is atypical compared to standard ExternalProject usage:
    # - Seastar's build system should already be configured at this point.
    # - We maintain separate project variants for each configuration type.
    #
    # Benefits of this approach:
    # - Allows the parent project to consume the compile options exposed by
    #   .pc file. as the compile options vary from one config to another.
    # - Allows application of config-specific settings
    # - Enables building Seastar within the parent project's build system
    # - Facilitates linking of artifacts with the external project target,
    #   establishing proper dependencies between them
    include(ExternalProject)

    # should be consistent with configure_seastar() in configure.py
    set(seastar_build_dir "${CMAKE_BINARY_DIR}/$<CONFIG>/seastar")
    ExternalProject_Add(Seastar
        SOURCE_DIR "${PROJECT_SOURCE_DIR}/seastar"
        CONFIGURE_COMMAND ""
        BUILD_COMMAND ${CMAKE_COMMAND} --build "${seastar_build_dir}"
          --target seastar
          --target seastar_testing
          --target seastar_perf_testing
          --target app_iotune
        BUILD_ALWAYS ON
        BUILD_BYPRODUCTS
          ${seastar_build_dir}/libseastar.$<IF:$<CONFIG:Debug,Dev>,so,a>
          ${seastar_build_dir}/libseastar_testing.$<IF:$<CONFIG:Debug,Dev>,so,a>
          ${seastar_build_dir}/libseastar_perf_testing.$<IF:$<CONFIG:Debug,Dev>,so,a>
          ${seastar_build_dir}/apps/iotune/iotune
          ${seastar_build_dir}/gen/include/seastar/http/chunk_parsers.hh
          ${seastar_build_dir}/gen/include/seastar/http/request_parser.hh
          ${seastar_build_dir}/gen/include/seastar/http/response_parser.hh
        INSTALL_COMMAND "")
    add_dependencies(Seastar::seastar Seastar)
    add_dependencies(Seastar::seastar_testing Seastar)
else()
    set(Seastar_TESTING ON CACHE BOOL "" FORCE)
    set(Seastar_MODULE ON CACHE BOOL "" FORCE)
    # Consume fmt through `import fmt;`; pairs with the attach-to-global fmt
    # module below. Seastar_IMPORT_FMT itself stays off: it only affects
    # Seastar's install interface, and with it Seastar expects fmt::fmt-module
    # to be the IMPORTED target of an installed fmt and sets properties on it,
    # while the bundled fmt added above defines it as an ALIAS. The
    # SEASTAR_IMPORT_FMT block below defines what Scylla's targets need.
    set(Seastar_IMPORT_FMT OFF CACHE BOOL "" FORCE)
    set(scylla_import_fmt ON)
    set(Seastar_API_LEVEL 10 CACHE STRING "" FORCE)
    set(Seastar_DEPRECATED_OSTREAM_FORMATTERS OFF CACHE BOOL "" FORCE)
    set(Seastar_APPS ON CACHE BOOL "" FORCE)
    set(Seastar_EXCLUDE_APPS_FROM_ALL ON CACHE BOOL "" FORCE)
    set(Seastar_EXCLUDE_TESTS_FROM_ALL ON CACHE BOOL "" FORCE)
    set(Seastar_IO_URING ON CACHE BOOL "" FORCE)
    set(Seastar_SCHEDULING_GROUPS_COUNT 27 CACHE STRING "" FORCE)
    set(Seastar_UNUSED_RESULT_ERROR ON CACHE BOOL "" FORCE)
    set(Seastar_OPENSSL OFF CACHE BOOL "" FORCE)
    set(Seastar_LTTNG OFF CACHE BOOL "" FORCE)
    # Match configure.py's build_seastar_shared_libs: Debug and Dev
    # build Seastar as a shared library, others build it static.
    if(CMAKE_BUILD_TYPE STREQUAL "Debug" OR CMAKE_BUILD_TYPE STREQUAL "Dev")
        set(BUILD_SHARED_LIBS ON CACHE BOOL "" FORCE)
    else()
        set(BUILD_SHARED_LIBS OFF CACHE BOOL "" FORCE)
    endif()
    # c-ares is Seastar's dependency. Seastar's Findc-ares.cmake locates it
    # with find_library()/find_path(), which do not see a package that is only
    # reachable through its config file in CMAKE_PREFIX_PATH, as the one that
    # Conan installs is. So look for the config file here, like for libdeflate
    # and xxHash below, and point Seastar's module at that installation
    # through c-ares_ROOT.
    find_conan_c_ares()
    add_subdirectory(seastar)
    # Seastar_MODULE: the seastar library's own compile of src/seastar.cppm
    # emits the seastar BMI; point Scylla's targets at it, as configure.py
    # does (see scylla_cxx_module_flags below).
    list(APPEND scylla_cxx_module_flags
      -fmodule-file=seastar=${CMAKE_CURRENT_BINARY_DIR}/seastar/CMakeFiles/seastar.dir/seastar.pcm)
    list(APPEND scylla_cxx_module_dependencies seastar)
endif()

set(ABSL_PROPAGATE_CXX_STD ON CACHE BOOL "" FORCE)

if(Scylla_ENABLE_LTO)
    list(APPEND absl_cxx_flags $<$<CONFIG:RelWithDebInfo>:${CMAKE_CXX_COMPILE_OPTIONS_IPO};-ffat-lto-objects>)
endif()

find_package(Sanitizers QUIET)
# Match configure.py:2192 — abseil gets sanitizer flags with -fno-sanitize=vptr
# to exclude vptr checks which are incompatible with abseil's usage.
list(APPEND absl_cxx_flags
    $<$<CONFIG:Debug,Sanitize>:$<TARGET_PROPERTY:Sanitizers::address,INTERFACE_COMPILE_OPTIONS>;$<TARGET_PROPERTY:Sanitizers::undefined_behavior,INTERFACE_COMPILE_OPTIONS>;-fno-sanitize=vptr>)
if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    list(APPEND ABSL_GCC_FLAGS ${absl_cxx_flags})
elseif(CMAKE_CXX_COMPILER_ID STREQUAL "Clang")
    list(APPEND absl_cxx_flags "-Wno-deprecated-builtins")
    list(APPEND ABSL_LLVM_FLAGS ${absl_cxx_flags})
endif()
set(ABSL_DEFAULT_LINKOPTS
    $<$<CONFIG:Debug,Sanitize>:$<TARGET_PROPERTY:Sanitizers::address,INTERFACE_LINK_LIBRARIES>;$<TARGET_PROPERTY:Sanitizers::undefined_behavior,INTERFACE_LINK_LIBRARIES>>)
add_subdirectory(abseil)
add_library(absl-headers INTERFACE)
target_include_directories(absl-headers SYSTEM INTERFACE
    "${PROJECT_SOURCE_DIR}/abseil")
add_library(absl::headers ALIAS absl-headers)

# Exclude absl::strerror from the default "all" target since it's not
# used in Scylla build and, moreover, makes use of deprecated glibc APIs,
# such as sys_nerr, which are not exposed from "stdio.h" since glibc 2.32,
# which happens to be the case for recent Fedora distribution versions.
#
# Need to use the internal "absl_strerror" target name instead of namespaced
# variant because `set_target_properties` does not understand the latter form,
# unfortunately.
set_target_properties(absl_strerror PROPERTIES EXCLUDE_FROM_ALL TRUE)

# Now that seastar and abseil subdirectories are fully processed, add
# SEASTAR_TESTING_MAIN globally. This matches configure.py's global define
# without leaking into seastar (which would cause duplicate main symbols).
add_compile_definitions(SEASTAR_TESTING_MAIN)

# System libraries dependencies
find_package(Boost REQUIRED
    COMPONENTS filesystem program_options system thread regex unit_test_framework)
# When using shared Boost libraries, define BOOST_ALL_DYN_LINK (matching configure.py)
if(NOT Boost_USE_STATIC_LIBS)
    add_compile_definitions(BOOST_ALL_DYN_LINK)
endif()

# CMake's Boost package config adds per-component defines like
# BOOST_UNIT_TEST_FRAMEWORK_DYN_LINK, BOOST_REGEX_DYN_LINK, etc. on the
# imported targets. configure.py only uses BOOST_ALL_DYN_LINK (which covers
# all components), so strip the per-component defines to align the two build
# systems.
foreach(_boost_target
    Boost::unit_test_framework
    Boost::regex
    Boost::filesystem
    Boost::program_options
    Boost::system
    Boost::thread)
  if(TARGET ${_boost_target})
    # Completely remove all INTERFACE_COMPILE_DEFINITIONS from the Boost target.
    # This prevents per-component *_DYN_LINK and *_NO_LIB defines from
    # propagating. BOOST_ALL_DYN_LINK (set globally) covers all components.
    set_property(TARGET ${_boost_target} PROPERTY INTERFACE_COMPILE_DEFINITIONS)
  endif()
endforeach()
target_link_libraries(Boost::regex
  INTERFACE
    ICU::i18n
    ICU::uc)
find_package(Lua REQUIRED)
find_package(ZLIB REQUIRED)
find_package(ICU COMPONENTS uc i18n REQUIRED)
# Resolves to the bundled submodule added via add_subdirectory(fmt) above
# (CMake redirects find_package to it), not the host's fmt.
find_package(fmt REQUIRED)
# Prefer the config files that Conan generates (found through
# CMAKE_PREFIX_PATH), falling back to our Find modules for distribution
# packages when building without Conan.
block(SCOPE_FOR VARIABLES)
  set(CMAKE_FIND_PACKAGE_PREFER_CONFIG ON)
  find_package(libdeflate REQUIRED)
  find_package(xxHash REQUIRED)
endblock()
# libdeflate's upstream config, shipped by distribution packages, only
# provides libdeflate::libdeflate_shared and libdeflate::libdeflate_static.
if(NOT TARGET libdeflate::libdeflate)
  if(TARGET libdeflate::libdeflate_shared)
    add_library(libdeflate::libdeflate ALIAS libdeflate::libdeflate_shared)
  else()
    add_library(libdeflate::libdeflate ALIAS libdeflate::libdeflate_static)
  endif()
endif()
# The ClockBound client library is found through the config files Conan
# generates.
find_package(clockbound REQUIRED CONFIG)
find_package(libxcrypt REQUIRED)
find_package(p11-kit REQUIRED)
find_package(Snappy REQUIRED)
find_package(RapidJSON REQUIRED)
find_package(yaml-cpp REQUIRED)
find_package(zstd REQUIRED)
find_package(lz4 REQUIRED)

set(scylla_gen_build_dir "${CMAKE_BINARY_DIR}/gen")
file(MAKE_DIRECTORY "${scylla_gen_build_dir}")

include(add_version_library)
generate_scylla_version()

# C++20 modules: find the libstdc++ std module source (bits/std.cc).
# Query the compiler for its C++ include search paths and look for
# bits/std.cc under each one.
execute_process(
  COMMAND ${CMAKE_CXX_COMPILER} -x c++ -E -v /dev/null
  OUTPUT_QUIET
  ERROR_VARIABLE _cxx_verbose_output)
string(REGEX MATCHALL "[^\n]+" _cxx_verbose_lines "${_cxx_verbose_output}")
set(_std_module_src "")
set(_in_search_list FALSE)
foreach(_line IN LISTS _cxx_verbose_lines)
  if(_line MATCHES "#include <\\.\\.\\.> search starts here:")
    set(_in_search_list TRUE)
    continue()
  endif()
  if(_line MATCHES "End of search list\\.")
    break()
  endif()
  if(NOT _in_search_list)
    continue()
  endif()
  string(STRIP "${_line}" _inc_dir)
  set(_candidate "${_inc_dir}/bits/std.cc")
  if(EXISTS "${_candidate}")
    get_filename_component(_std_module_src "${_candidate}" REALPATH)
    break()
  endif()
endforeach()
if(_std_module_src STREQUAL "")
  message(FATAL_ERROR
    "Could not find libstdc++ std module source (bits/std.cc). "
    "Make sure libstdc++ >= 15 development headers are installed.")
endif()
message(STATUS "Found std module source: ${_std_module_src}")

# Consume fmt via `import fmt;` (Seastar_IMPORT_FMT). Seastar keeps this off its
# target INTERFACE so its own targets stay textual, so define it here for
# Scylla's own targets (created below; fmt/seastar/abseil were added earlier and
# are unaffected). fmt's macros aren't in the module, so also supply
# SEASTAR_FMT_VERSION, derived from the bundled fmt (find_package(fmt) above
# reports the version of the host's fmt package, not of the bundled one), and
# FMT_ATTACH_TO_GLOBAL_MODULE, which is inert outside fmt's module; configure.py
# gets the same three from seastar.pc.
if(scylla_import_fmt)
  get_target_property(_bundled_fmt_version fmt VERSION)
  string(REPLACE "." ";" _fmt_version_components "${_bundled_fmt_version}")
  list(GET _fmt_version_components 0 _fmt_version_major)
  list(GET _fmt_version_components 1 _fmt_version_minor)
  list(GET _fmt_version_components 2 _fmt_version_patch)
  math(EXPR _fmt_version_int
    "${_fmt_version_major} * 10000 + ${_fmt_version_minor} * 100 + ${_fmt_version_patch}")
  add_compile_definitions(SEASTAR_IMPORT_FMT SEASTAR_FMT_VERSION=${_fmt_version_int} FMT_ATTACH_TO_GLOBAL_MODULE)
endif()

# Work around a libstdc++ bug
# (https://gcc.gnu.org/bugzilla/show_bug.cgi?id=129252): in C++26 mode,
# a translation unit that both imports std and includes libstdc++'s <memory>
# textually fails in <bits/indirect.h> ("too many template arguments for
# alias template 'indirect'"). Wrapper modules keep most textual <memory>
# includes away from our translation units, but Boost.Test and
# seastar/testing are macro-based and must stay textual. Predefining the
# feature-test macros as 0 ("not available") makes libstdc++'s <version> leave
# std::indirect and std::polymorphic disabled, so <bits/indirect.h> declares
# nothing and the std module doesn't export them. Scylla doesn't use either.
# Defined here, after fmt/seastar/abseil were added, so that only Scylla's own
# targets (including the std module) get it.
add_compile_definitions(__cpp_lib_indirect=0 __cpp_lib_polymorphic=0)

# C++20 modules: build the std module from libstdc++'s source.
# All targets that consume 'import std;' link against this.
# The std.compat module (re-exporting the C library names into the global
# namespace) lives beside std.cc as std.compat.cc and imports std. A module
# file set's files must lie under one of its base directories, hence
# BASE_DIRS.
get_filename_component(_std_module_dir "${_std_module_src}" DIRECTORY)
add_library(scylla-stdmodule STATIC)
target_sources(scylla-stdmodule
  PUBLIC
    FILE_SET CXX_MODULES
    BASE_DIRS ${_std_module_dir}
    FILES
      ${_std_module_src}
      ${_std_module_dir}/std.compat.cc)
target_compile_options(scylla-stdmodule PRIVATE -Wno-reserved-module-identifier)
set_target_properties(scylla-stdmodule PROPERTIES CXX_SCAN_FOR_MODULES ON)
list(APPEND scylla_cxx_module_targets scylla-stdmodule)
list(APPEND scylla_cxx_module_flags
  -fmodule-file=std=${CMAKE_CURRENT_BINARY_DIR}/CMakeFiles/scylla-stdmodule.dir/std.pcm
  -fmodule-file=std.compat=${CMAKE_CURRENT_BINARY_DIR}/CMakeFiles/scylla-stdmodule.dir/std.compat.pcm)

# C++20 modules: abseil containers module.
# Wraps the three absl/container headers used by ScyllaDB.
add_library(scylla-abseilmodule STATIC)
target_sources(scylla-abseilmodule
  PUBLIC
    FILE_SET CXX_MODULES FILES
      modules/abseil.cppm)
target_link_libraries(scylla-abseilmodule PUBLIC scylla-stdmodule absl::headers)
set_target_properties(scylla-abseilmodule PROPERTIES CXX_SCAN_FOR_MODULES ON)
list(APPEND scylla_cxx_module_targets scylla-abseilmodule)
list(APPEND scylla_cxx_module_flags
  -fmodule-file=abseil=${CMAKE_CURRENT_BINARY_DIR}/CMakeFiles/scylla-abseilmodule.dir/abseil.pcm)

# C++20 modules: wrappers for third-party libraries whose headers include
# the standard library textually; like abseil, they keep those includes in
# their global module fragment. modules/<name>.cppm exports <name>.
set(scylla_wrapper_modules rapidjson jsoncpp yaml_cpp jwt_cpp cryptopp xxhash)
foreach(name IN LISTS scylla_wrapper_modules)
  add_library(scylla-${name}module STATIC)
  target_sources(scylla-${name}module
    PUBLIC
      FILE_SET CXX_MODULES FILES
        modules/${name}.cppm)
  # rapidjson.cppm includes utils/rjson_config.hh.
  target_include_directories(scylla-${name}module PRIVATE ${PROJECT_SOURCE_DIR})
  target_link_libraries(scylla-${name}module PUBLIC scylla-stdmodule)
  set_target_properties(scylla-${name}module PROPERTIES CXX_SCAN_FOR_MODULES ON)
  list(APPEND scylla_wrapper_module_targets scylla-${name}module)
  list(APPEND scylla_cxx_module_targets scylla-${name}module)
  list(APPEND scylla_cxx_module_flags
    -fmodule-file=${name}=${CMAKE_CURRENT_BINARY_DIR}/CMakeFiles/scylla-${name}module.dir/${name}.pcm)
endforeach()

# C++20 modules: fmt formatting library module.
# Built by fmt's own CMake (FMT_MODULE=ON above) as the fmt::fmt-module
# target; we just consume it. Scylla disables module scanning globally, so
# force it back on for this target (its FILE_SET CXX_MODULES needs it).
set_target_properties(fmt-module PROPERTIES CXX_SCAN_FOR_MODULES ON)
# Detach the module's declarations from the named 'fmt' module (traditional
# mangling) so `import fmt;` and textual #include <fmt/...> TUs share one
# consistent set of fmt symbols.
target_compile_definitions(fmt-module PRIVATE FMT_ATTACH_TO_GLOBAL_MODULE)
list(APPEND scylla_cxx_module_targets fmt-module)
list(APPEND scylla_cxx_module_flags
  -fmodule-file=fmt=${CMAKE_CURRENT_BINARY_DIR}/fmt/CMakeFiles/fmt-module.dir/fmt.pcm)

# C++20 modules: Boost libraries module (partitioned).
# Wraps Boost headers used by ScyllaDB, excluding Boost.Test
# (which is macro-based and stays textual).
add_library(scylla-boostmodule STATIC)
target_sources(scylla-boostmodule
  PUBLIC
    FILE_SET CXX_MODULES FILES
      modules/boost.cppm
      modules/boost-algorithm.cppm
      modules/boost-container.cppm
      modules/boost-intrusive.cppm
      modules/boost-range.cppm
      modules/boost-multiprecision.cppm
      modules/boost-regex.cppm
      modules/boost-icl.cppm
      modules/boost-program_options.cppm
      modules/boost-outcome.cppm
      modules/boost-signals2.cppm
      modules/boost-misc.cppm)
# Boost::regex only for compiling: every Scylla target links the module
# libraries, and linking libboost_regex (and ICU) is left to the targets that
# use Boost.Regex, as in configure.py, which links patchelf with the module
# objects but without libboost_regex.
target_link_libraries(scylla-boostmodule PUBLIC scylla-stdmodule Boost::boost $<COMPILE_ONLY:Boost::regex>)
set_target_properties(scylla-boostmodule PROPERTIES CXX_SCAN_FOR_MODULES ON)
list(APPEND scylla_cxx_module_targets scylla-boostmodule)
list(APPEND scylla_cxx_module_flags
  -fmodule-file=boost=${CMAKE_CURRENT_BINARY_DIR}/CMakeFiles/scylla-boostmodule.dir/boost.pcm)
foreach(part algorithm container intrusive range multiprecision regex icl program_options outcome signals2 misc)
  list(APPEND scylla_cxx_module_flags
    -fmodule-file=boost:${part}=${CMAKE_CURRENT_BINARY_DIR}/CMakeFiles/scylla-boostmodule.dir/boost-${part}.pcm)
endforeach()

# C++20 modules: Scylla's own modules, every *.cppm file outside the bundled
# and third-party directories, by the rules of scripts/find_local_modules.py,
# which configure.py uses. They are not listed anywhere: the CONFIGURE_DEPENDS
# globs rerun CMake when one is added or removed. Each is a partition of
# module scylla, whose primary interface, re-exporting every partition, is
# generated here for code that is not a module unit to `import scylla;`.
# The modules form one library, scanned so that CMake orders the compiles of modules that import
# each other. Other targets are not scanned (see the comment above
# scylla_use_cxx_modules() below), so, as for the library modules, every
# Scylla target gets the -fmodule-file= flags of all of them and waits for
# them to be built.
set(scylla_local_module_excluded_dirs
  build modules .git .claude seastar abseil fmt swagger-ui tools/cqlsh tools/python3)
file(GLOB scylla_local_modules CONFIGURE_DEPENDS "${PROJECT_SOURCE_DIR}/*.cppm")
file(GLOB _top_level_entries LIST_DIRECTORIES true RELATIVE "${PROJECT_SOURCE_DIR}" "${PROJECT_SOURCE_DIR}/*")
foreach(_entry IN LISTS _top_level_entries)
  if(NOT IS_DIRECTORY "${PROJECT_SOURCE_DIR}/${_entry}" OR _entry IN_LIST scylla_local_module_excluded_dirs)
    continue()
  endif()
  file(GLOB_RECURSE _modules CONFIGURE_DEPENDS "${PROJECT_SOURCE_DIR}/${_entry}/*.cppm")
  foreach(_module IN LISTS _modules)
    file(RELATIVE_PATH _relative "${PROJECT_SOURCE_DIR}" "${_module}")
    set(_excluded FALSE)
    foreach(_excluded_dir IN LISTS scylla_local_module_excluded_dirs)
      if(_relative MATCHES "^${_excluded_dir}/")
        set(_excluded TRUE)
      endif()
    endforeach()
    if(NOT _excluded)
      list(APPEND scylla_local_modules "${_module}")
    endif()
  endforeach()
endforeach()
list(SORT scylla_local_modules)
set(scylla_local_module_flags)
set(_primary_interface "// Generated by CMakeLists.txt: the primary interface of\n// module scylla, re-exporting all of its interface partitions.\n\nexport module scylla;\n\n")
foreach(_module IN LISTS scylla_local_modules)
  file(STRINGS "${_module}" _declaration REGEX "^[ \t]*export[ \t]+module[ \t]+[A-Za-z0-9_.:]+[ \t]*;")
  if(NOT _declaration)
    message(FATAL_ERROR "${_module}: no `export module` declaration found")
  endif()
  list(GET _declaration 0 _declaration)
  string(REGEX REPLACE "^[ \t]*export[ \t]+module[ \t]+([A-Za-z0-9_.:]+)[ \t]*;.*" "\\1" _name "${_declaration}")
  if(NOT _name MATCHES "^scylla:")
    message(FATAL_ERROR "${_module}: declares `${_name}`, not a partition of module `scylla`")
  endif()
  string(REGEX REPLACE "^scylla" "" _partition "${_name}")
  string(APPEND _primary_interface "export import ${_partition};\n")
  # CMake names a partition's BMI <module>-<partition>.pcm.
  string(REPLACE ":" "-" _bmi "${_name}")
  list(APPEND scylla_local_module_flags
    -fmodule-file=${_name}=${CMAKE_CURRENT_BINARY_DIR}/CMakeFiles/scylla-localmodules.dir/${_bmi}.pcm)
endforeach()
if(scylla_local_modules)
  # Rewritten only when it changes, so that its BMI is not rebuilt needlessly.
  file(CONFIGURE OUTPUT "${CMAKE_CURRENT_BINARY_DIR}/scylla.cppm" CONTENT "${_primary_interface}" @ONLY)
  list(APPEND scylla_local_module_flags
    -fmodule-file=scylla=${CMAKE_CURRENT_BINARY_DIR}/CMakeFiles/scylla-localmodules.dir/scylla.pcm)
  add_library(scylla-localmodules STATIC)
  target_sources(scylla-localmodules
    PUBLIC
      FILE_SET CXX_MODULES
      BASE_DIRS ${PROJECT_SOURCE_DIR} ${CMAKE_CURRENT_BINARY_DIR}
      FILES ${scylla_local_modules} "${CMAKE_CURRENT_BINARY_DIR}/scylla.cppm")
  set_target_properties(scylla-localmodules PROPERTIES CXX_SCAN_FOR_MODULES ON)
  # Global module fragments include Scylla headers (utils/assert.hh).
  # PUBLIC, so that the BMIs CMake synthesizes for importers see them too.
  target_include_directories(scylla-localmodules PUBLIC ${PROJECT_SOURCE_DIR})
  # Compile the modules like any Scylla source; but take Seastar's usage
  # requirements without its module, so that CMake does not build its own
  # BMI of the seastar module for scylla-localmodules (it imports the one
  # in scylla_cxx_module_flags, as all Scylla code does).
  target_link_libraries(scylla-localmodules PRIVATE $<COMPILE_ONLY:Seastar::seastar> $<COMPILE_ONLY:absl::headers>)
endif()

add_library(scylla-main STATIC)

target_sources(scylla-main
  PRIVATE
    absl-flat_hash_map.cc
    bytes.cc
    client_data.cc
    clocks-impl.cc
    sstable_dict_autotrainer.cc
    exceptions/exceptions.cc
    debug.cc
    init.cc
    keys/keys.cc
    mutation_query.cc
    node_ops/task_manager_module.cc
    partition_slice_builder.cc
    query/query.cc
    query_ranges_to_vnodes.cc
    query/query-result-set.cc
    tombstone_gc_options.cc
    tombstone_gc.cc
    reader_concurrency_semaphore.cc
    reader_concurrency_semaphore_group.cc
    serializer.cc
    service/direct_failure_detector/failure_detector.cc
    sstables_loader.cc
    sstables_loader_helpers.cc
    table_helper.cc
    tasks/task_handler.cc
    tasks/task_manager.cc
    timeout_config.cc
    unimplemented.cc
    validation.cc
    vint-serialization.cc)
target_link_libraries(scylla-main
  PRIVATE
    db
    absl::headers
    absl::btree
    absl::hash
    absl::raw_hash_set
    Seastar::seastar
    Snappy::snappy
    systemd
    ZLIB::ZLIB
    lz4::lz4_static
    zstd::zstd_static
    scylla-stdmodule
    scylla-abseilmodule
    ${scylla_wrapper_module_targets}
    fmt::fmt-module
    scylla-boostmodule
)

option(Scylla_CHECK_HEADERS
  "Add check-headers target for checking the self-containness of headers")
if(Scylla_CHECK_HEADERS)
    add_custom_target(check-headers)
    # compatibility target used by CI, which builds "check-headers" only for
    # the "Dev" mode.
    # our CI currently builds "dev-headers" using ninja without specify a build
    # mode. where "dev" is actually a prefix encoded in the target name for the
    # underlying "headers" target. while we don't have this convention in CMake
    # targets. in contrast, the "check-headers" which is built for all
    # configurations defined by "CMAKE_DEFAULT_CONFIGS". however, we only need
    # to build "check-headers" for the "Dev" configuration. Therefore, before
    # updating the CI to use build "check-headers:Dev", let's add a new target
    # that specifically builds "check-headers" only for Dev configuration. The
    # new target will do nothing for other configurations.
    add_custom_target(dev-headers
        COMMAND ${CMAKE_COMMAND}
          "$<IF:$<CONFIG:Dev>,--build;${CMAKE_BINARY_DIR};--config;$<CONFIG>;--target;check-headers,-E;echo;skipping;dev-headers;in;$<CONFIG>>"
        COMMAND_EXPAND_LISTS)
endif()

include(check_headers)
check_headers(check-headers scylla-main
  GLOB ${CMAKE_CURRENT_SOURCE_DIR}/*.hh)

option(Scylla_DIST
  "Build dist targets"
  ON)

add_custom_target(compiler-training)

add_subdirectory(api)
add_subdirectory(alternator)
add_subdirectory(audit)
add_subdirectory(db)
add_subdirectory(auth)
add_subdirectory(cdc)
add_subdirectory(compaction)
add_subdirectory(cql3)
add_subdirectory(data_dictionary)
add_subdirectory(dht)
add_subdirectory(ent)
add_subdirectory(gms)
add_subdirectory(idl)
add_subdirectory(index)
add_subdirectory(lang)
add_subdirectory(locator)
add_subdirectory(message)
add_subdirectory(mutation)
add_subdirectory(mutation_writer)
add_subdirectory(readers)
add_subdirectory(replica)
add_subdirectory(raft)
add_subdirectory(repair)
add_subdirectory(rust)
add_subdirectory(schema)
add_subdirectory(service)
add_subdirectory(sstables)
add_subdirectory(streaming)
add_subdirectory(test)
add_subdirectory(tools)
add_subdirectory(tracing)
add_subdirectory(transport)
add_subdirectory(types)
add_subdirectory(utils)
add_subdirectory(vector_search)
add_version_library(scylla_version
    release.cc)

add_executable(scylla
  main.cc)
set(scylla_libs
    audit
    scylla-main
    api
    auth
    alternator
    db
    cdc
    compaction
    cql3
    data_dictionary
    dht
    encryption
    gms
    idl
    index
    lang
    ldap
    locator
    message
    mutation
    mutation_writer
    raft
    readers
    repair
    replica
    schema
    scylla_version
    service
    sstables
    streaming
    test-perf
    tools
    tracing
    transport
    types
    utils
    vector_search)
target_link_libraries(scylla PRIVATE
    ${scylla_libs})

if(Scylla_ENABLE_LTO)
  include(enable_lto)
  foreach(target scylla ${scylla_libs})
    enable_lto(${target})
  endforeach()
endif()

target_link_libraries(scylla PRIVATE
    p11-kit::p11-kit
    Seastar::seastar
    absl::headers
    yaml-cpp::yaml-cpp
    Boost::program_options)

target_include_directories(scylla PRIVATE
    "${CMAKE_CURRENT_SOURCE_DIR}"
    "${scylla_gen_build_dir}")

add_custom_target(maybe-scylla
  DEPENDS $<$<CONFIG:Dev>:$<TARGET_FILE:scylla>>)
add_dependencies(compiler-training
  maybe-scylla)

if(Scylla_DIST)
  add_subdirectory(dist)
endif()

if(Scylla_BUILD_INSTRUMENTED)
  add_subdirectory(pgo)
endif()

add_executable(patchelf
  tools/patchelf.cc)

# C++20 modules: point every Scylla target at every module BMI, as
# configure.py does, rather than letting CMake scan Scylla's sources for
# imports. Scanning would hand each importer a BMI rebuilt by a synthetic
# BMI-only target with --precompile, i.e. a full BMI rather than the reduced
# BMI that the module's own one-phase compile emits, and the two do not
# behave the same (with clang 22, std::ranges::sort() over a vector<sstring>
# in service/storage_service.cc picks the deleted std::ranges::swap poison
# pill with the full BMIs). So:
# - scylla_cxx_module_targets lists the module libraries, whose objects every
#   Scylla target links (as configure.py links them into every binary);
# - scylla_cxx_module_flags holds the -fmodule-file=<name>=<BMI> flags of the
#   BMIs that those targets' own compiles emit;
# - scylla_cxx_module_dependencies lists further targets whose builds emit
#   BMIs named in scylla_cxx_module_flags.
# Every Scylla compile waits for all of them: sccache hashes each
# -fmodule-file= input, so the BMIs must exist even for a translation unit
# that imports nothing. The bundled seastar, abseil and fmt keep building as
# before.
add_custom_target(scylla-cxx-modules)
add_dependencies(scylla-cxx-modules ${scylla_cxx_module_targets} ${scylla_cxx_module_dependencies})
# Scylla's own modules import the library modules, so they are built after
# them, and every other Scylla target is built after both. (A dependency on
# a static library alone would not hold back the compiles of its dependents.)
add_custom_target(scylla-local-cxx-modules)
if(scylla_local_modules)
  add_dependencies(scylla-local-cxx-modules scylla-localmodules)
endif()
function(scylla_use_cxx_modules dir)
  get_property(targets DIRECTORY "${dir}" PROPERTY BUILDSYSTEM_TARGETS)
  foreach(target IN LISTS targets)
    get_target_property(type ${target} TYPE)
    if(NOT type MATCHES "^(STATIC_LIBRARY|SHARED_LIBRARY|MODULE_LIBRARY|OBJECT_LIBRARY|EXECUTABLE)$")
      continue()
    endif()
    if(target IN_LIST scylla_cxx_module_targets)
      continue()
    endif()
    target_compile_options(${target} PRIVATE "$<$<COMPILE_LANGUAGE:CXX>:${scylla_cxx_module_flags}>")
    add_dependencies(${target} scylla-cxx-modules)
    if(target STREQUAL "scylla-localmodules")
      # The local modules' own BMIs come from their own (scanned) compiles.
      continue()
    endif()
    set_property(TARGET ${target} APPEND PROPERTY LINK_LIBRARIES ${scylla_cxx_module_targets})
    if(scylla_local_modules)
      set_property(TARGET ${target} APPEND PROPERTY LINK_LIBRARIES scylla-localmodules)
      target_compile_options(${target} PRIVATE "$<$<COMPILE_LANGUAGE:CXX>:${scylla_local_module_flags}>")
      add_dependencies(${target} scylla-local-cxx-modules)
    endif()
  endforeach()
  get_property(subdirs DIRECTORY "${dir}" PROPERTY SUBDIRECTORIES)
  foreach(subdir IN LISTS subdirs)
    file(RELATIVE_PATH relative_subdir "${PROJECT_SOURCE_DIR}" "${subdir}")
    if(relative_subdir MATCHES "^(seastar|abseil|fmt)(/|$)")
      continue()
    endif()
    scylla_use_cxx_modules("${subdir}")
  endforeach()
endfunction()
scylla_use_cxx_modules("${PROJECT_SOURCE_DIR}")
# Linking a module library makes CMake build a synthetic BMI-only variant of
# its modules anyway, and that compile passes clang both --precompile and -c;
# -c then goes unused, which -Werror would turn into an error. See
# https://gitlab.kitware.com/cmake/cmake/-/work_items/27794
foreach(target IN LISTS scylla_cxx_module_targets)
  target_compile_options(${target} PRIVATE -Wno-error=unused-command-line-argument)
endforeach()
