#!/usr/bin/env python3
# -*- coding: utf-8 -*-
#
# Copyright (C) 2015-present ScyllaDB
#

#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import argparse
import copy
import fcntl
import json
import os
import pathlib
import platform
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import textwrap
from dataclasses import dataclass
from pathlib import Path
from shutil import which
from typing import NamedTuple, Union

import yaml


configure_args = str.join(' ', [shlex.quote(x) for x in sys.argv[1:] if not x.startswith('--out=') and not x.startswith('--out-final-name=')])

# distribution "internationalization", converting package names.
# Fedora name is key, values is distro -> package name dict.
i18n_xlat = {
    'boost-devel': {
        'debian': 'libboost-dev',
        'ubuntu': 'libboost-dev (libboost1.55-dev on 14.04)',
    },
}

python3_dependencies = subprocess.run('./install-dependencies.sh --print-python3-runtime-packages', shell=True, capture_output=True, encoding='utf-8').stdout.strip()
pip_dependencies = subprocess.run('./install-dependencies.sh --print-pip-runtime-packages', shell=True, capture_output=True, encoding='utf-8').stdout.strip()
pip_symlinks = subprocess.run('./install-dependencies.sh --print-pip-symlinks', shell=True, capture_output=True, encoding='utf-8').stdout.strip()


def get_os_ids():
    if os.environ.get('NIX_CC'):
        return ['linux']

    if not os.path.exists('/etc/os-release'):
        return ['unknown']

    os_ids = []
    for line in open('/etc/os-release'):
        key, _, value = line.partition('=')
        value = value.strip().strip('"')
        if key == 'ID':
            os_ids = [value]
        if key == 'ID_LIKE':
            os_ids += value.split(' ')
    if os_ids:
        return os_ids
    return ['linux']  # default ID per os-release(5)


def pkgname(name):
    if name in i18n_xlat:
        dict = i18n_xlat[name]
        for id in get_os_ids():
            if id in dict:
                return dict[id]
    return name


def get_flags():
    with open('/proc/cpuinfo') as f:
        for line in f:
            if line.strip():
                if line.rstrip('\n').startswith('flags'):
                    return re.sub(r'^flags\s+: ', '', line).split()


def add_tristate(arg_parser, name, dest, help, default=None):
    arg_parser.add_argument('--enable-' + name, dest=dest, action='store_true', default=default,
                            help='Enable ' + help)
    arg_parser.add_argument('--disable-' + name, dest=dest, action='store_false', default=None,
                            help='Disable ' + help)


def apply_tristate(var, test, note, missing):
    if (var is None) or var:
        if test():
            return True
        elif var is True:
            print(missing)
            sys.exit(1)
        else:
            print(note)
            return False
    return False


def have_pkg(package):
    return subprocess.call(['pkg-config', package]) == 0


def pkg_config(package, *options, pkg_config_path=None):
    search_path = os.environ.get('PKG_CONFIG_PATH', '')
    if pkg_config_path:
        search_path = f'{pkg_config_path}:{search_path}' if search_path else pkg_config_path
    # Add the directory containing the package to the search path, if a file is
    # specified instead of a name.
    if package.endswith('.pc'):
        local_path = os.path.dirname(package)
        search_path = '{}:{}'.format(local_path, search_path)

    output = subprocess.check_output(['pkg-config'] + list(options) + [package],
                                     env = {**os.environ,
                                            'PKG_CONFIG_PATH': search_path})

    return output.decode('utf-8').strip()


def try_compile(compiler, source='', flags=[]):
    return try_compile_and_link(compiler, source, flags=flags + ['-c'])


def try_compile_and_link(compiler, source='', flags=[], verbose=False):
    os.makedirs(tempfile.tempdir, exist_ok=True)
    with tempfile.NamedTemporaryFile() as sfile:
        ofd, ofile = tempfile.mkstemp()
        os.close(ofd)
        try:
            sfile.file.write(bytes(source, 'utf-8'))
            sfile.file.flush()
            ret = subprocess.run([compiler, '-x', 'c++', '-o', ofile, sfile.name] + args.user_cflags.split() + flags,
                                 capture_output=True)
            if verbose:
                print(f"Compilation failed: {compiler} -x c++ -o {ofile} {sfile.name} {args.user_cflags} {flags}")
                print(source)
                print(ret.stdout.decode('utf-8'))
                print(ret.stderr.decode('utf-8'))
            return ret.returncode == 0
        finally:
            if os.path.exists(ofile):
                os.unlink(ofile)


def find_std_module_source(compiler):
    """Find the libstdc++ C++20 std module source (bits/std.cc).

    Queries the compiler for its C++ include search paths and looks for
    bits/std.cc under each one.  Works with both GCC and Clang (which
    discovers the libstdc++ include directory from the GCC installation).
    """
    result = subprocess.run(
        [compiler, '-x', 'c++', '-E', '-v', '/dev/null'],
        capture_output=True, text=True)
    # The include paths are listed between '#include <...> search starts here:'
    # and 'End of search list.' in stderr.
    in_search_list = False
    for line in result.stderr.splitlines():
        if '#include <...> search starts here:' in line:
            in_search_list = True
            continue
        if 'End of search list.' in line:
            break
        if not in_search_list:
            continue
        candidate = os.path.join(line.strip(), 'bits', 'std.cc')
        if os.path.isfile(candidate):
            return os.path.realpath(candidate)
    print('Could not find libstdc++ std module source (bits/std.cc).')
    print('Make sure libstdc++ >= 15 development headers are installed.')
    sys.exit(1)


def find_clang_scan_deps(compiler):
    """Find the clang-scan-deps that belongs to the compiler.

    Prefer the one installed beside the compiler, so that the scanner
    understands the same language as the compiler, then fall back to PATH.
    """
    compiler_path = compiler if os.path.isabs(compiler) else (which(compiler) or compiler)
    candidate = os.path.join(os.path.dirname(os.path.realpath(compiler_path)), 'clang-scan-deps')
    if os.access(candidate, os.X_OK):
        return candidate
    candidate = which('clang-scan-deps')
    if candidate:
        return candidate
    print('Could not find clang-scan-deps, which is needed to discover imports of Scylla C++20 modules.')
    sys.exit(1)


def flag_supported(flag, compiler):
    # gcc ignores -Wno-x even if it is not supported
    adjusted = re.sub('^-Wno-', '-W', flag)
    split = adjusted.split(' ')
    return try_compile(flags=['-Werror'] + split, compiler=compiler)


def linker_flags(compiler):
    src_main = 'int main(int argc, char **argv) { return 0; }'
    link_flags = ['-fuse-ld=lld']
    if try_compile_and_link(source=src_main, flags=link_flags, compiler=compiler):
        print('Note: using the lld linker')
        return ' '.join(link_flags)
    link_flags = ['-fuse-ld=gold']
    if try_compile_and_link(source=src_main, flags=link_flags, compiler=compiler):
        print('Note: using the gold linker')
        threads_flag = '-Wl,--threads'
        if try_compile_and_link(source=src_main, flags=link_flags + [threads_flag], compiler=compiler):
            link_flags.append(threads_flag)
        return ' '.join(link_flags)
    else:
        linker = ''
        try:
            subprocess.call(["gold", "-v"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            linker = 'gold'
        except:
            pass
        try:
            subprocess.call(["lld", "-v"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            linker = 'lld'
        except:
            pass
        if linker:
            print(f'Linker {linker} found, but the compilation attempt failed, defaulting to default system linker')
        else:
            print('Note: neither lld nor gold found; using default system linker')
        return ''


def maybe_static(flag, libs):
    if flag:
        libs = '-Wl,-Bstatic {} -Wl,-Bdynamic'.format(libs)
    return libs


class Source(object):
    def __init__(self, source, hh_prefix, cc_prefix):
        self.source = source
        self.hh_prefix = hh_prefix
        self.cc_prefix = cc_prefix

    def headers(self, gen_dir):
        return [x for x in self.generated(gen_dir) if x.endswith(self.hh_prefix)]

    def sources(self, gen_dir):
        return [x for x in self.generated(gen_dir) if x.endswith(self.cc_prefix)]

    def objects(self, gen_dir):
        return [x.replace(self.cc_prefix, '.o') for x in self.sources(gen_dir)]

    def endswith(self, end):
        return self.source.endswith(end)


def default_target_arch():
    if platform.machine() in ['i386', 'i686', 'x86_64']:
        return 'x86-64-v3'   # support PCLMUL
    elif platform.machine() == 'aarch64':
        return 'armv8-a+crc+crypto'
    else:
        return ''


class Antlr3Grammar(Source):
    def __init__(self, source):
        Source.__init__(self, source, '.hpp', '.cpp')

    def generated(self, gen_dir):
        basename = os.path.splitext(self.source)[0]
        files = [basename + ext
                 for ext in ['Lexer.cpp', 'Lexer.hpp', 'Parser.cpp', 'Parser.hpp']]
        return [os.path.join(gen_dir, file) for file in files]

class Json2Code(Source):
    def __init__(self, source):
        Source.__init__(self, source, '.hh', '.cc')

    def generated(self, gen_dir):
        return [os.path.join(gen_dir, self.source + '.hh'), os.path.join(gen_dir, self.source + '.cc')]

def find_headers(repodir, excluded_dirs):
    walker = os.walk(repodir)

    _, dirs, files = next(walker)
    for excl_dir in excluded_dirs:
        try:
            dirs.remove(excl_dir)
        except ValueError:
            # Ignore complaints about excl_dir not being in dirs
            pass

    is_hh = lambda f: f.endswith('.hh')
    headers = list(filter(is_hh, files))

    for dirpath, _, files in walker:
        if dirpath.startswith('./'):
            dirpath = dirpath[2:]
        headers += [os.path.join(dirpath, hh) for hh in filter(is_hh, files)]

    return sorted(headers)


def generate_compdb(compdb, ninja, buildfile, modes):
    # per-mode compdbs are built by taking the relevant entries from the
    # output of "ninja -t compdb" and combining them with the CMake-made
    # compdbs for Seastar in the relevant mode.
    #
    # "ninja -t compdb" output has to be filtered because
    # - it contains rules for all selected modes, and several entries for
    #   the same source file usually confuse indexers
    # - it contains lots of irrelevant entries (for linker invocations,
    #   header-only compilations, etc.)
    os.makedirs(tempfile.tempdir, exist_ok=True)
    with tempfile.NamedTemporaryFile() as ninja_compdb:
        subprocess.run([ninja, '-f', buildfile, '-t', 'compdb'], stdout=ninja_compdb.file.fileno())
        ninja_compdb.file.flush()

        # build mode-specific compdbs
        for mode in modes:
            mode_out = outdir + '/' + mode
            submodule_compdbs = [mode_out + '/' + submodule + '/' + compdb for submodule in ['seastar', 'abseil']]
            with open(mode_out + '/' + compdb, 'w+b') as combined_mode_specific_compdb:
                subprocess.run(['./scripts/merge-compdb.py', ninja_compdb.name + ':' + mode_out] + submodule_compdbs, 
                               stdout=combined_mode_specific_compdb)

    # sort modes by supposed indexing speed
    for mode in ['dev', 'debug', 'release', 'sanitize']:
        compdb_target = outdir + '/' + mode + '/' + compdb
        if os.path.exists(compdb_target):
            try:
                os.symlink(compdb_target, compdb)
            except FileExistsError:
                # if there is already a valid compile_commands.json link in the
                # source root, we are done. if it's a stale link, update it.
                # concurrent configure.py runs may race on the stale link
                if os.path.islink(compdb):
                    try:
                        current_target = os.readlink(compdb)
                        if not os.path.exists(current_target):
                            os.unlink(compdb)
                            os.symlink(compdb_target, compdb)
                    except (FileNotFoundError, FileExistsError):
                        pass
            return


def check_for_minimal_compiler_version(cxx):
    compiler_test_src = '''

// clang pretends to be gcc (defined __GNUC__), so we
// must check it first
#ifdef __clang__

#if __clang_major__ < 10
    #error "MAJOR"
#endif

#elif defined(__GNUC__)

#if __GNUC__ < 10
    #error "MAJOR"
#elif __GNUC__ == 10
    #if __GNUC_MINOR__ < 1
        #error "MINOR"
    #elif __GNUC_MINOR__ == 1
        #if __GNUC_PATCHLEVEL__ < 1
            #error "PATCHLEVEL"
        #endif
    #endif
#endif

#else

#error "Unrecognized compiler"

#endif

int main() { return 0; }
'''
    if try_compile_and_link(compiler=cxx, source=compiler_test_src):
        return
    try_compile_and_link(compiler=cxx, source=compiler_test_src, verbose=True)
    print('Wrong compiler version or incorrect flags. '
          'Scylla needs GCC >= 10.1.1 with coroutines (-fcoroutines) or '
          'clang >= 10.0.0 to compile.')
    sys.exit(1)


def check_for_boost(cxx):
    pkg_name = pkgname("boost-devel")
    if not try_compile(compiler=cxx, source='#include <boost/version.hpp>'):
        print(f'Boost not installed.  Please install {pkg_name}.')
        sys.exit(1)

    if not try_compile(compiler=cxx, source='''\
            #include <boost/version.hpp>
            #if BOOST_VERSION < 105500
            #error Boost version too low
            #endif
            '''):
        print(f'Installed boost version too old.  Please update {pkg_name}.')
        sys.exit(1)


def check_for_lz4(cxx, cflags):
    if not try_compile(cxx, source=textwrap.dedent('''\
        #include <lz4.h>

        void m() {
            LZ4_compress_default(static_cast<const char*>(0), static_cast<char*>(0), 0, 0);
        }
        '''), flags=cflags.split()):
        print('Installed lz4-devel is too old. Please upgrade it to r129 / v1.73 and up')
        sys.exit(1)


def find_ninja():
    ninja = which('ninja') or which('ninja-build')
    if ninja:
        return ninja
    print('Ninja executable (ninja or ninja-build) not found on PATH\n')
    sys.exit(1)


def find_compiler(name):
    """
    Find a compiler by name, skipping ccache wrapper directories.

    This is useful when using sccache to avoid double-caching through ccache.

    Args:
        name: The compiler name (e.g., 'clang++', 'clang', 'gcc')

    Returns:
        Path to the compiler, skipping ccache directories, or None if not found.
    """
    ccache_dirs = {'/usr/lib/ccache', '/usr/lib64/ccache'}
    for path_dir in os.environ.get('PATH', '').split(os.pathsep):
        # Skip ccache wrapper directories
        if os.path.realpath(path_dir) in ccache_dirs or path_dir in ccache_dirs:
            continue
        candidate = os.path.join(path_dir, name)
        if os.path.isfile(candidate) and os.access(candidate, os.X_OK):
            return candidate
    return None


def resolve_compilers_for_compiler_cache(args, compiler_cache):
    """
    When using a compiler cache, resolve compiler paths to avoid ccache directories.

    This prevents double-caching when ccache symlinks are in PATH.

    Args:
        args: The argument namespace with cc and cxx attributes.
        compiler_cache: Path to the compiler cache binary, or None.
    """
    if not compiler_cache:
        return
    if not os.path.isabs(args.cxx):
        real_cxx = find_compiler(args.cxx)
        if real_cxx:
            args.cxx = real_cxx
    if not os.path.isabs(args.cc):
        real_cc = find_compiler(args.cc)
        if real_cc:
            args.cc = real_cc


def find_compiler_cache(preference):
    """
    Find a compiler cache based on the preference.

    Args:
        preference: One of 'auto', 'sccache', 'ccache', 'none', or a path to a binary.

    Returns:
        Path to the compiler cache binary, or None if not found/disabled.
    """
    if preference == 'none':
        return None

    if preference == 'auto':
        # Prefer sccache over ccache
        for cache in ['sccache', 'ccache']:
            path = which(cache)
            if path:
                return path
        return None

    if preference in ('sccache', 'ccache'):
        path = which(preference)
        if path:
            return path
        print(f"Warning: {preference} not found on PATH, disabling compiler cache")
        return None

    # Assume it's a path to a binary
    if os.path.isfile(preference) and os.access(preference, os.X_OK):
        return preference

    print(f"Warning: compiler cache '{preference}' not found or not executable, disabling compiler cache")
    return None


modes = {
    'debug': {
        'cxxflags': '-DDEBUG -DSANITIZE -DDEBUG_LSA_SANITIZER -DSCYLLA_ENABLE_ERROR_INJECTION',
        'cxx_ld_flags': '',
        'stack-usage-threshold': 1024*40,
        'optimization-level': 'g',
        'per_src_extra_cxxflags': {},
        'cmake_build_type': 'Debug',
        'can_have_debug_info': True,
        'build_seastar_shared_libs': True,
        'default': True,
        'description': 'a mode with no optimizations, with sanitizers, and with additional debug checks enabled, used for testing',
        'advanced_optimizations': False,
    },
    'release': {
        'cxxflags': '-ffunction-sections -fdata-sections -DNDEBUG',
        'cxx_ld_flags': '-Wl,--gc-sections -Wl,--no-lto-pgo-warn-mismatch',
        'stack-usage-threshold': 1024*13,
        'optimization-level': '3',
        'per_src_extra_cxxflags': {},
        'cmake_build_type': 'RelWithDebInfo',
        'can_have_debug_info': True,
        'build_seastar_shared_libs': False,
        'default': True,
        'description': 'a mode with optimizations and no debug checks, used for production builds',
        'advanced_optimizations': True,
    },
    'dev': {
        'cxxflags': '-DDEVEL -DSEASTAR_ENABLE_ALLOC_FAILURE_INJECTION -DSCYLLA_ENABLE_ERROR_INJECTION -DSCYLLA_ENABLE_PREEMPTION_SOURCE',
        'cxx_ld_flags': '',
        'stack-usage-threshold': 1024*21,
        'optimization-level': '2',
        'per_src_extra_cxxflags': {},
        'cmake_build_type': 'Dev',
        'can_have_debug_info': False,
        'build_seastar_shared_libs': True,
        'default': True,
        'description': 'a mode with no optimizations and no debug checks, optimized for fast build times, used for development',
        'advanced_optimizations': False,
    },
    'sanitize': {
        # SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION is deliberately absent: Seastar builds
        # Sanitize mode with SEASTAR_DEFAULT_ALLOCATOR, which the injector does not support.
        'cxxflags': '-DDEBUG -DSANITIZE -DDEBUG_LSA_SANITIZER -DSCYLLA_ENABLE_ERROR_INJECTION -DSCYLLA_ENABLE_PREEMPTION_SOURCE',
        'cxx_ld_flags': '',
        'stack-usage-threshold': 1024*50,
        'optimization-level': '2',
        'per_src_extra_cxxflags': {},
        'cmake_build_type': 'Sanitize',
        'can_have_debug_info': True,
        'debuginfo-level': '1',
        'build_seastar_shared_libs': False,
        'default': False,
        'description': 'a mode with optimizations and sanitizers enabled, '
                       'designed to simulate release behavior while retaining runtime checks for CI runs',
        'advanced_optimizations': False,
    },
    'coverage': {
        'cxxflags': '-DSCYLLA_ENABLE_ERROR_INJECTION -fprofile-instr-generate -fcoverage-mapping -g -gz',
        'cxx_ld_flags': '-fprofile-instr-generate -fcoverage-mapping',
        'stack-usage-threshold': 1024*40,
        'optimization-level': 'g',
        'per_src_extra_cxxflags': {},
        'cmake_build_type': 'Debug',
        'can_have_debug_info': True,
        'build_seastar_shared_libs': False,
        'default': False,
        'description': 'a mode exclusively used for generating test coverage reports',
        'advanced_optimizations': False,
    },
}

ldap_tests = set([
    'test/ldap/ldap_connection_test',
    'test/ldap/role_manager_test',
    'test/ldap/saslauthd_authenticator_test'
])

scylla_tests = set([
    'test/boost/combined_tests',
    'test/boost/UUID_test',
    'test/boost/url_parse_test',
    'test/boost/advanced_rpc_compressor_test',
    'test/boost/allocation_strategy_test',
    'test/boost/alternator_unit_test',
    'test/boost/alternator_export_test',
    'test/boost/anchorless_list_test',
    'test/boost/auth_passwords_test',
    'test/boost/audit_rule_test',
    'test/boost/auth_resource_test',
    'test/boost/big_decimal_test',
    'test/boost/bloom_filter_test',
    'test/boost/bptree_test',
    'test/boost/broken_sstable_test',
    'test/boost/btree_test',
    'test/boost/bytes_ostream_test',
    'test/boost/cache_mutation_reader_test',
    'test/boost/cached_file_test',
    'test/boost/caching_options_test',
    'test/boost/canonical_mutation_test',
    'test/boost/cartesian_product_test',
    'test/boost/cell_locker_test',
    'test/boost/checksum_utils_test',
    'test/boost/chunked_managed_vector_test',
    'test/boost/chunked_vector_test',
    'test/boost/clustering_ranges_walker_test',
    'test/boost/compaction_group_test',
    'test/boost/comparable_bytes_test',
    'test/boost/compound_test',
    'test/boost/compress_test',
    'test/boost/config_test',
    'test/boost/continuous_data_consumer_test',
    'test/boost/counter_test',
    'test/boost/cql_auth_syntax_test',
    'test/boost/crc_test',
    'test/boost/decompressing_cursor_test',
    'test/boost/dict_trainer_test',
    'test/boost/dirty_memory_manager_test',
    'test/boost/tablet_aware_restore_test',
    'test/boost/double_decker_test',
    'test/boost/duration_test',
    'test/boost/dynamic_bitset_test',
    'test/boost/encrypted_file_test',
    'test/boost/encryption_at_rest_test',
    'test/boost/http_error_classification_test',
    'test/boost/enum_option_test',
    'test/boost/enum_set_test',
    'test/boost/estimated_histogram_test',
    'test/boost/exception_container_test',
    'test/boost/exceptions_fallback_test',
    'test/boost/exceptions_optimized_test',
    'test/boost/expr_test',
    'test/boost/file_stream_test',
    'test/boost/flush_queue_test',
    'test/boost/fragmented_temporary_buffer_test',
    'test/boost/frozen_mutation_test',
    'test/boost/generic_server_test',
    'test/boost/gossiping_property_file_snitch_test',
    'test/boost/hash_test',
    'test/boost/hashers_test',
    'test/boost/hint_storage_test',
    'test/boost/hint_test',
    'test/boost/hwlb_test',
    'test/boost/idl_test',
    'test/boost/incremental_compaction_test',
    'test/boost/index_position_resolver_test',
    'test/boost/index_reader_test',
    'test/boost/input_stream_test',
    'test/boost/interval_index_test',
    'test/boost/intrusive_array_test',
    'test/boost/json_test',
    'test/boost/keys_test',
    'test/boost/like_matcher_test',
    'test/boost/limiting_data_source_test',
    'test/boost/linearizing_input_stream_test',
    'test/boost/lister_test',
    'test/boost/locator_topology_test',
    'test/boost/lock_tables_metadata_test',
    'test/boost/log_heap_test',
    'test/boost/logalloc_standard_allocator_segment_pool_backend_test',
    'test/boost/logalloc_test',
    'test/boost/logstor_test',
    'test/boost/logstor_file_test',
    'test/boost/logstor_recovery_test',
    'test/boost/lru_string_map_test',
    'test/boost/managed_bytes_test',
    'test/boost/managed_vector_test',
    'test/boost/map_difference_test',
    'test/boost/moving_average_rate_test',
    'test/boost/murmur_hash_test',
    'test/boost/mutation_fragment_test',
    'test/boost/mutation_query_test',
    'test/boost/mutation_reader_another_test',
    'test/boost/mutation_test',
    'test/boost/mvcc_test',
    'test/boost/nonwrapping_interval_test',
    'test/boost/object_storage_upload_test',
    'test/boost/observable_test',
    'test/boost/partitioner_test',
    'test/boost/position_range_utils_test',
    'test/boost/pretty_printers_test',
    'test/boost/radix_tree_test',
    'test/boost/range_tombstone_list_test',
    'test/boost/rate_limiter_test',
    'test/boost/recent_entries_map_test',
    'test/boost/reservoir_sampling_test',
    'test/boost/result_utils_test',
    'test/boost/rest_client_test',
    'test/boost/rolling_max_tracker_test',
    'test/boost/reusable_buffer_test',
    'test/boost/rust_test',
    'test/boost/s3_test',
    'test/boost/gcp_object_storage_test',
    'test/boost/aws_errors_test',
    'test/boost/aws_error_injection_test',
    'test/boost/schema_changes_test',
    'test/boost/schema_loader_test',
    'test/boost/serialization_test',
    'test/boost/serialized_action_test',
    'test/boost/service_level_controller_test',
    'test/boost/small_vector_test',
    'test/boost/api_test',
    'test/boost/snitch_reset_test',
    'test/boost/sorting_test',
    'test/boost/sstable_3_x_test',
    'test/boost/sstable_conforms_to_mutation_source_test',
    'test/boost/sstable_datafile_test',
    'test/boost/sstable_generation_test',
    'test/boost/sstable_inexact_index_test',
    'test/boost/sstable_move_test',
    'test/boost/sstable_mutation_test',
    'test/boost/sstable_partition_index_cache_test',
    'test/boost/sstable_position_test',
    'test/boost/sstable_resharding_test',
    'test/boost/sstable_test',
    'test/boost/stall_free_test',
    'test/boost/stream_compressor_test',
    'test/boost/string_format_test',
    'test/boost/summary_test',
    'test/boost/tagged_integer_test',
    'test/boost/token_metadata_test',
    'test/boost/top_k_test',
    'test/boost/transport_test',
    'test/boost/bti_index_test',
    'test/boost/bti_key_translation_test',
    'test/boost/bti_node_sink_test',
    'test/boost/bti_page_footer_test',
    'test/boost/trie_traversal_test',
    'test/boost/trie_writer_test',
    'test/boost/symmetric_key_test',
    'test/boost/types_test',
    'test/boost/utf8_test',
    'test/boost/vint_serialization_test',
    'test/boost/vle_test',
    'test/boost/virtual_table_mutation_source_test',
    'test/boost/wasm_alloc_test',
    'test/boost/wasm_test',
    'test/boost/wrapping_interval_test',
    'test/boost/unique_view_test',
    'test/boost/scoped_item_list_test',
    'test/manual/ec2_snitch_test',
    'test/manual/enormous_table_scan_test',
    'test/manual/gce_snitch_test',
    'test/manual/gossip',
    'test/manual/hint_test',
    'test/manual/message',
    'test/manual/partition_data_test',
    'test/manual/row_locker_test',
    'test/manual/streaming_histogram_test',
    'test/manual/bti_cassandra_compatibility_test',
    'test/manual/sstable_scan_footprint_test',
    'test/manual/s3_storage_roundtrip_test',
    'test/perf/memory_footprint_test',
    'test/perf/perf_cache_eviction',
    'test/perf/perf_canonical_mutation',
    'test/perf/perf_commitlog',
    'test/perf/perf_cql_parser',
    'test/perf/perf_hash',
    'test/perf/perf_logstor',
    'test/perf/perf_mutation',
    'test/perf/perf_collection',
    'test/perf/perf_repair_rows',
    'test/perf/perf_row_cache_reads',
    'test/perf/logalloc',
    'test/perf/perf_s3_client',
    'test/unit/lsa_async_eviction_test',
    'test/unit/lsa_sync_eviction_test',
    'test/unit/row_cache_alloc_stress_test',
    'test/unit/row_cache_stress_test',
    'test/unit/cross_shard_barrier_test',
    'test/boost/address_map_test',
    'test/boost/endpoint_state_merge_test',
]) | ldap_tests

perf_tests = set([
    'test/perf/perf_mutation_readers',
    'test/perf/perf_checksum',
    'test/perf/perf_mutation_fragment',
    'test/perf/perf_idl',
    'test/perf/perf_vint',
    'test/perf/perf_big_decimal',
    'test/perf/perf_bti_key_translation',
    'test/perf/perf_bytes_hash',
    'test/perf/perf_sort_by_proximity',
    'test/perf/perf_array_search',
])

perf_standalone_tests = set([
     'test/perf/perf_generic_server',
])

raft_tests = set([
    'test/raft/replication_test',
    'test/raft/randomized_nemesis_test',
    'test/raft/many_test',
    'test/raft/raft_server_test',
    'test/raft/fsm_test',
    'test/raft/log_indexed_container_test',
    'test/raft/etcd_test',
    'test/raft/raft_sys_table_storage_test',
    'test/raft/discovery_test',
    'test/raft/failure_detector_test',
    'test/raft/bounded_clock_adjtimex_test',
])

vector_search_tests = set([
    'test/vector_search/vector_store_client_test',
    'test/vector_search/load_balancer_test',
    'test/vector_search/client_test',
    'test/vector_search/filter_test',
])

wasms = set([
    'wasm/return_input.wat',
    'wasm/test_complex_null_values.wat',
    'wasm/test_fib_called_on_null.wat',
    'wasm/test_functions_with_frozen_types.wat',
    'wasm/test_mem_grow.wat',
    'wasm/test_pow.wat',
    'wasm/test_short_ints.wat',
    'wasm/test_types_with_and_without_nulls.wat',
    'wasm/test_UDA_final.wat',
    'wasm/test_UDA_scalar.wat',
    'wasm/test_word_double.wat',
])

apps = set([
    'scylla',
])

# apps that only need to be build with C++, no additional libraries
cpp_apps = set([
    'patchelf',
])

lto_binaries = set([
    'scylla'
])

tests = scylla_tests | perf_tests | perf_standalone_tests | raft_tests | vector_search_tests

other = set([
    'iotune',
])

all_artifacts = apps | cpp_apps | tests | other | wasms

arg_parser = argparse.ArgumentParser('Configure scylla', add_help=False, formatter_class=argparse.ArgumentDefaultsHelpFormatter)
arg_parser.add_argument('--out', dest='buildfile', action='store', default='build.ninja',
                        help='Output build-file name (by default build.ninja)')
arg_parser.add_argument('--out-final-name', dest="buildfile_final_name", action='store',
                        help='If set, rules will be generated as if this were the actual name of the file instead of the name passed by the --out option. \
                              This option is rather not useful for developers, it is intended to be used by Ninja when it decides to regenerate the makefile \
                              (a makefile with the same name but with a ".new" suffix is generated, then it is renamed to overwrite the old file; \
                              the new file\'s regeneration rule itself needs to refer to the correct filename).')
arg_parser.add_argument('--mode', action='append', choices=list(modes.keys()), dest='selected_modes',
                        help="Build modes to generate ninja files for. The available build modes are:\n{}".format("; ".join(["{} - {}".format(m, cfg['description']) for m, cfg in modes.items()])))
arg_parser.add_argument('--with', dest='artifacts', action='append', default=[],
                        help="Specify the artifacts to build, invoke {} with --list-artifacts to list all available artifacts, if unspecified all artifacts are built".format(sys.argv[0]))
arg_parser.add_argument('--with-seastar', action='store', dest='seastar_path', default='seastar', help='Path to Seastar sources')
add_tristate(arg_parser, name='dist', dest='enable_dist',
                        help='build dist targets')
arg_parser.add_argument('--dist-only', dest='dist_only', action='store_true', default=False,
                        help='skip compiling code and run dist targets only')

arg_parser.add_argument('--cflags', action='store', dest='user_cflags', default='',
                        help='Extra flags for the C++ compiler')
arg_parser.add_argument('--ldflags', action='store', dest='user_ldflags', default='',
                        help='Extra flags for the linker')
arg_parser.add_argument('--target', action='store', dest='target', default=default_target_arch(),
                        help='Target architecture (-march)')
arg_parser.add_argument('--compiler', action='store', dest='cxx', default='clang++',
                        help='C++ compiler path')
arg_parser.add_argument('--c-compiler', action='store', dest='cc', default='clang',
                        help='C compiler path')
arg_parser.add_argument('--compiler-cache', action='store', dest='compiler_cache', default='auto',
                        help='Compiler cache to use: auto (default, prefers sccache), sccache, ccache, none, or a path to a binary')
# Workaround for https://github.com/mozilla/sccache/issues/2575
arg_parser.add_argument('--sccache-rust', action=argparse.BooleanOptionalAction, default=False,
                        help='Use sccache for rust code (if sccache is selected as compiler cache). Doesn\'t work with distributed builds.')
add_tristate(arg_parser, name='dpdk', dest='dpdk', default=False,
                        help='Use dpdk (from seastar dpdk sources)')
arg_parser.add_argument('--dpdk-target', action='store', dest='dpdk_target', default='',
                        help='Path to DPDK SDK target location (e.g. <DPDK SDK dir>/x86_64-native-linuxapp-gcc)')
arg_parser.add_argument('--debuginfo', action='store', dest='debuginfo', type=int, default=1,
                        help='Enable(1)/disable(0)compiler debug information generation')
arg_parser.add_argument('--optimization-level', action='append', dest='mode_o_levels', metavar='MODE=LEVEL', default=[],
                        help=f'Override default compiler optimization level for mode (defaults: {" ".join([x+"="+modes[x]["optimization-level"] for x in modes])})')
arg_parser.add_argument('--static-stdc++', dest='staticcxx', action='store_true',
                        help='Link libgcc and libstdc++ statically')
arg_parser.add_argument('--static-boost', dest='staticboost', action='store_true',
                        help='Link boost statically')
arg_parser.add_argument('--static-yaml-cpp', dest='staticyamlcpp', action='store_true',
                        help='Link libyaml-cpp statically')
arg_parser.add_argument('--tests-debuginfo', action='store', dest='tests_debuginfo', type=int, default=0,
                        help='Enable(1)/disable(0)compiler debug information generation for tests')
arg_parser.add_argument('--perf-tests-debuginfo', action='store', dest='perf_tests_debuginfo', type=int, default=0,
                        help='Enable(1)/disable(0)compiler debug information generation for perf tests')
arg_parser.add_argument('--split-dwarf', dest='split_dwarf', action='store_true', default=False,
                        help='use of split dwarf (https://gcc.gnu.org/wiki/DebugFission) to speed up linking')
arg_parser.add_argument('--enable-alloc-failure-injector', dest='alloc_failure_injector', action='store_true', default=False,
                        help='enable allocation failure injection')
arg_parser.add_argument('--enable-seastar-debug-allocations', dest='seastar_debug_allocations', action='store_true', default=False,
                        help='enable seastar debug allocations')
arg_parser.add_argument('--with-antlr3', dest='antlr3_exec', action='store', default="antlr3",
                        help='path to antlr3 executable')
arg_parser.add_argument('--with-ragel', dest='ragel_exec', action='store', default='ragel',
        help='path to ragel executable')
add_tristate(arg_parser, name='stack-guards', dest='stack_guards', help='Use stack guards')
arg_parser.add_argument('--verbose', dest='verbose', action='store_true',
                        help='Make configure.py output more verbose (useful for debugging the build process itself)')
arg_parser.add_argument('--test-repeat', dest='test_repeat', action='store', type=str, default='1',
                         help='Set number of times to repeat each unittest.')
arg_parser.add_argument('--test-timeout', dest='test_timeout', action='store', type=str, default='7200')
arg_parser.add_argument('--clang-inline-threshold', action='store', type=int, dest='clang_inline_threshold', default=-1,
                        help="LLVM-specific inline threshold compilation parameter")
arg_parser.add_argument('--list-artifacts', dest='list_artifacts', action='store_true', default=False,
                        help='List all available build artifacts, that can be passed to --with')
arg_parser.add_argument('--date-stamp', dest='date_stamp', type=str,
                        help='Set datestamp for SCYLLA-VERSION-GEN')
add_tristate(arg_parser, name='lto', dest='lto', default=True,
                        help='link-time optimization.')
arg_parser.add_argument('--local-module-all-dependencies', dest='local_module_all_dependencies', action='store_true', default=False,
                        help="Rebuild a translation unit when the BMI of any Scylla module it imports, even indirectly, changes. "
                             "By default only the BMIs whose declarations it can see count, relying on clang's non-cascading BMIs.")
arg_parser.add_argument('--use-profile', dest='use_profile', action='store',
                        help='Path to the (optional) profile file to be used in the build. Meant to be used with the profile file (build/release/profiles/merged.profdata) generated during a previous build of build/release/scylla with --pgo (--cspgo).')
arg_parser.add_argument('--pgo', dest='pgo', action='store_true', default=False,
                        help='Generate and use fresh PGO profiles when building Scylla. Only supported with clang for now.')
arg_parser.add_argument('--cspgo', dest='cspgo', action='store_true', default=False,
                        help='Generate and use fresh CSPGO profiles when building Scylla. A clang-specific optional addition to --pgo.')
arg_parser.add_argument('--experimental-pgo', dest='experimental_pgo', action='store_true', default=False,
                        help='When building with PGO, enable nonconservative (potentially pessimizing) optimizations. Only supported with clang for now. Not recommended.')
arg_parser.add_argument('--use-cmake', action=argparse.BooleanOptionalAction, default=False, help='Whether to use CMake as the build system')
arg_parser.add_argument('--coverage', action = 'store_true', help = 'Compile scylla with coverage instrumentation')
arg_parser.add_argument('--build-dir', action='store', default='build',
                        help='Build directory path')
arg_parser.add_argument('--time-trace', action='store_true', default=False,
                        help='Enable Clang -ftime-trace for build profiling. '
                             'Each .o produces a .json file analyzable with '
                             'ClangBuildAnalyzer or chrome://tracing')
arg_parser.add_argument('--install-dependencies-only', action='store_true', default=False,
                        help="Install conan packages and exit")
arg_parser.add_argument('--no-conan', dest='skip_conan', action='store_true', default=False,
                        help='Skip Conan and use the system-installed versions of the '
                             'libraries it would provide, whatever their version')
arg_parser.add_argument('-h', '--help', action='store_true', help='show this help message and exit')
args = arg_parser.parse_args()
if args.help:
    arg_parser.print_help()
    arg_parser.exit()
if args.skip_conan and args.install_dependencies_only:
    arg_parser.error('--no-conan and --install-dependencies-only are mutually exclusive')

PROFILES_LIST_FILE_NAME = "coverage_sources.list"

outdir = args.build_dir
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), 'scripts'))
from find_local_modules import find_local_modules, find_module_implementation_units
local_module_sources = find_local_modules('.')
local_module_implementation_sources = find_module_implementation_units('.')
# The same list the find_local_modules rule maintains, so that it does not
# rerun configure.py right after this run.
subprocess.check_call([sys.executable, 'scripts/find_local_modules.py', '--output', f'{outdir}/local-modules.list'])
tempfile.tempdir = f"{outdir}/tmp"

if args.list_artifacts:
    for artifact in sorted(all_artifacts):
        print(artifact)
    exit(0)

defines = ['XXH_PRIVATE_API',
           'SEASTAR_TESTING_MAIN',
           # Work around a libstdc++ bug
           # (https://gcc.gnu.org/bugzilla/show_bug.cgi?id=129252): in
           # C++26 mode, a translation unit that both imports std and includes
           # libstdc++'s <memory> textually fails in <bits/indirect.h> ("too
           # many template arguments for alias template 'indirect'"). Wrapper
           # modules keep most textual <memory> includes away from our
           # translation units, but Boost.Test and seastar/testing are
           # macro-based and must stay textual. Predefining the feature-test
           # macros as 0 ("not available") makes libstdc++'s <version> leave
           # std::indirect and std::polymorphic disabled, so <bits/indirect.h>
           # declares nothing and the std module doesn't export them. Scylla
           # doesn't use either.
           '__cpp_lib_indirect=0',
           '__cpp_lib_polymorphic=0',
]

scylla_raft_core = [
    'raft/raft.cc',
    'raft/server.cc',
    'raft/fsm.cc',
    'raft/tracker.cc',
    'raft/log.cc',
]

scylla_core = (['message/messaging_service.cc',
                'message/advanced_rpc_compressor.cc',
                'message/stream_compressor.cc',
                'message/dict_trainer.cc',
                'replica/database.cc',
                'replica/schema_describe_helper.cc',
                'replica/table.cc',
                'replica/tablets.cc',
                'replica/distributed_loader.cc',
                'replica/memtable.cc',
                'replica/exceptions.cc',
                'replica/dirty_memory_manager.cc',
                'replica/multishard_query.cc',
                'replica/mutation_dump.cc',
                'replica/querier.cc',
                'replica/logstor/ondisk.cc',
                'replica/logstor/segment_io.cc',
                'replica/logstor/segment_file.cc',
                'replica/logstor/compaction_driver.cc',
                'replica/logstor/compaction_policy.cc',
                'replica/logstor/compaction_rate_controller.cc',
                'replica/logstor/segment_manager.cc',
                'replica/logstor/logstor.cc',
                'replica/logstor/readers.cc',
                'replica/logstor/write_buffer.cc',
                'replica/logstor/cache.cc',
                'replica/logstor/single_row_partition.cc',
                'replica/logstor/record_value.cc',
                'mutation/atomic_cell.cc',
                'mutation/canonical_mutation.cc',
                'mutation/frozen_mutation.cc',
                'mutation/mutation.cc',
                'mutation/mutation_fragment.cc',
                'mutation/mutation_fragment_stream_validator.cc',
                'mutation/mutation_partition.cc',
                'mutation/mutation_partition_v2.cc',
                'mutation/mutation_partition_view.cc',
                'mutation/mutation_partition_serializer.cc',
                'mutation/partition_version.cc',
                'mutation/position_range_utils.cc',
                'mutation/range_tombstone.cc',
                'mutation/range_tombstone_list.cc',
                'mutation/async_utils.cc',
                'absl-flat_hash_map.cc',
                'mutation/collection_mutation.cc',
                'client_data.cc',
                'debug.cc',
                'schema/caching_options.cc',
                'schema/schema.cc',
                'schema/schema_registry.cc',
                'schema/frozen_schema.cc',
                'bytes.cc',
                'timeout_config.cc',
                'schema/schema_mutations.cc',
                'transport/generic_server.cc',
                'utils/alien_worker.cc',
                'utils/base64.cc',
                'utils/crypt_sha512.cc',
                'utils/logalloc.cc',
                'utils/large_bitset.cc',
                'test/lib/limiting_data_source.cc',
                'utils/updateable_value.cc',
                'message/dictionary_service.cc',
                'utils/directories.cc',
                'gms/generation-number.cc',
                'utils/rjson.cc',
                'utils/human_readable.cc',
                'utils/histogram_metrics_helper.cc',
                'utils/io-wrappers.cc',
                'utils/on_internal_error.cc',
                'utils/pretty_printers.cc',
                'utils/labels.cc',
                'mutation/converting_mutation_partition_applier.cc',
                'readers/combined.cc',
                'readers/multishard.cc',
                'readers/mutation_reader.cc',
                'readers/mutation_readers.cc',
                'mutation_query.cc',
                'keys/keys.cc',
                'mutation/counters.cc',
                'sstable_dict_autotrainer.cc',
                'sstables/sstables.cc',
                'sstables/dictionary_service.cc',
                'sstables/sstables_manager.cc',
                'sstables/sstable_set.cc',
                'sstables/storage.cc',
                'sstables/mx/partition_reversing_data_source.cc',
                'sstables/mx/reader.cc',
                'sstables/mx/writer.cc',
                'sstables/kl/reader.cc',
                'sstables/sstable_version.cc',
                'sstables/compress.cc',
                'sstables/decompressing_cursor.cc',
                'sstables/compressor.cc',
                'sstables/checksummed_data_source.cc',
                'sstables/digest_checked_data_source.cc',
                'sstables/sstable_mutation_reader.cc',
                'compaction/compaction.cc',
                'compaction/compaction_strategy.cc',
                'compaction/leveled_compaction_strategy.cc',
                'compaction/task_manager_module.cc',
                'compaction/time_window_compaction_strategy.cc',
                'compaction/compaction_manager.cc',
                'compaction/cluster_config_listener.cc',
                'compaction/incremental_compaction_strategy.cc',
                'compaction/incremental_backlog_tracker.cc',
                'sstables/integrity_checked_file_impl.cc',
                'sstables/object_storage_client.cc',
                'sstables/prepended_input_stream.cc',
                'sstables/m_format_read_helpers.cc',
                'sstables/sstable_directory.cc',
                'sstables/random_access_reader.cc',
                'sstables/metadata_collector.cc',
                'sstables/writer.cc',
                'sstables/trie/bti_key_translation.cc',
                'sstables/trie/bti_index_reader.cc',
                'sstables/trie/bti_node_reader.cc',
                'sstables/trie/bti_node_sink.cc',
                'sstables/trie/bti_partition_index_writer.cc',
                'sstables/trie/bti_row_index_writer.cc',
                'sstables/trie/trie_writer.cc',
                'transport/cql_protocol_extension.cc',
                'transport/event.cc',
                'transport/event_notifier.cc',
                'transport/server.cc',
                'transport/controller.cc',
                'transport/messages/result_message.cc',
                'cdc/cdc_partitioner.cc',
                'cdc/log.cc',
                'cdc/split.cc',
                'cdc/generation.cc',
                'cdc/metadata.cc',
                'cql3/attributes.cc',
                'cql3/cf_name.cc',
                'cql3/cql3_type.cc',
                'cql3/description.cc',
                'cql3/operation.cc',
                'cql3/index_name.cc',
                'cql3/keyspace_element_name.cc',
                'cql3/lists.cc',
                'cql3/sets.cc',
                'cql3/maps.cc',
                'cql3/values.cc',
                'cql3/expr/expression.cc',
                'cql3/expr/restrictions.cc',
                'cql3/expr/prepare_expr.cc',
                'cql3/functions/user_function.cc',
                'cql3/functions/functions.cc',
                'cql3/functions/aggregate_fcts.cc',
                'cql3/functions/castas_fcts.cc',
                'cql3/functions/error_injection_fcts.cc',
                'cql3/statements/eventual_consistency/modification_executor.cc',
                'cql3/statements/strong_consistency/modification_executor.cc',
                'cql3/statements/strong_consistency/batch_executor.cc',
                'cql3/statements/eventual_consistency/batch_executor.cc',
                'cql3/statements/strong_consistency/select_statement.cc',
                'cql3/statements/strong_consistency/statement_helpers.cc',
                'cql3/functions/vector_similarity_fcts.cc',
                'cql3/functions/scoring_fcts.cc',
                'cql3/statements/cf_prop_defs.cc',
                'cql3/statements/cf_statement.cc',
                'cql3/statements/authentication_statement.cc',
                'cql3/statements/create_keyspace_statement.cc',
                'cql3/statements/create_table_statement.cc',
                'cql3/statements/create_view_statement.cc',
                'cql3/statements/create_type_statement.cc',
                'cql3/statements/create_function_statement.cc',
                'cql3/statements/create_aggregate_statement.cc',
                'cql3/statements/drop_index_statement.cc',
                'cql3/statements/drop_keyspace_statement.cc',
                'cql3/statements/drop_table_statement.cc',
                'cql3/statements/drop_view_statement.cc',
                'cql3/statements/drop_type_statement.cc',
                'cql3/statements/drop_function_statement.cc',
                'cql3/statements/drop_aggregate_statement.cc',
                'cql3/statements/schema_altering_statement.cc',
                'cql3/statements/ks_prop_defs.cc',
                'cql3/statements/function_statement.cc',
                'cql3/statements/modification_statement.cc',
                'cql3/statements/cas_request.cc',
                'cql3/statements/raw/parsed_statement.cc',
                'cql3/statements/property_definitions.cc',
                'cql3/statements/insert_statement.cc',
                'cql3/statements/update_statement.cc',
                'cql3/statements/delete_statement.cc',
                'cql3/statements/prune_materialized_view_statement.cc',
                'cql3/statements/batch_statement.cc',
                'cql3/statements/select_statement.cc',
                'cql3/statements/external_search/external_index_select_statement.cc',
                'cql3/statements/external_search/external_search_plan.cc',
                'cql3/statements/external_search/ann_search.cc',
                'cql3/statements/external_search/bm25_search.cc',
                'cql3/statements/external_search/pattern_search.cc',
                'cql3/statements/external_search/values_provider.cc',
                'cql3/statements/external_search/filter.cc',
                'cql3/statements/external_search/external_function.cc',
                'cql3/statements/use_statement.cc',
                'cql3/statements/index_prop_defs.cc',
                'cql3/statements/index_target.cc',
                'cql3/statements/create_index_statement.cc',
                'cql3/statements/truncate_statement.cc',
                'cql3/statements/alter_table_statement.cc',
                'cql3/statements/alter_view_statement.cc',
                'cql3/statements/list_users_statement.cc',
                'cql3/statements/authorization_statement.cc',
                'cql3/statements/permission_altering_statement.cc',
                'cql3/statements/list_permissions_statement.cc',
                'cql3/statements/grant_statement.cc',
                'cql3/statements/revoke_statement.cc',
                'cql3/statements/alter_type_statement.cc',
                'cql3/statements/alter_cluster_config_statement.cc',
                'cql3/statements/alter_keyspace_statement.cc',
                'cql3/statements/role-management-statements.cc',
                'cql3/statements/service_level_statement.cc',
                'cql3/statements/create_service_level_statement.cc',
                'cql3/statements/alter_service_level_statement.cc',
                'cql3/statements/sl_prop_defs.cc',
                'cql3/statements/drop_service_level_statement.cc',
                'cql3/statements/attach_service_level_statement.cc',
                'cql3/statements/detach_service_level_statement.cc',
                'cql3/statements/list_service_level_statement.cc',
                'cql3/statements/list_service_level_attachments_statement.cc',
                'cql3/statements/list_effective_service_level_statement.cc',
                'cql3/statements/describe_statement.cc',
                'cql3/statements/cluster_config_read.cc',
                'cql3/statements/view_prop_defs.cc',
                'cql3/update_parameters.cc',
                'cql3/util.cc',
                'cql3/ut_name.cc',
                'cql3/role_name.cc',
                'data_dictionary/data_dictionary.cc',
                'utils/runtime.cc',
                'utils/murmur_hash.cc',
                'utils/uuid.cc',
                'utils/big_decimal.cc',
                'types/comparable_bytes.cc',
                'types/json_utils.cc',
                'types/types.cc',
                'validation.cc',
                'service/migration_manager.cc',
                'service/tablet_allocator.cc',
                'service/storage_proxy.cc',
                'query_ranges_to_vnodes.cc',
                'service/mapreduce_service.cc',
                'service/paxos/proposal.cc',
                'service/paxos/prepare_response.cc',
                'service/paxos/paxos_state.cc',
                'service/paxos/prepare_summary.cc',
                'cql3/column_identifier.cc',
                'cql3/column_specification.cc',
                'cql3/constants.cc',
                'cql3/query_processor.cc',
                'cql3/prepared_statements_cache.cc',
                'cql3/authorized_prepared_statements_cache.cc',
                'cql3/query_options.cc',
                'cql3/user_types.cc',
                'cql3/untyped_result_set.cc',
                'cql3/selection/selectable.cc',
                'cql3/selection/selection.cc',
                'cql3/selection/selector.cc',
                'cql3/restrictions/statement_restrictions.cc',
                'cql3/result_set.cc',
                'cql3/prepare_context.cc',
                'db/batchlog_manager.cc',
                'db/corrupt_data_handler.cc',
                'db/commitlog/commitlog.cc',
                'db/commitlog/commitlog_entry.cc',
                'db/commitlog/commitlog_replayer.cc',
                'db/commitlog/raft_commitlog_replay_buffer.cc',
                'db/cluster_config_db_config_bridge.cc',
                'db/cluster_config_manager.cc',
                'db/cluster_config_registry.cc',
                'db/config.cc',
                'db/initial_cluster_config.cc',
                'db/consistency_level.cc',
                'db/enums.cc',
                'db/cql_type_parser.cc',
                'db/data_listeners.cc',
                'db/extensions.cc',
                'db/functions/function.cc',
                'db/heat_load_balance.cc',
                'db/hints/host_filter.cc',
                'db/hints/internal/hint_endpoint_manager.cc',
                'db/hints/internal/hint_sender.cc',
                'db/hints/internal/hint_storage.cc',
                'db/hints/manager.cc',
                'db/hints/resource_manager.cc',
                'db/hints/sync_point.cc',
                'db/large_data_handler.cc',
                'db/marshal/type_parser.cc',
                'db/per_partition_rate_limit_options.cc',
                'db/rate_limiter.cc',
                'db/row_cache.cc',
                'db/schema_applier.cc',
                'db/schema_tables.cc',
                'db/size_estimates_virtual_reader.cc',
                'db/snapshot-ctl.cc',
                'db/snapshot/backup_task.cc',
                'db/snapshot/manifest.cc',
                'db/snapshot/cluster_backup.cc',
                'db/system_distributed_keyspace.cc',
                'db/system_keyspace.cc',
                'db/tags/utils.cc',
                'db/view/row_locking.cc',
                'db/view/view.cc',
                'db/view/view_update_generator.cc',
                'db/view/view_building_state.cc',
                'db/view/view_consumer.cc',
                'db/view/view_building_worker.cc',
                'db/view/view_building_coordinator.cc',
                'db/view/view_building_task_mutation_builder.cc',
                'db/virtual_table.cc',
                'db/virtual_tables.cc',
                'db/tablet_options.cc',
                'db/object_storage_endpoint_param.cc',
                'index/secondary_index_manager.cc',
                'index/secondary_index.cc',
                'index/external_index.cc',
                'index/vector_index.cc',
                'index/fulltext_index.cc',
                'index/pattern_index.cc',
                'index/index_option_utils.cc',
                'utils/UUID_gen.cc',
                'utils/i_filter.cc',
                'utils/bloom_filter.cc',
                'utils/bloom_calculations.cc',
                'utils/rate_limiter.cc',
                'utils/file_lock.cc',
                'utils/dynamic_bitset.cc',
                'utils/managed_bytes.cc',
                'utils/chunked_string.cc',
                'utils/exceptions.cc',
                'utils/config_file.cc',
                'utils/multiprecision_int.cc',
                'utils/gz/crc_combine.cc',
                'utils/gz/crc_combine_table.cc',
                'utils/http.cc',
                'utils/http_client_error_processing.cc',
                'utils/object_storage_metrics.cc',
                'utils/rest/client.cc',
                'utils/s3/aws_error.cc',
                'utils/s3/aws_error_definitions.cc',
                'utils/s3/client.cc',
                'utils/s3/aws_throttling_controller.cc',
                'utils/s3/default_aws_retry_strategy.cc',
                'utils/s3/credentials_providers/aws_credentials_provider.cc',
                'utils/s3/credentials_providers/environment_aws_credentials_provider.cc',
                'utils/s3/credentials_providers/instance_profile_credentials_provider.cc',
                'utils/s3/credentials_providers/sts_assume_role_credentials_provider.cc',
                'utils/s3/credentials_providers/aws_credentials_provider_chain.cc',
                'utils/s3/utils/manip_s3.cc',
                'utils/azure/identity/credentials.cc',
                'utils/azure/identity/service_principal_credentials.cc',
                'utils/azure/identity/managed_identity_credentials.cc',
                'utils/azure/identity/azure_cli_credentials.cc',
                'utils/azure/identity/default_credentials.cc',
                'utils/gcp/gcp_credentials.cc',
                'utils/gcp/object_storage.cc',
                'utils/gcp/object_storage_retry_strategy.cc',
                'gms/version_generator.cc',
                'gms/versioned_value.cc',
                'gms/gossiper.cc',
                'gms/feature_service.cc',
                'gms/gossip_digest_syn.cc',
                'gms/gossip_digest_ack.cc',
                'gms/gossip_digest_ack2.cc',
                'gms/endpoint_state.cc',
                'gms/application_state.cc',
                'gms/inet_address.cc',
                'dht/i_partitioner.cc',
                'dht/fixed_shard.cc',
                'dht/token.cc',
                'dht/murmur3_partitioner.cc',
                'dht/boot_strapper.cc',
                'dht/range_streamer.cc',
                'unimplemented.cc',
                'query/query.cc',
                'query/query-result-set.cc',
                'locator/abstract_replication_strategy.cc',
                'locator/tablets.cc',
                'locator/azure_snitch.cc',
                'locator/simple_strategy.cc',
                'locator/local_strategy.cc',
                'locator/network_topology_strategy.cc',
                'locator/everywhere_replication_strategy.cc',
                'locator/token_metadata.cc',
                'locator/snitch_base.cc',
                'locator/gossiping_property_file_snitch.cc',
                'locator/production_snitch_base.cc',
                'locator/ec2_snitch.cc',
                'locator/ec2_multi_region_snitch.cc',
                'locator/gce_snitch.cc',
                'locator/topology.cc',
                'locator/util.cc',
                'service/client_state.cc',
                'service/client_routes.cc',
                'service/storage_service.cc',
                'service/session.cc',
                'service/task_manager_module.cc',
                'service/misc_services.cc',
                'service/pager/paging_state.cc',
                'service/pager/query_pagers.cc',
                'service/qos/qos_common.cc',
                'service/qos/service_level_controller.cc',
                'service/qos/raft_service_level_distributed_data_accessor.cc',
                'streaming/stream_task.cc',
                'streaming/stream_session.cc',
                'streaming/stream_request.cc',
                'streaming/stream_summary.cc',
                'streaming/stream_transfer_task.cc',
                'streaming/stream_blob.cc',
                'streaming/stream_receive_task.cc',
                'streaming/stream_plan.cc',
                'streaming/progress_info.cc',
                'streaming/session_info.cc',
                'streaming/stream_coordinator.cc',
                'streaming/stream_manager.cc',
                'streaming/stream_result_future.cc',
                'streaming/stream_session_state.cc',
                'streaming/consumer.cc',
                'clocks-impl.cc',
                'partition_slice_builder.cc',
                'init.cc',
                'utils/lister.cc',
                'repair/repair.cc',
                'repair/row_level.cc',
                'repair/incremental.cc',
                'streaming/table_check.cc',
                'exceptions/exceptions.cc',
                'auth/allow_all_authenticator.cc',
                'auth/allow_all_authorizer.cc',
                'auth/authenticated_user.cc',
                'auth/authenticator.cc',
                'auth/cache.cc',
                'auth/common.cc',
                'auth/default_authorizer.cc',
                'auth/resource.cc',
                'auth/passwords.cc',
                'auth/maintenance_socket_authenticator.cc',
                'auth/password_authenticator.cc',
                'auth/permission.cc',
                'auth/service.cc',
                'auth/standard_role_manager.cc',
                'auth/ldap_role_manager.cc',
                'auth/transitional.cc',
                'auth/maintenance_socket_role_manager.cc',
                'auth/role_or_anonymous.cc',
                'auth/sasl_challenge.cc',
                'auth/certificate_authenticator.cc',
                'auth/certificate_or_password_authenticator.cc',
                'auth/saslauthd_authenticator.cc',
                'tracing/tracing.cc',
                'tracing/trace_keyspace_helper.cc',
                'tracing/trace_state.cc',
                'tracing/traced_file.cc',
                'table_helper.cc',
                'audit/audit.cc',
                'audit/audit_cf_storage_helper.cc',
                'audit/audit_composite_storage_helper.cc',
                'audit/audit_rule.cc',
                'audit/preprocessed_audit_rules.cc',
                'audit/audit_syslog_storage_helper.cc',
                'tombstone_gc_options.cc',
                'tombstone_gc.cc',
                'utils/disk-error-handler.cc',
                'utils/hashers.cc',
                'utils/aws_sigv4.cc',
                'types/duration.cc',
                'vint-serialization.cc',
                'mutation_writer/multishard_writer.cc',
                'ent/encryption/encryption_config.cc',
                'ent/encryption/encryption.cc',
                'ent/encryption/symmetric_key.cc',
                'ent/encryption/local_file_provider.cc',
                'ent/encryption/replicated_key_provider.cc',
                'ent/encryption/system_key.cc',
                'ent/encryption/encrypted_file_impl.cc',
                'ent/encryption/key_cache.cc',
                'ent/encryption/kmip_host.cc',
                'ent/encryption/kmip_key_provider.cc',
                'ent/encryption/kms_host.cc',
                'ent/encryption/kms_key_provider.cc',
                'ent/encryption/gcp_host.cc',
                'ent/encryption/gcp_key_provider.cc',
                'ent/encryption/utils.cc',
                'ent/encryption/azure_host.cc',
                'ent/encryption/azure_key_provider.cc',
                'ent/ldap/ldap_connection.cc',
                'reader_concurrency_semaphore.cc',
                'sstables_loader.cc',
                'sstables_loader_helpers.cc',
                'utils/utf8.cc',
                'utils/ascii.cc',
                'utils/like_matcher.cc',
                'utils/error_injection.cc',
                'utils/build_id.cc',
                'mutation_writer/timestamp_based_splitting_writer.cc',
                'mutation_writer/shard_based_splitting_writer.cc',
                'mutation_writer/partition_based_splitting_writer.cc',
                'mutation_writer/token_group_based_splitting_writer.cc',
                'mutation_writer/feed_writers.cc',
                'lang/manager.cc',
                'lang/lua.cc',
                'lang/wasm.cc',
                'lang/wasm_alien_thread_runner.cc',
                'lang/wasm_instance_cache.cc',
                'service/strong_consistency/groups_manager.cc',
                'service/strong_consistency/table_metrics.cc',
                'service/strong_consistency/coordinator.cc',
                'service/strong_consistency/state_machine.cc',
                'service/strong_consistency/raft_groups_storage.cc',
                'service/strong_consistency/raft_commitlog.cc',
                'service/strong_consistency/raft_resize_tracker.cc',
                'service/raft/group0_state_id_handler.cc',
                'service/raft/group0_state_machine.cc',
                'service/raft/group0_state_machine_merger.cc',
                'service/raft/group0_voter_handler.cc',
                'service/raft/raft_sys_table_storage.cc',
                'service/raft/bounded_clock_adjtimex.cc',
                'service/raft/bounded_clock_clockbound.cc',
                'serializer.cc',
                'release.cc',
                'service/raft/raft_metrics.cc',
                'service/raft/raft_rpc.cc',
                'service/raft/raft_group_registry.cc',
                'service/raft/discovery.cc',
                'service/raft/raft_group0.cc',
                'service/direct_failure_detector/failure_detector.cc',
                'service/raft/raft_group0_client.cc',
                'tasks/task_handler.cc',
                'tasks/task_manager.cc',
                'rust/wasmtime_bindings/src/lib.rs',
                'utils/to_string.cc',
                'service/topology_state_machine.cc',
                'service/topology_mutation.cc',
                'service/topology_coordinator.cc',
                'service/hints_batchlog_flusher.cc',
                'node_ops/task_manager_module.cc',
                'reader_concurrency_semaphore_group.cc',
                'utils/disk_space_monitor.cc',
                'vector_search/vector_store_client.cc',
                'vector_search/hybrid_search.cc',
                'vector_search/dns.cc',
                'vector_search/client.cc',
                'vector_search/clients.cc',
                'vector_search/truststore.cc'
                ] + [Antlr3Grammar('cql3/Cql.g')] \
                  + scylla_raft_core
               )

api = ['api/api.cc',
       'api/data_dictionary.cc',
       Json2Code('api/api-doc/storage_service.json'),
       Json2Code('api/api-doc/lsa.json'),
       'api/storage_service.cc',
       'api/sstable_dicts.cc',
       'api/storage_manager.cc',
       'api/token_metadata.cc',
       Json2Code('api/api-doc/commitlog.json'),
       'api/commitlog.cc',
       Json2Code('api/api-doc/gossiper.json'),
       'api/gossiper.cc',
       Json2Code('api/api-doc/failure_detector.json'),
       'api/failure_detector.cc',
       Json2Code('api/api-doc/column_family.json'),
       'api/column_family.cc',
       'api/messaging_service.cc',
       Json2Code('api/api-doc/messaging_service.json'),
       Json2Code('api/api-doc/storage_proxy.json'),
       'api/storage_proxy.cc',
       Json2Code('api/api-doc/cache_service.json'),
       'api/cache_service.cc',
       Json2Code('api/api-doc/client_routes.json'),
       'api/client_routes.cc',
       Json2Code('api/api-doc/endpoint_snitch_info.json'),
       'api/endpoint_snitch.cc',
       Json2Code('api/api-doc/compaction_manager.json'),
       'api/compaction_manager.cc',
       Json2Code('api/api-doc/hinted_handoff.json'),
       'api/hinted_handoff.cc',
       Json2Code('api/api-doc/utils.json'),
       'api/lsa.cc',
       Json2Code('api/api-doc/stream_manager.json'),
       'api/stream_manager.cc',
       Json2Code('api/api-doc/system.json'),
       'api/system.cc',
       Json2Code('api/api-doc/tasks.json'),
       'api/tasks.cc',
       Json2Code('api/api-doc/task_manager.json'),
       'api/task_manager.cc',
       Json2Code('api/api-doc/task_manager_test.json'),
       'api/task_manager_test.cc',
       'api/config.cc',
       Json2Code('api/api-doc/config.json'),
       Json2Code('api/api-doc/metrics.json'),
       'api/error_injection.cc',
       Json2Code('api/api-doc/error_injection.json'),
       'api/authorization_cache.cc',
       Json2Code('api/api-doc/authorization_cache.json'),
       'api/raft.cc',
       Json2Code('api/api-doc/raft.json'),
       Json2Code('api/api-doc/cql_server_test.json'),
       'api/cql_server_test.cc',
       Json2Code('api/api-doc/hinted_handoff_test.json'),
       'api/hinted_handoff_test.cc',
       'api/service_levels.cc',
       Json2Code('api/api-doc/service_levels.json'),
       'api/utils.cc',
       ]

alternator = [
       'alternator/controller.cc',
       'alternator/server.cc',
       'alternator/executor.cc',
       'alternator/executor_read.cc',
       'alternator/executor_util.cc',
       'alternator/stats.cc',
       'alternator/serialization.cc',
       'alternator/expressions.cc',
       Antlr3Grammar('alternator/expressions.g'),
       'alternator/parsed_expression_cache.cc',
       'alternator/conditions.cc',
       'alternator/consumed_capacity.cc',
       'alternator/auth.cc',
       'alternator/streams.cc',
       'alternator/ttl.cc',
       'alternator/http_compression.cc',
       'alternator/export.cc',
       'alternator/import.cc'
]

idls = ['idl/gossip_digest.idl.hh',
        'idl/uuid.idl.hh',
        'idl/range.idl.hh',
        'idl/keys.idl.hh',
        'idl/read_command.idl.hh',
        'idl/token.idl.hh',
        'idl/ring_position.idl.hh',
        'idl/result.idl.hh',
        'idl/frozen_mutation.idl.hh',
        'idl/reconcilable_result.idl.hh',
        'idl/streaming.idl.hh',
        'idl/sstables_loader.idl.hh',
        'idl/paging_state.idl.hh',
        'idl/frozen_schema.idl.hh',
        'idl/repair.idl.hh',
        'idl/replay_position.idl.hh',
        'idl/mutation.idl.hh',
        'idl/query.idl.hh',
        'idl/idl_test.idl.hh',
        'idl/commitlog.idl.hh',
        'idl/tracing.idl.hh',
        'idl/consistency_level.idl.hh',
        'idl/cache_temperature.idl.hh',
        'idl/view.idl.hh',
        'idl/messaging_service.idl.hh',
        'idl/paxos.idl.hh',
        'idl/raft.idl.hh',
        'idl/raft_util.idl.hh',
        'idl/raft_storage.idl.hh',
        'idl/group0.idl.hh',
        'idl/hinted_handoff.idl.hh',
        'idl/storage_proxy.idl.hh',
        'idl/snapshot_backup.idl.hh',
        'idl/sstables.idl.hh',
        'idl/strong_consistency/state_machine.idl.hh',
        'idl/strong_consistency/groups_manager.idl.hh',
        'idl/group0_state_machine.idl.hh',
        'idl/mapreduce_request.idl.hh',
        'idl/replica_exception.idl.hh',
        'idl/per_partition_rate_limit_info.idl.hh',
        'idl/position_in_partition.idl.hh',
        'idl/full_position.idl.hh',
        'idl/storage_service.idl.hh',
        'idl/sstable_dicts.idl.hh',
        'idl/join_node.idl.hh',
        'idl/utils.idl.hh',
        'idl/gossip.idl.hh',
        'idl/migration_manager.idl.hh',
        "idl/node_ops.idl.hh",
        "idl/tasks.idl.hh",
        "idl/client_state.idl.hh",
        "idl/forward_cql.idl.hh",
        ]

scylla_tests_generic_dependencies = [
    'test/lib/cql_test_env.cc',
    'test/lib/test_services.cc',
    'test/lib/log.cc',
    'test/lib/test_utils.cc',
    'test/lib/tmpdir.cc',
    'test/lib/sstable_run_based_compaction_strategy_for_tests.cc',
    'test/lib/eventually.cc',
]

scylla_tests_dependencies = scylla_core + alternator + idls + scylla_tests_generic_dependencies + [
    'test/lib/cql_assertions.cc',
    'test/lib/result_set_assertions.cc',
    'test/lib/mutation_source_test.cc',
    'test/lib/mutation_assertions.cc',
    'test/lib/sstable_utils.cc',
    'test/lib/data_model.cc',
    'test/lib/exception_utils.cc',
    'test/lib/random_schema.cc',
    'test/lib/key_utils.cc',
    'test/lib/proc_utils.cc',
    'test/lib/gcs_fixture.cc',
    'test/lib/s3_fixture.cc',
    'test/lib/aws_kms_fixture.cc',
    'test/lib/gcp_kms_fixture.cc',
    'test/lib/azure_kms_fixture.cc',
]

scylla_raft_dependencies = scylla_raft_core + ['utils/uuid.cc', 'utils/error_injection.cc', 'utils/exceptions.cc']

scylla_tools = ['tools/scylla-local-file-key-generator.cc',
                'tools/read_mutation.cc',
                'tools/scylla-types.cc',
                'tools/scylla-sstable/scylla-sstable.cc',
                'tools/scylla-sstable/scylla-sstable-layout.cc',
                'tools/scylla-nodetool.cc',
                'tools/json_mutation_stream_parser.cc',
                'tools/schema_loader.cc',
                'tools/load_system_tables.cc',
                'tools/utils.cc',
                'tools/lua_sstable_consumer.cc']
scylla_perfs = ['test/perf/perf_alternator.cc',
                'test/perf/perf_fast_forward.cc',
                'test/perf/perf_row_cache_update.cc',
                'test/perf/perf_simple_query.cc',
                'test/perf/perf_cql_raw.cc',
                'test/perf/perf_compaction_efficiency.cc',
                'test/perf/perf_sstable.cc',
                'test/perf/perf_tablets.cc',
                'test/perf/tablet_load_balancing.cc',
                'test/perf/perf.cc',
                'test/lib/cql_test_env.cc',
                'test/lib/log.cc',
                'test/lib/test_services.cc',
                'test/lib/test_utils.cc',
                'test/lib/tmpdir.cc',
                'test/lib/key_utils.cc',
                'test/lib/random_schema.cc',
                'test/lib/data_model.cc',
                'test/lib/eventually.cc',
                'seastar/tests/perf/linux_perf_event.cc']

deps = {
    'scylla': idls + ['main.cc'] + scylla_core + api + alternator + scylla_tools + scylla_perfs,
    'patchelf': ['tools/patchelf.cc'],
}

pure_boost_tests = set([
    'test/boost/anchorless_list_test',
    'test/boost/auth_resource_test',
    'test/boost/big_decimal_test',
    'test/boost/caching_options_test',
    'test/boost/cartesian_product_test',
    'test/boost/checksum_utils_test',
    'test/boost/chunked_vector_test',
    'test/boost/compress_test',
    'test/boost/cql_auth_syntax_test',
    'test/boost/crc_test',
    'test/boost/duration_test',
    'test/boost/dynamic_bitset_test',
    'test/boost/enum_option_test',
    'test/boost/enum_set_test',
    'test/boost/idl_test',
    'test/boost/index_position_resolver_test',
    'test/boost/interval_index_test',
    'test/boost/json_test',
    'test/boost/keys_test',
    'test/boost/like_matcher_test',
    'test/boost/linearizing_input_stream_test',
    'test/boost/lru_string_map_test',
    'test/boost/map_difference_test',
    'test/boost/moving_average_rate_test',
    'test/boost/nonwrapping_interval_test',
    'test/boost/observable_test',
    'test/boost/wrapping_interval_test',
    'test/boost/range_tombstone_list_test',
    'test/boost/reservoir_sampling_test',
    'test/boost/rolling_max_tracker_test',
    'test/boost/serialization_test',
    'test/boost/small_vector_test',
    'test/boost/sstable_position_test',
    'test/boost/top_k_test',
    'test/boost/vint_serialization_test',
    'test/boost/vle_test',
    'test/boost/utf8_test',
    'test/boost/string_format_test',
    'test/manual/streaming_histogram_test',
])

tests_not_using_seastar_test_framework = set([
    'test/boost/small_vector_test',
    'test/manual/gossip',
    'test/manual/message',
    'test/perf/memory_footprint_test',
    'test/perf/perf_cache_eviction',
    'test/perf/perf_canonical_mutation',
    'test/perf/perf_cql_parser',
    'test/perf/perf_hash',
    'test/perf/perf_mutation',
    'test/perf/perf_collection',
    'test/perf/logalloc',
    'test/unit/lsa_async_eviction_test',
    'test/unit/lsa_sync_eviction_test',
    'test/unit/row_cache_alloc_stress_test',
    'test/manual/sstable_scan_footprint_test',
    'test/unit/cross_shard_barrier_test',
]) | pure_boost_tests


COVERAGE_INST_FLAGS = ['-fprofile-instr-generate', '-fcoverage-mapping', f'-fprofile-list=./{PROFILES_LIST_FILE_NAME}']
if args.coverage:
    # Coverage tracking uses the same branch-counting machinery as PGO, so they don't play nice with each other
    assert not args.pgo
    assert not args.cspgo
    assert not args.use_profile
    # If args.use_profile is None, a default profile might be used.
    # With coverage enabled, we want no profile at all, so we explicitly disable any profile use
    # by setting "".
    args.use_profile = ""
    for _, mode in filter(lambda m: m[0] != "coverage", modes.items()):
        mode['cxx_ld_flags'] += ' ' + ' '.join(COVERAGE_INST_FLAGS)
        mode['cxx_ld_flags'] = mode['cxx_ld_flags'].strip()
        mode['cxxflags'] += ' ' + ' '.join(COVERAGE_INST_FLAGS)
        mode['cxxflags'] = mode['cxxflags'].strip()

for t in tests_not_using_seastar_test_framework:
    if t not in scylla_tests:
        raise Exception("Test %s not found in scylla_tests" % (t))

for t in sorted(scylla_tests):
    deps[t] = [t + '.cc']
    if t not in tests_not_using_seastar_test_framework:
        deps[t] += scylla_tests_dependencies
    else:
        deps[t] += scylla_core + alternator + idls + scylla_tests_generic_dependencies

for t in sorted(perf_tests | perf_standalone_tests):
    deps[t] = [t + '.cc'] + scylla_tests_dependencies
    deps[t] += ['test/perf/perf.cc']
    # The Seastar perf-test framework (perf_tests.cc), linux_perf_event.cc and
    # random.cc come from Seastar's libseastar_perf_testing, which perf tests
    # link (see below), rather than recompiling Seastar's sources with Scylla's
    # flags.

deps['test/boost/combined_tests'] += [
    'test/boost/aggregate_fcts_test.cc',
    'test/boost/audit_test.cc',
    'test/boost/auth_cache_test.cc',
    'test/boost/auth_test.cc',
    'test/boost/client_state_test.cc',
    'test/boost/batchlog_manager_test.cc',
    'test/boost/table_helper_test.cc',
    'test/boost/table_streaming_reader_test.cc',
    'test/boost/cache_algorithm_test.cc',
    'test/boost/castas_fcts_test.cc',
    'test/boost/cdc_test.cc',
    'test/boost/column_mapping_test.cc',
    'test/boost/commitlog_cleanup_test.cc',
    'test/boost/commitlog_raft_replay_test.cc',
    'test/boost/commitlog_test.cc',
    'test/boost/cluster_config_manager_test.cc',
    'test/boost/cql_auth_query_test.cc',
    'test/boost/cql_functions_test.cc',
    'test/boost/cql_query_group_test.cc',
    'test/boost/cql_query_large_test.cc',
    'test/boost/cql_query_like_test.cc',
    'test/boost/cql_query_test.cc',
    'test/boost/cql_ddl_test.cc',
    'test/boost/database_test.cc',
    'test/boost/data_listeners_test.cc',
    'test/boost/disk_space_monitor_test.cc',
    'test/boost/digest_checked_data_source_test.cc',
    'test/boost/error_injection_test.cc',
    'test/boost/external_index_test.cc',
    'test/boost/external_search_test.cc',
    'test/boost/extensions_test.cc',
    'test/boost/filtering_test.cc',
    'test/boost/group0_cmd_merge_test.cc',
    'test/boost/group0_test.cc',
    'test/boost/group0_voter_calculator_test.cc',
    'test/boost/hints_batchlog_flusher_test.cc',
    'test/boost/index_with_paging_test.cc',
    'test/boost/initial_cluster_config_test.cc',
    'test/boost/json_cql_query_test.cc',
    'test/boost/large_data_guardrail_test.cc',
    'test/boost/large_paging_state_test.cc',
    'test/boost/largest_k_test.cc',
    'test/boost/loading_cache_test.cc',
    'test/boost/logstor_compaction_driver_test.cc',
    'test/boost/logstor_compaction_policy_test.cc',
    'test/boost/logstor_index_test.cc',
    'test/boost/logstor_write_buffer_test.cc',
    'test/boost/memtable_test.cc',
    'test/boost/multishard_combining_reader_as_mutation_source_test.cc',
    'test/boost/multishard_query_test.cc',
    'test/boost/mutation_reader_test.cc',
    'test/boost/mutation_writer_test.cc',
    'test/boost/network_topology_strategy_test.cc',
    'test/boost/paxos_state_test.cc',
    'test/boost/per_partition_rate_limit_test.cc',
    'test/boost/pluggable_test.cc',
    'test/boost/querier_cache_test.cc',
    'test/boost/query_processor_test.cc',
    'test/boost/reader_concurrency_semaphore_test.cc',
    'test/boost/repair_test.cc',
    'test/boost/replicator_test.cc',
    'test/boost/restrictions_test.cc',
    'test/boost/role_manager_test.cc',
    'test/boost/row_cache_test.cc',
    'test/boost/schema_change_test.cc',
    'test/boost/schema_change_cross_shard_test.cc',
    'test/boost/schema_registry_test.cc',
    'test/boost/scrub_test.cc',
    'test/boost/secondary_index_test.cc',
    'test/boost/sessions_test.cc',
    'test/boost/simple_value_with_expiry_test.cc',
    'test/boost/speculative_retry_config_test.cc',
    'test/boost/sstable_compaction_test.cc',
    'test/boost/sstable_compressor_factory_test.cc',
    'test/boost/sstable_compression_config_test.cc',
    'test/boost/sstable_directory_test.cc',
    'test/boost/sstables_manager_subscription_test.cc',
    'test/boost/sstable_set_test.cc',
    'test/boost/sstable_tablet_streaming_test.cc',
    'test/boost/statement_restrictions_test.cc',
    'test/boost/storage_proxy_test.cc',
    'test/boost/tablets_test.cc',
    'test/boost/tracing_test.cc',
    'test/boost/user_function_test.cc',
    'test/boost/user_types_test.cc',
    'test/boost/view_build_test.cc',
    'test/boost/virtual_reader_test.cc',
    'test/boost/virtual_table_test.cc',
    'test/boost/vnodes_to_tablets_migration_test.cc',
    'tools/schema_loader.cc',
    'tools/read_mutation.cc',
    'test/lib/expr_test_utils.cc',
    'test/lib/dummy_sharder.cc',
]

deps['test/boost/bytes_ostream_test'] = [
    "test/boost/bytes_ostream_test.cc",
    "bytes.cc",
    "utils/managed_bytes.cc",
    "utils/logalloc.cc",
    "utils/labels.cc",
    "utils/dynamic_bitset.cc",
    "test/lib/log.cc",
]
deps['test/boost/input_stream_test'] = ['test/boost/input_stream_test.cc']
deps['test/boost/interval_index_test'] = ['test/boost/interval_index_test.cc']
deps['test/boost/UUID_test'] = ['clocks-impl.cc', 'utils/UUID_gen.cc', 'test/boost/UUID_test.cc', 'utils/uuid.cc', 'utils/dynamic_bitset.cc', 'utils/hashers.cc', 'utils/on_internal_error.cc']
deps['test/boost/url_parse_test'] = ['utils/http.cc', 'test/boost/url_parse_test.cc', ]
deps['test/boost/hwlb_test'] = ['db/heat_load_balance.cc', 'test/boost/hwlb_test.cc']
deps['test/boost/murmur_hash_test'] = ['bytes.cc', 'utils/murmur_hash.cc', 'test/boost/murmur_hash_test.cc']
deps['test/boost/allocation_strategy_test'] = ['test/boost/allocation_strategy_test.cc', 'utils/logalloc.cc', 'utils/dynamic_bitset.cc', 'utils/labels.cc']
deps['test/boost/log_heap_test'] = ['test/boost/log_heap_test.cc']
deps['test/boost/rolling_max_tracker_test'] = ['test/boost/rolling_max_tracker_test.cc']
deps['test/boost/moving_average_rate_test'] = ['test/boost/moving_average_rate_test.cc', 'utils/on_internal_error.cc']
deps['test/boost/estimated_histogram_test'] = ['test/boost/estimated_histogram_test.cc']
deps['test/boost/summary_test'] = ['test/boost/summary_test.cc']
deps['test/boost/anchorless_list_test'] = ['test/boost/anchorless_list_test.cc']
deps['test/boost/sstable_position_test'] = ['test/boost/sstable_position_test.cc']
deps['test/boost/index_position_resolver_test'] = ['test/boost/index_position_resolver_test.cc']
deps['test/perf/perf_commitlog'] += ['test/perf/perf.cc']
deps['test/perf/perf_logstor'] += ['test/perf/perf.cc']
deps['test/perf/perf_row_cache_reads'] += ['test/perf/perf.cc']
deps['test/boost/reusable_buffer_test'] = [
    "test/boost/reusable_buffer_test.cc",
    "test/lib/log.cc",
]
deps['test/boost/utf8_test'] = ['utils/utf8.cc', 'test/boost/utf8_test.cc']
deps['test/boost/small_vector_test'] = ['test/boost/small_vector_test.cc']
deps['test/boost/vint_serialization_test'] = ['test/boost/vint_serialization_test.cc', 'vint-serialization.cc', 'bytes.cc']
deps['test/boost/vle_test'] = ['test/boost/vle_test.cc']
deps['test/boost/linearizing_input_stream_test'] = [
    "test/boost/linearizing_input_stream_test.cc",
    "test/lib/log.cc",
]
deps['test/boost/api_test'] += api
deps['test/boost/expr_test'] = ['test/boost/expr_test.cc', 'test/lib/expr_test_utils.cc'] + scylla_core + alternator
deps['test/boost/rate_limiter_test'] = ['test/boost/rate_limiter_test.cc', 'db/rate_limiter.cc', 'utils/rate_limiter.cc']
deps['test/boost/exceptions_optimized_test'] = ['test/boost/exceptions_optimized_test.cc', 'utils/exceptions.cc']
deps['test/boost/exceptions_fallback_test'] = ['test/boost/exceptions_fallback_test.cc', 'utils/exceptions.cc']

deps['test/boost/duration_test'] += ['test/lib/exception_utils.cc']
deps['test/boost/schema_loader_test'] += ['tools/schema_loader.cc', 'tools/read_mutation.cc']
deps['test/boost/rust_test'] += ['rust/inc/src/lib.rs']

deps['test/raft/replication_test'] = ['test/raft/replication_test.cc', 'test/raft/replication.cc', 'test/raft/helpers.cc', 'test/lib/eventually.cc'] + scylla_raft_dependencies
deps['test/raft/raft_server_test'] = ['test/raft/raft_server_test.cc', 'test/raft/replication.cc', 'test/raft/helpers.cc', 'test/lib/eventually.cc'] + scylla_raft_dependencies
deps['test/raft/randomized_nemesis_test'] = ['test/raft/randomized_nemesis_test.cc', 'service/direct_failure_detector/failure_detector.cc', 'test/raft/helpers.cc'] + scylla_raft_dependencies
deps['test/raft/failure_detector_test'] = ['test/raft/failure_detector_test.cc', 'service/direct_failure_detector/failure_detector.cc', 'test/raft/helpers.cc'] + scylla_raft_dependencies
deps['test/raft/many_test'] = ['test/raft/many_test.cc', 'test/raft/replication.cc', 'test/raft/helpers.cc', 'test/lib/eventually.cc'] + scylla_raft_dependencies
deps['test/raft/fsm_test'] =  ['test/raft/fsm_test.cc', 'test/raft/helpers.cc', 'test/lib/log.cc'] + scylla_raft_dependencies
deps['test/raft/log_indexed_container_test'] =  ['test/raft/log_indexed_container_test.cc', 'test/raft/helpers.cc', 'test/lib/log.cc'] + scylla_raft_dependencies
deps['test/raft/bounded_clock_adjtimex_test'] = ['test/raft/bounded_clock_adjtimex_test.cc', 'service/raft/bounded_clock_adjtimex.cc', 'test/lib/log.cc'] + scylla_raft_dependencies
deps['test/raft/etcd_test'] =  ['test/raft/etcd_test.cc', 'test/raft/helpers.cc', 'test/lib/log.cc'] + scylla_raft_dependencies
deps['test/raft/raft_sys_table_storage_test'] = ['test/raft/raft_sys_table_storage_test.cc'] + \
    scylla_core + alternator + scylla_tests_generic_dependencies
deps['test/boost/address_map_test'] = ['test/boost/address_map_test.cc'] + scylla_core + alternator
deps['test/boost/endpoint_state_merge_test'] = ['test/boost/endpoint_state_merge_test.cc'] + scylla_core + alternator
deps['test/raft/discovery_test'] =  ['test/raft/discovery_test.cc',
                                     'test/raft/helpers.cc',
                                     'test/lib/log.cc',
                                     'service/raft/discovery.cc'] + scylla_raft_dependencies

deps['test/vector_search/vector_store_client_test'] =  ['test/vector_search/vector_store_client_test.cc'] + scylla_tests_dependencies
deps['test/vector_search/load_balancer_test'] = ['test/vector_search/load_balancer_test.cc'] + scylla_tests_dependencies
deps['test/vector_search/client_test'] = ['test/vector_search/client_test.cc'] + scylla_tests_dependencies
deps['test/vector_search/filter_test'] = ['test/vector_search/filter_test.cc'] + scylla_tests_dependencies

boost_tests_prefixes = ["test/boost/", "test/vector_search/", "test/raft/", "test/manual/", "test/ldap/"]

# We need to link these files to all Boost tests to make sure that
# we can execute `--list_json_content` on them. That will produce
# a similar result as calling `--list_content={HRF,DOT}`.
# Unfortunately, to be able to do that, we're forced to link the
# relevant code by hand.
for key in deps.keys():
    for prefix in boost_tests_prefixes:
        if key.startswith(prefix):
            deps[key] += ["test/lib/boost_tree_lister_injector.cc", "test/lib/boost_test_tree_lister.cc"]

wasm_deps = {}

wasm_deps['wasm/return_input.wat'] = 'test/resource/wasm/rust/return_input.rs'
wasm_deps['wasm/test_short_ints.wat'] = 'test/resource/wasm/rust/test_short_ints.rs'
wasm_deps['wasm/test_complex_null_values.wat'] = 'test/resource/wasm/rust/test_complex_null_values.rs'
wasm_deps['wasm/test_functions_with_frozen_types.wat'] = 'test/resource/wasm/rust/test_functions_with_frozen_types.rs'
wasm_deps['wasm/test_types_with_and_without_nulls.wat'] = 'test/resource/wasm/rust/test_types_with_and_without_nulls.rs'

wasm_deps['wasm/test_fib_called_on_null.wat'] = 'test/resource/wasm/c/test_fib_called_on_null.c'
wasm_deps['wasm/test_mem_grow.wat'] = 'test/resource/wasm/c/test_mem_grow.c'
wasm_deps['wasm/test_pow.wat'] = 'test/resource/wasm/c/test_pow.c'
wasm_deps['wasm/test_UDA_final.wat'] = 'test/resource/wasm/c/test_UDA_final.c'
wasm_deps['wasm/test_UDA_scalar.wat'] = 'test/resource/wasm/c/test_UDA_scalar.c'
wasm_deps['wasm/test_word_double.wat'] = 'test/resource/wasm/c/test_word_double.c'


def get_warning_options(cxx):
    warnings = [
        '-Wall',
        '-Werror',
        '-Wextra',
        '-Wimplicit-fallthrough',
        '-Wno-mismatched-tags',  # clang-only
        '-Wno-c++11-narrowing',
        '-Wno-overloaded-virtual',
        '-Wno-unused-parameter',
        '-Wno-unsupported-friend',
        '-Wno-missing-field-initializers',
        '-Wno-deprecated-copy',
        '-Wno-enum-constexpr-conversion',
    ]

    warnings = [w
                for w in warnings
                if flag_supported(flag=w, compiler=cxx)]

    return ' '.join(warnings + ['-Wno-error=deprecated-declarations',
                                    '-Wno-error=pass-failed'])


def get_clang_inline_threshold():
    if args.clang_inline_threshold != -1:
        return args.clang_inline_threshold
    else:
        return 2500

for mode_level in args.mode_o_levels:
    ( mode, level ) = mode_level.split('=', 2)
    if mode not in modes:
        raise Exception(f'Mode {mode} is missing, cannot configure optimization level for it')
    modes[mode]['optimization-level'] = level

linker_flags = linker_flags(compiler=args.cxx)

tests_link_rule = 'link' if args.tests_debuginfo else 'link_stripped'
perf_tests_link_rule = 'link' if args.perf_tests_debuginfo else 'link_stripped'

# Strip if debuginfo is disabled, otherwise we end up with partial
# debug info from the libraries we static link with
regular_link_rule = 'link' if args.debuginfo else 'link_stripped'

has_sanitize_address_use_after_scope = try_compile(compiler=args.cxx, flags=['-fsanitize-address-use-after-scope'], source='int f() {}')

# Tell the code whether it is built against libstdc++, rather than have it
# test __GLIBCXX__: that macro comes from the library's headers, which a C++20
# module that imports the standard library does not see. Keep in sync with
# CMakeLists.txt.
if try_compile(compiler=args.cxx, source=textwrap.dedent('''\
        #include <version>
        #ifndef __GLIBCXX__
        #error not libstdc++
        #endif
        ''')):
    defines.append('SCYLLA_LIBSTDCXX')

defines = ' '.join(['-D' + d for d in defines])

globals().update(vars(args))

total_memory = os.sysconf('SC_PAGE_SIZE') * os.sysconf('SC_PHYS_PAGES')
# assuming each link job takes around 7GiB of memory without LTO
link_pool_depth = max(int(total_memory / 7e9), 1)
if args.lto:
    # ThinLTO provides its own parallel linking, use 16GiB for RAM size used
    # by each link job
    depth_with_lto = max(int(total_memory / 16e9), 2)
    if depth_with_lto < link_pool_depth:
        link_pool_depth = depth_with_lto

selected_modes = args.selected_modes or modes.keys()
default_modes = args.selected_modes or [mode for mode, mode_cfg in modes.items() if mode_cfg["default"]]
build_modes =  {m: modes[m] for m in selected_modes}

buildfile_final_name = args.buildfile_final_name or args.buildfile

if args.artifacts:
    build_artifacts = set()
    for artifact in args.artifacts:
        if artifact in all_artifacts:
            build_artifacts.add(artifact)
        else:
            print("Ignoring unknown build artifact: {}".format(artifact))
    if not build_artifacts:
        print("No artifacts to build, exiting")
        exit(1)
else:
    build_artifacts = all_artifacts


def generate_version(date_stamp):
    date_stamp_opt = ''
    if date_stamp:
        date_stamp_opt = f'--date-stamp {date_stamp}'
    status = subprocess.call(f"./SCYLLA-VERSION-GEN --output-dir {outdir} {date_stamp_opt}", shell=True)
    if status != 0:
        print('Version file generation failed')
        sys.exit(1)

    with open(f'{outdir}/SCYLLA-VERSION-FILE', 'r') as f:
        scylla_version = f.read().strip().replace('-', '~')
    with open(f'{outdir}/SCYLLA-RELEASE-FILE', 'r') as f:
        scylla_release = f.read().strip()
    with open(f'{outdir}/SCYLLA-PRODUCT-FILE', 'r') as f:
        scylla_product = f.read().strip()
    return scylla_product, scylla_version, scylla_release


# The relocatable package includes its own dynamic linker. We don't
# know the path it will be installed to, so for now use a very long
# path so that patchelf doesn't need to edit the program headers.  The
# kernel imposes a limit of 4096 bytes including the null. The other
# constraint is that the build-id has to be in the first page, so we
# can't use all 4096 bytes for the dynamic linker.
# In here we just guess that 2000 extra / should be enough to cover
# any path we get installed to but not so large that the build-id is
# pushed to the second page.
# At the end of the build we check that the build-id is indeed in the
# first page. At install time we check that patchelf doesn't modify
# the program headers.
def dynamic_linker_option():
    gcc_linker_output = subprocess.check_output(['gcc', '-###', '/dev/null', '-o', 't'], stderr=subprocess.STDOUT).decode('utf-8')
    original_dynamic_linker = re.search('"?-dynamic-linker"?[ =]"?([^ "]*)"?[ \n]', gcc_linker_output).groups()[0]

    # gdb has a SO_NAME_MAX_PATH_SIZE of 512, so limit the path size to
    # that. The 512 includes the null at the end, hence the 511 below.
    dynamic_linker = '/' * (511 - len(original_dynamic_linker)) + original_dynamic_linker
    return f'--dynamic-linker={dynamic_linker}'

forced_ldflags = '-Wl,'

# The default build-id used by lld is xxhash, which is 8 bytes long, but RPM
# requires build-ids to be at least 16 bytes long
# (https://github.com/rpm-software-management/rpm/issues/950), so let's
# explicitly ask for SHA1 build-ids.
forced_ldflags += '--build-id=sha1,'

forced_ldflags += dynamic_linker_option()

user_ldflags = forced_ldflags + ' ' + args.user_ldflags

curdir = os.getcwd()
user_cflags = args.user_cflags + f" -ffile-prefix-map={curdir}=."


def conan_build_type(mode):
    """Map a Scylla build mode to the Conan build type used for its libraries."""
    # Every mode uses Release third-party libraries for now; Debug ones
    # may be used for some modes in the future.
    return 'Release'


def conan_pkg_config_dependencies(install_result):
    """Return Conan's resolved direct dependencies, as a dict of pkg-config name to whether Seastar consumes the package.

    The latter is the "seastar_dependency" of the package in conandata.yml.
    """
    packages = {}
    graph = install_result['graph']
    root_id = next(iter(graph['root']))
    root = graph['nodes'][root_id]

    for node_id, dependency in root['dependencies'].items():
        if not dependency['direct'] or dependency['build'] or dependency['skip']:
            continue

        node = graph['nodes'][node_id]
        properties = node['cpp_info']['root']['properties'] or {}
        package = properties.get('pkg_config_name') or node['name']
        if package != 'none':
            packages[package] = node['name'] in conan_seastar_libraries

    return packages


def conan_libraries():
    """Return the packages that conandata.yml lists, as two dicts of Conan name to pkg-config name.

    The first holds the packages that Scylla links, the second the ones that
    Seastar consumes and Scylla does not ("seastar_dependency: true"). Scylla
    picks the latter up through seastar.pc, so they are kept out of its own
    compile and link flags; configure_seastar() points Seastar at them.
    """
    with open(Path(curdir) / CONAN_DATA_FILE) as conan_data_file:
        requirements = yaml.safe_load(conan_data_file)['requirements']
    scylla_libraries = {}
    seastar_libraries = {}
    for requirement in requirements:
        libraries = seastar_libraries if requirement.get('seastar_dependency', False) else scylla_libraries
        libraries[requirement['name']] = requirement['library']
    return scylla_libraries, seastar_libraries


def conan_seastar_roots(install_result):
    """Return the directory that Conan installed each of Seastar's packages into, as a dict keyed by Conan name."""
    nodes = install_result['graph']['nodes'].values()
    return {node['name']: node['package_folder'] for node in nodes if node['name'] in conan_seastar_libraries}


@dataclass(frozen=True)
class ConanPkgConfigDependencies:
    by_mode: dict


@dataclass(frozen=True)
class ConanCMakeDependencies:
    generators_dir: Path


ConanDependencies = Union[ConanPkgConfigDependencies, ConanCMakeDependencies]


CONAN_EXECUTABLE = 'conan'
# The packages that Conan provides, read by conanfile.py and by --no-conan.
CONAN_DATA_FILE = 'conandata.yml'
# Subdirectory of the build directory that holds the files Conan generates.
CONAN_BUILD_SUBDIR = 'conan'
# Lock file in the Conan home, serializing concurrent configure.py runs.
CONAN_LOCK_FILE_NAME = 'scylla-configure.lock'
# Marker file in the Conan home, created once configure.py has set it up.
CONAN_HOME_SETUP_MARKER_NAME = 'scylla-configured'
# Remote serving the Conan packages that ScyllaDB depends on.
CONAN_REMOTE_NAME = 'scylladb-conan'
CONAN_REMOTE_URL = 'https://nexus.scylladb.com/repository/scylladb-conan/'
# Fallback remote, consulted only after every other remote.
CONAN_PROXY_REMOTE_NAME = 'scylladb-conan-proxy'
CONAN_PROXY_REMOTE_URL = 'https://nexus.scylladb.com/repository/scylladb-conan-proxy/'
# Binary compatibility plugin, and where Conan loads it from in the Conan home.
CONAN_COMPATIBILITY_PLUGIN = Path('dev/conan/compatibility.py')
CONAN_COMPATIBILITY_PLUGIN_INSTALL_PATH = Path('extensions/plugins/compatibility/compatibility.py')


def create_conan_home_dir() -> Path:
    """Create the Conan home directory, which holds the package cache, and return its path."""
    conan_home = Path(os.environ.get('CONAN_HOME', '~/.conan2')).expanduser().resolve()
    conan_home.mkdir(parents=True, exist_ok=True)
    return conan_home


def install_conan_compatibility_plugin(conan_home: Path) -> None:
    """Replace the compatibility plugin of the Conan home with the ScyllaDB one."""
    plugin = conan_home / CONAN_COMPATIBILITY_PLUGIN_INSTALL_PATH
    plugin.parent.mkdir(parents=True, exist_ok=True)
    # Conan regenerates this file only while it starts with Conan's own
    # "generated by Conan" comment, so the installed plugin is kept.
    shutil.copyfile(Path(curdir) / CONAN_COMPATIBILITY_PLUGIN, plugin)


def configure_conan_home(conan: str, conan_home: Path, conan_environment: dict) -> None:
    """Set up a Conan home for ScyllaDB the first time configure.py uses it.

    Installs the ScyllaDB compatibility plugin, adds the ScyllaDB remotes and
    disables conancenter. All of it is done as one action: the marker file is
    created only after every step succeeded, so a failed setup is repeated
    from the start by the next run. Once the marker exists the Conan home is
    left alone, so later changes made by hand are kept.

    The caller must hold the Conan home lock.
    """
    marker = conan_home / CONAN_HOME_SETUP_MARKER_NAME
    if marker.exists():
        return

    def run_conan_remote(*arguments):
        subprocess.run([conan, 'remote', *arguments], cwd=curdir, env=conan_environment, check=True)

    install_conan_compatibility_plugin(conan_home)
    # --force: a remote that already exists, for example from an interrupted
    # setup, is updated instead of being an error. Conan appends a new remote
    # to the end of the list and checks remotes in list order, so the proxy,
    # added last, is checked last.
    run_conan_remote('add', '--force', CONAN_REMOTE_NAME, CONAN_REMOTE_URL)
    run_conan_remote('add', '--force', CONAN_PROXY_REMOTE_NAME, CONAN_PROXY_REMOTE_URL)
    # A pattern, unlike an exact name, is not an error when conancenter was removed.
    run_conan_remote('disable', 'conancenter*')
    marker.touch()


def install_conan_dependencies() -> ConanDependencies:
    """Install Conan dependencies for every requested library build type."""
    conan = which(CONAN_EXECUTABLE)
    if not conan:
        print('Conan 2 is required. Run ./install-dependencies.sh first.', file=sys.stderr)
        sys.exit(1)

    generators_dir = (Path(outdir) / CONAN_BUILD_SUBDIR).resolve() 
    generators_dir.mkdir(parents=True, exist_ok=True)

    # The Conan cache does not support concurrent use: two "conan install" runs
    # that fetch the same recipe fail with "Reference ... already exists".
    # configure.py is run concurrently, e.g. by scripts/compare_build_systems.py,
    # so install under a lock shared by everything using this Conan home.
    conan_home = create_conan_home_dir()
    with open(conan_home / CONAN_LOCK_FILE_NAME, 'w') as conan_lock:
        fcntl.flock(conan_lock, fcntl.LOCK_EX)
        conan_environment = {
            **os.environ,
            'CC': args.cc,
            'CXX': args.cxx,
            'CONAN_HOME': str(conan_home),
        }
        configure_conan_home(conan, conan_home, conan_environment)
        conan_profile = generators_dir / 'profile'
        subprocess.run(
            [conan, 'profile', 'detect', '--force', f'--name={conan_profile}'],
            cwd=curdir,
            env=conan_environment,
            check=True)

        conan_modes = args.selected_modes or (default_modes if args.use_cmake else selected_modes)

        def run_conan_install(mode, output_folder, generator, cmake_configuration=None):
            build_type = conan_build_type(mode)
            command = [
                conan,
                'install',
                'conanfile.py',
                f'--profile:all={conan_profile}',
                f'--settings:host=build_type={build_type}',
                f'--conf:host=user.scylla:generator={generator}',
                '--build=missing',
                f'--output-folder={output_folder}',
                '--format=json',
            ]
            if cmake_configuration:
                command.append(f'--conf:host=user.scylla:cmake-configuration={cmake_configuration}')

            install_result = subprocess.check_output(
                command,
                cwd=curdir,
                env=conan_environment,
                text=True)
            return json.loads(install_result)

        if args.use_cmake:
            cmake_generators_dir = generators_dir / 'cmake'
            cmake_generators_dir.mkdir(parents=True, exist_ok=True)
            for mode in conan_modes:
                cmake_configuration = 'Coverage' if mode == 'coverage' else modes[mode]['cmake_build_type']
                install_result = run_conan_install(mode, cmake_generators_dir, 'cmake', cmake_configuration)
                modes[mode]['conan_seastar_roots'] = conan_seastar_roots(install_result)
            return ConanCMakeDependencies(cmake_generators_dir)

        pkg_config_dependencies_by_type = {}
        seastar_roots_by_type = {}
        for mode in conan_modes:
            build_type = conan_build_type(mode)
            if build_type not in pkg_config_dependencies_by_type:
                pkg_config_dir = generators_dir / 'pkgconfig' / build_type.lower()
                pkg_config_dir.mkdir(parents=True, exist_ok=True)
                install_result = run_conan_install(mode, pkg_config_dir, 'pkg-config')
                packages = conan_pkg_config_dependencies(install_result)
                pkg_config_dependencies_by_type[build_type] = pkg_config_dir, packages
                seastar_roots_by_type[build_type] = conan_seastar_roots(install_result)
            modes[mode]['conan_seastar_roots'] = seastar_roots_by_type[build_type]

        return ConanPkgConfigDependencies({
            mode: pkg_config_dependencies_by_type[conan_build_type(mode)]
            for mode in conan_modes
        })


conan_scylla_libraries, conan_seastar_libraries = conan_libraries()

if args.skip_conan:
    conan_dependencies = None
else:
    conan_dependencies = install_conan_dependencies()
# if only conan was selected all we need todo here is install conan dependancies and exit
if (args.install_dependencies_only): 
    exit(0)

# Since gcc 13, libgcc doesn't need the exception workaround
user_cflags += ' -DSEASTAR_NO_EXCEPTION_HACK'

# https://github.com/llvm/llvm-project/issues/163007
user_cflags += ' -fextend-variable-liveness=none'

if args.target != '':
    user_cflags += ' -march=' + args.target

if platform.machine() == 'x86_64':
    user_cflags += ' -mpclmul'

if args.time_trace:
    user_cflags += ' -ftime-trace'

for mode in modes:
    # Those flags are passed not only to Scylla objects, but also to libraries
    # that we compile ourselves.
    modes[mode]['lib_cflags'] = user_cflags
    # Temporary workaround for an LLVM bug,
    # https://github.com/llvm/llvm-project/issues/220720 - remove it once the
    # clang we build with has a fix. Without frame pointers, clang may hoist a
    # function epilogue's "add $N, %rsp" above a branch but leave the CFA update
    # behind, so for two or three instructions the unwind info describes a frame
    # N bytes too big. An unwinder started by a signal landing there - such as
    # the stall detector's backtrace - reads a bogus return address, and libgcc
    # crashes reading code at it. Such functions are much more common in our
    # sanitizer builds, so the workaround is only applied in the sanitizer
    # modes (debug and sanitize). See SCYLLADB-7189.
    if '-DSANITIZE' in modes[mode]['cxxflags']:
        modes[mode]['lib_cflags'] += ' -fno-omit-frame-pointer'
    modes[mode]['lib_ldflags'] = user_ldflags + ' ' + linker_flags


def prepare_advanced_optimizations(*, modes, build_modes, args):
    for mode in modes:
        modes[mode]['has_lto'] = False
        modes[mode]['is_profile'] = False

    profile_modes = {}

    for mode in modes:
        if not modes[mode]['advanced_optimizations']:
            continue

        # When building with PGO, -Wbackend-plugin generates a warning for every
        # function which changed its control flow graph since the profile was
        # taken.
        # We allow stale profiles, so these warnings are just noise to us.
        # Let's silence them.
        modes[mode]['lib_cflags'] += ' -Wno-backend-plugin'

        if args.lto:
            modes[mode]['has_lto'] = True
            modes[mode]['lib_cflags'] += ' -flto=thin -ffat-lto-objects'

        # Absolute path (in case of the initial profile) or path
        # beginning with $builddir (in case of generated profiles),
        # for use in ninja dependency rules.
        # Using absolute paths only would work too, but we use
        # $builddir for consistency with all other ninja targets.
        profile_target = None
        # Absolute path to the profile, for use in compiler flags.
        # Can't use $builddir here because the flags are also passed
        # to seastar, which doesn't understand ninja variables.
        profile_path = None

        if args.use_profile:
            profile_path = os.path.abspath(args.use_profile)
            profile_target = profile_path
        elif args.use_profile is None:
            # Use the default profile. There is a rule in later part of configure.py
            # which extracts the default profile from an archive in pgo/profiles,
            # (stored in git LFS) to build/

            default_profile_archive_path = f"pgo/profiles/{platform.machine()}/profile.profdata.xz"
            default_profile_filename = pathlib.Path(default_profile_archive_path).stem

            # We are checking whether the profile archive is compressed,
            # instead of just checking for its existence, because of how git LFS works.
            #
            # When a file is stored in LFS, the underlying git repository only receives a text file stub
            # containing some metadata of the actual file. On checkout, LFS filters download the actual
            # file based on that metadata and substitute it for the stub.
            # If LFS is disabled or not installed, git will simply check out the stub,
            # which will be a regular text file.
            #
            # By ignoring existing but uncompressed profile files we are accommodating users who don't
            # have LFS installed yet, or don't want to be forced to use it.
            #
            validate_archive = subprocess.run(["file", default_profile_archive_path], capture_output=True)
            if "compressed data" in validate_archive.stdout.decode():
                default_profile_filename = pathlib.Path(default_profile_archive_path).stem
                profile_path = os.path.abspath("build/" + default_profile_filename)
                profile_target = "$builddir/" + default_profile_filename
                modes[mode].setdefault('profile_recipe', '')
                modes[mode]['profile_recipe'] += textwrap.dedent(f"""\
                    rule xz_uncompress
                        command = xz --uncompress --stdout $in > $out
                        description = XZ_UNCOMPRESS $in to $out
                    build {profile_target}: xz_uncompress {default_profile_archive_path}
                    """)
            else:
                # Avoid breaking existing pipelines without git-lfs installed.
                print(f"WARNING: {default_profile_archive_path} is not an archive. Building without a profile.", file=sys.stderr)
        else:
            # Passing --use-profile="" explicitly disables the default profile.
            pass

        # pgso (profile-guided size-optimization) adds optsize hints (-Os) to cold code.
        # We don't want to optimize anything for size, because that's a potential source
        # of performance regressions, and the benefits are dubious. Let's disable pgso
        # by default. (Currently is enabled in Clang by default.)
        #
        # Value profiling allows the compiler to track not only the outcomes of branches
        # but also the values of variables at interesting decision points.
        # Currently Clang uses value profiling for two things: specializing for the most
        # common sizes of memory ops (e.g. memcpy, memcmp) and specializing for the most
        # common targets of indirect branches.
        # It's valuable in general, but our training suite is not realistic and exhaustive
        # enough to be confident about value profiling. Let's also keep it disabled by
        # default, conservatively. (Currently it is enabled in Clang by default.)
        #
        # Note that `-mllvm` is a compile-only option: the driver doesn't forward it to
        # the LTO backend, so passing it to a link command achieves nothing except a
        # -Wunused-command-line-argument warning (there are hundreds of them in a full
        # build). Hence these flags belong to the compile flags only.
        # (Disabling pgso in the LTO backend of the `scylla` link would require
        # `-Wl,-plugin-opt=-pgso=false`; `-enable-value-profiling` has no such
        # counterpart, and doesn't need one, since instrumentation only happens at
        # compile time.)
        conservative_opts = "" if args.experimental_pgo else "-mllvm -pgso=false -mllvm -enable-value-profiling=false"

        llvm_instr_types = []
        if args.pgo:
            llvm_instr_types += [""]
        if args.cspgo:
            llvm_instr_types += ["cs-"]
        for it in llvm_instr_types:
            submode = copy.deepcopy(modes[mode])
            submode_name = f'{mode}-{it}pgo'
            submode['parent_mode'] = mode
            if profile_path is not None:
                submode['lib_cflags'] += f" -fprofile-use={profile_path}"
                submode['cxx_ld_flags'] += f" -fprofile-use={profile_path}"
                submode['profile_target'] = profile_target
            submode['lib_cflags'] += f" -f{it}profile-generate={os.path.realpath(outdir)}/{submode_name} {conservative_opts}"
            submode['cxx_ld_flags'] += f" -f{it}profile-generate={os.path.realpath(outdir)}/{submode_name}"
            submode['profile_recipe'] = textwrap.dedent(f"""\
                build $builddir/{submode_name}/profiles/prof.profdata: train $builddir/{submode_name}/scylla
                build $builddir/{submode_name}/profiles/merged.profdata: merge_profdata $builddir/{submode_name}/profiles/prof.profdata {profile_target or str()}
                """)
            submode['is_profile'] = True
            profile_path = f"{os.path.realpath(outdir)}/{submode_name}/profiles/merged.profdata"
            profile_target = f"$builddir/{submode_name}/profiles/merged.profdata"

            profile_modes[submode_name] = submode

        if profile_path is not None:
            modes[mode]['lib_cflags'] += f" -fprofile-use={profile_path} {conservative_opts}"
            modes[mode]['cxx_ld_flags'] += f" -fprofile-use={profile_path}"
            modes[mode]['profile_target'] = profile_target
            modes[mode].setdefault('profile_recipe', "")
            modes[mode]['profile_recipe'] += textwrap.dedent(f"""\
                build $builddir/{mode}/profiles/merged.profdata: copy {profile_target or profile_path or str()}
                """)

    modes.update(profile_modes)
    build_modes.update(profile_modes)


# cmake likes to separate things with semicolons
def semicolon_separated(*flags):
    # original flags may be space separated, so convert to string still
    # using spaces
    f = ' '.join(flags)
    return re.sub(' +', ';', f)

def ninja_escape_path(path):
    return path.replace('$', '$$').replace(' ', '$ ').replace(':', '$:')


def ninja_unescape_path(path):
    return re.sub(r'\$(.)', r'\1', path)


def cmake_input_files(cmake_build_dir):
    """List the files cmake read when generating cmake_build_dir/build.ninja.

    A submodule's own build.ninja knows how to re-run cmake when its
    configuration changes, but scylla's build.ninja embeds settings queried
    from that configuration (the flags in seastar.pc, for instance), so
    configure.py has to re-run as well. cmake records the full list of inputs
    in the edge which regenerates the submodule's build.ninja; reuse it
    instead of guessing which files make up the configuration.
    """
    build_ninja = os.path.join(cmake_build_dir, 'build.ninja')
    inputs = []
    try:
        with open(build_ninja) as f:
            for line in f:
                if not line.startswith('build '):
                    continue
                parts = line.rstrip('\n').split(': RERUN_CMAKE | ', 1)
                if len(parts) != 2:
                    continue
                for dep in re.split(r'(?<!\$) ', parts[1]):
                    if not dep or dep.startswith('|'):
                        continue
                    dep = ninja_unescape_path(dep)
                    if not os.path.isabs(dep):
                        # deps are relative to the cmake build directory
                        dep = os.path.join(cmake_build_dir, dep)
                    dep = os.path.abspath(dep)
                    # keep in-tree files relative, like the rest of build.ninja
                    if dep.startswith(curdir + os.sep):
                        dep = os.path.relpath(dep, curdir)
                    inputs.append(dep)
                break
    except FileNotFoundError:
        pass
    return inputs


def real_relpath(path, start):
    return os.path.relpath(os.path.realpath(path), os.path.realpath(start))

def configure_seastar(build_dir, mode, mode_config, compiler_cache=None):
    seastar_cxx_ld_flags = mode_config['cxx_ld_flags']
    # We want to "undo" coverage for seastar if we have it enabled.
    if args.coverage:
        for flag in COVERAGE_INST_FLAGS:
            seastar_cxx_ld_flags = seastar_cxx_ld_flags.replace(' ' + flag, '')
            seastar_cxx_ld_flags = seastar_cxx_ld_flags.replace(flag, '')
    # There is a global `-ffile-prefix-map={curdir}=.` above.
    # By itself, it results in *both* DW_AT_name and DW_AT_comp_dir being
    # subject to the substitution.
    # For example, if seastar::thread_context::main is located
    # in /home/user/scylla/seastar/src/core/thread.cc,
    # and the compiler working directory is /home/user/scylla/seastar/build/seastar,
    # then after the ffile-prefix-map substitution it will
    # have DW_AT_comp_dir equal to ./build/seastar
    # and DW_AT_name equal to ./seastar/src/core/thread.cc
    #
    # If DW_AT_name is a relative path, gdb looks for the source files in $DW_AT_comp_dir/$DW_AT_name.
    # This results in e.g. gdb looking for seastar::thread_context::main
    # in ./build/seastar/./seastar/src/core/thread.cc,
    # instead of seastar/src/core/thread.cc as we would like.
    # To unscrew this, we have to add a rule which will 
    # convert the /absolute/path/to/build/seastar to `.`,
    # which will result in gdb looking in ././seastar/src/core/thread.cc, which is fine.
    #
    # The second build rule, which converts `/absolute/path/to/build/seastar/` (note trailing slash)
    # to seastar/ exists just so any possible DW_AT_name under build (e.g. if there are some generated
    # sources) is excluded from the first rule.
    seastar_build_dir = os.path.join(build_dir, mode, 'seastar')
    # DW_AT_comp_dir records the compiler's working directory as an absolute
    # path, so the prefix-map must use the absolute build dir to match it.
    # (build_dir is relative to curdir by default; os.path.join handles the
    # case where the user passes an absolute --build-dir too.)
    abs_seastar_build_dir = os.path.join(curdir, seastar_build_dir)
    extra_file_prefix_map = f' -ffile-prefix-map={abs_seastar_build_dir}=. -ffile-prefix-map={abs_seastar_build_dir}/=seastar/'
    seastar_cmake_args = [
        '-DCMAKE_BUILD_TYPE={}'.format(mode_config['cmake_build_type']),
        '-DCMAKE_C_COMPILER={}'.format(args.cc),
        '-DCMAKE_CXX_COMPILER={}'.format(args.cxx),
        '-DCMAKE_EXPORT_NO_PACKAGE_REGISTRY=ON',
        '-DCMAKE_CXX_STANDARD=26',
        '-DCMAKE_CXX_EXTENSIONS=ON',
        '-DSeastar_CXX_FLAGS=SHELL:{}'.format(mode_config['lib_cflags'] + extra_file_prefix_map),
        # Resolve fmt to the bundled submodule we build in configure_fmt()
        # rather than whatever version happens to be installed on the host.
        '-Dfmt_ROOT={}'.format(fmt_build_dir(build_dir, mode)),
        '-DSeastar_LD_FLAGS={}'.format(semicolon_separated(mode_config['lib_ldflags'], seastar_cxx_ld_flags)),
        '-DSeastar_API_LEVEL=10',
        '-DSeastar_DEPRECATED_OSTREAM_FORMATTERS=OFF',
        '-DSeastar_MODULE=ON',
        # Consume fmt via `import fmt;`. Seastar exports SEASTAR_IMPORT_FMT and
        # SEASTAR_FMT_VERSION through seastar.pc's cflags, and thus onto
        # Scylla's own TU compiles.
        '-DSeastar_IMPORT_FMT=ON',
        '-DSeastar_UNUSED_RESULT_ERROR=ON',
        '-DCMAKE_EXPORT_COMPILE_COMMANDS=ON',
        '-DSeastar_SCHEDULING_GROUPS_COUNT=27',
        '-DSeastar_IO_URING=ON',
        '-DSeastar_OPENSSL=OFF',
        '-DSeastar_LTTNG=OFF', # https://scylladb.atlassian.net/browse/SCYLLADB-3797, https://bugs.lttng.org/issues/1438
    ]

    # Point Seastar's Find<package>.cmake at each package that Conan installed
    # for Seastar. A <package>_ROOT is searched by find_library()/find_path()
    # ahead of the pkg-config HINTS, so the host's library is not consulted.
    # Without Conan (--no-conan), Seastar finds the host's library.
    #
    # The build directory is reused, and CMake keeps what it found in its
    # cache, so forget it: otherwise a library found under another root
    # (switching between Conan and --no-conan, or a new Conan package) stays
    # in use.
    package_roots = mode_config.get('conan_seastar_roots', {})
    for package in conan_seastar_libraries:
        seastar_cmake_args += [f'-U{package}_ROOT', f'-U{package}_LIBRARY', f'-U{package}_INCLUDE_DIR']
        if package in package_roots:
            seastar_cmake_args += [f'-D{package}_ROOT={package_roots[package]}']

    if compiler_cache:
        seastar_cmake_args += [f'-DCMAKE_CXX_COMPILER_LAUNCHER={compiler_cache}',
                               f'-DCMAKE_C_COMPILER_LAUNCHER={compiler_cache}']

    if args.stack_guards is not None:
        stack_guards = 'ON' if args.stack_guards else 'OFF'
        seastar_cmake_args += ['-DSeastar_STACK_GUARDS={}'.format(stack_guards)]

    dpdk = args.dpdk
    if dpdk:
        seastar_cmake_args += ['-DSeastar_DPDK=ON', '-DSeastar_DPDK_MACHINE=x86-64-v3']
    if args.split_dwarf:
        seastar_cmake_args += ['-DSeastar_SPLIT_DWARF=ON']
    if args.alloc_failure_injector:
        seastar_cmake_args += ['-DSeastar_ALLOC_FAILURE_INJECTION=ON']
    if args.seastar_debug_allocations:
        seastar_cmake_args += ['-DSeastar_DEBUG_ALLOCATIONS=ON']
    if mode_config['build_seastar_shared_libs']:
        seastar_cmake_args += ['-DBUILD_SHARED_LIBS=ON']

    # The coverage mode uses cmake_build_type='Debug', which by default enables sanitizers
    # in Seastar. Since coverage mode doesn't link against sanitizer runtime libraries,
    # we must explicitly disable them to avoid linker errors for __asan_* / __ubsan_* symbols.
    if '-DSANITIZE' not in mode_config['cxxflags']:
        seastar_cmake_args += ['-DSeastar_SANITIZE=OFF']

    cmake_args = seastar_cmake_args[:]
    seastar_cmd = ['cmake', '-G', 'Ninja', real_relpath(args.seastar_path, seastar_build_dir)] + cmake_args
    cmake_dir = seastar_build_dir
    if dpdk:
        # need to cook first
        cmake_dir = args.seastar_path # required by cooking.sh
        relative_seastar_build_dir = os.path.join('..', seastar_build_dir)  # relative to seastar/
        seastar_cmd = ['./cooking.sh', '-i', 'dpdk', '-d', relative_seastar_build_dir, '--'] + seastar_cmd[4:]

    if args.verbose:
        print(" \\\n  ".join(seastar_cmd))
    os.makedirs(seastar_build_dir, exist_ok=True)
    subprocess.check_call(seastar_cmd, shell=False, cwd=cmake_dir)


def fmt_build_dir(build_dir, mode):
    # Where configure_fmt() sets up fmt's CMake build. fmt is not installed
    # anywhere: both Scylla and Seastar consume it straight out of this build
    # tree (fmt's own export() drops a build-tree fmt-config.cmake here, which
    # is what Seastar's find_package(fmt) picks up via fmt_ROOT).
    # Absolute, because it ends up in an rpath and in Seastar's fmt_ROOT.
    return os.path.realpath(os.path.join(build_dir, mode, 'fmt'))


def fmt_lib(mode, mode_config):
    # The library that the fmt sub-build produces, as a ninja path. fmt is
    # shared or static to match Seastar (build_seastar_shared_libs), so a mode
    # doesn't end up with fmt symbols in both libseastar and a static libfmt.
    ext = 'so' if mode_config['build_seastar_shared_libs'] else 'a'
    return f'$builddir/{mode}/fmt/libfmt.{ext}'


def fmt_link_flags(build_dir, mode, mode_config):
    # Link flags for Scylla to use the fmt built by the fmt sub-build.
    libdir = fmt_build_dir(build_dir, mode)
    if mode_config['build_seastar_shared_libs']:
        return f"-L{libdir} -Wl,-rpath,{libdir} -lfmt"
    return os.path.join(libdir, 'libfmt.a')


def configure_fmt(build_dir, mode, mode_config, compiler_cache=None):
    # Set up the CMake build of the bundled fmt submodule (rather than relying
    # on the host's fmt, whose version may differ from the headers we compile
    # against). Only the configure step runs here; the library itself is built
    # during the ninja build, like Seastar's and abseil's. Modeled on
    # configure_abseil().
    fmt_cflags = mode_config['lib_cflags']
    cxx_flags = mode_config['cxxflags']
    if '-DSANITIZE' in cxx_flags:
        fmt_cflags += ' -fsanitize=address -fsanitize=undefined -fno-sanitize=vptr'

    # We are not interested in the coverage of fmt itself.
    if args.coverage:
        for flag in COVERAGE_INST_FLAGS:
            cxx_flags = cxx_flags.replace(f' {flag}', '')

    cxx_flags += ' ' + fmt_cflags.strip()

    # Detach fmt's module declarations from the named 'fmt' module so they get
    # traditional mangling, letting `import fmt;` and textual #include <fmt/...>
    # TUs share one consistent set of fmt symbols.
    cxx_flags += ' -DFMT_ATTACH_TO_GLOBAL_MODULE'
    cmake_mode = mode_config['cmake_build_type']
    fmt_cmake_args = [
        '-DCMAKE_BUILD_TYPE={}'.format(cmake_mode),
        '-DCMAKE_C_COMPILER={}'.format(args.cc),
        '-DCMAKE_CXX_COMPILER={}'.format(args.cxx),
        '-DCMAKE_CXX_FLAGS_{}={}'.format(cmake_mode.upper(), cxx_flags),
        '-DCMAKE_EXPORT_COMPILE_COMMANDS=ON',
        '-DCMAKE_CXX_STANDARD=26',
        # Static fmt gets linked into shared libseastar in some modes, so it
        # must be position-independent.
        '-DCMAKE_POSITION_INDEPENDENT_CODE=ON',
        # Match Seastar's shared/static choice for the mode.
        '-DBUILD_SHARED_LIBS={}'.format('ON' if mode_config['build_seastar_shared_libs'] else 'OFF'),
        # We never run fmt's install target, but FMT_INSTALL also guards the
        # generation of fmt-config.cmake / fmt-targets.cmake in the build tree
        # (fmt calls export() there), which is how Seastar's find_package(fmt)
        # finds the library we are about to build.
        '-DFMT_INSTALL=ON',
        # Keep the library named libfmt.{a,so} in every mode; otherwise fmt
        # appends a 'd' in Debug builds and fmt_link_flags()'s -lfmt misses it.
        '-DFMT_DEBUG_POSTFIX=',
        '-DFMT_TEST=OFF',
        '-DFMT_DOC=OFF',
        '-DFMT_FUZZ=OFF',
        # Build fmt's own C++20 module (the fmt-module target). We consume the
        # BMI and object it produces rather than maintaining a hand-written
        # wrapper. fmt's standalone CMake enables module scanning for that
        # target on its own; Scylla's global scanning setting doesn't apply here.
        '-DFMT_MODULE=ON',
    ]

    if compiler_cache:
        fmt_cmake_args += [f'-DCMAKE_CXX_COMPILER_LAUNCHER={compiler_cache}',
                           f'-DCMAKE_C_COMPILER_LAUNCHER={compiler_cache}']

    cmake_dir = fmt_build_dir(build_dir, mode)
    fmt_cmd = ['cmake', '-G', 'Ninja', real_relpath('fmt', cmake_dir)] + fmt_cmake_args

    if args.verbose:
        print(' \\\n  '.join(fmt_cmd))
    os.makedirs(cmake_dir, exist_ok=True)
    subprocess.check_call(fmt_cmd, shell=False, cwd=cmake_dir)


def configure_abseil(build_dir, mode, mode_config, compiler_cache=None):
    abseil_cflags = mode_config['lib_cflags']
    cxx_flags = mode_config['cxxflags']
    if '-DSANITIZE' in cxx_flags:
        abseil_cflags += ' -fsanitize=address -fsanitize=undefined -fno-sanitize=vptr'

    # We want to "undo" coverage for abseil if we have it enabled, as we are not
    # interested in the coverage of the abseil library. these flags were previously
    # added to cxx_ld_flags
    if args.coverage:
        for flag in COVERAGE_INST_FLAGS:
            cxx_flags = cxx_flags.replace(f' {flag}', '')

    cxx_flags += ' ' + abseil_cflags.strip()
    cmake_mode = mode_config['cmake_build_type']
    abseil_cmake_args = [
        '-DCMAKE_BUILD_TYPE={}'.format(cmake_mode),
        '-DCMAKE_INSTALL_PREFIX={}'.format(build_dir + '/inst'), # just to avoid a warning from absl
        '-DCMAKE_C_COMPILER={}'.format(args.cc),
        '-DCMAKE_CXX_COMPILER={}'.format(args.cxx),
        '-DCMAKE_CXX_FLAGS_{}={}'.format(cmake_mode.upper(), cxx_flags),
        '-DCMAKE_EXPORT_COMPILE_COMMANDS=ON',
        '-DCMAKE_CXX_STANDARD=26',
        '-DABSL_PROPAGATE_CXX_STD=ON',
    ]

    if compiler_cache:
        abseil_cmake_args += [f'-DCMAKE_CXX_COMPILER_LAUNCHER={compiler_cache}',
                              f'-DCMAKE_C_COMPILER_LAUNCHER={compiler_cache}']

    cmake_args = abseil_cmake_args[:]
    abseil_build_dir = os.path.join(build_dir, mode, 'abseil')
    abseil_cmd = ['cmake', '-G', 'Ninja', real_relpath('abseil', abseil_build_dir)] + cmake_args

    if args.verbose:
        print(' \\\n  '.join(abseil_cmd))
    os.makedirs(abseil_build_dir, exist_ok=True)
    subprocess.check_call(abseil_cmd, shell=False, cwd=abseil_build_dir)

abseil_libs = ['absl/' + lib for lib in [
    'container/libabsl_hashtablez_sampler.a',
    'container/libabsl_raw_hash_set.a',
    'synchronization/libabsl_synchronization.a',
    'synchronization/libabsl_graphcycles_internal.a',
    'synchronization/libabsl_kernel_timeout_internal.a',
    'debugging/libabsl_stacktrace.a',
    'debugging/libabsl_symbolize.a',
    'debugging/libabsl_debugging_internal.a',
    'debugging/libabsl_demangle_internal.a',
    'debugging/libabsl_demangle_rust.a',
    'debugging/libabsl_decode_rust_punycode.a',
    'debugging/libabsl_utf8_for_code_point.a',
    'debugging/libabsl_borrowed_fixup_buffer.a',
    'time/libabsl_time.a',
    'time/libabsl_time_zone.a',
    'numeric/libabsl_int128.a',
    'hash/libabsl_hash.a',
    'hash/libabsl_city.a',
    'base/libabsl_malloc_internal.a',
    'base/libabsl_spinlock_wait.a',
    'base/libabsl_base.a',
    'base/libabsl_raw_logging_internal.a',
    'profiling/libabsl_exponential_biased.a',
    'strings/libabsl_strings.a',
    'strings/libabsl_strings_internal.a',
    'base/libabsl_throw_delegate.a']]


def query_seastar_flags(pc_file, use_shared_libs, link_static_cxx=False):
    if use_shared_libs:
        opt = '--shared'
    else:
        opt = '--static'
    cflags = pkg_config(pc_file, '--cflags', opt)
    libs = pkg_config(pc_file, '--libs', opt)
    if use_shared_libs:
        rpath = os.path.dirname(libs.split()[0])
        libs = f"-Wl,-rpath='{rpath}' {libs}"
    if link_static_cxx:
        libs = libs.replace('-lstdc++ ', '')
    testing_libs = pkg_config(pc_file.replace('seastar.pc', 'seastar-testing.pc'), '--libs', '--static')
    return {'seastar_cflags': cflags,
            'seastar_libs': libs,
            'seastar_testing_libs': testing_libs}

pkgs = ['libsystemd',
        'jsoncpp']
# Lua can be provided by lua53 package on Debian-like
# systems and by Lua on others.
pkgs.append('lua53' if have_pkg('lua53') else 'lua')
if args.skip_conan:
    # The system's versions of the libraries that conanfile.py requires,
    # whatever their version. conandata.yml names the system library of each
    # package, so this follows the list of packages without running Conan.
    pkgs += conan_scylla_libraries.values()


libs = ' '.join([maybe_static(args.staticyamlcpp, '-lyaml-cpp'), '-latomic', '-lz', '-lsnappy', '-lcrypto',
                 ' -lstdc++fs', ' -lcrypt', ' -lcryptopp', ' -lpthread', ' -lldap -llber',
                 # Must link with static version of libzstd, since
                 # experimental APIs that we use are only present there.
                 maybe_static(True, '-lzstd'),
                 maybe_static(True, '-llz4'),
                 maybe_static(args.staticboost, '-lboost_container'),
                 maybe_static(args.staticboost, '-lboost_date_time -lboost_regex -licuuc -licui18n'),
                ])

user_cflags += " " + pkg_config('p11-kit-1', '--cflags')

if not args.staticboost:
    user_cflags += ' -DBOOST_ALL_DYN_LINK'

for pkg in pkgs:
    user_cflags += ' ' + pkg_config(pkg, '--cflags')
    libs += ' ' + pkg_config(pkg, '--libs')

if isinstance(conan_dependencies, ConanPkgConfigDependencies):
    for mode, (pkg_config_dir, packages) in conan_dependencies.by_mode.items():
        modes[mode]['conan_cflags'] = ''
        modes[mode]['conan_libs'] = ''
        for pkg, seastar_dependency in packages.items():
            # Seastar's packages are compiled and linked through seastar.pc,
            # so only the rpath below is added for them.
            if not seastar_dependency:
                modes[mode]['conan_cflags'] += ' ' + pkg_config(pkg, '--cflags', pkg_config_path=pkg_config_dir)
                modes[mode]['conan_libs'] += ' ' + pkg_config(pkg, '--libs', pkg_config_path=pkg_config_dir)
            # Prefer Conan-provided shared libraries over system ones at
            # runtime, matching the rpath CMake derives from Conan's targets.
            # Seastar's packages need it too: seastar.pc names a shared
            # library by its path and so leaves no rpath to find it by.
            for libdir in shlex.split(pkg_config(pkg, '--libs-only-L', pkg_config_path=pkg_config_dir)):
                modes[mode]['conan_libs'] += f' -Wl,-rpath,{libdir.removeprefix("-L")}'

user_cflags += ' -fvisibility-inlines-hidden'
user_ldflags += ' -fvisibility-inlines-hidden'
if args.staticcxx:
    user_ldflags += " -static-libstdc++"

kmip_lib_ver = '1.9.2a';

def kmiplib():
    os_ids = get_os_ids()
    for id in os_ids:
        if id in { 'centos', 'fedora', 'rhel' }:
            return 'rhel84'
    print('Could not resolve libkmip.a for platform {}'.format(os_ids))
    sys.exit(1)

def target_cpu():
    cpu, _, _ = subprocess.check_output([cxx, '-dumpmachine']).decode('utf-8').partition('-')
    return cpu    

def kmip_arch():
    arch = target_cpu()
    if arch == 'x86_64':
        return '64'
    return arch 

kmipc_dir = f'kmipc/kmipc-2.1.0t-{kmiplib()}_{kmip_arch()}'
kmipc_lib = f'{kmipc_dir}/lib/libkmip.a'
if os.path.exists(kmipc_lib):
    libs += f' {kmipc_lib}'
    user_cflags += f' -I{kmipc_dir}/include -DHAVE_KMIP'

cpp_jwt_encryption_sources = [
    'ent/encryption/azure_host.cc',
    'ent/encryption/azure_key_provider.cc',
    'ent/encryption/encrypted_file_impl.cc',
    'ent/encryption/encryption.cc',
    'ent/encryption/encryption_config.cc',
    'ent/encryption/gcp_host.cc',
    'ent/encryption/gcp_key_provider.cc',
    'ent/encryption/key_cache.cc',
    'ent/encryption/kmip_host.cc',
    'ent/encryption/kmip_key_provider.cc',
    'ent/encryption/kms_host.cc',
    'ent/encryption/kms_key_provider.cc',
    'ent/encryption/local_file_provider.cc',
    'ent/encryption/replicated_key_provider.cc',
    'ent/encryption/symmetric_key.cc',
    'ent/encryption/system_key.cc',
    'ent/encryption/utils.cc',
]

def get_debuginfo_flags(mode_config):
    return [f"-g{mode_config.get('debuginfo-level', '')}", '-gz']


def has_debuginfo_flag(flags):
    return any(re.fullmatch(r'-g[1-3]?', flag) for flag in flags)


def get_extra_cxxflags(mode, mode_config, cxx, debuginfo):
    cxxflags = []

    optimization_level = mode_config['optimization-level']
    cxxflags.append(f'-O{optimization_level}')

    if mode == 'release':
        optimization_flags = [
            '--param inline-unit-growth=300', # gcc
            f'-mllvm -inline-threshold={get_clang_inline_threshold()}',  # clang
            # clang generates 16-byte loads that break store-to-load forwarding
            # gcc also has some trouble: https://gcc.gnu.org/bugzilla/show_bug.cgi?id=103554
            '-fno-slp-vectorize',
        ]
        optimization_flags = [o
                              for o in optimization_flags
                              if flag_supported(flag=o, compiler=cxx)]
        cxxflags += optimization_flags

    if flag_supported(flag='-Wstack-usage=4096', compiler=cxx):
        stack_usage_threshold = mode_config['stack-usage-threshold']
        cxxflags += [f'-Wstack-usage={stack_usage_threshold}',
                     '-Wno-error=stack-usage=']

    cxxflags.append(f'-DSCYLLA_BUILD_MODE={mode}')

    if debuginfo and mode_config['can_have_debug_info']:
        cxxflags += get_debuginfo_flags(mode_config)

    return cxxflags


def get_release_cxxflags(scylla_product,
                         scylla_version,
                         scylla_release):
    definitions = {'SCYLLA_PRODUCT': scylla_product,
                   'SCYLLA_VERSION': scylla_version,
                   'SCYLLA_RELEASE': scylla_release}
    return [f'-D{name}="\\"{value}\\""' for name, value in definitions.items()]


def pick_rustc_target(*candidates):
    output = subprocess.check_output(['rustc', '--print', 'target-list'], text=True)
    target_list = output.splitlines()
    for candidate in candidates:
        if candidate in target_list:
            return candidate
    raise RuntimeError("none of the specified target is supported by rustc")


def write_build_file(f,
                     arch,
                     ninja,
                     scylla_product,
                     scylla_version,
                     scylla_release,
                     compiler_cache,
                     args):
    warnings = get_warning_options(args.cxx)
    rustc_target = pick_rustc_target('wasm32-wasi', 'wasm32-wasip1')
    # If a compiler cache is available, compilations are run through it as a
    # launcher. Only compilations are wrapped, never links: a compiler cache
    # has nothing to cache for a link, and sccache drops the jobserver it was
    # handed, which serializes an LTO link. See
    # https://github.com/mozilla/sccache/issues/2855
    cxx_launcher = compiler_cache if compiler_cache else ''
    # For Rust, sccache is used via RUSTC_WRAPPER environment variable
    rustc_wrapper = f'RUSTC_WRAPPER={compiler_cache} ' if compiler_cache and 'sccache' in compiler_cache and args.sccache_rust else ''
    f.write(textwrap.dedent('''\
        configure_args = {configure_args}
        builddir = {outdir}
        cxx = {cxx}
        cxx_launcher = {cxx_launcher}
        clang_scan_deps = {clang_scan_deps}
        cxxflags = -std=gnu++26 {user_cflags} {warnings} {defines}
        ldflags = {linker_flags} {user_ldflags}
        ldflags_build = {linker_flags}
        libs = {libs}
        pool link_pool
            depth = {link_pool_depth}
        pool submodule_pool
            depth = 1
        rule gen
            command = echo -e $text > $out
            description = GEN $out
        rule swagger
            command = {seastar_path}/scripts/seastar-json2code.py --module-dependencies --create-cc -f $in -o $out
            description = SWAGGER $out
        rule serializer
            command = ./idl-compiler.py --ns ser -f $in -o $out
            description = IDL compiler $out
        rule ninja
            command = {ninja} -C $subdir $target
            restat = 1
            description = NINJA $out
        rule ragel
            # sed away a bug in ragel 7 that emits some extraneous _nfa* variables
            # (the $$ is collapsed to a single one by ninja)
            command = {ragel_exec} -G2 -o $out $in && sed -i -e '1h;2,$$H;$$!d;g' -re 's/static const char _nfa[^;]*;//g' $out
            description = RAGEL $out
        rule run
            command = $in > $out
            description = GEN $out
        rule copy
            command = cp --reflink=auto $in $out
            description = COPY $out
        rule strip
            command = scripts/strip.sh $in
        rule package
            command = scripts/create-relocatable-package.py --build-dir $builddir/$mode --debian-dir $builddir/debian/debian $out
        rule stripped_package
            command = scripts/create-relocatable-package.py --stripped --build-dir $builddir/$mode --debian-dir $builddir/debian/debian $out
        rule debuginfo_package
            command = dist/debuginfo/scripts/create-relocatable-package.py --build-dir $builddir/$mode $out
        rule rpmbuild
            command = reloc/build_rpm.sh --reloc-pkg $in --builddir $out
        rule debbuild
            command = reloc/build_deb.sh --reloc-pkg $in --builddir $out
        rule unified
            command = unified/build_unified.sh --build-dir $builddir/$mode --unified-pkg $out
        rule collect_pkgs
            command = rm -rf $out && mkdir -p $out && cp $pkgs $out/
            description = COLLECT $out
        rule rust_header
            command = cxxbridge --include rust/cxx.h --header $in > $out
            description = RUST_HEADER $out
        rule rust_source
            command = cxxbridge --include rust/cxx.h $in > $out
            description = RUST_SOURCE $out
        rule cxxbridge_header
            command = cxxbridge --header > $out
        rule c2wasm
            command = clang --target=wasm32 --no-standard-libraries -Wl,--export-all -Wl,--no-entry $in -o $out
            description = C2WASM $out
        rule rust2wasm
            command = {rustc_wrapper}cargo build --target={rustc_target} --example=$example --locked --manifest-path=test/resource/wasm/rust/Cargo.toml --target-dir=$builddir/wasm/ $
                && wasm-opt -Oz $builddir/wasm/{rustc_target}/debug/examples/$example.wasm -o $builddir/wasm/$example.wasm $
                && wasm-strip $builddir/wasm/$example.wasm
            description = RUST2WASM $out
        rule wasm2wat
            command = wasm2wat $in > $out
            description = WASM2WAT $out
        rule run_profile
          command = rm -r `dirname $out` && pgo/run_all $in `dirname $out` $type
        rule train
          command = rm -r `dirname $out` && pgo/train `realpath $in` `realpath -m $out` `realpath -m $builddir/pgo_datasets`
          pool = console
        rule merge_profdata
          command = llvm-profdata merge $in -output=$out
        ''').format(configure_args=configure_args,
                    outdir=outdir,
                    cxx=args.cxx,
                    cxx_launcher=cxx_launcher,
                    clang_scan_deps=find_clang_scan_deps(args.cxx),
                    user_cflags=user_cflags,
                    warnings=warnings,
                    defines=defines,
                    linker_flags=linker_flags,
                    user_ldflags=user_ldflags,
                    libs=libs,
                    rustc_target=rustc_target,
                    rustc_wrapper=rustc_wrapper,
                    link_pool_depth=link_pool_depth,
                    seastar_path=args.seastar_path,
                    ninja=ninja,
                    ragel_exec=args.ragel_exec))

    for binary in sorted(wasms):
        src = wasm_deps[binary]
        wasm = binary[:-4] + '.wasm'
        if src.endswith('.rs'):
            f.write(f'build $builddir/{wasm}: rust2wasm {src} | test/resource/wasm/rust/Cargo.lock test/resource/wasm/rust/build.rs\n')
            example_name = binary[binary.rindex('/')+1:-4]
            f.write(f'   example = {example_name}\n')
        else:
            f.write(f'build $builddir/{wasm}: c2wasm {src}\n')
        f.write(f'build $builddir/{binary}: wasm2wat $builddir/{wasm}\n')

    for mode in build_modes:
        modeval = modes[mode]
        modeval.setdefault('conan_cflags', '')
        modeval.setdefault('conan_libs', '')
        seastar_lib_ext = 'so' if modeval['build_seastar_shared_libs'] else 'a'
        seastar_dep = f'$builddir/{mode}/seastar/libseastar.{seastar_lib_ext}'
        seastar_testing_dep = f'$builddir/{mode}/seastar/libseastar_testing.{seastar_lib_ext}'
        seastar_perf_testing_dep = f'$builddir/{mode}/seastar/libseastar_perf_testing.{seastar_lib_ext}'
        abseil_dep = ' '.join(f'$builddir/{mode}/abseil/{lib}' for lib in abseil_libs)
        fmt_dep = fmt_lib(mode, modeval)
        fmt_libs = fmt_link_flags(outdir, mode, modeval)
        f.write(textwrap.dedent('''\
            cxx_ld_flags_{mode} = {cxx_ld_flags}
            ld_flags_{mode} = $cxx_ld_flags_{mode} {lib_ldflags}
            cxxflags_{mode} = {lib_cflags} {conan_cflags} {cxxflags} -iquote. -iquote $builddir/{mode}/gen
            libs_{mode} = {fmt_libs}
            conan_libs_{mode} = {conan_libs}
            seastar_libs_{mode} = {seastar_libs}
            seastar_testing_libs_{mode} = {seastar_testing_libs}
            rule cxx.{mode}
              command = $cxx_launcher $cxx -MD -MT $out -MF $out.d {seastar_cflags} $cxxflags_{mode} $cxxflags $obj_cxxflags $module_flags_{mode} $local_module_flags -c -o $out $in
              description = CXX $out
              depfile = $out.d
            rule cxx_build_module.{mode}
              command = $cxx_launcher $cxx -MD -MT $out -MF $out.d $cxxflags_{mode} $cxxflags $obj_cxxflags $module_flags -x c++-module -fmodule-output=$pcm -c -o $out $in
              description = CXX-MODULE $out
              depfile = $out.d
            # Scylla's own modules (*.cppm, found by find_local_modules()) are
            # compiled like any other Scylla source, plus the flags for the
            # local modules they import ($local_module_flags, an @file written
            # by module_collate).
            #
            # The BMI is replaced only when its content changes, and the edge
            # is restat, so that importers of an unchanged BMI are not rebuilt.
            # A module's own BMI changes on nearly any edit of its interface
            # (clang records source locations and input file sizes), but the
            # BMI of a module that imports it usually does not: reduced BMIs
            # record no non-inline function bodies, so the edit stops one
            # module down.
            rule cxx_local_module.{mode}
              command = $cxx_launcher $cxx -MD -MT $out -MF $out.d {seastar_cflags} $cxxflags_{mode} $cxxflags $obj_cxxflags $module_flags_{mode} $local_module_flags -x c++-module -fmodule-output=$pcm.tmp -c -o $out $in && {{ cmp -s $pcm.tmp $pcm && rm $pcm.tmp || mv $pcm.tmp $pcm; }}
              description = CXX-MODULE $out
              depfile = $out.d
              restat = 1
            # Scan a translation unit for the modules it provides and imports
            # (P1689). $scan_flags and $scan_in reproduce the compile command
            # of the edge being scanned. The output is replaced only when it
            # changes, so that nothing downstream reruns needlessly.
            rule scan.{mode}
              command = $clang_scan_deps -format=p1689 -- $cxx {seastar_cflags} $cxxflags_{mode} $cxxflags $obj_cxxflags $scan_flags -c $scan_in -o $scan_obj -MD -MT $out -MF $out.d > $out.tmp && {{ cmp -s $out.tmp $out && rm -f $out.tmp || mv $out.tmp $out; }}
              description = SCAN $scan_in
              depfile = $out.d
              deps = gcc
              restat = 1
            # Turn a scan into the dyndep file and the -fmodule-file= response
            # file of one compile; see scripts/module-collate.py.
            rule module_collate.{mode}
              command = scripts/module-collate.py --map $local_module_map --object $scan_obj --dyndep $dyndep_out --modmap $modmap_out {collate_flags}$in
              description = COLLATE $scan_obj
              restat = 1
            rule link.{mode}
              command = $cxx  $ld_flags_{mode} $ldflags -o $out $in $libs $libs_{mode}
              description = LINK $out
              pool = link_pool
            rule link_stripped.{mode}
              command = $cxx  $ld_flags_{mode} -s $ldflags -o $out $in $libs $libs_{mode}
              description = LINK (stripped) $out
              pool = link_pool
            rule link_build.{mode}
              command = $cxx  $ld_flags_{mode} $ldflags_build -o $out $in $libs $libs_{mode}
              description = LINK (build) $out
              pool = link_pool
            rule ar.{mode}
              command = rm -f $out; ar cr $out $in; ranlib $out
              description = AR $out
            rule antlr3.{mode}
                # We replace many local `ExceptionBaseType* ex` variables with a single function-scope one.
                # Because we add such a variable to every function, and because `ExceptionBaseType` is not a global
                # name, we also add a global typedef to avoid compilation errors.
                command = sed -e '/^#if 0/,/^#endif/d' $in > $builddir/{mode}/gen/$in $
                     && {antlr3_exec} $builddir/{mode}/gen/$in $
                     && sed -i -e '/^.*On :.*$$/d' $builddir/{mode}/gen/${{stem}}Lexer.hpp $
                     && sed -i -e '/^.*On :.*$$/d' $builddir/{mode}/gen/${{stem}}Lexer.cpp $
                     && sed -i -e '/^.*On :.*$$/d' $builddir/{mode}/gen/${{stem}}Parser.hpp $
                     && sed -i -e 's/^\\( *\\)\\(ImplTraits::CommonTokenType\\* [a-zA-Z0-9_]* = NULL;\\)$$/\\1const \\2/' $
                        -e '/^.*On :.*$$/d' $
                        -e '1i using ExceptionBaseType = int;' $
                        -e 's/^{{/{{ ExceptionBaseType\\* ex = nullptr;/; $
                            s/ExceptionBaseType\\* ex = new/ex = new/; $
                            s/exceptions::syntax_exception e/exceptions::syntax_exception\\& e/' $
                        $builddir/{mode}/gen/${{stem}}Parser.cpp
                description = ANTLR3 $in
            rule checkhh.{mode}
              command = $cxx_launcher $cxx -MD -MT $out -MF $out.d {seastar_cflags} $cxxflags $cxxflags_{mode} $obj_cxxflags $module_flags_{mode} $local_module_flags -include $in -c -o $out $builddir/{mode}/gen/empty.cc
              description = CHECKHH $in
              depfile = $out.d
            rule test.{mode}
              command = ./test.py --mode={mode} --repeat={test_repeat} --timeout={test_timeout}
              pool = console
              description = TEST {mode}
            # This rule is unused for PGO stages. They use the rust lib from the parent mode.
            rule rust_lib.{mode}
              command = CARGO_BUILD_DEP_INFO_BASEDIR='.' CARGO_NET_RETRY=10 {rustc_wrapper}cargo build --locked --manifest-path=rust/Cargo.toml --target-dir=$builddir/{mode} --profile=rust-{mode} $
                        && touch $out
              description = RUST_LIB $out
            ''').format(mode=mode, antlr3_exec=args.antlr3_exec, fmt_libs=fmt_libs, test_repeat=args.test_repeat, test_timeout=args.test_timeout, rustc_wrapper=rustc_wrapper,
                collate_flags='--all-dependencies ' if args.local_module_all_dependencies else '', **modeval))
        f.write(
            'build {mode}-build: phony {artifacts} {wasms}\n'.format(
                mode=mode,
                artifacts=str.join(' ', ['$builddir/' + mode + '/' + x for x in sorted(build_artifacts - wasms)]),
                wasms = str.join(' ', ['$builddir/' + x for x in sorted(build_artifacts & wasms)]),
            )
        )
        if profile_recipe := modes[mode].get('profile_recipe'):
            f.write(profile_recipe)
        include_cxx_target = f'{mode}-build' if not args.dist_only else ''
        include_dist_target = f'dist-{mode}' if args.enable_dist is None or args.enable_dist else ''
        f.write(f'build {mode}: phony {include_cxx_target} {include_dist_target}\n')

        # C++20 modules: build the std module BMI and object file in a
        # single step using -fmodule-output.  The primary output is the
        # .o (which sccache understands), and the .pcm is emitted as a
        # side-effect, avoiding sccache's inability to cache --precompile
        # output.
        std_module_src = find_std_module_source(args.cxx)
        std_pcm = f'$builddir/{mode}/modules/std.pcm'
        std_obj = f'$builddir/{mode}/modules/std.o'
        f.write(f'build {std_obj} | {std_pcm}: cxx_build_module.{mode} {std_module_src}\n')
        f.write(f'  pcm = {std_pcm}\n')
        f.write(f'  module_flags =\n')
        f.write(f'  obj_cxxflags = -Wno-reserved-module-identifier\n')

        # std.compat module — re-exports the C library names into the global
        # namespace (::uint8_t, ::memcpy, ...).  Consumers `import std.compat;`
        # so that code relying on unqualified C names (previously supplied by
        # textual <cstdint>/<cstring> includes) keeps compiling.  It lives
        # beside std.cc as std.compat.cc and imports the std module.
        std_compat_src = os.path.join(os.path.dirname(std_module_src), 'std.compat.cc')
        std_compat_pcm = f'$builddir/{mode}/modules/std.compat.pcm'
        std_compat_obj = f'$builddir/{mode}/modules/std.compat.o'
        f.write(f'build {std_compat_obj} | {std_compat_pcm}: cxx_build_module.{mode} {std_compat_src} | {std_pcm}\n')
        f.write(f'  pcm = {std_compat_pcm}\n')
        f.write(f'  module_flags = -fmodule-file=std={std_pcm}\n')
        f.write(f'  obj_cxxflags = -Wno-reserved-module-identifier\n')

        # abseil module — uses textual standard library includes in GMF.
        abseil_module_src = 'modules/abseil.cppm'
        abseil_pcm = f'$builddir/{mode}/modules/abseil.pcm'
        abseil_obj = f'$builddir/{mode}/modules/abseil.o'
        f.write(f'build {abseil_obj} | {abseil_pcm}: cxx_build_module.{mode} {abseil_module_src}\n')
        f.write(f'  pcm = {abseil_pcm}\n')
        f.write(f'  module_flags =\n')

        # Wrapper modules for third-party libraries whose headers include the
        # standard library textually; like abseil, they keep those includes
        # in their global module fragment. modules/<name>.cppm exports <name>.
        wrapper_modules = ['rapidjson', 'jsoncpp', 'yaml_cpp', 'jwt_cpp', 'cryptopp', 'xxhash']
        wrapper_module_pcms = {name: f'$builddir/{mode}/modules/{name}.pcm' for name in wrapper_modules}
        wrapper_module_objs = [f'$builddir/{mode}/modules/{name}.o' for name in wrapper_modules]
        for name, obj in zip(wrapper_modules, wrapper_module_objs):
            pcm = wrapper_module_pcms[name]
            f.write(f'build {obj} | {pcm}: cxx_build_module.{mode} modules/{name}.cppm\n')
            f.write(f'  pcm = {pcm}\n')
            f.write(f'  module_flags =\n')
        wrapper_module_flags = ' '.join(f'-fmodule-file={name}={pcm}' for name, pcm in wrapper_module_pcms.items())

        # fmt module — built by fmt's own CMake (FMT_MODULE=ON in
        # configure_fmt()); we just consume the BMI and object it emits.
        fmt_pcm = f'$builddir/{mode}/fmt/CMakeFiles/fmt-module.dir/fmt.pcm'
        fmt_obj = f'$builddir/{mode}/fmt/CMakeFiles/fmt-module.dir/src/fmt.cc.o'

        # boost module — partitioned module wrapping Boost libraries
        # (excluding Boost.Test, which is macro-based and stays textual).
        # Each partition compiles to a .o + .pcm; the primary interface
        # re-exports all partitions.
        boost_partitions = [
            'algorithm', 'container', 'intrusive', 'range',
            'multiprecision', 'regex', 'icl', 'program_options',
            'outcome', 'signals2', 'misc',
        ]

        boost_partition_pcms = []
        boost_partition_objs = []

        for part in boost_partitions:
            part_src = f'modules/boost-{part}.cppm'
            part_pcm = f'$builddir/{mode}/modules/boost-{part}.pcm'
            part_obj = f'$builddir/{mode}/modules/boost-{part}.o'
            boost_partition_pcms.append(part_pcm)
            boost_partition_objs.append(part_obj)
            f.write(f'build {part_obj} | {part_pcm}: cxx_build_module.{mode} {part_src}\n')
            f.write(f'  pcm = {part_pcm}\n')
            f.write(f'  module_flags =\n')

        # Primary module interface — depends on all partition PCMs
        boost_module_src = 'modules/boost.cppm'
        boost_pcm = f'$builddir/{mode}/modules/boost.pcm'
        boost_obj = f'$builddir/{mode}/modules/boost.o'
        all_partition_pcm_deps = ' '.join(boost_partition_pcms)
        partition_module_flags = ' '.join(
            f'-fmodule-file=boost:{part}={pcm}'
            for part, pcm in zip(boost_partitions, boost_partition_pcms)
        )
        f.write(f'build {boost_obj} | {boost_pcm}: cxx_build_module.{mode} {boost_module_src} | {all_partition_pcm_deps}\n')
        f.write(f'  pcm = {boost_pcm}\n')
        f.write(f'  module_flags = {partition_module_flags}\n')

        boost_all_objs = boost_partition_objs + [boost_obj]

        # Consumer TU module flags — all library module PCMs, including std.
        # Library modules keep textual #includes in their GMFs and are built
        # with their own (empty) module_flags. Every compile depends on the
        # BMIs, even one that imports nothing: sccache hashes each
        # -fmodule-file= input.
        seastar_pcm = f'$builddir/{mode}/seastar/CMakeFiles/seastar.dir/seastar.pcm'
        boost_consumer_flags = f'-fmodule-file=boost={boost_pcm} ' + ' '.join(
            f'-fmodule-file=boost:{part}={pcm}'
            for part, pcm in zip(boost_partitions, boost_partition_pcms)
        )
        module_flags = f'-fmodule-file=std={std_pcm} -fmodule-file=std.compat={std_compat_pcm} -fmodule-file=seastar={seastar_pcm} -fmodule-file=abseil={abseil_pcm} {wrapper_module_flags} -fmodule-file=fmt={fmt_pcm} {boost_consumer_flags}'
        f.write(f'module_flags_{mode} = {module_flags}\n')

        all_module_pcms = f'{std_pcm} {std_compat_pcm} {abseil_pcm} {" ".join(wrapper_module_pcms.values())} {fmt_pcm} {boost_pcm} {all_partition_pcm_deps}'
        seastar_dep = f'$builddir/{mode}/seastar/libseastar.{seastar_lib_ext}'

        # Scylla's own C++20 modules. Each module interface unit (*.cppm)
        # compiles to an object, archived and linked into every binary, and
        # a BMI. Which modules a translation unit imports
        # is not known here: every compile is scanned with clang-scan-deps,
        # and scripts/module-collate.py turns the scan into a ninja dyndep
        # file (ordering the compile after the BMIs it needs) and an @file
        # with their -fmodule-file= flags. The map it works from, from module
        # name to BMI and to the scan of the module's interface, is written
        # here.
        library_module_names = {'std', 'std.compat', 'seastar', 'abseil', 'fmt', 'boost', *wrapper_modules}
        local_modules = {}
        for name, src in local_module_sources:
            if name.split(':')[0] in library_module_names:
                raise Exception(f'{src}: module {name} has the name of a library module')
            obj = f'$builddir/{mode}/{src}.o'
            local_modules[name] = {
                'src': src,
                'obj': obj,
                'pcm': f'$builddir/{mode}/modules/local/{name.replace(":", "-")}.pcm',
                'ddi': f'{obj}.ddi',
            }
        local_module_map = f'{outdir}/{mode}/modules/local-modules.json'
        os.makedirs(os.path.dirname(local_module_map), exist_ok=True)
        expand_builddir = lambda path: path.replace('$builddir', outdir)
        local_module_map_contents = json.dumps({name: {'pcm': expand_builddir(m['pcm']), 'ddi': expand_builddir(m['ddi'])}
                                                for name, m in local_modules.items()}, indent=2, sort_keys=True) + '\n'
        if not os.path.exists(local_module_map) or open(local_module_map).read() != local_module_map_contents:
            with open(local_module_map, 'w') as map_file:
                map_file.write(local_module_map_contents)
        local_module_ddis = ' '.join(m['ddi'] for m in local_modules.values())
        # The objects go into an archive, so that a binary links only those
        # it needs: importing a module references its initializer, which
        # pulls in its object, and with it whatever that object references.
        # (Linking them all into every binary would, for example, pull
        # libxxhash into the C++-only patchelf through a vtable.)
        # The objects of the modules' implementation units go there too:
        # a module's object can reference what its implementation unit
        # defines, and a binary that imports the module need not list the
        # implementation unit's source. A binary that does list it links
        # it directly, and the archive's copy is then never extracted.
        local_module_objs = [m['obj'] for m in local_modules.values()]
        local_module_objs += [f'$builddir/{mode}/{src.removesuffix(".cc")}.o' for _, src in local_module_implementation_sources]
        local_modules_lib = f'$builddir/{mode}/libscylla-local-modules.a'
        if local_module_objs:
            f.write(f'build {local_modules_lib}: ar.{mode} {" ".join(local_module_objs)}\n')

        def write_scanned_compile(obj, rule, inputs, implicit='', order_only='', scan_in=None, scan_flags='', edge_vars={}, implicit_outputs=''):
            """Write a compile edge, with the edges that scan it for module imports and collate the scan."""
            ddi, dyndep, modmap = f'{obj}.ddi', f'{obj}.dd', f'{obj}.modmap'
            edge_var_lines = ''.join(f'  {var} = {value}\n' for var, value in edge_vars.items())
            f.write(f'build {ddi}: scan.{mode} {inputs} || {implicit} {order_only}\n')
            f.write(f'  scan_in = {scan_in or inputs}\n')
            f.write(f'  scan_flags = {scan_flags}\n')
            f.write(f'  scan_obj = {obj}\n')
            f.write(edge_var_lines)
            f.write(f'build {dyndep} {modmap}: module_collate.{mode} {ddi} | {local_module_ddis} {local_module_map} scripts/module-collate.py\n')
            f.write(f'  scan_obj = {obj}\n')
            f.write(f'  dyndep_out = {dyndep}\n')
            f.write(f'  modmap_out = {modmap}\n')
            f.write(f'  local_module_map = {local_module_map}\n')
            outputs = f'{obj} | {implicit_outputs}' if implicit_outputs else obj
            f.write(f'build {outputs}: {rule} {inputs} | {implicit} {modmap} || {order_only} {dyndep}\n')
            f.write(f'  dyndep = {dyndep}\n')
            f.write(f'  local_module_flags = @{modmap}\n')
            f.write(edge_var_lines)

        compiles = {}
        swaggers = set()
        serializers = {}
        ragels = {}
        antlr3_grammars = set()
        rust_headers = {}

        # We want LTO, but with the regular LTO, clang generates special LLVM IR files instead of
        # regular ELF objects after the compile phase, and these special LLVM bitcode can only be
        # used for LTO builds. The cost of compiling all tests with LTO is prohibitively high, so
        # we can't use these IR files for tests -- we need to compile regular ELF objects as well.
        # Therefore, we build FatLTO objects, which contain LTO compatible IR and the regular
        # object code. And we enable LTO when linking the main Scylla executable, while disable
        # it when linking anything else.

        for binary in sorted(build_artifacts):
            if modeval['is_profile'] and binary != "scylla":
                # Just to avoid clutter in build.ninja
                continue
            profile_dep = modes[mode].get('profile_target', "")

            if binary in other or binary in wasms:
                continue
            srcs = deps[binary]
            # 'scylla'
            objs = ['$builddir/' + mode + '/' + src.replace('.cc', '.o')
                    for src in srcs
                    if src.endswith('.cc')]
            has_rust = False
            for dep in deps[binary]:
                if isinstance(dep, Antlr3Grammar):
                    objs += dep.objects(f'$builddir/{mode}/gen')
                if isinstance(dep, Json2Code):
                    objs += dep.objects(f'$builddir/{mode}/gen')
                if dep.endswith('.rs'):
                    has_rust = True
                    idx = dep.rindex('/src/')
                    obj = dep[:idx].replace('rust/','') + '.o'
                    objs.append(f'$builddir/{mode}/gen/rust/{obj}')
            if has_rust:
                parent_mode = modes[mode].get('parent_mode', mode)
                objs.append(f'$builddir/{parent_mode}/rust-{parent_mode}/librust_combined.a')
            objs.append(std_obj)
            objs.append(std_compat_obj)
            objs.append(abseil_obj)
            objs.extend(wrapper_module_objs)
            objs.append(fmt_obj)
            objs.extend(boost_all_objs)
            if local_module_objs:
                objs.append(local_modules_lib)
            if binary in cpp_apps:
                # binary only needs the C++ standard library, no additional
                # libraries.
                # These only need the C++ standard library, but the link
                # command still picks up $libs_<mode>, which links fmt.
                f.write('build $builddir/{}/{}: {}.{} {} | {}\n'.format(mode, binary, regular_link_rule, mode, str.join(' ', objs), fmt_dep))
                # In debug/sanitize modes, we compile with fsanitizers,
                # so must use the same options during the link:
                if '-DSANITIZE' in modes[mode]['cxxflags']:
                    f.write('   libs = -fsanitize=address -fsanitize=undefined -lubsan\n')
                else:
                    f.write('   libs =\n')
                f.write(f'build $builddir/{mode}/{binary}.stripped: strip $builddir/{mode}/{binary}\n')
                f.write(f'build $builddir/{mode}/{binary}.debug: phony $builddir/{mode}/{binary}.stripped\n')
                for src in srcs:
                    obj = '$builddir/' + mode + '/' + src.replace('.cc', '.o')
                    compiles[obj] = src
                continue

            do_lto = modes[mode]['has_lto'] and binary in lto_binaries
            seastar_testing_libs = f'$seastar_testing_libs_{mode}'

            local_libs = f'$seastar_libs_{mode} $libs $conan_libs_{mode}'
            objs.extend([f'$builddir/{mode}/abseil/{lib}' for lib in abseil_libs])

            if do_lto:
                local_libs += ' -flto=thin -ffat-lto-objects'
                local_libs += ' -Wl,-mllvm,-vectorize-slp=false'
            else:
                local_libs += ' -fno-lto'
            if binary in tests:
                if binary in pure_boost_tests:
                    local_libs += ' ' + maybe_static(args.staticboost, '-lboost_unit_test_framework')
                if binary not in tests_not_using_seastar_test_framework:
                    local_libs += f' {seastar_testing_libs}'
                else:
                    local_libs += ' ' + '-lgnutls' + ' ' + '-lboost_unit_test_framework'
                # Our code's debugging information is huge, and multiplied
                # by many tests yields ridiculous amounts of disk space.
                # So we strip the tests by default; The user can very
                # quickly re-link the test unstripped by adding a "_g"
                # to the test name, e.g., "ninja build/release/testname_g"
                link_rule = perf_tests_link_rule if binary.startswith('test/perf/') else tests_link_rule
                # perf tests link Seastar's libseastar_perf_testing (the PERF_TEST
                # framework + linux_perf_event + random) instead of recompiling
                # those Seastar sources.
                perf_local_libs = local_libs
                perf_extra_dep = ''
                if 'test/perf/perf.cc' in srcs or binary.startswith('test/perf/'):
                    perf_local_libs += f' {seastar_perf_testing_dep}'
                    perf_extra_dep = f' {seastar_perf_testing_dep}'
                f.write('build $builddir/{}/{}: {}.{} {} | {} {} {}{}\n'.format(mode, binary, link_rule, mode, str.join(' ', objs), seastar_dep, seastar_testing_dep, abseil_dep, perf_extra_dep))
                f.write('   libs = {}\n'.format(perf_local_libs))
                f.write('build $builddir/{}/{}_g: {}.{} {} | {} {} {}{}\n'.format(mode, binary, regular_link_rule, mode, str.join(' ', objs), seastar_dep, seastar_testing_dep, abseil_dep, perf_extra_dep))
                f.write('   libs = {}\n'.format(perf_local_libs))
            else:
                if binary == 'scylla':
                    local_libs += f' {seastar_testing_libs}'
                f.write('build $builddir/{}/{}: {}.{} {} | {} {} {} {}\n'.format(mode, binary, regular_link_rule, mode, str.join(' ', objs), seastar_dep, seastar_testing_dep, abseil_dep, fmt_dep))
                f.write('   libs = {}\n'.format(local_libs))
                f.write(f'build $builddir/{mode}/{binary}.stripped: strip $builddir/{mode}/{binary}\n')
                f.write(f'build $builddir/{mode}/{binary}.debug: phony $builddir/{mode}/{binary}.stripped\n')
            for src in srcs:
                if src.endswith('.cc'):
                    obj = '$builddir/' + mode + '/' + src.replace('.cc', '.o')
                    compiles[obj] = src
                elif src.endswith('.idl.hh'):
                    hh = '$builddir/' + mode + '/gen/' + src.replace('.idl.hh', '.dist.hh')
                    serializers[hh] = src
                elif src.endswith('.json'):
                    swaggers.add(src)
                elif src.endswith('.rl'):
                    hh = '$builddir/' + mode + '/gen/' + src.replace('.rl', '.hh')
                    ragels[hh] = src
                elif src.endswith('.g'):
                    antlr3_grammars.add(src)
                elif src.endswith('.rs'):
                    idx = src.rindex('/src/')
                    hh = '$builddir/' + mode + '/gen/' + src[:idx] + '.hh'
                    rust_headers[hh] = src
                else:
                    raise Exception('No rule for ' + src)
        f.write(
            'build {mode}-objects: phony {objs}\n'.format(
                mode=mode,
                objs=' '.join(compiles)
            )
        )

        headers = find_headers('.', excluded_dirs=['idl', 'build', 'seastar', '.git', '.claude'])
        f.write(
            'build {mode}-headers: phony {header_objs}\n'.format(
                mode=mode,
                header_objs=' '.join(["$builddir/{mode}/{hh}.o".format(mode=mode, hh=hh) for hh in headers])
            )
        )

        f.write(
            'build {mode}-test: test.{mode} {test_executables} $builddir/{mode}/scylla {wasms}\n'.format(
                mode=mode,
                test_executables=' '.join(['$builddir/{}/{}'.format(mode, binary) for binary in sorted(tests)]),
                wasms=' '.join([f'$builddir/{binary}' for binary in sorted(wasms)]),
            )
        )
        f.write(
            'build {mode}-check: phony {mode}-headers {mode}-test\n'.format(
                mode=mode,
            )
        )
        compiler_training_artifacts=[]
        if mode == 'dev':
            compiler_training_artifacts.append(f'$builddir/{mode}/scylla')
        elif mode == 'release' or mode == 'debug':
            compiler_training_artifacts.append(f'$builddir/{mode}/service/storage_proxy.o')
        f.write(
            'build {mode}-compiler-training: phony {artifacts}\n'.format(
                mode=mode,
                artifacts=str.join(' ', compiler_training_artifacts)
            )
        )

        gen_dir = '$builddir/{}/gen'.format(mode)
        gen_headers = []
        for g in antlr3_grammars:
            gen_headers += g.headers('$builddir/{}/gen'.format(mode))
        for g in swaggers:
            gen_headers += g.headers('$builddir/{}/gen'.format(mode))
        gen_headers += list(serializers.keys())
        gen_headers += list(ragels.keys())
        gen_headers += list(rust_headers.keys())
        gen_headers.append('$builddir/{}/gen/rust/cxx.h'.format(mode))
        gen_headers_dep = ' '.join(gen_headers)

        for hh in rust_headers:
            src = rust_headers[hh]
            f.write('build {}: rust_header {}\n'.format(hh, src))
            cc = hh.replace('.hh', '.cc')
            f.write('build {}: rust_source {}\n'.format(cc, src))
            obj = cc.replace('.cc', '.o')
            compiles[obj] = cc
        for obj in compiles:
            src = compiles[obj]
            abseil_dep = ' '.join(f'$builddir/{mode}/abseil/{lib}' for lib in abseil_libs)
            edge_vars = {}
            if src in modeval['per_src_extra_cxxflags']:
                edge_vars['cxxflags'] = '{seastar_cflags} $cxxflags $cxxflags_{mode} {extra_cxxflags}'.format(mode=mode, extra_cxxflags=modeval["per_src_extra_cxxflags"][src], **modeval)
            write_scanned_compile(obj, f'cxx.{mode}', src, implicit=f'{profile_dep} {seastar_dep} {abseil_dep} {gen_headers_dep} {all_module_pcms}', edge_vars=edge_vars)
        for name, m in local_modules.items():
            write_scanned_compile(m['obj'], f'cxx_local_module.{mode}', m['src'],
                                  implicit=f'{profile_dep} {seastar_dep} {all_module_pcms}', order_only=gen_headers_dep,
                                  scan_flags='-x c++-module', edge_vars={'pcm': m['pcm']}, implicit_outputs=m['pcm'])
        for swagger in swaggers:
            hh = swagger.headers(gen_dir)[0]
            cc = swagger.sources(gen_dir)[0]
            obj = swagger.objects(gen_dir)[0]
            src = swagger.source
            f.write('build {} | {} : swagger {} | {}/scripts/seastar-json2code.py\n'.format(hh, cc, src, args.seastar_path))
            write_scanned_compile(obj, f'cxx.{mode}', cc, implicit=f'{profile_dep} {seastar_dep} {all_module_pcms}')
        for hh in serializers:
            src = serializers[hh]
            f.write('build {}: serializer {} | idl-compiler.py\n'.format(hh, src))
        for hh in ragels:
            src = ragels[hh]
            f.write('build {}: ragel {}\n'.format(hh, src))
        f.write('build {}: cxxbridge_header\n'.format('$builddir/{}/gen/rust/cxx.h'.format(mode)))
        if 'parent_mode' not in modes[mode]:
            librust = '$builddir/{}/rust-{}/librust_combined'.format(mode, mode)
            f.write('build {}.a: rust_lib.{} rust/Cargo.lock\n  depfile={}.d\n'.format(librust, mode, librust))
        for grammar in antlr3_grammars:
            outs = ' '.join(grammar.generated('$builddir/{}/gen'.format(mode)))
            f.write('build {}: antlr3.{} {}\n  stem = {}\n'.format(outs, mode, grammar.source,
                                                                   grammar.source.rsplit('.', 1)[0]))
            for cc in grammar.sources('$builddir/{}/gen'.format(mode)):
                obj = cc.replace('.cpp', '.o')
                # The generated code has unused variables and functions
                flags = '-Wno-parentheses-equality -Wno-unused-variable -Wno-unused-function'
                if cc.endswith('Parser.cpp'):
                    # Unoptimized parsers end up using huge amounts of stack space and overflowing their stack
                    flags += ' -O1' if modes[mode]['optimization-level'] in ['0', 'g', 's'] else ''

                    if '-DSANITIZE' in modeval['cxxflags'] and has_sanitize_address_use_after_scope:
                        flags += ' -fno-sanitize-address-use-after-scope'
                write_scanned_compile(obj, f'cxx.{mode}', cc, implicit=f'{profile_dep} {seastar_dep} {all_module_pcms}', order_only=" ".join(serializers),
                                      edge_vars={'obj_cxxflags': flags})
        f.write(f'build $builddir/{mode}/gen/empty.cc: gen\n')
        for hh in headers:
            write_scanned_compile(f'$builddir/{mode}/{hh}.o', f'checkhh.{mode}', hh, implicit=f'$builddir/{mode}/gen/empty.cc {profile_dep} {seastar_dep}',
                                  order_only=f'{gen_headers_dep} {all_module_pcms}', scan_in=f'$builddir/{mode}/gen/empty.cc', scan_flags=f'-include {hh}')

        seastar_testing_dep = f'$builddir/{mode}/seastar/libseastar_testing.{seastar_lib_ext}'
        f.write(f'build {seastar_dep} {seastar_pcm}: ninja $builddir/{mode}/seastar/build.ninja | always {fmt_lib(mode, modeval)} {profile_dep}\n')
        f.write('  pool = submodule_pool\n')
        f.write(f'  subdir = $builddir/{mode}/seastar\n')
        f.write('  target = seastar\n')
        f.write(f'build {seastar_testing_dep}: ninja $builddir/{mode}/seastar/build.ninja | always {fmt_lib(mode, modeval)} {profile_dep}\n')
        f.write('  pool = submodule_pool\n')
        f.write(f'  subdir = $builddir/{mode}/seastar\n')
        f.write('  target = seastar_testing\n')
        f.write(f'  profile_dep = {profile_dep}\n')

        f.write(f'build {fmt_lib(mode, modeval)}: ninja $builddir/{mode}/fmt/build.ninja | always {profile_dep}\n')
        f.write(f'  pool = submodule_pool\n')
        f.write(f'  subdir = $builddir/{mode}/fmt\n')
        f.write(f'  target = fmt\n')
        f.write(f'  profile_dep = {profile_dep}\n')

        # fmt's C++20 module (FMT_MODULE=ON in configure_fmt()). The BMI and
        # object come out of the same fmt sub-build as libfmt, but from the
        # fmt-module target, which nothing else pulls in.
        f.write(f'build {fmt_pcm} {fmt_obj}: ninja $builddir/{mode}/fmt/build.ninja | always {profile_dep}\n')
        f.write(f'  pool = submodule_pool\n')
        f.write(f'  subdir = $builddir/{mode}/fmt\n')
        f.write(f'  target = fmt-module\n')
        f.write(f'  profile_dep = {profile_dep}\n')

        f.write(f'build {seastar_perf_testing_dep}: ninja $builddir/{mode}/seastar/build.ninja | always {fmt_lib(mode, modeval)} {profile_dep}\n')
        f.write('  pool = submodule_pool\n')
        f.write(f'  subdir = $builddir/{mode}/seastar\n')
        f.write('  target = seastar_perf_testing\n')
        f.write(f'  profile_dep = {profile_dep}\n')

        for lib in abseil_libs:
            f.write(f'build $builddir/{mode}/abseil/{lib}: ninja $builddir/{mode}/abseil/build.ninja | always {profile_dep}\n')
            f.write(f'  pool = submodule_pool\n')
            f.write(f'  subdir = $builddir/{mode}/abseil\n')
            f.write(f'  target = {lib}\n')
            f.write(f'  profile_dep = {profile_dep}\n')

        f.write(f'build $builddir/{mode}/seastar/apps/iotune/iotune: ninja $builddir/{mode}/seastar/build.ninja | $builddir/{mode}/seastar/libseastar.{seastar_lib_ext}\n')
        f.write('  pool = submodule_pool\n')
        f.write(f'  subdir = $builddir/{mode}/seastar\n')
        f.write('  target = iotune\n')
        f.write(f'  profile_dep = {profile_dep}\n')
        f.write(textwrap.dedent(f'''\
            build $builddir/{mode}/iotune: copy $builddir/{mode}/seastar/apps/iotune/iotune
            build $builddir/{mode}/iotune.stripped: strip $builddir/{mode}/iotune
            build $builddir/{mode}/iotune.debug: phony $builddir/{mode}/iotune.stripped
            '''))
        if args.dist_only:
            include_scylla_and_iotune = ''
            include_scylla_and_iotune_stripped = ''
            include_scylla_and_iotune_debug = ''
        else:
            include_scylla_and_iotune = f'$builddir/{mode}/scylla $builddir/{mode}/iotune $builddir/{mode}/patchelf'
            include_scylla_and_iotune_stripped = f'$builddir/{mode}/scylla.stripped $builddir/{mode}/iotune.stripped $builddir/{mode}/patchelf.stripped'
            include_scylla_and_iotune_debug = f'$builddir/{mode}/scylla.debug $builddir/{mode}/iotune.debug'
        f.write(f'build $builddir/{mode}/dist/tar/{scylla_product}-unstripped-{scylla_version}-{scylla_release}.{arch}.tar.gz: package {include_scylla_and_iotune} $builddir/SCYLLA-RELEASE-FILE $builddir/SCYLLA-VERSION-FILE $builddir/debian/debian | always\n')
        f.write(f'  mode = {mode}\n')
        f.write(f'build $builddir/{mode}/dist/tar/{scylla_product}-{scylla_version}-{scylla_release}.{arch}.tar.gz: stripped_package {include_scylla_and_iotune_stripped} $builddir/SCYLLA-RELEASE-FILE $builddir/SCYLLA-VERSION-FILE $builddir/debian/debian | always\n')
        f.write(f'  mode = {mode}\n')
        f.write(f'build $builddir/{mode}/dist/tar/{scylla_product}-debuginfo-{scylla_version}-{scylla_release}.{arch}.tar.gz: debuginfo_package {include_scylla_and_iotune_debug} $builddir/SCYLLA-RELEASE-FILE $builddir/SCYLLA-VERSION-FILE $builddir/debian/debian | always\n')
        f.write(f'  mode = {mode}\n')
        f.write(f'build $builddir/{mode}/dist/tar/{scylla_product}-package.tar.gz: copy $builddir/{mode}/dist/tar/{scylla_product}-{scylla_version}-{scylla_release}.{arch}.tar.gz\n')
        f.write(f'  mode = {mode}\n')
        f.write(f'build $builddir/{mode}/dist/tar/{scylla_product}-{arch}-package.tar.gz: copy $builddir/{mode}/dist/tar/{scylla_product}-{scylla_version}-{scylla_release}.{arch}.tar.gz\n')
        f.write(f'  mode = {mode}\n')

        f.write(f'build $builddir/dist/{mode}/redhat: rpmbuild $builddir/{mode}/dist/tar/{scylla_product}-unstripped-{scylla_version}-{scylla_release}.{arch}.tar.gz\n')
        f.write(f'  mode = {mode}\n')
        f.write(f'build $builddir/dist/{mode}/debian: debbuild $builddir/{mode}/dist/tar/{scylla_product}-unstripped-{scylla_version}-{scylla_release}.{arch}.tar.gz\n')
        f.write(f'  mode = {mode}\n')
        f.write(f'build dist-server-{mode}: phony $builddir/dist/{mode}/redhat $builddir/dist/{mode}/debian\n')
        f.write(f'build dist-server-debuginfo-{mode}: phony $builddir/{mode}/dist/tar/{scylla_product}-debuginfo-{scylla_version}-{scylla_release}.{arch}.tar.gz\n')
        f.write(f'build dist-cqlsh-{mode}: phony $builddir/{mode}/dist/tar/{scylla_product}-cqlsh-{scylla_version}-{scylla_release}.{arch}.tar.gz dist-cqlsh-rpm dist-cqlsh-deb\n')
        f.write(f'build dist-python3-{mode}: phony dist-python3-tar dist-python3-rpm dist-python3-deb\n')
        f.write(f'build dist-unified-{mode}: phony $builddir/{mode}/dist/tar/{scylla_product}-unified-{scylla_version}-{scylla_release}.{arch}.tar.gz\n')
        f.write(f'build $builddir/{mode}/dist/tar/{scylla_product}-unified-{scylla_version}-{scylla_release}.{arch}.tar.gz: unified $builddir/{mode}/dist/tar/{scylla_product}-{scylla_version}-{scylla_release}.{arch}.tar.gz $builddir/{mode}/dist/tar/{scylla_product}-python3-{scylla_version}-{scylla_release}.{arch}.tar.gz $builddir/{mode}/dist/tar/{scylla_product}-cqlsh-{scylla_version}-{scylla_release}.{arch}.tar.gz | always\n')
        f.write(f'  mode = {mode}\n')
        f.write(f'build $builddir/{mode}/dist/tar/{scylla_product}-unified-package-{scylla_version}-{scylla_release}.tar.gz: copy $builddir/{mode}/dist/tar/{scylla_product}-unified-{scylla_version}-{scylla_release}.{arch}.tar.gz\n')
        f.write(f'build $builddir/{mode}/dist/tar/{scylla_product}-unified-{arch}-package-{scylla_version}-{scylla_release}.tar.gz: copy $builddir/{mode}/dist/tar/{scylla_product}-unified-{scylla_version}-{scylla_release}.{arch}.tar.gz\n')

    checkheaders_mode = 'dev' if 'dev' in modes else modes.keys()[0]
    f.write('build checkheaders: phony || {}\n'.format(' '.join(['$builddir/{}/{}.o'.format(checkheaders_mode, hh) for hh in headers])))

    f.write(
            'build build: phony {}\n'.format(' '.join([f'{mode}-build' for mode in default_modes]))
    )
    f.write(
            'build test: phony {}\n'.format(' '.join(['{mode}-test'.format(mode=mode) for mode in default_modes]))
    )
    f.write(
            'build check: phony {}\n'.format(' '.join(['{mode}-check'.format(mode=mode) for mode in default_modes]))
    )
    f.write(
            'build wasm: phony {}\n'.format(' '.join([f'$builddir/{binary}' for binary in sorted(wasms)]))
    )
    f.write(
            'build compiler-training: phony {}\n'.format(' '.join(['{mode}-compiler-training'.format(mode=mode) for mode in default_modes]))
    )

    f.write(textwrap.dedent(f'''\
        build dist-unified-tar: phony {' '.join([f'$builddir/{mode}/dist/tar/{scylla_product}-unified-{scylla_version}-{scylla_release}.{arch}.tar.gz' for mode in default_modes])}
        build dist-unified: phony dist-unified-tar

        build dist-server-deb: phony {' '.join(['$builddir/dist/{mode}/debian'.format(mode=mode) for mode in default_modes])}
        build dist-server-rpm: phony {' '.join(['$builddir/dist/{mode}/redhat'.format(mode=mode) for mode in default_modes])}
        build dist-server-tar: phony {' '.join(['$builddir/{mode}/dist/tar/{scylla_product}-{scylla_version}-{scylla_release}.{arch}.tar.gz'.format(mode=mode, scylla_product=scylla_product, arch=arch, scylla_version=scylla_version, scylla_release=scylla_release) for mode in default_modes])}
        build dist-server-debuginfo: phony {' '.join(['$builddir/{mode}/dist/tar/{scylla_product}-debuginfo-{scylla_version}-{scylla_release}.{arch}.tar.gz'.format(mode=mode, scylla_product=scylla_product, arch=arch, scylla_version=scylla_version, scylla_release=scylla_release) for mode in default_modes])}
        build dist-server: phony dist-server-tar dist-server-debuginfo dist-server-rpm dist-server-deb

        rule build-submodule-reloc
          command = cd $reloc_dir && ./reloc/build_reloc.sh --version $$(<../../$builddir/SCYLLA-PRODUCT-FILE)-$$(sed 's/-/~/' <../../$builddir/SCYLLA-VERSION-FILE)-$$(<../../$builddir/SCYLLA-RELEASE-FILE) --nodeps $args
        rule build-submodule-rpm
          command = cd $dir && ./reloc/build_rpm.sh --reloc-pkg $artifact
        rule build-submodule-deb
          command = cd $dir && ./reloc/build_deb.sh --reloc-pkg $artifact

        build tools/cqlsh/build/{scylla_product}-cqlsh-{scylla_version}-{scylla_release}.{arch}.tar.gz: build-submodule-reloc | $builddir/SCYLLA-PRODUCT-FILE $builddir/SCYLLA-VERSION-FILE $builddir/SCYLLA-RELEASE-FILE
          reloc_dir = tools/cqlsh
        build dist-cqlsh-rpm: build-submodule-rpm tools/cqlsh/build/{scylla_product}-cqlsh-{scylla_version}-{scylla_release}.{arch}.tar.gz
          dir = tools/cqlsh
          artifact = build/{scylla_product}-cqlsh-{scylla_version}-{scylla_release}.{arch}.tar.gz
        build dist-cqlsh-deb: build-submodule-deb tools/cqlsh/build/{scylla_product}-cqlsh-{scylla_version}-{scylla_release}.{arch}.tar.gz
          dir = tools/cqlsh
          artifact = build/{scylla_product}-cqlsh-{scylla_version}-{scylla_release}.{arch}.tar.gz
        build dist-cqlsh-tar: phony {' '.join(['$builddir/{mode}/dist/tar/{scylla_product}-cqlsh-{scylla_version}-{scylla_release}.{arch}.tar.gz'.format(mode=mode, scylla_product=scylla_product, scylla_version=scylla_version, scylla_release=scylla_release, arch=arch) for mode in default_modes])}
        build dist-cqlsh: phony dist-cqlsh-tar dist-cqlsh-rpm dist-cqlsh-deb

        build tools/python3/build/{scylla_product}-python3-{scylla_version}-{scylla_release}.{arch}.tar.gz: build-submodule-reloc | $builddir/SCYLLA-PRODUCT-FILE $builddir/SCYLLA-VERSION-FILE $builddir/SCYLLA-RELEASE-FILE
          reloc_dir = tools/python3
          args = --packages "{python3_dependencies}" --pip-packages "{pip_dependencies}" --pip-symlinks "{pip_symlinks}"
        build dist-python3-rpm: build-submodule-rpm tools/python3/build/{scylla_product}-python3-{scylla_version}-{scylla_release}.{arch}.tar.gz
          dir = tools/python3
          artifact = build/{scylla_product}-python3-{scylla_version}-{scylla_release}.{arch}.tar.gz
        build dist-python3-deb: build-submodule-deb tools/python3/build/{scylla_product}-python3-{scylla_version}-{scylla_release}.{arch}.tar.gz
          dir = tools/python3
          artifact = build/{scylla_product}-python3-{scylla_version}-{scylla_release}.{arch}.tar.gz
        build dist-python3-tar: phony {' '.join(['$builddir/{mode}/dist/tar/{scylla_product}-python3-{scylla_version}-{scylla_release}.{arch}.tar.gz'.format(mode=mode, scylla_product=scylla_product, arch=arch, scylla_version=scylla_version, scylla_release=scylla_release) for mode in default_modes])}
        build dist-python3: phony dist-python3-tar dist-python3-rpm dist-python3-deb
        build dist-deb: phony dist-server-deb dist-python3-deb dist-cqlsh-deb
        build dist-rpm: phony dist-server-rpm dist-python3-rpm dist-cqlsh-rpm
        build dist-tar: phony dist-unified-tar dist-server-tar dist-python3-tar dist-cqlsh-tar

        build dist: phony dist-unified dist-server dist-python3 dist-cqlsh

        build collect-dist: phony {' '.join([f'collect-dist-{mode}' for mode in default_modes])}
        '''))

    f.write(textwrap.dedent(f'''\
        build dist-check: phony {' '.join(['dist-check-{mode}'.format(mode=mode) for mode in default_modes])}
        rule dist-check
          command = ./tools/testing/dist-check/dist-check.sh --mode $mode
        '''))
    deb_arch = {'x86_64': 'amd64', 'aarch64': 'arm64'}[arch]
    deb_ver = f'{scylla_version}-{scylla_release}-1'
    rpm_ver = f'{scylla_version}-{scylla_release}'
    for mode in build_modes:
        server_rpms_dir = f'$builddir/dist/{mode}/redhat/RPMS/{arch}'
        server_rpms = [f'{server_rpms_dir}/{scylla_product}{suffix}-{rpm_ver}.{arch}.rpm'
                       for suffix in ['', '-server', '-debuginfo', '-conf', '-kernel-conf', '-perf-collector']]
        cqlsh_rpms = [f'tools/cqlsh/build/redhat/RPMS/{arch}/{scylla_product}-cqlsh-{rpm_ver}.{arch}.rpm']
        python3_rpms = [f'tools/python3/build/redhat/RPMS/{arch}/{scylla_product}-python3-{rpm_ver}.{arch}.rpm']
        all_rpms = server_rpms + cqlsh_rpms + python3_rpms

        server_deb_dir = f'$builddir/dist/{mode}/debian'
        server_debs = [f'{server_deb_dir}/{scylla_product}{suffix}_{deb_ver}_{deb_arch}.deb'
                       for suffix in ['', '-server', '-server-dbg', '-conf', '-kernel-conf', '-perf-collector']]
        server_debs += [f'{server_deb_dir}/scylla-enterprise{suffix}_{deb_ver}_all.deb'
                        for suffix in ['', '-server', '-conf', '-kernel-conf']]
        cqlsh_debs = [f'tools/cqlsh/build/debian/{scylla_product}-cqlsh_{deb_ver}_{deb_arch}.deb',
                      f'tools/cqlsh/build/debian/scylla-enterprise-cqlsh_{deb_ver}_all.deb']
        python3_debs = [f'tools/python3/build/debian/{scylla_product}-python3_{deb_ver}_{deb_arch}.deb',
                        f'tools/python3/build/debian/scylla-enterprise-python3_{deb_ver}_all.deb']
        all_debs = server_debs + cqlsh_debs + python3_debs

        f.write(textwrap.dedent(f'''\
        build $builddir/{mode}/dist/tar/{scylla_product}-python3-{scylla_version}-{scylla_release}.{arch}.tar.gz: copy tools/python3/build/{scylla_product}-python3-{scylla_version}-{scylla_release}.{arch}.tar.gz
        build $builddir/{mode}/dist/tar/{scylla_product}-python3-package.tar.gz: copy tools/python3/build/{scylla_product}-python3-{scylla_version}-{scylla_release}.{arch}.tar.gz
        build $builddir/{mode}/dist/tar/{scylla_product}-python3-{arch}-package.tar.gz: copy tools/python3/build/{scylla_product}-python3-{scylla_version}-{scylla_release}.{arch}.tar.gz
        build $builddir/{mode}/dist/tar/{scylla_product}-cqlsh-{scylla_version}-{scylla_release}.{arch}.tar.gz: copy tools/cqlsh/build/{scylla_product}-cqlsh-{scylla_version}-{scylla_release}.{arch}.tar.gz
        build $builddir/{mode}/dist/tar/{scylla_product}-cqlsh-package.tar.gz: copy tools/cqlsh/build/{scylla_product}-cqlsh-{scylla_version}-{scylla_release}.{arch}.tar.gz

        build $builddir/{mode}/dist/rpm: collect_pkgs | $builddir/dist/{mode}/redhat dist-cqlsh-rpm dist-python3-rpm
          pkgs = {' '.join(all_rpms)}
        build $builddir/{mode}/dist/deb: collect_pkgs | $builddir/dist/{mode}/debian dist-cqlsh-deb dist-python3-deb
          pkgs = {' '.join(all_debs)}
        build collect-dist-{mode}: phony $builddir/{mode}/dist/rpm $builddir/{mode}/dist/deb
        build {mode}-dist: phony dist-server-{mode} dist-server-debuginfo-{mode} dist-python3-{mode} dist-unified-{mode} dist-cqlsh-{mode}
        build dist-{mode}: phony {mode}-dist
        build dist-check-{mode}: dist-check
          mode = {mode}
            '''))


    build_ninja_files=[]
    for mode in build_modes:
        build_ninja_files += [f'{outdir}/{mode}/seastar/build.ninja']
        build_ninja_files += [f'{outdir}/{mode}/abseil/build.ninja']
        build_ninja_files += [f'{outdir}/{mode}/fmt/build.ninja']

    # Re-run configure.py (and with it, cmake) whenever the cmake
    # configuration of a submodule changes.
    cmake_deps = [f'{args.seastar_path}/CMakeLists.txt']
    for mode in build_modes:
        for submodule in ['seastar', 'abseil']:
            cmake_deps += cmake_input_files(f'{outdir}/{mode}/{submodule}')
    cmake_deps = sorted(set(ninja_escape_path(dep) for dep in cmake_deps))
    cmake_deps_list = ' '.join(cmake_deps)

    f.write(textwrap.dedent('''\
        rule configure
          command = ./configure.py --out={buildfile_final_name}.new --out-final-name={buildfile_final_name} $configure_args && mv {buildfile_final_name}.new {buildfile_final_name}
          generator = 1
          description = CONFIGURE $configure_args
        build {buildfile_final_name} {build_ninja_list}: configure | configure.py conanfile.py conandata.yml SCYLLA-VERSION-GEN $builddir/SCYLLA-PRODUCT-FILE $builddir/SCYLLA-VERSION-FILE $builddir/SCYLLA-RELEASE-FILE {cmake_deps_list} $builddir/local-modules.list
        # List Scylla's own C++20 modules on every build, so that adding,
        # removing or renaming one reruns configure.py; the list is rewritten
        # only when it changes. See scripts/find_local_modules.py.
        rule find_local_modules
          command = scripts/find_local_modules.py --output $out
          description = FIND-LOCAL-MODULES
          restat = 1
        build $builddir/local-modules.list: find_local_modules | always
        rule cscope
            command = find -name '*.[chS]' -o -name "*.cc" -o -name "*.hh" | cscope -bq -i-
            description = CSCOPE
        build cscope: cscope
        rule clean
            command = rm -rf build
            description = CLEAN
        build clean: clean
        # A missing cmake input file is not an error: the submodule
        # configuration changed, and re-running configure.py picks that up.
        build {cmake_deps_list}: phony
        rule mode_list
            command = echo {modes_list}
            description = List configured modes
        build mode_list: mode_list
        default {modes_list}
        ''').format(modes_list=' '.join(default_modes), build_ninja_list=" ".join(build_ninja_files), cmake_deps_list=cmake_deps_list, **globals()))
    unit_test_list = set(test for test in build_artifacts if test in set(tests))
    f.write(textwrap.dedent('''\
        rule unit_test_list
            command = /usr/bin/env echo -e '{unit_test_list}'
            description = List configured unit tests
        build unit_test_list: unit_test_list
        ''').format(unit_test_list="\\n".join(sorted(unit_test_list))))
    f.write(textwrap.dedent('''\
        build always: phony
        rule scylla_version_gen
            command = ./SCYLLA-VERSION-GEN --output-dir $builddir
            restat = 1
        build $builddir/SCYLLA-RELEASE-FILE $builddir/SCYLLA-VERSION-FILE: scylla_version_gen | always
        rule debian_files_gen
            command = ./dist/debian/debian_files_gen.py --build-dir $builddir
        build $builddir/debian/debian: debian_files_gen | always
        rule print_help
             command = ./scripts/build-help.sh
        build help: print_help | always
        ''').format(**globals()))


def create_build_system(args):
    check_for_minimal_compiler_version(args.cxx)
    check_for_boost(args.cxx)
    check_for_lz4(args.cxx, args.user_cflags)

    os.makedirs(outdir, exist_ok=True)

    compiler_cache = find_compiler_cache(args.compiler_cache)
    resolve_compilers_for_compiler_cache(args, compiler_cache)

    scylla_product, scylla_version, scylla_release = generate_version(args.date_stamp)

    for mode, mode_config in build_modes.items():
        extra_cxxflags = ' '.join(get_extra_cxxflags(mode, mode_config, args.cxx, args.debuginfo))
        mode_config['cxxflags'] += f' {extra_cxxflags}'

        mode_config['per_src_extra_cxxflags']['release.cc'] = ' '.join(get_release_cxxflags(scylla_product, scylla_version, scylla_release))
        for src in cpp_jwt_encryption_sources:
            mode_config['per_src_extra_cxxflags'][src] = '-DCPP_JWT_USE_VENDORED_NLOHMANN_JSON'

    prepare_advanced_optimizations(modes=modes, build_modes=build_modes, args=args)

    if not args.dist_only:
        global user_cflags, libs
        # args.buildfile builds seastar with the rules of
        # {outdir}/{mode}/seastar/build.ninja, and
        # {outdir}/{mode}/seastar/seastar.pc is queried for building flags
        for mode, mode_config in build_modes.items():
            # fmt must be configured before Seastar is, so that Seastar's
            # find_package(fmt) resolves fmt's build tree (via fmt_ROOT).
            configure_fmt(outdir, mode, mode_config, compiler_cache)
            configure_seastar(outdir, mode, mode_config, compiler_cache)
            configure_abseil(outdir, mode, mode_config, compiler_cache)
        user_cflags += ' -isystem abseil'
        # Compile against the bundled fmt submodule headers rather than
        # whatever version happens to be installed on the host. The matching
        # library is built and linked per-mode (see fmt_link_flags()).
        user_cflags += ' -isystem fmt/include'

    for mode, mode_config in build_modes.items():
        mode_config.update(query_seastar_flags(f'{outdir}/{mode}/seastar/seastar.pc',
                                               mode_config['build_seastar_shared_libs'],
                                               args.staticcxx))
    # If Scylla is compiled without -g, strip the debug symbols from
    # the result in case one of the linked static libraries happens to
    ## have some debug symbols. See issue #23834.
    for mode, mode_config in build_modes.items():
        if not has_debuginfo_flag(user_cflags.split() + mode_config['cxxflags'].split()):
            mode_config['cxx_ld_flags'] += ' -Wl,--strip-debug'

    ninja = find_ninja()
    with open(args.buildfile, 'w') as f:
        arch = platform.machine()
        write_build_file(f,
                         arch,
                         ninja,
                         scylla_product,
                         scylla_version,
                         scylla_release,
                         compiler_cache,
                         args)
    generate_compdb('compile_commands.json', ninja, args.buildfile, selected_modes)


class BuildType(NamedTuple):
    build_by_default: bool
    cmake_build_type: str


def generate_compdb_for_cmake_build(source_dir, build_dir):
    # Since Seastar and Scylla are configured as separate projects, their compilation
    # databases need to be merged into a single database for tooling consumption.
    compdb = 'compile_commands.json'
    scylla_compdb_path = os.path.join(build_dir, compdb)
    seastar_compdb_path = ''
    # sort build types by supposed indexing speed
    for build_type in ['Dev', 'Debug', 'RelWithDebInfo', 'Sanitize']:
        seastar_compdb_path = os.path.join(build_dir, build_type, 'seastar', compdb)
        if os.path.exists(seastar_compdb_path):
            break
    assert seastar_compdb_path, "Seasetar's building system is not configured yet."
    # if the file exists, just overwrite it so we can keep it updated
    with open(os.path.join(source_dir, compdb), 'w+b') as merged_compdb:
        subprocess.run([os.path.join(source_dir, 'scripts/merge-compdb.py'),
                        scylla_compdb_path,
                        seastar_compdb_path],
                       stdout=merged_compdb,
                       check=True)


def configure_using_cmake(args):
    # all supported build modes, and if they are built by default if selected
    build_modes = {'debug': BuildType(True, 'Debug'),
                   'release': BuildType(True, 'RelWithDebInfo'),
                   'dev': BuildType(True, 'Dev'),
                   'sanitize': BuildType(False, 'Sanitize'),
                   'coverage': BuildType(False, 'Coverage')}
    default_modes = list(name for name, mode in build_modes.items()
                         if mode.build_by_default)
    selected_modes = args.selected_modes or default_modes
    selected_configs = ';'.join(build_modes[mode].cmake_build_type for mode
                                in selected_modes)

    compiler_cache = find_compiler_cache(args.compiler_cache)
    resolve_compilers_for_compiler_cache(args, compiler_cache)

    settings = {
        'CMAKE_CONFIGURATION_TYPES': selected_configs,
        'CMAKE_CROSS_CONFIGS': selected_configs,
        'CMAKE_DEFAULT_CONFIGS': selected_configs,
        'CMAKE_C_COMPILER': args.cc,
        'CMAKE_CXX_COMPILER': args.cxx,
        'CMAKE_CXX_FLAGS': args.user_cflags,
        'CMAKE_EXE_LINKER_FLAGS': args.user_ldflags,
        'CMAKE_EXPORT_COMPILE_COMMANDS': 'ON',
        'Scylla_CHECK_HEADERS': 'ON',
        'Scylla_DIST': 'ON' if args.enable_dist in (None, True) else 'OFF',
        'Scylla_TEST_TIMEOUT': args.test_timeout,
        'Scylla_TEST_REPEAT': args.test_repeat,
        'Scylla_ENABLE_LTO': 'ON' if args.lto else 'OFF',
        'Scylla_COVERAGE': 'ON' if args.coverage else 'OFF',
        'Scylla_WITH_DEBUG_INFO' : 'ON' if args.debuginfo else 'OFF',
    }

    if conan_dependencies:
        settings['CMAKE_PREFIX_PATH'] = conan_dependencies.generators_dir
    if compiler_cache:
        settings['CMAKE_CXX_COMPILER_LAUNCHER'] = compiler_cache
        settings['CMAKE_C_COMPILER_LAUNCHER'] = compiler_cache
        # For Rust, sccache is used via RUSTC_WRAPPER
        if 'sccache' in compiler_cache and args.sccache_rust:
            settings['Scylla_RUSTC_WRAPPER'] = compiler_cache

    if args.date_stamp:
        settings['Scylla_DATE_STAMP'] = args.date_stamp
    if args.staticboost:
        settings['Boost_USE_STATIC_LIBS'] = 'ON'
    if args.clang_inline_threshold != -1:
        settings['Scylla_CLANG_INLINE_THRESHOLD'] = args.clang_inline_threshold
    # Pass the settings unconditionally, with an explicit OFF/empty value when the option is not given.
    # CMake keeps a cached value until it gets a new one, so a setting passed only when set would
    # survive a reconfigure of the same build directory.
    settings['Scylla_BUILD_INSTRUMENTED'] = 'CSIR' if args.cspgo else 'IR' if args.pgo else 'OFF'
    settings['Scylla_PROFDATA_FILE'] = args.use_profile or ''
    settings['Scylla_PROFDATA_COMPRESSED_FILE'] = ''
    if args.use_profile is None:
        profile_archive_path = f"pgo/profiles/{platform.machine()}/profile.profdata.xz"
        if "compressed data" in subprocess.check_output(["file", profile_archive_path], text=True):
            settings['Scylla_PROFDATA_COMPRESSED_FILE'] = profile_archive_path
        else:
            # Avoid breaking existing pipelines without git-lfs installed.
            print(f"WARNING: {profile_archive_path} is not an archive. Building without a profile.", file=sys.stderr)

    source_dir = os.path.realpath(os.path.dirname(__file__))
    if os.path.isabs(args.build_dir):
        build_dir = args.build_dir
    else:
        build_dir = os.path.join(source_dir, args.build_dir)

    if not args.dist_only:
        for mode in selected_modes:
            configure_seastar(build_dir, build_modes[mode].cmake_build_type, modes[mode], compiler_cache)

    cmake_command = ['cmake']
    cmake_command += [f'-D{var}={value}' for var, value in settings.items()]
    cmake_command += ['-G', 'Ninja Multi-Config',
                      '-B', build_dir,
                      '-S', source_dir]
    subprocess.check_call(cmake_command, shell=False, cwd=source_dir)
    generate_compdb_for_cmake_build(source_dir, build_dir)


if __name__ == '__main__':
    if args.use_cmake:
        prepare_advanced_optimizations(modes=modes, build_modes=build_modes, args=args)
        configure_using_cmake(args)
    else:
        create_build_system(args)
