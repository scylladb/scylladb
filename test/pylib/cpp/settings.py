#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""How to run the C++ tests that need something else than the defaults of test/pylib/cpp/base.py.

A test file is named by its path relative to test/, without the suffix.
"""

import pathlib

from test import ALL_MODES, DEBUG_AND_SANITIZE_MODES, TEST_DIR

# The directories whose *_test.cc files are not for test.py to run.
NOT_COLLECTED = {"lib", "manual", "perf"}

# The tests with a main() of their own.  All the others use the Boost test framework.
UNIT_TESTS = {
    "unit/cross_shard_barrier_test",
    "unit/lsa_async_eviction_test",
    "unit/lsa_sync_eviction_test",
    "storage/row_cache_alloc_stress_test",
    "storage/row_cache_stress_test",
}

# Scylla's command-line options for all the tests that use the Boost test framework.
BOOST_SCYLLA_OPTIONS = ["--reactor-backend=linux-aio"]

# Command-line arguments of a test, instead of base.py's DEFAULT_CUSTOM_ARGS.  The test runs once for each item of its list.
CUSTOM_ARGS = {
    "storage/mutation_reader_test": ["-c3 -m2G"],
    "storage/scrub_test": [
        "-c1 -m2G --logger-log-level compaction=debug --logger-log-level compaction_manager=debug --logger-log-level s3=trace"
        " --logger-log-level gcp_storage=trace --logger-log-level http=trace --logger-log-level default_http_retry_strategy=trace",
    ],
    "storage/sstable_test": ["-c1 -m2G"],
    "storage/sstable_datafile_test": ["-c1 -m2G"],
    "storage/sstable_compaction_test": [
        "-c1 -m2G --logger-log-level compaction=debug --logger-log-level compaction_manager=debug --logger-log-level s3=trace"
        " --logger-log-level gcp_storage=trace --logger-log-level http=trace --logger-log-level default_http_retry_strategy=trace",
    ],
    "storage/sstable_3_x_test": ["-c1 -m2G"],
    "cql/cql_query_test": ["-c2 -m2G --fail-on-abandoned-failed-futures=true"],
    "storage/reader_concurrency_semaphore_test": ["-c1 -m256M --logger-log-level testlog=trace:reader_concurrency_semaphore=trace"],
    "storage/multishard_query_test": ["-c2 -m3G"],
    "storage/cache_algorithm_test": ["-c1 -m256M"],
    "storage/commitlog_cleanup_test": ["-c1 -m2G"],
    "storage/bloom_filter_test": ["-c1"],
    "backup/s3_test": ["-c2 -m2G --logger-log-level s3=trace --logger-log-level http=trace --logger-log-level default_http_retry_strategy=trace"],
    "backup/gcp_object_storage_test": ["-c2 -m2G --logger-log-level gcp_storage=debug"],
    "repair/batchlog_manager_test": ["-c2 -m2G --logger-log-level batchlog_manager=trace:debug_error_injection=trace:testlog=trace"],
    # Purely CPU-bound, single-threaded, and it allocates nothing but its own buffers.
    "boost/stream_compressor_test": ["-c1 -m512M"],
    # Required for test_table_size_estimate_singlenode_many_shards.
    "tablets/vnodes_to_tablets_migration_test": ["-c2 -m2G"],
    "storage/table_streaming_reader_test": ["-c1 -m2G"],
    "vector_search/client_test": ["-c2 -m2G --fail-on-abandoned-failed-futures=true"],
    "vector_search/filter_test": ["-c2 -m2G --fail-on-abandoned-failed-futures=true"],
    "vector_search/load_balancer_test": ["-c2 -m2G --fail-on-abandoned-failed-futures=true"],
    "vector_search/vector_store_client_test": ["-c2 -m2G --fail-on-abandoned-failed-futures=true"],
    "unit/lsa_async_eviction_test": ["-c1 -m200M --size 1024 --batch 3000 --count 2000000"],
    "unit/lsa_sync_eviction_test": [
        "-c1 -m100M --count 10 --standard-object-size 3000000",
        "-c1 -m100M --count 24000 --standard-object-size 2048",
        "-c1 -m1G --count 4000000 --standard-object-size 128",
    ],
    "storage/row_cache_alloc_stress_test": ["-c1 -m2G"],
    "storage/row_cache_stress_test": ["-c1 -m1G --seconds 10"],
}

# Tests whose cases depend on each other, so that they all run in one process.
NO_PARALLEL_CASES = {
    "boost/logalloc_test",
    "boost/logalloc_standard_allocator_segment_pool_backend_test",
}

# Long tests, which start before the others of their directory.
RUN_FIRST = {
    "index/index_with_paging_test",
    "schema/schema_changes_test",
    "storage/sstable_conforms_to_mutation_source_test",
    "index/secondary_index_test",
    "storage/mutation_reader_test",
    "storage/multishard_combining_reader_as_mutation_source_test",
    "storage/database_test",
    "storage/memtable_test",
}

# The tests that do not get --x-log2-compaction-groups.
NO_COMPACTION_GROUPS = UNIT_TESTS | {
    "boost/exceptions_test",
    "cql/rate_limiter_test",
    "boost/top_k_test",
    "boost/reusable_buffer_test",
    "auth/ldap_connection_test",
    "auth/ldap_role_manager_test",
    "auth/saslauthd_authenticator_test",
    "raft/bounded_clock_adjtimex_test",
    "raft/discovery_test",
    "raft/etcd_test",
    "raft/failure_detector_test",
    "raft/fsm_test",
    "raft/log_indexed_container_test",
    "raft/many_test",
    "raft/raft_server_test",
    "raft/raft_sys_table_storage_test",
    "raft/randomized_nemesis_test",
    "raft/replication_test",
    "vector_search/client_test",
    "vector_search/filter_test",
    "vector_search/load_balancer_test",
    "vector_search/vector_store_client_test",
}

# Modes in which a test is not collected, as its executable may not even be built in them.
SKIP_MODES = {
    # Runs only in the debug modes and sanitize.
    "boost/logalloc_standard_allocator_segment_pool_backend_test": ALL_MODES.keys() - DEBUG_AND_SANITIZE_MODES,
    # Uses many iterations for statistical accuracy and is prohibitively slow in these modes.
    "tablets/hwlb_test": DEBUG_AND_SANITIZE_MODES,
    # Slow in the debug modes. Sanitize runs the other tests that the debug modes
    # skip for being slow, but not these. Like debug, it uses the standard
    # allocator, which ignores -m, and these tests are built around running out of
    # memory: without a limit they evict nothing and keep allocating instead.
    # lsa_sync_eviction_test also leaks its objects on purpose, which
    # LeakSanitizer reports.
    "unit/lsa_async_eviction_test": DEBUG_AND_SANITIZE_MODES,
    "unit/lsa_sync_eviction_test": DEBUG_AND_SANITIZE_MODES,
    "storage/row_cache_alloc_stress_test": DEBUG_AND_SANITIZE_MODES,
    "storage/row_cache_stress_test": DEBUG_AND_SANITIZE_MODES,
}


def key_of(path: pathlib.Path) -> str:
    """The name of a test file in the settings above.  A file outside test/ has none of them."""
    return path.relative_to(TEST_DIR).with_suffix("").as_posix() if path.is_relative_to(TEST_DIR) else ""


def is_disabled(path: pathlib.Path, build_mode: str) -> bool:
    # custom_exe is for a Scylla that was given: there is no build to find the C++ tests in.
    return build_mode in SKIP_MODES.get(key_of(path), ()) or (build_mode == "custom_exe" and path.suffix == ".cc")
