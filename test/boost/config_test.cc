/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */


#include <boost/test/unit_test.hpp>
#include <boost/program_options.hpp>
#include <stdlib.h>
#include <iostream>
#include <limits>
#include <fmt/ranges.h>

#include "test/lib/scylla_test_case.hh"
#include "test/lib/test_utils.hh"
#include <seastar/testing/thread_test_case.hh>
#include <seastar/core/future-util.hh>
#include <yaml-cpp/yaml.h>
#include "db/config.hh"
#include "db/object_storage_endpoint_param.hh"
#include "utils/updateable_value.hh"
#include "transport/controller.hh"

using namespace db;

SEASTAR_THREAD_TEST_CASE(test_updateable_value_basics) {
    using namespace utils;
    updateable_value_source<int> source;
    source.set(3);
    updateable_value<int> u1(source);
    updateable_value<int> u2(u1);
    updateable_value<int> u3(std::move(u2));
    u2 = u3;
    BOOST_REQUIRE_EQUAL(u1.get(), 3);
    BOOST_REQUIRE_EQUAL(u2.get(), 3);
    BOOST_REQUIRE_EQUAL(u3.get(), 3);
    unsigned called = 0;
    auto u3observer = u3.observe([&] (int v) {
        ++called;
        BOOST_REQUIRE_EQUAL(v, 4);
    });
    source.set(4);
    BOOST_REQUIRE_EQUAL(u1.get(), 4);
    BOOST_REQUIRE_EQUAL(u2.get(), 4);
    BOOST_REQUIRE_EQUAL(u3.get(), 4);
    BOOST_REQUIRE_EQUAL(called, 1);
}

// stock, default cassandra.yaml
const char* cassandra_conf = R"apa(
# Cassandra storage config YAML 

# NOTE:
#   See http://wiki.apache.org/cassandra/StorageConfiguration for
#   full explanations of configuration directives
# /NOTE

# The name of the cluster. This is mainly used to prevent machines in
# one logical cluster from joining another.
cluster_name: 'Test Cluster'

# This defines the number of tokens randomly assigned to this node on the ring
# The more tokens, relative to other nodes, the larger the proportion of data
# that this node will store. You probably want all nodes to have the same number
# of tokens assuming they have equal hardware capability.
#
# If you leave this unspecified, Cassandra will use the default of 1 token for legacy compatibility,
# and will use the initial_token as described below.
#
# Specifying initial_token will override this setting on the node's initial start,
# on subsequent starts, this setting will apply even if initial token is set.
#
# If you already have a cluster with 1 token per node, and wish to migrate to 
# multiple tokens per node, see http://wiki.apache.org/cassandra/Operations
num_tokens: 256

# initial_token allows you to specify tokens manually.  While you can use # it with
# vnodes (num_tokens > 1, above) -- in which case you should provide a 
# comma-separated list -- it's primarily used when adding nodes # to legacy clusters 
# that do not have vnodes enabled.
# initial_token:

# See http://wiki.apache.org/cassandra/HintedHandoff
# May either be "true" or "false" to enable globally, or contain a list
# of data centers to enable per-datacenter.
# hinted_handoff_enabled: DC1,DC2
hinted_handoff_enabled: true
# this defines the maximum amount of time a dead host will have hints
# generated.  After it has been dead this long, new hints for it will not be
# created until it has been seen alive and gone down again.
max_hint_window_in_ms: 10800000 # 3 hours
# Maximum throttle in KBs per second, per delivery thread.  This will be
# reduced proportionally to the number of nodes in the cluster.  (If there
# are two nodes in the cluster, each delivery thread will use the maximum
# rate; if there are three, each will throttle to half of the maximum,
# since we expect two nodes to be delivering hints simultaneously.)
hinted_handoff_throttle_in_kb: 1024
# Number of threads with which to deliver hints;
# Consider increasing this number when you have multi-dc deployments, since
# cross-dc handoff tends to be slower
max_hints_delivery_threads: 2

# Maximum throttle in KBs per second, total. This will be
# reduced proportionally to the number of nodes in the cluster.
batchlog_replay_throttle_in_kb: 1024

# Authentication backend, implementing IAuthenticator; used to identify users
# Out of the box, Cassandra provides org.apache.cassandra.auth.{AllowAllAuthenticator,
# PasswordAuthenticator}.
#
# - AllowAllAuthenticator performs no checks - set it to disable authentication.
# - PasswordAuthenticator relies on username/password pairs to authenticate
#   users. It keeps usernames and hashed passwords in system_auth.credentials table.
#   Please increase system_auth keyspace replication factor if you use this authenticator.
authenticator: AllowAllAuthenticator

# Authorization backend, implementing IAuthorizer; used to limit access/provide permissions
# Out of the box, Cassandra provides org.apache.cassandra.auth.{AllowAllAuthorizer,
# CassandraAuthorizer}.
#
# - AllowAllAuthorizer allows any action to any user - set it to disable authorization.
# - CassandraAuthorizer stores permissions in system_auth.permissions table. Please
#   increase system_auth keyspace replication factor if you use this authorizer.
authorizer: AllowAllAuthorizer

# Validity period for permissions cache (fetching permissions can be an
# expensive operation depending on the authorizer, CassandraAuthorizer is
# one example). Defaults to 2000, set to 0 to disable.
# Will be disabled automatically for AllowAllAuthorizer.
permissions_validity_in_ms: 2000

# Refresh interval for permissions cache (if enabled).
# After this interval, cache entries become eligible for refresh. Upon next
# access, an async reload is scheduled and the old value returned until it
# completes. If permissions_validity_in_ms is non-zero, then this must be
# also.
# Defaults to the same value as permissions_validity_in_ms.
# permissions_update_interval_in_ms: 1000

# The partitioner is responsible for distributing groups of rows (by
# partition key) across nodes in the cluster.  You should leave this
# alone for new clusters.  The partitioner can NOT be changed without
# reloading all data, so when upgrading you should set this to the
# same partitioner you were already using.
#
# Murmur3Partitioner is currently the only supported partitioner,
#
partitioner: org.apache.cassandra.dht.Murmur3Partitioner

# Directories where Cassandra should store data on disk.  Cassandra
# will spread data evenly across them, subject to the granularity of
# the configured compaction strategy.
# If not set, the default directory is $CASSANDRA_HOME/data/data.
# data_file_directories:
#     - /var/lib/cassandra/data

# commit log.  when running on magnetic HDD, this should be a
# separate spindle than the data directories.
# If not set, the default directory is $CASSANDRA_HOME/data/commitlog.
# commitlog_directory: /var/lib/cassandra/commitlog

# policy for data disk failures:
# die: shut down gossip and kill the JVM for any fs errors or
#      single-sstable errors, so the node can be replaced.
# stop_paranoid: shut down gossip even for single-sstable errors.
# stop: shut down gossip, leaving the node effectively dead, but
#       can still be inspected via JMX.
# best_effort: stop using the failed disk and respond to requests based on
#              remaining available sstables.  This means you WILL see obsolete
#              data at CL.ONE!
# ignore: ignore fatal errors and let requests fail, as in pre-1.2 Cassandra
disk_failure_policy: stop

# policy for commit disk failures:
# die: shut down gossip and kill the JVM, so the node can be replaced.
# stop: shut down gossip, leaving the node effectively dead, but
#       can still be inspected via JMX.
# stop_commit: shutdown the commit log, letting writes collect but
#              continuing to service reads, as in pre-2.0.5 Cassandra
# ignore: ignore fatal errors and let the batches fail
commit_failure_policy: stop

# Maximum size of the key cache in memory.
#
# Each key cache hit saves 1 seek and each row cache hit saves 2 seeks at the
# minimum, sometimes more. The key cache is fairly tiny for the amount of
# time it saves, so it's worthwhile to use it at large numbers.
# The row cache saves even more time, but must contain the entire row,
# so it is extremely space-intensive. It's best to only use the
# row cache if you have hot rows or static rows.
#
# NOTE: if you reduce the size, you may not get you hottest keys loaded on startup.
#
# Default value is empty to make it "auto" (min(5% of Heap (in MB), 100MB)). Set to 0 to disable key cache.
key_cache_size_in_mb:

# Duration in seconds after which Cassandra should
# save the key cache. Caches are saved to saved_caches_directory as
# specified in this configuration file.
#
# Saved caches greatly improve cold-start speeds, and is relatively cheap in
# terms of I/O for the key cache. Row cache saving is much more expensive and
# has limited use.
#
# Default is 14400 or 4 hours.
key_cache_save_period: 14400

# Number of keys from the key cache to save
# Disabled by default, meaning all keys are going to be saved
# key_cache_keys_to_save: 100

# Maximum size of the row cache in memory.
# NOTE: if you reduce the size, you may not get you hottest keys loaded on startup.
#
# Default value is 0, to disable row caching.
row_cache_size_in_mb: 0

# Duration in seconds after which Cassandra should
# save the row cache. Caches are saved to saved_caches_directory as specified
# in this configuration file.
#
# Saved caches greatly improve cold-start speeds, and is relatively cheap in
# terms of I/O for the key cache. Row cache saving is much more expensive and
# has limited use.
#
# Default is 0 to disable saving the row cache.
row_cache_save_period: 0

# Number of keys from the row cache to save
# Disabled by default, meaning all keys are going to be saved
# row_cache_keys_to_save: 100

# Maximum size of the counter cache in memory.
#
# Counter cache helps to reduce counter locks' contention for hot counter cells.
# In case of RF = 1 a counter cache hit will cause Cassandra to skip the read before
# write entirely. With RF > 1 a counter cache hit will still help to reduce the duration
# of the lock hold, helping with hot counter cell updates, but will not allow skipping
# the read entirely. Only the local (clock, count) tuple of a counter cell is kept
# in memory, not the whole counter, so it's relatively cheap.
#
# NOTE: if you reduce the size, you may not get you hottest keys loaded on startup.
#
# Default value is empty to make it "auto" (min(2.5% of Heap (in MB), 50MB)). Set to 0 to disable counter cache.
# NOTE: if you perform counter deletes and rely on low gcgs, you should disable the counter cache.
counter_cache_size_in_mb:

# Duration in seconds after which Cassandra should
# save the counter cache (keys only). Caches are saved to saved_caches_directory as
# specified in this configuration file.
#
# Default is 7200 or 2 hours.
counter_cache_save_period: 7200

# Number of keys from the counter cache to save
# Disabled by default, meaning all keys are going to be saved
# counter_cache_keys_to_save: 100

# The off-heap memory allocator.  Affects storage engine metadata as
# well as caches.  Experiments show that JEMAlloc saves some memory
# than the native GCC allocator (i.e., JEMalloc is more
# fragmentation-resistant).
# 
# Supported values are: NativeAllocator, JEMallocAllocator
#
# If you intend to use JEMallocAllocator you have to install JEMalloc as library and
# modify cassandra-env.sh as directed in the file.
#
# Defaults to NativeAllocator
# memory_allocator: NativeAllocator

# saved caches
# If not set, the default directory is $CASSANDRA_HOME/data/saved_caches.
# saved_caches_directory: /var/lib/cassandra/saved_caches

# commitlog_sync may be either "periodic" or "batch." 
# When in batch mode, Cassandra won't ack writes until the commit log
# has been fsynced to disk.  It will wait up to
# commitlog_sync_batch_window_in_ms milliseconds for other writes, before
# performing the sync.
#
# commitlog_sync: batch
# commitlog_sync_batch_window_in_ms: 50
#
# the other option is "periodic" where writes may be acked immediately
# and the CommitLog is simply synced every commitlog_sync_period_in_ms
# milliseconds. 
commitlog_sync: periodic
commitlog_sync_period_in_ms: 10000

# The size of the individual commitlog file segments.  A commitlog
# segment may be archived, deleted, or recycled once all the data
# in it (potentially from each columnfamily in the system) has been
# flushed to sstables.  
#
# The default size is 32, which is almost always fine, but if you are
# archiving commitlog segments (see commitlog_archiving.properties),
# then you probably want a finer granularity of archiving; 8 or 16 MB
# is reasonable.
commitlog_segment_size_in_mb: 32

# any class that implements the SeedProvider interface and has a
# constructor that takes a Map<String, String> of parameters will do.
seed_provider:
    # Addresses of hosts that are deemed contact points. 
    # Cassandra nodes use this list of hosts to find each other and learn
    # the topology of the ring.  You must change this if you are running
    # multiple nodes!
    - class_name: org.apache.cassandra.locator.SimpleSeedProvider
      parameters:
          # seeds is actually a comma-delimited list of addresses.
          # Ex: "<ip1>,<ip2>,<ip3>"
          - seeds: "127.0.0.1"

# For workloads with more data than can fit in memory, Cassandra's
# bottleneck will be reads that need to fetch data from
# disk. "concurrent_reads" should be set to (16 * number_of_drives) in
# order to allow the operations to enqueue low enough in the stack
# that the OS and drives can reorder them. Same applies to
# "concurrent_counter_writes", since counter writes read the current
# values before incrementing and writing them back.
#
# On the other hand, since writes are almost never IO bound, the ideal
# number of "concurrent_writes" is dependent on the number of cores in
# your system; (8 * number_of_cores) is a good rule of thumb.
concurrent_reads: 32
concurrent_writes: 32
concurrent_counter_writes: 32

# Total memory to use for sstable-reading buffers.  Defaults to
# the smaller of 1/4 of heap or 512MB.
# file_cache_size_in_mb: 512

# Total permitted memory to use for memtables. Cassandra will stop 
# accepting writes when the limit is exceeded until a flush completes,
# and will trigger a flush based on memtable_cleanup_threshold
# If omitted, Cassandra will set both to 1/4 the size of the heap.
# memtable_heap_space_in_mb: 2048
# memtable_offheap_space_in_mb: 2048

# Ratio of occupied non-flushing memtable size to total permitted size
# that will trigger a flush of the largest memtable.  Lager mct will
# mean larger flushes and hence less compaction, but also less concurrent
# flush activity which can make it difficult to keep your disks fed
# under heavy write load.
#
# memtable_cleanup_threshold defaults to 1 / (memtable_flush_writers + 1)
# memtable_cleanup_threshold: 0.11

# Specify the way Cassandra allocates and manages memtable memory.
# Options are:
#   heap_buffers:    on heap nio buffers
#   offheap_buffers: off heap (direct) nio buffers
#   offheap_objects: native memory, eliminating nio buffer heap overhead
memtable_allocation_type: heap_buffers

# Total space to use for commitlogs.  Since commitlog segments are
# mmapped, and hence use up address space, the default size is 32
# on 32-bit JVMs, and 8192 on 64-bit JVMs.
#
# If space gets above this value (it will round up to the next nearest
# segment multiple), Cassandra will flush every dirty CF in the oldest
# segment and remove it.  So a small total commitlog space will tend
# to cause more flush activity on less-active columnfamilies.
# commitlog_total_space_in_mb: 8192

# This sets the amount of memtable flush writer threads.  These will
# be blocked by disk io, and each one will hold a memtable in memory
# while blocked. 
#
# memtable_flush_writers defaults to the smaller of (number of disks,
# number of cores), with a minimum of 2 and a maximum of 8.
# 
# If your data directories are backed by SSD, you should increase this
# to the number of cores.
#memtable_flush_writers: 8

# A fixed memory pool size in MB for for SSTable index summaries. If left
# empty, this will default to 5% of the heap size. If the memory usage of
# all index summaries exceeds this limit, SSTables with low read rates will
# shrink their index summaries in order to meet this limit.  However, this
# is a best-effort process. In extreme conditions Cassandra may need to use
# more than this amount of memory.
index_summary_capacity_in_mb:

# How frequently index summaries should be resampled.  This is done
# periodically to redistribute memory from the fixed-size pool to sstables
# proportional their recent read rates.  Setting to -1 will disable this
# process, leaving existing index summaries at their current sampling level.
index_summary_resize_interval_in_minutes: 60

# Whether to, when doing sequential writing, fsync() at intervals in
# order to force the operating system to flush the dirty
# buffers. Enable this to avoid sudden dirty buffer flushing from
# impacting read latencies. Almost always a good idea on SSDs; not
# necessarily on platters.
trickle_fsync: false
trickle_fsync_interval_in_kb: 10240

# TCP port, for commands and data
storage_port: 7000

# SSL port, for encrypted communication.  Unused unless enabled in
# encryption_options
ssl_storage_port: 7001

# Address or interface to bind to and tell other Cassandra nodes to connect to.
# You _must_ change this if you want multiple nodes to be able to communicate!
#
# Set listen_address OR listen_interface, not both. Interfaces must correspond
# to a single address, IP aliasing is not supported.
#
# Leaving it blank leaves it up to InetAddress.getLocalHost(). This
# will always do the Right Thing _if_ the node is properly configured
# (hostname, name resolution, etc), and the Right Thing is to use the
# address associated with the hostname (it might not be).
#
# Setting listen_address to 0.0.0.0 is always wrong.
listen_address: localhost
# listen_interface: eth0

# Address to broadcast to other Cassandra nodes
# Leaving this blank will set it to the same value as listen_address
# broadcast_address: 1.2.3.4

# Internode authentication backend, implementing IInternodeAuthenticator;
# used to allow/disallow connections from peer nodes.
# internode_authenticator: org.apache.cassandra.auth.AllowAllInternodeAuthenticator

# Whether to start the native transport server.
# Please note that the address on which the native transport is bound is the
# same as the rpc_address. The port however is different and specified below.
start_native_transport: true
# port for the CQL native transport to listen for clients on
native_transport_port: 9042
# The maximum threads for handling requests when the native transport is used.
# This is similar to rpc_max_threads though the default differs slightly (and
# there is no native_transport_min_threads, idle threads will always be stopped
# after 30 seconds).
# native_transport_max_threads: 128
#
# The maximum size of allowed frame. Frame (requests) larger than this will
# be rejected as invalid. The default is 256MB.
# native_transport_max_frame_size_in_mb: 256

# The address or interface to bind the native transport
# server to.
#
# Set rpc_address OR rpc_interface, not both. Interfaces must correspond
# to a single address, IP aliasing is not supported.
#
# Leaving rpc_address blank has the same effect as on listen_address
# (i.e. it will be based on the configured hostname of the node).
#
# Note that unlike listen_address, you can specify 0.0.0.0, but you must also
# set broadcast_rpc_address to a value other than 0.0.0.0.
rpc_address: localhost
# rpc_interface: eth1

# RPC address to broadcast to drivers and other Cassandra nodes. This cannot
# be set to 0.0.0.0. If left blank, this will be set to the value of
# rpc_address. If rpc_address is set to 0.0.0.0, broadcast_rpc_address must
# be set.
# broadcast_rpc_address: 1.2.3.4

# enable or disable keepalive on rpc/native connections
rpc_keepalive: true

# Uncomment to set socket buffer size for internode communication
# Note that when setting this, the buffer size is limited by net.core.wmem_max
# and when not setting it it is defined by net.ipv4.tcp_wmem
# See:
# /proc/sys/net/core/wmem_max
# /proc/sys/net/core/rmem_max
# /proc/sys/net/ipv4/tcp_wmem
# /proc/sys/net/ipv4/tcp_wmem
# and: man tcp
# internode_send_buff_size_in_bytes:
# internode_recv_buff_size_in_bytes:

# Set to true to have Cassandra create a hard link to each sstable
# flushed or streamed locally in a backups/ subdirectory of the
# keyspace data.  Removing these links is the operator's
# responsibility.
incremental_backups: false

# Whether or not to take a snapshot before each compaction.  Be
# careful using this option, since Cassandra won't clean up the
# snapshots for you.  Mostly useful if you're paranoid when there
# is a data format change.
snapshot_before_compaction: false

# Whether or not a snapshot is taken of the data before keyspace truncation
# or dropping of column families. The STRONGLY advised default of true 
# should be used to provide data safety. If you set this flag to false, you will
# lose data on truncation or drop.
auto_snapshot: true

# When executing a scan, within or across a partition, we need to keep the
# tombstones seen in memory so we can return them to the coordinator, which
# will use them to make sure other replicas also know about the deleted rows.
# With workloads that generate a lot of tombstones, this can cause performance
# problems and even exhaust the server heap.
# (http://www.datastax.com/dev/blog/cassandra-anti-patterns-queues-and-queue-like-datasets)
# Adjust the thresholds here if you understand the dangers and want to
# scan more tombstones anyway.  These thresholds may also be adjusted at runtime
# using the StorageService mbean.
tombstone_warn_threshold: 1000
tombstone_failure_threshold: 100000

# Granularity of the collation index of rows within a partition.
# Increase if your rows are large, or if you have a very large
# number of rows per partition.  The competing goals are these:
#   1) a smaller granularity means more index entries are generated
#      and looking up rows within the partition by collation column
#      is faster
#   2) but, Cassandra will keep the collation index in memory for hot
#      rows (as part of the key cache), so a larger granularity means
#      you can cache more hot rows
column_index_size_in_kb: 64
column_index_auto_scale_threshold_in_kb: 1024

# Log WARN on any batch size exceeding this value. 5kb per batch by default.
# Caution should be taken on increasing the size of this threshold as it can lead to node instability.
batch_size_warn_threshold_in_kb: 5

# Number of simultaneous compactions to allow, NOT including
# validation "compactions" for anti-entropy repair.  Simultaneous
# compactions can help preserve read performance in a mixed read/write
# workload, by mitigating the tendency of small sstables to accumulate
# during a single long running compactions. The default is usually
# fine and if you experience problems with compaction running too
# slowly or too fast, you should look at
# compaction_throughput_mb_per_sec first.
#
# concurrent_compactors defaults to the smaller of (number of disks,
# number of cores), with a minimum of 2 and a maximum of 8.
# 
# If your data directories are backed by SSD, you should increase this
# to the number of cores.
#concurrent_compactors: 1

# Throttles compaction to the given total throughput across the entire
# system. The faster you insert data, the faster you need to compact in
# order to keep the sstable count down, but in general, setting this to
# 16 to 32 times the rate you are inserting data is more than sufficient.
# Setting this to 0 disables throttling. Note that this account for all types
# of compaction, including validation compaction.
compaction_throughput_mb_per_sec: 16

# When compacting, the replacement sstable(s) can be opened before they
# are completely written, and used in place of the prior sstables for
# any range that has been written. This helps to smoothly transfer reads 
# between the sstables, reducing page cache churn and keeping hot rows hot
sstable_preemptive_open_interval_in_mb: 50

# Throttles all outbound streaming file transfers on this node to the
# given total throughput in Mbps. This is necessary because Cassandra does
# mostly sequential IO when streaming data during bootstrap or repair, which
# can lead to saturating the network connection and degrading rpc performance.
# When unset, the default is 200 Mbps or 25 MB/s.
# stream_throughput_outbound_megabits_per_sec: 200

# Throttles all streaming file transfer between the datacenters,
# this setting allows users to throttle inter dc stream throughput in addition
# to throttling all network stream traffic as configured with
# stream_throughput_outbound_megabits_per_sec
# inter_dc_stream_throughput_outbound_megabits_per_sec:

# How long the coordinator should wait for read operations to complete
read_request_timeout_in_ms: 5000
# How long the coordinator should wait for seq or index scans to complete
range_request_timeout_in_ms: 10000
# How long the coordinator should wait for writes to complete
write_request_timeout_in_ms: 2000
# How long the coordinator should wait for counter writes to complete
counter_write_request_timeout_in_ms: 5000
# How long a coordinator should continue to retry a CAS operation
# that contends with other proposals for the same row
cas_contention_timeout_in_ms: 1000
# How long the coordinator should wait for truncates to complete
# (This can be much longer, because unless auto_snapshot is disabled
# we need to flush first so we can snapshot before removing the data.)
truncate_request_timeout_in_ms: 60000
# The default timeout for other, miscellaneous operations
request_timeout_in_ms: 10000

# Enable operation timeout information exchange between nodes to accurately
# measure request timeouts.  If disabled, replicas will assume that requests
# were forwarded to them instantly by the coordinator, which means that
# under overload conditions we will waste that much extra time processing 
# already-timed-out requests.
#
# Warning: before enabling this property make sure to ntp is installed
# and the times are synchronized between the nodes.
cross_node_timeout: false

# Enable socket timeout for streaming operation.
# When a timeout occurs during streaming, streaming is retried from the start
# of the current file. This _can_ involve re-streaming an important amount of
# data, so you should avoid setting the value too low.
# Default value is 0, which never timeout streams.
# streaming_socket_timeout_in_ms: 0

# phi value that must be reached for a host to be marked down.
# most users should never need to adjust this.
# phi_convict_threshold: 8

# endpoint_snitch -- Set this to a class that implements
# IEndpointSnitch.  The snitch has two functions:
# - it teaches Cassandra enough about your network topology to route
#   requests efficiently
# - it allows Cassandra to spread replicas around your cluster to avoid
#   correlated failures. It does this by grouping machines into
#   "datacenters" and "racks."  Cassandra will do its best not to have
#   more than one replica on the same "rack" (which may not actually
#   be a physical location)
#
# IF YOU CHANGE THE SNITCH AFTER DATA IS INSERTED INTO THE CLUSTER,
# YOU MUST RUN A FULL REPAIR, SINCE THE SNITCH AFFECTS WHERE REPLICAS
# ARE PLACED.
#
# Out of the box, Cassandra provides
#  - SimpleSnitch:
#    Treats Strategy order as proximity. This can improve cache
#    locality when disabling read repair.  Only appropriate for
#    single-datacenter deployments.
#  - GossipingPropertyFileSnitch
#    This should be your go-to snitch for production use.  The rack
#    and datacenter for the local node are defined in
#    cassandra-rackdc.properties and propagated to other nodes via
#    gossip.  If cassandra-topology.properties exists, it is used as a
#    fallback, allowing migration from the PropertyFileSnitch.
#  - PropertyFileSnitch:
#    Proximity is determined by rack and data center, which are
#    explicitly configured in cassandra-topology.properties.
#  - Ec2Snitch:
#    Appropriate for EC2 deployments in a single Region. Loads Region
#    and Availability Zone information from the EC2 API. The Region is
#    treated as the datacenter, and the Availability Zone as the rack.
#    Only private IPs are used, so this will not work across multiple
#    Regions.
#  - Ec2MultiRegionSnitch:
#    Uses public IPs as broadcast_address to allow cross-region
#    connectivity.  (Thus, you should set seed addresses to the public
#    IP as well.) You will need to open the storage_port or
#    ssl_storage_port on the public IP firewall.  (For intra-Region
#    traffic, Cassandra will switch to the private IP after
#    establishing a connection.)
#  - RackInferringSnitch:
#    Proximity is determined by rack and data center, which are
#    assumed to correspond to the 3rd and 2nd octet of each node's IP
#    address, respectively.  Unless this happens to match your
#    deployment conventions, this is best used as an example of
#    writing a custom Snitch class and is provided in that spirit.
#
# You can use a custom Snitch by setting this to the full class name
# of the snitch, which will be assumed to be on your classpath.
endpoint_snitch: SimpleSnitch

# controls how often to perform the more expensive part of host score
# calculation
dynamic_snitch_update_interval_in_ms: 100 
# controls how often to reset all host scores, allowing a bad host to
# possibly recover
dynamic_snitch_reset_interval_in_ms: 600000
# if set greater than zero, this will allow
# 'pinning' of replicas to hosts in order to increase cache capacity.
# The badness threshold will control how much worse the pinned host has to be
# before the dynamic snitch will prefer other replicas over it.  This is
# expressed as a double which represents a percentage.  Thus, a value of
# 0.2 means Cassandra would continue to prefer the static snitch values
# until the pinned host was 20% worse than the fastest.
dynamic_snitch_badness_threshold: 0.1

# request_scheduler -- Set this to a class that implements
# RequestScheduler, which will schedule incoming client requests
# according to the specific policy. This is useful for multi-tenancy
# with a single Cassandra cluster.
# NOTE: This is specifically for requests from the client and does
# not affect inter node communication.
# org.apache.cassandra.scheduler.NoScheduler - No scheduling takes place
# org.apache.cassandra.scheduler.RoundRobinScheduler - Round robin of
# client requests to a node with a separate queue for each
# request_scheduler_id. The scheduler is further customized by
# request_scheduler_options as described below.
request_scheduler: org.apache.cassandra.scheduler.NoScheduler

# Scheduler Options vary based on the type of scheduler
# NoScheduler - Has no options
# RoundRobin
#  - throttle_limit -- The throttle_limit is the number of in-flight
#                      requests per client.  Requests beyond 
#                      that limit are queued up until
#                      running requests can complete.
#                      The value of 80 here is twice the number of
#                      concurrent_reads + concurrent_writes.
#  - default_weight -- default_weight is optional and allows for
#                      overriding the default which is 1.
#  - weights -- Weights are optional and will default to 1 or the
#               overridden default_weight. The weight translates into how
#               many requests are handled during each turn of the
#               RoundRobin, based on the scheduler id.
#
# request_scheduler_options:
#    throttle_limit: 80
#    default_weight: 5
#    weights:
#      Keyspace1: 1
#      Keyspace2: 5

# request_scheduler_id -- An identifier based on which to perform
# the request scheduling. Currently the only valid option is keyspace.
# request_scheduler_id: keyspace

# Enable or disable inter-node encryption
# Default settings are TLS v1, RSA 1024-bit keys (it is imperative that
# users generate their own keys) TLS_RSA_WITH_AES_128_CBC_SHA as the cipher
# suite for authentication, key exchange and encryption of the actual data transfers.
# Use the DHE/ECDHE ciphers if running in FIPS 140 compliant mode.
# NOTE: No custom encryption options are enabled at the moment
# The available internode options are : all, none, dc, rack
#
# If set to dc cassandra will encrypt the traffic between the DCs
# If set to rack cassandra will encrypt the traffic between the racks
#
# The passwords used in these options must match the passwords used when generating
# the keystore and truststore.  For instructions on generating these files, see:
# http://download.oracle.com/javase/6/docs/technotes/guides/security/jsse/JSSERefGuide.html#CreateKeystore
#
server_encryption_options:
    internode_encryption: none
    keystore: conf/.keystore
    keystore_password: cassandra
    truststore: conf/.truststore
    truststore_password: cassandra
    # More advanced defaults below:
    # protocol: TLS
    # algorithm: SunX509
    # store_type: JKS
    # cipher_suites: [TLS_RSA_WITH_AES_128_CBC_SHA,TLS_RSA_WITH_AES_256_CBC_SHA,TLS_DHE_RSA_WITH_AES_128_CBC_SHA,TLS_DHE_RSA_WITH_AES_256_CBC_SHA,TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA,TLS_ECDHE_RSA_WITH_AES_256_CBC_SHA]
    # require_client_auth: false

# enable or disable client/server encryption.
client_encryption_options:
    enabled: false
    keystore: conf/.keystore
    keystore_password: cassandra
    # require_client_auth: false
    # Set trustore and truststore_password if require_client_auth is true
    # truststore: conf/.truststore
    # truststore_password: cassandra
    # More advanced defaults below:
    # protocol: TLS
    # algorithm: SunX509
    # store_type: JKS
    # cipher_suites: [TLS_RSA_WITH_AES_128_CBC_SHA,TLS_RSA_WITH_AES_256_CBC_SHA,TLS_DHE_RSA_WITH_AES_128_CBC_SHA,TLS_DHE_RSA_WITH_AES_256_CBC_SHA,TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA,TLS_ECDHE_RSA_WITH_AES_256_CBC_SHA]

# internode_compression controls whether traffic between nodes is
# compressed.
# can be:  all  - all traffic is compressed
#          dc   - traffic between different datacenters is compressed
#          none - nothing is compressed.
internode_compression: all

# Enable or disable tcp_nodelay for inter-dc communication.
# Disabling it will result in larger (but fewer) network packets being sent,
# reducing overhead from the TCP protocol itself, at the cost of increasing
# latency if you block for cross-datacenter responses.
inter_dc_tcp_nodelay: false
    
)apa";

namespace utils {
template<typename... Args>
inline std::basic_ostream<Args...> & operator<<(std::basic_ostream<Args...> & os, const utils::config_file::config_source & v) {
    typedef std::underlying_type<utils::config_file::config_source>::type type;
    return os << type(v);
}
}

namespace db {
template<typename... T, typename... Args>
inline std::basic_ostream<Args...> & operator<<(std::basic_ostream<Args...> & os, const db::config::named_value<T...> & v) {
    return os << v();
}
}

namespace {

void throw_on_error(const sstring& opt, const sstring& msg, std::optional<utils::config_file::value_status> status) {
    if (status != config::value_status::Invalid) {
        throw std::invalid_argument(msg + " : " + opt);
    }
}

} // anonymous namespace

SEASTAR_TEST_CASE(test_parse_yaml) {
    auto cfg_ptr = std::make_unique<config>();
    config& cfg = *cfg_ptr;

    cfg.read_from_yaml(cassandra_conf, throw_on_error);

    BOOST_CHECK_EQUAL(cfg.cluster_name(), "Test Cluster");
    BOOST_CHECK_EQUAL(cfg.cluster_name.is_set(), true);
    BOOST_CHECK_EQUAL(cfg.cluster_name.source(), utils::config_file::config_source::SettingsFile);


    BOOST_CHECK_EQUAL(cfg.compaction_throughput_mb_per_sec(), 16);
    BOOST_CHECK_EQUAL(cfg.compaction_throughput_mb_per_sec.is_set(), true);
    BOOST_CHECK_EQUAL(cfg.compaction_throughput_mb_per_sec.source(), utils::config_file::config_source::SettingsFile);

    /*
     * Horrible, unused, maybe invalid. Let's test it.
     *
    seed_provider:
        # Addresses of hosts that are deemed contact points.
        # Cassandra nodes use this list of hosts to find each other and learn
        # the topology of the ring.  You must change this if you are running
        # multiple nodes!
        - class_name: org.apache.cassandra.locator.SimpleSeedProvider
          parameters:
              # seeds is actually a comma-delimited list of addresses.
              # Ex: "<ip1>,<ip2>,<ip3>"
              - seeds: "127.0.0.1"
    */
    BOOST_CHECK_EQUAL(cfg.seed_provider.is_set(), true);
    BOOST_CHECK_EQUAL(cfg.seed_provider.source(), utils::config_file::config_source::SettingsFile);
    BOOST_CHECK_EQUAL(cfg.seed_provider().class_name, "org.apache.cassandra.locator.SimpleSeedProvider");

    const auto expected_seed_provider_params = std::unordered_map<sstring, sstring>({{"seeds", "127.0.0.1"}});
    BOOST_CHECK_EQUAL(cfg.seed_provider().parameters, expected_seed_provider_params);

    return make_ready_future<>();
}

SEASTAR_TEST_CASE(test_parse_broken) {
    auto cfg_ptr = std::make_unique<config>();
    config& cfg = *cfg_ptr;

    bool ok = false;

    // this should become an "unknown option" kind of error.
    cfg.read_from_yaml(R"foo(bork_bnork:
    apa
    ko
)foo", [&](auto& opt, auto& msg, auto status) {
        if (!status) { // unknown
            ok = true;
        }
    });

    BOOST_REQUIRE(ok);

    ok = false;

    // this should be a value parsing error.
    cfg.read_from_yaml(R"foo(commitlog_segment_size_in_mb: flaska
)foo", [&](auto& opt, auto& msg, auto status) {
        if (status && status != config::value_status::Invalid) { // option exists and is valid.
            ok = true;
        }
    });

    BOOST_REQUIRE(ok);

    return make_ready_future<>();
}

using ef = experimental_features_t::feature;
using features = std::vector<enum_option<experimental_features_t>>;

SEASTAR_TEST_CASE(test_parse_experimental_features_cdc) {
    auto cfg_ptr = std::make_unique<config>();
    config& cfg = *cfg_ptr;
    cfg.read_from_yaml("experimental_features:\n    - cdc\n", throw_on_error);
    BOOST_CHECK_EQUAL(cfg.experimental_features(), features{ef::UNUSED});
    BOOST_CHECK(cfg.check_experimental(ef::UNUSED));
    BOOST_CHECK(!cfg.check_experimental(ef::UDF));
    return make_ready_future();
}

SEASTAR_TEST_CASE(test_parse_experimental_features_unused) {
    auto cfg_ptr = std::make_unique<config>();
    config& cfg = *cfg_ptr;
    cfg.read_from_yaml("experimental_features:\n    - lwt\n", throw_on_error);
    BOOST_CHECK_EQUAL(cfg.experimental_features(), features{ef::UNUSED});
    BOOST_CHECK(cfg.check_experimental(ef::UNUSED));
    BOOST_CHECK(!cfg.check_experimental(ef::UDF));
    return make_ready_future();
}

SEASTAR_TEST_CASE(test_parse_experimental_features_udf) {
    auto cfg_ptr = std::make_unique<config>();
    config& cfg = *cfg_ptr;
    cfg.read_from_yaml("experimental_features:\n    - udf\n", throw_on_error);
    BOOST_CHECK_EQUAL(cfg.experimental_features(), features{ef::UDF});
    BOOST_CHECK(!cfg.check_experimental(ef::UNUSED));
    BOOST_CHECK(cfg.check_experimental(ef::UDF));
    return make_ready_future();
}

SEASTAR_TEST_CASE(test_parse_experimental_features_alternator_streams) {
    auto cfg_ptr = std::make_unique<config>();
    config& cfg = *cfg_ptr;
    cfg.read_from_yaml("experimental_features:\n    - alternator-streams\n", throw_on_error);
    BOOST_CHECK_EQUAL(cfg.experimental_features(), features{ef::UNUSED});
    BOOST_CHECK(cfg.check_experimental(ef::UNUSED));
    BOOST_CHECK(!cfg.check_experimental(ef::UDF));
    return make_ready_future();
}

SEASTAR_TEST_CASE(test_parse_experimental_features_broadcast_tables) {
    // broadcast-tables is a retired experimental feature: its name is still
    // recognized, but specifying it is rejected with a readable, fatal error
    // (rather than being silently ignored, like an ordinary parse error) so
    // operators notice they must remove it from their configuration, e.g.
    // after upgrading past its removal.
    auto cfg_ptr = std::make_unique<config>();
    config& cfg = *cfg_ptr;
    using value_status = utils::config_file::value_status;
    // The retired value escapes read_from_yaml as a dedicated exception; it is
    // not downgraded to a warning via the error handler.
    bool handler_called = false;
    auto handler = [&] (const sstring&, const sstring&, std::optional<value_status>) {
        handler_called = true;
    };
    try {
        cfg.read_from_yaml("experimental_features:\n    - broadcast-tables\n", handler);
        BOOST_FAIL("expected retired_config_value_error");
    } catch (const utils::retired_config_value_error& e) {
        const sstring msg = e.what();
        BOOST_REQUIRE_NE(msg.find("broadcast-tables"), msg.npos);
        BOOST_REQUIRE_NE(msg.find("has been removed"), msg.npos);
    }
    BOOST_CHECK(!handler_called);
    // The bad value aborts parsing of the whole list, so no feature is enabled.
    BOOST_CHECK(!cfg.check_experimental(ef::UNUSED));
    BOOST_CHECK(!cfg.check_experimental(ef::UDF));
    return make_ready_future();
}

SEASTAR_TEST_CASE(test_parse_experimental_features_keyspace_storage_options) {
    auto cfg_ptr = std::make_unique<config>();
    config& cfg = *cfg_ptr;
    cfg.read_from_yaml("experimental_features:\n    - keyspace-storage-options\n", throw_on_error);
    BOOST_CHECK_EQUAL(cfg.experimental_features(), features{ef::UNUSED});
    BOOST_CHECK(cfg.check_experimental(ef::UNUSED));
    BOOST_CHECK(!cfg.check_experimental(ef::UDF));
    return make_ready_future();
}

SEASTAR_TEST_CASE(test_parse_experimental_features_multiple) {
    auto cfg_ptr = std::make_unique<config>();
    config& cfg = *cfg_ptr;
    cfg.read_from_yaml("experimental_features:\n    - cdc\n    - lwt\n    - cdc\n", throw_on_error);
    BOOST_CHECK_EQUAL(cfg.experimental_features(), (features{ef::UNUSED, ef::UNUSED, ef::UNUSED}));
    BOOST_CHECK(cfg.check_experimental(ef::UNUSED));
    BOOST_CHECK(!cfg.check_experimental(ef::UDF));
    return make_ready_future();
}

SEASTAR_TEST_CASE(test_parse_experimental_features_invalid) {
    auto cfg_ptr = std::make_unique<config>();
    config& cfg = *cfg_ptr;
    using value_status = utils::config_file::value_status;
    cfg.read_from_yaml("experimental_features:\n    - invalidoptiontvaluedonotuse\n",
                       [&cfg] (const sstring& opt, const sstring& msg, std::optional<value_status> status) {
                           BOOST_REQUIRE_EQUAL(opt, "experimental_features");
                           BOOST_REQUIRE_NE(msg.find("line 2, column 7"), msg.npos);
                           BOOST_CHECK(!cfg.check_experimental(ef::UNUSED));
                           BOOST_CHECK(!cfg.check_experimental(ef::UDF));
                       });
    return make_ready_future();
}

SEASTAR_THREAD_TEST_CASE(test_object_storage_endpoint_region_from_environment) {
    tests::tmp_set_env region_env("AWS_DEFAULT_REGION", "us-east-1");
    auto ep = object_storage_endpoint_param::decode(YAML::Load("name: http://localhost:9000\n"));
    BOOST_REQUIRE(ep.is_s3_storage());
    BOOST_CHECK_EQUAL(ep.get_s3_storage().region, "us-east-1");
}

SEASTAR_THREAD_TEST_CASE(test_object_storage_endpoint_region_unresolvable) {
    tests::tmp_unset_env no_region_env("AWS_DEFAULT_REGION");
    // Neither source is available. The error has to name both of them, so that
    // the operator knows where to put the region.
    try {
        object_storage_endpoint_param::decode(YAML::Load("name: http://localhost:9000\n"));
        BOOST_FAIL("expected the missing region to be reported");
    } catch (const std::invalid_argument& e) {
        const sstring msg = e.what();
        BOOST_REQUIRE_NE(msg.find("aws_region"), msg.npos);
        BOOST_REQUIRE_NE(msg.find("AWS_DEFAULT_REGION"), msg.npos);
    }
}

SEASTAR_THREAD_TEST_CASE(test_object_storage_endpoint_region_empty) {
    // An empty region is the same broken state as an absent one - it signs
    // requests with an empty credential scope - so neither source may resolve
    // to it.
    {
        tests::tmp_unset_env no_region_env("AWS_DEFAULT_REGION");
        BOOST_REQUIRE_THROW(object_storage_endpoint_param::decode(
                YAML::Load("name: http://localhost:9000\naws_region: \"\"\n")),
            std::invalid_argument);
    }
    {
        tests::tmp_set_env empty_region_env("AWS_DEFAULT_REGION", "");
        BOOST_REQUIRE_THROW(object_storage_endpoint_param::decode(
                YAML::Load("name: http://localhost:9000\n")),
            std::invalid_argument);
    }
}

SEASTAR_THREAD_TEST_CASE(test_object_storage_endpoint_uri) {
    // With `uri` the name is the lookup key and the uri is the address.
    auto s3 = object_storage_endpoint_param::decode(
            YAML::Load("name: primary\nuri: https://s3.us-east-1.amazonaws.com\naws_region: us-east-1\n"));
    BOOST_REQUIRE(s3.is_s3_storage());
    BOOST_CHECK_EQUAL(s3.key(), "primary");
    BOOST_CHECK_EQUAL(s3.get_s3_storage().endpoint, "https://s3.us-east-1.amazonaws.com");
    BOOST_CHECK_MESSAGE(s3.to_json_string().contains("\"uri\": \"https://s3.us-east-1.amazonaws.com\""), s3.to_json_string());

    auto gs = object_storage_endpoint_param::decode(
            YAML::Load("name: primary\ntype: gs\nuri: https://storage.googleapis.com\n"));
    BOOST_REQUIRE(gs.is_gs_storage());
    BOOST_CHECK_EQUAL(gs.key(), "primary");
    BOOST_CHECK_EQUAL(gs.get_gs_storage().endpoint, "https://storage.googleapis.com");
    BOOST_CHECK_MESSAGE(gs.to_json_string().contains("\"uri\": \"https://storage.googleapis.com\""), gs.to_json_string());

    // Without `uri` the name stays the address, in both the URL and the host form.
    auto url = object_storage_endpoint_param::decode(
            YAML::Load("name: https://s3.us-east-1.amazonaws.com\naws_region: us-east-1\n"));
    BOOST_CHECK_EQUAL(url.key(), "https://s3.us-east-1.amazonaws.com");
    BOOST_CHECK_EQUAL(url.get_s3_storage().endpoint, "https://s3.us-east-1.amazonaws.com");
    auto host = object_storage_endpoint_param::decode(
            YAML::Load("name: s3.us-east-1.amazonaws.com\nport: 443\nhttps: true\naws_region: us-east-1\n"));
    BOOST_CHECK_EQUAL(host.key(), "s3.us-east-1.amazonaws.com");
    BOOST_CHECK_EQUAL(host.get_s3_storage().endpoint, "https://s3.us-east-1.amazonaws.com:443");

    // An S3 uri is a URL; the host form belongs to an entry with no uri.
    BOOST_REQUIRE_THROW(object_storage_endpoint_param::decode(
            YAML::Load("name: primary\nuri: s3.us-east-1.amazonaws.com\naws_region: us-east-1\n")),
        std::invalid_argument);

    // The scheme alone is not a URL the client can connect to.
    BOOST_REQUIRE_THROW(object_storage_endpoint_param::decode(
            YAML::Load("name: primary\nuri: \"https://\"\naws_region: us-east-1\n")),
        std::invalid_argument);

    // A GCS uri is a URL or `default`.
    auto gs_default = object_storage_endpoint_param::decode(YAML::Load("name: primary\ntype: gs\nuri: default\n"));
    BOOST_CHECK_EQUAL(gs_default.key(), "primary");
    BOOST_CHECK_EQUAL(gs_default.get_gs_storage().endpoint, "default");
    BOOST_REQUIRE_THROW(object_storage_endpoint_param::decode(
            YAML::Load("name: primary\ntype: gs\nuri: storage.googleapis.com\n")),
        std::invalid_argument);

    // An empty uri is not "no uri", for either type.
    BOOST_REQUIRE_THROW(object_storage_endpoint_param::decode(
            YAML::Load("name: primary\nuri: \"\"\naws_region: us-east-1\n")),
        std::invalid_argument);
    BOOST_REQUIRE_THROW(object_storage_endpoint_param::decode(
            YAML::Load("name: primary\ntype: gs\nuri: \"\"\n")),
        std::invalid_argument);
}

SEASTAR_THREAD_TEST_CASE(test_object_storage_endpoints_conflicting_settings_on_one_address) {
    // Entries with one address share a client. An entry that would build it differently is
    // skipped, as an entry that does not decode is, so its name does not exist.
    auto cfg_ptr = std::make_unique<config>();
    config& cfg = *cfg_ptr;
    cfg.read_from_yaml(R"yaml(
object_storage_endpoints:
  - name: first
    uri: https://s3.us-east-1.amazonaws.com
    aws_region: us-east-1
  - name: same
    uri: https://s3.us-east-1.amazonaws.com
    aws_region: us-east-1
  - name: other_region
    uri: https://s3.us-east-1.amazonaws.com
    aws_region: eu-west-1
  - name: https://s3.eu-west-1.amazonaws.com
    aws_region: eu-west-1
  - name: alias
    uri: https://s3.eu-west-1.amazonaws.com
    aws_region: eu-west-1
  - name: alias_other_region
    uri: https://s3.eu-west-1.amazonaws.com
    aws_region: us-east-1
)yaml", throw_on_error);
    auto names = cfg.object_storage_endpoints() | std::views::transform(&object_storage_endpoint_param::key) | std::ranges::to<std::vector>();
    // The address of an entry with no uri is its name, so it shares a client with its alias.
    const std::vector<std::string> expected{"first", "same", "https://s3.eu-west-1.amazonaws.com", "alias"};
    BOOST_CHECK_EQUAL_COLLECTIONS(names.begin(), names.end(), expected.begin(), expected.end());
}

SEASTAR_THREAD_TEST_CASE(test_object_storage_endpoint_list_is_strict) {
    tests::tmp_unset_env no_region_env("AWS_DEFAULT_REGION");
    auto parse = &object_storage_endpoint_param::parse_list;

    auto endpoints = parse(R"([{"name": "store", "uri": "https://s3.us-east-1.amazonaws.com", "aws_region": "us-east-1"},)"
                           R"( {"name": "archive", "type": "gs", "uri": "https://storage.googleapis.com"}])");
    BOOST_REQUIRE_EQUAL(endpoints.size(), 2);
    BOOST_CHECK_EQUAL(endpoints[0].key(), "store");
    BOOST_CHECK(endpoints[0].is_s3_storage());
    BOOST_CHECK_EQUAL(endpoints[1].key(), "archive");
    BOOST_CHECK(endpoints[1].is_gs_storage());
    BOOST_CHECK(parse("[]").empty());
    BOOST_CHECK_EQUAL(parse(R"([{"name": "default", "type": "gs", "credentials_file": "none"}])").size(), 1);
    BOOST_CHECK_EQUAL(parse(R"([{"name": "127.0.0.1", "port": 9000, "https": false, "aws_region": "us-east-1", "iam_role_arn": "arn"}])").size(), 1);

    // scylla.yaml skips an entry it cannot decode; here one bad entry fails the whole list.
    for (auto bad : {
            R"({"name": "store", "aws_region": "us-east-1"})",
            R"("store")",
            R"([{"name": "https://s3.us-east-1.amazonaws.com"}])",
            R"([{"name": "https://", "aws_region": "us-east-1"}])",
            R"([{"name": "not-an-address", "type": "gs"}])",
            R"([{"name": "store", "uri": "s3.us-east-1.amazonaws.com", "aws_region": "us-east-1"}])",
            R"([{"aws_region": "us-east-1"}])",
            R"([{"name": "store", "type": "gs", "uri": "default"}, {"name": "store", "type": "gs", "uri": "default"}])",
            R"([{"name": "a", "type": "gs", "uri": "default", "credentials_file": "/a"},)"
            R"( {"name": "b", "type": "gs", "uri": "default", "credentials_file": "/b"}])",
            R"([{"name": "store", "type": "gs")"}) {
        BOOST_CHECK_THROW(parse(bad), std::invalid_argument);
    }

    // The value is JSON, not the YAML that scylla.yaml takes, and a member has one JSON type.
    for (auto bad : {
            R"([{name: store, type: gs}])",
            R"([{'name': 'store'}])",
            R"([{"name":"store",},])",
            R"([{"name":"store"}] # comment)",
            R"([&a {"name":"x"}, *a])",
            R"([1] xyz)",
            R"({"name":"a","name":"b"})",
            R"([{"name": "store", "name": "store", "type": "gs", "uri": "default"}])",
            R"([{"name": null, "type": "gs", "uri": "default"}])",
            R"([{"name": 123, "type": "gs", "uri": "default"}])",
            R"([{"name": "127.0.0.1", "port": "9000", "aws_region": "us-east-1"}])",
            R"([{"name": "127.0.0.1", "port": 9000, "https": "false", "aws_region": "us-east-1"}])"}) {
        BOOST_CHECK_THROW(parse(bad), std::invalid_argument);
    }

    // scylla.yaml ignores a key it does not read; here it fails the list, with the entry and the key named.
    auto rejected_with = [&] (const char* list, std::string_view text) {
        BOOST_CHECK_EXCEPTION(parse(list), std::invalid_argument, [&] (const std::invalid_argument& e) {
            return std::string_view(e.what()).contains(text);
        });
    };
    rejected_with(R"([{"name": "store", "uri": "https://host", "aws_region": "us-east-1", "iam_role_arm": "arn"}])", "entry 0: unknown key iam_role_arm");
    rejected_with(R"([{"name": "store", "type": "gs", "uri": "default", "credentials_fil": "/a"}])", "entry 0: unknown key credentials_fil");
    rejected_with(R"([{"name": "a", "type": "gs", "uri": "default"}, {"name": "store", "type": "gs", "uri": "default", "aws_region": "us-east-1"}])",
            "entry 1: the key aws_region does not apply to an entry of type gs");
    rejected_with(R"([{"name": "store", "type": "gs", "uri": "default", "iam_role_arn": "arn"}])", "the key iam_role_arn does not apply");
    rejected_with(R"([{"name": "127.0.0.1", "type": "gs", "port": 9000}])", "the key port does not apply to an entry of type gs");
    rejected_with(R"([{"name": "127.0.0.1", "type": "gs", "https": true}])", "the key https does not apply to an entry of type gs");
    rejected_with(R"([{"name": "store", "uri": "https://host", "aws_region": "us-east-1", "credentials_file": "/a"}])",
            "the key credentials_file does not apply to an entry of type s3");
    rejected_with(R"([{"name": "store", "uri": "https://host", "port": 9000, "aws_region": "us-east-1"}])", "the key port does not apply to an entry whose address is a URL");
    rejected_with(R"([{"name": "store", "uri": "https://host", "https": true, "aws_region": "us-east-1"}])", "the key https does not apply to an entry whose address is a URL");
    rejected_with(R"([{"name": "https://host", "port": 9000, "aws_region": "us-east-1"}])", "the key port does not apply to an entry whose address is a URL");
    rejected_with(R"([{"name": "host", "port": 70000, "aws_region": "us-east-1"}])", "entry 0: the value of port is not in the range 1..65535");
    rejected_with(R"([{"name": "host", "port": 0, "aws_region": "us-east-1"}])", "the value of port is not in the range");
    rejected_with(R"([{"name": "", "uri": "https://host", "aws_region": "us-east-1"}])", "entry 0: the value of name is empty");
    rejected_with(R"([{"name": "", "type": "gs"}])", "entry 0: the value of name is empty");
    rejected_with(R"([{"name": "store", "type": "azure", "uri": "https://host"}])", "entry 0: the value of type is not s3 or gs");

    BOOST_CHECK_EQUAL(object_storage_endpoint_param::canonical_list_json(R"( [ {"name": "store",  "type": "gs", "uri": "default"} ] )"),
            R"([{"name":"store","type":"gs","uri":"default"}])");

    // The environment of the node that validates the list does not supply the region.
    tests::tmp_set_env region_env("AWS_DEFAULT_REGION", "us-east-1");
    BOOST_CHECK_THROW(parse(R"([{"name": "store", "uri": "https://s3.us-east-1.amazonaws.com"}])"), std::invalid_argument);
}

SEASTAR_THREAD_TEST_CASE(test_parse_object_storage_endpoints_one_entry_broken) {
    tests::tmp_unset_env no_region_env("AWS_DEFAULT_REGION");
    auto cfg_ptr = std::make_unique<config>();
    config& cfg = *cfg_ptr;

    // The first entry cannot resolve a region. It must cost its own endpoint
    // only - the correctly configured GCS entry below it has to survive.
    cfg.read_from_yaml(R"foo(object_storage_endpoints:
    - name: http://localhost:9000
    - name: https://storage.googleapis.com
      type: gs
)foo", throw_on_error);

    const auto& endpoints = cfg.object_storage_endpoints();
    BOOST_REQUIRE_EQUAL(endpoints.size(), 1);
    BOOST_CHECK(endpoints.front().is_gs_storage());
    BOOST_CHECK_EQUAL(endpoints.front().key(), "https://storage.googleapis.com");
}

// Parses a command line holding a single --object-storage-endpoints option
// into cfg, the way the Scylla executable does.
static void parse_object_storage_endpoints_option(config& cfg, const char* value) {
    namespace bpo = boost::program_options;
    auto opts = cfg.get_options_description();
    const char* argv[] = {"scylla", "--object-storage-endpoints", value};
    bpo::variables_map vm;
    bpo::store(bpo::parse_command_line(std::size(argv), argv, opts), vm);
    bpo::notify(vm);
}

SEASTAR_THREAD_TEST_CASE(test_object_storage_endpoints_command_line) {
    tests::tmp_unset_env no_region_env("AWS_DEFAULT_REGION");
    // Check that the option accepts a JSON list of endpoints.
    {
        auto cfg = std::make_unique<config>();
        parse_object_storage_endpoints_option(*cfg, R"foo([
            {"name": "http://localhost:9000", "type": "s3", "aws_region": "us-east-1"},
            {"name": "https://storage.googleapis.com", "type": "gs"}])foo");
        const auto& endpoints = cfg->object_storage_endpoints();
        BOOST_REQUIRE_EQUAL(endpoints.size(), 2);
        BOOST_REQUIRE(endpoints[0].is_s3_storage());
        BOOST_CHECK_EQUAL(endpoints[0].key(), "http://localhost:9000");
        BOOST_CHECK_EQUAL(endpoints[0].get_s3_storage().region, "us-east-1");
        BOOST_CHECK(endpoints[1].is_gs_storage());
        BOOST_CHECK_EQUAL(endpoints[1].key(), "https://storage.googleapis.com");
    }
    // Check that the option also accepts the list in YAML flow syntax.
    {
        auto cfg = std::make_unique<config>();
        parse_object_storage_endpoints_option(*cfg, "[{name: http://localhost:9000, aws_region: us-west-1}]");
        const auto& endpoints = cfg->object_storage_endpoints();
        BOOST_REQUIRE_EQUAL(endpoints.size(), 1);
        BOOST_REQUIRE(endpoints[0].is_s3_storage());
        BOOST_CHECK_EQUAL(endpoints[0].key(), "http://localhost:9000");
        BOOST_CHECK_EQUAL(endpoints[0].get_s3_storage().region, "us-west-1");
    }
    // Check that a value which isn't a list of endpoints is reported as a
    // command-line error, and leaves the option unset.
    for (const char* bad : {R"foo({"name": "http://localhost:9000", "aws_region": "us-east-1"})foo",
                            "[{unclosed", ""}) {
        auto cfg = std::make_unique<config>();
        BOOST_REQUIRE_THROW(parse_object_storage_endpoints_option(*cfg, bad), boost::program_options::error);
        BOOST_CHECK(cfg->object_storage_endpoints().empty());
    }
}

// A validator sees the current value, the new one and the source of each write, and a
// write it refuses leaves the value as it was. Allowed values are checked the same way.
SEASTAR_THREAD_TEST_CASE(test_named_value_validator) {
    using utils::config_file;
    using source = config_file::config_source;
    config_file file;

    config_file::named_value<sstring> mode(&file, "mode", config_file::value_status::Used, "a", "", {"a", "b"});
    mode("b");
    BOOST_REQUIRE_THROW(mode("c"), std::invalid_argument);
    BOOST_CHECK_EQUAL(mode(), "b");

    std::vector<std::tuple<sstring, sstring, source>> writes;
    config_file::named_value<sstring> name(&file, "name", config_file::liveness::LiveUpdate, config_file::value_status::Used, "first", "",
            [&writes] (const sstring& current, const sstring& next, source src) {
                writes.emplace_back(current, next, src);
                if (next == "refused") {
                    throw std::invalid_argument("refused");
                }
            });
    name("second", source::CQL);
    BOOST_REQUIRE_THROW(name("refused", source::API), std::invalid_argument);
    BOOST_CHECK_EQUAL(name(), "second");
    BOOST_REQUIRE_EQUAL(writes.size(), 2);
    BOOST_CHECK(writes[0] == std::make_tuple(sstring("first"), sstring("second"), source::CQL));
    BOOST_CHECK(writes[1] == std::make_tuple(sstring("second"), sstring("refused"), source::API));
}

// An entry that keeps its name, or its address under another name, can change only its
// credentials: the client of an address serves the sstables open through it, and S3 signs
// requests for the region of the bucket.
SEASTAR_THREAD_TEST_CASE(test_object_storage_endpoints_update_changes_only_credentials) {
    tests::tmp_unset_env no_region_env("AWS_DEFAULT_REGION");
    auto list = &object_storage_endpoint_param::parse_list;
    const auto current = list(R"([{"name": "store", "uri": "https://s3.us-east-1.amazonaws.com", "aws_region": "us-east-1"},)"
                              R"( {"name": "archive", "type": "gs", "uri": "https://storage.googleapis.com"}])");
    auto check = [&] (std::string_view next) {
        object_storage_endpoint_param::check_update(current, list(next));
    };

    check(R"([{"name": "store", "uri": "https://s3.us-east-1.amazonaws.com", "aws_region": "us-east-1"}])");
    check(R"([{"name": "store", "uri": "https://s3.us-east-1.amazonaws.com", "aws_region": "us-east-1", "iam_role_arn": "arn:aws:iam::1:role/r"},)"
          R"( {"name": "archive", "type": "gs", "uri": "https://storage.googleapis.com", "credentials_file": "none"},)"
          R"( {"name": "alias", "uri": "https://s3.us-east-1.amazonaws.com", "aws_region": "us-east-1", "iam_role_arn": "arn:aws:iam::1:role/r"},)"
          R"( {"name": "new", "uri": "https://s3.eu-west-1.amazonaws.com", "aws_region": "eu-west-1"}])");

    for (auto next : {
            R"([{"name": "store", "uri": "https://s3.us-east-1.amazonaws.com", "aws_region": "eu-west-1"}])",
            R"([{"name": "store", "uri": "https://s3.eu-west-1.amazonaws.com", "aws_region": "us-east-1"}])",
            R"([{"name": "store", "type": "gs", "uri": "https://s3.us-east-1.amazonaws.com"}])",
            R"([{"name": "archive", "type": "gs", "uri": "https://storage.example.com"}])",
            R"([{"name": "alias", "uri": "https://s3.us-east-1.amazonaws.com", "aws_region": "eu-west-1"}])"}) {
        BOOST_REQUIRE_THROW(check(next), std::invalid_argument);
    }
}

// A reload of scylla.yaml or an UPDATE of system.config that changes more than the credentials
// of an endpoint is refused and leaves the value as it was.
SEASTAR_THREAD_TEST_CASE(test_object_storage_endpoints_live_update_changes_only_credentials) {
    tests::tmp_unset_env no_region_env("AWS_DEFAULT_REGION");
    auto cfg_ptr = std::make_unique<config>();
    config& cfg = *cfg_ptr;
    auto yaml = [] (std::string_view region, std::string_view role) {
        return seastar::format("object_storage_endpoints:\n"
                               "  - name: store\n"
                               "    uri: https://s3.us-east-1.amazonaws.com\n"
                               "    aws_region: {}\n"
                               "    iam_role_arn: {}\n", region, role);
    };
    auto store = [&] {
        BOOST_REQUIRE_EQUAL(cfg.object_storage_endpoints().size(), 1);
        return cfg.object_storage_endpoints().front().get_s3_storage();
    };
    cfg.read_from_yaml(yaml("us-east-1", "first"), throw_on_error);

    std::vector<sstring> errors;
    cfg.read_from_yaml(yaml("eu-west-1", "first"), [&] (const sstring&, const sstring& msg, std::optional<utils::config_file::value_status>) {
        errors.push_back(msg);
    });
    BOOST_REQUIRE_EQUAL(errors.size(), 1);
    BOOST_CHECK_NE(errors[0].find("changes its type, address or region"), sstring::npos);
    BOOST_CHECK_EQUAL(store().region, "us-east-1");

    cfg.read_from_yaml(yaml("us-east-1", "second"), throw_on_error);
    BOOST_CHECK_EQUAL(store().iam_role_arn, "second");

    BOOST_REQUIRE_THROW(cfg.object_storage_endpoints.set_value(
            R"([{"name": "store", "uri": "https://s3.us-east-1.amazonaws.com", "aws_region": "eu-west-1"}])",
            utils::config_file::config_source::CQL), std::invalid_argument);
    BOOST_CHECK_EQUAL(store().region, "us-east-1");
}

// Checks that a config that isn't broadcast to all shards can be used on a
// shard other than 0, even after another config was broadcast on that shard.
SEASTAR_THREAD_TEST_CASE(test_config_not_broadcast_on_other_shard) {
    if (this_smp_shard_count() < 2) {
        return;
    }
    auto broadcast_cfg = std::make_unique<config>();
    broadcast_cfg->broadcast_to_all_shards().get();
    smp::submit_to(1, [] {
        auto cfg = std::make_unique<config>();
        cfg->data_file_directories.set({"/some/dir"});
        BOOST_REQUIRE_EQUAL(cfg->data_file_directories(), std::vector<sstring>{"/some/dir"});
    }).get();
}

// An explicit native_transport_listen_backlog is used as is, whatever the
// shard count and even above somaxconn.
SEASTAR_THREAD_TEST_CASE(test_listen_backlog_explicit) {
    using cql_transport::compute_listen_backlog;
    BOOST_REQUIRE_EQUAL(compute_listen_backlog(1000, 1, 4096), 1000u);
    BOOST_REQUIRE_EQUAL(compute_listen_backlog(50, 90, 4096), 50u);
    BOOST_REQUIRE_EQUAL(compute_listen_backlog(10000, 90, 4096), 10000u);
}

// The default is 64 per shard, but never below 100. Reproduces SCYLLADB-6181.
SEASTAR_THREAD_TEST_CASE(test_listen_backlog_default_scales_with_shards) {
    using cql_transport::compute_listen_backlog;
    BOOST_REQUIRE_EQUAL(compute_listen_backlog(0, 1, 4096), 100u);
    BOOST_REQUIRE_EQUAL(compute_listen_backlog(0, 2, 4096), 128u);
    BOOST_REQUIRE_EQUAL(compute_listen_backlog(0, 16, 4096), 1024u);
}

// somaxconn caps the default, including below the floor of 100, and is the
// only cap: without it the default keeps growing with the shard count.
SEASTAR_THREAD_TEST_CASE(test_listen_backlog_default_capped_at_somaxconn) {
    using cql_transport::compute_listen_backlog;
    BOOST_REQUIRE_EQUAL(compute_listen_backlog(0, 90, 4096), 4096u);
    BOOST_REQUIRE_EQUAL(compute_listen_backlog(0, 8, 128), 128u);
    BOOST_REQUIRE_EQUAL(compute_listen_backlog(0, 1, 64), 64u);
    BOOST_REQUIRE_EQUAL(compute_listen_backlog(0, 90, 65535), 5760u);
    BOOST_REQUIRE_EQUAL(compute_listen_backlog(0, 90, 0), 5760u);
}

// A configured value that doesn't fit listen()'s int is rejected.
SEASTAR_THREAD_TEST_CASE(test_listen_backlog_too_large) {
    using cql_transport::compute_listen_backlog;
    const uint32_t int_max = std::numeric_limits<int>::max();
    BOOST_REQUIRE_EQUAL(compute_listen_backlog(int_max, 1, 4096), int_max);
    BOOST_REQUIRE_THROW(compute_listen_backlog(int_max + 1, 1, 4096), std::invalid_argument);
}

// The db::config overload uses native_transport_listen_backlog.
SEASTAR_THREAD_TEST_CASE(test_listen_backlog_from_config) {
    auto cfg = std::make_unique<config>();
    cfg->native_transport_listen_backlog.set(1000u);
    BOOST_REQUIRE_EQUAL(cql_transport::compute_listen_backlog(*cfg), 1000u);
}
