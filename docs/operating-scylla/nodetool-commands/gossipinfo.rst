Nodetool gossipinfo
===================

**gossipinfo** - Shows the gossip information for the cluster.

The command prints the information that the node you run it on has received from every node in the cluster via
:doc:`gossip </kb/gossip>`. Use it for troubleshooting, for example, to check if all nodes have the same schema version
or support the same cluster features. To check the state of the nodes in your cluster, use :doc:`nodetool status </operating-scylla/nodetool-commands/status>`.

The output describes nodes, not data distribution. It does not include information about :doc:`tablets </architecture/tablets>`.

For example:

.. code-block:: shell

   nodetool gossipinfo

Example output (the fields may differ depending on the ScyllaDB version):

.. code-block:: shell

   /172.17.0.2
     generation:1525599034
     heartbeat:229478
     SUPPORTED_FEATURES:RANGE_TOMBSTONES,LARGE_PARTITIONS,COUNTERS,DIGEST_MULTIPARTITION_READ,CORRECT_COUNTER_ORDER,SCHEMA_TABLES_V3,CORRECT_NON_COMPOUND_RANGE_TOMBSTONES
     RPC_ADDRESS:172.17.0.2
     NET_VERSION:0
     SCHEMA_TABLES_VERSION:3
     DC:datacenter1
     CACHE_HITRATES:cycling.race_times:0.000000;system_traces.node_slow_log_time_idx:0.000000;system_traces.node_slow_log:0.000000;system_traces.events:0.000000;system_traces.sessions_time_idx:0.000000;nba.omg:0.000000;system_traces.sessions:0.000000;nba.race_times:0.000000;
     RACK:rack1
     LOAD:1.05442e+06
     RELEASE_VERSION:3.0.8
     SCHEMA:cd38cba0-57e1-35c7-a845-ebb02070d13b
     HOST_ID:01df8fc9-ddc4-4179-ab4c-a1b2223ad84e
     STATUS:NORMAL,983672177588923514

The following table describes the fields that are the most useful for troubleshooting. The remaining fields are used internally by ScyllaDB.

.. list-table::
   :widths: 30 70
   :header-rows: 1

   * - Field
     - Description
   * - ``generation``
     - A number that increases each time the node is started.
   * - ``heartbeat``
     - A number that keeps increasing while the node is running.
   * - ``STATUS``
     - The gossip status of the node: ``NORMAL`` (followed by a token) or ``shutdown,true`` if the node was shut down.
   * - ``RELEASE_VERSION``
     - The Apache Cassandra version that ScyllaDB reports for compatibility. It is not the ScyllaDB version.
   * - ``SUPPORTED_FEATURES``
     - The cluster features supported by the node.
   * - ``SCHEMA``
     - The schema version. It should be the same on all nodes.
   * - ``HOST_ID``
     - The unique identifier of the node.
   * - ``DC``
     - The datacenter the node belongs to.
   * - ``RACK``
     - The rack the node belongs to.
   * - ``SHARD_COUNT``
     - The number of shards on the node.
   * - ``LOAD``
     - The disk space used by the data on the node, in bytes.
   * - ``RPC_READY``
     - Whether the node is ready to accept CQL connections: ``1`` (ready) or ``0`` (not ready).

.. include:: nodetool-index.rst
