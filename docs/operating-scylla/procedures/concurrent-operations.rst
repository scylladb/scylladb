=====================================
Running Operations Concurrently
=====================================

This page describes which operational procedures you can run at the same time
in a ScyllaDB cluster, and what happens when you start an operation while
another one is in progress.

ScyllaDB handles most conflicts automatically: when two operations cannot run
together, the second one is queued and starts once the first one completes.
Some combinations are safe but not recommended, because they compete for disk,
CPU, and network resources and slow each other down.

The tables use the following values:

* **Yes** - The operations can run at the same time.
* **Queued** - ScyllaDB starts the second operation automatically after the
  first one completes. You do not need to wait before issuing the request.
* **Not recommended** - The operations can run at the same time, but doing so
  affects performance, delays one of the operations, or stops one of them.
  See the notes for each combination.
* **Rejected** - ScyllaDB returns an error.

Topology Operations
-------------------

Topology operations are: adding a node (bootstrap), decommissioning a node,
removing a node, replacing a node, and rebuilding a node. They are coordinated
by the topology coordinator, which runs them one at a time and queues any
additional requests.

.. list-table::
   :widths: 30 20 50
   :header-rows: 1

   * - Combination
     - Can run concurrently?
     - Notes
   * - Topology operation + another topology operation
     - Queued
     - Topology operations run one at a time. See the exceptions below.
   * - Decommission + decommission, removenode + removenode
     - Yes (tablets)
     - For tablet-based keyspaces, tablets are migrated away from all the
       nodes being decommissioned or removed in parallel. The vnode-based part
       of the operations is then run one at a time.

       When you remove more than one dead node, add the other dead nodes to the
       ignore list of each ``nodetool removenode`` request. Otherwise, the request
       is rejected because another node is down.
       See :doc:`nodetool decommission </operating-scylla/nodetool-commands/decommission>`
       and :doc:`nodetool removenode </operating-scylla/nodetool-commands/removenode>`.
   * - Replace + replace
     - Queued
     - You can start more than one replacing node without waiting for the
       previous replace to complete, but ScyllaDB replaces the nodes one at a time.

       When you replace more than one dead node, add the other dead nodes to the
       ignore list of each replacing node. Otherwise, the replace is rejected
       because another node is down.
       See :doc:`Replace a Dead Node </operating-scylla/procedures/cluster-management/replace-dead-node>`.
   * - Removenode of the same node twice
     - Rejected
     - The second request fails, for example with ``Concurrent request for removal already in progress``
       or ``node <id> is in 'removing' state. Wait for it to be in 'normal' state``.
   * - Topology operation + tablet migration (load balancing)
     - Queued
     - When a topology operation is requested, ScyllaDB stops starting new tablet
       migrations, waits for the ongoing ones to complete, and then runs the
       topology operation. Load balancing resumes afterwards.

       Adding a node is an exception: ScyllaDB starts adding the node without
       waiting for the ongoing tablet migrations to complete. The migrations
       continue after the node is added.
   * - Topology operation + schema change
     - Yes
     - Schema changes and topology changes are both managed by Raft and are
       safe to run at the same time.
   * - Topology operation + ``ALTER KEYSPACE`` changing the replication factor of a tablet-based keyspace
     - Queued
     - The RF change is executed by the topology coordinator, one at a time with topology operations.
   * - Topology operation + ``TRUNCATE`` of a tablet-based table
     - Queued
     - Truncate is executed by the topology coordinator, one at a time with topology operations.
   * - Topology operation + cleanup
     - Rejected
     - ``nodetool cleanup`` fails with ``Can not perform cleanup operation when topology changes``
       on a node that gains token ranges in the running topology operation.
       After you add a node, run ``nodetool cleanup`` on the other nodes, as described in
       :doc:`Adding a New Node Into an Existing ScyllaDB Cluster </operating-scylla/procedures/cluster-management/add-node-to-cluster>`.
       Before a node is decommissioned or removed, ScyllaDB runs any pending cleanup automatically.
       Cleanup is not needed for tablet-based keyspaces.
   * - Cleanup + topology operation
     - Not recommended
     - Do not start a topology operation while ``nodetool cleanup`` is running.
       Wait for the cleanup to complete.

Repair
------

.. list-table::
   :widths: 30 20 50
   :header-rows: 1

   * - Combination
     - Can run concurrently?
     - Notes
   * - Repair of tablet-based tables + topology operation
     - Queued
     - When a topology operation is requested, ScyllaDB waits for the ongoing
       tablet repairs to complete, runs the topology operation, and then
       continues the repair.

       Adding a node is an exception: ScyllaDB starts adding the node without
       waiting for the ongoing tablet repairs to complete. The repair continues
       after the node is added.
   * - Repair of tablet-based tables + tablet migration
     - Yes
     - A tablet is never repaired and migrated at the same time. ScyllaDB
       coordinates both per tablet.
   * - Repair of vnode-based tables + topology operation
     - Not recommended
     - A topology operation aborts running repairs of vnode-based tables.
       Run the repair again after the topology operation completes.
   * - Repair + compaction operations (major compaction, cleanup, scrub, upgradesstables)
     - Not recommended
     - Safe, but both operations compete for disk and CPU resources.
   * - Repair of vnode-based tables + schema change
     - Not recommended
     - Repairs that run during schema changes (``CREATE``, ``DROP``, ``TRUNCATE``,
       ``ALTER``) are likely to fail. Run the schema change after the repair completes.
       See :doc:`nodetool repair </operating-scylla/nodetool-commands/repair>`.

Compaction Operations
---------------------

Compaction operations triggered by the user are: major compaction
(``nodetool compact``), cleanup (``nodetool cleanup``), scrub (``nodetool scrub``),
and ``nodetool upgradesstables``.

.. list-table::
   :widths: 30 20 50
   :header-rows: 1

   * - Combination
     - Can run concurrently?
     - Notes
   * - Compaction operation + another compaction operation on the same table
     - Not recommended
     - Run these operations on a table one at a time, and wait for each one to
       complete before you start the next one. Depending on the operations,
       the second one may wait, may be rejected, or may stop the operation that
       is already running. For example, a scrub or ``nodetool upgradesstables``
       stops a running major compaction of the same table.
   * - Major compaction, scrub, or upgradesstables + topology operation
     - Not recommended
     - Safe, but both operations compete for disk and CPU resources.

Backup and Restore with ScyllaDB Manager
----------------------------------------

ScyllaDB Manager does not allow running a restore task at the same time as
backup or repair tasks. See
`Interference with backup and repair tasks <https://manager.docs.scylladb.com/stable/restore/index.html#interference-with-backup-and-repair-tasks>`_
in the ScyllaDB Manager documentation.
