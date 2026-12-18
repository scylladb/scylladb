Dropped (or truncated) Table (or keyspace) and Disk Space is not Reclaimed 
==========================================================================

This troubleshooting guide describes what to do when ScyllaDB keeps using disk space after a table or keyspaces are dropped or truncated.

Problem
^^^^^^^

When performing a ``DROP`` or ``TRUNCATE`` operation on a table or keyspace, disk usage is not seen to be reduced.
Usually this is verified by using an external utility like the ``du`` Linux command.
This is caused by the fact that by default, ScyllaDB creates a snapshot of every dropped or truncated table. Space won't be reclaimed until the snapshot is removed.

Solution
^^^^^^^^

Snapshots are stored locally on each node, so run the following steps on every node in the cluster.

#. Run :doc:`nodetool listsnapshots </operating-scylla/nodetool-commands/listsnapshots>` to find the snapshot. Snapshots of dropped tables are also listed.
#. Run :doc:`nodetool clearsnapshot </operating-scylla/nodetool-commands/clearsnapshot>` to remove the snapshot.

   * If you dropped or truncated a table and its keyspace still exists, run:

     .. code-block:: shell

        nodetool clearsnapshot -t <snapshot_name> <keyspace_name>

   * If you dropped an entire keyspace, run the command without the keyspace name,
     because ``nodetool`` rejects the name of a keyspace that does not exist:

     .. code-block:: shell

        nodetool clearsnapshot -t <snapshot_name>

     Each table's snapshot usually has a different name, which starts with ``pre-drop-``.
     Run the command once for each of these names that ``nodetool listsnapshots`` shows for the keyspace.

   .. caution:: ``nodetool clearsnapshot -t`` removes every snapshot with the given name: in the given keyspace,
      or in all keyspaces if you omit the keyspace name. Before you run it, check in the ``nodetool listsnapshots``
      output that only the snapshots you want to remove have that name.

Snapshots taken on ``DROP`` or ``TRUNCATE`` are also removed automatically when they expire.
The expiration time is controlled by the ``auto_snapshot_ttl`` option in ``/etc/scylla/scylla.yaml``,
which is set to ``864000`` seconds (10 days) in the default ``scylla.yaml``. If the option is not set, the default is ``0``,
which means that snapshots never expire. ``nodetool listsnapshots`` shows when each snapshot expires.

If the node restarts before a snapshot expires, the snapshot is not removed automatically.
Remove it with ``nodetool clearsnapshot``.

Taking snapshots on ``DROP`` and ``TRUNCATE`` is controlled by the ``auto_snapshot`` option in ``/etc/scylla/scylla.yaml``, which is set to ``true`` by default.
Both options can be updated without restarting the node. See :doc:`Configuration Parameters </reference/configuration-parameters>`.

.. warning:: If you set ``auto_snapshot`` to ``false``, you cannot recover data lost because a table or keyspace was dropped or truncated by mistake.

.. caution:: Do not remove snapshot files with the ``rm`` Linux utility. Use ``nodetool``. See :doc:`ScyllaDB Snapshots </kb/snapshots>` for details.
