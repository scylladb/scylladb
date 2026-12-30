Nodetool cluster clearsnapshot
==============================

**cluster clearsnapshot** ``-t <tag> [--nowait] [<keyspace> <table>]`` - Clears the cluster snapshot with the given tag: the snapshot directories of its local tables, the bucket references of its tables on object storage, and its entries in the snapshot catalog.

Snapshots of tables on object storage exist as bucket references and snapshot catalog entries rather than per-node snapshot directories, so they are cleared with this command rather than with the per-node :doc:`clearsnapshot </operating-scylla/nodetool-commands/clearsnapshot>`. Data still referenced by another snapshot or by a live table is kept. A table or keyspace that was dropped after the snapshot was taken is cleared like a live one. Local tables covered by the same snapshot have their snapshot directories removed on every node, so one command clears a snapshot spanning both storage kinds. The directories are removed by tag: a snapshot taken on those nodes with the per-node :doc:`snapshot </operating-scylla/nodetool-commands/snapshot>` under the same tag is removed as well.

A backup of the snapshot taken with :doc:`cluster backup </operating-scylla/nodetool-commands/cluster/backup>` is kept, whether it was uploaded from local tables or made in place in the bucket of tables on object storage, and can still be restored. A snapshot that failed before completion leaves catalog entries and bucket references behind without a committed snapshot; this command clears them as well. The command is rejected while a snapshot of the tag is in progress, and while a backup of the tag started on the same node is in progress. It is also rejected during a rolling upgrade, until every node supports it.

The snapshot directories are removed on every node of the cluster, so the command fails while a node is down, unless the node is :doc:`excluded </operating-scylla/nodetool-commands/excludenode>`.

The node that runs the command releases the bucket references itself. It must have the object storage endpoint of every keyspace of the snapshot configured, and be able to reach it. Run the command on a node of a datacenter the keyspace is replicated to.

A cluster snapshot taken with ScyllaDB 2026.4 or earlier has only local tables, so it has no bucket references. For such a snapshot the command removes the snapshot directories and leaves the snapshot catalog entries to expire, 3 days after the snapshot was taken. Once they expired the command does not know the tag: remove the directories with the per-node :doc:`clearsnapshot </operating-scylla/nodetool-commands/clearsnapshot>`.

Given a keyspace and a table, the command clears that table alone: its snapshot directories, its bucket references and its entries in the snapshot catalog. The snapshot keeps its other tables, and a backup of the table is kept, as with a clear of the whole snapshot. Clearing the last table of a snapshot clears the whole snapshot. Use :doc:`cluster listsnapshots </operating-scylla/nodetool-commands/cluster/listsnapshots>` to see the tables of a snapshot. Clearing one table is rejected for a snapshot taken with ScyllaDB 2026.4 or earlier, whose tables are not recorded, and during a rolling upgrade until every node supports it.

  For example:

  ::

     nodetool cluster clearsnapshot -t <tag>
     nodetool cluster clearsnapshot -t <tag> <keyspace> <table>

The command starts a task and waits for its completion. With ``--nowait`` it prints the task id and returns immediately; use the ``task`` subcommands to manage the task. A clear of the whole snapshot that fails midway can be run again with the same options, it picks up what is left. A clear of one table that fails midway leaves the snapshot unusable, with no record of the table it was clearing: clearing one table of it is then rejected, and only a clear of the whole snapshot removes it.
