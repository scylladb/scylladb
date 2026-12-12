.. _nodetool-cleanup-cmd:

Nodetool cleanup
================
**cleanup** ``[<keyspace> <tablename ...>]``- triggers the immediate removal of data from node(s) that "lose" part of their token range due to a range movement operation (node addition or node replacement).

You should run nodetool cleanup whenever you scale-out (expand) your cluster, and new nodes are added to the same DC. The scale out process causes the token ring to get re-distributed. As a result, some of the nodes will have replicas for tokens that they are no longer responsible for. The cleanup operation deletes these replicas.

Why cleanup is needed
---------------------

The main purpose of cleanup is to prevent data resurrection. Freeing up disk space is a secondary, though also important, benefit.

Consider the following scenario:

#. A write W1 is stored on node N1.
#. You add a new node, Nx. N1 no longer owns W1, but if you don't run cleanup, W1 stays on N1.
#. Later, W1 is deleted, and the tombstone that marks the deletion is garbage-collected.
#. Later still, you remove Nx from the cluster, and the ownership of W1 returns to N1.
#. Because the tombstone no longer exists, the old copy of W1 on N1 becomes the latest value, and the deleted data is resurrected.

Cleanup ensures that no stale data remains on nodes after token ranges move. To prevent data resurrection, complete cleanup after you add nodes and before any node is decommissioned or removed.

Cleanup and topology operations
-------------------------------

An ongoing cleanup blocks all topology operations. If you start a topology operation, such as decommissioning or adding a node, while cleanup is running, the operation waits until cleanup finishes. Don't plan topology changes for the time when cleanup runs.

Usage notes
-----------

- An optional keyspace and column family (table) can be specified to restrict the cleanup action. 
- If no keyspace is specified, it will perform cleanup in all keyspaces
- There is no need to run cleanup when nodes are being removed permanently
- Cleanup applies only to vnode-based keyspaces. Tablet keyspaces are cleaned up automatically and are skipped.

For example:

To clean up the data of a specific node and specific keyspace, use this command:

.. code-block:: shell

   nodetool -h <host name> cleanup <keyspace>

To clean up entire cluster see :doc:`nodetool cluster cleanup </operating-scylla/nodetool-commands/cluster/cleanup/>`

.. warning::

   Make sure there are no topology changes before running cleanup. To validate, run ``nodetool status``, all nodes should be in status Up Normal (``UN``).

.. include:: nodetool-index.rst
