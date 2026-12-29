=======================================================
How to Safely Reduce the Replication Factor
=======================================================

A replication factor (RF) is configured per keyspace. To reduce the RF, run
the :ref:`ALTER KEYSPACE <alter-keyspace-statement>` statement with a lower RF.

In each ``ALTER KEYSPACE`` statement, list every datacenter (DC) of the
keyspace, including the DCs whose RF doesn't change. In a keyspace with
:ref:`tablets disabled <rf-decrease-vnodes>`, a DC that the statement omits
loses its replicas without an error. If your keyspace has tablets disabled, you
must stop client writes and run repair *before* you run ``ALTER KEYSPACE``. See
:ref:`Reducing the RF in Keyspaces with Tablets Disabled <rf-decrease-vnodes>`.

To stop replicating a keyspace to a DC, while the DC continues to exist, set
the RF in that DC to 0. If the keyspace uses a rack list, set it to an empty
list (``[]``). Make sure that at least one other DC keeps replicas of the
keyspace. Setting the RF to 0 in all DCs removes all the keyspace's data.

.. _rf-decrease-tablets:

Reducing the RF in Tablets-based Keyspaces
-------------------------------------------------

In tablets-based keyspaces, we recommend specifying the RF as a
:ref:`rack list <rack_list_rf>`. For example, to reduce the RF of the ``nba``
keyspace in the ``dc1`` DC from 3 to 2, remove the ``RAC3`` rack from the list:

.. code-block:: cql

   ALTER KEYSPACE nba WITH replication = { 'class' : 'NetworkTopologyStrategy', 'dc1' : ['RAC1', 'RAC2'], 'dc2' : ['RAC4', 'RAC5', 'RAC6']};

If the keyspace uses a numerical RF, specify a lower number:

.. code-block:: cql

   ALTER KEYSPACE nba WITH replication = { 'class' : 'NetworkTopologyStrategy', 'dc1' : 2, 'dc2' : 3};

If a keyspace has tablets enabled (the default), reducing the RF does not
impact data consistency in the cluster, and you don't need to run repair or
cleanup.

When you reduce the RF, ScyllaDB removes the surplus tablet replicas
automatically. Before it removes a replica, it repairs the tablet, so that
writes stored only on the replica being removed are propagated to the remaining
replicas. Then, the data of the removed replica is cleaned up automatically.

When you reduce the RF in a tablets-based keyspace:

* Make sure all the nodes in the cluster are up. The automatic repair before a
  replica is removed covers only the replicas on live nodes.
* If the keyspace uses a rack list, remove one rack from the list at a time.
  To reach the desired RF value, run ``ALTER KEYSPACE`` repeatedly. For
  example, to reduce the RF in ``dc1`` from 3 to 1, remove one rack, and when
  the statement completes, remove another:

  .. code-block:: cql

     ALTER KEYSPACE nba WITH replication = { 'class' : 'NetworkTopologyStrategy', 'dc1' : ['RAC1', 'RAC2'], 'dc2' : ['RAC4', 'RAC5', 'RAC6']};
     ALTER KEYSPACE nba WITH replication = { 'class' : 'NetworkTopologyStrategy', 'dc1' : ['RAC1'], 'dc2' : ['RAC4', 'RAC5', 'RAC6']};

  The exception is stopping replication to a DC: if the keyspace uses rack
  lists, you can remove all the racks of a DC in one statement. See
  :doc:`Remove a Data-Center from a ScyllaDB Cluster </operating-scylla/procedures/cluster-management/decommissioning-data-center>`
  for details.
* If the keyspace uses a numerical RF, reduce the RF by at most 1 at a time.
* Wait for an ``ALTER KEYSPACE`` statement to complete before running the next
  one. The statement may take longer than the regular query timeout, and even
  if it times out, it continues to run in the background.

See :ref:`ALTER KEYSPACE with Tablets <alter-keyspace-with-tablets>` for the
full list of limitations. See :doc:`Data Distribution with Tablets </architecture/tablets>`
for more information about tablets.

.. _rf-decrease-vnodes:

Reducing the RF in Keyspaces with Tablets Disabled
----------------------------------------------------------

If you :ref:`opted out of tablets when creating a keyspace <tablets-enable-tablets>`,
so your keyspace is vnodes-based, you need to specify the RF as a number. For
example, the following statement, which you run in step 3 of the procedure
below, reduces the RF in ``dc1`` to 1:

.. code-block:: cql

   ALTER KEYSPACE nba WITH replication = { 'class' : 'NetworkTopologyStrategy', 'dc1' : 1, 'dc2' : 3};

The ``ALTER KEYSPACE`` statement that reduces the RF takes effect immediately:
the replicas being removed stop serving the keyspace's data, but their data is
neither repaired nor deleted.

As a result:

* Writes that were stored only on the replicas being removed (for example,
  writes acknowledged with a consistency level lower than ``ALL``) are no
  longer available after the ``ALTER KEYSPACE`` statement, and you may read
  stale or missing data.
* The data of the removed replicas stays on disk and takes up space until you
  run cleanup.

To reduce the RF safely:

#. Make sure all the nodes in the cluster are up. Stop client writes to the
   keyspace, and wait until all the pending hints are replayed: on every node,
   create and await a sync point (see
   :ref:`Sync point HTTP API <hinted-handoff-sync-point>`). Don't resume
   client writes until the ``ALTER KEYSPACE`` statement in step 3 completes.
   Repair only synchronizes writes made before it runs, so a write or a hint
   that reaches only the replicas being removed after the repair would be lost.
#. Run repair of the keyspace to make sure all replicas have the same data.
   Run :doc:`nodetool repair -pr </operating-scylla/nodetool-commands/repair/>`
   on **all** of the nodes in the cluster, or let
   `ScyllaDB Manager <https://manager.docs.scylladb.com/>`_ do it for you.

   .. code-block:: shell

      nodetool repair -pr <keyspace_name>

#. Run ``ALTER KEYSPACE`` to reduce the RF. When the statement completes, you
   can resume client writes.
#. Run :ref:`nodetool cleanup <nodetool-cleanup-cmd>` on all the nodes in the
   DCs where you reduced the RF to remove the data the nodes no longer own.
   Alternatively, run :doc:`nodetool cluster cleanup </operating-scylla/nodetool-commands/cluster/cleanup/>`
   on any node to clean up all vnodes-based tables on all nodes in the cluster.

   .. code-block:: shell

      nodetool cleanup <keyspace_name>

Example
=======

In this example, the ``nba`` keyspace has tablets disabled. Its RF in the
``dc1`` DC is 3, and you want to reduce it to 1.

#. Stop client writes to the ``nba`` keyspace and wait until all the pending
   hints are replayed on every node.
#. Run ``nodetool repair -pr nba`` on every node in the cluster.
#. Reduce the RF in ``dc1`` to 1:

   .. code-block:: cql

      ALTER KEYSPACE nba WITH replication = { 'class' : 'NetworkTopologyStrategy', 'dc1' : 1, 'dc2' : 3};

#. Resume client writes to the ``nba`` keyspace.
#. Run ``nodetool cleanup nba`` on every node in ``dc1``.

To stop replicating the ``nba`` keyspace to ``dc1``, follow the same procedure
and set the RF in ``dc1`` to 0 in step 3.

References
----------------

* :doc:`How to Safely Increase the Replication Factor </operating-scylla/procedures/cluster-management/rf-increase>`
* :doc:`Remove a Data-Center from a ScyllaDB Cluster </operating-scylla/procedures/cluster-management/decommissioning-data-center>`
* :doc:`Fault Tolerance </architecture/architecture-fault-tolerance/>`
* :ref:`Change the RF (increase or decrease) <alter-keyspace-statement>`
