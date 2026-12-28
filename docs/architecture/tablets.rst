=========================================
Data Distribution with Tablets
=========================================

A ScyllaDB cluster is a group of interconnected nodes. The data of the entire 
cluster has to be distributed as evenly as possible across those nodes.

ScyllaDB is designed to ensure a balanced distribution of data by storing data
in tablets. When you add or remove nodes to scale your cluster, add or remove
a datacenter, or replace a node, tablets are moved between the nodes to keep
the same number on each node. In addition, tablets are balanced across shards
in each node.

This article explains the concept of tablets and how they let you scale your
cluster quickly and seamlessly.

Data Distribution
-------------------

ScyllaDB distributes data by splitting tables into tablets. Each tablet has 
its replicas on different nodes, depending on the RF (replication factor). Each
partition of a table is mapped to a single tablet in a deterministic way. When you
query or update the data, ScyllaDB can quickly identify the tablet that stores
the relevant partition. 

The following example shows a 3-node cluster with a replication factor (RF) of
3. The data is stored in a table (Table 1) with two rows. Both rows are mapped
to one tablet (T1) with replicas on all three nodes.

.. image:: images/tablets-cluster.png

.. TODO - Add a section about tablet splitting when there are more triggers,
   like throughput. In 6.0, tablets only split when reaching a threshold size
   (the threshold is based on the average tablet data size).

Load Balancing
==================

ScyllaDB autonomously moves tablets to balance the load. This process
is managed by a load balancer mechanism and happens independently of
the administrator. The tablet load balancer decides where to migrate
the tablets, either within the same node to balance the shards or across 
the nodes to balance the global load in the cluster.

During this process, the balancer will compute disk usage based on the
actual disk sizes of the tablets located on the nodes. It will then issue
tablet migrations which migrate tablets from nodes with higher to nodes
with lower disk utilization, equalizing the load.

As a table grows, each tablet can split into two, creating a new tablet.
The load balancer can migrate the split halves independently to different nodes
or shards.

The load-balancing process takes place in the background and is performed
without any service interruption.

Load balancing, and tablet splits and merges, can be disabled for the whole
cluster, see
:doc:`Disabling Tablet Background Operations </operating-scylla/procedures/maintenance/tablet-background-operations>`.

Scaling Out
=============

A tablet can be dynamically migrated to an existing node or a newly added
empty node. Paired with consistent topology updates with Raft, tablets allow
you to add multiple nodes simultaneously. After nodes are added to the cluster,
existing nodes stream data to the new ones, and the system load eventually
converges to an even distribution as the process completes. 

With tablets enabled, manual cleanup is not required.
Cleanup is performed automatically per tablet,
making tablets-based streaming user-independent and safer.

In addition, tablet cleanup is lightweight and efficient, as it doesn't
involve rewriting SStables on the existing nodes, which makes data ownership 
changes faster. This dramatically reduces 
the impact of cleanup on the performance of user queries.

The following diagrams show migrating tablets from heavily loaded nodes A and B
to a new node.

.. image:: images/tablets-load-balancing.png

File-based Streaming
========================

Migrating tablets is performed by streaming entire
SStables, which does not require (de)serializing or processing mutation fragments.
As a result, less data is streamed over the network, and less CPU is consumed,
especially for data models that contain small cells.

File-based streaming is used for tablet migration in all 
:ref:`keyspaces created with tablets enabled <tablets>`.

.. _absolute-number-of-tablets:

Absolute number of tablets
==========================

ScyllaDB has a background process that periodically re-evaluates the number of tablets of each table.
The computed number of tablets a table will have is based on several parameters and factors. These are:

* Keyspace tablets option ``'initial'``. This option sets the initial number of tablets on the keyspace level.
  See :ref:`The tablets property <tablets>` for details.
* Table-level option ``'expected_data_size_in_gb'``. This option sets the minimal number of tablets for a table
  based on the expected table size and the target tablet size. See
  :ref:`Per-table tablet options <cql-per-table-tablet-options>` for details.
* Table-level option ``'min_per_shard_tablet_count'``. Using this option results in the number of tablets being
  computed based on the number of shards in a DC so that each shard has at least ``'min_per_shard_tablet_count'``
  tablets on average. See :ref:`Per-table tablet options <cql-per-table-tablet-options>` for details.
* Table-level option ``'min_tablet_count'``. This option sets the minimal number of tablets for the given table.
  See :ref:`Per-table tablet options <cql-per-table-tablet-options>` for details.
* Table-level option ``'max_tablet_count'``. This option sets the maximum number of tablets for the given table
  See :ref:`Per-table tablet options <cql-per-table-tablet-options>` for details.
* Table-level option ``pow2_count``. This option, when set to true, forces the number of tablets for a given table to be a power of 2.
  See :ref:`Per-table tablet options <cql-per-table-tablet-options>` for details.
* Config option ``'tablets_initial_scale_factor'``. This option sets the minimal number of tablets per shard
  per table globally. This option can be overridden by the table-level option: ``'min_per_shard_tablet_count'``.
  ``'tablets_initial_scale_factor'`` is ignored if either the keyspace option ``'initial'`` or table-level
  option ``'min_tablet_count'`` is set.

Another factor that determines the absolute tablet count is the amount of data the table contains. If the
amount of data in the table is such that the average tablet size is larger than double the target tablet size,
the table will be split (the number of tablets will be doubled), and if the average tablet size is smaller than
half the target tablet size, it will be merged (the number of tablets will be halved).

Each of these factors is taken into consideration, and the one producing the largest number of tablets wins, and
will be used as the number of tablets for the given table.

.. note::

    When both ``'min_tablet_count'`` and ``'max_tablet_count'`` are set together, ScyllaDB validates the
    combination by computing **effective** bounds:

    * The **effective minimum** is the smallest power of 2 that is greater than or equal to ``min_tablet_count`` if ``pow2_count`` is true,
        or simply ``min_tablet_count`` otherwise.
    * The **effective maximum** is the largest power of 2 that is less than or equal to ``max_tablet_count`` if ``pow2_count`` is true,
        or simply ``max_tablet_count`` otherwise.

    ScyllaDB validates that the effective minimum does not exceed the effective maximum. If it does,
    the ``CREATE TABLE`` statement will be rejected with an error. To avoid ambiguity, it is recommended
    to use power-of-2 values for both options.

As the last step, in order to avoid having too many tablets per shard, which could potentially lead to overload
and performance degradation, ScyllaDB will run the following algorithm to respect the ``tablets_per_shard_goal``
config option:

* Compute average tablet count per-shard in each DC.
* Determine if per-shard goal is exceeded in that DC.
* Compute scale factor by which tablet count should be multiplied so that the goal is not exceeded in that DC.
* Take the smallest scale factor among all DCs, which ensures that no DC is overloaded.
* Each table's tablet count is aligned to the nearest power of 2 post-scaling.

Please note that because of this alignment, the scaling may not be effective and in the worst case may be
overshot by a factor of 2, and that the ``tablets_per_shard_goal`` is a soft limit and not a hard constraint.

The tablet load balancer runs on one node at a time and uses that node's ``tablets_per_shard_goal``.
The recommended way to set it is therefore cluster-wide through CQL, which keeps the value the same
on all nodes:

.. code-block:: cql

   ALTER CLUSTER WITH tablets_per_shard_goal = 200;

See :doc:`Configuring a Cluster with CQL </cql/cluster-config>`.

Finally, the computed tablet count is compared with the current tablet count for each table, and if there is
a difference, a table resize (split or merge) is executed.

Splits and merges can be disabled for the whole cluster in an emergency, see
:doc:`Disabling Tablet Background Operations </operating-scylla/procedures/maintenance/tablet-background-operations>`.

.. _tablets-enable-tablets: 

Enabling Tablets
-------------------

ScyllaDB now uses tablets by default for data distribution.
Enabling tablets by default when creating new keyspaces is
controlled by the :confval:`tablets_mode_for_new_keyspaces` option. However, tablets only work if
supported on all nodes within the cluster.

When creating a new keyspace with tablets enabled by default, you can still opt-out
on a per-keyspace basis using ``CREATE KEYSPACE <ks> WITH tablets = {'enabled': false}``,
unless the :confval:`tablets_mode_for_new_keyspaces` option is set to ``enforced``.

Note: The recommended ``NetworkTopologyStrategy`` for keyspaces
remains *required* even if tablets are disabled.

.. code:: cql

    CREATE KEYSPACE my_keyspace
    WITH replication = {
        'class': 'NetworkTopologyStrategy',
        'replication_factor': 3
    } AND tablets = {
        'enabled': false
    };

When creating a new keyspace with tablets disabled by default, you can still opt-in
on a per-keyspace basis. The recommended ``NetworkTopologyStrategy`` for keyspaces
remains *required* when using tablets.

You can create a keyspace with tablets enabled with the ``tablets = {'enabled': true}`` option:

.. code:: cql

    CREATE KEYSPACE my_keyspace
    WITH replication = {
        'class': 'NetworkTopologyStrategy',
        'replication_factor': 3
    } AND tablets = {
        'enabled': true
    };


.. warning::

    You cannot enable or disable tablets with ALTER KEYSPACE.

    To enable tablets on an existing keyspace, follow the
    :doc:`Migrate a Keyspace from Vnodes to Tablets </operating-scylla/procedures/config-change/migrate-vnodes-to-tablets>`
    procedure.

    To disable tablets, you must DROP the keyspace (losing its schema and
    data) and recreate it with ``tablets = { 'enabled': false }``. You can
    use the same approach to enable tablets by recreating the keyspace with
    ``tablets = { 'enabled': true }``.

.. _keyspace-rf-rack-valid-to-enforce-rack-list:

Enforcing Rack-List Replication for Tablet Keyspaces
------------------------------------------------------------------

The ``rf_rack_valid_keyspaces`` is a legacy option that ensures that all keyspaces with tablets enabled are
:term:`RF-rack-valid <RF-rack-valid keyspace>`.

Requiring every tablet keyspace to use the rack list replication factor exclusively is enough to guarantee the keyspace is
:term:`RF-rack-valid <RF-rack-valid keyspace>`. It reduces restrictions and provides stronger guarantees compared
to ``rf_rack_valid_keyspaces`` option.

To enforce rack lists in tablet keyspaces, use the ``enforce_rack_list``
:ref:`cluster configuration option <cql-cluster-config-options>`. A new cluster created with the installed
:ref:`initial cluster configuration <cql-cluster-config-initial>` enforces rack lists from the start; to create one
that does not, remove the option from ``/etc/scylla/initial-cluster-config.cql`` before you create the cluster.
The ``enforce_rack_list`` option in ``scylla.yaml`` is ignored, and a node warns about it at startup.

Other clusters, including clusters upgraded from a version without the ``enforce_rack_list`` cluster configuration
option, do not enforce rack lists. To enforce them, convert every tablet keyspace to rack lists with the procedure of
:ref:`conversion to rack list replication factor <conversion-to-rack-list-rf>`, then run:

.. code-block:: cql

    ALTER CLUSTER WITH enforce_rack_list = true;

The statement is rejected while a tablet keyspace has a numeric replication factor. Every node applies the new value
without a restart. You can then disable ``rf_rack_valid_keyspaces`` in ``scylla.yaml``, which takes a restart of each node.

To stop enforcing rack lists, for example to :doc:`migrate a keyspace from vnodes to tablets
</operating-scylla/procedures/config-change/migrate-vnodes-to-tablets>`, run:

.. code-block:: cql

    ALTER CLUSTER WITH enforce_rack_list = false;

``DESCRIBE SCHEMA`` lists the value of the option, so a cluster restored from a schema dump enforces rack lists if
the source cluster did. A dump from a version without the ``enforce_rack_list`` cluster configuration option does not
have the value. How to restore such a dump into a new cluster depends on the source cluster:

* If its nodes set ``enforce_rack_list: true`` in ``scylla.yaml``, its tablet keyspaces use rack lists. Restore the
  dump as it is.
* Otherwise, run ``ALTER CLUSTER WITH enforce_rack_list = false;`` before you restore the dump, so that the keyspaces
  keep their numeric replication factors.

.. _enforce-rack-list-startup-recovery:

Recovering Nodes That Refuse to Start
=====================================

While ``enforce_rack_list`` is ``true``, a node refuses to start if a tablet keyspace has a numeric replication
factor. The statements that create and alter keyspaces prevent such a keyspace, so only a bug can create one. If one
exists, every node that restarts refuses to start, and once too few nodes run, no CQL statement can fix the keyspace.
Maintenance mode cannot fix it either, because it cannot change the schema.

The steps below do not help if the keyspace contains a materialized view or a secondary index and is not
:term:`RF-rack-valid <RF-rack-valid keyspace>`. A node always refuses to start with such a keyspace.

To recover:

#. Set ``ignore_rack_list_violations_at_startup: true`` in ``scylla.yaml`` on every node that refuses to start. With
   it, a node logs a warning that names the keyspaces instead of refusing to start. If ``rf_rack_valid_keyspaces`` is
   enabled on the node, disable it too. It also makes a node refuse to start if a tablet keyspace is not RF-rack-valid.
#. Start the nodes.
#. Stop enforcing rack lists. While they are enforced, a numeric replication factor cannot be raised or lowered:

   .. code-block:: cql

       ALTER CLUSTER WITH enforce_rack_list = false;

#. If a keyspace has a higher replication factor in a datacenter than the datacenter has racks, no rack list fits it.
   Either add nodes in new racks, or lower the replication factor to the number of racks with ``ALTER KEYSPACE``, by 1
   at a time.
#. Convert the keyspaces to rack lists with the procedure of
   :ref:`conversion to rack list replication factor <conversion-to-rack-list-rf>`.
#. Enforce rack lists again:

   .. code-block:: cql

       ALTER CLUSTER WITH enforce_rack_list = true;

#. Remove ``ignore_rack_list_violations_at_startup`` from ``scylla.yaml``. The nodes read it only at startup, so they
   need no restart for this.

.. _enforce-rack-list-upgrade:

Upgrading a Cluster That Enforces Rack Lists in scylla.yaml
===========================================================

Versions without the ``enforce_rack_list`` cluster configuration option read it from ``scylla.yaml``. An upgraded node
ignores the ``scylla.yaml`` value. An upgraded cluster does not enforce rack lists until you enable the cluster
configuration option, whatever its ``scylla.yaml`` files say.

If the nodes do not set ``enforce_rack_list: true`` in ``scylla.yaml``, upgrade and roll back as usual. The cluster does
not enforce rack lists before or after the upgrade, so you do not need to convert keyspaces or change a configuration
file.

If the nodes set ``enforce_rack_list: true``, enable the cluster configuration option after the upgrade:

#. Upgrade the nodes one at a time, leaving ``scylla.yaml`` as it is.
#. When the last node is upgraded, run ``ALTER CLUSTER WITH enforce_rack_list = true;``. The tablet keyspaces already
   use rack lists, except those created or altered during the upgrade. If the statement fails, its error names the
   keyspaces to convert to rack lists before you run it again. If such a keyspace has a higher replication factor in a
   datacenter than the datacenter has racks, first add nodes in new racks, or lower the replication factor to the number
   of racks, by 1 at a time.
#. Optionally, remove ``enforce_rack_list`` from ``scylla.yaml``.

A rollback is possible while at least one node still runs the old version. To roll back:

#. If a tablet keyspace was created or altered with a numeric replication factor during the upgrade,
   convert it to rack lists. If its replication factor is higher than the number of racks, lower it first, by 1 at a
   time. A node that runs the old version with ``enforce_rack_list: true`` refuses to start while such a keyspace exists.
#. Roll back the nodes as usual, restoring their ``scylla.yaml`` backups.

.. _tablets-limitations:

Limitations and Unsupported Features
--------------------------------------

.. warning::

    If a keyspace has tablets enabled and contains a materialized view or a secondary index, it must
    remain :term:`RF-rack-valid <RF-rack-valid keyspace>` throughout its lifetime. Failing to keep that
    invariant satisfied may result in data inconsistencies, performance problems, or other issues.

    The invariant is enforced while the keyspace contains a materialized view or a secondary index, or
    if the `rf_rack_valid_keyspaces` option is set, by rejecting operations that would violate the RF-rack-valid property:
    Altering a keyspace's replication factor, adding a node in a new rack, or removing the last node
    in a rack, will be rejected if they would result in an RF-rack-invalid keyspace.

To enable materialized views and secondary indexes for tablet keyspaces, the keyspace
must be :term:`RF-rack-valid <RF-rack-valid keyspace>`.
See :ref:`Views with tablets <admin-views-with-tablets>` for details.

Resharding in keyspaces with tablets enabled has the following limitations:

* ScyllaDB does not support reducing the number of shards after node restart.
* ScyllaDB does not reshard data on node restart. Tablet replicas remain
  allocated to the old shards on restart and are subject to background
  load-balancing to additional shards after restart completes and the node 
  starts serving CQL.
