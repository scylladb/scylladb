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

To enforce rack list in tablet keyspaces, use ``enforce_rack_list`` option. It can be set only if all tablet keyspaces use
rack list. To ensure that, follow a procedure of :ref:`conversion to rack list replication factor <conversion-to-rack-list-rf>`.
After that restart all nodes in the cluster, with ``enforce_rack_list`` enabled and ``rf_rack_valid_keyspaces`` disabled. Make
sure to avoid setting or updating replication factor (with CREATE KEYSPACE or ALTER KEYSPACE) while nodes are being restarted.

.. _system-keyspaces-on-tablets:

System Keyspaces on Tablets
------------------------------------------------------------------

Where new keyspaces use tablets by default, the ``audit`` keyspace (when audit is configured to
use a table) and the ``system_traces`` keyspace are created on tablets, with a single replica: a
rack list holding the rack of the node which creates them, usually the first node of the cluster.
``DESCRIBE KEYSPACE system_traces`` shows ``tablets = {'enabled': true}``. Otherwise they are
created on vnodes, as before, and stay there.

On tablets, these keyspaces do not follow the topology by themselves. Extend them to every rack of
the cluster with ``ALTER KEYSPACE``, as for any tablet keyspace. Within a data center a statement
adds or removes one rack; a data center can be added or removed as a whole in one statement:

.. code:: cql

    ALTER KEYSPACE system_traces WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1', 'rack2']};
    ALTER KEYSPACE system_traces WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1', 'rack2', 'rack3']};

Each statement returns once the new replicas are in place. Do the same:

* after creating the cluster, for each rack but the first;
* after adding a rack, before using it in user keyspaces;
* after adding a data center, for each of its racks, before altering user keyspaces to use it;
* before removing a rack or a data center, in reverse: alter the user keyspaces off it, then
  remove it from these keyspaces, then remove its nodes. Removing the last node of a rack which
  one of them replicates to fails.

Until they are extended, these keyspaces have a single replica, and in a data center with a single
rack they keep it, as a rack list names a rack once. While the node which holds the only replica is
down, audit records and traces cannot be written. A node which holds a replica of these keyspaces
is subject to the resharding limitations of tablets listed below, also when all the other
keyspaces use vnodes.

``CREATE KEYSPACE`` and ``ALTER KEYSPACE`` of a user keyspace on tablets which would start
replicating to a rack that one of these system keyspaces does not replicate to return a warning
naming the racks. An ``ALTER KEYSPACE`` is checked on the racks which it adds, so a keyspace can
always be altered off a rack. A numeric replication factor can place replicas in every rack of its
data center, so it needs every rack of the data center. Likewise, an ``ALTER KEYSPACE`` of one of
these system keyspaces which would remove a rack that a user keyspace on tablets replicates to
returns a warning. User keyspaces on vnodes are not checked. To reject such statements instead, set
the ``system_keyspace_rack_check`` :ref:`cluster configuration option <cql-cluster-config-options>`:

.. code:: cql

    ALTER CLUSTER WITH system_keyspace_rack_check = 'error';

With ``error``, a rack cannot be removed from these keyspaces while a keyspace on tablets with a
numeric replication factor in that data center exists: it counts as replicating to every rack of
the data center. Set the option back to ``warn`` to remove the rack.

These keyspaces use rack lists. A numeric replication factor which differs from the number of racks
listed is rejected, so use rack lists to alter them.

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
