.. _cluster-config:

Configuring a Cluster with CQL
==============================

CQL cluster configuration provides an additional way to configure ScyllaDB, next to
``scylla.yaml``. An option set through CQL is stored once and applied by all nodes in the
cluster, without editing ``scylla.yaml`` on every node or restarting anything. An option is set
at a *scope*, which determines what it applies to: the whole cluster, a datacenter, a rack, a
node, a keyspace, or a table; see :ref:`Scopes <cql-cluster-config-scopes>`. The stored values
are part of the schema: they are replicated to every node through the same path as tables and
keyspaces, and they appear in ``DESCRIBE`` output.

The options and scopes currently available through CQL are listed in
:ref:`Available options <cql-cluster-config-options>` at the end of this page. They are a
separate set from the ``scylla.yaml`` parameters, except for a few ``scylla.yaml`` parameters that
can also be set through CQL; see :ref:`Options also set in scylla.yaml <cql-cluster-config-yaml-options>`.
More options will be added over time.

.. note::

   You can set a cluster configuration option only when all nodes in the cluster run a ScyllaDB
   version that supports it. During a rolling upgrade, attempts to set an option that is not
   supported by every node are rejected. Retry the statement when every node supports the
   option. Existing option values continue to apply during the upgrade.

.. _cql-cluster-config-scopes:

Scopes
------

An option can be set at several *scopes*. A value set at a narrower scope takes precedence over a
value set at a broader one:

* ``TABLE`` overrides ``KEYSPACE``, which overrides ``CLUSTER``.
* ``NODE`` overrides ``RACK``, which overrides ``DATACENTER``, which overrides ``CLUSTER``.

Each option supports a fixed set of scopes. Options that describe a table (such as
``auto_repair_enabled``) can be set at ``TABLE``, ``KEYSPACE`` and ``CLUSTER`` scope. Options that
describe the cluster as a whole (such as ``repair_hints_batchlog_flush_discard_unreplayed_hints``)
can be set at ``CLUSTER`` scope only. Options that describe a node (such as
``lsa_background_reclaim_goal_in_mb``) can be set at ``NODE``, ``RACK``, ``DATACENTER`` and
``CLUSTER`` scope.

Each scope stores only the values that were explicitly set there. The *effective* value of an
option for a table is the value stored at the narrowest scope that has one: the table's own value
if it has one, otherwise the keyspace's, otherwise the cluster's. If no scope stores a value, the
option's built-in default applies.

Setting an option
-----------------

For a table or a keyspace, use the ``WITH`` clause of the usual statements. The option name is used
directly as a property name:

.. code-block:: cql

   CREATE TABLE ks.tbl (pk int PRIMARY KEY) WITH auto_repair_enabled = true;
   ALTER TABLE ks.tbl WITH auto_repair_enabled = false;
   ALTER KEYSPACE ks WITH auto_repair_enabled = true;

Cluster configuration options can be combined with other properties in the same statement, for
example ``WITH comment = 'orders' AND auto_repair_enabled = true``. The one exception is a
tablets replication-factor change, which cannot be combined with a cluster configuration option
in the same ``ALTER KEYSPACE`` statement. This is rejected:

.. code-block:: cql

   ALTER KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3} AND auto_repair_enabled = true;

Use separate statements instead:

.. code-block:: cql

   ALTER KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3};
   ALTER KEYSPACE ks WITH auto_repair_enabled = true;

For the cluster as a whole, use ``ALTER CLUSTER``:

.. code-block:: cql

   ALTER CLUSTER WITH auto_repair_enabled = true;

A node-oriented option is set for the whole cluster with ``ALTER CLUSTER``, or for a datacenter, a
rack or a node with ``ALTER DATACENTER``, ``ALTER RACK`` or ``ALTER NODE``:

.. code-block:: cql

   ALTER CLUSTER WITH lsa_background_reclaim_goal_in_mb = 100;
   ALTER DATACENTER dc1 WITH lsa_background_reclaim_goal_in_mb = 200;
   ALTER RACK dc1 rack1 WITH lsa_background_reclaim_goal_in_mb = 300;
   ALTER NODE 7f4d8b1e-1c2a-4f3b-9e6d-0a1b2c3d4e5f WITH lsa_background_reclaim_goal_in_mb = 0;

The syntax of these statements is:

.. code-block:: cql

   alter_cluster_statement:    ALTER CLUSTER WITH `option` '=' `value`
   alter_datacenter_statement: ALTER DATACENTER `datacenter_name` WITH `option` '=' `value`
   alter_rack_statement:       ALTER RACK `datacenter_name` `rack_name` WITH `option` '=' `value`
   alter_node_statement:       ALTER NODE `host_id` WITH `option` '=' `value`

The datacenter, rack, or node named in the statement must exist in the cluster.

Values are validated against the option's type before anything is stored: a boolean option accepts
``true`` and ``false`` (in any letter case), an integer option accepts a signed 64-bit integer
within the option's range, and so on, and a text option accepts at most 4096 bytes. An option may
introduce further restrictions (see ``auto_scrub_period_seconds`` in
:ref:`Available options <cql-cluster-config-options>`). An unknown
option name, an option used at a scope it does not support, or a value of the wrong type is
rejected and nothing changes.

Removing an option
------------------

Setting an option to ``NULL`` removes the value stored at that scope, so the option falls back to
the next broader scope, or to its default:

.. code-block:: cql

   ALTER TABLE ks.tbl WITH auto_repair_enabled = NULL;   -- ks.tbl now follows its keyspace
   ALTER CLUSTER WITH auto_repair_enabled = NULL;        -- back to the default

Only the bare ``NULL`` keyword removes a value. The string ``'null'`` is an ordinary value and is
validated like any other, so a boolean option rejects it.

.. _cql-cluster-config-permissions:

Permissions
-----------

Setting or removing a cluster configuration option requires the ``CONFIGURE`` permission.
Superusers always have it. For other roles it is granted with the standard
:ref:`GRANT <grant-permission-statement>` statement, on the place where the option may be set
and, optionally, for named options only:

.. code-block:: cql

   grant_configure_statement: GRANT CONFIGURE [ PERMISSION ] [ '(' `option` ( ',' `option` )* ')' ] ON `config_resource` TO `role_name`
   config_resource: ALL SCOPES
                  :| DATACENTER `datacenter_name`
                  :| RACK `datacenter_name` `rack_name`
                  :| NODE `host_id`
                  :| ALL KEYSPACES
                  :| KEYSPACE `keyspace_name`
                  :| [ TABLE ] `table_name`

Without an option list the permission covers every option, including options added by later
ScyllaDB versions. With a list it covers only the named options.

``ALL SCOPES`` stands for the whole cluster: it covers every scope. A permission on any other
resource covers that scope and every narrower one:

* ``TABLE`` is covered by its ``KEYSPACE``, which is covered by ``ALL KEYSPACES``, which is
  covered by ``ALL SCOPES``.
* ``NODE`` is covered by its ``RACK``, which is covered by its ``DATACENTER``, which is covered by
  ``ALL SCOPES``.

``ALL KEYSPACES`` covers every keyspace and table but not ``ALTER CLUSTER``.

.. list-table::
   :widths: 45 55
   :header-rows: 1

   * - Statement
     - Requires ``CONFIGURE`` for the option on
   * - ``ALTER CLUSTER WITH``
     - ``ALL SCOPES``
   * - ``ALTER DATACENTER dc WITH``
     - ``DATACENTER dc`` or ``ALL SCOPES``
   * - ``ALTER RACK dc rack WITH``
     - ``RACK dc rack``, ``DATACENTER dc`` or ``ALL SCOPES``
   * - ``ALTER NODE host_id WITH``
     - ``NODE host_id``, its rack, its datacenter or ``ALL SCOPES``
   * - ``CREATE KEYSPACE ks WITH``
     - ``ALL KEYSPACES`` or ``ALL SCOPES``
   * - ``ALTER KEYSPACE ks WITH``
     - ``KEYSPACE ks``, ``ALL KEYSPACES`` or ``ALL SCOPES``
   * - ``CREATE TABLE ks.t WITH``
     - ``KEYSPACE ks``, ``ALL KEYSPACES`` or ``ALL SCOPES``
   * - ``ALTER TABLE ks.t WITH``
     - ``TABLE ks.t``, ``KEYSPACE ks``, ``ALL KEYSPACES`` or ``ALL SCOPES``

Examples:

.. code-block:: cql

   -- A configuration administrator: every option, at every scope.
   GRANT CONFIGURE ON ALL SCOPES TO config_admin;

   -- A repair operator: two options, cluster-wide and on any keyspace or table.
   GRANT CONFIGURE (auto_repair_enabled, auto_repair_threshold_in_seconds) ON ALL SCOPES TO repair_admin;

   -- A tenant may tune one option inside its own keyspace.
   GRANT CONFIGURE (auto_repair_enabled) ON KEYSPACE tenant_a_ks TO tenant_a;

   -- An operator of one datacenter.
   GRANT CONFIGURE ON DATACENTER dc1 TO dc1_ops;

With the grants above, ``tenant_a`` can run ``ALTER KEYSPACE tenant_a_ks WITH auto_repair_enabled = true``
and ``ALTER TABLE tenant_a_ks.events WITH auto_repair_enabled = false``, but not
``ALTER CLUSTER WITH auto_repair_enabled = true`` and not the same statements on another keyspace.

To list the grants of a role and to take one away:

.. code-block:: cql

   LIST ALL PERMISSIONS OF tenant_a;
   REVOKE CONFIGURE (auto_repair_enabled) ON KEYSPACE tenant_a_ks FROM tenant_a;

The following rules apply:

* ``CONFIGURE`` is separate from the data permissions. ``ALTER`` on a table or a keyspace does not
  allow setting a cluster configuration option on it, and ``CONFIGURE`` does not allow any other
  schema change. A statement that also changes other properties, such as
  ``ALTER TABLE ks.t WITH comment = 'x' AND auto_repair_enabled = true``, needs both permissions,
  and ``CREATE TABLE ... WITH <option>`` needs ``CREATE`` on the keyspace as well.
* ``GRANT ALL`` does not include ``CONFIGURE``, and the creator of a keyspace or a table is not
  granted it automatically. It is granted only by name. ``REVOKE ALL`` revokes it, together with
  the grants for named options on the resource, when the role that runs it holds ``CONFIGURE``
  for every option on the resource, granted on the resource or on a scope that covers it;
  otherwise it leaves ``CONFIGURE`` grants in place.
* A statement that only sets cluster configuration options is still refused on the system and
  internal tables that cannot be altered.
* Removing a value (``= NULL``) requires the same permission as setting one.
* To grant or revoke ``CONFIGURE``, a role needs ``AUTHORIZE`` on the resource or on a resource
  that covers it, and must itself hold what it grants. For example, a role with
  ``CONFIGURE (auto_repair_enabled)`` and ``AUTHORIZE`` on ``ALL SCOPES`` can grant
  ``CONFIGURE (auto_repair_enabled)`` on a keyspace, but no other option.
* ``REVOKE CONFIGURE ON <resource>`` without an option list also revokes the grants for named
  options on that resource.
* The option in a grant must be one that can be set at the resource's scope or a narrower one. An
  option that only supports the ``CLUSTER`` scope can be granted only on ``ALL SCOPES``.
  ``REVOKE`` does not check this, nor that the option is known, so a grant can always be removed.
* ``LIST PERMISSIONS`` shows a grant for a named option as ``CONFIGURE (option)``.
  ``LIST CONFIGURE (option)`` shows the grants that cover the option.
* Dropping a keyspace or a table removes the grants on it. A grant on a datacenter, rack or node
  is not removed when it leaves the cluster; revoke it explicitly, which works after the
  datacenter, rack or node is gone and then requires ``AUTHORIZE`` and ``CONFIGURE`` on
  ``ALL SCOPES``. A grant on a node does not carry over to a node that
  replaces it.
* ``CONFIGURE`` can be granted only when all nodes in the cluster run a ScyllaDB version that
  supports it.
* Reading the stored values and ``DESCRIBE`` require no permission beyond logging in.
* ``DESCRIBE SCHEMA WITH INTERNALS`` lists the ``CONFIGURE`` grants except those on a node, whose
  host ID exists in one cluster only.

A role that restores a schema dump containing cluster configuration options needs
``CONFIGURE ON ALL SCOPES`` in addition to its data permissions.

When authorization is disabled (``AllowAllAuthorizer``), there are no grants. Every user can set
options on keyspaces and tables. If authentication is enabled, ``ALTER CLUSTER``,
``ALTER DATACENTER``, ``ALTER RACK`` and ``ALTER NODE`` require a superuser; otherwise every user
can run them.

Inspecting effective values
---------------------------

``DESCRIBE KEYSPACE`` and ``DESCRIBE TABLE`` show the cluster configuration options that are in
force for the described object, in the ``WITH`` clause alongside the other properties. Each such
line ends with a comment that says where the value comes from and what every scope stores
(``NULL`` means nothing is stored at that scope).

A value stored at the described object's own scope is shown as a regular property:

.. code-block:: cql

   ... AND auto_repair_enabled = true  -- from table (table=true, keyspace=false, cluster=NULL)

A value inherited from a broader scope is shown as a commented-out property, so replaying the
``DESCRIBE`` output recreates exactly what was stored and nothing more:

.. code-block:: cql

   ... -- AND auto_repair_enabled = false  -- from keyspace (table=NULL, keyspace=false, cluster=NULL)

Removing the leading ``--`` marker and running the statement pins the inherited value at that
scope as an explicit setting. An option that no scope stores is not shown at all.

``DESCRIBE SCHEMA`` lists the cluster-scope values first, before any keyspace, as
``ALTER CLUSTER WITH ...`` statements, so a schema dump carries them.

``DESCRIBE SCHEMA WITH INTERNALS`` is the form used for backup and restore. It emits only stored
values, without comments, and not as properties of the ``CREATE`` statements: the values stored
at each scope are a separate row, of type ``cluster_config``, ``keyspace_config`` or ``table_config``,
holding one ``ALTER`` statement per option, one per line. The ``name`` of the row is ``cluster``, the
keyspace, or the table (whose keyspace is in ``keyspace_name``). These rows follow all keyspaces,
with the cluster row first:

.. code-block:: none

    keyspace_name | type            | name    | create_statement
   ---------------+-----------------+---------+--------------------------------------------------
    ks            | keyspace        | ks      | CREATE KEYSPACE ks WITH replication = ...;
    ks            | table           | t       | CREATE TABLE ks.t (...) WITH ...;
    null          | cluster_config  | cluster | ALTER CLUSTER WITH auto_repair_enabled = true;
    ks            | keyspace_config | ks      | ALTER KEYSPACE ks WITH auto_repair_enabled = false;
    ks            | table_config    | t       | ALTER TABLE ks.t WITH auto_repair_enabled = true;

An option that a schema statement needs is not in these rows. ``object_storage_endpoints`` is the
only one: ``CREATE KEYSPACE`` with object storage fails for an endpoint that is not in the list. Its
``ALTER CLUSTER`` statement is in a row of type ``schema_prerequisite``, which leads the output, so
that a restore that applies the configuration rows late, or skips them, still executes it first.

``DESCRIBE KEYSPACE ... WITH INTERNALS`` and ``DESCRIBE TABLE ... WITH INTERNALS`` also emit only
stored values, without comments, but as properties of the ``CREATE`` statements.

This lets a restore tool restore the configuration separately from the schema, for example only
after the data is restored, without parsing CQL. The rows hold every stored value, including options
the target cluster may not support; replaying such a statement fails instead of losing the value silently. See :doc:`DESCRIBE SCHEMA </cql/describe-schema>`.

.. _cql-cluster-config-initial:

Configuring a new cluster before it starts
------------------------------------------

A new cluster can be created with its configuration already in place, so that no node serves
clients with a default that was meant to be replaced. Write the statements to a file:

.. code-block:: cql

   -- initial-cluster-config.cql
   ALTER CLUSTER WITH tablets_per_shard_goal = 200;
   ALTER CLUSTER WITH auto_repair_enabled = true;

and name the file on every node, in ``scylla.yaml`` or on the command line:

.. code-block:: yaml

   initial_cluster_config_file: /etc/scylla/initial-cluster-config.cql

.. code-block:: console

   scylla --initial-cluster-config-file /etc/scylla/initial-cluster-config.cql

The ``scylla.yaml`` installed with ScyllaDB already names
``/etc/scylla/initial-cluster-config.cql``, which is installed with it and holds the configuration
ScyllaDB creates a new cluster with. Edit the file before creating the cluster to change its
initial configuration. An upgrade keeps a ``scylla.yaml`` that was edited, so an existing cluster
keeps its configuration.

The file accepts ``ALTER CLUSTER``, ``ALTER DATACENTER`` and ``ALTER RACK`` statements that set a
value. ``ALTER NODE``, ``= NULL``, any other statement, and setting the same option twice at the
same scope are rejected.

A datacenter or rack does not have to exist yet, so its name is not checked: a value set for a
misspelled name is stored and never used. As everywhere in CQL, an unquoted name is converted to
lowercase; write ``ALTER DATACENTER "DC1" WITH ...`` for a datacenter named ``DC1``.

The initial configuration is used once, by the node that creates the cluster:

* The node that creates the cluster stores the settings as part of creating it. They are in
  effect when the node starts serving clients, and every node that joins later receives them
  with the rest of the cluster's configuration.
* A node that joins an existing cluster, and a node that restarts, ignore their own initial
  configuration. The same file can therefore be given to every node; it does not matter which
  node creates the cluster.
* The node that creates the cluster does not start with an invalid initial configuration. A node
  that joins an existing cluster starts and logs a warning about it.

After the cluster is created, change its configuration with CQL. Editing the file has no effect.
A node that has an initial configuration which differs from the one the cluster was created with
logs a warning at startup that shows both. The two are compared as text, in the form ScyllaDB
stores values in; if a later version stores an option's value in another form, the warning also
appears for a file that was not edited. A cluster that was created by a ScyllaDB version without
this feature has no record of an initial configuration, so a node of it that sets the parameter
logs a warning on every start that the cluster has no such record; remove the parameter to silence
it. The configuration the cluster was created with can be read from any node:

.. code-block:: cql

   SELECT value FROM system.scylla_local WHERE key = 'initial_cluster_config';

.. _cql-cluster-config-options:

Available options
-----------------

.. list-table::
   :widths: 25 10 25 40
   :header-rows: 1

   * - Option
     - Type
     - Scopes
     - Description
   * - ``auto_repair_enabled``
     - boolean
     - ``CLUSTER``, ``KEYSPACE``, ``TABLE``
     - Enable :doc:`automatic repair </features/automatic-repair>` for tablet-based tables. Default:
       ``false``. Until the deprecated ``auto_repair_enabled_default`` option is removed, a node
       that sets it in ``scylla.yaml`` uses that value when no scope sets this option.
   * - ``auto_repair_threshold_in_seconds``
     - integer
     - ``CLUSTER``, ``KEYSPACE``, ``TABLE``
     - Time in seconds since the start of the last successful repair of a tablet after which it is
       eligible for automatic repair. A repair restricted to some hosts or datacenters does not count,
       and a tablet that was never repaired is eligible immediately. Must be ``0`` or greater;
       ``0`` disables time-based automatic repair. Default: ``86400``. Until the deprecated
       ``auto_repair_threshold_default_in_seconds`` option is removed, a node that sets it in
       ``scylla.yaml`` uses that value when no scope sets this option.
   * - ``auto_repair_threshold_size_fraction``
     - floating point
     - ``CLUSTER``, ``KEYSPACE``, ``TABLE``
     - Repair a tablet once the average unrepaired size of its replicas reaches this fraction of
       their average SSTable size, without waiting for ``auto_repair_threshold_in_seconds``. Accepts
       a number from ``0`` to ``1``; ``0`` disables the size-based trigger. Default: ``0.1``. See
       :doc:`automatic repair </features/automatic-repair>`.
   * - ``auto_repair_threshold_min_size_in_bytes``
     - integer
     - ``CLUSTER``, ``KEYSPACE``, ``TABLE``
     - Floor below which ``auto_repair_threshold_size_fraction`` is not consulted, so that a nearly
       empty tablet is not repaired over and over for a handful of bytes. A tablet holding less
       unrepaired data than this waits for the repair interval or for a manual repair. Accepts ``0``
       or more. Default: ``10485760`` (10 MiB).
   * - ``repair_hints_batchlog_flush_discard_unreplayed_hints``
     - boolean
     - ``CLUSTER``
     - A repair of a table with ``tombstone_gc`` in ``repair`` mode waits for the hints written
       before it to be sent, and records no repair time if that times out. With this option on,
       such a timeout discards those hints, so that the next repair does not wait for them again.
       This drops every regular hint on the node, for all tables and destinations; a write
       acknowledged at consistency level ``ANY`` that only hints hold is lost. Hints for
       materialized views are never discarded. Default: ``true``, in effect once every node knows
       the option.
   * - ``tablet_repair_max_shards_percent``
     - integer
     - ``CLUSTER``, ``DATACENTER``, ``RACK``, ``NODE``
     - The maximum number of tablet repairs a node takes part in at the same time, as the repair
       master or a follower, as a percentage of the node's shard count. The result is rounded down
       and at least one tablet repair per node is allowed. Applies to user-requested and automatic
       tablet repair. Accepts ``1`` to ``100``. Default: ``100``, no per-node limit: each shard can
       take part in one tablet repair.
   * - ``auto_scrub_period_seconds``
     - integer
     - ``CLUSTER``, ``KEYSPACE``, ``TABLE``
     - Schedule every sstable written or validated more than this many seconds ago for scrub.
       Accepts ``0`` or ``3600`` to ``4294967295``. Default: ``0``. ``0`` disables automatic scrub
       at that scope even if a broader scope enabled it, whereas ``NULL`` removes the value and
       falls back to the broader scope. See
       :doc:`Automatic Scrub </operating-scylla/procedures/maintenance/automatic-scrub>`.
   * - ``repair_hints_batchlog_flush_timeout_in_seconds``
     - integer
     - ``CLUSTER``
     - A repair of a table with ``tombstone_gc`` in ``repair`` mode first asks every node to flush
       its hints and replay its batchlog, and gives up on a node that has not finished within this
       many seconds. Raise it when nodes accumulate hints faster than they can replay them within
       the default, for example after a node stayed down for a long time. Must be between ``1``
       and ``315360000`` (ten years). Default: ``300``, in effect once every node runs a version
       that knows the option.
   * - ``max_type_nesting``
     - integer
     - ``CLUSTER``
     - Maximum nesting depth of a type in a client statement. Collections, tuples, vectors and
       user types each add a level. Accepts ``1`` to ``4294967295``. Default: ``32``.
       Raise the limit only for an existing schema with deeper types, and only to the depth of
       those types. A type nested much deeper can crash a node.
   * - ``lsa_background_reclaim_goal_in_mb``
     - integer
     - ``CLUSTER``, ``DATACENTER``, ``RACK``, ``NODE``
     - Amount of free memory per shard, in MiB, which the background memory reclaimer tries to
       maintain, so that allocations do not have to reclaim memory synchronously. Must be ``0`` or
       greater; a value above the shard's memory is capped at it. ``0`` disables background
       reclaiming. Default: ``60``.
   * - ``parquet_writer_memory_fraction``
     - float
     - ``CLUSTER``, ``DATACENTER``, ``RACK``, ``NODE``
     - The fraction of a shard's memory that the writers of Parquet SSTables on the shard share
       for their row group buffers. A writer's row groups are at most this budget divided by the
       number of such writers, and at least one page set. Nothing waits for the budget. ``0``
       makes every row group one page set long. Range: ``0`` to ``1``. Default: ``0.05``. A
       writer applies a change at its next page set boundary.
   * - ``compaction_controller``
     - text
     - ``CLUSTER``
     - Which controller sets the shares of regular compaction: ``backlog_proportional`` sets
       them from the compaction backlog, ``rate_matching`` so that compaction keeps up with
       the work ingestion creates. Every node switches as soon as the value changes.
       Default: ``backlog_proportional``. A new cluster created with the installed
       ``initial-cluster-config.cql`` starts with ``rate_matching``, see :ref:`cql-cluster-config-initial`.
   * - ``compaction_rate_matching_controller_shadow_mode``
     - boolean
     - ``CLUSTER``
     - For testing the ``rate_matching`` compaction controller only. While the
       ``backlog_proportional`` controller sets the shares of regular compaction, also run the
       ``rate_matching`` one, without setting them, and log the shares it would set and what led
       to them. Default: ``false``.
   * - ``compaction_rate_matching_controller_rate_window_in_seconds``
     - integer
     - ``CLUSTER``
     - The window, in seconds, over which the rate-matching compaction controller averages the
       flushes and compactions its target is based on. A longer window smooths out bursts of
       flushes, but follows a change in the workload more slowly. Applies to the compaction
       groups created after it changes. Range: at least 60. Default: ``1800``.
   * - ``compaction_rate_matching_controller_achieved_window_in_seconds``
     - integer
     - ``CLUSTER``
     - The window, in seconds, over which the rate-matching compaction controller averages the
       rate regular compaction runs at, which it compares with its target. Shorter than the
       rate window, so the comparison uses what compaction does now. Applies to the compaction
       groups created after it changes. Range: at least 60. Default: ``300``.
   * - ``compaction_rate_matching_controller_responsiveness``
     - float
     - ``CLUSTER``
     - How strongly each update of the rate-matching compaction controller moves the shares of
       regular compaction toward its target: it scales them by
       (target rate / achieved rate)^responsiveness. Lower values move the shares more
       gradually. Range: greater than 0, at most 1. Default: ``0.3``.
   * - ``compaction_rate_matching_controller_max_step``
     - float
     - ``CLUSTER``
     - The most the rate-matching compaction controller can change the shares of regular
       compaction by in one update, as a factor, either way. Range: greater than 1.
       Default: ``2``.
   * - ``cql_response_compression_threshold_in_bytes``
     - integer
     - ``CLUSTER``
     - CQL responses with a body smaller than this are sent uncompressed, even on connections that
       negotiated compression; compressing small bodies costs CPU and saves few or no bytes. CQL
       response bodies under 32 bytes grow under lz4, so the minimum, ``32``, compresses every
       response large enough to shrink.
       On links where packet count matters more than bytes, set it near the MTU payload (for example ``1400``, or
       ``8900`` with jumbo frames) so only responses spanning several packets are compressed. Must
       be between ``32`` and ``1048576`` (1 MiB). Default: ``64``.
   * - ``logstor_critical_disk_utilization_level``
     - float
     - ``CLUSTER``, ``DATACENTER``, ``RACK``, ``NODE``
     - The fraction of a shard's usable logstor disk space above which the shard rejects writes
       that add live data to logstor tables, with a critical disk utilization error. Deletes, and
       overwrites that do not grow the record, are still accepted. The usable space excludes the
       segments that logstor reserves for compaction and for the separator. Range: greater than 0,
       at most 1; ``1`` disables the check. Default: ``0.9``.
   * - ``logstor_critical_memory_utilization_level``
     - float
     - ``CLUSTER``, ``DATACENTER``, ``RACK``, ``NODE``
     - The fraction of a shard's memory that logstor, mostly its index, can use before the shard
       rejects writes that add keys to logstor tables, with a critical disk utilization error.
       Deletes and overwrites of existing keys are still accepted, but do not free index memory;
       truncating or dropping a table, or migrating tablets to other nodes, does. Range: greater
       than 0, at most 1; ``1`` disables the check. Default: ``0.6``.
   * - ``sstable_data_format``
     - text
     - ``CLUSTER``, ``KEYSPACE``, ``TABLE``
     - The format of the data of new SSTables of a table: ``native`` or ``parquet``. Default:
       ``native``. It applies to SSTables written after the change. System tables and tables with
       ``COMPACT STORAGE`` ignore it. A materialized view or a secondary index follows its base
       table. See :doc:`Parquet SSTables </architecture/sstable/sstable-parquet>`.
   * - ``parquet_row_group_size_in_kb``
     - integer
     - ``CLUSTER``, ``KEYSPACE``, ``TABLE``
     - The largest row group of new Parquet SSTables of a table, in KiB. Range: ``1`` to
       ``1048576``. Default: ``1024``. The memory budget of the writers
       (``parquet_writer_memory_fraction``) can make row groups smaller. See
       :doc:`Parquet SSTables </architecture/sstable/sstable-parquet>`.
   * - ``parquet_page_set_size_in_kb``
     - integer
     - ``CLUSTER``, ``KEYSPACE``, ``TABLE``
     - The size of a page set of new Parquet SSTables of a table, in KiB. Range: ``1`` to ``1024``.
       Default: ``128``.
   * - ``parquet_min_page_size_in_kb``
     - integer
     - ``CLUSTER``, ``KEYSPACE``, ``TABLE``
     - The smallest page of a column of new Parquet SSTables of a table, in KiB. Range: ``0`` to
       ``1024``. Default: ``8``.
   * - ``parquet_dictionary_page_size_limit_in_kb``
     - integer
     - ``CLUSTER``, ``KEYSPACE``, ``TABLE``
     - The size limit of a dictionary page of new Parquet SSTables of a table, in KiB. ``0``
       disables dictionary encoding. Range: ``0`` to ``1024``. Default: ``4``.
   * - ``parquet_max_streamed_row_group_size_in_kb``
     - integer
     - ``CLUSTER``, ``KEYSPACE``, ``TABLE``
     - The largest row group of a Parquet SSTable of a table that compaction, repair, streaming,
       view building, and scrub read whole, in KiB of the Data file. They read larger row groups
       page by page. ``0`` makes them read every row group page by page. Range: ``0`` to
       ``1048576``. Default: ``2048``. It applies to reads that start after the change. See
       :doc:`Parquet SSTables </architecture/sstable/sstable-parquet>`.

.. _cql-cluster-config-yaml-options:

Options also set in scylla.yaml
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The following options are also ``scylla.yaml`` parameters. A value set through CQL overrides the
node's own value on every node it applies to:

* While the value is stored, it is the option's effective value on the node, and ``system.config``
  shows it with the source ``cluster_config``.
* Writing the option through the REST API or ``UPDATE system.config`` is rejected, and a
  ``scylla.yaml`` reload does not change it.
* Removing the value with ``= NULL`` returns the node to the value it had when the option was
  first set through CQL. A ``scylla.yaml`` change made while the value was stored is not applied
  until the next ``scylla.yaml`` reload or restart.

.. list-table::
   :widths: 25 10 25 40
   :header-rows: 1

   * - Option
     - Type
     - Scopes
     - Description
   * - ``tablets_per_shard_goal``
     - integer
     - ``CLUSTER``
     - The goal for the maximum number of tablet replicas per shard that the tablet load balancer
       tries to keep; see :doc:`Tablets </architecture/tablets>`. Range: 1 to 4294967295. Without
       a stored value, each node uses its ``scylla.yaml`` value (default ``100``).
   * - ``object_storage_endpoints``
     - text
     - ``CLUSTER``
     - The object storage endpoints the nodes can use, as a JSON list of the entries that
       ``scylla.yaml`` takes, on one line and at most 4096 bytes long. The value must be valid
       JSON; it is stored in a compact form, so the stored value can differ from the one given in
       spacing. An entry with an unknown key, or with a key that does not apply to it, rejects
       the statement. The list replaces the
       ``scylla.yaml`` list of every node as a whole; entries are not merged. An endpoint that
       stays in the list can change only its credentials, and one that a keyspace uses cannot be
       removed. See :ref:`Configuring Object Storage <admin-object-storage-cql>`. Without a
       stored value, each node uses its ``scylla.yaml`` list.
