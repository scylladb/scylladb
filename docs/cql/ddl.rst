.. highlight:: cql

Data Definition
===============

CQL stores data in *tables*, whose schema defines the layout of said data in the table, and those tables are grouped in
*keyspaces*. A keyspace defines a number of options that apply to all the tables it contains, most prominently of
which is the replication strategy used by the keyspace. An application can have only one keyspace. However, it is also possible to 
have multiple keyspaces in case your application has different replication requirements. 

.. note::

    Schema updates require at least a quorum of nodes in a cluster to be available. 
    If the quorum is lost, it must be restored before a schema is updated. 
    See :doc:`Handling Node Failures </troubleshooting/handling-node-failures>` for details. 

This section describes the statements used to create, modify, and remove keyspaces and tables.

:ref:`CREATE KEYSPACE <create-keyspace-statement>`

.. _create-keyspace:

:ref:`USE <use-statement>`

.. _use:

:ref:`ALTER KEYSPACE <alter-keyspace-statement>`

.. _ALTER KEYSPACE:

:ref:`DROP KEYSPACE <drop-keyspace-statement>`

.. _DROP KEYSPACE:

:ref:`CREATE TABLE <create-table-statement>`

.. _CREATE TABLE:

:ref:`ALTER TABLE <alter-table-statement>`

.. _ALTER TABLE:

:ref:`DROP TABLE <drop-table-statement>`

.. _DROP TABLE:

:ref:`TRUNCATE <truncate-statement>`

.. _TRUNCATE:

:ref:`RESTORE TABLE <restore-table-statement>`

.. _RESTORE TABLE:

.. _data-definition:

Common Definitions
^^^^^^^^^^^^^^^^^^

Keyspace and table names are defined by the following grammar:

.. code-block:: cql

   keyspace_name: `name`
   table_name: [ `keyspace_name` '.' ] `name`
   name: `unquoted_name` | `quoted_name`
   unquoted_name: re('[a-zA-Z_0-9]{1, 192}')
   quoted_name: '"' `unquoted_name` '"'

Both keyspace and table names consist of only alphanumeric characters, cannot be empty, and are limited in
size to 192 characters (that limit exists mostly to avoid filenames, which may include the keyspace and table name, to go
over the limits of certain file systems). By default, keyspace and table names are case insensitive (``myTable`` is
equivalent to ``mytable``), but case sensitivity can be forced by using double-quotes (``"myTable"`` is different from
``mytable``).

.. note::

   We recommend using lowercase keyspace and table names. If you create a keyspace or table with a quoted name
   that contains uppercase letters (for example, ``"MyKeyspace"``), you need to use double quotes and the exact
   case every time you refer to it, and some tools and drivers may not handle such names correctly.

Further, a table is always part of a keyspace, and a table name can be provided fully-qualified by the keyspace it is
part of. If it is not fully-qualified, the table is assumed to be in the *current* keyspace (see :ref:`USE statement
<use-statement>`).

Further, valid column names are simply defined as:

.. code-block:: cql

   column_name: `identifier`

We also define the notion of statement options for use in the following section:

.. code-block:: cql

   options: `option` ( AND `option` )*
   option: `identifier` '=' ( `identifier` | `constant` | `map_literal` )

.. _create-keyspace-statement:

In all cases, for creating keyspaces and tables, if you are using :ref:`reserved keywords <appendix-A>`, enclose them in single or double-quotes.

CREATE KEYSPACE
^^^^^^^^^^^^^^^

A keyspace is created using a ``CREATE KEYSPACE`` statement:

.. code-block:: cql

   create_keyspace_statement: CREATE KEYSPACE [ IF NOT EXISTS ] `keyspace_name` [ WITH `options` ]

For example:

.. code-block:: cql

   CREATE KEYSPACE excalibur
   WITH replication = {'class': 'NetworkTopologyStrategy', 'DC1' : ['RAC1', 'RAC2', 'RAC3'], 'DC2' : 3}
   AND durable_writes = true;

The supported ``options`` are:

=================== ========== =========== =========== ===================================================================
name                 kind       mandatory    default    description
=================== ========== =========== =========== ===================================================================
``replication``      *map*      no                      The replication strategy and options to use for the keyspace (see
                                                        details below).
``durable_writes``   *simple*   no           true       Whether to use the commit log for updates on this keyspace
                                                        (disable this option at your own risk!). Disabling it can break
                                                        LWT linearizability on tablet-based tables, see
                                                        :ref:`Paxos State Tables <paxos-state-tables>`.
``tablets``          *map*      no                      Enables or disables tablets for the keyspace (see :ref:`tablets <tablets>`)
``consistency``      *simple*   no          `eventual`  Configures consistency mode for the keyspace (see :ref:`consistency <consistency-option>`).
``preferred_rack``   *map*      no                      The rack whose replicas should lead the keyspace's tablets (see
                                                        :ref:`preferred_rack <preferred-rack-option>`).
=================== ========== =========== =========== ===================================================================

A keyspace also accepts the options that can be set through CQL at the ``KEYSPACE`` scope, such as
``auto_repair_enabled`` and ``auto_repair_threshold_in_seconds``; setting one to ``NULL`` removes it from the keyspace. See
:doc:`configuring a cluster with CQL </cql/cluster-config>`.

The ``replication`` property is optional. Omitting it is equivalent to supplying an empty map (``replication = {}``),
and default value will be applied for each sub-option.
The ``replication`` property contains the ``'class'`` sub-option, which defines the replication strategy class to use.
If ``'class'`` is not specified, it defaults to ``'NetworkTopologyStrategy'``.
The rest of the sub-options depend on what replication strategy is used.
By default, ScyllaDB supports the following ``'class'``:

.. _replication-strategy:

SimpleStrategy
~~~~~~~~~~~~~~~

A simple strategy that defines a replication factor for data to be spread
across the entire cluster. This is generally not a wise choice for production
because it does not respect datacenter layouts and can lead to wildly varying
query latency. For a production ready strategy, see *NetworkTopologyStrategy* . *SimpleStrategy* supports a single mandatory argument:

========================= ====== ======= =============================================
sub-option                 type   since   description
========================= ====== ======= =============================================
``'replication_factor'``   int    all     The number of replicas to store per range.

                                          The replication factor should be equal to
                                          or lower than the number of nodes.
                                          Configuring a higher RF may prevent
                                          creating tables in that keyspace. 
========================= ====== ======= =============================================

.. note:: Using NetworkTopologyStrategy is recommended. Using SimpleStrategy will make it harder to add Data Center in the future.

NetworkTopologyStrategy
~~~~~~~~~~~~~~~~~~~~~~~

A production ready replication strategy that allows to set the replication
factor independently for each data-center. The rest of the sub-options are
key-value pairs where a key is a data-center name and its value is the
associated replication factor. Options:

===================================== ========= =============================================
sub-option                             type      description
===================================== ========= =============================================
``'<datacenter>'``                     int|list The number of replicas to store per range in
                                                the provided datacenter, or a :ref:`list of rack names <rack_list_rf>`
                                                to place replicas.

                                                :ref:`Rack list <rack_list_rf>` is only allowed
                                                for tablets-based keyspaces, and recommended.

                                                Altering from a rack list to numerical RF
                                                is not supported.

``'replication_factor'``               int      The number of replicas to use as a default
                                                per datacenter if not specifically provided.

                                                Note that this always defers to existing
                                                definitions or explicit datacenter settings.
                                                For example, to have three replicas per
                                                datacenter, supply this with a value of 3.

                                                The replication factor configured for a DC
                                                should be equal to or lower than the number
                                                of nodes in that DC. Configuring a higher RF
                                                may prevent creating tables in that keyspace.
===================================== ========= =============================================

If no datacenters are specified, and ``replication_factor`` is left unspecified,
then every rack in every datacenter receives a replica, except for racks comprised
of only :doc:`zero-token nodes </architecture/zero-token-nodes>`. Racks added after
the keyspace creation do not receive replicas.

When ``enforce_rack_list`` (or (deprecated) ``rf_rack_valid_keyspaces``) is enabled in the config and the keyspace is tablet-based,
the numeric replication factor is automatically expanded into a rack list when the statement is
executed, which can be observed in the DESCRIBE output afterwards. If the numeric RF is smaller than
the number of racks in a DC, a subset of racks is chosen arbitrarily.

Altering from a rack list to a numeric replication factor is not supported, except
for two cases. One is setting replication factor to 0, in which case the number of replicas is reduced to 0 in that DC.
The other is when the numeric replication factor is equal to the current number of replicas
for a given datacanter, in which case the current rack list is preserved.

Note that when ``ALTER`` ing keyspaces and supplying ``replication_factor``,
auto-expansion will only *add* new datacenters for safety, it will not alter
existing datacenters or remove any even if they are no longer in the cluster.
If you want to remove datacenters while still supplying ``replication_factor``,
explicitly zero out the datacenter you want to have zero replicas.

An example of auto-expanding datacenters with two datacenters: ``DC1`` and ``DC2``::

    CREATE KEYSPACE excalibur
        WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor' : 3}

    DESCRIBE KEYSPACE excalibur
        CREATE KEYSPACE excalibur WITH replication = {'class': 'NetworkTopologyStrategy', 'DC1': '3', 'DC2': '3'} AND durable_writes = true;


An example of auto-expanding and overriding a datacenter::

    CREATE KEYSPACE excalibur
        WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor' : 3, 'DC2': 2}

    DESCRIBE KEYSPACE excalibur
        CREATE KEYSPACE excalibur WITH replication = {'class': 'NetworkTopologyStrategy', 'DC1': '3', 'DC2': '2'} AND durable_writes = true;

An example that excludes a datacenter while using ``replication_factor``::

    CREATE KEYSPACE excalibur
        WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor' : 3, 'DC2': 0} ;

    DESCRIBE KEYSPACE excalibur
        CREATE KEYSPACE excalibur WITH replication = {'class': 'NetworkTopologyStrategy', 'DC1': '3'} AND durable_writes = true;

An example that excludes class and uses only datacenter options::

    CREATE KEYSPACE excalibur
        WITH replication = {'DC1': '3'} ;

    DESCRIBE KEYSPACE excalibur
        CREATE KEYSPACE excalibur WITH replication = {'class': 'NetworkTopologyStrategy', 'DC1': '3'} AND durable_writes = true;

An example that excludes datacenter options and uses only class::

    CREATE KEYSPACE excalibur
        WITH replication = {'class': 'NetworkTopologyStrategy'} ;

    DESCRIBE KEYSPACE excalibur
        CREATE KEYSPACE excalibur WITH replication = {'class': 'NetworkTopologyStrategy', 'DC1': '3', 'DC2': '2'} AND durable_writes = true;

An example that excludes both class and datacenter options::

    CREATE KEYSPACE excalibur
        WITH replication = {} ;

    DESCRIBE KEYSPACE excalibur
        CREATE KEYSPACE excalibur WITH replication = {'class': 'NetworkTopologyStrategy', 'DC1': '3', 'DC2': '2'} AND durable_writes = true;

An example that excludes the whole ``replication`` option::

    CREATE KEYSPACE excalibur ;

    DESCRIBE KEYSPACE excalibur
        CREATE KEYSPACE excalibur WITH replication = {'class': 'NetworkTopologyStrategy', 'DC1': '3', 'DC2': '2'} AND durable_writes = true;

.. _tablets:

The ``tablets`` property
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The ``tablets`` property enables or disables tablets-based distribution
for a keyspace. 

Options:

===================================== ====== =============================================
sub-option                             type  description
===================================== ====== =============================================
``'enabled'``                          bool  Whether or not to enable tablets for a keyspace
``'initial'``                          int   The number of tablets to start with (deprecated)
===================================== ====== =============================================

By default, a keyspace is created with tablets enabled. You can use the ``tablets`` option 
to opt out a keyspace from tablets-based distribution.

You may want to opt out if you plan to use features that are not supported for keyspaces
with tablets enabled. Keyspaces using tablets must also remain :term:`RF-rack-valid <RF-rack-valid keyspace>`
throughout their lifetime. See :ref:`Limitations and Unsupported Features <tablets-limitations>`
for details.

**The** ``initial`` **sub-option (deprecated)**

Setting ``initial`` acts like setting the ``min_tablet_count``
:ref:`per-table tablet option <cql-per-table-tablet-options>` for every table in the keyspace.
If a table sets its own ``tablets`` options, ScyllaDB uses the higher of the two tablet counts.

An example that creates a keyspace with at least 2048 tablets per table::

    CREATE KEYSPACE excalibur
    WITH replication = {
        'class': 'NetworkTopologyStrategy',
        'replication_factor': 3,
    } AND tablets = {
        'initial': 2048
    };

Note that the ``initial`` tablets option was deprecated.
Please use :ref:`Per-table tablet options <cql-per-table-tablet-options>` instead.

See :doc:`Data Distribution with Tablets </architecture/tablets>` for more information about tablets.

Keyspace storage options
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

By default, SStables of a keyspace are stored locally.
As an alternative, you can configure your keyspace to be stored
on Amazon S3 or another S3-compatible object store.
See :ref:`Keyspace storage options <cql-keyspace-storage-options>` for details.

.. _consistency-option:

Keyspace ``consistency`` options :label-caution:`Experimental`
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Experimental option that allows to configure consistency for all tables in
a keyspace.  By default the consistency is `eventual`. But you can change
it to strong consistency by setting the `consistency` option to `local`
or `global` where `local` means that strong consistency is guaranteed
only for operations going to the same DC and `global` means that strong
consistency is guaranteed for operations going to all DCs. Note that
`local` or `global` consistencies are guaranteed only for requests that
are going to the same partition.

The ``consistency`` option cannot be changed after the keyspace is created. To change
it, recreate the keyspace. ``ALTER KEYSPACE`` accepts the current value and rejects any
other.

:doc:`Repair </operating-scylla/procedures/maintenance/repair>` doesn't apply to strongly
consistent keyspaces: Raft replicates their writes. A repair of their tables is refused,
:doc:`automatic repair </features/automatic-repair>` skips them, and neither the keyspace
nor its tables accept the automatic repair options.

Tables in a keyspace with `local` or `global` consistency do not support:

- ``counter`` columns
- materialized views and indexes
- CDC
- per-row TTL
- per-partition rate limits (``per_partition_rate_limit``)
- large data guardrails (``large_data_guardrails_enabled``)
- ``paxos_grace_seconds``
- the ``logstor`` storage engine

The ``speculative_retry`` option has no effect on them.

.. _preferred-rack-option:

Keyspace ``preferred_rack`` option :label-caution:`Experimental`
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``preferred_rack`` names the rack whose replicas should lead the tablets of a strongly
consistent keyspace::

  CREATE KEYSPACE ks
   WITH replication = { 'class': 'NetworkTopologyStrategy', 'dc1': ['rack1', 'rack2', 'rack3'] }
   AND consistency = 'global'
   AND preferred_rack = { 'dc1': 'rack1' };

Each tablet of a strongly consistent keyspace is a Raft group with one leader. The
leader executes strongly consistent writes and reads at ``QUORUM`` or ``LOCAL_QUORUM``.
Reads at ``ONE`` or ``LOCAL_ONE`` can be served by any replica. A rack list places one
replica of each tablet in every listed rack, so each tablet has exactly one replica in
the preferred rack. That replica is preferred as the leader: it becomes the leader of a
new tablet, and it is the first to start an election when the tablet loses its leader.

The preference is not a guarantee. When the replica in the preferred rack is
unavailable, for example during a rolling restart or a rack outage, another replica
leads the tablet. The keyspace stays available; only the benefit of the preferred rack
is lost. When the replica is back and has caught up, the leadership moves back to it
automatically, usually within seconds. Writes to the tablet pause briefly while the
leadership moves.

Benefits and costs of ``preferred_rack``:

- A client in the preferred rack reaches the leader without leaving its rack. The leader
  still needs a majority of the replicas to commit a write or confirm a read, so the
  request crosses racks once. When leaders are spread across all racks, most requests
  cross racks twice. This lowers latency and cross-zone traffic, which cloud providers
  usually charge for. Clients in other racks gain nothing.
- All leader-executed requests of the keyspace are handled by the nodes of one rack, so
  their throughput is limited by that rack. With three racks of equal size, that is
  about a third of the cluster's capacity.

The preferred rack handles all of the keyspace's strongly consistent traffic, so size it
for that traffic and add nodes to it when the traffic grows. The leaders are balanced
across the rack's nodes, like the tablets themselves. If the preferred rack goes down,
the other racks take over its traffic. Make sure they can handle it, or expect lower
throughput until the rack is back.

Use ``preferred_rack`` for latency- or cost-sensitive workloads whose clients run in a
single rack, for example one availability zone. For throughput-bound workloads, or
clients in several racks, leave it unset, and leadership is spread across all replicas.

``preferred_rack`` requires:

- ``consistency = 'global'``, and tablets;
- exactly one entry: one datacenter with one rack;
- the datacenter to be in the ``replication`` options, replicated with a
  :ref:`rack list <rack_list_rf>` rather than a numeric replication factor;
- the rack to be in that rack list.

The preferred rack can be changed, and an empty map unsets it::

  ALTER KEYSPACE ks WITH preferred_rack = { 'dc1': 'rack2' };
  ALTER KEYSPACE ks WITH preferred_rack = {};

The leadership then moves to the new rack within seconds. ``preferred_rack`` can be
altered together with ``replication``, in which case it takes effect once the new
replication does. It can't be altered while a replication change of the keyspace is in
progress, and the preferred rack can't be removed from the rack list unless
``preferred_rack`` is changed or unset in the same statement.

.. _use-statement:        
        
USE
^^^

The ``USE`` statement allows you to change the *current* keyspace (for the *connection* on which it is executed). Some objects in CQL are bound to a keyspace (tables, user-defined types, functions, ...), and the current keyspace is the
default keyspace used when those objects are referred without a fully-qualified name (that is, without being prefixed a
keyspace name). A ``USE`` statement simply takes the specified keyspace and uses the name as an argument for all future actions until this name is changed.

.. code-block:: cql

   use_statement: USE `keyspace_name`

.. _alter-keyspace-statement:

ALTER KEYSPACE
^^^^^^^^^^^^^^

An ``ALTER KEYSPACE`` statement lets you modify the options of a keyspace:

.. code-block:: cql

   alter_keyspace_statement: ALTER KEYSPACE `keyspace_name` WITH `options`

For instance::

  ALTER KEYSPACE Excelsior 
   WITH replication = { 'class' : 'NetworkTopologyStrategy', 'dc1' : 3, 'dc2' : 0};


The supported options are the same as :ref:`creating a keyspace <create-keyspace-statement>`.

ALTER KEYSPACE with Tablets 
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Modifying a keyspace with tablets enabled is possible and doesn't require any special CQL syntax. However, there are some limitations:

- The replication factor (RF) can be increased or decreased by at most 1 at a time. To reach the desired RF value, modify the RF repeatedly.
- The ``ALTER`` statement rejects the ``replication_factor`` tag. List the DCs explicitly when altering a keyspace. See :ref:`NetworkTopologyStrategy <replication-strategy>`.
- An RF change cannot be requested while another RF change is pending for the same keyspace. Attempting to execute an ``ALTER`` statement in this scenario will fail with an explicit error. Wait for the ongoing RF change to complete before issuing another ``ALTER`` statement.
- The ``ALTER`` statement may take longer than the regular query timeout, and even if it times out, it will continue to execute in the background.
- The replication strategy cannot be modified, as keyspaces with tablets only support ``NetworkTopologyStrategy``.
- The ``ALTER`` statement will fail if it would make the keyspace :term:`RF-rack-invalid <RF-rack-valid keyspace>`.
- After the ``ALTER`` statement that increases the RF finishes, client applications should be restarted. Without a restart, drivers will not know about new replicas, which may cause request imbalance.

.. _rack_list_rf:

Rack-list replication factor
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

With tablets, replication factor can be a rack list instead of a number. This will limit placement of replicas to those
specific racks in a given DC, with exactly one replica per rack. It guarantees that replicas never move across racks
during load balancing.

This is the recommended way of specifying replication with tablets. Some features will only work with keyspaces which
are using rack lists for replication factor, and attempt to use them will be rejected otherwise.
Also, load-balancing is more efficient if keyspaces specify replication like this.
The numerical replication factor for tablets will be deprecated in the future.

To create a keyspace using rack-list replication factor:

.. code-block:: cql

  CREATE KEYSPACE Excelsior
   WITH replication = { 'class' : 'NetworkTopologyStrategy', 'dc1' : ['RAC1', 'RAC2']};

The rack list can be altered, and it must differ by exactly one rack from the current list, with rack being either removed or added.
For example:

.. code-block:: cql

  CREATE KEYSPACE Excelsior
   WITH replication = { 'class' : 'NetworkTopologyStrategy', 'dc1' : ['RAC1', 'RAC2']};

  ALTER KEYSPACE Excelsior
   WITH replication = { 'class' : 'NetworkTopologyStrategy', 'dc1' : ['RAC1', 'RACK2', 'RAC3']};

  ALTER KEYSPACE Excelsior
   WITH replication = { 'class' : 'NetworkTopologyStrategy', 'dc1' : ['RAC2', 'RAC3']};

  ALTER KEYSPACE Excelsior
   WITH replication = { 'class' : 'NetworkTopologyStrategy', 'dc1' : ['RAC2', 'RAC3'], 'dc2': ['RAC4']};

Altering a rack list triggers tablet rebuild in the new rack, and the statement completes when rebuild is finished.
No need for manual repair afterwards.

An empty list is allowed, and it's equivalent to numeric replication factor of 0:

.. code-block:: cql

  ALTER KEYSPACE Excelsior
   WITH replication = { 'class' : 'NetworkTopologyStrategy', 'dc2' : []};


Altering from a rack list to a numeric replication factor is not supported.

Keyspaces which use rack lists are :term:`RF-rack-valid <RF-rack-valid keyspace>` if each rack in the rack list contains at least one node (excluding :doc:`zero-token nodes </architecture/zero-token-nodes>`).

.. _conversion-to-rack-list-rf:

Conversion to rack-list replication factor
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

To migrate a keyspace from a numeric replication factor to a rack-list replication factor, provide the rack-list replication factor explicitly in ALTER KEYSPACE statement. The number of racks in the list must be equal to the numeric replication factor. The replication factor can be converted in any number of DCs at once. In a statement that converts replication factor, no replication factor updates (increase or decrease) are allowed in any DC.

.. code-block:: cql

  CREATE KEYSPACE Excelsior
   WITH replication = { 'class' : 'NetworkTopologyStrategy', 'dc1' : 3, 'dc2' : 1} AND tablets = { 'enabled': true };

  ALTER KEYSPACE Excelsior
   WITH replication = { 'class' : 'NetworkTopologyStrategy', 'dc1' : ['RAC1', 'RAC2', 'RAC3'], 'dc2' : ['RAC4']} AND tablets = { 'enabled': true };

.. _fix-rf-change-tablet-rebuilds:

Fixing invalid replica state with RF change
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

If a tablet rebuild fails during an RF change, the state of replicas will be invalid, even though the RF change is marked as successful. The missing replicas will be eventually added in the background. However, until then, the following RF changes will fail.

To fix the state of replicas in the foreground, retry the previous ALTER KEYSPACE statement, i.e. update the replication factor to the same value it currently has.

For example, if the following statement fails due to invalid replica state:

.. code-block:: cql

  ALTER KEYSPACE Excelsior WITH replication = { 'class' : 'NetworkTopologyStrategy', 'dc1' : 3, 'dc2' : 1} AND tablets = { 'enabled': true };

Check the current replication factor with DESCRIBE KEYSPACE:

.. code-block:: cql

  DESCRIBE KEYSPACE Excelsior;
  CREATE KEYSPACE Excelsior WITH replication = { 'class' : 'NetworkTopologyStrategy', 'dc1' : 3, 'dc2' : 2} AND tablets = { 'enabled': true };

Ensure that reaching the valid replicas state is possible (e.g. there is enough non-excluded racks) and alter keyspace with the current replication factor:

.. code-block:: cql

  ALTER KEYSPACE Excelsior WITH replication = { 'class' : 'NetworkTopologyStrategy', 'dc1' : 3, 'dc2' : 2} AND tablets = { 'enabled': true };

This should fix the state of replicas and allow future RF changes to succeed.

.. _drop-keyspace-statement:

DROP KEYSPACE
^^^^^^^^^^^^^

Dropping a keyspace can be done using the ``DROP KEYSPACE`` statement:

.. code-block:: cql

   drop_keyspace_statement: DROP KEYSPACE [ IF EXISTS ] `keyspace_name`

For instance::

    DROP KEYSPACE Excelsior;

Dropping a keyspace results in the immediate removal of that keyspace, including all the tables, UTD and
functions in it, and all the data contained in those tables.

.. include:: /getting-started/_common/note-reclaim-space.rst

If the keyspace does not exist, the statement will return an error unless ``IF EXISTS`` is used, in which case the
operation is a no-op.

.. _create-table-statement:

CREATE TABLE
^^^^^^^^^^^^

Creating a new table uses the ``CREATE TABLE`` statement:

.. code-block:: cql

   create_table_statement: CREATE TABLE [ IF NOT EXISTS ] `table_name`
                         : '('
                         :     `column_definition`
                         :     ( ',' `column_definition` )*
                         :     [ ',' PRIMARY KEY '(' `primary_key` ')' ]
                         : ')' [ WITH `table_options` ]
   
   column_definition: `column_name` `cql_type` [ TTL ] [ STATIC ] [ PRIMARY KEY]
   
   primary_key: `partition_key` [ ',' `clustering_columns` ]
   
   partition_key: `column_name`
                : | '(' `column_name` ( ',' `column_name` )* ')'
   
   clustering_columns: `column_name` ( ',' `column_name` )*
   
   table_options: COMPACT STORAGE [ AND `table_options` ]
                   : | CLUSTERING ORDER BY '(' `clustering_order` ')' [ AND `table_options` ]
                   : | scylla_encryption_options: '=' '{'[`cipher_algorithm` : <hash>]','[`secret_key_strength` : <len>]','[`key_provider`: <provider>]'}'
                   : | caching  '=' ' {'caching_options'}'
                   : | tablets '=' '{' `tablet_options` '}'
                   : | `options`
   
   clustering_order: `column_name` (ASC | DESC) ( ',' `column_name` (ASC | DESC) )*
   
   tablet_options: `tablet_option` [',' `tablet_option`]
                 : |
   
   tablet_option: 'expected_data_size_in_gb' ':' <int>
             : | 'min_per_shard_tablet_count' ':' <float>
             : | 'min_tablet_count' ':' <int>
             : | 'pow2_count' ':' ( 'true' | 'false' )

For instance::

    CREATE TABLE monkeySpecies (
        species text PRIMARY KEY,
        common_name text,
        population varint,
        average_size int
    ) WITH comment='Important biological records';

    CREATE TABLE timeline (
        userid uuid,
        posted_month int,
        posted_time uuid,
        body text,
        posted_by text,
        PRIMARY KEY (userid, posted_month, posted_time)
    ) WITH compaction = { 'class' : 'LeveledCompactionStrategy' };

    CREATE TABLE loads (
        machine inet,
        cpu int,
        mtime timeuuid,
        load float,
        PRIMARY KEY ((machine, cpu), mtime)
    ) WITH CLUSTERING ORDER BY (mtime DESC);

    CREATE TABLE users_picture (
        userid uuid,
        pictureid uuid,
        body text,
        posted_by text,
        PRIMARY KEY (userid, pictureid, posted_by)
    ) WITH compression = {'sstable_compression': 'LZ4Compressor'};


    CREATE TABLE data_atrest (
        pk text PRIMARY KEY, 
        c0 int
    ) WITH scylla_encryption_options = {  
       'cipher_algorithm' : 'AES/ECB/PKCS5Padding', 
       'secret_key_strength' : 128,  
       'key_provider': 'LocalFileSystemKeyProviderFactory',  
       'secret_key_file': '/etc/scylla/data_encryption_keys/secret_key'};

   CREATE TABLE caching (
                    k int PRIMARY KEY,
                    v1 int,
                    v2 int,
                ) WITH caching = {'enabled': 'true'};


A CQL table has a name and is composed of a set of *rows*. Creating a table amounts to defining which :ref:`columns
<column-definition>` the rows will be composed, which of those columns compose the :ref:`primary key <primary-key>`, as
well as optional :ref:`options <create-table-options>` for the table.

Attempting to create an already existing table will return an error unless the ``IF NOT EXISTS`` directive is used. If
it is used, the statement will be a no-op if the table already exists.


.. _column-definition:

Column definitions
~~~~~~~~~~~~~~~~~~

Every row in a CQL table has a set of predefined columns defined at the time of the table creation (or added later
using an :ref:`alter statement<alter-table-statement>`).

A :token:`column_definition` is primarily comprised of the name of the column defined and its :ref:`type <data-types>`,
which restricts which values are accepted for that column. Additionally, a column definition can have the following
modifiers:

``TTL``
    declares the column as being the expiration-time column for the
    `per-row TTL <https://docs.scylladb.com/stable/cql/cql-extensions.html#per-row-ttl>`_
    feature.

``STATIC``
    declares the column as being a :ref:`static column <static-columns>`.

``PRIMARY KEY``
    declares the column as being the sole component of the :ref:`primary key <primary-key>` of the table.

.. _static-columns:

Static columns
``````````````
Some columns can be declared as ``STATIC`` in a table definition. A column that is static will be “shared” by all the
rows belonging to the same partition (having the same :ref:`partition key <partition-key>`). For instance::

    CREATE TABLE t (
        pk int,
        t int,
        v text,
        s text static,
        PRIMARY KEY (pk, t)
    );

    INSERT INTO t (pk, t, v, s) VALUES (0, 0, 'val0', 'static0');
    INSERT INTO t (pk, t, v, s) VALUES (0, 1, 'val1', 'static1');

    SELECT * FROM t;
       pk | t | v      | s
      ----+---+--------+-----------
       0  | 0 | 'val0' | 'static1'
       0  | 1 | 'val1' | 'static1'

As can be seen, the ``s`` value is the same (``static1``) for both of the rows in the partition (the partition key in
that example being ``pk``, both rows are in that same partition): the 2nd insertion has overridden the value for ``s``.

Static columns have the following restrictions:

- tables with the ``COMPACT STORAGE`` option (see below) cannot use them.
- a table without clustering columns cannot have static columns (in a table without clustering columns, every partition
  has only one row, and so every column is inherently static).
- only non ``PRIMARY KEY`` columns can be static.

.. _primary-key:

The Primary key
~~~~~~~~~~~~~~~

Within a table, a row is uniquely identified by its ``PRIMARY KEY``, and hence all tables **must** define a PRIMARY KEY
(and only one). A ``PRIMARY KEY`` definition is composed of one or more of the columns defined in the table.
Syntactically, the primary key is defined by the keywords ``PRIMARY KEY``, followed by a comma-separated list of the column
names composing it within parenthesis. However, if the primary key has only one column, one can alternatively follow that
column definition by the ``PRIMARY KEY`` keywords. The order of the columns in the primary key definition matter.

A CQL primary key is composed of 2 parts:

- the :ref:`partition key <partition-key>` part. It is the first component of the primary key definition. It can be a
  single column or, using additional parenthesis, can be multiple columns. A table always has at least a partition key,
  the smallest possible table definition is::

      CREATE TABLE t (k text PRIMARY KEY);

- the :ref:`clustering columns <clustering-columns>`. Those are the columns after the first component of the primary key
  definition, and the order of those columns define the *clustering order*.

Some examples of primary key definition are:

- ``PRIMARY KEY (a)``: ``a`` is the partition key, and there are no clustering columns.
- ``PRIMARY KEY (a, b, c)``: ``a`` is the partition key, and ``b`` and ``c`` are the clustering columns.
- ``PRIMARY KEY ((a, b), c)``: ``a`` and ``b`` compose the partition key (this is often called a *composite* partition
  key), and ``c`` is the clustering column.


.. note:: A *null* value is not allowed as any partition-key or clustering-key column. A *null* value is *not* the same as an empty string.

.. _partition-key:

The partition key
`````````````````

Within a table, CQL defines the notion of a *partition*. A partition is simply the set of rows that share the same value
for their partition key. Note that if the partition key is composed of multiple columns, then rows belong to the same
partition only when they have the same values for all those partition key columns. So, for instance, given the following table
definition and content::

    CREATE TABLE t (
        a int,
        b int,
        c int,
        d int,
        PRIMARY KEY ((a, b), c, d)
    );

    SELECT * FROM t;
       a | b | c | d
      ---+---+---+---
       0 | 0 | 0 | 0    // row 1
       0 | 0 | 1 | 1    // row 2
       0 | 1 | 2 | 2    // row 3
       0 | 1 | 3 | 3    // row 4
       1 | 1 | 4 | 4    // row 5

``row 1`` and ``row 2`` are in the same partition, ``row 3`` and ``row 4`` are also in the same partition (but a
different one) and ``row 5`` is in yet another partition.

Note that a table always has a partition key and that if the table has no :ref:`clustering columns
<clustering-columns>`, then every partition of that table is only comprised of a single row (since the primary key
uniquely identifies rows and the primary key is equal to the partition key if there are no clustering columns).

The most important property of partition is that all the rows belonging to the same partition are guarantee to be stored
on the same set of replica nodes. In other words, the partition key of a table defines which of the rows will be
localized together in the cluster, and it is thus important to choose your partition key wisely so that rows that need
to be fetched together are in the same partition (so that querying those rows together require contacting a minimum of
nodes).

However, please note that there is a flip-side to this guarantee: as all rows sharing a partition key are guaranteed to
be stored on the same set of replica nodes, a partition key that groups too much data can create a hotspot.

Another useful property of a partition is that when writing data, all the updates belonging to a single partition are
done *atomically* and in *isolation*, which is not the case across partitions.

The proper choice of the partition key and clustering columns for a table is probably one of the most important aspects
of data modeling in ScyllaDB. It largely impacts which queries can be performed and how efficient they are.

.. note:: An empty string is *not* allowed as a partition key value. In a compound partition key (multiple partition-key columns), any or all of them may be empty strings. Empty string is *not* a Null value.


.. _clustering-columns:

The clustering columns
``````````````````````

The clustering columns of a table define the clustering order for the partition of that table. For a given
:ref:`partition <partition-key>`, all the rows are physically ordered inside ScyllaDB by that clustering order. For
instance, given::

    CREATE TABLE t (
        a int,
        b int,
        c int,
        PRIMARY KEY (a, b, c)
    );

    SELECT * FROM t;
       a | b | c
      ---+---+---
       0 | 0 | 4     // row 1
       0 | 1 | 9     // row 2
       0 | 2 | 2     // row 3
       0 | 3 | 3     // row 4

then the rows (which all belong to the same partition) are all stored internally in the order of the values of their
``b`` column (the order they are displayed above). So, where the partition keys of the table let you group rows on the
same replica set, the clustering columns control how those rows are stored on the replica. That sorting allows the
retrieval of a range of rows within a partition (for instance, in the example above, ``SELECT * FROM t WHERE a = 0 AND b
> 1 and b <= 3``) is very efficient.

.. note:: An empty string is allowed as a clustering key value. Empty string is *not* a Null value.


.. _create-table-options:

Table options
~~~~~~~~~~~~~

A CQL table has a number of options that can be set at creation (and, for most of them, :ref:`altered
<alter-table-statement>` later). These options are specified after the ``WITH`` keyword.

Amongst those options, two important ones cannot be changed after creation and influence which queries can be done
against the table: the ``COMPACT STORAGE`` option and the ``CLUSTERING ORDER`` option. Those, as well as the other
options of a table are described in the following sections.

.. _compact-tables:

Compact tables
``````````````

Support for compact tables has been deprecated.
By default, new tables cannot be created with the ``COMPACT STORAGE`` option, but existing tables continue to work as before.
To allow creating new COMPACT STORAGE tables, set the ``enable_create_table_with_compact_storage`` option to ``true`` in ``scylla.yaml``,
yet beware that support for compact tables is planned to be permanently removed in a future version.

..
   .. caution:: Since Apache Cassandra 3.0, compact tables have the exact same layout internally than non compact ones (for the
      same schema obviously), and declaring a table compact **only** creates artificial limitations on the table definition
      and usage. It only exists for historical reason and is preserved for backward compatibility And as ``COMPACT
      STORAGE`` cannot, as of Apache Cassandra |version|, be removed, it is strongly discouraged to create new table with the
      ``COMPACT STORAGE`` option.

A *compact* table is one defined with the ``COMPACT STORAGE`` option. This option is only maintained for backward
compatibility for definitions created before CQL version 3 and shouldn't be used for new tables. Declaring a
table with this option creates limitations for the table, which are largely arbitrary (and exists for historical
reasons). Amongst these limitations:

- a compact table cannot use collections nor static columns.
- if a compact table has at least one clustering column, then it must have *exactly* one column outside of the primary
  key ones. This implies that you cannot add or remove columns in particular after creation.
- a compact table is limited as to the indexes it can create, and no materialized view can be created on it.

.. _clustering-order:

Reversing the clustering order
``````````````````````````````

The clustering order of a table is defined by the :ref:`clustering columns <clustering-columns>` of that table. By
default, that ordering is based on the natural order of the clustering order, but the ``CLUSTERING ORDER`` lets you
change that clustering order to use the *reverse* natural order for some (potentially all) of the columns.

The ``CLUSTERING ORDER`` option takes the comma-separated list of the clustering column, each with an ``ASC`` (for
*ascendant*, e.g. the natural order) or ``DESC`` (for *descendant*, e.g. the reverse natural order). Note in particular
that the default (if the ``CLUSTERING ORDER`` option is not used) is strictly equivalent to using the option with all
clustering columns using the ``ASC`` modifier.

Note that this option is basically a hint for the storage engine to change the order in which it stores the row, but it
has three visible consequences:

- it limits which ``ORDER BY`` clause is allowed for :ref:`selects <select-statement>` on that table. You can only
  order results by the clustering order or the reverse clustering order. Meaning that if a table has two clustering columns
  ``a`` and ``b``,  and you define ``WITH CLUSTERING ORDER (a DESC, b ASC)``, then in queries, you will be allowed to use
  ``ORDER BY (a DESC, b ASC)`` and (reverse clustering order) ``ORDER BY (a ASC, b DESC)`` but **not** ``ORDER BY (a
  ASC, b ASC)`` (nor ``ORDER BY (a DESC, b DESC)``).
- it also changes the default order of results when queried (if no ``ORDER BY`` is provided). Results are always returned
  in clustering order (within a partition).
- it has a small performance impact on some queries as queries in reverse clustering order are slower than the one in
  forward clustering order. In practice, this means that if you plan on querying mostly in the reverse natural order of
  your columns (which is common with time series, for instance, where you often want data from the newest to the oldest),
  it is an optimization to declare a descending clustering order.

.. _create-table-general-options:

Other table options
```````````````````

.. _todo: review (misses cdc if nothing else) and link to proper categories when appropriate (compaction, for instance)

A table supports the following options:

.. list-table::
   :widths: 20 10 10 60
   :header-rows: 1

   * - Option
     - Kind
     - Default
     - Description
   * - ``comment``
     - simple
     - none
     - A free-form, human-readable comment.
   * - ``speculative_retry``
     - simple
     - 99PERCENTILE
     - :ref:`Speculative retry options <speculative-retry-options>`
   * - ``gc_grace_seconds``
     - simple
     - 864000
     - Time to wait before garbage collecting tombstones (deletion markers). See :ref:`Tombstones GC options <ddl-tombstones-gc>`.
   * - ``tombstone_gc``
     - mode
     - see below
     - The mode of garbage collecting tombstones. See :ref:`Tombstones GC options <ddl-tombstones-gc>`.
   * - ``bloom_filter_fp_chance``
     - simple
     - 0.01
     - The target probability of false-positive of the sstable bloom filters. Sstable bloom filters will be sized to provide the provided probability (thus lowering this value impact the size of bloom filters in-memory and on-disk).
   * - ``default_time_to_live``
     - simple
     - 0
     - The default expiration time (“TTL”) in seconds for a table.
   * - ``memtable_flush_period_in_ms``
     - simple
     - 0
     - Flush the memtables associated with this table if they were not flushed for ``memtable_flush_period_in_ms`` milliseconds. When set to ``0``, periodic flush is disabled. Cannot set to values lower than ``60000`` (1 minute). Default: ``0``.
   * - ``min_index_interval``
     - simple
     - 128
     - Minimum gap between summary entries: ScyllaDB will create summary entries with at least this amount of partitions between them. Controls the maximums density of the summary.
   * - ``max_index_interval``
     - simple
     - 2048
     - Not implemented (option value is ignored).
   * - ``auto_repair_enabled``
     - simple
     - inherited
     - Enable automatic repair for tablet-based tables. When not set for the table, the keyspace or cluster value applies. Set to ``NULL`` to remove the table setting. See :doc:`configuring a cluster with CQL </cql/cluster-config>`.
   * - ``auto_repair_threshold_in_seconds``
     - simple
     - inherited
     - Time in seconds since the start of the last successful repair of a tablet of the table after which it is eligible for automatic repair. A repair restricted to some hosts or datacenters does not count, and a tablet that was never repaired is eligible immediately. ``0`` disables time-based automatic repair. When not set for the table, the keyspace or cluster value applies. Set to ``NULL`` to remove the table setting. See :doc:`configuring a cluster with CQL </cql/cluster-config>`.
   * - ``auto_repair_threshold_size_fraction``
     - simple
     - inherited
     - Repair a tablet of the table once the average unrepaired size of its replicas reaches this fraction of their average SSTable size, without waiting for ``auto_repair_threshold_in_seconds``. Accepts a number from ``0`` to ``1``; ``0`` disables the size-based trigger. When not set for the table, the keyspace or cluster value applies. Set to ``NULL`` to remove the table setting. See :doc:`configuring a cluster with CQL </cql/cluster-config>`.
   * - ``auto_repair_threshold_min_size_in_bytes``
     - simple
     - inherited
     - Floor below which ``auto_repair_threshold_size_fraction`` is not consulted for a tablet of the table, so that a nearly empty tablet is not repaired over and over for a handful of bytes. Accepts ``0`` or more. When not set for the table, the keyspace or cluster value applies. Set to ``NULL`` to remove the table setting. See :doc:`configuring a cluster with CQL </cql/cluster-config>`.
   * - ``continuous_backup_enabled``
     - simple
     - inherited
     - Back up the table continuously, so that it can be restored to any point in time within ``continuous_backup_retention_seconds``. Setting ``true`` is rejected for a table that can't have it (see the option in :doc:`configuring a cluster with CQL </cql/cluster-config>`) and while ``continuous_backup_location`` is unset. When not set for the table, the keyspace or cluster value applies. Set to ``NULL`` to remove the table setting.
   * - ``continuous_backup_retention_seconds``
     - simple
     - inherited
     - How far back, in seconds, the table can be restored when ``continuous_backup_enabled`` is set. It can only be shorter than the cluster's. When not set for the table, the keyspace or cluster value applies. Set to ``NULL`` to remove the table setting. See :doc:`configuring a cluster with CQL </cql/cluster-config>`.
   * - ``compaction``
     - map
     - see below
     - :ref:`Compaction options <cql-compaction-options>`
   * - ``compression``
     - map
     - see below
     - :ref:`Compression options <cql-compression-options>`
   * - ``caching``
     - map
     - see below
     - :ref:`Caching Options <cql-caching-options>`
   * - ``cdc``
     - map
     - see below
     - :ref:`CDC Options <cdc-options>`
   * - ``tablet_options``
     - map
     - see below
     - :ref:`Per-table tablet options <cql-per-table-tablet-options>`
   * - ``large_data_guardrails_enabled``
     - simple
     - ``false``
     - Enables :ref:`large data guardrails <guardrails-large-data>` for this table.


.. _speculative-retry-options:

Speculative retry options
#########################

By default, ScyllaDB read coordinators only query as many replicas as necessary to satisfy
consistency levels: one for consistency level ``ONE``, a quorum for ``QUORUM``, and so on.
``speculative_retry`` determines when coordinators may query additional replicas, which is useful
when replicas are slow or unresponsive.  The following are legal values (case-insensitive):

========================= ================ =============================================================================
 Format                    Example          Description
========================= ================ =============================================================================
 ``XPERCENTILE``           90.5PERCENTILE   Coordinators record average per-table response times for all replicas.
                                            If a replica takes longer than ``X`` percent of this table's average
                                            response time, the coordinator queries an additional replica.
                                            ``X`` must be between 0 and 100, including those values.
                                            The value is rounded to the nearest 0.1 (1 decimal place).
 ``XP``                    90.5P            Synonym for ``XPERCENTILE``
 ``Yms``                   25ms             If a replica takes more than ``Y`` milliseconds to respond,
                                            the coordinator queries an additional replica.
 ``ALWAYS``                                 Coordinators always query all replicas.
 ``NONE``                                   Coordinators never query additional replicas.
========================= ================ =============================================================================

This setting does not affect reads with consistency level ``ALL`` because they already query all replicas.
It does not affect tables in keyspaces with :ref:`strong consistency <consistency-option>` either:
their reads query a single replica.

Note that frequently reading from additional replicas can hurt cluster performance.
When in doubt, keep the default ``99PERCENTILE``.

The default value for newly created tables which do not specify ``speculative_retry``
(``99PERCENTILE``) can be changed with the ``speculative_retry_user_table_default``
configuration option in ``scylla.yaml``. The option applies at table creation time
only; changing it does not affect already existing tables. The value used for a new
table is taken from the node that coordinates its creation, so the option should be
set identically on all nodes.


.. _cql-compaction-options:

Compaction options
##################

The ``compaction`` options must at least define the ``'class'`` sub-option, which defines the compaction strategy class
to use. The default supported class are ``'IncrementalCompactionStrategy'``,
``'LeveledCompactionStrategy'``, and ``'TimeWindowCompactionStrategy'``.
``'SizeTieredCompactionStrategy'`` is deprecated and is an alias of
``'IncrementalCompactionStrategy'``.
Custom strategy can be provided by specifying the full class name as a :ref:`string constant
<constants>`.

All default strategies support a number of common options, as well as options specific to
the strategy chosen (see the section corresponding to your strategy for details: :ref:`ICS <ics-options>`, :ref:`LCS <lcs-options>`, :ref:`TWCS <twcs-options>`, and :ref:`STCS <stcs-options>`).

.. _cql-compression-options:

Compression options
###################

The ``compression`` options define if and how the sstables of the table are compressed. The following sub-options are
available:

========================= =============== =============================================================================
 Option                    Default         Description
========================= =============== =============================================================================
 ``sstable_compression``   LZ4Compressor   The compression algorithm to use. Available compressors are
                                           LZ4Compressor, SnappyCompressor, DeflateCompressor, and ZstdCompressor.
 ``chunk_length_in_kb``    4               On disk SSTables are compressed by block (to allow random reads). This
                                           defines the size (in KB) of the block. Bigger values may improve the
                                           compression rate, but increases the minimum size of data to be read from disk
                                           for a read. Allowed values are powers of two between 1 and 128.
 ``crc_check_chance``      1.0             Not implemented (option value is ignored).
========================= =============== =============================================================================

.. crc_check_chance was promoted to a top-level table option since Cassandra 3.0, but we didn't do this.

For example, to enable compression:

.. code-block:: console

   
   CREATE TABLE id (id int PRIMARY KEY) WITH compression = {'sstable_compression': 'LZ4Compressor'};


For example, to disable compression:

.. code-block:: console

   CREATE TABLE id (id int PRIMARY KEY) WITH compression = {};


.. _cdc-options:

CDC options
###########

The following options can be used with Change Data Capture.

+---------------------------+-----------------+------------------------------------------------------------------------------------------------------------------------+
| option                    |  default        | description                                                                                                            |
+===========================+=================+========================================================================================================================+
| ``enabled``               | ``false``       | When set to ``true``, another table --- the CDC log table --- is created and associated with the table you are         |
|                           |                 | creating/altering (for example, customer_data). All writes made to this table (customer_data) are reflected in         |
|                           |                 | the corresponding CDC log table.                                                                                       |
+---------------------------+-----------------+------------------------------------------------------------------------------------------------------------------------+
| ``preimage``              | ``false``       | When set to ``true``, it saves the result of what a client performing a write would display if it has queried this     |
|                           |                 | table before making the write into the corresponding CDC log table.                                                    |
+---------------------------+-----------------+------------------------------------------------------------------------------------------------------------------------+
| ``ttl``                   | 86400 seconds   | Time after which data stored in CDC will be removed and won’t be accessible to the client anymore.                     |
|                           | 24 hours        |                                                                                                                        |
+---------------------------+-----------------+------------------------------------------------------------------------------------------------------------------------+

For example:

.. code-block:: cql

    CREATE TABLE customer_data (
        cust_id uuid,
        "cust_first-name" text,
        "cust_last-name" text,
        cust_phone text,
        "cust_get-sms" text,
        PRIMARY KEY (cust_id)
    ) WITH cdc = { 'enabled' : 'true', 'preimage' : 'true' };

.. _cql-caching-options:

Caching options
###############

Caching optimizes cache memory usage of a table. The cached data is weighed by size and access frequency.

+---------------------------+-----------------+------------------------------------------------------------------------------------------------------------------------+
| option                    |  default        | description                                                                                                            |
+===========================+=================+========================================================================================================================+
| ``enabled``               | ``TRUE``        | When set to TRUE enables caching on the specified table. Valid options are TRUE and FALSE.                             |
+---------------------------+-----------------+------------------------------------------------------------------------------------------------------------------------+


For example,

.. code-block:: cql

   CREATE TABLE caching (
                    k int PRIMARY KEY,
                    v1 int,
                    v2 int,
                ) WITH caching = {'enabled': 'true'};

.. _ddl-tombstones-gc:
.. _gc_grace_seconds:

Tombstones GC options
#######################

ScyllaDB inherited the ``gc_grace_seconds`` option from Apache Cassandra. The option allows you to specify the wait time 
(in seconds) before data marked with a deletion :term:`tombstone` is removed via compaction.
This option assumes that you run :term:`repair` during the specified time. Failing to run repair during the wait 
time may result in the resurrection of deleted data.

The ``tombstone_gc`` option allows you to prevent data resurrection. With the ``repair`` mode configured, :term:`tombstone` 
are only removed after :term:`repair` is performed. Unlike  ``gc_grace_seconds``, ``tombstone_gc`` has no time constraints - when 
the ``repair`` mode is on, tombstones garbage collection will wait until repair is run. For tables which use tablets ``repair``
mode is set by default.

You can enable the after-repair tombstone GC by setting the ``repair`` mode using 
``ALTER TABLE`` or ``CREATE TABLE``. For example:

.. code-block:: cql

    CREATE TABLE ks.cf (key blob PRIMARY KEY,  val blob) WITH tombstone_gc = {'mode':'repair'};

.. code-block:: cql

    ALTER TABLE ks.cf WITH tombstone_gc = {'mode':'repair'} ;

To support writes arriving out-of-order -- either due to natural delays, or user provided timestamps -- the repair mode has a propagation delay.
Out-of-order writes present a problem for repair mode tombstone gc. Consider the following example sequence of events:

1) Write ``DELETE FROM table WHERE key = K1`` arrives at the node.
2) Repair is run.
3) Compaction runs and garbage collects the tombstone for ``key = K1``.
4) Write ``INSERT INTO table (key, ...) VALUES (K1, ...)`` arrives at the node with timestamp smaller than that of the delete. The tombstone for ``key = K1`` should apply to this write, but it is already garbage collected, so this data is resurrected.

Propagation delay solves this problem by establishing a window before repair, where tombstones are not yet garbage collectible: a tombstone is garbage collectible if it was written before the last repair by at least the propagation delay.

The value of the propagation delay can be set via the ``propagation_delay_in_seconds`` parameter:

.. code-block:: cql

    CREATE TABLE ks.cf (key blob PRIMARY KEY, val blob) WITH tombstone_gc = {'mode':'repair', 'propagation_delay_in_seconds': 120};

.. code-block:: cql

    ALTER TABLE ks.cf WITH tombstone_gc = {'mode':'repair', 'propagation_delay_in_seconds': 120};

The default value of the propagation delay is 1 hour. This parameter should only be changed if your application uses user provided timestamps and writes and deletes can arrive out-of-order by more than the default 1 hour.

The following tombstone gc modes are available:

.. list-table::
   :widths: 20 80
   :header-rows: 1

   * - Mode
     - Description
   * - ``timeout``
     - Tombstone GC is performed after the wait time specified with ``gc_grace_seconds``.
   * - ``repair``
     - Tombstone GC is performed after repair is run (default).
   * - ``disabled``
     - Tombstone GC is never performed. This mode may be useful when loading data to the database, to avoid tombstone GC when part of the data is not yet available.
   * - ``immediate``
     - Tombstone GC is immediately performed. There is no wait time or repair requirement. This mode is useful for a table that uses the TWCS compaction strategy with no user deletes. After data is expired after TTL, ScyllaDB can perform compaction to drop the expired data immediately.

.. warning:: The ``repair`` mode is not supported for :term:`Colocated Tables <Colocated Table>` in this version.

The default tombstone-gc mode is ``repair`` for all tables that use ``NetworkTopologyStrategy`` or ``SimpleStrategy``, except for :term:`Colocated Tables <Colocated Table>`.
Tables which have a single replica (RF=1) don't need repair (and cannot be repaired either). For such tables, tombstone-gc mode ``repair`` acts the same as ``immediate`` mode would: all tombstones are immediately collectible.

Tombstone GC does not run on a materialized view or a secondary index, in any mode, until the view is built on every node. Its tombstones are kept until then, also while a node that has not finished its part of the build is down. Removing or :doc:`excluding </operating-scylla/nodetool-commands/excludenode>` such a node ends the wait. This includes a node that is joining the cluster. Adding a node suspends tombstone GC on views until they are built on the new node too. :doc:`nodetool viewbuildstatus </operating-scylla/nodetool-commands/viewbuildstatus>` shows the build progress per node.

.. _cql-per-table-tablet-options:

Per-table tablet options
########################

By default, ScyllaDB will allocate the initial number of tablets automatically.
Then on, tables may be automatically split if their average size is greater than twice
the ``target_tablet_size_in_bytes``, or merged if the average tablet size is less than
half the ``target_tablet_size_in_bytes``.

Other considerations, like the total number of tablet replicas per-shard, may also affect the tablet count.
Since each tablet replica has a constant memory overhead, ScyllaDB may limit the number of tablets to prevent
shards from running out-of-memory, in the presence of many tables.

The following per-table ``tablets`` options can be used to tune the tablet allocation logic for the table
if its data size, or performance requirements are known in advance.

=============================== =============== ===================================================================================
 Option                          Default         Description
=============================== =============== ===================================================================================
 ``expected_data_size_in_gb``   0               This option provides a hint for the anticipated table size, before replication.
                                                ScyllaDB will generate a tablets topology that matches that expectation (see details below).
                                                It can be set when the table is created to allocate more tablets for it,
                                                as if it already occupies that size.  This will prevent unnecessary tablet splits
                                                and tablet migrations during data ingestion.
                                                It can also be changed later in the table life cycle to induce tablet splits or merges
                                                to fit the new expected size.
                                                The minimum tablet count is calculated by dividing the expected data
                                                size by the ``target_tablet_size_in_bytes`` config option.
 ``min_per_shard_tablet_count`` 0               Used for ensuring that the table workload is well balanced in the whole cluster in a
                                                topology-independent way. A higher number of tablet replicas per shard may help balance
                                                the table workload more evenly across shards and across nodes in the cluster.
                                                For example, setting this to 10 means that shard overcommit is limited to 10%, regardless
                                                of cluster size.
                                                Note that ``min_per_shard_tablet_count`` supports floating point values and can be set to
                                                a value less than 1.  This is useful for clusters with large number of shards where the
                                                average number of tablet replicas owned by each shard is less than 1.
 ``min_tablet_count``           0               Determines the minimum number of tablets to allocate for the table.
                                                The hint is based on the deprecated keyspace ``initial`` tablets option.
                                                Note that the actual number of tablet replicas that are owned by each shard is a
                                                function of the tablet count, the replication factor in the datacenter, and the number
                                                of nodes and shards in the datacenter.  It is recommended to use higher-level options
                                                such as ``expected_data_size_in_gb`` or ``min_per_shard_tablet_count`` instead.
 ``max_tablet_count``           0               Sets the maximum number of tablets for the table. When set, the tablet count
                                                will not exceed this value, even if the table grows large enough to normally
                                                trigger tablet splits. This option is mainly intended for use during restore
                                                operations, to ensure that each SSTable fits entirely within a single tablet.
                                                This enables efficient file-based streaming during restore. Setting both
                                                ``min_tablet_count`` and ``max_tablet_count`` to the same value fixes the
                                                tablet count for the table.
 ``pow2_count``                 "true"          When set to ``true``, the tablet count of a table is always a power of 2. The
                                                count wanted due to all other factors is rounded up to the nearest power of 2.
=============================== =============== ===================================================================================

When allocating tablets for a new table, ScyllaDB uses the maximum of the ``initial`` tablets configured for the keyspace
and the minimum tablet count calculated from the table's ``tablets`` options, if any.
If multiple tablet options are provided, ScyllaDB uses the maximum tablet count derived by each option individually.
If the keyspace ``initial`` tablets is set to zero and no ``tablets`` options are provided,
ScyllaDB automatically calculates the number of tablets so that each shard would own at least one tablet replica,
scaled up by the ``tablets_initial_scale_factor`` configuration option.

ScyllaDB will not merge tablets when their average size drops below half the ``target_tablet_size_in_bytes``
if that would cause the table's tablet count to go below the minimum tablet count (including the keyspace
``initial`` tablets), or the per-shard tablet-count as per the above options.
This is useful for tables that go through rapid growth and shrink cycles.
If the table is shrunk for the long term and there are no special performance needs for the tablet, it is recommended
to drop the tablet options or to adjust them respectively, to fit the new requirements.

Other considerations:
#####################

- Adding new columns (see ``ALTER TABLE`` below) is a constant time operation. There is thus no need to try to
  anticipate future usage when creating a table.

.. _ddl-per-parition-rate-limit:

Limiting the rate of requests per partition
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

You can limit the read rates and writes rates into a partition by applying 
a ScyllaDB CQL extension to the CREATE TABLE or ALTER TABLE statements. 
See `Per-partition rate limit <https://docs.scylladb.com/stable/cql/cql-extensions.html#per-partition-rate-limit>`_ 
for details.

 .. REMOVE IN FUTURE VERSIONS - Remove the URL above (temporary solution) and replace it with a relative link (once the solution is applied).

.. _alter-table-statement:

ALTER TABLE
^^^^^^^^^^^

Altering an existing table uses the ``ALTER TABLE`` statement:

.. code-block:: cql

   alter_table_statement: ALTER TABLE `table_name` `alter_table_instruction`
   alter_table_instruction: ADD `column_name` `cql_type` ( ',' `column_name` `cql_type` )*
                          : | DROP `column_name` [ USING TIMESTAMP `timestamp` ]
                          : | DROP '(' `column_name` ( ',' `column_name` )* ')' [ USING TIMESTAMP `timestamp` ]
                          : | ALTER `column_name` TYPE `cql_type`
                          : | WITH `options`
                          : | TTL (`column_name` | NULL)
                          : | scylla_encryption_options: '=' '{'[`cipher_algorithm` : <hash>]','[`secret_key_strength` : <len>]','[`key_provider`: <provider>]'}'

For instance:

.. code-block:: cql

    ALTER TABLE addamsFamily ADD gravesite varchar;

    ALTER TABLE addamsFamily
           WITH comment = 'A most excellent and useful table';


    ALTER TABLE data_atrest (
        pk text PRIMARY KEY, 
        c0 int
    ) WITH scylla_encryption_options = {  
       'cipher_algorithm' : 'AES/ECB/PKCS5Padding', 
       'secret_key_strength' : 128,  
       'key_provider': 'LocalFileSystemKeyProviderFactory',  
       'secret_key_file': '/etc/scylla/data_encryption_keys/secret_key'};

    ALTER TABLE customer_data 
       WITH cdc = { 'enabled' : 'true', 'preimage' : 'true' };

The ``ALTER TABLE`` statement can:

- Add new column(s) to the table (through the ``ADD`` instruction). Note that the primary key of a table cannot be
  changed, and thus newly added column will, by extension, never be part of the primary key. Also, note that :ref:`compact
  tables <compact-tables>` have restrictions regarding column addition. Note that this is constant (in the amount of
  data the cluster contains) time operation.
- Remove column(s) from the table. This drops both the column and all its content, but note that while the column
  becomes immediately unavailable, its content is only removed lazily during compaction. Please also note the warnings
  below. Due to lazy removal, the altering itself is a constant (in the amount of data removed or contained in the
  cluster) time operation. A column that an index or a materialized view uses cannot be removed; drop the index or
  the view first.
- Change data type of the column to a compatible type.
- Change some of the table options (through the ``WITH`` instruction). The :ref:`supported options
  <create-table-options>` are the same that when creating a table (outside of ``COMPACT STORAGE`` and ``CLUSTERING
  ORDER`` that cannot be changed after creation). Note that setting any ``compaction`` sub-options has the effect of
  erasing all previous ``compaction`` options, so you need to re-specify all the sub-options if you want to keep them.
  The same note applies to the set of ``compression`` sub-options.
- Change or add any of the ``Encryption options`` above.
- Change or add any of the :ref:`CDC options <cdc-options>` above.
- Change or add per-partition rate limits. See :ref:`Limiting the rate of requests per partition <ddl-per-parition-rate-limit>`.
- Enable `per-row TTL <https://docs.scylladb.com/stable/cql/cql-extensions.html#per-row-ttl>`_
  using the given column as the expiration-time column, or disable per-row
  TTL on this table. If per-row TTL is already enabled, to change the choice
  of expiration-time column you must first disable per-row TTL and then
  re-enable it using the chosen column.

.. warning:: Dropping a column assumes that the timestamps used for the value of this column are "real" timestamp in
   microseconds. Using "real" timestamps in microseconds is the default is and is **strongly** recommended, but as
   ScyllaDB allows the client to provide any timestamp on any table, it is theoretically possible to use another
   convention. Please be aware that if you do so, dropping a column will not work correctly.

.. warning:: Once a column is dropped, it is allowed to re-add a column with the same name as the dropped one
   **unless** the type of the dropped column was a (non-frozen) column (due to an internal technical limitation).

It is also possible to drop a column with specified timestamp ``ALTER TABLE ... DROP ... USING TIMESTAMP ...``.
The purpose of this statement is to be able to safely restore schema (see :doc:`Backup and Restore Procedures </operating-scylla/procedures/backup-restore/index>`) in the case a column was dropped and re-added later.
The timestamp should be obtained by describing schema with internals ``DESC SCHEMA WITH INTERNALS`` (or other descriptions like ``DESC TABLE ks.cf WITH INTERNALS``)

For example: 
Let's say you have a table with some data. Then you drop one of the column and re-add it later.
In the future, when you wish to restore the schema, you **have to** also drop the column with specified timestamp (the same timestamp as the original drop)
and re-add it again.
Otherwise, you can resurrect your data (if you skip ``ALTER ... DROP/ADD ...`` entirely) 
or you can lose data inserted after column re-addition (if you drop the column without the timestamp).

.. warning:: Dropping a column with specified timestamp should only be used to restore schema from description (``DESCRIBE SCHEMA WITH INTERNALS``).

.. _drop-table-statement:

DROP TABLE
^^^^^^^^^^

Dropping a table uses the ``DROP TABLE`` statement:

.. code-block::
   
   drop_table_statement: DROP TABLE [ IF EXISTS ] `table_name`

Dropping a table results in the immediate removal of the table, including all data it contains and any associated secondary indexes.

.. include:: /getting-started/_common/note-reclaim-space.rst

If the table does not exist, the statement will return an error unless ``IF EXISTS`` is used, in which case the
operation is a no-op.

.. note:: Dropping a table that has materialized views is disallowed and will return an error. To do so, the materialized views that depend on the table must first be explicitly dropped. Refer to :doc:`Materialized Views </cql/mv>` for details.

.. _truncate-statement:

TRUNCATE
^^^^^^^^

A table can be truncated using the ``TRUNCATE`` statement:

.. code-block::
   
   truncate_statement: TRUNCATE [ TABLE ] `table_name`
                     : [ USING TIMEOUT `timeout` ]
   timeout: `duration` | `bind_marker`
   bind_marker: '?' | ':' `identifier`

Note that ``TRUNCATE TABLE foo`` is allowed for consistency with other DDL statements, but tables are the only object
that can be truncated currently and so the ``TABLE`` keyword can be omitted.

Truncating a table permanently removes all existing data from the table, but without removing the table itself.

The ``USING TIMEOUT`` clause allows specifying a timeout for a specific request.

For example::

  TRUNCATE TABLE users USING TIMEOUT 5m;

In a prepared statement, the timeout can be given as a bind marker::

  TRUNCATE TABLE users USING TIMEOUT ?;

.. caution:: Do not run any operation on a table that is being truncated. Truncate operation is an administrative operation, and running any other operation on the same table in parallel may cause the truncating table's data to end up in an undefined state.

.. _restore-table-statement:

RESTORE TABLE
^^^^^^^^^^^^^

A table that is backed up continuously can be restored to its state at an earlier time, as a new table:

.. code-block::

   restore_table_statement: RESTORE TABLE `table_name` FROM TABLE `table_name`
                          : [ USING TIMESTAMP `integer` ] [ WITH `options` ]

For example::

  RESTORE TABLE ks.new FROM TABLE ks.old WITH restore_timestamp = '2026-12-27T10:00:00Z';
  RESTORE TABLE ks.new FROM TABLE ks.old USING TIMESTAMP 1798365600000000;
  RESTORE TABLE ks.new FROM TABLE ks.old;

This creates the table ``ks.new``, with what ``ks.old`` had at the given time. ``ks.old`` doesn't change. The time is given
in one of two ways:

* ``restore_timestamp`` is a date and a time, with up to 3 digits after the second. Always write the time zone, such as ``Z``
  (UTC) or ``+0200``: without it, the time zone of the node that receives the statement is used.
* ``USING TIMESTAMP`` is a write timestamp, in **microseconds** since 1970, like the one that ``writetime()`` returns.

.. caution:: ``restore_timestamp`` doesn't accept a number. A number of microseconds can be used only in ``USING TIMESTAMP``.

Without a time, the new table has everything that was written before the statement. A time in the future is refused, but up to 10
seconds ahead it means the present, because the clock of the client may not be exact.

``RESTORE TABLE`` is based on the `statement of Amazon Keyspaces
<https://docs.aws.amazon.com/keyspaces/latest/devguide/cql.ddl.table.html>`_, and isn't available in Apache Cassandra.
``USING TIMESTAMP`` and the options ``views``, ``indexes`` and ``types`` are extensions of ScyllaDB. Of the options of Keyspaces,
only ``restore_timestamp`` is supported.

**Waiting for the restore.** The statement returns after it created the table, and the data is restored in the background.
Until it is complete, the table can't be read, written or changed. To know when it is ready, read its row in
``system.table_restores``::

  SELECT status, error, warnings FROM system.table_restores WHERE keyspace_name = 'ks' AND table_name = 'new';

The ``status`` is one of these:

* ``RESTORING``: the restore is still running. If ``error`` is not null, the restore is stuck now, and this is the reason and since
  when. The restore continues by itself after the problem is solved, and then ``error`` is null again. It may be waiting for
  a node that is down, if without this node the new table does not have a quorum of its replicas, or if this node may have writes
  from before the given time that it did not back up yet. It also waits for all the replicas if ``tombstone_gc`` of the table is
  ``timeout`` or ``immediate``. If the node will not come back, :doc:`remove it
  </operating-scylla/nodetool-commands/removenode>` from the cluster.
* ``DONE``: the table is ready. If a node was down when the restore ended, its replica of the table may lack data, as after any write
  while a node is down. :doc:`Repair </operating-scylla/procedures/maintenance/repair>` the table when the node is back.
* ``ABORTED``: the restore was aborted.

The column ``warnings`` is null unless something may be wrong with the restored data. When there is only a doubt, for example
because a part of the backup is damaged, was written by a newer version of ScyllaDB in a format that this version does not know, or
is encrypted with a key that was lost, or because some write has a timestamp in the future, the restore isn't refused, but this
column says what the problem is. There is also a warning if the last snapshot of the table is damaged, although in this case the
restore uses an earlier one, and restores the same data. If there is no earlier one, or if a key was lost, the restore first waits
for 10 minutes, and ``error`` says why, so that you can bring back the missing file or key. Then it continues without this data. The
statement also returns a warning if this is already known when it starts. Unlike ``error``, which is cleared when a stuck restore
continues, warnings are never removed, so check this column also when the ``status`` is ``DONE``.

A temporary problem that lasts more than 10 minutes, for example disks that are full, can look like a damaged snapshot. Then the
restore also uses an earlier snapshot. If there is one, it restores the same data, but may take much longer. If you know that there was
such a problem and that it is solved, drop the new table and restore it again.

The column ``restore_writetime`` is the time that the table is restored to, as a write timestamp in microseconds. The row is
deleted 7 days after the restore ended. To abort a restore, drop the new table with ``DROP TABLE``.

If ``ks.new`` already exists, also if it is still being restored, the statement returns an error and changes nothing. So it is
safe to send it again if you don't know whether it succeeded.

**Which times can be used.** The table must have had the option ``continuous_backup_enabled`` at the given time (see
:doc:`configuring a cluster with CQL </cql/cluster-config>`). Backups are kept for at least
``continuous_backup_retention_seconds``. If the table had this option since it was created, it can be restored to any time since
then. If the option was set later, the table can be restored to any time since its first snapshot was backed up after that,
usually a few seconds later.

If the option was then disabled, the table can still be restored to a time before that. Without a time, it is restored to its
state just before the option was disabled, and the statement returns a warning. The same rules apply if the option is enabled
again. Enabling it again doesn't add the writes that were made in the meantime: the table can't be restored to a time when the
option was disabled.

In this version, there are these exceptions:

* A backup can be restored only in the cluster that made it. If the whole cluster is destroyed, the backup can't be restored.
* If SSTables were loaded into the table (for example with ``nodetool refresh``), it can't be restored to a time after that and
  before its next snapshot, which is usually backed up a few seconds later.

**Dropped tables.** A table that had ``continuous_backup_enabled`` can be restored also after it was dropped, also under its old
name, until ``continuous_backup_retention_seconds`` passed since it was dropped, or since this option was disabled::

  RESTORE TABLE ks.t FROM TABLE ks.t;

Without a time, it is restored to its state just before it was dropped. If several tables had this name, one after the other, the
given time decides which of them is restored. If the keyspace was dropped too, create it again first.
To see which tables can be restored, and to which times, use::

  SELECT * FROM system.restorable_tables WHERE keyspace_name = 'ks';

It has a row for each range of times that a table can be restored to. A table has several ranges if, for example, its continuous
backup was disabled for a while: it can be restored to times before that and after that, but not to the times between them.

The restore finds the writes that were made until the given time by their timestamps. So the clocks of the nodes and of the
clients must be synchronized, and if you write with ``USING TIMESTAMP``, the timestamps must be the real times of the writes. Don't
use continuous backup for a table whose timestamps have another meaning, such as version numbers. A single write is always
restored entirely or not at all, but writes to different partitions within less than the difference between the clocks can be
restored as if they were made in another order.

**The last writes.** A table can be restored to the present, although the nodes back up their new writes only every
``continuous_backup_sealing_seconds``, because the restore first asks all the nodes to back up their last writes. If a node is
down, and it went down before it backed up all its writes until the given time, the restore waits until it is up again. If the
node is lost and was removed from the cluster, its last writes are missing from the restored table, unless another replica
received them, and there is a warning in ``system.table_restores``. So the last writes are usually lost only if all the replicas of the same data are lost.
These are usually the writes of the last ``continuous_backup_sealing_seconds``, and more if the object storage was unreachable.

**What isn't restored:**

* CDC, which is disabled in the new table. Enable it after the restore.
* Table-scope settings that are described in :doc:`configuring a cluster with CQL </cql/cluster-config>`, including
  ``continuous_backup_enabled``. Set them again if you need them. Unlike in Amazon Keyspaces, the new table isn't backed up
  unless you enable this, or it is enabled for the keyspace or the cluster.
* Data that expired since the given time. Expiration times don't change in the restore, so a value that was written with a TTL
  can't be read after its original expiration time, and in a table with :ref:`per-row TTL <cql-per-row-ttl>` the
  expired rows are deleted after the restore ends.

The new table has the columns and options that the source table had at the given time, also if they were changed later. It can be
in another keyspace, also with a different replication. The user-defined types that the table used are created there, unless
the keyspace already has them. If it has a different type with the same name, the statement returns an error, unless you choose
another name for the restored type, as explained below.

**Indexes and materialized views.** The new table also has the secondary indexes and materialized views that the source table had
at the given time. They are built after the data was restored, and the restore ends when they are ready:

* An index with a default name, such as ``old_v_idx``, gets the default name for the new table, ``new_v_idx``. An index with any
  other name keeps it, unless another index in this keyspace has this name. Then a number is added to it, and there is a warning.
* A materialized view keeps its name. If the keyspace already has a view or a table with this name, the statement returns an error.
  So to restore a table that still has materialized views into the same keyspace, choose other names for the new views, as explained
  below.

If the source table had indexes or materialized views, the keyspace of the new table must be able to have them. In particular, it
must be :term:`RF-rack-valid <RF-rack-valid keyspace>`. Otherwise, the statement returns an error, and you can restore the table
into another keyspace, or without its indexes and materialized views.

**Choosing names, or what not to restore.** The options ``views`` and ``indexes`` can give the restored materialized views and
indexes other names, or not restore them::

  RESTORE TABLE ks.new FROM TABLE ks.old WITH views = {'by_name': 'new_by_name', 'by_age': null};
  RESTORE TABLE ks.new FROM TABLE ks.old WITH views = {'*': 'new_*'} AND indexes = null;

* Each key in the map is the name of a view or an index of the source table, in the exact letter case. The value is its new name,
  or ``null`` to not restore it. The key ``'*'`` is for all those that are not in the map.
* A new name can have only letters, digits and underscores, up to 192 of them. It can't be ``null``, also not as a string.
* A ``*`` in a new name stands for the old name. So in the second example, the view ``by_name`` is restored as ``new_by_name``.
* ``null`` instead of a map means to restore none of them.
* Those that are not in the map are restored with the names described above. If a name that you chose is taken, the statement returns
  an error.

The option ``types`` gives other names to user-defined types in the same way. It is needed if the keyspace has a different type with
the same name. It can't have ``null``, because the table needs all its types::

  RESTORE TABLE ks.new FROM TABLE ks.old WITH types = {'address': 'old_address'};

**Encryption.** The backup of a table with :doc:`encryption at rest </operating-scylla/security/encryption-at-rest>` is encrypted
with the same key as its SSTables, and the new table has the encryption options that the source table had at the given time. If
the source wasn't encrypted then but is encrypted now, the new table isn't encrypted, and there is a warning. The
restore needs every key that encrypted the table since the last snapshot before the given time. If a key doesn't exist any more,
what it encrypted is missing from the new table, and there is a warning in ``system.table_restores``. If the key is in a local file
(``LocalFileSystemKeyProviderFactory``), all the nodes must have the same file. A statement that enables continuous backup for such a
table returns a warning, which says which nodes have different keys. All the nodes should also have the same
``user_info_encryption``: a node where it isn't enabled backs up in plain text. This is checked from time to time, and if the nodes
are different, it is in the log of one of them, and the metric ``scylla_pitr_encryption_differences`` isn't 0. If the key of a table
isn't available now, for example because the key server is down, nothing is backed up until it is available again, and the metric
``scylla_pitr_missing_encryption_key`` is 1. The backup then continues from where it stopped.

Only the data is encrypted. Anyone who can read the bucket can see the names of the keyspaces and tables, their full definitions
(columns, types, indexes, views, comments, and the names of encryption keys, but not the keys), and when and how much was written to
each table. The few largest partition and clustering keys of a table may also be visible. So limit who can read the bucket, even if
all the tables are encrypted.

**Permissions.** The statement needs the ``CREATE`` permission on the keyspace of the new table, and ``SELECT`` on ``ALL OBJECT
STORAGE``. The user gets all the permissions on the new table.

.. warning:: Any user with these two permissions can read every table that is backed up, by restoring it, even without a
   permission on the original table. ``ALL OBJECT STORAGE`` can't be limited to some of the tables. Before you grant ``SELECT`` on it
   for any purpose, consider that it allows this too.

* :doc:`Apache Cassandra Query Language (CQL) Reference </cql/index>`

.. include:: /rst_include/apache-copyrights.rst


.. Licensed to the Apache Software Foundation (ASF) under one
.. or more contributor license agreements.  See the NOTICE file
.. distributed with this work for additional information
.. regarding copyright ownership.  The ASF licenses this file
.. to you under the Apache License, Version 2.0 (the
.. "License"); you may not use this file except in compliance
.. with the License.  You may obtain a copy of the License at
..
..     http://www.apache.org/licenses/LICENSE-2.0
..
.. Unless required by applicable law or agreed to in writing, software
.. distributed under the License is distributed on an "AS IS" BASIS,
.. WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
.. See the License for the specific language governing permissions and
.. limitations under the License.
