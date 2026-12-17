
========
Nodetool
========

.. toctree::
   :maxdepth: 1
   :hidden:

   backup <nodetool-commands/backup>
   cfhistograms <nodetool-commands/cfhistograms>
   cfstats <nodetool-commands/cfstats>
   checkandrepaircdcstreams <nodetool-commands/checkandrepaircdcstreams>
   cleanup <nodetool-commands/cleanup>
   clearsnapshot <nodetool-commands/clearsnapshot>
   cluster <nodetool-commands/cluster/index>
   compact <nodetool-commands/compact>
   compactionhistory <nodetool-commands/compactionhistory>
   compactionstats <nodetool-commands/compactionstats>
   decommission <nodetool-commands/decommission>
   describecluster <nodetool-commands/describecluster>
   describering <nodetool-commands/describering>
   disableautocompaction <nodetool-commands/disableautocompaction>
   disablebackup <nodetool-commands/disablebackup>
   disablebinary <nodetool-commands/disablebinary>
   disablegossip <nodetool-commands/disablegossip>
   drain <nodetool-commands/drain>
   dropquarantinedsstables <nodetool-commands/dropquarantinedsstables>
   enableautocompaction <nodetool-commands/enableautocompaction>
   enablebackup <nodetool-commands/enablebackup>
   enablebinary <nodetool-commands/enablebinary>
   enablegossip <nodetool-commands/enablegossip>
   excludenode <nodetool-commands/excludenode>
   flush <nodetool-commands/flush>
   getcompactionthroughput <nodetool-commands/getcompactionthroughput>
   getendpoints <nodetool-commands/getendpoints>
   getsstables <nodetool-commands/getsstables>
   getstreamthroughput <nodetool-commands/getstreamthroughput>
   gettraceprobability <nodetool-commands/gettraceprobability>
   gossipinfo <nodetool-commands/gossipinfo>
   help <nodetool-commands/help>
   info <nodetool-commands/info>
   listsnapshots <nodetool-commands/listsnapshots>
   proxyhistograms <nodetool-commands/proxyhistograms>
   rebuild <nodetool-commands/rebuild>
   refresh <nodetool-commands/refresh>
   removenode <nodetool-commands/removenode>
   repair <nodetool-commands/repair>
   resetlocalschema <nodetool-commands/resetlocalschema>
   restore <nodetool-commands/restore>
   ring <nodetool-commands/ring>
   scrub <nodetool-commands/scrub>
   setcompactionthroughput <nodetool-commands/setcompactionthroughput>
   setlogginglevel <nodetool-commands/setlogginglevel>
   setstreamthroughput <nodetool-commands/setstreamthroughput>
   settraceprobability <nodetool-commands/settraceprobability>
   snapshot <nodetool-commands/snapshot>
   sstableinfo <nodetool-commands/sstableinfo>
   status <nodetool-commands/status>
   statusbackup <nodetool-commands/statusbackup>
   statusbinary <nodetool-commands/statusbinary>
   statusgossip <nodetool-commands/statusgossip>
   stop <nodetool-commands/stop>
   tablestats <nodetool-commands/tablestats>
   tasks <nodetool-commands/tasks/index>
   toppartitions <nodetool-commands/toppartitions>
   upgradesstables <nodetool-commands/upgradesstables>
   version <nodetool-commands/version>
   viewbuildstatus <nodetool-commands/viewbuildstatus>

The ``nodetool`` utility provides a simple command-line interface to the following exposed operations and attributes.

.. _nodetool-generic-options:

Nodetool generic options
========================

* ``-h <host>`` or ``--host <host>`` - The hostname or IP address of the ScyllaDB node (default: ``localhost``).
* ``-p <port>`` or ``--port <port>`` - The port of the REST API of the ScyllaDB node (default: ``10000``).
* ``--rest-api-port <port>`` - The port of the REST API of the ScyllaDB node; takes precedence over ``--port``.
* ``--`` - Separates command-line options from the list of argument(useful when an argument might be mistaken for a command-line option).

Supported Nodetool operations
=============================

The operations are grouped by task. Operations that are not listed below are currently not available.

Cluster and Node Information
----------------------------

* :doc:`describecluster </operating-scylla/nodetool-commands/describecluster/>` - Print the name, snitch, partitioner and schema version of a cluster.
* :doc:`describering </operating-scylla/nodetool-commands/describering/>` - :code:`<keyspace>`- Shows the partition ranges of a given keyspace.
* :doc:`getendpoints <nodetool-commands/getendpoints/>` :code:`<keyspace>` :code:`<table>` :code:`<key>`- Print the end points that owns the key.
* :doc:`gossipinfo </operating-scylla/nodetool-commands/gossipinfo/>` - Shows the gossip information for the cluster.
* :doc:`info </operating-scylla/nodetool-commands/info/>` - Print node information
* **netstats** - Print network information on provided host (connecting node by default)
* :doc:`ring <nodetool-commands/ring/>` - The nodetool ring command display the token ring information.
* :doc:`status </operating-scylla/nodetool-commands/status/>` - Print cluster information.

Topology Changes and Streaming
------------------------------

* :doc:`checkandrepaircdcstreams </operating-scylla/nodetool-commands/checkandrepaircdcstreams/>` - Checks and fixes CDC streams.
* :doc:`cleanup </operating-scylla/nodetool-commands/cleanup/>` - Triggers the immediate cleanup of keys no longer belonging to a node.
* :doc:`decommission </operating-scylla/nodetool-commands/decommission/>` - Decommission the node.
* :doc:`excludenode </operating-scylla/nodetool-commands/excludenode/>`- Mark nodes as permanently down.
* :doc:`getstreamthroughput </operating-scylla/nodetool-commands/getstreamthroughput>` - Print the throughput cap for SSTables streaming in the system
* :doc:`migrate-to-tablets </operating-scylla/procedures/config-change/migrate-vnodes-to-tablets>` - Manage vnodes-to-tablets migration (subcommands: start, upgrade, downgrade, status, finalize).
* **move** - Not supported.
* :doc:`rebuild </operating-scylla/nodetool-commands/rebuild/>` :code:`[<src-dc-name>]`- Rebuild data by streaming from other nodes
* :doc:`removenode </operating-scylla/nodetool-commands/removenode/>`- Remove node with the provided ID
* :doc:`setstreamthroughput </operating-scylla/nodetool-commands/setstreamthroughput>` - Set the throughput cap for SSTables streaming in the system

Node Control
------------

* :doc:`disablebinary </operating-scylla/nodetool-commands/disablebinary/>` - Disable native transport (binary protocol).
* :doc:`disablegossip </operating-scylla/nodetool-commands/disablegossip/>` - Disable gossip (effectively marking the node down).
* :doc:`drain </operating-scylla/nodetool-commands/drain/>` - Drain the node (stop accepting writes and flush all column families).
* :doc:`enablebinary </operating-scylla/nodetool-commands/enablebinary/>` - Re-enable native transport (binary protocol).
* :doc:`enablegossip </operating-scylla/nodetool-commands/enablegossip/>` - Re-enable gossip.
* :doc:`resetlocalschema </operating-scylla/nodetool-commands/resetlocalschema/>` - Reset the node's local schema (no longer supported).
* :doc:`statusbinary </operating-scylla/nodetool-commands/statusbinary/>` - Status of native transport (binary protocol).
* :doc:`statusgossip </operating-scylla/nodetool-commands/statusgossip/>` - Status of gossip.

Cluster-Wide Operations and Task Management
-------------------------------------------

* :doc:`cluster <nodetool-commands/cluster/index>` - Run a cluster operation.
* :doc:`tasks </operating-scylla/nodetool-commands/tasks/index>` - Manage tasks manager tasks.

Repair
------

* :doc:`repair <nodetool-commands/repair/>`  :code:`<keyspace>` :code:`<table>` - Repair one or more vnode tables.

Backup and Restore
------------------

* :doc:`backup <nodetool-commands/backup/>` - Copy SSTables from a specified keyspace's snapshot to a designated bucket in object storage.
* :doc:`clearsnapshot </operating-scylla/nodetool-commands/clearsnapshot/>` - This command removes snapshots.
* :doc:`disablebackup </operating-scylla/nodetool-commands/disablebackup/>` - Disable incremental backup (deprecated).
* :doc:`enablebackup </operating-scylla/nodetool-commands/enablebackup/>` - Enable incremental backup (deprecated).
* :doc:`listsnapshots </operating-scylla/nodetool-commands/listsnapshots/>` - Lists all the snapshots along with the size on disk and true size.
* :doc:`refresh </operating-scylla/nodetool-commands/refresh/>`- Load newly placed SSTables to the system without restart
* :doc:`restore </operating-scylla/nodetool-commands/restore/>` - Load SSTables from a designated bucket in object store into a specified keyspace or table
* :doc:`snapshot </operating-scylla/nodetool-commands/snapshot>` :code:`[-t tag] [-cf column_family] <keyspace>`  - Take a snapshot of specified keyspaces or a snapshot of the specified table.
* :doc:`statusbackup </operating-scylla/nodetool-commands/statusbackup/>` - Status of incremental backup (deprecated).

Compaction
----------

* :doc:`compact </operating-scylla/nodetool-commands/compact/>`- Force a (major) compaction on one or more column families.
* :doc:`compactionhistory </operating-scylla/nodetool-commands/compactionhistory/>` - Provides the history of compactions.
* :doc:`compactionstats </operating-scylla/nodetool-commands/compactionstats/>`- Print statistics on compactions.
* :doc:`disableautocompaction </operating-scylla/nodetool-commands/disableautocompaction/>` - Disable automatic compaction of a keyspace or table.
* :doc:`enableautocompaction </operating-scylla/nodetool-commands/enableautocompaction/>` - Enable automatic compaction of a keyspace or table.
* :doc:`getcompactionthroughput </operating-scylla/nodetool-commands/getcompactionthroughput>` - Print the throughput cap for compaction in the system
* :doc:`setcompactionthroughput </operating-scylla/nodetool-commands/setcompactionthroughput>` - Set the throughput cap for compaction in the system
* :doc:`stop </operating-scylla/nodetool-commands/stop/>` - Stop compaction operation.

SSTable Management
------------------

* :doc:`dropquarantinedsstables </operating-scylla/nodetool-commands/dropquarantinedsstables>` :code:`<keyspace>` :code:`<table>` Drop quarantined SSTables from the specified keyspace and table(s), or from all keyspaces if no keyspace is specified.
* :doc:`flush </operating-scylla/nodetool-commands/flush/>` - Flush one or more column families.
* :doc:`getsstables </operating-scylla/nodetool-commands/getsstables>` - Print the sstable filenames that own the key.
* :doc:`scrub </operating-scylla/nodetool-commands/scrub>` :code:`[-m mode] [--no-snapshot] <keyspace> [<table>...]` - Scrub the SSTable files in the specified keyspace or table(s)
* :doc:`sstableinfo </operating-scylla/nodetool-commands/sstableinfo>` - Get information about sstables per keyspace/table.
* :doc:`upgradesstables </operating-scylla/nodetool-commands/upgradesstables>` - Upgrades each table that is not running the latest ScyllaDB version, by rewriting SSTables.

Table Statistics and Performance
--------------------------------

* :doc:`cfhistograms <nodetool-commands/cfhistograms/>` - Provides statistics about a table, including number of SSTables, read/write latency, partition size and column count.
* :doc:`cfstats </operating-scylla/nodetool-commands/cfstats/>` - Provides in-depth diagnostics regard table.
* :doc:`proxyhistograms </operating-scylla/nodetool-commands/proxyhistograms/>` - Print statistic histograms for network operations
* **tablehistograms** see :doc:`cfhistograms <nodetool-commands/cfhistograms/>`
* :doc:`tablestats </operating-scylla/nodetool-commands/tablestats/>` - Provides in-depth diagnostics regard table. 
* :doc:`toppartitions </operating-scylla/nodetool-commands/toppartitions/>` - Samples the writes and reads on the node and reports the most active partitions in the specified table(s) and time frame.
* :doc:`viewbuildstatus </operating-scylla/nodetool-commands/viewbuildstatus/>` - Shows the progress of a materialized view build.

Logging and Tracing
-------------------

* **getlogginglevels** - Get the runtime logging levels.
* :doc:`gettraceprobability </operating-scylla/nodetool-commands/gettraceprobability>` - Displays the current trace probability value. 0 is disabled 1 is enabled.
* :doc:`setlogginglevel</operating-scylla/nodetool-commands/setlogginglevel>` - sets the logging level threshold for ScyllaDB classes
* :doc:`settraceprobability </operating-scylla/nodetool-commands/settraceprobability/>` ``<value>`` - Sets the probability for tracing a request. race probability value

General
-------

* :doc:`help </operating-scylla/nodetool-commands/help/>` - Display list of available nodetool commands.
* :doc:`version </operating-scylla/nodetool-commands/version>` - Print the Apache Cassandra version that ScyllaDB is most compatible with (not the ScyllaDB version).
