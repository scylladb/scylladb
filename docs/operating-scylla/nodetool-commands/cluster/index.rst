Nodetool cluster
================

.. toctree::
   :hidden:

   repair <repair>
   cleanup <cleanup>
   snapshot <snapshot>
   backup <backup>
   clearsnapshot <clearsnapshot>
   restore <restore>
   listsnapshots <listsnapshots>

**cluster** - Nodetool supercommand for running cluster operations.

Supported cluster suboperations
-------------------------------

* :doc:`repair </operating-scylla/nodetool-commands/cluster/repair>`  :code:`<keyspace>` :code:`<table>` - Repair one or more tablet tables.
* :doc:`cleanup </operating-scylla/nodetool-commands/cluster/cleanup>`  - Clean up all non tablet (vnode-based) keyspaces in a cluster
* :doc:`snapshot </operating-scylla/nodetool-commands/cluster/snapshot>`  - Take a cluster-wide snapshot of one or more keyspaces or tables.
* :doc:`backup </operating-scylla/nodetool-commands/cluster/backup>`  - Back up a cluster-wide snapshot to object storage.
* :doc:`clearsnapshot </operating-scylla/nodetool-commands/cluster/clearsnapshot>`  :code:`-t <tag>` :code:`[<keyspace> <table>]` - Clear the cluster snapshot with the given tag, or one table of it
* :doc:`restore </operating-scylla/nodetool-commands/cluster/restore>`  :code:`<keyspace>` - Restore a table from a cluster-wide backup in object storage.
* :doc:`listsnapshots </operating-scylla/nodetool-commands/cluster/listsnapshots>` - List the cluster snapshots and their tables
