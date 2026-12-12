Nodetool clearsnapshot
======================
**clearsnapshot** ``[-t <tag>] [<keyspace>...]`` - This command removes snapshots. By default, all the snapshots in all keyspaces are removed.
Use ``-t`` to remove only the snapshot with the given name (tag). List one or more keyspaces to remove snapshots only in these keyspaces.

For example:

All snapshots.

.. code-block:: shell

   nodetool clearsnapshot

All snapshots in a given keyspace.

.. code-block:: shell

   nodetool clearsnapshot <keyspace>

A specific snapshot name in all keyspaces.

.. code-block:: shell

   nodetool clearsnapshot -t <snapshot_name>

A specific snapshot name in multiple keyspaces.

.. code-block:: shell

   nodetool clearsnapshot -t <snapshot_name> <keyspace1> <keyspace2>

.. include:: nodetool-index.rst
