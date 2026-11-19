============
CQL Commands
============

.. toctree::
   :maxdepth: 1
   :hidden:

   commands/toppartitions

ScyllaDB runs built-in administrative commands over CQL with the ``EXECUTE COMMAND``
statement. The syntax follows Cassandra's CEP-38 (CQL Management API). ``INVOKE COMMAND``,
the spelling of Cassandra's implementation, is accepted as an alias.

``EXECUTE COMMAND``
-------------------

.. code-block:: cql

   EXECUTE COMMAND <name> [WITH <parameter> = <value> AND ...];
   INVOKE COMMAND <name> [WITH <parameter> = <value> AND ...];

Parameters are named and can be given in any order. Values are ordinary terms, so they can
be bind markers in a prepared statement or function calls. A user-defined function must be
named with its keyspace, since commands do not use the current keyspace. A command returns its result as rows.

Cluster-wide execution is planned; until then the ``local = true`` parameter is mandatory: it
runs the command on the node that receives the statement. The ``host_id`` parameter is reserved
for selecting the node to run on and is currently rejected.

Commands are superuser-only, so they need authentication enabled: with the default
``AllowAllAuthenticator`` every session is anonymous and gets ``Unauthorized``.

A running command ends early, with an error, when the client closes its connection or the node
shuts down.

Commands
--------

* :doc:`toppartitions </cql/commands/toppartitions>`: samples the hottest partitions, like ``nodetool toppartitions``.
