=============
toppartitions
=============

``EXECUTE COMMAND toppartitions`` samples the reads and writes of the node the statement is
sent to, like :doc:`nodetool toppartitions </operating-scylla/nodetool-commands/toppartitions>`.
It blocks for ``duration`` milliseconds and returns the ``list_size`` hottest partitions of each
kind across the sampled tables, one row each, ranked from 1 per table and kind. Each row starts with
``host_id``, the host ID of the sampled node, since the driver chooses the node a statement goes to.
A client-side timeout does not cancel the run; it ends when ``duration`` elapses, the
connection closes, or the node shuts down. There is no other way to cancel it, and it holds
one of the node's run slots (see below) until it ends.

Parameters:

* ``local``: mandatory, must be ``true``
* ``keyspace_name``, ``table_name``: sample one keyspace or one table (default: all tables)
* ``duration``: sampling window in milliseconds (``-d``, default 5000, at most 60000)
* ``capacity``: sampler capacity (``-s``, default 256, at most 10000). Each shard also holds at most
  2 MiB of partition keys per sampler, so with large keys it tracks fewer partitions, which shows as
  larger ``error`` values. A partition key larger than 2 MiB (possible only with a compound key)
  is not sampled.
* ``list_size``: partitions reported per sampler (``-k``, default 10 or ``capacity`` if smaller, at most ``capacity``)
* ``kind``: ``'read'`` or ``'write'`` to report a single sampler (``-a``, default both)

Only superusers can run it.
At most 4 runs can be in progress per node, counting ``nodetool toppartitions``, which can start only 3 of
them, so ``nodetool`` runs alone cannot lock out a superuser. Further runs are rejected with ``InvalidRequest``.

.. code-block:: cql

   EXECUTE COMMAND toppartitions WITH local = true AND keyspace_name = 'ks' AND table_name = 't'
       AND duration = 3000 AND capacity = 64 AND list_size = 5;

Example output (``t`` has an ``int`` partition key, so ``partition_key`` is the stringified integer):

.. code-block:: text

    host_id                              | keyspace_name | table_name | kind  | rank | partition_key | count | error
   --------------------------------------+---------------+------------+-------+------+---------------+-------+-------
    8d5ed9f4-7764-4dbd-bad8-43fddce94b7c |            ks |          t |  read |    1 |             0 |  4102 |     0
    8d5ed9f4-7764-4dbd-bad8-43fddce94b7c |            ks |          t | write |    1 |             0 |  4102 |     0
