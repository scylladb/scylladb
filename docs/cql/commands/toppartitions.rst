=============
toppartitions
=============

``EXECUTE COMMAND toppartitions`` samples the reads and writes of the node the statement is
sent to, like :doc:`nodetool toppartitions </operating-scylla/nodetool-commands/toppartitions>`.
It blocks for ``duration`` milliseconds and returns the ``list_size`` hottest partitions of each
kind across the sampled tables, one row each, ranked per table and kind.
A client-side timeout does not cancel the run; it ends when ``duration`` elapses, the
connection closes, or the node shuts down.

Parameters:

* ``local``: mandatory, must be ``true``
* ``keyspace_name``, ``table_name``: sample one keyspace or one table (default: all tables)
* ``duration``: sampling window in milliseconds (``-d``, default 5000, at most one hour)
* ``capacity``: sampler capacity (``-s``, default 256, at most 10000)
* ``list_size``: partitions reported per sampler (``-k``, default 10 or ``capacity`` if smaller, at most ``capacity``)
* ``kind``: ``'read'`` or ``'write'`` to report a single sampler (``-a``, default both)

Superusers can sample anything. Any other role can sample a single user table it has
``SELECT`` on, given by both ``keyspace_name`` and ``table_name``, for 1000 to 60000 ms with a ``capacity`` of at most 256.
As with ``SELECT``, a materialized view, an index or a CDC log table needs ``SELECT`` on its base table.
At most 4 runs can be in progress per node, counting ``nodetool toppartitions``. Roles that are not superusers can
start only 2 of them and ``nodetool toppartitions`` 3, so a superuser can always start one, and ``nodetool`` one
that a non-superuser cannot block. Further runs are rejected with ``InvalidRequest``.
Sampling a whole keyspace, all tables, or an internal table is superuser-only.

.. code-block:: cql

   EXECUTE COMMAND toppartitions WITH local = true AND keyspace_name = 'ks' AND table_name = 't'
       AND duration = 3000 AND capacity = 64 AND list_size = 5;

Example output (``t`` has an ``int`` partition key, so ``partition_key`` is the stringified integer):

.. code-block:: text

    keyspace_name | table_name | kind  | rank | partition_key | count | error
   ---------------+------------+-------+------+---------------+-------+-------
               ks |          t |  read |    0 |             0 |  4102 |     0
               ks |          t | write |    0 |             0 |  4102 |     0
