=================================
Tombstone Garbage Collection (GC)
=================================

Overview
--------

When you delete data, ScyllaDB does not remove it immediately. Instead, it writes
a tombstone - a marker that prevents the deleted data from being returned in query
results. Compaction removes the data covered by the tombstone, but the tombstone
itself may need to be kept after that compaction.

A tombstone must be kept as long as some replica may still hold the deleted data,
for example, because the replica was down when the data was deleted. If the tombstone
is removed too early, repair can copy the deleted data back from that replica, and
the deleted data is resurrected.

Removing tombstones that are no longer needed is called tombstone garbage collection
(GC). It must meet two requirements:

* Tombstones should not be kept longer than needed. A large number of tombstones
  slows down queries and uses disk space.
* A tombstone must not be removed before repair has synchronized it to all replicas.
  Otherwise, deleted data may be resurrected.

ScyllaDB offers two main ways to garbage-collect tombstones:

* Repair-based tombstone GC (default, recommended) - a tombstone is removed only after
  a repair that ran after the tombstone was written.
* Timeout-based tombstone GC - a tombstone is removed when it is older than the time
  set with the ``gc_grace_seconds`` option, whether or not repair has run.

You select the mode for each table with the ``tombstone_gc`` option. For the list of
modes, the default mode, and all options, see :ref:`Tombstones GC options <ddl-tombstones-gc>`.

Repair-based Tombstone GC (recommended)
---------------------------------------

With repair-based tombstone GC, a tombstone is removed only if it was written before
the last repair of its data. Tombstones written after the last repair are kept until
the next repair. Because repair synchronizes data between replicas, a tombstone that
is removed in this mode is already present on all replicas, so deleted data is not
resurrected. To handle writes that arrive out of order, a tombstone must also be older
than the last repair by a propagation delay. The default delay is 1 hour. If writes
and deletes in your workload can arrive out of order by more than that, increase the
delay so that it covers the longest such delay.

Repair-based tombstone GC has no time limit: if repair does not run, tombstones are
kept until it does. Run repair regularly so that tombstones do not accumulate.

Tables with a single replica (RF=1) are an exception: they cannot be repaired, so
in repair mode all their tombstones can be removed immediately, as in ``immediate`` mode.

Repair-based tombstone GC is the default mode for most tables. To set it explicitly,
use CREATE TABLE or ALTER TABLE. For example:

.. code-block:: cql

    ALTER TABLE ks.cf WITH tombstone_gc = {'mode':'repair'};

See :ref:`Tombstones GC options <ddl-tombstones-gc>` for the tables that use
a different default mode and for the propagation delay setting.

Timeout-based Tombstone GC
--------------------------

With timeout-based tombstone GC, a tombstone is removed when it is older than
``gc_grace_seconds``, whether or not repair has run. To prevent data resurrection,
every delete must be covered by a repair that starts after the delete and completes
before its tombstone is older than ``gc_grace_seconds``. A repair that started before
the delete does not cover it, even if it completes later. If a delete is not covered
this way, its tombstone may be removed before all replicas have it.

This makes timeout-based tombstone GC less robust than repair-based tombstone GC:

* You must schedule repairs so that the time between the starts of two repairs, plus
  the duration of a repair, is shorter than ``gc_grace_seconds``.
* Repair may take longer than expected, for example, when other tasks slow it down,
  and may not complete within ``gc_grace_seconds``.

To use timeout-based tombstone GC for a table:

#. If the table uses a different mode, run a full repair of the table first. Otherwise,
   tombstones older than ``gc_grace_seconds`` that have not been repaired yet are removed
   at the next compaction, and deleted data may be resurrected.

#. Set the ``tombstone_gc`` mode to ``timeout`` when you CREATE TABLE or ALTER TABLE.
   For example:

   .. code-block:: cql

      ALTER TABLE ks.cf WITH tombstone_gc = {'mode':'timeout'};

#. Optionally, change ``gc_grace_seconds``. The default is 864000 seconds (10 days).
   For example:

   .. code-block:: cql

      ALTER TABLE ks.cf WITH gc_grace_seconds = 80000;

   See :doc:`How to Change gc_grace_seconds for a Table </kb/gc-grace-seconds>`
   before you change it.

Other Tombstone GC Modes
------------------------

In rare cases, you may want to use one of the following modes:

* ``disabled`` - tombstones are never removed. This mode may be useful when you load
  data into the database and some of the data is not available yet.
* ``immediate`` - tombstones are removed at compaction, with no wait time and no repair
  requirement. Use this mode only for a table without user deletes, where data is
  removed only when its TTL expires and is not overwritten with a shorter TTL, for
  example, a table that uses the TWCS compaction strategy. Otherwise, a replica that
  missed a delete or such an overwrite may resurrect the old data.

See :ref:`Tombstones GC options <ddl-tombstones-gc>` for how to set these modes.

References
----------

* `Preventing Data Resurrection with Repair Based Tombstone Garbage Collection <https://www.scylladb.com/2022/06/30/preventing-data-resurrection-with-repair-based-tombstone-garbage-collection/>`_
  at the ScyllaDB blog.
* :doc:`ScyllaDB Repair </operating-scylla/procedures/maintenance/repair>`
* :doc:`Data Definition </cql/ddl>`
