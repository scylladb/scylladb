================================
Nodetool setcompactionthroughput
================================
**setcompactionthroughput** - Set the throughput cap for compaction in the system, in MiB/s

Setting zero throughput disables capping.

This command sets the ``compaction_throughput_mb_per_sec`` configuration parameter.
The limit applies only to automatic (regular) compactions. It does not apply to maintenance
compactions, such as major compaction (``nodetool compact``), cleanup, scrub, upgrade, or
off-strategy compaction. The throughput of maintenance compactions is limited by the
``maintenance_io_throughput_mb_per_sec`` configuration parameter.

See :doc:`Configuration Parameters </reference/configuration-parameters>` for details.

Syntax
-------
.. code-block:: console

   nodetool [options] setcompactionthroughput <value_in_mib>

See also

* :doc:`getcompactionthroughput <getcompactionthroughput>`

.. include:: nodetool-index.rst

