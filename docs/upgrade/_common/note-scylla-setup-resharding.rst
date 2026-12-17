.. note::

   Running ``scylla_setup`` during the upgrade may trigger resharding of
   keyspaces that use vnodes, which may significantly extend the upgrade.
   Keyspaces that use :doc:`tablets </architecture/tablets>` are not resharded.
