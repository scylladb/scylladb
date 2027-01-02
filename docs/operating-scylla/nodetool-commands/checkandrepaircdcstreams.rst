Nodetool checkAndRepairCdcStreams
===================================

Checks if CDC streams reflect the current cluster topology, and regenerates them if they don't.

This only concerns CDC on tables of vnode-based keyspaces. Run it after enabling CDC on such a table in a cluster where tablets are enforced; see :ref:`CDC stream changes <cdc-generations-tablets-enforced>`.


.. warning::

    Do not use this operation while performing other administrative tasks, such as 
    bootstrapping or decommissioning a node.


Usage
------

.. code:: console

    nodetool checkAndRepairCdcStreams

   
See Also
----------

:doc:`Change Data Capture (CDC) </features/cdc/index>`

.. include:: nodetool-index.rst

