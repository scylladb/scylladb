Rolling Restart Procedure
=========================

This is a general procedure that describes how to perform a rolling restart. You can use this procedure where a restart of each node is required (changing the ``scylla.yaml`` file, for example).

.. note::

   Perform this procedure on one node at the time. Move to the next node **only after** validating the current node is up and running.

---------
Procedure
---------

1. Run :doc:`nodetool drain </operating-scylla/nodetool-commands/drain/>` command (ScyllaDB stops listening to its connections from the client and other nodes).

2. Stop the ScyllaDB node.

.. include:: /rst_include/scylla-commands-stop-index.rst

3. Update the relevant configuration file, for example, scylla.yaml the file can be found under ``/etc/scylla/``.

4. Start the ScyllaDB node. 

.. include:: /rst_include/scylla-commands-start-index.rst

5. If CQL is enabled (``start_native_transport: true``, the default), wait until ScyllaDB starts listening for CQL client connections on the native transport port:
   ``9042`` by default (``native_transport_port``), or ``9142`` if you use client-to-node encryption
   on the SSL port (``native_transport_port_ssl``). You can verify that CQL is up with
   :doc:`nodetool statusbinary </operating-scylla/nodetool-commands/statusbinary/>`, which returns ``running``.

6. Verify the node is up and has returned to the ScyllaDB cluster using :doc:`nodetool status </operating-scylla/nodetool-commands/status/>`.
   The node status must be ``UN`` (Up and Normal).

7. Repeat this procedure for all the relevant nodes in the cluster, one node at a time.
