============================================
Rebuild a Node After Losing the Data Volume
============================================

When running in ScyllaDB on EC2, it is recommended to use i3 type instances, storing the data on fast, ephemeral SSD drives.
Stopping the node and starting it for whatever reason means the data on the node is lost.
This data loss applies not only to i3 type instances but to the i2 type as well.
The good news is ScyllaDB is a HA database, and replicas of the data are stored on additional nodes.
This is also why it's highly recommended to use a replication factor of at least three per Data Center (for example, 1 DC, RF = 3, 2 DCs RF = 6).

To recover the data and rebuild the node, follow this procedure:

#. Open the ``/etc/scylla/scylla.yaml`` file.

#. Add, if not present, else edit, the ``replace_node_first_boot`` parameter and change it to the
   Host ID of the node before it restarted.
#. If other nodes in the cluster are also down, add the :confval:`ignore_dead_nodes_for_replace`
   parameter and set it to a comma-separated list of the Host IDs of all the other dead nodes.
   Otherwise, ScyllaDB rejects the operation because a node in the cluster is down and not ignored.
#. Stop ScyllaDB Server

   .. include:: /rst_include/scylla-commands-stop-index.rst

#. If there are multiple disks, execute a RAID setup for the disks by running the following script: ``/opt/scylladb/scylla-machine-image/scylla_create_devices``.
#. Start ScyllaDB Server

   .. include:: /rst_include/scylla-commands-start-index.rst

#. Revert the ``replace_node_first_boot`` and ``ignore_dead_nodes_for_replace`` settings to what they were before you ran this procedure.
   For ease of use, you can comment out these parameters.

