========================
Configuration Parameters
========================

This section contains a list of properties that can be configured in ``scylla.yaml`` - the main configuration file for ScyllaDB.
In addition, properties that support live updates (liveness) can be updated via the ``system.config`` virtual table or the :doc:`REST API </operating-scylla/rest>`.

Live update means that parameters can be modified dynamically while the server
is running. If ``liveness`` of a parameter is set to ``true``, sending the ``SIGHUP``
signal to the server processes will trigger ScyllaDB to re-read its configuration
and override the current configuration with the new value.

**Updating Live-Updatable Parameters**

You can update a parameter that supports live updates in one of the following ways.
None of them requires a node restart.

* Edit ``scylla.yaml`` and send ``SIGHUP`` to the ScyllaDB process, for example,
  ``sudo kill -HUP $(pidof scylla)``. ScyllaDB re-reads ``scylla.yaml`` and applies
  the new values. Because the value is stored in ``scylla.yaml``, it is kept after
  a restart.
* Update the ``system.config`` virtual table with CQL, for example:

  .. code-block:: cql

     UPDATE system.config SET value = '64' WHERE name = 'compaction_throughput_mb_per_sec';

  The new value applies only to the node that receives the statement. It is not
  written to ``scylla.yaml``, so it is lost when the node restarts. Updates through
  ``system.config`` are allowed only when ``enable_cql_config_updates`` is ``true``
  (the default).
* Use the :doc:`REST API </operating-scylla/rest>`. Only some parameters have a
  REST API endpoint, for example, ``POST /storage_service/compaction_throughput``
  for ``compaction_throughput_mb_per_sec``. As with ``system.config``, the new value
  applies only to the node that receives the request and is lost when the node restarts.

To change a parameter for the whole cluster, update it on every node. To keep
the change after a restart, also update ``scylla.yaml`` on every node.

**Configuration Precedence**

As the parameters can be configured in more than one place, ScyllaDB applies them
in the following order, with the first having the highest priority:

#. A value set through CQL cluster configuration, for the parameters that support it
   (see :ref:`Options also set in scylla.yaml <cql-cluster-config-yaml-options>`).
   While it is set, it takes precedence over all the node-local sources below.
#. Live update via ``scylla.yaml`` (with ``SIGHUP``) or REST API
#. ``system.config`` table
#. command line options
#. ``scylla.yaml``

In addition to the per-node options in ``scylla.yaml``, cluster-configuration options are set
through CQL and are automatically applied by all nodes in the cluster. See
:doc:`Configuring a Cluster with CQL </cql/cluster-config>` for those options.

.. scylladb_config_list:: ../../db/config.hh ../../db/config.cc
  :template: db_config.tmpl
  :value_status: Used
