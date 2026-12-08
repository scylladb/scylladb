=================================
ScyllaDB Configuration Reference
=================================

This guide describes the commands that you can use to configure your ScyllaDB clusters.
The commands are all sent via the command line in a terminal and sudo or root access is not required as long as you have permission to execute in the directory.

For the full list of configuration parameters, with their descriptions and default values,
see :doc:`Configuration Parameters </reference/configuration-parameters>`.

A list of all ScyllaDB commands can be obtained by running

.. code-block:: none

   scylla --help

.. note:: This command displays all ScyllaDB commands as well as Seastar commands. The Seastar commands are listed as Core Options.

ScyllaDB Configuration Files and ScyllaDB Commands
--------------------------------------------------

All configuration parameters that you can set in the `scylla.yaml <https://github.com/scylladb/scylla/blob/master/conf/scylla.yaml>`_
configuration file can also be set as command line options. If a parameter is set both in ``scylla.yaml`` and on the
command line, the command line value is used. See the configuration precedence in
:doc:`Configuration Parameters </reference/configuration-parameters>` for all the places where a parameter can be set.

Some parameters do not appear in the default ``scylla.yaml`` file. You can still add them to the file or set them on the command line.

For example, in the case of ``cluster_name: 'Test Cluster'`` as seen in the `scylla.yaml <https://github.com/scylladb/scylla/blob/master/conf/scylla.yaml>`_ configuration parameters.

To send this configuration setting with the command line, run:

.. code-block:: none

   scylla --cluster-name 'Test Cluster'


As you can see from the example above, the general rule of thumb is:

#. Take a configuration parameter from the scylla.yaml file.
#. Prepend it with ``scylla --``.
#. In any place where there is an underscore, replace with a dash.
#. Run the command in a terminal.

For example, ``default_log_level`` in ``scylla.yaml`` becomes ``--default-log-level`` on the command line.

Some parameters take a map of values. For example, ``logger_log_level`` sets the log level of individual loggers.
In ``scylla.yaml``, set it as a YAML map:

.. code-block:: yaml

   logger_log_level:
       sstable: debug
       cql_server: trace

On the command line, set each map entry as ``key=value``. You can repeat the option:

.. code-block:: none

   scylla --logger-log-level sstable=debug --logger-log-level cql_server=trace

or separate the entries with a colon:

.. code-block:: none

   scylla --logger-log-level sstable=debug:cql_server=trace
