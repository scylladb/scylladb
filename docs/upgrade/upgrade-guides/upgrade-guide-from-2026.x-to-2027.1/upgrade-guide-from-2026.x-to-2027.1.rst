.. |SCYLLA_NAME| replace:: ScyllaDB

.. |SRC_VERSION| replace:: 2026.x
.. |NEW_VERSION| replace:: 2027.1

.. |SCYLLA_METRICS| replace:: ScyllaDB Metrics Update - ScyllaDB 2026.x to 2027.1
.. _SCYLLA_METRICS: ../metric-update-2026.x-to-2027.1

=======================================================================================
Upgrade from |SCYLLA_NAME| |SRC_VERSION| to |SCYLLA_NAME| |NEW_VERSION|
=======================================================================================

This document describes a step-by-step procedure for upgrading from |SCYLLA_NAME| |SRC_VERSION| 
to |SCYLLA_NAME| |NEW_VERSION| and rollback to version |SRC_VERSION| if necessary.

This guide covers upgrading ScyllaDB on Red Hat Enterprise Linux (RHEL), CentOS, Debian, 
and Ubuntu. See `OS Support by Platform and Version <https://docs.scylladb.com/stable/versioning/os-support-per-version.html>`_ 
for information about supported versions. It also applies when using the ScyllaDB official image on EC2, GCP, or Azure.

See `Upgrade Policy <https://docs.scylladb.com/stable/versioning/upgrade-policy.html>`_ for the ScyllaDB upgrade policy.

Before You Upgrade ScyllaDB
==============================

**Upgrade Your Driver**

If you're using a `ScyllaDB driver <https://docs.scylladb.com/stable/drivers/index.html>`_, 
upgrade the driver before upgrading ScyllaDB. The latest two versions of each driver 
are supported. See `Driver Support <https://docs.scylladb.com/stable/versioning/driver-support.html>`_.

**Upgrade ScyllaDB Monitoring Stack**

If you're using the ScyllaDB Monitoring Stack, verify that your Monitoring Stack 
version supports the ScyllaDB version to which you want to upgrade. See 
`ScyllaDB Monitoring Stack Support Matrix <https://monitoring.docs.scylladb.com/stable/reference/matrix.html>`_.
  
We recommend upgrading the Monitoring Stack to the latest version.

**Check TLS Priority Strings**

|NEW_VERSION| defaults ``priority_string`` to TLS 1.3 only. Before upgrading:

* If a node sets ``priority_string`` in ``server_encryption_options`` to a value
  without TLS 1.3, it cannot connect to upgraded nodes. Change the value to allow
  both TLS 1.2 and TLS 1.3, for example
  ``SECURE128:-VERS-ALL:+VERS-TLS1.2:+VERS-TLS1.3:-GROUP-FFDHE2048:-RSA:-DHE-RSA``, and restart
  the nodes one at a time, so that every node uses it before any node is upgraded.
  This value disables the static RSA and DHE-RSA key exchanges of TLS 1.2. If a
  node's current value, or a client or server you set this value for, supports
  neither ECDHE nor TLS 1.3, remove ``:-DHE-RSA`` (and ``:-GROUP-FFDHE2048`` for
  2048-bit DHE) if it supports DHE, or ``:-RSA`` if it supports only static RSA,
  until it supports ECDHE or TLS 1.3.
* To find CQL clients that connect with a TLS version older than 1.3, run the
  following on each node; ``system.clients`` lists only the connections to the
  node you query, and only current connections, so also check clients that
  connect only from time to time. The ``ssl_protocol`` column is populated in
  ScyllaDB 2025.4 and later:

  .. code-block:: cql

     SELECT address, port, driver_name, driver_version, ssl_protocol
     FROM system.clients
     WHERE ssl_protocol IN ('SSL3.0', 'TLS1.0', 'TLS1.1', 'TLS1.2') ALLOW FILTERING;

* If a CQL or Alternator client does not support TLS 1.3, set ``priority_string``
  in ``client_encryption_options`` (CQL) or ``alternator_encryption_options``
  (Alternator) to the same value. See :doc:`Client-to-Node Encryption </operating-scylla/security/client-node-encryption>`.
  If Alternator still takes its certificate from ``server_encryption_options``,
  also copy ``certificate`` and ``keyfile`` into ``alternator_encryption_options``.
  Clients that support only TLS 1.1 or older must be upgraded.
* If an HTTPS vector store does not support TLS 1.3, set ``priority_string`` in
  ``vector_store_encryption_options`` to the same value.
* If Encryption at Rest uses a key server (KMIP, KMS, GCP or Azure) that does not
  support TLS 1.3, set that key provider's ``priority_string`` to the same value.
  See :ref:`Encryption at Rest key providers <ear-key-providers>`.
* Object storage endpoints (S3, GCS or S3-compatible), AWS STS, and the GCS
  OAuth token server (the ``token_uri`` in the service-account credentials) must
  support TLS 1.3. Their TLS settings cannot be overridden.

**Check Security Options**

|NEW_VERSION| refuses to start if ``scylla.yaml`` sets one of the following options
to a value that it cannot use. Earlier versions start without the protection.

Correcting such a value turns the protection on, which can cut off clients or other
nodes that do not use it yet. Before the upgrade, set the value that matches the
current behavior, for example ``internode_encryption: none``, ``enabled: false`` or
``authenticator: AllowAllAuthenticator``. Turn the protection on after the upgrade. For
inter-node encryption, follow
:doc:`the procedure without downtime </operating-scylla/security/node-node-encryption>`.

* ``authenticator``, ``authorizer`` and ``alternator_enforce_authorization``.
  Earlier versions log ``Invalid value for authenticator``,
  ``Invalid value for authorizer`` or ``bad conversion`` at startup. The names of
  the authenticators and authorizers are case-sensitive.
  ``alternator_enforce_authorization`` must be a YAML boolean, such as ``true``,
  ``false``, ``yes`` or ``no``: ``1`` and ``0`` are refused in ``scylla.yaml``, although
  the command line accepts them.
* ``system_info_encryption`` and ``user_info_encryption``, if they are not a map, or
  have a key without a value, or with a list. Earlier versions log ``bad conversion``, ignore the whole
  option and write the data unencrypted.
* ``system_info_encryption`` and ``user_info_encryption``, if they have one of the following
  mistakes. Earlier versions do not report them.

  * An unrecognized key. The names are case-sensitive, so ``Enabled`` is refused. Earlier versions
    ignore the key, so a misspelled ``enabled`` leaves the data unencrypted, and a misspelled
    ``key_provider`` selects the local key provider. If you correct ``key_provider`` instead of
    removing it, keep the local key file, because the existing data still needs it.
  * No ``enabled`` key. Earlier versions leave the data unencrypted.
  * ``enabled`` with a value other than ``true`` or ``false`` (in any letter case), such as ``yes``, ``no`` or ``0``.
    Earlier versions **encrypt** the data in this case, so set it to ``true`` to keep the encryption.
  * ``enabled: true`` with ``key_provider`` set to ``none`` or to an empty string. Earlier versions
    write user tables unencrypted, or crash at startup if it is set in ``system_info_encryption``.

* ``server_encryption_options``, ``client_encryption_options`` and
  ``alternator_encryption_options``. ``internode_encryption`` must be ``none``,
  ``all``, ``dc``, ``rack`` or ``transitional``, the last four in lower case.
  ``enabled`` must be ``true`` or ``false``, and ``require_client_auth`` must be
  ``true``, ``false`` or ``optional``. ``1``, ``0``, ``no``, ``off`` and ``n`` keep their
  meaning. For example, ``ALL``, ``yes`` and ``on`` are refused, and so are other
  spellings of "off", such as ``disabled``. A key without a value, or with a list
  (for example ``cipher_suites: [...]``), is refused too, even if TLS is disabled:
  earlier versions log ``bad conversion`` and ignore the whole option.

CQL statements such as ``CREATE TABLE`` and ``ALTER TABLE`` refuse an unrecognized key in
``scylla_encryption_options``, which earlier versions ignore. Existing tables with such a key
keep working, but the output of ``DESCRIBE`` for them includes the key and can no longer be replayed,
for example to restore the schema from a backup. To remove the key from the table, set
``scylla_encryption_options`` again without it, using ``ALTER TABLE``. In an output that you already
saved, remove the key by hand.

**Check Feature Updates**

See the ScyllaDB Release Notes for the latest updates. The Release Notes are published 
at the `ScyllaDB Community Forum <https://forum.scylladb.com/c/scylladb-release-notes/>`_.

Upgrade Procedure
=================

A ScyllaDB upgrade is a rolling procedure that does **not** require full cluster shutdown.
For each of the nodes in the cluster, serially (i.e., one node at a time), you will:

* Check that the cluster's schema is synchronized
* Drain the node and backup the data
* Backup the configuration file
* Stop ScyllaDB
* Download and install new ScyllaDB packages
* Start ScyllaDB
* Validate that the upgrade was successful

.. caution:: 

   Apply the procedure **serially** on each node. Do not move to the next node before 
   validating that the node you upgraded is up and running the new version.

**During** the rolling upgrade, it is highly recommended:

* Not to use the new |NEW_VERSION| features.
* Not to run administration functions, such as repairs, refresh, rebuild, or add 
  or remove nodes. See `sctool <https://manager.docs.scylladb.com/stable/sctool/>`_ for suspending 
  ScyllaDB Manager's scheduled or running repairs.
* Not to apply schema changes.

Upgrade Steps
=============

Check the cluster schema
-------------------------

Make sure that all nodes have the schema synchronized before the upgrade. The upgrade 
procedure will fail if there is a schema disagreement between nodes.

.. code:: sh

   nodetool describecluster

Backup the data
-----------------------------------

Before any major procedure, like an upgrade, it is recommended to backup all the data 
to an external device. 
We recommend using `ScyllaDB Manager <https://manager.docs.scylladb.com/stable/backup/index.html>`_
to create backups.

Alternatively, you can use the ``nodetool snapshot`` command.
For **each** node in the cluster, run the following:

.. code:: sh

   nodetool drain
   nodetool snapshot

Take note of the directory name that nodetool gives you, and copy all the directories 
having that name under ``/var/lib/scylla`` to an external backup device.

When the upgrade is completed on all nodes, remove the snapshot with the 
``nodetool clearsnapshot -t <snapshot>`` command to prevent running out of space.

Backup the configuration file
------------------------------

Back up the ``scylla.yaml`` configuration file and the ScyllaDB packages
in case you need to rollback the upgrade.

.. tabs::

   .. group-tab:: Debian/Ubuntu

      .. code:: sh
         
         sudo cp -a /etc/scylla/scylla.yaml /etc/scylla/scylla.yaml.backup
         sudo cp /etc/apt/sources.list.d/scylla.list ~/scylla.list-backup

   .. group-tab:: RHEL/CentOS

      .. code:: sh
         
         sudo cp -a /etc/scylla/scylla.yaml /etc/scylla/scylla.yaml.backup
         sudo cp /etc/yum.repos.d/scylla.repo ~/scylla.repo-backup


Gracefully stop the node
------------------------

.. code:: sh

   sudo service scylla-server stop

Download and install the new release
------------------------------------

Before upgrading, check what version you are running now using ``scylla --version``. 
You should take note of the current version in case you want to :ref:`rollback <rollback>` the upgrade.

.. tabs::

   .. group-tab:: Debian/Ubuntu

        #. Update the ScyllaDB deb repo to |NEW_VERSION|.

            .. code-block:: console
               :substitutions:

               sudo wget -O /etc/apt/sources.list.d/scylla.list https://downloads.scylladb.com/deb/debian/|UBUNTU_SCYLLADB_LIST|

        #. Install the new ScyllaDB version:

            .. code-block:: console

               sudo apt-get clean all
               sudo apt-get update
               sudo apt-get dist-upgrade scylla

        Answer ‘y’ to the first two questions.

   .. group-tab:: RHEL/CentOS

        #. Update the ScyllaDB rpm repo to |NEW_VERSION|.

            .. code-block:: console
               :substitutions:

               sudo curl -o /etc/yum.repos.d/scylla.repo -L https://downloads.scylladb.com/rpm/centos/|CENTOS_SCYLLADB_REPO|

        #. Install the new ScyllaDB version:

            .. code:: sh

               sudo yum clean all
               sudo yum update scylla\* -y

   .. group-tab:: EC2/GCP/Azure Ubuntu Image

      If you’re using the ScyllaDB official image (recommended), see the **Debian/Ubuntu** 
      tab for upgrade instructions.

      If you’re using your own image and installed ScyllaDB packages for Ubuntu or Debian, 
      you need to apply an extended upgrade procedure:

      #. Update the ScyllaDB deb repo (see the **Debian/Ubuntu** tab).
      #. Install the new ScyllaDB version with the additional ``scylla-machine-image`` package:

            .. code-block:: console

               sudo apt-get clean all
               sudo apt-get update
               sudo apt-get dist-upgrade scylla
               sudo apt-get dist-upgrade scylla-machine-image

      #. Run ``scylla_setup`` without ``running io_setup``.
      #. Run ``sudo /opt/scylladb/scylla-machine-image/scylla_cloud_io_setup``.

Start the node
--------------

.. code:: sh

   sudo service scylla-server start

Validate
--------

#. Check cluster status with ``nodetool status`` and make sure **all** nodes, including 
   the one you just upgraded, are in ``UN`` status.
#. Use ``curl -X GET "http://localhost:10000/storage_service/scylla_release_version"`` 
   to check the ScyllaDB version. Validate that the version matches the one you upgraded to.
#. Check scylla-server log (by ``journalctl _COMM=scylla``) and ``/var/log/syslog`` to 
   validate there are no new errors in the log.
#. Check again after two minutes to validate no new issues are introduced.

Once you are sure the node upgrade was successful, move to the next node in the cluster.

.. _rollback:

Rollback Procedure
==================

.. warning::

   The rollback procedure can be applied **only** if some nodes have not been 
   upgraded to |NEW_VERSION| yet. As soon as the last node in the rolling upgrade 
   procedure is started with |NEW_VERSION|, rollback becomes impossible. At that 
   point, the only way to restore a cluster to |SRC_VERSION| is by restoring it 
   from backup.

The following procedure describes a rollback from |SCYLLA_NAME| |NEW_VERSION| to 
|SRC_VERSION|. Apply this procedure if an upgrade from |SRC_VERSION| to 
|NEW_VERSION| fails before completing on all nodes. 

* Use this procedure only on the nodes you upgraded to |NEW_VERSION|.
* Execute the following commands one node at a time, moving to the next node 
  only after the rollback procedure is completed successfully.

ScyllaDB rollback is a rolling procedure that does **not** require full cluster shutdown.
For each of the nodes you rollback to |SRC_VERSION|, serially (i.e., one node 
at a time), you will:

* Drain the node and stop ScyllaDB
* Retrieve the old ScyllaDB packages
* Restore the configuration file
* Reload systemd configuration
* Restart ScyllaDB
* Validate the rollback success

Apply the procedure **serially** on each node. Do not move to the next node 
before validating that the rollback was successful and the node is up and 
running the old version.

Rollback Steps
==============

Drain and gracefully stop the node
----------------------------------

.. code:: sh

   nodetool drain
   sudo service scylla-server stop

Restore and install the old release
------------------------------------

.. tabs::

   .. group-tab:: Debian/Ubuntu

        #. Remove the old repo file.

            .. code:: sh

               sudo rm -rf /etc/apt/sources.list.d/scylla.list

        #. Restore the |SRC_VERSION| packages backed up during the upgrade.

            .. code:: sh

               sudo cp ~/scylla.list-backup /etc/apt/sources.list.d/scylla.list
               sudo chown root.root /etc/apt/sources.list.d/scylla.list
               sudo chmod 644 /etc/apt/sources.list.d/scylla.list

        #. Install:

            .. code-block::

               sudo apt-get update
               sudo apt-get remove scylla\* -y
               sudo apt-get install scylla

        Answer ‘y’ to the first two questions.

   .. group-tab:: RHEL/CentOS

        #. Remove the old repo file.

            .. code:: sh

               sudo rm -rf /etc/yum.repos.d/scylla.repo

        #. Restore the |SRC_VERSION| packages backed up during the upgrade procedure.

            .. code:: sh

               sudo cp ~/scylla.repo-backup /etc/yum.repos.d/scylla.repo
               sudo chown root.root /etc/yum.repos.d/scylla.repo
               sudo chmod 644 /etc/yum.repos.d/scylla.repo

        #. Install:

            .. code:: console

               sudo yum clean all
               sudo yum remove scylla\*
               sudo yum install scylla

   .. group-tab:: EC2/GCP/Azure Ubuntu Image

      If you’re using the ScyllaDB official image (recommended), see the **Debian/Ubuntu** 
      tab for upgrade instructions.

      If you’re using your own image and installed ScyllaDB packages for Ubuntu or Debian, 
      you need to additionally restore the ``scylla-machine-image`` package.


      #. Restore the |SRC_VERSION| packages backed up during the upgrade
         (see the **Debian/Ubuntu** tab).
      #. Install:

            .. code-block::

               sudo apt-get update
               sudo apt-get remove scylla\* -y
               sudo apt-get install scylla
               sudo apt-get install scylla-machine-image

        Answer ‘y’ to the first two questions.

Restore the configuration file
------------------------------
.. code:: sh

   sudo rm -rf /etc/scylla/scylla.yaml
   sudo cp /etc/scylla/scylla.yaml.backup /etc/scylla/scylla.yaml

Reload systemd configuration
----------------------------

You must reload the unit file if the systemd unit file is changed.

.. code:: sh

   sudo systemctl daemon-reload

Start the node
--------------

.. code:: sh

   sudo service scylla-server start

Validate
--------
Check the upgrade instructions above for validation. Once you are sure the node 
rollback is successful, move to the next node in the cluster.
