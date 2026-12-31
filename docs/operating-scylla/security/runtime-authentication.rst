Enable and Disable Authentication Without Downtime
==================================================

Authentication is the process where login accounts and their passwords are verified, and the user is allowed access into the database. Authentication is done internally within ScyllaDB and is not done with a third party. Users and passwords are created with :doc:`roles </operating-scylla/security/authorization>` using a ``CREATE ROLE`` statement. This procedure enables Authentication on the ScyllaDB servers using a transit state, allowing clients to work with or without Authentication at the same time. In this state, you can update the clients (application using ScyllaDB/Apache Cassandra drivers) one at the time. Once all the clients are using Authentication, you can enforce Authentication on all ScyllaDB nodes as well. If you would rather perform a faster authentication procedure where all clients (application using ScyllaDB/Apache Cassandra drivers) will stop working until they are updated to work with Authentication, refer to :doc:`Enable Authentication </operating-scylla/security/runtime-authentication>`.



Enable Authentication Without Downtime
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

This procedure allows you to enable authentication on a live ScyllaDB cluster without downtime.

Procedure
---------

#. Update the ``authenticator`` and ``authorizer`` parameters in ``scylla.yaml`` for all the nodes in the cluster:

   * Change ``authenticator: AllowAllAuthenticator`` to ``authenticator: com.scylladb.auth.TransitionalAuthenticator``.
   * Change ``authorizer: AllowAllAuthorizer`` to ``authorizer: com.scylladb.auth.TransitionalAuthorizer``.

   .. code-block:: yaml

      authenticator: com.scylladb.auth.TransitionalAuthenticator
      authorizer: com.scylladb.auth.TransitionalAuthorizer

   In this transition state, clients can connect with or without credentials. Every client, including anonymous
   clients, gets the ``CREATE``, ``ALTER``, ``DROP``, ``SELECT``, and ``MODIFY`` permissions on all resources.
   You can create roles and grant permissions, but the grants are applied only after you switch to ``CassandraAuthorizer``.

   .. note::

      ``TransitionalAuthorizer`` grants only the ``CREATE``, ``ALTER``, ``DROP``, ``SELECT``, and ``MODIFY`` permissions.
      It does not grant ``EXECUTE``, so in the transition state, queries that call user-defined functions or
      user-defined aggregates fail for clients that are not logged in as a superuser.

#. Run the :doc:`nodetool drain </operating-scylla/nodetool-commands/drain>` command (ScyllaDB stops listening to its connections from the client and other nodes).

#. Restart the nodes one by one to apply the effect.

   .. include:: /rst_include/scylla-commands-restart-index.rst

#. Login over the maintenance socket and create an authenticated user with strong password.

   See :ref:`Setting Up a Superuser Using the Maintenance Socket <create-superuser-using-maintenance-socket>` for instructions.

   .. code-block:: cql

       cqlsh /path/to/maintenance/socket/cql.m

       cassandra@cqlsh> CREATE ROLE scylla WITH PASSWORD = '123456' AND LOGIN = true AND SUPERUSER = true;
       cassandra@cqlsh> LIST ROLES;

       name      |super
       ----------+-------
       scylla    |True

   Optionally, assign the role to your user. For example:

   .. code-block:: cql

      cassandra@cqlsh> GRANT scylla TO myuser

#. Create a role for each client application and grant it the permissions it needs.
   See :doc:`Enable Authorization </operating-scylla/security/enable-authorization>` for details. For example:

   .. code-block:: cql

      cqlsh -u scylla -p 123456

      scylla@cqlsh> CREATE ROLE myapp WITH PASSWORD = 'strong_password' AND LOGIN = true;
      scylla@cqlsh> GRANT SELECT ON KEYSPACE mykeyspace TO myapp;
      scylla@cqlsh> GRANT MODIFY ON KEYSPACE mykeyspace TO myapp;
      scylla@cqlsh> LIST PERMISSIONS OF myapp;

   Grants are not enforced in the transition state. Use ``LIST PERMISSIONS`` to check that each role has all
   the permissions its application needs. A missing permission causes ``Unauthorized`` errors after you switch to ``CassandraAuthorizer``.

#. Update the client applications one by one to connect with the credentials of their roles.

#. Verify that each client application is connected as its role.

   In the transition state, a connection with invalid credentials does not fail. Instead, the client is connected
   as an anonymous user, and it is rejected only after you switch to ``PasswordAuthenticator``.
   Check the ``username`` column of the :doc:`system.clients </troubleshooting/clients-table>` table on every node:
   the table lists only the connections to the node you query.
   Every client connection must show the role of its application, not ``anonymous``. For example:

   .. code-block:: cql

      cqlsh <node_address> -u scylla -p 123456

      scylla@cqlsh> SELECT address, port, username, driver_name FROM system.clients;

#. Remove or secure superuser roles that you do not need.

   A superuser has full access to all resources, regardless of grants. A cluster created with an earlier
   ScyllaDB version may still have the default ``cassandra`` superuser role, possibly with the default password.
   Use ``LIST ROLES`` to find the superuser roles. For each superuser role other than your own:

   * If a client application still connects with that role, move the application to its own role first,
     and check ``system.clients`` on every node again.
   * Drop the role, or change its password to a strong one. For example:

   .. code-block:: cql

      scylla@cqlsh> LIST ROLES;
      scylla@cqlsh> DROP ROLE cassandra;

#. Update the ``authenticator`` and ``authorizer`` parameters in ``scylla.yaml`` for all the nodes in the cluster:

   * Change ``authenticator: com.scylladb.auth.TransitionalAuthenticator`` to ``authenticator: PasswordAuthenticator``.
   * Change ``authorizer: com.scylladb.auth.TransitionalAuthorizer`` to ``authorizer: CassandraAuthorizer``.

   .. code-block:: yaml

      authenticator: PasswordAuthenticator
      authorizer: CassandraAuthorizer

#. Restart the nodes one by one to apply the effect.

   .. include:: /rst_include/scylla-commands-restart-index.rst

#. Verify that all the client applications are working correctly with authentication enabled.
                              

Disable Authentication Without Downtime
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

This procedure allows you to disable authentication on a live ScyllaDB cluster without downtime. Once disabled, you will have to re-enable authentication where required. 

Procedure
---------

#. Update the ``authenticator`` and ``authorizer`` parameters in ``scylla.yaml`` for all the nodes in the cluster:

   * Change ``authenticator: PasswordAuthenticator`` to ``authenticator: com.scylladb.auth.TransitionalAuthenticator``.
   * Change ``authorizer: CassandraAuthorizer`` to ``authorizer: AllowAllAuthorizer``.

   .. code-block:: yaml

      authenticator: com.scylladb.auth.TransitionalAuthenticator
      authorizer: AllowAllAuthorizer

   In this transition state, clients can connect with or without credentials, and permissions are not checked.
   Every client, including anonymous clients, can perform any operation on the restarted nodes.

#. Restart the nodes one by one to apply the effect.

   .. code-block:: shell

      sudo systemctl restart scylla-server

#. Update the ``authenticator`` parameter in ``scylla.yaml`` for all the nodes in the cluster: Change ``authenticator: com.scylladb.auth.TransitionalAuthenticator`` to ``authenticator: AllowAllAuthenticator``.

   .. code-block:: yaml

      authenticator: AllowAllAuthenticator
      authorizer: AllowAllAuthorizer

#. Restart the nodes one by one to apply the effect.

   .. include:: /rst_include/scylla-commands-restart-index.rst

#. Verify that all the client applications are working correctly with authentication disabled.

