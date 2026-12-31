Certificate-based Authentication
================================

Certificate-based authentication is an alternative method of resolving a login to credentials, i.e. a defined ScyllaDB role.
Instead of defining one or more user/password pairs, each defined role is assigned depending on verified 
client certificate Subject/Alt information.

How Certificates Map to Roles
-----------------------------

When a client connects, ScyllaDB extracts a name from the client certificate and uses it as the name of the
role for the connection:

* The client certificate is verified against the trust store configured in ``client_encryption_options``
  (``truststore``) or, if no trust store is configured, against the system trust.
  You can revoke a certificate before its expiration date by adding it to a certificate revocation list (CRL)
  and referencing the CRL file with the ``certficate_revocation_list`` option of ``client_encryption_options``.
  See :doc:`Encryption: Data in Transit Client to Node </operating-scylla/security/client-node-encryption>`.
* The queries configured in ``auth_certificate_role_queries`` extract the role name from the certificate.
* The extracted name must match an existing role that is allowed to log in (a role with ``LOGIN = true``,
  also known as a user). Otherwise, the login fails. See
  :doc:`Role Based Access Control (RBAC) </operating-scylla/security/rbac-usecase>`.

For example, with the following configuration:

.. code-block:: yaml

   auth_certificate_role_queries:
     - source: SUBJECT
       query: CN=([^,\s]+)

and a client certificate with the subject ``CN=Mark, OU=Developers, O=Mycompany, C=UK``,
ScyllaDB authenticates the connection as the role ``Mark``.


Procedure
---------

#. Enable authentication

   Enable authentication and define authorized roles in the cluster as described in the :doc:`Enable Authentication </operating-scylla/security/authentication/>` document. 

#. Enable CQL transport TLS using client certificate verification
   
   Enable CQL transport TLS using client certificate verification in each node by configuring the ``client_encryption_options`` option in the ``/etc/scylla/scylla.yaml`` file:

   .. code-block:: yaml

      client_encryption_options:
         enabled: True
         certificate: <server cert>
         keyfile: <server key>
         truststore: <shared trust>
         require_client_auth: True

   Create the client certificates such that each one designates the desired login role for this connection. A typical method 
   would be to assign the subject common name as the role name. All client certificates need to be signed in such a way that 
   either system trust or the defined trust store can verify them.

#. Configure the certificate based authenticator in each node.

   .. code-block:: yaml

      authenticator: com.scylladb.auth.CertificateAuthenticator
      auth_certificate_role_queries:
        - source: ALTNAME
          query: DNS=([^,\s]+)
        - source: SUBJECT
          query: CN\s*=\s*([^,\s]+)

   More than one expression can be used to extract role names. The expressions are checked in the order
   they are listed, and the first matching expression is used. In the example above, ScyllaDB first looks for
   a DNS name in the certificate's Subject Alternative Name extension, and if there is none, it uses the
   common name (CN) from the subject.

   The available sources are ``SUBJECT`` (distinguished name) and ``ALTNAME`` (Subject Alternative Name extension).
   The alternative names are matched as a comma-separated list of ``TYPE=value`` entries, for example,
   ``DNS=client1.example.com``. The query should be a regular expression with a single match clause.

   Restart the cluster.


Additional Resources
--------------------

* :doc:`Enable Authentication </operating-scylla/security/authentication/>`
* :doc:`Enable Authorization </operating-scylla/security/enable-authorization/>` 
* :doc:`Authorization </operating-scylla/security/authorization/>` 



