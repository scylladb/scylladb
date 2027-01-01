Encryption: Data in Transit Client to Node
==========================================

Follow the procedures below to enable a client to node encryption.
Once enabled, all communication between the client and the node is transmitted over TLS.
The libraries used by ScyllaDB for OpenSSL are FIPS 140-2 enabled.

Workflow
^^^^^^^^

Each ScyllaDB node needs to be enabled for TLS encryption separately. Repeat this procedure for each node.

#. `Configure the Node`_
#. `Validate the Clients`_

Configure the Node
^^^^^^^^^^^^^^^^^^
This procedure is to be done on **every** ScyllaDB node, one node at a time (one by one).

.. note:: If you are working on a new cluster skip steps 1 & 2.

**Procedure**

#. Run ``nodetool drain``.

#. Stop ScyllaDB.

   .. include:: /rst_include/scylla-commands-stop-index.rst

#. Edit ``/etc/scylla/scylla.yaml`` to modify the ``client_encryption_options``.

   Available options are:

   * ``enabled`` (default - false)
   * ``certificate`` - A PEM format certificate, either self-signed, or provided by a certificate authority (CA).
   * ``keyfile`` - The corresponding PEM format key for the certificate
   * ``truststore`` - Optional path to a PEM format certificate store holding the trusted CA certificates. If not    provided, ScyllaDB will attempt to use the system truststore to authenticate certificates.

      .. note:: If using a self-signed certificate, the "truststore" parameter needs to be set to a PEM format container with the private authority.

   * ``certficate_revocation_list`` - The path to a PEM-encoded certificate revocation list (CRL) - a list of issued certificates that have been revoked before their expiration date.

   For example:
   
   .. code-block:: yaml

      client_encryption_options:
          enabled: true
          certificate: /etc/scylla/db.crt
          keyfile: /etc/scylla/db.key
          truststore: <path to a PEM-encoded trust store> (optional)
          certficate_revocation_list: <path to a PEM-encoded CRL file> (optional)
          require_client_auth: ...

#. Start ScyllaDB: 

   .. include:: /rst_include/scylla-commands-start-index.rst

#. To validate that encrypted connection to the node is enabled, check the logs using ``journalctl _COMM=scylla``. You should see the following ``message: storage_service - Enabling encrypted CQL connections between client and node``.


Priority String and TLSv1.2/1.3 support
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
You can use the **Priority String** to control the require TLS version, Strength and more
For Priority string syntax and options see `gnutls manual <https://gnutls.org/manual/html_node/Priority-Strings.html>`_

* The default is ``SECURE128:-VERS-ALL:+VERS-TLS1.3:-GROUP-ALL:+GROUP-X25519-MLKEM768:+GROUP-SECP384R1-MLKEM1024:+GROUP-SECP256R1-MLKEM768:+GROUP-SECP256R1:+GROUP-SECP384R1:+GROUP-SECP521R1:+GROUP-X25519:+GROUP-X448:+GROUP-FFDHE3072:+GROUP-FFDHE4096:+GROUP-FFDHE6144:+GROUP-FFDHE8192``: TLS 1.3 only, with minimum 128 bit security, preferring the hybrid post-quantum key exchange groups
  X25519-MLKEM768, SECP384R1-MLKEM1024 and SECP256R1-MLKEM768. Clients that do not offer them use a classical group.
  A ``priority_string`` that does not list these groups disables post-quantum key exchange, as GnuTLS's ``SECURE128`` does not enable them.
* To also allow TLS 1.2 for clients that lack TLS 1.3, use ``SECURE128:-VERS-ALL:+VERS-TLS1.3:+VERS-TLS1.2:-RSA:-DHE-RSA:-GROUP-ALL:+GROUP-X25519-MLKEM768:+GROUP-SECP384R1-MLKEM1024:+GROUP-SECP256R1-MLKEM768:+GROUP-SECP256R1:+GROUP-SECP384R1:+GROUP-SECP521R1:+GROUP-X25519:+GROUP-X448:+GROUP-FFDHE3072:+GROUP-FFDHE4096:+GROUP-FFDHE6144:+GROUP-FFDHE8192``.
* For a CNSA-style profile (AES-256-GCM, ML-KEM-1024 hybrid or P-384 or stronger key exchange, SHA-384 or stronger signatures; certificates must use P-384 or RSA-3072 or larger keys), use ``SECURE128:-VERS-ALL:+VERS-TLS1.3:-CIPHER-ALL:+AES-256-GCM:-GROUP-ALL:+GROUP-SECP384R1-MLKEM1024:+GROUP-SECP384R1:+GROUP-SECP521R1:-SIGN-ALL:+SIGN-RSA-PSS-RSAE-SHA384:+SIGN-RSA-PSS-RSAE-SHA512:+SIGN-ECDSA-SECP384R1-SHA384:+SIGN-ECDSA-SECP521R1-SHA512``.


Validate the Clients
^^^^^^^^^^^^^^^^^^^^
**Before you Begin**

In order for cqlsh to work in client to node encryption SSL mode, you need to generate cqlshrc file.

For Complete instructions, see :doc:`Generate a cqlshrc File <gen-cqlsh-file>`

**Procedure**

#. Following the generation of the cqlshrc file, the following files are generated:

   - db.key
   - db.crt
   - cadb.key
   - cadb.pem

   Copy these files to your client/s, from which you run cassandra-stress.

#. To run cassandra-stress with SSL, each client running cassandra-stress needs to have a java key store file (.jks). This file can be made using the ``cadb.pem`` file and must be present on every client that runs cassandra-stress.

   * Generate the Java keystore for the node certs

     .. code-block:: yaml

        openssl pkcs12 -export -out keystore.p12 -inkey /home/scylla/server_files/db.key -in /home/scylla/server_files/db.crt -password <password>

        keytool -importkeystore -destkeystore keystore.jks -srcstoretype PKCS12 -srckeystore keystore.p12

     .. note:: Always use a password with at least 1 character with `openssl pkcs12 -export` to avoid keytool import null issue.

   * Generate the Java truststore for the trust provider

     .. code-block:: yaml

        openssl pkcs12 -export -out truststore.p12 -inkey /home/scylla/server_files/cadb.key -in /home/scylla/server_files/cadb.pem -password <password>

         keytool -importkeystore -destkeystore truststore.jks -srcstoretype PKCS12 -srckeystore truststore.p12

   * `Download`_ and install the Java security providers:

     ..  _`Download` : http://www.oracle.com/technetwork/java/javase/downloads/jce8-download-2133166.html

     Install to ``<jre>/lib/security``

     .. note:: make sure you have the latest version from this location. 

#. Run Cassandra stress with the parameters below:

   .. code-block:: yaml

      cassandra-stress write n=1000000 cl=ONE -node 10.240.0.48 -transport keystore=keystore.jks keystore-password=[password] truststore=truststore.jks truststore-password=[password] -mode native cql3 -pop -rate threads=50

   .. note:: when running cassandra-stress you may encounter an exception, if some nodes are still not in client to node SSL encrypted mode, yet the cassandra-stress will continue to run and connect only to the nodes it can.

   .. When using ScyllaDB v1.6.x or lower you will need a dummy keystore in the default (conf/.keystore) location with password "cassandra" to run. The contents is irrelevant. Also, it only pertains to cassandra-stress. It has no impact/relation to using the normal java driver connection or cqlsh.

#. Enable encryption on the client application.

   .. include:: /operating-scylla/security/_common/ssl-hot-reload.rst

See Also
--------
* :doc:`Encryption Data in Transit Node to Node </operating-scylla/security/node-node-encryption/>`
* :doc:`Generating a self-signed Certificate Chain Using openssl </operating-scylla/security/generate-certificate/>`
* :doc:`Authorization</operating-scylla/security/authorization>`
