Generating a self-signed Certificate Chain Using openssl
========================================================
For local communication, self-signed certificates and a private trust store are usually sufficient for securing communication. Indeed, several nodes can share the same certificate, as long as we ensure that our trust configuration is not tampered with.

To build a self-signed certificate chain, begin by creating a certificate configuration file like this:

.. code-block:: cfg

   [ req ]
   default_bits = 4096
   default_keyfile = <hostname>.key
   distinguished_name = req_distinguished_name
   prompt = no
   [ req_distinguished_name ]
   C = <country code>
   ST = <state>
   L = <locality/city>
   O = <domain>
   OU = <organization, usually domain>
   CN= <hostname>.<domain>
   emailAddress = <email>
   [v3_ca]
   subjectKeyIdentifier=hash
   authorityKeyIdentifier=keyid:always,issuer:always
   basicConstraints = critical,CA:true
   keyUsage = critical, keyCertSign, cRLSign
   [v3_server]
   # Extensions to add to the signed node certificate
   basicConstraints = CA:FALSE
   keyUsage = nonRepudiation, digitalSignature, keyEncipherment
   subjectKeyIdentifier = hash
   authorityKeyIdentifier = keyid
   subjectAltName = DNS:<hostname>.<domain>, IP:<node IP address>

Substitute the values in <> with whichever suits your organization. For this example, let’s call our host :code:`db`, and our domain :code:`foo.bar`, and create a file called :code:`db.cfg`:

.. code-block:: cfg

   [ req ]
   default_bits = 4096
   default_keyfile = db.key
   distinguished_name = req_distinguished_name
   prompt = no
   [ req_distinguished_name ]
   C = SE
   ST = Stockholm
   L = Stockholm
   O = foo.bar
   OU = foo.bar
   CN= db.foo.bar
   emailAddress = postmaster@foo.bar
   [v3_ca]
   subjectKeyIdentifier=hash
   authorityKeyIdentifier=keyid:always,issuer:always
   basicConstraints = critical,CA:true
   keyUsage = critical, keyCertSign, cRLSign
   [v3_server]
   # Extensions to add to the signed node certificate
   basicConstraints = CA:FALSE
   keyUsage = nonRepudiation, digitalSignature, keyEncipherment
   subjectKeyIdentifier = hash
   authorityKeyIdentifier = keyid
   subjectAltName = DNS:db.foo.bar, IP:192.0.2.10

.. note::
   Clients that verify the node's identity look for the address they connect to
   in ``subjectAltName``, and many of them ignore ``CN``. List every DNS name and
   IP address that clients use to reach the node. Include the IP address even if
   your contact points are DNS names, because drivers usually connect by IP
   address to the nodes they discover. If several nodes share the certificate,
   list the names and addresses of all of them.

Then, begin by generating a self-signing certificate authority key:

.. code-block:: shell

   openssl genrsa -out cadb.key 4096

And using this, a certificate signing authority:

.. code-block:: shell

   openssl req -x509 -new -nodes -key cadb.key -days 3650 -config db.cfg -extensions v3_ca -subj "/O=foo.bar/CN=foo.bar CA" -out cadb.pem

Now, generate a private key for our certificate:

.. code-block:: shell

   openssl genrsa -out db.key 4096

.. note::
   The node signs with this key on every TLS handshake, on the shard that
   accepted the connection. Larger RSA keys make that signature slower
   (RSA-4096 takes several milliseconds). An ECDSA key, for example
   ``openssl ecparam -name prime256v1 -genkey -noout -out db.key``, is
   accepted by ScyllaDB and signs in well under a millisecond.

And from this, a signing request:

.. code-block:: shell

   openssl req -new -key db.key -out db.csr -config db.cfg

Then we can finally create and sign our certificate:

.. code-block:: shell

   openssl x509 -req -in db.csr -CA cadb.pem -CAkey cadb.key -CAcreateserial -extfile db.cfg -extensions v3_server -out db.crt -days 365 -sha256

As a result, we should now have:

* :code:`db.key` - PEM format key that will be used by the database node.
* :code:`db.crt` - PEM format certificate for the `db.key` signed by the `cadb.pem` and used by database node.
* :code:`cadb.pem` - PEM format signing identity that can be used as a trust store. Use it to sign client certificates that will connect to the database nodes.

Place the files in a directory of your choice and make sure you set permissions so your ScyllaDB instance can read them. Then update the server/client configuration to reference them.

When restarting ScyllaDB with the new configuration, you should see the following messages in the log:

When node-to-node encryption is active:

.. code-block:: console

   Starting Encrypted Messaging Service on TLS address 192.0.2.10 port 7001

When client to node encryption is active:

.. code-block:: console

   Enabling encrypted CQL connections between client and server

See Also
--------

* :doc:`Encryption: Encryption: Data in Transit Node to Node </operating-scylla/security/node-node-encryption/>`
* :doc:`Authorization</operating-scylla/security/authorization/>`

.. include:: /rst_include/apache-copyrights.rst
