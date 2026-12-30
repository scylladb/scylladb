=========================
Administration Guide
=========================

For training material, also check out the `Admin Procedures lesson <https://university.scylladb.com/courses/scylla-operations/lessons/admin-procedures-and-basic-monitoring/>`_ on ScyllaDB University.

System Requirements
---------------------------
Make sure you have met the :doc:`System Requirements </getting-started/system-requirements>`  before you install and configure ScyllaDB. 

Download and Install
---------------------------

See :doc:`Install ScyllaDB </getting-started/install-scylla/index>` for info on installing ScyllaDB on your platform.


System Configuration
====================
See :ref:`System Configuration Guide <system-configuration-files-and-scripts>` for details on optimum OS settings for ScyllaDB. (These settings are performed automatically in the ScyllaDB packages, Docker containers, and Amazon AMIs.)

.. _admin-scylla-configuration:

ScyllaDB Configuration
--------------------------------

ScyllaDB configuration files are:

+-------------------------------------------------------+-----------------------------------+
| Installed location                                    | Description                       |
+=======================================================+===================================+
| :code:`/etc/default/scylla-server` (Ubuntu/Debian)    | Server startup options            |
| :code:`/etc/sysconfig/scylla-server` (others)         |                                   |
+-------------------------------------------------------+-----------------------------------+
| :code:`/etc/scylla/scylla.yaml`                       | Main ScyllaDB configuration file  |
+-------------------------------------------------------+-----------------------------------+
| :code:`/etc/scylla/cassandra-rackdc.properties`       | Rack & dc configuration file      |
+-------------------------------------------------------+-----------------------------------+

.. _check-your-current-version-of-scylla:

Check your current version of ScyllaDB
==============================================
This command allows you to check your current version of ScyllaDB. Note that this command is not the :doc:`nodetool version </operating-scylla/nodetool-commands/version>` command which reports the CQL version.
If you are looking for the CQL or Cassandra version, refer to the CQLSH reference for :ref:`SHOW VERSION <cqlsh-show-version>`.

.. code-block:: shell

   scylla --version

Output displays the ScyllaDB version. Your results may differ.

.. code-block:: shell

   4.4.0-0.20210331.05c6a40f0

.. _admin-address-configuration-in-scylla:

Address Configuration in ScyllaDB
=====================================

The following addresses can be configured in scylla.yaml:

.. list-table::
   :widths: 30 70
   :header-rows: 1

   * - Address Type
     - Description
   * - listen_address
     - Address ScyllaDB listens for connections from other nodes. See storage_port and ssl_storage_ports.
   * - rpc_address
     - Address on which ScyllaDB is going to expect CQL client connections. See rpc_port, native_transport_port and native_transport_port_ssl in the :ref:`Networking <cqlsh-networking>` parameters.
   * - broadcast_address
     - Address that is broadcasted to tell other ScyllaDB nodes to connect to. Related to listen_address above.
   * - broadcast_rpc_address
     - Address that is broadcasted to tell the clients to connect to. Related to rpc_address.
   * - seeds
     - The broadcast_addresses of the existing nodes. You must specify the address of at least one existing node.
   * - endpoint_snitch
     - Node's address resolution helper.
   * - api_address
     - Address for REST API requests. See api_port in the :ref:`Networking <cqlsh-networking>` parameters.
   * - prometheus_address
     - Address for Prometheus queries. See prometheus_port in the :ref:`Networking <cqlsh-networking>` parameters and `ScyllaDB Monitoring Stack <https://monitoring.docs.scylladb.com/stable/>`_ for more details.
   * - replace_node_first_boot
     - Host ID of a dead node this ScyllaDB node is replacing. Refer to :doc:`Replace a Dead Node in a ScyllaDB Cluster </operating-scylla/procedures/cluster-management/replace-dead-node>` for more details.

.. note:: When the listen_address, rpc_address, broadcast_address, and broadcast_rpc_address parameters are not set correctly, ScyllaDB does not work as expected.

scylla-server
===============
The :code:`scylla-server` file contains configuration related to starting up the ScyllaDB server.

.. _admin-scylla.yaml:

.. include:: /operating-scylla/scylla-yaml.inc

.. _object-storage-configuration:

Configuring Object Storage
----------------------------------

ScyllaDB can communicate directly with S3-compatible object storage and with
Google Cloud Storage (GCS). Before using features that rely on object storage,
you must first enable and configure access to the storage endpoints.

Storage endpoints define where data can be stored and are specified in
the ``scylla.yaml`` configuration file.

Amazon S3 and S3-compatible stores
==================================

An endpoint with no ``type`` is treated as S3, but state ``type: s3``
explicitly so that the backend of each entry is evident.

.. code-block:: yaml

   object_storage_endpoints:
     - name: http[s]://<endpoint_address_or_domain_name>[:<port_number>]
       type: s3
       aws_region: <region_name> # required unless AWS_DEFAULT_REGION is set, e.g. us-east-1
       iam_role_arn: <iam_role> # optional

Example:

.. code:: yaml

   object_storage_endpoints:
     - name: https://s3.us-east-1.amazonaws.com
       type: s3
       aws_region: us-east-1
       iam_role_arn: arn:aws:iam::123456789012:role/my-scylla-role

The ``aws_region`` option can also be specified using 
the ``AWS_DEFAULT_REGION`` environment variable. An S3 endpoint needs a region
from one of the two. If neither supplies a non-empty value, ScyllaDB logs an
error and ignores that endpoint.

.. _object-storage-gcs-config:

Google Cloud Storage
====================

Set ``type: gs`` to select the GCS backend. The endpoint ``name`` is normally
``default``, which resolves to the standard GCS endpoint; a URI is only needed
when using a private proxy or a mock server.

.. code-block:: yaml

   object_storage_endpoints:
     - name: default
       type: gs
       credentials_file: <path to a service-account JSON file> # optional

If ``credentials_file`` is omitted, the default credentials on the machine are
used - the current user's credentials, or the instance credentials when running
on a GCE instance. The ``GOOGLE_APPLICATION_CREDENTIALS`` environment variable is
also honored.

.. warning::

   ``type`` defaults to ``s3`` when it is not specified. A GCS endpoint that
   omits ``type: gs`` is configured as an S3 endpoint pointing at a Google URL,
   which fails in ways that are hard to diagnose.

.. _object-storage-endpoint-name:

The endpoint name
=================

The ``name`` of an endpoint is also its identifier: statements that select an
object-storage endpoint - such as
:ref:`CREATE KEYSPACE <cql-keyspace-storage-options>` - must repeat this string
**exactly**. The lookup is an exact string comparison, so
``https://s3.us-east-1.amazonaws.com`` and ``https://s3.us-east-1.amazonaws.com:443``
are two different endpoints even though they address the same server.

Write ``name`` as a URL, for example ``https://s3.us-east-1.amazonaws.com``. The
scheme selects whether the connection is encrypted; use ``https`` in production.
The port is taken from the URL; when it is omitted, the scheme default is used
(443 for ``https``, 80 for ``http``). Do not add a trailing slash or a path: it
is ignored when connecting, but it still forms part of the endpoint identifier,
so ``https://s3.us-east-1.amazonaws.com/`` and
``https://s3.us-east-1.amazonaws.com`` are two different endpoints.

To give an endpoint a name that is not its address, add ``uri``. ScyllaDB then
connects to ``uri``, and ``name`` is only the identifier:

.. code-block:: yaml

   object_storage_endpoints:
     - name: primary
       uri: https://s3.us-east-1.amazonaws.com
       type: s3
       aws_region: us-east-1

A keyspace created with ``'endpoint': 'primary'`` uses the address that the
node configures for that name. An S3 ``uri`` must be an ``http://`` or
``https://`` URL. A GCS ``uri`` must be a URL or ``default``. ScyllaDB rejects
an entry whose ``uri`` is anything else.

Add entries with ``uri`` only after every node is upgraded to a version that
supports it. An older node does not know ``uri``: it skips the entry or takes
the name for the address, and a keyspace that uses the name does not work on
that node.

Several names can have the same ``uri``, and an entry with no ``uri`` whose
name is that address counts as one of them. They share the connections to that
address, so they must have the same values in the other options of the entry
(``aws_region``, ``iam_role_arn``, ``credentials_file``). If the values are
different, ScyllaDB ignores the later entry and logs an error, and a keyspace
cannot use the name of that entry.

.. _object-storage-endpoint-change:

Changing an endpoint
====================

The sstables of a keyspace stay at the address, and in the bucket and region,
of the endpoint the keyspace was created with. A running node keeps one client
per address, and the open sstables and the uploads in progress keep using it.
So an endpoint that exists can change only its credentials:

.. list-table::
   :header-rows: 1

   * - Change to an entry that keeps its ``name``
     - Result
   * - ``iam_role_arn`` (S3) or ``credentials_file`` (GCS)
     - Applied. The node fetches credentials with the new values; until it has
       them, requests can still use the old ones.
   * - ``type``, ``uri``, the address in ``name``, ``port``, ``https`` or
       ``aws_region``
     - Rejected.
   * - A new entry whose address is that of an existing entry, with another
       ``aws_region``
     - Rejected.

You can add an endpoint at any time, and remove an endpoint that no keyspace
uses.

What happens to a rejected change depends on how you make it:

* ``ALTER CLUSTER`` rejects the statement and stores nothing.
* An ``UPDATE`` of ``system.config`` fails and the node keeps its list.
* A reload of ``scylla.yaml`` (``SIGHUP``) keeps the current list and logs an
  error that names the endpoint. The rest of the file is applied.

ScyllaDB does not check ``scylla.yaml`` when the node starts, because it has
no earlier list to compare with. A node restarted with a changed endpoint uses
the new values: the sstables that it writes go to the new address, the sstables
at the old address stay there, and the node cannot read them. As with a change
of the data directory, do not change the address or region of an endpoint in
use in ``scylla.yaml``.

The following are not checked:

* A reload of ``scylla.yaml`` or an ``UPDATE`` of ``system.config`` that
  removes an endpoint is applied even when a keyspace uses the endpoint. Only
  ``ALTER CLUSTER`` checks which endpoints the keyspaces use. A reload of
  ``scylla.yaml`` also ignores an entry it cannot read and logs an error, so an
  entry with a mistake in it is removed from the list too.
* ``ALTER CLUSTER`` compares the new list with the list of the node that
  executes the statement. Until the option has a value, that is the
  ``scylla.yaml`` list of that node, so a node whose ``scylla.yaml`` gives a
  name another address or region gets the new values without an error.

``ALTER KEYSPACE`` cannot change the endpoint of a keyspace. To keep data on
another address, bucket or region, add an endpoint with a new name, create a
keyspace on it, and move the data to that keyspace.

.. _admin-object-storage-cql:

Setting the endpoints with CQL
==============================

You can set the endpoint list with CQL, with no change to ``scylla.yaml``. The
list is the :doc:`cluster configuration </cql/cluster-config>` option
``object_storage_endpoints``. Its value is a JSON list with the same entries as
in ``scylla.yaml``, on one line:

.. code-block:: cql

   ALTER CLUSTER WITH object_storage_endpoints =
     '[{"name": "store", "type": "s3", "uri": "https://s3.us-east-1.amazonaws.com", "aws_region": "us-east-1"}]';

You can set the option for the cluster only, so every node gets the same list.

Obey these rules:

* The list replaces the ``object_storage_endpoints`` list of the
  ``scylla.yaml`` of every node. ScyllaDB does not merge the two lists.
* The value must be valid JSON. ScyllaDB stores it in a compact form, so the
  value that ``DESCRIBE`` shows can have different spacing from the value
  that you set.
* ScyllaDB rejects a value in which an entry is not valid. Each S3 entry must
  have ``aws_region``: the ``AWS_DEFAULT_REGION`` of a node is not used for
  a list that applies to all nodes.
* ScyllaDB rejects a value in which an entry has a key that is not known or
  that does not apply to the entry. ``aws_region``, ``iam_role_arn``, ``port``
  and ``https`` do not apply to a GCS entry. ``credentials_file`` does not
  apply to an S3 entry. ``port`` and ``https`` do not apply to an entry whose
  address is a URL, in ``uri`` or in ``name``.
* The ``name`` of an entry must not be empty, and ``port`` must be in the
  range 1 to 65535.
* ``credentials_file`` is a path on each node.
* ScyllaDB rejects a list that does not have an endpoint that a keyspace
  uses, with the type that the keyspace uses.
* ``= NULL`` removes the list, and each node uses its ``scylla.yaml`` list
  again. ScyllaDB rejects ``= NULL`` while a keyspace uses object storage,
  because it does not examine the ``scylla.yaml`` lists. Set a list that has
  the endpoints in use instead.
* An endpoint that stays in the list can change only its credentials; see
  :ref:`Changing an endpoint <object-storage-endpoint-change>`.

To see the endpoints that a node uses, query ``system.config`` on that node:

.. code-block:: cql

   SELECT source, value FROM system.config WHERE name = 'object_storage_endpoints';

``ALTER CLUSTER`` returns before each node applies the new list. A
``CREATE KEYSPACE`` that names a new endpoint immediately after the
``ALTER CLUSTER`` statement can fail with ``Endpoint ... not configured``.
This also applies when you replay the output of
``DESCRIBE SCHEMA WITH INTERNALS``. Execute the statement again, or wait
until the query above shows the endpoint on each node.

S3 credentials
==============

This section applies to S3 and S3-compatible endpoints. Credentials for GCS
endpoints are configured with ``credentials_file``, described in
:ref:`Google Cloud Storage <object-storage-gcs-config>` above.

The AWS-related credentials options (``aws_access_key_id``,
``aws_secret_access_key``, ``aws_session_token``) can be configured using
the following environment variables:

  - ``AWS_ACCESS_KEY_ID``
  - ``AWS_SECRET_ACCESS_KEY``
  - ``AWS_SESSION_TOKEN``

The ScyllaDB S3 client resolves credentials in this order: environment
variables, then the EC2 Instance Metadata Service. When ``iam_role_arn`` is
set, the client uses those credentials only to call the AWS Security Token
Service (STS) ``AssumeRole`` for that role, and accesses S3 with the
temporary credentials of the role. The trust policy of the role must allow
the identity behind those credentials to assume it: if ``AssumeRole`` fails,
the client does not fall back to the node's own credentials, and S3 requests
fail.

``iam_role_arn`` must be the ARN of the IAM **role** to assume
(``arn:aws:iam::<account>:role/<name>``) - not the ARN of the instance profile
that contains that role. See `AssumeRole
<https://docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRole.html>`_ in
the AWS documentation.

.. note::

   - All AWS-related parameters must be either present or absent as a group.
   - When set, these values are used by the S3 client to sign requests.
   - If not set, requests are sent unsigned, which may not be accepted by all servers.

.. note::

   On EC2, prefer an instance profile or STS so that no long-lived credentials
   are kept on the node. Object stores that do not provide an EC2-compatible
   instance metadata service - :ref:`OCI <admin-oci-object-storage>` among them -
   can only be accessed with credentials supplied through the environment
   variables above: unlike the GCS client, which reads a service-account file,
   the S3 client has no file-based credentials provider.

Tuning options
==============

.. list-table::
   :widths: 30 15 55
   :header-rows: 1

   * - Option
     - Default
     - Description
   * - ``object_storage_endpoints``
     - empty
     - The list of endpoints described above. Live-updateable: endpoints can be
       added without restarting the node.
   * - ``object_storage_connections``
     - empty
     - Maximum number of connections per shard for **S3** endpoints, per connection
       pool, as a map from the pool name to a positive count. A scheduling group uses
       the pool named after it, except that every service-level group uses
       ``service_levels`` and a group with no pool of its own uses ``general``; the
       node then logs a warning naming that group and counts it in
       ``scylla_s3_unclassified_groups``. Entries override the built-in values:
       ``service_levels: 128``, ``memtable: 16``, ``memtable_to_cache: 8``,
       ``compaction: 16``, ``maintenance_compaction: 16``, ``streaming: 64``,
       ``backup: 32``, ``maintenance: 16``, ``general: 16``.
       Besides, each of these pools has a counterpart for the streaming
       downloads of its scheduling groups, which keep their connection while
       the reader is not reading.
       The ``streams`` entry caps each of these pools, by default at 1024; the
       cap only bounds the number of sockets, because past it a download ends
       the download idle longest, which later requests the rest of its range
       again. Live-updateable; removing an entry restores its built-in value,
       if it has one, and otherwise keeps the cap of a pool that already
       exists. The GCS backend has a single pool for all requests but its
       streaming downloads, and a single pool for these, which all the
       scheduling groups share: it honors only the ``streams`` entry, which
       caps that one pool.
   * - ``object_storage_connections_per_shard``
     - 128
     - Deprecated, superseded by ``object_storage_connections``. This set one
       budget for the whole shard, which was split across the scheduling groups
       by their shares. Setting it at all still honors it as a shard ceiling: the
       built-in per-pool values are scaled to land on that total exactly, up or
       down, keeping their proportions and at least one connection per pool. The
       built-in values total 312, so a node configured with 512 gets
       ``service_levels`` 207 and ``streaming`` 104, and one configured with 128
       gets ``service_levels`` 50 and ``streaming`` 26. A budget below the number
       of pools cannot be honored: every pool keeps one connection and the node
       logs that the total exceeds the budget. Naming any pool in
       ``object_storage_connections`` replaces this entirely: the caps come from
       there and the old budget is not consulted. Live-updateable.

.. _admin-oci-object-storage:

Using Oracle OCI Object Storage
=================================

Oracle Cloud Infrastructure (OCI) Object Storage is compatible with the Amazon
S3 API, so ScyllaDB can use it without any special configuration beyond
specifying the OCI S3-compatible endpoint.

**Endpoint URL format**

OCI S3-compatible endpoint URLs follow this pattern:

.. code-block:: none

   https://<namespace>.compat.objectstorage.<region>.oci.customer-oci.com:443

Where:

* ``<namespace>`` is your OCI Object Storage namespace.
* ``<region>`` is the OCI region identifier, e.g. ``us-ashburn-1``.

**Credentials**

OCI does not expose an instance metadata endpoint compatible with AWS STS/EC2,
so credentials **must** be supplied explicitly via environment variables. You
need to create a Customer Secret Key in the OCI Console and set:

.. code-block:: bash

   export AWS_ACCESS_KEY_ID=<customer_secret_key_access_key>
   export AWS_SECRET_ACCESS_KEY=<customer_secret_key_secret>

.. note::

   The ``iam_role_arn`` field is specific to AWS IAM and should be omitted
   when configuring an OCI endpoint.

**Configuration example**

.. code:: yaml

   object_storage_endpoints:
     - name: https://idedxcgnkfkt.compat.objectstorage.us-ashburn-1.oci.customer-oci.com:443
       aws_region: us-ashburn-1

.. _admin-compression:

Compression
----------------

In ScyllaDB, you can configure compression at rest and compression in transit.
For compression in transit, you can configure compression between nodes or between the client and the node.


.. _admin-client-node-compression:

Client - Node Compression
===============================

Compression between the client and the node is set by the driver that the application is using to access ScyllaDB.

For example:

* `ScyllaDB Python Driver <https://python-driver.docs.scylladb.com/master/api/cassandra/cluster.html#cassandra.cluster.Cluster.compression>`_
* `ScyllaDB Java Driver <https://github.com/scylladb/java-driver/tree/3.7.1-scylla/manual/compression>`_
* `Go Driver <https://godoc.org/github.com/gocql/gocql#Compressor>`_

Refer to `ScyllaDB Drivers <https://docs.scylladb.com/stable/drivers/index.html>`_ for more drivers.

.. _internode-compression:

Internode Compression
===========================

Internode compression is configured in the scylla.yaml

internode_compression controls whether traffic between nodes is compressed.

* all  - all traffic is compressed.
* dc   - traffic between different datacenters is compressed.
* rack - traffic between different racks is compressed.
* none - nothing is compressed (default).

Configuring TLS in scylla.yaml
------------------------------

ScyllaDB supports encryption between nodes and between client and node. See the ScyllaDB :doc:`ScyllaDB TLS guide: </operating-scylla/security/index>` for configuration settings.

.. _cqlsh-networking:

Networking
----------

The ScyllaDB ports are detailed in the table below. For ScyllaDB Manager ports, see the `ScyllaDB Manager Documentation <https://manager.docs.scylladb.com/>`_.

.. image:: /operating-scylla/security/Scylla-Ports2.png

.. include:: /operating-scylla/_common/networking-ports.rst

All ports above need to be open to external clients (CQL) and other nodes (RPC). REST API port can be kept closed for incoming external connections.

Advanced networking
======================

It is possible that a client, or another node, may need to use a different IP address to connect to a ScyllaDB node from the address that the node is listening on. This is the case when a node is behind port forwarding. ScyllaDB allows for setting alternate IP addresses.

Do not set any IP address to :code:`0.0.0.0`.

.. list-table::
   :widths: 30 40 30
   :header-rows: 1

   * - Address Type
     - Description
     - Default
   * - listen_address (required)
     - Address ScyllaDB listens for connections from other nodes. See storage_port and ssl_storage_ports.
     - No default
   * - rpc_address (required)
     - Address on which ScyllaDB is going to expect CQL clients connections. See rpc_port, native_transport_port and native_transport_port_ssl in the :ref:`Networking <cqlsh-networking>` parameters.
     - No default
   * - broadcast_address
     - Address that is broadcasted to tell other ScyllaDB nodes to connect to. Related to listen_address above.
     - listen_address
   * - broadcast_rpc_address
     - Address that is broadcasted to tell the clients to connect to. Related to rpc_address.
     - rpc_address


If other nodes can connect directly to :code:`listen_address`, then :code:`broadcast_address` does not need to be set.

If clients can connect directly to :code:`rpc_address`, then :code:`broadcast_rpc_address` does not need to be set.

.. note:: For tips and examples on how to configure these addresses, refer to :doc:`How to Properly Set Address Values in scylla.yaml </kb/yaml-address>`

.. _admin-core-dumps:

Core dumps
----------
On RHEL and CentOS, the `Automatic Bug Reporting Tool <https://abrt.readthedocs.io/en/latest/>`_ conflicts with ScyllaDB coredump configuration. Remove it before installing ScyllaDB: :code:`sudo yum remove -y abrt`

ScyllaDB places any core dumps in :code:`var/lib/scylla/coredump`. They are not visible with the :code:`coredumpctl` command. See the :doc:`System Configuration Guide </getting-started/system-configuration/>` for details on core dump configuration scripts. Check with ScyllaDB support before sharing any core dump, as they may contain sensitive data.

Schedule fstrim
----------------------

ScyllaDB sets up daily fstrim on the filesystem(s),
containing your ScyllaDB commitlog and data directory. This utility will
discard, or trim, any blocks no longer in use by the filesystem.

Experimental Features
-------------------------------

ScyllaDB uses experimental flags to expose non-production-ready features safely. These features are not stable enough to be used in production, and their API will likely change, breaking backward or forward compatibility.

In recent ScyllaDB versions, these features are controlled by the ``experimental_features`` list in scylla.yaml, allowing one to choose which experimental to enable.
Use ``scylla --help`` to get the list of experimental features.

.. _admin-keyspace-storage-options:

Keyspace storage options
------------------------

By default, SStables of a keyspace are stored in a local directory.
As an alternative, you can configure your keyspace to be stored on Amazon S3,
another S3-compatible object store, or Google Cloud Storage.

Before creating keyspaces with object storage, you need to
:ref:`configure <object-storage-configuration>` the object storage
credentials and endpoint. The keyspace is then created with a ``STORAGE``
option naming that endpoint - see
:ref:`Keyspace storage options <cql-keyspace-storage-options>` for the CQL
syntax.

.. important::

   Object-storage keyspaces are a **Preview** feature: they are available for
   evaluation, but are not generally available and are not recommended for
   production data. Review :ref:`Object storage keyspaces: status and limitations
   <object-storage-limitations>` before using this feature. In particular,
   snapshots and backup are **not available** for object-storage keyspaces.

.. _admin-object-storage-config:

Required configuration
======================

Object storage has far higher latency than local disks, and the following
settings must be adjusted before using an object-storage keyspace:

* ``query_page_size_in_bytes: 67108864`` (64 MiB). Without a larger page size,
  range scans and multi-partition reads issue many small object requests and are
  liable to time out.
* Increased request timeouts. The relevant ``scylla.yaml`` options are
  ``range_request_timeout_in_ms`` (default 10000), ``read_request_timeout_in_ms``
  (5000) and ``write_request_timeout_in_ms`` (2000); all are live-updateable.
  See :ref:`scylla.yaml <admin-scylla.yaml>` for the full list. The increase can
  also be scoped to the affected workload instead of raising the global defaults,
  with the ``USING TIMEOUT`` CQL extension on individual statements or with a
  per-service-level timeout. Client-side timeouts are configured in the driver
  and must be raised to match.
* ``force_capacity_based_balancing: true``. By default the tablet load balancer
  equalizes storage utilization, using SSTable sizes fetched from load
  statistics. Those sizes do not correspond to local disk usage for
  object-storage keyspaces, so the balancer must be switched to capacity based
  balancing, which treats tablets as equally sized and balances against node and
  shard capacity instead. The option is live-updateable.

Verifying keyspace storage
==========================

.. code-block:: cql

   SELECT keyspace_name, storage_type, storage_options
   FROM system_schema.scylla_keyspaces;

.. code-block:: none

    keyspace_name | storage_type | storage_options
   ---------------+--------------+---------------------------------------------------------------------------
               ks |           S3 | {'bucket': 'my-bucket', 'endpoint': 'https://s3.us-east-1.amazonaws.com'}

``storage_type`` is set only for object-storage keyspaces, to ``S3`` or ``GS``,
and ``storage_options`` then holds the bucket and endpoint. There is no
``LOCAL`` value: a keyspace that does not appear here, or appears with a null
``storage_type``, is not stored on object storage. This table is not a list of
all keyspaces.

.. _admin-object-storage-disk-cache:

Object storage page cache
=========================

An object-storage keyspace with the ``'disk_cache': 'pages'`` storage option
caches, on the node's local disk, the byte ranges ("pages") of its SSTables
which it reads from the object store - both their data and their indexes - so
that reading them again doesn't need another request to the object
store. See :ref:`Object storage page cache <cql-keyspace-disk-cache>` for the
CQL syntax and for which reads populate the cache. The option is accepted only
for keyspaces which use tablets, and only once all the nodes of the cluster
support it.

The cache is stored in the node-local ``system_cache`` keyspace, whose writes
skip the commitlog: it holds only copies of data which the object store holds,
so a crash may lose recently cached pages, but never data. For the same reason,
a snapshot or backup of all keyspaces leaves out ``system_cache``, and its
tables are never backed up incrementally, even with ``incremental_backups``
enabled.

Configuration
-------------

The cache is configured with :ref:`cluster config <cluster-config>` options,
which apply to every node, and take effect without a restart. For example:

.. code-block:: cql

   ALTER CLUSTER WITH object_storage_page_cache_disk_fraction = 0.5;

* ``object_storage_page_cache_disk_fraction`` (default 0.8): the fraction of
  the node's local disk which the cache may take. The limit applies to the disk
  space of the cache's tables - its pages, their rows, and the pages which were
  evicted but whose space wasn't freed yet (see
  :ref:`Disk usage <admin-object-storage-disk-cache-disk-usage>`). Each shard's
  cache is limited to its share, and when it grows beyond it, the shard evicts
  the pages which were least recently read, approximately. The cache may take a
  little more for short periods: the pages which weren't flushed to the disk
  yet, and the output of the compaction which evicts pages. The rest of the
  disk holds the node's other data, such as the commitlog, and tables which
  aren't on object storage - so if the disk holds much of it, lower the
  fraction. Above about 0.9, the cache and the other data may fill the disk to
  where the cache shrinks below its limit (see below). ``0`` means no limit by
  the disk's size. Like the options below, it can also be set for a
  datacenter, a rack or a node, for example
  ``ALTER NODE <host id> WITH object_storage_page_cache_disk_fraction = 0.5``.
* ``object_storage_page_cache_size_in_mb`` (default 0): the most disk space, in
  MiB, which each node's cache may take, in the same way. If both options are
  set, the lower limit applies; ``0`` means no such limit.
* ``object_storage_page_cache_hit_filter_size_in_kb`` (default 16384, i.e., 16
  MiB): the cache records, for choosing which pages to evict, when its pages are
  read - but to save writes, each shard records each page's read only once in a
  round of eviction. For that, it remembers the pages in memory, in about 1.2
  bytes per page, for as many pages as its cache can hold - but in at most this
  much memory per shard (16 MiB hold about 13 million pages), allocated only
  when a page is first read from the cache. It needs to hold the distinct pages
  which are read in a round of eviction, not all the cached pages: the reads of
  the pages beyond it are recorded every time. ``0`` records every read. It
  also forgets the pages when an eighth of the time for which the cache keeps a
  page which isn't read has passed, and records their next reads again - so a
  page which is read all the time doesn't seem to have been read long ago.
* ``object_storage_page_cache_space_amplification_limit`` (default 1.2): the
  most disk space which the cache's SSTables take, as a multiple of the space
  which its pages need, before the cache compacts them: see
  :ref:`Disk usage <admin-object-storage-disk-cache-disk-usage>`.
* ``object_storage_page_cache_eviction_target`` (default 0.85): when the cache
  is full, it evicts pages until it takes this fraction of its limit, in a
  compaction which rewrites the pages which it keeps. So a full cache takes
  between this fraction of its limit and all of it, and the cache writes to the
  local disk about ``1 / (1 - target)`` times the bytes which it fetches from
  the object store on misses - the pages, and their rewrites by the compactions
  which evict pages: about 7 with the default, 5 with 0.8 and 10 with 0.9.
  A higher target holds more pages, so reads miss less, but the cache writes
  more to the local disk. Which target suits a workload:

  * If all that the workload reads fits in the cache, nothing is evicted, and
    the target doesn't matter.
  * If the pages which are read again fit in the cache with room to spare, and
    the rest of the cache holds pages which are read only once - as with
    scans - lower the target: the pages which a higher target keeps aren't read
    again, but they are rewritten.
  * If the workload mostly reads, and what it reads is a little more than the
    cache holds, so that most reads hit, raise the target, up to 0.9: each
    percent of the cache's size saves misses, and since misses are few, so are
    the writes which they cause.
  * If what the workload reads is much more than the cache holds, so that many
    reads miss, lower the target: the writes grow with the misses, and a few
    percent more of the cache saves few of them.
  * If the workload writes a lot, most of the cached pages leave the cache when
    the compactions of their tables delete their SSTables, without being
    evicted, so the target matters less. Raising
    ``object_storage_page_cache_space_amplification_limit`` saves more writes
    then.

  In general, raise the target when requests to the object store cost more than
  writes to the local disk, and lower it when the local disk's write bandwidth
  or endurance is the bottleneck.

Whether memtable flushes cache the pages of the SSTables which they write is
set per table, with the ``object_storage_page_cache_populate_on_flush``
:ref:`cluster config <cluster-config>` option (default false), which can be
set for a table, a keyspace or the whole cluster:

.. code-block:: cql

   ALTER TABLE ks.tbl WITH object_storage_page_cache_populate_on_flush = true;
   ALTER KEYSPACE ks WITH object_storage_page_cache_populate_on_flush = true;
   ALTER CLUSTER WITH object_storage_page_cache_populate_on_flush = true;

When it is true for a table, the cache caches the pages of the SSTables which
the table's memtable flushes write, as they are written, so that data which is
read soon after it is written is read from the cache rather than from the
object store. The flushed pages are cached as if they were read when they were
flushed, so they are evicted along with the pages which reads use, in the order
in which they were last read or written - so the flushed pages of a table which
isn't read soon after it is written push out the pages which reads of other
tables use. This also costs local disk writes: the cache copies all the data
which memtable flushes write, and then the output of their compactions, and its
own compactions write each byte several times. In a benchmark of a bulk load,
the local disk wrote about 2.6 times as much as it would for a keyspace on the
local disk, and the load took more than twice as long. So enable it only for
tables which mostly read data written recently - such as a message queue, whose
messages are read soon after they are written, perhaps several times, or time
series which read the last hours - or which can't tolerate reading recently
loaded data from the object store; not for write-heavy tables, bulk loads, or
tables which write much more than they read back. When it is false, compaction
still copies to the cache the pages which reads cached.

When a read misses the cache, it reads the rest of the range it needs from the
object store with a single request - for a scan, often a whole SSTable -
rather than a request for each page which isn't cached, even if some of the
range is cached. This minimizes the number of requests, and therefore the cost
of reads, under the assumption that a request costs the same regardless of its
size. That holds for Amazon S3 and Google Cloud Storage when the bucket is in
the same region as the nodes, and in the standard storage class. Data transfer
between regions, and the infrequent-access and archival storage classes, are
charged per byte read, and then reading more than needed costs more.

A reversed read - which reads a partition's rows in reverse order, with
``ORDER BY ... DESC`` - reads backwards in ranges of at most 128 KiB, so each
range which isn't cached is a request: reading 10 MB of a partition backwards
takes about 80 requests, while reading it forwards takes one.

A failure to read or write the cache doesn't fail a read - unless the read
exceeds its memory limit, as it could without the cache: the read reads from the
object store instead. A corrupt cached page is read again from the object store
when a checksum finds it. Every read of a compressed SSTable checks the checksum
of each chunk, but the Data of an uncompressed SSTable is checked only by
compaction, scrub and streaming, and the index components have no checksums - as
for SSTables on the local disk. A read which may populate the cache also tries
to replace the corrupt cached page, which the cache may refuse - say, when the
local disk is almost full; compaction, and reads with ``BYPASS CACHE``, leave it
cached. In the ``mu`` format, a corrupt byte in one of the lengths which frame
each compressed chunk is found before the chunk's checksum is checked, so it
fails the read, as a corrupt SSTable on the local disk does, rather than being
read again. An I/O error of the local disk, including a full disk, isolates the
node, as it does with any table on the local disk.

.. _admin-object-storage-disk-cache-disk-usage:

Disk usage
----------

The cache is stored in two tables of the ``system_cache`` keyspace:
``pagecache``, which holds the pages, and ``pagecache_hits``, a small table
which records when each page was last read. The disk space of a page which is no
longer cached is only freed when its table is compacted. The cache's limit (see
``object_storage_page_cache_disk_fraction``) applies to the disk space of both
tables, including such pages, so they leave less room for the pages which are
cached.

The ``pagecache`` table uses incremental compaction (ICS). The cache also
compacts all of its SSTables itself, on each shard:

* When the cache is full: when its tables take more disk space than its limit,
  or its pages - some of which may not be flushed to the disk yet - would.
  This compaction frees the space of the pages which were no longer cached, and
  evicts pages: it doesn't write them to its output, until the cache's tables
  take ``object_storage_page_cache_eviction_target`` (by default 0.85) of the
  limit - by how much disk space a byte of pages took after the last such
  compaction. It frees the disk space of the evicted pages as it goes. It
  rewrites the pages which it keeps, so when the cache is full, these
  compactions write about ``target / (1 - target)`` bytes for each byte of pages
  which the cache caches - 5.7 with the default.
* When the SSTables take more than
  ``object_storage_page_cache_space_amplification_limit`` (by default 1.2) times
  the disk space which the cache's pages need. This happens when SSTables whose
  pages were cached are deleted, usually because they were compacted.
* When the cache changed little for 10 minutes and its pages are spread over
  several SSTables.

This keeps the cache's disk usage near that limit times the space which its
pages need - but more while many pages are cached and deleted quickly, as
during a bulk load with caching on flush, because the second compaction waits
until the other compactions of the table are done; the cache's limit applies
anyway. The ``pagecache_hits`` table is small, so its space amplification costs
little disk space; reducing it would cost more compaction than it would save
when the cache reads the table to choose which pages to evict. So it uses ICS
without a space amplification goal, which compacts the least.

The limit trades disk space for writes to the local disk. Each compaction
because of the limit rewrites all the cached pages, and frees the pages deleted
since the last one, which take the limit minus 1 times the size of the cached
pages - so these compactions write about 1 / (limit - 1) bytes for each byte of
pages which was deleted with its SSTable: 5 for the default of 1.2, 2 for 1.5,
and 1 for 2. Between these compactions, the pages are spread over more
SSTables, so a higher limit also makes lookups read more of them. Raise the
limit when the local disk's write bandwidth is the bottleneck - for example,
with caching on flush of a write-heavy workload - and the disk has room for it.
The limit applies to the pages of all the tables cached on the node together,
which are stored in the same SSTables: a node which caches a write-heavy table
and a read-heavy one can't use a different limit for each.

For the ``pagecache`` table, leveled compaction (LCS) would keep the disk usage
lower, near 1.1 times the space which the pages need, but it would rewrite each
cached page about three times as often as ICS does - and the cache writes a
page whenever a read misses it. So ICS is the better choice for most workloads,
which miss the cache often: it saves CPU, disk bandwidth, and wear of the disk.
LCS would be the better choice for a cache which is read with a very high hit
ratio, so it writes little, on a node whose disk space is tight.

The compaction strategy of the cache's tables is not configurable yet: the
tables of the ``system_cache`` keyspace cannot be altered.

A crash of the node may also leave behind pages which the cache doesn't count:
the pages which flushes of ``pagecache`` wrote in about the last minute before
the crash, whose rows in ``pagecache_hits`` were lost while the pages were not.
(To limit this, the cache flushes ``pagecache_hits`` within a minute after each
flush of ``pagecache``.) So when a node starts after a crash - when no clean
shutdown of the cache was recorded - each shard reads in the background the
pages cached since ``pagecache_hits`` was last flushed, and counts again those
it finds without their rows. The node logs when it does so, and how many such
pages it found.


If the disk nevertheless fills up, the cache shrinks before the node reaches
``critical_disk_utilization_level`` (by default 98%), at which it rejects user
writes and stops all compaction - which the cache needs for evicting pages and
freeing their space. When the disk's utilization is within 5 percentage points
of that level, the cache stops adding pages, and lowers its limit below the
disk space which it takes, by the space used beyond that point, so that it
evicts pages while it can still free their space; it lowers the limit again, if
needed, at most once a minute, while compaction frees the space. When the
utilization falls 2 points lower, the cache adds pages again, up to its lowered
limit, and when it falls 4 points lower, its configured limit applies again.
The ``scylla_object_storage_page_cache_capacity_bytes`` metric shows the limit
in effect, and the node logs when the cache stops adding pages, when it adds
them again, and when its configured limit applies again.

.. _admin-object-storage-disk-cache-security:

Encryption and security
-----------------------

The cache holds parts of the SSTables on the node's local disk, as they are
stored in the object store. Whether they are encrypted there depends on who
encrypts them:

* Tables which ScyllaDB encrypts, with
  :doc:`Encryption at Rest </operating-scylla/security/encryption-at-rest>`,
  stay encrypted in the cache, with the same key. There is nothing to configure.
* **If you rely on the object store's server-side encryption** - for example,
  SSE-S3 or SSE-KMS - it doesn't protect the cache: the object store decrypts
  the data when ScyllaDB reads it, so the cache would hold it in plaintext.
  Enable ``system_info_encryption`` (see
  :ref:`Encrypt System Resources <ear-system-encryption>`), which encrypts
  the cache's tables. It also encrypts the commit log, which holds recently
  written data on the local disk even without the cache.

If ScyllaDB encrypts your tables, ``system_info_encryption`` encrypts their
cached pages a second time, which takes some more CPU.

When you enable ``system_info_encryption`` on a node which already has a cache,
run ``nodetool upgradesstables -a system_cache`` to encrypt what is already
cached.

Also note that:

* Data which is no longer cached - of a dropped table, for example, or the
  unencrypted SSTables of a table which you encrypted and then rewrote with
  ``nodetool upgradesstables`` - stays in the cache's SSTables until the cache
  compacts them (see
  :ref:`Disk usage <admin-object-storage-disk-cache-disk-usage>`). When the
  cache is full and pages are added to it, this happens regularly, but in a
  cache which isn't full, a small amount of such data may stay for as long as
  the cache doesn't fill. To remove it from the disk at once, run
  ``nodetool compact system_cache pagecache`` on each node.
* The cache records on the local disk when each page was last read, with the
  identifier of the page's SSTable and its position in it - not the names of
  tables, or keys of rows. ``system_info_encryption`` encrypts this too.
* Encryption at rest keeps data secret, but doesn't detect data which was
  modified on purpose. Someone who can write to the node's local disk can
  change what reads return from the cache, although the object store holds the
  right data - as they can for tables on the local disk. So restrict access to
  the local disk of a node with a cache as you would if it held the tables
  themselves.

Metrics
-------

The object storage page cache reports these metrics, per shard:

.. list-table::
   :widths: 40 60
   :header-rows: 1

   * - Metric
     - Description
   * - ``scylla_object_storage_page_cache_hits``
     - Pages read from the cache. The label ``reads`` separates the reads which
       may populate the cache (``populating``) from reads with ``BYPASS CACHE``
       and background reads (``non_populating``).
   * - ``scylla_object_storage_page_cache_misses``
     - Pages read from the object store - because they weren't cached, or
       because they followed a page which wasn't cached, in the same request.
       Same ``reads`` label.
   * - ``scylla_object_storage_page_cache_bytes``
     - Bytes of the pages in the cache.
   * - ``scylla_object_storage_page_cache_disk_bytes``
     - The disk space of the cache's tables, which the cache's limit applies to.
   * - ``scylla_object_storage_page_cache_capacity_bytes``
     - The cache's limit of the disk space of its tables, or 0 if unlimited.
   * - ``scylla_object_storage_page_cache_object_reads``,
       ``scylla_object_storage_page_cache_object_read_bytes``
     - The requests which reads through the cache sent to the object store, and
       the bytes they requested. Their ratio is the average size of a request.
   * - ``scylla_object_storage_page_cache_evictions``
     - Pages evicted, by ``reason``: because the cache was full (``capacity``),
       or because their SSTable was deleted (``sstable_deleted``).
   * - ``scylla_object_storage_page_cache_never_hit_evictions``
     - Of the pages evicted because the cache was full, those which were never
       read since they were cached. If they are most of the evictions, the
       cache fills with pages which are read only once.
   * - ``scylla_object_storage_page_cache_eviction_age_seconds``
     - How long a page which isn't read stays in the cache, now that it is
       full: the cache keeps the pages read more recently than this, and may
       evict older ones (pages never read since they were cached are evicted
       first). If it is shorter than the time in which the workload reads data
       again, a larger cache would save requests. ``0`` before the cache first
       needed to evict.
   * - ``scylla_object_storage_page_cache_errors``
     - Failures of the cache, which didn't fail any read or compaction, by
       ``operation``: ``read``, ``write``, ``record_hits``, ``evict`` and
       ``compaction`` (failures to find which data of the compacted SSTables
       was cached, or to copy pages to the cache), and ``flush`` (failures of
       memtable flushes to copy pages to the cache), and ``checksum`` (chunks
       of data read from the cache which failed their checksum - their copy on
       the local disk was corrupt - each of which is then read again from the
       object store. A read which may populate the cache also tries to replace
       the corrupt cached copy, which the cache may refuse; compaction, and
       reads with ``BYPASS CACHE``, leave it cached).
   * - ``scylla_object_storage_page_cache_compaction_copies``,
       ``scylla_object_storage_page_cache_compaction_copied_bytes``
     - Pages, and their bytes, which compaction copied to the cache, because
       the data they hold was cached in the SSTables it compacted. The cache
       holds these copies besides the compacted SSTables' pages until those
       SSTables are deleted.
   * - ``scylla_object_storage_page_cache_flush_copies``,
       ``scylla_object_storage_page_cache_flush_copied_bytes``
     - Pages, and their bytes, which memtable flushes copied to the cache, as
       they wrote them.
   * - ``scylla_object_storage_page_cache_estimated_misses``
     - The estimated number of misses which the cache would have had if it were
       a multiple of its average size when full (92.5% of its limit, by
       default: halfway between its eviction target and its limit) - the label
       ``size``, of ``0.25x``, ``0.5x``, ``1x``, ``2x``, ``4x`` and ``8x``.
       Divided by the pages which were read (``hits`` plus ``misses``, with
       ``reads="populating"``), it is the estimated miss ratio of that size: if
       it is much lower for ``2x`` than for ``1x``, a cache twice as large would
       save many requests, and if it is about the same for ``0.5x`` as for
       ``1x``, a cache half as large would be about as effective. The estimate
       is of an LRU cache, which may change its misses with its size more than
       this cache does. It samples the pages which reads read, as described in
       ``docs/dev/object_storage_page_cache.md``.
   * - ``scylla_object_storage_page_cache_unwritten_pages``
     - Pages which weren't cached, because the local disk was almost full, or
       the cache was starting.
   * - ``scylla_object_storage_page_cache_overflow_unwritten_pages``
     - Pages which weren't cached because the cache was more than 10% over its
       limit: pages were added faster than they were evicted, usually by a
       scan without ``BYPASS CACHE``. Not caching them keeps such a scan from
       evicting the pages which other reads use.
   * - ``scylla_object_storage_page_cache_bypasses``
     - Reads of SSTables of keyspaces with the object storage page cache which
       didn't use it, by ``reason``: of a duplicate of an SSTable's index for
       resharding (``dup``), and of an SSTable transformed by a file I/O
       extension in a way which prevents it (``transform``). They are expected
       to be rare.

The cache's counters are reported only once they aren't zero: a node which
has no keyspace with ``disk_cache`` reports only its gauges, such as
``scylla_object_storage_page_cache_bytes``.

When per-table metrics are enabled (``enable_keyspace_column_family_metrics``),
each table also reports its own ``scylla_column_family_page_cache_hits``,
``scylla_column_family_page_cache_misses``,
``scylla_column_family_page_cache_object_reads`` and
``scylla_column_family_page_cache_object_read_bytes``.

The object storage client's own metrics, such as
``scylla_object_storage_total_read_requests``, count all of the requests which
the node sends to the object store, including those which don't go through the
cache.

The cache's own writes - of the pages which reads miss, and of their hits -
count in the node's write metrics, such as ``scylla_database_total_writes``,
as the writes of system tables do. A read which caches pages waits for memory
until its timeout, as a user's write does, so while writes are throttled,
``scylla_database_total_writes_timedout`` may also count writes of the cache.

.. _object-storage-limitations:

Object storage keyspaces: status and limitations
-------------------------------------------------

Object-storage keyspaces are a **Preview** feature in this release.

Not every limitation listed below is enforced. Materialized views, secondary
indexes, LWT, counters and CDC are accepted on an object-storage keyspace
without an error, and their behavior there is undefined and untested.

Object-storage keyspaces target archival workloads: data that is queried
infrequently and benefits from object-storage pricing. Read latency is
substantially higher than on local disks, and unless the
:ref:`object storage page cache <admin-object-storage-disk-cache>` is enabled,
there is no local disk cache, so the cost of a read scales with the number of
SSTables it touches.

Supported
=========

* Tablets.
* Reads, writes, memtable flush and compaction.
* Adding, removing, replacing and decommissioning nodes. Tablet migration moves
  no data for object-storage keyspaces: ownership of the shared objects is
  transferred by reference instead of copying them.
* Repair, including incremental repair.
* Encryption at Rest.
* Amazon S3 and S3-compatible object stores. Google Cloud Storage works over
  the same code path, but is **experimental** - see below.

Not supported
=============

.. list-table::
   :widths: 35 65
   :header-rows: 1

   * - Capability
     - Status
   * - Snapshots, backup and restore
     - Not available. ``nodetool snapshot`` fails for object-storage keyspaces
       with ``Snapshotting non-local tables is not implemented``, and every
       backup path is built on snapshots. Restoring **into** an object-storage
       keyspace is likewise unavailable.
   * - Vnode keyspaces
     - Not supported. An object-storage keyspace must use tablets, which is the
       default for new keyspaces.
   * - Mixed-storage clusters
     - Not supported, and refused. A cluster must use either local storage or
       object storage for its user keyspaces, not both. ``CREATE KEYSPACE`` is
       rejected when the storage it asks for differs from the storage the
       cluster's existing user keyspaces use. A cluster that already holds
       keyspaces of both kinds keeps working, and is only warned about. The
       ``restrict_mixed_storage_clusters`` option relaxes the refusal to a
       warning (``warn``) or removes it (``false``); it is live-updateable and
       defaults to ``true``.
   * - Materialized views and secondary indexes
     - Not supported.
   * - LWT, counters, CDC, Alternator
     - Not supported. An Alternator table is stored locally, so ``CreateTable``
       is rejected with a ``ValidationException`` on a cluster whose user
       keyspaces are in object storage. That refusal follows
       ``restrict_mixed_storage_clusters`` as well.
   * - Size based tablet load balancing
     - The load balancer's size based mode treats SSTable sizes as local disk
       usage, which does not hold for object storage. Set
       ``force_capacity_based_balancing: true`` as described in
       :ref:`Required configuration <admin-object-storage-config>`.
   * - Changing a keyspace's storage type
     - Not possible. ``ALTER KEYSPACE`` cannot move a keyspace between local and
       object storage. Moving existing data means creating a second keyspace
       with the desired storage and copying the data through CQL, reading from
       one and writing to the other.
   * - Google Cloud Storage backend
     - Experimental. ScyllaDB exposes no per-request metrics for the GCS
       backend, so object-storage request rate, latency, retries and errors
       cannot be observed. Use S3 for production deployments.

Backup and ScyllaDB Manager
===========================

ScyllaDB Manager cannot back up object-storage keyspaces, and a backup task that
includes them fails. There is no way to back up an object-storage keyspace in
this release.

Storing SSTables in an object store does **not** make them a backup. The objects
are live SSTables, and ScyllaDB deletes them when the last reference to them
goes away.

.. _admin-views-with-tablets:

Views with Tablets
------------------

Materialized Views (MV) and Secondary Indexes (SI) are supported in keyspaces that use tablets
only when the keyspaces are :term:`RF-rack-valid <RF-rack-valid keyspace>`.

When a keyspace contains a Materialized View or Secondary Index, some operations are restricted to maintain
the RF-rack condition. The following actions are not allowed while the view or index is present:

* Altering the keyspace's replication factor to a value that would violate the RF-rack-valid property
* Adding a node in a new rack in an existing datacenter
* Removing the last node in a rack


Monitoring
---------------------
ScyllaDB exposes interfaces for online monitoring, as described below.

Monitoring Interfaces
==========================

`ScyllaDB Monitoring Interfaces <https://monitoring.docs.scylladb.com/stable/reference/monitoring_apis.html>`_

Monitoring Stack
=======================

|mon_root|

.. REST

.. include:: /operating-scylla/rest.rst

Un-contents
-----------

ScyllaDB is designed for high performance before tuning, for fewer layers that interact in unpredictable ways, and to use better algorithms that do not require manual tuning. The following items are found in the manuals for other data stores but do not need to appear here.

Configuration un-contents
============================

* Generating tokens
* Configuring virtual nodes

Operations un-contents
============================

* Tuning Bloom filters
* Data caching
* Configuring memtable throughput
* Configuring compaction
* Compression

Testing compaction and compression
====================================

* Tuning Java resources
* Purging gossip state on a node


Help with ScyllaDB
--------------------------
Contact `Support <https://www.scylladb.com/product/support/>`_, or visit the ScyllaDB `Community <https://www.scylladb.com/open-source-community/>`_ page for peer support.

.. include:: /rst_include/apache-copyrights-index.rst

.. include:: /rst_include/apache-copyrights-index-all-attributes.rst
