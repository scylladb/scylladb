========================
ScyllaDB Auditing Guide
========================

Auditing allows the administrator to monitor activities on a ScyllaDB cluster, including CQL queries and data changes, as well as Alternator (DynamoDB-compatible API) requests.
The information is stored in a Syslog or a ScyllaDB table.

Prerequisite
------------

Enable ScyllaDB :doc:`Authentication </operating-scylla/security/authentication>` and :doc:`Authorization </operating-scylla/security/enable-authorization>`.


Enabling Audit
---------------

By default, auditing is **enabled** with the ``table`` backend. Enabling auditing is controlled by the ``audit:`` parameter in the ``scylla.yaml`` file.
You can set the following options:

* ``none`` - Audit is disabled.
* ``table`` - Audit is enabled, and messages are stored in a ScyllaDB table (default).
* ``syslog`` - Audit is enabled, and messages are sent to Syslog.
* ``rfc5424`` - Audit is enabled, and messages are sent to a syslog server over TCP, in the format of RFC 5424.
* ``syslog,table`` - Audit is enabled, and messages are stored in a ScyllaDB table and sent to Syslog.

Any of ``table``, ``syslog`` and ``rfc5424`` can be combined in the same way, separated by commas, for example ``table,rfc5424``.

Configuring any other value results in an error at ScyllaDB startup.

Configuring Audit
-----------------

The audit can be tuned using the following flags or ``scylla.yaml`` entries:

==================  ========================================================================================================================
Flag                Description
==================  ========================================================================================================================
audit_categories    Comma-separated list of statement categories that should be audited
------------------  ------------------------------------------------------------------------------------------------------------------------
audit_tables        Comma-separated list of table names that should be audited, in the format ``<keyspace_name>.<table_name>``.

                    For Alternator tables use the ``alternator.<table_name>`` format (see :ref:`alternator-auditing`).
------------------  ------------------------------------------------------------------------------------------------------------------------
audit_keyspaces     Comma-separated list of keyspaces that should be audited. You must specify at least one keyspace.
                    If you leave this option empty, no keyspace will be audited.
==================  ========================================================================================================================

The default value and liveness of each option are listed in
:doc:`/reference/configuration-parameters`: see
:ref:`audit_categories <confprop_audit_categories>`,
:ref:`audit_tables <confprop_audit_tables>` and
:ref:`audit_keyspaces <confprop_audit_keyspaces>`.

Configuring keyspaces and tables
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

To audit all the tables in a keyspace, set the ``audit_keyspaces`` with the keyspace you want to audit and leave ``audit_tables`` empty.

You can use DCL, AUTH, and ADMIN audit categories without including any keyspace or table.

audit_categories parameter description
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

=========  =========================================================================================  ====================
Parameter  Logs Description                                                                           Applies To
=========  =========================================================================================  ====================
AUTH       Logs login events                                                                           CQL
---------  -----------------------------------------------------------------------------------------  --------------------
DML        Logs insert, update, delete, and other data manipulation language (DML) events              CQL, Alternator
---------  -----------------------------------------------------------------------------------------  --------------------
DDL        Logs object and role create, alter, drop, and other data definition language (DDL) events   CQL, Alternator
---------  -----------------------------------------------------------------------------------------  --------------------
DCL        Logs grant, revoke, create role, drop role, and list roles events                           CQL
---------  -----------------------------------------------------------------------------------------  --------------------
QUERY      Logs all queries                                                                            CQL, Alternator
---------  -----------------------------------------------------------------------------------------  --------------------
ADMIN      Logs service level operations: create, alter, drop, attach, detach, list.                   CQL
           For :ref:`service level <workload-priorization-service-level-management>`
           auditing.
=========  =========================================================================================  ====================

For details on auditing Alternator operations, see :ref:`alternator-auditing`.

Note that enabling audit may negatively impact performance and audit-to-table may consume extra storage. That's especially true when auditing DML and QUERY categories, which generate a high volume of audit messages.

.. _alternator-auditing:

Auditing Alternator Requests
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

When auditing is enabled, Alternator (DynamoDB-compatible API) requests are audited using the same
backends and filtering configuration as CQL operations. There are no separate Alternator audit settings.
The filtering configuration includes ``audit_categories``, ``audit_keyspaces``, ``audit_tables``,
and, for operations with table context, ``audit_rules``.

Both successful and failed Alternator requests are audited.

Alternator Operation Categories
""""""""""""""""""""""""""""""""

Each Alternator API operation is assigned to one of the standard audit categories:

=========  ====================================================================================================
Category   Alternator Operations
=========  ====================================================================================================
DDL        CreateTable, DeleteTable, UpdateTable, TagResource, UntagResource, UpdateTimeToLive
---------  ----------------------------------------------------------------------------------------------------
DML        PutItem, UpdateItem, DeleteItem, BatchWriteItem
---------  ----------------------------------------------------------------------------------------------------
QUERY      GetItem, BatchGetItem, Query, Scan, DescribeTable, ListTables, DescribeEndpoints,
           ListTagsOfResource, DescribeTimeToLive, DescribeContinuousBackups,
           ListStreams, DescribeStream, GetShardIterator, GetRecords
=========  ====================================================================================================

.. note:: AUTH, DCL, and ADMIN categories do not apply to Alternator operations. These categories
   are specific to CQL authentication, authorization, and service-level management.

Operation Field Format
"""""""""""""""""""""""

For CQL operations, the ``operation`` field in the audit log contains the raw CQL query string.
For Alternator operations, the format is:

.. code-block:: none

   <OperationName>|<JSON request body>

For example:

.. code-block:: none

   PutItem|{"TableName":"my_table","Item":{"p":{"S":"pk_val"},"c":{"S":"ck_val"},"v":{"S":"data"}}}

.. note:: The full JSON request body is included in the ``operation`` field. For batch operations
   (such as BatchWriteItem), this can be very large (up to 16 MB).

Keyspace and Table Filtering for Alternator
""""""""""""""""""""""""""""""""""""""""""""

The real keyspace name of an Alternator table ``T`` is ``alternator_T``.
The ``audit_tables`` config flag uses the shorthand format ``alternator.T`` to refer to such
tables -- the parser expands it to the real keyspace name automatically.
For ``audit_keyspaces``, use the real keyspace name directly.

For example, to audit an Alternator table called ``my_table_name`` use either of the below:

.. code-block:: yaml

   # Using audit_tables - use 'alternator' as the keyspace name:
   audit_tables: "alternator.my_table_name"

   # Using audit_keyspaces - use the real keyspace name:
   audit_keyspaces: "alternator_my_table_name"

**Global and batch operations**: Some Alternator operations are not scoped to a single table:

* ``ListTables`` and ``DescribeEndpoints`` have no associated keyspace or table.
  These operations are logged whenever their category matches ``audit_categories``, regardless of
  ``audit_keyspaces`` or ``audit_tables`` filters. Their ``keyspace_name`` field is empty.
* ``BatchWriteItem`` and ``BatchGetItem`` may span multiple tables. Therefore, the audit log
  entries for these operations have the ``keyspace_name`` field empty. These operations still
  match each table in the batch against ``audit_keyspaces``, ``audit_tables``, and table-qualified
  ``audit_rules`` filters. The ``table_name`` field in the audit entry contains only the audited
  tables, listed in pipe-separated (``|``) format. The JSON request in the audit entry's
  ``operation`` field is also stripped of entries belonging to non-audited tables, so that data
  from these tables is not leaked into audit records. If none of the tables in a batch match the
  audit filter, no audit entry is produced for that batch operation. When different tables in a
  batch match different audit sinks, each sink receives at most one audit entry with the tables
  matching that sink.

For example, given ``audit_tables: "alternator.my_table"`` or an ``audit_rules`` entry whose
``qualified_table_names`` match only ``alternator_my_table.*``, and a single ``BatchWriteItem`` that
targets both ``my_table`` and ``other_table``, the resulting audit entry will list only
``my_table`` in its ``table_name`` field -- ``other_table`` is filtered out. Also, the contents of
the JSON request body for ``other_table`` will not be present in the audit entry. If the same
``BatchWriteItem`` targeted only ``other_table``, no audit entry would be produced at all.

**DynamoDB Streams operations**: For streams-related operations (``DescribeStream``, ``GetShardIterator``,
``GetRecords``), the ``table_name`` field contains the base table name and the CDC log table name
separated by a pipe (e.g., ``my_table|my_table_scylla_cdc_log``).

Alternator Audit Log Examples
""""""""""""""""""""""""""""""

Syslog output example (PutItem):

.. code-block:: shell

   Mar 18 10:15:03 ip-10-143-2-108 scylla-audit[28387]: node="10.143.2.108", category="DML", cl="LOCAL_QUORUM", error="false", keyspace="alternator_my_table", query="PutItem|{\"TableName\":\"my_table\",\"Item\":{\"p\":{\"S\":\"pk_val\"}}}", client_ip="127.0.0.1", table="my_table", username="anonymous"

Table output example (PutItem):

.. code-block:: shell

   SELECT * FROM audit.audit_log ;

returns:

.. code-block:: none

    date                    | node         | event_time                           | category | consistency  | error | keyspace_name         | operation                                                                        | source    | table_name | username  |
   -------------------------+--------------+--------------------------------------+----------+--------------+-------+-----------------------+----------------------------------------------------------------------------------+-----------+------------+-----------+
   2026-03-18 00:00:00+0000 | 10.143.2.108 | 3429b1a5-2a94-11e8-8f4e-000000000001 |      DML | LOCAL_QUORUM | False | alternator_my_table   | PutItem|{"TableName":"my_table","Item":{"p":{"S":"pk_val"}}}                     | 127.0.0.1 |   my_table | anonymous |
   (1 row)

Audit Rules
^^^^^^^^^^^^^

Audit rules provide fine-grained, role-aware auditing. They can be used together
with ``audit_categories``, ``audit_tables``, and ``audit_keyspaces`` to extend an
existing audit configuration with more granular rules. The settings do not
override each other: for each event, ScyllaDB evaluates both mechanisms
independently, and the event is audited if either one matches.

For new configurations, prefer ``audit_rules`` because they provide more precise
matching options, including table patterns and role patterns.

Each rule contains the following fields:

- **sinks** — target sinks for matched events (``table``, ``syslog`` or ``rfc5424``).
  Must be a subset of the global ``audit`` setting; a rule referencing a sink
  not enabled globally will log an error and events for that sink will not be
  written.
- **categories** — which operation types to audit: ``DML``, ``DDL``,
  ``QUERY``, ``AUTH``, ``ADMIN``, ``DCL``. An empty list matches nothing.
- **qualified_table_names** — ``keyspace.table`` patterns to match. For
  table-independent categories (``AUTH``, ``ADMIN``, ``DCL``) this field is
  ignored. An empty list prevents matching for table-scoped categories
  (``DML``, ``DDL``, ``QUERY``).
- **roles** — role patterns to match. An empty list matches nothing.

The ``qualified_table_names`` and ``roles`` fields support fnmatch glob patterns
with extended syntax (``FNM_EXTMATCH``), including negation ``!(…)``,
alternation ``@(a|b)``, and quantifiers ``+(…)``, ``*(…)``, ``?(…)``. For
example, ``"prod_ks.*"`` or ``"!(system).*"`` for tables and ``"admin_*"`` for
roles.

.. note::

   A login attempt that establishes no role name, such as one whose client
   certificate was rejected, is audited with an empty user name. ``roles: ["*"]``
   and ``roles: [""]`` match it; a rule listing only specific patterns, such as
   ``["admin_*"]``, does not record such attempts.

``audit_rules`` is a live-updatable parameter. To apply changes at runtime, edit
``scylla.yaml`` and send ``SIGHUP`` to the ScyllaDB process. See
:doc:`/reference/configuration-parameters` for details on live updates and
configuration precedence.

Example ``scylla.yaml`` configuration:

.. code-block:: yaml

   audit_rules:
     - sinks: [table]
       categories: [DML, DDL]
       qualified_table_names: ["prod_ks.*"]
       roles: ["admin_*"]
     - sinks: [syslog]
       categories: [AUTH]
       qualified_table_names: []
       roles: ["*"]

Configuring Audit Storage
---------------------------

Auditing messages can be sent to :ref:`Syslog <auditing-syslog-storage>`, sent to a :ref:`syslog server in the format of RFC 5424 <auditing-rfc5424-storage>`,
or stored in a ScyllaDB :ref:`table <auditing-table-storage>`, and any of these can be combined.

.. _auditing-syslog-storage:

Storing Audit Messages in Syslog
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

**Procedure**

#. Set the ``audit`` parameter in the ``scylla.yaml`` file to ``syslog``.

   For example:

   .. code-block:: shell

      # audit setting
      # 'audit' config option controls if and where to output audited events:
      audit: "syslog"
      #
      # List of statement categories that should be audited.
      audit_categories: "DCL,DDL,AUTH"
      # 
      # List of tables that should be audited.
      audit_tables: "mykespace.mytable"
      #
      # List of keyspaces that should be fully audited.
      # All tables in those keyspaces will be audited
      audit_keyspaces: "mykespace"

#. Restart the ScyllaDB node.

.. include:: /rst_include/scylla-commands-restart-index.rst

By default, audit messages are written to the same destination as ScyllaDB :doc:`logging </getting-started/logging>`, with ``scylla-audit`` as the process name.

Logging output example (CQL drop table):

.. code-block:: shell

   Mar 18 09:53:52 ip-10-143-2-108 scylla-audit[28387]: node="10.143.2.108", category="DDL", cl="ONE", error="false", keyspace="nba", query="DROP TABLE nba.team_roster ;", client_ip="127.0.0.1", table="team_roster", username="anonymous"

To redirect the Syslog output to a file, follow the steps below (available only for CentOS) :

#. Install rsyslog sudo ``dnf install rsyslog``.
#. Edit ``/etc/rsyslog.conf`` and append the following to the file: ``if $programname contains 'scylla-audit' then /var/log/scylla-audit.log``.
#. Start rsyslog ``systemctl start rsyslog``.
#. Enable rsyslog ``systemctl enable rsyslog``.

.. _auditing-rfc5424-storage:

Sending RFC 5424 Audit Messages to a Syslog Server
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The ``rfc5424`` backend sends audit messages over TCP, or :ref:`over TLS <auditing-rfc5424-tls>`, to a syslog server or a log collector,
for example where no syslog daemon runs next to ScyllaDB, as in a container.
To use it, set ``audit`` to ``rfc5424`` and ``audit_rfc5424_address`` to the address of the server, and restart the node:

.. code-block:: yaml

   audit: "rfc5424"
   audit_rfc5424_address: "syslog.example.com:514"

The host can be a name or an IP address, with an IPv6 address in brackets, for example ``[2001:db8::1]:514``.
A name is resolved again each time the node connects, and each address it resolves to is tried in turn.
A node whose ``audit`` includes ``rfc5424`` does not start if ``audit_rfc5424_address`` is not set or cannot be parsed.
Before you downgrade to a version without the ``rfc5424`` sink, remove ``rfc5424`` from ``audit`` and from the sinks of every audit rule.
Such a version does not start while ``audit`` includes ``rfc5424``, and if any audit rule names it, it ignores all audit rules and logs an error.

Each shard of the node opens its own connection to the server when it first has a message to send,
so the server must accept as many connections as all the nodes have shards in total.
By default, syslog-ng accepts 10 connections on a source (``max-connections()``), and rsyslog 200 (``MaxSessions``).
A server that closes its side of a connection is taken to have closed the connection.
When a connection is lost after it has been open for at least a second, and not because a write to it stalled,
the shard opens a new one within 0.1 seconds, and its messages wait for it.
Otherwise, while the shard has no connection, it tries again after a random delay that grows to at most 10 seconds,
and its messages are not sent but written to the ScyllaDB log, as described in :ref:`Handling Audit Failures <auditing-failures>`.
A message that is not handed to the connection within 5 seconds, or that would take its shard over 4 MiB of waiting messages,
is written to the ScyllaDB log too, and so is one that comes while a write to the connection has taken longer than 5 seconds.
An audited request waits up to 5 seconds for its message to be handed to the connection, so a slow server delays audited requests.
A prepared statement or a batch waits before it runs, and any other request waits before it is answered.
A single message longer than 4 MiB is taken only while no other message of its shard waits.
A message that took longer than 5 seconds can still reach the server afterwards, and so can other messages of a batch that fails.
A connection that carries less than about 64 KiB of the waiting messages in 5 seconds is closed. The server can then get the part of
the batch that the connection took, which can end in the middle of a message.
A connection is also closed when the messages sent on it stay unacknowledged for 90 seconds, or stay unsent for 90 seconds
because the server has stopped reading and its receive buffer is full, or when it stays idle for a minute and then answers
none of three keepalive probes, as when a firewall on the way has dropped it.
Without TLS, the messages are separated by line breaks, which is the non-transparent framing of RFC 6587, and the server must expect that framing.
It must also accept long messages. A message holds the whole audited operation, escaped, together with a header
and the other fields, and a server that limits the length of messages cuts longer ones short or splits them.
rsyslog, for example, splits a message longer than its ``maxMessageSize``, 8 KiB by default, and by default takes the rest
as a message of its own. Since the rest comes from the audited operation, a client could shape it like a message from another
host. So set the limit above the longest message, which holds the escaped operation together with a header and the other fields,
or have the server discard the rest (``discardTruncatedMsg`` in rsyslog), which keeps only the first part of a long message.
Each message is in the format of RFC 5424, with the time in UTC to the microsecond, the host name of the node as its operating system
reports it, and no process ID, message ID or structured data:

.. code-block:: none

   <13>1 2026-03-18T09:53:52.204512Z ip-10-143-2-108 scylla-audit - - - node="10.143.2.108:0", category="DDL", cl="ONE", error="false", keyspace="nba", query="DROP TABLE nba.team_roster ;", client_ip="127.0.0.1:0", table="team_roster", username="anonymous"

In the field values, double quotes, backslashes, control characters such as line breaks, and bytes that are not valid UTF-8
are escaped, for example as ``\"``, ``\n`` or ``\xff``, so that each message is one line.

.. note::

   Unless TLS is enabled, the connection is neither encrypted nor authenticated. Messages that the node has handed to the connection
   are lost if the connection breaks before the server reads them, and they are not written to the ScyllaDB log either.

.. _auditing-rfc5424-tls:

Sending RFC 5424 Audit Messages over TLS
""""""""""""""""""""""""""""""""""""""""

To encrypt the connections and verify the server, set ``audit_rfc5424_encryption_options`` and restart the node:

.. code-block:: yaml

   audit_rfc5424_encryption_options:
     enabled: true
     truststore: /etc/scylla/syslog-ca.pem

The certificate of the server must be signed by a certificate in ``truststore``, a PEM file,
or by one that the operating system trusts if ``truststore`` is not set.
It must also name the host of ``audit_rfc5424_address``, and an IP address must be in a subject alternative name of the IP address type.
``priority_string`` sets the TLS versions and ciphers that the node allows, as a GnuTLS priority string.

For a server that requires a client certificate (mutual TLS), also set ``certificate`` and ``keyfile``
to the certificate that the node presents and its private key, both PEM files:

.. code-block:: yaml

   audit_rfc5424_encryption_options:
     enabled: true
     truststore: /etc/scylla/syslog-ca.pem
     certificate: /etc/scylla/audit.crt
     keyfile: /etc/scylla/audit.key

Over TLS, each message is preceded by its length and a space, which is the octet-counting framing of RFC 5425,
and the server must expect that framing.
The node reads the files when it starts, so a renewed certificate takes effect only after a restart.
A node does not start if it cannot read or load a file that the options name, if only one of ``certificate`` and ``keyfile`` is set,
or if ``priority_string`` is invalid.
Under TLS 1.3, a server that rejects the client certificate of the node, or that requires one the node does not present,
can do so after the node has handed messages to the connection. Those messages are lost, and they are not written to the ScyllaDB log.

.. _auditing-table-storage:

Storing Audit Messages in a Table
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Messages are stored in a ScyllaDB table named ``audit.audit_log``. 

For example:

.. code-block:: shell   
   
   CREATE TABLE IF NOT EXISTS audit.audit_log (
         date timestamp,
         node inet,
         event_time timeuuid,
         category text,
         consistency text,
         table_name text,
         keyspace_name text,
         operation text,
         source inet,
         username text,
         error boolean,
         PRIMARY KEY ((date, node), event_time));

.. note:: The schema of ``audit.audit_log`` has been migrated in the 2024.2 version from ``SimpleStrategy RF=1`` to ``NetworkTopologyStrategy RF=3``:

   * By default every DC will contain 3 audit replicas. If a new DC is added, in order for it to also contain audit replicas, audit's schema has to be manually altered.
   * CL for writes is still equal to ``1``, which implies that reading audit rows with CL=Quorum may fail, which is especially true for clusters with less than 3 nodes.

**Procedure**

#. Set the ``audit`` parameter in the ``scylla.yaml`` file to ``table``.

   For example:

   .. code-block:: shell

      # audit setting
      # 'audit' config option controls if and where to output audited events:
      audit: "table"
      #
      # List of statement categories that should be audited.
      audit_categories: "DCL,DDL,AUTH"
      # 
      # List of tables that should be audited.
      audit_tables: "mykespace.mytable"
      #
      # List of keyspaces that should be fully audited.
      # All tables in those keyspaces will be audited
      audit_keyspaces: "mykespace"

#. Restart the ScyllaDB node.

   .. include:: /rst_include/scylla-commands-restart-index.rst

   Table output example (CQL drop table):

   .. code-block:: shell

      SELECT * FROM audit.audit_log ;

   returns:

   .. code-block:: none

       date                    | node         | event_time                           | category | consistency | error | keyspace_name | operation                    | source          | table_name  | username |
      -------------------------+--------------+--------------------------------------+----------+-------------+-------+---------------+------------------------------+-----------------+-------------+----------+
      2018-03-18 00:00:00+0000 | 10.143.2.108 | 3429b1a5-2a94-11e8-8f4e-000000000001 |      DDL |         ONE | False |           nba | DROP TABLE nba.team_roster ; | 127.0.0.1       | team_roster | Scylla   | 
      (1 row)

.. _auditing-table-and-syslog-storage:

Storing Audit Messages in a Table and Syslog Simultaneously
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

**Procedure**

#. Follow both procedures from above, and set the ``audit`` parameter in the ``scylla.yaml`` file to both ``syslog`` and ``table``. You need to restart ScyllaDB only once.

   To have both syslog and table you need to specify both backends separated by a comma:

   .. code-block:: shell

      audit: "syslog,table"



.. _auditing-failures:

Handling Audit Failures
---------------------------

In some cases, auditing may not be possible, for example, when:

* A table is used as the audit’s backend, and the partitions where the audit rows are saved are unavailable because the nodes holding those partitions are down or unreachable due to network issues.
* Syslog is used as the audit’s backend, and the Syslog sink (a regular Unix socket) is unresponsive or unavailable.
* The ``rfc5424`` backend is used, and the syslog server is unreachable or does not take the messages within 5 seconds.

If the audit fails and audit messages are not stored in the configured audit’s backend, you can still review the audit log in the regular ScyllaDB logs.
With the ``rfc5424`` backend, this does not cover messages lost after the connection took them.

The following example shows audit information in the regular ScyllaDB logs in the case when the Syslog backend is broken (for example, because the socket was closed) and you tried to connect to a node with incorrect credentials:

   .. code-block:: shell

      ERROR 2024-01-15 14:09:41,516 [shard 0:sl:d] audit - Unexpected exception when writing login log with: node_ip <IP:port> client_ip <IP:port> username <username> error true exception audit::audit_exception (Starting syslog audit backend failed (sending a message to <socket_path> resulted in sendto: No such file or directory).)

Additional Resources
-----------------------------------

* :doc:`Authorization</operating-scylla/security/authorization>` 

* :doc:`Authentication</operating-scylla/security/authentication>` 




