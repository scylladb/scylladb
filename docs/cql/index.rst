CQL Reference
===============

.. toctree::
   :maxdepth: 2
   :hidden:

   cqlsh
   ddl
   dml
   types
   mv
   secondary-indexes
   time-to-live
   tombstone-gc
   consistency
   consistency-calculator
   compaction
   functions
   wasm
   json
   describe-schema
   cluster-config
   service-levels
   guardrails
   cql-extensions.md
   definitions
   appendices

cqlsh - The CQL Shell
-----------------------
``cqlsh`` is a command line shell for interacting with ScyllaDB through CQL.

* :doc:`CQLSh: the CQL shell </cql/cqlsh>`


CQL - Apache Cassandra Query Language
----------------------------------------

The Apache Cassandra Query Language (CQL) is the primary language for communicating with the ScyllaDB database. 
It allows you to create keyspaces and tables, insert and query tables, and more.

  * :doc:`Data Definition </cql/ddl>`
  * :doc:`Data Manipulation </cql/dml>`
  * :doc:`Data Types </cql/types>`
  * :doc:`Materialized Views </cql/mv>`
  * :doc:`Global Secondary Indexes </cql/secondary-indexes>`
  * :doc:`Expiring Data with Time to Live (TTL) </cql/time-to-live>`
  * :doc:`Tombstone Garbage Collection (GC) </cql/tombstone-gc>`
  * :doc:`Consistency Levels </cql/consistency>`
  * :doc:`Consistency Levels Calculator </cql/consistency-calculator>`
  * :doc:`Compaction </cql/compaction>`
  * :doc:`Functions </cql/functions>`
  * :doc:`Wasm Support for User-Defined Functions </cql/wasm>`
  * :doc:`JSON Support </cql/json>`
  * :doc:`DESCRIBE SCHEMA </cql/describe-schema>`
  * :doc:`Configuring a Cluster with CQL </cql/cluster-config>`
  * :doc:`Service Levels </cql/service-levels>`
  * :doc:`CQL Guardrails </cql/guardrails>`
  * :doc:`Definitions </cql/definitions>`
  * :doc:`Reserved CQL Keywords and Types (Appendices) </cql/appendices>`

ScyllaDB CQL Extensions - CQL Extensions Provided by ScyllaDB
--------------------------------------------------------------

ScyllaDB provides additional features that extend the Apache CQL.

* :doc:`ScyllaDB CQL Extensions </cql/cql-extensions>`
