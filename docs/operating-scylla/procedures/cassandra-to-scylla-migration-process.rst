
==============================================
Apache Cassandra to ScyllaDB Migration Process
==============================================

.. note:: The following instructions apply to migrating from Apache Cassandra and **not** from DataStax Enterprise. 
          The DataStax Enterprise SSTable format is incompatible with Apache Cassandra and ScyllaDB and may not migrate properly.

Migrating data from Apache Cassandra to an eventually consistent data store such as ScyllaDB for a high volume, low latency application and verifying its consistency is a multi-step process.

It involves the following high-level steps:


1. Creating the same schema from Apache Cassandra in ScyllaDB, though there can be some variation
2. Configuring your application/s to perform dual writes (still reading only from Apache Cassandra)
3. Taking a snapshot of all to-be-migrated data from Apache Cassandra
4. Loading the SSTable files to ScyllaDB using ``nodetool refresh --load-and-stream`` + Data validation
5. Verification period: dual writes and reads, ScyllaDB serves reads. Logging mismatches, until a minimal data mismatch threshold is reached
6. Apache Cassandra End Of Life: ScyllaDB only for reads and writes

.. note::

   steps 2 and 5 are required for Live migration only (meaning with ongoing traffic and no downtime).

.. note::

   ``nodetool refresh`` can load SSTables in the ``ka``, ``la``, ``mc``, ``md``, and ``me`` formats, written by
   Apache Cassandra 2.1, 2.2, 3.0.8 to 3.0.x, and 3.9 to 3.11. It cannot load the ``ma`` and ``mb`` formats
   (Apache Cassandra 3.0.0 to 3.0.7 and 3.1 to 3.8) or SSTables written by Apache Cassandra 4.0 or later.
   To migrate from those versions, use ScyllaDB Migrator (see the tip below). If your Apache Cassandra cluster was
   upgraded from a version that writes ``ma`` or ``mb``, run ``nodetool upgradesstables`` on it before taking the snapshot.

.. note::

   This procedure does not support tables that contain counter columns: ``nodetool refresh`` cannot load
   Apache Cassandra SSTables of counter tables. ScyllaDB Migrator does not support counter tables either.

.. tip::

   Loading SSTable files with ``nodetool refresh`` (step 4) is best for smaller migrations. For production migrations,
   use `ScyllaDB Migrator <https://migrator.docs.scylladb.com/>`_ instead. ScyllaDB Migrator is a Spark-based tool that
   reads the data from Apache Cassandra over CQL and writes it to ScyllaDB.
   See also :doc:`ScyllaDB Migration Tools </using-scylla/mig-tool-review>`.


.. image:: cassandra-to-scylla-1.png

**Dual Writes:** Application logic is updated to write to both DBs

.. image:: cassandra-to-scylla-2.png

**Forklifting:** Migrate historical data from Apache Cassandra SSTables to ScyllaDB

.. image:: cassandra-to-scylla-3.png

**Dual Reads:** Ongoing validation of data sync between the two DBs

.. image:: live_migration_timeline.PNG

**Live Migration:** Migrating from DB-OLD to DB-NEW timeline

.. _cassandra-to-scylla-procedure:

Procedure
---------

1. Create manually / Migrate your schema (keyspaces, tables, and user-defined type, if used) on/to your ScyllaDB cluster. When migrating from Apache Cassandra 3.x some schema updates are required (see `limitations and known issues section`_).

   - Export schema from Apache Cassandra: ``cqlsh [IP] "-e DESC SCHEMA" > orig_schema.cql``

   - Import schema to ScyllaDB: ``cqlsh [IP] --file 'adjusted_schema.cql'``

.. _`limitations and known issues section`: #notes-limitations-and-known-issues


.. note::

   Scylla and Apache Cassandra :doc:`encrypted backup files </operating-scylla/security/encryption-at-rest>` are **not** compatible.
   ScyllaDB cannot load SSTables from encrypted Apache Cassandra files.

   If you need to migrate/restore from encrypted files:

   * Upload them to the original database
   * Decrypted the table with ALTER TABLE
   * Update the SSTables files with :doc:`upgradesstable </operating-scylla/nodetool-commands/upgradesstables>`
   * Load the SSTables to ScyllaDB as described in this procedure
                                             
.. note::


   It is recommended to alter the schema of tables you plan to migrate as follows:

   * set compaction ``min_threshold`` to 2, allowing compactions to get rid of duplication faster. Loading SSTables may create a lot of temporary duplication on the disk.
   * Increase ``gc_grace_seconds`` (default ten days) to a higher value, ensuring you will not lose tombstones during the migration process. The recommended value is 315360000 (10 years).

   Make sure to change both parameters back to the original value once the migration is done (using ALTER TABLE).

.. note::

   ScyllaDB supports :doc:`Materialized View(MV) </features/materialized-views>` and :doc:`Secondary Index(SI) </features/secondary-indexes>`.

   When migrating data from Apache Cassandra with MV or SI, you can either:

   * Create the MV and SI as part of the schema so that each new insert will be indexed.
   * Load all the data first, and only then :ref:`create the secondary indexes <create-index-statement>` and :ref:`MVs <create-materialized-view-statement>`.

   In either case, only load the base table SSTables. Do **not** load the index and view data - let ScyllaDB index for you.


2. If you wish to perform the migration process without any downtime, please configure your application/s to perform dual writes to both data stores, Apache Cassandra and ScyllaDB (see below code snippet for dual writes). Before doing that, and as general guidance, make sure to use the client-generated timestamp (writetime). If you do not, the data on ScyllaDB and Apache Cassandra can be considered different, while it is the same.

   Note: your application/s should continue reading and writing from Apache Cassandra until the entire migration process is completed, data integrity validated, and dual writes and reads verification period performed to your satisfaction.

**Dual writes and client-generated timestamp Python code snippet**

.. code-block:: shell

 # put both writes (cluster 1 and cluster 2) into a list
     writes = []
     #insert 1st statement into db1 session, table 1
     writes.append(db1.execute_async(insert_statement_prepared[0], values))
     #insert 2nd statement into db2 session, table 2
     writes.append(db2.execute_async(insert_statement_prepared[1], values))
    
     # loop over futures and output success/fail
     results = []
     for i in range(0,len(writes)):
         try:
             row = writes[i].result()
             results.append(1)
         except Exception:
             results.append(0)
             #log exception if you like
             #logging.exception('Failed write: %s', ('Cluster 1' if (i==0) else 'Cluster 2'))
         
     results.append(values)
     log(results)
    
     #did we have failures?
     if (results[0]==0):
         #do something, like re-write to cluster 1
         log('Write to cluster 1 failed')
     if (results[1]==0):
         #do something, like re-write to cluster 2
         log('Write to cluster 2 failed')

 for x in range(0,RANDOM_WRITES):    
     #explicitly set a writetime in microseconds
     values = [ random.randrange(0,1000) , str(uuid.uuid4()) , int(time.time()*1000000) ]
    
     execute( values )


See the full code example `here <https://github.com/scylladb/scylla-code-samples/tree/master/dual_writes>`_

3. On each Apache Cassandra node, take a snapshot for every keyspace using the :doc:`nodetool snapshot </operating-scylla/nodetool-commands/snapshot>` command. This will flush all SSTables to disk and generate a ``snapshots`` folder with an epoch timestamp for each underlying table in that keyspace. 

   Folder path post snapshot: ``/var/lib/cassandra/data/keyspace/table-[uuid]/snapshots/[epoch_timestamp]/``

4. Copy the SSTable files of one Apache Cassandra node to a ScyllaDB node. Copy the snapshot files of each table directly to that table's ``upload`` directory on the ScyllaDB node, with a tool such as ``scp`` or ``rsync``, or from the Apache Cassandra data directory mounted on the ScyllaDB node over NFS. If the Apache Cassandra node has more than one data directory (``data_file_directories``), copy the snapshot files of the table from every data directory. Make sure the ``upload`` directory is empty before you copy, and that the copied files are owned by the ``scylla`` user and group. The ScyllaDB table directory name includes the ScyllaDB table ID, which can differ from the Apache Cassandra table ID; find it under ``/var/lib/scylla/data/[ks]/`` on the ScyllaDB node. For example, run the following on the ScyllaDB node for each data directory:

   .. code-block:: shell

      sudo rsync -av [cassandra_host]:[cassandra_data_dir]/[ks]/[table]-[cassandra_uuid]/snapshots/[epoch_timestamp]/ /var/lib/scylla/data/[ks]/[table]-[scylla_uuid]/upload/
      sudo chown -R scylla:scylla /var/lib/scylla/data/[ks]/[table]-[scylla_uuid]/upload/

   Load the SSTables of only one Apache Cassandra node into a given ScyllaDB node at a time. SSTables from different Apache Cassandra nodes are very likely to have the same file names, so they collide in the ``upload`` directory.

   Make sure the ScyllaDB node has enough disk space for both the copied SSTable files and the data migrated to ScyllaDB (take the keyspace RF into account).

5. On the ScyllaDB node, load the SSTables with :doc:`nodetool refresh </operating-scylla/nodetool-commands/refresh>` and the ``--load-and-stream`` option. ScyllaDB reads the SSTables and streams each partition to the nodes that own it:

   .. code-block:: shell

      nodetool refresh [ks] [table] --load-and-stream

   Run the command for every table whose SSTables you copied. When the command completes successfully for all of these tables, copy the SSTables of the next Apache Cassandra node and load them in the same way, until you have loaded the SSTables from all Apache Cassandra nodes.

   We recommend loading SSTables on several ScyllaDB nodes in parallel, each node with the SSTables of a different Apache Cassandra node. Start with one keyspace and its SSTable files from all Apache Cassandra nodes. After completion, continue to the next keyspace and so on.

   Load and stream runs in the streaming scheduling group, which isolates it from user workloads. To further limit the load on a live cluster, lower the ``stream_io_throughput_mb_per_sec`` configuration parameter, which you can update without a restart, considering your physical HW, live traffic load, and network utilization.

6. Once you completed loading the SSTable files from all keyspaces, you can use ``cqlsh`` or any other tool to validate the data migrated successfully. We strongly recommend configuring your application to perform both writes and reads to/from both data stores. Apache Cassandra (as is, up to this point) and ScyllaDB (now as primary) for a verification period. Keep track of the number of requests for which the data in both these data stores are mismatched.

7. **Apache Cassandra end of life:** once you are confident in your ScyllaDB cluster, you can flip the flag in your application/s, stop writes and reads against the Cassandra cluster, and make ScyllaDB your sole target/source.


Failure Handling
----------------

**What should I do if loading SSTables fails?**

Each loading job is per keyspace/table_name, that means in any case of failure, you need to copy the SSTables to the ``upload`` directory again and repeat the loading job. As you are loading the same data (partially loaded before the failure), compactions will take care of any duplication.

If the loading job fails with a ``Digest mismatch`` error, retrying with the same SSTables fails again. See :ref:`Digest mismatch <nodetool-refresh-digest-mismatch>` for how to diagnose and work around the problem before you retry.

**What should I do if an Apache Cassandra node fails?**

If the node failed before you copied its SSTables, you cannot load them. If you were using RF>1 then the data exists on other node/s. Hence you can continue with the sstable loading from all the other Cassandra nodes. Once completed, all your data should be on ScyllaDB.

**What should I do if a ScyllaDB node fails?**

If the node that failed was a node you were loading SSTables on, then ``nodetool refresh`` will also fail. Copy the SSTables of every table that you have not finished loading from that Apache Cassandra node to a different ScyllaDB node, and run the loading job for each of these tables there. Before you copy, wait until that node completes any load in progress and make sure the ``upload`` directories of the tables you copy to are empty.

**How to rollback and start from scratch?**

1. Stop the dual writes to ScyllaDB
2. Stop ScyllaDB service ``sudo systemctl stop scylla-server``
3. Use ``cqlsh`` to perform ``truncate`` on all data already loaded to ScyllaDB
4. Start the dual writes again to ScyllaDB
5. Take a new snapshot of all Cassandra nodes
6. Start loading SSTables again to ScyllaDB from the NEW snapshot folder


Notes, Limitations and Known Issues
-----------------------------------

In older ScyllaDB releases, the estimated partition count reported by ``nodetool tablestats`` could differ significantly from Apache Cassandra because the value is derived from estimation algorithms rather than exact counts. This discrepancy did not indicate data loss. (`issue-2545 <https://github.com/scylladb/scylla/issues/2545>`_)

More on :doc:`ScyllaDB and Apache Cassandra Compatibility </using-scylla/cassandra-compatibility/>`

Also see the `Migrating to ScyllaDB lesson <https://university.scylladb.com/courses/scylla-operations/lessons/migrating-to-scylla/>`_ on ScyllaDB University.

