Parquet SSTables
================

An SSTable can store its data in a Parquet file instead of the native Data file.
The other components of the SSTable, such as the index and the bloom filter, stay the same.
Such SSTables have the version ``mu`` and the format ``big``, as native ``mu`` SSTables have.
The Parquet file is named ``mu-<generation>-big-Data.parquet``, in place of
``mu-<generation>-big-Data.db``. The other files keep their names.
A Parquet SSTable has no ``CompressionInfo.db`` and no ``CRC.db``, because the Parquet file holds
its own compression metadata and checksums.

Choosing the format
-------------------

The ``sstable_data_format`` :ref:`cluster configuration option <cluster-config>` chooses the
format of new SSTables of a table. Its values are ``native`` (the default) and ``parquet``.
It can be set for a table, a keyspace, or the whole cluster:

.. code-block:: cql

   ALTER TABLE ks.tbl WITH sstable_data_format = 'parquet';
   ALTER KEYSPACE ks WITH sstable_data_format = 'parquet';
   ALTER CLUSTER WITH sstable_data_format = 'parquet';

A table value overrides a keyspace value, which overrides a cluster value.
Setting the option to ``NULL`` removes the value at that scope.
A materialized view and a secondary index follow the value of their base table.

You can set the option only when every node in the cluster runs a version that supports Parquet
SSTables. Until then, no node writes them.

A Parquet SSTable always has the version ``mu``. The ``sstable_format`` option in
``scylla.yaml`` applies only to native SSTables.

Some tables ignore the option and always use the native format:

* The tables of the system keyspaces, such as ``system``, ``system_schema``, ``system_auth``,
  ``system_distributed``, and ``system_traces``.
* Tables with ``COMPACT STORAGE``. Such a table also refuses to load a Parquet SSTable.

When the option takes effect
----------------------------

A change of the option needs no restart.
It applies to the next SSTable that the table writes: in a memtable flush, a compaction, a
repair, or a streaming operation.
Existing SSTables keep their format until a compaction rewrites them.
When a node restarts, it reads the option before it loads its SSTables and replays its commit log,
so the SSTables that it writes then have the table's format too.
At that point, the node knows the option as it was when the node stopped. A change made while the
node was down reaches the node only after the commit log replay.
A table can hold SSTables of both formats at once, and reads work in either case.
Each SSTable is read according to its own format, also when it arrives through streaming,
restore, or ``nodetool refresh`` in a table that does not use Parquet.

Converting a table
------------------

To convert the existing SSTables of a table, set the option and then run
:doc:`nodetool upgradesstables </operating-scylla/nodetool-commands/upgradesstables>` on every node:

.. code-block:: console

   nodetool upgradesstables ks tbl

``upgradesstables`` rewrites every SSTable whose format differs from the table's choice.
To convert a table back to the native format, set the option to ``native``, or to ``NULL`` if no
broader scope chooses Parquet, and run ``upgradesstables`` again.

Versions of ScyllaDB without Parquet SSTables cannot read them. So a node that has Parquet
SSTables cannot be downgraded to such a version. A backup or snapshot that has them cannot be
restored, or loaded with ``nodetool refresh``, into a cluster of such a version. Before a downgrade,
or before a backup for such a cluster, convert every table back to the native format as described
above, on every node.

Limitations
-----------

A page holds whole rows, so the data of one column in one row must fit in one page. A page holds
at most 2016 MiB. A row with more data than that in one column cannot be written to a Parquet
SSTable. Only a non-frozen collection or user-defined type can grow that large, for example
through many small writes.

* A compaction, a repair, or a streaming operation that writes the row fails. Its input stays.
  To store such rows, set ``sstable_data_format`` of the table to ``native``. The change applies
  to the next SSTable that the node writes, so it needs no restart.
* A memtable flush of the row fails, and the node stops. This needs more than 2016 MiB of new
  data in one column of one row before the table's memtable is flushed. A memtable is flushed
  before the memtables of a shard use half of its memory, so common workloads cannot reach this.
  After a restart, the commit log replay flushes the row again, with the option as the node knew
  it when it stopped. So the node stops again, even if the option was changed while it was down.

Reading the Data file with other tools
--------------------------------------

The Data file of a Parquet SSTable is a standard Parquet file. Its rows are not the rows of the
table. Each row of the file holds one piece of a partition, in the order of the SSTable: a static
row, a clustering row, or one end of a range deletion. A reader of the file must take the
following into account:

* The partition key is set only on the first row of each partition, and is null on the other rows
  of the partition. Carry the key over from the row where it is set.
* The column ``_scylla_kind`` tells what a row holds:

  * ``0``: a partition with nothing else in this SSTable. The row holds only the partition key,
    and maybe a partition deletion.
  * ``1``: the static row of the partition.
  * ``2`` and ``3``: a clustering row. Only these rows correspond to rows of the table.
  * ``4`` to ``7``: the start or the end of a range deletion. The row holds a prefix of the
    clustering key and no values.

* A null value can mean that the column has no value in this SSTable, or that the row holds a
  deletion of the value. The deletion time is in the column ``_scylla_deletion_time_<column>``.
* A value can be expired. Its TTL and expiry time are in other ``_scylla`` columns, and can come
  from the defaults of its row.
* A column that has no data in a file is absent from that file's Parquet schema. So the Data files
  of one table can have different schemas.
* The file holds only the writes that are in this SSTable. The data of one row of the table can be
  in several SSTables, and a deletion in one SSTable can delete data in another one. Only a read
  that merges all SSTables of the table, as ScyllaDB does, gives the current rows of the table.

The ``_scylla`` columns hold the timestamps, TTLs, and deletions of the data. The ScyllaDB source
tree describes all of them in ``docs/dev/sstable-parquet-format.md``.

Apache Spark 4.3 needs extra settings to read some of the files:

* A ``uuid`` or ``timeuuid`` column has the Parquet ``UUID`` annotation, and Spark cannot infer
  the schema of a file that has one. Such a read fails with
  ``Illegal Parquet type: FIXED_LEN_BYTE_ARRAY (UUID)``. This includes ``uuid`` and ``timeuuid``
  elements, keys, and fields of non-frozen collections and user-defined types. Give the read a
  schema, with ``binary`` in place of each such UUID type:

  .. code-block:: python

     spark.read.schema("pk int, u binary").parquet(path)

* Spark reads a ``time`` column only when ``spark.sql.timeType.enabled`` is ``true``.

Compression
-----------

A Parquet file compresses each page on its own. The table's ``compression`` option chooses the
algorithm:

.. list-table::
   :widths: 50 50
   :header-rows: 1

   * - ``sstable_compression``
     - Parquet page compression
   * - None (``compression = {}``)
     - None
   * - ``LZ4Compressor``, ``LZ4WithDictsCompressor``
     - LZ4
   * - ``SnappyCompressor``
     - Snappy
   * - ``DeflateCompressor``
     - Gzip
   * - ``ZstdCompressor``, ``ZstdWithDictsCompressor``
     - Zstd, at the table's ``compression_level``

The default compression of a user table is ``LZ4WithDictsCompressor``, which gives LZ4 pages.
To get Zstd pages, choose ``ZstdCompressor`` or ``ZstdWithDictsCompressor``:

.. code-block:: cql

   ALTER TABLE ks.tbl WITH compression = {'sstable_compression': 'ZstdCompressor'};

Parquet SSTables use no trained compression dictionaries.
The ``chunk_length_in_kb`` sub-option has no effect on them, because pages replace the compressed
chunks of the native format.

Row groups and pages
--------------------

A Parquet file splits the rows into *row groups*, and the values of each column in a row group
into *pages*. A *page set* is the group of pages of all columns that cover the same rows. These
:ref:`cluster configuration options <cql-cluster-config-options>` set the sizes for new SSTables
of a table:

* ``parquet_row_group_size_in_kb`` (default ``1024``): the largest row group. The writer keeps a
  whole row group in memory. The ``parquet_writer_memory_fraction`` option (default ``0.05``)
  limits the memory that all writers of a shard share, so a row group can be smaller. It is set
  for a node, a rack, a datacenter, or the cluster, not for a table.
* ``parquet_page_set_size_in_kb`` (default ``128``): the size of a page set. A read of a single
  row reads at most about one page set of each column.
* ``parquet_min_page_size_in_kb`` (default ``8``): the smallest page of a column.
* ``parquet_dictionary_page_size_limit_in_kb`` (default ``4``): the largest dictionary of a
  column in a row group. ``0`` disables dictionary encoding.

They resolve like ``sstable_data_format``: a table value overrides a keyspace value, which
overrides a cluster value. A change applies to SSTables written after it.

Compaction, repair, streaming, view building, and scrub read a small row group whole, through one
input stream in file order. They read larger row groups page by page, and other reads always
read pages. The ``parquet_max_streamed_row_group_size_in_kb`` option (default ``2048``) sets the
largest row group that they read whole. It counts the size of the row group in the Data file:
its pages, its dictionary pages, and its OffsetIndexes. It resolves like the options above, and
a change applies to reads that start after it.

* A read of whole row groups holds two or three of them at a time. A table with larger row groups
  can raise the option to keep such reads streamed, at the cost of more memory for each SSTable
  that a compaction reads.
* ``0`` makes these reads read every row group page by page. They then hold less memory, about one
  row group or less, and make more read requests. This can help a node that runs short of memory
  in compactions with many input SSTables. A change does not affect the SSTables that a running
  compaction already reads.

Integrity
---------

Each page of a Parquet file carries a checksum, and every read verifies it.
The checksum of the file's footer is stored in ``Scylla.db``, and the footer is verified when the
SSTable is opened.
A mismatch stops the load, as a digest mismatch of a component does.
The ``ignore_component_digest_mismatch`` option, and the ``--ignore-component-digest-mismatch`` flag
of ``scylla sstable upgrade``, turn it into a warning.
A Parquet SSTable has no ``CRC.db`` and no ``CompressionInfo.db``.

These operations check a Parquet SSTable:

* ``nodetool scrub --mode=VALIDATE`` checks the checksum of every page, the footer, and the digest of
  the whole file. It reads the data and checks the order of partitions and rows, and it checks the
  index against the data.
* ``scylla sstable validate-checksums`` checks the checksum of every page and the digest. It loads
  the SStable first, so a footer that fails its checksum stops it with an error.
* ``nodetool scrub`` in the other modes reads the data, as for native SSTables. A damaged page
  stops the read at the first row of that page.

Monitoring
----------

The ``scylla_sstables_parquet_*`` metrics describe the work on Parquet SSTables, per shard:

* Reads: ``read_requests``, ``read_bytes``, ``data_pages_read``, ``dictionary_pages_read``,
  ``offset_index_reads`` (the reads of the page locations of a row group), and
  ``streamed_row_groups`` (the row groups that compaction, repair, streaming, view building,
  and scrub read whole, in file order).
* The cache of page locations and dictionaries: ``offset_index_cache_hits``,
  ``offset_index_cache_misses``, ``dictionary_cache_hits``, ``dictionary_cache_misses``, and
  ``metadata_cache_bytes``.
* The memory of the footer summaries of the open SSTables: ``footer_summary_bytes``.
* Writes: ``data_pages_written``, ``dictionary_pages_written``, ``dictionary_fallbacks``,
  ``row_groups_written``, and ``late_chunks_written``.

The ``scylla_sstables_manager_parquet_*`` metrics describe the shared memory budget of the writers
of user tables. System tables never use Parquet, so their manager has none.

The REST API that lists the SStables of a table (``/storage_service/sstable_info``), and
``nodetool sstableinfo``, report the version of a Parquet SStable as ``mu``, and mark it with the
property ``data_format``, whose value is ``parquet``. They report the compression of a Parquet
SStable under ``compression_parameters``: the table compression algorithm that gives its page
compression codec, and the codec itself under ``parquet_codec``.
