Parquet SSTables
================

An SSTable can store its data in a Parquet file instead of the native Data file.
The other components of the SSTable, such as the index and the bloom filter, stay the same.
Such SSTables have the format ``pq`` and the version ``aa``, so their files are named
``aa-<generation>-pq-<component>``.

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
A node in maintenance mode does not read the option before that, and writes those SSTables in the
native format.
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

Limitations
-----------

A page holds whole rows, so the data of one column in one row must fit in one page. A page holds
at most 2016 MiB. A row with more data than that in one column, for example a collection that
grew through many small writes, cannot be written to a Parquet SSTable:

* A compaction that includes the row fails. Its input SSTables stay.
* A memtable flush of the row fails, and the node stops. After a restart, the commit log replay
  flushes the row again.

To store such rows, set ``sstable_data_format`` of the table to ``native``. A stopped node reads
the option when it restarts, before it replays its commit log.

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

* ``parquet_row_group_size_in_kb`` (default ``8192``): the largest row group. The writer keeps a
  whole row group in memory. The ``parquet_writer_memory_fraction`` parameter of
  ``scylla.yaml`` (default ``0.05``) limits the memory that all writers of a shard share, so a
  row group can be smaller.
* ``parquet_page_set_size_in_kb`` (default ``128``): the size of a page set. A read of a single
  row reads at most about one page set of each column.
* ``parquet_min_page_size_in_kb`` (default ``8``): the smallest page of a column.
* ``parquet_dictionary_page_size_limit_in_kb`` (default ``4``): the largest dictionary of a
  column in a row group. ``0`` disables dictionary encoding.

They resolve like ``sstable_data_format``: a table value overrides a keyspace value, which
overrides a cluster value. A change applies to SSTables written after it.

Integrity
---------

Each page of a Parquet file carries a checksum, and every read verifies it.
The checksum of the file's footer is stored in ``Scylla.db``, and the footer is verified when the
SSTable is opened.
A Parquet SSTable has no ``CRC.db`` and no ``CompressionInfo.db``.

These operations check a Parquet SSTable:

* ``nodetool scrub --mode=VALIDATE`` checks the checksum of every page, the footer, and the digest of
  the whole file. It reads the data and checks the order of partitions and rows, and it checks the
  index against the data.
* ``scylla sstable validate-checksums`` checks the checksum of every page, the footer, and the
  digest.
* ``nodetool scrub`` in the other modes reads the data, as for native SSTables. A damaged page
  stops the read at the first row of that page.

Monitoring
----------

The ``scylla_sstables_parquet_*`` metrics describe the work on Parquet SSTables, per shard:

* Reads: ``read_requests``, ``read_bytes``, ``data_pages_read``, ``dictionary_pages_read``, and
  ``offset_index_reads`` (the reads of the page locations of a row group).
* The cache of page locations and dictionaries: ``offset_index_cache_hits``,
  ``offset_index_cache_misses``, ``dictionary_cache_hits``, ``dictionary_cache_misses``, and
  ``metadata_cache_bytes``.
* The memory of the footer summaries of the open SSTables: ``footer_summary_bytes``.
* Writes: ``data_pages_written``, ``dictionary_pages_written``, ``dictionary_fallbacks``,
  ``row_groups_written``, and ``late_chunks_written``.

The ``scylla_sstables_manager_parquet_*`` metrics describe the shared memory budget of the writers.

The REST API that lists the SStables of a table (``/storage_service/sstable_info``) reports the
compression of a Parquet SStable under ``compression_parameters``: the table compression algorithm
that gives its page compression codec, and the codec itself under ``parquet_codec``.
