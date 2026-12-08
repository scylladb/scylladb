:term:`Sorted Strings Table (SSTable)<SSTable>` is the persistent file format used by ScyllaDB and Apache Cassandra. SSTable is saved as a persistent, ordered, immutable set of files on disk.
Immutable means SSTables are never modified; they are created by a MemTable flush and are deleted by a compaction.
The location of ScyllaDB SSTables is specified in scylla.yaml ``data_file_directories`` parameter (default location: ``/var/lib/scylla/data``).

SSTable 3.x is more efficient and requires less disk space than the SSTable 2.x.

For more information on each of the SSTable formats, see below:

* :doc:`SSTable 2.x </architecture/sstable/sstable2/index>`
* :doc:`SSTable 3.x </architecture/sstable/sstable3/index>`

SSTable Version Support
------------------------

.. list-table::
   :widths: 50 50
   :header-rows: 1

   * - SSTable Version
     - ScyllaDB Version
   * - 3.x ('mu')
     - 2026.4 and above
   * - 3.x ('mt')
     - 2026.2 and above
   * - 3.x ('ms')
     - 2025.4 and above
   * - 3.x (``me``)
     - 2022.2 and above
   * - 3.x (``md``)
     - 2021.1

* The supported formats are ``me``, ``mt`` and ``mu``.
* The ``md`` format and the ``ms`` format, which has been superseded by ``mt``,
  are no longer written. Existing SSTables in these formats remain readable.
* The ``sstable_format`` parameter accepts only ``me``, ``mt`` and ``mu``. A node
  whose ``scylla.yaml`` still sets it to ``ms`` or ``md`` reports an error for
  the parameter when it starts, and uses the default, ``mt``. Earlier versions
  wrote ``mt`` files for ``ms`` and ``me`` files for ``md``.
* The ``mt`` format is not superseded by ``mu``. If the ``sstable_format``
  parameter is set to ``mt``, ``mt`` files will be written.
* If the ``sstable_format`` parameter is set to ``mu``, but the cluster does not
  support ``mu`` yet (for example, during a rolling upgrade), ``mt`` files will
  be written if the cluster supports ``mt``, and ``me`` files otherwise.
* The ``sstable_format`` parameter in ``scylla.yaml`` sets the format for a node.
  The :doc:`cluster config </cql/cluster-config>` option of the same name sets
  ``me``, ``mt`` or ``mu`` for the whole cluster, for a keyspace or for a table,
  and takes precedence over ``scylla.yaml``.
* Note: The ``sstable_format`` parameter specifies the SSTable format used for
  **writes**. The legacy SSTable formats (``ka``, ``la``, ``mc``) remain
  supported for reads, which is essential for restoring clusters from existing
  backups.

The ms Format: Trie-Based SSTable Index
-----------------------------------------

The ``ms`` format introduces a *trie-based* SSTable index.

For a detailed description of the trie index format, see :doc:`SSTable ms Index </architecture/sstable/sstable3/sstable-ms-index>`.
