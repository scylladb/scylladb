.. _sstable-ms-index:

SSTable ms Index: Trie-Based Format
=====================================

The ``ms`` format introduces a trie-based partition index, replacing the previous
Cassandra 3.0 index format used by ``me`` and ``md``.

Benefits
---------

Compared to the previous format, the trie-based index provides:

* **Reduced memory footprint** - less in-memory index data per SSTable.
* **Faster partition lookups** - more efficient index traversal.
* **Smaller on-disk index files** - shared key prefixes reduce redundant storage.

Configuring ms Format
----------------------

.. note::

   The ``ms`` format has been superseded by ``mt``, which has the same trie-based index,
   and the ``sstable_format`` parameter no longer accepts ``ms``. Set it to ``mt``
   instead. A node whose ``scylla.yaml`` still sets ``sstable_format: ms`` reports an
   error for the parameter when it starts and uses the default, ``mt``, which is also
   what earlier versions wrote for ``ms`` once the cluster supported ``mt``.

New Clusters (2026.2 and Later)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Starting with ScyllaDB 2026.2, ``mt`` is the default value for ``sstable_format`` in the
default ``scylla.yaml``. Clusters created with ScyllaDB 2026.2 use the ``mt`` format unless
the configuration is changed.

Upgraded Clusters
~~~~~~~~~~~~~~~~~~

Clusters upgraded from an earlier version continue to use the format specified in their
``scylla.yaml``. To switch to the trie-based index, add the following to ``scylla.yaml``:

.. code-block:: yaml

   sstable_format: mt

After the node configuration is updated, newly created SSTables will use the ``mt`` format.

Existing SSTables are not automatically converted. They will be rewritten in ``mt`` format
during the next compaction. Conversion can be triggered using ``nodetool upgradesstables -a``
after updating the node configuration.

Related Topics
--------------

* :doc:`SSTable 3.0 Format in ScyllaDB <sstable-format>` - overview of 3.x format variants