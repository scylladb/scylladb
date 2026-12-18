Nodetool upgradesstables
========================

**upgradesstables** - Rewrites SSTables which are outdated: SSTables written in an older SSTable format version than the format the node currently writes, written with a different schema version than the table's current one, or lacking some of the SSTable features the node currently writes.

Note that this is *not* required when upgrading to a newer ScyllaDB version or SSTable format, or when changing table options. In these cases, ScyllaDB writes new SSTables, either in MemTable flush or compaction, while keeping the old SSTables as they are.

You can specify to run this action on a specific table or keyspace or on all SSTables. Use this command when changing compression options, the bloom filter false-positive chance, or encrypting/decrypting a table for encryption at rest and you want to rewrite SSTables with the new settings, instead of waiting for compaction to do it for you at a later time.

By default, the command rewrites SSTables which are outdated in either respect:

* SSTables in an older SSTable format version than the format the node currently writes. Use ``--sstable-version`` to rewrite only these.
* SSTables written with a different schema version than the table's current one. Use ``--schema-version`` to rewrite only these.
* SSTables lacking some of the SSTable features the node currently writes. Use ``--sstable-feature`` to rewrite only these. SSTable features are set for bug fixes which change how SSTables are written, so these SSTables were written by an older ScyllaDB version, and are affected by the fixed bugs.

The flags can be combined, to rewrite SSTables which are outdated in any of the selected respects.

Every schema change of the table (``ALTER TABLE``, or altering a user-defined type the table uses) creates a new schema version, including changes which don't affect the content of SSTables, such as changing the table's comment. After any such change, all existing SSTables of the table are considered outdated by the schema version, and are rewritten. SSTables written by ScyllaDB versions older than 2025.4 don't record their schema version, these are always rewritten as well.

Only changes to the table's schema create a new schema version. Changes made elsewhere, such as node configuration (for example, the default compression or encryption settings), new SSTable compression dictionaries, or encryption key rotation, don't make SSTables outdated. To apply these to existing SSTables, use ``-a``, which rewrites all SSTables, regardless of whether they are outdated.

Syntax:
``nodetool <options> upgradesstables [upgrade target]``

Where: 

``<options>`` are the :ref:`Nodetool Generic Options <nodetool-generic-options>`

``[upgrade target]`` indicates what you are upgrading and can be any of the following:

* ``--sstable-version`` - Rewrites only SSTables in an older SSTable format version than the format the node currently writes.
* ``--schema-version`` - Rewrites only SSTables written with a different schema version than the table's current one, or SSTables which don't record their schema version.
* ``--sstable-feature`` - Rewrites only SSTables lacking some of the SSTable features the node currently writes.
* ``--include-all-sstables | -a`` - Rewrites all SSTables by force, including those which are not outdated. Cannot be combined with ``--sstable-version``, ``--schema-version`` or ``--sstable-feature``.
* ``--jobs <jobs> | -j <jobs>`` - Accepted for compatibility, ignored.
* ``keyspace-name`` - Updates all SSTables for all tables in the indicated keyspace
* ``table-name`` - Updates all SSTables for the indicated table or tables, with each table separated by a space. To specify a table, you must include the ``keyspace-name`` and the ``table-name`` separated by a space. 
* ``--`` Separator which can be used to separate an option from an argument. For example, if you are using the ``-a`` flag, use the separator between the flag and the ``keyspace-name``

Example
--------

There are two keyspaces - KeyspaceA and KeyspaceB. KeyspaceA has three tables, tableA (old format), tableB (old format), and tableE (new format).  KeyspaceB has two tables, tableC (old format) and tableD (new format). None of the tables had their schema changed since their SSTables were written.

To upgrade tableA and tableB you can either run:

``nodetool upgradesstables KeyspaceA`` or ``nodetool upgradesstables KeyspaceA tableA tableB`` 

Running the nodetool upgradesstables against the keyspace does not upgrade tableE because it is already in the new format and its schema did not change.

To upgrade tableA or tableB only:

``nodetool upgradesstables KeyspaceA tableA``   

``nodetool upgradesstables KeyspaceA tableB`` 

To upgrade all three tables (A, B, and E) you add the `-a` flag which forces an upgrade to tableE:

``nodetool upgradesstables -a -- KeyspaceA``

To upgrade all old format tables in both keyspaces:

``nodetool upgradesstables KeyspaceA`` and ``nodetool upgradesstables KeyspaceB``

To upgrade all tables (old and new format) in both keyspaces:

``nodetool upgradesstables -a -- KeyspaceA`` and ``nodetool upgradesstables -a -- KeyspaceB``

Now the compression options of tableD are changed with ``ALTER TABLE``. To rewrite its SSTables with the new compression options, run:

``nodetool upgradesstables KeyspaceB tableD`` or ``nodetool upgradesstables --schema-version KeyspaceB tableD``

To upgrade only the old format SSTables of KeyspaceB, without rewriting the SSTables of tableD which are only outdated in their schema version:

``nodetool upgradesstables --sstable-version KeyspaceB``

Additional References
---------------------

.. include:: nodetool-index.rst
:doc:`Encryption at Rest </operating-scylla/security/encryption-at-rest>`





