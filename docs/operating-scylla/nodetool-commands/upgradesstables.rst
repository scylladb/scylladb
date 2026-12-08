Nodetool upgradesstables
========================

**upgradesstables** - Upgrades each table that is not running the latest ScyllaDB version by rewriting the SSTables. 

Note that this is *not* required when enabling mc format or upgrading to a newer ScyllaDB version. In these cases, ScyllaDB writes a new SSTable, either in MemTable flush or compaction, while keeping the old tables in the old format. 

You can specify to run this action on a specific table or keyspace or on all SSTables. Use this command when changing compression options, or encrypting/decrypting a table for encryption at rest and you want to rewrite SSTable to the new format, instead of waiting for compaction to do it for you at a later time.

Without the ``-a`` flag, the command rewrites only SSTables in an older SSTable format version than the format the node currently writes. SSTables already in the current format are skipped, even if they use old compression or encryption settings. When to use ``-a``:

* To convert SSTables to a newer SSTable format version, ``-a`` is not required.
* To apply changed compression options, or to encrypt or decrypt existing SSTables, use ``-a``. Otherwise, SSTables already in the current format are not rewritten.

Syntax:
``nodetool <options> upgradesstables [upgrade target]``

Where: 

``<options>`` are the :ref:`Nodetool Generic Options <nodetool-generic-options>`

``[upgrade target]`` indicates what you are upgrading and can be any of the following:

* ``--include-all-sstables | -a`` - Upgrades all SSTables by force, including those already in the new SSTable format. Required to apply compression or encryption changes to existing SSTables.
* ``--jobs <jobs> | -j <jobs>`` - Accepted for compatibility, ignored.
* ``keyspace-name`` - Updates all SSTables for all tables in the indicated keyspace
* ``table-name`` - Updates all SSTables for the indicated table or tables, with each table separated by a space. To specify a table, you must include the ``keyspace-name`` and the ``table-name`` separated by a space. 
* ``--`` Separator which can be used to separate an option from an argument. For example, if you are using the ``-a`` flag, use the separator between the flag and the ``keyspace-name``

Example
--------

There are two keyspaces - KeyspaceA and KeyspaceB. KeyspaceA has three tables, tableA (old format), tableB (old format), and tableE (new format).  KeyspaceB has two tables, tableC (old format) and tableD (new format). 

To upgrade tableA and tableB you can either run:

``nodetool upgradesstables KeyspaceA`` or ``nodetool upgradesstables KeyspaceA tableA tableB`` 

Running the nodetool upgradesstabes against the keyspace does not upgrade tableE because it is already in the new format. 

To upgrade tableA or tableB only:

``nodetool upgradesstables KeyspaceA tableA``   

``nodetool upgradesstables KeyspaceA tableB`` 

To upgrade all three tables (A, B, and E) you add the `-a` flag which forces an upgrade to tableE:

``nodetool upgradesstables -a -- KeyspaceA``

To upgrade all old format tables in both keyspaces:

``nodetool upgradesstables KeyspaceA`` and ``nodetool upgradesstables KeyspaceB``

To upgrade all tables (old and new format) in both keyspaces:

``nodetool upgradesstables -a -- KeyspaceA`` and ``nodetool upgradesstables -a -- KeyspaceB``

Additional References
---------------------

.. include:: nodetool-index.rst
:doc:`Encryption at Rest </operating-scylla/security/encryption-at-rest>`





