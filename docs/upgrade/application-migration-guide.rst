===========================
Application Migration Guide
===========================

This guide lists the changes in ScyllaDB that may require changes to
applications, such as CQL statements that are accepted, rejected, or
interpreted differently than in earlier versions.

There is one section for each version that introduced such changes. When
upgrading, follow the steps in every section after the version you are
upgrading from, up to and including the version you are upgrading to. For
example, when upgrading from 2026.4 to 2027.2, follow the steps for 2027.1
and then for 2027.2.

This guide complements the :doc:`upgrade guides <upgrade-guides/index>`, which
describe the procedure for upgrading the cluster itself.

.. _migration-2027.1:

Upgrading to 2027.1
===================

``tuple(...)`` is the tuple constructor
---------------------------------------

An unquoted ``tuple``, in any letter case, followed by ``(`` is now the
:ref:`tuple constructor <tuples>`: ``tuple(x)`` is a one-element tuple.

A :ref:`user-defined function <udfs>` named ``tuple`` is no longer called by an
unquoted, unqualified ``tuple(x)``. Change such calls to quote the function
name, ``"tuple"(x)``, or to qualify it with its keyspace, ``ks.tuple(x)``. The
same applies to statements that name the function, such as ``CREATE FUNCTION``
and ``DROP FUNCTION``.
