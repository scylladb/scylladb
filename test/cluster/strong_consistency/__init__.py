#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Tests for strongly-consistent (SC) tables, and what they are built from.

New tests of SC tables go here, not into the root of test/cluster.  A test
of another subsystem that only runs under SC as one of its parametrized
modes (see ``FeatureConfigurations``) stays with that subsystem.

  * ``test_*`` modules — the tests, one file per topic;
  * ``randomized/`` — tests that run a workload under random disruptions
    (schema changes, faults) and check its history with Porcupine;
  * ``util`` — helpers shared by the tests;
  * ``config`` — cluster and keyspace setup;
  * ``register_workload`` — the register workload (writers, readers, history, Porcupine);
  * ``outcomes`` — how a failed operation is reported to the checker.
"""
