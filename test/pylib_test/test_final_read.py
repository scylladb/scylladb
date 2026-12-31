#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Pins down the read of every key that ends a run.

The checker sees a lost write only through a later read that misses it, and
the random readers of a run leave many last writes without one.
``RegisterWorkload.read_every_key`` closes that hole by reading every key once
after the run.  It is worth its own tests because a mistake in it fails
nothing: a key it skips, or a failure it swallows, just leaves the hole open.

These tests need neither a cluster nor the checker.
"""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest
from cassandra import ReadTimeout

from test.cluster.strong_consistency.outcomes import FailureContext, Outcome, tolerate_unavailability
from test.cluster.strong_consistency.register_workload import RegisterWorkload, Stats, check_linearizable


READ_TIMEOUT = ReadTimeout("timed out", consistency=None, required_responses=1, received_responses=0)


class FakeStatement:
    def bind(self, values):
        return values


class FakeCql:
    """Answers ``SELECT c ... WHERE pk = ?`` from a dict; a missing key is no row."""

    def __init__(self, registers: dict[int, int | None], fail_on: int | None = None) -> None:
        self.registers = registers
        self.fail_on = fail_on
        self.reads: list[int] = []

    async def run_async(self, bound):
        [pk] = bound
        self.reads.append(pk)
        if pk == self.fail_on:
            raise READ_TIMEOUT
        if pk not in self.registers:
            return []
        return [SimpleNamespace(c=self.registers[pk])]


def _workload(num_keys: int = 4, **kwargs) -> RegisterWorkload:
    workload = RegisterWorkload(ks="unused", num_keys=num_keys, **kwargs)
    workload.read_stmt = FakeStatement()
    return workload


def _events(workload: RegisterWorkload) -> list[dict]:
    return [json.loads(line) for line in workload.history.to_jsonl().splitlines()]


async def test_every_key_is_read_once_and_recorded():
    workload = _workload()
    cql = FakeCql({0: 7, 2: None, 3: 9})   # key 1 has no row, key 2 a row with c = NULL

    await workload.read_every_key(cql)

    assert cql.reads == [0, 1, 2, 3]
    events = _events(workload)
    # The checker takes the operation from the call event.
    assert [(e["key"], e["op"]) for e in events if e["kind"] == "call"] == [
        (0, "read"), (1, "read"), (2, "read"), (3, "read")]
    returns = [e for e in events if e["kind"] == "return"]
    assert [(e["key"], e["value"], e["status"]) for e in returns] == [
        (0, 7, "ok"), (1, 0, "ok"), (2, 0, "ok"), (3, 9, "ok")]


async def test_the_final_reads_have_a_client_id_of_their_own():
    """Not a writer's, a reader's or the reset's: the reads must not look like
    a second operation in flight of a client that still has one open."""
    workload = _workload()

    await workload.read_every_key(FakeCql({}))

    others = set(range(workload.num_writers + workload.num_readers)) | {workload.reset_client_id}
    assert {e["client_id"] for e in _events(workload)} == {workload.final_read_client_id}
    assert workload.final_read_client_id not in others


async def test_a_failed_final_read_fails_the_test_and_stays_unpaired():
    workload = _workload()
    cql = FakeCql({}, fail_on=2)

    with pytest.raises(AssertionError, match=r"final read of pk=2 failed"):
        await workload.read_every_key(cql)

    events = _events(workload)
    assert [e["key"] for e in events if e["kind"] == "call"] == [0, 1, 2]
    assert [e["key"] for e in events if e["kind"] == "return"] == [0, 1]


async def test_a_failed_final_read_is_not_excused_by_the_policy():
    """A policy that excuses the error must not be asked: an excused final read
    leaves its key without one, which is the hole the read closes."""
    workload = _workload(exception_policy=tolerate_unavailability)
    ctx = FailureContext(workload=workload, op="read", client_id=0, key=2, t_call_ns=0, t_return_ns=0)
    assert workload.exception_policy(READ_TIMEOUT, ctx) is Outcome.FAIL, (
        "the policy no longer excuses a read timeout: pick another one")

    with pytest.raises(AssertionError, match=r"final read of pk=2 failed"):
        await workload.read_every_key(FakeCql({}, fail_on=2))


async def test_the_final_reads_are_not_counted_as_work_of_the_run():
    """One read per key would satisfy ``assert_progress(min_reads=num_keys)`` on its own."""
    workload = _workload()

    await workload.read_every_key(FakeCql({0: 7}))

    assert workload.stats() == Stats()
    assert workload.stats(client_id=workload.final_read_client_id) == Stats()


async def test_the_final_read_is_refused_while_a_disruption_runs():
    workload = _workload()

    async with workload.disruption_window("restart"):
        with pytest.raises(AssertionError, match=r"open windows: \['restart'\]"):
            await workload.read_every_key(FakeCql({}))

    assert workload.history.event_count == 0
    await workload.read_every_key(FakeCql({}))   # closed now: allowed


async def test_a_lost_last_write_is_caught_only_with_the_final_read():
    """The point of the final read, end to end through the checker.

    The last write of a key is acknowledged and nothing reads the key after
    it, as happens to many keys in a run.  If the write is then lost, the
    history alone is linearizable; the final read of the lost value, 0, is
    what makes it a violation.
    """
    def run_with_last_write():
        workload = _workload(num_keys=1)
        op_id, _ = workload.history.record_call(0, "write", 0, 5)
        workload.history.record_return(op_id, 0, "write", 0, 5, Outcome.OK)
        return workload

    without_final_read = run_with_last_write()
    await check_linearizable(without_final_read)

    lost = run_with_last_write()
    await lost.read_every_key(FakeCql({}))      # the write is gone: no row
    with pytest.raises(AssertionError, match="Linearizability violation"):
        await check_linearizable(lost)
