#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Pins down when a disruption's errors are excused.

What an error says about an operation does not depend on when it happened;
whether it is expected does, and ``only_during`` is what decides it, by the
windows a test opened.  Getting the edge wrong one way fails a test on a
request that was in flight when a node died; the other way it accepts an error
the cluster raised while it was whole -- the bug such a test is looking for.

These tests need neither a cluster nor the checker.
"""

from __future__ import annotations

import json

import pytest
from cassandra import WriteFailure, WriteTimeout
from cassandra.connection import ConnectionShutdown
from cassandra.protocol import InvalidRequest, InvalidRequestException, ServerError

from test.cluster.strong_consistency import register_workload as workload_module
from test.cluster.strong_consistency.outcomes import (
    FailureContext,
    Outcome,
    check_dropped_writes_stay_dropped,
    first_match,
    is_table_absence_error,
    only_during,
    tolerate_reboot,
    tolerate_resets,
    tolerate_unavailability,
)
from test.cluster.strong_consistency.register_workload import RESET, DisruptionWindow, RegisterWorkload


class Clock:
    def __init__(self) -> None:
        self.now = 0

    def __call__(self) -> int:
        return self.now


@pytest.fixture
def clock(monkeypatch) -> Clock:
    clock = Clock()
    monkeypatch.setattr(workload_module.time, "monotonic_ns", clock)
    return clock


def _workload() -> RegisterWorkload:
    return RegisterWorkload(ks="unused")


def _ctx(workload: RegisterWorkload, t_call_ns: int, t_return_ns: int, op: str = "write") -> FailureContext:
    return FailureContext(workload=workload, op=op, client_id=0, key=0,
                          t_call_ns=t_call_ns, t_return_ns=t_return_ns)


async def _window(workload: RegisterWorkload, clock: Clock, name: str, start: int, end: int) -> DisruptionWindow:
    clock.now = start
    async with workload.disruption_window(name) as window:
        clock.now = end
    return window


EXC = ConnectionShutdown("connection died")


async def test_a_window_excuses_what_overlaps_it(clock):
    workload = _workload()
    await _window(workload, clock, "restart", 10, 20)
    policy = only_during("restart", tolerate_reboot)

    assert policy(EXC, _ctx(workload, 5, 10)) is Outcome.UNKNOWN    # returned as it opened
    assert policy(EXC, _ctx(workload, 12, 18)) is Outcome.UNKNOWN   # inside
    assert policy(EXC, _ctx(workload, 19, 40)) is Outcome.UNKNOWN   # sent in it, failed after it closed
    assert policy(EXC, _ctx(workload, 1, 9)) is None                # before
    assert policy(EXC, _ctx(workload, 21, 30)) is None              # after


async def test_an_open_window_covers_everything_that_returns_after_it_opened(clock):
    workload = _workload()
    policy = only_during("restart", tolerate_reboot)

    clock.now = 10
    async with workload.disruption_window("restart") as window:
        assert window.end_ns is None
        assert policy(EXC, _ctx(workload, 1, 9)) is None
        assert policy(EXC, _ctx(workload, 5, 1000)) is Outcome.UNKNOWN
        clock.now = 20
    assert window.span_ns == (10, 20)


async def test_windows_nest_and_each_closes_its_own(clock):
    """A kill inside another disruption: the inner window must not end the
    outer one, and a window of another name excuses nothing for this one."""
    workload = _workload()
    policy = only_during("restart", tolerate_reboot)

    clock.now = 10
    async with workload.disruption_window("down") as outer:
        clock.now = 20
        async with workload.disruption_window("restart") as inner:
            clock.now = 30
        clock.now = 40
    clock.now = 50

    assert outer.span_ns == (10, 40)
    assert inner.span_ns == (20, 30)
    assert policy(EXC, _ctx(workload, 25, 26)) is Outcome.UNKNOWN
    assert policy(EXC, _ctx(workload, 35, 36)) is None      # only the "down" window
    assert workload.overlaps_window("down", 35, 36)


async def test_a_window_closes_when_its_body_raises(clock):
    workload = _workload()
    clock.now = 10
    with pytest.raises(RuntimeError):
        async with workload.disruption_window("restart"):
            clock.now = 20
            raise RuntimeError("the disruptor failed")
    assert [w.span_ns for w in workload.windows("restart")] == [(10, 20)]


def test_the_span_of_an_open_window_is_refused():
    """An open window has no end yet: counting it would silently mean "up to
    now", which is not what a test asking about the whole outage wants."""
    with pytest.raises(AssertionError, match="still open"):
        DisruptionWindow("restart", 10).span_ns


async def test_a_reset_is_a_window_too(clock):
    workload = RegisterWorkload(ks="unused", num_keys=2)
    clock.now = 10
    async with workload.reset_window():
        clock.now = 20

    assert [w.span_ns for w in workload.windows(RESET)] == [(10, 20)]
    assert workload.overlaps_reset(15, 16) and not workload.overlaps_reset(21, 22)


async def test_a_reset_under_another_name_excuses_no_absent_table(clock):
    """A TRUNCATE resets every register and leaves the table in place.  It
    gets the write(0) per key of any reset, in a window of its own name, so
    tolerate_resets does not excuse "the table is not there" in it."""
    workload = RegisterWorkload(ks="unused", num_keys=2)
    clock.now = 10
    async with workload.reset_window("truncate") as reset:
        clock.now = 20

    assert [w.span_ns for w in workload.windows("truncate")] == [(10, 20)]
    assert not workload.windows(RESET) and not workload.overlaps_reset(15, 16)
    events = [json.loads(line) for line in workload.history.to_jsonl().splitlines()]
    assert [(e["kind"], e["op"], e["key"], e["value"], e["time_ns"]) for e in events] == [
        ("call", "write", 0, 0, 10), ("return", "write", 0, 0, 20),
        ("call", "write", 1, 0, 10), ("return", "write", 1, 0, 20)]
    assert {e["client_id"] for e in events} == {workload.reset_client_id}
    assert str(reset) == "#0-#1"
    assert tolerate_resets(_invalid_request("unconfigured table t"), _ctx(workload, 12, 18)) is None


async def test_a_reset_that_raised_emits_nothing(clock):
    """Whether it happened is unknown -- a TRUNCATE that timed out on the
    client may still take effect later -- so no write(0) may claim that it
    did, inside this window."""
    workload = RegisterWorkload(ks="unused", num_keys=2)
    clock.now = 10
    with pytest.raises(RuntimeError):
        async with workload.reset_window("truncate"):
            clock.now = 20
            raise RuntimeError("Timeout during TRUNCATE TABLE")

    assert [w.span_ns for w in workload.windows("truncate")] == [(10, 20)]
    assert workload.history.event_count == 0


async def test_the_default_policy_excuses_nothing_even_in_a_reset(clock):
    """A reset does not excuse its own errors by itself: a test that runs one
    says so with tolerate_resets, as for any other disruption."""
    workload = _workload()
    clock.now = 10
    async with workload.reset_window():
        clock.now = 20
    op_id, _ = workload.history.record_call(0, "write", 0, 1, time_ns=12)

    with pytest.raises(AssertionError, match=r"overlapped windows: \['reset'\]"):
        workload.record_failure(_invalid_request("unconfigured table t"), op_id=op_id,
                                client_id=0, op="write", key=0, value=1, t_call_ns=12)


def _invalid_request(message: str) -> InvalidRequest:
    return InvalidRequestException(InvalidRequestException.error_code, message, {}).to_exception()


def test_a_stale_table_id_is_an_invalid_request():
    """A prepared statement still tagged with a dropped table's id gets INVALID
    (SCYLLADB-4655), so its old SERVER_ERROR form is no longer excused."""
    assert is_table_absence_error(_invalid_request("unconfigured table t"))
    assert not is_table_absence_error(_invalid_request("something else"))
    assert not is_table_absence_error(
        ServerError(ServerError.error_code, "Can't find a column family with UUID 1234", {}))


def test_a_forwarded_reprepare_of_a_dropped_table_is_an_invalid_request():
    """A forwarded request whose target must prepare the statement again gets
    the target's own INVALID (SCYLLADB-5549), so its old SERVER_ERROR form is
    no longer excused."""
    for target_error, message in (("invalid_request_exception", "unconfigured table main"),
                                  ("keyspace_not_defined_exception", "Keyspace ks does not exist")):
        assert is_table_absence_error(_invalid_request(message))
        assert not is_table_absence_error(ServerError(
            ServerError.error_code, f"exceptions::{target_error} ({message})", {}))


async def test_a_stale_table_id_is_excused_only_in_a_reset(clock):
    workload = _workload()
    clock.now = 10
    async with workload.reset_window():
        clock.now = 20
    exc = _invalid_request("unconfigured table t")

    assert tolerate_resets(exc, _ctx(workload, 12, 18)) is Outcome.FAIL
    assert tolerate_resets(exc, _ctx(workload, 30, 40)) is None


async def test_a_write_cut_off_by_a_drop_is_unknown_only_in_a_reset(clock):
    """A write handed to raft before its table was dropped gets WRITE_FAILURE
    (SCYLLADB-6492): it may have been applied before the drop. Another
    WRITE_FAILURE is not excused by a reset."""
    workload = _workload()
    clock.now = 10
    async with workload.reset_window():
        clock.now = 20
    exc = WriteFailure("Write to ks.t may or may not have been applied: "
                       "the table was dropped after the write was submitted to Raft.")

    assert tolerate_resets(exc, _ctx(workload, 12, 18)) is Outcome.UNKNOWN
    assert tolerate_resets(exc, _ctx(workload, 30, 40)) is None
    assert tolerate_resets(WriteFailure("Write to ks.t failed."), _ctx(workload, 12, 18)) is None


CUT_OFF = WriteFailure("Write to ks.t may or may not have been applied: "
                       "the table was dropped after the write was submitted to Raft.")


class Run:
    """A history built by hand: resets, writes that failed, reads that returned.

    Everything is given its own times, so a scenario reads as a timeline.
    """

    def __init__(self, clock: Clock) -> None:
        self.clock = clock
        self.workload = RegisterWorkload(ks="unused", exception_policy=first_match(
            tolerate_resets, tolerate_unavailability))

    async def reset(self, start: int, end: int) -> None:
        self.clock.now = start
        async with self.workload.reset_window():
            self.clock.now = end

    def failed_write(self, exc: BaseException, t_call: int, t_return: int, value: int, key: int = 0) -> None:
        op_id, _ = self.workload.history.record_call(0, "write", key, value, time_ns=t_call)
        self.clock.now = t_return
        self.workload.record_failure(exc, op_id=op_id, client_id=0, op="write",
                                     key=key, value=value, t_call_ns=t_call)

    def read(self, t_call: int, t_return: int, value: int, key: int = 0) -> None:
        op_id, _ = self.workload.history.record_call(1, "read", key, time_ns=t_call)
        self.workload.history.record_return(op_id, 1, "read", key, value, Outcome.OK, t_return)


async def test_a_write_cut_off_by_a_drop_must_not_come_back(clock):
    """The property the checker loses once such a write is unknown: its value
    read from the table created after the drop."""
    run = Run(clock)
    await run.reset(10, 20)
    run.failed_write(CUT_OFF, t_call=5, t_return=15, value=7)
    run.read(25, 26, value=7)

    with pytest.raises(AssertionError, match=r"write #\d+ of 7 to pk=0 was cut off by a DROP .* yet read #\d+ returned it"):
        check_dropped_writes_stay_dropped(run.workload)


async def test_a_cut_off_write_may_be_read_until_the_reset_ends(clock):
    """It may have been applied before the drop, and a read called before the
    reset ended may have run before the drop too."""
    run = Run(clock)
    await run.reset(10, 20)
    run.failed_write(CUT_OFF, t_call=5, t_return=15, value=7)
    run.read(12, 13, value=7)
    run.read(18, 30, value=7)      # called inside, returned after
    run.read(25, 26, value=8)      # another value
    run.read(25, 26, value=7, key=1)  # another key

    assert check_dropped_writes_stay_dropped(run.workload) == 1


async def test_a_write_cut_off_by_the_reset_it_was_called_in(clock):
    """Its error came back before the reset ended, so the table it was handed
    to is the one this reset dropped, not the one it created."""
    run = Run(clock)
    await run.reset(10, 20)
    run.failed_write(CUT_OFF, t_call=12, t_return=18, value=7)
    run.read(13, 14, value=7)
    assert check_dropped_writes_stay_dropped(run.workload) == 1

    run.read(25, 26, value=7)
    with pytest.raises(AssertionError, match="cut off by a DROP"):
        check_dropped_writes_stay_dropped(run.workload)


async def test_a_write_called_before_a_reset_may_be_cut_off_by_a_later_one(clock):
    """When it was called does not say which table it was handed to: the
    driver sends a write that got UNPREPARED again after preparing the
    statement anew, so it may be applied to the table the first reset created
    and be read from it, until the reset that cut it off ends."""
    run = Run(clock)
    await run.reset(10, 20)
    await run.reset(40, 50)
    run.failed_write(CUT_OFF, t_call=5, t_return=45, value=7)
    run.read(30, 31, value=7)
    assert check_dropped_writes_stay_dropped(run.workload) == 1

    run.read(55, 56, value=7)
    with pytest.raises(AssertionError, match="cut off by a DROP"):
        check_dropped_writes_stay_dropped(run.workload)


async def test_a_write_called_inside_a_reset_and_cut_off_by_the_next_one(clock):
    """It reached the table the reset created, and it is the next reset that
    cut it off: until that one ends it may be read."""
    run = Run(clock)
    await run.reset(10, 20)
    await run.reset(40, 50)
    run.failed_write(CUT_OFF, t_call=15, t_return=45, value=7)
    run.read(30, 31, value=7)
    assert check_dropped_writes_stay_dropped(run.workload) == 1

    run.read(55, 56, value=7)
    with pytest.raises(AssertionError, match="cut off by a DROP"):
        check_dropped_writes_stay_dropped(run.workload)


async def test_only_writes_cut_off_by_a_drop_are_checked(clock):
    """Another unknown write may legitimately be read at any time after it was
    called."""
    run = Run(clock)
    await run.reset(10, 20)
    run.failed_write(WriteTimeout("timed out", write_type=0), t_call=5, t_return=15, value=7)
    run.read(25, 26, value=7)

    assert len(run.workload.indeterminate) == 1
    assert check_dropped_writes_stay_dropped(run.workload) == 0
