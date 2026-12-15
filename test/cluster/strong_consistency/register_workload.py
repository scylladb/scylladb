#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Shared harness for linearizability stress tests over a fixed set of keys.

"Register" is Porcupine's register model: the workload treats each partition
key of one table as an independent register holding an integer, and checks
all of them:

  * writers issue ``UPDATE <table> SET c = ? WHERE pk = ?`` with a globally
    unique, monotonically increasing value;
  * readers issue ``SELECT c FROM <table> WHERE pk = ?``;
  * an empty result or ``c IS NULL`` is read as the register's initial value 0,
    which is correct both for a never-written key and for a key whose table was
    just recreated.

Every call/return pair is recorded into a :class:`HistoryRecorder` and the whole
history is handed to the Porcupine checker (see ``test.cluster.tools.porcupine``)
in a single pass at the end of the test.

A test supplies its own *disruptor* — a coroutine that misbehaves in some
interesting way while the workload runs (random schema changes, ALTER TYPE,
node kills, tablet migrations, leader stepdowns, ...) — and an
:data:`~test.cluster.strong_consistency.outcomes.ExceptionPolicy` saying
which failures that disruption may legitimately cause.  Without one the
workload excuses nothing: what a disruption may cause is the test's claim, not
the harness's.

The harness knows only about the register model, and so about the one kind of
disruption that changes the model: a *reset*, i.e. an operation that returns
every register to 0 (DROP+CREATE of the table or of the whole keyspace,
TRUNCATE).  Use
:meth:`RegisterWorkload.reset_window` around such an operation; it emits a
synthetic ``write(0)`` per key spanning the whole window, so Porcupine accepts
the reset happening at any instant inside it.  Which errors a reset may cause
is up to the test, as for any other disruption:
:func:`~test.cluster.strong_consistency.outcomes.tolerate_resets` knows the
ones of a DROP+CREATE.  A reset that leaves the table in place, a TRUNCATE,
takes a window name of its own (``reset_window("truncate")``), so that the
errors of an absent table are not excused in it.

Every other disruption leaves the model alone: a node that restarts must come
back with every register it had, so the harness has nothing to put into the
history for it.  It still has to know *when* the cluster was broken, because
that is what decides which errors are excused.  The test says so with
:meth:`RegisterWorkload.disruption_window`, the same kind of window a reset
opens, minus the synthetic writes::

    async with workload.disruption_window("restart") as restart:
        await manager.server_stop_gracefully(victim.server_id)
        await manager.server_start(victim.server_id)
        # The window closes once the driver, not just the node, is back.
        await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

    exception_policy=first_match(
        tolerate_resets, only_during("restart", tolerate_reboot))

    workload.stats(within_ns=restart.span_ns)

:func:`~test.cluster.strong_consistency.outcomes.only_during` hands an error to
the policy it wraps only if the operation overlapped a window of that name, so
the same error on a whole cluster still fails the test.

Typical usage::

    workload = RegisterWorkload(ks=ks, num_keys=100,
                                exception_policy=tolerate_resets)
    await workload.create_table(cql)

    errors = await run_workload(
        workload, cql, duration_s=60,
        disruptors=[("schema-changer", lambda: schema_changer_task(state, cql))],
    )
    assert not errors, f"Task(s) failed: {errors}"
    workload.assert_progress(min_writes=100, min_reads=100)
    await check_linearizable(workload, output_dir=tmp_path / "porcupine")

The table is left empty: a key that was never written reads as the register's
default value 0, which is exactly the path a reader takes after a reset, so
pre-initializing the rows would only hide that path from the first half of the
run.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import random
import sys
import time
from dataclasses import dataclass, field, fields
from pathlib import Path
from typing import AsyncIterator, Awaitable, Callable, Optional, Sequence

from cassandra.policies import FallthroughRetryPolicy
from cassandra.query import PreparedStatement

from test.cluster.tools.porcupine import run_porcupine_checker
from test.cluster.strong_consistency.outcomes import (
    RESET,
    ExceptionPolicy,
    FailureContext,
    Outcome,
    strict,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Stats:
    """What the clients of one run did, counted from the recorded history.

    Derived rather than accumulated on purpose.  A counter incremented next to
    every ``record_*`` call is a second description of the run, and the two can
    disagree — with the assertions reading the counters and the checker reading
    the history, a test could then require "100 successful writes" of a history
    that contains none.  Here every number is a statement about the bytes the
    checker was given.

    The mapping back from the history is exact, not a guess:

      * a write's status is ``ok`` or ``fail`` as recorded;
      * ``read_empty`` is an ``ok`` read of value 0, and only an empty result
        or ``c IS NULL`` can produce one: written values come from
        :meth:`RegisterWorkload.next_write_value`, which starts at 1;
      * indeterminate operations are the calls with no return event.
    """

    write_ok: int = 0
    write_fail: int = 0
    write_indeterminate: int = 0
    read_ok: int = 0
    read_empty: int = 0
    read_fail: int = 0
    read_indeterminate: int = 0

    @property
    def reads(self) -> int:
        """Reads that returned a value, whether a written one or the default."""
        return self.read_ok + self.read_empty

    @property
    def pending(self) -> int:
        """Operations left without a return; the checker reports the same
        number on stderr as 'N unpaired call events treated as indeterminate'."""
        return self.write_indeterminate + self.read_indeterminate

    def __str__(self) -> str:
        """The halves that saw no operation are left out, so that a writer's
        line does not carry four zeroed read counters."""
        parts = []
        if self.write_ok or self.write_fail or self.write_indeterminate:
            parts.append(
                f"writes ok={self.write_ok} fail={self.write_fail} "
                f"indeterminate={self.write_indeterminate}")
        if self.read_ok or self.read_empty or self.read_fail or self.read_indeterminate:
            parts.append(
                f"reads ok={self.read_ok} empty={self.read_empty} "
                f"fail={self.read_fail} indeterminate={self.read_indeterminate}")
        return " | ".join(parts) or "no operations"


class HistoryRecorder:
    """Records call/return events for the Porcupine linearizability checker.

    Produces JSON-lines output consumable by the Go ``porcupine_checker``.
    Safe to use from coroutines in a single-threaded asyncio loop.

    An operation with a call and no return is *indeterminate*: the checker
    appends a synthetic return after every other event, leaving it open to the
    end of the history.  Nothing here has to be told about that — not recording
    a return is how it is expressed; see
    :meth:`RegisterWorkload.record_failure` for why.

    .. note:: ``list[dict]`` is not the most efficient representation;
       if history sizes grow significantly, consider ``msgspec.Struct``
       with ``msgspec.json.encode`` for lower overhead.
    """

    def __init__(self) -> None:
        self._events: list[dict] = []
        self._next_id = 0

    def record_call(self, client_id: int, op: str, key: int,
                    value: int = 0, time_ns: Optional[int] = None) -> tuple[int, int]:
        """Returns (op_id, absolute_time_ns)."""
        op_id = self._next_id
        self._next_id += 1
        t = time.monotonic_ns() if time_ns is None else time_ns
        self._events.append({
            "id": op_id,
            "client_id": client_id,
            "kind": "call",
            "op": op,
            "key": key,
            "value": value,
            "time_ns": t,
        })
        return op_id, t

    def record_return(self, op_id: int, client_id: int, op: str,
                      key: int, value: int, status: str,
                      time_ns: Optional[int] = None) -> None:
        """Record the return event of an operation.

        ``time_ns`` lets a caller that already took the timestamp — because it
        needed it to classify a failure — record the real return time rather
        than the time classification finished.
        """
        self._events.append({
            "id": op_id,
            "client_id": client_id,
            "kind": "return",
            "op": op,
            "key": key,
            "value": value,
            "time_ns": time.monotonic_ns() if time_ns is None else time_ns,
            "status": status,
        })

    def record_reset(self, client_id: int, keys: range,
                     t_call_ns: int, t_return_ns: int) -> tuple[int, int]:
        """Emit synthetic write(0) call/return pairs for every key.

        Models a DROP+RECREATE or a TRUNCATE as resetting all registers to
        their initial value (0).  Each key gets its own operation with a
        unique op_id but shares the same call/return timestamps so that
        Porcupine sees the reset window identically for every key.

        Returns the (first, last) op_id of the emitted operations, so that the
        caller can point at them from its log line.
        """
        first_op_id = self._next_id
        for key in keys:
            op_id, _ = self.record_call(client_id, "write", key, 0, t_call_ns)
            self.record_return(op_id, client_id, "write", key, 0, Outcome.OK,
                               t_return_ns)

        return first_op_id, self._next_id - 1

    def ok_reads(self, key: int, value: int) -> list[tuple[int, int]]:
        """``(op_id, t_call_ns)`` of every ``ok`` read of ``key`` that returned
        ``value``, in the order they returned."""
        calls = {e["id"]: e for e in self._events if e["kind"] == "call"}
        return [(e["id"], calls[e["id"]]["time_ns"]) for e in self._events
                if e["kind"] == "return" and e["op"] == "read" and e["key"] == key
                and e["value"] == value and e["status"] == Outcome.OK]

    def to_jsonl(self) -> str:
        """Serialize all recorded events to a JSON-lines string."""
        return "".join(
            json.dumps(event, separators=(",", ":")) + "\n"
            for event in self._events
        )

    @property
    def event_count(self) -> int:
        return len(self._events)

    @property
    def op_count(self) -> int:
        return self._next_id

    def stats(self, *, reset_client_id: int,
              final_read_client_id: Optional[int] = None,
              client_id: Optional[int] = None,
              within_ns: Optional[tuple[int, int]] = None) -> "Stats":
        """Count what the clients did, from the events recorded so far.

        Derived rather than accumulated: see :class:`Stats` for why, and for
        what each number means.  The counting lives here because the events do;
        handing them out to be counted elsewhere would make ``list[dict]`` part
        of this class's interface, and it is not meant to stay one.

        ``reset_client_id`` is excluded: its ``write(0)`` operations are the
        model's bookkeeping for a DROP+CREATE -- this class emits them itself,
        in :meth:`record_reset` -- not work a client did.  Counting them would
        let a single reset of a 100-key table satisfy
        ``assert_progress(min_writes=100)`` while no write ever succeeded.

        ``final_read_client_id`` is excluded for the same reason: the reads of
        :meth:`RegisterWorkload.read_every_key` check what the run left behind,
        they are not part of the run, and one read per key would satisfy
        ``assert_progress(min_reads=100)`` on its own.

        ``client_id`` narrows the count to one client, for its own log line.

        ``within_ns=(start, end)`` narrows it to the operations that happened
        inside that stretch of ``time.monotonic_ns()``: called at or after
        ``start`` and returned at or before ``end``.  One that never returned
        is counted if it was called inside -- it has no end to compare.  An
        operation straddling an edge is left out on purpose: a write sent
        before an outage and acknowledged just after it began was committed
        before it, and must not count as "acknowledged during the outage".
        """
        counts = {f.name: 0 for f in fields(Stats)}

        def is_counted(call: dict, ret: Optional[dict]) -> bool:
            if call["client_id"] in (reset_client_id, final_read_client_id):
                return False
            if client_id is not None and call["client_id"] != client_id:
                return False
            if within_ns is None:
                return True
            start, end = within_ns
            t_end = call["time_ns"] if ret is None else ret["time_ns"]
            return call["time_ns"] >= start and t_end <= end

        returns = {e["id"]: e for e in self._events if e["kind"] == "return"}
        for call in self._events:
            if call["kind"] != "call":
                continue
            ret = returns.get(call["id"])
            if not is_counted(call, ret):
                continue
            if ret is None:
                counts["write_indeterminate" if call["op"] == "write"
                       else "read_indeterminate"] += 1
            elif call["op"] == "write":
                counts["write_ok" if ret["status"] == Outcome.OK
                       else "write_fail"] += 1
            elif ret["status"] != Outcome.OK:
                counts["read_fail"] += 1
            else:
                counts["read_empty" if ret["value"] == 0 else "read_ok"] += 1

        return Stats(**counts)


def intervals_overlap(a_start: int, a_end: int, b_start: int, b_end: int) -> bool:
    return a_start <= b_end and b_start <= a_end


@dataclass
class ResetWindow:
    """Handle for one reset, yielded by :meth:`RegisterWorkload.reset_window`.

    The op ids are only filled in once the window closes, so they mean nothing
    until the ``async with`` block is left.  They let a test point its log line
    at the synthetic operations the reset added to ``history.jsonl`` — the file
    the checker dumps into its artifacts directory next to the visualization.
    """

    first_op_id: int = -1
    last_op_id: int = -1

    def __str__(self) -> str:
        return f"#{self.first_op_id}-#{self.last_op_id}"


@dataclass
class DisruptionWindow:
    """One stretch of ``time.monotonic_ns()`` during which the cluster was broken.

    Yielded by :meth:`RegisterWorkload.disruption_window`.  ``end_ns`` is None
    while the window is open, and an open window reaches to +inf: an operation
    that returned after it opened overlaps it, whenever it ends.
    """

    name: str
    start_ns: int
    end_ns: Optional[int] = None

    @property
    def span_ns(self) -> tuple[int, int]:
        """``(start, end)``, as :meth:`RegisterWorkload.stats` takes it."""
        assert self.end_ns is not None, f"window {self.name!r} is still open"
        return self.start_ns, self.end_ns

    def overlaps(self, t_call_ns: int, t_return_ns: int) -> bool:
        """True if [t_call_ns, t_return_ns] intersects the window."""
        if self.end_ns is None:
            return t_return_ns >= self.start_ns
        return intervals_overlap(t_call_ns, t_return_ns, self.start_ns, self.end_ns)


@dataclass(frozen=True)
class IndeterminateOp:
    """An operation the policy called ``unknown``, with the error that made it so.

    The history keeps such an operation as a call without a return, which is
    all the checker needs.  A check that knows more about some error than
    "it may or may not have happened" needs the error too, and the value.
    """

    ctx: FailureContext
    op_id: int
    value: int
    exc: BaseException


#: The table every :class:`RegisterWorkload` runs against; ``c`` is the register.
TABLE_SCHEMA = "(pk int PRIMARY KEY, c int)"


@dataclass
class RegisterWorkload:
    """State shared by the writer/reader tasks of one linearizability test.

    One workload drives ``num_keys`` registers, all in one table.
    """

    ks: str
    table_name: str = "main"
    # Tells this workload apart from the others when a test runs more than one
    # at a time -- a strongly consistent table beside an eventually consistent
    # one, or several SC keyspaces.  It is part of every RNG stream name, so
    # two workloads in one run do not replay the same choices.  Defaults to the
    # table name.  Whatever it is set to must be stable across runs, which
    # rules out the keyspace: new_test_keyspace() gives it a fresh unique name
    # every time, and the seed would then reproduce nothing.
    name: str = ""
    num_keys: int = 100
    num_writers: int = 4
    num_readers: int = 4
    # Pause between two consecutive DML operations of a single client.
    dml_pause_s: tuple[float, float] = (0.005, 0.02)
    # Decides how a failed operation is recorded; see the outcomes module.
    # The default excuses nothing: a test that disrupts the cluster names the
    # failures its disruption may cause.
    exception_policy: ExceptionPolicy = strict

    # Master seed for every RNG in the run: each task derives its own stream
    # from it via rng_for(), so adding or removing a task leaves the others
    # producing what they produced before.  A fresh one per run by default; it
    # is logged when the workload starts and quoted in the assertion messages,
    # and passing it back in replays the same choices.  Only the *choices* are
    # reproducible — the interleaving of the concurrent clients and of the
    # disruptor is not, so a replay reproduces a timing bug only by luck.
    seed: int = field(default_factory=lambda: random.randrange(sys.maxsize))

    history: HistoryRecorder = field(default_factory=HistoryRecorder)
    stop_event: asyncio.Event = field(default_factory=asyncio.Event)

    write_stmt: Optional[PreparedStatement] = field(default=None, repr=False)
    read_stmt: Optional[PreparedStatement] = field(default=None, repr=False)

    # stats() of the whole run, counted once when run_workload() finishes.
    totals: Optional[Stats] = field(default=None, init=False)
    # Every operation recorded as indeterminate, in the order it failed.
    indeterminate: list[IndeterminateOp] = field(default_factory=list, init=False)

    _next_value: int = field(default=1, init=False)
    # Every window opened so far by name, resets included, open ones too.
    _windows: dict[str, list[DisruptionWindow]] = field(
        default_factory=dict, init=False)

    @property
    def fqtn(self) -> str:
        return f"{self.ks}.{self.table_name}"

    @property
    def reset_client_id(self) -> int:
        """Client id used for the synthetic write(0) operations of a reset.

        Distinct from every writer and reader id, so that within one key the
        reset never looks like a second concurrent operation of a client that
        already has one in flight.
        """
        return self.num_writers + self.num_readers + 1

    @property
    def final_read_client_id(self) -> int:
        """Client id used by :meth:`read_every_key`, distinct from all the others."""
        return self.reset_client_id + 1

    def rng_for(self, stream: str) -> random.Random:
        """A generator for one task, derived from the run's master seed."""
        return random.Random(f"{self.seed}/{self.name or self.table_name}/{stream}")

    def next_write_value(self) -> int:
        """Globally unique value; makes every write distinguishable in the history.

        Starts at 1, so that 0 in the history means "nothing was written here":
        the register's default, an empty read, or a reset.
        """
        v = self._next_value
        self._next_value += 1
        return v

    def windows(self, name: str) -> list[DisruptionWindow]:
        """The windows of that name opened so far, in the order they opened."""
        return self._windows.get(name, [])

    def overlaps_window(self, name: str, t_call_ns: int, t_return_ns: int) -> bool:
        """True if [t_call_ns, t_return_ns] intersects any window of that name."""
        return any(w.overlaps(t_call_ns, t_return_ns) for w in self.windows(name))

    def overlaps_reset(self, t_call_ns: int, t_return_ns: int) -> bool:
        """True if [t_call_ns, t_return_ns] intersects any reset window."""
        return self.overlaps_window(RESET, t_call_ns, t_return_ns)

    def overlapped_windows(self, t_call_ns: int, t_return_ns: int) -> list[str]:
        """Names of the windows [t_call_ns, t_return_ns] intersects, each once."""
        return [name for name, windows in self._windows.items()
                if any(w.overlaps(t_call_ns, t_return_ns) for w in windows)]

    @contextlib.asynccontextmanager
    async def disruption_window(self, name: str) -> AsyncIterator[DisruptionWindow]:
        """Mark the cluster broken for as long as the body runs.

        Put the whole disruption inside, recovery included: the window is what
        :func:`~test.cluster.strong_consistency.outcomes.only_during` excuses
        errors by, and an error raised after it closed is not excused.  Open it
        before the first step that can break anything, for the same reason.

        Records nothing into the history -- the model is untouched -- and
        closes the window whether or not the body raised.  Windows may nest and
        overlap, of the same name or of different ones: two nodes restarted at
        once are two windows.
        """
        window = DisruptionWindow(name, time.monotonic_ns())
        self._windows.setdefault(name, []).append(window)
        try:
            yield window
        finally:
            window.end_ns = time.monotonic_ns()

    async def create_table(self, cql) -> None:
        """Create the table and prepare the statements against it."""
        await cql.run_async(f"CREATE TABLE {self.fqtn} {TABLE_SCHEMA}")
        self.prepare(cql)

    def prepare(self, cql) -> None:
        """(Re-)prepare the read/write statements.

        Must be called again after the table is recreated: the driver tags
        prepared statements with the table's UUID, which changes on recreate.

        Every statement gets FallthroughRetryPolicy, with no way to opt out:
        the history is only right if each recorded operation is one attempt.
        The driver's default policy re-sends a read that timed out while
        forwarded at the CL=ONE the error reports, which on an SC table is a
        non-linearizable read, and re-sends every SERVER_ERROR and dropped
        connection to the next host -- so an attempt that was applied can end
        in an error that says it was not.
        """
        self.write_stmt = cql.prepare(f"UPDATE {self.fqtn} SET c = ? WHERE pk = ?")
        self.read_stmt = cql.prepare(f"SELECT c FROM {self.fqtn} WHERE pk = ?")
        for stmt in (self.write_stmt, self.read_stmt):
            stmt.retry_policy = FallthroughRetryPolicy()
        logger.debug("Prepared read/write statements for %s", self.fqtn)

    @contextlib.asynccontextmanager
    async def reset_window(self, name: str = RESET) -> AsyncIterator[ResetWindow]:
        """Wrap an operation that resets every register to 0.

        Opens the window *before* any DDL is issued, so that DML errors caused
        by the table being absent can be recognised from the very first moment.
        On success, emits a synthetic write(0) per key whose [call, return]
        interval spans the whole window, so Porcupine knows the reset could
        have taken effect at any point inside it.  If the body raises, nothing
        is emitted: whether the reset happened is then unknown, and the test
        must not go on to check the history.

        ``name`` is the name of the window.  The default is the one
        :func:`~test.cluster.strong_consistency.outcomes.tolerate_resets`
        goes by: a reset that drops the table.  A reset that leaves the table
        in place, a TRUNCATE, takes another name, and the errors of an absent
        table stay a finding inside it.

        A body that drops the table is responsible for recreating it, with
        :meth:`create_table`::

            async with workload.reset_window() as reset:
                await cql.run_async(f"DROP TABLE {workload.fqtn}")
                await workload.create_table(cql)
            logger.info("recreated; reset ops %s", reset)

        Not re-entrant: one reset at a time per workload.
        """
        window = ResetWindow()
        async with self.disruption_window(name) as span:
            yield window

        window.first_op_id, window.last_op_id = self.history.record_reset(
            self.reset_client_id, range(self.num_keys), *span.span_ns)

    async def read_every_key(self, cql) -> None:
        """Read every key once, after the run, into the history.

        Porcupine sees a lost write only through a later read that misses it.
        The readers pick keys at random and stop together with the writers, so
        the last write of a key often has no read after it, and the writes of
        the last moments of a run almost never do: such a write can vanish --
        a raft log tail lost in a crash, a replica rolled back -- and the
        history stays linearizable.  One read per key after the run gives
        every last write a read the checker must explain.

        Call it once the workload stopped and every disruption ended, before
        :func:`check_linearizable`.  No error is excused here: the cluster is
        whole, and a key left without a read is the hole this closes.  A read
        that raises stays in the history without a return, like any other
        failed operation.
        """
        open_windows = [name for name, windows in self._windows.items()
                        if any(w.end_ns is None for w in windows)]
        assert not open_windows, f"read_every_key() called with open windows: {open_windows}"

        client_id = self.final_read_client_id
        for pk in range(self.num_keys):
            op_id, _ = self.history.record_call(client_id, "read", pk)
            try:
                rows = await cql.run_async(self.read_stmt.bind([pk]))
            except Exception as exc:
                raise AssertionError(
                    f"final read of pk={pk} failed (seed={self.seed}): {exc!r}") from exc
            self.history.record_return(
                op_id, client_id, "read", pk, register_value(rows), Outcome.OK)
        logger.info("Read every key once after the run: %d reads", self.num_keys)

    def _classify(self, exc: BaseException, ctx: FailureContext) -> Outcome:
        """Ask the policy how to record a failed operation.

        Raises AssertionError if the policy does not recognise the exception:
        an unexpected failure is the finding the test is looking for, not
        something to be swallowed.
        """
        outcome = self.exception_policy(exc, ctx)
        if outcome is None:
            raise AssertionError(
                f"{ctx.op} by client {ctx.client_id} for pk={ctx.key}: "
                f"unexpected {type(exc).__name__}, not accepted by the "
                f"exception policy (overlapped windows: "
                f"{self.overlapped_windows(ctx.t_call_ns, ctx.t_return_ns) or 'none'}"
                f"): {exc!r}"
            ) from exc
        return outcome

    def record_failure(
        self,
        exc: BaseException,
        *,
        op_id: int,
        client_id: int,
        op: str,
        key: int,
        value: int,
        t_call_ns: int,
    ) -> None:
        """Ask the policy about a failed operation and record its outcome.

        Written once for both client kinds: the rule it implements is subtle
        enough that two copies would be two chances to get it wrong.

        An indeterminate outcome is recorded by *not* recording a return.
        Writing ``status: "unknown"`` at the moment the client gave up would
        say two things: "we do not know whether it applied" and "…but if it
        did, it applied before this instant".  The client knows neither — for a
        client-side timeout the server never even learned the client gave up,
        and the write may reach the log after a later acknowledged write.  An
        unpaired call is the encoding the checker is built for: it appends a
        synthetic indeterminate return after every other event, leaving the
        operation open to the end of the history.

        The same holds when the policy rejects the exception and this raises:
        the operation stays unpaired, because we do not know whether it
        applied, and a history claiming otherwise would mislead the
        post-mortem.  That is now the default rather than something the caller
        must remember to do.

        Each indeterminate operation costs the checker search: it is concurrent
        with everything after it on its key, against a hard 10s-per-key budget
        (``main.go``, ``CheckEventsVerbose``).  Measured on the CI image, worst
        case — all of them mutually concurrent on one key, their values
        observed by later reads — 8 per key take 0.16s, 10 take 0.30s, 12 take
        4.2s and 14 exhaust the budget, which the checker then reports as
        ``valid: false``.  A workload whose clients hold one operation in
        flight at a time cannot get near that; one with concurrency *inside* a
        client can, and should watch ``Stats.pending``.
        """
        ctx = FailureContext(
            workload=self, op=op, client_id=client_id, key=key,
            t_call_ns=t_call_ns, t_return_ns=time.monotonic_ns(),
        )
        outcome = self._classify(exc, ctx)  # raises if the policy says no
        if outcome is Outcome.UNKNOWN:
            self.indeterminate.append(IndeterminateOp(ctx, op_id, value, exc))
        else:
            self.history.record_return(
                op_id, client_id, op, key, value, outcome, ctx.t_return_ns)

    def stats(self, client_id: Optional[int] = None,
              within_ns: Optional[tuple[int, int]] = None) -> Stats:
        """Like :meth:`HistoryRecorder.stats`, supplying the client ids it leaves out."""
        return self.history.stats(
            reset_client_id=self.reset_client_id,
            final_read_client_id=self.final_read_client_id,
            client_id=client_id, within_ns=within_ns)

    def _totals(self) -> Stats:
        assert self.totals is not None, "run_workload() has not finished yet"
        return self.totals

    def stats_line(self) -> str:
        windows = " ".join(f"{name}={len(ws)}" for name, ws in self._windows.items())
        return (
            f"{self._totals()} | windows: {windows or 'none'} | "
            f"ops={self.history.op_count} events={self.history.event_count}"
        )

    def assert_progress(self, min_writes: int, min_reads: int = 0) -> None:
        """Guard against a test that passed only because nothing happened."""
        stats = self._totals()
        assert stats.write_ok >= min_writes, (
            f"Too few successful writes ({stats.write_ok}), "
            f"expected >= {min_writes}"
        )
        assert stats.reads >= min_reads, (
            f"Too few successful reads ({stats.reads}), "
            f"expected >= {min_reads}"
        )


async def writer_task(workload: RegisterWorkload, cql, writer_id: int) -> None:
    rng = workload.rng_for(f"writer/{writer_id}")
    logger.info("Writer %d started", writer_id)

    while not workload.stop_event.is_set():
        pk = rng.randint(0, workload.num_keys - 1)
        value = workload.next_write_value()

        op_id, t_call_ns = workload.history.record_call(writer_id, "write", pk, value)

        try:
            bound = workload.write_stmt.bind([value, pk])
            await cql.run_async(bound)
            workload.history.record_return(
                op_id, writer_id, "write", pk, value, Outcome.OK)
        except Exception as exc:
            workload.record_failure(
                exc, op_id=op_id, client_id=writer_id, op="write", key=pk,
                value=value, t_call_ns=t_call_ns)

        # Paced even on the failure path: a disruption that keeps failing (a
        # node that stays down) would otherwise spin the client at full speed
        # and bury the history under junk operations.
        await asyncio.sleep(rng.uniform(*workload.dml_pause_s))

    logger.info("Writer %d finished: %s", writer_id, workload.stats(writer_id))


def register_value(rows) -> int:
    """The register value a read returned.

    An empty result means the register holds its default value 0 -- correct
    both for a never-written key and after a reset, which emits the synthetic
    write(0).  A row can also exist with c = NULL: a disruptor that writes some
    other column of the table -- an ADD COLUMN followed by a write to the new
    column, say -- creates the row without touching c.  Nothing was written to
    the register in that case either, so it means the same thing.
    """
    return 0 if not rows or rows[0].c is None else rows[0].c


async def reader_task(workload: RegisterWorkload, cql, reader_id: int) -> None:
    rng = workload.rng_for(f"reader/{reader_id}")
    client_id = workload.num_writers + reader_id
    logger.info("Reader %d started (client_id=%d)", reader_id, client_id)

    while not workload.stop_event.is_set():
        pk = rng.randint(0, workload.num_keys - 1)

        op_id, t_call_ns = workload.history.record_call(client_id, "read", pk)

        try:
            bound = workload.read_stmt.bind([pk])
            rows = await cql.run_async(bound)
            workload.history.record_return(
                op_id, client_id, "read", pk, register_value(rows), Outcome.OK)
        except Exception as exc:
            workload.record_failure(
                exc, op_id=op_id, client_id=client_id, op="read", key=pk,
                value=0, t_call_ns=t_call_ns)

        # See writer_task: pace the failure path too.
        await asyncio.sleep(rng.uniform(*workload.dml_pause_s))

    logger.info("Reader %d finished: %s", reader_id, workload.stats(client_id))


# A disruptor is started together with the workload and is expected to stop
# itself once workload.stop_event is set.  It may also set the event itself,
# once it has done what the test needs, to end the run early.
DisruptorFactory = Callable[[], Awaitable[None]]


async def run_workload(
    workload: RegisterWorkload,
    cql,
    duration_s: float,
    disruptors: Sequence[tuple[str, DisruptorFactory]] = (),
) -> list[BaseException]:
    """Run writers, readers and the given disruptors for ``duration_s``, or
    until a disruptor sets ``workload.stop_event``, whichever comes first.

    Returns the exceptions raised by the tasks; an empty list means every task
    finished cleanly.  Errors are returned rather than raised so that the
    caller can still log statistics and run the linearizability check on the
    history collected so far.
    """
    logger.info(
        "Starting workload for %.0fs: writers=%d readers=%d keys=%d "
        "disruptors=%s seed=%d",
        duration_s, workload.num_writers, workload.num_readers,
        workload.num_keys, [name for name, _ in disruptors], workload.seed,
    )

    task_errors: list[BaseException] = []
    try:
        async with asyncio.TaskGroup() as tg:
            async def stop_timer():
                try:
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(workload.stop_event.wait(), duration_s)
                finally:
                    workload.stop_event.set()

            tg.create_task(stop_timer(), name="stop-timer")
            for i in range(workload.num_writers):
                tg.create_task(writer_task(workload, cql, i), name=f"writer-{i}")
            for i in range(workload.num_readers):
                tg.create_task(reader_task(workload, cql, i), name=f"reader-{i}")
            for name, factory in disruptors:
                tg.create_task(factory(), name=name)
    except* Exception as eg:
        # 'return' is not allowed inside an except* block.
        task_errors = list(eg.exceptions)
        logger.error("Task(s) failed: %s", task_errors)

    workload.totals = workload.stats()
    return task_errors


async def check_linearizable(
    workload: RegisterWorkload,
    output_dir: Path | None = None,
) -> dict:
    """Run the Porcupine checker over the recorded history and assert validity."""
    logger.info(
        "Running Porcupine linearizability check: %d ops, %d events; artifacts_dir=%s",
        workload.history.op_count, workload.history.event_count, output_dir,
    )

    result = await run_porcupine_checker(
        workload.history.to_jsonl(),
        output_dir=output_dir,
    )

    if result.get("visualization"):
        logger.info("Visualization: %s", result["visualization"])

    # The checker has one way to say "not valid", and it uses it both for a
    # real violation and for "I ran out of time deciding".  Only the message
    # tells them apart, so don't report the second as the first.
    error = str(result.get("error") or "")
    assert not (not result["valid"] and "timed out" in error), (
        f"The linearizability check did not finish, so nothing was proven: "
        f"{error}\n"
        f"This is the checker's 10s-per-key budget, not a violation. It is "
        f"usually caused by too many indeterminate ('unknown') writes on one "
        f"key ({workload.stats().pending} pending in this run) — see "
        f"RegisterWorkload.record_failure for the measured limits.\n"
        f"seed={workload.seed}\n"
        f"artifacts_dir={result.get('artifacts_dir')}"
    )

    assert result["valid"], (
        f"Linearizability violation: {result.get('error')}\n"
        f"seed={workload.seed}\n"
        f"keys_checked={result.get('keys_checked')}, "
        f"total_ops={result.get('total_ops')}\n"
        f"artifacts_dir={result.get('artifacts_dir')}\n"
        f"visualization={result.get('visualization')}\n"
        f"full_result={result}"
    )

    logger.info(
        "Linearizable (keys_checked=%d, total_ops=%d)",
        result.get("keys_checked", 0), result.get("total_ops", 0),
    )
    return result
