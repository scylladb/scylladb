#!/usr/bin/env python3
#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""
A strict resumable-upload validator that sits in front of fake-gcs-server.

fake-gcs-server does not check resumable-upload Content-Range headers at all:
it stores whatever body arrives and derives the object size from it.  Sending
"bytes 500-999/1000" with a 3 byte body stores a 3 byte object and returns 200,
and "bytes 0-0/0" -- a range naming a byte that cannot exist in an object
declared to be empty -- is likewise accepted.  Real GCS rejects both with 400.

That blind spot hid SCYLLADB-3889, where every object storage sstable failed to
write its zero length refs/nodes/<host_id>/<gen> marker against real GCS while
the whole *_gcs test suite stayed green.

This proxy tracks the state of each upload session and computes what the next
Content-Range must be, rejecting anything inconsistent with 400 before it
reaches the mock.  Everything else is forwarded untouched, so tests observe the
same behaviour they always did apart from the added checks.

A chunk is validated from its Content-Length before any payload is read, so
bodies stream through in both directions rather than being buffered.  The tests
using this move real sstables around and must not pay for a copy per request.

See https://cloud.google.com/storage/docs/performing-resumable-uploads
"""

import argparse
import contextlib
import errno
import http.client
import json
import re
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs, urlencode

# "bytes <first>-<last>/<total>", "bytes */<total>" or "bytes */*"
CONTENT_RANGE_RE = re.compile(r"^bytes (?:(\d+)-(\d+)|\*)/(?:(\d+)|\*)$")
# a 308 reply reports what the server holds as "bytes=<first>-<last>"
REPLY_RANGE_RE = re.compile(r"^bytes=(\d+)-(\d+)$")

HOP_BY_HOP = {"connection", "keep-alive", "proxy-authenticate", "proxy-authorization", "authorization",
              "x-amz-date", "x-amz-content-sha256", "amz-sdk-invocation-id", "amz-sdk-request",
              "host",
              "te", "trailers", "transfer-encoding", "upgrade"}

BLOCK = 128 * 1024


class session:
    """State of one resumable upload session."""

    def __init__(self):
        self.received = 0          # bytes the server has committed so far
        self.total = None          # final size, once the client declares it
        self.finalized = False
        # held across validate -> forward -> commit for this session
        self.lock = threading.Lock()


class registry:
    def __init__(self):
        self._lock = threading.Lock()
        self._sessions = {}

    def get(self, upload_id):
        with self._lock:
            return self._sessions.setdefault(upload_id, session())

    def drop(self, upload_id):
        with self._lock:
            self._sessions.pop(upload_id, None)


SESSIONS = registry()

# One upstream connection per serving thread. ThreadingHTTPServer gives each
# client connection its own thread, so this pairs them up. Reconnecting per
# request instead costs a TCP handshake every time, which showed up as a ~15x
# slowdown of the delete storms these tests end with.
THREAD_STATE = threading.local()


FAULTS = ("unacknowledged_chunks", "failed_chunks", "failed_cancels", "cancelled_uploads", "empty_list_pages", "list_page_size", "paged_listings")

# nextPageToken of an injected empty page; it means nothing upstream, so it is dropped on the way
EMPTY_PAGE_TOKEN = "empty-page"


STATUS_ANSWERS = "status_answers"
UNACKNOWLEDGED_AT = "unacknowledged_at"

# no scripted answer for this status query: report what the session really holds
UNSET = object()


class injector:
    """Faults a test asked for over the control path, see handler._control()."""

    def __init__(self):
        self._lock = threading.Lock()
        self._counts = dict.fromkeys(FAULTS, 0)
        self._status_answers = []
        self._unacknowledged_at = set()

    def arm(self, **counts):
        with self._lock:
            self._counts.update(counts)

    def arm_status_answers(self, answers):
        with self._lock:
            self._status_answers = list(answers)

    def arm_unacknowledged_at(self, offsets):
        with self._lock:
            self._unacknowledged_at = set(offsets)

    def reset(self):
        with self._lock:
            self._counts = dict.fromkeys(FAULTS, 0)
            self._status_answers = []
            self._unacknowledged_at = set()

    def counts(self):
        with self._lock:
            return dict(self._counts, **{
                STATUS_ANSWERS: len(self._status_answers),
                UNACKNOWLEDGED_AT: len(self._unacknowledged_at),
            })

    def take_unacknowledged_at(self, first):
        with self._lock:
            if first not in self._unacknowledged_at:
                return False
            self._unacknowledged_at.discard(first)
            return True

    def take_status_answer(self):
        with self._lock:
            return self._status_answers.pop(0) if self._status_answers else UNSET

    def _take(self, name):
        with self._lock:
            left = self._counts[name]
            if left <= 0:
                return False
            self._counts[name] = left - 1
            return True

    def take_unacknowledged_chunk(self):
        return self._take("unacknowledged_chunks")

    def take_failed_chunk(self):
        return self._take("failed_chunks")

    def take_failed_cancel(self):
        return self._take("failed_cancels")

    def take_cancelled_upload(self):
        return self._take("cancelled_uploads")

    def take_empty_list_page(self):
        return self._take("empty_list_pages")

    def list_page_size(self):
        with self._lock:
            return self._counts["list_page_size"]

    def count_paged_listing(self):
        with self._lock:
            self._counts["paged_listings"] += 1


INJECTED = injector()

CONTROL_PATH = "/__inject"


class limited_reader:
    """Hands http.client exactly `remaining` bytes off a socket, no buffering."""

    def __init__(self, src, remaining):
        self._src = src
        self._remaining = remaining

    def read(self, size=-1):
        if self._remaining <= 0:
            return b""
        if size is None or size < 0:
            size = self._remaining
        buf = self._src.read(min(size, self._remaining))
        self._remaining -= len(buf)
        return buf


def upload_id_of(path):
    return (parse_qs(urlparse(path).query).get("upload_id") or [None])[0]


def check(content_range, body_len, s):
    """Validate content_range against session state.

    Returns an error string, or None when the header is acceptable.
    """
    m = CONTENT_RANGE_RE.match(content_range)
    if not m:
        return f"malformed Content-Range {content_range!r}"

    first, last, total = m.group(1), m.group(2), m.group(3)

    if total is not None and s.total is not None and int(total) != s.total:
        return (f"Content-Range {content_range!r} declares a total of {total} bytes, but this "
                f"upload was already declared to be {s.total}")

    if first is None:
        # "bytes */<total>" finalizes the session, "bytes */*" queries it.
        # Neither carries a payload. Both stay legal once finalized.
        if body_len:
            return (f"Content-Range {content_range!r} carries no byte range but the "
                    f"request body is {body_len} bytes")
        if total is not None and int(total) != s.received:
            return (f"Content-Range {content_range!r} finalizes the upload at {total} bytes "
                    f"but {s.received} bytes have been received; expected "
                    f"'bytes */{s.received}'")
        return None

    if s.finalized:
        return (f"Content-Range {content_range!r} sends more data to an upload already "
                f"finalized at {s.total} bytes")

    first, last = int(first), int(last)

    if first > last:
        return f"Content-Range {content_range!r} has first byte {first} past last byte {last}"

    declared = last - first + 1
    if declared != body_len:
        return (f"Content-Range {content_range!r} declares {declared} bytes but the "
                f"request body is {body_len} bytes")

    if total is not None and last >= int(total):
        # The whole point of the check: a chunk can never name a byte at or past
        # the declared total size. For an empty object there is no valid
        # <first>-<last> at all, only 'bytes */0'.
        expected = f"bytes */{total}" if int(total) == s.received else \
                   f"a last byte below {total}"
        return (f"Content-Range {content_range!r} names last byte {last} in an object "
                f"declared to be {total} bytes (valid byte indices are 0..{int(total) - 1}); "
                f"expected {expected}")

    if total is None and s.total is not None and last >= s.total:
        return (f"Content-Range {content_range!r} names last byte {last} in an object declared "
                f"to be {s.total} bytes (valid byte indices are 0..{s.total - 1})")

    if first != s.received:
        return (f"Content-Range {content_range!r} starts at {first} but {s.received} bytes "
                f"have been received; expected a chunk starting at {s.received}")

    return None


def commit(content_range, reply_range, s):
    """Advance session state after the upstream accepted a chunk."""
    m = CONTENT_RANGE_RE.match(content_range)
    if not m:
        return
    first, last, total = m.group(1), m.group(2), m.group(3)

    if first is None:
        # A 308 answer to 'bytes */*' or 'bytes */<total>' reports what the
        # server actually holds, and is the only way to resync after a chunk
        # whose reply never reached us.
        if reply_range:
            rm = REPLY_RANGE_RE.match(reply_range)
            if rm:
                s.received = int(rm.group(2)) + 1
        if total is not None:
            s.total = int(total)
            # Only a complete upload is finalized. A 'bytes */<total>' answered
            # 308 is still short of its total, and finalizing here would reject
            # the resume chunk that follows it.
            s.finalized = s.received == int(total)
        return

    # Prefer what the server says it holds, fall back to what we sent.
    s.received = int(last) + 1
    if reply_range:
        rm = REPLY_RANGE_RE.match(reply_range)
        if rm:
            s.received = int(rm.group(2)) + 1
    if total is not None:
        s.total = int(total)
        if s.received == s.total:
            s.finalized = True


class handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    # Headers and body go out as separate writes, so without this every response
    # pays a delayed-ACK stall of ~40ms, which is enough to push the bounded
    # retry cleanup loops in the tests over their budget.
    disable_nagle_algorithm = True

    # keep the test log readable; rejections are reported explicitly below
    def log_message(self, fmt, *args):
        pass

    def _note(self, msg):
        sys.stderr.write(f"gcs-upload-validator: {msg}\n")
        sys.stderr.flush()

    def _upstream(self):
        conn = getattr(THREAD_STATE, "conn", None)
        if conn is None:
            conn = http.client.HTTPConnection(self.server.upstream_host,
                                              self.server.upstream_port, timeout=600)
            THREAD_STATE.conn = conn
        return conn

    def _drop_upstream(self):
        conn = getattr(THREAD_STATE, "conn", None)
        THREAD_STATE.conn = None
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass

    def finish(self):
        # the serving thread ends with the client connection, so its upstream
        # connection goes too
        self._drop_upstream()
        super().finish()

    def _body_length(self):
        """Length of the request body, or None when it is chunked."""
        if "Content-Length" in self.headers:
            return int(self.headers["Content-Length"])
        if self.headers.get("Transfer-Encoding", "").lower() == "chunked":
            return None
        return 0

    def _read_chunked(self):
        chunks = []
        while True:
            size = int(self.rfile.readline().strip().split(b";")[0], 16)
            if size == 0:
                self.rfile.readline()
                break
            chunks.append(self.rfile.read(size))
            self.rfile.readline()
        return b"".join(chunks)

    def _reject(self, message, body_len):
        self._note(f"REJECT {self.command} {self.path}: {message}")
        # drain whatever the client is sending so the reply is not mistaken for
        # a response to a later request, then drop the connection
        if body_len:
            remaining = body_len
            while remaining > 0:
                got = self.rfile.read(min(BLOCK, remaining))
                if not got:
                    break
                remaining -= len(got)
        self.close_connection = True

        payload = json.dumps({
            "error": {
                "code": 400,
                "message": message,
                "errors": [{"domain": "global", "reason": "badRequest", "message": message}],
            }
        }).encode()
        self.send_response(400)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(payload)

    def _control(self):
        """Arm faults, or report which are still armed.

        PUT /__inject                    -- report the counts, change nothing
        PUT /__inject?<fault>=<n>[&...]  -- arm <n> of each fault
        PUT /__inject?reset=1            -- disarm every fault

        unacknowledged_chunks -- answer a chunk with a Range-less 308
        failed_chunks         -- answer a chunk with 400
        failed_cancels        -- answer a session DELETE with 403
        cancelled_uploads     -- answer a session DELETE with 499, the way real GCS does
        empty_list_pages      -- answer an object listing with an empty page that has a next one
        list_page_size        -- limit the page of every object listing that sets no maxResults to
                                 this many objects, until reset; 0 is off. paged_listings counts
                                 the listings it limited

        status_answers=<v>[,<v>...] scripts the next status queries instead of answering
        them from the session. Each <v> is a byte count, or "none"/0 for a Range-less
        reply. A count below the chunk's offset is a session that lost acknowledged
        bytes, which a client cannot recover from.

        unacknowledged_at=<off>[,<off>...] drops the chunk starting at each offset, the
        way unacknowledged_chunks does but without depending on how many chunks the
        client happens to send first. Uploads are serialized, so naming an offset picks
        out one chunk exactly.

        Each count is absolute and applies to the next <n> matching requests whatever
        session they belong to, so a test arms it immediately before the upload it
        wants faulted. The reply carries the counts still armed: a test that expects a
        fault to fire can require it was taken, and one that over-arms can disarm the
        remainder so it does not reach the next test.

        An unknown parameter is an error rather than a no-op -- a misspelled fault would
        otherwise arm nothing and report success, leaving a test green over an upload it
        never faulted.
        """
        body_len = self._body_length() or 0
        if body_len:
            self.rfile.read(body_len)

        q = parse_qs(urlparse(self.path).query)
        known = list(FAULTS) + [STATUS_ANSWERS, UNACKNOWLEDGED_AT]
        unknown = sorted(set(q) - set(known) - {"reset"})
        if unknown:
            self._reject(f"unknown parameter(s) {unknown}; known faults are {known}", 0)
            return

        if "reset" in q:
            INJECTED.reset()
        counts = {name: int(q[name][0]) for name in FAULTS if name in q}
        if counts:
            INJECTED.arm(**counts)
        if STATUS_ANSWERS in q:
            INJECTED.arm_status_answers(
                0 if tok.strip() in ("", "none") else int(tok)
                for tok in q[STATUS_ANSWERS][0].split(","))
        if UNACKNOWLEDGED_AT in q:
            INJECTED.arm_unacknowledged_at(int(tok) for tok in q[UNACKNOWLEDGED_AT][0].split(","))

        left = INJECTED.counts()
        self._note(f"armed: {left}")
        payload = json.dumps(left).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def _unacknowledged(self, body_len, buffered):
        """Answer a chunk with "308, nothing persisted": a 308 carrying no Range.

        Google documents a Range-less 308 as "start your upload from the beginning",
        so the client has to send the chunk again. The body is dropped instead of
        forwarded, which makes the reply true -- the session's received count does
        not move, so a client that skips ahead instead trips the Content-Range check
        on its next chunk.
        """
        self._note(f"dropping chunk {self.headers.get('Content-Range')!r}, "
                   f"answering 308 with no Range")
        if buffered is None:
            remaining = body_len
            while remaining > 0:
                got = self.rfile.read(min(BLOCK, remaining))
                if not got:
                    break
                remaining -= len(got)
        self.send_response(308)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def _status(self, held):
        """Answer a "bytes */*" status query.

        A session holding nothing has no valid "bytes=0-<last>" to report, so the Range
        header is omitted entirely - which is exactly the case a client must not read as
        "this chunk was not persisted".
        """
        self._note(f"status query: session holds {held} bytes")
        self.send_response(308)
        if held:
            self.send_header("Range", f"bytes=0-{held - 1}")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def _proxy(self):
        if urlparse(self.path).path == CONTROL_PATH:
            self._control()
            return

        body_len = self._body_length()
        buffered = None
        if body_len is None:
            # chunked: no length up front, so this one has to be collected
            buffered = self._read_chunked()
            body_len = len(buffered)

        upload_id = upload_id_of(self.path)
        content_range = self.headers.get("Content-Range")
        s = SESSIONS.get(upload_id) if upload_id else None

        # Validating, forwarding and committing have to be one step: two
        # requests on the same session would otherwise both pass check()
        # against the same received count before either of them commits.
        # A cancelling DELETE joins them, so that dropping the session cannot
        # land between a chunk's check() and its commit() and leave a later
        # chunk holding a different session object for the same upload.
        # Requests carrying no range (the object reads and deletes that make up
        # most of the traffic) take no lock at all.
        needs_lock = s is not None and (content_range is not None or self.command == "DELETE")
        guard = s.lock if needs_lock else contextlib.nullcontext()
        with guard:
            self._serve(body_len, buffered, upload_id, content_range, s)

    def _serve(self, body_len, buffered, upload_id, content_range, s):
        if content_range is not None and s is not None:
            err = check(content_range, body_len, s)
            if err:
                self._reject(err, 0 if buffered is not None else body_len)
                return
            # Only a chunk carrying bytes can be faulted: a "bytes */<total>" finalize
            # and a "bytes */*" status probe name no chunk to drop or to reject, and
            # letting either consume a fault would spend it on the wrong request.
            m = CONTENT_RANGE_RE.match(content_range)
            if m.group(1) is not None:
                if INJECTED.take_unacknowledged_at(int(m.group(1))) \
                        or INJECTED.take_unacknowledged_chunk():
                    self._unacknowledged(body_len, buffered)
                    return
                if INJECTED.take_failed_chunk():
                    self._reject("injected chunk failure", 0 if buffered is not None else body_len)
                    return
            elif m.group(3) is None:
                # "bytes */*" asks where the session stands. Answer it here instead of
                # forwarding: this proxy is what tracks the session, and fake-gcs-server
                # does not have to implement the status check at all.
                held = INJECTED.take_status_answer()
                self._status(s.received if held is UNSET else held)
                return

        if self.command == "GET" and re.fullmatch(r"/storage/v1/b/[^/]+/o", urlparse(self.path).path):
            # A listing. GCS may answer one with an empty page that still names a next one.
            query = parse_qs(urlparse(self.path).query)
            if INJECTED.take_empty_list_page():
                self._note("answering a listing with an empty page")
                payload = json.dumps({"kind": "storage#objects", "nextPageToken": EMPTY_PAGE_TOKEN}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                return
            if query.get("pageToken") == [EMPTY_PAGE_TOKEN]:
                del query["pageToken"]
                self.path = urlparse(self.path)._replace(query=urlencode(query, doseq=True)).geturl()
            page_size = INJECTED.list_page_size()
            if page_size and "maxResults" not in query:
                query["maxResults"] = [str(page_size)]
                INJECTED.count_paged_listing()
                self.path = urlparse(self.path)._replace(query=urlencode(query, doseq=True)).geturl()

        if self.command == "DELETE" and upload_id and INJECTED.take_cancelled_upload():
            # Real GCS reports a cancelled resumable upload with 499. fake-gcs-server
            # answers the DELETE with a 2xx, so this is the only way a test reaches the
            # client's 499 path.
            self._note("answering the cancel of an upload with 499")
            SESSIONS.drop(upload_id)
            self.send_response(499, "Client Closed Request")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return

        if self.command == "DELETE" and upload_id and INJECTED.take_failed_cancel():
            # 403 rather than a 5xx: the client retries retryable statuses, and this
            # fault is only useful if it survives to the caller
            self._note("failing the cancel of an upload")
            self.close_connection = True
            self.send_response(403)
            self.send_header("Content-Length", "0")
            self.send_header("Connection", "close")
            self.end_headers()
            return

        # Header names are case insensitive, so the ones replaced below have to
        # be dropped by lowercased name. A client that spells them differently
        # -- botocore signing through awscrt sends "host", curl sends "Host" --
        # would otherwise leave its own copy in place beside ours, and Go's
        # net/http answers a request carrying two Host headers with a bare 400
        # before it ever reaches the mock's routing.
        dropped = HOP_BY_HOP | {"host", "content-length"}
        headers = {k: v for k, v in self.headers.items() if k.lower() not in dropped}
        headers["Host"] = f"{self.server.upstream_host}:{self.server.upstream_port}"
        headers["Content-Length"] = str(body_len)

        body = buffered if buffered is not None else limited_reader(self.rfile, body_len)
        # A streamed body is consumed as it is sent, so it cannot be replayed on
        # a second attempt; a buffered or empty one can. Covering the empty case
        # is what lets the retry below fire for the object reads and deletes
        # that make up most of the traffic.
        replayable = buffered is not None or body_len == 0

        for attempt in (0, 1):
            conn = self._upstream()
            try:
                conn.request(self.command, self.path, body=body, headers=headers)
                reply = conn.getresponse()
                break
            except (http.client.HTTPException, OSError):
                # the pooled connection went stale, drop it and try once more
                self._drop_upstream()
                if attempt or not replayable:
                    raise

        if content_range is not None and s is not None and reply.status < 400:
            # Real GCS reports a Range only on a 308, meaning "resume
            # incomplete". fake-gcs-server also sends one on the 200 that
            # completes an upload, and its value is off by one, so honouring it
            # there would leave the session a byte ahead of the object and
            # reject the next perfectly legal status query.
            reply_range = reply.getheader("Range") if reply.status == 308 else None
            commit(content_range, reply_range, s)

        # GCS answers a successful cancel with 499, not a 2xx -- see
        # remove_upload() in utils/gcp/object_storage.cc, which treats 499 as
        # the success case and everything else as a failure.
        cancelled = reply.status == 499 or reply.status < 400
        if self.command == "DELETE" and upload_id and cancelled:
            # a failed cancel leaves the upload alive upstream, so dropping our
            # state would let a later chunk restart the accounting from zero
            SESSIONS.drop(upload_id)

        reply_len = reply.getheader("Content-Length")
        self.send_response(reply.status)
        for k, v in reply.getheaders():
            if k.lower() in HOP_BY_HOP or k.lower() == "content-length":
                continue
            if k.lower() == "location":
                # make the client come back through us for the rest of the session
                v = v.replace(f"{self.server.upstream_host}:{self.server.upstream_port}",
                              f"{self.server.public_host}:{self.server.server_address[1]}")
            self.send_header(k, v)

        truncated = False
        if reply_len is not None:
            # stream it through, downloads here can be whole sstables
            self.send_header("Content-Length", reply_len)
            self.end_headers()
            if self.command == "HEAD":
                # No body to forward, but http.client only marks a response
                # closed once read() has returned empty. Leaving it unread keeps
                # it attached to the pooled connection, and the next request on
                # this thread reaches upstream and then fails locally with
                # ResponseNotReady -- executed once, answered never.
                reply.read()
            else:
                remaining = int(reply_len)
                while remaining > 0:
                    buf = reply.read(min(BLOCK, remaining))
                    if not buf:
                        # upstream gave us less than it promised, so we have
                        # under-delivered against the length already sent
                        truncated = True
                        break
                    self.wfile.write(buf)
                    remaining -= len(buf)
        else:
            payload = reply.read()
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(payload)

        if truncated or reply.will_close:
            # anything left unread would be picked up as the next reply
            self._drop_upstream()
        if truncated:
            self.close_connection = True

    do_GET = do_PUT = do_POST = do_DELETE = do_HEAD = do_PATCH = _proxy


class validating_server(ThreadingHTTPServer):
    daemon_threads = True
    # socketserver defaults to 5, which the client's connection bursts overflow;
    # the dropped SYNs are then retried a second later, and a handful of those
    # stalls is enough to push the tests' cleanup budgets over.
    request_queue_size = 128

    def server_bind(self):
        # HTTPServer sets SO_REUSEADDR. On Linux, that lets another socket
        # which also sets SO_REUSEADDR bind our port in the window between our
        # bind() and listen() - and if it listens first, our listen() fails
        # with EADDRINUSE. SO_REUSEADDR is only useful for binding a fixed
        # port that still has connections in TIME_WAIT, never for a port the
        # kernel picks (port 0), so don't set it then.
        self.allow_reuse_address = self.server_address[1] != 0
        super().server_bind()

    def handle_error(self, request, client_address):
        exc = sys.exc_info()[1]
        if isinstance(exc, (ConnectionResetError, BrokenPipeError, ConnectionAbortedError)):
            # a client going away mid request is routine during teardown, and
            # a traceback per occurrence only makes the test log harder to read
            return
        super().handle_error(request, client_address)


# How many times make_server() tries a fresh kernel-picked port.
EPHEMERAL_PORT_ATTEMPTS = 10


def make_server(address):
    """Create the server, retrying if a port the kernel picked gets taken.

    HTTPServer sets SO_REUSEADDR, and between bind() and listen() a port so
    bound can still be bound by another SO_REUSEADDR socket - e.g. a docker or
    podman port forwarder publishing a container port that tests running in
    parallel asked for, which picks host ports from the same range. If that
    socket listens first, our listen() fails with EADDRINUSE. Another port
    from the kernel is then as good as the first.
    """
    port = address[1]
    for attempt in range(1, EPHEMERAL_PORT_ATTEMPTS + 1):
        try:
            return validating_server(address, handler)
        except OSError as e:
            if port != 0 or e.errno != errno.EADDRINUSE or attempt == EPHEMERAL_PORT_ATTEMPTS:
                raise
            sys.stderr.write(f"Port picked for the GCS upload validator was taken before it listened ({e}), "
                             f"retrying ({attempt}/{EPHEMERAL_PORT_ATTEMPTS})\n")


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--upstream-host", default="127.0.0.1")
    ap.add_argument("--upstream-port", type=int, required=True,
                    help="port of the fake-gcs-server to forward to")
    ap.add_argument("--bind-host", default="127.0.0.1",
                    help="address to listen on")
    ap.add_argument("--port", type=int, default=0,
                    help="port to listen on, 0 to pick a free one")
    args = ap.parse_args()

    srv = make_server((args.bind_host, args.port))
    srv.upstream_host = args.upstream_host
    srv.upstream_port = args.upstream_port
    srv.public_host = args.bind_host

    # the fixtures grep stderr for this line to learn the port
    sys.stderr.write(f"Starting GCS upload validator on {srv.server_address} "
                     f"-> ('{args.upstream_host}', {args.upstream_port})\n")
    sys.stderr.flush()

    srv.serve_forever()


if __name__ == "__main__":
    main()
