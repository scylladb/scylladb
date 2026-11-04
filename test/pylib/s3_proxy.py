#!/usr/bin/python3
#
# Copyright (C) 2024-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

# S3 proxy server to inject retryable errors for fuzzy testing.

import http.cookiejar as cookiejar
import logging
import os
import random
import socket
import struct
import sys
import asyncio

import requests
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs
import uuid
from functools import partial
from collections import OrderedDict
from requests import Response
from typing_extensions import Optional
from abc import ABC, abstractmethod

sys.path.insert(0, os.path.dirname(__file__))


class Policy:
    def __init__(self, max_retries: int):
        self.should_forward: bool = True
        self.should_fail: bool = False
        self.server_should_fail: bool = False
        self.error_count: int = 0
        self.max_errors: int = random.choice(list(range(1, max_retries)))


class PolicyHandler(ABC):
    @abstractmethod
    def get_policy(self, path: str) -> Policy:
        """
        Get policy for path
        """
    @abstractmethod
    def remove(self, path: str):
        """
        Remove
        """

class NoErrorPolicyHandler(PolicyHandler):
    """
    Handler for injecting no errors
    """
    def __init__(self, max_retries:int = 3):
        self.policy = Policy(max_retries)
        self.policy.max_errors = 0
        self.policy.should_fail = False
        self.policy.server_should_fail = False

    def get_policy(self, path):
        return self.policy

    def remove(self, path: str):
        self.policy.error_count = 0

class LRUCache:
    lock = threading.Lock()

    def __init__(self, capacity: int):
        self.cache = OrderedDict()
        self.capacity = capacity

    def get(self, key: str) -> Optional[Policy]:
        with self.lock:
            if key not in self.cache:
                return None
            self.cache.move_to_end(key)
            return self.cache[key]

    def put(self, key: str, value: Policy) -> None:
        with self.lock:
            if key in self.cache:
                self.cache.move_to_end(key)
            self.cache[key] = value
            if len(self.cache) > self.capacity:
                self.cache.popitem(last=False)

    def remove(self, key: str):
        with self.lock:
            if key in self.cache:
                del self.cache[key]

class InjectErrorPolicyHandler(PolicyHandler):
    """
    Handler for injecting errors
    """
    def __init__(self, policies: LRUCache, max_retries:int = 3):
        self.policies = policies
        self.max_retries = max_retries

    def get_policy(self, path):
        policy = self.policies.get(path)
        if policy is None:
            policy = Policy(self.max_retries)
            policy.should_forward = true_or_false()
            if policy.should_forward:
                policy.should_fail = true_or_false()
            else:
                policy.should_fail = True

            if policy.should_fail:
                policy.server_should_fail = true_or_false()
            self.policies.put(path, policy)
        return policy

    def remove(self, path: str):
        self.policies.remove(path)

# Simple proxy between s3 client and the S3 server to randomly inject errors and simulate cases when the request succeeds but the wire got "broken"
def true_or_false():
    return random.choice([True, False])


# The session the handler threads forward over. A plain requests.request() opens
# a fresh connection to the S3 server for every request it forwards and closes it
# again afterwards; at the thousand-odd requests a second the whole test suite
# puts through this proxy that is a thousand connections a second left in
# TIME_WAIT, and an accept queue the server cannot drain, which a client sees as
# a connection reset (SCYLLADB-4576). A session keeps the connections to the
# server alive in a pool and hands them back out instead.
#
# One session shared by every thread rather than one per thread, because
# ThreadingHTTPServer gives each client connection a thread of its own and a
# per-thread pool would be thrown away with it. What the threads share is the
# urllib3 pool underneath, which is built to be used from several of them at
# once; the parts of a requests.Session that are not are its cookie jar, which
# the policy below stops anything from ever being put into, and its configuration,
# which nothing here touches after this function has returned.
_forwarding_session = None
_forwarding_session_lock = threading.Lock()


class _block_all_cookies(cookiejar.DefaultCookiePolicy):
    def set_ok(self, cookie, request):
        return False


def forwarding_session():
    global _forwarding_session
    with _forwarding_session_lock:
        if _forwarding_session is None:
            session = requests.Session()
            session.cookies.set_policy(_block_all_cookies())
            # Enough connections for every test the suite runs against the server
            # at once, and no capping of the pool: a discarded connection here is
            # exactly the connection churn this pool exists to avoid.
            adapter = requests.adapters.HTTPAdapter(pool_connections=32,
                                                    pool_maxsize=512,
                                                    pool_block=False)
            session.mount('http://', adapter)
            session.mount('https://', adapter)
            _forwarding_session = session
        return _forwarding_session


class InjectingHandler(BaseHTTPRequestHandler):
    # (connect, read) timeouts for the request we forward, so that an S3 server
    # that accepts the connection and then goes quiet turns into a retryable
    # error instead of wedging the handler forever. Deliberately generous: the
    # tests should never fail because a reply was merely slow, we only want to
    # rule out waiting for one that will never come.
    forward_timeout = (30, 300)
    # These describe the connection we forwarded over rather than the payload, so they
    # must not be relayed to the client. Transfer-Encoding matters most: we hand the
    # body to the client with a Content-Length of our own, and a chunked one inherited
    # from the S3 server would make the client parse that body as a chunk header.
    hop_by_hop_headers = frozenset(('CONNECTION',
                                    'KEEP-ALIVE',
                                    'PROXY-AUTHENTICATE',
                                    'PROXY-AUTHORIZATION',
                                    'TE',
                                    'TRAILER',
                                    'TRANSFER-ENCODING',
                                    'UPGRADE'))
    retryable_codes = list((408, 419, 429, 440, 500)) + list(range(502, 599))
    error_names = list(("InternalFailureException",
                        "InternalFailure",
                        "InternalServerError",
                        "InternalError",
                        "RequestExpiredException",
                        "RequestExpired",
                        "ServiceUnavailableException",
                        "ServiceUnavailableError",
                        "ServiceUnavailable",
                        "RequestThrottledException",
                        "RequestThrottled",
                        "ThrottlingException",
                        "ThrottledException",
                        "Throttling",
                        "SlowDownException",
                        "SlowDown",
                        "RequestTimeTooSkewedException",
                        "RequestTimeTooSkewed",
                        "RequestTimeoutException",
                        "RequestTimeout",
                        # Not really retryable, but we can use it to test the client behavior when the token is expired
                        "ExpiredTokenException",
                        ))

    def __init__(self, policies: PolicyHandler, logger, s3_uri, *args, **kwargs):
        self.s3_uri = s3_uri
        self.policies = policies
        self.logger = logger
        super().__init__(*args, **kwargs)
        self.close_connection = False

    def log_message(self, format, *args):
        if not self.logger.isEnabledFor(logging.INFO):
            return
        self.logger.info("%s - - [%s] %s",
                         self.client_address[0],
                         self.log_date_time_string(),
                         format % args)

    def parsed_qs(self):
        parsed_url = urlparse(self.path)
        query_components = parse_qs(parsed_url.query)
        for key in parsed_url.query.split('&'):
            if '=' not in key:
                query_components[key] = ['']
        return query_components

    def get_policy(self):
        return self.policies.get_policy(self.path)

    def get_retryable_http_codes(self):
        return random.choice(self.retryable_codes), random.choice(self.error_names)

    # Requests whose failure S3 may report inside a 200 OK reply (CopyObject, UploadPart, UploadPartCopy,
    # CompleteMultipartUpload); aws-sdk-cpp checks the body of each of them for an <Error>
    def can_embed_error(self):
        return (self.command == "PUT" and (self.headers['x-amz-copy-source'] is not None or "uploadId" in self.parsed_qs())) or \
            (self.command == "POST" and "uploadId" in self.parsed_qs())

    def abort_connection(self):
        """Drop the connection so that the client sees a connection reset.

        Letting the connection close on its own would send a FIN, an orderly
        shutdown, which is not what this is meant to simulate. SO_LINGER with a
        zero timeout makes the close send an RST instead. Closing here does not
        close the socket yet - rfile and wfile still hold it open - but it marks
        it closed, so that the real close happens when the handler closes those,
        which is before socketserver gets to shut the socket down for writing and
        send the very FIN we are trying to avoid. That shutdown then fails on a
        closed socket, which socketserver expects and ignores.
        """
        try:
            self.request.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0))
            self.request.close()
        except OSError:
            pass
        self.close_connection = True

    def respond_with_error(self, reset_connection: bool):
        if reset_connection:
            self.abort_connection()
            return
        code, error_name = self.get_retryable_http_codes()
        # The client turns an expired token into a retry only when it comes with a failing status
        if error_name != "ExpiredTokenException" and self.can_embed_error() and true_or_false():
            code = 200
        self.send_response(code)
        self.send_header('Content-Type', 'text/plain; charset=utf-8')
        self.send_header('Connection', 'keep-alive')
        req_uuid = str(uuid.uuid4())
        response = f"""<?xml version="1.0" encoding="UTF-8"?>

                                <Error>
                                    <Code>{error_name}</Code>
                                    <Message>S3 proxy injected error. {"The provided token has expired." if error_name == "ExpiredTokenException" else "Client should retry."}</Message>
                                    <RequestId>{req_uuid}</RequestId>
                                    <HostId>Uuag1LuByRx9e6j5Onimru9pO4ZVKnJ2Qz7/C1NPcfTWAtRPfTaOFg==</HostId>
                                </Error>""".encode('utf-8')
        self.send_header('Content-Length', str(len(response)))
        self.end_headers()
        self.wfile.write(response)

    def process_request(self):
        try:
            policy = self.get_policy()

            if policy.error_count >= policy.max_errors:
                policy.should_fail = False
                policy.server_should_fail = False
                policy.should_forward = True

            response = Response()
            body = None

            content_length = self.headers['Content-Length']
            if content_length:
                body = self.rfile.read(int(content_length))

            should_forward = policy.should_forward
            # Unfortunately MPU completion retry on already completed upload would introduce flakiness to unit tests, for example `s3_test`
            if self.command == "POST" and "uploadId" in self.parsed_qs():
                should_forward = not policy.should_fail

            if should_forward:
                target_url = self.s3_uri + self.path
                headers = {key: value for key, value in self.headers.items()}
                try:
                    response = forwarding_session().request(self.command, target_url, headers=headers, data=body,
                                                            timeout=self.forward_timeout)
                except requests.exceptions.RequestException as e:
                    # Forwarding to the S3 server failed (e.g. connection reset while it is
                    # under load from concurrent requests). Nothing has been written to the client
                    # yet, so respond with a well-formed retryable error instead of letting the
                    # client hang until it eventually observes a bare connection drop.
                    self.logger.warning("Failed to forward request to %s: %s", target_url, e)
                    self.respond_with_error(reset_connection=False)
                    return

            if policy.should_fail:
                policy.error_count += 1
                self.respond_with_error(reset_connection=policy.server_should_fail)
            else:
                # Once the request is successfully processed, we remove the policy from the cache to make following request to the resource being illegible to fail
                self.policies.remove(self.path)
                self.send_response(response.status_code)
                for key, value in response.headers.items():
                    if key.upper() != 'CONTENT-LENGTH' and key.upper() not in self.hop_by_hop_headers:
                        self.send_header(key, value)

                if self.command == 'HEAD':
                    # `requests` hands us no body for a HEAD reply, so the length has to
                    # come from the S3 server. It may not have sent one, and a HEAD body
                    # is empty either way, so fall back to zero rather than throwing the
                    # response away.
                    self.send_header("Content-Length", response.headers.get('Content-Length', '0'))
                else:
                    self.send_header("Content-Length", str(len(response.content)))
                self.end_headers()
                self.wfile.write(response.content)
        except Exception as e:
            self.logger.error("%s", e)

    def do_GET(self):
        self.process_request()

    def do_POST(self):
        self.process_request()

    def do_PUT(self):
        self.process_request()

    def do_DELETE(self):
        self.process_request()

    def do_HEAD(self):
        self.process_request()


# Proxy server to setup `ThreadingHTTPServer` instance with custom request handler (see above), managing requests state
# in the `self.req_states`, adding custom logger, etc. This server will be started automatically from `test.py`. In
# addition, it is possible just to start this server using another script - `start_s3_proxy.py` to run it locally to
# provide proxy between tests and the S3 server
class S3ProxyServer:
    def __init__(self, host: str, port: int, s3_uri: str, max_retries: int, seed: int, logger, policies: PolicyHandler = None):
        self.logger = logger
        self.logger.info('Setting S3 proxy random seed to %s', seed)
        random.seed(seed)
        self.req_states = LRUCache(10000)
        if not policies:
            policies = InjectErrorPolicyHandler(self.req_states, max_retries)
        handler = partial(InjectingHandler, policies, logger, s3_uri)
        self.server = ThreadingHTTPServer((host, port), handler)
        self.server_thread = None
        self.server.request_queue_size = 1000
        self.server.timeout = 10000
        self.server.socket.settimeout(10000)
        self.server.socket.listen(1000)
        self.is_running = False
        self.envs = {'PROXY_S3_SERVER_PORT': f'{port}', 'PROXY_S3_SERVER_HOST': f'{host}'}
        self.oldvars = {}

    def _set_environ(self):
        self.oldvars = { k : os.environ.get(k) for k in self.envs }
        for key, value in self.envs.items():
            os.environ[key] = value

    def _reset_environ(self):
        for key in self.envs.keys():
            v = self.oldvars.get(key)
            if v:
                os.environ[key] = v
            elif key in os.environ:
                del os.environ[key]

    def get_envs_settings(self):
        return self.envs

    async def start(self):
        if not self.is_running:
            self.logger.info('Starting S3 proxy server on %s', self.server.server_address)
            self._set_environ()
            loop = asyncio.get_running_loop()
            self.server_thread = loop.run_in_executor(None, self.server.serve_forever, 0.05)
            self.is_running = True

    async def stop(self):
        if self.is_running:
            self.logger.info('Stopping S3 proxy server')
            self._reset_environ()
            self.server.shutdown()
            await self.server_thread
            self.is_running = False

    async def run(self):
        try:
            await self.start()
            while self.is_running:
                await asyncio.sleep(1)
        except Exception as e:
            self.logger.error("Server error: %s", e)
            await self.stop()
