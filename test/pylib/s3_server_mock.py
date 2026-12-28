#!/usr/bin/python3
#
# Copyright (C) 2024-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

# Fakes the endpoints AWS clients take credentials from: the EC2 instance metadata
# service (IMDSv2) and STS AssumeRole. S3 itself, and the faults tests inject into it,
# are Labaz's (test/pylib/s3mock_server.py).

import os
import sys
import asyncio
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs
from functools import partial

sys.path.insert(0, os.path.dirname(__file__))


class InjectingHandler(BaseHTTPRequestHandler):

    def __init__(self, logger, *args, **kwargs):
        self.logger = logger
        super().__init__(*args, **kwargs)
        self.close_connection = False

    def log_error(self, format, *args):
        if self.logger:
            self.logger.info("%s - - [%s] %s\n" %
                             (self.client_address[0],
                              self.log_date_time_string(),
                              format % args))
        else:
            sys.stderr.write("%s - - [%s] %s\n" %
                             (self.address_string(),
                              self.log_date_time_string(),
                              format % args))

    def log_message(self, format, *args):
        # Just don't be too verbose
        if not self.logger:
            sys.stderr.write("%s - - [%s] %s\n" %
                             (self.address_string(),
                              self.log_date_time_string(),
                              format % args))

    def parsed_qs(self):
        parsed_url = urlparse(self.path)
        return parse_qs(parsed_url.query, keep_blank_values=True)

    def send_error_reply(self, status, content_type, response):
        self.send_response(status)
        self.send_header('Content-Type', content_type)
        self.send_header('Connection', 'keep-alive')
        self.send_header('Content-Length', str(len(response)))
        self.end_headers()
        self.wfile.write(response)

    # AWS rejects a signed request which has a header that must be signed (Host, Content-MD5 or any x-amz-
    # header), but is not among the headers that the Authorization header lists as signed. Sends that error and
    # returns True if the request has such a header.
    def reject_unsigned_headers(self):
        authorization = self.headers['Authorization']
        if not authorization or 'SignedHeaders=' not in authorization:
            return False
        signed = authorization.split('SignedHeaders=')[1].split(',')[0].split(';')
        unsigned = [name.lower() for name in self.headers.keys()
                    if (name.lower() in ('host', 'content-md5') or name.lower().startswith('x-amz-')) and name.lower() not in signed]
        if not unsigned:
            return False
        response = f"""<?xml version="1.0" encoding="UTF-8"?>
<Error><Code>AccessDenied</Code><Message>There were headers present in the request which were not signed</Message><HeadersNotSigned>{', '.join(unsigned)}</HeadersNotSigned></Error>""".encode('utf-8')
        self.send_error_reply(403, 'application/xml', response)
        return True

    # STS answers only AssumeRoleWithWebIdentity and AssumeRoleWithSAML unsigned; AssumeRole must carry a SigV4
    # signature for the sts service. Sends STS's error and returns True if an AssumeRole request is not signed so.
    def reject_unsigned_assume_role(self):
        if self.parsed_qs().get('Action') != ['AssumeRole']:
            return False
        authorization = self.headers['Authorization'] or ''
        if authorization.startswith('AWS4-HMAC-SHA256 Credential=') and '/sts/aws4_request,' in authorization:
            return False
        response = """<ErrorResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
<Error><Type>Sender</Type><Code>MissingAuthenticationToken</Code><Message>Request is missing Authentication Token</Message></Error>
</ErrorResponse>""".encode('utf-8')
        self.send_error_reply(403, 'text/xml', response)
        return True

    # Stands for a role the caller may not assume. Sends STS's error and returns True if an AssumeRole request
    # names a role called "denied".
    def reject_denied_assume_role(self):
        query = self.parsed_qs()
        role_arn = query.get('RoleArn', [''])[0]
        if query.get('Action') != ['AssumeRole'] or not role_arn.endswith(':role/denied'):
            return False
        response = f"""<ErrorResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
<Error><Type>Sender</Type><Code>AccessDenied</Code><Message>User is not authorized to perform: sts:AssumeRole on resource: {role_arn}</Message></Error>
</ErrorResponse>""".encode('utf-8')
        self.send_error_reply(403, 'text/xml', response)
        return True

    # A role's MaxSessionDuration is 1h unless raised, and STS rejects an AssumeRole asking for more. Sends STS's
    # error and returns True if an AssumeRole request asks for a longer session.
    def reject_long_assume_role(self):
        query = self.parsed_qs()
        if query.get('Action') != ['AssumeRole'] or int(query.get('DurationSeconds', ['3600'])[0]) <= 3600:
            return False
        response = """<ErrorResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
<Error><Type>Sender</Type><Code>ValidationError</Code><Message>The requested DurationSeconds exceeds the MaxSessionDuration set for this role.</Message></Error>
</ErrorResponse>""".encode('utf-8')
        self.send_error_reply(400, 'text/xml', response)
        return True

    def do_GET(self):
        content_length = self.headers['Content-Length']
        if content_length:
            data = self.rfile.read(int(content_length))
        self.send_response(200)
        self.send_header('Content-Type', 'text/plain; charset=utf-8')
        self.send_header('Connection', 'keep-alive')
        if urlparse(self.path).path == '/latest/meta-data/iam/security-credentials/':
            response = "scylla_test_role".encode('utf-8')
        elif urlparse(self.path).path == '/latest/meta-data/iam/security-credentials/scylla_test_role' and self.headers[
            'x-aws-ec2-metadata-token'] == "VERYLONGSECURITYTOKEN":
            response = """{
  "Code" : "Success",
  "LastUpdated" : "2012-04-26T16:39:16Z",
  "Type" : "AWS-HMAC",
  "AccessKeyId" : "INSTANCE_FROFILE_EXAMPLE_ACCESS_KEY_ID",
  "SecretAccessKey" : "INSTANCE_FROFILE_EXAMPLE_SECRET_ACCESS_KEY",
  "Token" : "BBBBBBBBBBBBBBBBBBBBBINSTANCE_FROFILE_SESSIONTOKENBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB==",
  "Expiration" : "2017-05-17T15:09:54Z"
}""".encode('utf-8')
        self.send_header('Content-Length', str(len(response)))
        self.end_headers()
        self.wfile.write(response)

    # Processes POST method, see `build_POST_reponse` for details
    def do_POST(self):
        content_length = self.headers['Content-Length']
        put_data = self.rfile.read(int(content_length)) if content_length else b''
        if self.reject_unsigned_headers():
            return
        if self.reject_unsigned_assume_role():
            return
        if self.reject_denied_assume_role():
            return
        if self.reject_long_assume_role():
            return
        self.send_response(200)
        self.send_header('Content-Type', 'text/plain; charset=utf-8')
        self.send_header('Connection', 'keep-alive')
        response = self.build_POST_reponse(self.parsed_qs(), urlparse(self.path).path).encode('utf-8')
        self.send_header('Content-Length', str(len(response)))
        self.end_headers()
        self.wfile.write(response)

    # Processes PUT method: hands out the IMDSv2 session token
    def do_PUT(self):
        content_length = self.headers['Content-Length']
        if content_length:
            put_data = self.rfile.read(int(content_length))
        assert urlparse(self.path).path == '/latest/api/token'
        assert self.headers["x-aws-ec2-metadata-token-ttl-seconds"] is not None
        response_body = "VERYLONGSECURITYTOKEN".encode('utf-8')
        self.send_response(200)
        self.send_header('Content-Type', 'text/plain; charset=utf-8')
        self.send_header('Connection', 'keep-alive')
        self.send_header('Content-Length', str(len(response_body)))
        self.end_headers()
        self.wfile.write(response_body)

    # Builds the STS AssumeRole response
    def build_POST_reponse(self, query, path):
        if 'RoleArn' in query:
            return """<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
    <AssumeRoleResult>
        <SourceIdentity>Alice</SourceIdentity>
        <AssumedRoleUser>
            <Arn>arn:aws:sts::123456789012:assumed-role/demo/TestAR</Arn>
            <AssumedRoleId>ARO123EXAMPLE123:TestAR</AssumedRoleId>
        </AssumedRoleUser>
        <Credentials>
            <AccessKeyId>STS_EXAMPLE_ACCESS_KEY_ID</AccessKeyId>
            <SecretAccessKey>STS_EXAMPLE_SECRET_ACCESS_KEY</SecretAccessKey>
            <SessionToken>
                AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA
                BBBBBBBBBBBBBBBBBBBBBSTS_SESSIONTOKENBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB
                CCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCC
                DDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDD
                EEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEEE==
            </SessionToken>
            <Expiration>2019-11-09T13:34:41Z</Expiration>
        </Credentials>
        <PackedPolicySize>6</PackedPolicySize>
    </AssumeRoleResult>
    <ResponseMetadata>
        <RequestId>c6104cbe-af31-11e0-8154-cbc7ccf896c7</RequestId>
    </ResponseMetadata>
</AssumeRoleResponse>"""
        raise ValueError(f"No matching response for POST request: path={path}, query={query}")


# Mock server to setup `ThreadingHTTPServer` instance with custom request handler (see above), managing requests state
# in the `self.req_states`, adding custom logger, etc. This server will be started automatically from `test.py` once the
# pytest kicks in. In addition, it is possible just to start this server using another script - `start_mock.py` to
# run it locally to provide mocking functionality for tests executed during development process
class MockS3Server:
    def __init__(self, host, port, logger):
        handler = partial(InjectingHandler, logger)
        self.server = ThreadingHTTPServer((host, port), handler)
        self.server_thread = None
        self.server.request_queue_size = 1000
        self.server.timeout = 10000
        self.server.socket.settimeout(10000)
        self.server.socket.listen(1000)
        self.logger = logger
        self.is_running = False
        self.envs = {'MOCK_S3_SERVER_PORT': f'{port}', 'MOCK_S3_SERVER_HOST': f'{host}'}

    def _set_environ(self):
        for key, value in self.envs.items():
            os.environ[key] = value

    def _unset_environ(self):
        for key in self.envs.keys():
            del os.environ[key]

    def get_envs_settings(self):
        return self.envs

    async def start(self):
        if not self.is_running:
            self.logger.info('Starting S3 mock server on %s', self.server.server_address)
            self._set_environ()
            loop = asyncio.get_running_loop()
            self.server_thread = loop.run_in_executor(None, self.server.serve_forever, 0.05)
            self.is_running = True

    async def stop(self):
        if self.is_running:
            self.logger.info('Stopping S3 mock server')
            self._unset_environ()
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
