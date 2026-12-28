#!/usr/bin/python3
#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""S3 and GCS server for testing, backed by the Labaz container.

   Provides helpers to setup and manage the S3 and GCS endpoints the tests run
   against: one Labaz serves both, over the same buckets. It serves S3 on a
   second port too, where it fails requests at random for the client to retry
   (PROXY_S3_SERVER_*), and it takes faults the tests arm over its control path
   (https://github.com/xemul/labaz/blob/master/docs/faults.md).

   Not to be confused with test/pylib/s3_server_mock.py, which is a tiny
   hand-written HTTP server faking the EC2 instance metadata and STS endpoints;
   this one is a full S3 implementation the tests store real data in.
"""
import argparse
import asyncio
import json
import logging
import os
import random
import string
import time
import urllib.request

import boto3

from test.pylib.dockerized_service import DockerizedServer


def create_conf(url: str, region: str):
    """Object storage endpoint configuration, as scylla's object-storage.yaml wants it."""
    endpoint = {'name': url,
                # don't put credentials here. We're exporing env vars, which should
                # be picked up properly by scylla.
                # https://github.com/scylladb/scylla-pkg/issues/3845
                #'aws_access_key_id': acc_key,
                #'aws_secret_access_key': secret_key,
                'aws_region': region,
                'iam_role_arn': '',
                'type': 's3',
                }
    return [endpoint]


def create_bucket(resource, name: str):
    resource.Bucket(name).create()


class S3MockServer:
    ENV_ADDRESS = 'S3_SERVER_ADDRESS_FOR_TEST'
    ENV_PORT = 'S3_SERVER_PORT_FOR_TEST'
    ENV_BUCKET = 'S3_BUCKET_FOR_TEST'
    ENV_ACCESS_KEY = 'AWS_ACCESS_KEY_ID'
    ENV_SECRET_KEY = 'AWS_SECRET_ACCESS_KEY'
    ENV_GS_ADDRESS = 'GS_SERVER_ADDRESS_FOR_TEST'
    ENV_GS_CREDENTIALS = 'GS_CREDENTIALS_FILE'
    ENV_FUZZ_ADDRESS = 'PROXY_S3_SERVER_HOST'
    ENV_FUZZ_PORT = 'PROXY_S3_SERVER_PORT'
    DEFAULT_REGION = 'local'

    # An S3 and GCS server over plain files (https://github.com/xemul/labaz).
    # A released image, for x86-64 and arm64, pinned by its digest so that the
    # tag moving changes nothing; LABAZ_IMAGE names another one, such as a local one.
    IMAGE = os.environ.get('LABAZ_IMAGE',
                           'ghcr.io/xemul/labaz:v0.3.1@sha256:9ce55761aad8f8660d7b8e8b0413d57a3d38b18ef012a3b9688916877719860c')
    # The ports it serves S3 and GCS over plain HTTP on inside the container. The
    # host ports are picked by the container runtime, see DockerizedServer.
    IMAGE_PORT = 7070
    GS_IMAGE_PORT = 4443
    # S3 again, over the same data, with requests failing at random: each request
    # the server has not seen fails with probability FUZZ_PROBABILITY, then fails
    # again up to FUZZ_MAX_PER_REQUEST times in all as the client retries it, and
    # then goes through.
    FUZZ_IMAGE_PORT = 7071
    FUZZ_PROBABILITY = 0.5
    FUZZ_MAX_PER_REQUEST = 3
    FUZZ_ACTIONS = 'error,error-after,delay,truncate'
    FUZZ_MAX_DELAY_MS = 100
    STARTED_MESSAGE = 'labaz: ready'

    def __init__(self, log_dir, logger):
        """
        `log_dir` must be a CI-archived directory (testlog) so that the
        container's log survives for post-mortem analysis.
        """
        self.log_dir = log_dir
        self.logger = logger
        self.server = None
        self.address = None
        self.port = None
        self.gs_port = None
        self.fuzz_port = None
        # LABAZ_FUZZ_SEED repeats the faults of an earlier run, whose seed the
        # container log has.
        self.fuzz_seed = int(os.environ.get('LABAZ_FUZZ_SEED', time.time()))
        # Published for S3 only: GCS tests create buckets of their own, as
        # gcs_fixture does when GS_BUCKET_FOR_TEST is not set.
        self.bucket_name = 'testbucket'
        # The key pair the tests sign with and the server checks S3 requests
        # against: a random one unless the environment already carries one (which
        # the KMS tests rely on, see aws_kms_fixture.hh).
        self.access_key = os.environ.get(self.ENV_ACCESS_KEY, ''.join(random.choice(string.hexdigits) for i in range(16)))
        self.secret_key = os.environ.get(self.ENV_SECRET_KEY, ''.join(random.choice(string.hexdigits) for i in range(32)))
        self.old_env = dict()

    def __repr__(self):
        return f"[s3mock] {self.address}:{self.port}/{self.bucket_name}"

    @property
    def uri(self):
        return f'http://{self.address}:{self.port}'

    @property
    def gs_uri(self):
        return f'http://{self.address}:{self.gs_port}'

    def _create_bucket(self):
        resource = boto3.resource('s3',
                                  endpoint_url=self.uri,
                                  aws_access_key_id=self.access_key,
                                  aws_secret_access_key=self.secret_key,
                                  aws_session_token=None,
                                  region_name=self.DEFAULT_REGION,
                                  config=boto3.session.Config(signature_version='s3v4'),
                                  verify=False)
        create_bucket(resource, self.bucket_name)

    def _set_environ(self):
        self.old_env = dict(os.environ)
        os.environ[self.ENV_ADDRESS] = f'{self.address}'
        os.environ[self.ENV_PORT] = f'{self.port}'
        os.environ[self.ENV_BUCKET] = f'{self.bucket_name}'
        os.environ[self.ENV_ACCESS_KEY] = f'{self.access_key}'
        os.environ[self.ENV_SECRET_KEY] = f'{self.secret_key}'
        os.environ[self.ENV_GS_ADDRESS] = self.gs_uri
        # GCS requests are not authenticated.
        os.environ[self.ENV_GS_CREDENTIALS] = 'none'
        os.environ[self.ENV_FUZZ_ADDRESS] = f'{self.address}'
        os.environ[self.ENV_FUZZ_PORT] = f'{self.fuzz_port}'

    def _get_environs(self):
        return [self.ENV_ADDRESS,
                self.ENV_PORT,
                self.ENV_BUCKET,
                self.ENV_ACCESS_KEY,
                self.ENV_SECRET_KEY,
                self.ENV_GS_ADDRESS,
                self.ENV_GS_CREDENTIALS,
                self.ENV_FUZZ_ADDRESS,
                self.ENV_FUZZ_PORT]

    def get_envs_settings(self):
        return {key: os.environ[key] for key in self._get_environs()}

    def _unset_environ(self):
        for env in self._get_environs():
            if value := self.old_env.get(env):
                os.environ[env] = value
            else:
                del os.environ[env]

    def print_environ(self):
        msgs = []
        for key in self._get_environs():
            value = os.environ[key]
            msgs.append(f'export {key}={value}')
        print('\n'.join(msgs))

    def _image_args(self):
        """The ports labaz serves, which replace the entrypoint's, and its faults."""
        return ['--facade', f's3:http={self.IMAGE_PORT},fuzz=off',
                '--facade', f'gcs:http={self.GS_IMAGE_PORT},fuzz=off',
                '--facade', f's3:http={self.FUZZ_IMAGE_PORT}',
                '--fault-fuzz-probability', str(self.FUZZ_PROBABILITY),
                '--fault-fuzz-max-per-request', str(self.FUZZ_MAX_PER_REQUEST),
                '--fault-fuzz-actions', self.FUZZ_ACTIONS,
                '--fault-fuzz-max-delay-ms', str(self.FUZZ_MAX_DELAY_MS),
                '--fault-fuzz-seed', str(self.fuzz_seed)]

    async def start(self):
        self.logger.info('Starting %s, fuzzing with seed %s', self.IMAGE, self.fuzz_seed)
        server = DockerizedServer(self.IMAGE,
                                  self.log_dir,
                                  logfilenamebase='s3mock',
                                  # The server verifies SigV4 signatures: the key must be the
                                  # pair the tests sign with, and the region the one they sign
                                  # for.
                                  # Key-only -e: podman takes the values from its own environment,
                                  # so a real key pair inherited from CI is never on a command line.
                                  # LABAZ_LOG_LEVEL, if set, sets the server's log levels, e.g.
                                  # s3=trace:gcs=trace:potato=trace to see every request.
                                  # LABAZ_SMP sets the number of shards: objects are spread
                                  # over them, so that the tests running at once do not all
                                  # queue on one.
                                  # The ports are given as arguments, so that the entrypoint
                                  # serves none of its own (empty LABAZ_*_PORT).
                                  docker_args=['-e', 'LABAZ_S3_KEY', '-e', 'LABAZ_S3_REGION',
                                               '-e', 'LABAZ_LOG_LEVEL', '-e', 'LABAZ_SMP',
                                               '-e', 'LABAZ_S3_PORT', '-e', 'LABAZ_GCS_PORT'],
                                  image_args=self._image_args(),
                                  env={'LABAZ_SMP': '4',
                                       **os.environ, 'LABAZ_S3_KEY': f'{self.access_key}:{self.secret_key}',
                                       'LABAZ_S3_REGION': self.DEFAULT_REGION,
                                       'LABAZ_S3_PORT': '', 'LABAZ_GCS_PORT': ''},
                                  success_string=self.STARTED_MESSAGE,
                                  failure_string='address already in use',
                                  port=self.IMAGE_PORT,
                                  extra_ports=[self.GS_IMAGE_PORT, self.FUZZ_IMAGE_PORT])
        await server.start()
        # Assigned only once the container is up, so that stop() has nothing to do
        # if we never got that far.
        self.server = server
        self.address = server.host
        self.port = server.port
        self.gs_port = server.ports[self.GS_IMAGE_PORT]
        self.fuzz_port = server.ports[self.FUZZ_IMAGE_PORT]
        self._set_environ()
        try:
            self.logger.info('Creating bucket %s on %s', self.bucket_name, self.uri)
            self._create_bucket()
        except Exception:
            await self.stop()
            raise

    async def stop(self):
        if self.server is None:
            return

        self.logger.info('Stopping s3mock server')
        # so the test's process environment is not polluted by a test case
        # which launches the S3MockServer by itself.
        self._unset_environ()
        try:
            # A count of what the fuzzer injected: with the faults logger at its
            # default level, nothing else in the log says it did anything.
            with urllib.request.urlopen(f'{self.uri}/__labaz/faults', timeout=5) as r:
                self.logger.info('Faults injected: %s', json.load(r)['injected'])
        except Exception as e:
            self.logger.warning('Could not read the faults injected: %s', e)
        try:
            await self.server.stop()
        finally:
            self.logger.info('Stopped s3mock server')
            self.server = None


async def main():
    parser = argparse.ArgumentParser(description="Start the S3 and GCS server the tests run against")
    parser.add_argument('--logdir', default='.')
    args = parser.parse_args()
    server = S3MockServer(args.logdir, logging.getLogger('s3mock'))
    await server.start()
    server.print_environ()
    try:
        _ = input('server started. press any key to stop: ')
    except KeyboardInterrupt:
        pass
    finally:
        await server.stop()

if __name__ == '__main__':
    asyncio.run(main())
