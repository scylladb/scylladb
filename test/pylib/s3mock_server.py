#!/usr/bin/python3
#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""S3 server for testing, backed by the Versity S3 Gateway container.

   Provides helpers to setup and manage the S3 endpoint the tests run against.

   Not to be confused with test/pylib/s3_server_mock.py, which is a tiny
   hand-written HTTP server used to inject S3 errors; this one is a full S3
   implementation the tests store real data in.
"""
import argparse
import asyncio
import logging
import os
import random
import string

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


def create_bucket(resource, name: str, location_constraint: str | None = None):
    """Create the bucket with an empty "sstables/" folder object in it.

    `location_constraint` is the region to create the bucket in, which AWS needs
    for every region but us-east-1.

    The gateway's posix backend removes a directory once its last object is
    deleted, so deleting the last sstable of a bucket also removes sstables/,
    and a PUT creating sstables/<other_id>/ at that moment fails with a
    409 ExistingObjectIsDirectory that aborts the flushing node (SCYLLADB-5060).
    A directory that was PUT as its own key is not removed this way.
    """
    if location_constraint:
        resource.Bucket(name).create(CreateBucketConfiguration={'LocationConstraint': location_constraint})
    else:
        resource.Bucket(name).create()
    resource.Object(name, 'sstables/').put()


class S3MockServer:
    ENV_ADDRESS = 'S3_SERVER_ADDRESS_FOR_TEST'
    ENV_PORT = 'S3_SERVER_PORT_FOR_TEST'
    ENV_BUCKET = 'S3_BUCKET_FOR_TEST'
    ENV_ACCESS_KEY = 'AWS_ACCESS_KEY_ID'
    ENV_SECRET_KEY = 'AWS_SECRET_ACCESS_KEY'
    DEFAULT_REGION = 'local'
    # The bucket that exists when the tests start. The tests read its name from
    # the environment variable S3_BUCKET_FOR_TEST (ENV_BUCKET).
    BUCKET_NAME = 'testbucket'

    # A Go S3 gateway over a directory: buckets are subdirectories, objects are
    # files, metadata lives in xattrs.  Serves 0.15s after the container starts.
    IMAGE = 'docker.io/versity/versitygw:v1.8.0'
    # The port the gateway serves plain HTTP on inside the container. The host port
    # is picked by the container runtime, see DockerizedServer.
    IMAGE_PORT = 7070
    STARTED_MESSAGE = 'Admin/S3 service listening on'
    # The arguments of the container runtime. Other users can see a command
    # line, so "-e" gets only the name of each variable: the runtime takes the
    # value from its own environment.
    DOCKER_ARGS = ['-e', 'ROOT_ACCESS_KEY', '-e', 'ROOT_SECRET_KEY']
    # The arguments of the gateway.
    IMAGE_ARGS = [
        # The gateway accepts only SigV4 signatures for its own region, so it
        # must have the region that Scylla and the tests sign with.
        '--region', DEFAULT_REGION,
        # Without this option, the gateway closes each connection after one
        # reply (see SCYLLADB-4576).
        '--keep-alive',
        # The backend: a bucket is a directory, and an object is a file.
        'posix',
        # The top directory of the backend, in the container. The data goes
        # away with the container.
        '/tmp',
    ]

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
        self.bucket_name = self.BUCKET_NAME
        # The key pair the tests sign with and the gateway's root account is set
        # to: a random one unless the environment already carries one (which the
        # KMS tests rely on, see aws_kms_fixture.hh).
        self.access_key = os.environ.get(self.ENV_ACCESS_KEY, ''.join(random.choice(string.hexdigits) for i in range(16)))
        self.secret_key = os.environ.get(self.ENV_SECRET_KEY, ''.join(random.choice(string.hexdigits) for i in range(32)))
        self.old_env = dict()

    def __repr__(self):
        return f"[s3mock] {self.address}:{self.port}/{self.bucket_name}"

    @property
    def uri(self):
        return f'http://{self.address}:{self.port}'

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

    def _get_environs(self):
        return [self.ENV_ADDRESS,
                self.ENV_PORT,
                self.ENV_BUCKET,
                self.ENV_ACCESS_KEY,
                self.ENV_SECRET_KEY]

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

    async def start(self):
        self.logger.info('Starting %s', self.IMAGE)
        server = DockerizedServer(self.IMAGE,
                                  self.log_dir,
                                  logfilenamebase='s3mock',
                                  docker_args=self.DOCKER_ARGS,
                                  env={**os.environ, 'ROOT_ACCESS_KEY': self.access_key,
                                       'ROOT_SECRET_KEY': self.secret_key},
                                  image_args=self.IMAGE_ARGS,
                                  success_string=self.STARTED_MESSAGE,
                                  failure_string='address already in use',
                                  port=self.IMAGE_PORT)
        await server.start()
        # Assigned only once the container is up, so that stop() has nothing to do
        # if we never got that far.
        self.server = server
        self.address = server.host
        self.port = server.port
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
            await self.server.stop()
        finally:
            self.logger.info('Stopped s3mock server')
            self.server = None


async def main():
    parser = argparse.ArgumentParser(description="Start the S3 gateway the tests run against")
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
