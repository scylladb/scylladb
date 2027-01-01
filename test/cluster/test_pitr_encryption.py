#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

# Tests for the continuous backup of tables with encryption at rest: that the
# backup is encrypted too, with each of the key providers, and that the tables
# can be restored. How the encryption of a table can be changed while it has
# continuous backup is tested by test/cqlpy/test_pitr_restore.py, and the format
# of the encrypted backup by test/boost/pitr_archive_test.cc.

import asyncio
import os
import time
from pathlib import Path

from test.cluster.test_pitr_archive import add_server, backup_objects, sync
from test.cluster.test_pitr_base import add_servers, restore, wait_for_base
from test.cluster.util import new_test_keyspace
from test.pylib.encryption_provider import KeyProvider, KeyProviderFactory, make_key_provider_factory
from test.pylib.object_storage import Storage
from test.pylib.scylla_cluster_manager import ScyllaClusterManager

TABLETS = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 4}"
PITR = 'continuous_backup_enabled = true'
COLUMN = 'name_of_secret_column'


def cql_map(options: dict[str, str]) -> str:
    return '{' + ', '.join(f"'{k}': '{v}'" for k, v in options.items()) + '}'


# The values are random, so compression leaves them as they are. If they are not
# encrypted, they can be found in the backup.
def new_rows(count: int) -> list[tuple[str, bytes]]:
    return [(f'secret-key-{i}-{os.urandom(4).hex()}', os.urandom(200)) for i in range(count)]


async def write(cql, table: str, rows) -> None:
    statement = cql.prepare(f'INSERT INTO {table} (p, {COLUMN}) VALUES (?, ?)')
    await asyncio.gather(*(cql.run_async(statement, row) for row in rows))


async def contents(cql, table: str) -> list[tuple[str, bytes]]:
    return sorted((row[0], row[1]) for row in await cql.run_async(f'SELECT p, {COLUMN} FROM {table}'))


def read_objects(storage: Storage, prefix: str) -> dict[str, bytes]:
    return {o.key: o.get()['Body'].read() for o in backup_objects(storage, prefix)}


def count_values(objects: dict[str, bytes], rows) -> int:
    """How many of the values are in any of the objects, not encrypted. A short
    part of the value is enough, because compression may split it."""
    everything = b'\n'.join(objects.values())
    return sum(any(value[i:i+16] in everything for i in range(0, len(value), 16)) for _, value in rows)


# Check that with each of the key providers, nothing from an encrypted table is
# readable in the backup, neither in the archived commitlog nor in the snapshot,
# and that the table can be restored from both of them, encrypted as it was. Its
# writes are in the same objects as those of a table with another key, and of a
# table that isn't encrypted.
async def test_restore_encrypted_tables(manager: ScyllaClusterManager, s3_storage: Storage, key_provider: KeyProviderFactory) -> None:
    # The commitlog is encrypted too, with another key.
    config = key_provider.configuration_parameters() | {'system_info_encryption': {'enabled': True}}
    servers = await add_servers(manager, s3_storage, ['r1', 'r1'], config=config)
    cql = manager.get_cql()
    options = key_provider.additional_cf_options() | {'cipher_algorithm': 'AES/CBC/PKCS5Padding'}
    encryption = {
        'aes128': options | {'secret_key_strength': '128'},
        'aes256': options | {'secret_key_strength': '256'},
        'plain': None,
    }
    async with new_test_keyspace(manager, TABLETS) as ks:
        rows = {table: new_rows(100) for table in encryption}
        for table, opts in encryption.items():
            await cql.run_async(f'CREATE TABLE {ks}.{table} (p text PRIMARY KEY, {COLUMN} blob)'
                                + (f' WITH scylla_encryption_options = {cql_map(opts)}' if opts else ''))
            # These are only in the snapshot.
            await write(cql, f'{ks}.{table}', rows[table][:50])
            await cql.run_async(f'ALTER TABLE {ks}.{table} WITH {PITR}')
        for table in encryption:
            await wait_for_base(manager, ks, table)
        for table in encryption:
            await write(cql, f'{ks}.{table}', rows[table][50:])
        for server in servers:
            await sync(manager, server)

        objects = read_objects(s3_storage, '')
        archive = {key: data for key, data in objects.items() if '/commitlog/' in key}
        snapshot = {key: data for key, data in objects.items() if key not in archive}
        for table, opts in encryption.items():
            # The unencrypted table shows that the others would be found.
            assert count_values(archive, rows[table][50:]) == (0 if opts else 50)
            assert count_values(snapshot, rows[table]) == (0 if opts else 50)
            # Only the random end of each key, because compression replaces what
            # the keys have in common, and sometimes also a part of this.
            keys_found = sum(key[-8:].encode() in data for key, _ in rows[table] for data in archive.values())
            assert keys_found == 0 if opts else keys_found > 25

        for table, opts in encryption.items():
            restored = await restore(cql, ks, table, f'{table}_restored')
            assert not restored.warnings
            assert await contents(cql, f'{ks}.{table}_restored') == sorted(rows[table])
            description = (await cql.run_async(f'DESCRIBE TABLE {ks}.{table}_restored'))[0].create_statement
            assert ('scylla_encryption_options' in description) == bool(opts)
            if opts:
                assert f"'secret_key_strength': '{opts['secret_key_strength']}'" in description


# Check the last writes of encrypted tables that were dropped before they were
# uploaded, also if Scylla was restarted in the meanwhile: they are uploaded
# encrypted. If the key can't be used any more, they are not uploaded at all, and
# other tables are not affected.
async def test_dropped_encrypted_tables(manager: ScyllaClusterManager, s3_storage: Storage, tmpdir, suite_log_dir, scylla_binary) -> None:
    async with make_key_provider_factory(KeyProvider.azure, tmpdir, suite_log_dir, scylla_binary) as azure:
        server = await add_server(manager, s3_storage, config=azure.configuration_parameters())
        cql = manager.get_cql()
        # Only the calls to sync() and the restores upload.
        await cql.run_async('ALTER CLUSTER WITH continuous_backup_sealing_seconds = 3600')
        encryption = {
            'local': {'key_provider': KeyProvider.local.value, 'secret_key_file': str(Path(tmpdir) / 'key')},
            'azure': azure.additional_cf_options(),
            'plain': {'key_provider': 'none'},
        }
        rows = {table: new_rows(50) for table in encryption}
        async with new_test_keyspace(manager, TABLETS) as ks:
            await cql.run_async(f'CREATE TYPE {ks}.type1 (a int)')
            for table, opts in encryption.items():
                await cql.run_async(f'CREATE TABLE {ks}.{table} (p text PRIMARY KEY, {COLUMN} blob, t frozen<type1>) '
                                    f'WITH {PITR} AND scylla_encryption_options = {cql_map(opts)}')
                await write(cql, f'{ks}.{table}', rows[table])
                await cql.run_async(f'DROP TABLE {ks}.{table}')
            await manager.server_stop_gracefully(server.server_id)
            await manager.server_update_config(server.server_id, 'azure_hosts', {})
            await manager.server_start(server.server_id)
            cql, _ = await manager.get_ready_cql([server])
            await sync(manager, server)

            archive = read_objects(s3_storage, 'commitlog/')
            assert [count_values(archive, rows[table]) for table in encryption] == [0, 0, 50]
            log = await manager.server_open_log(server.server_id)
            assert await log.grep(f'The last writes of the dropped table {ks}.azure are not backed up')
            assert not await log.grep(f'The last writes of the dropped table {ks}.local are not backed up')
            for table in ('local', 'plain'):
                restored = await restore(cql, ks, table, table)
                assert not restored.warnings
                assert await contents(cql, f'{ks}.{table}') == sorted(rows[table])


# Check that a backup whose key was lost, and replaced by another one, is not
# restored as garbage, and doesn't prevent the restore of the rest. The table is
# encrypted by its own options, and another one by user_info_encryption.
async def test_restore_with_lost_key(manager: ScyllaClusterManager, s3_storage: Storage, tmpdir) -> None:
    key_file = Path(tmpdir) / 'key'
    server = await add_server(manager, s3_storage, config={
        'user_info_encryption': {'enabled': True, 'key_provider': KeyProvider.local.value, 'secret_key_file': f'{tmpdir}/other_key'}})
    cql = manager.get_cql()
    rows, other_rows = new_rows(100), new_rows(50)
    encryption = cql_map({'key_provider': KeyProvider.local.value, 'secret_key_file': str(key_file)})
    async with new_test_keyspace(manager, TABLETS) as ks:
        table = f'{ks}.src'
        await cql.run_async(f'CREATE TABLE {table} (p text PRIMARY KEY, {COLUMN} blob) WITH {PITR} AND scylla_encryption_options = {encryption}')
        await cql.run_async(f'CREATE TABLE {ks}.other (p text PRIMARY KEY, {COLUMN} blob) WITH {PITR}')
        await write(cql, table, rows[:50])
        await write(cql, f'{ks}.other', other_rows)
        await sync(manager, server)
        assert count_values(read_objects(s3_storage, 'commitlog/'), rows + other_rows) == 0
        await restore(cql, ks, 'src', 'dst1')
        assert await contents(cql, f'{ks}.dst1') == sorted(rows[:50])
        await cql.run_async(f'DROP TABLE {ks}.dst1')

        # Without the table, its sstables don't prevent the restart.
        await write(cql, table, rows[50:])
        await cql.run_async(f'DROP TABLE {table}')
        await manager.server_stop_gracefully(server.server_id)
        key_file.unlink()
        await manager.server_start(server.server_id)
        cql, _ = await manager.get_ready_cql([server])
        # This uploads what was written before the DROP, with the new key, and
        # maybe also some of what was already uploaded.
        restored = await restore(cql, ks, 'src', 'dst2')
        assert 'was encrypted with another key' in restored.warnings
        restored_rows = await contents(cql, f'{ks}.dst2')
        assert set(rows[50:]) <= set(restored_rows) <= set(rows)
        restored = await restore(cql, ks, 'other', 'dst3')
        assert not restored.warnings
        assert await contents(cql, f'{ks}.dst3') == sorted(other_rows)
