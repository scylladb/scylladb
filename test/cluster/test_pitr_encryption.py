#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

# Tests for the continuous backup of tables with encryption at rest: that the
# backup is encrypted too, with each of the key providers, and that the tables
# can be restored, and that the user is warned if the nodes don't have the same
# key. How the encryption of a table can be changed while it has
# continuous backup is tested by test/cqlpy/test_pitr_restore.py, and the format
# of the encrypted backup by test/boost/pitr_archive_test.cc.

import asyncio
import base64
import os
import time
from pathlib import Path

import pytest

from test.cluster.test_alternator import alternator_config, get_alternator
from test.cluster.test_pitr_archive import add_server, backup_objects, metric, sync
from test.cluster.test_pitr_base import FAST_SCHEDULER, add_servers, get_metric, restore, wait_for_base, wait_for_restore
from test.cluster.util import ensure_group0_leader_on, new_test_keyspace
from test.pylib.encryption_provider import KeyProvider, KeyProviderFactory, make_key_provider_factory
from test.pylib.object_storage import Storage
from test.pylib.rest_client import HTTPError
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import wait_for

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


# Check that if the encryption key of a table isn't available, nothing is
# uploaded in plain text and a metric tells about this, until the key is
# available again. Then all the writes are uploaded.
async def test_archive_while_key_server_is_down(manager: ScyllaClusterManager, s3_storage: Storage, tmpdir, suite_log_dir, scylla_binary) -> None:
    async with make_key_provider_factory(KeyProvider.azure, tmpdir, suite_log_dir, scylla_binary) as key_provider:
        server = await add_server(manager, s3_storage, config=key_provider.configuration_parameters())
        cql = manager.get_cql()
        # Only the calls to sync() upload.
        await cql.run_async('ALTER CLUSTER WITH continuous_backup_sealing_seconds = 3600')
        rows = new_rows(50)
        # When Scylla starts, it checks the key server by getting a 128-bit key.
        options = key_provider.additional_cf_options() | {'cipher_algorithm': 'AES/CBC/PKCS5Padding', 'secret_key_strength': '256'}
        async with new_test_keyspace(manager, TABLETS) as ks:
            await cql.run_async(f'CREATE TABLE {ks}.encrypted (p text PRIMARY KEY, {COLUMN} blob) '
                                f'WITH {PITR} AND scylla_encryption_options = {cql_map(options)}')
            assert await metric(manager, server, 'missing_encryption_key') == 0
            # A node keeps the key in memory even if the server is down for a
            # long time, but not after a restart.
            await manager.server_restart(server.server_id)
            cql, _ = await manager.get_ready_cql([server])
            async with key_provider.create_error_state_object() as key_server:
                key_server.enter_error_state(True)
                await write(cql, f'{ks}.encrypted', rows)
                with pytest.raises(HTTPError, match=f'cannot get the encryption key of table {ks}.encrypted'):
                    await sync(manager, server)
                assert await metric(manager, server, 'missing_encryption_key') > 0
                key_server.enter_error_state(False)
            await sync(manager, server)
            assert await metric(manager, server, 'missing_encryption_key') == 0
            assert count_values(read_objects(s3_storage, 'commitlog/'), rows) == 0
            restored = await restore(cql, ks, 'encrypted', 'restored')
            assert not restored.warnings
            assert await contents(cql, f'{ks}.restored') == sorted(rows)


# Check that a backup whose key was lost, and replaced by another one, is not
# restored as garbage, and doesn't prevent the restore of the rest. The table is
# encrypted by its own options, and another one by user_info_encryption.
async def test_restore_with_lost_key(manager: ScyllaClusterManager, s3_storage: Storage, tmpdir) -> None:
    key_file = Path(tmpdir) / 'key'
    server = await add_server(manager, s3_storage, config={
        # Otherwise, the restore waits for some time for the right key.
        'error_injections_at_startup': [{'name': 'pitr_restore_patience_ms', 'value': '0'}],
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


# Check that a restore doesn't give up on the sstables of a snapshot, as if they
# were damaged, if the server with their keys is down. It waits for this server.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_restore_while_key_server_is_down(manager: ScyllaClusterManager, s3_storage: Storage, tmpdir, suite_log_dir, scylla_binary) -> None:
    async with make_key_provider_factory(KeyProvider.azure, tmpdir, suite_log_dir, scylla_binary) as key_provider:
        [server] = await add_servers(manager, s3_storage, ['r1'], config=key_provider.configuration_parameters() | {
            'abort_on_malformed_sstable_error': False,
            'error_injections_at_startup': [{'name': 'pitr_base_check_interval_ms', 'value': '100'}, {'name': 'pitr_restore_patience_ms', 'value': '0'}]})
        cql = manager.get_cql()
        rows = new_rows(50)
        async with new_test_keyspace(manager, TABLETS) as ks:
            await cql.run_async(f'CREATE TABLE {ks}.src (p text PRIMARY KEY, {COLUMN} blob) '
                                f'WITH scylla_encryption_options = {cql_map(key_provider.additional_cf_options())}')
            await write(cql, f'{ks}.src', rows)
            await cql.run_async(f'ALTER TABLE {ks}.src WITH {PITR}')
            await wait_for_base(manager, ks, 'src')
            # After the restart, the node doesn't have the key in its cache.
            await cql.run_async(f'DROP TABLE {ks}.src')
            await manager.server_restart(server.server_id)
            cql, _ = await manager.get_ready_cql([server])
            async with key_provider.create_error_state_object() as key_server:
                # Creating an encrypted table needs the key server.
                pause = 'pitr_restore_pause'
                await manager.api.enable_injection(server.ip_addr, pause, one_shot=True)
                await cql.run_async(f'RESTORE TABLE {ks}.dst FROM TABLE {ks}.src')
                await manager.api.wait_for_injection_enter(server.ip_addr, pause)
                key_server.enter_error_state(True)
                await manager.api.message_injection(server.ip_addr, pause)
                # The users see this error too, but only if it happens again.
                log = await manager.server_open_log(server.server_id)
                await log.wait_for('Failed to restore .*will try again: the encryption key of the sstable', timeout=60)
                key_server.enter_error_state(False)
            restored = await wait_for_restore(cql, ks, 'dst')
            assert restored.status == 'DONE' and restored.warnings is None
            assert await contents(cql, f'{ks}.dst') == sorted(rows)


async def warning_of(cql, statement: str, host) -> str:
    """Runs the statement on this node, and returns its CQL warning"""
    future = cql.execute_async(statement, host=host)
    await asyncio.to_thread(future.result)
    [warning] = future.warnings
    return warning


# Check that when continuous backup is enabled for tables whose key is in a local
# file, the warning says which nodes have different keys, or no key, or are down.
# The keys themselves must not appear in the warning or in the log.
async def test_warning_about_different_local_keys(manager: ScyllaClusterManager, s3_storage: Storage, tmpdir) -> None:
    keys = [base64.b64encode(os.urandom(16)).decode() for _ in range(2)]
    for i, key in enumerate(keys):
        (Path(tmpdir) / f'key{i}').write_text(f'AES/CBC/PKCS5Padding:128:{key}\n')

    def config(key):
        return alternator_config | ({'user_info_encryption': {
            'enabled': True, 'key_provider': KeyProvider.local.value, 'secret_key_file': f'{tmpdir}/key{key}'}} if key is not None else {})

    # The last node doesn't have user_info_encryption.
    servers = [(await add_servers(manager, s3_storage, [rack], config=config(key)))[0]
               for rack, key in (('r1', 0), ('r2', 1), ('r3', 0), ('r1', None))]
    a, b, c, d = (server.ip_addr for server in servers)
    cql = manager.get_cql()
    general = 'all the nodes should have the same key file'
    groups = [f'{x} {verb}' for x, verb in sorted([(', '.join(sorted([a, c])), 'have'), (b, 'has')], key=lambda g: g[0].split(', '))]
    different = f"Now the nodes don't have the same key for {{}}: {groups[0]} one key, {groups[1]} another key, {d} has no key."
    not_encrypted = (f"The nodes don't have the same user_info_encryption for {{}}: {d} doesn't have it enabled, so what it backs up "
                     f"isn't encrypted, {', '.join(sorted([a, b, c]))} use LocalFileSystemKeyProviderFactory.")
    async with new_test_keyspace(manager, TABLETS) as ks:
        # It is the same on any node that runs the statement, also the last.
        hosts = {host.address: host for host in cql.cluster.metadata.all_hosts()}
        for name, address in (('t1', a), ('t2', d)):
            warning = await warning_of(cql, f'CREATE TABLE {ks}.{name} (p int PRIMARY KEY) WITH {PITR}', hosts[address])
            assert general in warning and different.format(f'{ks}.{name}') in warning
            assert not_encrypted.format(f'{ks}.{name}') in warning
            assert 'could not be checked' not in warning

        # All the nodes read this key from the same file, because they are on the
        # same computer.
        encryption = cql_map({'key_provider': KeyProvider.local.value, 'secret_key_file': f'{tmpdir}/shared'})
        warning = await warning_of(cql, f'CREATE TABLE {ks}.t3 (p int PRIMARY KEY) WITH {PITR} AND scylla_encryption_options = {encryption}', hosts[a])
        assert general in warning and "don't have the same" not in warning

        # Alternator has no warnings, so it's only in the log.
        alternator = get_alternator(a).meta.client
        log = await manager.server_open_log(servers[0].server_id)
        table = 'alternator_table'
        await asyncio.to_thread(alternator.create_table, TableName=table, BillingMode='PAY_PER_REQUEST',
                                KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
                                AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}])
        mark = await log.mark()
        await asyncio.to_thread(alternator.update_continuous_backups, TableName=table,
                                PointInTimeRecoverySpecification={'PointInTimeRecoveryEnabled': True})
        assert await log.grep(f"don't have the same key for alternator_{table}.{table}: ", from_mark=mark)

        await manager.server_stop_gracefully(servers[2].server_id)
        await manager.server_not_sees_other_server(a, c)
        warning = await warning_of(cql, f'ALTER TABLE {ks}.t3 WITH {PITR}', hosts[a])
        assert f'The keys of these nodes could not be checked: {c}.' in warning
        await manager.server_start(servers[2].server_id)
        for server in servers:
            log = await manager.server_open_log(server.server_id)
            for key in keys:
                assert not await log.grep(key.replace('+', '[+]'))
                assert not await log.grep(base64.b64decode(key).hex())


# Check that a node without user_info_encryption, unlike the others, is noticed
# also after continuous backup was enabled, and also if the key isn't in a local
# file: such a node backs up in plain text. The leader of group0 writes this to
# its log and shows it in a metric, until the configuration is fixed.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_node_without_user_info_encryption(manager: ScyllaClusterManager, s3_storage: Storage, tmpdir, suite_log_dir, scylla_binary) -> None:
    async with make_key_provider_factory(KeyProvider.azure, tmpdir, suite_log_dir, scylla_binary) as azure:
        hosts = azure.configuration_parameters() | FAST_SCHEDULER
        encryption = {'user_info_encryption': {'enabled': True} | azure.additional_cf_options()}
        [a] = await add_servers(manager, s3_storage, ['r1'], config=hosts | encryption)
        cql = manager.get_cql()

        async def wait_for_differences(count: int) -> None:
            async def found():
                return True if sum([await get_metric(manager, s, 'encryption_differences') for s in await manager.running_servers()]) == count else None
            await wait_for(found, time.time() + 60, period=0.05)

        async with new_test_keyspace(manager, TABLETS) as ks:
            await cql.run_async(f'CREATE TABLE {ks}.t (p int PRIMARY KEY) WITH {PITR}')
            log = await manager.server_open_log(a.server_id)
            await ensure_group0_leader_on(manager, a)
            [b] = await add_servers(manager, s3_storage, ['r1'], config=hosts)
            await wait_for_differences(1)
            different = (f"The nodes don't have the same user_info_encryption for {ks}.t: {b.ip_addr} doesn't have it enabled, so what it backs up "
                         f"isn't encrypted, {a.ip_addr} uses AzureKeyProviderFactory [(]azure_host = {azure.azure_host}[)][.]")
            assert await log.grep(f"The nodes don't encrypt the tables .*{different}")

            await manager.server_update_config(b.server_id, 'user_info_encryption', encryption['user_info_encryption'])
            await manager.server_restart(b.server_id)
            await wait_for_differences(0)
            assert await log.grep('All the nodes encrypt the tables with continuous backup in the same way now')
