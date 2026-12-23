#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""
A security option with an unusable value must not silently leave the node unprotected.
"""

import pathlib
from typing import Any

import pytest

from test.pylib.scylla_cluster_manager import ScyllaClusterManager

LOCAL_KEY_ENCRYPTION = {
    'enabled': True,
    'cipher_algorithm': 'AES/CBC/PKCS5Padding',
    'secret_key_strength': 128,
    'key_provider': 'LocalFileSystemKeyProviderFactory',
}


@pytest.mark.parametrize('option, value', [
    ('authenticator', 'NoSuchAuthenticator'),
    ('authenticator', 'passwordauthenticator'),
    ('authenticator', 'SaslauthdAuthenticator'),
    ('authenticator', ['PasswordAuthenticator']),
    ('authorizer', 'cassandraauthorizer'),
    ('alternator_enforce_authorization', 'ture'),
    # A key without a value made the node ignore the whole map, including "enabled".
    ('system_info_encryption', {**LOCAL_KEY_ENCRYPTION, 'kms_host': None}),
    ('user_info_encryption', {**LOCAL_KEY_ENCRYPTION, 'kms_host': None}),
])
async def test_invalid_security_option_refuses_to_start(manager: ScyllaClusterManager, option: str, value: Any) -> None:
    """
    Reproduces SCYLLADB-7693: the node logged an error and started with the default of the
    option: no authentication, no authorization or no encryption at rest.
    """
    await manager.server_add(config={option: value}, expected_error=f'Refusing to start with an invalid {option}')


async def test_invalid_auth_option_on_reload_keeps_the_current_value(manager: ScyllaClusterManager) -> None:
    """
    An invalid value in a configuration reload must not stop the node, turn off the protection,
    or hide the changes of other options in the same reload.
    """
    server = await manager.server_add(config={'alternator_enforce_authorization': 'yes'})
    log = await manager.server_open_log(server.server_id)
    mark = await log.mark()
    await manager.server_update_config(server.server_id, config_options={
        'alternator_enforce_authorization': 'ture',
        'alternator_warn_authorization': True,
    })
    await log.wait_for('completed re-reading configuration file', from_mark=mark, timeout=60)
    assert await manager.api.get_config(server.ip_addr, 'alternator_enforce_authorization') is True
    assert await manager.api.get_config(server.ip_addr, 'alternator_warn_authorization') is True


async def test_security_option_without_a_value_is_logged(manager: ScyllaClusterManager) -> None:
    """An option without a value has always meant the default, so the node starts, but not silently."""
    server = await manager.server_add(config={'authorizer': None, 'client_encryption_options': None})
    log = await manager.server_open_log(server.server_id)
    for option in 'authorizer', 'client_encryption_options':
        assert await log.grep(f'Option {option} has no value')


async def test_valid_encryption_at_rest_options(manager: ScyllaClusterManager, tmp_path: pathlib.Path) -> None:
    """Control: the same maps without the empty key start the node with encryption at rest."""
    server = await manager.server_add(config={
        'system_key_directory': str(tmp_path),
        'system_info_encryption': LOCAL_KEY_ENCRYPTION,
        'user_info_encryption': {**LOCAL_KEY_ENCRYPTION, 'secret_key_file': str(tmp_path / 'user_key')},
    })
    log = await manager.server_open_log(server.server_id)
    assert await log.grep('Adding system info encryption')
    assert await log.grep('Adding user info encryption')
