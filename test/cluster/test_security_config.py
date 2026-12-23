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


CERTIFICATE = {'certificate': 'conf/scylla.crt', 'keyfile': 'conf/scylla.key'}


@pytest.mark.parametrize('config, expected_error', [
    ({'server_encryption_options': {'internode_encryption': 'ALL', **CERTIFICATE}},
     'invalid internode_encryption in server_encryption_options'),
    ({'server_encryption_options': {'internode_encryption': 'all', 'require_client_auth': 'yes', **CERTIFICATE}},
     'invalid require_client_auth in server_encryption_options'),
    ({'client_encryption_options': {'enabled': 'yes', **CERTIFICATE}},
     'invalid enabled in client_encryption_options'),
    ({'client_encryption_options': {'enabled': True, 'require_client_auth': 'on', **CERTIFICATE}},
     'invalid require_client_auth in client_encryption_options'),
    ({'alternator_https_port': 8043, 'alternator_encryption_options': {'require_client_auth': 'yes', **CERTIFICATE}},
     'invalid require_client_auth in alternator_encryption_options'),
    # A key without a value made the node ignore the whole map, including "enabled".
    ({'client_encryption_options': {'enabled': True, 'truststore': None, **CERTIFICATE}},
     'invalid client_encryption_options'),
    ({'client_encryption_options': {'enabled': True, 'cipher_suites': ['TLS_AES_256_GCM_SHA384'], **CERTIFICATE}},
     'invalid client_encryption_options'),
    ({'server_encryption_options': {'internode_encryption': 'yes', **CERTIFICATE}},
     'invalid internode_encryption in server_encryption_options'),
    # The TLS port also listens without internode_encryption, if there is a certificate.
    ({'server_encryption_options': {'require_client_auth': 'on', **CERTIFICATE}},
     'invalid require_client_auth in server_encryption_options'),
    ({'client_encryption_options': {'enabled': 'on', **CERTIFICATE}},
     'invalid enabled in client_encryption_options'),
    ({'client_encryption_options': {'enabled': True, 'require_client_auth': 'required', **CERTIFICATE}},
     'invalid require_client_auth in client_encryption_options'),
    ({'alternator_https_port_proxy_protocol': 8043, 'alternator_encryption_options': {'require_client_auth': 'yes', **CERTIFICATE}},
     'invalid require_client_auth in alternator_encryption_options'),
])
async def test_invalid_tls_option_refuses_to_start(manager: ScyllaClusterManager, config: dict[str, Any], expected_error: str) -> None:
    """
    Reproduces SCYLLADB-7675: the node started without the TLS protection and, except for a
    map it can't read, logged nothing about it.
    """
    await manager.server_add(config=config, connect_driver=False, expected_error=f'Refusing to start with an {expected_error}')


async def test_invalid_tls_option_on_the_command_line_refuses_to_start(manager: ScyllaClusterManager) -> None:
    """The command line is checked too."""
    await manager.server_add(cmdline=['--client-encryption-options', 'enabled=yes'], connect_driver=False,
                             expected_error='Refusing to start with an invalid enabled in client_encryption_options')


async def test_accepted_tls_option_spellings(manager: ScyllaClusterManager) -> None:
    """The spellings that already worked as intended still start the node. An unknown key is only logged."""
    server = await manager.server_add(config={
        'server_encryption_options': {'internode_encryption': 'None', 'require_client_auth': 'off', **CERTIFICATE},
        'client_encryption_options': {'enabled': False, 'require_client_auth': 'yes'},
        'alternator_https_port': 8043,
        'alternator_write_isolation': 'always',
        'alternator_encryption_options': {'require_client_auth': 'Optional', 'trust_store': 'x', **CERTIFICATE},
    })
    log = await manager.server_open_log(server.server_id)
    assert await log.grep('Unknown key trust_store in alternator_encryption_options is ignored')
    assert len(await log.grep('Unknown key .* in .*_encryption_options')) == 1


@pytest.mark.parametrize('server_options, client_options', [
    ({'internode_encryption': 'all', 'require_client_auth': 'TRUE'}, {'enabled': 'True'}),
    ({'internode_encryption': 'dc', 'require_client_auth': '1'}, {'enabled': '1', 'require_client_auth': 'off'}),
    ({'internode_encryption': 'rack', 'require_client_auth': 'False'}, {'enabled': 'no'}),
    ({'internode_encryption': 'transitional', 'require_client_auth': 'Optional'}, {'enabled': 'n'}),
    ({'internode_encryption': 'none'}, {'enabled': '0'}),
    ({'internode_encryption': 'no'}, {'enabled': ''}),
])
async def test_accepted_tls_option_values(manager: ScyllaClusterManager, server_options: dict[str, str], client_options: dict[str, str]) -> None:
    """Every accepted value still starts the node, which serves CQL with or without TLS as asked."""
    server = await manager.server_add(config={
        'server_encryption_options': {**server_options, **CERTIFICATE},
        'client_encryption_options': {**client_options, **CERTIFICATE},
    }, connect_driver=False)
    mode = 'encrypted' if client_options['enabled'] in ('True', '1') else 'unencrypted'
    log = await manager.server_open_log(server.server_id)
    await log.wait_for(rf'Starting listening for CQL clients on .* \({mode}, ', timeout=60)


async def test_require_client_auth_without_tls_is_ignored(manager: ScyllaClusterManager) -> None:
    """A value without an effect must not fail an upgrade."""
    await manager.server_add(config={
        'server_encryption_options': {'require_client_auth': 'yes'},
        'alternator_encryption_options': {'require_client_auth': 'yes'},
    })
