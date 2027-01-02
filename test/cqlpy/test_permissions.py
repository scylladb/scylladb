# Copyright 2021-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

#############################################################################
# Tests for managing permissions
#############################################################################

import pytest
import re
import time
from . import rest_api
from cassandra.protocol import SyntaxException, InvalidRequest, Unauthorized, ConfigurationException
from cassandra.query import BatchStatement, BatchType
from .util import new_test_table, new_function, new_aggregate, new_user, new_session, new_test_keyspace, unique_name, new_type, new_materialized_view, is_scylla, cql_session, clients_table, new_secondary_index
from contextlib import contextmanager
from test.pylib.skip_types import skip_env

# Figure out which keyspace contains the roles table (its location changed
# across different releases of Scylla and Cassandra)
def get_roles_table(cql):
    for ks in ['system', 'system_auth_v2', 'system_auth']:
        try:
            t = ks + '.roles'
            cql.execute(f'SELECT * FROM {t}')
            # If we're still here, the SELECT didn't fail
            return t
        except:
            pass
    pytest.fail("Couldn't find roles table")

# Test that granting permissions to various resources works for the default user.
# This case does not include functions, because due to differences in implementation
# the tests will diverge between Scylla and Cassandra (e.g. there's no common language)
# to create a user-defined function in.
# DESCRIBE on a specific ROLE allows listing its permissions. Cassandra added
# it in version 4.1 (CASSANDRA-16902), although its documentation still
# lists DESCRIBE only for ALL ROLES. Scylla added it in SCYLLADB-5232.
def test_grant_applicable_data_and_role_permissions(cql, test_keyspace):
    schema = "a int primary key"
    user = "cassandra"
    with new_test_table(cql, test_keyspace, schema) as table:
        # EXECUTE is not listed, as it only applies to functions, which aren't covered in this test case
        all_permissions = set(['create', 'alter', 'drop', 'select', 'modify', 'authorize', 'describe'])
        applicable_permissions = {
            'all keyspaces': ['create', 'alter', 'drop', 'select', 'modify', 'authorize'],
            f'keyspace {test_keyspace}': ['create', 'alter', 'drop', 'select', 'modify', 'authorize'],
            f'table {table}': ['alter', 'drop', 'select', 'modify', 'authorize'],
            'all roles': ['create', 'alter', 'drop', 'authorize', 'describe'],
            f'role {user}': ['alter', 'drop', 'authorize', 'describe'],
        }
        # The permissions granted directly to the user before the test (LIST
        # also lists those which it inherits from other roles), and the
        # permissions the test grants, as (resource, permission) pairs, where
        # the resource is written like LIST PERMISSIONS lists it, e.g.,
        # "<keyspace ks>"
        permissions_before = {(r.resource, r.permission) for r in cql.execute(f"LIST ALL PERMISSIONS OF {user}")
                              if r.role == user}
        granted = {(f"<{resource}>", permission.upper())
                   for resource, permissions in applicable_permissions.items() for permission in permissions}
        try:
            for resource, permissions in applicable_permissions.items():
                # Applicable permissions can be legally granted
                for permission in permissions:
                    cql.execute(f"GRANT {permission} ON {resource} TO {user}")
                # Only applicable permissions can be granted - nonsensical combinations
                # are refused with an error
                for permission in all_permissions.difference(set(permissions)):
                    with pytest.raises((InvalidRequest, SyntaxException), match="support.*permissions"):
                        cql.execute(f"GRANT {permission} ON {resource} TO {user}")
        finally:
            # Revoke the permissions this test granted, because other tests
            # using the same server may list the permissions - and listing
            # the permissions on a role also lists those on all roles.
            for resource, permission in granted - permissions_before:
                cql.execute(f"REVOKE {permission} ON {resource[1:-1]} FROM {user}")

# Test that only SELECT, MODIFY and AUTHORIZE can be granted on ALL OBJECT
# STORAGE, a resource which Cassandra does not have, and that GRANT ALL grants
# all three.
def test_grant_object_storage_permissions(cql, scylla_only):
    with new_user(cql) as username:
        for permission in ['create', 'alter', 'drop', 'describe', 'execute']:
            with pytest.raises((InvalidRequest, SyntaxException), match="support.*permissions"):
                cql.execute(f"GRANT {permission} ON ALL OBJECT STORAGE TO {username}")
        cql.execute(f"GRANT ALL ON ALL OBJECT STORAGE TO {username}")
        rows = cql.execute(f"LIST ALL PERMISSIONS OF {username}")
        assert {(row.resource, row.permission) for row in rows} == {('<all object storage>', 'SELECT'), ('<all object storage>', 'MODIFY'), ('<all object storage>', 'AUTHORIZE')}
        cql.execute(f"REVOKE MODIFY ON ALL OBJECT STORAGE FROM {username}")
        rows = cql.execute(f"LIST ALL PERMISSIONS ON ALL OBJECT STORAGE OF {username}")
        assert {(row.resource, row.permission) for row in rows} == {('<all object storage>', 'SELECT'), ('<all object storage>', 'AUTHORIZE')}


def eventually_authorized(fun, timeout_s=10):
    for i in range(timeout_s * 10):
        try:
            return fun()
        except Unauthorized as e:
            time.sleep(0.1)
    return fun()

def eventually_unauthorized(fun, timeout_s=10):
    for i in range(timeout_s * 10):
        try:
            fun()
            time.sleep(0.1)
        except Unauthorized as e:
            return
    try:
        fun()
        pytest.fail(f"Function {fun} was not refused as unauthorized")
    except Unauthorized as e:
        return

# Some tests can't use eventually_authorized/unauthorized() because they
# need to check that GRANT or REVOKE does not change the behavior, so can't
# wait for it to change. So these tests need a way to make sure that the
# old permissions are no longer cached. These tests can use this function.
def ensure_updated_permissions(cql):
    if is_scylla(cql):
        rest_api.post_request(cql, "authorization_cache/reset")
    else:
        time.sleep(4)

def grant(cql, permission, resource, username):
    cql.execute(f"GRANT {permission} ON {resource} TO {username}")

def revoke(cql, permission, resource, username):
    cql.execute(f"REVOKE {permission} ON {resource} FROM {username}")

# Helper function for checking that given `function` can only be executed
# with given `permission` granted, and returns an unauthorized error
# with the `permission` revoked.
def check_enforced(cql, username, permission, resource, function):
    eventually_unauthorized(function)
    grant(cql, permission, resource, username)
    eventually_authorized(function)
    revoke(cql, permission, resource, username)
    eventually_unauthorized(function)

# A user with DESCRIBE permission on a specific role can list that role's
# permissions, but not the permissions of other roles. The creator of a role
# gets this permission automatically (see the translated Cassandra test
# cassandra_authorizer_test.py::testListPermissionsOfChildByParent), but here
# we check a DESCRIBE permission which was explicitly granted.
# Reproduces SCYLLADB-5232.
def test_describe_permission_on_role(cql):
    with new_user(cql) as user, new_user(cql) as role1, new_user(cql) as role2:
        grant(cql, 'DESCRIBE', f'ROLE {role1}', user)
        with new_session(cql, user) as session:
            session.execute(f'LIST ALL PERMISSIONS OF {role1}')
            with pytest.raises(Unauthorized):
                session.execute(f'LIST ALL PERMISSIONS OF {role2}')
            with pytest.raises(Unauthorized):
                session.execute('LIST ALL PERMISSIONS')
            # DESCRIBE on a specific role is not enough for LIST ROLES OF
            # it, which requires DESCRIBE on all roles.
            with pytest.raises(Unauthorized):
                session.execute(f'LIST ROLES OF {role1}')

# A user with DESCRIBE permission on all roles can list the permissions of
# any role, and of everyone.
# Reproduces SCYLLADB-5232.
def test_describe_permission_on_all_roles(cql):
    with new_user(cql) as user, new_user(cql) as role1:
        grant(cql, 'DESCRIBE', 'ALL ROLES', user)
        with new_session(cql, user) as session:
            session.execute(f'LIST ALL PERMISSIONS OF {role1}')
            session.execute('LIST ALL PERMISSIONS')
            session.execute(f'LIST ROLES OF {role1}')

# The creator of a role gets DESCRIBE permission on it, so it can list the
# role's permissions - but not the roles granted to it (LIST ROLES OF), which
# requires DESCRIBE on all roles.
# Reproduces SCYLLADB-5232.
def test_role_creator_describe_permission(cql):
    with new_user(cql) as parent:
        grant(cql, 'CREATE', 'ALL ROLES', parent)
        child = unique_name()
        with new_session(cql, parent) as session:
            session.execute(f'CREATE ROLE {child}')
            try:
                session.execute(f'LIST ALL PERMISSIONS OF {child}')
                with pytest.raises(Unauthorized):
                    session.execute(f'LIST ROLES OF {child}')
            finally:
                cql.execute(f'DROP ROLE {child}')

# A user without AUTHORIZE permission on a resource can list its own
# permissions on the resource, but not everyone's permissions or those of
# another role - unless it has DESCRIBE permission on that role or on all
# roles, the same as for LIST PERMISSIONS without ON.
# Scylla, unlike Cassandra, also lets a user with AUTHORIZE permission on the
# resource list the permissions of all roles on it - see
# test_list_permissions_on_resource_with_authorize below.
# Reproduces SCYLLADB-5331.
def test_list_permissions_on_resource(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'p int PRIMARY KEY') as table, new_user(cql) as user, new_user(cql) as describer, new_user(cql) as other:
        grant(cql, 'SELECT', table, user)
        grant(cql, 'SELECT', table, other)
        grant(cql, 'DESCRIBE', f'ROLE {other}', describer)
        with new_session(cql, user) as session:
            session.execute(f'LIST ALL PERMISSIONS ON {table} OF {user}')
            with pytest.raises(Unauthorized):
                session.execute(f'LIST ALL PERMISSIONS ON {table}')
            with pytest.raises(Unauthorized):
                session.execute(f'LIST ALL PERMISSIONS ON {table} OF {other}')
        with new_session(cql, describer) as session:
            session.execute(f'LIST ALL PERMISSIONS ON {table} OF {other}')

# A user with AUTHORIZE permission on a resource can grant and revoke any
# role's permissions on it, so Scylla also lets it list all roles' permissions
# on that resource (LIST PERMISSIONS ON). This includes the creator of a table,
# which automatically gets all permissions on it, and a user with all
# permissions on the table's keyspace. Such a user sees only the permissions it
# could revoke, so the table's creator doesn't see the permissions on the
# keyspace, while a user with all permissions on the keyspace does.
# Cassandra doesn't allow any of this - it lets such a user list only its own
# permissions, like a user without AUTHORIZE (see
# test_list_permissions_on_resource above) - so this test is scylla_only.
# AUTHORIZE on a resource doesn't let a user list permissions on other
# resources, without ON, or OF a specific role (see
# test_list_permissions_on_resource_with_authorize_hides_membership).
# Reproduces SCYLLADB-5331.
def test_list_permissions_on_resource_with_authorize(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'p int PRIMARY KEY') as other_table, new_user(cql) as owner, new_user(cql) as ks_authorizer, new_user(cql) as other:
        grant(cql, 'CREATE', f'KEYSPACE {test_keyspace}', owner)
        grant(cql, 'ALL', f'KEYSPACE {test_keyspace}', ks_authorizer)
        grant(cql, 'MODIFY', f'KEYSPACE {test_keyspace}', other)
        ks_row = (other, f'<keyspace {test_keyspace}>', 'MODIFY')
        table = f'{test_keyspace}.{unique_name()}'
        with new_session(cql, owner) as session:
            session.execute(f'CREATE TABLE {table} (p int PRIMARY KEY)')
            try:
                session.execute(f'GRANT SELECT ON {table} TO {other}')
                table_row = (other, f'<table {table}>', 'SELECT')
                rows = [(r.role, r.resource, r.permission) for r in session.execute(f'LIST ALL PERMISSIONS ON {table}')]
                assert table_row in rows
                # The owner doesn't have AUTHORIZE on the keyspace, so it
                # doesn't see the permissions on it (see
                # test_list_permissions_on_resource_with_authorize_hides_unauthorized)
                assert ks_row not in rows
                with pytest.raises(Unauthorized):
                    session.execute(f'LIST ALL PERMISSIONS ON {table} OF {other}')
                with pytest.raises(Unauthorized):
                    session.execute(f'LIST ALL PERMISSIONS ON {other_table}')
                with pytest.raises(Unauthorized):
                    session.execute(f'LIST ALL PERMISSIONS OF {other}')
                with pytest.raises(Unauthorized):
                    session.execute('LIST ALL PERMISSIONS')
                # A user with all permissions on the keyspace sees the
                # permissions on both the table and the keyspace.
                with new_session(cql, ks_authorizer) as session2:
                    rows = [(r.role, r.resource, r.permission) for r in session2.execute(f'LIST ALL PERMISSIONS ON {table}')]
                    assert table_row in rows
                    assert ks_row in rows
            finally:
                cql.execute(f'DROP TABLE {table}')

# A user with AUTHORIZE only on a table must not see who has permissions on
# the table's keyspace. LIST PERMISSIONS ON a table normally also lists the
# permissions on the resources above it, such as its keyspace. Scylla lets a
# user with AUTHORIZE on the table list everyone's permissions on it (see
# test_list_permissions_on_resource_with_authorize), but leaves out those on
# resources it doesn't have AUTHORIZE on, while Cassandra refuses the listing
# altogether - so we accept both. Either way, the user can see all its own
# permissions, including those on the keyspace.
# Reproduces SCYLLADB-5331.
def test_list_permissions_on_resource_with_authorize_hides_unauthorized(cql, test_keyspace):
    with new_user(cql) as owner, new_user(cql) as other:
        grant(cql, 'CREATE', f'KEYSPACE {test_keyspace}', owner)
        grant(cql, 'MODIFY', f'KEYSPACE {test_keyspace}', other)
        table = f'{test_keyspace}.{unique_name()}'
        ks_row = (other, f'<keyspace {test_keyspace}>', 'MODIFY')
        def listing(session, stmt):
            return [(r.role, r.resource, r.permission) for r in session.execute(stmt)]
        with new_session(cql, owner) as session:
            session.execute(f'CREATE TABLE {table} (p int PRIMARY KEY)')
            try:
                session.execute(f'GRANT SELECT ON {table} TO {other}')
                for stmt in [f'LIST ALL PERMISSIONS ON {table}', f'LIST ALL PERMISSIONS ON {table} OF {other}']:
                    try:
                        assert ks_row not in listing(session, stmt)
                    except Unauthorized:
                        pass
                assert (owner, f'<keyspace {test_keyspace}>', 'CREATE') in listing(session, f'LIST ALL PERMISSIONS ON {table} OF {owner}')
            finally:
                cql.execute(f'DROP TABLE {table}')

# A user with AUTHORIZE on a table must not learn which roles another role
# inherits, since it may not LIST ROLES OF that role. LIST PERMISSIONS OF a
# role also lists the permissions of the roles it inherits, and the table's
# creator may grant permissions on its table to any role, so if it could list
# them OF any role, it could check whether any role is a member of any other.
# Cassandra refuses the listing, so we accept both that and leaving the
# inherited permissions out.
# Reproduces SCYLLADB-5331.
def test_list_permissions_on_resource_with_authorize_hides_membership(cql, test_keyspace):
    with new_user(cql) as owner, new_user(cql) as member, new_user(cql) as group:
        grant(cql, 'CREATE', f'KEYSPACE {test_keyspace}', owner)
        cql.execute(f'GRANT {group} TO {member}')
        table = f'{test_keyspace}.{unique_name()}'
        with new_session(cql, owner) as session:
            session.execute(f'CREATE TABLE {table} (p int PRIMARY KEY)')
            try:
                session.execute(f'GRANT SELECT ON {table} TO {group}')
                with pytest.raises(Unauthorized):
                    session.execute(f'LIST ROLES OF {member}')
                try:
                    rows = [(r.role, r.resource, r.permission) for r in session.execute(f'LIST ALL PERMISSIONS ON {table} OF {member}')]
                    assert (group, f'<table {table}>', 'SELECT') not in rows
                except Unauthorized:
                    pass
            finally:
                cql.execute(f'DROP TABLE {table}')

# A user with AUTHORIZE on a table may list everyone's permissions on it, but
# sees only the permissions it could revoke. Revoking a permission requires
# that permission too, so a user with only AUTHORIZE must not see another
# role's SELECT on the table. Cassandra refuses the listing, so we accept
# both.
# Reproduces SCYLLADB-5331.
def test_list_permissions_on_resource_with_only_authorize(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'p int PRIMARY KEY') as table, new_user(cql) as delegate, new_user(cql) as other:
        grant(cql, 'AUTHORIZE', table, delegate)
        grant(cql, 'SELECT', table, other)
        with new_session(cql, delegate) as session:
            with pytest.raises(Unauthorized):
                session.execute(f'REVOKE SELECT ON {table} FROM {other}')
            try:
                rows = [(r.role, r.resource, r.permission) for r in session.execute(f'LIST ALL PERMISSIONS ON {table}')]
                assert (other, f'<table {table}>', 'SELECT') not in rows
            except Unauthorized:
                pass

# A user who may not view a role must not be able to find out whether it
# exists: LIST PERMISSIONS ON ROLE for a role which doesn't exist must fail
# the same way as for an existing role the user may not view. A superuser
# still gets a "doesn't exist" error. The translated Cassandra test
# cassandra_authorizer_test.py::testListDoesNotLeakRoleExistenceToUnauthorizedUsers
# checks the same for LIST ROLES OF and LIST PERMISSIONS OF.
# Cassandra had the same bug, CASSANDRA-21560, which is already fixed, but
# the Cassandra releases we test against (5.0.9, 6.0-alpha2) don't have the
# fix yet and fail this test, so it is marked cassandra_bug. Future Cassandra
# releases will pass it.
# Reproduces SCYLLADB-5233.
def test_list_permissions_on_nonexistent_role(cql, cassandra_bug):
    nonexistent_role = unique_name()
    with new_user(cql) as user, new_user(cql) as other:
        with new_session(cql, user) as session:
            for role in [nonexistent_role, other]:
                with pytest.raises(Unauthorized):
                    session.execute(f'LIST ALL PERMISSIONS ON ROLE {role}')
        with pytest.raises(InvalidRequest, match='exist'):
            cql.execute(f'LIST ALL PERMISSIONS ON ROLE {nonexistent_role}')

# Any user may list its own permissions on any resource, including ON ROLE r
# for any role r, so the result must not tell it whether r exists: For a role
# which doesn't exist, the listing is empty, the same as for an existing role
# on which the user has no permissions. Cassandra 5.0.9 and 6.0-alpha2 report
# that the role doesn't exist, and so does Cassandra's current source even
# with the CASSANDRA-21560 fix - this is CASSANDRA-21768 - so this test is
# marked cassandra_bug.
# Reproduces SCYLLADB-5233.
def test_list_permissions_on_nonexistent_role_of_self(cql, cassandra_bug):
    nonexistent_role = unique_name()
    with new_user(cql) as user, new_user(cql) as other:
        with new_session(cql, user) as session:
            for role in [nonexistent_role, other]:
                assert list(session.execute(f'LIST ALL PERMISSIONS ON ROLE {role} OF {user}')) == []

# A user who may view all roles (has DESCRIBE on all roles), even if it isn't
# a superuser, gets a "doesn't exist" error when listing the roles or the
# permissions of a role which doesn't exist.
def test_list_nonexistent_role_with_describe(cql):
    nonexistent_role = unique_name()
    with new_user(cql) as user:
        grant(cql, 'DESCRIBE', 'ALL ROLES', user)
        with new_session(cql, user) as session:
            for stmt in [f'LIST ROLES OF {nonexistent_role}', f'LIST ALL PERMISSIONS OF {nonexistent_role}']:
                with pytest.raises(InvalidRequest, match='exist'):
                    session.execute(stmt)

# A user who may not grant or revoke permissions on a role must not be able to
# find out whether the role exists: GRANT and REVOKE ... ON ROLE of a role
# which doesn't exist must fail the same way as for an existing role on which
# the user doesn't have AUTHORIZE permission. A superuser still gets a
# "doesn't exist" error.
# Reproduces SCYLLADB-5332.
def test_grant_on_nonexistent_role(cql):
    nonexistent_role = unique_name()
    with new_user(cql) as user, new_user(cql) as other:
        with new_session(cql, user) as session:
            for role in [nonexistent_role, other]:
                with pytest.raises(Unauthorized):
                    session.execute(f'GRANT ALTER ON ROLE {role} TO {user}')
                with pytest.raises(Unauthorized):
                    session.execute(f'REVOKE ALTER ON ROLE {role} FROM {user}')
        with pytest.raises(InvalidRequest, match='exist'):
            cql.execute(f'GRANT ALTER ON ROLE {nonexistent_role} TO {user}')

def test_user_displays_as_authenticated(cql):
    with new_session(cql, "cassandra") as user_session_1:
        with new_session(cql, "cassandra") as user_session_2:
            with new_session(cql, "cassandra") as user_session_3:
                # Every opened session should create around 5 connections,
                # so we'll have 3x5=15 opened connections,
                # and we expect that their status will be READY,
                # but, on rare occasions, it may happen that
                # the connection's status is still stuck at ESTABLISHED or AUTHENTICATING,
                # and we must handle this case as well,
                # so we simply sleep and retry later.
                # We only check connections authenticated as "cassandra", which
                # include our sessions': another client's connection may never
                # authenticate, and stay ESTABLISHED forever.
                for retry in range(0, 5):
                    res = user_session_1.execute(f"SELECT connection_stage, username FROM {clients_table(cql)}")
                    # Cassandra uses lowercase stage names, Scylla uppercase.
                    stages = [r.connection_stage.upper() for r in res if r.username == 'cassandra']
                    if all([stage == "READY" for stage in stages]):
                        return
                    else:
                        time.sleep(2)
                assert False

# Test that data permissions can be granted and revoked, and that they're effective
def test_grant_revoke_data_permissions(cql, test_keyspace):
    with new_user(cql) as username:
        with new_session(cql, username) as user_session:
            ks = unique_name()
            # Permissions on all keyspaces
            def create_keyspace_idempotent():
                user_session.execute(f"CREATE KEYSPACE IF NOT EXISTS {ks} WITH REPLICATION = {{ 'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1 }}")
                user_session.execute(f"DROP KEYSPACE IF EXISTS {ks}")
            check_enforced(cql, username, permission='CREATE', resource='ALL KEYSPACES', function=create_keyspace_idempotent)
            # Permissions for a specific keyspace
            with new_test_keyspace(cql, "WITH REPLICATION = { 'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1 }") as keyspace:
                t = unique_name()
                def create_table_idempotent():
                    user_session.execute(f"CREATE TABLE IF NOT EXISTS {keyspace}.{t}(id int primary key)")
                    cql.execute(f"DROP TABLE IF EXISTS {keyspace}.{t}")
                eventually_unauthorized(create_table_idempotent)
                grant(cql, 'CREATE', f'KEYSPACE {keyspace}', username)
                eventually_authorized(create_table_idempotent)
                cql.execute(f"CREATE TABLE {keyspace}.{t}(id int primary key)")
                # Permissions for a specific table
                check_enforced(cql, username, permission='ALTER', resource=f'{keyspace}.{t}',
                        function=lambda: user_session.execute(f"ALTER TABLE {keyspace}.{t} WITH comment = 'hey'"))
                check_enforced(cql, username, permission='SELECT', resource=f'{keyspace}.{t}',
                        function=lambda: user_session.execute(f"SELECT * FROM {keyspace}.{t}"))
                check_enforced(cql, username, permission='MODIFY', resource=f'{keyspace}.{t}',
                        function=lambda: user_session.execute(f"INSERT INTO {keyspace}.{t}(id) VALUES (42)"))
                cql.execute(f"DROP TABLE {keyspace}.{t}")
                revoke(cql, 'CREATE', f'KEYSPACE {keyspace}', username)
                eventually_unauthorized(create_table_idempotent)

                def drop_table_idempotent():
                    user_session.execute(f"DROP TABLE IF EXISTS {keyspace}.{t}")
                    cql.execute(f"CREATE TABLE IF NOT EXISTS {keyspace}.{t}(id int primary key)")

                cql.execute(f"CREATE TABLE {keyspace}.{t}(id int primary key)")
                check_enforced(cql, username, permission='DROP', resource=f'KEYSPACE {keyspace}', function=drop_table_idempotent)
                cql.execute(f"DROP TABLE {keyspace}.{t}")

                # CREATE permission on all keyspaces also implies creating any tables in any keyspace
                check_enforced(cql, username, permission='CREATE', resource='ALL KEYSPACES', function=create_table_idempotent)
                # Same for DROP
                cql.execute(f"CREATE TABLE IF NOT EXISTS {keyspace}.{t}(id int primary key)")
                check_enforced(cql, username, permission='DROP', resource='ALL KEYSPACES', function=drop_table_idempotent)

# Test that permissions for user-defined functions are serialized in a Cassandra-compatible way
def test_udf_permissions_serialization(cql, has_java_udf):
    schema = "a int primary key"
    with new_test_keyspace(cql, "WITH REPLICATION = { 'class': 'NetworkTopologyStrategy', 'replication_factor': 1 }") as keyspace, new_user(cql) as user:
        with new_test_table(cql, keyspace, schema) as table:
            # Creating a bilingual function makes this test case work for both Scylla and Cassandra
            div_body_lua = "(b bigint, i int) CALLED ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return b//i'"
            div_body_java = "(b bigint, i int) CALLED ON NULL INPUT RETURNS bigint LANGUAGE java AS 'return b/i;'"
            div_body = div_body_java if has_java_udf else div_body_lua
            with new_function(cql, keyspace, div_body) as div_fun:
                applicable_permissions = {
                    'all functions': ['create', 'alter', 'drop', 'authorize', 'execute'],
                    f'all functions in keyspace {keyspace}': ['create', 'alter', 'drop', 'authorize', 'execute'],
                    f'function {keyspace}.{div_fun}(bigint, int)': ['alter', 'drop', 'authorize', 'execute'],
                }
                for resource, permissions in applicable_permissions.items():
                    # Applicable permissions can be legally granted
                    for permission in permissions:
                        cql.execute(f"GRANT {permission} ON {resource} TO {user}")

                # Scylla moved its auth tables from the system_auth keyspace,
                # where Cassandra keeps them, to the system keyspace.
                auth_ks = 'system' if is_scylla(cql) else 'system_auth'
                permissions = {row.resource: row.permissions for row in cql.execute(f"SELECT * FROM {auth_ks}.role_permissions WHERE role = '{user}'")}
                assert permissions['functions'] == set(['ALTER', 'AUTHORIZE', 'CREATE', 'DROP', 'EXECUTE'])
                assert permissions[f'functions/{keyspace}'] == set(['ALTER', 'AUTHORIZE', 'CREATE', 'DROP', 'EXECUTE'])
                assert permissions[f'functions/{keyspace}/{div_fun}[org.apache.cassandra.db.marshal.LongType^org.apache.cassandra.db.marshal.Int32Type]'] == set(['ALTER', 'AUTHORIZE', 'DROP', 'EXECUTE'])

                resources_with_execute = [row.resource for row in cql.execute(f"LIST EXECUTE OF {user}")]
                assert '<all functions>' in resources_with_execute
                assert f'<all functions in {keyspace}>' in resources_with_execute
                assert f'<function {keyspace}.{div_fun}(bigint, int)>' in resources_with_execute

# Test that names that require quoting (e.g. due to having nonorthodox characters)
# are properly handled, with right permissions granted.
# Cassandra doesn't quote names properly, so the test fails
def test_udf_permissions_quoted_names(cassandra_bug, cql, has_java_udf):
    udt_name = f'"{unique_name()}weird_udt[t^t]a^b^[]"'
    schema = f"a frozen<{udt_name}> primary key"
    with new_test_keyspace(cql, "WITH REPLICATION = { 'class': 'NetworkTopologyStrategy', 'replication_factor': 1 }") as keyspace:
        with new_type(cql, keyspace, "(a text, b int)", udt_name) as udt, new_test_table(cql, keyspace, schema) as table:
            fun_body_lua = f"(i {udt}) CALLED ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return 42;'"
            fun_body_java = f"(i {udt}) CALLED ON NULL INPUT RETURNS bigint LANGUAGE java AS 'return 42;'"
            fun_body = fun_body_java if has_java_udf else fun_body_lua
            with new_function(cql, keyspace, fun_body, f'"{unique_name()}weird[name1^name2]x^y"') as weird_fun:
                with new_user(cql) as username:
                    with new_session(cql, username) as user_session:
                        grant(cql, 'EXECUTE', f'FUNCTION {keyspace}.{weird_fun}({udt})', username)
                        grant(cql, 'SELECT', table, username)
                        cql.execute(f"INSERT INTO {table}(a) VALUES ({{a:'hello', b:42}})")

                        assert list([r[0] for r in user_session.execute(f"SELECT {keyspace}.{weird_fun}(a) FROM {table}")]) == [42]

                        resources_with_execute = [row.resource for row in cql.execute(f"LIST EXECUTE OF {username}")]
                        assert f'<function {keyspace}.{weird_fun}(frozen<{udt_name}>)>' in resources_with_execute

                        revoke(cql, 'EXECUTE', f'FUNCTION {keyspace}.{weird_fun}({udt})', username)
                        check_enforced(cql, username, 'EXECUTE', f'FUNCTION {keyspace}.{weird_fun}({udt})',
                                lambda: user_session.execute(f"SELECT {keyspace}.{weird_fun}(a) FROM {table}"))

# Test that dropping a function without specifying its signature works with the DROP permission if there's only
# one function with the given name, and that it fails if there are multiple functions with the same name,
# regardless of the permissions of the user.
# If the signature is specified, test that the permission check is performed as usual.
# This test is marked cassandra_bug because it exposes a small error-path
# bug in Cassandra: When trying to drop an overloaded function without
# specifying which overload is intended, this error should be reported,
# regardless of whether some of the overloads have or don't have drop
# permissions. Cassandra erroneously reports the unrelated missing permissions.
# Reported to Cassandra as CASSANDRA-19005.
def test_drop_udf_with_same_name(cql, cassandra_bug, has_java_udf):
    with new_test_keyspace(cql, "WITH REPLICATION = { 'class': 'NetworkTopologyStrategy', 'replication_factor': 1 }") as keyspace:
        body1_lua = "(i int) CALLED ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return 42;'"
        body1_java = "(i int) CALLED ON NULL INPUT RETURNS bigint LANGUAGE java AS 'return 42L;'"
        body2_lua = "(i int, j int) CALLED ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return 42;'"
        body2_java = "(i int, j int) CALLED ON NULL INPUT RETURNS bigint LANGUAGE java AS 'return 42L;'"
        body1 = body1_java if has_java_udf else body1_lua
        body2 = body2_java if has_java_udf else body2_lua
        fun = "fun43"
        cql.execute(f"CREATE FUNCTION {keyspace}.{fun}{body1}")
        cql.execute(f"CREATE FUNCTION {keyspace}.{fun}{body2}")
        with new_user(cql) as username:
            with new_session(cql, username) as user_session:
                grant(cql, 'DROP', f'FUNCTION {keyspace}.{fun}(int)', username)
                # When trying to drop a function without a signature but
                # there is more than one function with that name, we should
                # get an InvalidRequest, as is confirmed by the test
                # test_udf.py::test_drop_udf_with_same_name.
                # Cassandra fails here because it has a bug: It decided to
                # complain about the true (but irrelevant) fact that one of
                # the two functions doesn't have drop permissions and throws
                # Unauthorized instead of InvalidRequest.
                with pytest.raises(InvalidRequest):
                    user_session.execute(f"DROP FUNCTION {keyspace}.{fun}")
                eventually_unauthorized(lambda: user_session.execute(f"DROP FUNCTION {keyspace}.{fun}(int, int)"))
                grant(cql, 'DROP', f'FUNCTION {keyspace}.{fun}(int, int)', username)
                with pytest.raises(InvalidRequest):
                    user_session.execute(f"DROP FUNCTION {keyspace}.{fun}")
                eventually_authorized(lambda: user_session.execute(f"DROP FUNCTION {keyspace}.{fun}(int)"))
                eventually_authorized(lambda: user_session.execute(f"DROP FUNCTION {keyspace}.{fun}"))

# Test that permissions set for user-defined functions are enforced
# Tests for ALTER are separate, because they are qualified as cassandra_bug
def test_grant_revoke_udf_permissions(cql, has_java_udf):
    schema = "a int primary key, b list<int>"
    with new_test_keyspace(cql, "WITH REPLICATION = { 'class': 'NetworkTopologyStrategy', 'replication_factor': 1 }") as keyspace:
        with new_test_table(cql, keyspace, schema) as table:
            fun_body_lua = "(i int, l list<int>) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return 42;'"
            fun_body_java = "(i int, l list<int>) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return 42;'"
            fun_body = fun_body_java if has_java_udf else fun_body_lua
            with new_user(cql) as username:
                with new_session(cql, username) as user_session:
                    fun = "fun42"

                    def create_function_idempotent():
                        user_session.execute(f"CREATE FUNCTION IF NOT EXISTS {keyspace}.{fun} {fun_body}")
                        cql.execute(f"DROP FUNCTION IF EXISTS {keyspace}.{fun}(int, list<int>)")
                    check_enforced(cql, username, permission='CREATE', resource=f'all functions in keyspace {keyspace}',
                            function=create_function_idempotent)
                    check_enforced(cql, username, permission='CREATE', resource='all functions',
                            function=create_function_idempotent)

                    def drop_function_idempotent():
                        user_session.execute(f"DROP FUNCTION IF EXISTS {keyspace}.{fun}(int, list<int>)")
                        cql.execute(f"CREATE FUNCTION IF NOT EXISTS {keyspace}.{fun} {fun_body}")
                    for resource in [f'function {keyspace}.{fun}(int, list<int>)', f'all functions in keyspace {keyspace}', 'all functions']:
                        check_enforced(cql, username, permission='DROP', resource=resource, function=drop_function_idempotent)

                    grant(cql, 'SELECT', table, username)
                    for resource in [f'function {keyspace}.{fun}(int, list<int>)', f'all functions in keyspace {keyspace}', 'all functions']:
                        check_enforced(cql, username, permission='EXECUTE', resource=resource,
                                function=lambda: user_session.execute(f"SELECT {keyspace}.{fun}(a, b) FROM {table}"))

                    grant(cql, 'EXECUTE', 'ALL FUNCTIONS', username)
                    def grant_idempotent():
                        grant(user_session, 'EXECUTE', f'function {keyspace}.{fun}(int, list<int>)', 'cassandra')
                        revoke(cql, 'EXECUTE', f'function {keyspace}.{fun}(int, list<int>)', 'cassandra')
                    for resource in [f'function {keyspace}.{fun}(int, list<int>)', f'all functions in keyspace {keyspace}', 'all functions']:
                        check_enforced(cql, username, permission='AUTHORIZE', resource=resource, function=grant_idempotent)

# This test case is artificially extracted from the one above,
# because it's qualified as cassandra_bug - the documentation quotes that ALTER is needed on
# functions if the definition is replaced (CREATE OR REPLACE FUNCTION (...)),
# and yet it's not enforced
def test_grant_revoke_alter_udf_permissions(cassandra_bug, cql, has_java_udf):
    schema = "a int primary key"
    with new_test_keyspace(cql, "WITH REPLICATION = { 'class': 'NetworkTopologyStrategy', 'replication_factor': 1 }") as keyspace:
        with new_test_table(cql, keyspace, schema) as table:
            fun_body_lua = "(i int) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return 42;'"
            fun_body_java = "(i int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return 42;'"
            fun_body = fun_body_java if has_java_udf else fun_body_lua
            with new_user(cql) as username:
                with new_session(cql, username) as user_session:
                    fun = "fun42"

                    grant(cql, 'ALTER', 'ALL FUNCTIONS', username)
                    check_enforced(cql, username, permission='CREATE', resource=f'all functions in keyspace {keyspace}',
                            function=lambda: user_session.execute(f"CREATE OR REPLACE FUNCTION {keyspace}.{fun} {fun_body}"))
                    check_enforced(cql, username, permission='CREATE', resource='all functions',
                            function=lambda: user_session.execute(f"CREATE OR REPLACE FUNCTION {keyspace}.{fun} {fun_body}"))
                    revoke(cql, 'ALTER', 'ALL FUNCTIONS', username)

                    grant(cql, 'CREATE', 'ALL FUNCTIONS', username)
                    check_enforced(cql, username, permission='ALTER', resource=f'all functions in keyspace {keyspace}',
                            function=lambda: user_session.execute(f"CREATE OR REPLACE FUNCTION {keyspace}.{fun} {fun_body}"))
                    check_enforced(cql, username, permission='ALTER', resource='all functions',
                            function=lambda: user_session.execute(f"CREATE OR REPLACE FUNCTION {keyspace}.{fun} {fun_body}"))
                    check_enforced(cql, username, permission='ALTER', resource=f'FUNCTION {keyspace}.{fun}(int)',
                            function=lambda: user_session.execute(f"CREATE OR REPLACE FUNCTION {keyspace}.{fun} {fun_body}"))

# Test that granting permissions on non-existent UDFs fails
# This test is marked cassandra_bug because it exposes a small error-path
# bug in their parser CASSANDRA-19006 (see comment below).
def test_grant_perms_on_nonexistent_udf(cql, cassandra_bug, has_java_udf):
    keyspace = "ks"
    fun_name = "fun42"
    with new_user(cql) as username:
        grant(cql, 'EXECUTE', 'ALL FUNCTIONS', username)
        revoke(cql, 'EXECUTE', 'ALL FUNCTIONS', username)
        with pytest.raises(InvalidRequest):
            grant(cql, 'EXECUTE', f'ALL FUNCTIONS IN KEYSPACE {keyspace}', username)
        # When the keyspace is non-existent, Scylla returns InvalidRequest
        # and Cassandra returns ConfigurationException. Let's allow both.
        with pytest.raises((InvalidRequest, ConfigurationException)):
            grant(cql, 'EXECUTE', f'FUNCTION {keyspace}.{fun_name}(int)', username)
        cql.execute(f"CREATE KEYSPACE IF NOT EXISTS {keyspace} WITH REPLICATION = {{ 'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1 }}")
        grant(cql, 'EXECUTE', f'ALL FUNCTIONS IN KEYSPACE {keyspace}', username)
        revoke(cql, 'EXECUTE', f'ALL FUNCTIONS IN KEYSPACE {keyspace}', username)
        # When the keyspace exists, but the function doesn't, we should
        # return an InvalidRequest, complaining that "function ks.fun42(int)>
        # doesn't exist.". Cassandra has a bug here - CASSANDRA-19006 - it
        # returns a SyntaxException with the message "NoSuchElementException
        # No value present", suggesting a bug in their parser.
        with pytest.raises(InvalidRequest):
            grant(cql, 'EXECUTE', f'FUNCTION {keyspace}.{fun_name}(int)', username)

        fun_body_lua = "(i int) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return 42;'"
        fun_body_java = "(i int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return 42;'"
        fun_body = fun_body_java if has_java_udf else fun_body_lua
        with new_function(cql, keyspace, fun_body, fun_name):
            grant(cql, 'EXECUTE', f'FUNCTION {keyspace}.{fun_name}(int)', username)
        cql.execute(f"DROP KEYSPACE IF EXISTS {keyspace}")

# Test that permissions for user-defined aggregates are also enforced.
# scylla_only, because Lua is used as the target language
def test_grant_revoke_uda_permissions(scylla_only, cql):
    schema = 'id bigint primary key'
    with new_test_keyspace(cql, "WITH REPLICATION = { 'class': 'NetworkTopologyStrategy', 'replication_factor': 1 }") as keyspace:
        with new_test_table(cql, keyspace, schema) as table:
            for i in range(8):
                cql.execute(f"INSERT INTO {table} (id) VALUES ({10**i})")
            avg_partial_body = "(state tuple<bigint, bigint>, val bigint) CALLED ON NULL INPUT RETURNS tuple<bigint, bigint> LANGUAGE lua AS 'return {state[1] + val, state[2] + 1}'"
            div_body = "(state tuple<bigint, bigint>) CALLED ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return state[1]//state[2]'"
            with new_function(cql, keyspace, avg_partial_body) as avg_partial, new_function(cql, keyspace, div_body) as div_fun:
                custom_avg_body = f"(bigint) SFUNC {avg_partial} STYPE tuple<bigint, bigint> FINALFUNC {div_fun} INITCOND (0,0)"
                with new_user(cql) as username:
                    with new_session(cql, username) as user_session:
                        custom_avg = "custom_avg"
                        def create_aggr_idempotent():
                            user_session.execute(f"CREATE AGGREGATE IF NOT EXISTS {keyspace}.{custom_avg} {custom_avg_body}")
                            cql.execute(f"DROP AGGREGATE IF EXISTS {keyspace}.{custom_avg}(bigint)")
                        grant(cql, 'EXECUTE', f'function {keyspace}.{avg_partial}(tuple<bigint, bigint>, bigint)', username)
                        grant(cql, 'EXECUTE', f'function {keyspace}.{div_fun}(tuple<bigint, bigint>)', username)
                        check_enforced(cql, username, permission='CREATE', resource=f'all functions in keyspace {keyspace}',
                                function=create_aggr_idempotent)
                        check_enforced(cql, username, permission='CREATE', resource='all functions',
                                function=create_aggr_idempotent)

                        grant(cql, 'CREATE', 'ALL FUNCTIONS', username)
                        check_enforced(cql, username, permission='ALTER', resource=f'all functions in keyspace {keyspace}',
                                function=lambda: user_session.execute(f"CREATE OR REPLACE AGGREGATE {keyspace}.{custom_avg} {custom_avg_body}"))
                        check_enforced(cql, username, permission='ALTER', resource='all functions',
                                function=lambda: user_session.execute(f"CREATE OR REPLACE AGGREGATE {keyspace}.{custom_avg} {custom_avg_body}"))

                        grant(cql, 'SELECT', table, username)
                        for resource in [f'function {keyspace}.{custom_avg}(bigint)', f'all functions in keyspace {keyspace}', 'all functions']:
                            check_enforced(cql, username, permission='EXECUTE', resource=resource,
                                    function=lambda: user_session.execute(f"SELECT {keyspace}.{custom_avg}(id) FROM {table}"))

                        def drop_aggr_idempotent():
                            user_session.execute(f"DROP AGGREGATE IF EXISTS {keyspace}.{custom_avg}(bigint)")
                            cql.execute(f"CREATE AGGREGATE IF NOT EXISTS {keyspace}.{custom_avg} {custom_avg_body}")
                        for resource in [f'function {keyspace}.{custom_avg}(bigint)', f'all functions in keyspace {keyspace}', 'all functions']:
                            check_enforced(cql, username, permission='DROP', resource=resource, function=drop_aggr_idempotent)

                        grant(cql, 'EXECUTE', 'ALL FUNCTIONS', username)
                        def grant_idempotent():
                            grant(user_session, 'EXECUTE', f'function {keyspace}.{custom_avg}(bigint)', 'cassandra')
                            revoke(cql, 'EXECUTE', f'function {keyspace}.{custom_avg}(bigint)', 'cassandra')
                        for resource in [f'function {keyspace}.{custom_avg}(bigint)', f'all functions in keyspace {keyspace}', 'all functions']:
                            check_enforced(cql, username, permission='AUTHORIZE', resource=resource, function=grant_idempotent)

                        cql.execute(f"DROP AGGREGATE IF EXISTS {keyspace}.{custom_avg}(bigint)")

# Test that EXECUTE permission on each individual UDA sub-function (SFUNC,
# FINALFUNC, REDUCEFUNC) is checked at SELECT time. If the user lacks
# EXECUTE on any one of them the query must be rejected.
# Reproduces SCYLLADB-1756.
@pytest.mark.parametrize("missing_func", ["sfunc", "finalfunc", "reducefunc"])
def test_uda_subfunc_permission_enforced(cql, missing_func, has_java_udf):
    # REDUCEFUNC is a Scylla extension; skip on Cassandra.
    if missing_func == "reducefunc" and not is_scylla(cql):
        skip_env("REDUCEFUNC is a Scylla extension")

    schema = 'id bigint primary key, v bigint'
    with new_test_keyspace(cql, "WITH REPLICATION = { 'class': 'NetworkTopologyStrategy', 'replication_factor': 1 }") as keyspace:
        with new_test_table(cql, keyspace, schema) as table:
            # Choose the UDF language depending on the backend.
            if has_java_udf:
                acc_body = "(a bigint, b bigint) RETURNS NULL ON NULL INPUT RETURNS bigint LANGUAGE java AS 'return a+b;'"
                red_body = "(a bigint, b bigint) RETURNS NULL ON NULL INPUT RETURNS bigint LANGUAGE java AS 'return a+b;'"
                fin_body = "(a bigint) CALLED ON NULL INPUT RETURNS bigint LANGUAGE java AS 'return a;'"
            else:
                acc_body = "(a bigint, b bigint) RETURNS NULL ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return a+b'"
                red_body = "(a bigint, b bigint) RETURNS NULL ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return a+b'"
                fin_body = "(a bigint) CALLED ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return a'"

            with new_function(cql, keyspace, acc_body) as acc, \
                 new_function(cql, keyspace, fin_body) as fin:
                if missing_func == "reducefunc":
                    with new_function(cql, keyspace, red_body) as red:
                        aggr_body = f"(bigint) SFUNC {acc} STYPE bigint REDUCEFUNC {red} FINALFUNC {fin} INITCOND 0"
                        with new_aggregate(cql, keyspace, aggr_body) as my_sum:
                            _check_uda_subfunc_permission(cql, keyspace, table, my_sum, acc, fin, red, missing_func)
                else:
                    aggr_body = f"(bigint) SFUNC {acc} STYPE bigint FINALFUNC {fin} INITCOND 0"
                    with new_aggregate(cql, keyspace, aggr_body) as my_sum:
                        _check_uda_subfunc_permission(cql, keyspace, table, my_sum, acc, fin, None, missing_func)

def _check_uda_subfunc_permission(cql, keyspace, table, my_sum, acc, fin, red, missing_func):
    """Grant EXECUTE on every sub-function except *missing_func* and assert the SELECT is rejected."""
    func_map = {
        "sfunc":      (acc, f'function {keyspace}.{acc}(bigint, bigint)'),
        "finalfunc":  (fin, f'function {keyspace}.{fin}(bigint)'),
    }
    if red is not None:
        func_map["reducefunc"] = (red, f'function {keyspace}.{red}(bigint, bigint)')

    with new_user(cql) as username:
        with new_session(cql, username) as user_session:
            grant(cql, 'SELECT', table, username)
            grant(cql, 'EXECUTE', f'function {keyspace}.{my_sum}(bigint)', username)
            # Grant EXECUTE on every sub-function except the one under test.
            for name, (_func, resource) in func_map.items():
                if name != missing_func:
                    grant(cql, 'EXECUTE', resource, username)
            # Without EXECUTE on the missing sub-function the SELECT must fail.
            _func, resource = func_map[missing_func]
            check_enforced(cql, username,
                    permission='EXECUTE',
                    resource=resource,
                    function=lambda: user_session.execute(f"SELECT {keyspace}.{my_sum}(v) FROM {table}"))

# Test that permissions for user-defined functions created on top of user-defined types work
def test_udf_permissions_with_udt(cql, has_java_udf):
    with new_test_keyspace(cql, "WITH REPLICATION = { 'class': 'NetworkTopologyStrategy', 'replication_factor': 1 }") as keyspace:
        with new_type(cql, keyspace, '(v int)') as udt:
            schema = f"a frozen<{udt}> primary key"
            with new_test_table(cql, keyspace, schema) as table:
                fun_body_lua = f"(i {udt}) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return 42;'"
                fun_body_java = f"(i {udt}) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return 42;'"
                fun_body = fun_body_java if has_java_udf else fun_body_lua
                with new_user(cql) as username:
                    with new_session(cql, username) as user_session:
                        with new_function(cql, keyspace, fun_body) as fun:
                            cql.execute(f"INSERT INTO {table}(a) VALUES ((7))")
                            grant(cql, 'SELECT', table, username)
                            grant(cql, 'EXECUTE', f'FUNCTION {keyspace}.{fun}({udt})', username)
                            user_session.execute(f'SELECT {keyspace}.{fun}(a) FROM {table}')

# Test that permissions on user-defined functions with no arguments work
def test_udf_permissions_no_args(cql, has_java_udf):
    with new_test_keyspace(cql, "WITH REPLICATION = { 'class': 'NetworkTopologyStrategy', 'replication_factor': 1 }") as keyspace:
        with new_test_table(cql, keyspace, schema="a int primary key") as table, new_user(cql) as username:
            with new_session(cql, username) as user_session:
                fun_body_lua = f"() CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return 42;'"
                fun_body_java = f"() CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return 42;'"
                fun_body = fun_body_java if has_java_udf else fun_body_lua
                with new_function(cql, keyspace, fun_body) as fun:
                    grant(cql, 'SELECT', table, username)
                    check_enforced(cql, username, permission='EXECUTE', resource=f'function {keyspace}.{fun}()',
                            function=lambda: user_session.execute(f'SELECT {keyspace}.{fun}() FROM {table}'))
                    with pytest.raises(SyntaxException):
                        nonexistent_func = unique_name()
                        user_session.execute(f'GRANT SELECT ON FUNCTION {keyspace}.{nonexistent_func}() TO cassandra')

# Test that the create permission can't be granted on a single function. Similarly to how we handle Roles and Tables,
# we do not allow permissions on non-existent Functions, so the CREATE permission on a specific function is meaningless,
# because granting it would only be allowed if the function was already created before.
# Reproduces #13822
def test_create_on_single_function(cql, has_java_udf):
    schema = "a int primary key"
    user = "cassandra"
    with new_test_keyspace(cql, "WITH REPLICATION = { 'class': 'NetworkTopologyStrategy', 'replication_factor': 1 }") as keyspace:
        with new_test_table(cql, keyspace, schema) as table:
            fun_body_lua = f"(a int, b int) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return a + b;'"
            fun_body_java = f"(a int, b int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return a + b;'"
            fun_body = fun_body_java if has_java_udf else fun_body_lua
            with new_function(cql, keyspace, fun_body) as fun:
                with pytest.raises(SyntaxException):
                    grant(cql, 'CREATE', f'FUNCTION {keyspace}.{fun}(int, int)', user)

# Test that user can be granted permissions to change the password for a superuser. This behavior matches Cassandra's.
# Reproduces ScyllaDB OSS #14277
def test_grant_all_allows_superuser_password_change(cql):
    with new_user(cql) as username:
        with new_user(cql, with_superuser_privileges=True) as superuser:
            grant(cql, 'ALTER', 'ALL ROLES', username)
            with new_session(cql, username) as user_session:
                user_session.execute(f"ALTER ROLE {superuser} WITH PASSWORD = '{superuser}2'")

# Reproduces https://github.com/scylladb/scylla-enterprise/issues/5210,
# i.e. a CVE reported for Cassandra https://www.cve.org/CVERecord?id=CVE-2025-23015,
def test_non_superuser_with_modify_all_keyspaces_permissions_cannot_modify_system_keyspaces(cql, test_keyspace):
    roles_table = get_roles_table(cql)
    with new_user(cql) as username:
        with new_session(cql, username) as user_session:
            with new_test_table(cql, test_keyspace, "a int, PRIMARY KEY (a)") as ks_cf:
                # a non-superuser CANNOT modify any random table in any random keyspace
                eventually_unauthorized(lambda: user_session.execute(f"INSERT INTO {ks_cf} (a) VALUES (1)"))
                # unless we grant him a MODIFY permission to ALL KEYSPACES
                grant(cql, 'MODIFY', 'ALL KEYSPACES', username)
                # with which he can now MODIFY it
                eventually_authorized(lambda: user_session.execute(f"INSERT INTO {ks_cf} (a) VALUES (1)"))

                # but even an authenticated non-superuser with MODIFY on ALL KEYSPACES permissions
                # cannot update system tables, especially elevate itself to a superuser
                eventually_unauthorized(lambda: user_session.execute(f"UPDATE {roles_table} SET is_superuser = True WHERE role = '{username}'"))

                # but an authenticated superuser user can update system tables
                # (note that `cql` is a session for the already authenticated "cassandra" superuser)
                cql.execute(f"UPDATE {roles_table} SET is_superuser = True WHERE role = '{username}'")

# Test that permissions on a table are not granted to a user as a creator if the table already exists when the user
# tries to create it. Reproduces GHSA-ww5v-p45p-3vhq
def test_create_on_existing_table(cql):
    schema = "a int primary key"
    with new_user(cql) as username:
        with new_session(cql, username) as user_session:
            with new_test_keyspace(cql, "WITH REPLICATION = { 'class': 'NetworkTopologyStrategy', 'replication_factor': 1 }") as keyspace:
                grant(cql, 'CREATE', f"KEYSPACE {keyspace}", username)
                # Wait until the CREATE permission appears in the permissions cache
                ensure_updated_permissions(cql)
                with new_test_table(cql, keyspace, schema) as table:
                    def ensure_all_table_permissions_unauthorized(user_session):
                        def ensure_unauthorized(fun):
                            try:
                                fun()
                                pytest.fail(f"Function {fun} was not refused as unauthorized")
                            except Unauthorized:
                                pass
                        ensure_unauthorized(lambda: user_session.execute(f"ALTER TABLE {table} WITH comment = 'hey'"))
                        ensure_unauthorized(lambda: user_session.execute(f"SELECT * FROM {table}"))
                        ensure_unauthorized(lambda: user_session.execute(f"INSERT INTO {table}(a) VALUES (42)"))
                        ensure_unauthorized(lambda: user_session.execute(f"DROP TABLE {table}"))
                        # Grant the SELECT permission to the user so that the GRANT SELECT TO cassandra below only requires
                        # the missing AUTHORIZE permission. Wait until the permissions cache registers the SELECT permission,
                        # and then revoke it after confirming the user doesn't have the AUTHORIZE permission.
                        grant(cql, 'SELECT', table, username)
                        ensure_updated_permissions(cql)
                        rest_api.post_request(cql, "authorization_cache/reset")
                        ensure_unauthorized(lambda: user_session.execute(f"GRANT SELECT ON {table} TO cassandra"))
                        revoke(cql, 'SELECT', table, username)

                    ensure_all_table_permissions_unauthorized(user_session)
                    try:
                        user_session.execute(f"CREATE TABLE {table}(a int primary key)")
                    except:
                        pass
                    # As a result of the CREATE query, user could be granted invalid permissions but they may still be not
                    # visible in the permissions cache. Sleep until permissions cache is refreshed.
                    ensure_updated_permissions(cql)
                    ensure_all_table_permissions_unauthorized(user_session)
                    user_session.execute(f"CREATE TABLE IF NOT EXISTS {table}(a int primary key)")
                    ensure_updated_permissions(cql)
                    ensure_all_table_permissions_unauthorized(user_session)

# Test that native functions permissions are always implicitly granted.
# every user with SELECT permission for a table should be able to use
# the native functions (non UDF/UDA functions)
# ref: https://github.com/scylladb/scylladb/issues/16526
def test_native_functions_always_executable(cql):
    schema = "a int primary key"
    with new_test_keyspace(cql,"WITH REPLICATION = { 'class': 'NetworkTopologyStrategy', 'replication_factor': 1 }") as keyspace:
        with new_test_table(cql,keyspace,schema) as table:
            cql.execute(f'INSERT INTO {table}(a) VALUES(15)')
            cql.execute(f'INSERT INTO {table}(a) VALUES(3)')
            cql.execute(f'INSERT INTO {table}(a) VALUES(84)')
            with new_user(cql) as username:
                grant(cql, 'SELECT', table, username)
                with new_session(cql,username) as user_session:
                    assert list(user_session.execute(f"SELECT count(*) FROM {table}")) == [(3,)]
                    assert list(user_session.execute(f"SELECT max(a) FROM {table}")) == [(84,)]
                    assert list(user_session.execute(f"SELECT min(a) FROM {table}")) == [(3,)]
                    assert list(user_session.execute(f"SELECT sum(a) FROM {table}")) == [(102,)]

@contextmanager
def eventually_new_named_table(cql, table, schema, extra=""):
    eventually_authorized(lambda: cql.execute(f'CREATE TABLE {table} ({schema}) {extra}'))
    try:
        yield table
    finally:
        eventually_authorized(lambda: cql.execute(f'DROP TABLE {table}'))

# When a role has permissions to create a table, the role is given full
# access to the table it just created (we call this feature "auto-grant").
# The following tests check the auto-grant feature. The first test checks
# that the base table created by CREATE TABLE is usable by the role creating
# it. The second test is about the view created by CREATE MATERIALIZED VIEW
# being accessible. The third test is about newly created CDC being accessible.
def test_auto_grant_base(cql, test_keyspace):
    with new_user(cql) as username:
        # Grant username CREATE permissions on test_keyspace, but no other
        # permissions:
        grant(cql, 'CREATE', 'KEYSPACE ' + test_keyspace, username)
        with new_session(cql, username) as user_session:
            schema = "p int primary key"
            table = f'{test_keyspace}.{unique_name()}'
            with eventually_new_named_table(user_session, table, schema):
                # Check that the username was auto-granted SELECT permissions
                eventually_authorized(lambda: user_session.execute(f'SELECT * FROM {table}'))
                # Check that the username was auto-granted MODIFY permissions
                eventually_authorized(lambda: user_session.execute(f'INSERT INTO {table}(p) VALUES(42)'))
                # Check that the username was auto-granted ALTER permissions
                eventually_authorized(lambda: user_session.execute(f"ALTER TABLE {table} WITH comment = 'hey'"))
                # When this scope ends, table is dropped in user_session,
                # so we check that DROP permissions were auto-granted as well.

# Test that a role creating a materialized view is automatically granted
# permissions to read it.
def test_auto_grant_view(cql, test_keyspace):
    with new_user(cql) as username:
        # Grant username CREATE permissions on test_keyspace, but no other
        # permissions:
        grant(cql, 'CREATE', 'KEYSPACE ' + test_keyspace, username)
        with new_session(cql, username) as user_session:
            schema = "p int primary key, v int"
            table = f'{test_keyspace}.{unique_name()}'
            with eventually_new_named_table(user_session, table, schema):
                # Because username has CREATE permissions, it can also use
                # CREATE MATERIALIZED VIEW
                mv = f'{test_keyspace}.{unique_name()}'
                eventually_authorized(lambda: user_session.execute(f'CREATE MATERIALIZED VIEW {mv} AS SELECT * FROM {table} WHERE p IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, p)'))
                # Check that the username was auto-granted SELECT permissions
                # on the newly created materialized view:
                eventually_authorized(lambda: user_session.execute(f'SELECT * FROM {mv}'))
                # Check that the username was auto-granted ALTER permissions
                # on the materialized view
                eventually_authorized(lambda: user_session.execute(f"ALTER MATERIALIZED VIEW {mv} WITH comment = 'hey'"))
                # Check that the username was auto-granted DROP permissions
                # on the materialized view
                eventually_authorized(lambda: user_session.execute(f'DROP MATERIALIZED VIEW {mv}'))

# Test that a role creating CDC is automatically granted permissions to access
# the CDC log table.
# This test has two variants - cdc_on_create=True creates the table immediately
# with CDC enabled, while cdc_on_create=False creates a table first and only
# then enables CDC. Both should work.
# This is a scylla_only test because it tests the Scylla-only CDC feature.
# Reproduces #19798:
@pytest.mark.parametrize("cdc_on_create", [True, False])
def test_auto_grant_cdc(cql, test_keyspace, cdc_on_create, scylla_only):
    with new_user(cql) as username:
        # Grant username CREATE permissions on test_keyspace, but no other
        # permissions:
        grant(cql, 'CREATE', 'KEYSPACE ' + test_keyspace, username)
        with new_session(cql, username) as user_session:
            schema = "p int primary key"
            extra = "with cdc = {'enabled': true}"
            table = f'{test_keyspace}.{unique_name()}'
            with eventually_new_named_table(user_session, table, schema, extra if cdc_on_create else ''):
                # If cdc_on_create=False, we created the table without CDC
                # enabled and we'll enable it now. username should be allowed
                # to do it (it is auto-granted ALTER permissions on the table
                # it created)
                if not cdc_on_create:
                    eventually_authorized(lambda: user_session.execute(f'ALTER TABLE {table} {extra}'))
                # Check that the username was auto-granted SELECT permissions
                # on the newly created CDC log
                # Note: While this test is xfailing, we use a lower timeout
                # here to avoid a very slow failure. When the test begins
                # to pass, the timeout_s doesn't matter and can be removed.
                eventually_authorized(lambda: user_session.execute(f'SELECT * FROM {table}_scylla_cdc_log'), timeout_s=1)

# In the above tests we checked the "auto-grant" feature - where a user that
# creates table is automatically granted permissions on the new table, views
# and CDC logs it created. If auto-grant is implemented, it is also critical
# that auto-revoke is implemented - i.e., permissions are revoked when a
# table, view or CDC log is deleted. If we forget to do that, it is possible
# that a first user creates a table/view/cdc, deletes it, and when a second
# user reuses the same name, the first user wrongly gets permission to access
# the second user's data.
# The goal of the following tests is the check this auto-revoke feature.

def test_auto_revoke_base(cql, test_keyspace):
    with new_user(cql) as user1, new_user(cql) as user2:
        # Grant user1 and user2 CREATE permissions on test_keyspace, but no
        # other permissions:
        grant(cql, 'CREATE', 'KEYSPACE ' + test_keyspace, user1)
        grant(cql, 'CREATE', 'KEYSPACE ' + test_keyspace, user2)
        with new_session(cql, user1) as user1_session, new_session(cql, user2) as user2_session:
            schema = "p int primary key"
            table = f'{test_keyspace}.{unique_name()}'
            with eventually_new_named_table(user1_session, table, schema):
                # A minimal check that auto-grant actually worked for user1,
                # user2 can't read the table.
                eventually_authorized(lambda: user1_session.execute(f'SELECT * FROM {table}'))
                eventually_unauthorized(lambda: user2_session.execute(f'SELECT * FROM {table}'))
            # At this point, table was deleted by user1, so user2 can create
            # a table with the same name "table".
            with eventually_new_named_table(user2_session, table, schema):
                # Now, permissions were auto-granted for user2, but user1
                # no longer has permissions on this table.
                eventually_authorized(lambda: user2_session.execute(f'SELECT * FROM {table}'))
                eventually_unauthorized(lambda: user1_session.execute(f'SELECT * FROM {table}'))

def test_auto_revoke_view(cql, test_keyspace):
    with new_user(cql) as user1, new_user(cql) as user2:
        # Grant user1 and user2 CREATE permissions on test_keyspace, but no
        # other permissions:
        grant(cql, 'CREATE', 'KEYSPACE ' + test_keyspace, user1)
        grant(cql, 'CREATE', 'KEYSPACE ' + test_keyspace, user2)
        with new_session(cql, user1) as user1_session, new_session(cql, user2) as user2_session:
            schema = "p int primary key, v int"
            mv = f'{test_keyspace}.{unique_name()}'
            table = f'{test_keyspace}.{unique_name()}'
            with eventually_new_named_table(user1_session, table, schema):
                # Create a view with a pre-chosen name mv as user1:
                eventually_authorized(lambda: user1_session.execute(f'CREATE MATERIALIZED VIEW {mv} AS SELECT * FROM {table} WHERE p IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, p)'))
                # user1 was auto-granted permissions to read this view, user2
                # was not:
                eventually_authorized(lambda: user1_session.execute(f'SELECT * FROM {mv}'))
                eventually_unauthorized(lambda: user2_session.execute(f'SELECT * FROM {mv}'))
                eventually_authorized(lambda: user1_session.execute(f'DROP MATERIALIZED VIEW {mv}'))
                # After user1 dropped the view with name mv, we let user2
                # create a different table but reuse the same view name mv.
                # We want to check that user1 no longer has permissions on
                # this view:
                table2 = f'{test_keyspace}.{unique_name()}'
                with eventually_new_named_table(user2_session, table2, schema):
                    eventually_authorized(lambda: user2_session.execute(f'CREATE MATERIALIZED VIEW {mv} AS SELECT * FROM {table2} WHERE p IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, p)'))
                    eventually_authorized(lambda: user2_session.execute(f'SELECT * FROM {mv}'))
                    eventually_unauthorized(lambda: user1_session.execute(f'SELECT * FROM {mv}'))
                    eventually_authorized(lambda: user2_session.execute(f'DROP MATERIALIZED VIEW {mv}'))

# This is a scylla_only test because it tests the Scylla-only CDC feature.
def test_auto_revoke_cdc(cql, test_keyspace, scylla_only):
    with new_user(cql) as user1, new_user(cql) as user2:
        # Grant user1 and user2 CREATE permissions on test_keyspace, but no
        # other permissions:
        grant(cql, 'CREATE', 'KEYSPACE ' + test_keyspace, user1)
        grant(cql, 'CREATE', 'KEYSPACE ' + test_keyspace, user2)
        with new_session(cql, user1) as user1_session, new_session(cql, user2) as user2_session:
            schema = "p int primary key"
            extra = "with cdc = {'enabled': true}"
            table = f'{test_keyspace}.{unique_name()}'
            with eventually_new_named_table(user1_session, table, schema, extra):
                pass
            # At this point, table was deleted by user1, so user2 can create
            # a table with the same name "table" (and a CDC log for it)
            with eventually_new_named_table(user2_session, table, schema, extra):
                # Now, permissions were auto-granted for user2, but user1
                # no longer has permissions on this table.
                eventually_authorized(lambda: user2_session.execute(f'SELECT * FROM {table}_scylla_cdc_log')) # Reproduces #19798
                eventually_unauthorized(lambda: user1_session.execute(f'SELECT * FROM {table}_scylla_cdc_log'))

# This test confirms that it is not possible to set separate permissions on a
# materialized view - rather, the SELECT statement checks the permissions of
# the base table instead of those on the view table. To make a view readable
# you need to give read permissions on the base table. Consequently, it is
# not possible to make different views of the same base table have different
# permissions. Reproduces #25800.
def test_view_permissions_from_base(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'a int primary key') as table:
        with new_materialized_view(cql, table, '*', 'a', 'a is not null') as mv:
            with new_user(cql) as username:
                with new_session(cql, username) as user_session:
                    # The new user will not have permissions to read either
                    # the base table or the view, since we haven't granted
                    # any permissions.
                    eventually_unauthorized(lambda: user_session.execute(f'SELECT * FROM {table}'), timeout_s=0)
                    eventually_unauthorized(lambda: user_session.execute(f'SELECT * FROM {mv}'), timeout_s=0)
                    # Try to grant SELECT permission on the
                    # *materialized view*. This operation is allowed
                    # (no error thrown, currently), but has NO EFFECT:
                    # the view is still unreadable for the user!
                    grant(cql, 'SELECT', mv, username)
                    ensure_updated_permissions(cql)
                    eventually_unauthorized(lambda: user_session.execute(f'SELECT * FROM {mv}'), timeout_s=0)
                    # Turns out that to make the view readable, we
                    # must grant SELECT permissions on the base table.
                    # If we do that, the view becomes readable:
                    grant(cql, 'SELECT', table, username)
                    eventually_authorized(lambda: user_session.execute(f'SELECT * FROM {mv}'))

# This test confirms that it is not possible to set separate permissions on a
# CDC log - rather, the SELECT statement checks the permissions of the base
# table instead of those on the CDC log table. To make a CDC log readable
# you need to give read permissions on the base table.
# Reproduces #19798 and #25800.
def test_cdc_permissions_from_base(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'a int primary key', "with cdc={'enabled':true}") as table:
        cdc_log = table + '_scylla_cdc_log'
        with new_user(cql) as username:
            with new_session(cql, username) as user_session:
                # The new user does not have permissions to read either the
                # base table or the CDC log, since we haven't granted it any
                # permissions.
                eventually_unauthorized(lambda: user_session.execute(f'SELECT * FROM {table}'), timeout_s=0)
                eventually_unauthorized(lambda: user_session.execute(f'SELECT * FROM {cdc_log}'), timeout_s=0)
                # Try to grant SELECT permission on the CDC log table. This
                # operation is allowed (no error thrown, currently), but has
                # no effect: the CDC log is still unreadable for the user!
                grant(cql, 'SELECT', cdc_log, username)
                ensure_updated_permissions(cql)
                eventually_unauthorized(lambda: user_session.execute(f'SELECT * FROM {cdc_log}'), timeout_s=0)
                # To make the CDC log really readable, we must grant SELECT
                # permissions on the *base* table. If we do that, the CDC log
                # becomes readable:
                grant(cql, 'SELECT', table, username)
                eventually_authorized(lambda: user_session.execute(f'SELECT * FROM {cdc_log}'))
                # Of course the base table became readable too:
                eventually_authorized(lambda: user_session.execute(f'SELECT * FROM {table}'))

# Test that an unprivileged user can read from *some* system tables, such
# as system_schema.tables, but cannot read from *other* system tables - most
# notably the system.roles table. Allowing unprivileged users to read from
# the roles table could have allowed them to read other users' salted hash
# keys (which can be used to brute-force the other users' passwords, and in
# Alternator - to directly log as those users!)
def test_select_system_table(cql):
    roles_table = get_roles_table(cql)

    with new_user(cql) as user1:
        with new_session(cql, user1) as user1_session:
            # user1 was not explicitly granted permissions for
            # system_schema.tables, but can still read it!
            # This white-listing of certain system tables that even an
            # unprivileged user can read happens in the function
            # service::client_state::has_access().
            eventually_authorized(lambda: user1_session.execute('SELECT * FROM system_schema.tables'))
            # But the system.roles table is NOT white-listed - it should be
            # unreadable to the unprivileged user, until explicitly granted
            # the permission to read it:
            eventually_unauthorized(lambda: user1_session.execute(f'SELECT * FROM {roles_table}'))
            grant(cql, 'SELECT', roles_table, user1)
            eventually_authorized(lambda: user1_session.execute(f'SELECT * FROM {roles_table}'))

# Test that EXECUTE permission is enforced for user-defined functions called
# in SELECT without FROM (a ScyllaDB CQL extension). The backing system.one_row
# table is readable by everyone, so only EXECUTE on the function is required
# (no SELECT grant on any table).
def test_udf_permissions_select_without_from(cql, scylla_only):
    with new_test_keyspace(cql, "WITH REPLICATION = { 'class': 'NetworkTopologyStrategy', 'replication_factor': 1 }") as keyspace:
        fun_body = "(i int) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return i + 1;'"
        with new_function(cql, keyspace, fun_body) as fun:
            with new_user(cql) as username:
                with new_session(cql, username) as user_session:
                    for resource in [f'function {keyspace}.{fun}(int)', f'all functions in keyspace {keyspace}', 'all functions']:
                        check_enforced(cql, username, permission='EXECUTE', resource=resource,
                                function=lambda: user_session.execute(f"SELECT {keyspace}.{fun}(1)"))

# Test that native functions (like now(), count()) do not require EXECUTE
# permission when used in SELECT without FROM.
def test_native_functions_select_without_from(cql, scylla_only):
    with new_user(cql) as username:
        with new_session(cql, username) as user_session:
            # A user with no special permissions should be able to call
            # native functions in SELECT without FROM.
            eventually_authorized(lambda: user_session.execute("SELECT now()"))

# Test that EXECUTE permission is enforced on all UDA sub-functions in
# SELECT without FROM, in particular on REDUCEFUNC, which is never invoked
# on this path but is part of the aggregate.
def test_uda_subfunc_permissions_select_without_from(cql, scylla_only):
    with new_test_keyspace(cql, "WITH REPLICATION = { 'class': 'NetworkTopologyStrategy', 'replication_factor': 1 }") as keyspace:
        acc_body = "(a bigint, b bigint) RETURNS NULL ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return a+b'"
        fin_body = "(a bigint) CALLED ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return a'"
        with new_function(cql, keyspace, acc_body) as acc, \
             new_function(cql, keyspace, acc_body) as red, \
             new_function(cql, keyspace, fin_body) as fin:
            aggr_body = f"(bigint) SFUNC {acc} STYPE bigint REDUCEFUNC {red} FINALFUNC {fin} INITCOND 0"
            with new_aggregate(cql, keyspace, aggr_body) as uda:
                with new_user(cql) as username:
                    with new_session(cql, username) as user_session:
                        # EXECUTE on the aggregate, SFUNC, and FINALFUNC, but
                        # not on REDUCEFUNC: the SELECT must be rejected.
                        grant(cql, 'EXECUTE', f'function {keyspace}.{uda}(bigint)', username)
                        grant(cql, 'EXECUTE', f'function {keyspace}.{acc}(bigint, bigint)', username)
                        grant(cql, 'EXECUTE', f'function {keyspace}.{fin}(bigint)', username)
                        def run():
                            user_session.execute(f"SELECT {keyspace}.{uda}(1)")
                        eventually_unauthorized(run)
                        grant(cql, 'EXECUTE', f'function {keyspace}.{red}(bigint, bigint)', username)
                        eventually_authorized(run)

# SELECT without FROM runs on the system.one_row virtual table, which must
# therefore be readable by every user without any grant (like system.local
# and system.peers) - also when read explicitly with a FROM clause.
def test_select_system_one_row_without_grants(cql, scylla_only):
    with new_user(cql) as username:
        with new_session(cql, username) as user_session:
            eventually_authorized(lambda: user_session.execute("SELECT * FROM system.one_row"))

# Reproducer for SCYLLADB-1221: a non-privileged user could bypass
# authorization by exploiting the BATCH prepared cache population bug.
# A failed BATCH execution was incorrectly populating the
# authorized_prepared_cache, allowing subsequent direct executions of
# the same prepared statement to skip the authorization check.
def test_batch_prepared_auth_cache_bypass(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, val text") as table:
        with new_user(cql) as username:
            with new_session(cql, username) as user_session:
                # The unprivileged user prepares an INSERT. Preparation itself
                # succeeds — authorization is checked at execution time.
                user_prepared = user_session.prepare(
                    f"INSERT INTO {table} (pk, val) VALUES (?, ?)")

                # Step 1: Verify direct execution is blocked (sanity check)
                with pytest.raises(Unauthorized):
                    user_session.execute(user_prepared, [42, "hacked"])

                # Step 2: Execute via BATCH — this must fail with Unauthorized,
                # but the bug causes the cache to be poisoned
                batch = BatchStatement(batch_type=BatchType.LOGGED)
                batch.add(user_prepared, [42, "hacked"])
                with pytest.raises(Unauthorized):
                    user_session.execute(batch)

                # Step 3: Now execute the same prepared statement directly
                # again. With the bug, the authorized_prepared_cache was
                # populated during the failed BATCH, so no auth check
                # happens and this succeeds.
                with pytest.raises(Unauthorized):
                    user_session.execute(user_prepared, [42, "hacked"])

# ============================================================================
# UDF permission tests (migrated from scylla-dtest auth_roles_test.py DTEST-12)
# These test the authorization system around user-defined functions and
# aggregates using Lua UDFs.
# ============================================================================

def lua_plus_one():
    return "(input int) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return input + 1'"

def lua_state_function():
    return "(a int, b int) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return (a or 0) + b'"

# Test that the creator of a UDF/UDA is automatically granted all permissions on it.
# NOTE: In Cassandra, the creator automatically gets all permissions (ALTER, DROP,
# AUTHORIZE, EXECUTE) on functions they create. Scylla currently does NOT auto-grant
# permissions on created functions (only on keyspaces and tables).
@pytest.mark.skip_bug(
    link="https://github.com/scylladb/scylladb/issues/13747",
    reason="Scylla does not auto-grant permissions on created functions (unlike Cassandra)",
)
def test_udf_creator_granted_all_permissions(cql, test_keyspace, scylla_only):
    with new_user(cql) as mike:
        grant(cql, 'CREATE', 'ALL KEYSPACES', mike)
        grant(cql, 'CREATE', 'ALL ROLES', mike)
        grant(cql, 'CREATE', 'ALL FUNCTIONS', mike)
        with new_session(cql, mike) as mike_session:
            ks = unique_name()
            mike_session.execute(f"CREATE KEYSPACE {ks} WITH replication = {{'class':'NetworkTopologyStrategy', 'replication_factor':1}}")
            try:
                mike_session.execute(f"CREATE TABLE {ks}.t1 (k int PRIMARY KEY, v int)")
                mike_session.execute(f"CREATE FUNCTION {ks}.state_func_1(a int, b int) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return (a or 0) + b'")
                ensure_updated_permissions(cql)
                mike_session.execute(f"CREATE AGGREGATE {ks}.simple_agg_1(int) SFUNC state_func_1 STYPE int INITCOND 0")

                ensure_updated_permissions(cql)
                # The creator should have all applicable permissions on the function and aggregate
                perms = {(str(r.role), str(r.resource), str(r.permission)) for r in cql.execute(f"LIST ALL PERMISSIONS OF {mike}")}
                func_resource = f"<function {ks}.state_func_1(int, int)>"
                agg_resource = f"<function {ks}.simple_agg_1(int)>"
                for resource in [func_resource, agg_resource]:
                    for perm in ['ALTER', 'DROP', 'AUTHORIZE', 'EXECUTE']:
                        assert (mike, resource, perm) in perms, f"Missing {perm} on {resource}"
            finally:
                mike_session.execute(f"DROP KEYSPACE IF EXISTS {ks}")

# Test GRANT/REVOKE of EXECUTE on specific functions, all functions in keyspace, and all functions
# Test that GRANT and REVOKE are idempotent for UDF permissions
def test_udf_grant_revoke_are_idempotent(cql, test_keyspace, scylla_only):
    with new_function(cql, test_keyspace, lua_plus_one(), args="int") as plus_one:
        func_resource = f'FUNCTION {test_keyspace}.{plus_one}(int)'
        with new_user(cql) as mike:
            grant(cql, 'EXECUTE', func_resource, mike)
            grant(cql, 'EXECUTE', func_resource, mike)
            ensure_updated_permissions(cql)
            perms = [(str(r.role), str(r.resource), str(r.permission)) for r in cql.execute(f"LIST ALL PERMISSIONS OF {mike}")]
            assert perms.count((mike, f"<function {test_keyspace}.{plus_one}(int)>", "EXECUTE")) == 1

            revoke(cql, 'EXECUTE', func_resource, mike)
            ensure_updated_permissions(cql)
            assert len(list(cql.execute(f"LIST ALL PERMISSIONS OF {mike}"))) == 0
            # revoking again should not error
            revoke(cql, 'EXECUTE', func_resource, mike)
            ensure_updated_permissions(cql)
            assert len(list(cql.execute(f"LIST ALL PERMISSIONS OF {mike}"))) == 0

# Test function resource permission hierarchy: function < keyspace < global
def test_udf_function_resource_hierarchy_permissions(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "k int PRIMARY KEY, v int") as table:
        cql.execute(f"INSERT INTO {table} (k, v) VALUES (1, 1)")
        with new_function(cql, test_keyspace, lua_plus_one(), args="int") as func_one:
            func_two_name = unique_name()
            cql.execute(f"CREATE FUNCTION {test_keyspace}.{func_two_name} (input int) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return input + 1'")
            try:
                with new_user(cql) as mike:
                    grant(cql, 'SELECT', table, mike)
                    with new_session(cql, mike) as mike_session:
                        select_one = f"SELECT k, v, {test_keyspace}.{func_one}(v) FROM {table} WHERE k = 1"
                        select_two = f"SELECT k, v, {test_keyspace}.{func_two_name}(v) FROM {table} WHERE k = 1"

                        # grant EXECUTE on only func_one
                        grant(cql, 'EXECUTE', f'FUNCTION {test_keyspace}.{func_one}(int)', mike)
                        ensure_updated_permissions(cql)
                        assert list(mike_session.execute(select_one))[0][2] == 2
                        with pytest.raises(Unauthorized):
                            mike_session.execute(select_two)

                        # grant on all functions in keyspace enables both
                        grant(cql, 'EXECUTE', f'ALL FUNCTIONS IN KEYSPACE {test_keyspace}', mike)
                        ensure_updated_permissions(cql)
                        assert list(mike_session.execute(select_one))[0][2] == 2
                        assert list(mike_session.execute(select_two))[0][2] == 2

                        # revoke keyspace-level, function-specific still works
                        revoke(cql, 'EXECUTE', f'ALL FUNCTIONS IN KEYSPACE {test_keyspace}', mike)
                        ensure_updated_permissions(cql)
                        assert list(mike_session.execute(select_one))[0][2] == 2
                        with pytest.raises(Unauthorized):
                            mike_session.execute(select_two)
            finally:
                cql.execute(f"DROP FUNCTION IF EXISTS {test_keyspace}.{func_two_name}(int)")

# Test UDF permission validation: CREATE, ALTER, DROP, AUTHORIZE, EXECUTE
def test_udf_permissions_validation(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "k int PRIMARY KEY, v int") as table:
        with new_function(cql, test_keyspace, lua_plus_one(), args="int") as plus_one:
            with new_user(cql) as mike:
                with new_session(cql, mike) as mike_session:
                    func_resource = f'FUNCTION {test_keyspace}.{plus_one}(int)'

                    # Can't replace without ALTER (Scylla also requires CREATE)
                    replace_cql = f"CREATE OR REPLACE FUNCTION {test_keyspace}.{plus_one} (input int) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return input + 1'"
                    with pytest.raises(Unauthorized):
                        mike_session.execute(replace_cql)
                    grant(cql, 'ALTER', func_resource, mike)
                    grant(cql, 'CREATE', f'ALL FUNCTIONS IN KEYSPACE {test_keyspace}', mike)
                    ensure_updated_permissions(cql)
                    mike_session.execute(replace_cql)

                    # Can't grant EXECUTE without AUTHORIZE
                    role1 = unique_name()
                    cql.execute(f"CREATE ROLE {role1}")
                    try:
                        grant(cql, 'EXECUTE', func_resource, mike)
                        ensure_updated_permissions(cql)
                        with pytest.raises(Unauthorized):
                            mike_session.execute(f"GRANT EXECUTE ON {func_resource} TO {role1}")
                        grant(cql, 'AUTHORIZE', func_resource, mike)
                        ensure_updated_permissions(cql)
                        mike_session.execute(f"GRANT EXECUTE ON {func_resource} TO {role1}")

                        # Can't revoke without AUTHORIZE
                        revoke(cql, 'AUTHORIZE', func_resource, mike)
                        ensure_updated_permissions(cql)
                        with pytest.raises(Unauthorized):
                            mike_session.execute(f"REVOKE EXECUTE ON {func_resource} FROM {role1}")
                        grant(cql, 'AUTHORIZE', func_resource, mike)
                        ensure_updated_permissions(cql)
                        mike_session.execute(f"REVOKE EXECUTE ON {func_resource} FROM {role1}")
                    finally:
                        cql.execute(f"DROP ROLE IF EXISTS {role1}")

                    # Can't drop without DROP
                    revoke(cql, 'DROP', func_resource, mike)
                    ensure_updated_permissions(cql)
                    with pytest.raises(Unauthorized):
                        mike_session.execute(f"DROP FUNCTION {test_keyspace}.{plus_one}(int)")
                    grant(cql, 'DROP', func_resource, mike)
                    ensure_updated_permissions(cql)
                    mike_session.execute(f"DROP FUNCTION {test_keyspace}.{plus_one}(int)")

                    # DROP IF EXISTS on non-existent is silent
                    mike_session.execute(f"DROP FUNCTION IF EXISTS {test_keyspace}.no_such_function(int, int)")

                    # DROP on non-existent raises error
                    with pytest.raises(InvalidRequest):
                        mike_session.execute(f"DROP FUNCTION {test_keyspace}.no_such_function(int, int)")

                    # Can't create without CREATE on all functions in keyspace
                    # First revoke CREATE that was granted earlier for CREATE OR REPLACE
                    revoke(cql, 'CREATE', f'ALL FUNCTIONS IN KEYSPACE {test_keyspace}', mike)
                    ensure_updated_permissions(cql)
                    create_cql = f"CREATE FUNCTION {test_keyspace}.{plus_one} (input int) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return input + 1'"
                    with pytest.raises(Unauthorized):
                        mike_session.execute(create_cql)
                    grant(cql, 'CREATE', f'ALL FUNCTIONS IN KEYSPACE {test_keyspace}', mike)
                    ensure_updated_permissions(cql)
                    mike_session.execute(create_cql)

# Test that DROP ROLE cleans up UDF permissions
def test_drop_role_cleans_up_udf_permissions(cql, test_keyspace, scylla_only):
    with new_function(cql, test_keyspace, lua_plus_one(), args="int") as plus_one:
        mike = unique_name()
        cql.execute(f"CREATE ROLE {mike} WITH PASSWORD = '{mike}' AND LOGIN = true")
        try:
            grant(cql, 'EXECUTE', f'FUNCTION {test_keyspace}.{plus_one}(int)', mike)
            grant(cql, 'EXECUTE', f'ALL FUNCTIONS IN KEYSPACE {test_keyspace}', mike)
            grant(cql, 'EXECUTE', 'ALL FUNCTIONS', mike)

            ensure_updated_permissions(cql)
            perms = list(cql.execute(f"LIST ALL PERMISSIONS OF {mike}"))
            assert len(perms) == 3

            # drop and recreate
            cql.execute(f"DROP ROLE {mike}")
            cql.execute(f"CREATE ROLE {mike} WITH PASSWORD = '{mike}' AND LOGIN = true")
            ensure_updated_permissions(cql)
            assert len(list(cql.execute(f"LIST ALL PERMISSIONS OF {mike}"))) == 0
        finally:
            cql.execute(f"DROP ROLE IF EXISTS {mike}")

# Test that DROP FUNCTION and DROP KEYSPACE clean up permissions
def test_drop_function_and_keyspace_cleans_up_udf_permissions(cql, scylla_only):
    ks = unique_name()
    cql.execute(f"CREATE KEYSPACE {ks} WITH replication = {{'class':'NetworkTopologyStrategy', 'replication_factor':1}}")
    try:
        cql.execute(f"CREATE TABLE {ks}.t1 (k int PRIMARY KEY, v int)")
        cql.execute(f"CREATE FUNCTION {ks}.plus_one (input int) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return input + 1'")
        with new_user(cql) as mike:
            grant(cql, 'EXECUTE', f'FUNCTION {ks}.plus_one(int)', mike)
            grant(cql, 'EXECUTE', f'ALL FUNCTIONS IN KEYSPACE {ks}', mike)

            ensure_updated_permissions(cql)
            perms = list(cql.execute(f"LIST ALL PERMISSIONS OF {mike}"))
            assert len(perms) == 2

            # drop the function
            cql.execute(f"DROP FUNCTION {ks}.plus_one")
            ensure_updated_permissions(cql)
            perms = [(str(r.role), str(r.resource), str(r.permission)) for r in cql.execute(f"LIST ALL PERMISSIONS OF {mike}")]
            assert (mike, f"<all functions in {ks}>", "EXECUTE") in perms
            assert len(perms) == 1

            # drop the keyspace
            cql.execute(f"DROP KEYSPACE {ks}")
            ensure_updated_permissions(cql)
            assert len(list(cql.execute(f"LIST ALL PERMISSIONS OF {mike}"))) == 0
    except Exception:
        cql.execute(f"DROP KEYSPACE IF EXISTS {ks}")
        raise

# Test UDF permissions with overloaded functions
def test_udf_with_overloads_permissions(cql, test_keyspace, scylla_only):
    with new_function(cql, test_keyspace, "(input int) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return input + 1'", args="int") as plus_one:
        # Create overload with double
        cql.execute(f"CREATE FUNCTION {test_keyspace}.{plus_one} (input double) CALLED ON NULL INPUT RETURNS double LANGUAGE lua AS 'return input + 1'")
        int_resource = f'FUNCTION {test_keyspace}.{plus_one}(int)'
        dbl_resource = f'FUNCTION {test_keyspace}.{plus_one}(double)'
        try:
            with new_user(cql) as mike:
                grant(cql, 'EXECUTE', int_resource, mike)
                ensure_updated_permissions(cql)
                perms = [(str(r.role), str(r.resource), str(r.permission)) for r in cql.execute(f"LIST ALL PERMISSIONS OF {mike}")]
                assert (mike, f"<function {test_keyspace}.{plus_one}(int)>", "EXECUTE") in perms

                grant(cql, 'EXECUTE', dbl_resource, mike)
                ensure_updated_permissions(cql)
                perms = [(str(r.role), str(r.resource), str(r.permission)) for r in cql.execute(f"LIST ALL PERMISSIONS OF {mike}")]
                assert (mike, f"<function {test_keyspace}.{plus_one}(int)>", "EXECUTE") in perms
                assert (mike, f"<function {test_keyspace}.{plus_one}(double)>", "EXECUTE") in perms

                # revoke one overload
                revoke(cql, 'EXECUTE', dbl_resource, mike)
                ensure_updated_permissions(cql)
                perms = [(str(r.role), str(r.resource), str(r.permission)) for r in cql.execute(f"LIST ALL PERMISSIONS OF {mike}")]
                assert (mike, f"<function {test_keyspace}.{plus_one}(int)>", "EXECUTE") in perms
                assert (mike, f"<function {test_keyspace}.{plus_one}(double)>", "EXECUTE") not in perms

                # drop function with no perms - perms for other overload unaffected
                cql.execute(f"DROP FUNCTION {test_keyspace}.{plus_one}(double)")
                ensure_updated_permissions(cql)
                perms = [(str(r.role), str(r.resource), str(r.permission)) for r in cql.execute(f"LIST ALL PERMISSIONS OF {mike}")]
                assert (mike, f"<function {test_keyspace}.{plus_one}(int)>", "EXECUTE") in perms
        except Exception:
            cql.execute(f"DROP FUNCTION IF EXISTS {test_keyspace}.{plus_one}(double)")
            raise

# Test that DROP KEYSPACE cleans up function-level permissions
# Reproduces #13820.
def test_drop_keyspace_cleans_up_function_level_permissions(cql, has_java_udf):
    body = "LANGUAGE java AS 'return input + 1;'" if has_java_udf else "LANGUAGE lua AS 'return input + 1'"
    ks = unique_name()
    cql.execute(f"CREATE KEYSPACE {ks} WITH replication = {{'class':'NetworkTopologyStrategy', 'replication_factor':1}}")
    try:
        cql.execute(f"CREATE FUNCTION {ks}.plus_one (input int) CALLED ON NULL INPUT RETURNS int {body}")
        with new_user(cql) as mike:
            grant(cql, 'EXECUTE', f'FUNCTION {ks}.plus_one(int)', mike)
            ensure_updated_permissions(cql)
            perms = list(cql.execute(f"LIST ALL PERMISSIONS OF {mike}"))
            assert len(perms) == 1

            cql.execute(f"DROP KEYSPACE {ks}")
            ensure_updated_permissions(cql)
            assert len(list(cql.execute(f"LIST ALL PERMISSIONS OF {mike}"))) == 0
    except Exception:
        cql.execute(f"DROP KEYSPACE IF EXISTS {ks}")
        raise

# Test EXECUTE permission is required to use UDF in WHERE clause
# Scylla does not support UDF calls in WHERE clauses
@pytest.mark.skip_bug(link="https://scylladb.atlassian.net/browse/SCYLLADB-440", reason="Scylla does not support UDF calls in WHERE clauses")
def test_udf_permissions_in_select_where_clause(cql, test_keyspace, scylla_only):
    _verify_udf_execute_permission(cql, test_keyspace,
        lambda table, func: f"SELECT k, v FROM {table} WHERE k = {test_keyspace}.{func}(0)")

# Test EXECUTE permission is required to use UDF in INSERT
# Scylla does not support UDF calls in INSERT values
@pytest.mark.skip_bug(link="https://scylladb.atlassian.net/browse/SCYLLADB-440", reason="Scylla does not support UDF calls in INSERT/UPDATE/DELETE contexts")
def test_udf_permissions_in_insert(cql, test_keyspace, scylla_only):
    _verify_udf_execute_permission(cql, test_keyspace,
        lambda table, func: f"INSERT INTO {table} (k, v) VALUES (1, {test_keyspace}.{func}(1))")

# Test EXECUTE permission is required to use UDF in UPDATE
# Scylla does not support UDF calls in UPDATE/DELETE contexts
@pytest.mark.skip_bug(link="https://scylladb.atlassian.net/browse/SCYLLADB-440", reason="Scylla does not support UDF calls in INSERT/UPDATE/DELETE contexts")
def test_udf_permissions_in_update(cql, test_keyspace, scylla_only):
    _verify_udf_execute_permission(cql, test_keyspace,
        lambda table, func: f"UPDATE {table} SET v = {test_keyspace}.{func}(2) WHERE k = {test_keyspace}.{func}(0)")

# Test EXECUTE permission is required to use UDF in DELETE
# Scylla does not support UDF calls in DELETE WHERE
@pytest.mark.skip_bug(link="https://scylladb.atlassian.net/browse/SCYLLADB-440", reason="Scylla does not support UDF calls in INSERT/UPDATE/DELETE contexts")
def test_udf_permissions_in_delete(cql, test_keyspace, scylla_only):
    _verify_udf_execute_permission(cql, test_keyspace,
        lambda table, func: f"DELETE FROM {table} WHERE k = {test_keyspace}.{func}(0)")

def _verify_udf_execute_permission(cql, test_keyspace, make_cql):
    """Helper: verifies that EXECUTE permission is required to use a UDF in a DML statement."""
    with new_test_table(cql, test_keyspace, "k int PRIMARY KEY, v int") as table:
        cql.execute(f"INSERT INTO {table} (k, v) VALUES (1, 1)")
        with new_function(cql, test_keyspace, lua_plus_one(), args="int") as plus_one:
            with new_user(cql) as mike:
                grant(cql, 'ALL PERMISSIONS', table, mike)
                ensure_updated_permissions(cql)
                with new_session(cql, mike) as mike_session:
                    stmt = make_cql(table, plus_one)
                    with pytest.raises(Unauthorized):
                        mike_session.execute(stmt)

                    grant(cql, 'EXECUTE', f'FUNCTION {test_keyspace}.{plus_one}(int)', mike)
                    ensure_updated_permissions(cql)
                    mike_session.execute(stmt)

# Test that UDF EXECUTE permission is inherited through role hierarchy
def test_inheritance_of_udf_permissions(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "k int PRIMARY KEY, v int") as table:
        cql.execute(f"INSERT INTO {table} (k, v) VALUES (1, 1)")
        with new_function(cql, test_keyspace, lua_plus_one(), args="int") as plus_one:
            role_name = unique_name()
            cql.execute(f"CREATE ROLE {role_name}")
            try:
                grant(cql, 'EXECUTE', f'ALL FUNCTIONS IN KEYSPACE {test_keyspace}', role_name)
                with new_user(cql) as mike:
                    grant(cql, 'SELECT', table, mike)
                    ensure_updated_permissions(cql)
                    with new_session(cql, mike) as mike_session:
                        select = f"SELECT k, v, {test_keyspace}.{plus_one}(v) FROM {table} WHERE k = 1"
                        with pytest.raises(Unauthorized):
                            mike_session.execute(select)

                        # Grant role to mike - should inherit EXECUTE
                        cql.execute(f"GRANT {role_name} TO {mike}")
                        ensure_updated_permissions(cql)
                        eventually_authorized(lambda: mike_session.execute(select))
                        result = mike_session.execute(select)
                        assert list(result)[0][2] == 2
            finally:
                cql.execute(f"DROP ROLE IF EXISTS {role_name}")

# Test that EXECUTE permissions on state/final functions are needed to create and use aggregates
def test_aggregate_function_permissions(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "k int PRIMARY KEY, v int") as table:
        cql.execute(f"INSERT INTO {table} (k, v) VALUES (1, 1)")
        cql.execute(f"INSERT INTO {table} (k, v) VALUES (2, 2)")
        state_func = unique_name()
        final_func = unique_name()
        cql.execute(f"CREATE FUNCTION {test_keyspace}.{state_func} (a int, b int) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return (a or 0) + b'")
        cql.execute(f"CREATE FUNCTION {test_keyspace}.{final_func} (a int) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return a'")
        agg_name = None
        try:
            with new_user(cql) as mike:
                grant(cql, 'CREATE', f'ALL FUNCTIONS IN KEYSPACE {test_keyspace}', mike)
                grant(cql, 'ALL PERMISSIONS', table, mike)
                ensure_updated_permissions(cql)
                with new_session(cql, mike) as mike_session:
                    agg_name = unique_name()
                    create_agg = f"CREATE AGGREGATE {test_keyspace}.{agg_name}(int) SFUNC {state_func} STYPE int FINALFUNC {final_func} INITCOND 0"

                    # Can't create aggregate without EXECUTE on state function
                    with pytest.raises(Unauthorized):
                        mike_session.execute(create_agg)
                    grant(cql, 'EXECUTE', f'FUNCTION {test_keyspace}.{state_func}(int, int)', mike)
                    ensure_updated_permissions(cql)

                    # Still can't without EXECUTE on final function
                    with pytest.raises(Unauthorized):
                        mike_session.execute(create_agg)
                    grant(cql, 'EXECUTE', f'FUNCTION {test_keyspace}.{final_func}(int)', mike)
                    ensure_updated_permissions(cql)

                    mike_session.execute(create_agg)

                    # Grant EXECUTE on the aggregate itself so that subsequent
                    # checks isolate the effect of component-function permissions
                    grant(cql, 'EXECUTE', f'FUNCTION {test_keyspace}.{agg_name}(int)', mike)
                    ensure_updated_permissions(cql)

                    # Verify aggregate works when all component perms are present
                    execute_agg = f"SELECT {test_keyspace}.{agg_name}(v) FROM {table}"
                    result = list(mike_session.execute(execute_agg))
                    assert result[0][0] == 3

                    # Revoke EXECUTE on component functions - can't use aggregate
                    revoke(cql, 'EXECUTE', f'FUNCTION {test_keyspace}.{state_func}(int, int)', mike)
                    revoke(cql, 'EXECUTE', f'FUNCTION {test_keyspace}.{final_func}(int)', mike)
                    ensure_updated_permissions(cql)

                    with pytest.raises(Unauthorized):
                        mike_session.execute(execute_agg)

                    # Grant back state func - still fails (need final func too)
                    grant(cql, 'EXECUTE', f'FUNCTION {test_keyspace}.{state_func}(int, int)', mike)
                    ensure_updated_permissions(cql)
                    with pytest.raises(Unauthorized):
                        mike_session.execute(execute_agg)

                    # Grant final func - now works again
                    grant(cql, 'EXECUTE', f'FUNCTION {test_keyspace}.{final_func}(int)', mike)
                    ensure_updated_permissions(cql)
                    result = list(mike_session.execute(execute_agg))
                    assert result[0][0] == 3
        finally:
            if agg_name:
                cql.execute(f"DROP AGGREGATE IF EXISTS {test_keyspace}.{agg_name}")
            cql.execute(f"DROP FUNCTION IF EXISTS {test_keyspace}.{final_func}(int)")
            cql.execute(f"DROP FUNCTION IF EXISTS {test_keyspace}.{state_func}(int, int)")

# Test filter granted permissions by resource type including functions
def test_filter_granted_permissions_by_resource_type_functions(cql, test_keyspace, scylla_only):
    with new_function(cql, test_keyspace, lua_state_function(), args="int, int") as state_func:
        agg_name = unique_name()
        cql.execute(f"CREATE AGGREGATE {test_keyspace}.{agg_name}(int) SFUNC {state_func} STYPE int")
        try:
            with new_user(cql) as mike:
                # GRANT ALL ON ALL FUNCTIONS
                grant(cql, 'ALL', 'ALL FUNCTIONS', mike)
                ensure_updated_permissions(cql)
                perms = [(str(r.role), str(r.resource), str(r.permission)) for r in cql.execute(f"LIST ALL PERMISSIONS OF {mike}")]
                for perm in ['CREATE', 'ALTER', 'DROP', 'AUTHORIZE', 'EXECUTE']:
                    assert (mike, "<all functions>", perm) in perms
                revoke(cql, 'ALL', 'ALL FUNCTIONS', mike)
                ensure_updated_permissions(cql)
                assert len(list(cql.execute(f"LIST ALL PERMISSIONS OF {mike}"))) == 0

                # GRANT ALL ON ALL FUNCTIONS IN KEYSPACE
                grant(cql, 'ALL', f'ALL FUNCTIONS IN KEYSPACE {test_keyspace}', mike)
                ensure_updated_permissions(cql)
                perms = [(str(r.role), str(r.resource), str(r.permission)) for r in cql.execute(f"LIST ALL PERMISSIONS OF {mike}")]
                for perm in ['CREATE', 'ALTER', 'DROP', 'AUTHORIZE', 'EXECUTE']:
                    assert (mike, f"<all functions in {test_keyspace}>", perm) in perms
                revoke(cql, 'ALL', f'ALL FUNCTIONS IN KEYSPACE {test_keyspace}', mike)
                ensure_updated_permissions(cql)
                assert len(list(cql.execute(f"LIST ALL PERMISSIONS OF {mike}"))) == 0

                # GRANT ALL ON specific function
                grant(cql, 'ALL', f'FUNCTION {test_keyspace}.{state_func}(int, int)', mike)
                ensure_updated_permissions(cql)
                perms = [(str(r.role), str(r.resource), str(r.permission)) for r in cql.execute(f"LIST ALL PERMISSIONS OF {mike}")]
                for perm in ['ALTER', 'DROP', 'AUTHORIZE', 'EXECUTE']:
                    assert (mike, f"<function {test_keyspace}.{state_func}(int, int)>", perm) in perms
                revoke(cql, 'ALL', f'FUNCTION {test_keyspace}.{state_func}(int, int)', mike)
                ensure_updated_permissions(cql)
                assert len(list(cql.execute(f"LIST ALL PERMISSIONS OF {mike}"))) == 0

                # GRANT ALL ON aggregate
                grant(cql, 'ALL', f'FUNCTION {test_keyspace}.{agg_name}(int)', mike)
                ensure_updated_permissions(cql)
                perms = [(str(r.role), str(r.resource), str(r.permission)) for r in cql.execute(f"LIST ALL PERMISSIONS OF {mike}")]
                for perm in ['ALTER', 'DROP', 'AUTHORIZE', 'EXECUTE']:
                    assert (mike, f"<function {test_keyspace}.{agg_name}(int)>", perm) in perms
                revoke(cql, 'ALL', f'FUNCTION {test_keyspace}.{agg_name}(int)', mike)
                ensure_updated_permissions(cql)
                assert len(list(cql.execute(f"LIST ALL PERMISSIONS OF {mike}"))) == 0
        finally:
            cql.execute(f"DROP AGGREGATE IF EXISTS {test_keyspace}.{agg_name}")

# Tests for the HASHED PASSWORD option of roles and users, which Cassandra
# added in Cassandra 4.1. Scylla supports it only in CREATE ROLE, and even
# there doesn't validate the hash (SCYLLADB-5229). The hashes below are
# bcrypt hashes (the format which Cassandra requires, and Scylla supports)
# of the password "super_secret_thing".
hashed_password = "$2a$04$PoiUnv/9OZ5nYjlN087uIe5KLMV6yJfDkgKAAHO0pRVTEvB3UQU/i"

# Check that we can log in as the given user with the password
# "super_secret_thing".
def check_login(cql, user):
    endpoint = cql.hosts[0].endpoint
    with cql_session(host=endpoint.address, port=endpoint.port, is_ssl=(cql.cluster.ssl_context is not None), username=user, password="super_secret_thing") as session:
        session.execute("SELECT key FROM system.local")

def test_create_role_with_hashed_password_login(cql):
    role = unique_name()
    cql.execute(f"CREATE ROLE {role} WITH LOGIN = true AND HASHED PASSWORD = '{hashed_password}'")
    try:
        check_login(cql, role)
    finally:
        cql.execute(f"DROP ROLE {role}")

# Reproduces SCYLLADB-5229: ALTER ROLE with HASHED PASSWORD fails with an
# internal server error.
@pytest.mark.xfail(reason="SCYLLADB-5229")
def test_alter_role_with_hashed_password(cql):
    role = unique_name()
    # The role is created without a password, so that the ALTER ROLE below
    # sets its first password - Cassandra limits how often a role's
    # password may be changed.
    cql.execute(f"CREATE ROLE {role} WITH LOGIN = true")
    try:
        cql.execute(f"ALTER ROLE {role} WITH HASHED PASSWORD = '{hashed_password}'")
        check_login(cql, role)
    finally:
        cql.execute(f"DROP ROLE {role}")

# Reproduces SCYLLADB-5229: CREATE USER and ALTER USER don't support
# HASHED PASSWORD.
@pytest.mark.xfail(reason="SCYLLADB-5229")
def test_create_and_alter_user_with_hashed_password(cql):
    user1 = unique_name()
    cql.execute(f"CREATE USER {user1} WITH HASHED PASSWORD '{hashed_password}'")
    try:
        check_login(cql, user1)
    finally:
        cql.execute(f"DROP USER {user1}")
    # As above, the user is created without a password so that ALTER USER
    # sets its first password.
    user2 = unique_name()
    cql.execute(f"CREATE USER {user2}")
    try:
        cql.execute(f"ALTER USER {user2} WITH HASHED PASSWORD '{hashed_password}'")
        check_login(cql, user2)
    finally:
        cql.execute(f"DROP USER {user2}")

# Reproduces SCYLLADB-5229: a HASHED PASSWORD which isn't a valid hash is
# accepted, so the role can never log in. Cassandra rejects it.
@pytest.mark.xfail(reason="SCYLLADB-5229")
def test_create_role_with_invalid_hashed_password(cql):
    role = unique_name()
    try:
        with pytest.raises(InvalidRequest):
            cql.execute(f"CREATE ROLE {role} WITH LOGIN = true AND HASHED PASSWORD = 'this_is_an_invalid_hash'")
    finally:
        cql.execute(f"DROP ROLE IF EXISTS {role}")

#############################################################################
# The following tests were translated from scylla-dtest's
# auth_roles_test.py::TestAuthRoles, which originally came from Cassandra's
# dtest auth_roles_test.py.
#
# Cassandra 4.1 and above give a role's creator the DESCRIBE permission on
# that role (CASSANDRA-16902), and include DESCRIBE in GRANT ALL ON ROLE,
# while Scylla doesn't have DESCRIBE on a specific role (SCYLLADB-5232,
# see testListPermissionsOfChildByParent in
# cassandra_tests/auth/cassandra_authorizer_test.py). Cassandra 5.0 and
# above also have the UNMASK and SELECT_MASKED permissions of dynamic data
# masking (CASSANDRA-17940), which Scylla doesn't support. So these tests
# ignore DESCRIBE permissions on specific roles, and the UNMASK and
# SELECT_MASKED permissions.
#############################################################################

# Like new_user(), but the new role can't log in. Such a role is typically
# granted to other roles, to give them its permissions.
@contextmanager
def new_user_nologin(cql):
    role = unique_name()
    cql.execute(f'CREATE ROLE {role} WITH SUPERUSER = false AND LOGIN = false')
    try:
        yield role
    finally:
        cql.execute(f'DROP ROLE {role}')

def listed_permissions(session, query, roles=None, resources=None):
    perms = set()
    for r in session.execute(query):
        if r.permission == 'DESCRIBE' and r.resource.startswith('<role '):
            continue
        if r.permission in ['UNMASK', 'SELECT_MASKED']:
            continue
        if roles is not None and r.role not in roles:
            continue
        if resources is not None and r.resource not in resources:
            continue
        perms.add((r.role, r.resource, r.permission))
    return perms

def creator_permissions(creator, resource):
    perms = {(creator, resource, p) for p in ['SELECT', 'MODIFY', 'ALTER', 'DROP', 'AUTHORIZE']}
    if resource.startswith('<keyspace '):
        perms.add((creator, resource, 'CREATE'))
    return perms

def role_creator_permissions(creator, role):
    return {(creator, f'<role {role}>', p) for p in ['ALTER', 'DROP', 'AUTHORIZE']}

# Test LIST PERMISSIONS: LIST ALL PERMISSIONS lists the permissions of all
# roles - including those which the creator of a keyspace, table or role
# gets automatically on it. LIST ... OF a role also lists the permissions
# it inherits from the roles granted to it, LIST ... ON a resource lists
# the permissions on that resource, and a role can list its own
# permissions. Because other tests may leave other roles and permissions,
# LIST ALL PERMISSIONS is checked only on the roles and resources created by
# this test. The dtest also checked that the keyspace's creator doesn't get
# permissions on the functions in that keyspace (Cassandra's creator does),
# which this test doesn't check.
# Translated from scylla-dtest's auth_roles_test.py::TestAuthRoles::test_list_permissions.
def test_list_permissions(cql):
    # The superuser which created the test's keyspace, table and roles
    superuser = cql.cluster.auth_provider.username
    with new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks, \
         new_test_table(cql, ks, 'id int PRIMARY KEY, val int') as table, \
         new_user(cql) as mike, new_user_nologin(cql) as role1, new_user_nologin(cql) as role2, new_user_nologin(cql) as role3:
        t = f'<table {table}>'
        cql.execute(f'GRANT SELECT ON TABLE {table} TO {role1}')
        cql.execute(f'GRANT ALTER ON TABLE {table} TO {role2}')
        cql.execute(f'GRANT MODIFY ON TABLE {table} TO {mike}')
        cql.execute(f'GRANT ALTER ON ROLE {role1} TO {role2}')
        cql.execute(f'GRANT {role1} TO {role2}')
        cql.execute(f'GRANT {role2} TO {mike}')
        ensure_updated_permissions(cql)
        expected = {(mike, t, 'MODIFY'), (role1, t, 'SELECT'), (role2, t, 'ALTER'), (role2, f'<role {role1}>', 'ALTER')}
        expected |= creator_permissions(superuser, f'<keyspace {ks}>') | creator_permissions(superuser, t)
        for role in [mike, role1, role2, role3]:
            expected |= role_creator_permissions(superuser, role)
        roles = {superuser, mike, role1, role2, role3}
        resources = {f'<keyspace {ks}>', t} | {f'<role {r}>' for r in [mike, role1, role2, role3]}
        assert listed_permissions(cql, 'LIST ALL PERMISSIONS', roles, resources) == expected
        assert listed_permissions(cql, f'LIST ALL PERMISSIONS OF {role1}') == {(role1, t, 'SELECT')}
        assert listed_permissions(cql, f'LIST ALL PERMISSIONS OF {role2}') == \
            {(role1, t, 'SELECT'), (role2, t, 'ALTER'), (role2, f'<role {role1}>', 'ALTER')}
        assert listed_permissions(cql, f'LIST ALL PERMISSIONS ON ROLE {role1}') == \
            role_creator_permissions(superuser, role1) | {(role2, f'<role {role1}>', 'ALTER')}
        # DROP on role1 wasn't granted, so only its creator has it
        assert listed_permissions(cql, f'LIST DROP PERMISSION ON ROLE {role1}') == {(superuser, f'<role {role1}>', 'DROP')}
        # ALTER on role1 was granted to role2, so it is listed with or
        # without an OF clause
        assert listed_permissions(cql, f'LIST ALTER PERMISSION ON ROLE {role1}') == \
            {(superuser, f'<role {role1}>', 'ALTER'), (role2, f'<role {role1}>', 'ALTER')}
        assert listed_permissions(cql, f'LIST ALTER PERMISSION ON ROLE {role1} OF {role2}') == {(role2, f'<role {role1}>', 'ALTER')}
        # ALTER on role1 isn't listed with OF another role
        assert listed_permissions(cql, f'LIST ALTER PERMISSION ON ROLE {role1} OF {role3}') == set()
        # A user can list its own permissions
        with new_session(cql, mike) as mike_session:
            assert listed_permissions(mike_session, f'LIST ALL PERMISSIONS OF {mike}') == \
                {(mike, t, 'MODIFY'), (role1, t, 'SELECT'), (role2, t, 'ALTER'), (role2, f'<role {role1}>', 'ALTER')}

# Test that a user can list the permissions of roles granted to it, but
# not everyone's permissions or the permissions of other roles.
# Translated from scylla-dtest's auth_roles_test.py::TestAuthRoles::test_list_permissions_validation.
def test_list_permissions_validation(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'id int PRIMARY KEY, val int') as table, \
         new_user(cql) as mike, new_user(cql) as john, new_user_nologin(cql) as role1, new_user_nologin(cql) as role2:
        t = f'<table {table}>'
        cql.execute(f'GRANT SELECT ON TABLE {table} TO {role1}')
        cql.execute(f'GRANT ALTER ON TABLE {table} TO {role2}')
        cql.execute(f'GRANT MODIFY ON TABLE {table} TO {john}')
        cql.execute(f'GRANT {role1} TO {role2}')
        cql.execute(f'GRANT {role2} TO {mike}')
        ensure_updated_permissions(cql)
        with new_session(cql, mike) as mike_session:
            assert listed_permissions(mike_session, f'LIST ALL PERMISSIONS OF {role2}') == {(role1, t, 'SELECT'), (role2, t, 'ALTER')}
            assert listed_permissions(mike_session, f'LIST ALL PERMISSIONS OF {role1}') == {(role1, t, 'SELECT')}
            with pytest.raises(Unauthorized, match="You are not authorized to view everyone's permissions"):
                mike_session.execute('LIST ALL PERMISSIONS')
            with pytest.raises(Unauthorized, match=f"You are not authorized to view {john}'s permissions"):
                mike_session.execute(f'LIST ALL PERMISSIONS OF {john}')

# Test that DROP ROLE IF EXISTS of a role which doesn't exist doesn't break
# creating that role later and using it: In CASSANDRA-9189, the superuser
# check during the DROP cached the fact that the role doesn't exist, so
# later authorization of the new role failed. Scylla doesn't have such a
# roles cache, but this checks that nothing similar happens.
# Translated from scylla-dtest's auth_roles_test.py::TestAuthRoles::test_drop_non_existent_role_should_not_update_cache.
def test_drop_non_existent_role_then_create_it(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'id int PRIMARY KEY, val int') as table:
        mike = unique_name()
        cql.execute(f'DROP ROLE IF EXISTS {mike}')
        with new_user(cql, mike):
            cql.execute(f'GRANT ALL ON {table} TO {mike}')
            with new_session(cql, mike) as mike_session:
                mike_session.execute(f'SELECT * FROM {table}')

# Test that a role granted another role which has LOGIN doesn't inherit the
# LOGIN: LIST ROLES OF the role lists both roles, each with its own LOGIN
# value. Cassandra's LIST ROLES has an additional "datacenters" column, so
# only the first four columns (role, super, login, options) are checked.
# Translated from scylla-dtest's auth_roles_test.py::TestAuthRoles::test_roles_do_not_inherit_login_privilege.
def test_roles_do_not_inherit_login_privilege(cql):
    with new_user_nologin(cql) as mike, new_user(cql) as with_login:
        cql.execute(f'GRANT {with_login} TO {mike}')
        def list_roles_of(role):
            return sorted(tuple(row[:4]) for row in cql.execute(f'LIST ROLES OF {role}'))
        assert list_roles_of(mike) == sorted([(mike, False, False, {}), (with_login, False, True, {})])
        assert list_roles_of(with_login) == [(with_login, False, True, {})]

# Test which permissions GRANT ALL grants on each kind of resource other
# than functions: all data permissions on a keyspace, all of them except
# CREATE on a table (which must already exist), all role permissions -
# including CREATE and DESCRIBE - on all roles, and all of them except
# CREATE on a specific role. GRANT of a permission which a resource doesn't
# support is an error.
# Translated from the parts of scylla-dtest's auth_roles_test.py::TestAuthRoles::test_filter_granted_permissions_by_resource_type
# which don't involve functions; those are tested in
# test_filter_granted_permissions_by_resource_type_functions above. That
# dtest never ran, because it created functions in Java and Javascript,
# which Scylla doesn't support.
def test_filter_granted_permissions_by_resource_type(cql):
    with new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks, \
         new_test_table(cql, ks, 'id int PRIMARY KEY, val int') as table, \
         new_user(cql) as mike, new_user_nologin(cql) as role1:
        def check_grant_all(resource, listed_resource, permissions):
            cql.execute(f'GRANT ALL ON {resource} TO {mike}')
            assert listed_permissions(cql, f'LIST ALL PERMISSIONS OF {mike}') == {(mike, listed_resource, p) for p in permissions}
            cql.execute(f'REVOKE ALL ON {resource} FROM {mike}')
        check_grant_all(f'KEYSPACE {ks}', f'<keyspace {ks}>', ['CREATE', 'ALTER', 'DROP', 'SELECT', 'MODIFY', 'AUTHORIZE'])
        check_grant_all(table, f'<table {table}>', ['ALTER', 'DROP', 'SELECT', 'MODIFY', 'AUTHORIZE'])
        check_grant_all('ALL ROLES', '<all roles>', ['CREATE', 'ALTER', 'DROP', 'DESCRIBE', 'AUTHORIZE'])
        check_grant_all(f'ROLE {role1}', f'<role {role1}>', ['ALTER', 'DROP', 'AUTHORIZE'])
        for grant in [f'GRANT CREATE ON {table} TO {mike}', f'GRANT SELECT ON ALL ROLES TO {mike}', f'GRANT CREATE ON ROLE {role1} TO {mike}']:
            with pytest.raises((InvalidRequest, SyntaxException), match='support.*permissions'):
                cql.execute(grant)

# A repeated role option is a syntax error, as in Cassandra, with the
# message of a repeated table property. The CREATE ROLE which follows the
# rejected ones shows that they created nothing.
def test_create_and_alter_role_with_repeated_option(cql):
    role = unique_name()
    try:
        with pytest.raises(SyntaxException, match="Multiple definition for property 'PASSWORD'"):
            cql.execute(f"CREATE ROLE {role} WITH PASSWORD = 'a' AND PASSWORD = 'b'")
        with pytest.raises(SyntaxException, match="Multiple definition for property 'LOGIN'"):
            cql.execute(f"CREATE ROLE {role} WITH LOGIN = true AND PASSWORD = 'a' AND LOGIN = false")
        with pytest.raises(SyntaxException, match="Multiple definition for property 'HASHED_PASSWORD'"):
            cql.execute(f"CREATE ROLE {role} WITH HASHED PASSWORD = '{hashed_password}' AND HASHED PASSWORD = '{hashed_password}'")
        cql.execute(f"CREATE ROLE {role} WITH PASSWORD = 'a'")
        with pytest.raises(SyntaxException, match="Multiple definition for property 'PASSWORD'"):
            cql.execute(f"ALTER ROLE {role} WITH PASSWORD = 'b' AND PASSWORD = 'c'")
    finally:
        cql.execute(f"DROP ROLE IF EXISTS {role}")

# Check that `username` can't run `query` until `resolve()` is called.
def check_unauthorized_then_ok(cql, username, query, resolve, match=None):
    with new_session(cql, username) as session:
        with pytest.raises(Unauthorized, match=match):
            session.execute(query)
        resolve()
        eventually_authorized(lambda: session.execute(query))

# CREATE ROLE needs CREATE on ALL ROLES, and only a superuser can create a
# superuser role.
def test_create_role_restrictions(cql):
    lord, emperor = unique_name(), unique_name()
    with new_user(cql) as alice, new_user(cql) as bob:
        try:
            check_unauthorized_then_ok(cql, alice, f'CREATE ROLE {lord}',
                lambda: cql.execute(f'GRANT CREATE ON ALL ROLES TO {alice}'))
            # With CREATE granted, only the superuser rule refuses this.
            cql.execute(f'GRANT CREATE ON ALL ROLES TO {bob}')
            ensure_updated_permissions(cql)
            check_unauthorized_then_ok(cql, bob, f'CREATE ROLE {emperor} WITH SUPERUSER = true',
                lambda: cql.execute(f'ALTER USER {bob} SUPERUSER'), match='superuser')
        finally:
            cql.execute(f'DROP ROLE IF EXISTS {lord}')
            cql.execute(f'DROP ROLE IF EXISTS {emperor}')

# ALTER ROLE needs ALTER on the role, only a superuser can alter superuser
# status, and nobody can alter their own superuser status.
def test_alter_role_restrictions(cql):
    with new_user_nologin(cql) as lord, new_user(cql) as alice, new_user(cql) as bob:
        check_unauthorized_then_ok(cql, alice, f'ALTER ROLE {lord} WITH LOGIN = true',
            lambda: cql.execute(f'GRANT ALTER ON ROLE {lord} TO {alice}'))
        with new_session(cql, bob) as bob_session:
            # Cassandra lets a user alter only its own password
            if is_scylla(cql):
                bob_session.execute(f'ALTER ROLE {bob} WITH LOGIN = true')
            else:
                with pytest.raises(Unauthorized):
                    bob_session.execute(f'ALTER ROLE {bob} WITH LOGIN = true')
        check_unauthorized_then_ok(cql, bob, f'ALTER ROLE {lord} WITH SUPERUSER = true',
            lambda: cql.execute(f'ALTER USER {bob} SUPERUSER'), match='superuser')
        with new_session(cql, bob) as bob_session:
            with pytest.raises(Unauthorized, match='alter your own superuser status'):
                bob_session.execute(f'ALTER ROLE {bob} WITH SUPERUSER = true')

# DROP ROLE needs DROP on the role, a user can't drop itself, and only a
# superuser can drop a superuser role.
def test_drop_role_restrictions(cql):
    lord, emperor = unique_name(), unique_name()
    try:
        cql.execute(f'CREATE ROLE {lord}')
        cql.execute(f'CREATE ROLE {emperor} WITH SUPERUSER = true')
        with new_user(cql) as alice, new_user(cql) as bob:
            check_unauthorized_then_ok(cql, alice, f'DROP ROLE {lord}',
                lambda: cql.execute(f'GRANT DROP ON ROLE {lord} TO {alice}'))
            # Grant DROP so that the refusal isn't just for a missing permission
            cql.execute(f'GRANT DROP ON ROLE {alice} TO {alice}')
            with new_session(cql, alice) as alice_session:
                with pytest.raises(InvalidRequest, match='Cannot DROP primary role for current login'):
                    eventually_authorized(lambda: alice_session.execute(f'DROP ROLE {alice}'))
            # With DROP granted, only the superuser rule refuses this.
            cql.execute(f'GRANT DROP ON ROLE {emperor} TO {bob}')
            ensure_updated_permissions(cql)
            check_unauthorized_then_ok(cql, bob, f'DROP ROLE {emperor}',
                lambda: cql.execute(f'ALTER USER {bob} SUPERUSER'), match='superuser')
    finally:
        cql.execute(f'DROP ROLE IF EXISTS {lord}')
        cql.execute(f'DROP ROLE IF EXISTS {emperor}')

# LIST ROLES OF a role needs that role to be granted to the user.
def test_list_roles_restrictions(cql):
    with new_user_nologin(cql) as lord, new_user(cql) as alice:
        check_unauthorized_then_ok(cql, alice, f'LIST ROLES OF {lord}',
            lambda: cql.execute(f'GRANT {lord} TO {alice}'))

# GRANT of a role needs AUTHORIZE on that role.
def test_grant_role_restrictions(cql):
    with new_user_nologin(cql) as lord, new_user(cql) as alice:
        check_unauthorized_then_ok(cql, alice, f'GRANT {lord} TO {alice}',
            lambda: cql.execute(f'GRANT AUTHORIZE ON ROLE {lord} TO {alice}'))

# REVOKE of a role needs AUTHORIZE on that role.
def test_revoke_role_restrictions(cql):
    with new_user_nologin(cql) as lord, new_user(cql) as alice:
        cql.execute(f'GRANT {lord} TO {alice}')
        check_unauthorized_then_ok(cql, alice, f'REVOKE {lord} FROM {alice}',
            lambda: cql.execute(f'GRANT AUTHORIZE ON ROLE {lord} TO {alice}'))

# A non-superuser which creates a role, keyspace or table is granted all the
# permissions applicable to it: listed, and effective (each one is exercised).
def test_create_role_default_permissions(cql):
    lord = unique_name()
    with new_user(cql) as alice:
        cql.execute(f'GRANT CREATE ON ALL ROLES TO {alice}')
        try:
            with new_session(cql, alice) as alice_session:
                eventually_authorized(lambda: alice_session.execute(f'CREATE ROLE {lord}'))
                assert listed_permissions(cql, f'LIST ALL PERMISSIONS OF {alice}', resources={f'<role {lord}>'}) == \
                    role_creator_permissions(alice, lord)
                eventually_authorized(lambda: alice_session.execute(f"ALTER ROLE {lord} WITH LOGIN = false"))
                eventually_authorized(lambda: alice_session.execute(f'GRANT {lord} TO {alice}'))
                eventually_authorized(lambda: alice_session.execute(f'DROP ROLE {lord}'))
        finally:
            cql.execute(f'DROP ROLE IF EXISTS {lord}')

def test_create_keyspace_default_permissions(cql):
    ks = unique_name()
    with new_user(cql) as alice:
        cql.execute(f'GRANT CREATE ON ALL KEYSPACES TO {alice}')
        try:
            with new_session(cql, alice) as alice_session:
                eventually_authorized(lambda: alice_session.execute(
                    f"CREATE KEYSPACE {ks} WITH REPLICATION = {{ 'class': 'NetworkTopologyStrategy', 'replication_factor': 1 }}"))
                assert listed_permissions(cql, f'LIST ALL PERMISSIONS OF {alice}', resources={f'<keyspace {ks}>'}) == \
                    creator_permissions(alice, f'<keyspace {ks}>')
                # Otherwise CREATE ON ALL KEYSPACES would allow the CREATE TABLE.
                cql.execute(f'REVOKE CREATE ON ALL KEYSPACES FROM {alice}')
                ensure_updated_permissions(cql)
                eventually_authorized(lambda: alice_session.execute(f'CREATE TABLE {ks}.mine (p int PRIMARY KEY)'))
                # Created by the superuser, so alice can use it only via her keyspace permissions.
                cql.execute(f'CREATE TABLE {ks}.t (p int PRIMARY KEY)')
                for stmt in [f'INSERT INTO {ks}.t (p) VALUES (1)', f'SELECT * FROM {ks}.t',
                             f"ALTER KEYSPACE {ks} WITH DURABLE_WRITES = true",
                             f'GRANT SELECT ON KEYSPACE {ks} TO {alice}', f'DROP KEYSPACE {ks}']:
                    eventually_authorized(lambda: alice_session.execute(stmt))
        finally:
            cql.execute(f'DROP KEYSPACE IF EXISTS {ks}')

@pytest.mark.parametrize('test_keyspace', ['tablets', 'vnodes'], indirect=True)
def test_create_table_default_permissions(cql, test_keyspace):
    table = f'{test_keyspace}.{unique_name()}'
    with new_user(cql) as alice:
        cql.execute(f'GRANT CREATE ON KEYSPACE {test_keyspace} TO {alice}')
        try:
            with new_session(cql, alice) as alice_session:
                eventually_authorized(lambda: alice_session.execute(f'CREATE TABLE {table} (id int PRIMARY KEY, strength int)'))
                assert listed_permissions(cql, f'LIST ALL PERMISSIONS OF {alice}', resources={f'<table {table}>'}) == \
                    creator_permissions(alice, f'<table {table}>')
                for stmt in [f'INSERT INTO {table} (id, strength) VALUES (1, 2)', f'SELECT * FROM {table}',
                             f'ALTER TABLE {table} ADD speed int', f'GRANT SELECT ON {table} TO {alice}',
                             f'DROP TABLE {table}']:
                    eventually_authorized(lambda: alice_session.execute(stmt))
        finally:
            cql.execute(f'DROP TABLE IF EXISTS {table}')

# MODIFY on the base table suffices to write it, though the write also updates its view.
# scylla_only: Cassandra also requires MODIFY on the view (#5205).
@pytest.mark.parametrize('test_keyspace', ['tablets', 'vnodes'], indirect=True)
def test_modify_table_with_view(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'p int PRIMARY KEY') as table, \
         new_materialized_view(cql, table, '*', 'p', 'p > 0') as mv, new_user(cql) as bob:
        cql.execute(f'GRANT MODIFY ON {table} TO {bob}')
        with new_session(cql, bob) as bob_session:
            eventually_authorized(lambda: bob_session.execute(f'INSERT INTO {table} (p) VALUES (1337)'))
        assert list(cql.execute(f'SELECT * FROM {mv}')) == [(1337,)]

@pytest.mark.parametrize('test_keyspace', ['tablets', 'vnodes'], indirect=True)
def test_modify_table_with_index(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'p int PRIMARY KEY, v text') as table, \
         new_secondary_index(cql, table, 'v'), new_user(cql) as bob:
        cql.execute(f'GRANT MODIFY ON {table} TO {bob}')
        with new_session(cql, bob) as bob_session:
            eventually_authorized(lambda: bob_session.execute(f"INSERT INTO {table} (p, v) VALUES (14, 'aaa')"))
        assert list(cql.execute(f"SELECT p FROM {table} WHERE v = 'aaa' ALLOW FILTERING")) == [(14,)]

#############################################################################
# Tests for the Scylla-only VECTOR_SEARCH_INDEXING, TEXT_SEARCH_INDEXING and
# PATTERN_SEARCH_INDEXING permissions, which an external indexing service
# uses to read the tables it indexes, their CDC logs and some system tables.
#############################################################################

def none_of(user, permissions):
    return re.escape(f'User {user} has none of the permissions ({permissions}) on')

# These permissions can only be granted on ALL KEYSPACES.
@pytest.mark.parametrize('permission', ['VECTOR_SEARCH_INDEXING', 'TEXT_SEARCH_INDEXING', 'PATTERN_SEARCH_INDEXING'])
def test_grant_search_indexing(cql, test_keyspace, scylla_only, permission):
    with new_test_table(cql, test_keyspace, 'id int PRIMARY KEY, v text') as table, new_user(cql) as bob:
        for resource in [table, f'KEYSPACE {test_keyspace}']:
            with pytest.raises(SyntaxException, match='does not support any of the requested permissions'):
                cql.execute(f'GRANT {permission} ON {resource} TO {bob}')
        cql.execute(f'GRANT {permission} ON ALL KEYSPACES TO {bob}')

SEARCH_INDEXES = [
    ('VECTOR_SEARCH_INDEXING', 'vector<float, 4>', 'vector_index', 'SELECT, VECTOR_SEARCH_INDEXING'),
    ('TEXT_SEARCH_INDEXING', 'text', 'fulltext_index', 'SELECT, TEXT_SEARCH_INDEXING'),
    ('PATTERN_SEARCH_INDEXING', 'text', 'pattern_index', 'PATTERN_SEARCH_INDEXING, SELECT'),
]

# The permission allows reading a table with such an index, and its CDC log,
# but not a table without it.
@pytest.mark.parametrize('permission,column_type,index_class,listed', SEARCH_INDEXES, ids=['vector', 'text', 'pattern'])
def test_select_from_search_indexed_table(cql, test_keyspace, skip_without_tablets, permission, column_type, index_class, listed):
    schema = f'id int PRIMARY KEY, v {column_type}'
    with new_test_table(cql, test_keyspace, schema) as table, new_test_table(cql, test_keyspace, schema) as table2, \
         new_user(cql) as bob:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING '{index_class}'")
        cdc_log = f'{table}_scylla_cdc_log'
        with new_session(cql, bob) as bob_session:
            for t in [table, cdc_log]:
                with pytest.raises(Unauthorized, match=none_of(bob, listed)):
                    bob_session.execute(f'SELECT * FROM {t}')
            cql.execute(f'GRANT {permission} ON ALL KEYSPACES TO {bob}')
            for t in [table, cdc_log]:
                eventually_authorized(lambda: bob_session.execute(f'SELECT * FROM {t}'))
            with pytest.raises(Unauthorized, match=f'User {bob} has no SELECT permission'):
                bob_session.execute(f'SELECT * FROM {table2}')

# Each of these permissions allows reading the system tables the external
# indexing service needs (external_index_system_resources in client_state.cc).
def test_select_from_external_index_system_tables(cql, scylla_only):
    tables = ['system.group0_history', 'system.versions', 'system.cdc_streams', 'system.cdc_timestamps', 'system.tablets']
    with new_user(cql) as bob, new_session(cql, bob) as bob_session:
        for table in tables:
            with pytest.raises(Unauthorized, match=none_of(bob, 'PATTERN_SEARCH_INDEXING, SELECT, TEXT_SEARCH_INDEXING, VECTOR_SEARCH_INDEXING')):
                bob_session.execute(f'SELECT * FROM {table}')
        previous = None
        for permission in ['VECTOR_SEARCH_INDEXING', 'TEXT_SEARCH_INDEXING', 'PATTERN_SEARCH_INDEXING']:
            if previous:
                cql.execute(f'REVOKE {previous} ON ALL KEYSPACES FROM {bob}')
            cql.execute(f'GRANT {permission} ON ALL KEYSPACES TO {bob}')
            # Don't let the previous permission's cached grant pass the check
            ensure_updated_permissions(cql)
            for table in tables:
                bob_session.execute(f'SELECT * FROM {table}')
            previous = permission

# Each of these permissions allows reading only tables with its own index type.
@pytest.mark.parametrize('index1,index2', [(SEARCH_INDEXES[0], SEARCH_INDEXES[1]), (SEARCH_INDEXES[2], SEARCH_INDEXES[1])], ids=['vector-text', 'pattern-text'])
def test_search_indexing_permissions_are_isolated(cql, test_keyspace, skip_without_tablets, index1, index2):
    (perm1, type1, class1, listed1), (perm2, type2, class2, listed2) = index1, index2
    with new_test_table(cql, test_keyspace, f'id int PRIMARY KEY, v {type1}') as t1, \
         new_test_table(cql, test_keyspace, f'id int PRIMARY KEY, v {type2}') as t2, \
         new_user(cql) as bob, new_session(cql, bob) as bob_session:
        cql.execute(f"CREATE CUSTOM INDEX ON {t1}(v) USING '{class1}'")
        cql.execute(f"CREATE CUSTOM INDEX ON {t2}(v) USING '{class2}'")
        cql.execute(f'GRANT {perm2} ON ALL KEYSPACES TO {bob}')
        eventually_authorized(lambda: bob_session.execute(f'SELECT * FROM {t2}'))
        with pytest.raises(Unauthorized, match=none_of(bob, listed1)):
            bob_session.execute(f'SELECT * FROM {t1}')
        cql.execute(f'REVOKE {perm2} ON ALL KEYSPACES FROM {bob}')
        cql.execute(f'GRANT {perm1} ON ALL KEYSPACES TO {bob}')
        eventually_authorized(lambda: bob_session.execute(f'SELECT * FROM {t1}'))
        eventually_unauthorized(lambda: bob_session.execute(f'SELECT * FROM {t2}'))
        with pytest.raises(Unauthorized, match=none_of(bob, listed2)):
            bob_session.execute(f'SELECT * FROM {t2}')
