# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# Tests for taking and deleting snapshots of Alternator tables through
# Scylla's REST API.

import requests

from .util import create_test_table, unique_table_name

# Reproduces SCYLLADB-7611: Alternator table names may contain dashes, so a
# snapshot deletion filtered by table "foo" must not touch table "foo-bar".
def test_delete_snapshot_of_table_with_dash_in_name(dynamodb, rest_api):
    name = unique_table_name()
    dashed_name = name + '-bar'
    tag = name
    url = f'{rest_api}/storage_service/snapshots'
    tables = []

    def snapshot_new_table(table_name):
        tables.append(create_test_table(dynamodb, name=table_name,
            KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}]))
        requests.post(url, params={'tag': tag, 'kn': f'alternator_{table_name}', 'cf': table_name}).raise_for_status()

    def delete_snapshot(table_name):
        requests.delete(url, params={'tag': tag, 'cf': table_name}).raise_for_status()

    def snapshotted_tables():
        response = requests.get(url)
        response.raise_for_status()
        return sorted(t['cf'] for s in response.json() if s['key'] == tag for t in s['value'])

    try:
        snapshot_new_table(dashed_name)
        # No table is called "name", so this must not delete anything
        delete_snapshot(name)
        assert snapshotted_tables() == [dashed_name]

        snapshot_new_table(name)
        delete_snapshot(name)
        assert snapshotted_tables() == [dashed_name]

        delete_snapshot(dashed_name)
        assert snapshotted_tables() == []
    finally:
        requests.delete(url, params={'tag': tag}).raise_for_status()
        for table in tables:
            table.delete()
