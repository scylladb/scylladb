# Copyright 2021-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
##################################################################

# This file provides a few nodetool-compatible commands that may be useful
# for tests. The intent is *not* to test nodetool itself, but just to
# use nodetool functionality - e.g., "nodetool flush" when testing CQL.
#
# When testing against a locally-running Scylla these functions do not
# actually use nodetool but rather Scylla's REST API. This simplifies
# running the test because an external Java process implementing JMX is
# not needed. However, when the REST API port is not available (i.e, when
# testing against Cassandra or some remote installation of Scylla) the
# external "nodetool" command is used, and must be available in the path or
# chosen with the NODETOOL environment variable.

import requests
import os
import subprocess
import shutil
import pytest
import re
from collections import defaultdict
from datetime import datetime

from test.cqlpy.util import local_process_id, local_process_command


# For a "cql" object connected to one node, find the REST API URL
# with the same node and port 10000.
# TODO: We may need to change this function or its callers to add proper
# support for testing on multi-node clusters.
def rest_api_url(cql):
    return f'http://{cql.cluster.contact_points[0]}:10000'

# Check whether the REST API at port 10000 is available - if not we will
# fall back to using an external "nodetool" program.
# We only check this once per REST API URL, and cache the decision.
checked_rest_api = {}
def has_rest_api(cql):
    url = rest_api_url(cql)
    if not url in checked_rest_api:
        # Scylla's REST API does not have an official "ping" command,
        # so we just list the keyspaces as a (usually) short operation
        try:
            # Use a short timeout to give up quickly if the REST API port
            # is blocked in a way that the request can just hang forever.
            ok = requests.get(f'{url}/column_family/name/keyspace', timeout=1).ok
        except:
            ok = False
        checked_rest_api[url] = ok
    return checked_rest_api[url]


# Find the "nodetool" command to run. Only call this if the REST API doesn't
# work, or when a test wants to run nodetool itself. The command is:
# 1. The NODETOOL environment variable, if set.
# 2. The running local Scylla's own command, as "scylla nodetool", when
#    the server is found on this machine.
# 3. "nodetool" in the user's path.
# The lookup is done once and cached.
def nodetool_cmd(cql):
    if nodetool_cmd.cmd:
        return nodetool_cmd.cmd
    if not nodetool_cmd.failed:
        nodetool_cmd.conf = (os.getenv('NODETOOL') or 'nodetool').split()
        if not os.getenv('NODETOOL'):
            scylla = local_scylla_path(cql)
            if scylla:
                nodetool_cmd.conf = [scylla, 'nodetool']
        nodetool_cmd.cmd = shutil.which(nodetool_cmd.conf[0])
        if nodetool_cmd.cmd is None:
            nodetool_cmd.failed = True
        elif len(nodetool_cmd.conf) > 1:
            nodetool_cmd.args = nodetool_cmd.conf[1:]
    if nodetool_cmd.failed:
        pytest.fail(f"Error: Can't find {nodetool_cmd.conf}. Please set the NODETOOL environment variable to the path of the nodetool utility.", pytrace=False)
    return nodetool_cmd.cmd
nodetool_cmd.cmd = None
nodetool_cmd.args = []
nodetool_cmd.failed = False
nodetool_cmd.conf = False

# Find the command that started the Scylla process serving the "cql"
# connection, if it runs on this machine and provides the "nodetool" tool.
# Returns None otherwise (e.g. the server is remote, or is Cassandra).
def local_scylla_path(cql):
    try:
        pid = local_process_id(cql)
        if not pid:
            return None
        # The command that started the server, not its executable: in the
        # relocatable package, only the command (bin/scylla) sets up the
        # libraries that the executable needs.
        path = local_process_command(pid)
        tools = subprocess.check_output([path, '--list-tools'], text=True)
    except Exception:
        return None
    return path if 'nodetool' in tools.split() else None

# Run the "nodetool" command found by nodetool_cmd().
def run_nodetool(cql, *args, **subprocess_kwargs):
    # TODO: We may need to change this function or its callers to add proper
    # support for testing on multi-node clusters.
    host = cql.cluster.contact_points[0]
    cmd = [nodetool_cmd(cql)]
    cmd.extend(nodetool_cmd.args)
    cmd.extend(['-h', host, *args])
    return subprocess.run(cmd, **subprocess_kwargs)

def flush(cql, table):
    ks, cf = table.split('.')
    if has_rest_api(cql):
        requests.post(f'{rest_api_url(cql)}/storage_service/keyspace_flush/{ks}', params={'cf' : cf}).raise_for_status()
    else:
        run_nodetool(cql, "flush", ks, cf, check=True)

def flush_keyspace(cql, ks):
    if has_rest_api(cql):
        requests.post(f'{rest_api_url(cql)}/storage_service/keyspace_flush/{ks}').raise_for_status()
    else:
        run_nodetool(cql, "flush", ks, check=True)

def flush_all(cql):
    if has_rest_api(cql):
        requests.post(f'{rest_api_url(cql)}/storage_service/flush').raise_for_status()
    else:
        run_nodetool(cql, "flush", check=True)

# Note that this function will, by default (flush_memtables=True), perform
# both a flush (of all tables) and compaction (of just the specified table).
# This is *not* the normal behavior of Cassandra's "nodetool compact" -
# so on Cassandra we need to call two separate nodetool commands.
def compact(cql, table, flush_memtables=True):
    ks, cf = table.split('.')
    if has_rest_api(cql):
        params = {'cf': cf}
        if not flush_memtables:
            params["flush_memtables"] = "false"
        requests.post(f'{rest_api_url(cql)}/storage_service/keyspace_compaction/{ks}', params=params).raise_for_status()
    else:
        if flush_memtables:
            # note that we flush all memtables, not just the specified table
            run_nodetool(cql, "flush", check=True)
        run_nodetool(cql, "compact", ks, cf, check=True)

def compact_keyspace(cql, ks, flush_memtables=True):
    if has_rest_api(cql):
        params = None
        if not flush_memtables:
            params = {"flush_memtables": "false"}
        requests.post(f'{rest_api_url(cql)}/storage_service/keyspace_compaction/{ks}', params=params).raise_for_status()
    else:
        if flush_memtables:
            # note that we flush all memtables, not just the specified keyspace
            run_nodetool(cql, "flush", check=True)
        run_nodetool(cql, "compact", ks, check=True)

# Take a snapshot of the given table. By default, the REST API is used when
# it is available. With use_nodetool=True, the snapshot is taken with the
# nodetool command found by nodetool_cmd() even if the REST API is available,
# to test the nodetool path itself. A failing nodetool command then raises
# subprocess.CalledProcessError, with its output captured.
def take_snapshot(cql, table, tag, skip_flush = None, ttl = None, use_nodetool = False):
    ks, cf = table.split('.')
    if has_rest_api(cql) and not use_nodetool:
        params = {'kn': ks, 'cf' : cf, 'tag': tag, 'sf': skip_flush}
        if ttl is not None:
            params['ttl'] = str(ttl)
        requests.post(f'{rest_api_url(cql)}/storage_service/snapshots/', params=params)
    else:
        args = ['--tag', tag, '--table', cf]
        if skip_flush:
            args.append('--skip-flush')
        if ttl is not None:
            args.extend(['--ttl', str(ttl)])
        args.append(ks)
        run_nodetool(cql, "snapshot", *args, check=True, capture_output=True, text=True)

def del_snapshot(cql, tag:str, keyspaces:list[str] = []):
    if has_rest_api(cql):
        params = {'tag': tag}
        if keyspaces:
            params["kn"] = ','.join(keyspaces)
        requests.delete(f'{rest_api_url(cql)}/storage_service/snapshots/', params=params)
    else:
        args = ['--tag', tag]
        if keyspaces:
            args.extend(keyspaces)
        run_nodetool(cql, "clearsnapshot", *args)

def list_snapshots(cql):
    if has_rest_api(cql):
        api_res = requests.get(f'{rest_api_url(cql)}/storage_service/snapshots/')
        api_res.raise_for_status()
        return api_res.json()
    else:
        nodetool_res = run_nodetool(cql, "listsnapshots", capture_output=True, text=True)
        if nodetool_res.returncode != 0:
            raise RuntimeError(f"nodetool listsnapshots failed: {nodetool_res.stderr}")

        def with_units(value, units) -> int:
            mult = 1
            if units:
                if units.upper()[0] == 'B':
                    mult = 1
                elif units.upper()[0] == 'K':
                    mult = 1024
                elif units.upper()[0] == 'M':
                    mult = 1024*1024
                elif units.upper()[0] == 'G':
                    mult = 1024*1024*1024
                elif units.upper()[0] == 'T':
                    mult = 1024*1024*1024*1024
                else:
                    raise RuntimeError(f"nodetool listsnapshots has unrecognized {units=} for {value=}")
            return int(float(value) * mult)

        def ts_fromisoformat(value):
            return datetime.fromisoformat(value).timestamp()

        res = defaultdict(list)
        for line in nodetool_res.stdout.splitlines():
            stripped = line.strip()
            if not stripped or stripped == "There are no snapshots":
                continue
            parts = stripped.split()
            if parts[0] == "Snapshot" or parts[0] == "Total":
                continue
            res[parts[0]].append({
                'ks': parts[1],
                'cf': parts[2],
                'live': with_units(parts[3], parts[4]) if len(parts) > 4 else 0,
                'total': with_units(parts[5], parts[6]) if len(parts) > 6 else 0,
                'created_at': ts_fromisoformat(parts[7]) if len(parts) > 7 else None,
                'expires_at': ts_fromisoformat(parts[8]) if len(parts) > 8 else None,
            })
        return [{'key': k, 'value': v} for k, v in res.items()]

def refreshsizeestimates(cql):
    if has_rest_api(cql):
        # The "nodetool refreshsizeestimates" is not available, or needed, in Scylla
        pass
    else:
        run_nodetool(cql, "refreshsizeestimates")

def enablebinary(cql):
    if has_rest_api(cql):
        requests.post(f'{rest_api_url(cql)}/storage_service/native_transport')
    else:
        run_nodetool(cql, "enablebinary")

def disablebinary(cql):
    if has_rest_api(cql):
        requests.delete(f'{rest_api_url(cql)}/storage_service/native_transport')
    else:
        run_nodetool(cql, "disablebinary")

# Returns whether the CQL server is running, like "nodetool statusbinary"
def statusbinary(cql):
    if has_rest_api(cql):
        resp = requests.get(f'{rest_api_url(cql)}/storage_service/native_transport')
        resp.raise_for_status()
        return resp.json()
    result = run_nodetool(cql, "statusbinary", capture_output=True, text=True, check=True)
    return result.stdout.strip() == 'running'

def getlogginglevel(cql, logger):
    if has_rest_api(cql):
        resp = requests.get(f'{rest_api_url(cql)}/system/logger/{logger}')
        if resp.ok:
            return resp.text.strip()
        raise RuntimeError(f"failed to fetch logging level for {logger}: {resp.status_code} {resp.text}")

    result = run_nodetool(
        cql,
        "getlogginglevels",
        capture_output=True,
        text=True,
        check=True,
    )
    for line in result.stdout.splitlines():
        stripped = line.strip()
        parts = stripped.split()
        if len(parts) >= 2 and parts[0] == logger:
            return parts[-1]

    raise RuntimeError(f"logger {logger} not found in getlogginglevels output")

def setlogginglevel(cql, logger, level):
    if has_rest_api(cql):
        requests.post(f'{rest_api_url(cql)}/system/logger/{logger}', params={'level': level})
    else:
        run_nodetool(cql, "setlogginglevel", ["--logger", logger, "--level", level])

def parse_keyspace_table(name, separator_chars = '.'):
    pat = rf"(?P<keyspace>\w+)(?:[{separator_chars}](?P<table>\w+))?"
    m = re.match(pat, name)
    return m.group('keyspace'), m.group('table')


def excludenode(cql, excluded_host_id: str):
    if has_rest_api(cql):
        requests.post(f'{rest_api_url(cql)}/storage_service/exclude_node/', params={'hosts': excluded_host_id})
    else:
        run_nodetool(cql, "excludenode", excluded_host_id)


class no_autocompaction_context:
    """Disable autocompaction for the enclosed scope, for the provided keyspace(s) or keyspace.table(s).
    """
    def __init__(self, cql, *names):
        self._cql = cql
        self._names = list(names)

    def __enter__(self):
        for name in self._names:
            ks, tbl = parse_keyspace_table(name, '.:')
            if has_rest_api(self._cql):
                api_path = f"/storage_service/auto_compaction/{ks}" if not tbl else \
                           f"/column_family/autocompaction/{ks}:{tbl}"
                ret = requests.delete(f'{rest_api_url(self._cql)}{api_path}')
                if not ret.ok:
                    raise RuntimeError(f"failed to disable autocompaction using {api_path}: {ret.text}")
            else:
                run_nodetool(self._cql, "disableautocompaction", ks, tbl)

    def __exit__(self, exc_type, exc_value, exc_traceback):
        for name in self._names:
            ks, tbl = parse_keyspace_table(name, '.:')
            if has_rest_api(self._cql):
                api_path = f"/storage_service/auto_compaction/{ks}" if not tbl else \
                           f"/column_family/autocompaction/{ks}:{tbl}"
                ret = requests.post(f'{rest_api_url(self._cql)}{api_path}')
                if not ret.ok:
                    raise RuntimeError(f"failed to enable autocompaction using {api_path}: {ret.text}")
            else:
                run_nodetool(self._cql, "enableautocompaction", ks, tbl)

# Send a message to the Scylla log. E.g., we can write a message to the log
# indicating that a test has started, which will make it easier to see which
# test caused which errors in the log.
# If the REST API cannot be reached (e.g., we're running the test against
# Cassandra or the REST port is blocked), this function will do nothing.
def scylla_log(cql, message, level):
    if has_rest_api(cql):
        requests.post(f'{rest_api_url(cql)}/system/log?message={requests.utils.quote(message)}&level={level}')
