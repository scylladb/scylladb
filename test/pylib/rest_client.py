#
# Copyright (C) 2022-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""Asynchronous helper for Scylla REST API operations.
"""
from __future__ import annotations                           # Type hints as strings

import logging
import uuid
import time
from urllib.parse import quote
from abc import ABCMeta
from collections.abc import Mapping, Sequence
from contextlib import asynccontextmanager
from typing import Any, Optional, AsyncIterator

import pytest
from aiohttp import request, BaseConnector, ClientTimeout
from cassandra.pool import Host                          # type: ignore # pylint: disable=no-name-in-module
from multidict import MultiDict

from test.pylib.internal_types import IPAddress, HostID
from test.pylib.skip_types import error_injection_enabled
from test.pylib.util import wait_for


logger = logging.getLogger(__name__)

# The repair failure reason is a diagnostic looked up after the repair already
# failed, so it must not hold the failure back. Bound it well below the default
# request timeout.
REPAIR_FAILURE_REASON_TIMEOUT = 30


class HTTPError(Exception):
    def __init__(self, uri, code, params, json, message):
        super().__init__(message)
        self.uri = uri
        self.code = code
        self.params = params
        self.json = json
        self.message = message

    def __str__(self):
        return f"HTTP error {self.code}, uri: {self.uri}, " \
               f"params: {self.params}, json: {self.json}, body:\n{self.message}"


# TODO: support ssl and verify_ssl
class RESTClient(metaclass=ABCMeta):
    """Base class for sesion-free REST client"""
    connector: Optional[BaseConnector]
    uri_scheme: str   # e.g. http, http+unix
    default_host: str
    default_port: Optional[int]
    # pylint: disable=too-many-arguments

    async def _fetch(self, method: str, resource: str, response_type: Optional[str] = None,
                     host: Optional[str] = None, port: Optional[int] = None,
                     params: Optional[Mapping[str, str]] = None,
                     json: Optional[Mapping] = None, timeout: Optional[float] = None, allow_failed: bool = False) -> Any:
        # Can raise exception. See https://docs.aiohttp.org/en/latest/web_exceptions.html
        assert method in ["GET", "POST", "PUT", "DELETE"], f"Invalid HTTP request method {method}"
        assert response_type is None or response_type in ["text", "json"], \
                f"Invalid response type requested {response_type} (expected 'text' or 'json')"
        # Build the URI
        port = port if port else self.default_port if hasattr(self, "default_port") else None
        port_str = f":{port}" if port else ""
        assert host is not None or hasattr(self, "default_host"), "_fetch: missing host for " \
                "{method} {resource}"
        host_str = host if host is not None else self.default_host
        uri = self.uri_scheme + "://" + host_str + port_str + resource
        logging.debug(f"RESTClient fetching {method} {uri}")

        client_timeout = ClientTimeout(total = timeout if timeout is not None else 300)
        async with request(method, uri,
                           connector = self.connector if hasattr(self, "connector") else None,
                           params = params, json = json, timeout = client_timeout) as resp:
            if allow_failed:
                return await resp.json()
            if resp.status != 200:
                text = await resp.text()
                raise HTTPError(uri, resp.status, params, json, text)
            if response_type is not None:
                # Return response.text() or response.json()
                return await getattr(resp, response_type)()
        return None

    async def get(self, resource_uri: str, host: Optional[str] = None, port: Optional[int] = None,
                  params: Optional[Mapping[str, str]] = None, allow_failed: bool = False) -> Any:
        return await self._fetch("GET", resource_uri, host = host, port = port, params = params, allow_failed=allow_failed)

    async def get_text(self, resource_uri: str, host: Optional[str] = None,
                       port: Optional[int] = None, params: Optional[Mapping[str, str]] = None,
                       timeout: Optional[float] = None) -> str:
        ret = await self._fetch("GET", resource_uri, response_type = "text", host = host,
                                port = port, params = params, timeout = timeout)
        assert isinstance(ret, str), f"get_text: expected str but got {type(ret)} {ret}"
        return ret

    async def get_json(self, resource_uri: str, host: Optional[str] = None,
                       port: Optional[int] = None, params: Optional[Mapping[str, str]] = None,
                       allow_failed: bool = False, timeout: Optional[float] = None) -> Any:
        """Fetch URL and get JSON. Caller must check JSON content types."""
        ret = await self._fetch("GET", resource_uri, response_type = "json", host = host,
                                port = port, params = params, allow_failed = allow_failed,
                                timeout = timeout)
        return ret

    async def post(self, resource_uri: str, host: Optional[str] = None,
                   port: Optional[int] = None, params: Optional[Mapping[str, str]] = None,
                   json: Optional[Mapping] = None, timeout: Optional[float] = None) -> None:
        await self._fetch("POST", resource_uri, host = host, port = port, params = params,
                          json = json, timeout = timeout)

    async def post_json(self, resource_uri: str, host: Optional[str] = None,
                   port: Optional[int] = None, params: Optional[Mapping[str, str]] = None,
                   json: Optional[Mapping] = None, timeout: Optional[float] = None) -> None:
        ret = await self._fetch("POST", resource_uri, response_type = "json", host = host, port = port, params = params,
                          json = json, timeout = timeout)
        return ret

    async def put_json(self, resource_uri: str, data: Optional[Mapping] = None, host: Optional[str] = None,
                       port: Optional[int] = None, params: Optional[dict[str, str]] = None,
                       response_type: Optional[str] = None, timeout: Optional[float] = None) -> Any:
        ret = await self._fetch("PUT", resource_uri, response_type = response_type, host = host,
                                port = port, params = params, json = data, timeout = timeout)
        return ret

    async def delete(self, resource_uri: str, host: Optional[str] = None,
                     port: Optional[int] = None, params: Optional[dict[str, str]] = None,
                     json: Optional[Mapping] = None, response_type: Optional[str] = None,
                     timeout: Optional[float] = None) -> Any:
        ret = await self._fetch("DELETE", resource_uri, response_type = response_type, host = host,
                                port = port, params = params, json = json, timeout = timeout)
        return ret


class TCPRESTClient(RESTClient):
    """An async helper for REST API operations"""

    def __init__(self, port: int):
        self.uri_scheme = "http"
        self.connector = None
        self.default_port: int = port

    def close(self):
        """Close the connector and release resources"""
        if self.connector is not None:
            self.connector.close()
            self.connector = None

class ScyllaRESTAPIClient:
    """Async Scylla REST API client"""

    def __init__(self, port: int = 10000, build_mode: str | None = None):
        self.client = TCPRESTClient(port)
        # The build mode of the server this client talks to, or None when whoever
        # created the client did not know it. A cluster test always reaches its
        # servers through a client that knows the mode. Other clients, such as the
        # one nodetool builds at import time, are created without it.
        self.build_mode = build_mode

    async def get_host_id(self, server_ip: IPAddress) -> HostID:
        """Get server id (UUID)"""
        host_uuid = await self.client.get_text("/storage_service/hostid/local", host=server_ip)
        assert isinstance(host_uuid, str) and len(host_uuid) > 10, \
                f"get_host_id: invalid {host_uuid}"
        host_uuid = host_uuid.lstrip('"').rstrip('"')
        return HostID(host_uuid)

    async def get_host_id_map(self, dst_server_ip: IPAddress) -> list[HostID]:
        """Retrieve the mapping of endpoint to host ID"""
        data = await self.client.get_json("/storage_service/host_id/", dst_server_ip)
        assert isinstance(data, list)
        return data

    async def get_ownership(self, dst_server_ip: IPAddress, keyspace: str = None, table: str = None) -> list:
        """Retrieve the ownership"""
        if keyspace is None and table is None:
            api_path = f"/storage_service/ownership/"
        elif table is None:
            api_path = f"/storage_service/ownership/{keyspace}"
        else:
            api_path = f"/storage_service/ownership/{keyspace}?cf={table}"
        data = await self.client.get_json(api_path, dst_server_ip)
        return data

    async def get_down_endpoints(self, node_ip: IPAddress) -> list[IPAddress]:
        """Retrieve down endpoints from gossiper's point of view """
        data = await self.client.get_json("/gossiper/endpoint/down/", node_ip)
        assert isinstance(data, list)
        return data

    async def get_endpoint_states(self, node_ip: IPAddress) -> list[dict[str, Any]]:
        """Retrieve the gossip state of all endpoints from gossiper's point of view.

        Each entry has "addrs", "is_alive", "generation", "version", "update_time"
        and "application_state": a list of {"application_state", "value", "version"},
        where "application_state" is the index in gms::application_state.
        """
        data = await self.client.get_json("/failure_detector/endpoints/", node_ip)
        assert isinstance(data, list)
        return data

    async def sees_cql_ready(self, node_ip: IPAddress, endpoint_ip: IPAddress) -> bool:
        """Whether node_ip sees the CQL server of endpoint_ip as ready, according to its gossip state.
        False also when it has no gossip state for endpoint_ip."""
        RPC_READY = 17 # gms::application_state::RPC_READY
        for endpoint in await self.get_endpoint_states(node_ip):
            if endpoint["addrs"] == str(endpoint_ip):
                return any(state["application_state"] == RPC_READY and int(state["value"]) != 0
                           for state in endpoint["application_state"])
        return False

    async def remove_node(self, initiator_ip: IPAddress, host_id: HostID,
                          ignore_dead: list[IPAddress], timeout: float) -> None:
        """Initiate remove node of host_id in initiator initiator_ip"""
        logger.info("remove_node for %s on %s", host_id, initiator_ip)
        await self.client.post("/storage_service/remove_node",
                               params = {"host_id": host_id,
                                         "ignore_nodes": ",".join(ignore_dead)},
                               host = initiator_ip, timeout = timeout)
        logger.debug("remove_node for %s finished", host_id)

    async def exclude_node(self, initiator_ip: IPAddress, hosts: list[HostID], timeout: float = 60) -> None:
        """Initiate exclude node of hosts in initiator initiator_ip"""
        logger.info("exclude_node for %s on %s", hosts, initiator_ip)
        await self.client.post("/storage_service/exclude_node",
                               params = {"hosts": ",".join(hosts)},
                               host = initiator_ip, timeout = timeout)
        logger.debug("exclude_node for %s finished", hosts)

    async def decommission_node(self, host_ip: str, timeout: float) -> None:
        """Initiate decommission node of host_ip"""
        logger.debug("decommission_node %s", host_ip)
        await self.client.post("/storage_service/decommission", host = host_ip,
                               timeout = timeout)
        logger.debug("decommission_node %s finished", host_ip)

    async def rebuild_node(self, host_ip: str, timeout: float, source_dc: str | None = None,
                           force: bool = False) -> None:
        """Initiate rebuild of a node with host_ip.

        `force` makes the node use `source_dc` even if it is unsafe to do so
        (it maps to `nodetool rebuild --force <source_dc>`).
        """
        logger.debug("rebuild_node %s source_dc=%s force=%s", host_ip, source_dc, force)
        params = {"source_dc": source_dc} if source_dc else {}
        if force:
            params["force"] = "true"
        await self.client.post("/storage_service/rebuild", host=host_ip,
                               timeout=timeout, params=params)
        logger.debug("rebuild_node %s finished", host_ip)

    async def get_gossip_generation_number(self, node_ip: str, target_ip: str) -> int:
        """Get the current generation number of `target_ip` observed by `node_ip`."""
        data = await self.client.get_json(f"/gossiper/generation_number/{target_ip}",
                                          host = node_ip)
        assert isinstance(data, int)
        return data

    async def get_joining_nodes(self, node_ip: str) -> list:
        """Get the list of joining nodes according to `node_ip`."""
        data = await self.client.get_json(f"/storage_service/nodes/joining", host=node_ip)
        assert isinstance(data, list)
        return data

    async def get_alive_endpoints(self, node_ip: str) -> list:
        """Get the list of alive nodes according to `node_ip`."""
        data = await self.client.get_json(f"/gossiper/endpoint/live", host=node_ip)
        assert isinstance(data, list)
        return data

    async def get_tokens(self, node_ip: str, endpoint: str | None = None) -> list:
        """Get a list of the tokens for the specified node."""

        data = await self.client.get_json(
            resource_uri="/storage_service/tokens" if endpoint is None else f"/storage_service/tokens/{endpoint}",
            host=node_ip,
        )
        assert isinstance(data, list)
        return data

    def _fail_if_injections_unavailable(self, injection: str) -> None:
        """Fail the test if its build mode compiles error injections out.

           Does nothing when the client was not told the build mode, since then
           there is nothing to check against.
        """
        if not error_injection_enabled(self.build_mode):
            pytest.fail(f"The error injection {injection} cannot be enabled because error "
                        f"injections are disabled in {self.build_mode} mode, so the test must be marked "
                        "with @pytest.mark.requires_error_injection")

    async def enable_injection(self, node_ip: str, injection: str, one_shot: bool, parameters: dict[str, Any] = {}) -> None:
        """Enable error injection named `injection` on `node_ip`. Depending on `one_shot`,
           the injection will be executed only once or every time the process passes the injection point.
           Note: this only has an effect in specific build modes: debug,dev,sanitize.
        """
        await self.client.post(f"/v2/error_injection/injection/{quote(injection, safe='')}",
                               host=node_ip, params={"one_shot": str(one_shot)}, json={ key: str(value) for key, value in parameters.items() })

    async def get_injection(self, node_ip: str, injection: str) -> list[dict[str, Any]]:
        """Read the state of the error injection named `injection` on `node_ip`.
           The returned information includes whether the error injections is
           active, as well as any parameters it might have.
           Note: this only has an effect in specific build modes: debug,dev,sanitize.
        """
        return await self.client.get_json(f"/v2/error_injection/injection/{quote(injection, safe='')}", host=node_ip)

    async def move_tablet(self, node_ip: str, ks: str, table: str, src_host: HostID, src_shard: int, dst_host: HostID, dst_shard: int, token: int, timeout: Optional[float] = None) -> None:
        await self.client.post(f"/storage_service/tablets/move", host=node_ip, timeout=timeout, params={
            "ks": ks,
            "table": table,
            "src_host": str(src_host),
            "src_shard": str(src_shard),
            "dst_host": str(dst_host),
            "dst_shard": str(dst_shard),
            "token": str(token)
        })

    async def quiesce_topology(self, node_ip: str) -> None:
        await self.client.post(f"/storage_service/quiesce_topology", host=node_ip)

    async def add_tablet_replica(self, node_ip: str, ks: str, table: str, dst_host: HostID, dst_shard: int, token: int, force: bool = False) -> None:
        await self.client.post(f"/storage_service/tablets/add_replica", host=node_ip, params={
            "ks": ks,
            "table": table,
            "dst_host": str(dst_host),
            "dst_shard": str(dst_shard),
            "token": str(token),
            "force": str(force).lower()
        })

    async def del_tablet_replica(self, node_ip: str, ks: str, table: str, host: HostID, shard: int, token: int, force: bool = False) -> None:
        await self.client.post(f"/storage_service/tablets/del_replica", host=node_ip, params={
            "ks": ks,
            "table": table,
            "host": str(host),
            "shard": str(shard),
            "token": str(token),
            "force": str(force).lower()
        })

    async def tablet_repair(self, node_ip: str, ks: str, table: str, token : int | str, hosts_filter: Optional[str] = None, dcs_filter: Optional[str] = None, timeout: Optional[float] = None, await_completion: bool = True, incremental_mode: Optional[str] = None) -> None:
        params={
            "ks": ks,
            "table": table,
            "tokens": str(token),
            "await_completion": str(await_completion).lower()
        }
        if incremental_mode is not None:
            params["incremental_mode"] = str(incremental_mode).lower()
        if hosts_filter:
            params["hosts_filter"] = hosts_filter
        if dcs_filter:
            params["dcs_filter"] = dcs_filter
        res = await self.client.post_json(f"/storage_service/tablets/repair", host=node_ip, timeout=timeout, params=params)
        return res

    async def convict(self, node_ip: str, host: HostID) -> None:
        await self.client.post(f"/failure_detector/convict/{host}", host=node_ip)

    async def enable_tablet_balancing(self, node_ip: str) -> None:
        await self.client.post(f"/storage_service/tablets/balancing", host=node_ip, params={"enabled": "true"})

    async def disable_tablet_balancing(self, node_ip: str, grace_period_in_seconds: str | int | None = None) -> None:
        params = {"enabled": "false"}
        if grace_period_in_seconds is not None:
            params["grace_period_in_seconds"] = str(grace_period_in_seconds)
        await self.client.post(f"/storage_service/tablets/balancing", host=node_ip, params=params)

    async def enable_tablet_resize(self, node_ip: str) -> None:
        await self.client.post(f"/storage_service/tablets/resize", host=node_ip, params={"enabled": "true"})

    async def disable_tablet_resize(self, node_ip: str) -> None:
        await self.client.post(f"/storage_service/tablets/resize", host=node_ip, params={"enabled": "false"})

    async def get_tablet_resize_enabled(self, node_ip: str) -> bool:
        return await self.client.get_json(f"/storage_service/tablets/resize", host=node_ip)

    async def create_vnode_tablet_migration(self, node_ip: str, ks: str) -> None:
        """Start vnodes-to-tablets migration for all tables in a keyspace"""
        await self.client.post(f"/storage_service/vnode_tablet_migrations/keyspaces/{ks}", host=node_ip)

    async def upgrade_node_to_tablets(self, node_ip: str) -> None:
        """Set the node's intended storage mode to tablets"""
        await self.client.put_json(f"/storage_service/vnode_tablet_migrations/node/storage_mode?intended_mode=tablets", host=node_ip)

    async def downgrade_node_to_vnodes(self, node_ip: str) -> None:
        """Set the node's intended storage mode to vnodes"""
        await self.client.put_json(f"/storage_service/vnode_tablet_migrations/node/storage_mode?intended_mode=vnodes", host=node_ip)

    async def get_vnode_tablet_migration_status(self, node_ip: str, ks: str, with_tablet_status: bool = False) -> dict:
        """Get vnodes-to-tablets migration status for a keyspace"""
        params = {"include": "tablet_status"} if with_tablet_status else {}
        return await self.client.get_json(f"/storage_service/vnode_tablet_migrations/keyspaces/{ks}", host=node_ip, params=params)

    async def finalize_vnode_tablet_migration(self, node_ip: str, ks: str) -> None:
        """Finalize vnodes-to-tablets migration for all tables in a keyspace"""
        await self.client.post(f"/storage_service/vnode_tablet_migrations/keyspaces/{ks}/finalization", host=node_ip)

    async def keyspace_upgrade_sstables(self, node_ip: str, ks: str) -> None:
        await self.client.get(f"/storage_service/keyspace_upgrade_sstables/{ks}", host=node_ip)

    async def keyspace_scrub_sstables(self, node_ip: str, ks: str, scrub_mode: str, table: str = "") -> None:
        params = {"scrub_mode": scrub_mode, **({"cf": table} if table else {})}
        await self.client.get(f"/storage_service/keyspace_scrub/{ks}", host=node_ip, params=params)

    async def disable_injection(self, node_ip: str, injection: str) -> None:
        await self.client.delete(f"/v2/error_injection/injection/{quote(injection, safe='')}", host=node_ip)

    async def get_enabled_injections(self, node_ip: str) -> list[str]:
        data = await self.client.get_json("/v2/error_injection/injection", host=node_ip)
        assert isinstance(data, list)
        assert all(isinstance(e, str) for e in data)
        return data

    async def message_injection(self, node_ip: str, injection: str) -> None:
        await self.client.post(f"/v2/error_injection/injection/{quote(injection, safe='')}/message", host=node_ip)

    async def get_injection_enter_count(self, node_ip: str, injection: str) -> int:
        """Return the current enter count for the given injection."""
        return await self.client.get_json(
            f"/v2/error_injection/injection/{quote(injection, safe='')}/enters",
            host=node_ip)

    async def wait_for_injection_enter(self, node_ip: str, injection: str, threshold: int = 1, deadline: float | None = None) -> None:
        """Poll until the injection's enter count reaches the threshold.
           Default threshold=1 waits for at least one enter.
        """
        if deadline is None:
            deadline = time.time() + 60.0

        async def _check():
            count = await self.get_injection_enter_count(node_ip, injection)
            return count if count >= threshold else None

        await wait_for(_check, deadline, label=f"injection_enter({injection})")

    async def wait_for_injection_enter_on_any(self, node_ips: list[str], injection: str, threshold: int = 1, deadline: float | None = None) -> None:
        """Poll until the injection's enter count, summed over the given nodes, reaches the threshold.
           Use it for an injection on a code path whose node can change, e.g. the topology
           coordinator, which moves to another node when group0 elects a new leader.
        """
        if deadline is None:
            deadline = time.time() + 60.0

        async def _check():
            # Stop as soon as the threshold is reached, so an unresponsive node
            # (e.g. the stalled old coordinator) doesn't fail the check.
            count = 0
            for ip in node_ips:
                count += await self.get_injection_enter_count(ip, injection)
                if count >= threshold:
                    return count
            return None

        await wait_for(_check, deadline, label=f"injection_enter({injection})")

    async def inject_disconnect(self, node_ip: str, ip_to_disconnect_from: str) -> None:
        await self.client.post(f"/v2/error_injection/disconnect/{ip_to_disconnect_from}", host=node_ip)

    async def get_logger_level(self, node_ip: str, logger: str) -> str:
        """Get logger level"""
        return await self.client.get_text(f"/system/logger/{logger}", host=node_ip)

    async def set_logger_level(self, node_ip: str, logger: str, level: str) -> None:
        """Set logger level"""
        assert level in ["debug", "info", "warning", "trace"]
        await self.client.post(f"/system/logger/{logger}?level={level}", host=node_ip)

    async def flush_keyspace(self, node_ip: str, ks: str) -> None:
        """Flush keyspace"""
        await self.client.post(f"/storage_service/keyspace_flush/{ks}", host=node_ip)

    async def flush_all_keyspaces(self, node_ip: str) -> None:
        """Flush all keyspaces"""
        await self.client.post(f"/storage_service/flush", host=node_ip)

    async def drain(self, node_ip: str) -> None:
        """Drain the node (flush + stop listening for connections)"""
        await self.client.post("/storage_service/drain", host=node_ip)

    async def disablebinary(self, node_ip: str) -> None:
        """Stop the CQL server, like `nodetool disablebinary`"""
        await self.client.delete("/storage_service/native_transport", host=node_ip)

    async def enablebinary(self, node_ip: str) -> None:
        """Start the CQL server, like `nodetool enablebinary`"""
        await self.client.post("/storage_service/native_transport", host=node_ip)

    async def backup(self, node_ip: str, ks: str, table: str, tag: str, dest: str, bucket: str, prefix: str, **kwargs) -> str:
        """Backup keyspace's snapshot"""
        params = {"keyspace": ks,
                  "table": table,
                  "endpoint": dest,
                  "bucket": bucket,
                  "prefix": prefix,
                  "snapshot": tag}
        # add optional args. for instance, "move_files".
        for key, value in kwargs.items():
            if isinstance(value, bool):
                params[key] = 'true' if value else 'false'
            else:
                assert any(isinstance(value, t) for t in (str, int, float))
                params[key] = value
        return await self.client.post_json(f"/storage_service/backup", host=node_ip, params=params)

    async def restore(self, node_ip: str, ks: str, cf: str, dest: str, bucket: str, prefix: str, sstables: list[str], scope: str = None, primary_replica_only=False) -> str:
        """Restore keyspace:table from backup"""
        params = {"keyspace": ks,
                  "table": cf,
                  "endpoint": dest,
                  "bucket": bucket,
                  "prefix": prefix,
                  "primary_replica_only": "true" if primary_replica_only else "false"}
        if scope is not None:
            params['scope'] = scope
        return await self.client.post_json(f"/storage_service/restore", host=node_ip, params=params, json=sstables)

    async def restore_tablets(self, node_ip: str, ks: str, cf: str, snap: str, datacenter: str, endpoint: str, bucket: str, manifests = None, prefix: str = '',
                              source_ks: Optional[str] = None, source_cf: Optional[str] = None, repair: Optional[str] = None) -> str:
        """Restore tablets from a single backup location. Without manifests, the node finds the manifest by the snapshot name."""
        backup_location = [
            {
                "datacenter": datacenter,
                "endpoint": endpoint,
                "bucket": bucket,
                "prefix": prefix,
                **({"manifests": manifests} if manifests is not None else {}),
            }
        ]
        return await self.restore_tablets_multidc(node_ip, ks, cf, snap, backup_location, source_ks, source_cf, repair=repair)

    async def restore_tablets_multidc(self, node_ip: str, ks: str, cf: str, snap: str, locations: list[dict],
                                      source_ks: Optional[str] = None, source_cf: Optional[str] = None,
                                      repair: Optional[str] = None) -> str:
        """Restore tablets from a list of per-datacenter backup locations"""
        params = {
            "keyspace": ks,
            "table": cf,
            "snapshot": snap,
            **({"source_keyspace": source_ks} if source_ks is not None else {}),
            **({"source_table": source_cf} if source_cf is not None else {}),
        }
        if repair is not None:
            params["repair"] = repair
        return await self.client.post_json(f"/storage_service/tablets/restore", host=node_ip, params=params, json=locations)

    async def take_snapshot(self, node_ip: str, ks: str, tag: str, tables: list[str] = None, ttl: Optional[str] = None) -> None:
        """Take keyspace snapshot"""
        params = { 'kn': ks, 'tag': tag }
        if tables:
            params['cf'] = ','.join(tables)
        if ttl is not None:
            params['ttl'] = ttl
        await self.client.post(f"/storage_service/snapshots", host=node_ip, params=params)

    async def take_cluster_snapshot(self, node_ip: str, ks: str, tag: str, tables: list[str] = None) -> None:
        """Take keyspace snapshot"""
        params = { 'keyspace': ks, 'tag': tag }
        if tables:
            params['table'] = ','.join(tables)
        await self.client.post(f"/storage_service/tablets/snapshots", host=node_ip, params=params)

    async def delete_snapshot(self, node_ip: str, tag: str, keyspace: str = "") -> None:
        """Delete a snapshot by tag, optionally filtered by keyspace"""
        params = {
            "tag": tag,
            **({"kn": keyspace} if keyspace else {}),
        }
        await self.client.delete("/storage_service/snapshots", host=node_ip, params=params)

    async def clear_cluster_snapshot(self, node_ip: str, tag: str) -> str:
        """Clear a cluster snapshot; returns the task id"""
        return await self.client.delete("/storage_service/tablets/snapshots", response_type="json",
                                        host=node_ip, params={"tag": tag})

    async def backup_cluster_snapshot_to_locations(self, node_ip: str, ks: str, snapshot: str, locations: list, tables: list[str] = None,
                                                   move_files: bool = False) -> str:
        """Backup cluster snapshot"""
        params = { 'keyspace': ks,
                   'snapshot': snapshot,
        }
        if tables:
            params['table'] = ','.join(tables)
        if move_files:
            params['move_files'] = 'true'
        return await self.client.post_json("/storage_service/tablets/backup", host=node_ip, params=params, json=locations)

    async def list_cluster_backup_at_locations(self, node_ip: str, ks: str, locations: list, tables: list[str] = None, snapshot: str = None) -> list:
        """List cluster snapshot backups at the given locations"""
        params = {}
        if ks:
            params['keyspace'] = ks
        if snapshot:
            params['snapshot'] = snapshot
        if tables:
            params['table'] = ','.join(tables)
        return await self.client.post_json("/storage_service/tablets/backup/list", host=node_ip, params=params, json=locations)


    async def backup_cluster_snapshot(self, node_ip: str, ks: str, snapshot: str, datacenter: str, endpoint: str, bucket: str, prefix: str, tables: list[str] = None) -> str:
        """Backup cluster snapshot"""
        return await self.backup_cluster_snapshot_to_locations(node_ip, ks, snapshot, [
            {
                "datacenter": datacenter,
                "endpoint": endpoint,
                "bucket": bucket,
                "prefix": prefix
            }
        ], tables = tables)

    async def take_cluster_snapshot_of_tables(self, node_ip: str, tag: str, tables: list[dict]) -> None:
        """Take a cluster snapshot of tables of any keyspaces.
        Each entry is {"keyspace": ..., "table": ...}; one without "table" selects the whole keyspace."""
        await self.client.post("/storage_service/tablets/snapshots", host=node_ip, params={'tag': tag}, json={'tables': tables})

    async def backup_cluster_snapshot_of_tables(self, node_ip: str, snapshot: str, locations: list, tables: list[dict]) -> str:
        """Backup a cluster snapshot of tables of any keyspaces. See take_cluster_snapshot_of_tables() for the entries."""
        return await self.client.post_json("/storage_service/tablets/backup", host=node_ip, params={'snapshot': snapshot},
                                           json={'locations': locations, 'tables': tables})

    async def list_cluster_backup(self, node_ip: str, ks: str, endpoint: str, bucket: str, prefix: str, tables: list[str] = None, snapshot: str = None ) -> list:
        """List cluster snapshot backup"""
        return await self.list_cluster_backup_at_locations(node_ip, ks, [
            {
                "endpoint": endpoint,
                "bucket": bucket,
                "prefix": prefix
            }
        ], tables = tables, snapshot=snapshot)

    async def cleanup_keyspace(self, node_ip: str, ks: str) -> None:
        """Cleanup keyspace"""
        await self.client.post(f"/storage_service/keyspace_cleanup/{ks}", host=node_ip)

    async def cleanup_all(self, node_ip: str, global_: bool = True):
        """Clean up all vnode-based keyspaces.

        With global_=True (the default) the cleanup runs cluster-wide via the
        topology coordinator. With global_=False only the given node is cleaned up,
        which is what `nodetool cleanup` with no arguments does.
        """
        params = None if global_ else {"global": "false"}
        await self.client.post("/storage_service/cleanup_all/", node_ip, params=params)

    async def load_new_sstables(self, node_ip: str, keyspace: str, table: str, primary_replica : bool = False, scope: str = "all", load_and_stream : bool = False) -> None:
        """Load sstables from upload directory"""
        params = {"cf": table,
                  "primary_replica_only": "true" if primary_replica else "false",
                  "scope": scope,
                  "load_and_stream": "true" if load_and_stream else "false"}
        await self.client.post(f"/storage_service/sstables/{keyspace}", host=node_ip, params=params)

    async def drop_sstable_caches(self, node_ip: str) -> None:
        """Drop sstable caches"""
        await self.client.post(f"/system/drop_sstable_caches", host=node_ip)

    async def get_shard_to_numa_node_mapping(self, node_ip: str) -> list[int]:
        """Return the shard-to-NUMA-node mapping (index = shard, value = NUMA node ID)."""
        return await self.client.get_json("/system/shard_to_numa_node_mapping", host=node_ip)

    async def keyspace_flush(self, node_ip: str, keyspace: str, table: Optional[str] = None) -> None:
        """Flush the specified or all tables in the keyspace"""
        url = f"/storage_service/keyspace_flush/{keyspace}"
        if table is not None:
            url += f"?cf={table}"
        await self.client.post(url, host=node_ip)

    async def compact(self, node_ip: str) -> None:
        """Compact all keyspaces on the node"""
        await self.client.post("/storage_service/compact", host=node_ip)

    async def keyspace_compaction(self, node_ip: str, keyspace: str, table: Optional[str] = None, consider_only_existing_data: bool = False,
                                  flush_memtables: bool = True) -> None:
        """Compact the specified or all tables in the keyspace"""
        url = f"/storage_service/keyspace_compaction/{keyspace}"
        params = {
            "consider_only_existing_data": str(consider_only_existing_data),
            "flush_memtables": str(flush_memtables),
        }
        if table is not None:
            params["cf"] = table
        await self.client.post(url, host=node_ip, params=params)

    async def stop_compaction(self, node_ip: str, type: str) -> None:
        """Stop compaction of a given type"""
        url = f"/compaction_manager/stop_compaction?type={type}"
        await self.client.post(url, host=node_ip)

    async def logstor_compaction(self, node_ip: str, major: bool = False) -> None:
        """Trigger logstor compaction"""
        url = "/storage_service/logstor_compaction"
        params = {"major": "true" if major else "false"}
        await self.client.post(url, host=node_ip, params=params)

    async def get_load(self, node_ip: str) -> float:
        """Get the disk space the storage of the node takes, which is the load it reports"""
        return await self.client.get_json("/storage_service/load", host=node_ip)

    async def get_table_disk_space_used(self, node_ip: str, keyspace: str, table: str, total: bool = False) -> int:
        """Get the live, or total, disk space the storage of the table takes on the node"""
        metric = "total_disk_space_used" if total else "live_disk_space_used"
        return await self.client.get_json(f"/column_family/metrics/{metric}/{keyspace}:{table}", host=node_ip)

    async def dump_llvm_profile(self, node_ip : str):
        """Dump llvm profile to disk that can later be used for PGO or coverage reporting.
           no-op if the scylla binary is not instrumented."""
        url = "/system/dump_llvm_profile"
        await self.client.post(url, host=node_ip)

    async def upgrade_to_raft_topology(self, node_ip: str) -> None:
        """Start the upgrade to raft topology"""
        await self.client.post("/storage_service/raft_topology/upgrade", host=node_ip)

    async def raft_topology_upgrade_status(self, node_ip: str) -> str:
        """Returns the current state of upgrade to raft topology"""
        data = await self.client.get_json("/storage_service/raft_topology/upgrade", host=node_ip)
        assert isinstance(data, str)
        return data

    async def get_raft_leader(self, node_ip: str, group_id: Optional[str] = None) -> Optional[HostID]:
        """Returns host ID of the current leader of the given raft group as seen by the registry on the contact node,
           or None when it knows no leader (the server reports that as the all-zero UUID).
           When group_id is not specified, group0 is used."""
        params = {}
        if group_id:
            params["group_id"] = group_id
        data = await self.client.get_json("/raft/leader_host", host=node_ip, params=params)
        return None if uuid.UUID(data).int == 0 else HostID(data)

    async def _repair_failure_reason(self, node_ip: str, sequence_number: int) -> str:
        """Look up why a vnode repair failed.

        repair_status only reports the enum, the reason lives in the coordinator's
        task. User started repairs are kept for user_task_ttl_in_seconds (1h by
        default), so the error is still retrievable right after the failure. This
        keeps a CI failure diagnosable from the test report alone, without the
        node logs. The lookup is bounded so that an unresponsive node delays the
        repair failure by seconds rather than by the default request timeout.
        """
        try:
            tasks = await self.get_tasks(node_ip, "repair", timeout=REPAIR_FAILURE_REASON_TIMEOUT)
            task_id = next(t["task_id"] for t in tasks if t["sequence_number"] == sequence_number)
            status = await self.get_task_status(node_ip, task_id, timeout=REPAIR_FAILURE_REASON_TIMEOUT)
            return status.get("error") or f"no error recorded, task state={status.get('state')}"
        except Exception as e:
            return f"unavailable ({type(e).__name__}: {e})"

    async def repair(self, node_ip: str, keyspace: str, table: str, ranges: str = '', small_table_optimization: bool = False, ignore_nodes: str = '') -> None:
        """Repair the given table and wait for it to complete"""
        vnode_keyspaces = await self.client.get_json(f"/storage_service/keyspaces", host=node_ip, params={"replication": "vnodes"})
        if keyspace in vnode_keyspaces:
            if ranges:
                params = {"columnFamilies": table, "ranges": ranges}
            else:
                params = {"columnFamilies": table}
            if small_table_optimization:
                params["small_table_optimization"] = "true"
            if ignore_nodes:
                params["ignore_nodes"] = ignore_nodes
            sequence_number = await self.client.post_json(f"/storage_service/repair_async/{keyspace}", host=node_ip, params=params)
            status = await self.client.get_json(f"/storage_service/repair_status", host=node_ip, params={"id": str(sequence_number)})
            if status != 'SUCCESSFUL':
                reason = await self._repair_failure_reason(node_ip, sequence_number)
                raise Exception(f"Repair id {sequence_number} on node {node_ip} for table {keyspace}.{table} failed: status={status}, reason={reason}")
        else:
            if ranges:
                raise ValueError(f"Ranges parameter is not supported for tablet keyspaces")
            params={
                "ks": keyspace,
                "table": table,
                "tokens": "all",
                "await_completion": "true",
            }
            await self.client.post_json(f"/storage_service/tablets/repair", host=node_ip, params=params)

    async def repair_and_wait(self, node_ip: str, keyspace: str = "", table: str = "", data_centers: str = "") -> None:
        """Issue repair_async and poll repair_status until completion.

        If keyspace is empty, repairs all non-system keyspaces.
        """
        params = {k: v for k, v in (("columnFamilies", table), ("dataCenters", data_centers)) if v}
        if not keyspace:
            keyspaces = await self.client.get_json("/storage_service/keyspaces", host=node_ip, params={"type": "non_local_strategy"})
            for ks in keyspaces:
                await self._repair_keyspace(node_ip, ks, params)
        else:
            await self._repair_keyspace(node_ip, keyspace, params)

    async def _repair_keyspace(self, node_ip: str, keyspace: str, params: dict) -> None:
        """Repair a single keyspace and wait for completion."""
        sequence_number = await self.client.post_json(
            f"/storage_service/repair_async/{keyspace}", host=node_ip, params=params or None)
        status = await self.client.get_json(
            "/storage_service/repair_status", host=node_ip, params={"id": str(sequence_number)})
        if status != "SUCCESSFUL":
            raise RuntimeError(f"Repair on {node_ip} failed: keyspace={keyspace}, sequence_number={sequence_number}, status={status}")

    async def repair_async(self, node_ip: str, keyspace: str, params: Optional[dict[str, str]] = None) -> int:
        """Start a vnode repair of the keyspace and return its sequence number without waiting for it."""
        return await self.client.post_json(f"/storage_service/repair_async/{keyspace}", host=node_ip, params=params)

    async def repair_async_status(self, node_ip: str, keyspace: str, sequence_number: int) -> str:
        """Return the current status of a repair started with repair_async, without waiting for it.

        This is the legacy GET /storage_service/repair_async/{keyspace}?id=<n> endpoint, which returns
        RUNNING, SUCCESSFUL or FAILED.
        """
        return await self.client.get_json(f"/storage_service/repair_async/{keyspace}", host=node_ip,
                                          params={"id": str(sequence_number)})

    def __get_autocompaction_url(self, keyspace: str, table: Optional[str] = None) -> str:
        """Return autocompaction url for the given keyspace/table"""
        return f"/storage_service/auto_compaction/{keyspace}" if not table else \
            f"/column_family/autocompaction/{keyspace}:{table}"

    async def enable_autocompaction(self, node_ip: str, keyspace: str, table: Optional[str] = None) -> None:
        """Enable autocompaction for the given keyspace/table"""
        await self.client.post(self.__get_autocompaction_url(keyspace, table), host=node_ip)

    async def disable_autocompaction(self, node_ip: str, keyspace: str, table: Optional[str] = None) -> None:
        """Disable autocompaction for the given keyspace/table"""
        await self.client.delete(self.__get_autocompaction_url(keyspace, table), host=node_ip)

    async def retrain_dict(self, node_ip: str, keyspace: str, table: str):
        url = f"/storage_service/retrain_dict?keyspace={keyspace}&cf={table}"
        await self.client.post_json(url, host=node_ip)

    async def estimate_compression_ratios(self, node_ip: str, keyspace: str, table: str):
        url = f"/storage_service/estimate_compression_ratios?keyspace={keyspace}&cf={table}"
        return await self.client.get_json(url, host=node_ip)

    async def get_sstable_info(self, node_ip: str, keyspace: Optional[str] = None, table: Optional[str] = None):
        url = "/storage_service/sstable_info"
        params = []
        if keyspace:
            params.append(f"keyspace={keyspace}")
        if table:
            params.append(f"cf={table}")
        if params:
            url += f"?{'&'.join(params)}"

        data = await self.client.get_json(url, host=node_ip)
        assert isinstance(data, list)
        return data

    async def get_task_status(self, node_ip: str, task_id: str, timeout: Optional[float] = None):
        return await self.client.get_json(f'/task_manager/task_status/{task_id}', host=node_ip, timeout=timeout)

    async def get_tasks(self, node_ip: str, module: str, timeout: Optional[float] = None):
        return await self.client.get_json(f'/task_manager/list_module_tasks/{module}', host=node_ip, timeout=timeout)

    async def wait_task(self, node_ip: str, task_id: str):
        return await self.client.get_json(f'/task_manager/wait_task/{task_id}', host=node_ip)

    async def abort_task(self, node_ip: str, task_id: str):
        await self.client.post(f'/task_manager/abort_task/{task_id}', host=node_ip)

    async def get_config(self, node_ip: str, id: str):
        return await self.client.get_json(f'/v2/config/{id}', host=node_ip)

    async def set_trace_probability(self, node_ip: str, probability: float) -> None:
        await self.client.post(
            resource_uri="/storage_service/trace_probability",
            host=node_ip,
            params={"probability": probability},
        )

    async def describe_ring(self, node_ip: str, keyspace: str, table: Optional[str] = None) -> Any:
        params = None
        if (table):
            params = {"table": table}
        return await self.client.get_json(f'/storage_service/describe_ring/{keyspace}', host=node_ip, params=params)

    async def range_to_endpoint_map(self, node_ip: str, keyspace: str, table: Optional[str] = None) -> Any:
        params = None
        if (table):
            params = {"cf": table}
        return await self.client.get_json(f'/storage_service/range_to_endpoint_map/{keyspace}', host=node_ip, params=params)

    async def natural_endpoints(self, node_ip: str, keyspace: str, table: str, key: str) -> Any:
        params = {"cf": table, "key": key}
        return await self.client.get_json(f'/storage_service/natural_endpoints/{keyspace}', host=node_ip, params=params)

    async def reload_raft_topology_state(self, node_ip: str):
        await self.client.post("/storage_service/raft_topology/reload", node_ip)

    async def tokens_endpoint(self, node_ip: str, keyspace: Optional[str] = None, table: Optional[str] = None) -> Any:
        params = {}
        if keyspace:
            params['keyspace'] = keyspace
        if table:
            params['cf'] = table
        return await self.client.get_json('/storage_service/tokens_endpoint', host=node_ip, params=params)

    async def log(self, node_ip: str, message: str, level: str = "info") -> None:
        """Log a message at the given level"""
        assert level in ["trace", "debug", "info", "warn", "error"]
        await self.client.post(f"/system/log", host=node_ip, params={"message": message, "level": level})

    def close(self):
        """Close the client and release resources (connectors, file descriptors)"""
        self.client.close()


class ScyllaMetricsLine:
    def __init__(self, name: str, labels: dict, value: float):
        self.name = name
        self.labels = labels
        self.value = value

    @staticmethod
    def from_string(line: str):
        labels_start = line.find('{')
        labels_finish = line.find('}')
        if labels_start == -1 or labels_finish == -1:
            return None
        name = line[:labels_start].strip()
        label_str = line[labels_start + 1:labels_finish]
        if not label_str.strip():
            labels = {}
        else:
            items = [kv.split('=') for kv in label_str.split(',') if kv]
            labels = {k.strip(): v.strip().strip('"') for k, v in items}
        value = float(line[labels_finish + 2:])
        return ScyllaMetricsLine(name, labels, value)

class ScyllaMetrics:
    def __init__(self, lines: list[str]):
        self.lines: list[str] = lines

    def lines_by_prefix(self, prefix: str):
        """Returns all metrics whose name starts with a prefix, e.g.
           metrics.lines_by_prefix('scylla_hints_manager_')
        """
        return [l for l in self.lines if l.startswith(prefix)]

    def _labels_match(self, metric_labels: dict, filter_labels: dict):
        return all(metric_labels.get(k) == str(v) for k, v in filter_labels.items())

    def get(self, name: str, labels = {}):
        """Get the metric value by name, optionally filtering by labels.

        The name parameter is used to filter metrics by prefix - all metrics whose
        names start with the given string will be considered. The labels parameter
        is a dictionary of key-value pairs used to further filter the metrics.

        Example:
            metrics.get('scylla_transport_cql_errors_total',
                       {'type': 'protocol_error', 'shard': '0'})

        Returns the sum of all matching metric values, or None if no matches found.
        """
        values = [
            parsed_line.value
            for l in self.lines_by_prefix(name)
            if (parsed_line := ScyllaMetricsLine.from_string(l)) is not None
            and self._labels_match(parsed_line.labels, labels)
        ]
        return sum(values) if values else None

class ScyllaMetricsClient:
    """Async Scylla Metrics API client"""

    def __init__(self, port: int = 9180):
        self.client = TCPRESTClient(port)

    async def query(self, server_ip: IPAddress, timeout: Optional[float] = None, *,
                    names: Sequence[str] = (), labels: Mapping[str, str] = {}) -> ScyllaMetrics:
        """Fetch the node's metrics, optionally filtered by name and labels.

        The node applies the filters before aggregation and rendering. It still
        collects all metrics, but excluded metrics are not aggregated, rendered,
        or sent, reducing the overhead of repeated polling.

        Args:
            names: Metric names to return. A trailing '*' matches any suffix,
                e.g. 'scylla_hints_manager_*'.
            labels: Mapping of label names to regular expressions. Each expression
                must match the entire label value. A missing label is treated as
                an empty string, so metrics without it are dropped unless the
                expression matches ''. Label filters apply to all metric families,
                independently of the name filter. A label name that no metric of
                the node has is ignored.
        """
        params = MultiDict([("__name__", name) for name in names])
        params.extend(labels)
        data = await self.client.get_text('/metrics', host=server_ip, params=params, timeout=timeout)
        return ScyllaMetrics(data.split('\n'))


class InjectionHandler():
    """An async client for communicating with injected code by REST API"""
    def __init__(self, api: ScyllaRESTAPIClient, injection: str, node_ip: str):
        self.api = api
        self.injection = injection
        self.node_ip = node_ip

    async def message(self) -> None:
        await self.api.message_injection(self.node_ip, self.injection)

@asynccontextmanager
async def inject_error(api: ScyllaRESTAPIClient, node_ip: IPAddress, injection: str,
                       parameters: dict[str, Any] = {}) -> AsyncIterator[InjectionHandler]:
    """Attempts to inject an error. Works only in build modes with error injection
       (see skip_types.error_injection_enabled()), and fails a test that asks for one otherwise.
       Intended for suites that start their own Scylla (e.g. cluster), so the build mode
       is known. Suites that can run against a foreign server (e.g. cqlpy) should keep
       their own skipping helper.
       This is a context manager for enabling and disabling when done, therefore it can't be
       used for one shot.
    """
    api._fail_if_injections_unavailable(injection)
    await api.enable_injection(node_ip, injection, False, parameters)
    enabled = await api.get_enabled_injections(node_ip)
    logging.info(f"Error injections enabled on {node_ip}: {enabled}")
    # Sanity check that the node enabled the injection.
    if injection not in enabled:
        pytest.fail(f"Enabling the error injection {injection} on {node_ip} had no effect. "
                    f"Error injections enabled on the node: {enabled}")
    try:
        yield InjectionHandler(api, injection, node_ip)
    finally:
        logger.info(f"Disabling error injection {injection}")
        await api.disable_injection(node_ip, injection)


async def inject_error_one_shot(api: ScyllaRESTAPIClient, node_ip: IPAddress, injection: str, parameters: dict[str, Any] = {}) -> InjectionHandler:
    """Attempts to inject an error. Works only in build modes with error injection
       (see skip_types.error_injection_enabled()), and fails a test that asks for one otherwise.
       Intended for suites that start their own Scylla (e.g. cluster), so the build mode
       is known. Suites that can run against a foreign server (e.g. cqlpy) should keep
       their own skipping helper.
       This is a one-shot injection enable.
    """
    api._fail_if_injections_unavailable(injection)
    logger.info(f"Enabling one-shot error injection {injection} on {node_ip}")
    await api.enable_injection(node_ip, injection, True, parameters)
    # We can't do the sanity check from inject_error here because the one-shot
    # injection might be entered and disabled at this point.
    return InjectionHandler(api, injection, node_ip)


async def read_barrier(api: ScyllaRESTAPIClient, node_ip: IPAddress, group_id: Optional[str] = None,
                       timeout: Optional[int] = None) -> None:
    """ Issue a read barrier on the specific host for the group_id.

        :param api: the REST API client
        :param node_ip: the node IP address for which the read barrier will be posted
        :param group_id: the optional group id (default=group0)
        :param timeout: the optional timeout in seconds (for the Raft operation on the node)
    """
    params = {}
    if group_id is not None:
        params["group_id"] = group_id
    if timeout is not None:
        params["timeout"] = str(timeout)

    await api.client.post("/raft/read_barrier", host=node_ip, params=params)


async def wait_for_apply_committed(api: ScyllaRESTAPIClient, node_ip: IPAddress, group_id: Optional[str] = None,
                                   timeout: Optional[int] = None) -> int:
    """ Wait until the specific host applies all entries of group_id it knows to be committed.

        Unlike read_barrier, it doesn't require a quorum.

        :param api: the REST API client
        :param node_ip: the node IP address on which to wait
        :param group_id: the optional group id (default=group0)
        :param timeout: the optional timeout in seconds (for the Raft operation on the node)
        :return: the index of the last entry the host waited for
    """
    params = {}
    if group_id is not None:
        params["group_id"] = group_id
    if timeout is not None:
        params["timeout"] = str(timeout)

    return await api.client.post_json("/raft/wait_for_apply_committed", host=node_ip, params=params)


def get_host_api_address(host: Host) -> IPAddress:
    """ Returns the API address of the host.

        The API address can be different than the RPC (node) address under certain circumstances.
        In particular, in case the RPC address has been modified.
    """
    return host.listen_address if host.listen_address else host.address
