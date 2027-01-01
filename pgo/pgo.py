#!/usr/bin/env python3
# -*- coding: utf-8 -*-
#
# Copyright (C) 2023-present ScyllaDB
#

#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

from collections.abc import Coroutine, AsyncIterator, Callable
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any, Optional
import asyncio
import contextlib
import glob
import hashlib
import json
import logging
import os
import pathlib
import random
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import typing
import uuid

################################################################################
# Common aliases.

PathLike = str | pathlib.Path
T = typing.TypeVar('T')

@dataclass
class Process:
    p: asyncio.subprocess.Process
    argv: list[str]
    logfile: Optional[PathLike]
    def __str__(self) -> str:
        status = self.p.returncode if self.p.returncode is not None else 'running'
        return f"PID={self.p.pid} argv={self.argv}, status={status}"

@dataclass
class ProcessError(Exception):
    proc: Process

# process outcome = (process metadata, stdout contents if captured, stderr contents if captured)
ProcessOutcome = tuple[Process, Optional[bytes], Optional[bytes]]

def q(s: PathLike):
    return shlex.quote(str(s))

################################################################################
# Loggers

module_logger = logging.getLogger("pgo")
config_logger = module_logger.getChild("config")
process_logger = module_logger.getChild("processes")
training_logger = module_logger.getChild("training")

# If set, stdout and stderr of child processes will be output on the stdout
# and stderr of the script, and less urgent log levels will be enabled.
SUBPROCESS_OUTPUT: ContextVar[bool] = ContextVar('SUBPROCESS_OUTPUT', default=False)

# If set, less urgent log levels will be printed to stdout.
VERBOSE: ContextVar[bool] = ContextVar('VERBOSE', default=False)

# If set, every child process $pid will have its stdout and stderr logged to
# {LOGDIR.get()}/$pid.log
LOGDIR: ContextVar[Optional[str]] = ContextVar('LOGDIR')

# If set, all output of the script will be written to this path. Both all logs
# and all subprocess outputs.
GLOBAL_LOGFILE: ContextVar[Optional[str]] = ContextVar('GLOBAL_LOGFILE', default=None)

################################################################################
# Environment

NODE_CPUSETS: ContextVar[Optional[list[str]]] = ContextVar('NODE_CPUSETS')
CS_CPUSET: ContextVar[Optional[str]] = ContextVar('CS_CPUSET')

def configure_cpusets():
    """
    Let's try to schedule Scylla nodes on separate cpusets, and the load generators on yet
    different cpuset, to speed up the training and/or allow for reasonable tests.
    """
    num_cpus = os.cpu_count()
    if num_cpus >= 12:
        config_logger.info(f"{num_cpus} (>=12) CPUs available")
        NODE_CPUSETS.set([f"0,{num_cpus//2}", f"1,{1+num_cpus//2}", f"2,{2+num_cpus//2}"])
        CS_CPUSET.set(f"3-{num_cpus//2-1},{3+num_cpus//2}-{num_cpus-1}")
    else:
        config_logger.info(f"{num_cpus} (<12) CPUs available")
        config_logger.warning(f"Due to a small number of available CPUs, the training will be run in overprovisioned mode: load generators and Scylla nodes will share cores. This will make the training much slower. This slowness could also result in an inaccurate (unrealistic) profile.")
        NODE_CPUSETS.set(None)
        CS_CPUSET.set(None)
    config_logger.info(f"Choosing cpusets for nodes: {NODE_CPUSETS.get()}")
    config_logger.info(f"Choosing cpuset for load generators: {CS_CPUSET.get()}")

################################################################################
# Child process utilities

@contextlib.asynccontextmanager
async def with_context(ctx: ContextVar[T], val: T) -> AsyncIterator[None]:
    x = ctx.set(val)
    try:
        yield None
    finally:
        ctx.reset(x)

async def clean_gather(*coros: Coroutine) -> list:
    """Differs from asyncio.gather() in that it cancels all other tasks when one
    fails, and waits for the cancellations to complete.
    """
    async with asyncio.TaskGroup() as tg:
        return await asyncio.gather(*[tg.create_task(c) for c in coros])

def shielded(coro: Coroutine) -> Coroutine:
    """Launches a task wrapping `coro` and returns a coroutine which reliably
    awaits the task.

    The returned coroutine (and the task it awaits) cannot be cancelled from
    the outside. `await` called on the returned coroutine, when cancelled, will
    still wait until the `coro` task exits. The task won't see the cancellation
    request.

    This is mainly useful for preventing cleanup tasks ("destructors") from
    being interrupted.
    """
    return _shielded(asyncio.create_task(coro))

async def _shielded(task: asyncio.Task):
    try:
        await asyncio.shield(task)
    finally:
        await task

def cancel_process(proc: Process, timeout: Optional[float] = None, sig: int = signal.SIGINT) -> Coroutine:
    """Cancels a child process spawned with run().

    If the child process has already exited, does nothing. Otherwise sends a
    SIGINT to its process group and returns a coroutine which waits (with an
    optional timeout) for the child to exit. This coroutine is shielded from
    cancellation -- if cancelled, it will defer the cancel until the child
    exits or the wait times out.

    Note that the proper way to cancel the child is to send a SIGINT to its
    PGID, not just its PID. This is how most programs (e.g. shells) expect to
    be cancelled, because sending SIGINT to the entire process group is what
    terminals do when they receive Ctrl+C. So e.g. if our child process is a
    shell which has spawned its own child, sending SIGINT just to the shell
    would kill only the shell, but its own child would not see the SIGINT,
    staying alive even after its parent shell and its grandparent script exit.

    Assumes the PGID of `proc` is equal to its PID, as is set up by default by
    run().
    """
    # This purpose of this optimistic early return is just to avoid log spam.
    # (If the process has exited, "Cancelling" in logs would be misleading).
    if proc.p.returncode is not None:
        # This proc.p.wait() should be a no-op.
        return proc.p.wait()
    return shielded(_cancel_process(proc=proc, timeout=timeout, sig=sig))

async def _cancel_process(proc: Process, timeout: Optional[float], sig: int) -> None:
    process_logger.info(f"Cancelling (using signal {sig}) PIDG of {proc}")
    try:
        os.killpg(proc.p.pid, sig)
    except ProcessLookupError:
        # This either means that the child's entire process group already quit,
        # or that the child's PGID is different from its PID.
        # The latter means that the programmer is breaking the assumptions of
        # cancel_process(), so let's check against that prophylactically.
        try:
            assert os.getpgid(proc.p.pid) == proc.p.pid
        except ProcessLookupError:
            # Seems that the process really quit. That's OK.
            pass
    try:
        async with asyncio.timeout(timeout):
            await proc.p.wait()
    except asyncio.TimeoutError as e:
        process_logger.error(f"Error waiting for {proc}: wait timeout ({timeout}s) exceeded. Moving on without further wait. The process might be still alive after this script exits.")
        raise
    except BaseException as e:
        process_logger.error(f"Error waiting for {proc}: {e}. The process might be still alive after this script exits.")
        raise

async def run(command: list[str], cpuset: Optional[str] = None, **kwargs) -> Process:
    """Spawns a child process.

    kwargs are passed through to Popen().

    The child is ran in its own process group (with PGID equal to its PID),
    (unless process_group is explicitly set in kwargs). This is so that a
    Ctrl+C sent to the script doesn't automatically send SIGINT to children.
    This is important because an uninvited interruption of a child process
    could easily mess up some cleanup procedures, and we don't want cleanups
    to be interrupted, lest something is leaked when the script exits.
    """
    cmd = list(command)
    if cpuset:
        cmd = ["taskset", "-c", cpuset] + cmd

    orig_cmd = cmd[:] # Copy the command here for the purpose of logging, before it's uglified up by the wrappers below.

    downstream_kwargs = dict()
    downstream_kwargs.update(kwargs)
    downstream_kwargs.setdefault("process_group", 0)

    # Optionally log standard streams to the per-process log and to the global log.
    logdir = LOGDIR.get()
    global_logfile = GLOBAL_LOGFILE.get()
    n_handlers = bool(logdir) + bool(global_logfile)
    if n_handlers > 0:
        cmd = ["bash", "-c", 'exec 1> >(tee -a /dev/fd/3 >&1); exec 2> >(tee -a /dev/fd/3 >&2); exec "$@"', "run()"] + cmd
    if global_logfile:
        if n_handlers > 1:
            cmd = ["bash", "-c", 'exec 3> >(tee >(ts "%Y-%m-%d %H:%M:%.S" >>"$0") >&3); exec "$@"', global_logfile] + cmd
        else:
            cmd = ["bash", "-c", 'exec 3> >(ts "%Y-%m-%d %H:%M:%.S" >>"$0"); exec "$@"', global_logfile] + cmd
        n_handlers -= 1
    if logdir:
        if n_handlers > 1:
            cmd = ["bash", "-c", 'exec 3> >(tee -a "$0"/$$.log >&3); exec "$@"', logdir] + cmd
        else:
            cmd = ["bash", "-c", 'exec 3>>"$0"/$$.log; exec "$@"', logdir] + cmd
        n_handlers -= 1

    if not SUBPROCESS_OUTPUT.get():
        downstream_kwargs.setdefault("stdout", asyncio.subprocess.DEVNULL)
        downstream_kwargs.setdefault("stderr", asyncio.subprocess.DEVNULL)

    process_logger.info(f"Running a process: {orig_cmd}")
    p = await asyncio.create_subprocess_exec(*cmd, **downstream_kwargs)

    logfile = f"{logdir}/{p.pid}.log" if logdir else None
    proc = Process(p, orig_cmd, logfile)
    process_logger.debug(f"Started {proc}")
    return proc

async def wait(proc: Process) -> ProcessOutcome:
    """Waits for a process spawned with run() to exit.

    If the wait is cancelled, the child process is cancelled,
    and the wait doesn't return until the child exits.
    """
    process_logger.debug(f"Waiting for {proc}")
    try:
        o, e = await proc.p.communicate()
        process_logger.debug(f"Reaped {proc}")
        return (proc, o, e)
    finally:
        await cancel_process(proc)

async def run_checked(command: list[str], **kwargs) -> ProcessOutcome:
    """Runs a process to completion.

    Checks that it exited with code 0, otherwise raises an exception.
    Convenience wrapper over run() and wait().
    """
    proc, stdout, stderr = await wait(await run(command, **kwargs))
    assert proc.p.returncode is not None
    if proc.p.returncode != 0:
        raise ProcessError(proc)
    return proc, stdout, stderr

async def query(command: list[str], **kwargs) -> bytes:
    """Runs a process and returns its stdout's contents. Convenience wrapper over run_checked."""
    proc, stdout, stderr = await run_checked(command, stdout=asyncio.subprocess.PIPE, **kwargs)
    assert type(stdout) == bytes
    return stdout

async def bash(command: str, **kwargs) -> ProcessOutcome:
    """Runs a bash command. Convenience wrapper over run_checked."""
    return await run_checked(["bash", "-c", command], **kwargs)

################################################################################
# Scylla cluster utilities

async def wait_for_node(proc: Process, addr: str, timeout: Optional[float] = None):
    """Waits for the Scylla node to start serving traffic (by opening its CQL port).
    Raises a timeout exception if the optional `timeout` elapses or if the node process
    exits before opening the port.
    """
    cql_port = 9042
    async with asyncio.TaskGroup() as tg:
        tasks: list[asyncio.Task] = [
            died := tg.create_task(proc.p.wait()),
            started := tg.create_task(wait_for_port(addr, cql_port)),
        ]
        done, not_done = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED, timeout=timeout)
        for t in tasks:
            t.cancel()
    if started in done:
        return
    elif died in done:
        training_logger.error(f"Node {addr} died before opening the CQL port ({cql_port}).")
        raise asyncio.TimeoutError
    else:
        training_logger.error(f"Node {addr} did not open the CQL port ({cql_port}) within the arbitrary timeout ({timeout} seconds).")
        raise asyncio.TimeoutError

# We attempt to randomize cluster names in order to prevent accidental spooky
# inter-cluster talk when the script is run concurrently with
# other instances of Scylla (possibly from other invocation of the script)
# on the same machine.
def cluster_metadata(workdir: PathLike) -> dict:
    """Reads the cluster metadata file for a given cluster workdir.
    If there is no metadata file, creates it and initializes its parameters with arbitrarily chosen arguments.
    """
    fname = f"{workdir}/cluster_metadata"
    if os.path.exists(fname):
        with open(fname, "r") as f:
            res = json.load(f)
        assert res["name"] and res["subnet"]
        return res
    else:
        subnet = f"127.{random.randrange(0,256)}.{random.randrange(0,256)}"
        name = fr"PGO:{workdir}:{uuid.uuid1()}"
        res = {"subnet": subnet, "name": name}
        with open(fname, "w") as f:
            json.dump(res, f)
        return res

class AddressAlreadyInUseException(Exception):
    def __init__(self, addresses, diagnostics):
        super().__init__(f"Attempted to start a cluster with addresses {','.join(addresses)}, but some of them appear to be already used:\n{diagnostics}")

def concat_lists_with_separator(lists: list[list[T]], sep: T) -> list:
    """concat_lists_with_separator([["src", "x"], ["src", "y"], ["src", "z"]], "|") == ["src", "x", "|", "src", "y", "|", "src", "z"]
    """
    res: list = []
    for x in lists:
        res.extend(x)
        res.append(sep)
    return res[:-1]

async def validate_addrs_unused(addresses: list[str]) -> None:
    """Checks that there are no TCP sockets listening on any of the addresses.
    If such sockets exist, raises an exception.
    """
    # ss_filter looks like this: src 127.0.0.1 | src 127.0.0.2 | src 127.0.0.3
    ss_filter = concat_lists_with_separator([["src", x] for x in addresses], "|")

    ss_command = ["ss", "--tcp", "--numeric", "--listening", "--no-header", "--processes"] + ss_filter
    ss_output = (await query(ss_command)).strip()
    if ss_output:
        diagnostics = f"Command: {shlex.join(ss_command)}\nOutput (expected empty):\n{ss_output.decode()}"
        raise AddressAlreadyInUseException(addresses, diagnostics)

def write_rackdc_properties(cluster_workdir: PathLike, addr: str, dc: str, rack: str) -> None:
    """Write a node-local rack/DC configuration file for the snitch."""
    conf_dir = os.path.realpath(f"{cluster_workdir}/{addr}/conf")
    os.makedirs(conf_dir, exist_ok=True)
    with open(f"{conf_dir}/cassandra-rackdc.properties", "w") as f:
        f.write(f"dc={dc}\n")
        f.write(f"rack={rack}\n")

def prepare_node_conf(cluster_workdir: PathLike, addr: str, dc: str, rack: str) -> None:
    """Populate a node-local conf directory and apply its rack/DC settings."""
    node_workdir = os.path.realpath(f"{cluster_workdir}/{addr}")
    conf_dir = f"{node_workdir}/conf"
    if not os.path.exists(conf_dir):
        shutil.copytree(os.path.realpath("../conf"), conf_dir)
    write_rackdc_properties(cluster_workdir=cluster_workdir, addr=addr, dc=dc, rack=rack)

async def start_node(executable: PathLike, cluster_workdir: PathLike, addr: str, seed: str, cluster_name: str, extra_opts: list[str]) -> Process:
    """Starts a Scylla node.
    Its --workdir will be $cluster_workdir/$addr/, its log file will be $cluster_workdir/$addr.log,
    and its PWD will be $cluster_workdir.

    """
    # These paths are relative to cluster_workdir.
    # The directory change to it happens via the cwd=cluster_workdir in run()
    llvm_profile_file = f"{addr}-%m.profraw"
    scylla_workdir = f"{addr}"
    scylla_home = os.path.realpath(f"{cluster_workdir}/{scylla_workdir}")
    logfile = f"{addr}.log"
    socket = maintenance_socket_path(cluster_workdir, addr)
    command = [
        "env",
        f"LLVM_PROFILE_FILE={llvm_profile_file}",
        f"SCYLLA_HOME={scylla_home}",
        os.path.realpath(executable),
        f"--workdir={scylla_workdir}",
        f"--maintenance-socket={socket}",
        "--ring-delay-ms=0",
        "--developer-mode=yes",
        "--memory=1G",
        "--unsafe-bypass-fsync=1",
        "--kernel-page-cache=1",
        f"--seed-provider-parameters=seeds={seed}",
        f"--listen-address={addr}",
        f"--api-address={addr}",
        f"--rpc-address={addr}",
        f"--prometheus-address={addr}",
        f"--alternator-address={addr}",
        f"--cluster-name={cluster_name}",
        f"--endpoint-snitch=GossipingPropertyFileSnitch",
        f"--read-request-timeout-in-ms=60000",
        f"--write-request-timeout-in-ms=60000",
        f"--cas-contention-timeout-in-ms=60000",
        f"--alternator-port=8000",
        f"--alternator-write-isolation=only_rmw_uses_lwt",
        f"--authenticator=PasswordAuthenticator",
        f"--authorizer=CassandraAuthorizer",
    ] + list(extra_opts)
    training_logger.info(f"Using maintenance socket {socket}")
    return await run(['bash', '-c', fr"""exec {shlex.join(command)} >{q(logfile)} 2>&1"""], cwd=cluster_workdir)

async def start_cluster(executable: PathLike, addrs: list[str], cpusets: Optional[list[str]], workdir: PathLike, cluster_name: str, extra_opts: list[str]) -> list[Process]:
    """Starts a Scylla cluster, with a directory structure like this:
    my_workdir/                                        # {workdir}
    ├── 127.73.130.1.log
    ├── 127.73.130.1                                   # {addrs[0]}
    │   └── commitlog, data, hints, view_hints
    ├── 127.73.130.2.log
    ├── 127.73.130.2                                   # {addrs[1]}
    │   └── commitlog, data, hints, view_hints
    ├── 127.73.130.3.log
    ├── 127.73.130.3                                   # {addrs[2]}
    │   └── commitlog, data, hints, view_hints
    └── cluster_metadata

    The (Linux-wise) working directory of all nodes is the top level directory ({workdir}).
    That's where their profile files will be output.

    If start_cluster() is cancelled, it will cancel already spawned nodes
    and wait for them to exit.
    """
    assert addrs

    # Cannot prevent address clashes (because TOCTOU), but better than no validation.
    await validate_addrs_unused(addrs)

    if cpusets:
        assert len(cpusets) >= len(addrs)
        cpuset_args = [[f"--cpuset={cpusets[i]}"] for i in range(len(addrs))]
    else:
        cpuset_args = [["--smp=2", "--overprovisioned"] for i in range(len(addrs))]

    timeout = 300
    procs = []
    seed = addrs[0]
    try:
        for i in range(0, len(addrs)):
            prepare_node_conf(cluster_workdir=workdir, addr=addrs[i], dc="dc1", rack=f"rack{i + 1}")
            proc = await start_node(executable, addr=addrs[i], seed=seed, cluster_workdir=workdir, cluster_name=cluster_name, extra_opts=extra_opts+cpuset_args[i])
            procs.append(proc)
            await wait_for_node(proc, addrs[i], timeout)
    except:
        await stop_cluster(procs, addrs, cluster_workdir=workdir)
        raise
    return procs

async def stop_cluster(procs: list[Process], addrs: list[str], cluster_workdir: PathLike) -> None:
    """Stops a Scylla cluster started with start_cluster().
    Doesn't return until all nodes exit, even if stop_cluster() is cancelled.

    """
    await clean_gather(*[cancel_process(p, timeout=60) for p in procs])
    _cleanup_short_sockets(cluster_workdir, addrs)

def _cleanup_short_sockets(cluster_workdir: PathLike, addrs: list[str]) -> None:
    """Remove short maintenance socket files created in /tmp."""
    for addr in addrs:
        try:
            os.unlink(maintenance_socket_path(cluster_workdir, addr))
        except OSError:
            pass

async def wait_for_port(addr: str, port: int) -> None:
    await bash(fr'until printf "" >>/dev/tcp/{addr}/{port}; do sleep 0.1; done 2>/dev/null')

async def merge_profraw(directory: PathLike) -> None:
    "Merges LLVM *.profraw files in the directory into a prof.profdata file therein."
    if glob.glob(f"{directory}/*.profraw"):
        await bash(fr"llvm-profdata merge {q(directory)}/*.profraw -output {q(directory)}/prof.profdata")

def maintenance_socket_path(cluster_workdir: PathLike, addr: str) -> str:
    """Return the maintenance socket path for a node.

    Returns a short deterministic path in /tmp (derived from an MD5 hash of
    the natural ``<cluster_workdir>/<addr>/cql.m`` path) to stay within the
    Unix domain socket length limit.
    The same path is passed to Scylla via ``--maintenance-socket`` in
    ``start_node()``.
    """
    natural = os.path.realpath(f"{cluster_workdir}/{addr}/cql.m")
    path_hash = hashlib.md5(natural.encode()).hexdigest()[:12]
    return os.path.join(tempfile.gettempdir(), f'pgo-{path_hash}.m')

async def setup_cassandra_user(workdir: PathLike, addr: str) -> None:
    """Create the ``cassandra`` superuser via the maintenance socket.

    The default cassandra superuser is no longer seeded automatically, but
    ``cassandra-stress`` hardcodes ``user=cassandra password=cassandra``.
    We create the role over the maintenance socket so that cassandra-stress
    and other tools that rely on the default credentials keep working.
    """
    socket = maintenance_socket_path(workdir, addr)
    stmt = "CREATE ROLE cassandra WITH PASSWORD = 'cassandra' AND SUPERUSER = true AND LOGIN = true;"
    f = q(socket)
    # Write the statement to a temp file and execute it via exec_cql.py.
    await bash(fr"""tmpf=$(mktemp); echo {q(stmt)} > "$tmpf"; python3 ./exec_cql.py --file "$tmpf" --socket {f}; rc=$?; rm -f "$tmpf"; exit $rc""")

async def get_bolt_opts(executable: PathLike) -> list[str]:
    """Returns the extra opts which have to be passed to a BOLT-instrumented Scylla
    to trigger a generation of a BOLT profile file.

    The relevant info (address of BOLT's dump function) is extracted from $executable.boltlog --
    it is assumed that BOLT's logs printed during the instrumentation of this executable are written there.
    If there is no such file, returns an empty list.
    """
    file = f"{executable}.boltlog"
    if os.path.exists(file):
        opt = await query(["sed", "-n", r'/entry point is/s/^.*\(0x[[:xdigit:]]*\).*$/\1/p', file])
        addr = opt.decode("ascii").strip()

        return [f"--bolt-instrumentation-dump-address={addr}"]
    else:
        return []

async def quiesce_cluster(addrs: list[str]) -> None:
    """Waits until all given nodes are done with compactions."""
    training_logger.info("Waiting for compactions to end.")
    grep = shlex.quote("compaction_manager_compactions{")
    awk = shlex.quote("{sum += $2} END {print sum}")
    while True:
        _, out, _ = await bash(fr"""for x in {" ".join(addrs)}; do curl --silent $x:9180/metrics; done | grep {grep} | awk {awk}""",
                               stdout=asyncio.subprocess.PIPE)
        assert type(out) == bytes
        if float(out.decode()) == 0:
            break
        await asyncio.sleep(10)

@contextlib.asynccontextmanager
async def with_cluster(executable: PathLike, workdir: PathLike, cpusets: Optional[list[str]] = None, node_opts: list[str] = []) -> AsyncIterator[tuple[list[str], list[Process]]]:
    """Provides a Scylla cluster.
    Doesn't monitor the state of the cluster in any way, just starts the cluster as
    the context manager enters, waits for each CQL port to open, yields the cluster's
    control info and stops the cluster as the context manager exits.

    `node_opts` are extra command line options for the nodes. A workload which needs the
    cluster configured in a particular way passes them here rather than having them added
    to every cluster the training starts. The same options have to be passed when the
    dataset of that workload is populated and when it is trained on.
    """
    meta = cluster_metadata(workdir)
    cluster_name = meta["name"]
    subnet = meta["subnet"]
    addrs = [f"{subnet}.{i}" for i in range(1,255)][:3]
    cpusets = cpusets or NODE_CPUSETS.get()
    extra_opts = await get_bolt_opts(executable) + list(node_opts)
    training_logger.debug(f"BOLT opts for {executable} are {extra_opts}")
    training_logger.info(f"Starting a cluster of {executable} in {workdir}")
    procs = await start_cluster(addrs=addrs, executable=executable, workdir=workdir, cpusets=cpusets, cluster_name=cluster_name, extra_opts=extra_opts)
    training_logger.info(f"Started the cluster in {workdir}")
    try:
        yield addrs, procs
    finally:
        training_logger.info(f"Stopping the cluster in {workdir}")
        await stop_cluster(procs, addrs, cluster_workdir=workdir)
        training_logger.info(f"Stopped the cluster in {workdir}")

################################################################################
# cassandra-stress utilities

def cs_command(cmd: list[str], n: int, node: str, cl: str, pop: Optional[str] = None, warmup: bool = False, rate: str = "threads=200", schema: Optional[str] = None, log: Optional[str] = None) -> list[str]:
    """Strings together a cassandra-stress command from given options."""
    return [
        "cassandra-stress",
        *cmd,
        f"n={n}",
        f"cl={cl}",
    ] + (["no-warmup"] if not warmup else []) + [
    ] + (["-pop", pop] if pop else []) + [
        "-mode", "native", "cql3", "protocolVersion=4", "user=cassandra", "password=cassandra",
        "-node", node,
        "-rate", rate,
    ] + (["-schema", schema] if schema else []) + [
    ] + (["-log", log] if log else []) + [
    ]

async def cs(run_kwargs: dict[str, Any] = {}, **params: Any) -> Process:
    """Runs a cassandra-stress process.
    Raises an exception if it reports a workload failure.
    """
    downstream_kwargs = dict(run_kwargs)
    downstream_kwargs.setdefault('cpuset', CS_CPUSET.get())
    cmd = cs_command(**params)
    training_logger.info(f"Running cassandra-stress: {cmd}")
    proc, *_ = await run_checked(cs_command(**params), **downstream_kwargs)
    training_logger.info(f"cassandra-stress finished successfully")
    return proc

RF3_SCHEMA = "replication(strategy=NetworkTopologyStrategy,dc1=3)"
RF1_SCHEMA = "replication(strategy=NetworkTopologyStrategy,dc1=1)"

def kw(**kwargs):
    """Python syntax hack. Personal preference.
    kw(a=0, b=1, c=2) == {"a": 0, "b": 1, "c": 2}
    """
    return kwargs

################################################################################
# Training workload definitions

# The reason why we separate training and population phases is that the same training happens
# multiple times (for PGO, CSPGO and BOLT separately), so it saves some time to only populate once.
#
# The reason why there is a level of indirection between trainers and populators (trainers refer to their
# dataset by dataset name, not by function name) is to facilitate sharing of datasets between trainers.
# But this facility isn't currently used.

@contextlib.asynccontextmanager
async def with_cs_populate(executable: PathLike, workdir: PathLike, node_opts: list[str] = []) -> AsyncIterator[str]:
    """Provides a Scylla cluster, creates the cassandra superuser, and waits
    for compactions to end before stopping it."""
    async with with_cluster(executable=executable, workdir=workdir, node_opts=node_opts) as (addrs, procs):
        await setup_cassandra_user(workdir, addrs[0])
        yield addrs[0]
        async with asyncio.timeout(3600):
            # Should it also flush memtables?
            await quiesce_cluster(addrs=addrs)

@contextlib.asynccontextmanager
async def with_cs_train(executable: PathLike, workdir: PathLike, node_opts: list[str] = []) -> AsyncIterator[str]:
    """Provides a Scylla cluster and merges generated profile files after it's stopped."""
    async with with_cluster(executable=executable, workdir=workdir, node_opts=node_opts) as (addrs, procs):
        yield addrs[0]
    await merge_profraw(workdir)

class Trainer(typing.Protocol):
    async def __call__(self, executable: PathLike, workdir: PathLike) -> None: ...
class Populator(typing.Protocol):
    async def __call__(self, executable: PathLike, workdir: PathLike) -> None: ...

# Maps training workload names to their dataset names and functions responsible for running the workload.
trainers: dict[str, tuple[str, Trainer]] = {}
# Maps dataset names to the functions responsible for populating them.
populators: dict[str, Populator] = {}

# BASIC ==================================================

async def populate_basic(executable: PathLike, workdir: PathLike) -> None:
    async with with_cs_populate(executable=executable, workdir=workdir) as server:
        await cs(cmd=["write"], n=2000000, cl="local_quorum", schema=RF3_SCHEMA, node=server)

async def train_basic(executable: PathLike, workdir: PathLike) -> None:
    N = 2500000 # Preferably keep big enough to cause compactions.
    async with with_cs_train(executable=executable, workdir=workdir) as server:
        await cs(cmd=["mixed", "ratio(read=1,write=1)"], n=N, pop=f"dist=UNIFORM(1..{2000000})", cl="local_quorum", node=server)

# disable as it's very similar to CLUSTERING workload
# and exactly the same as we use for our performance tests
#trainers["basic"] = ("basic_dataset", train_basic)
populators["basic_dataset"] = populate_basic

# ALTERNATOR ==================================================

# populate_alternator() fills the keys 0..ALTERNATOR_PARTITIONS-1, and the
# training workloads use keys from the same range.
ALTERNATOR_PARTITIONS = 100_000

async def perf_alternator(executable: PathLike, addr: str, workload: str, *opts: str) -> None:
    await run_checked([executable,
        "perf-alternator",
        "--smp", "1",
        "--workload", workload,
        "--partitions", str(ALTERNATOR_PARTITIONS),
        # Without a cpuset, overprovision like the nodes do.
        *(["--cpuset", CS_CPUSET.get()] if CS_CPUSET.get() else ["--overprovisioned"]),
        "--remote-host", addr,
        *opts,
    ])

async def train_alternator(executable: PathLike, workdir: PathLike) -> None:
    os.makedirs(workdir, exist_ok=True)
    async with with_cluster(executable=executable, workdir=workdir) as (addrs, procs):
        await asyncio.sleep(5) # FIXME: artificial gossip sleep, get rid of it.

        workloads = [
            # [workload, ops_per_shard, concurrency]
            ["write",     250_000, 100],
            ["read",      250_000, 100],
            ["batch_read", 20_000, 100],   # 32 items/request, so fewer ops for a comparable item count
            # Each Scan returns a full page of 2,500-5,000 items, so 100 Scans
            # read about as many items as the read workload. 100 in flight
            # hit the 10 s Alternator request timeout.
            ["scan",          100,  10],
            ["write_gsi", 250_000, 100],
            ["batch_write_gsi", 20_000, 32],
            ["write_rmw", 250_000,  32],   # LWT/Paxos: keep in-flight LSA state bounded
        ]
        for workload, ops_per_shard, concurrency in workloads:
            # The tool doesn't yet support load balancing, so we run one
            # process per node. Only write_rmw needs them one after another:
            # LWT updates of the same key through different nodes conflict,
            # and some fail. The other workloads use the same loop.
            for addr in addrs:
                await perf_alternator(executable, addr, workload,
                    # use the tables and data of populate_alternator()
                    "--prepopulate-partitions", "0",
                    "--operations-per-shard", str(ops_per_shard),
                    "--concurrency", str(concurrency))

    await merge_profraw(workdir)

async def populate_alternator(executable: PathLike, workdir: PathLike) -> None:
    async with with_cs_populate(executable=executable, workdir=workdir) as server:
        # this also avoids profiling cluster bootstrap code
        await perf_alternator(executable, server, "populate")

trainers["alternator"] = ("alternator_dataset", train_alternator)
populators["alternator_dataset"] = populate_alternator

# CLUSTERING  ==================================================

async def populate_clustering(executable: PathLike, workdir: PathLike) -> None:
    async with with_cs_populate(executable=executable, workdir=workdir) as server:
        await cs(cmd=["user", "profile=./conf/clustering.yaml", "ops(insert=1)"], n=5000000, cl="local_quorum", node=server)

async def train_clustering(executable: PathLike, workdir: PathLike) -> None:
    N = 2500000 # Preferably keep big enough to cause compactions.
    async with with_cs_train(executable=executable, workdir=workdir) as server:
        await cs(cmd=["user", "profile=./conf/clustering.yaml", "ops(insert=5,simple1=1,range1=1)"], n=N, cl="local_quorum", node=server)

trainers["clustering"] = ("clustering_dataset", train_clustering)
populators["clustering_dataset"] = populate_clustering

# DECOMMISSION ==================================================

async def populate_decommission(executable: PathLike, workdir: PathLike) -> None:
    async with with_cs_populate(executable=executable, workdir=workdir) as server:
        await cs(cmd=["write"], n=10000000, pop=f"dist=UNIFORM(1..8000000)", schema=RF1_SCHEMA, node=server, cl="one")

async def train_decommission(executable: PathLike, workdir: PathLike) -> None:
    async with with_cluster(executable=executable, workdir=workdir) as (addrs, procs):
        await asyncio.sleep(5) # FIXME: artificial gossip sleep, get rid of it.
        await bash(fr"curl --silent -X POST http://{addrs[2]}:10000/storage_service/decommission")
    await merge_profraw(workdir)

trainers["decommission"] = ("decommission_dataset", train_decommission)
populators["decommission_dataset"] = populate_decommission

# AUTH CONNECTIONS STRESS ==================================================

async def populate_auth_conns(executable: PathLike, workdir: PathLike) -> None:
    # Create roles, table and permissions via CQL script over the maintenance socket.
    async with with_cs_populate(executable=executable, workdir=workdir) as server:
        socket = maintenance_socket_path(workdir, server)
        await bash(fr"python3 ./exec_cql.py --file conf/auth.cql --socket {q(socket)}")

async def train_auth_conns(executable: PathLike, workdir: PathLike) -> None:
    # Repeatedly connect as the reader user and perform simple reads to stress
    # authentication, authorization and connection setup paths.
    async with with_cluster(executable=executable, workdir=workdir) as (addrs, procs):
        await asyncio.sleep(5) # FIXME: artificial gossip sleep, get rid of it.
        # Run 30k connection requests.
        await run_checked([
            "python3", "./auth_conns_stress.py",
            "--host", addrs[0],
            "--user", "reader_role",
            "--password", "password1",
            "--processes", "30",
            "--threads", "10",
            "--iterations", "100"
        ], cpuset=CS_CPUSET.get())
    await merge_profraw(workdir)

trainers["auth_conns"] = ("auth_conns_dataset", train_auth_conns)
populators["auth_conns_dataset"] = populate_auth_conns

# LWT ==================================================

async def populate_lwt(executable: PathLike, workdir: PathLike) -> None:
    async with with_cs_populate(executable=executable, workdir=workdir) as server:
        await cs(cmd=["user", "profile=./conf/lwt.yaml", "ops(insert=1)"], n=1000000, cl="local_quorum", node=server)

async def train_lwt(executable: PathLike, workdir: PathLike) -> None:
    async with with_cs_train(executable=executable, workdir=workdir) as server:
        ops = "ops(stmt-insert=1,stmt-select=1,stmt-update=1,stmt-delete=1,stmt-insert-if-not-exists=1,stmt-update-if-cond=1,stmt-update-if-exists=1,stmt-delete-if-cond=1,stmt-delete-if-exists=1)"
        await cs(cmd=["user", "profile=./conf/lwt.yaml", ops], n=100000, cl="local_quorum", node=server)

trainers["lwt"] = ("lwt_dataset", train_lwt)
populators["lwt_dataset"] = populate_lwt

# SI ==================================================

async def populate_si(executable: PathLike, workdir: PathLike) -> None:
    async with with_cs_populate(executable=executable, workdir=workdir) as server:
        await cs(cmd=["user", "profile=./conf/si.yaml", "ops(insert=1)"], n=100000, cl="local_quorum", node=server)

async def train_si(executable: PathLike, workdir: PathLike) -> None:
    async with with_cs_train(executable=executable, workdir=workdir) as server:
        await cs(cmd=["user", "profile=./conf/si.yaml", "ops(insert=25,si_read1=1,si_read2=1,si_read3=1,si_read4=1,si_read5=10)"], n=100000, cl="local_quorum", node=server)

trainers["si"] = ("si_dataset", train_si)
populators["si_dataset"] = populate_si

# COUNTERS ==================================================

async def populate_counters(executable: PathLike, workdir: PathLike) -> None:
    async with with_cs_populate(executable=executable, workdir=workdir) as server:
        socket = maintenance_socket_path(workdir, server)
        await bash(fr"python3 ./exec_cql.py --file conf/counters.cql --socket {q(socket)}")
        # Sleeps added in reaction to schema disagreement errors.
        # FIXME: get rid of this sleep and find a sane way to wait for schema
        # agreement.
        await asyncio.sleep(3)
        await cs(cmd=["counter_write"], n=1000000, cl="local_quorum", node=server, schema="keyspace=counters")

async def train_counters(executable: PathLike, workdir: PathLike) -> None:
    async with with_cs_train(executable=executable, workdir=workdir) as server:
        await cs(cmd=["counter_write"], n=50000, pop=f"dist=UNIFORM(1..1000000)", cl="local_quorum", node=server, schema="keyspace=counters")
        await cs(cmd=["counter_read"], n=50000, pop=f"dist=UNIFORM(1..1000000)", cl="local_quorum", node=server, schema="keyspace=counters")

trainers["counters"] = ("counters_dataset", train_counters)
populators["counters_dataset"] = populate_counters

# REPAIR ==================================================

async def populate_repair(executable: PathLike, workdir: PathLike) -> None:
    async with with_cs_populate(executable=executable, workdir=workdir) as server:
        await cs(cmd=["user", "profile=./conf/repair.yaml", "ops(insert=1)"], n=5000000, cl="local_quorum", node=server)
        await cs(cmd=["write"], n=1000000, cl="local_quorum", schema=RF3_SCHEMA, node=server)

async def train_repair(executable: PathLike, workdir: PathLike) -> None:
    # The idea is to remove some user data sstables from the node (in an offline cluster),
    # start the cluster, and run repair on the affected node.
    # I don't know if it's a good PGO workload.
    # Does this cover repair codepaths reasonably?
    addr = cluster_metadata(workdir)["subnet"] + ".2"
    await bash(fr"rm -rf {workdir}/{addr}/data/ks/*")
    async with with_cluster(executable=executable, workdir=workdir) as (addrs, procs):
        await asyncio.sleep(5) # FIXME: artificial gossip sleep, get rid of it.
        await query(["curl", "--silent", "-X", "POST", fr"http://{addr}:10000/storage_service/tablets/repair?ks=ks&await_completion=true"])
    await merge_profraw(workdir)

trainers["repair"] = ("repair_dataset", train_repair)
populators["repair_dataset"] = populate_repair

# LOGSTOR ==================================================
#
# Logstor is a log structured key-value engine. A write appends a record to the active
# segment of its compaction group and repoints the primary index at it, a read either
# finds the partition in the logstor cache or reads its record back out of a segment, and
# compaction is what turns the dead records that the overwrites and the deletes leave
# behind into free segments again.
#
# Which of those paths a run exercises, and how much each of them does, is decided by how
# full the segment pool of a shard is, so the workload is sized against the pool rather
# than in rows. Compaction holds the free segments near the threshold anchor (about 6% of
# the pool), and what it pays per segment it takes is the fraction of that segment which
# is still live - so a pool that is about half live is the regime where compaction has to
# relocate real data instead of dropping nearly empty segments. The dataset is populated
# to about that, and the training workload then writes the free half of the pool several
# times over, so that compaction is running for most of it.

# The segment pool of one shard, and the rest of the logstor configuration of the training
# cluster. Only the logstor cluster is started with these: every other workload runs
# without the logstor feature and pays neither for the pool nor for formatting its files.
LOGSTOR_DISK_SIZE_IN_MB = 256
LOGSTOR_NODE_OPTS = [
    "--experimental-features=logstor",
    f"--logstor-disk-size-in-mb={LOGSTOR_DISK_SIZE_IN_MB}",
]

# Partitions of the dataset, which is what sizes it against the pool above. A row of
# ./conf/logstor.yaml is ~1 KiB of values and measures ~1.43 KiB as a record, the rest
# being the record header and the serialization of the partition. Every one of the three
# RF=3 nodes holds the whole dataset, so the live bytes of the cluster come to
# 3 * LOGSTOR_ROWS * 1.43 KiB against the 3 * 2 * LOGSTOR_DISK_SIZE_IN_MB of pool that
# its six shards have between them - 0.86 GiB of 1.5 GiB, or 57%. The training mix deletes
# one partition for every six it inserts, and the tombstone a delete leaves is ~0.1 KiB,
# which settles that at ~6/7 of what was populated, leaving the run at about half a pool.
LOGSTOR_ROWS = 210000

# Before a "user" profile run, cassandra-stress prints its settings, and to print them it
# generates a write statement for the table and prepares it - an UPDATE of all the regular
# columns, even when the profile never uses it. A logstor table rejects UPDATE, since a
# write to it must replace the entire row, so the logstor runs skip printing the settings.
LOGSTOR_CS_LOG = "no-settings"

# Operations of the training workload. The dataset leaves ~42% of the pool free, which the
# workload has to overwrite before compaction starts at all - an eighth of this run - and
# what is left of it then runs against a pool that compaction is holding at ~94% in use.
LOGSTOR_TRAIN_OPS = 2600000

# The mix. Writes are weighted above reads because they also drive the compaction, the
# separator and the segment allocation that no read touches. read-cache is not only a
# cache hit: a write and a delete both evict the cached partition of the key they
# overwrite, so a read-cache hits only when the last thing to touch its key was another
# read-cache. At these weights that is 400 of the 1100 key-touching operations, and the
# run measures a third of them hitting and the rest missing, reading the record out of
# its segment and populating the cache with it. read-disk is BYPASS CACHE, which neither
# looks in the cache nor populates it, and is the segment read path on its own. scan is
# the range reader, which repair and tablet migration read through, and is weighted far
# below the rest because one of them returns a hundred partitions.
LOGSTOR_TRAIN_MIX = "ops(row-insert=600,read-cache=400,read-disk=200,row-delete=100,scan=1)"

async def populate_logstor(executable: PathLike, workdir: PathLike) -> None:
    async with with_cs_populate(executable=executable, workdir=workdir, node_opts=LOGSTOR_NODE_OPTS) as server:
        # Sequential seeds, so that the population covers the key range exactly once
        # instead of leaving a third of it unwritten the way random seeds would.
        await cs(cmd=["user", "profile=./conf/logstor.yaml", "ops(row-insert=1)"],
                 n=LOGSTOR_ROWS, pop=f"seq=1..{LOGSTOR_ROWS}", cl="local_quorum", node=server, log=LOGSTOR_CS_LOG)

async def train_logstor(executable: PathLike, workdir: PathLike) -> None:
    async with with_cs_train(executable=executable, workdir=workdir, node_opts=LOGSTOR_NODE_OPTS) as server:
        await cs(cmd=["user", "profile=./conf/logstor.yaml", LOGSTOR_TRAIN_MIX],
                 n=LOGSTOR_TRAIN_OPS, pop=f"dist=UNIFORM(1..{LOGSTOR_ROWS})", cl="local_quorum", node=server, log=LOGSTOR_CS_LOG)

trainers["logstor"] = ("logstor_dataset", train_logstor)
populators["logstor_dataset"] = populate_logstor

################################################################################
# Training procedures

def executable_exists(executable: PathLike) -> bool:
    """Checks if the file exists and is executable"""
    return bool(shutil.which(executable))

async def populate_datasets(executable: PathLike, dataset_names: list[str], dataset_dir: PathLike) -> None:
    """Populates the given datasets if they don't already exist.

    A "dataset" is simply a copy of the entire cluster workdir -- it consists
    of multiple Scylla workdirs and a bit of metadata.
    After this function, there will be a $dataset_dir/$x cluster workdir for each dataset x.
    These cluster workdirs can be copied somewhere for training and restored with start_cluster().
    """
    for t in dataset_names:
        t_dir = fr"{dataset_dir}/{t}"
        if not os.path.exists(t_dir):
            training_logger.info(f"Dataset {t_dir} doesn't exist. Populating.")
            tmpdir = fr"{dataset_dir}/tmp-{t}"
            await bash(fr"rm -rf {q(tmpdir)} && mkdir -p {q(tmpdir)}")
            await populators[t](executable, tmpdir)
            # If we have been using a profile-instrumented Scylla binary for populating,
            # remove its leftover profile files in the cluster directory.
            await bash(fr"find {q(tmpdir)} '(' -name '*.profraw' -o -name '*.fdata' ')' -delete")
            await bash(fr"mv {q(tmpdir)}/ {q(dataset_dir)}/{t}")
            training_logger.info(f"Dataset {t_dir} populated.")
        else:
            training_logger.info(f"Dataset {t_dir} already exists. Not populating.")

async def train_full(executable: PathLike, output_profile_file: PathLike, dataset_dir: PathLike) -> None:
    """Runs all known training workloads on the given executable, using
    prepopulated datasets in `dataset_dir`, or populating them first if they
    don't exist. Subsequent trainings will be able to reuse the datasets.

    The output of the training is a single profile file (prof.profdata) merged
    from all profile files generated by all nodes in all workloads.

    The training clusters will be set up in the directory "workdirs", located in
    the same directory as the output profile file.
    """
    # We create ancestor directories of the output file, if they don't exist.
    topdir = os.path.dirname(output_profile_file)
    os.makedirs(topdir)

    # Set up logging to {output_profile_file}.log/.
    os.makedirs(f"{output_profile_file}.log")
    LOGDIR.set(os.path.realpath(f"{output_profile_file}.log"))
    GLOBAL_LOGFILE.set(os.path.realpath(f"{output_profile_file}.log/global.log"))
    for file in [f"{LOGDIR.get()}/script.log", GLOBAL_LOGFILE.get()]:
        logfile = logging.FileHandler(str(file))
        logfile.setLevel(logging.DEBUG)
        formatter = logging.Formatter(fmt='%(asctime)s %(levelname)-8s %(name)-14s %(message)s')
        logfile.setFormatter(formatter)
        logging.getLogger().addHandler(logfile)

    training_logger.info(f"Starting training of executable {executable}. Exhaustive logs can be found in {LOGDIR.get()}/")

    configure_cpusets()

    assert executable_exists(executable)

    workdirs = fr"{topdir}/workdirs"
    os.makedirs(workdirs)

    workloads = list(trainers)
    await populate_datasets(executable=executable, dataset_names=[trainers[w][0] for w in workloads], dataset_dir=dataset_dir)
    n = len(workloads)
    for i, w in enumerate(workloads):
        training_logger.info(f"Preparing training workload: {w} [{i+1} out of {n}]")
        workdir = fr"{workdirs}/{w}"
        w_dataset = fr"{dataset_dir}/{trainers[w][0]}"
        training_logger.info(f"Copying dataset {w_dataset} to {workdir}")
        await bash(fr"cp -r {q(w_dataset)} {q(workdir)}")
        training_logger.info(f"Running training workload: {w} [{i+1} out of {n}]")
        await trainers[w][1](executable=executable, workdir=workdir)
        training_logger.info(f"Finished training workload: {w} [{i+1} out of {n}]")

    training_logger.info(f"Merging profile files")

    if profdatas := glob.glob(fr"{workdirs}/**/*.profdata", recursive=True):
        await bash(fr"llvm-profdata merge {shlex.join(profdatas)} -output {q(output_profile_file)}")

    if fdatas := glob.glob(fr"{workdirs}/**/*.fdata", recursive=True):
        await bash(fr"merge-fdata {shlex.join(fdatas)} > {q(output_profile_file)}")

    training_logger.info(f"Finished training of executable {executable}. Output file is {output_profile_file}")

async def dump_log_tail(e: ProcessError):
    msg = f"{e.proc} failed."
    if e.proc.logfile:
        msg += f" Dumping last 50 lines of its log.\nDump of {e.proc.logfile}:\n"
        msg += (await query(["tail", "-n", "50", str(e.proc.logfile)])).decode()
    process_logger.critical(msg)

async def main() -> None:
    try:
        match sys.argv[1]:
            case "train_full":
                await train_full(executable=sys.argv[2], output_profile_file=sys.argv[3], dataset_dir=sys.argv[4])
            case _:
                print(f"Unknown command {sys.argv[1]}")
    except ProcessError as e:
        await dump_log_tail(e)
        raise
    except ExceptionGroup as eg:
        for ex in eg.exceptions:
            if isinstance(ex, ProcessError):
                await dump_log_tail(ex)
        raise

if __name__ == "__main__":
    # We keep the working directory of the script in the directory where the script is placed,
    # that is: ${scylla_repository}/pgo.
    os.chdir(os.path.dirname(os.path.realpath(__file__)))

    logging.getLogger().setLevel(logging.NOTSET)

    # Set up logging to stdout.
    console = logging.StreamHandler()
    formatter = logging.Formatter(fmt='%(levelname)-8s %(name)-14s %(message)s')
    console.setFormatter(formatter)
    logging.getLogger().addHandler(console)

    if not VERBOSE.get():
        console.setLevel(logging.INFO)
        console.addFilter(lambda r: r.levelno >= logging.WARNING if r.name == "pgo.processes" else True)

    asyncio.run(main())
